<?php

declare(strict_types=1);

namespace IDCT\NATS\Services;

use Amp\Cancellation;
use Amp\CancelledException;
use Amp\CompositeCancellation;
use Amp\DeferredCancellation;
use Amp\Future;
use Amp\TimeoutCancellation;
use IDCT\NATS\Connection\Enum\ConnectionState;
use IDCT\NATS\Core\NatsClient;
use IDCT\NATS\Core\NatsHeaders;
use IDCT\NATS\Core\NatsMessage;
use IDCT\NATS\Core\Subject;
use Revolt\EventLoop;

use function Amp\async;
use function Amp\delay;

/**
 * NATS microservice runtime implementing discovery and endpoint handling.
 */
final class Service
{
    /** Default endpoint queue group per the NATS micro spec; instances load-balance requests. */
    public const DEFAULT_QUEUE_GROUP = 'q';

    /**
     * "Not set": a group or an endpoint given this value uses its parent's queue group (ADR-32), the service's for an
     * endpoint or a group added to the service, and {@see DEFAULT_QUEUE_GROUP} for the service itself. It contains
     * whitespace, so it can never be a queue name (ADR-6 `queue-name`), unlike `null` or `''` (no queue group) and
     * any other string (that queue group).
     */
    public const INHERIT_QUEUE_GROUP = ' inherit ';

    /** @var array<int, int> */
    private array $subscriptionSids = [];

    /** Whether start() has fully completed; distinct from the SID list so a partial failure is not mistaken for "running". */
    private bool $started = false;

    /**
     * Changed by every stop() and drain() when it clears $started, so that an endpoint subscribed by addEndpoint() on a
     * started service can tell whether the service was stopped while its SUB was written, and start() whether a stop
     * began while it subscribed (#355).
     */
    private int $runGeneration = 0;

    /**
     * stop() and drain() calls that have not ended yet: a start() meanwhile returns at once, as it did before #348.
     * Each drops it before it calls the done handler, which may start the service again.
     */
    private int $stopsRunning = 0;

    /**
     * The start() that is subscribing, until it ends: a start() called meanwhile returns it, and a stop() or drain()
     * called meanwhile waits for it before it releases the subscriptions (#355).
     *
     * @var Future<void>|null
     */
    private ?Future $starting = null;

    /**
     * The fibers in which one of this service's endpoint handlers is running, by object id: a drain() called from one
     * of them does not wait for the requests queued behind that handler, since it would wait for itself (#447).
     *
     * @var array<int, true>
     */
    private array $handlerFibers = [];

    /**
     * The subscriptions that a drain() called by an endpoint handler left to the deliveries under way without waiting
     * for them: the next drain() waits for them too, also the one that ends run() (#453).
     *
     * @var array<int, int>
     */
    private array $leftToTheirDeliveries = [];

    /** @var array<string, ServiceEndpoint> */
    private array $endpoints = [];

    /** @var array<string, callable(NatsMessage):(string|array<string,mixed>|null)> */
    private array $handlers = [];

    /** @var list<callable(string,ServiceEndpoint,NatsMessage,array<string,mixed>):void> */
    private array $observers = [];

    /** @var null|callable(NatsMessage,array<string,mixed>):(null|string) */
    private $requestValidator = null;

    /** @var null|callable(Service):void */
    private $doneHandler = null;

    /** Whether the done handler has already fired, so stop()+drain() do not double-invoke it. */
    private bool $doneFired = false;

    private readonly string $id;
    private readonly string $startedAt;

    /** The service's queue group, used by every endpoint and group that sets none: `null` for no queue group. */
    private readonly ?string $queueGroup;

    /**
     * Creates a service runtime bound to a NATS client.
     *
     * @param NatsClient $client Connected NATS client used for endpoint subscriptions and replies.
     * @param string $name Logical service name exposed in `$SRV.*` discovery responses.
     * @param string $version Service version exposed by discovery and stats endpoints: a SemVer 2.0.0 string
     *        (ADR-32), pre-release and build part allowed, no leading zeros in the version core or in a numeric
     *        pre-release identifier.
     * @param ?string $description Optional human-readable description returned by INFO responses.
     * @param array<string,string> $metadata
     * @param ?string $queueGroup Queue group of the endpoints and groups that set none (ADR-32): `q` by default (also
     *        for {@see INHERIT_QUEUE_GROUP}, as the service has no parent), `null` or `''` for no queue group.
     *
     * @throws \InvalidArgumentException When the name, the version or the queue group is invalid.
     */
    public function __construct(
        private readonly NatsClient $client,
        private readonly string $name,
        private readonly string $version,
        private readonly ?string $description = null,
        private readonly array $metadata = [],
        ?string $queueGroup = self::DEFAULT_QUEUE_GROUP,
    ) {
        // The name is interpolated into discovery subjects ($SRV.PING.<name>, $SRV.INFO.<name>, ...),
        // so a dot/space/wildcard would crash start() mid-loop or over-subscribe to unrelated
        // services. Validate it (and require a semantic version, per the NATS micro spec) up front.
        // The patterns are anchored with \A and \z: in PCRE `$` also matches before a trailing newline,
        // and so does \Z (capital Z).
        if (preg_match('/\A[A-Za-z0-9_-]+\z/', $name) !== 1) {
            throw new \InvalidArgumentException('Service name must be non-empty and match ^[A-Za-z0-9_-]+$');
        }

        // The official SemVer 2.0.0 pattern (semver.org), which ADR-32 asks for.
        if (preg_match('/\A(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)(?:-((?:0|[1-9]\d*|\d*[a-zA-Z-][0-9a-zA-Z-]*)(?:\.(?:0|[1-9]\d*|\d*[a-zA-Z-][0-9a-zA-Z-]*))*))?(?:\+([0-9a-zA-Z-]+(?:\.[0-9a-zA-Z-]+)*))?\z/', $version) !== 1) {
            throw new \InvalidArgumentException('Service version must be a semantic version, e.g. "1.2.3"');
        }

        $queueGroup = self::queueGroupSetting($queueGroup);
        $this->queueGroup = $queueGroup === self::INHERIT_QUEUE_GROUP ? self::DEFAULT_QUEUE_GROUP : $queueGroup;

        $this->id = bin2hex(random_bytes(8));
        // RFC3339 with microseconds, matching the Go/JS micro clients' sub-second precision. The
        // hardcoded Z suffix requires the timestamp itself to be UTC regardless of the process
        // default timezone (ADR-32, #132).
        $this->startedAt = (new \DateTimeImmutable('now', new \DateTimeZone('UTC')))->format('Y-m-d\TH:i:s.u\Z');
    }

    /**
     * Registers a request handler endpoint.
     *
     * It can be called before or after {@see start()}. On a started service it subscribes the endpoint before it
     * returns, so it suspends the caller for the `SUB` write, as nats.go's `AddEndpoint()` does. It throws what that
     * subscribe throws, and the endpoint is then not added: `$SRV.INFO` and `$SRV.STATS` never list it, and the same
     * subject can be added again. During and after {@see stop()} or {@see drain()}, and before {@see start()}, it only
     * stores the endpoint, and the next {@see start()} subscribes it.
     *
     * @param callable(NatsMessage):(string|array<string,mixed>|null)|ServiceEndpointHandlerInterface|class-string<ServiceEndpointHandlerInterface>|object $handler
     * @param ?string $queueGroup The endpoint's queue group: {@see INHERIT_QUEUE_GROUP} (the default) for the service's,
     *        `null` or `''` for no queue group, any other string for that queue group.
     * @param array<string,mixed>|null $schema Optional JSON Schema for the endpoint.
     * @param array<string,string> $metadata Optional per-endpoint metadata advertised in $SRV.INFO.
     * @param (callable(ServiceEndpoint):array<string,mixed>)|null $statsHandler Optional supplier of
     *        extra per-endpoint data merged into $SRV.STATS (nats.go StatsHandler).
     *
     * @throws \InvalidArgumentException When the name, the queue group or the handler is invalid, when the subject
     *         could not be subscribed (whitespace, an empty token, or a `*`/`>` not used as a whole token with `>`
     *         last), or when the subject is taken (before anything is stored).
     */
    public function addEndpoint(string $name, string $subject, callable|object|string $handler, ?string $queueGroup = self::INHERIT_QUEUE_GROUP, ?array $schema = null, array $metadata = [], ?callable $statsHandler = null): self
    {
        // Per the NATS micro spec endpoints share a queue group ("q" by default) so multiple
        // service instances load-balance requests. Pass null or '' to opt out (fan-out: every
        // instance receives every request). An endpoint that sets none uses the service's (ADR-32).
        // ADR-32 requires endpoint names to satisfy the same token rules as the service name
        // (nats.go micro rejects invalid names at registration); an invalid name would otherwise
        // be advertised verbatim in $SRV.INFO/$SRV.STATS to conformant tooling.
        if (preg_match('/\A[A-Za-z0-9_-]+\z/', $name) !== 1) {
            throw new \InvalidArgumentException('Service endpoint name must be non-empty and match ^[A-Za-z0-9_-]+$ (ADR-32)');
        }

        if (trim($subject) === '') {
            throw new \InvalidArgumentException('Service endpoint subject must not be empty');
        }

        // Checked here, before anything is stored, rather than by the SUB that start() or a late subscribe would
        // otherwise write: the same rule the connection applies to a SUB, with wildcards allowed (#359).
        $problem = Subject::problem($subject, allowWildcards: true);
        if ($problem !== null) {
            throw new \InvalidArgumentException(sprintf('Service endpoint subject "%s" is invalid: %s', $subject, $problem));
        }

        if (isset($this->endpoints[$subject])) {
            // Two endpoints resolving to the same subject would silently overwrite the first (and
            // its handler), and under-report it in INFO/SCHEMA/STATS. Fail fast at registration.
            throw new \InvalidArgumentException(sprintf('An endpoint is already registered for subject "%s"', $subject));
        }

        // Checked here, before anything is stored, rather than by the SUB that start() or a late subscribe writes.
        $queueGroup = self::queueGroupSetting($queueGroup);
        $resolvedQueueGroup = $queueGroup === self::INHERIT_QUEUE_GROUP ? $this->queueGroup : $queueGroup;
        $endpoint = new ServiceEndpoint(
            $name,
            $subject,
            $resolvedQueueGroup,
            $schema,
            $metadata,
            statsHandler: $statsHandler !== null ? \Closure::fromCallable($statsHandler) : null,
        );
        // Resolved before anything is stored: an unsupported handler must not leave the endpoint listed in INFO and
        // STATS, its subject taken, and subscribed by the next start().
        $resolvedHandler = $this->resolveHandler($handler);
        $this->endpoints[$subject] = $endpoint;
        $this->handlers[$subject] = $resolvedHandler;

        if (!$this->started) {
            // start() subscribes it, also when it is subscribing the endpoints stored before this one right now.
            return $this;
        }

        // The endpoint is stored before its SUB is written, so that an addEndpoint() of the same subject meanwhile is
        // refused, and a stop() and start() meanwhile subscribe it with the others.
        $generation = $this->runGeneration;
        try {
            $sid = $this->subscribeEndpoint($endpoint);
        } catch (\Throwable $e) {
            unset($this->endpoints[$subject], $this->handlers[$subject]);

            throw $e;
        }

        if ($generation === $this->runGeneration) {
            $this->subscriptionSids[] = $sid;
        } else {
            // A stop() or drain() began while the SUB was written and has released the sids it found: this one would
            // stay subscribed while the service is stopped, and be subscribed a second time by the next start().
            // unsubscribe() does not throw: on a closed or broken connection it only releases the local state.
            $this->client->unsubscribe($sid)->await();
        }

        return $this;
    }

    /**
     * Adds a request lifecycle observer callback.
     *
     * @param callable(string,ServiceEndpoint,NatsMessage,array<string,mixed>):void $observer
     */
    public function addObserver(callable $observer): self
    {
        $this->observers[] = $observer;

        return $this;
    }

    /**
     * Registers a callback invoked once when the service stops (via {@see stop()}, {@see drain()}, or
     * {@see run()} exiting). Mirrors nats.go micro `DoneHandler` (#57).
     *
     * A drain(), the one that ends run() included, calls it once the requests already received are answered, or its
     * limit has run out, so what the endpoint handlers use can be closed here. After a stop(), or a drain() that an
     * endpoint handler called, a handler can still be running (#447).
     *
     * @param callable(Service):void $handler
     */
    public function onDone(callable $handler): self
    {
        $this->doneHandler = $handler;

        return $this;
    }

    /**
     * Enables opt-in request validation for endpoints with a declared schema.
     *
     * The validator returns null to accept a request, or the reason it rejects it, sent as a VALIDATION_ERROR
     * reply. A validator that throws is answered like a handler that throws: a HANDLER_ERROR reply that keeps
     * the exception's text to the endpoint's stats (or, for a ServiceError, the reply it chose).
     *
     * @param callable(NatsMessage,array<string,mixed>):(null|string) $validator
     */
    public function withRequestValidator(callable $validator): self
    {
        $this->requestValidator = $validator;

        return $this;
    }

    /**
     * Enables built-in schema validation adapter support.
     */
    public function withSchemaValidator(ServiceSchemaValidatorInterface $validator): self
    {
        return $this->withRequestValidator(
            static fn(NatsMessage $message, array $schema): ?string => $validator->validate($message, $schema),
        );
    }

    /**
     * Creates grouped endpoint builder with subject prefix.
     *
     * @param ?string $queueGroup The group's queue group, used by its endpoints and nested groups that set none:
     *        {@see INHERIT_QUEUE_GROUP} (the default) for the service's, `null` or `''` for no queue group, any other
     *        string for that queue group.
     *
     * @throws \InvalidArgumentException When the queue group contains whitespace, or the name, trimmed of
     *         surrounding dots, cannot be part of a subject (empty names are allowed; wildcard tokens are).
     */
    public function addGroup(string $name, ?string $queueGroup = self::INHERIT_QUEUE_GROUP): ServiceGroup
    {
        return new ServiceGroup($this, $name, $queueGroup);
    }

    /**
     * What a queue group given to a service, a group or an endpoint stands for: {@see INHERIT_QUEUE_GROUP} for "not
     * set", `null` for no queue group (`null` or `''`), or the name. A name is an ADR-6 `queue-name`, so one that
     * contains whitespace is refused here, at the call that gives it, rather than by the `SUB` that would carry it.
     *
     * @internal For {@see ServiceGroup}; not part of the supported API.
     *
     * @throws \InvalidArgumentException When the name contains whitespace.
     */
    public static function queueGroupSetting(?string $queueGroup): ?string
    {
        if ($queueGroup === self::INHERIT_QUEUE_GROUP) {
            return $queueGroup;
        }

        if ($queueGroup === null || $queueGroup === '') {
            return null;
        }

        if (preg_match('/\s/', $queueGroup) === 1) {
            throw new \InvalidArgumentException(sprintf('Service queue group must not contain whitespace, got "%s"', $queueGroup));
        }

        return $queueGroup;
    }

    /**
     * Starts discovery and endpoint subscriptions.
     *
     * A start() called while another start() is subscribing subscribes nothing of its own: it returns that start()'s
     * Future, which ends when that start() ends and throws what it throws. A start() called while a {@see stop()} or
     * {@see drain()} has not ended returns at once and subscribes nothing: await that stop first to start the service
     * again. A stop() or drain() called while a start() is subscribing waits for that start()'s `SUB` writes, then
     * releases everything: the stop wins, and once both have ended the service is stopped (#355).
     *
     * @return Future<void>
     */
    public function start(): Future
    {
        // Cleared when that start() ends, whether it succeeded or failed, so a later start() runs again.
        return $this->starting ??= async(function (): void {
            try {
                $this->subscribeEverything();
            } finally {
                $this->starting = null;
            }
        });
    }

    /**
     * The body of {@see start()}, run by one start() at a time: subscribes discovery and every endpoint, and commits
     * the sids only once all are subscribed. A stop() or drain() that began meanwhile waits for it and releases the
     * committed sids, so the service then does not count as started (#355).
     */
    private function subscribeEverything(): void
    {
        if ($this->started || $this->stopsRunning > 0) {
            return;
        }

        // Arm the done handler for this run (it fires once on the next stop/drain).
        $this->doneFired = false;
        $generation = $this->runGeneration;

        // Collect new SIDs locally and only commit them on full success, so a subscribe failing
        // mid-loop does not leave the service half-initialized (with the idempotency guard then
        // masking a retry as a no-op). On failure, roll back and rethrow so start() can be retried.
        $sids = [];

        try {
            $this->subscribeDiscovery($sids)->await();

            // An endpoint added while this loop runs only stores itself ($started is still false), so the loop
            // goes on until every stored endpoint is subscribed, not over a copy taken before the first SUB.
            $subscribed = [];
            while (($missing = array_diff_key($this->endpoints, $subscribed)) !== []) {
                foreach ($missing as $key => $endpoint) {
                    $sids[] = $this->subscribeEndpoint($endpoint);
                    $subscribed[$key] = true;
                }
            }
        } catch (\Throwable $e) {
            // Roll back any subscriptions made so far so a retried start() is not blocked and no
            // half-initialized endpoints linger. unsubscribe() does not throw: on a closed or broken connection it
            // only releases the local state.
            foreach ($sids as $sid) {
                $this->client->unsubscribe($sid)->await();
            }

            throw $e;
        }

        $this->subscriptionSids = $sids;
        $this->started = $generation === $this->runGeneration;
    }

    /**
     * Subscribes one endpoint with the queue group stored on it and returns the sid. The subject is the endpoint's,
     * not the key of {@see $endpoints}: PHP turns a subject of digits only ("123", a valid subject) into an int key.
     */
    private function subscribeEndpoint(ServiceEndpoint $endpoint): int
    {
        $subject = $endpoint->subject;

        return $this->client->subscribe(
            $subject,
            $this->recordingItsFiber(function (NatsMessage $message) use ($subject, $endpoint): void {
                $endpoint->requests++;
                $started = hrtime(true);

                // The observer context costs a header parse (see buildObserverContext)
                // but is only consumed by observers and by error replies (correlation
                // id), so it is resolved lazily and memoized: with no observers and a
                // successful handler it is never built at all (#140), and every
                // consumer on a request shares the single parse.
                $context = null;
                $resolveContext = function () use ($message, $subject, &$context): array {
                    return $context ??= $this->buildObserverContext($message, $subject);
                };

                $this->notifyObservers('request_start', $endpoint, $message, $resolveContext);

                $validatorFailure = null;
                if ($endpoint->schema !== null && $this->requestValidator !== null) {
                    try {
                        $validationError = ($this->requestValidator)($message, $endpoint->schema);
                    } catch (\Throwable $e) {
                        // A validator that throws has not rejected the request, it has failed: the
                        // request is answered as when the handler throws, below. The exception used to
                        // escape into the read that delivered the request, so the requester got no
                        // reply and no error was counted.
                        $validationError = null;
                        $validatorFailure = $e;
                    }

                    if ($validationError !== null) {
                        $duration = (int) max(0, hrtime(true) - $started);
                        $endpoint->errors++;
                        $endpoint->lastError = $validationError;
                        $endpoint->processingTimeNs += $duration;

                        $this->notifyObservers('request_error', $endpoint, $message, $resolveContext, [
                            'code' => 'VALIDATION_ERROR',
                            'error' => $validationError,
                        ]);

                        try {
                            $this->publishResponse(
                                $message->replyTo,
                                $this->errorPayload(
                                    code: 'VALIDATION_ERROR',
                                    message: $validationError,
                                    correlationId: $this->contextCorrelationId($resolveContext()),
                                ),
                                $this->serviceErrorHeaders('400', $validationError),
                            );
                        } catch (\Throwable) {
                            // Schema-rejected traffic is often hostile, and this reply
                            // path is remotely reachable: an encode/publish failure here
                            // must never escape the shared dispatch loop (#97) - it would
                            // abort delivery of buffered frames for every subscription on
                            // the connection. Best effort: the rejection stands unreplied.
                        }

                        // Emit the terminal request_end on the rejection path too, so an
                        // observer that opened a span/timer/gauge on request_start does not
                        // leak it for schema-rejected (often hostile) traffic.
                        $this->notifyObservers('request_end', $endpoint, $message, $resolveContext, [
                            'duration_ns' => $duration,
                        ]);

                        return;
                    }
                }

                $errorHeaders = null;

                try {
                    if ($validatorFailure !== null) {
                        // Handled by the catches below, which answer a handler's failure.
                        throw $validatorFailure;
                    }

                    $response = ($this->handlers[$subject])($message);
                } catch (ServiceError $serviceError) {
                    // The handler (or the request validator) explicitly chose to fail with a custom
                    // code/description (and optional body). Honor it verbatim - this is a deliberate
                    // error reply, not an internal fault, so the chosen detail IS sent to the caller.
                    $endpoint->errors++;
                    $endpoint->lastError = $serviceError->description;
                    $this->notifyObservers('request_error', $endpoint, $message, $resolveContext, [
                        'code' => $serviceError->serviceErrorCode,
                        'error' => $serviceError->description,
                    ]);

                    $response = $serviceError->body ?? $this->errorPayload(
                        code: $serviceError->serviceErrorCode,
                        message: $serviceError->description,
                        correlationId: $this->contextCorrelationId($resolveContext()),
                    );
                    $errorHeaders = $this->serviceErrorHeaders(
                        $serviceError->serviceErrorCode,
                        $serviceError->description,
                    );
                } catch (\Throwable $e) {
                    $endpoint->errors++;
                    $endpoint->lastError = $e->getMessage();
                    $this->notifyObservers('request_error', $endpoint, $message, $resolveContext, [
                        'code' => 'HANDLER_ERROR',
                        'error' => $e->getMessage(),
                    ]);

                    // Do not leak the raw exception text to the (possibly untrusted)
                    // requester: it can disclose internal paths, queries, or secrets. The
                    // requester gets a generic message under the HANDLER_ERROR code; the
                    // real detail stays server-side in lastError and the request_error event.
                    $response = $this->errorPayload(
                        code: 'HANDLER_ERROR',
                        message: 'Internal server error',
                        correlationId: $this->contextCorrelationId($resolveContext()),
                    );
                    $errorHeaders = $this->serviceErrorHeaders('500', 'Internal server error');
                } finally {
                    $duration = (int) max(0, hrtime(true) - $started);
                    $endpoint->processingTimeNs += $duration;

                    $this->notifyObservers('request_end', $endpoint, $message, $resolveContext, [
                        'duration_ns' => $duration,
                    ]);
                }

                if ($response === null) {
                    return;
                }

                try {
                    $this->publishResponse($message->replyTo, $response, $errorHeaders);
                } catch (\JsonException $e) {
                    // The response cannot be JSON-encoded (e.g. a handler returned binary /
                    // non-UTF-8 data, or NAN/INF). A JsonException here would otherwise escape
                    // the shared dispatch loop and abort delivery for every subscription on the
                    // connection (#97). Treat it like an internal fault: record it and reply
                    // with a controlled 500, mirroring the handler-exception path. The error
                    // payload is plain strings, so it always encodes.
                    $endpoint->errors++;
                    $endpoint->lastError = $e->getMessage();
                    $this->notifyObservers('request_error', $endpoint, $message, $resolveContext, [
                        'code' => 'HANDLER_ERROR',
                        'error' => $e->getMessage(),
                    ]);

                    try {
                        $this->publishResponse(
                            $message->replyTo,
                            $this->errorPayload(
                                code: 'HANDLER_ERROR',
                                message: 'Internal server error',
                                correlationId: $this->contextCorrelationId($resolveContext()),
                            ),
                            $this->serviceErrorHeaders('500', 'Internal server error'),
                        );
                    } catch (\Throwable) {
                        // Best effort: never let a reply-publish failure escape the loop.
                    }
                } catch (\Throwable $e) {
                    // Any OTHER reply failure - a connection-level publish error (the
                    // connection dropped between request delivery and the reply), a
                    // header-build failure, ... - previously escaped the subscription
                    // callback into the shared dispatch loop, aborting delivery for every
                    // subscription on the connection (#97). The publish path itself is
                    // broken, so no controlled reply can be attempted either: record the
                    // fault and move on. A request whose HANDLER already errored counted
                    // its one error (and emitted its request_error, with the handler's
                    // own code) above - counting the failed error-reply write again would
                    // let $SRV.STATS report num_errors > num_requests. Only count/emit
                    // here when the handler succeeded ($errorHeaders === null) and the
                    // reply write is the sole fault of the request.
                    $endpoint->lastError = $e->getMessage();
                    if ($errorHeaders === null) {
                        $endpoint->errors++;
                        $this->notifyObservers('request_error', $endpoint, $message, $resolveContext, [
                            'code' => 'HANDLER_ERROR',
                            'error' => $e->getMessage(),
                        ]);
                    }
                }
            }),
            $endpoint->queueGroup,
        )->await();
    }

    /**
     * An endpoint's subscription handler that is listed in {@see $handlerFibers} while it runs.
     *
     * @param \Closure(NatsMessage): void $serve
     * @return \Closure(NatsMessage): void
     */
    private function recordingItsFiber(\Closure $serve): \Closure
    {
        return function (NatsMessage $message) use ($serve): void {
            $fiber = self::currentFiber();
            $this->handlerFibers[$fiber] = true;
            try {
                $serve($message);
            } finally {
                unset($this->handlerFibers[$fiber]);
            }
        };
    }

    /** The object id of the current fiber, or 0 outside of any, where no handler ever runs. */
    private static function currentFiber(): int
    {
        $fiber = \Fiber::getCurrent();

        return $fiber === null ? 0 : spl_object_id($fiber);
    }

    /**
     * Stops the service at once: unsubscribes everything, without waiting for a handler that is running.
     *
     * The requests the client has already received and not yet handed to a handler are discarded: their senders get no
     * reply and time out. {@see drain()} answers them first, and so does {@see run()} when it ends.
     *
     * Called while a {@see start()} is subscribing, it first waits for that start()'s `SUB` writes, then releases
     * everything: once both have ended, the service is stopped and nothing of it is subscribed (#355). A failure of
     * that start() is thrown to the start()'s caller, not by stop(). While a reconnect is in flight, those `SUB` writes
     * first wait for it, within the request timeout ({@see \IDCT\NATS\Connection\NatsOptions::$waitForReconnect}), and
     * stop() waits as long.
     *
     * @return Future<void>
     */
    public function stop(): Future
    {
        return async(function (): void {
            // Before the first await: an addEndpoint() from here on only stores, and one whose SUB is still being
            // written sees the new generation and releases its own sid.
            $this->started = false;
            $this->runGeneration++;
            $this->stopsRunning++;

            try {
                if ($this->starting !== null) {
                    self::awaitTheStart($this->starting);
                }

                foreach ($this->subscriptionSids as $sid) {
                    // unsubscribe() does not throw: on a closed or broken connection it only releases the local state.
                    $this->client->unsubscribe($sid)->await();
                }
            } finally {
                // Always clear state so a subsequent start() can re-subscribe cleanly.
                $this->subscriptionSids = [];
                // Whoever stops the service does not wait: neither does the drain() that ends run() after this.
                $this->leftToTheirDeliveries = [];
                $this->started = false;
                $this->stopsRunning--;
                $this->markDone();
            }
        });
    }

    /**
     * Waits for a start() that a stop() or drain() found subscribing (#355). That start()'s failure is its caller's:
     * the stop does not throw it, and releases what is subscribed.
     *
     * @param Future<void> $starting
     */
    private static function awaitTheStart(Future $starting): void
    {
        try {
            $starting->await();
        } catch (\Throwable) {
            // The start() has rolled back its own subscriptions; its caller gets the failure.
        }
    }

    /**
     * Invokes the done handler exactly once (reset by {@see start()}). Handler exceptions are swallowed
     * so shutdown is not derailed.
     */
    private function markDone(): void
    {
        if ($this->doneFired || $this->doneHandler === null) {
            return;
        }

        $this->doneFired = true;
        try {
            ($this->doneHandler)($this);
        } catch (\Throwable) {
            // A faulty done handler must not break shutdown.
        }
    }

    /**
     * Gracefully drains the service: unsubscribes every endpoint, flushes so the server stops delivering new
     * requests, and returns once every request the client has received by then is answered, the ones queued behind a
     * running handler included. Then the done handler runs. Mirrors nats.go / nats.java micro `Stop()` drain
     * semantics (#51).
     *
     * One limit covers the unsubscribe, the flush and the handlers: the client's request timeout, at least 0.1 s
     * ({@see \IDCT\NATS\Connection\NatsOptions::$requestTimeoutMs}). When the handlers take longer, drain() returns at
     * the limit and they go on with the requests that are left as long as the connection stays open. The client's own
     * {@see NatsClient::drain()} gives them another request timeout; {@see NatsClient::disconnect()} discards them.
     *
     * An endpoint handler may await the drain() of its own service. That call does not wait for the requests queued
     * behind a running handler, since it would wait for itself: it returns after the flush, and they are answered once
     * that handler has returned. The next drain(), also the one that ends {@see run()}, waits for them (#453), unless a
     * {@see stop()} comes first.
     *
     * The handler of another subscription, or of a pull consumer, may await it too, also while the client's own
     * {@see NatsClient::drain()} runs that handler (#453). A request that the client's flush brings only after this
     * drain() has returned is answered by the client's. One case stays: an endpoint handler makes a request of its own,
     * and the read that waits for its reply delivers the message whose handler awaits this drain(). Each then waits for
     * the other until the limit, and the request can time out. Start the drain() there without awaiting it, or cancel
     * run() instead.
     *
     * drain() knows a handler that calls it by its fiber. Called inside an async() that the handler awaits, it cannot
     * tell, and can wait for that handler until the limit.
     *
     * A stop() called meanwhile does not cut the drain short.
     *
     * The flush reads the client's shared connection: a handler of another subscription that throws while
     * it delivers, a full subscription queue or an -ERR the server keeps the connection open for is reported
     * through the error listener, and the flush reads on to its PONG.
     *
     * Called while a {@see start()} is subscribing, it first waits for that start()'s `SUB` writes, then releases and
     * flushes everything, as {@see stop()} does (#355). Like stop(), it waits as long as those writes wait for a
     * reconnect in flight.
     *
     * @return Future<void>
     */
    public function drain(): Future
    {
        // Taken here, in the caller's fiber: the drain itself runs in one of its own.
        $calledByAHandler = isset($this->handlerFibers[self::currentFiber()]);
        $calledByADelivery = $this->client->isDeliveringInThisFiber();

        return async(function () use ($calledByAHandler, $calledByADelivery): void {
            // As in stop(), before the first await.
            $this->started = false;
            $this->runGeneration++;
            $this->stopsRunning++;
            $left = [];

            try {
                if ($this->starting !== null) {
                    self::awaitTheStart($this->starting);
                }

                $sids = [...$this->leftToTheirDeliveries, ...$this->subscriptionSids]; // a stop() meanwhile empties both
                // Referenced, unlike a TimeoutCancellation's timer: a handler that waits for something no watcher of
                // the event loop stands for must not end the loop under the drain, whose limit still has to come.
                $limit = new DeferredCancellation();
                $timer = EventLoop::delay(max(0.1, $this->client->options()->requestTimeoutMs / 1000), static function () use ($limit): void {
                    $limit->cancel();
                });
                $budget = $limit->getCancellation();
                try {
                    $this->client->drainSubscriptions($sids)->await($budget);
                    if ($calledByAHandler) {
                        $left = array_filter($sids, $this->client->isSubscriptionActive(...));
                    } else {
                        $this->awaitTheDeliveries($sids, !$calledByADelivery, $budget);
                    }
                } catch (CancelledException) {
                    // The budget ran out: the deliveries under way go on with what is left, and no later drain() waits
                    // for them again.
                } finally {
                    EventLoop::cancel($timer);
                }
            } finally {
                $this->subscriptionSids = [];
                $this->leftToTheirDeliveries = $left;
                $this->started = false;
                $this->stopsRunning--;
                $this->markDone();
            }
        });
    }

    /**
     * Waits until every request for $sids is answered, for a {@see drain()} whose own flush is over. The delivery that
     * runs a handler also answers what is queued behind it. While the client itself drains, the rest is left to that
     * drain, which may be standing in the very handler that awaits this one, so it is answered here (#453).
     *
     * @param list<int> $sids
     * @param bool $flushToo Whether to wait for the flush of the client's drain() too, which can still bring requests.
     *
     * @throws CancelledException When $budget runs out first.
     */
    private function awaitTheDeliveries(array $sids, bool $flushToo, Cancellation $budget): void
    {
        while ($this->client->isServing($sids, $flushToo)) {
            if ($this->client->state() === ConnectionState::Draining) {
                // In a fiber of its own, so that a handler that takes longer does not hold this wait past the budget.
                async(function () use ($sids): void {
                    foreach ($sids as $sid) {
                        $this->client->deliverWhatIsQueuedFor($sid);
                    }
                })->await($budget);
            }

            delay(0.001, cancellation: $budget);
        }
    }

    /**
     * Starts the service and continuously processes incoming messages.
     *
     * The loop exits when timeout/cancellation is requested, then the service is drained ({@see drain()}): the requests
     * the client has already received are answered before run() returns. So run() can end up to one request timeout after
     * its timeout or cancellation, while requests are waiting or the server does not answer (#447).
     *
     * The loop reads the client's shared connection, so it delivers the messages of every subscription on it.
     * What such a read meets is reported through the error listener and the loop serves on: a handler that
     * throws - any subscription's, one that throws a CancelledException included - with the messages behind
     * it still delivered, a full subscription queue, an -ERR the server keeps the connection open for. Only
     * the loop's own timeout or cancellation, or a connection closed for good, stops it.
     *
     * @param float|null $timeoutSeconds Optional run timeout in seconds.
     * @param Cancellation|null $cancellation Optional external cancellation token.
     * @return Future<void>
     */
    public function run(?float $timeoutSeconds = null, ?Cancellation $cancellation = null): Future
    {
        return async(function () use ($timeoutSeconds, $cancellation): void {
            $this->start()->await();

            $effectiveCancellation = $this->buildRunCancellation($timeoutSeconds, $cancellation);

            try {
                while (true) {
                    if ($effectiveCancellation?->isRequested() ?? false) {
                        break;
                    }

                    try {
                        // Thread the cancellation INTO processIncoming (not just the outer await) so
                        // the underlying socket read is actually bounded and torn down on cancel -
                        // otherwise an idle read is orphaned and leaves the shared connection wedged.
                        // An overflow and a handler that throws while the read delivers - any subscription's on the
                        // connection, the messages behind it still delivered - are reported whatever
                        // slowConsumerErrorsFailOperations and handlerErrorsFailOperations say, and so is an -ERR the
                        // server keeps the connection open for, such as its answer to a SUB beyond the maximum
                        // subscriptions: this loop has no caller to fail, and its catch below would only swallow them.
                        $read = $this->client->readIncomingForOperation($effectiveCancellation, alwaysReport: true)->await($effectiveCancellation);
                        if (!$read->consumedBytes) {
                            // Yield briefly to avoid a tight loop when the transport is idle. A read
                            // that consumed bytes but completed no frame yet (a large request payload
                            // arriving in socket-sized chunks) loops immediately - no idle sleep is
                            // paid per partial chunk (#119).
                            delay(0.01, cancellation: $effectiveCancellation);
                        }
                    } catch (CancelledException) {
                        // The loop's own timeout or cancellation. A handler's CancelledException does not get
                        // here: the read reports it like any other handler failure.
                        break;
                    } catch (\Throwable) {
                        // A connection-level failure. If the connection is unrecoverable (closed for
                        // good), stop instead of busy-spinning forever silently swallowing the error;
                        // otherwise back off - interruptibly - and let reconnect catch up.
                        if ($this->client->state() === ConnectionState::Closed) {
                            break;
                        }

                        try {
                            delay(0.02, cancellation: $effectiveCancellation);
                        } catch (CancelledException) {
                            break;
                        }
                    }
                }
            } finally {
                $this->drain()->await();
            }
        });
    }

    /**
     * Resets endpoint runtime statistics counters.
     */
    public function reset(): void
    {
        foreach ($this->endpoints as $endpoint) {
            $endpoint->requests = 0;
            $endpoint->errors = 0;
            $endpoint->lastError = null;
            $endpoint->processingTimeNs = 0;
        }
    }

    /**
     * Returns current service statistics payload.
     *
     * Each endpoint's `queue_group` is `null` when it has no queue group, and `last_error` is `null`
     * before the endpoint has failed; {@see encodeDiscoveryPayload()} sends `''` for both on the
     * `$SRV.STATS` wire reply (#349). This method itself is unchanged and keeps returning `null` to
     * PHP callers.
     *
     * @return array<string,mixed>
     */
    public function statsSnapshot(): array
    {
        $endpointStats = [];
        foreach ($this->endpoints as $endpoint) {
            $averageProcessingTime = $endpoint->requests > 0
                ? intdiv($endpoint->processingTimeNs, $endpoint->requests)
                : 0;

            $entry = [
                'name' => $endpoint->name,
                'subject' => $endpoint->subject,
                'queue_group' => $endpoint->queueGroup,
                'num_requests' => $endpoint->requests,
                'num_errors' => $endpoint->errors,
                'last_error' => $endpoint->lastError,
                'processing_time' => $endpoint->processingTimeNs,
                'average_processing_time' => $averageProcessingTime,
            ];

            // Merge any custom per-endpoint data from the configured stats supplier (#50). A throwing
            // supplier must not break the discovery response.
            if ($endpoint->statsHandler !== null) {
                try {
                    $entry['data'] = ($endpoint->statsHandler)($endpoint);
                } catch (\Throwable) {
                    // Skip custom data on failure.
                }
            }

            $endpointStats[] = $entry;
        }

        return [
            'type' => 'io.nats.micro.v1.stats_response',
            'name' => $this->name,
            'id' => $this->id,
            'version' => $this->version,
            'started' => $this->startedAt,
            'endpoints' => $endpointStats,
            'metadata' => $this->metadata,
        ];
    }

    /**
     * @return Future<void>
     */
    /**
     * @param array<int, int> $sids Collector for the created subscription SIDs (by reference) so the
     *                              caller can commit or roll them back atomically.
     * @return Future<void>
     */
    private function subscribeDiscovery(array &$sids): Future
    {
        return async(function () use (&$sids): void {
            $subjects = [
                '$SRV.PING',
                '$SRV.PING.' . $this->name,
                '$SRV.PING.' . $this->name . '.' . $this->id,
                '$SRV.INFO',
                '$SRV.INFO.' . $this->name,
                '$SRV.INFO.' . $this->name . '.' . $this->id,
                '$SRV.STATS',
                '$SRV.STATS.' . $this->name,
                '$SRV.STATS.' . $this->name . '.' . $this->id,
                '$SRV.SCHEMA',
                '$SRV.SCHEMA.' . $this->name,
                '$SRV.SCHEMA.' . $this->name . '.' . $this->id,
            ];

            foreach ($subjects as $subject) {
                $sid = $this->client->subscribe($subject, function (NatsMessage $message) use ($subject): void {
                    if ($message->replyTo === null || $message->replyTo === '') {
                        return;
                    }

                    try {
                        $payload = $this->discoveryPayloadForSubject($subject);
                        $this->client->publish($message->replyTo, $this->encodeDiscoveryPayload($payload))->await();
                    } catch (\Throwable) {
                        // A discovery encode/publish failure (e.g. invalid-UTF-8 metadata) must not
                        // escape the shared dispatch loop and abort delivery of buffered frames for
                        // other subscriptions. Best-effort: skip this discovery response.
                    }
                })->await();

                $sids[] = $sid;
            }
        });
    }

    /**
     * @param string|array<string,mixed> $response
     */
    /**
     * @param string|array<string,mixed> $response
     * @param array<string,string>|null $errorHeaders NATS micro error headers (Nats-Service-Error[-Code])
     */
    private function publishResponse(?string $replyTo, string|array $response, ?array $errorHeaders = null): void
    {
        if ($replyTo === null || $replyTo === '') {
            return;
        }

        $body = is_array($response) ? json_encode($response, JSON_THROW_ON_ERROR) : $response;

        // The NATS micro spec signals endpoint failures via reply HEADERS, so a generic client
        // (Go micro, nats CLI) can detect the error without parsing the JSON body.
        if ($errorHeaders !== null && $errorHeaders !== []) {
            $this->client->publishWithHeaders($replyTo, $body, $errorHeaders)->await();

            return;
        }

        $this->client->publish($replyTo, $body)->await();
    }

    /**
     * Builds the micro-spec error reply headers. The description is collapsed to a single line because
     * header values cannot contain CR/LF - a crafted handler/validation message must not break framing.
     *
     * @return array<string,string>
     */
    private function serviceErrorHeaders(string $code, string $message): array
    {
        return [
            'Nats-Service-Error' => trim(preg_replace('/\s+/', ' ', $message) ?? $message),
            // The code is caller-supplied via ServiceError: collapse CR/LF/whitespace exactly like
            // the message, or a crafted code ("400\r\nInjected: x") would make the header build
            // throw from within publishResponse and escape the dispatch loop (the injection itself
            // was already blocked by NatsHeaders' CR/LF validation - but by throwing, not sanely).
            'Nats-Service-Error-Code' => trim(preg_replace('/\s+/', ' ', $code) ?? $code),
        ];
    }

    /**
     * @return array<string,mixed>
     */
    private function errorPayload(string $code, string $message, ?string $correlationId): array
    {
        $payload = [
            'type' => 'io.nats.micro.v1.error',
            'code' => $code,
            'message' => $message,
            'error' => $message,
        ];

        if ($correlationId !== null && $correlationId !== '') {
            $payload['correlation_id'] = $correlationId;
        }

        return $payload;
    }

    /**
     * Builds the per-request observer context, including the correlation id extracted from the
     * request headers. Parsing the header block is the expensive part, so callers resolve this
     * lazily (memoized per request): a no-observer service with a successful handler never
     * invokes it (#140).
     *
     * @return array<string,mixed>
     */
    private function buildObserverContext(NatsMessage $message, string $subject): array
    {
        $headers = NatsHeaders::fromWireBlock($message->rawHeaders);
        $normalizedHeaders = [];

        foreach ($headers as $name => $value) {
            // Cast: a header name that is a decimal integer ("1: x", which any requester can send) is an int
            // key, as PHP stores such array keys, and strtolower() rejected it under strict types: a TypeError
            // thrown out of the endpoint into the read that delivered the request, which went unanswered.
            $normalizedHeaders[strtolower((string) $name)] = $value;
        }

        return [
            'subject' => $subject,
            'reply_to' => $message->replyTo,
            'correlation_id' => $normalizedHeaders['x-request-id']
                ?? $normalizedHeaders['traceparent']
                ?? $normalizedHeaders['nats-msg-id']
                ?? null,
        ];
    }

    /**
     * Notifies registered observers of a request lifecycle event. The base context is passed as
     * a deferred resolver so its header parse only runs when at least one observer will consume
     * it - services without observers skip it entirely (#140).
     *
     * @param callable():array<string,mixed> $resolveContext Memoized base-context resolver.
     * @param array<string,mixed> $extra Event-specific keys; the base context wins on key clashes
     *        (mirrors the previous `$context + [...]` merge, though the key sets are disjoint).
     */
    private function notifyObservers(string $event, ServiceEndpoint $endpoint, NatsMessage $message, callable $resolveContext, array $extra = []): void
    {
        if ($this->observers === []) {
            return;
        }

        $context = $resolveContext() + $extra;

        foreach ($this->observers as $observer) {
            try {
                $observer($event, $endpoint, $message, $context);
            } catch (\Throwable) {
                // Observer failures must not impact service request handling.
            }
        }
    }

    /**
     * Extracts the correlation id from a resolved observer context for error replies. A missing
     * or non-string value yields null so {@see errorPayload()} omits the field, matching the
     * previous inline `is_string(...) ? ... : null` guards.
     *
     * @param array<string,mixed> $context
     */
    private function contextCorrelationId(array $context): ?string
    {
        $correlationId = $context['correlation_id'] ?? null;

        if (!is_string($correlationId)) {
            return null;
        }

        // Header values are raw bytes under requester control: a non-UTF-8 correlation id would
        // make every JSON error reply carrying it throw at encode time (JSON_THROW_ON_ERROR) -
        // a remotely triggerable escape from the dispatch loop. Omit it rather than mangle it.
        return preg_match('//u', $correlationId) === 1 ? $correlationId : null;
    }

    /**
     * Encodes a $SRV discovery payload for the wire, forcing a list `metadata` map (empty or keyed
     * 0, 1, ...) to serialize as a JSON object instead of a list: ADR-32 types `metadata` as
     * `map[string]string`, and `json_encode()` of such an array always emits a JSON list (`[]`,
     * `["x"]`); Go-based consumers (`nats micro ls`, nats.go micro) hard-fail unmarshalling a list
     * into that map - rejecting the ENTIRE discovery response, so the service was invisible to
     * standard tooling whenever metadata was empty (the default, #109) or keyed 0, 1, ... (#299). A
     * non-list array (any other key, including one starting with a NUL byte) already serializes as a
     * JSON object and is left alone: casting it to a stdClass would silently drop a NUL-leading name
     * instead, since json_encode() skips such object properties as private or protected. Applied at
     * the wire boundary only, so {@see statsSnapshot()} keeps returning plain arrays to PHP callers.
     * The ObjectStore twin of this interop class was #109 and #299.
     *
     * Also turns a top-level `description` and, per endpoint, `queue_group` and `last_error` from
     * `null` into `''` when the key is present: ADR-32 types all three as `string`, and async-nats
     * 0.53.0 refuses a JSON `null` there (#349). A missing key is left missing, and every other
     * `null` in the payload (a declared schema, custom stats `data`) is left alone.
     *
     * @param array<string,mixed> $payload
     */
    private function encodeDiscoveryPayload(array $payload): string
    {
        if (array_key_exists('description', $payload) && $payload['description'] === null) {
            $payload['description'] = '';
        }

        if (is_array($payload['metadata'] ?? null) && array_is_list($payload['metadata'])) {
            $payload['metadata'] = (object) $payload['metadata'];
        }

        if (isset($payload['endpoints']) && is_array($payload['endpoints'])) {
            foreach ($payload['endpoints'] as $index => $endpoint) {
                if (is_array($endpoint) && array_key_exists('queue_group', $endpoint) && $endpoint['queue_group'] === null) {
                    $payload['endpoints'][$index]['queue_group'] = '';
                }

                if (is_array($endpoint) && array_key_exists('last_error', $endpoint) && $endpoint['last_error'] === null) {
                    $payload['endpoints'][$index]['last_error'] = '';
                }

                if (is_array($endpoint) && is_array($endpoint['metadata'] ?? null) && array_is_list($endpoint['metadata'])) {
                    $payload['endpoints'][$index]['metadata'] = (object) $endpoint['metadata'];
                }
            }
        }

        return json_encode($payload, JSON_THROW_ON_ERROR);
    }

    /**
     * @return array<string,mixed>
     */
    private function discoveryPayloadForSubject(string $subject): array
    {
        $base = [
            'name' => $this->name,
            'id' => $this->id,
            'version' => $this->version,
            'metadata' => $this->metadata,
        ];

        if (str_starts_with($subject, '$SRV.SCHEMA')) {
            $endpoints = [];
            foreach ($this->endpoints as $endpoint) {
                $entry = [
                    'name' => $endpoint->name,
                    'subject' => $endpoint->subject,
                ];
                if ($endpoint->schema !== null) {
                    $entry['schema'] = $endpoint->schema;
                }
                $endpoints[] = $entry;
            }

            return [
                'type' => 'io.nats.micro.v1.schema_response',
                'endpoints' => $endpoints,
            ] + $base;
        }

        if (str_starts_with($subject, '$SRV.STATS')) {
            return $this->statsSnapshot();
        }

        if (str_starts_with($subject, '$SRV.INFO')) {
            $endpoints = [];
            foreach ($this->endpoints as $endpoint) {
                $entry = [
                    'name' => $endpoint->name,
                    'subject' => $endpoint->subject,
                    'queue_group' => $endpoint->queueGroup,
                    'metadata' => $endpoint->metadata,
                ];

                // Surface the declared endpoint schema via the standard $SRV.INFO verb. ADR-32 stabilizes
                // only PING/INFO/STATS, so a spec-conformant consumer (nats CLI micro, nats.go) never
                // queries the non-spec $SRV.SCHEMA channel; carrying the schema here makes it reachable.
                // Conformant clients ignore the extra field. The $SRV.SCHEMA verb is retained for
                // backward compatibility. (#101)
                if ($endpoint->schema !== null) {
                    $entry['schema'] = $endpoint->schema;
                }

                $endpoints[] = $entry;
            }

            return [
                'type' => 'io.nats.micro.v1.info_response',
                'description' => $this->description,
                'endpoints' => $endpoints,
            ] + $base;
        }

        return [
            'type' => 'io.nats.micro.v1.ping_response',
        ] + $base;
    }

    private function buildRunCancellation(?float $timeoutSeconds, ?Cancellation $cancellation): ?Cancellation
    {
        if ($timeoutSeconds !== null && $timeoutSeconds <= 0) {
            throw new \InvalidArgumentException('Service run timeout must be greater than zero seconds.');
        }

        if ($timeoutSeconds === null) {
            return $cancellation;
        }

        $timeoutCancellation = new TimeoutCancellation($timeoutSeconds);
        if ($cancellation === null) {
            return $timeoutCancellation;
        }

        return new CompositeCancellation($timeoutCancellation, $cancellation);
    }

    /**
     * @param callable(NatsMessage):(string|array<string,mixed>|null)|ServiceEndpointHandlerInterface|class-string<ServiceEndpointHandlerInterface>|object $handler
     * @return callable(NatsMessage):(string|array<string,mixed>|null)
     */
    private function resolveHandler(callable|object|string $handler): callable
    {
        if (is_string($handler) && class_exists($handler)) {
            try {
                $instance = new $handler();
            } catch (\Throwable $e) {
                throw new \InvalidArgumentException(sprintf(
                    'Service endpoint class handler %s could not be instantiated (it must have a no-argument constructor): %s',
                    $handler,
                    $e->getMessage(),
                ), 0, $e);
            }

            if (!$instance instanceof ServiceEndpointHandlerInterface) {
                throw new \InvalidArgumentException(sprintf(
                    'Service endpoint class handler %s must implement %s.',
                    $handler,
                    ServiceEndpointHandlerInterface::class,
                ));
            }

            return static fn(NatsMessage $message): string|array|null => $instance->handle($message);
        }

        if ($handler instanceof ServiceEndpointHandlerInterface) {
            return static fn(NatsMessage $message): string|array|null => $handler->handle($message);
        }

        if (is_callable($handler)) {
            return $handler;
        }

        throw new \InvalidArgumentException(sprintf(
            'Unsupported service endpoint handler of type %s. Expected callable, %s instance, or class-string implementing %s.',
            get_debug_type($handler),
            ServiceEndpointHandlerInterface::class,
            ServiceEndpointHandlerInterface::class,
        ));
    }
}
