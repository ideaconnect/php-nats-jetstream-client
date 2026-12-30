<?php

declare(strict_types=1);

namespace IDCT\NATS\JetStream;

use Amp\Cancellation;
use Amp\CancelledException;
use Amp\CompositeCancellation;
use Amp\DeferredCancellation;
use Amp\Future;
use Amp\TimeoutCancellation;
use IDCT\NATS\Connection\Enum\ConnectionState;
use IDCT\NATS\Core\Inbox;
use IDCT\NATS\Core\NatsClient;
use IDCT\NATS\Core\NatsHeaders;
use IDCT\NATS\Core\NatsMessage;
use IDCT\NATS\Exception\ConnectionException;
use IDCT\NATS\Exception\JetStreamException;
use IDCT\NATS\Exception\NatsException;
use IDCT\NATS\Exception\PermissionViolationException;
use IDCT\NATS\Exception\SubscriptionLimitException;
use IDCT\NATS\Exception\TimeoutException;
use IDCT\NATS\Exception\UnsupportedFeatureException;
use IDCT\NATS\JetStream\Configuration\ConsumerConfiguration;
use IDCT\NATS\JetStream\Configuration\StreamConfiguration;
use IDCT\NATS\JetStream\Consumers\PullConsumerIterator;
use IDCT\NATS\JetStream\Consumers\PullInboxRejection;
use IDCT\NATS\JetStream\Consumers\PullInFlight;
use IDCT\NATS\JetStream\Consumers\PullMessageBuffer;
use IDCT\NATS\JetStream\Consumers\PullOverflow;
use IDCT\NATS\JetStream\Consumers\PullPipelineConfig;
use IDCT\NATS\JetStream\Consumers\PullPipelineControl;
use IDCT\NATS\JetStream\Consumers\PullPipelineDrainParticipant;
use IDCT\NATS\JetStream\Consumers\PullTerminalStatusOutcome;
use IDCT\NATS\JetStream\Enum\NoRespondersCause;
use IDCT\NATS\JetStream\KeyValue\KeyValueBucket;
use IDCT\NATS\JetStream\Models\AccountInfo;
use IDCT\NATS\JetStream\Models\ConsumerInfo;
use IDCT\NATS\JetStream\Models\JsMessageMetadata;
use IDCT\NATS\JetStream\Models\PubAck;
use IDCT\NATS\JetStream\Models\StoredMessage;
use IDCT\NATS\JetStream\Models\StreamInfo;
use IDCT\NATS\JetStream\ObjectStore\ObjectStoreBucket;
use Revolt\EventLoop;

use function Amp\async;
use function Amp\delay;

/**
 * High-level JetStream client for stream, consumer, KV, and Object Store operations.
 */
final class JetStreamContext
{
    /** Time reserved for a shortened pull's terminal response before the local deadline. */
    private const PULL_RESPONSE_MARGIN_NS = 100_000_000;

    /** Idle window (ns) after which the server reaps an ephemeral push consumer with no interest. */
    private const EPHEMERAL_INACTIVE_THRESHOLD_NS = 300_000_000_000; // 5 minutes

    /**
     * The server's err_code (JSConsumerInactiveThresholdExcess) for a consumer whose `inactive_threshold` is above the
     * stream's `consumer_limits.inactive_threshold`.
     *
     * @see https://github.com/nats-io/nats-server/blob/v2.15.4/server/errors.json#L1512-L1521
     */
    private const ERR_CODE_INACTIVE_THRESHOLD_EXCESS = 10153;

    /** Create attempts when recreating an ordered consumer after a gap, before declaring it dead (#114). */
    private const ORDERED_RECREATE_ATTEMPTS = 3;

    /** Base backoff between ordered-consumer recreate attempts, in seconds (#114). */
    private const ORDERED_RECREATE_RETRY_DELAY_S = 0.05;

    /**
     * Default idle_heartbeat (ns) an ordered consumer requests (nats.go ordered.go parity). The
     * missed-heartbeat watchdog fires a recreate when 2 x this elapse with no inbound frame (#113).
     * Overridable per subscription via subscribeOrderedConsumer()'s $idleHeartbeatNs.
     */
    private const ORDERED_IDLE_HEARTBEAT_NS = 5_000_000_000;

    /**
     * How often {@see diagnoseNoResponders()} looks at the connection while its question waits for an answer, in
     * seconds. A server that stays answers within a few milliseconds, before the first look.
     */
    private const NO_RESPONDERS_LOOK_SECONDS = 0.02;

    /**
     * Stop closures for live ordered consumers, keyed by the INITIAL deliver sid each
     * {@see subscribeOrderedConsumer()} call returned. Recreates rotate the actual deliver sid, so
     * the returned sid alone goes stale after the first rotation; the registered closure resolves
     * the CURRENT sid through the consumer's shared watchdog state. Entries are removed by
     * {@see stopOrderedConsumer()} and by the terminal recreate-failure teardown.
     *
     * @var array<int, \Closure(): void>
     */
    private array $orderedStops = [];

    /**
     * The prefix of every JetStream API subject this context sends a request to (#273): `$JS.API.` by default,
     * `$JS.<domain>.API.` for a JetStream domain, or the prefix given directly (an account's import of another
     * account's JetStream API). Resolved by {@see JetStreamApi::resolvePrefix()}.
     */
    private readonly string $apiPrefix;

    /**
     * Creates a JetStream API context bound to a NATS client.
     *
     * @param NatsClient $client Connected NATS client used to issue JetStream API request/reply calls.
     * @param int $publishRetryAttempts Max publish attempts when the JetStream API momentarily has no
     *                                  responder (503). 1 disables retry. Only 503s are retried - a real
     *                                  publish error (precondition mismatch, bad subject) is not.
     * @param int $publishRetryWaitMs Delay between publish retry attempts, in milliseconds.
     * @param string|null $domain JetStream domain to reach (`hub` sends the API requests to `$JS.hub.API.`), as nats.go
     *                            `jetstream.NewWithDomain()` does: the JetStream of a hub seen from a leaf node, or
     *                            the JetStream of a leaf node seen from the hub. Null = no domain.
     * @param string|null $apiPrefix JetStream API prefix to send the API requests to, as nats.go
     *                               `jetstream.NewWithAPIPrefix()` does: the subject an account imports another
     *                               account's `$JS.API.>` under. A trailing `.` is added when missing. Null = the
     *                               default `$JS.API.`. A domain and a prefix together are refused.
     * @throws JetStreamException When the domain or the prefix is invalid, or both are given.
     */
    public function __construct(
        private readonly NatsClient $client,
        private readonly int $publishRetryAttempts = 3,
        private readonly int $publishRetryWaitMs = 250,
        ?string $domain = null,
        ?string $apiPrefix = null,
    ) {
        $this->apiPrefix = JetStreamApi::resolvePrefix($domain, $apiPrefix);
    }

    /**
     * Returns the prefix of the JetStream API subjects this context sends its requests to: `$JS.API.` by default,
     * `$JS.<domain>.API.` for a domain, or the API prefix the context was made with (always ending with `.`).
     */
    public function apiPrefix(): string
    {
        return $this->apiPrefix;
    }

    /**
     * Returns a JetStream API subject (a {@see JetStreamApi} constant, plus its tokens) as this context sends it: the
     * leading `$JS.API.` replaced by the context's {@see apiPrefix()}. The KV and Object Store buckets of the context
     * build their own API requests with it.
     */
    public function apiSubject(string $subject): string
    {
        return JetStreamApi::withPrefix($subject, $this->apiPrefix);
    }

    /**
     * Returns a fluent pull-consumer iterator builder.
     */
    public function pullConsumer(string $stream, string $consumer): PullConsumerIterator
    {
        self::assertValidJsName($stream, 'stream');
        self::assertValidJsName($consumer, 'consumer');

        return new PullConsumerIterator($this, $stream, $consumer);
    }

    /**
     * Starts an atomic (all-or-nothing) publish batch (ADR-50). The target stream must be created with
     * `allow_atomic` enabled. Pass a batch id (1..64 chars) to use your own, or omit it for a
     * generated one.
     *
     * Requires NATS server 2.12+. `commit()` does not read the server version (ADR-44, #272): a
     * batch-incapable server (before 2.12) acknowledges the batch start/commit as plain publishes, and
     * `commit()` detects that from the reply and throws an UnsupportedFeatureException instead of
     * silently storing the batch message-by-message (#130). The start message is stored by then.
     */
    public function batch(?string $batchId = null): BatchPublisher
    {
        if ($batchId !== null && ($batchId === '' || strlen($batchId) > 64)) {
            throw new JetStreamException('Batch id must be between 1 and 64 characters');
        }

        return new BatchPublisher($this->client, $batchId ?? bin2hex(random_bytes(16)));
    }

    /**
     * Starts a fast-ingest batch (ADR-50, NATS server 2.14+): an opt-in, flow-controlled, non-atomic batch publisher
     * for callers who need throughput and accept the gap mode they pick. The target stream must be created with
     * `allow_batched` enabled. publish() and batch() are unchanged.
     *
     * The first add() waits for the server to start the batch; later ones wait only when $maxOutstandingAcks flow
     * acks are outstanding. commit() stores a last message and returns the batch's PubAck; close() ends the batch
     * without one. In gap mode `fail` (the default) the first lost or refused message ends the batch, with every
     * earlier message stored in order; with $continueOnGap the batch goes on and $onError receives each gap and each
     * refused message. In both modes $onError also receives a 503 answering an appended message, a control reply that
     * is not JSON and one of an unknown type, none of which ends the batch. Nothing is checked against the server's
     * INFO version: a server that predates fast ingest stores the first message as a plain publish, and add() then
     * fails with an UnsupportedFeatureException.
     *
     * @param int $flow Ask the server for at most one flow ack every this many messages (1..65535).
     * @param int $maxOutstandingAcks Flow acks that may be outstanding before add() waits (1..3; ADR-50 allows no more).
     * @param bool $continueOnGap Gap mode `ok` instead of `fail`.
     * @param int|null $ackTimeoutMs How long one call waits for the server in all; null = the request timeout.
     * @param (\Closure(\IDCT\NATS\Exception\FastBatchException): void)|null $onError Receives the notices that do not
     *        end the batch, in the fiber of the next add(), commit(), close() or settle(): in gap mode `ok` each gap and
     *        each refused message, in both modes a 503 answering an appended message and an unreadable control reply.
     * @throws JetStreamException When a setting is out of range (nothing is sent).
     */
    public function fastPublisher(
        int $flow = FastPublisher::DEFAULT_FLOW,
        int $maxOutstandingAcks = FastPublisher::DEFAULT_MAX_OUTSTANDING_ACKS,
        bool $continueOnGap = false,
        ?int $ackTimeoutMs = null,
        ?\Closure $onError = null,
    ): FastPublisher {
        return new FastPublisher($this->client, $flow, $maxOutstandingAcks, $continueOnGap, $ackTimeoutMs, $onError);
    }

    /**
     * Retrieves account-wide JetStream metrics and limits.
     *
     * @return Future<AccountInfo>
     */
    public function accountInfo(): Future
    {
        return async(function (): AccountInfo {
            $payload = $this->requestJson($this->apiSubject(JetStreamApi::ACCOUNT_INFO), []);

            return AccountInfo::fromArray($payload);
        });
    }

    /**
     * Lists the names of all KeyValue buckets (the `KV_`-prefixed streams), with the prefix stripped.
     * Mirrors nats.go / nats.java KV bucket discovery (#60).
     *
     * @return Future<list<string>>
     */
    public function keyValueBucketNames(): Future
    {
        return async(function (): array {
            $names = [];
            foreach ($this->streamNames()->await() as $stream) {
                if (str_starts_with($stream, 'KV_')) {
                    $names[] = substr($stream, 3);
                }
            }

            return $names;
        });
    }

    /**
     * Lists the names of all Object Store buckets (the `OBJ_`-prefixed streams), with the prefix
     * stripped. Mirrors nats.go / nats.java Object Store bucket discovery (#60).
     *
     * @return Future<list<string>>
     */
    public function objectStoreBucketNames(): Future
    {
        return async(function (): array {
            $names = [];
            foreach ($this->streamNames()->await() as $stream) {
                if (str_starts_with($stream, 'OBJ_')) {
                    $names[] = substr($stream, 4);
                }
            }

            return $names;
        });
    }

    /**
     * Returns a KeyValue bucket context. The wrapper is an all-readonly value object and cheap to
     * build, so it is constructed per call rather than memoized: a per-name cache on this
     * long-lived context had no eviction (not even deleteBucket()), so a client touching many
     * bucket names (e.g. one per tenant) retained one wrapper per name forever (#133).
     *
     * MIRROR buckets: prefix resolution (write-through to the origin, read prefix) is
     * per-handle. The handle that runs `create(['mirror' => ...])` is resolved automatically; ANY
     * other handle to a mirror bucket - including a fresh `keyValue()` call in the same process -
     * must call {@see KeyValueBucket::bind()} first, or its writes target the mirror's own subject
     * (which no stream ingests) and its reads miss the records the mirror keeps under the origin's subjects.
     */
    public function keyValue(string $bucket): KeyValueBucket
    {
        self::assertValidBucket($bucket);

        return new KeyValueBucket($this->client, $this, $bucket);
    }

    /**
     * Returns an Object Store bucket context. Constructed per call, not memoized - same rationale
     * as {@see keyValue()} (#133).
     *
     * @param int $uploadWindow Number of chunk publishes the handle's put() and putStream() keep in flight, 1 to
     *                          {@see ObjectStoreBucket::MAX_UPLOAD_WINDOW} (64), default
     *                          {@see ObjectStoreBucket::DEFAULT_UPLOAD_WINDOW} (16); any other value is refused here
     *                          with a JetStreamException. Each chunk in flight costs about 4.5 x the chunk size
     *                          (128 KiB) of PHP memory: about 9 MiB at 16 and 36 MiB at 64, measured; for put()
     *                          this comes on top of the object itself. A handle is cheap, so take a second one for a
     *                          large upload: `objectStore('assets', 64)`. See {@see ObjectStoreBucket::__construct()}.
     */
    public function objectStore(string $bucket, int $uploadWindow = ObjectStoreBucket::DEFAULT_UPLOAD_WINDOW): ObjectStoreBucket
    {
        self::assertValidBucket($bucket);

        return new ObjectStoreBucket($this->client, $this, $bucket, uploadWindow: $uploadWindow);
    }

    /**
     * Validates a KV/Object Store bucket name. The name is interpolated into the backing stream name
     * (`KV_<bucket>`/`OBJ_<bucket>`) and subject prefixes (`$KV.<bucket>.>`/`$O.<bucket>.>`), so a name
     * with dots or wildcards would silently mis-scope those subjects; restrict it to the same safe set
     * the official clients use.
     */
    private static function assertValidBucket(string $bucket): void
    {
        if ($bucket === '' || preg_match('/^[A-Za-z0-9_-]+$/', $bucket) !== 1) {
            throw new JetStreamException(
                'Invalid bucket name "' . $bucket . '": only letters, digits, "-" and "_" are allowed',
            );
        }
    }

    /**
     * Validates a stream or consumer (durable) name before it is interpolated into a `$JS.API.*`
     * subject. A subject token separator or wildcard in the name silently changes which API endpoint
     * the request hits: `createConsumer('S', 'a.b')` is routed by the server as the filtered-create
     * form (consumer "a", filter "b"), a lookup/delete of that name hits no API route at all (a
     * misleading 503), and a dotted stream name on the Direct Get path can be routed as
     * `DIRECT.GET.<stream>.<last_by_subject>` and silently return data from a SIBLING stream.
     * Mirrors nats.go `checkStreamName` / `checkConsumerName` (#131).
     */
    private static function assertValidJsName(string $name, string $kind): void
    {
        if ($name === '' || preg_match('/[ \t\r\n.*>\/\\\\]/', $name) === 1) {
            throw new JetStreamException(
                'Invalid ' . $kind . ' name "' . $name . '": must be non-empty and must not contain spaces, tabs, '
                . "'.', '*', '>', '/' or '\\'",
            );
        }
    }

    /**
     * Validates a pull priority-group name: 1..16 characters of [A-Za-z0-9-_/=]. Throws a
     * {@see JetStreamException} labelled with $label (e.g. "Pull group", "priority_groups names") so the
     * message names the offending field. Accepts mixed so array-sourced group values can be checked in
     * one call.
     *
     * @internal Shared validator for setGroup()/pull-request/priority_groups name checks.
     */
    public static function assertValidPriorityGroupName(mixed $group, string $label): void
    {
        if (!is_string($group) || preg_match('/^[A-Za-z0-9\-_\/=]{1,16}$/', $group) !== 1) {
            throw new JetStreamException($label . ' must be 1..16 characters of [A-Za-z0-9-_/=]');
        }
    }

    /**
     * Creates or updates a stream using a minimal configuration payload.
     *
     * Version-gated `$options` (the config fields of {@see FeatureSupport::REQUIREMENTS}, e.g.
     * `allow_msg_ttl` 2.11+, `allow_msg_counter` 2.12+) set to anything but their default fail with an
     * UnsupportedFeatureException when the server's reply does not confirm the field (the returned config
     * lacks it, or the reply carries no config), since an older server drops a field it does not know
     * instead of rejecting it (#266). The request is always sent: the connected server's version decides
     * nothing (ADR-44, #272). A negative `subject_delete_marker_ttl` is invalid rather than off, so it
     * counts as a request for the feature. The same holds for {@see addStream()} and {@see updateStream()}.
     *
     * A stream without subjects of its own (a mirror, or one that only sources) goes out without the `subjects` key,
     * as nats.go sends it, and when the server answers err_code 10058 once more with `"subjects":[]` and nothing else
     * changed (#401, {@see requestStreamCreate()}). So the create of such a stream that exists with the same config
     * succeeds whether the server holds it without the list (after a restart, in a cluster, or made by nats.go or the
     * `nats` CLI) or with the empty list that earlier releases sent, on a server that has not restarted since.
     *
     * @param list<string> $subjects
     * @param array<string,mixed> $options Additional stream config fields.
     * @return Future<StreamInfo>
     */
    public function createStream(string $name, array $subjects, array $options = []): Future
    {
        self::assertValidJsName($name, 'stream');

        return async(function () use ($name, $subjects, $options): StreamInfo {
            // A stream may legitimately have no subjects of its own when it ingests from a mirror or from
            // one or more sources (a pure aggregate/replica stream); only reject empty subjects otherwise.
            $hasMirrorConfig = is_array($options['mirror'] ?? null);
            $hasSourcesConfig = is_array($options['sources'] ?? null) && $options['sources'] !== [];

            if ($subjects === [] && !$hasMirrorConfig && !$hasSourcesConfig) {
                throw new JetStreamException('Stream subjects must not be empty unless mirror or sources configuration is provided');
            }

            $payload = array_merge($options, [
                'name' => $name,
                'subjects' => $subjects,
            ]);

            return $this->requestStreamCreate($name, $payload);
        });
    }

    /**
     * Creates a stream from a typed {@see StreamConfiguration} builder (#53), the discoverable
     * alternative to the array-based {@see createStream()}. A config without subjects is sent as
     * createStream() sends it: without the `subjects` key, and on err_code 10058 once more with
     * `"subjects":[]` (#401).
     *
     * @return Future<StreamInfo>
     */
    public function addStream(StreamConfiguration $config): Future
    {
        self::assertValidJsName($config->name(), 'stream');

        return async(fn(): StreamInfo => $this->requestStreamCreate($config->name(), $config->toArray()));
    }

    /**
     * Updates an existing stream configuration.
     *
     * An empty `subjects` list is left out of the request (#401), with no retry: the server reads both the same way
     * for an update, but it keeps an empty list an update sent in its memory, and a later create of the stream without
     * the key would then need {@see createStream()}'s second request until the server restarts.
     *
     * @param array<string,mixed> $config Full stream config to apply.
     * @return Future<StreamInfo>
     */
    public function updateStream(string $name, array $config): Future
    {
        self::assertValidJsName($name, 'stream');

        return async(function () use ($name, $config): StreamInfo {
            $payload = array_merge($config, ['name' => $name]);
            if (($payload['subjects'] ?? null) === []) {
                unset($payload['subjects']);
            }

            return $this->requestStreamChange($this->apiSubject(JetStreamApi::STREAM_UPDATE_PREFIX) . $name, $name, $payload);
        });
    }

    /**
     * Creates a stream, falling back to an update when it already exists - an idempotent upsert.
     * Mirrors nats.go / nats.java `CreateOrUpdateStream` (#44).
     *
     * @param list<string> $subjects
     * @param array<string,mixed> $options Additional stream config fields.
     * @return Future<StreamInfo>
     */
    public function createOrUpdateStream(string $name, array $subjects, array $options = []): Future
    {
        self::assertValidJsName($name, 'stream');

        return async(function () use ($name, $subjects, $options): StreamInfo {
            try {
                return $this->createStream($name, $subjects, $options)->await();
            } catch (JetStreamException $e) {
                if (!self::isStreamNameInUseError($e)) {
                    throw $e;
                }

                return $this->updateStream($name, array_merge($options, ['subjects' => $subjects]))->await();
            }
        });
    }

    /**
     * Whether a stream-create rejection means "stream name already in use" (err_code 10058), i.e. the
     * stream exists. Falls back to description wording only when the envelope carried no err_code
     * (an old server) - wording changes between server versions (#154).
     */
    private static function isStreamNameInUseError(JetStreamException $e): bool
    {
        if ($e->getErrCode() !== null) {
            return $e->getErrCode() === ApiErrCode::STREAM_NAME_IN_USE;
        }

        return stripos($e->getMessage(), 'already in use') !== false;
    }

    /**
     * Returns the names of all streams (optionally filtered to those carrying a subject), without the
     * full StreamInfo payload. Mirrors nats.go / nats.java `StreamNames` (#35).
     *
     * @param string|null $subjectFilter Optional subject the stream must carry.
     * @return Future<list<string>>
     */
    public function streamNames(?string $subjectFilter = null): Future
    {
        return async(function () use ($subjectFilter): array {
            $body = $subjectFilter !== null && $subjectFilter !== '' ? ['subject' => $subjectFilter] : [];

            return $this->paginateList($this->apiSubject(JetStreamApi::STREAM_NAMES), $body, static function (array $response): array {
                $raw = $response['streams'] ?? null;

                return is_array($raw) ? array_values(array_filter($raw, 'is_string')) : [];
            });
        });
    }

    /**
     * Retrieves stream metadata by name.
     *
     * @return Future<StreamInfo>
     */
    public function getStream(string $name): Future
    {
        self::assertValidJsName($name, 'stream');

        return async(function () use ($name): StreamInfo {
            $response = $this->requestJson($this->apiSubject(JetStreamApi::STREAM_INFO_PREFIX) . $name, []);

            return StreamInfo::fromArray($response);
        });
    }

    /**
     * Deletes a stream and returns operation success.
     *
     * @return Future<bool>
     */
    public function deleteStream(string $name): Future
    {
        self::assertValidJsName($name, 'stream');

        return async(function () use ($name): bool {
            $response = $this->requestJson($this->apiSubject(JetStreamApi::STREAM_DELETE_PREFIX) . $name, []);

            return (bool) ($response['success'] ?? false);
        });
    }

    /**
     * Purges all messages from a stream, optionally filtering by subject or sequence.
     *
     * @param array<string,mixed> $options Optional filter: set 'filter' for subject, 'seq' for up-to sequence.
     * @return Future<array{purged: int}>
     */
    public function purgeStream(string $name, array $options = []): Future
    {
        self::assertValidJsName($name, 'stream');

        return async(function () use ($name, $options): array {
            $response = $this->requestJson($this->apiSubject(JetStreamApi::STREAM_PURGE_PREFIX) . $name, $options);

            return ['purged' => (int) ($response['purged'] ?? 0)];
        });
    }

    /**
     * Lists all streams (with optional subject filter).
     *
     * @param array<string,mixed> $options Optional: 'subject' filter.
     * @return Future<list<StreamInfo>>
     */
    public function listStreams(array $options = []): Future
    {
        return async(function () use ($options): array {
            return $this->paginateList($this->apiSubject(JetStreamApi::STREAM_LIST), $options, static function (array $response): array {
                $raw = $response['streams'] ?? null;
                $arrays = is_array($raw) ? array_values(array_filter($raw, 'is_array')) : [];

                return array_map(static fn(array $stream): StreamInfo => StreamInfo::fromArray($stream), $arrays);
            });
        });
    }

    /**
     * Lists all consumers for a stream.
     *
     * @return Future<list<ConsumerInfo>>
     */
    public function listConsumers(string $stream): Future
    {
        self::assertValidJsName($stream, 'stream');

        return async(function () use ($stream): array {
            return $this->paginateList($this->apiSubject(JetStreamApi::CONSUMER_LIST_PREFIX) . $stream, [], static function (array $response): array {
                $raw = $response['consumers'] ?? null;
                $arrays = is_array($raw) ? array_values(array_filter($raw, 'is_array')) : [];

                return array_map(static fn(array $consumer): ConsumerInfo => ConsumerInfo::fromArray($consumer), $arrays);
            });
        });
    }

    /**
     * Fetches a message from a stream by sequence number.
     *
     * @return Future<NatsMessage>
     */
    public function getStreamMessage(string $stream, int $seq): Future
    {
        self::assertValidJsName($stream, 'stream');

        return async(function () use ($stream, $seq): NatsMessage {
            $response = $this->requestJson(
                $this->apiSubject(JetStreamApi::STREAM_MSG_GET_PREFIX) . $stream,
                ['seq' => $seq],
            );

            return $this->streamMessageFromResponse($response);
        });
    }

    /**
     * Fetches the LAST message stored on a subject via the leader STREAM.MSG.GET API (`last_by_subj`).
     * Unlike {@see directGetLastMessageForSubject()} (Direct Get, requires `allow_direct`), this works
     * on any stream and is served by the leader. Mirrors nats.go / nats.java `GetLastMsgForSubject`
     * (#36). A wildcard subject is rejected; a missing subject surfaces as a 404 JetStreamException.
     *
     * @return Future<NatsMessage>
     */
    public function getLastMessageForSubject(string $stream, string $subject): Future
    {
        self::assertValidJsName($stream, 'stream');

        return async(function () use ($stream, $subject): NatsMessage {
            if ($subject === '' || str_contains($subject, '*') || str_contains($subject, '>')) {
                throw new JetStreamException('getLastMessageForSubject requires a concrete (non-wildcard) subject');
            }

            $response = $this->requestJson(
                $this->apiSubject(JetStreamApi::STREAM_MSG_GET_PREFIX) . $stream,
                ['last_by_subj' => $subject],
            );

            return $this->streamMessageFromResponse($response);
        });
    }

    /**
     * Fetches the FIRST message stored on a subject at or after a stream sequence via the leader
     * STREAM.MSG.GET API (`next_by_subj`, plus `seq` when `$startSequence` is above 0). Works on any
     * stream, without `allow_direct`. Mirrors nats.go `Stream.GetMsg(ctx, seq, WithGetMsgSubject(subject))`
     * and nats.java `getNextMessage(stream, seq, subject)`; the "next" half of #36 (#15).
     *
     * The start sequence itself counts: a message stored at `$startSequence` is returned. The result
     * carries the stored sequence, so a subject is walked by asking again from `$message->sequence + 1`
     * until the server answers 404 (no message found). Unlike {@see getLastMessageForSubject()}, a
     * wildcard subject (`orders.*`, `orders.>`) is accepted. An empty subject is refused before sending
     * (the server would ignore it and answer with the message at the start sequence on any subject), and
     * so is a negative start sequence.
     *
     * @return Future<StoredMessage>
     */
    public function getNextMessageForSubject(string $stream, string $subject, int $startSequence = 0): Future
    {
        self::assertValidJsName($stream, 'stream');

        return async(function () use ($stream, $subject, $startSequence): StoredMessage {
            if ($subject === '') {
                throw new JetStreamException('getNextMessageForSubject requires a non-empty subject');
            }

            if ($startSequence < 0) {
                throw new JetStreamException('getNextMessageForSubject requires a start sequence of 0 or more, got ' . $startSequence);
            }

            $body = ['next_by_subj' => $subject];
            if ($startSequence > 0) {
                $body['seq'] = $startSequence;
            }

            $response = $this->requestJson($this->apiSubject(JetStreamApi::STREAM_MSG_GET_PREFIX) . $stream, $body);
            $message = $this->streamMessageFromResponse($response);

            /** @var array<string,mixed> $stored */
            $stored = is_array($response['message'] ?? null) ? $response['message'] : [];

            return new StoredMessage(
                subject: $message->subject,
                sequence: (int) ($stored['seq'] ?? 0),
                time: (string) ($stored['time'] ?? ''),
                payload: $message->payload,
                rawHeaders: $message->rawHeaders,
            );
        });
    }

    /**
     * Builds a {@see NatsMessage} from a STREAM.MSG.GET response, decoding the base64 body and any
     * stored header block.
     *
     * @param array<string,mixed> $response
     */
    private function streamMessageFromResponse(array $response): NatsMessage
    {
        /** @var array<string,mixed> $msg */
        $msg = is_array($response['message'] ?? null) ? $response['message'] : [];

        // Use a strict false check rather than `?: ''` so a legitimate falsy body such as "0"
        // is preserved instead of being replaced with an empty string.
        $payload = '';
        if (isset($msg['data']) && is_string($msg['data'])) {
            $decoded = base64_decode($msg['data'], true);
            if ($decoded !== false) {
                $payload = $decoded;
            }
        }

        // Stored messages may carry a header block (base64 'hdrs'); preserve it on the message.
        $rawHeaders = null;
        $encodedHeaders = (isset($msg['hdrs']) && is_string($msg['hdrs'])) ? $msg['hdrs'] : '';
        if ($encodedHeaders !== '') {
            $decodedHeaders = base64_decode($encodedHeaders, true);
            if ($decodedHeaders !== false) {
                $rawHeaders = $decodedHeaders;
            }
        }

        return new NatsMessage(
            subject: (string) ($msg['subject'] ?? ''),
            sid: 0,
            replyTo: null,
            payload: $payload,
            rawHeaders: $rawHeaders,
        );
    }

    /**
     * Deletes a single message from a stream by sequence number ($JS.API.STREAM.MSG.DELETE). By default
     * this is a fast delete (the message is removed but its bytes are not overwritten - `no_erase`).
     * Pass `$secureErase = true` for a secure delete that overwrites the message data with random bytes
     * before removal (slower; mirrors nats.go `SecureDeleteMsg` / nats.java `deleteMessage(seq, true)`).
     *
     * @return Future<bool> True when the server confirms the deletion.
     */
    public function deleteMessage(string $stream, int $seq, bool $secureErase = false): Future
    {
        self::assertValidJsName($stream, 'stream');

        return async(function () use ($stream, $seq, $secureErase): bool {
            $body = ['seq' => $seq];
            if (!$secureErase) {
                // Fast delete: keep the stored bytes in place, just unlink the sequence. A secure
                // erase omits this flag so the server overwrites the data before removing it.
                $body['no_erase'] = true;
            }

            $response = $this->requestJson($this->apiSubject(JetStreamApi::STREAM_MSG_DELETE_PREFIX) . $stream, $body);

            return (bool) ($response['success'] ?? false);
        });
    }

    /**
     * Fetches a message from a stream by sequence number using the JetStream Direct Get API
     * ($JS.API.DIRECT.GET), which requires the stream to be created with allow_direct enabled.
     *
     * Unlike getStreamMessage() (which uses the regular $JS.API.STREAM.MSG.GET request/response and
     * is served only by the stream leader), Direct Get can be answered by any stream replica. The
     * server returns the stored message directly: the payload is the message body and the
     * stream/sequence/subject/timestamp travel as Nats-* headers, which are preserved on the
     * returned message's rawHeaders.
     *
     * @return Future<NatsMessage>
     */
    public function directGetStreamMessage(string $stream, int $seq): Future
    {
        self::assertValidJsName($stream, 'stream');

        return $this->directGet($stream, ['seq' => $seq]);
    }

    /**
     * Fetches the last message stored on a subject using the JetStream Direct Get API
     * ($JS.API.DIRECT.GET). Requires the stream to be created with allow_direct enabled. A replica that is
     * a moment behind the leader may answer, so right after a publish the message can be missing (404) or
     * an older one; {@see getLastMessageForSubject()} asks the leader (#429).
     *
     * @return Future<NatsMessage>
     */
    public function directGetLastMessageForSubject(string $stream, string $subject): Future
    {
        self::assertValidJsName($stream, 'stream');

        return $this->directGet($stream, ['last_by_subj' => $subject]);
    }

    /**
     * Issues a Direct Get request and normalizes the direct response (raw body + Nats-* headers)
     * into a NatsMessage, mapping a status header block (e.g. 404 Message Not Found) to a
     * JetStreamException.
     *
     * @param array<string,mixed> $body
     * @return Future<NatsMessage>
     */
    private function directGet(string $stream, array $body): Future
    {
        return async(function () use ($stream, $body): NatsMessage {
            $json = json_encode($body, JSON_THROW_ON_ERROR);

            try {
                $message = $this->client->request($this->apiSubject(JetStreamApi::STREAM_DIRECT_GET_PREFIX) . $stream, $json)->await();
            } catch (JetStreamException $e) {
                throw $e;
            } catch (NatsException $e) {
                // No DIRECT.GET responder => the stream has allow_direct disabled, or the server does
                // not support Direct Get. Surface a clear, catchable 503 so callers can fall back to
                // the leader STREAM.MSG.GET path instead of leaking an opaque no-responders error.
                if (str_contains($e->getMessage(), 'No responders')) {
                    throw new JetStreamException(
                        'JetStream Direct Get is unavailable on stream ' . $stream
                        . ' (enable allow_direct on the stream, or use a server that supports Direct Get)',
                        503,
                        $e,
                    );
                }

                throw $e;
            }

            $headers = NatsHeaders::fromWireBlock($message->rawHeaders);

            // A Direct Get miss (or error) comes back as a status header block with no message body.
            $status = (int) ($headers['Status'] ?? 0);
            if ($status >= 400) {
                $description = (string) ($headers['Description'] ?? 'JetStream direct get error');
                throw new JetStreamException($description, $status);
            }

            // A valid Direct Get hit always carries the message metadata as Nats-* headers. If
            // neither a status nor those headers are present, the reply is not a usable message
            // (e.g. a non-conformant server/proxy); reject it rather than returning a garbage body.
            if (!isset($headers['Nats-Stream']) && !isset($headers['Nats-Sequence'])) {
                throw new JetStreamException('JetStream direct get returned an unrecognized response');
            }

            // The original stored subject travels in the Nats-Subject header; fall back to the reply
            // message subject only if the server omitted it.
            return new NatsMessage(
                subject: $headers['Nats-Subject'] ?? $message->subject,
                sid: 0,
                replyTo: null,
                payload: $message->payload,
                rawHeaders: $message->rawHeaders,
            );
        });
    }

    /**
     * Maximum number of exact subjects packed into one batched Direct Get (`multi_last`) request. A
     * NATS 2.11+ server caps a batched Direct Get at 1024 results and rejects a larger request ("Too
     * Many Results"), so {@see directGetLastForSubjects()} splits longer exact-subject lists into chunks
     * of at most this many subjects - held conservatively below 1024 to leave margin for the
     * end-of-batch marker. Each exact subject matches at most one message, so N subjects yield <= N
     * results and a chunk of this size never trips the cap.
     */
    private const DIRECT_GET_BATCH_MAX_SUBJECTS = 1000;

    /**
     * Bytes reserved below the negotiated `max_payload` for the batched Direct Get request envelope
     * (the `{"multi_last":[...],"batch":<int>}` structural characters plus the `batch` integer) when
     * packing subjects into a chunk, so a full chunk's published request stays within max_payload.
     */
    private const DIRECT_GET_BATCH_ENVELOPE_BYTES = 64;

    /**
     * Fetches the latest message for each of several subjects using batched Direct Get requests (ADR-31
     * `multi_last`), instead of one Direct Get per subject. Requires the stream to be created with
     * `allow_direct` and a server that supports batched Direct Get (NATS 2.11+); on an older server the call
     * fails with the {@see UnsupportedFeatureException} of {@see directGetBatch()}.
     *
     * The exact-subject list is split into chunks bounded by the server's 1024-result cap and by the
     * negotiated `max_payload`, and one batched request is issued per chunk (sequentially): a bucket
     * with more subjects than a single request may carry is enumerated across several requests rather
     * than a single oversized one the server would reject with "Too Many Results". Because each exact
     * subject matches at most one message and lands in exactly one chunk, concatenating the per-chunk
     * replies yields the same result a single (permitted) request would. The common small bucket
     * produces exactly one chunk and one request.
     *
     * @param list<string> $subjects
     * @return Future<list<NatsMessage>>
     */
    public function directGetLastForSubjects(string $stream, array $subjects, int $expiresMs = 5000): Future
    {
        self::assertValidJsName($stream, 'stream');

        return async(function () use ($stream, $subjects, $expiresMs): array {
            if ($subjects === []) {
                return [];
            }

            // This convenience caps `batch` at the number of subjects, which is correct only for exact
            // subjects (one match each). A wildcard filter can match many stored subjects, so capping at
            // the filter count would silently truncate the result - reject it and point to directGetBatch().
            foreach ($subjects as $subject) {
                if (str_contains($subject, '*') || str_contains($subject, '>')) {
                    throw new JetStreamException(
                        'directGetLastForSubjects expects exact subjects; the wildcard "' . $subject
                        . '" would be truncated - use directGetBatch() with an explicit batch size instead',
                    );
                }
            }

            $messages = [];
            foreach ($this->chunkExactSubjectsForBatch($subjects) as $chunk) {
                try {
                    $chunkMessages = $this->directGetBatch(
                        $stream,
                        ['multi_last' => $chunk, 'batch' => count($chunk)],
                        $expiresMs,
                    )->await();
                } catch (JetStreamException $e) {
                    if ($e->getCode() === 404) {
                        // ADR-31: an all-miss multi_last answers with a lone 404 status - "none of
                        // these subjects have a stored message", not an error. A single un-chunked
                        // request would simply have OMITTED them, so a chunk that happens to hold
                        // only absent subjects (deleted/purged/never written) must contribute zero
                        // messages - not throw away every other chunk's already-fetched results.
                        continue;
                    }

                    throw $e;
                }

                foreach ($chunkMessages as $message) {
                    $messages[] = $message;
                }
            }

            return $messages;
        });
    }

    /**
     * Splits an exact-subject list into batched Direct Get chunks bounded by BOTH the server's
     * per-request result cap ({@see DIRECT_GET_BATCH_MAX_SUBJECTS}) AND the negotiated `max_payload`
     * (the `{"multi_last":[...],"batch":N}` request must fit one PUB). Each subject lands in exactly one
     * chunk, so concatenating the chunks' replies reproduces a single request's result. A lone subject
     * whose own encoding already exceeds the payload budget still occupies its own chunk - the resulting
     * request is then rejected by publish()'s max_payload guard, a clear failure rather than silent loss.
     *
     * @param non-empty-list<string> $subjects Non-empty list of exact (wildcard-free) subjects.
     * @return non-empty-list<non-empty-list<string>>
     */
    private function chunkExactSubjectsForBatch(array $subjects): array
    {
        $maxPayload = $this->client->maxPayload();
        // Fall back to the NATS default max_payload (1 MiB) when the server did not advertise one.
        $payloadBudget = ($maxPayload !== null && $maxPayload > 0 ? $maxPayload : 1_048_576)
            - self::DIRECT_GET_BATCH_ENVELOPE_BYTES;
        if ($payloadBudget < 1) {
            $payloadBudget = 1;
        }

        /** @var list<non-empty-list<string>> $chunks */
        $chunks = [];
        /** @var list<string> $current */
        $current = [];
        $currentBytes = 0;
        foreach ($subjects as $subject) {
            // Cost of this subject inside the JSON array, measured with the SAME encoding
            // directGetBatch() serializes the request with (json_encode, default flags): the encoded,
            // quoted, escaped string plus one byte for the separating comma. This must be an exact upper
            // bound, not an approximation - json_encode escapes '/' to '\/' (KV keys legally contain '/'),
            // so strlen + 2 quotes would UNDER-count a slash-bearing subject and let a chunk overflow
            // max_payload. Encoding each subject the way it will actually be sent captures every escape.
            $entryBytes = strlen(json_encode($subject, JSON_THROW_ON_ERROR)) + 1;
            if ($current !== []
                && (count($current) >= self::DIRECT_GET_BATCH_MAX_SUBJECTS
                    || $currentBytes + $entryBytes > $payloadBudget)
            ) {
                $chunks[] = $current;
                $current = [];
                $currentBytes = 0;
            }

            $current[] = $subject;
            $currentBytes += $entryBytes;
        }

        $chunks[] = $current;

        return $chunks;
    }

    /**
     * Issues a batched / multi Direct Get request (ADR-31) and collects the multi-response stream into
     * a list of messages. The server streams one reply per matched message to a private inbox,
     * terminated by an end-of-batch marker (a 204 status, or a final message carrying
     * `Nats-Num-Pending: 0`). A no-progress interval of `$expiresMs + 1000` ms starts before inbox
     * setup and covers reconnect and SUB/PUB backpressure. Each reply renews it, including replies
     * dispatched by another reader while publication is pending; an incomplete batch stalls with an error.
     *
     * A request whose publish the server refuses for lack of permission (-ERR 'Permissions Violation for Publish to
     * "$JS.API.DIRECT.GET.<stream>"') fails at once with a {@see PermissionViolationException} naming that subject,
     * which is not a JetStreamException, instead of stalling out its no-progress interval (#260); KV
     * {@see KeyValueBucket::getAll()} and Object Store {@see ObjectStoreBucket::list()}, which read through it, fail the
     * same way and take neither of their fallbacks, which catch an {@see UnsupportedFeatureException} and a 503. A
     * call that has received a reply is not refused: the reply shows that its own publish got through, so the -ERR
     * answered another publish to the subject, and the call goes on to its end-of-batch marker or its stall. Replies
     * that came ahead of the -ERR and another fiber's read had not delivered yet are delivered first, and an
     * end-of-batch marker or an error status among them decides as it would without the -ERR. The -ERR names the
     * subject and not the request, so one left unread from an earlier refused publish to the subject refuses the call
     * too (#258), and one for a subject the account maps to another one (#259), which names the mapped subject,
     * refuses nothing: the call stalls as one nothing answers.
     *
     * Requires NATS server 2.11+ and a stream created with `allow_direct`. A server without batched Direct
     * Get is told by its reply, not by its version (ADR-31, ADR-44, #272): it answers a `multi_last` request
     * with `408 Empty Request`, and any other batch request (`batch` > 0) with a single message that lacks the
     * `Nats-Num-Pending` header every message of a batch carries. Either fails the call at once with an
     * {@see UnsupportedFeatureException} for the feature `direct_get_batch` (code 408 or 0), instead of a
     * stall or a one-message result.
     *
     * @param array<string,mixed> $body Direct Get batch request body (e.g. `batch`, `multi_last`, `seq`, `up_to_seq`).
     * @return Future<list<NatsMessage>>
     */
    public function directGetBatch(string $stream, array $body, int $expiresMs = 5000): Future
    {
        self::assertValidJsName($stream, 'stream');

        return async(function () use ($stream, $body, $expiresMs): array {
            if ($expiresMs <= 0) {
                throw new JetStreamException('Direct Get batch expiresMs must be greater than zero');
            }

            // NOTE: chunkExactSubjectsForBatch() sizes each subject's contribution to a `multi_last`
            // request with this exact call (json_encode, default flags) to keep a chunk within
            // max_payload. Keep the flags here and there identical - adding e.g. JSON_UNESCAPED_SLASHES
            // to one but not the other would make that budget under-count and let a chunk overflow.
            $json = json_encode($body, JSON_THROW_ON_ERROR);
            $subject = $this->apiSubject(JetStreamApi::STREAM_DIRECT_GET_PREFIX) . $stream;
            $inbox = Inbox::generate($this->client->options()->inboxPrefix . '.JS.DGET');

            $budget = new BatchReadBudget($expiresMs + 1000, rolling: true);
            $finished = new DeferredCancellation();
            $sendBudget = new CompositeCancellation($budget->cancellation(), $finished->getCancellation());

            $messages = [];
            $done = false;
            /** @var array{code:int,description:string}|null $error */
            $error = null;
            /** @var string|null $inboxRejection The -ERR the server rejected the inbox with, when it did (#175). */
            $inboxRejection = null;
            $operation = sprintf('Direct Get batch for stream "%s"', $stream);
            // Whether the server's reply shows that it does not serve batched Direct Get (ADR-31, #272): the reply,
            // not the server's version, tells (ADR-44).
            $unbatched = false;
            $asksForMultiLast = is_array($body['multi_last'] ?? null) && $body['multi_last'] !== [];
            $batchSize = $body['batch'] ?? null;
            $asksForBatch = $asksForMultiLast || (is_int($batchSize) && $batchSize > 0);

            // Guarded (#175): a 'maximum subscriptions exceeded' -ERR read before the server is known to hold the
            // inbox - by this fiber's read or any other's, the heartbeat's say - records the rejection here and
            // ends the read below, so that the call fails at once instead of waiting out its stall interval.
            $onReply = static function (NatsMessage $msg) use (&$messages, &$done, &$error, &$unbatched, $asksForMultiLast, $asksForBatch, $budget, $finished): void {
                $budget->touch();
                $headers = NatsHeaders::fromWireBlock($msg->rawHeaders);
                $status = (int) ($headers['Status'] ?? 0);

                // End-of-batch marker (204), with no payload - the stream is complete.
                if ($status === 204) {
                    $done = true;
                    $finished->cancel();

                    return;
                }

                if ($status >= 400) {
                    $description = trim((string) ($headers['Description'] ?? ''));
                    // A server without batched Direct Get (before 2.11) does not read `multi_last`, so it finds the
                    // request empty. A 2.11+ server answers such a request with its messages, or with a 404 when
                    // none of the subjects holds one.
                    $unbatched = $asksForMultiLast && $status === 408 && $description === 'Empty Request';
                    $error = ['code' => $status, 'description' => $description];
                    $done = true;
                    $finished->cancel();

                    return;
                }

                // A server without batched Direct Get answers a batch request with one message and nothing after it,
                // and that message lacks the Nats-Num-Pending header every message of a batch carries (ADR-31). The
                // read ends here instead of waiting out its stall interval.
                if ($asksForBatch && $messages === [] && !isset($headers['Nats-Num-Pending'])) {
                    $unbatched = true;
                    $done = true;
                    $finished->cancel();

                    return;
                }

                $messages[] = new NatsMessage(
                    subject: $headers['Nats-Subject'] ?? $msg->subject,
                    sid: 0,
                    replyTo: null,
                    payload: $msg->payload,
                    rawHeaders: $msg->rawHeaders,
                );

                // Some server versions mark the final data message with Nats-Num-Pending: 0 rather than
                // a separate 204; treat that as completion too.
                if (($headers['Nats-Num-Pending'] ?? null) === '0') {
                    $done = true;
                    $finished->cancel();
                }
            };
            $onRejected = static function (string $serverError) use (&$inboxRejection, $finished): void {
                $inboxRejection ??= $serverError;
                $finished->cancel();
            };

            try {
                try {
                    $sid = $this->client->subscribeGuarded($inbox, $onReply, $onRejected, $budget->cancellation())->await();
                } catch (TimeoutException $e) {
                    $this->throwIfInboxRejected($operation, $inbox, $inboxRejection, $e);

                    throw $this->directGetStall($stream, $expiresMs, count($messages), $e);
                } catch (ConnectionException $e) {
                    // The SUB write failed, and the new server rejected the reconnect's replay of the SUB: the replay
                    // recorded the rejection, and the subscribe reports it. Said in this call's terms.
                    $this->throwIfInboxRejected($operation, $inbox, $inboxRejection, $e);

                    throw $e;
                }
                // Slow-consumer exemption (#118/#120 twin): a batch reply burst can exceed the per-sub
                // pending cap within ONE read chunk (readIncoming enqueues every frame of a chunk before
                // draining), and a dropped Direct Get reply is never redelivered - the 204 end-of-batch
                // marker still arrives, so the call would return a TRUNCATED result presented as complete.
                // Memory stays bounded by the requested batch size.
                $this->client->markSubscriptionUnbounded($sid);
                // Watched before the request is published (#260): nats-server answers a Direct Get the connection's user
                // may not publish with -ERR 'Permissions Violation for Publish to "<subject>"' and keeps the connection
                // open, so no reply can come for it. Whichever fiber's read meets the -ERR records it and ends this
                // call's read, and the call fails at once instead of stalling out its no-progress interval. The refusal
                // also cancels $finished, so that a call still waiting for its PUB to complete - the bytes on the wire,
                // the writer not resumed yet - stops waiting too, as a pull fetch does.
                $this->client->watchPublishRefusal($sid, $subject, static function () use ($finished): void {
                    $finished->cancel();
                });

                try {
                    // Rejected while this fiber waited for the SUB write: no request is sent on a dead inbox.
                    $this->throwIfInboxRejected($operation, $inbox, $inboxRejection);

                    try {
                        $this->client->publishWithin(
                            $subject,
                            static function () use (&$done, &$messages, $json): ?string {
                                return $done || $messages !== [] ? null : $json;
                            },
                            $inbox,
                            $sid,
                            $sendBudget,
                            function () use ($operation, $inbox, &$inboxRejection): void {
                                $this->throwIfInboxRejected($operation, $inbox, $inboxRejection);
                            },
                        )->await();
                    } catch (TimeoutException $e) {
                        $this->throwIfInboxRejected($operation, $inbox, $inboxRejection, $e);
                        // A refusal cancels the wait for the publish through $finished: it is settled below, once what
                        // is queued for the inbox has been delivered, and is no stall.
                        if (!$done && $this->client->publishRefusalOf($sid) === null) {
                            throw $this->directGetStall($stream, $expiresMs, count($messages), $e);
                        }
                    }

                    // Progress-based bound: reset the stall clock on each batch frame, so a healthy-but-slow
                    // batch that keeps making progress is never failed - only a server that makes NO
                    // progress for the whole interval throws (mirrors #153's missed-heartbeat approach).
                    // Each wait's cancellation cancels the underlying socket read so a silent server cannot
                    // hang the batch indefinitely.

                    while (!$done) {
                        // The inbox was rejected, by an -ERR another fiber's read met: no reply can come on it (#175).
                        $this->throwIfInboxRejected($operation, $inbox, $inboxRejection);

                        // An -ERR refused a publish to the request's subject (#260). What another fiber's read queued for
                        // the inbox ahead of it and has not delivered yet is delivered first, as for a pull fetch, and an
                        // end-of-batch marker or an error status there decides as it would without the -ERR. With no reply
                        // the request is refused, whichever publish the -ERR answered, and the call fails below. A reply
                        // shows that this call's own publish got through, and the call publishes once: the -ERR answered
                        // another publish to the subject, so the call goes on to its end-of-batch marker or its stall, and
                        // no later -ERR for the subject refuses it (as for requestMany(), #258). A refusal for a
                        // subject the account maps to another one (#259) names the mapped subject and is not
                        // recorded: the call stalls as one nothing answers.
                        if ($this->client->publishRefusalOf($sid) !== null) {
                            $this->client->deliverWhatIsQueuedFor($sid);
                            // An end-of-batch marker or an error status delivered here decides below, as after the loop.
                            if ($messages === []) {
                                break;
                            }

                            $this->client->unwatchPublishRefusal($sid);

                            continue;
                        }

                        if ($budget->remainingNs() === 0 || $budget->cancellation()->isRequested()) {
                            throw $this->directGetStall($stream, $expiresMs, count($messages));
                        }

                        $waitCancellation = $budget->cancellation();
                        try {
                            $read = $this->client->readIncomingForOperation($waitCancellation, $sid)->await();
                            // The read ends when the inbox is dropped, with the rejection recorded: fail now, not after
                            // the idle pause (#175).
                            $this->throwIfInboxRejected($operation, $inbox, $inboxRejection);

                            if (!$read->consumedBytes) {
                                // Only a genuinely idle read yields 1 ms; a read that consumed bytes but
                                // completed no frame yet (a chunked batch payload) loops immediately so the
                                // rest of the payload already buffered is drained without an idle sleep (#119).
                                delay(0.001, cancellation: $waitCancellation);
                            }
                        } catch (CancelledException) {
                            // This wait segment ended; loop around to re-evaluate the stall deadline.
                        }

                    }
                } finally {
                    $refusal = $this->client->publishRefusalOf($sid);
                    $this->client->unwatchPublishRefusal($sid);
                    // Once the server has refused the request, the call does not wait for its UNSUB's write to complete:
                    // it finishes in the background, and the refusal, which cancelled $finished, ends the wait at once.
                    $this->client->releaseSubscriptionWithin($sid, $refusal === null ? $budget->cancellation() : $finished->getCancellation())->await();
                }

                if ($unbatched) {
                    throw $this->batchedDirectGetUnsupported($stream, $error);
                }

                if ($error !== null) {
                    throw new JetStreamException(
                        $error['description'] !== '' ? $error['description'] : 'JetStream direct get batch error',
                        $error['code'],
                    );
                }

                // The loop ends before the end-of-batch marker only on a refusal of a call that has received nothing.
                if (!$done && $refusal !== null) {
                    throw $this->publishRefusedException('Direct Get batch request', $subject, $refusal);
                }

                return $messages;
            } finally {
                $budget->stop();
            }
        });
    }

    /**
     * Creates or updates a durable consumer for a stream.
     *
     * Version-gated `$options`: `filter_subjects` requires NATS 2.10+, `priority_groups`/
     * `priority_policy`/`pause_until` require 2.11+. When the server's reply does not confirm such a
     * field (the returned config lacks it, or the reply carries no config; an older server drops the
     * field, #266), the call fails with an UnsupportedFeatureException. On nats-server 2.9, which does
     * not know `filter_subjects` at all, a `filter_subjects` request combined with `deliver_policy:
     * last_per_subject` is refused by the server itself with the same wording a filterless request gets
     * (err_code 10094), before the reply check can run; that refusal is mapped to the same exception too
     * (#371). The request is always sent: the connected server's version decides nothing (ADR-44, #272).
     * `pause_until` on an existing consumer is
     * special: a create-or-update never changes a consumer's pause, so the server echoes back the
     * consumer's own pause instead of the one just sent. The call then fails when that consumer has no
     * pause, and succeeds (keeping the old pause) when it has one. Change a pause with
     * {@see pauseConsumer()}/{@see resumeConsumer()}.
     *
     * @param array<string,mixed> $options Additional consumer config fields (max_deliver, ack_wait, etc.).
     * @return Future<ConsumerInfo>
     */
    public function createConsumer(string $stream, string $consumer, ?string $filterSubject = null, array $options = []): Future
    {
        self::assertValidJsName($stream, 'stream');
        self::assertValidJsName($consumer, 'consumer');

        return async(function () use ($stream, $consumer, $filterSubject, $options): ConsumerInfo {
            $config = $this->applyDefaultAckPolicy($options);
            $config['durable_name'] = $consumer;
            $config = $this->applyFilterSubjects($config, $filterSubject);
            $this->assertValidPriorityConfig($config);

            return $this->requestConsumerChange(
                $this->apiSubject(JetStreamApi::CONSUMER_CREATE_PREFIX) . $stream . '.' . $consumer,
                $stream,
                $config,
            );
        });
    }

    /**
     * Creates a consumer from a typed {@see ConsumerConfiguration} builder (#54), the discoverable
     * alternative to the array-based {@see createConsumer()}. A durable name on the config makes the
     * consumer durable; omit it for an ephemeral consumer.
     *
     * @return Future<ConsumerInfo>
     */
    public function addConsumer(string $stream, ConsumerConfiguration $config): Future
    {
        self::assertValidJsName($stream, 'stream');
        if ($config->getName() !== null) {
            self::assertValidJsName($config->getName(), 'consumer');
        }

        return async(function () use ($stream, $config): ConsumerInfo {
            $name = $config->getName();
            $subject = $this->apiSubject(JetStreamApi::CONSUMER_CREATE_PREFIX) . $stream . ($name !== null ? '.' . $name : '');

            return $this->requestConsumerChange($subject, $stream, $config->toArray());
        });
    }

    /**
     * Creates or updates a durable consumer (idempotent upsert). The JetStream CONSUMER.CREATE API is
     * itself create-or-update on modern servers, so this is equivalent to {@see createConsumer()} but
     * named to document the upsert intent. Mirrors nats.go / nats.java `CreateOrUpdateConsumer` (#44).
     *
     * @param array<string,mixed> $options Additional consumer config fields.
     * @return Future<ConsumerInfo>
     */
    public function addOrUpdateConsumer(string $stream, string $consumer, ?string $filterSubject = null, array $options = []): Future
    {
        self::assertValidJsName($stream, 'stream');
        self::assertValidJsName($consumer, 'consumer');

        return $this->createConsumer($stream, $consumer, $filterSubject, $options);
    }

    /**
     * Returns the names of all consumers on a stream, without the full ConsumerInfo payload.
     * Mirrors nats.go / nats.java `ConsumerNames` (#35).
     *
     * @return Future<list<string>>
     */
    public function consumerNames(string $stream): Future
    {
        self::assertValidJsName($stream, 'stream');

        return async(function () use ($stream): array {
            return $this->paginateList($this->apiSubject(JetStreamApi::CONSUMER_NAMES_PREFIX) . $stream, [], static function (array $response): array {
                $raw = $response['consumers'] ?? null;

                return is_array($raw) ? array_values(array_filter($raw, 'is_string')) : [];
            });
        });
    }

    /**
     * Creates an ephemeral pull consumer.
     *
     * @param array<string,mixed> $options Additional consumer config fields.
     * @return Future<ConsumerInfo>
     */
    public function createEphemeralConsumer(string $stream, ?string $filterSubject = null, array $options = []): Future
    {
        self::assertValidJsName($stream, 'stream');

        return async(function () use ($stream, $filterSubject, $options): ConsumerInfo {
            $config = $this->applyDefaultAckPolicy($options);
            $config = $this->applyFilterSubjects($config, $filterSubject);
            $this->assertValidPriorityConfig($config);

            return $this->requestConsumerChange($this->apiSubject(JetStreamApi::CONSUMER_CREATE_PREFIX) . $stream, $stream, $config);
        });
    }

    /**
     * Creates or updates a durable push consumer.
     *
     * @param array<string,mixed> $options Additional consumer config fields.
     * @return Future<ConsumerInfo>
     */
    public function createPushConsumer(
        string $stream,
        string $consumer,
        string $deliverSubject,
        ?string $filterSubject = null,
        array $options = [],
    ): Future {
        self::assertValidJsName($stream, 'stream');
        self::assertValidJsName($consumer, 'consumer');

        return async(function () use ($stream, $consumer, $deliverSubject, $filterSubject, $options): ConsumerInfo {
            $config = $this->applyDefaultAckPolicy($options);
            $config['durable_name'] = $consumer;
            $config['deliver_subject'] = $deliverSubject;
            $config = $this->applyFilterSubjects($config, $filterSubject);

            return $this->requestConsumerChange(
                $this->apiSubject(JetStreamApi::CONSUMER_CREATE_PREFIX) . $stream . '.' . $consumer,
                $stream,
                $config,
            );
        });
    }

    /**
     * Creates an ephemeral push consumer.
     *
     * Without an `inactive_threshold` in the options the consumer gets 5 minutes, or the stream's
     * `consumer_limits.inactive_threshold` when that is lower. A threshold given in the options is sent as it is.
     *
     * With `ack_policy: none` and no `max_ack_pending` in the options the client sends -1, because the stream's
     * `consumer_limits.max_ack_pending` would otherwise make the server refuse the consumer. A `max_ack_pending`
     * given in the options is sent as it is.
     *
     * @param array<string,mixed> $options Additional consumer config fields.
     * @return Future<ConsumerInfo>
     */
    public function createEphemeralPushConsumer(
        string $stream,
        string $deliverSubject,
        ?string $filterSubject = null,
        array $options = [],
    ): Future {
        self::assertValidJsName($stream, 'stream');

        return async(function () use ($stream, $deliverSubject, $filterSubject, $options): ConsumerInfo {
            $config = $this->applyDefaultAckPolicy($options);
            $config['deliver_subject'] = $deliverSubject;
            $config = $this->applyFilterSubjects($config, $filterSubject);
            $subject = $this->apiSubject(JetStreamApi::CONSUMER_CREATE_PREFIX) . $stream;

            // A stream's `consumer_limits.max_ack_pending` becomes the value of a consumer that names none, and the
            // server then refuses a push consumer without acks for having one (err_code 10082). -1 names no limit.
            // Only without acks: a consumer with acks would run without the stream's limit.
            if ($config['ack_policy'] === 'none' && !array_key_exists('max_ack_pending', $config)) {
                $config['max_ack_pending'] = -1;
            }

            if (array_key_exists('inactive_threshold', $config)) {
                return $this->requestConsumerChange($subject, $stream, $config);
            }

            // Have the server reap this ephemeral consumer once it has no interest (e.g. after the
            // caller unsubscribes, or an ordered consumer is recreated/abandoned), so long-running
            // apps that re-subscribe do not leak server-side consumers. An active subscription keeps
            // it alive.
            try {
                return $this->requestConsumerChange(
                    $subject,
                    $stream,
                    $config + ['inactive_threshold' => self::EPHEMERAL_INACTIVE_THRESHOLD_NS],
                );
            } catch (JetStreamException $refused) {
                if ($refused->getErrCode() !== self::ERR_CODE_INACTIVE_THRESHOLD_EXCESS) {
                    throw $refused;
                }

                // The stream's limit is lower than ours: a consumer that names no threshold gets the limit.
                return $this->requestConsumerChange($subject, $stream, $config);
            }
        });
    }

    /**
     * Creates a durable push consumer and subscribes with JetStream control-frame handling.
     *
     * @param callable(NatsMessage):void $handler
     * @param array<string,mixed> $consumerOptions Additional consumer config fields.
     * @return Future<int>
     */
    public function subscribePushConsumer(
        string $stream,
        string $consumer,
        callable $handler,
        ?string $deliverSubject = null,
        ?string $filterSubject = null,
        array $consumerOptions = [],
    ): Future {
        self::assertValidJsName($stream, 'stream');
        self::assertValidJsName($consumer, 'consumer');

        return async(function () use ($stream, $consumer, $handler, $deliverSubject, $filterSubject, $consumerOptions): int {
            $deliver = $deliverSubject ?? Inbox::generate($this->client->options()->inboxPrefix . '.JS.PUSH');

            $this->createPushConsumer($stream, $consumer, $deliver, $filterSubject, $consumerOptions)->await();

            // When the caller asked for idle heartbeats, guard the subscription: two silent intervals
            // mean the caller-owned consumer stopped delivering (reaped/deleted/interest lost). The
            // library cannot recreate a consumer it does not own, so it surfaces the stall (#113).
            $idleHeartbeatNs = self::idleHeartbeatOf($consumerOptions);
            $state = $idleHeartbeatNs !== null ? $this->pushWatchdogState($stream, sprintf('"%s"', $consumer)) : null;
            $consumerLabel = sprintf('"%s"', $consumer);

            $sid = $this->client->subscribe($deliver, $this->callerOwnedPushDispatch($handler, $state, $stream, $consumerLabel))->await();

            if ($state !== null) {
                $this->armHeartbeatWatchdog($sid, $idleHeartbeatNs, $state);
            }

            return $sid;
        });
    }

    /**
     * Builds the caller-owned push dispatch wrapper shared by the durable and ephemeral push
     * subscriptions: watchdog touch, control-frame interception with terminal-status surfacing
     * (#121), ADR-9 heartbeat GAP detection, and data dispatch with delivered-sequence tracking.
     *
     * The gap check: an idle heartbeat carries `Nats-Last-Consumer`, the consumer sequence the
     * server last DELIVERED. If it is ahead of what this client actually dispatched, deliveries
     * were missed (an interest gap around a resubscribe window, or local slow-consumer drops) -
     * and with `ack_policy: none` or `max_deliver: 1` nothing will ever redeliver them, so the
     * heartbeats-keep-flowing case defeated the #113 total-silence watchdog and the loss was
     * PERMANENT and invisible. Surfaced once per gap episode via the error listener + logger
     * (nats.go ErrConsumerSequenceMismatch parity); a delivery that advances the local sequence
     * re-arms the signal. A sequence REGRESSION (heartbeat or delivery below the tracked max)
     * means the consumer was replaced server-side (delete + recreate resets cseq to 1 - within
     * one instance cseq only advances, and redeliveries get fresh cseqs) or reset (ADR-60
     * `$JS.API.CONSUMER.RESET`, by this client's {@see resetConsumer()} or by another one: cseq
     * starts again at 1 too), so the tracker REBASES to the new numbering instead of masking its
     * real gaps behind the stale high-water mark (2nd-round review; nats.go fires on any
     * ldseq != dseq). Delivery goes on either way.
     *
     * @param callable(NatsMessage):void $handler
     * @return \Closure(NatsMessage):void
     */
    private function callerOwnedPushDispatch(callable $handler, ?HeartbeatWatchdogState $state, string $stream, string $consumerLabel): \Closure
    {
        $deliveredConsumerSeq = 0;
        // The gap check is armed only once a delivery has fixed a SESSION baseline (nats.go
        // checkForSequenceMismatch's empty-cmeta early return): subscribePushConsumer() upserts,
        // so re-attaching to a durable with delivery history would otherwise see its very first
        // idle heartbeat report Nats-Last-Consumer > 0 and false-alarm "missed deliveries" for
        // traffic that reached a PREVIOUS session.
        $sawDeliveryThisSession = false;
        $gapSignaled = false;

        return function (NatsMessage $message) use ($handler, $state, $stream, $consumerLabel, &$deliveredConsumerSeq, &$sawDeliveryThisSession, &$gapSignaled): void {
            $state?->touch();

            if ($this->handlePushControlMessage($message, $controlHeaders)) {
                $headers = $controlHeaders ?? [];
                $status = (int) ($headers['Status'] ?? 0);

                if ($status === 100) {
                    $lastDelivered = $this->heartbeatLastConsumerSeq($headers);
                    if ($sawDeliveryThisSession && $lastDelivered !== null) {
                        if ($lastDelivered > $deliveredConsumerSeq && !$gapSignaled) {
                            $gapSignaled = true;
                            $this->emitClientError(new JetStreamException(sprintf(
                                'Push consumer %s on stream "%s": consumer sequence mismatch - the server has delivered up to sequence %d but only %d reached this client; the missed deliveries will not be redelivered on an ack-none/max_deliver=1 consumer (ADR-9)',
                                $consumerLabel,
                                $stream,
                                $lastDelivered,
                                $deliveredConsumerSeq,
                            )));
                        } elseif ($lastDelivered < $deliveredConsumerSeq) {
                            // The reported last-delivered cseq REGRESSED below this session's max:
                            // the consumer was replaced server-side (see the docblock). Surface the
                            // mismatch once - the rebase itself ends the episode (the next report of
                            // this instance is >= the rebased value) - and re-arm the gap signal so
                            // a real gap in the NEW instance is reported against ITS numbering.
                            $this->emitClientError(new JetStreamException(sprintf(
                                'Push consumer %s on stream "%s": consumer sequence mismatch - the server reports last delivered sequence %d below the %d already seen this session; the consumer appears to have been replaced or reset (sequence regressed), rebasing gap detection to the new instance (ADR-9)',
                                $consumerLabel,
                                $stream,
                                $lastDelivered,
                                $deliveredConsumerSeq,
                            )));
                            $deliveredConsumerSeq = $lastDelivered;
                            $gapSignaled = false;
                        }
                    }

                    return;
                }

                // A non-100 (4xx/5xx) status frame was intercepted and withheld from the handler.
                // For a caller-owned consumer the library cannot recreate, so surface the terminal
                // status through the error listener rather than silently dropping it (#121).
                $this->surfaceCallerOwnedPushStatus($headers, $stream, $consumerLabel);

                return;
            }

            // Null-tolerant: a delivery without parseable $JS.ACK metadata skips tracking rather
            // than throwing out of the shared dispatch loop (#90). The > 0 guard keeps a malformed
            // cseq token ((int)-cast to 0) from resetting the tracker (mirrors the ordered path's
            // stream-seq guard).
            $metadata = JsMessageMetadata::fromMessage($message);
            if ($metadata !== null && $metadata->consumerSequence > 0 && $metadata->consumerSequence !== $deliveredConsumerSeq) {
                // Above the max: normal progress. BELOW it: a replaced consumer instance (within
                // one instance cseq only advances and redeliveries get fresh cseqs; the in-order
                // transport makes heartbeat/delivery ordering exact) - rebase silently so gap
                // detection follows the new instance. Either way progress re-arms the one-shot
                // so a LATER gap episode is reported again.
                $deliveredConsumerSeq = $metadata->consumerSequence;
                $sawDeliveryThisSession = true;
                $gapSignaled = false;
            }

            if ($state === null) {
                $handler($message);
            } else {
                $state->callHandler($handler, $message);
            }
        };
    }

    /**
     * Creates an ephemeral push consumer and subscribes with JetStream control-frame handling.
     *
     * Without an `inactive_threshold` in the options the consumer gets 5 minutes, or the stream's
     * `consumer_limits.inactive_threshold` when that is lower ({@see createEphemeralPushConsumer()}).
     *
     * With `ack_policy: none` and no `max_ack_pending` in the options the client sends -1, because the stream's
     * `consumer_limits.max_ack_pending` would otherwise make the server refuse the consumer. A `max_ack_pending`
     * given in the options is sent as it is.
     *
     * @param callable(NatsMessage):void $handler
     * @param array<string,mixed> $consumerOptions Additional consumer config fields.
     * @param (callable(ConsumerInfo):void)|null $onConsumerCreated Invoked with the created consumer
     *        before the subscription is established - e.g. to inspect `num_pending` and signal an
     *        end-of-initial-data when the consumer starts with nothing pending (#99).
     * @return Future<int>
     */
    public function subscribeEphemeralPushConsumer(
        string $stream,
        callable $handler,
        ?string $deliverSubject = null,
        ?string $filterSubject = null,
        array $consumerOptions = [],
        ?callable $onConsumerCreated = null,
    ): Future {
        self::assertValidJsName($stream, 'stream');

        return async(function () use ($stream, $handler, $deliverSubject, $filterSubject, $consumerOptions, $onConsumerCreated): int {
            $deliver = $deliverSubject ?? Inbox::generate($this->client->options()->inboxPrefix . '.JS.PUSH');

            $consumer = $this->createEphemeralPushConsumer($stream, $deliver, $filterSubject, $consumerOptions)->await();

            if ($onConsumerCreated !== null) {
                $onConsumerCreated($consumer);
            }

            // When the caller asked for idle heartbeats, guard the subscription: two silent intervals
            // mean the ephemeral consumer was reaped/lost. The library does not own its lifecycle here
            // (unlike an ordered consumer, which it recreates), so it surfaces the stall (#113).
            $idleHeartbeatNs = self::idleHeartbeatOf($consumerOptions);
            $state = $idleHeartbeatNs !== null ? $this->pushWatchdogState($stream, sprintf('"%s"', $consumer->name)) : null;
            $consumerLabel = sprintf('"%s"', $consumer->name);

            $sid = $this->client->subscribe($deliver, $this->callerOwnedPushDispatch($handler, $state, $stream, $consumerLabel))->await();

            if ($state !== null) {
                $this->armHeartbeatWatchdog($sid, $idleHeartbeatNs, $state);
            }

            return $sid;
        });
    }

    /**
     * Creates an ordered ephemeral push consumer with automatic recreation on sequence gaps.
     *
     * @param callable(NatsMessage):void $handler
     * @param array<string,mixed> $consumerOverrides Extra consumer-config fields for the INITIAL
     *        instance (e.g. a watch's `deliver_policy` of new/last_per_subject/all, `headers_only`,
     *        `opt_start_seq`, `opt_start_time`). The ordered invariants (ack none, max_deliver 1, flow control,
     *        heartbeat, mem_storage, R1) always win on conflict, and a recreate that has already
     *        delivered resumes from `by_start_sequence` regardless of the initial policy. A recreate
     *        BEFORE any delivery starts a `new` consumer behind where its first instance began, so
     *        what was published since is not skipped, and re-applies any other initial policy, so a
     *        `last_per_subject` watch never replays from stream sequence 1. A recreate that would start by
     *        sequence reads STREAM.INFO first: on a stream that was deleted and made again it starts by time.
     * @param (callable(ConsumerInfo):void)|null $onConsumerCreated Invoked once with the INITIAL
     *        instance's create response (not on recreates) - e.g. a watch's caught-up probe.
     * @return Future<int> The deliver sid of the initial instance. Recreates rotate to fresh sids
     *         internally; use {@see stopOrderedConsumer()} with THIS sid to stop the consumer at any
     *         point in its lifetime (a plain unsubscribe() only works until the first recreate).
     */
    public function subscribeOrderedConsumer(
        string $stream,
        callable $handler,
        ?string $filterSubject = null,
        ?int $idleHeartbeatNs = null,
        array $consumerOverrides = [],
        ?callable $onConsumerCreated = null,
    ): Future {
        self::assertValidJsName($stream, 'stream');

        if ($idleHeartbeatNs !== null && $idleHeartbeatNs <= 0) {
            throw new \InvalidArgumentException('idleHeartbeatNs must be a positive integer (nanoseconds)');
        }
        $idleHeartbeatNs ??= self::ORDERED_IDLE_HEARTBEAT_NS;

        return async(function () use ($stream, $handler, $filterSubject, $idleHeartbeatNs, $consumerOverrides, $onConsumerCreated): int {
            $deliver = Inbox::generate($this->client->options()->inboxPrefix . '.JS.ORD');
            // Ordered delivery is tracked by the CONSUMER sequence, which increments by one per
            // delivery even for a filtered consumer over a stream that also carries non-matching
            // messages (whose STREAM sequence would be non-contiguous). The STREAM sequence is used
            // only as the restart point when a push is missed.
            $expectedConsumerSeq = 1;
            /** @var int $lastStreamSeq Mutated by reference across fibers; widened so the recreate's
             *       pre-first-delivery guard is not narrowed to the literal initial 0. */
            $lastStreamSeq = 0;
            /** @var int $lastMessageNanos When the stream stored the message at $lastStreamSeq (#464). */
            $lastMessageNanos = 0;
            // Set once STREAM.INFO was refused for lack of permission: every further request would be reported again.
            $lookupRefused = false;
            // Latch for the unparseable-$JS.ACK protocol error: emitted once per consumer instance
            // (re-armed on recreate), not once per message, so a stream of unparseable deliveries
            // cannot become an error storm (#155).
            $ackParseErrorEmitted = false;

            // Caller overrides first, invariants second: the ordered guarantees can never be
            // overridden, while policy-shaping fields (deliver_policy, headers_only, ...) pass through.
            $consumerOptions = array_merge($consumerOverrides, [
                'flow_control' => true,
                'idle_heartbeat' => $idleHeartbeatNs,
                'ack_policy' => 'none',
                'max_deliver' => 1,
                'mem_storage' => true,
                // ADR-17 / nats.go ordered.go pin R1; without it an interest-retention stream's
                // replica count would be inherited by the ephemeral consumer.
                'num_replicas' => 1,
            ]);
            // Snapshot for pre-first-delivery recreates: with lastStreamSeq still 0 a restart behind
            // it would replay from sequence 1, which a 'new'/'last_per_subject' initial policy must
            // never do.
            $initialConsumerOptions = $consumerOptions;
            /** @var int|null $initialSid The initial deliver sid, once subscribed - the stable public
             *       handle this ordered consumer is registered under for stopOrderedConsumer(); the
             *       terminal teardown in $recreate deregisters it. Mutated by reference across fibers. */
            $initialSid = null;

            $consumer = $this->createEphemeralPushConsumer($stream, $deliver, $filterSubject, $consumerOptions)->await();
            $consumerName = $consumer->name;

            // Asking for 'new' again skips what was published since the consumer was lost. The first reply says
            // behind which stream sequence it began, so a recreate before the first delivery starts there (#462).
            $delivered = $consumer->raw['delivered'] ?? null;
            $beganBehind = is_array($delivered) ? ($delivered['stream_seq'] ?? null) : null;
            // The sequence the stream is known to have had before anything is handed over. A start sequence the
            // caller chose is none, since it may lie beyond the end.
            $newBeganBehind = 0;
            if (($initialConsumerOptions['deliver_policy'] ?? null) === 'new' && is_int($beganBehind)) {
                $initialConsumerOptions['deliver_policy'] = 'by_start_sequence';
                $initialConsumerOptions['opt_start_seq'] = $beganBehind + 1;
                $newBeganBehind = $beganBehind;
            }
            // Of the consumer made last: a stream created after it is not the one it reads (#464).
            $consumerCreated = self::createdOf($consumer->raw);

            if ($onConsumerCreated !== null) {
                try {
                    $onConsumerCreated($consumer);
                } catch (\Throwable $hookError) {
                    // A throwing caller hook must not abort an already-created consumer setup.
                    $this->emitClientError($hookError);
                }
            }

            // Recreate the consumer starting just after the last in-order message and restart the
            // consumer-sequence count. Shared by the missed-push path and the idle-heartbeat tail-gap
            // path. The recreated consumer replays the missing range in order; if the restart point was
            // pruned it resumes from the next available message - no out-of-order/duplicate delivery
            // and no recreate storm. A failed recreate (stream pruned/deleted, leadership change,
            // transient timeout) is CONTAINED here so it cannot throw out of the shared subscription
            // dispatch loop and abort delivery for every other subscription on the connection.
            // The watchdog (armed below) and the dispatch handler both trigger $recreate; $state carries
            // the in-flight guard that serializes them, so it is built before $recreate for the closure
            // to capture. See HeartbeatWatchdogState::$recreateInFlight for the race this closes (#113).
            $state = new HeartbeatWatchdogState(hrtime(true));

            // Reassigned to the real dispatch handler just below; captured by reference in $recreate so
            // the rotation can re-subscribe the fresh deliver inbox with the SAME handler (the two
            // closures are mutually recursive - the handler triggers $recreate, $recreate re-subscribes
            // the handler). The no-op placeholder is never invoked; it only fixes the callable type.
            $deliverHandler = static function (NatsMessage $message): void {};

            $recreate = function () use (&$expectedConsumerSeq, &$lastStreamSeq, &$lastMessageNanos, &$consumerName, &$consumerOptions, &$ackParseErrorEmitted, &$deliver, &$deliverHandler, &$initialSid, &$initialConsumerOptions, &$consumerCreated, &$lookupRefused, $newBeganBehind, $stream, $filterSubject, $idleHeartbeatNs, $state): void {
                if ($state->stopped) {
                    // stopOrderedConsumer() already ran (or is running): a recreate after the stop
                    // would resurrect a consumer whose stop handle is gone - permanently unstoppable.
                    return;
                }

                if ($state->recreateInFlight) {
                    // A recreate is already running (on the dispatch fiber or the watchdog fiber); it
                    // resumes from the current lastStreamSeq+1, covering this trigger too. A second
                    // concurrent CONSUMER.CREATE would orphan an ephemeral consumer, so no-op (#113).
                    return;
                }

                if ($state->handlerRunning) {
                    // Read inside that very call, by a request of the handler's: waiting for it below would never
                    // end. The next heartbeat or the watchdog asks again once the call has returned.
                    return;
                }
                $state->recreateInFlight = true;

                // Rotate the deliver inbox on every recreate (nats.go ordered.go parity). A fresh inbox
                // means any consumer bound to the PREVIOUS inbox - the instance being replaced, or an
                // orphan from a create whose reply was lost - can no longer reach this client once the
                // old inbox is unsubscribed: neither its data frames NOR its plain idle heartbeats
                // survive to the tail-gap check, so a non-current heartbeat cannot drive a recreate
                // storm (#122). Dropping the client's interest on the old inbox also lets the server's
                // inactive_threshold reap that orphan, so the leak self-heals; the best-effort delete
                // below is now only faster cleanup. Because only the current consumer's frames arrive
                // on the current inbox, the tail-gap check is inherently scoped without parsing any
                // control-frame subject.
                $oldSid = $state->deliverSid;
                $oldConsumerName = $consumerName;
                $newDeliver = Inbox::generate($this->client->options()->inboxPrefix . '.JS.ORD');
                $newSid = null;

                // Deferral rewind snapshot (2nd-round review): the retry loop adopts each candidate
                // BEFORE its create await, so a disconnect-collision deferral must be able to rewind
                // the dispatch state to the pre-episode instance. If the episode's initial delete
                // never took effect server-side, that old consumer SURVIVES - and its post-reconnect
                // frames would touch() the watchdog yet be silently name-filtered, delaying recovery
                // until the first idle heartbeat exposes the tail gap.
                $oldDeliver = $deliver;
                $oldExpectedConsumerSeq = $expectedConsumerSeq;
                $oldAckParseErrorEmitted = $ackParseErrorEmitted;
                $oldLastStreamSeq = $lastStreamSeq;

                // Latched whenever this episode observes the connection away from Open, so the
                // deferral decision below cannot depend on WHEN it samples state(): the orphan-reap
                // awaits yield event-loop turns a completing reconnect can win, and sampling only
                // after them would turn a genuine disconnect collision into a loud terminal
                // teardown (2nd-round review).
                $sawNotOpen = false;

                // Names this episode asked the server to create but did NOT adopt. A create whose
                // reply we never saw (timeout / connection loss - NOT a definitive JetStream API
                // rejection) may have SUCCEEDED server-side, leaving an ephemeral bound to $newDeliver.
                // Because the name is chosen client-side, that orphan is deletable by name even without
                // its create reply (#122).
                $orphanCandidates = [];

                try {
                    try {
                        $this->deleteConsumer($stream, $oldConsumerName)->await();
                    } catch (\Throwable) {
                        // Best-effort cleanup for the ephemeral being replaced. Any failure must fall
                        // through: TimeoutException/ConnectionException are NOT JetStreamExceptions, a
                        // timed-out delete may well have succeeded server-side, and the old-inbox
                        // unsubscribe below already makes inactive_threshold reap it (#151/#122).
                    }

                    // Establish interest on the fresh inbox BEFORE the create points the consumer at
                    // it, so no delivery is lost in the create/subscribe window.
                    $newSid = $this->client->subscribe($newDeliver, $deliverHandler)->await();
                    // Here and not after the create: its replay can arrive in the same read as the reply (#446).
                    $this->client->markSubscriptionUnbounded($newSid);

                    // Retry the create: after the delete, a failed create leaves NOTHING that would
                    // ever deliver a message or heartbeat on the inbox again, so a transient failure
                    // (timeout, leadership change) must not end recovery permanently (#114).
                    for ($attempt = 1; ; $attempt++) {
                        // A stream deleted and made again counts from 1, and nats-server 2.11 and later holds a
                        // start beyond its end until it gets there, losing all before that; older releases lose what
                        // was written before the recreate (#464). So ask before a start by sequence.
                        $madeAgain = false;
                        if (!$lookupRefused && ($lastStreamSeq > 0 || ($initialConsumerOptions['deliver_policy'] ?? null) === 'by_start_sequence')) {
                            // Noted before the request: messages handed over while it is under way can be past what
                            // the reply reports.
                            $knownLastSeq = $lastStreamSeq > 0 ? $lastStreamSeq : $newBeganBehind;

                            try {
                                $madeAgain = self::isAnotherStream($this->getStream($stream)->await(), $knownLastSeq, $consumerCreated);
                            } catch (\Throwable $lookupError) {
                                // Kept for the deferral below, as for a failed CREATE: the connection can be back by
                                // then.
                                if ($this->client->state() !== ConnectionState::Open) {
                                    $sawNotOpen = true;
                                }

                                $noStream = $lookupError instanceof JetStreamException && $lookupError->getCode() === 404;

                                if ($lookupError instanceof PermissionViolationException) {
                                    $lookupRefused = true;
                                } elseif ($noStream || !$lookupError instanceof JetStreamException) {
                                    // No stream, or no answer as while a node is away: a CREATE now could start by
                                    // sequence on a stream made again, also one made right after "stream not found".
                                    // So the attempt has failed. Any other API error is an answer, and the CREATE goes
                                    // ahead.
                                    if ($attempt < self::ORDERED_RECREATE_ATTEMPTS) {
                                        delay(self::ORDERED_RECREATE_RETRY_DELAY_S * $attempt);

                                        continue;
                                    }

                                    // At the last attempt, a missing stream ends the consumer, and without an answer it
                                    // is made all the same.
                                    if ($noStream) {
                                        throw $lookupError;
                                    }
                                }
                            }
                        }

                        // Until the new name is taken below, the consumer being replaced (or that of an attempt
                        // whose reply was lost) still hands messages over. So the start point is read at every
                        // attempt, once no call of the handler runs, with no await from here to the name: a message
                        // handed over in between would come again. The wait is here and not in front of a call,
                        // where a handler making a request could read the new consumer's first message and then
                        // wait for itself (#462).
                        $state->awaitHandlerReturn();

                        if ($madeAgain) {
                            // All of the new stream is unseen but what was handed over already, so start by time,
                            // which is also harmless should the stream be the same after all. The start is kept
                            // until a message of the new stream is handed over.
                            $since = $lastStreamSeq > 0 ? self::rfc3339Nanos($lastMessageNanos + 1) : $consumerCreated;
                            if ($since !== null) {
                                unset($initialConsumerOptions['opt_start_seq']);
                                $initialConsumerOptions['deliver_policy'] = 'by_start_time';
                                $initialConsumerOptions['opt_start_time'] = $since;
                                $lastStreamSeq = 0;
                            }
                        }

                        if ($lastStreamSeq > 0) {
                            $consumerOptions['deliver_policy'] = 'by_start_sequence';
                            $consumerOptions['opt_start_seq'] = $lastStreamSeq + 1;
                            // A by_start_time caller's time: the server refuses it beside a start sequence.
                            unset($consumerOptions['opt_start_time']);
                        } else {
                            // Nothing delivered yet: re-apply the INITIAL policy, which for a 'new' consumer is the
                            // start behind where it began. A by_start_sequence restart from sequence 1 here would
                            // replay the whole stream into a consumer whose caller asked for 'new' (updates only)
                            // or 'last_per_subject' (snapshot-then-follow).
                            $consumerOptions = $initialConsumerOptions;
                        }

                        // A FRESH client-chosen name per attempt (the server honours config.name and
                        // echoes it). Each attempt therefore uses a DISTINCT name, so a create whose
                        // reply is lost spawns a DISTINCT server-side consumer - not an idempotent
                        // no-op on the wire. That orphan is deletable by name (#122): the old-inbox
                        // unsubscribe drops its interest so inactive_threshold reaps it, and the
                        // best-effort reap below deletes it faster.
                        $candidateName = self::generateOrderedConsumerName();
                        $consumerOptions['name'] = $candidateName;

                        // Adopt the new instance BEFORE the create await, not after. The server can
                        // begin delivering the replay on $newDeliver the instant the consumer exists,
                        // and those frames are dispatched to $deliverHandler DURING this create's own
                        // read-pump - before ->await() returns. If $consumerName/$expectedConsumerSeq
                        // still named the old instance, the replayed frames would be filtered out by
                        // name and a later one would trip a spurious gap, cascading into a recreate
                        // storm under load (only the pre-drop message is ever delivered). The name is
                        // client-chosen, so it is known here; adopt it up front so the new consumer's
                        // frames are recognised and sequence-checked from cseq 1 (#122).
                        $consumerName = $candidateName;
                        $deliver = $newDeliver;
                        $expectedConsumerSeq = 1;
                        $ackParseErrorEmitted = false;

                        try {
                            $consumer = $this->createEphemeralPushConsumer($stream, $newDeliver, $filterSubject, $consumerOptions)->await();
                            // The server echoes config.name, so this equals $candidateName; keep the
                            // authoritative returned value defensively.
                            $consumerName = $consumer->name;
                            $consumerCreated = self::createdOf($consumer->raw);

                            // A stop raced this recreate while it was suspended in the awaits above:
                            // do NOT install the fresh instance (that would resurrect a consumer whose
                            // stop handle is already gone). Tear it down instead - the stop's own
                            // teardown only saw the pre-rotation state.
                            if ($state->stopped) {
                                try {
                                    $this->client->unsubscribe($newSid)->await();
                                } catch (\Throwable) {
                                    // Best-effort; local state release is what stops delivery.
                                }

                                try {
                                    $this->deleteConsumer($stream, $consumerName)->await();
                                } catch (\Throwable) {
                                    // Best-effort; inactive_threshold reaps it once interest is gone.
                                }

                                return;
                            }

                            // Track the rotated inbox and re-arm the watchdog on the NEW sid (it arms on
                            // the deliver sid, and the old sid is about to be unsubscribed). The watchdog
                            // sets the miss latch before invoking onMiss and only an inbound frame's
                            // touch() clears it, so a replacement reaped again before its first heartbeat
                            // would leave the latch stuck; clear it and rebase the silence clock from
                            // now, when the new consumer is live. The in-flight guard prevents a storm,
                            // and the old watchdog self-cancels once its sid goes inactive (#113).
                            $state->deliverSid = $newSid;
                            $state->notified = false;
                            $state->lastActivityNs = hrtime(true);
                            $this->armHeartbeatWatchdog($newSid, $idleHeartbeatNs, $state);

                            // Drop interest on the old inbox: the replaced instance and any lost-reply
                            // orphan on it stop reaching this client, and their inactive_threshold can
                            // fire. Best-effort - a failed UNSUB must not undo recovery (#122).
                            if ($oldSid !== null) {
                                try {
                                    $this->client->unsubscribe($oldSid)->await();
                                } catch (\Throwable) {
                                }
                            }

                            // Faster-cleanup reap of any orphan from an earlier lost-reply attempt this
                            // episode. Best-effort: a reap failure must never undo recovery (#122).
                            $this->reapOrphanedConsumers($stream, $orphanCandidates);

                            return;
                        } catch (\Throwable $e) {
                            if ($this->client->state() !== ConnectionState::Open) {
                                $sawNotOpen = true;
                            }

                            if (!$e instanceof JetStreamException) {
                                // Not a definitive server API rejection (timeout / connection loss): the
                                // consumer named $candidateName may exist server-side. Remember it to
                                // reap once we recover, or on terminal failure below (#122).
                                $orphanCandidates[] = $candidateName;
                            }

                            if ($attempt >= self::ORDERED_RECREATE_ATTEMPTS) {
                                throw $e;
                            }

                            delay(self::ORDERED_RECREATE_RETRY_DELAY_S * $attempt);
                        }
                    }
                } catch (\Throwable $e) {
                    // Sampled BEFORE the reap's awaits: this also covers the delete/subscribe-step
                    // failures that bypass the per-attempt catch above.
                    if ($this->client->state() !== ConnectionState::Open) {
                        $sawNotOpen = true;
                    }

                    // Containment: see the docblock above. Best-effort reap any orphans this episode
                    // may have leaked, then surface through the error listener (#114/#122).
                    $this->reapOrphanedConsumers($stream, $orphanCandidates);

                    if ($state->stopped) {
                        // A stop raced this recreate and its remaining attempts then exhausted: the
                        // consumer was deliberately shut down, so a terminal "recreate failed" error
                        // here would page for an intentional stop. Mirror the silent post-create
                        // stopped teardown: release the never-adopted fresh inbox and return quietly
                        // (the stop closure already unsubscribed the old inbox and deleted the
                        // consumer) (2nd-round review).
                        if ($newSid !== null) {
                            try {
                                $this->client->unsubscribe($newSid)->await();
                            } catch (\Throwable) {
                                // Best-effort; local state release is what stops delivery.
                            }
                        }

                        return;
                    }

                    // Stopped episodes returned above, so this decides deferral-vs-terminal only.
                    // The live re-sample alongside the latch covers the other race direction: a
                    // connection dropping DURING the reap awaits is a disconnect collision too.
                    if ($sawNotOpen || $this->client->state() !== ConnectionState::Open) {
                        // The CONNECTION dropped mid-recreate - this is not a terminal consumer
                        // failure (while not Open a request either fails fast or waits out its budget
                        // for the reconnect, so the attempts cannot rebuild the consumer during a
                        // reconnect window that outlasts them). Do NOT tear the consumer down:
                        // release the never-adopted fresh inbox and defer to the heartbeat watchdog,
                        // which rebases its silence clock while the connection is down and fires
                        // again once it is Open - retrying with a fresh attempt budget (nats.go
                        // defers ordered recreation until reconnected the same way). Without this,
                        // every KV/OS watch died terminally on a reconnect blip that coincided with
                        // a recreate - the opposite of the lossless-watch contract.
                        if ($newSid !== null) {
                            try {
                                $this->client->unsubscribe($newSid)->await();
                            } catch (\Throwable) {
                                // Not-open unsubscribe releases local state silently (#116).
                            }
                        }

                        // Re-arm the watchdog for the retry this deferral promises. The tick that
                        // fired onMiss latched $state->notified, and only an inbound frame's touch()
                        // or a SUCCESSFUL recreate clears it - but in the watchdog-triggered case no
                        // frame can ever arrive on the old inbox again: the consumer was already
                        // silent/reaped (the fire condition) and the delete above removed it. A stuck
                        // latch would gate every future tick, stalling the watch permanently despite
                        // a healthy reconnect. Clearing it lets the watchdog genuinely fire again two
                        // idle intervals after the connection is Open - the fresh-attempt retry this
                        // branch defers to (the not-Open ticks already rebase the silence clock).
                        $state->notified = false;

                        // Rewind the adopt-before-await dispatch state to the pre-episode instance:
                        // no candidate was installed, and if the episode's initial delete never took
                        // effect server-side the OLD consumer may still be live - its post-reconnect
                        // frames must pass the name filter and resume in-order delivery immediately,
                        // not touch() the watchdog while being silently dropped until the first idle
                        // heartbeat exposes the tail gap (2nd-round review). A no-op when the episode
                        // died before the attempt loop adopted anything.
                        //
                        // ONLY when the episode delivered nothing (3rd-round review): a candidate
                        // whose create succeeded with a lost reply can have replayed frames to the
                        // handler during the create's own read-pump, advancing $lastStreamSeq past
                        // the survivor's position. Rewinding then would re-admit the survivor's
                        // frames for stream sequences the handler already saw - duplicate ordered
                        // deliveries. Keeping the adopted state instead falls back to the
                        // filtered-until-heartbeat recovery (survivor frames name-dropped, the next
                        // watchdog episode resumes from $lastStreamSeq+1), which is exactly-once.
                        if ($lastStreamSeq === $oldLastStreamSeq) {
                            $consumerName = $oldConsumerName;
                            $deliver = $oldDeliver;
                            $expectedConsumerSeq = $oldExpectedConsumerSeq;
                            $ackParseErrorEmitted = $oldAckParseErrorEmitted;
                        }

                        return;
                    }

                    $this->emitClientError(new JetStreamException(
                        sprintf(
                            'Ordered consumer recreate failed for stream "%s" after %d attempts: %s',
                            $stream,
                            self::ORDERED_RECREATE_ATTEMPTS,
                            $e->getMessage(),
                        ),
                        (int) $e->getCode(),
                        $e,
                    ));

                    // Terminal: the ordered consumer is permanently dead. Tear down BOTH the new inbox
                    // (interest created but never adopted) and the old inbox so neither drains orphan/
                    // stale traffic - "dead" is actually dead rather than a still-live inbox draining
                    // noise (#122).
                    foreach ([$newSid, $oldSid] as $sid) {
                        if ($sid !== null) {
                            try {
                                $this->client->unsubscribe($sid)->await();
                            } catch (\Throwable) {
                                // Best-effort teardown; a failed UNSUB must not escape the dispatch loop.
                            }
                        }
                    }
                    $state->deliverSid = null;

                    // Terminal teardown: the consumer is dead for good, so cancel the watchdog timer now
                    // rather than leaving it to self-cancel once it notices the sid is gone (#122).
                    if ($state->watchdogTimerId !== null) {
                        EventLoop::cancel($state->watchdogTimerId);
                        $state->watchdogTimerId = null;
                    }

                    // Deregister the stable stop handle: there is nothing left to stop.
                    if ($initialSid !== null) {
                        unset($this->orderedStops[$initialSid]);
                    }
                } finally {
                    // Always release the guard - on the success return, the retry-exhausted throw, or a
                    // teardown cancellation - so a legitimately-needed later recreate is never blocked (#113).
                    $state->recreateInFlight = false;
                }
            };

            // The ordered consumer always requests idle heartbeats, so the watchdog recreates it when
            // two intervals pass with no frame - the missed-heartbeat monitor nats.go's ordered.go runs
            // to detect a server-side consumer that was reaped/restarted/lost interest, which the gap
            // logic above can never see because it only runs when a frame arrives (#113).
            $state->onMiss = $recreate;

            $deliverHandler = function (NatsMessage $message) use ($handler, &$expectedConsumerSeq, &$lastStreamSeq, &$lastMessageNanos, &$consumerName, &$ackParseErrorEmitted, $stream, $recreate, $state): void {
                // Every inbound frame - data, status-100 heartbeat, or flow-control - proves the consumer
                // is alive; rearm the watchdog before any control handling so a heartbeating-but-quiet
                // consumer is never falsely recreated (#113).
                $state->touch();

                if ($this->handlePushControlMessage($message, $controlHeaders)) {
                    $status = (int) (($controlHeaders ?? [])['Status'] ?? 0);
                    if ($status !== 100) {
                        // A non-100 status control frame (409 Consumer Deleted, 404, 408, 503, ...)
                        // means this consumer instance is terminal/gone on the server. It is NOT user
                        // data (handlePushControlMessage already withheld it); recreate from the last
                        // in-order point rather than waiting for deliveries that will never resume (#121).
                        $recreate();

                        return;
                    }

                    // Status-100 tail-gap detection: an idle heartbeat reports the server's last
                    // delivered consumer sequence. Every frame on THIS inbox is from the current
                    // consumer - the deliver inbox is rotated on each recreate and the previous inbox
                    // unsubscribed, so an orphan's / stale instance's frames never arrive here - so the
                    // check needs no per-frame consumer-name scoping (#122). If the server delivered
                    // past what we processed in order, deliveries at the tail were missed and no
                    // further message will expose the gap on its own; recreate proactively from the
                    // last in-order point (#86). A report BELOW it is what a reset of the consumer
                    // produces (ADR-60 `$JS.API.CONSUMER.RESET`, e.g. from the CLI: the consumer
                    // sequence starts again at 1): recreate from the last in-order point as well,
                    // since a reset forward past the stream's tail would otherwise hold every new
                    // message back until the stream reached the reset sequence. The headers were
                    // already parsed by handlePushControlMessage (out-param) - do not re-parse the
                    // block (#139).
                    $lastDelivered = $this->heartbeatLastConsumerSeq($controlHeaders ?? []);
                    if ($lastDelivered !== null && $lastDelivered !== $expectedConsumerSeq - 1) {
                        $recreate();
                    }

                    return;
                }

                $metadata = JsMessageMetadata::fromMessage($message);

                if ($metadata === null) {
                    if ($message->replyTo !== null && str_starts_with($message->replyTo, '$JS.ACK.')) {
                        // The reply subject claims the $JS.ACK form but does not parse (an unknown
                        // future server shape - the tolerant >= 11-token parser makes this nearly
                        // unreachable). The gap check and the stale-consumer filter below CANNOT run,
                        // so this delivery's ordering is unverified. Surface that loudly instead of
                        // silently dropping every ordering guarantee (#155), then still deliver
                        // best-effort below. No recreate: it would recover nothing (the replacement
                        // consumer would produce the same unparseable form) and costs a round trip.
                        if (!$ackParseErrorEmitted) {
                            $ackParseErrorEmitted = true;
                            $this->emitClientError(new JetStreamException(sprintf(
                                'Ordered consumer on stream "%s": unparseable $JS.ACK reply subject "%s"; delivering without ordering checks (ordering unverified)',
                                $stream,
                                $message->replyTo,
                            )));
                        }
                    }

                    // No JetStream ACK metadata to order on; deliver best-effort.
                    $state->callHandler($handler, $message);

                    return;
                }

                if ($metadata->consumer !== $consumerName) {
                    // Belt-and-suspenders after inbox rotation: a frame from a different consumer
                    // instance should no longer reach this inbox, but a within-episode lost-reply
                    // orphan (a distinct name bound to the CURRENT inbox until its best-effort delete /
                    // inactive_threshold reaps it) could still deliver here - ignore it so it cannot
                    // skew the new consumer-sequence count or trigger a spurious recreate (#86/#122).
                    return;
                }

                if ($metadata->consumerSequence !== $expectedConsumerSeq) {
                    // A push was missed (the consumer delivery sequence skipped), or the consumer was
                    // reset (ADR-60: the sequence starts again at 1): recreate just after the last
                    // in-order message and DISCARD this out-of-order message.
                    $recreate();

                    return;
                }

                $expectedConsumerSeq++;
                if ($metadata->streamSequence > 0) {
                    // Guard against a malformed stream-seq token (int)-cast to 0: assigning it would
                    // silently reset the resume cursor, turning a later recreate into an
                    // initial-policy re-application (loss on 'new', full re-replay on 'all').
                    $lastStreamSeq = $metadata->streamSequence;
                    $lastMessageNanos = $metadata->timestampNanos;
                }
                $state->callHandler($handler, $message);
            };

            $sid = $this->client->subscribe($deliver, $deliverHandler)->await();
            // Exempt from the pending bound: a message dropped here is the next one in order, so the consumer would
            // be made again for it, over and over (#446). The server's flow control bounds the queue instead: a
            // flow-control request is answered only when the handler reaches it.
            $this->client->markSubscriptionUnbounded($sid);

            // Stable stop handle: recreates rotate the deliver sid, so the sid returned below goes
            // stale after the first rotation and a plain unsubscribe() then matches nothing - the
            // consumer would deliver (and recreate) forever with no way to stop it. The registered
            // closure always resolves the CURRENT sid through the shared state (#122 stale-handle
            // fix). Registered before deliverSid is assigned so no scope narrows the property to a
            // non-null it cannot rely on at invoke time (a terminal teardown nulls it).
            $this->orderedStops[$sid] = function () use ($state, $stream, &$consumerName): void {
                // Latched FIRST, before any await: an in-flight recreate (suspended in its
                // delete/subscribe/create awaits) re-checks this before installing a fresh instance,
                // so a stop racing a rotation can never resurrect an unstoppable consumer.
                $state->stopped = true;

                $currentSid = $state->deliverSid;
                $state->deliverSid = null;

                if ($state->watchdogTimerId !== null) {
                    EventLoop::cancel($state->watchdogTimerId);
                    $state->watchdogTimerId = null;
                }

                if ($currentSid !== null) {
                    try {
                        $this->client->unsubscribe($currentSid)->await();
                    } catch (\Throwable) {
                        // Best-effort: the connection may already be gone; dropping local state is
                        // what stops delivery.
                    }
                }

                // Faster cleanup than waiting for inactive_threshold to reap the ephemeral.
                try {
                    $this->deleteConsumer($stream, $consumerName)->await();
                } catch (\Throwable) {
                    // Best-effort; the unsubscribe above already ended delivery to this client.
                }
            };

            // Hand the deliver sid to the recreate closure (via the shared state) so a TERMINAL
            // recreate failure can tear this subscription down, and so each rotation knows which old
            // inbox to unsubscribe - "dead" is actually dead (#122).
            $state->deliverSid = $sid;
            $initialSid = $sid;

            // Legacy-stop cleanup (2nd-round review): the baseline watch() documented a plain
            // unsubscribe($sid) as the stop mechanism, but the connection knows nothing of the
            // orderedStops registry and the watchdog tick holds only WeakReferences - so that path
            // stranded one registry entry per watch, forever. The self-cancel tick invokes this
            // when the guarded sid goes dead; the entry check makes it a no-op after
            // stopOrderedConsumer() / the terminal teardown already released the entry. Weakly
            // referenced so the state held by the registry entry cannot root the context graph.
            $weakContext = \WeakReference::create($this);
            $state->onDefunct = static function () use ($weakContext, $state, $sid, $stream, &$consumerName): void {
                // Latch the stop FIRST, exactly like stopOrderedConsumer()'s closure: a recreate
                // parked in its delete/subscribe/create awaits re-checks this before installing a
                // fresh instance. Without the latch, a tick firing mid-recreate would release the
                // registry entry here and the recreate would then install anyway - a live consumer
                // whose stop handle is gone, permanently unstoppable short of a disconnect.
                $state->stopped = true;

                $context = $weakContext->get();
                if ($context === null || !isset($context->orderedStops[$sid])) {
                    return;
                }

                unset($context->orderedStops[$sid]);

                // The entry was still live, so nothing stopped this consumer proactively:
                // best-effort delete the CURRENT server-side instance, mirroring
                // stopOrderedConsumer()'s faster-than-inactive_threshold cleanup.
                try {
                    $context->deleteConsumer($stream, $consumerName)->await();
                } catch (\Throwable) {
                    // Best-effort; the dropped interest already lets inactive_threshold reap it.
                }
            };

            $this->armHeartbeatWatchdog($sid, $idleHeartbeatNs, $state);

            return $sid;
        });
    }

    /**
     * Whether a STREAM.INFO reply describes another stream than the one a consumer has read (#464): it ends before a
     * sequence that one had, or it was created after that consumer. A mirror keeps the sequences of its origin, so it
     * is never taken for another.
     */
    private static function isAnotherStream(StreamInfo $info, int $knownLastSeq, ?string $consumerCreated): bool
    {
        $config = $info->raw['config'] ?? null;
        if (is_array($config) && isset($config['mirror'])) {
            return false;
        }

        $state = $info->raw['state'] ?? null;
        $lastSeq = is_array($state) ? ($state['last_seq'] ?? null) : null;
        if (is_int($lastSeq) && $lastSeq < $knownLastSeq) {
            return true;
        }

        $created = self::createdOf($info->raw);

        // Parsed, not compared as text: the server leaves trailing zeros of the fraction out.
        return $created !== null && $consumerCreated !== null
            && new \DateTimeImmutable($created) > new \DateTimeImmutable($consumerCreated);
    }

    /**
     * The `created` time of a stream or consumer info reply, or null when it has none.
     *
     * @param array<string,mixed> $info
     */
    private static function createdOf(array $info): ?string
    {
        $created = $info['created'] ?? null;

        return is_string($created) ? $created : null;
    }

    /** A time in nanoseconds since the Unix epoch in the RFC 3339 form of `opt_start_time`, with all nine digits. */
    private static function rfc3339Nanos(int $nanos): string
    {
        return gmdate('Y-m-d\TH:i:s', intdiv($nanos, 1_000_000_000)) . sprintf('.%09dZ', $nanos % 1_000_000_000);
    }

    /**
     * Stops an ordered consumer (or ordered-consumer-backed watch) by the sid
     * {@see subscribeOrderedConsumer()} returned, resolving the CURRENT deliver sid through the
     * consumer's shared state - recreates rotate sids, so the returned sid alone goes stale after
     * the first rotation. Cancels the heartbeat watchdog, unsubscribes the live inbox, and
     * best-effort deletes the server-side ephemeral. A sid with no registered ordered consumer
     * (already stopped, terminally dead, or a plain subscription) falls back to a plain
     * unsubscribe for drop-in compatibility.
     *
     * @return Future<void>
     */
    public function stopOrderedConsumer(int $sid): Future
    {
        return async(function () use ($sid): void {
            $stop = $this->orderedStops[$sid] ?? null;
            if ($stop !== null) {
                unset($this->orderedStops[$sid]);
                $stop();

                return;
            }

            $this->client->unsubscribe($sid)->await();
        });
    }

    /**
     * Retrieves consumer metadata by stream and durable name.
     *
     * @return Future<ConsumerInfo>
     */
    public function getConsumer(string $stream, string $consumer): Future
    {
        self::assertValidJsName($stream, 'stream');
        self::assertValidJsName($consumer, 'consumer');

        return async(function () use ($stream, $consumer): ConsumerInfo {
            $response = $this->requestJson($this->apiSubject(JetStreamApi::CONSUMER_INFO_PREFIX) . $stream . '.' . $consumer, []);

            return ConsumerInfo::fromArray($response);
        });
    }

    /**
     * Deletes a consumer and returns operation success.
     *
     * @return Future<bool>
     */
    public function deleteConsumer(string $stream, string $consumer): Future
    {
        self::assertValidJsName($stream, 'stream');
        self::assertValidJsName($consumer, 'consumer');

        return async(function () use ($stream, $consumer): bool {
            $response = $this->requestJson($this->apiSubject(JetStreamApi::CONSUMER_DELETE_PREFIX) . $stream . '.' . $consumer, []);

            return (bool) ($response['success'] ?? false);
        });
    }

    /**
     * Pauses a consumer until a specified time (`$JS.API.CONSUMER.PAUSE`, NATS server 2.11+).
     *
     * The request is sent whatever version the connected server reports in INFO (ADR-44, #272). A server
     * before 2.11 does not answer it at all, so there the call fails with the request timeout (a
     * {@see TimeoutException}).
     *
     * @param string $pauseUntil ISO 8601 timestamp (e.g. '2026-03-12T00:00:00Z').
     * @return Future<array<string,mixed>>
     */
    public function pauseConsumer(string $stream, string $consumer, string $pauseUntil): Future
    {
        self::assertValidJsName($stream, 'stream');
        self::assertValidJsName($consumer, 'consumer');

        return async(fn(): array => $this->requestJson(
            $this->apiSubject(JetStreamApi::CONSUMER_PAUSE_PREFIX) . $stream . '.' . $consumer,
            ['pause_until' => $pauseUntil],
        ));
    }

    /**
     * Resumes a paused consumer immediately (`$JS.API.CONSUMER.PAUSE`, NATS server 2.11+).
     *
     * The request is sent whatever version the connected server reports in INFO (ADR-44, #272). A server
     * before 2.11 does not answer it at all, so there the call fails with the request timeout (a
     * {@see TimeoutException}).
     *
     * @return Future<array<string,mixed>>
     */
    public function resumeConsumer(string $stream, string $consumer): Future
    {
        self::assertValidJsName($stream, 'stream');
        self::assertValidJsName($consumer, 'consumer');

        return async(fn(): array => $this->requestJson(
            $this->apiSubject(JetStreamApi::CONSUMER_PAUSE_PREFIX) . $stream . '.' . $consumer,
            [],
        ));
    }

    /**
     * Clears the active client pin for a priority group (ADR-42 `pinned_client` policy), so another
     * client can take over the pin on its next pull.
     *
     * @return Future<bool>
     */
    public function unpinConsumer(string $stream, string $consumer, string $group): Future
    {
        self::assertValidJsName($stream, 'stream');
        self::assertValidJsName($consumer, 'consumer');

        return async(function () use ($stream, $consumer, $group): bool {
            if ($group === '') {
                throw new JetStreamException('Priority group must not be empty');
            }

            $response = $this->requestJson(
                $this->apiSubject(JetStreamApi::CONSUMER_UNPIN_PREFIX) . $stream . '.' . $consumer,
                ['group' => $group],
            );

            return (bool) ($response['success'] ?? true);
        });
    }

    /**
     * Resets a consumer's delivery state (ADR-60, `$JS.API.CONSUMER.RESET`, NATS server 2.14+), as an
     * alternative to deleting and recreating it to replay messages or to move past a range that cannot be
     * processed: the consumer keeps its name, its config and the clients bound to it.
     *
     * The pending and redelivery state is dropped and the consumer sequence starts again at 1. Where the
     * delivery goes on from depends on $sequence:
     *
     * - null (an empty request) or 0: just above the consumer's ack floor. Messages delivered but not
     *   acknowledged are delivered again; acknowledged ones are not.
     * - above 0: from the first message at or after that stream sequence, backward or forward (a sequence
     *   past the stream's last message waits for it). The server allows it only for a consumer with
     *   `deliver_policy` `all`, `by_start_sequence` (not below its `opt_start_seq`) or `by_start_time` (not
     *   before its `opt_start_time`); anything else is refused with 400 and err_code 10204
     *   ({@see ApiErrCode::CONSUMER_INVALID_RESET}), thrown as a {@see JetStreamException} carrying both.
     *
     * Running consumes keep receiving, with consumer sequences starting again at 1: a pull consume and a
     * push subscription carry on, and an ordered consumer recreates itself from its last in-order message
     * ({@see subscribeOrderedConsumer()}), so a reset made by another client (the CLI, an operator) does not
     * break them either.
     *
     * The request is sent whatever version the connected server reports in INFO (ADR-44, #272): the consumer
     * is answered by the server that hosts it, which may run another release. A server before 2.14 does not
     * answer it at all, so there the call fails with the request timeout (a {@see TimeoutException}). The
     * reset is answered by the consumer itself, so a consumer or stream that does not exist gets no answer on
     * 2.14 either: the call fails with the request timeout, not with a "consumer not found" error.
     *
     * @param int|null $sequence The stream sequence to deliver from; null or 0 resets to the ack floor.
     * @return Future<ConsumerInfo> The consumer as the reset left it (`delivered`, `ack_floor`, `num_pending`
     *         in its raw payload), with {@see ConsumerInfo::$resetSequence} set to the stream sequence the next
     *         delivery starts from.
     *
     * @throws JetStreamException When the stream or consumer name is invalid (nothing is sent).
     * @throws \InvalidArgumentException When $sequence is negative (nothing is sent).
     */
    public function resetConsumer(string $stream, string $consumer, ?int $sequence = null): Future
    {
        self::assertValidJsName($stream, 'stream');
        self::assertValidJsName($consumer, 'consumer');

        if ($sequence !== null && $sequence < 0) {
            throw new \InvalidArgumentException('The sequence of resetConsumer() must not be negative (null or 0 resets the consumer to its ack floor)');
        }

        return async(function () use ($stream, $consumer, $sequence): ConsumerInfo {
            $response = $this->requestJson(
                $this->apiSubject(JetStreamApi::CONSUMER_RESET_PREFIX) . $stream . '.' . $consumer,
                $sequence === null ? [] : ['seq' => $sequence],
            );

            if (!is_array($response['config'] ?? null)) {
                // nats.go ErrConsumerResetResponseEmpty: an answer that is neither an error nor a consumer.
                throw new JetStreamException(sprintf(
                    'The reset reply for consumer "%s" on stream "%s" carries no consumer info: the reset may or may not have taken effect',
                    $consumer,
                    $stream,
                ));
            }

            return ConsumerInfo::fromArray($response);
        });
    }

    /**
     * Returns the pinned-client id (`Nats-Pin-Id`) carried by the first message delivered to a newly
     * pinned client (ADR-42), or null when the message has no pin id. Pass it back as the `id` pull
     * field on subsequent fetches to retain the pin.
     */
    public function pinIdOf(NatsMessage $message): ?string
    {
        $headers = NatsHeaders::fromWireBlock($message->rawHeaders);
        $pinId = (string) ($headers['Nats-Pin-Id'] ?? '');

        return $pinId === '' ? null : $pinId;
    }

    /**
     * Issues a JetStream API request, translating a no-responders error into a JetStreamException
     * (code 503) so callers catching JetStreamException are not surprised by a bare NatsException
     * (e.g. publishing to a subject not bound to any stream, or with JetStream disabled).
     *
     * @param array<string,string>|null $headers
     * @param bool $resendOnReconnect Whether the frame goes out once more when the connection it went out on is
     *        replaced before the reply came (#249): a publish() with a Nats-Msg-Id, under
     *        {@see \IDCT\NATS\Connection\NatsOptions::$resendJetStreamPublishOnReconnect}.
     */
    private function jsRequest(string $subject, string $payload, ?array $headers = null, bool $resendOnReconnect = false): NatsMessage
    {
        try {
            if ($resendOnReconnect && $headers !== null) {
                return $this->client->requestResendingOnReconnect($subject, $payload, $headers, self::isDuplicateMessageInProcess(...))->await();
            }

            return $headers === null
                ? $this->client->request($subject, $payload)->await()
                : $this->client->requestWithHeaders($subject, $payload, $headers)->await();
        } catch (JetStreamException $e) {
            throw $e;
        } catch (NatsException $e) {
            throw JetStreamRequest::normalizeNoResponders($e, $subject);
        }
    }

    /**
     * Whether a publish reply is `409 duplicate message id is in process` (err_code 10158, NATS 2.11+): the stream is
     * still storing a publish with the same Nats-Msg-Id. Once a publish's frame went out a second time after a reconnect
     * (#249), that is the answer to the second frame while the first is still on its way to being stored, not the
     * outcome. Called from the delivery of the reply inbox: never suspends or throws.
     */
    private static function isDuplicateMessageInProcess(NatsMessage $reply): bool
    {
        $data = json_decode($reply->payload, true);
        if (!is_array($data) || !is_array($data['error'] ?? null)) {
            return false;
        }

        /** @var array<string,mixed> $error */
        $error = $data['error'];

        return ApiErrCode::fromEnvelope($error) === ApiErrCode::STREAM_DUPLICATE_MESSAGE_CONFLICT;
    }

    /**
     * Publishes to a stream subject and returns the JetStream publish acknowledgment.
     *
     * Optional headers can be attached: arbitrary `$headers`, a `$msgId` for server-side
     * de-duplication within the stream's `duplicate_window` (emitted as `Nats-Msg-Id`), and a per-
     * message `$ttl` (emitted as `Nats-TTL`; requires the stream to be created with `allow_msg_ttl`).
     * The TTL accepts an integer number of seconds, a Go duration string, or "never". `$msgId` works on
     * NATS 2.2+; `$ttl` requires NATS 2.11+ (the `allow_msg_ttl` stream create call fails on older servers).
     *
     * Optimistic-concurrency preconditions can be attached so the append only succeeds when the stream
     * is in the expected state (the server rejects a mismatch with a `JetStreamException`):
     * `$expectedStream` (Nats-Expected-Stream), `$expectedLastSequence` (Nats-Expected-Last-Sequence),
     * `$expectedLastSubjectSequence` (Nats-Expected-Last-Subject-Sequence - `0` asserts "no prior
     * message on this subject"), and `$expectedLastMsgId` (Nats-Expected-Last-Msg-Id). With
     * `$expectedLastSubjectSequence` on a replicated stream, a conflict comes as err_code 10071
     * ({@see ApiErrCode::STREAM_WRONG_LAST_SEQUENCE}) or, while another write to the subject is still being
     * proposed (NATS 2.11+), 10164 ({@see ApiErrCode::STREAM_WRONG_LAST_SEQUENCE_CONSTANT}); either is
     * passed on unchanged.
     *
     * @param array<string,string> $headers Additional message headers.
     * @param string|null          $msgId   Optional de-duplication id (`Nats-Msg-Id`).
     * @param int|string|null      $ttl     Optional per-message TTL (`Nats-TTL`).
     * @param string|null          $expectedStream              Optional expected target stream name.
     * @param int|null             $expectedLastSequence        Optional expected stream last sequence.
     * @param int|null             $expectedLastSubjectSequence Optional expected per-subject last sequence (0 = none).
     * @param string|null          $expectedLastMsgId           Optional expected last `Nats-Msg-Id`.
     * @return Future<PubAck>
     */
    public function publish(
        string $subject,
        string $payload,
        array $headers = [],
        ?string $msgId = null,
        int|string|null $ttl = null,
        ?string $expectedStream = null,
        ?int $expectedLastSequence = null,
        ?int $expectedLastSubjectSequence = null,
        ?string $expectedLastMsgId = null,
    ): Future {
        return async(function () use ($subject, $payload, $headers, $msgId, $ttl, $expectedStream, $expectedLastSequence, $expectedLastSubjectSequence, $expectedLastMsgId): PubAck {
            if ($msgId !== null) {
                if ($msgId === '') {
                    throw new JetStreamException('Nats-Msg-Id must not be empty');
                }

                $headers['Nats-Msg-Id'] = $msgId;
            }

            if ($ttl !== null) {
                $headers['Nats-TTL'] = MessageTtl::format($ttl);
            }

            if ($expectedStream !== null && $expectedStream !== '') {
                $headers['Nats-Expected-Stream'] = $expectedStream;
            }

            // Sequence preconditions may legitimately be 0 ("expect no prior message"), so compare to
            // null rather than truthiness.
            if ($expectedLastSequence !== null) {
                $headers['Nats-Expected-Last-Sequence'] = (string) $expectedLastSequence;
            }

            if ($expectedLastSubjectSequence !== null) {
                $headers['Nats-Expected-Last-Subject-Sequence'] = (string) $expectedLastSubjectSequence;
            }

            if ($expectedLastMsgId !== null && $expectedLastMsgId !== '') {
                $headers['Nats-Expected-Last-Msg-Id'] = $expectedLastMsgId;
            }

            $message = $this->publishWithRetry(
                $subject,
                $payload,
                $headers === [] ? null : $headers,
                $msgId !== null && $this->client->options()->resendJetStreamPublishOnReconnect,
            );

            return $this->parsePublishAck($message);
        });
    }

    /**
     * Issues a JetStream publish request, retrying when the JetStream API momentarily has no responder
     * (a 503 - e.g. a brief leadership change or the API not yet wired up after reconnect). Mirrors
     * nats.go `RetryAttempts`/`RetryWait` and nats.java's publish retry (#29).
     *
     * @param array<string,string>|null $headers
     * @param bool $resendOnReconnect See {@see jsRequest()}: each attempt is a request of its own, which may write its
     *        frame once more after a reconnect.
     */
    private function publishWithRetry(string $subject, string $payload, ?array $headers, bool $resendOnReconnect): NatsMessage
    {
        $attempts = max(1, $this->publishRetryAttempts);

        for ($attempt = 1; ; $attempt++) {
            try {
                return $this->jsRequest($subject, $payload, $headers, $resendOnReconnect);
            } catch (JetStreamException $e) {
                // Only transient "no responder" failures are retried; a real publish error (bad
                // subject, precondition mismatch, ...) is surfaced immediately.
                if ($e->getCode() !== 503 || $attempt >= $attempts) {
                    throw $e;
                }

                delay(max(0, $this->publishRetryWaitMs) / 1000);
            }
        }
    }

    /**
     * Publishes a scheduled message using the NATS message scheduler headers (ADR-51). The target stream
     * must be created with `allow_msg_schedules` enabled (and `allow_msg_ttl` when a schedule TTL is
     * used). The schedule expression may be `@at <RFC3339>`, `@every <duration>`, a 6-field cron
     * expression or a predefined alias (`@daily`, `@hourly`, ...) - build it with the {@see Schedule} helper.
     *
     * A one-off `@at` schedule (with an optional TTL) needs NATS server 2.12+, and everything else 2.14+:
     * `@every`, cron and the predefined aliases, and the `$source`, `$timeZone` and `$rollup` headers. The call
     * does not read the server version to decide anything (ADR-44, #272): the server the client is connected
     * to may not be the one that stores the schedule, so the schedule is always published and that server
     * decides. A 2.12 server rejects a recurring pattern with its own 400 ("message schedules pattern is
     * invalid"), raised as a {@see JetStreamException}, and stores an `@at` schedule while ignoring
     * Nats-Schedule-Source and Nats-Schedule-Rollup without an error: use those two only once the servers
     * that hold the stream run 2.14+.
     *
     * @param string      $schedule    Schedule expression (@at / @every / cron / predefined alias).
     * @param string|null $scheduleTtl Optional Nats-Schedule-TTL (requires `allow_msg_ttl` on the stream).
     * @param string|null $source      Optional Nats-Schedule-Source: a subject (no wildcards) whose last
     *                                 message the schedule publishes to the target instead of $payload;
     *                                 $payload and its headers are the fallback when that subject has no
     *                                 message. The server wants it inside the stream and apart from the
     *                                 target and the schedule subject (2.14+).
     * @param string|null $timeZone    Optional IANA time zone, valid for cron schedules only (2.14+).
     * @param bool        $rollup      When true, emits Nats-Schedule-Rollup: sub, which sets a subject
     *                                 rollup on the message the schedule produces, so the target subject
     *                                 keeps only that latest message (2.14+). One schedule per schedule
     *                                 subject is the scheduler's own rule, with or without it.
     * @return Future<PubAck>
     */
    public function publishScheduled(
        string $scheduleSubject,
        string $targetSubject,
        string $payload,
        string $schedule,
        ?string $scheduleTtl = null,
        ?string $source = null,
        ?string $timeZone = null,
        bool $rollup = false,
    ): Future {
        return async(function () use ($scheduleSubject, $targetSubject, $payload, $schedule, $scheduleTtl, $source, $timeZone, $rollup): PubAck {
            // Trim ONCE and use the trimmed form for both validation and the wire header: headers
            // are emitted verbatim, so padding would otherwise reach the server's schedule parser.
            $schedule = trim($schedule);
            $this->assertSupportedSchedulePattern($schedule);

            if ($timeZone !== null && $timeZone !== '' && !$this->isCronSchedule($schedule)) {
                throw new JetStreamException('Nats-Schedule-Time-Zone is only valid for cron schedule expressions');
            }

            $headers = [
                'Nats-Schedule' => $schedule,
                'Nats-Schedule-Target' => $targetSubject,
            ];

            if ($scheduleTtl !== null && $scheduleTtl !== '') {
                $headers['Nats-Schedule-TTL'] = $scheduleTtl;
            }

            if ($source !== null && $source !== '') {
                $headers['Nats-Schedule-Source'] = $source;
            }

            if ($timeZone !== null && $timeZone !== '') {
                $headers['Nats-Schedule-Time-Zone'] = $timeZone;
            }

            if ($rollup) {
                $headers['Nats-Schedule-Rollup'] = 'sub';
            }

            return $this->parsePublishAck($this->jsRequest($scheduleSubject, $payload, $headers));
        });
    }

    /**
     * Parses a JetStream publish acknowledgement payload into a typed PubAck, mapping a malformed body
     * or an embedded API error to a JetStreamException.
     */
    private function parsePublishAck(NatsMessage $message): PubAck
    {
        try {
            /** @var array<string,mixed> $data */
            $data = json_decode($message->payload, true, 512, JSON_THROW_ON_ERROR);
        } catch (\JsonException $e) {
            throw new JetStreamException('Malformed JetStream publish ack: ' . $e->getMessage(), 0, $e);
        }

        /** @var array<string,mixed>|null $error */
        $error = is_array($data['error'] ?? null) ? $data['error'] : null;
        if ($error !== null) {
            $this->throwApiError(
                (string) ($error['description'] ?? 'JetStream publish error'),
                (int) ($error['code'] ?? 0),
                ApiErrCode::fromEnvelope($error),
            );
        }

        // A publish ack with neither an `error` nor a `stream` is not a valid success - nats.go
        // rejects an empty-stream ack. Without this, such a reply would hydrate as PubAck('', 0)
        // and be returned as a bogus success, masking a server/protocol fault (#121).
        if (!is_string($data['stream'] ?? null) || $data['stream'] === '') {
            throw new JetStreamException('Invalid JetStream publish ack: missing "stream" field');
        }

        return PubAck::fromArray($data);
    }

    /**
     * Atomically increments a distributed counter on a stream subject (ADR-49). The target stream must
     * be created with `allow_msg_counter` enabled. The delta is a signed or unsigned integer string
     * (e.g. "+5", "-3", "10"); the returned new total is also a string so arbitrary-precision values
     * are preserved (PHP int / JSON number precision is insufficient for large counters).
     *
     * Requires NATS server 2.12+.
     *
     * @return Future<string> The new counter value.
     */
    public function incrementCounter(string $subject, string $delta): Future
    {
        return async(function () use ($subject, $delta): string {
            $delta = trim($delta);
            if (preg_match('/^[+-]?\d+$/', $delta) !== 1) {
                throw new JetStreamException('Counter increment must be an integer string (e.g. "+5", "-3", "10")');
            }

            $message = $this->jsRequest($subject, '', ['Nats-Incr' => $delta]);

            return $this->parseCounterValue($message->payload);
        });
    }

    /**
     * Reads the current value of a distributed counter via Direct Get (last message on the subject).
     * Returns "0" when the counter has no stored message yet. The value is returned as a string to
     * preserve arbitrary precision.
     *
     * @return Future<string> The current counter value, or "0" if absent.
     */
    public function counterValue(string $stream, string $subject): Future
    {
        self::assertValidJsName($stream, 'stream');

        return async(function () use ($stream, $subject): string {
            try {
                $message = $this->directGetLastMessageForSubject($stream, $subject)->await();
            } catch (JetStreamException $e) {
                if ($e->getCode() === 404) {
                    return '0';
                }

                throw $e;
            }

            return $this->parseCounterValue($message->payload);
        });
    }

    /**
     * Parses the `{"val":"<bigint>"}` body returned by a counter publish ack or Direct Get, decoding
     * with JSON_BIGINT_AS_STRING so a large value is never truncated to a float. An embedded API error
     * is mapped to a JetStreamException.
     */
    private function parseCounterValue(string $payload): string
    {
        try {
            /** @var array<string,mixed> $data */
            $data = json_decode($payload, true, 512, JSON_THROW_ON_ERROR | JSON_BIGINT_AS_STRING);
        } catch (\JsonException $e) {
            throw new JetStreamException('Malformed counter response: ' . $e->getMessage(), 0, $e);
        }

        /** @var array<string,mixed>|null $error */
        $error = is_array($data['error'] ?? null) ? $data['error'] : null;
        if ($error !== null) {
            $this->throwApiError(
                (string) ($error['description'] ?? 'JetStream counter error'),
                (int) ($error['code'] ?? 0),
                ApiErrCode::fromEnvelope($error),
            );
        }

        $val = $data['val'] ?? null;
        if (is_int($val)) {
            return (string) $val;
        }

        if (is_string($val) && $val !== '') {
            return $val;
        }

        throw new JetStreamException('Counter response did not include a value');
    }

    /**
     * Fetches the next message for a pull consumer.
     * Uses the same setup-through-collection budget as {@see fetchBatch()}.
     *
     * @param array<string,mixed> $pull Optional pull-request fields (see {@see fetchBatch()}).
     * @return Future<NatsMessage>
     */
    public function fetchNext(string $stream, string $consumer, int $expiresMs = 3000, array $pull = []): Future
    {
        self::assertValidJsName($stream, 'stream');
        self::assertValidJsName($consumer, 'consumer');

        return async(function () use ($stream, $consumer, $expiresMs, $pull): NatsMessage {
            $messages = $this->fetchBatch($stream, $consumer, 1, $expiresMs, $pull)->await();

            return $messages[0];
        });
    }

    /**
     * Fetches a batch of messages for a pull consumer.
     *
     * One `$expiresMs + 1000` ms budget covers inbox setup, reconnect, publication, collection and
     * cleanup. A delayed send shortens the wire expiry to leave 100 ms for its response; an idle
     * heartbeat that no longer fits is omitted, together with its local heartbeat-miss check.
     * An empty result at this deadline throws the usual JetStreamException with code 408. A pull whose publish the
     * server refuses for lack of permission (-ERR 'Permissions Violation for Publish to "$JS.API.CONSUMER.MSG.NEXT.
     * <stream>.<consumer>"') fails at once with a {@see PermissionViolationException} naming that subject, which is not
     * a JetStreamException, instead of ending as an empty pull at the deadline (#260). A pull that has received a
     * message is not refused: the message shows that its own publish got through, so the -ERR answered another publish
     * to the subject, and the pull goes on to its usual end; one that has received no message (a heartbeat does not
     * count) is refused, whichever publish the -ERR answers (as for requestMany(), #258). Frames that came ahead of the
     * -ERR and another fiber's read had not delivered yet are delivered first: a message among them counts as received,
     * and a terminal status among them decides as it would without the -ERR. A refusal whose subject the client cannot
     * match to the pull's (an account's subject mapping, #259) is not seen: the pull
     * ends as one nothing answers, as an empty one at the deadline (the 408), or, with an `idle_heartbeat`, with the
     * missed-heartbeat JetStreamException (code 0) once two intervals pass with nothing. A server PING that the fetch's
     * own read brings in is answered without holding the fetch: it waits for the PONG's write only within its deadline,
     * and a refusal another fiber's read brings ends that wait; the same holds while drain() runs, the PONG then the
     * drain's to finish. A read without an operation of its own (processIncoming(), a serving loop's) whose chunk
     * carries a delivery for the pull queues it ahead of the PONG it owes, so the pull's message or terminal status is
     * not left behind that PONG when the refusal comes.
     *
     * The optional `$pull` array carries ADR-42 priority-group fields and general pull options:
     * `group`, `id` (pin id), `min_pending`, `min_ack_pending`, `priority` (0-9), `max_bytes`,
     * `no_wait`, and `idle_heartbeat` (nanoseconds, ADR-13; must not exceed 50% of expires or an
     * InvalidArgumentException is thrown; the fetch loop absorbs the resulting status-100 heartbeat
     * frames and fails fast with a heartbeat-miss JetStreamException when two intervals pass with
     * no frame at all, #153). Any other key is rejected with a JetStreamException instead of
     * being silently dropped (#132). When a consumer is pinned, the first delivered message carries
     * a `Nats-Pin-Id` header (read it with {@see pinIdOf()}); a stale pin id yields a 423 status
     * surfaced as a JetStreamException with code 423.
     *
     * The priority-group `$pull` fields require NATS server 2.11+ (the `prioritized` policy 2.12+);
     * a plain `{batch, expires}` fetch works on any JetStream server.
     *
     * @param array<string,mixed> $pull Optional pull-request fields.
     * @param (callable(int $code, string $description):void)|null $onTerminalStatus Invoked once, after
     *        a non-empty (partial) batch, when the pull ended with a terminal status (>=400) that
     *        arrived mid-batch. The partial batch is still returned (nats.go parity); this only makes a
     *        non-routine termination (e.g. 409 consumer deleted, 423 stale pin) observable. Routine
     *        batch-completion codes (404/408) flow through too - inspect the code (#92).
     * @return Future<list<NatsMessage>>
     */
    public function fetchBatch(
        string $stream,
        string $consumer,
        int $batch,
        int $expiresMs = 3000,
        array $pull = [],
        ?callable $onTerminalStatus = null,
    ): Future {
        self::assertValidJsName($stream, 'stream');
        self::assertValidJsName($consumer, 'consumer');

        return async(function () use ($stream, $consumer, $batch, $expiresMs, $pull, $onTerminalStatus): array {
            if ($expiresMs <= 0) {
                throw new JetStreamException('Pull fetch expiresMs must be greater than zero');
            }

            if ($batch <= 0) {
                throw new JetStreamException('Pull fetch batch must be greater than zero');
            }

            $payload = $this->buildPullRequest($batch, $expiresMs, $pull);

            $subject = $this->apiSubject(JetStreamApi::CONSUMER_MSG_NEXT_PREFIX) . $stream . '.' . $consumer;
            $json = json_encode($payload, JSON_THROW_ON_ERROR);

            $budget = new BatchReadBudget($expiresMs + 1000);
            $finished = new DeferredCancellation();
            $sendBudget = new CompositeCancellation($budget->cancellation(), $finished->getCancellation());

            $inbox = Inbox::generate($this->client->options()->inboxPrefix . '.JS.FETCH');
            $messages = [];
            /** @var array{code: int, description: string}|null $terminalStatus */
            $terminalStatus = null;

            // When idle heartbeats were requested (ADR-13), the server emits a status-100 frame at
            // least every idle_heartbeat interval, so any frame on the inbox proves it is alive.
            // Track the last arrival (monotonic) to detect a dead server/route mid-window (#153);
            // buildPullRequest() already validated the value, the is_int check only narrows the type.
            $idleHeartbeatNs = isset($pull['idle_heartbeat']) && is_int($pull['idle_heartbeat']) ? $pull['idle_heartbeat'] : null;
            $lastActivityNs = hrtime(true);
            /** @var string|null $inboxRejection The -ERR the server rejected the inbox with, when it did (#175). */
            $inboxRejection = null;

            // Guarded (#175): a 'maximum subscriptions exceeded' -ERR read before the server is known to hold the
            // inbox - by this fiber's read or any other's, the heartbeat's say - records the rejection here and
            // ends the read below, so that the fetch fails at once, loudly, instead of waiting out its deadline
            // and reporting an empty pull (a 408).
            $onReply = static function (NatsMessage $msg) use (&$messages, &$terminalStatus, &$lastActivityNs, $finished, $batch): void {
                $lastActivityNs = hrtime(true);

                $headers = NatsHeaders::fromWireBlock($msg->rawHeaders);
                $status = (int) ($headers['Status'] ?? 0);

                if ($status === 100) {
                    return;
                }

                if ($status >= 400) {
                    $terminalStatus = [
                        'code' => $status,
                        'description' => trim((string) ($headers['Description'] ?? '')),
                    ];
                    $finished->cancel();

                    return;
                }

                $messages[] = $msg;
                if (count($messages) >= $batch) {
                    $finished->cancel();
                }
            };
            $onRejected = static function (string $serverError) use (&$inboxRejection, $finished): void {
                $inboxRejection ??= $serverError;
                $finished->cancel();
            };

            try {
                try {
                    $sid = $this->client->subscribeGuarded($inbox, $onReply, $onRejected, $budget->cancellation())->await();
                } catch (TimeoutException $e) {
                    $this->throwIfInboxRejected('JetStream pull fetch', $inbox, $inboxRejection, $e);

                    throw new JetStreamException('No messages received within timeout', 408, $e);
                } catch (ConnectionException $e) {
                    // The SUB write failed, and the new server rejected the reconnect's replay of the SUB: the replay
                    // recorded the rejection, and the subscribe reports it. Said in the fetch's terms.
                    $this->throwIfInboxRejected('JetStream pull fetch', $inbox, $inboxRejection, $e);

                    throw $e;
                }
                // Slow-consumer exemption (#118/#120 twin): one default 128 KiB read chunk can carry well
                // over the 1024-frame per-sub cap in small-payload pull deliveries, and readIncoming
                // enqueues every frame of a chunk before draining - without the exemption the head of the
                // batch is DropOldest-discarded silently. The server counted those as delivered: on an
                // explicit-ack consumer they redeliver late (skewed order, inflated num_delivered); with
                // max_deliver=1 they are lost permanently. Memory stays bounded by the requested batch.
                $this->client->markSubscriptionUnbounded($sid);
                // Watched before the pull is published (#260): nats-server answers a pull the connection's user may not
                // publish with -ERR 'Permissions Violation for Publish to "<subject>"' and keeps the connection open, so
                // no message and no status can come for it. Whichever fiber's read meets the -ERR records it and ends
                // this fetch's read, and the fetch fails at once instead of waiting out its deadline and ending as an
                // empty pull (a 408). The refusal also cancels $finished, so that a fetch still waiting for its PUB to
                // complete - the bytes on the wire, the writer not resumed yet - stops waiting too (review of #264).
                $this->client->watchPublishRefusal($sid, $subject, static function () use ($finished): void {
                    $finished->cancel();
                });

                try {
                    // Rejected while this fiber waited for the SUB write: no pull is sent for a dead inbox, whose
                    // deliveries nobody would take.
                    $this->throwIfInboxRejected('JetStream pull fetch', $inbox, $inboxRejection);

                    try {
                        $this->client->publishWithin(
                            $subject,
                            function () use ($payload, $json, $budget, &$messages, &$terminalStatus, &$idleHeartbeatNs, &$lastActivityNs): ?string {
                                if ($messages !== [] || $terminalStatus !== null) {
                                    return null;
                                }
                                // Keep the ordinary pull unchanged while it fits; otherwise use the same
                                // margin on every attempt, with no discontinuous extra second of grace.
                                $expiresNs = min((int) $payload['expires'], $budget->remainingNs() - self::PULL_RESPONSE_MARGIN_NS);
                                if ($expiresNs <= 0) {
                                    throw new TimeoutException('Pull lifetime exhausted before sending');
                                }
                                $request = $payload;
                                $request['expires'] = $expiresNs;
                                // An omitted heartbeat stays omitted if this shortened send needs a retry.
                                if ($idleHeartbeatNs === null || 2 * $idleHeartbeatNs > $expiresNs) {
                                    unset($request['idle_heartbeat']);
                                    $idleHeartbeatNs = null;
                                }
                                $lastActivityNs = hrtime(true);

                                return $request === $payload ? $json : json_encode($request, JSON_THROW_ON_ERROR);
                            },
                            $inbox,
                            $sid,
                            $sendBudget,
                            function () use ($inbox, &$inboxRejection): void {
                                $this->throwIfInboxRejected('JetStream pull fetch', $inbox, $inboxRejection);
                            },
                        )->await();
                    } catch (TimeoutException $e) {
                        $this->throwIfInboxRejected('JetStream pull fetch', $inbox, $inboxRejection, $e);
                        // A refusal cancels the wait for the publish through $finished: it is settled below, once what
                        // is queued for the inbox has been delivered, and is no empty pull.
                        if ($messages === [] && $terminalStatus === null && $this->client->publishRefusalOf($sid) === null) {
                            throw new JetStreamException('No messages received within timeout', 408, $e);
                        }
                    } catch (ConnectionException $e) {
                        if ($messages === [] || $this->client->state() === ConnectionState::Open) {
                            throw $e;
                        }

                        return $messages;
                    }

                    // Bound the pull by the server expiry (plus slack), and - when heartbeats were
                    // requested - by the heartbeat-miss deadline (2 silent intervals, nats.go
                    // ErrNoHeartbeat parity). Each wait's cancellation cancels the underlying socket
                    // read so a silent server cannot hang the fetch indefinitely.

                    while (count($messages) < $batch && $terminalStatus === null) {
                        // The inbox was rejected, by an -ERR another fiber's read met: no reply can come on it (#175).
                        $this->throwIfInboxRejected('JetStream pull fetch', $inbox, $inboxRejection);

                        // An -ERR refused a publish to the pull's subject (#260). What another fiber's read queued for the
                        // inbox ahead of it and has not delivered yet - held up behind an earlier subscription's handler -
                        // is delivered first (review of #264), and a terminal status there decides as it would without
                        // the -ERR. With no message the pull is refused, whichever publish the -ERR answered, and the
                        // fetch fails below. A message shows that this pull's own publish got through, and the fetch
                        // publishes no more once it holds one: the -ERR answered another publish to the subject, another
                        // fetch of the consumer or a plain publish, so the pull goes on to its usual end and no later
                        // -ERR for the subject refuses it (as for requestMany(), #258). Only a message counts: a
                        // heartbeat does not show that the pull's latest publish got through, since a fetch whose publish
                        // failed sends it again after the reconnect. A refusal the client cannot match to the subject
                        // (#259) is not recorded: the pull goes on as one nothing answers, to the heartbeat check below
                        // or its deadline.
                        if ($this->client->publishRefusalOf($sid) !== null) {
                            $this->client->deliverWhatIsQueuedFor($sid);
                            if ($messages === []) {
                                break;
                            }

                            $this->client->unwatchPublishRefusal($sid);

                            continue;
                        }

                        $nowNs = hrtime(true);
                        if ($budget->remainingNs() === 0 || $budget->cancellation()->isRequested()) {
                            break;
                        }

                        $waitUntilNs = $nowNs + $budget->remainingNs();
                        if ($idleHeartbeatNs !== null) {
                            $missAtNs = $lastActivityNs + 2 * $idleHeartbeatNs;
                            if ($nowNs >= $missAtNs) {
                                // Two heartbeat intervals of silence: the server (or route) is gone.
                                // A partial batch is still returned - those messages are real - but an
                                // empty fetch fails fast instead of sitting out the full deadline.
                                if ($messages !== []) {
                                    break;
                                }

                                throw new JetStreamException(sprintf(
                                    'JetStream pull fetch missed idle heartbeats: no message or heartbeat received for %d ms (2 x idle_heartbeat)',
                                    intdiv(2 * $idleHeartbeatNs, 1_000_000),
                                ));
                            }

                            $waitUntilNs = min($waitUntilNs, $missAtNs);
                        }

                        $waitCancellation = new TimeoutCancellation(($waitUntilNs - $nowNs) / 1e9);
                        try {
                            $read = $this->client->readIncomingForOperation($waitCancellation, $sid)->await();
                            // The read ends when the inbox is dropped, with the rejection recorded: fail now, not after
                            // the idle pause (#175).
                            $this->throwIfInboxRejected('JetStream pull fetch', $inbox, $inboxRejection);

                            if (!$read->consumedBytes) {
                                // Only a genuinely idle read yields 1 ms; a read that consumed bytes but
                                // completed no frame yet (a chunked batch payload) loops immediately so the
                                // rest of the payload already buffered is drained without an idle sleep (#119).
                                delay(0.001, cancellation: $waitCancellation);
                            }
                        } catch (CancelledException) {
                            // This wait segment ended (overall deadline or a heartbeat check came due);
                            // loop around to re-evaluate the deadlines against fresh activity.
                        } catch (ConnectionException $e) {
                            // The read failed with the connection going: lost, with waiting for a reconnect disabled
                            // (#178), closed with reconnect off, or ended
                            // by a reconnect that gave up or by a fatal -ERR. A partial batch is still returned, as above:
                            // those messages are real, and the server counted them as delivered. So is it after a fatal
                            // -ERR whose reconnect has reopened the connection by now (#196): the failure ended the
                            // connection the messages came on, whatever the reconnect did since. A failure that leaves the
                            // connection open still fails the fetch: a full queue, a handler's own, an -ERR the server
                            // keeps the connection open for.
                            if ($messages === [] || ($this->client->state() === ConnectionState::Open && !$this->client->endedTheConnection($e))) {
                                throw $e;
                            }

                            return $messages;
                        }
                    }
                } finally {
                    $refusal = $this->client->publishRefusalOf($sid);
                    $this->client->unwatchPublishRefusal($sid);
                    // The inbox is released locally and its UNSUB sent. Once the server has refused the pull, the
                    // fetch does not wait for the UNSUB's write to complete: it finishes in the background, and the
                    // refusal, which cancelled $finished, ends the wait at once (review of #264).
                    $this->client->releaseSubscriptionWithin($sid, $refusal === null ? $budget->cancellation() : $finished->getCancellation())->await();
                }

                if ($messages === []) {
                    if ($terminalStatus !== null) {
                        throw new JetStreamException(
                            $this->formatPullTerminalStatusMessage($terminalStatus['code'], $terminalStatus['description']),
                            $terminalStatus['code'],
                        );
                    }

                    $this->throwIfPullRefused($subject, $refusal);

                    throw new JetStreamException('No messages received within timeout', 408);
                }

                // A terminal status arrived AFTER >=1 message: the partial batch is returned (nats.go
                // parity), but surface the status so a caller can observe a non-routine mid-batch
                // termination (e.g. the consumer was deleted) instead of only learning on the next pull.
                if ($terminalStatus !== null && $onTerminalStatus !== null) {
                    $onTerminalStatus($terminalStatus['code'], $terminalStatus['description']);
                }

                return $messages;
            } finally {
                $budget->stop();
            }
        });
    }

    /**
     * Tells why a pull from a durable consumer ended with status 503 (no responders), by asking the server for the
     * consumer (CONSUMER.INFO) while it watches the connection the pull came on.
     *
     * A pull is a request to `$JS.API.CONSUMER.MSG.NEXT.<stream>.<consumer>`, and nats-server answers it with 503
     * whenever nothing is subscribed to that subject. That is so when the consumer or its stream does not exist, and
     * also while a server that is going away has already stopped the consumer and not yet closed the connection: in
     * a graceful stop, or in lame duck mode. NATS 2.15 stops each durable consumer on a file stream in about 10 ms, so
     * with many of them that moment is long enough for pulls to land in it. {@see fetchBatch()} reports both as the
     * same JetStreamException(503), and a consumer loop that reads it as a missing consumer ends, or creates the
     * consumer again on the server that is going away (ideaconnect/symfony-nats-messenger#106). On a cluster there is
     * a third case: for a moment after a consumer was made, the client's server may not yet know who serves its pulls
     * (#436). The cause is then {@see NoRespondersCause::ConsumerFound}, and the pull is to be sent again after a
     * short pause.
     *
     * The answer to CONSUMER.INFO tells them apart. A server that stays answers it at once: with the consumer, or with
     * a 404. A server that is going away does not answer it. A graceful stop shuts the server's eventing down, which
     * drops every JetStream API reply from then on, before it stops the first consumer, and closes the connection
     * after the last; lame duck mode stops JetStream, whose API then answers nothing, before it tells the clients it is
     * going away (INFO `ldm`) and closes their connections over its lame duck duration. Measured on nats-server 2.15.2
     * with 48 consumers on a file stream, pulling from one of them: after SIGTERM, CONSUMER.INFO went unanswered from
     * about 110 ms until the close, about 570 ms in, and the pulls got 503 between about 300 and 550 ms, at a different
     * moment in each round, always after the API had gone silent; after SIGUSR2 (lame duck mode), pulls got 503 from
     * 50 ms on, CONSUMER.INFO went unanswered from 45 ms on, and the client read the lame duck INFO about 515 ms in,
     * the connection staying open. nats-server 2.14.10 and 2.15.3 changed both: a graceful stop closes the client
     * connections before it stops JetStream, and lame duck mode keeps JetStream running until it has closed them, so
     * a client of such a server sees its connection close and its pulls get no 503 from the stop. Measured on both
     * with 48 consumers on a file stream: after SIGTERM the connection closed within 0.5 ms in 11 of 12 rounds and at
     * 50 ms in one, before any 503; after SIGUSR2 the lame duck INFO came within 1 ms, and pulls and CONSUMER.INFO
     * were answered as before. Releases before them, 2.15.0 to 2.15.2 and 2.12.15 among them, stop in the order
     * described above. The causes:
     *
     *  - {@see NoRespondersCause::ConsumerNotFound} or {@see NoRespondersCause::StreamNotFound}: the 404 (err_code
     *    10014 or 10059; a 404 without err_code is taken for the consumer's).
     *  - {@see NoRespondersCause::ConsumerFound}: the consumer exists, and nothing served its pulls for a moment.
     *  - {@see NoRespondersCause::JetStreamError}: another JetStream error, or no responder for the question either.
     *  - {@see NoRespondersCause::ServerGoingAway}: the connection the pull came on left the client's use before an
     *    answer was read: the client closed it, is recovering it, has replaced it or is draining it, the application
     *    is closing it, or its server announced lame duck mode. Read the pull as empty, and pull again after a pause:
     *    once the server has closed the connection the next pull goes out on the connection that follows, and until
     *    then - lame duck mode keeps it open for its grace period, and the client stays on it (#265) - a pull gets
     *    the 503 again at once, and this answers ServerGoingAway at once, without asking.
     *  - {@see NoRespondersCause::NoAnswer}: nothing answered within the timeout, on a connection that stays: a user
     *    allowed to pull but not to ask for consumer info, a server too busy to answer, or a server whose graceful
     *    stop takes longer than the timeout, as one released before 2.14.10 and 2.15.3 closes the connections only
     *    once it has stopped every consumer. The server refuses the question of such a user at once, with a
     *    permissions violation (read as soon as it comes since client 2.30.0), and the connection is then watched
     *    until the timeout all the same, as a server going away refuses it too: that user still tells a server going
     *    away from one that stays.
     *
     * The question waits for its answer only while that connection stays. The client keeps a request waiting for its
     * reply across a reconnect, up to its timeout, but the server that would have answered this one is gone, and an
     * answer read once the connection has left - from the server that follows, say, when the question's write failed
     * and it went out on the new connection - is not about the 503 of the one before: the cause is ServerGoingAway
     * then. The wait looks at the connection every 20 ms, and a question it gives up is cancelled. When the
     * connection has already left, or its server announced lame duck mode, nothing is asked. Call it right after the
     * pull's 503: it watches the connection that is current when it is called, which is the pull's unless something
     * reconnected in between. On a server that stays this costs one round trip; call it only after a pull's 503, since
     * every other status already says what it means.
     *
     * @param int|null $timeoutMs How long the question may wait for its answer on a connection that stays; null for
     *                            the client's request timeout.
     * @return Future<NoRespondersCause>
     *
     * @throws \InvalidArgumentException When $timeoutMs is not positive.
     */
    public function diagnoseNoResponders(string $stream, string $consumer, ?int $timeoutMs = null): Future
    {
        self::assertValidJsName($stream, 'stream');
        self::assertValidJsName($consumer, 'consumer');
        if ($timeoutMs !== null && $timeoutMs <= 0) {
            throw new \InvalidArgumentException('The timeout of diagnoseNoResponders() must be a positive number of milliseconds');
        }

        return async(function () use ($stream, $consumer, $timeoutMs): NoRespondersCause {
            $generation = $this->client->connectionGeneration();
            if ($this->connectionLeftSince($generation)) {
                return NoRespondersCause::ServerGoingAway;
            }

            $subject = $this->apiSubject(JetStreamApi::CONSUMER_INFO_PREFIX) . $stream . '.' . $consumer;
            $giveUp = new DeferredCancellation();
            // The question's own time, which a refusal of it still watches the connection for.
            $questionTime = new TimeoutCancellation(($timeoutMs ?? $this->client->options()->requestTimeoutMs) / 1000);
            $question = $this->client->request($subject, '{}', $timeoutMs, $giveUp->getCancellation());

            $this->awaitWhileTheConnectionStays($generation, $question, $giveUp);

            if ($this->connectionLeftSince($generation)) {
                return NoRespondersCause::ServerGoingAway;
            }

            try {
                $answer = $question->await();
            } catch (\Exception $failure) {
                // The question ended unanswered: with the connection's exception, the request's timeout, its inbox
                // refused, or a write that failed on the new connection too (the raw transport error then). The
                // server had no responder for the question either when it says so: JetStream is not there to
                // answer it.
                if ($failure instanceof PermissionViolationException) {
                    return $this->watchTheConnectionUntil($generation, $questionTime);
                }

                return $failure instanceof NatsException && str_contains($failure->getMessage(), 'No responders')
                    ? NoRespondersCause::JetStreamError
                    : NoRespondersCause::NoAnswer;
            }

            try {
                $this->decodeApiResponse($answer);
            } catch (JetStreamException $error) {
                if ($error->getCode() !== 404) {
                    return NoRespondersCause::JetStreamError;
                }

                return $error->getErrCode() === ApiErrCode::STREAM_NOT_FOUND
                    ? NoRespondersCause::StreamNotFound
                    : NoRespondersCause::ConsumerNotFound;
            }

            return NoRespondersCause::ConsumerFound;
        });
    }

    /**
     * The cause of a 503 when the question was refused for lack of permission (a user who may pull but not ask for
     * consumer info): the refusal comes at once, from a server that stays as from one going away, and tells nothing.
     * So the connection is watched for the rest of the question's time, as while a question waits unanswered: a server
     * going away closes it or announces lame duck mode, ServerGoingAway; one that stays keeps it, NoAnswer at the
     * deadline. The watch reads the socket, as the question's wait did, since the client reads it only while something
     * waits: without a read, neither the close nor the lame duck INFO would be seen. Before client 2.30.0 the refused
     * question waited out its timeout, which watched the connection the same way.
     *
     * It looks at the connection every 20 ms whatever the reads do, the same way {@see awaitWhileTheConnectionStays()}
     * watches the question's wait. The reads run one after another in a fiber of their own, each bounded by the
     * question's time, until the watch ends them or the question's time is over. That fiber has no subscription of
     * its own, so no wake-up, and a read without one that is the first to notice a lost connection runs the reconnect
     * itself and waits for all of it
     * ({@see \IDCT\NATS\Connection\NatsConnection::readIncomingForOperation()}). The fiber is awaited only until the
     * next look, so when it is still inside such a read the look sees the connection left and the cause is
     * ServerGoingAway, while the fiber keeps running the reconnect on its own (#257). A read that consumed nothing is
     * followed by a 1 ms pause, as in the client's other wait loops: on a transport whose idle read returns at once
     * the fiber would otherwise spin, and no timer of the process, the question's deadline included, would fire
     * again (#256). Once the watch returns, $watchEnd is cancelled, which is $readTime's own end requested: a read of
     * the fiber still waiting on the socket ends with it ({@see \IDCT\NATS\Connection\NatsConnection::readIncomingForOperation()}'s
     * own cancellation), while a reconnect it is running itself goes on, unhandled
     * (`testTheWatchsReadOfTheSocketEndsWithTheWatch`, `testAReconnectThatTheWatchsReadStartedMayFailAfterTheWatchHasReturned`).
     */
    private function watchTheConnectionUntil(int $generation, Cancellation $questionTime): NoRespondersCause
    {
        $watchEnd = new DeferredCancellation();
        $readTime = new CompositeCancellation($questionTime, $watchEnd->getCancellation());
        // The reads of the socket, one after the other until the question's time is over or the watch ends.
        $reads = async(function () use ($readTime): void {
            while (!$readTime->isRequested()) {
                $pause = 0.0;
                try {
                    if (!$this->client->readIncomingForOperation($readTime)->await()->consumedBytes) {
                        // Nothing read - an idle transport whose read returns at once, or another fiber's read:
                        // yield, so that the event loop goes on and the deadlines fire (#256).
                        $pause = 0.001;
                    }
                } catch (\Throwable) {
                    // A read that fails: the connection is gone, which the look sees, or it stays, and a pause
                    // keeps the reads from spinning. A read ended by the watch's time ends the loop.
                    $pause = self::NO_RESPONDERS_LOOK_SECONDS;
                }

                if ($pause > 0.0) {
                    try {
                        delay($pause, cancellation: $readTime);
                    } catch (CancelledException) {
                        // The question's time is over, or the watch has ended.
                    }
                }
            }
        });

        try {
            $this->awaitWhileTheConnectionStays($generation, $reads, $watchEnd, $questionTime);
        } finally {
            $watchEnd->cancel();
            $reads->ignore();
        }

        return $this->connectionLeftSince($generation) ? NoRespondersCause::ServerGoingAway : NoRespondersCause::NoAnswer;
    }

    /**
     * Waits until $wait has completed, $until is over, or the connection that was current at $generation has left,
     * looking at the connection every 20 ms whatever $wait does. It returns with $wait still running in two cases:
     * the connection has left, and $stop is cancelled, which ends $wait; or $until is over, and $wait is the
     * caller's to end.
     *
     * @param Future<mixed> $wait
     */
    private function awaitWhileTheConnectionStays(int $generation, Future $wait, DeferredCancellation $stop, ?Cancellation $until = null): void
    {
        while (!$wait->isComplete() && !($until?->isRequested() ?? false)) {
            if ($this->connectionLeftSince($generation)) {
                // No test tells this apart from the callers' own cancel: the watch cancels $stop in its finally
                // right after this returns, and the diagnosis returns at once and drops it (a DeferredCancellation
                // cancels in its destructor). It is kept so that the helper ends $wait itself once the connection
                // has left, whatever its caller does next.
                $stop->cancel();

                return;
            }

            try {
                $wait->await(new TimeoutCancellation(self::NO_RESPONDERS_LOOK_SECONDS));
            } catch (\Throwable) {
                // The look came due, or $wait ended with an error, which its caller reads: look again.
            }
        }
    }

    /**
     * Whether the connection that was current at $generation has left the client's use, as
     * {@see diagnoseNoResponders()} reads it: the client is no longer Open on it (Closed, recovering it, draining it),
     * it has been replaced, the application is closing it, or its server announced lame duck mode. The application's
     * close counts from its start: disconnect() ends the requests waiting on the connection before it closes the
     * transport, and the client is Closed only once that close, a TLS or WebSocket close handshake say, is over.
     *
     * @phpstan-impure The connection changes while a question waits, so each call reads it afresh.
     */
    private function connectionLeftSince(int $generation): bool
    {
        return $this->client->state() !== ConnectionState::Open
            || $this->client->connectionGeneration() !== $generation
            || $this->client->isCloseRequested()
            || $this->client->serverInfo()?->lameDuckMode === true;
    }

    /**
     * Pipelined pull-consumer engine backing {@see PullConsumerIterator::handle()}. Generalizes the
     * single-shot {@see fetchBatch()} to up to `depth` CONSUMER.MSG.NEXT requests in flight at once,
     * overlapping their network round-trips with handler processing while preserving delivery order.
     *
     * One long-lived, slow-consumer-EXEMPT pull inbox ("<inboxPrefix>.JS.PULL.<nuid>.*") is subscribed for
     * the whole run and UNSUBbed once in finally. A non-suspending router buffers each status frame by
     * its reply-suffix token into the owning {@see PullInFlight} (status 100 absorbed, >=400 captured
     * raw), and each message, which carries no token, into the oldest pull still open (received>=batch
     * retires), or an infinite run's {@see PullOverflow} when none has room (#187). The engine fiber -
     * which owns every await - retires completed head pulls in issue order (draining each buffer to the
     * handler FIRST, even on a terminal/deadline retire), hands the overflow over behind them, issues
     * fresh pulls up to the effective depth, then pumps {@see \IDCT\NATS\Core\NatsClient::readIncoming()}
     * bounded by the earliest per-pull deadline.
     *
     * A grouped run's pin is remembered by the router as each data message arrives (#208): a non-empty
     * Nats-Pin-Id becomes the iterator's live pin at once, before anything can end the run, so the
     * iterator's next run asks with it however this one ends (a failure, stop(), a lost connection, the
     * client's drain()) - it used to be taken only from a batch the run retired or handed over, and a run
     * that ended before its first pull retired left the next one pulling without it, held by the server
     * until the pin's priority_timeout. Delivery takes no pin from a buffer, so an old message cannot
     * restore a pin a 423 rejected after it arrived. A grouped run pulls serially until the first batch
     * under its pin retires, or from the start with an inherited pin; a 423 clears only the pin its own
     * request sent ({@see PullInFlight::$requestedPinId}), restarting that serial acquisition, and leaves a
     * newer pin, received by this run or another run of the iterator, alone.
     *
     * Semantics preserved from the serial loop: finite ({@see PullPipelineConfig::$iterations}) runs
     * strictly serial with an exact issued-pull count and stop-on-any-error (404/408 terminal without
     * onError); infinite runs poll through routine empties (404/408, non-terminal 409) and stop once
     * on a terminal 409/error; 423 drops the pin and re-pulls; the #153 escalating idle backoff fires
     * only when a whole generation came back empty; stop() abandons the in-flight generation and
     * drain() lets it complete. Infinite mode additionally survives a reconnect by ending its pulls in
     * flight and issuing fresh ones on the new connection (#120), whether the connection was lost or
     * ended by a frame (#210), every message it received still going to the handler (#187, below).
     *
     * A stop() or drain() from another fiber ends the engine's wait at once: the pump read and the idle
     * backoff wait with the run's wake-ups from the control ({@see PullPipelineControl::stopInterruption()},
     * {@see PullPipelineControl::drainInterruption()}), each composed only while it has not fired, and the
     * flag is seen at the top of the loop once the wait ends (#181). So does the run's first wait, the
     * subscribe of its inbox (#198): a run told to stop or drain before it subscribes returns 0 without a
     * SUB, and one told while the subscribe waits for a reconnect, the SUB's write or the recovery a failed
     * write runs returns 0 at once, with no pull issued and so nothing to deliver; the cancelled subscribe
     * releases what it registered. That set-up has one requestTimeoutMs for all of it, the SUB's write
     * included; without a signal it still waits for the reconnect within it, and its running out fails the
     * run with a TimeoutException ('timed out within the operation budget'), or with the inbox's rejection
     * when the server rejected the inbox meanwhile. The flags and the wake-ups are the run's
     * own ({@see \IDCT\NATS\JetStream\Consumers\PullRunLifecycle}, #189): the iterator's stop() and drain()
     * signal every run active when they are called, each through its own, and a later handle() on the same
     * iterator starts a run with fresh ones and leaves this run's alone, where it used to clear the shared
     * flags and replace this run's wake-ups, so that this run went on next to the new one.
     *
     * A rejection of the run's inbox that another fiber's read records while the engine is not reading for it (#206) -
     * the handler's own read or an application's loop while the handler or onError waits, a read while a pull's write
     * waits, or a reconnect's replay, after a configuration reload withdrew the subscribe permission or with the new
     * server at its subscription limit - ends the run as one the engine's own read meets: the handler gets what the
     * pulls hold, and handle() throws the rejection. The engine looks at it after every wait that can let another fiber
     * run: before each pull the retire phase retires, after a terminal status's onError and after its hand-over, and
     * after the issue phase. The rejection fires a wake-up of its own, which ends the pump read and the idle backoff at
     * once ({@see PullInboxRejection}), and each pull is written through a guarded publish
     * ({@see \IDCT\NATS\Core\NatsClient::publishGuarded()}) whose guard refuses it, a retry after a failed write's
     * recovery included: no new pull and no retry goes out once the run knows its inbox was rejected, though a write the
     * transport already took, or a frame already in the reconnect buffer, still goes out. A finite run that delivered
     * its last batch throws the rejection too, and so does a run that a later pull's terminal status would have ended.
     * A stop() keeps its precedence, and a handler or onError that throws still ends the run with its own exception. The
     * run used to see such a rejection only at the top of its loop, after a refill on the dead inbox had waited out its
     * deadline (setExpiresMs() plus a second); on a server with leaf nodes or gateways, nats-server serves a pull younger
     * than 2 s whose reply subject has no local interest, so such a pull could take a batch nobody received.
     *
     * A refusal of the run's pulls for lack of permission (#260) - nats-server answers a pull the connection's user may
     * not publish to "$JS.API.CONSUMER.MSG.NEXT.<stream>.<consumer>" with -ERR 'Permissions Violation for Publish to
     * "<subject>"' and keeps the connection open - ends the run the same way, whichever fiber's read meets the -ERR:
     * the connection watches the run's pull subject, prefix included, from before the first pull to the run's end
     * ({@see \IDCT\NATS\Core\NatsClient::watchPublishRefusal()}), and the refusal goes into the latch a rejection goes
     * into ({@see PullInboxRejection::refusePublish()}), so that it reaches every check above, the guard of each pull's
     * publication and the wake-up of the pump read and the idle backoff included. The handler gets what the pulls hold,
     * no pull and no retry goes out once the refusal is recorded, and handle() throws a
     * {@see PermissionViolationException} naming the pull subject, in a finite run and an infinite one alike; onError
     * is not called, a stop() keeps its precedence, and a handler or onError that throws still ends the run with its
     * own exception. Unlike a fetch, the run is refused also when its pulls have received messages: its next pull goes
     * to the same subject from the same connection, and the permissions are the user's. The -ERR is matched by subject,
     * so a refused plain publish to the pull subject, or one left unread from an earlier refused pull, ends the run too
     * (#258), and one for a subject the account maps to another one (#259), which names the mapped subject, ends
     * nothing. Such a run used to go on pulling: a finite run ended at its pull's expiry as if the stream were empty,
     * and an infinite one sent a refused pull per depth slot every expiry plus a second, for ever, only the error
     * listener hearing of each -ERR.
     *
     * The pump reports nonfatal server -ERR failures to the error listener and logger without ending a
     * finite or infinite run or retiring its partial batch (#209). The run's own inbox rejection still
     * ends it through its rejection latch, while fatal frames and configured overflow/handler failures
     * keep the rules below, including when they share a chunk with a nonfatal server error.
     *
     * A run that ends with a failure of its own waits or writes first hands the handler what its pulls have received
     * (#197): the pump read failing with anything but the CancelledException that ends a wait (the connection lost with
     * waiting for a reconnect disabled, a reconnect that gave up, reconnect off, a fatal -ERR or a PONG the socket
     * would not take that the run does not go on past, see below, an overflow or another subscription's handler under
     * slowConsumerErrorsFailOperations or handlerErrorsFailOperations), a pull's write failing, or the server rejecting
     * the run's inbox. The server counted those messages as delivered, and lost with the run they came again only after
     * the ack wait, or never on a consumer without acks or with max_deliver 1; fetchBatch() returns its partial batch
     * for the same reason. The pulls in flight are handed over in issue order through the retire phase's delivery, an
     * infinite run's overflow behind them (#187), stop() checked before each message, though unlike the retire phase it
     * takes no group pin from them, the router having remembered it on receipt (#208); the failure is then rethrown unchanged, so that the caller still learns why the
     * run ended, and a handler that throws during that delivery ends it and is reported through the error listener and
     * the logger ({@see deliverReceivedBeforeFailing()}). A close that discards what the connection has received and
     * not delivered, a disconnect() or a drain() of the connection once its budget has run out, made before or during
     * that delivery, ends it as a stop() does, rather than run the handler after the close returned, with every ack
     * failing, as it ends every delivery of the run (#207, below); a drain() still within its budget lets it go on, the
     * handler's acks going out. An exception of the handler or of onError anywhere else still ends the run at once, the
     * other pulls' buffers left undelivered and unacked, as a stop() leaves them. Before that hand-over the run closes its
     * inbox to new deliveries (#212, {@see \IDCT\NATS\Core\NatsClient::retirePullInbox()}): UNSUB and a PING in one write
     * on an open connection, what the server sent before the UNSUB routed into the pulls until that PING's PONG, within
     * one request-timeout budget, and the inbox's local state removed, so that the server stops serving the run's pulls
     * and what is published during the hand-over stays in the stream for the next pull. The server used to serve them
     * until the run's finally released the inbox, after the hand-over, and what it delivered meanwhile was dropped.
     *
     * The client's drain() hands over what the pulls hold, and a disconnect() discards it, wherever the run is (#207),
     * as they do for the connection's own queues. Every delivery to the handler checks before each message, as it
     * checks stop(), whether a close discards what the connection has not delivered ({@see deliverPullBuffer()}): a
     * disconnect(), from the handler or from another fiber, leaves the rest of the pull being handed over undelivered
     * and unacked, for the server to deliver again after the ack wait, or never on a consumer without acks, as the
     * hand-over before a failure has since #197; the retire phase used to hand a full pull over whole, the handler
     * running after the close had returned, every ack failing. A pull a close left with messages undelivered is still
     * retired as one that brought messages, not as an empty retire, so that the run goes on to meet the close rather
     * than end as if the stream were exhausted, or end on the status that closed a pull after its messages, reported to
     * onError. A drain() within its budget hands it over. The run is a drain participant
     * ({@see PullPipelineDrainParticipant}), registered once its inbox is subscribed and removed as it ends: once the
     * drain's flush is done, the server has stopped delivering to the run's inbox and the drain has read what the
     * server sent before the inbox's UNSUB, and the drain asks the run to hand over. The request fires a wake-up that
     * the pump read and the idle backoff wait with while it has not fired, and it is checked at the top of the loop,
     * right before the idle backoff and the issue phase, and right before the pump read, since it can come while the
     * handler runs and its wake-up has then fired already. At the top of the loop the run hands every pull in flight
     * over, in issue order, each marked done right before its buffer goes out, and then its overflow (#187), stop() and
     * the discard checked before each message (a group's pin was remembered on receipt, #208), counts what it handed over in its total, and
     * returns that count, as after the iterator's drain(), while the drain waits for it within its budget. The drain's
     * deadline report counts what the overflow holds too. A drain whose budget runs out first
     * discards the rest from its deadline report on, which counts it, also while it closes the connection, the state
     * still Draining until that close is over ({@see \IDCT\NATS\Core\NatsClient::isDiscardingUndelivered()}); a handler
     * that throws ends the run with its own exception, as anywhere else, and a stop() leaves the rest undelivered. The
     * drain's future completes as the run ends, however it ends, so that a drain never waits for a run that has gone. A
     * pull written after the drain's UNSUB of the inbox is wasted (nats-server drops a pull request whose reply subject
     * has no interest), so the issue phase issues nothing while the connection is Draining, and a run with nothing left
     * in flight then ends with its count before the drain asks. A drain without a connection (its budget ran out before
     * the reconnect it waited for was done, or that reconnect gave up) asks nothing: the run's read fails, and the
     * close discards what the pulls hold. Nor does a drain whose flush a disconnect() cut short: the run fails as after
     * any disconnect(). A drain that waited for a reconnect first gets what the pulls held before the connection
     * dropped, the acks being valid on the new connection: the run leaves its pulls alone while the connection is
     * Draining, the reset at the top of the loop that ends the pulls after a reconnect (#187) skipped, and so is every
     * check of the reconnect count that sends the run back to that reset ({@see reconnectedSince()}). The client's
     * drain() used to lose it: it closed the connection under the run, whose read then failed and handed nothing over.
     *
     * An infinite run goes on after a frame that ended the connection, as it goes on after a lost connection (#210): a
     * fatal -ERR ('Stale Connection' for a client that left the server's PINGs unanswered, 'User Authentication
     * Expired' for a JWT that the jwtProvider renews on the reconnect) or a PONG the socket would not take, met by the
     * pump read with reconnect on and waiting for it enabled, the reconnect not given up and no close of the
     * application's under way ({@see goesOnAfterItsReadFailed()}). That read waited for the reconnect within its own
     * wait and then threw the frame's error (#171), and the run used to end with it although the connection was open
     * again. The error now goes to the error listener and the logger, since nothing else says why the server closed the
     * connection. What the pulls in flight hold goes to the handler as a delivery of the run: in issue order, counted
     * in its total, stop() checked before each message and a close that discards ending it, as above, its group pin
     * already remembered on receipt (#208); a handler that throws there ends the run with its own exception. The
     * pulls then leave the run, which counts them as lost with the old connection, as after an EOF (#120), and it pulls
     * again on the new connection once the reconnect is done. The server may still hold one of them: nats-server serves
     * a waiting pull on the new connection when the reconnect subscribes the run's inbox again before it next checks
     * the pull (#212), and the router gives what that pull receives to the run's open pulls, in issue order, and what
     * none of them has room for to the overflow (#187), which also takes what arrives while the handler runs the
     * hand-over with every pull marked done: it goes to the handler on the next pass, behind what the pulls held. A
     * status read in the same chunk as the frame is on its pull by then, since the read routes what its chunk brought
     * before it recovers the connection and throws (#214): once the pulls' messages have gone to the handler, each pull
     * that brought no message is classified, in issue order, as the retire phase classifies an empty retire, before
     * the pulls leave. A terminal status (a 409 Consumer Deleted, which nats-server sends every waiting pull as the
     * consumer goes, and which a process blocked long enough to draw 'Stale Connection' finds in the socket next to the
     * -ERR) ends the run as it ends it in the retire phase, below: the inbox closed, onError once, what the overflow
     * holds handed over, the count returned, with no pull on the new connection; a 423 drops the pin the request sent;
     * a routine status, or none, changes nothing, a 503 included. A pull that brought messages keeps its status
     * unclassified, as there. Such a status used to leave with the pulls, never reaching onError: the run went on, and
     * on a deleted consumer met the no-responders path (a 503, routine, reported to onError once) with no end. A
     * finite run, reconnect off, waiting disabled, a reconnect that gave up while the read still waited for it and a
     * close of the application's still end the run with the frame's error, as above. When the read's own wait ended
     * before the reconnect did, the
     * run goes round as after an EOF whose reconnect outlasted that wait: the pulls still open stay in flight, emptied,
     * until their deadline or the reset at the top of the loop, so that the issue phase replaces only the pulls that
     * ended, as after that EOF, rather than a whole generation; a pull it issues meanwhile goes into the reconnect
     * buffer and out on the new connection, where that reset ends it while the server still serves it, what its request
     * brings going to the pulls issued after it, or to the overflow (#187). Such a run also ends as after that EOF:
     * with the reconnect's own error ('Reconnect attempts exhausted', say) when the reconnect gives up, and with
     * 'Connection is not open' when buffering is disabled (reconnectBufferSize 0), which refuses the write of a pull it
     * issues meanwhile. A run the iterator's drain() ends does not go round: with nothing left in flight once the
     * hand-over is done, it returns at once.
     *
     * An infinite run hands the handler every message it received, whatever its count of its pulls says (#187). Once
     * the connection's reconnect count moves, the run cannot tell which of its pulls in flight the server still holds:
     * a server that restarted forgot them, one that outlived the connection serves them once the reconnect subscribes
     * the run's inbox again (#212), and a pull written during the outage goes out from the reconnect buffer on the new
     * connection. The reset at the top of the loop ends them all ({@see PullInFlight::$endedByReconnect}), so that the
     * issue phase pulls again at once, not at their deadlines (#120), and the retire phase hands what they received to
     * the handler, in issue order, before any pull goes out; one that received nothing leaves unclassified, a status it
     * got before the reconnect ignored. The run checks the count again after every wait it makes, since a reconnect can
     * complete during any of them, the handler's included (a handler whose ack meets the dead socket runs the reconnect
     * inline), always with the same rule ({@see reconnectedSince()}): in the retire phase, before each pull it retires
     * and before the overflow, which every wait of that phase comes back to, so that a terminal status the old
     * connection brought a later pull does not end the run, and so that no pull is issued under the old count only to
     * be ended with the old ones, nor the idle backoff spent; between the pulls the issue phase writes; and before it
     * reads, after those writes. What a request the run no longer counts still brings goes to the oldest pull still
     * open, against its batch, and what no pull has room for goes to the run's overflow ({@see PullOverflow}), where it
     * used to be dropped as a straggler: the reset used to drop the pulls with what they held too, so that a message
     * the reconnect's own delivery gave a pull, or the answer to a pull issued on the new connection before the run saw
     * the reconnect, never reached the handler, and the server delivered it again only after the ack wait, or never on
     * a consumer without acks or with max_deliver 1. The overflow goes to the handler right behind the pulls the retire
     * phase retires, before the run issues another pull or reads on, its messages counted in the run's total (a group's
     * pin remembered as they arrived, #208); while it holds a message, every newer one joins it, so that none overtakes it
     * through a pull, and the run issues nothing. Wherever the run ends it is handed over behind the pulls, as their
     * buffers are: on the client's drain() asking for it, before a failure, and on a terminal status, which now also
     * hands over what the pulls behind the one it ended hold, where they used to be left undelivered, after the run has
     * closed its inbox to new deliveries and read in what the server sent those pulls before the UNSUB (#211, below);
     * stop() and a
     * close that discards leave it undelivered, as they leave a pull's buffer. A run whose requests the server holds
     * more of than the run counts can bring more messages than its pulls asked for: they all reach the handler, and the
     * run pulls again once they have. A finite run is unchanged: it never resets, keeps its exact count, and drops a
     * message past its last pull's batch.
     *
     * An infinite run that ends on a terminal status closes its inbox to new deliveries before onError (#211,
     * {@see collectBeforeTheTerminalStatus()}): one bounded UNSUB/PING/PONG round trip through
     * {@see \IDCT\NATS\Core\NatsClient::retirePullInbox()}, whatever the pulls' expiry and also with nothing behind
     * the status, which routes what the server sent the pulls behind it before the UNSUB into them, or into the
     * overflow, and seals the routing, the rejection observer kept until the run's final unsubscribe. A consumer
     * deleted and recreated under the same name while the handler works leaves the waiting pull's 409 Consumer Deleted
     * unread, and the refill the run then issues reaches the recreated consumer: its messages, read after the status,
     * used to be read after the run's UNSUB and dropped. After that wait the run's lifecycle rules apply in their order:
     * a stop() or a close that discards returns the count delivered so far, with no onError and no tail; the client's
     * drain() asking for the hand-over, or a rejection of the inbox (#206), goes back to the top of the loop, which hands
     * the rest over or throws the rejection, onError not called; otherwise onError gets the status once, and the pulls
     * behind it and the overflow are handed over and counted, with the #206 checks after onError and after that
     * hand-over. No path pulls again. A finite run, 423 pin recovery and the routine statuses keep their paths.
     *
     * @internal Engine entry point for {@see PullConsumerIterator}; not part of the supported public API.
     *
     * @param callable(NatsMessage, JetStreamContext):void $handler
     * @return Future<int> Total number of messages delivered to the handler.
     */
    public function consumePipelined(
        string $stream,
        string $consumer,
        PullPipelineConfig $cfg,
        callable $handler,
        PullPipelineControl $ctl,
    ): Future {
        self::assertValidJsName($stream, 'stream');
        self::assertValidJsName($consumer, 'consumer');

        return async(function () use ($stream, $consumer, $cfg, $handler, $ctl): int {
            $subject = $this->apiSubject(JetStreamApi::CONSUMER_MSG_NEXT_PREFIX) . $stream . '.' . $consumer;
            $base = Inbox::generate($this->client->options()->inboxPrefix . '.JS.PULL');
            $prefix = $base . '.';

            /** @var array<string, PullInFlight> $inflight */
            $inflight = [];
            /** @var list<string> $issueOrder Tokens in issue order; the router attributes token-less data FIFO. */
            $issueOrder = [];
            // Route-wide liveness: any frame (data, status, heartbeat) proves the inbox is alive.
            $lastActivityNs = hrtime(true);
            $finite = $cfg->iterations !== null;
            // What an infinite run received that no pull in flight had room for, held for the handler in arrival
            // order (#187). A finite run never fills it.
            $overflow = new PullOverflow();

            // Whether a grouped run may pipeline past one pull (#170, #208): true once a delivery has retired the
            // group's first batch, or from the start when the run inherits the iterator's pin from an earlier run.
            // Receiving a pin does not set it: a pinned_client group keeps pulling serially until the first batch
            // under its pin retires. Reset only when a 423 rejects the pin this run's own request sent, which restarts
            // that serial acquisition. It survives a reconnect: the pin belongs to the consumer, not the connection.
            $groupReadyForPipeline = $ctl->getPinId() !== null;
            // Whether the run's group is known to pin (pinned_client): an inherited pin, or a pin the router has
            // received. It tells a pinned group that lost its pin (a 423 cleared it), which must re-acquire serially,
            // from an overflow/prioritized group whose messages never carry one, which pipelines freely (#170).
            $everPinned = $cfg->grouped && $groupReadyForPipeline;

            // Non-suspending router (mirrors the muxed request inbox, #118): it only buffers into the
            // owning PullInFlight, or the overflow, so it is safe to run inside the connection's same-sid
            // dispatch loop. The engine fiber does every await and every handler call. It also remembers a grouped
            // run's pin as each data message arrives (#208), before anything can end the run.
            $router = function (NatsMessage $msg) use (&$inflight, &$issueOrder, &$lastActivityNs, $prefix, $finite, $overflow, $cfg, $ctl, &$everPinned): void {
                // Any frame (data, status, heartbeat) on this run's inbox proves it is alive.
                $lastActivityNs = hrtime(true);

                $frameSubject = $msg->subject;

                if (strncmp($frameSubject, $prefix, strlen($prefix)) === 0) {
                    // CONTROL frame: JetStream publishes a pull's status/heartbeat replies (404/408/409/
                    // 423/503/100) ON THE REPLY TOKEN "<base>.<token>", so the subject identifies the
                    // owning pull directly. (Data messages do NOT arrive here - see below.)
                    $token = substr($frameSubject, strlen($prefix));
                    $pull = $inflight[$token] ?? null;
                    if ($pull === null || $pull->done) {
                        // Retired / orphaned / already-complete pull: a late or duplicate status -> drop.
                        return;
                    }

                    $headers = NatsHeaders::fromWireBlock($msg->rawHeaders);
                    $status = (int) ($headers['Status'] ?? 0);

                    if ($status === 100) {
                        // Idle heartbeat: liveness already recorded above, nothing to buffer.
                        return;
                    }

                    if ($status >= 400) {
                        $pull->terminalCode = $status;
                        $pull->terminalDescription = trim((string) ($headers['Description'] ?? ''));
                        $pull->done = true;
                    }

                    // Any other frame on the inbox token is unexpected (JS only sends statuses here);
                    // ignore it defensively rather than mis-count it as a delivered message.
                    return;
                }

                // DATA message: JetStream delivers a stored message on its ORIGINAL subject (with a
                // $JS.ACK reply), NOT on the pull's reply token - so a data frame carries no token to
                // route by.
                //
                // While the overflow holds a message, a newer one joins it there, the pulls in flight
                // notwithstanding, until the engine has handed it all over (#187): no message can then reach
                // the handler through a pull ahead of an older one the overflow holds, in whichever order a
                // hand-over takes the pulls and the overflow. Only an infinite run's overflow is ever filled.
                //
                // First, a grouped run remembers the pin the message carries (#208), on receipt, before the message
                // is routed to a pull, to the overflow or dropped as a finite run's straggler: the server assigned the
                // pin when it delivered the message, whatever becomes of the run. A run that fails, is stopped, or
                // loses its pulls with the connection before it delivers the batch keeps it, so the iterator's next
                // run asks with it, where it used to pull without it and wait out the server's priority_timeout. Each
                // non-empty pin becomes the iterator's live pin, a newly assigned one included; a message without
                // one, or with an empty one, leaves it alone. Delivery takes no pin from what a pull buffered: an old
                // message must not restore a pin a 423 rejected after it arrived. Status frames never carry the
                // run's pin, and an ungrouped run never takes one.
                if ($cfg->grouped) {
                    $receivedPin = $this->pinIdOf($msg);
                    if ($receivedPin !== null) {
                        $ctl->setPinId($receivedPin);
                        $everPinned = true;
                    }
                }

                if ($overflow->buffer !== []) {
                    $overflow->buffer[] = $msg;

                    return;
                }

                // Attribute it to the OLDEST still-open pull in issue order (FIFO): a single consumer's
                // overlapping pull requests are served by the server in arrival order, so wire order ==
                // issue order and each pull's batch fills before the next is served. This keeps delivery
                // ordered and per-pull batch accounting exact for the requests the run counts in flight.
                foreach ($issueOrder as $token) {
                    $pull = $inflight[$token] ?? null;
                    if ($pull === null || $pull->done) {
                        continue;
                    }

                    $pull->buffer[] = $msg;
                    ++$pull->received;
                    if ($pull->received >= $pull->batch) {
                        $pull->done = true;
                    }

                    return;
                }

                // No open pull has room for this delivery: every requested batch already filled, the run is
                // handing its pulls over, or the server is serving a request the run no longer counts, one it
                // kept across a reconnect, or one written from the reconnect buffer that the run counted as
                // lost (#187). An infinite run holds it in the overflow for the handler, after what its pulls
                // hold: the server counted it as delivered, so dropped it would come again only after the ack
                // wait, or never on a consumer without acks or with max_deliver 1. A finite run keeps its exact
                // count: past its last pull's batch the message is a straggler, dropped - it stays unacked, for
                // the server to redeliver on a later pull after the ack wait (on a consumer with acks and
                // deliveries left), matching fetchBatch discarding messages received past the requested batch.
                if (!$finite) {
                    $overflow->buffer[] = $msg;
                }
            };

            // A guarded subscribe (#175): the SUB lives in subscriptionMeta and resubscribeAll() replays it on
            // reconnect (BEFORE reconnectCount++), restoring inbox interest automatically, with a PING behind it
            // as on this first subscribe; the unbounded mark (applied in the same tick, before any reply can
            // enqueue) exempts it from the per-sub slow-consumer bound so a slow handler never drops a buffered
            // reply (#120). The rejection handler fails the run fast, with a clear error, when the server rejects
            // the inbox: by permissions (#167's pull twin), or by its subscription limit before the inbox is
            // confirmed, whichever fiber's read met the -ERR. With the SUB dead, every pull's replies would be
            // undeliverable, every retire a silent client-side deadline (classified routine), and the engine
            // would spin forever with zero signal on any channel. The rejection fires a wake-up of the run's own,
            // which ends the engine's waits (#206), and the engine looks at it again after every wait that can let
            // another fiber run and before every pull it writes ({@see PullInboxRejection}).
            //
            // The subscribe is the run's first wait, and the run's stop() and drain() end it as they end the reads and
            // the idle backoff (#198): a run told to stop or drain before it subscribed returns 0 without a SUB, and one
            // told while its subscribe waits (for a reconnect, the SUB's write, or the recovery a failed write runs)
            // returns 0 as soon as it is told. No pull has gone out yet, so there is nothing to deliver or abandon. The
            // check and the budget below are taken with no suspension between them: a signal is either latched before
            // the check or fires a token the budget holds. The subscribe has one requestTimeoutMs for the whole set-up,
            // the SUB's write included; a cancelled subscribe releases what it registered itself (the engine holds no
            // SID to release), so an abandoned SUB is neither replayed on a later connection nor left subscribed.
            $inboxRejection = new PullInboxRejection();
            if ($ctl->isStopRequested() || $ctl->isDrainRequested()) {
                return 0;
            }
            $subscribeBudget = new CompositeCancellation(
                new TimeoutCancellation($this->client->options()->requestTimeoutMs / 1000),
                $ctl->stopInterruption(),
                $ctl->drainInterruption(),
            );
            try {
                $sid = $this->client->subscribeGuarded($base . '.*', $router, $inboxRejection->reject(...), $subscribeBudget)->await();
                // The budget bounds the set-up only: the run's reads and backoff have cancellations of their own.
                unset($subscribeBudget);
            } catch (ConnectionException|TimeoutException $e) {
                // The budget ran out, and the run was told to stop or drain: that is what ended the subscribe (#198),
                // or the run would end at its next look at the flags anyway. Only a TimeoutException: a latched signal
                // does not turn a failed connection into a normal end.
                if ($e instanceof TimeoutException && ($ctl->isStopRequested() || $ctl->isDrainRequested())) {
                    return 0;
                }

                // The server rejected the inbox while the set-up waited: the SUB's own -ERR, read by another fiber while
                // the write waited for its completion, or the new server's rejection of the reconnect's replay of the SUB
                // (#175). The run fails with the rejection, as it does below, the budget's timeout as its cause.
                $rejection = $inboxRejection->error();
                if ($rejection !== null) {
                    throw $this->pullInboxRejectedException($base, $rejection, $e);
                }

                throw $e;
            }
            // The guard of every pull's publication (#206): a rejection recorded while the pull's write waited for the
            // socket, or for the recovery a failed write ran, whose replay of the inbox the new server rejected, fails
            // the write before a retry or a fresh write goes out, rather than sending a pull no reply can reach. On a
            // server with leaf nodes or gateways, such a pull could take a batch nobody receives. A refusal of the
            // run's pulls (#260) fails it the same way, with the refusal: the next pull would be refused too.
            $unlessRejected = function () use ($inboxRejection, $base, $subject): void {
                $rejection = $inboxRejection->error();
                if ($rejection !== null) {
                    throw $this->pullRunEndedByTheServerException($inboxRejection, $base, $subject, $rejection);
                }
            };
            $this->client->markSubscriptionUnbounded($sid);

            $totalProcessed = 0;
            $issued = 0;
            $tokenSeq = 0;
            $consecutiveEmptyPulls = 0;
            // #169 rolling streak of consecutive EMPTY RETIRES across pulls (distinct from
            // $consecutiveEmptyPulls, the boundary backoff-step counter). Reset by any delivery; NOT
            // reset at generation boundaries, so it survives the engine's continuous refill. Only a
            // streak spanning one full pipeline width (>= the configured depth) latches the idle drain -
            // a single tail empty behind a delivering head is not proof of idleness.
            $emptyRetireStreak = 0;
            // One-shot signal latch for a transient no-JS-responder streak: the FIRST 503 retire of a
            // streak fires onError so operators see the outage; re-armed by the next delivery OR any
            // routine non-503 retire (a 404/408/deadline proves the JS API answers again) - one
            // onError per no-responders episode, without per-poll spam while JS is down.
            $noRespondersSignaled = false;
            // FIX1 latch: an empty pull stops refilling the generation; it drains, backs off, relaunches.
            $idleDraining = false;
            // Whether the generation's empties were immediate (no_wait, or a 409) and so need pacing.
            $backoffWarranted = false;
            $terminated = false;
            // FIX2 reconnect epoch: the reconnect count the run's pulls in flight were issued under. Replayed interest
            // restores the SUB; once the count moves, the infinite run ends its pulls in flight and issues fresh ones
            // (#120), what they received still going to the handler (#187).
            $reconnectEpoch = $this->client->statistics()->reconnects;

            // The pull the retire phase is handing over: it has left $inflight by then, so that the router adds nothing
            // to it, and the drain's deadline report counts what it still holds from here (#207).
            /** @var PullInFlight|null $retiring */
            $retiring = null;
            // The run's part in a drain() of the client (#207): registered now that the inbox is subscribed, and
            // removed in the finally below, before the inbox's UNSUB, so that a drain asks only a run that can still
            // hand over. What it counts for the drain's deadline report is what the handler has not got yet:
            // deliverPullBuffer() counts each message of a pull, or of the overflow, as handed over as it hands it
            // over, and what the overflow takes while the handler runs is still to come (#187).
            $drainParticipant = new PullPipelineDrainParticipant(static function () use (&$inflight, &$retiring, $overflow): int {
                $held = $overflow->undelivered() + ($retiring === null ? 0 : $retiring->undelivered());
                foreach ($inflight as $heldPull) {
                    $held += $heldPull->undelivered();
                }

                return $held;
            });
            $drainParticipantId = $this->client->addDrainParticipant($drainParticipant);

            // Watched from here, before the first pull, to the finally below (#260): nats-server answers a pull the
            // connection's user may not publish with -ERR 'Permissions Violation for Publish to "<subject>"' and keeps
            // the connection open, so no message and no status can come for it. Whichever fiber's read meets the -ERR
            // records the refusal into the run's latch, as a rejection of the inbox is recorded, and fires its wake-up:
            // the run then ends as it ends on a rejection (#206), at the first of the same checks, with what its pulls
            // hold handed over first (#197) and no pull, nor retry, written after it, and throws a
            // PermissionViolationException naming the subject. It used to go on pulling: a finite run ended at its
            // pull's expiry as if the stream were empty, and an infinite one sent a refused pull per depth slot every
            // expiry plus a second for ever, only the error listener hearing of it. Unlike a fetch that holds a
            // message, a run that has received messages is refused too: its next pull goes to the same subject from
            // the same connection, and the permissions are the user's, so it would be refused again.
            $this->client->watchPublishRefusal($sid, $subject, function () use ($inboxRejection, $sid): void {
                $inboxRejection->refusePublish((string) $this->client->publishRefusalOf($sid));
            });

            try {
                while (true) {
                    // stop(): abandon the whole in-flight generation immediately, issue nothing more.
                    if ($ctl->isStopRequested()) {
                        break;
                    }

                    // The client's drain() asked for what the pulls hold (#207): its flush is done, so the server has
                    // stopped delivering to the inbox and the drain has read what the server sent before the inbox's
                    // UNSUB, and every pull is as complete as it will get. Each goes to the handler now, in issue
                    // order, the overflow behind them (#187), while the connection is Draining and the handler's acks
                    // still go out, and the run ends with its count, as after the iterator's drain(); the drain waits
                    // for this within its budget, and the finally below completes what it waits for. As in
                    // deliverReceivedBeforeFailing(), each pull is marked done right before its buffer goes out, so
                    // that a message read while the handler suspends goes to a pull still to come, or to the overflow,
                    // and stop(), or a close that discards (the drain's budget ran out, or a disconnect() came), ends
                    // the delivery; a handler that throws ends the run with its own exception, as anywhere else. The
                    // group's pin was remembered as the messages arrived (#208), for the iterator's next run.
                    if ($drainParticipant->isHandOverRequested()) {
                        $totalProcessed += $this->deliverWhatTheRunHolds($inflight, $issueOrder, $overflow, $handler, $ctl);

                        break;
                    }

                    // The server rejected this run's reply inbox: no reply can EVER be delivered on it. Surface
                    // the error loudly through handle()'s future (mirroring request()'s #167 fail-fast) instead
                    // of polling forever: a configuration error for a permissions violation, and the connection's
                    // subscription limit when that is the cause (#175), where the inbox may have been rejected -
                    // the -ERR names no subject - and the run has released it. What the pulls in flight received
                    // before the rejection goes to the handler first, as before any failure of the run (#197): the
                    // pulls of a run whose replayed inbox the new server rejected, or whose subscribe permission a
                    // server's configuration reload withdrew, can hold messages the server counted as delivered,
                    // and the connection, which a rejection leaves open, still takes the handler's acks. Another
                    // fiber's read can record the rejection while the engine is not reading: the handler's own read,
                    // an application's loop, while the handler or onError waits, or while a pull's write waits. The
                    // engine comes back here from wherever it sees it next (#206): before each pull the retire phase
                    // retires, after a terminal status's onError and after its hand-over, and after the issue phase,
                    // before the pump read; the guard of each pull's write refuses it, and the idle backoff and the
                    // pump read end at once. It used to see it here only, after the next pulls, written on the dead
                    // inbox, had waited out their deadline, and a finite run with no pull left to issue, or one a
                    // later pull's terminal status ended, returned its count without the error. A refusal of the run's
                    // pulls for lack of permission (#260) is recorded in the same latch and ends the run here the same
                    // way, with a PermissionViolationException naming the pull subject.
                    $rejection = $inboxRejection->error();
                    if ($rejection !== null) {
                        $rejected = $this->pullRunEndedByTheServerException($inboxRejection, $base, $subject, $rejection);
                        $this->deliverReceivedBeforeFailing($sid, $drainParticipant, $inflight, $issueOrder, $overflow, $handler, $ctl);

                        throw $rejected;
                    }

                    // FIX2 (infinite only): the connection reconnected since the pulls in flight were issued, so the
                    // run no longer knows which of them the server holds. A server that restarted forgot them; one
                    // that outlived the connection serves them once the reconnect subscribes the inbox again (#212);
                    // a pull written from the reconnect buffer reaches the new connection. The run ends them all, so
                    // that the issue phase re-pulls fresh at once rather than at their deadlines (#120), and resets the
                    // idle state. Ended is not dropped (#187): each is marked done, so that the router gives nothing
                    // more to it, and the retire phase below hands what each received to the handler, in issue order,
                    // before any pull goes out; one that received nothing leaves unclassified, its status, if any,
                    // ignored. What a request the server kept still brings goes to the fresh pulls, or to the overflow.
                    // The run used to drop the pulls here with what they held: a message the reconnect's own delivery
                    // gave them, and the answer to a pull the issue phase wrote on the new connection before the run
                    // came round to see the reconnect, gone on a consumer without acks or with max_deliver 1. Finite
                    // mode keeps today's stop-on-reconnect: its silent pull simply deadline-retires as an empty below.
                    // Not while the client drains (#207): the drain waited for that reconnect and asks the run for
                    // what its pulls hold, whose acks are valid on the new connection, and the run issues nothing
                    // more.
                    if (!$finite && $this->reconnectedSince($reconnectEpoch)) {
                        $reconnectEpoch = $this->client->statistics()->reconnects;
                        foreach ($inflight as $lostPull) {
                            $lostPull->done = true;
                            $lostPull->endedByReconnect = true;
                        }
                        $lastActivityNs = hrtime(true);
                        $consecutiveEmptyPulls = 0;
                        $emptyRetireStreak = 0;
                        $idleDraining = false;
                        $backoffWarranted = false;
                        // $groupReadyForPipeline persists across reconnect (a group already bootstrapped its
                        // pin / fan-out), so depth is not needlessly re-clamped (review).
                    }

                    // RETIRE PHASE: retire done / deadline-expired head pulls in issue order so delivery
                    // stays ordered; a not-yet-ready head blocks the tail (its deadline unblocks it). Once no head
                    // can be retired, the overflow (infinite only) goes to the handler (#187): what no pull in flight
                    // had room for, newer than what the pulls retired before it held, handed over before the run
                    // issues another pull or reads on, so that it neither waits behind a pull still open nor adds
                    // requests while it is held. A pull still open then holds nothing older: while the overflow
                    // holds a message, the router gives every newer one to the overflow too. The overflow's
                    // delivery is one of the retire phase's: the delivery ends the idle streak and a group's bootstrap, and it takes what the overflow receives
                    // while the handler runs, until it is empty. A message a frame that ended the connection left
                    // there comes this way too (#210), behind what the pulls held.
                    $nowNs = hrtime(true);
                    while (true) {
                        // stop() abandons the rest of the in-flight generation: retire no further pulls
                        // (their buffers are left undelivered -> unacked -> redelivered later).
                        if ($ctl->isStopRequested()) {
                            break;
                        }

                        // The server rejected the inbox while the handler of the pull, or of the overflow, delivered
                        // before, or onError, waited (#206): back to the top, which hands the rest over and throws the
                        // rejection, before another pull is examined. Retired now, a terminal status of the next pull
                        // would end the run as if nothing had happened, through onError, and the issue phase would
                        // write the next pulls on the dead inbox.
                        if ($inboxRejection->error() !== null) {
                            continue 2;
                        }

                        // The handler of the pull, or of the overflow, delivered before, or onError, can have run a
                        // reconnect (a handler's ack that met the dead socket runs it inline): back to the top, which
                        // ends the pulls still in flight before any of their statuses is classified, and before the
                        // run backs off or issues (#187). Retired now, a 409 Consumer Deleted that the old connection
                        // brought the next pull would end the run through onError, and a 423 would drop the pin, for
                        // a request the run has ended; a pull issued now would go out on the new connection under the
                        // old count, and the top would end it with the old ones.
                        if (!$finite && $this->reconnectedSince($reconnectEpoch)) {
                            continue 2;
                        }

                        $token = $issueOrder[0] ?? null;
                        if ($token !== null && ($inflight[$token]->done || $nowNs >= $inflight[$token]->deadlineNs)) {
                            $pull = $inflight[$token];
                            array_shift($issueOrder);
                            unset($inflight[$token]);
                            $messages = $pull;
                            $retiring = $pull;
                        } elseif ($overflow->buffer !== []) {
                            $pull = null;
                            $messages = $overflow;
                        } else {
                            break;
                        }

                        // No pin is taken from the batch here: the router remembered it as the messages arrived
                        // (#208), and an old buffered message must not restore a pin a 423 has rejected since.

                        // Drain the buffer to the handler FIRST (so a deadline/terminal retire of a
                        // partially received pull does not drop already-received messages; mirrors
                        // fetchBatch returning the partial batch). stop() breaks, and so does a close that discards
                        // (a disconnect(), or the client's drain() once its budget has run out, #207); drain() does
                        // NOT, nor does the client's drain() while it still delivers.
                        // What the pull brought, counted before the delivery, which empties the buffer at its end.
                        $buffered = count($messages->buffer);
                        $delivered = $this->deliverPullBuffer($messages, $handler, $ctl);
                        $totalProcessed += $delivered;

                        // A pull that brought messages is not an empty retire, also when stop() or a close that
                        // discards left some or all of them undelivered (#207): the retire is classified by what the
                        // pull held, not by what the handler got, as before #207, when only a stop() made during the
                        // delivery could cut it, and only after its first message. Classified by what the handler got,
                        // a full pull that a disconnect() emptied ended a finite run as if the stream were exhausted,
                        // handle() resolving instead of failing, and a status that ended a later pull after its
                        // messages reached onError, ending the run as a terminal status does. The overflow, taken only
                        // while it holds messages, is never classified.
                        if ($buffered > 0 || $pull === null) {
                            // A delivery ends the idle streak and clears any latched drain (#153, FIX1).
                            $consecutiveEmptyPulls = 0;
                            $emptyRetireStreak = 0;
                            $idleDraining = false;
                            $backoffWarranted = false;
                            // The group's first batch under its pin has retired: it may pipeline (#208).
                            $groupReadyForPipeline = true;
                            // JetStream answered with data again: re-arm the one-shot no-responders
                            // signal so a LATER outage is reported once more.
                            $noRespondersSignaled = false;

                            continue;
                        }

                        // A pull a reconnect ended that brought nothing leaves the run unclassified (#187): the run
                        // cannot tell what the server did with it, and a status it got on the old connection is not
                        // the run's to act on, nor is it an idle retire. Its request, if the server kept it, brings its
                        // messages to the pulls in flight, or to the overflow.
                        if ($pull->endedByReconnect) {
                            continue;
                        }

                        // Empty retire (the pull brought no message): classify the outcome.
                        $code = $pull->terminalCode;
                        $description = $pull->terminalDescription;

                        if ($code === 423) {
                            // Stale pin (both modes): drop it and re-pull without it, serially until the first batch
                            // under the new pin retires. The pull already consumed a finite iteration slot (counted at
                            // issue time). Only the pin this request sent is dropped ({@see dropsThePinA423Rejected()},
                            // #208).
                            if (self::dropsThePinA423Rejected($pull, $ctl)) {
                                $groupReadyForPipeline = false;
                            }

                            continue;
                        }

                        if ($finite) {
                            // Finite: 404/408 and a silent deadline are terminal WITHOUT onError; any
                            // other status (409, 5xx, ...) fires onError. Stop iterating either way.
                            if (!($code === null || $code === 404 || $code === 408) && $cfg->onError !== null) {
                                ($cfg->onError)($this->pullStatusException($code, $description));
                            }
                            $terminated = true;

                            break;
                        }

                        // Infinite: keep polling through routine empties; stop once on a terminal error.
                        // A 503 (no JS API responder - the server restarting, JetStream still wiring up
                        // after a reconnect, or a leader election window) is TRANSIENT, exactly like the
                        // sibling "409 Leadership Change" and like publish()'s ADR-21 retry policy - a
                        // continuous consumer must poll through it (nats.go Consume parity), never die on
                        // it. Pre-fix it was terminal, and with no onError the run resolved NORMALLY with
                        // the processed count: an infinite worker silently stopped forever on a momentary
                        // outage. The outage is still observable: the first 503 of a streak fires onError
                        // (one-shot, re-armed by the next delivery or any routine non-503 retire - one
                        // onError per no-responders episode), and pacing comes from the normal
                        // empty-retire backoff below.
                        $routine = self::isRoutineEmptyRetireOfAnInfiniteRun($code, $description);
                        if ($routine) {
                            if ($code === 503) {
                                if (!$noRespondersSignaled && $cfg->onError !== null) {
                                    $noRespondersSignaled = true;
                                    ($cfg->onError)($this->pullStatusException($code, $description));
                                }
                            } else {
                                // Any routine NON-503 retire (404/408/non-terminal 409/deadline) is a
                                // JS API answer - the no-responders streak is over. Re-arm the
                                // one-shot signal so a LATER outage is reported again even on an idle
                                // stream that never delivers between outages (delivery-only re-arm
                                // left every outage after the first invisible exactly for the idle
                                // consumers least able to notice one any other way).
                                $noRespondersSignaled = false;
                            }

                            ++$emptyRetireStreak;
                            if ($cfg->noWait || $code === 409 || $code === 503) {
                                // Immediately answered empties (no_wait, any 409, or a no-responders 503)
                                // need pacing (#153); a plain waiting 404/408/deadline already spent its
                                // expires window server-side.
                                $backoffWarranted = true;
                            }
                            // FIX1: latch idleDraining so the generation stops refilling and drains out -
                            // but only once a ROLLING streak of empty retires spans one full pipeline
                            // width (#169). A lone tail empty right after a delivering head is a racing
                            // pull against a just-drained stream, not idleness; latching on it clamped a
                            // steadily-delivering no_wait pipeline to depth 1 with periodic backoff
                            // stalls. The streak (not a per-generation flag) survives the continuous
                            // refill, so a productive-then-idle stream still accumulates to the latch and
                            // backs off. Depth 1 keeps the original latch-on-first-empty behavior.
                            if ($emptyRetireStreak >= max(1, $cfg->depth)) {
                                $idleDraining = true;
                            }

                            continue;
                        }

                        // Terminal error (terminal 409 "Consumer Deleted", server error, ...): surface
                        // once and stop the run. No further pull goes out: the run's inbox is first closed to new
                        // deliveries (#211), within one request-timeout budget, so that what the server sent the pulls
                        // behind this one before it had the UNSUB - the answer to a refill a recreated consumer served,
                        // still on the socket when the status was read - is routed into them, to be handed over below,
                        // rather than read after the run's UNSUB and dropped. The fence runs even with nothing behind
                        // this pull: an empty tail does not prove that nothing is on its way. The fence waited, and the
                        // run's lifecycle rules apply again, in their order ({@see reportTerminalStatus()}): a stop, or a
                        // close that discards what the connection received, returns the count delivered so far, with no
                        // terminal callback and no tail; the client's drain() asking for the hand-over, or the server's
                        // rejection of the inbox (#206), goes back to the top, which hands the rest over and ends with the
                        // count, or throws the rejection, onError not called (the drain keeps its precedence there over
                        // the rejection, and neither path pulls again); otherwise onError gets the status.
                        $outcome = $this->reportTerminalStatus($sid, $drainParticipant, $ctl, $inboxRejection, $cfg, $code, $description);
                        if ($outcome === PullTerminalStatusOutcome::ReturnTheCount) {
                            return $totalProcessed;
                        }
                        if ($outcome === PullTerminalStatusOutcome::BackToTheTop) {
                            continue 2;
                        }
                        $terminated = true;

                        break;
                    }

                    // The server rejected the inbox while the onError of a terminal status waited (#206): the run ends with
                    // the rejection, at the top, which hands the pulls behind that status over as before any failure of
                    // the run (#197), a handler failing there reported, rather than end with its count. Every other way
                    // out of the phase is right behind its check before each retire. A stop() keeps its precedence at
                    // the top, as over any rejection seen there.
                    if ($inboxRejection->error() !== null) {
                        continue;
                    }

                    if ($terminated) {
                        // The run ends here, on a terminal status, or a finite run on its last pull. What the pulls
                        // behind the one that ended it hold, and the overflow behind them, goes to the handler first,
                        // in that order, and counts in the run's total (#187): the server counted it as delivered.
                        // stop() and a close that discards end that delivery as they end any other, and a handler that
                        // throws ends the run with its own exception. A finite run has nothing there: its one pull in
                        // flight is the one that ended it, and it fills no overflow.
                        $totalProcessed += $this->deliverWhatTheRunHolds($inflight, $issueOrder, $overflow, $handler, $ctl);

                        // A rejection recorded while the handler waited in that hand-over ends the run with it too, at the
                        // top (#206): what the hand-over delivered counts, and the pulls it emptied give the top nothing
                        // twice; only what reached the overflow meanwhile is handed over there.
                        if ($inboxRejection->error() !== null) {
                            continue;
                        }

                        break;
                    }

                    // A stop() latched during the drain above ends the run promptly (no relaunch, no pump).
                    if ($ctl->isStopRequested()) {
                        break;
                    }

                    // #153/FIX1 BACKOFF at a generation boundary: the whole generation came back empty
                    // (any delivery would have cleared idleDraining), so pace before relaunching. Skipped
                    // under drain() (which is exiting, not relaunching), and once the client's drain() has
                    // asked for the hand-over (#207): an onError that awaits in the retire phase can let it ask,
                    // its wake-up then fired already, and the run ends below with nothing in flight.
                    if (
                        !$finite
                        && !$ctl->isDrainRequested()
                        && !$drainParticipant->isHandOverRequested()
                        && $inflight === []
                        && $idleDraining
                    ) {
                        if ($backoffWarranted) {
                            ++$consecutiveEmptyPulls;
                            // The wait holds the run's wake-ups (neither flag is set here, checked just above,
                            // so neither has fired): a stop() or drain() from another fiber ends the backoff at
                            // once instead of at its end, and the loop top then sees the flag (#181), and so
                            // does the client's drain() asking for the hand-over (#207), and a rejection of the
                            // inbox that another fiber's read records, checked after the retire phase (#206).
                            try {
                                delay(
                                    PullConsumerIterator::idleBackoffMs($consecutiveEmptyPulls) / 1000,
                                    cancellation: self::pullWaitCancellation($ctl, null, $drainParticipant->wakeUp(), $inboxRejection->wakeUp()),
                                );
                            } catch (CancelledException) {
                                // Woken: stop() breaks at the loop top, drain() exits there with nothing in flight, and
                                // so does the client's drain() asking for the hand-over (#207); a rejection is thrown
                                // there (#206).
                            }
                        }
                        $idleDraining = false;
                        $backoffWarranted = false;

                        // Re-evaluate stop()/drain()/reconnect at the loop top before relaunching a fresh
                        // generation - this also catches a stop()/drain() latched during the backoff delay.
                        continue;
                    }

                    // ISSUE PHASE: fill up to the effective depth with fresh pulls. FIX1's !idleDraining
                    // gate stops mid-generation refills; drain() and the finite budget also gate it, and so
                    // does stop(): the breaks above caught one latched before this phase, the check per pull
                    // catches one latched while the previous pull's write was awaited, so the rest of the
                    // generation is not written for a run about to end (#181). Nothing is issued once the
                    // client's drain() has asked for the hand-over, which it can do while the handler runs in the
                    // retire phase, nor while the connection is Draining at all (#207): the drain has unsubscribed
                    // the inbox, or is about to, and nats-server drops a pull request whose reply subject has no
                    // interest, so a pull written then would bring nothing. A run with nothing left in flight then
                    // ends below with its count, before the drain asks; the drain's flush still reads what the
                    // server sent to the pulls in flight before the UNSUB, for the hand-over. Nor is anything issued
                    // while the overflow holds messages the handler has not got (#187), which a request the server
                    // kept across a reconnect can bring while a write is awaited, nor once a reconnect has come
                    // since the pulls in flight were issued: the top of the loop ends those first, so that a pull
                    // issued now would not be ended with them (#187). Nor once the server has rejected the inbox
                    // (#206), which another fiber's read can record while the previous pull's write is awaited: the
                    // guard of each pull's publication checks it in the step that writes, before a retry after a
                    // failed write's recovery too, and refuses the write, the issue phase then ending with the
                    // rejection as with a failed write, so that no reply-less pull goes out.
                    $effectiveDepth = $this->effectivePullDepth($cfg, $ctl, $consecutiveEmptyPulls, $groupReadyForPipeline, $everPinned);
                    while (
                        count($inflight) < $effectiveDepth
                        && $overflow->buffer === []
                        && ($finite || !$this->reconnectedSince($reconnectEpoch))
                        && !$idleDraining
                        && !$ctl->isStopRequested()
                        && !$ctl->isDrainRequested()
                        && !$drainParticipant->isHandOverRequested()
                        && $this->client->state() !== ConnectionState::Draining
                        && ($cfg->iterations === null || $issued < $cfg->iterations)
                    ) {
                        $token = dechex($tokenSeq++);
                        $pull = new PullInFlight(
                            $token,
                            $cfg->batch,
                            hrtime(true) + ($cfg->expiresMs + 1000) * 1_000_000,
                        );
                        $inflight[$token] = $pull;
                        $issueOrder[] = $token;
                        ++$issued;

                        // Inject the LIVE pin id onto the frozen pull fields: it changes across the run
                        // (remembered as data arrives, dropped on 423), unlike the rest of buildPull(). The
                        // request remembers the pin it sends, so that its 423 clears that pin only (#208).
                        $fields = $cfg->pullFields;
                        $pin = $ctl->getPinId();
                        $pull->requestedPinId = $pin;
                        if ($pin !== null) {
                            $fields['id'] = $pin;
                        } else {
                            unset($fields['id']);
                        }

                        $requestPayload = $this->buildPullRequest($cfg->batch, $cfg->expiresMs, $fields);
                        try {
                            // Published as any publish is, reconnect buffering and the retry after a failed write's
                            // recovery included (#187), with the inbox's rejection checked before each attempt (#206).
                            $this->client->publishGuarded(
                                $subject,
                                json_encode($requestPayload, JSON_THROW_ON_ERROR),
                                $prefix . $token,
                                $unlessRejected,
                            )->await();
                        } catch (\Throwable $failure) {
                            // The pull's write failed: the socket was dead and the reconnect the write ran gave up, or
                            // reconnect is off, or the connection was closed already, or the request was refused before
                            // it was written (longer than a max_payload an INFO lowered), whatever the throwable, or the
                            // guard found the inbox rejected and threw the rejection, nothing written (#206). The pulls
                            // issued before it can hold what the server sent them, with depth above 1 while a later
                            // pull refills the pipeline: the handler gets that first, unless the application closed the
                            // connection (a disconnect() under a held-up write fails it with the transport's own error),
                            // and the run then ends with the write's error, as for the pump read below (#197).
                            $this->deliverReceivedBeforeFailing($sid, $drainParticipant, $inflight, $issueOrder, $overflow, $handler, $ctl);

                            throw $failure;
                        }
                    }

                    // A rejection recorded while the issue phase awaited its writes (#206), the last one's included: back
                    // to the top, which throws it, rather than read until their deadline for pulls no reply can reach.
                    // Nothing from here to the pump read's wait suspends, and that wait ends at once on a rejection
                    // recorded from then on: it holds the rejection's wake-up, which has not fired here.
                    if ($inboxRejection->error() !== null) {
                        continue;
                    }

                    // A reconnect while the issue phase awaited its writes (a write that met the dead socket ran it
                    // inline, or another fiber's read did): back to the top, which ends the pulls in flight before the
                    // run reads for them (#187). A pull whose own write ran the reconnect went out on the new
                    // connection, yet it was registered under the old count, and the run cannot tell such a write
                    // from one the old connection took: it is ended with the others, and what its request brings
                    // goes to the pulls issued after it, or to the overflow.
                    if (!$finite && $this->reconnectedSince($reconnectEpoch)) {
                        continue;
                    }

                    if ($inflight === []) {
                        // Finite: the iteration budget is spent (or it terminated). Infinite: only reached
                        // under stop()/drain() with nothing left in flight (steady state always refills), or
                        // while the client's drain() is under way (#207). Nothing to pump either way -> the run
                        // is done. Nothing is left in the overflow either (#187): the retire phase hands all of it
                        // over, and only the issue phase's writes, which put a pull in flight, wait meanwhile.
                        break;
                    }

                    // The head pull can have completed while the issue phase above waited for its writes:
                    // another fiber's read (an application's processIncoming() loop, say) delivered its batch
                    // or its status. A read started now would wait on the socket, with that batch already
                    // here, for the server's next bytes or the earliest deadline (the shape of #174). Go back
                    // to the top instead, which honours stop() and drain() and retires the head. A delivery
                    // to the inbox while the pump read below waits ends that read without reading. This also
                    // hands over, at the top, what the overflow took meanwhile (#187): it takes a message only
                    // once no pull in flight is open, the head among them, so it never waits behind a read.
                    $head = $issueOrder[0] ?? null;
                    if ($head !== null && $inflight[$head]->done) {
                        continue;
                    }

                    // A stop() latched while the issue phase awaited its writes has fired its wake-up
                    // already, so the read below could not be ended by it: back to the top, which breaks
                    // (#181). A drain() latched there needs nothing: the pulls in flight are still pumped.
                    if ($ctl->isStopRequested()) {
                        continue;
                    }

                    // The client's drain() asked for the hand-over while the handler ran in the retire phase, or while
                    // the issue phase awaited its writes: its wake-up has fired already, so the read below could not be
                    // ended by it, and would wait to the earliest pull's deadline, holding the drain to its budget.
                    // Back to the top, which hands the pulls over (#207).
                    if ($drainParticipant->isHandOverRequested()) {
                        continue;
                    }

                    // PUMP PHASE: read frames until the head pull completes or the earliest per-pull
                    // deadline elapses (so the engine never blocks unbounded on a silent server), or a
                    // stop() or drain() from another fiber wakes the engine (#181).
                    $nowNs = hrtime(true);
                    $waitUntilNs = PHP_INT_MAX;
                    foreach ($inflight as $inFlightPull) {
                        if ($inFlightPull->deadlineNs < $waitUntilNs) {
                            $waitUntilNs = $inFlightPull->deadlineNs;
                        }
                    }
                    if ($cfg->idleHeartbeatNs !== null) {
                        // Route-wide heartbeat miss is NON-terminal (FIX2): only used to wake and
                        // re-evaluate, and only while still in the future (a past miss falls back to the
                        // deadline so a persistently silent route cannot busy-spin here).
                        $missAtNs = $lastActivityNs + 2 * $cfg->idleHeartbeatNs;
                        if ($missAtNs > $nowNs && $missAtNs < $waitUntilNs) {
                            $waitUntilNs = $missAtNs;
                        }
                    }

                    if ($nowNs >= $waitUntilNs) {
                        // A deadline is already due: loop straight back to retire it, no read.
                        continue;
                    }

                    // The wait ends at the deadline computed above, or when a wake-up that had not fired yet
                    // fires: stop() then breaks at the loop top; drain() stops issuing there and goes on
                    // pumping the pulls in flight, their reads from then on without its fired wake-up, so a
                    // latched drain never ends a wait at once (#181); the client's drain() asking for the
                    // hand-over has it made at the loop top (#207), and a rejection of the inbox recorded while
                    // this read waits, by another fiber's read or by the replay of a reconnect this read waits
                    // for, is thrown there (#206).
                    $waitCancellation = self::pullWaitCancellation(
                        $ctl,
                        new TimeoutCancellation(($waitUntilNs - $nowNs) / 1e9),
                        $drainParticipant->wakeUp(),
                        $inboxRejection->wakeUp(),
                    );
                    try {
                        $read = $this->client->readIncomingForOperation($waitCancellation, $sid, reportServerErrors: true)->await();
                        if (!$read->consumedBytes) {
                            // A genuinely idle read yields 1 ms; a read that consumed bytes but completed no
                            // frame yet (a chunked payload) loops immediately to drain the rest (#119).
                            delay(0.001, cancellation: $waitCancellation);
                        }
                    } catch (CancelledException) {
                        // This wait segment ended (the earliest deadline or heartbeat check came due, or
                        // a stop()/drain() or the inbox's rejection woke the engine): loop to re-evaluate
                        // stop()/drain(), the rejection and the deadlines against any freshly buffered frames.
                    } catch (\Throwable $failure) {
                        if ($finite || !$this->goesOnAfterItsReadFailed($failure)) {
                            // The read failed, and the run ends with its error: the connection lost with waiting for a
                            // reconnect disabled (#178, #191), a reconnect that gave up, reconnect off, a fatal -ERR or
                            // a PONG the socket would not take where the run cannot go on past it (a finite run,
                            // reconnect off, waiting disabled, a reconnect that gave up within the read's wait), what
                            // the options make the read's own failure (an overflow, another subscription's handler), or
                            // a disconnect() or drain() of the application's. The pulls in flight hold what the server
                            // sent them and the handler has not seen: it gets that first, in issue order, unless a
                            // close discards it (a disconnect(), or a drain() whose budget has run out; one within its
                            // budget lets it go to the handler, #207), and the read's error is then rethrown, so that
                            // the caller still learns why the run ended (#197). fetchBatch() returns its partial batch
                            // for the same reason when its read fails with the connection going. The overflow goes
                            // after the pulls, its messages being newer (#187).
                            $this->deliverReceivedBeforeFailing($sid, $drainParticipant, $inflight, $issueOrder, $overflow, $handler, $ctl);

                            throw $failure;
                        }

                        // A frame ended the connection, and this infinite run outlives it as it outlives a lost
                        // connection (#120, #210), where it used to end with the frame's error although the reconnect
                        // had reopened the connection. That error says why the server closed the connection, and only
                        // the read that met it got it: it goes to the error listener and the logger, as a lost socket's
                        // own error does. What the pulls in flight hold then goes to the handler, in issue order, as a
                        // delivery of the run: the server counted it as delivered. What the overflow holds follows on
                        // the next pass, behind them, as the overflow always does (#187). As in
                        // deliverReceivedBeforeFailing(), each pull is marked done right before its buffer goes out, so
                        // that a message read while the handler suspends goes to a pull still to come, or to the
                        // overflow, and a stop() or a close that discards (a disconnect(), or a drain() whose
                        // budget has run out) ends that delivery: the run then ends at the top of the loop, as a
                        // stopped run, or where its next pull's write fails on the closed connection. A drain() of the
                        // client within its budget lets it go on (#207): the run then hands the rest over at the top of
                        // the loop once the drain asks for it, or ends there with its count, issuing no pull onto the
                        // inbox the drain has unsubscribed. The group's pin was remembered as the messages arrived (#208),
                        // and it stays: a pin belongs to the consumer, not the connection. The messages count towards
                        // the run's total, a delivery resets the idle state, and a handler that throws ends the run
                        // with its own exception. The pulls are counted as lost with the old connection, as after an
                        // EOF (#120), though a server can still serve one whose inbox the reconnect subscribed again
                        // (#212): with the reconnect done they leave the run, and the top of the loop pulls again on
                        // the new connection, what such a request still brings going to the pulls issued then, or to
                        // the overflow (#187). When the read's own wait ended first, the run goes round as after an EOF
                        // whose reconnect outlasted that wait (below), and its next read waits for the reconnect.
                        //
                        // Before the pulls leave, a status the same read brought one of them is classified (#214): the
                        // read routes what its chunk holds before it recovers the connection and throws, so a status
                        // read in the frame's chunk (a 409 Consumer Deleted, say, which nats-server sends every waiting
                        // pull as the consumer goes, and which a process blocked long enough to draw 'Stale Connection'
                        // finds in the socket next to the -ERR) is on its pull here, where one read before an EOF reaches
                        // the retire phase first. Each pull that brought no message is classified in issue order, once
                        // every pull's messages have gone to the handler, as the retire phase classifies an empty
                        // retire: a terminal status ends the run as it ends it there ({@see reportTerminalStatus()}), the
                        // inbox closed first, then onError and what the overflow holds, with no pull on the new
                        // connection; a 423 drops the pin the request sent; a routine status, or none, changes nothing,
                        // the run pulling on as after an EOF (a 503 of the old connection's is not reported: the run is
                        // past that connection). A pull that brought messages keeps its status unclassified, as in the
                        // retire phase. The pulls used to leave with the status unread: the run polled on, on a deleted
                        // consumer meeting the no-responders path (a 503, routine, reported once), and never ended.
                        $this->emitClientError($failure);
                        $handedOver = 0;
                        // The pulls that held no message when handed over, in issue order, for the classification below.
                        $broughtNothing = [];
                        foreach ($issueOrder as $token) {
                            $lostPull = $inflight[$token];
                            $lostPull->done = true;
                            if ($lostPull->buffer === []) {
                                $broughtNothing[] = $lostPull;
                            }
                            $handedOver += $this->deliverPullBuffer($lostPull, $handler, $ctl);
                        }
                        $totalProcessed += $handedOver;
                        if ($handedOver > 0) {
                            // What a delivery does in the retire phase: it ends the idle streak, clears a latched drain
                            // (#153, FIX1) and re-arms the one-shot no-responders signal.
                            $consecutiveEmptyPulls = 0;
                            $emptyRetireStreak = 0;
                            $idleDraining = false;
                            $backoffWarranted = false;
                            $groupReadyForPipeline = true;
                            $noRespondersSignaled = false;
                        }
                        foreach ($broughtNothing as $lostPull) {
                            $code = $lostPull->terminalCode;
                            if ($code === 423) {
                                if (self::dropsThePinA423Rejected($lostPull, $ctl)) {
                                    $groupReadyForPipeline = false;
                                }

                                continue;
                            }
                            if (self::isRoutineEmptyRetireOfAnInfiniteRun($code, $lostPull->terminalDescription)) {
                                continue;
                            }

                            // A terminal status: the pulls leave the run, handed over already, and it ends as on a
                            // terminal status in the retire phase, what the inbox's close routes going to the overflow.
                            $inflight = [];
                            $issueOrder = [];
                            $outcome = $this->reportTerminalStatus($sid, $drainParticipant, $ctl, $inboxRejection, $cfg, $code, $lostPull->terminalDescription);
                            if ($outcome === PullTerminalStatusOutcome::ReturnTheCount) {
                                return $totalProcessed;
                            }
                            // The client's drain() asked for the hand-over, or the server rejected the inbox, while the
                            // inbox was closed or while onError waited (#206): the top of the loop ends the run, handing
                            // the overflow over and returning the count, or throwing the rejection.
                            if ($outcome === PullTerminalStatusOutcome::BackToTheTop || $inboxRejection->error() !== null) {
                                continue 2;
                            }
                            $totalProcessed += $this->deliverPullBuffer($overflow, $handler, $ctl);
                            if ($inboxRejection->error() !== null) {
                                continue 2;
                            }

                            return $totalProcessed;
                        }
                        if (
                            $this->client->state() === ConnectionState::Connecting
                            && !$this->client->isCloseRequested()
                            && !$ctl->isDrainRequested()
                        ) {
                            // The read's own wait ended before the reconnect did. As after an EOF whose reconnect
                            // outlasted that wait, the pulls still open stay in the run, emptied, until their deadline
                            // or the reset at the top of the loop once the reconnect is done, so that the issue phase
                            // replaces a pull only once its deadline has passed, where a whole generation issued now
                            // would go out from the reconnect buffer on the new connection, for that reset to end it
                            // while the server still serves it, adding requests the run does not count; what they
                            // brought would go to the pulls issued after them, or to the overflow (#187). A full pull,
                            // and one a 423 or a routine status ended, leave the run (a terminal status ended the run
                            // above). A run the iterator's drain() ends, which then returns at the top of the loop with
                            // nothing left in flight, and one whose connection the application is closing, which ends
                            // at the top of the loop or where it meets the close, keep none of them (below).
                            $stillOpen = [];
                            foreach ($issueOrder as $token) {
                                $lostPull = $inflight[$token];
                                if ($lostPull->terminalCode === null && $lostPull->received < $lostPull->batch) {
                                    $lostPull->done = false;
                                    $stillOpen[] = $token;
                                } else {
                                    unset($inflight[$token]);
                                }
                            }
                            $issueOrder = $stillOpen;
                        } else {
                            $inflight = [];
                            $issueOrder = [];
                        }
                    }
                }

                return $totalProcessed;
            } finally {
                // The watch of the run's pulls goes first (#260): it does not suspend, and it leaves nothing behind
                // for the inbox, whichever way the run ends.
                $this->client->unwatchPublishRefusal($sid);
                // However the run ends, a drain() no longer asks it, and one that has asked stops waiting for it: the
                // hand-over is over, or the run's end left the rest undelivered (#207). Before the inbox's UNSUB, which
                // can suspend.
                $this->client->removeDrainParticipant($drainParticipantId);
                $drainParticipant->handedOver();
                // Plain unsubscribe: release the pull inbox once, on every exit path. A run that failed released it
                // before its hand-over (#212, deliverReceivedBeforeFailing()), and this then writes nothing.
                $this->client->unsubscribe($sid)->await();
            }
        });
    }

    /**
     * Hands the messages $messages holds to the run's handler, in the order they arrived, and empties the buffer: how
     * {@see consumePipelined()} delivers a pull it retires, each pull in flight before a run ends with a failure of its
     * own ({@see deliverReceivedBeforeFailing()}, #197), each pull a frame that ended the connection took with it when
     * an infinite run goes on past that frame (#210), each pull in flight when the client's drain() asks the run for
     * its hand-over (#207), and an infinite run's overflow, what no pull in flight had room for (#187). Two things end
     * the delivery, checked before each message, the rest left undelivered and unacked: a stop() made before or during
     * it, by the handler or from another fiber, and a close that discards what the connection has received and not
     * delivered ({@see \IDCT\NATS\Core\NatsClient::isDiscardingUndelivered()}): a disconnect() under way or done, or a
     * drain() of the connection whose budget has run out, from its deadline report on, rather than run the handler
     * after the close has returned with every ack failing. A drain() within its budget does not end it, and the
     * handler's acks go out. The retire phase used to hand a pull over whole whatever the close (#207); it classifies
     * the pull by what it held before this delivery, not by what this returns, since these checks can leave a pull that
     * brought messages with none handed over. The iterator's drain() is not checked, since it lets what was received
     * complete.
     *
     * Each message is counted as handed over as it goes to the handler ({@see PullMessageBuffer::$handedOver}), so that
     * what the handler has not got yet is known while it runs, which the drain's deadline report counts ({@see
     * PullPipelineDrainParticipant::undelivered()}). The delivery reads the buffer as it goes, and empties it only once
     * it has reached the end, with no suspension in between: the router does add to the overflow while the handler
     * suspends, since it runs in whichever fiber reads then, and what it adds goes to the handler in the same delivery,
     * in order, where emptying a copy taken before the handler ran would have dropped it. A pull cannot grow meanwhile:
     * the retire phase takes it out of the run's in-flight set first, and the hand-overs mark it done. A handler that
     * throws ends the delivery, its exception thrown.
     *
     * @param callable(NatsMessage, JetStreamContext):void $handler
     * @return int How many messages the handler got.
     */
    private function deliverPullBuffer(PullMessageBuffer $messages, callable $handler, PullPipelineControl $ctl): int
    {
        $delivered = 0;
        while ($messages->handedOver < count($messages->buffer)) {
            if ($ctl->isStopRequested() || $this->client->isDiscardingUndelivered()) {
                break;
            }
            // Counted as handed over as it goes to the handler, so that what the handler has not got yet is known
            // while it runs, for the drain's deadline report (#207): a cursor, since taking each message out of the
            // buffer with array_shift() renumbered the rest and made a delivery quadratic in the batch size.
            $bufferedMsg = $messages->buffer[$messages->handedOver++];
            $handler($bufferedMsg, $this);
            ++$delivered;
        }
        $messages->buffer = [];
        $messages->handedOver = 0;

        return $delivered;
    }

    /**
     * Hands everything a {@see consumePipelined()} run holds to its handler as the run ends: each pull in flight, in
     * issue order, and then the overflow, whose messages are newer (#187). Each pull is marked done right before its
     * buffer goes out: a message read while the handler suspends, by the handler's own read or another fiber's, is then
     * attributed to a pull still to come, where it counts against that pull's batch, or to the overflow once no pull is
     * left open (a finite run, which has none, drops it as a straggler), instead of being added to the buffer being
     * delivered; before a failure nothing more is read for the run by then, its inbox released first (#212). Every
     * delivery goes through {@see deliverPullBuffer()}, with its checks of stop() and of a close
     * before each message; a group's pin was remembered as the messages arrived (#208), for the iterator's next run. For the hand-over the client's drain() asks
     * for (#207), the end of a run on a terminal status (#187), and the hand-over before a run fails ({@see
     * deliverReceivedBeforeFailing()}, #197). A handler that throws ends the delivery, its exception thrown.
     *
     * @param array<string, PullInFlight> $inflight The run's pulls in flight, keyed by token.
     * @param list<string> $issueOrder Their tokens, oldest first.
     * @param callable(NatsMessage, JetStreamContext):void $handler
     * @return int How many messages the handler got.
     */
    private function deliverWhatTheRunHolds(array $inflight, array $issueOrder, PullOverflow $overflow, callable $handler, PullPipelineControl $ctl): int
    {
        $delivered = 0;
        foreach ($issueOrder as $token) {
            $pull = $inflight[$token];
            $pull->done = true;
            $delivered += $this->deliverPullBuffer($pull, $handler, $ctl);
        }

        return $delivered + $this->deliverPullBuffer($overflow, $handler, $ctl);
    }

    /**
     * What a {@see consumePipelined()} run does right before it ends with a failure of its own waits or writes (#197):
     * its pump read failing, a pull's write failing, or the server rejecting its inbox. The pulls in flight, and an
     * infinite run's overflow (#187), hold messages the server counted as delivered and the handler has not seen yet;
     * lost with the run, they came again only after the ack wait, or never on a consumer without acks or with
     * max_deliver 1. They go to the handler as the run's other hand-overs give them ({@see deliverWhatTheRunHolds()}):
     * each pull in issue order, then the overflow, with the checks of stop() and of a close before each message, though
     * the group's pin already remembered on receipt (#208), and the caller then throws its failure unchanged.
     *
     * The run's inbox is closed to new deliveries first (#212), through
     * {@see \IDCT\NATS\Core\NatsClient::retirePullInbox()}: on an open connection UNSUB and a PING go out in one write,
     * and what the server sent the inbox before it had the UNSUB is read and routed into the pulls (or an infinite run's
     * overflow) until that PING's PONG, within one request-timeout budget; while a drain() of the client is under way
     * the drain's own UNSUB and flush stand in for that, the run waiting for the drain to ask for its hand-over; while
     * a reconnect is under way, or on a closed connection, the inbox only leaves the replay. Then the inbox's local
     * state goes, what its queue held routed into the pulls first, unless a stop() or a close that discards came. The
     * server then stops serving the run's pulls: what is published during the hand-over stays in the stream for the next
     * pull, neither delivered nor counted, where the server used to deliver it to the failed run's pulls for as long as
     * the hand-over lasted, and the run dropped it unacked, read after the run's UNSUB or as a straggler. A release that
     * fails or runs out of its budget is reported by the connection, never thrown: the run's own failure is the one the
     * caller throws. A
     * message the server sent after the release, or one the fence could not collect in time, is not delivered: it stays
     * unacked, for the server to deliver again after the ack wait, or never on a consumer without acks or with
     * max_deliver 1. A close that discards what the connection received and has not delivered (nats.go Close()
     * parity), a disconnect() or a drain() of the connection once its budget has run out, made before the delivery or
     * during it, ends it as stop() does: the handler would run after the close had returned, and its acks could not go
     * out any more. A drain() within its budget does not: it hands over what the connection holds, and the handler's
     * acks go out (#207). Every delivery of the run follows that rule, the retire phase included
     * ({@see deliverPullBuffer()}).
     *
     * A handler that throws ends the delivery, the rest left undelivered and unacked as when a handler throws in the
     * retire phase, and its exception is reported through the error listener and the logger: the run's failure came
     * first and is the one thrown, as the connection throws the first of two failures and reports the second (#128,
     * #158). An exception the handler or onError throws anywhere else is not handled here: it ends the run at once, as
     * it always did.
     *
     * @param array<string, PullInFlight> $inflight The run's pulls in flight, keyed by token.
     * @param list<string> $issueOrder Their tokens, oldest first.
     * @param callable(NatsMessage, JetStreamContext):void $handler
     */
    private function deliverReceivedBeforeFailing(
        int $sid,
        PullPipelineDrainParticipant $drainParticipant,
        array $inflight,
        array $issueOrder,
        PullOverflow $overflow,
        callable $handler,
        PullPipelineControl $ctl,
    ): void {
        $this->retireRunInbox($sid, $drainParticipant, $ctl);

        try {
            $this->deliverWhatTheRunHolds($inflight, $issueOrder, $overflow, $handler, $ctl);
        } catch (\Throwable $handlerFailure) {
            $this->emitClientError($handlerFailure);
        }
    }

    /**
     * What an infinite {@see consumePipelined()} run does once its retire phase has selected a terminal status, before
     * onError and before the hand-over of the pulls behind that status (#211): it closes the run's inbox to new
     * deliveries ({@see retireRunInbox()}), so that what the server sent those pulls before it had the UNSUB is routed
     * into them, or into the overflow, and handed over and counted with the rest, where it used to be read after the run's
     * UNSUB and dropped. The case: a consumer deleted and recreated under the same name while the handler works, the
     * waiting pull's 409 Consumer Deleted unread, the refill served by the recreated consumer in a later read than that
     * status. One bounded round trip, whatever the pulls' expiry, also with nothing behind the status; the run's
     * rejection observer stays in place through onError and the hand-over, the engine's checks of the rejection after
     * them still meaningful. A finite run, 423 pin recovery and the routine statuses keep their paths.
     */
    private function collectBeforeTheTerminalStatus(int $sid, PullPipelineDrainParticipant $drainParticipant, PullPipelineControl $ctl): void
    {
        $this->retireRunInbox($sid, $drainParticipant, $ctl);
    }

    /**
     * How an infinite {@see consumePipelined()} run meets a terminal pull status (a terminal 409 such as Consumer
     * Deleted, a server error, ...), wherever the run classifies it: on an empty retire in the retire phase, or on a pull
     * that brought no message when a frame that ended the connection made the run hand its pulls over (#214). The run's
     * inbox is first closed to new deliveries ({@see collectBeforeTheTerminalStatus()}, #211). That wait can let another
     * fiber run, so the run's lifecycle rules then apply again, in their order: a stop(), or a close that discards what
     * the connection received, returns the count with no onError and no tail; the client's drain() asking for the
     * hand-over, or a rejection of the inbox (#206), sends the run back to the top of its loop, onError not called, the
     * drain keeping its precedence there over the rejection; otherwise onError, when set, gets the status, once, and the
     * caller hands over what the run still holds and ends it. No path pulls again.
     */
    private function reportTerminalStatus(
        int $sid,
        PullPipelineDrainParticipant $drainParticipant,
        PullPipelineControl $ctl,
        PullInboxRejection $inboxRejection,
        PullPipelineConfig $cfg,
        ?int $code,
        string $description,
    ): PullTerminalStatusOutcome {
        $this->collectBeforeTheTerminalStatus($sid, $drainParticipant, $ctl);
        if ($ctl->isStopRequested() || $this->client->isDiscardingUndelivered()) {
            return PullTerminalStatusOutcome::ReturnTheCount;
        }
        if ($drainParticipant->isHandOverRequested() || $inboxRejection->error() !== null) {
            return PullTerminalStatusOutcome::BackToTheTop;
        }
        if ($cfg->onError !== null) {
            ($cfg->onError)($this->pullStatusException($code, $description));
        }

        return PullTerminalStatusOutcome::EndAfterTheHandOver;
    }

    /**
     * Whether an infinite {@see consumePipelined()} run polls on after a pull that brought no message ended with status
     * $code, or none (a silent deadline): 404, 408, a non-terminal 409 ({@see PullConsumerIterator::isNonTerminalPullStatus()})
     * and a 503 are routine, the 503 being transient (no JetStream responder: a server restarting, JetStream still wiring
     * up after a reconnect, a leader election), like "409 Leadership Change" (nats.go Consume parity). Any other status
     * but a 423, which drops the pin instead ({@see dropsThePinA423Rejected()}), is terminal. Shared by the retire phase
     * and by the classification of what a frame that ended the connection left on the pulls (#214), so that the two
     * keep in step.
     */
    private static function isRoutineEmptyRetireOfAnInfiniteRun(?int $code, string $description): bool
    {
        return $code === null
            || $code === 404
            || $code === 408
            || $code === 503
            || ($code === 409 && PullConsumerIterator::isNonTerminalPullStatus($description));
    }

    /**
     * What a 423 (Nats-Pin-Id mismatch, the pin is stale) on a pull that brought no message does to a
     * {@see consumePipelined()} run, in both modes, in the retire phase and when a frame that ended the connection left
     * it on the pull (#214): it drops the run's pin, so that the next pull goes out without one, but only the pin this
     * request sent (#208). A 423 delayed past a newer pin, received by this run or by another run of the iterator, leaves
     * that pin, and the run's readiness, alone.
     *
     * @return bool Whether the pin was dropped: the caller then makes the group acquire its pin serially again.
     */
    private static function dropsThePinA423Rejected(PullInFlight $pull, PullPipelineControl $ctl): bool
    {
        if ($ctl->getPinId() !== $pull->requestedPinId) {
            return false;
        }
        $ctl->setPinId(null);

        return true;
    }

    /**
     * Closes a {@see consumePipelined()} run's inbox to new deliveries through
     * {@see \IDCT\NATS\Core\NatsClient::retirePullInbox()}, with the run's stop as its stop and the run's drain
     * participant's wake-up as the readiness of a drain under way. It never throws: what ends the release early is
     * reported by the connection, and the run's own outcome comes first.
     */
    private function retireRunInbox(int $sid, PullPipelineDrainParticipant $drainParticipant, PullPipelineControl $ctl): void
    {
        $this->client->retirePullInbox($sid, $ctl->stopInterruption(), $drainParticipant->wakeUp())->await();
    }

    /**
     * Whether the connection of a {@see consumePipelined()} run has reconnected since the run issued its pulls in
     * flight, under the reconnect count $reconnectEpoch, in a way the run acts on: an infinite run ends those pulls and
     * issues fresh ones (#120, #187), the caller checking that the run is infinite. Asked afresh after every wait the
     * engine makes, its handler's included, since a reconnect can complete during any of them: at the top of the loop,
     * in the retire phase before each pull it retires and before the overflow, between the pulls the issue phase
     * writes, and before the pump reads. Never while the connection is Draining (#207): the drain waited for that
     * reconnect and asks the run for what its pulls hold once its flush has read what the server sent them before the
     * UNSUB of the run's inbox. Ended at the reconnect, the pulls would be handed over at once, and the run, which
     * issues nothing while the connection is Draining, would end with nothing in flight before that flush was done,
     * leaving what the server sent meanwhile to no one. So the run leaves its pulls alone and keeps its count, and
     * every check shares that rule: one that sent the run back to the top of its loop while the reset there is skipped
     * would come round again at once, with no wait in between, for as long as the drain flushes.
     */
    private function reconnectedSince(int $reconnectEpoch): bool
    {
        return $this->client->state() !== ConnectionState::Draining
            && $this->client->statistics()->reconnects !== $reconnectEpoch;
    }

    /**
     * Whether an infinite {@see consumePipelined()} run goes on after its pump read failed with $failure, as it goes on
     * after a lost connection, rather than end with it (#210). It does when a frame ended the connection
     * ({@see \IDCT\NATS\Core\NatsClient::endedTheConnection()}): a fatal -ERR, such as 'Stale Connection', which a
     * server sends to a client that left its PINGs unanswered for a few intervals (a handler that blocked the event
     * loop, a paused process), or 'User Authentication Expired' for a short-lived JWT that the jwtProvider renews on
     * the reconnect, or a PONG the socket would not take. With reconnect on and waiting for it enabled, the read that
     * met the frame waited for the reconnect within its own wait before it threw (#171), so the run can pull on the new
     * connection, as after an EOF. Not when the connection is Closed by the time the read threw (the reconnect gave up,
     * or the new server refused the credentials, within the read's wait; a reconnect that gives up later ends the run
     * as after an EOF, at its next read or pull), nor while the application closes it (a disconnect() or a drain() of
     * the connection), nor with reconnect off, where the frame closed the connection for good, nor with waiting
     * disabled, where the read failed with the frame's error at once: the run ends then, as it does after an EOF. Every
     * other failure of the read still ends the run: an overflow or another subscription's handler under
     * the options. Nonfatal server errors are reported by the pump's read and do not reach this classifier
     * (#209). A finite run ends at any thrown failure, which the caller checks
     * first.
     */
    private function goesOnAfterItsReadFailed(\Throwable $failure): bool
    {
        $options = $this->client->options();

        return $options->reconnectEnabled
            && $options->waitForReconnect
            && $this->client->endedTheConnection($failure)
            && $this->client->state() !== ConnectionState::Closed
            && !$this->client->isCloseRequested();
    }

    /**
     * What a wait of {@see consumePipelined()} waits with (#181): $deadline, when the wait has one (the pump
     * read's earliest pull deadline or heartbeat miss; the idle backoff has none), plus each of the run's
     * four wake-ups, stop()'s and drain()'s of the iterator, the client's drain() asking for the run's
     * hand-over ($clientDrain, #207) and the server's rejection of the run's inbox ($inboxRejected, #206),
     * while it has not fired yet. A fired wake-up is left out whatever fired it: composed, it would end this
     * wait and every later one at once, a spin of reads in queued callbacks that runs ahead of every timer
     * and socket read in the process. One fired by its own stop() or drain() has its flag set, and the flag
     * is seen at the top of the loop, as is the client's drain() request, which its wake-up never fires
     * without, and the rejection, which the engine checks right before each wait, and so never waits once
     * it has fired. The iterator's two are the run's own, like its flags
     * ({@see \IDCT\NATS\JetStream\Consumers\PullRunLifecycle}, #189), and fire only once their flag is set
     * while the run lasts: a later handle() on the same iterator used to replace them, Amp firing a
     * replaced one as it destructed it with its flag unset, and still nothing spun, since a fired one is
     * left out. The wake-ups are read in the engine's fiber right before the wait starts, with no
     * suspension in between, so a stop() or drain() from another fiber, or a rejection another fiber's read
     * records, either fired before this check or fires a wake-up this wait holds. With one part, or none,
     * the composite forwards that part or never fires.
     */
    private static function pullWaitCancellation(
        PullPipelineControl $ctl,
        ?Cancellation $deadline,
        Cancellation $clientDrain,
        Cancellation $inboxRejected,
    ): Cancellation {
        $parts = $deadline === null ? [] : [$deadline];
        foreach ([$ctl->stopInterruption(), $ctl->drainInterruption(), $clientDrain, $inboxRejected] as $wakeUp) {
            if (!$wakeUp->isRequested()) {
                $parts[] = $wakeUp;
            }
        }

        return new CompositeCancellation(...$parts);
    }

    /**
     * The number of pull requests {@see consumePipelined()} may keep in flight at once for this turn.
     * Serial (1) when finite (exact count, stop on any error), while a grouped run acquires its pin (a
     * parallel un-pinned fan-out would race the server's pin assignment), or while an idle streak is
     * active (one pull per backoff window keeps the idle rate at ~2/s, #153); otherwise the configured
     * depth.
     *
     * @param bool $groupReadyForPipeline Whether the group's first batch under its pin has retired, or the run
     *        inherited a pin; reset by a 423 that rejected the pin the run's own request sent (#208).
     * @param bool $everPinned Whether the run's group is known to pin: an inherited or received pin (#170).
     */
    private function effectivePullDepth(
        PullPipelineConfig $cfg,
        PullPipelineControl $ctl,
        int $consecutiveEmptyPulls,
        bool $groupReadyForPipeline,
        bool $everPinned,
    ): int {
        if ($cfg->iterations !== null) {
            return 1;
        }

        // A grouped run pulls serially (a) until its first batch retires - the bootstrap window, where a
        // `pinned_client` group acquires its pin before any parallel fan-out could race the server's pin
        // assignment; receiving the pin on the first message does not end that window, nor does it after a
        // 423 (#208) - or (b) while a group known to pin holds no pin, a 423 having cleared it (#170). A
        // group that delivered but never pinned is `overflow`/`prioritized` (those policies never emit
        // Nats-Pin-Id); it pipelines safely and fans out to the configured depth, and so does a run that
        // inherits a pin from an earlier run on the same iterator.
        if ($cfg->grouped && (
            !$groupReadyForPipeline
            || ($ctl->getPinId() === null && $everPinned)
        )) {
            return 1;
        }

        if ($consecutiveEmptyPulls > 0) {
            return 1;
        }

        return max(1, $cfg->depth);
    }

    /**
     * Builds the JetStreamException handed to a pull consumer's onError callback for a terminal pull
     * status, matching the message/code {@see fetchBatch()} would have thrown for the same status.
     */
    private function pullStatusException(?int $code, string $description): JetStreamException
    {
        $status = $code ?? 0;

        return new JetStreamException($this->formatPullTerminalStatusMessage($status, $description), $status);
    }

    /**
     * Sends a JetStream explicit ACK for a previously delivered message.
     *
     * @return Future<void>
     */
    public function ack(NatsMessage $message): Future
    {
        return $this->publishAckToken($message, '+ACK');
    }

    /**
     * Acknowledges a message and waits for the server to confirm the ACK was received (double-ack),
     * for exactly-once-style processing. Unlike {@see ack()} (fire-and-forget), this sends `+ACK` as a
     * request and blocks until the server's empty confirmation arrives or the timeout elapses.
     * Mirrors nats.go `Msg.DoubleAck()` / nats.java `Message.ackSync()` (#18).
     *
     * @param int|null $timeoutMs Confirmation timeout (null = the client's default request timeout).
     * @return Future<void>
     *
     * @throws JetStreamException When the message carries no reply subject.
     * @throws \IDCT\NATS\Exception\TimeoutException When no confirmation arrives in time.
     */
    public function ackSync(NatsMessage $message, ?int $timeoutMs = null): Future
    {
        return async(function () use ($message, $timeoutMs): void {
            if ($message->replyTo === null || $message->replyTo === '') {
                throw new JetStreamException('JetStream ACK requires a reply subject on the delivered message');
            }

            // A request (not a bare publish) so the server round-trips an empty confirmation that the
            // ACK was durably recorded.
            $this->client->request($message->replyTo, '+ACK', $timeoutMs)->await();
        });
    }

    /**
     * Sends a JetStream NAK for a previously delivered message.
     *
     * @return Future<void>
     */
    public function nak(NatsMessage $message): Future
    {
        return $this->publishAckToken($message, '-NAK');
    }

    /**
     * Sends a JetStream delayed NAK for a previously delivered message.
     *
     * @return Future<void>
     */
    public function nakWithDelay(NatsMessage $message, int $delayMs): Future
    {
        return async(function () use ($message, $delayMs): void {
            if ($delayMs <= 0) {
                throw new JetStreamException('JetStream delayed NAK requires delayMs greater than zero');
            }

            $payload = '-NAK ' . json_encode(['delay' => $delayMs * 1_000_000], JSON_THROW_ON_ERROR);
            $this->publishAckToken($message, $payload)->await();
        });
    }

    /**
     * Sends a JetStream terminal ACK for a previously delivered message.
     *
     * @return Future<void>
     */
    public function term(NatsMessage $message): Future
    {
        return $this->publishAckToken($message, '+TERM');
    }

    /**
     * Sends a JetStream work-in-progress signal for a previously delivered message.
     *
     * @return Future<void>
     */
    public function inProgress(NatsMessage $message): Future
    {
        return $this->publishAckToken($message, '+WPI');
    }

    /**
     * Validates the schedule expression format. The NATS scheduler (ADR-51, `allow_msg_schedules`)
     * accepts three forms in the Nats-Schedule header: a one-shot "@at <RFC3339>", a recurring
     * "@every <duration>", or a 6-field (seconds-resolution) cron expression.
     */
    private function assertSupportedSchedulePattern(string $schedule): void
    {
        $schedule = trim($schedule);

        // @at <RFC3339> - UTC "Z" or a numeric timezone offset (the server normalizes to UTC), with
        // optional fractional seconds.
        if (preg_match('/^@at\s+\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})$/', $schedule) === 1) {
            return;
        }

        // @every <duration> (a non-empty interval token; the server validates the exact duration).
        if (preg_match('/^@every\s+\S+/', $schedule) === 1) {
            return;
        }

        // Predefined aliases (ADR-51): @hourly, @daily, @weekly, @monthly, @yearly/@annually, @midnight.
        if (preg_match('/^@(?:hourly|daily|weekly|monthly|yearly|annually|midnight)$/', $schedule) === 1) {
            return;
        }

        // Otherwise it must be a 6-field cron expression (second minute hour dom month dow).
        $fields = $schedule === '' ? [] : (preg_split('/\s+/', $schedule) ?: []);
        if (count($fields) === 6) {
            return;
        }

        throw new JetStreamException(
            'Unsupported schedule expression "' . $schedule
            . '": expected @at <RFC3339>, @every <duration>, a predefined alias (@daily, @hourly, ...),'
            . ' or a 6-field cron expression',
        );
    }

    /**
     * Whether a schedule expression is a cron-class form (a 6-field cron or a predefined alias) as
     * opposed to @at/@every. Only cron-class schedules may carry a Nats-Schedule-Time-Zone header.
     * Uses the same whitespace semantics as the validator so a non-space separator cannot misclassify.
     */
    private function isCronSchedule(string $schedule): bool
    {
        return preg_match('/^@(?:at|every)\s/', trim($schedule)) !== 1;
    }

    /**
     * Publishes an ACK protocol token to a message reply subject.
     *
     * Runs inline in the caller's fiber (#136): the only synchronous work is the replyTo guard, so
     * an async() wrapper here stacked a third fiber hop on every ack/nak/term/inProgress. The
     * guard failure is returned as Future::error - not thrown - so callers (which return or await
     * this future) keep the exact same error surface as the previous async() shape.
     *
     * @return Future<void>
     */
    private function publishAckToken(NatsMessage $message, string $token): Future
    {
        if ($message->replyTo === null || $message->replyTo === '') {
            return Future::error(new JetStreamException('JetStream ACK requires a reply subject on the delivered message'));
        }

        return $this->client->publish($message->replyTo, $token);
    }

    /**
     * Handles JetStream push-control messages (heartbeat/flow-control).
     *
     * Runs synchronously in the dispatch fiber (#139): every push delivery funnels through here, and
     * the previous async() wrapper cost a Future allocation plus an event-loop hop per message while
     * the only awaits inside (the rare flow-control/stalled replies below) almost never run. Those
     * replies still await inline; suspending the dispatch fiber is safe because the connection's
     * per-sid dispatch guard tolerates a handler that suspends mid-drain.
     *
     * @param array<int|string,string>|null $headers Out-param: receives the parsed header map when the
     *        header block was parsed (stays null for header-less messages), so a caller that reads a
     *        control-frame header afterwards (e.g. Nats-Last-Consumer) does not re-parse it (#139).
     * @return bool True when the message is a control message and was handled.
     */
    private function handlePushControlMessage(NatsMessage $message, ?array &$headers = null): bool
    {
        $headers = null;

        if ($message->rawHeaders === null) {
            // A data message without headers - the overwhelmingly common delivery - cannot be a
            // control frame (those always carry a status line); skip the parse entirely.
            return false;
        }

        $headers = NatsHeaders::fromWireBlock($message->rawHeaders);
        $status = (int) ($headers['Status'] ?? 0);

        if ($status === 0) {
            // No status line: an ordinary data message (possibly with user headers), not a control
            // frame - deliver it.
            return false;
        }

        if ($status !== 100) {
            // A non-100 status frame (e.g. 409 Consumer Deleted, 404, 408, 503) is a JetStream
            // control/error frame, never user payload. Intercept it so it is NOT forwarded to the
            // user handler as if it were a message; the ordered consumer inspects the status (via the
            // out-param headers) to react (recreate/surface) (#121).
            return true;
        }

        $description = strtolower(trim((string) ($headers['Description'] ?? '')));
        $normalizedDescription = preg_replace('/\s+/', ' ', $description) ?: '';
        $replyTo = $message->replyTo ?? '';

        // A flow-control REQUEST carries its reply subject in the message reply ($JS.FC.*). A
        // stalled idle heartbeat instead carries the flow-control reply subject in the
        // Nats-Consumer-Stalled header VALUE and leaves the message reply empty - answer that one,
        // otherwise the server never gets its ack and keeps the consumer stalled (delivery hangs).
        $stalledReply = (string) ($headers['Nats-Consumer-Stalled'] ?? '');

        if ($stalledReply !== '') {
            $this->client->publish($stalledReply, '')->await();
        } else {
            $isFlowControl = $normalizedDescription === 'flowcontrol request'
                || str_starts_with($replyTo, '$JS.FC.');

            if ($isFlowControl && $replyTo !== '') {
                $this->client->publish($replyTo, '')->await();
            }
        }

        // Status 100 control messages are not user payload deliveries.
        return true;
    }

    /**
     * Surfaces a contained-but-fatal JetStream condition (e.g. a dead ordered consumer, #114)
     * through the client's error listener AND its PSR-3 logger, without throwing out of the shared
     * subscription dispatch loop. Routing through NatsClient::emitError() (the connection's
     * listener+logger path) means an application configured with a logger but no listener still
     * gets a log line for a terminally stopped consumer - previously these conditions bypassed the
     * logger entirely and were invisible without an errorListener. Also the pull consumer's handler failing while a run
     * hands over what its pulls received before it fails ({@see deliverReceivedBeforeFailing()}, #197): reported, so
     * that the run's own failure, which came first, is the one thrown. And the error of a frame that ended the
     * connection, which an infinite pull consumer run goes on past (#210): the run no longer throws it, and nothing
     * else says why the server closed the connection.
     */
    private function emitClientError(\Throwable $error): void
    {
        try {
            $this->client->emitError($error);
        } catch (\Throwable) {
            // A throwing user logger/listener must never break dispatch.
        }
    }

    /**
     * Extracts a positive-integer idle_heartbeat (ns) from consumer options, or null when absent or
     * not a usable positive integer. A subscription only gets a heartbeat watchdog when the caller (or
     * the ordered consumer) actually requested heartbeats (#113).
     *
     * @param array<string,mixed> $consumerOptions
     */
    private static function idleHeartbeatOf(array $consumerOptions): ?int
    {
        $value = $consumerOptions['idle_heartbeat'] ?? null;

        return (is_int($value) && $value > 0) ? $value : null;
    }

    /**
     * Builds a heartbeat-watchdog state for a caller-owned push consumer: on a missed-heartbeat episode
     * it surfaces an ErrConsumerNotActive-style error through the error listener - the library cannot
     * recreate a consumer whose lifecycle it does not own, so it makes the stall observable (#113).
     */
    private function pushWatchdogState(string $stream, string $consumerLabel): HeartbeatWatchdogState
    {
        $state = new HeartbeatWatchdogState(hrtime(true));
        $state->onMiss = function () use ($stream, $consumerLabel): void {
            $this->emitClientError(new JetStreamException(sprintf(
                'Push consumer %s on stream "%s" is not active: no message or idle heartbeat for 2 x idle_heartbeat '
                    . '(consumer reaped, deleted, or interest lost); the library cannot recreate a caller-owned consumer '
                    . '- resubscribe or recreate it',
                $consumerLabel,
                $stream,
            )));
        };

        return $state;
    }

    /**
     * Surfaces a terminal (4xx/5xx) push status frame through the error listener for a CALLER-OWNED
     * push consumer (subscribePushConsumer / subscribeEphemeralPushConsumer). handlePushControlMessage()
     * intercepts EVERY non-100 status frame so it is never forwarded to the user handler as bogus data;
     * for a consumer whose lifecycle the library does not own (it cannot recreate it, unlike an ordered
     * consumer) the drop would otherwise be silent, so it is made observable here. Status 100 (idle
     * heartbeat / flow control) is not terminal and is intentionally left silent (#121).
     *
     * @param array<int|string,string> $headers
     */
    private function surfaceCallerOwnedPushStatus(array $headers, string $stream, string $consumerLabel): void
    {
        $status = (int) ($headers['Status'] ?? 0);
        if ($status < 400) {
            return;
        }

        $description = trim((string) ($headers['Description'] ?? ''));

        $this->emitClientError(new JetStreamException(
            sprintf(
                'Push consumer %s on stream "%s" received a terminal status %d%s; delivery has stopped '
                    . 'and the library cannot recreate a caller-owned consumer - resubscribe or recreate it',
                $consumerLabel,
                $stream,
                $status,
                $description !== '' ? ' (' . $description . ')' : '',
            ),
            $status,
        ));
    }

    /**
     * Arms a missed-heartbeat watchdog for a subscription that requested idle_heartbeat (#113).
     *
     * The server emits a status-100 idle heartbeat at least every $idleHeartbeatNs while the consumer
     * lives, so a subscription that requested heartbeats yet sees NO inbound frame (data, heartbeat, or
     * flow-control) for two intervals proves the consumer stopped delivering - reaped after an
     * inactive_threshold lapse, a mem_storage R1 ordered-consumer restart, or an interest gap - which
     * the sequence-gap logic can never observe because it only runs when a frame arrives (nats.go's
     * ErrConsumerNotActive monitor). On a miss the watchdog rebases the activity clock and invokes
     * $state->onMiss (recreate for ordered; error-listener notification for a caller-owned push) once
     * per silence episode. While the user's handler runs, the frames behind it wait, so the watchdog does
     * nothing then and the two intervals are counted from the end of the call (#454).
     *
     * The repeat timer holds the client and the activity state WEAKLY (mirroring the #126 ping timer)
     * so it can never root an abandoned connection graph, and it self-cancels the moment the
     * subscription it guards is dropped (unsubscribe/close), so no timer outlives its subscription.
     */
    private function armHeartbeatWatchdog(int $sid, int $idleHeartbeatNs, HeartbeatWatchdogState $state): void
    {
        $missThresholdNs = 2 * $idleHeartbeatNs;
        $intervalSeconds = $idleHeartbeatNs / 1_000_000_000;
        $weakClient = \WeakReference::create($this->client);
        $weakState = \WeakReference::create($state);

        // A rotation (#122) arms a new timer for the new deliver sid; cancel the prior one explicitly
        // rather than waiting for its self-cancel tick, so a timer for a stale sid cannot linger if the
        // old inbox's best-effort UNSUB failed while the connection stayed Open.
        if ($state->watchdogTimerId !== null) {
            EventLoop::cancel($state->watchdogTimerId);
        }

        $state->watchdogTimerId = EventLoop::repeat($intervalSeconds, static function (string $timerId) use ($weakClient, $weakState, $sid, $missThresholdNs): void {
            $client = $weakClient->get();
            $state = $weakState->get();
            if ($client === null || $state === null) {
                // The connection, or the subscription whose handler holds the only strong ref to
                // $state, was released; stop guarding a subscription that no longer exists.
                EventLoop::cancel($timerId);

                return;
            }

            $connectionState = $client->state();
            if ($connectionState === ConnectionState::Closed || !$client->isSubscriptionActive($sid)) {
                // Torn down (disconnect/drain, or unsubscribe): the subscription is gone for good.
                EventLoop::cancel($timerId);
                if ($state->watchdogTimerId === $timerId) {
                    $state->watchdogTimerId = null;
                    // Only the CURRENT timer may run the defunct cleanup: a rotated-out old
                    // timer's sid is dead by design while the consumer lives on under a new sid
                    // (see HeartbeatWatchdogState::$onDefunct).
                    if ($state->onDefunct !== null) {
                        ($state->onDefunct)();
                    }
                }

                return;
            }

            if ($connectionState !== ConnectionState::Open) {
                // Mid-reconnect: no frame can arrive and the consumer is not the culprit. Rebase the
                // activity clock so the silence window restarts once the connection is Open again.
                $state->lastActivityNs = hrtime(true);

                return;
            }

            if ($state->handlerRunning) {
                // The frames behind the running call wait unread: their silence is not the consumer's (#454).
                return;
            }

            if ($state->notified || hrtime(true) - $state->lastActivityNs < $missThresholdNs) {
                // Still inside the window, or this silence episode was already surfaced: wait for a
                // frame to clear the latch rather than fire onMiss every interval (no recreate/error
                // storm, and a stale heartbeat from a just-recreated consumer clears the latch).
                return;
            }

            // Two intervals of total silence. Rebase the clock and latch BEFORE invoking onMiss so a
            // recreate that suspends cannot be re-entered by the next tick.
            $state->lastActivityNs = hrtime(true);
            $state->notified = true;

            try {
                ($state->onMiss)();
            } catch (\Throwable) {
                // onMiss (recreate/error emit) contains its own failures; guard the loop from escapes.
            }
        });
    }

    /**
     * Reads the `Nats-Last-Consumer` sequence an idle-heartbeat control frame reports (the consumer
     * sequence of the last message the server delivered to this consumer), or null when absent/
     * non-numeric. Used by the ordered consumer to detect a missed tail of deliveries (#86). Takes
     * the header map already parsed by {@see handlePushControlMessage()} instead of the message, so
     * the control frame's header block is parsed exactly once per delivery (#139).
     *
     * @param array<int|string,string> $headers
     */
    private function heartbeatLastConsumerSeq(array $headers): ?int
    {
        $value = trim((string) ($headers['Nats-Last-Consumer'] ?? ''));

        return ($value !== '' && ctype_digit($value)) ? (int) $value : null;
    }

    /**
     * Generates a UNIQUE client-chosen ephemeral consumer name for an ordered-consumer recreate
     * attempt. Choosing the name client-side (the server honours `config.name` and echoes it) means a
     * create whose reply is lost is still deletable by name - the basis for orphan reaping (#122). The
     * name is fresh per attempt (a random 12-byte token), so a lost-reply retry is NOT an idempotent
     * no-op: it creates a DISTINCT server-side consumer. That orphan is reaped by the rotation's
     * old-inbox unsubscribe (its `inactive_threshold` fires) plus the best-effort delete-by-name. The
     * token is a valid JS name (no '.', '*', '>', '/', '\\' or whitespace) and collision-safe.
     */
    private static function generateOrderedConsumerName(): string
    {
        return 'ord-' . bin2hex(random_bytes(12));
    }

    /**
     * Best-effort-deletes ordered-consumer names a recreate episode asked the server to create but
     * never adopted (a create whose reply was lost may still have succeeded server-side, leaving a
     * live ephemeral bound to the rotated deliver inbox). Faster cleanup only: the rotation already
     * unsubscribes that inbox so the orphan's `inactive_threshold` reaps it regardless. Bounded by the
     * retry count. Each delete tolerates ANY failure - the orphan may already be gone, or a timed-out
     * delete may still have succeeded server-side - so a failed reap never undoes a successful
     * recovery (mirror #151) (#122).
     *
     * @param list<string> $names
     */
    private function reapOrphanedConsumers(string $stream, array $names): void
    {
        foreach ($names as $name) {
            try {
                $this->deleteConsumer($stream, $name)->await();
            } catch (\Throwable) {
                // Best-effort: a reap failure must never break recovery.
            }
        }
    }

    /**
     * Resolves the consumer filter configuration. A consumer may filter on a single subject (the
     * `$filterSubject` argument -> `filter_subject`) or on multiple subjects (a `filter_subjects` array
     * supplied via the options -> `filter_subjects`), but not both. Validates the array and rejects the
     * mutually-exclusive combination client-side (issue #10, NATS 2.10+).
     *
     * @param array<string,mixed> $config
     * @return array<string,mixed>
     */
    private function applyFilterSubjects(array $config, ?string $filterSubject): array
    {
        if (array_key_exists('filter_subjects', $config)) {
            $subjects = $config['filter_subjects'];
            if (!is_array($subjects) || $subjects === []) {
                throw new JetStreamException('filter_subjects must be a non-empty array of subjects');
            }

            foreach ($subjects as $subject) {
                if (!is_string($subject) || $subject === '') {
                    throw new JetStreamException('filter_subjects must contain only non-empty subject strings');
                }
            }

            // Mutually exclusive with the singular filter - whether supplied as the argument or
            // smuggled in via the options bag.
            if ($filterSubject !== null || array_key_exists('filter_subject', $config)) {
                throw new JetStreamException('Use either a single filter subject or filter_subjects, not both');
            }

            // Normalize to a positional list so the encoded JSON is a clean array.
            $config['filter_subjects'] = array_values($subjects);

            return $config;
        }

        // An empty string is a caller mistake (null omits the filter); reject it uniformly across all
        // create variants rather than silently dropping it (which would over-broadly consume).
        if ($filterSubject === '') {
            throw new JetStreamException('Consumer filter subject must not be empty (use null to omit)');
        }

        if ($filterSubject !== null) {
            $config['filter_subject'] = $filterSubject;
        }

        return $config;
    }

    /**
     * Supported optional pull-request fields (ADR-13/ADR-42) accepted by fetchBatch()/fetchNext().
     */
    private const PULL_REQUEST_FIELDS = ['group', 'id', 'min_pending', 'min_ack_pending', 'priority', 'max_bytes', 'no_wait', 'idle_heartbeat'];

    /**
     * The failure of a batched Direct Get whose reply shows that the server does not serve batched Direct Get
     * (ADR-31, #272): it answered a `multi_last` request with `408 Empty Request` ($error: the status it sent), or a
     * batch request with a single message without Nats-Num-Pending ($error null). KV `getAll()` and Object Store
     * `list()` take their per-subject Direct Get fan-out on it. The connected server's version is only reported,
     * never compared (ADR-44).
     *
     * @param array{code:int,description:string}|null $error
     */
    private function batchedDirectGetUnsupported(string $stream, ?array $error): UnsupportedFeatureException
    {
        $serverVersion = $this->serverVersion();
        $reported = ($serverVersion !== null && $serverVersion !== '') ? $serverVersion : 'unknown';
        $required = FeatureSupport::REQUIREMENTS['direct_get_batch'];
        $answer = $error === null
            ? 'a single message without Nats-Num-Pending'
            : sprintf('%d %s', $error['code'], $error['description']);

        return new UnsupportedFeatureException(
            'direct_get_batch',
            $required,
            $serverVersion,
            sprintf(
                'Batched Direct Get requires NATS server %s+, and the server answered the batch request for stream "%s" with %s (connected server reports %s)',
                $required,
                $stream,
                $answer,
                $reported,
            ),
            $error['code'] ?? 0,
        );
    }

    private function directGetStall(string $stream, int $expiresMs, int $received, ?\Throwable $previous = null): JetStreamException
    {
        return new JetStreamException(sprintf(
            'Direct Get batch for stream "%s" stalled: no progress for %d ms '
                . '(received %d message(s), no end-of-batch marker)',
            $stream,
            $expiresMs + 1000,
            $received,
        ), 0, $previous);
    }

    /**
     * Builds a pull-consumer CONSUMER.MSG.NEXT request body, merging supported ADR-13/ADR-42 pull
     * fields onto the mandatory batch/expires. An unknown `$pull` key is rejected loudly - silently
     * dropping it would make the caller believe the option took effect (#132). Lightly validates
     * `group` and `priority`, and enforces the ADR-13 `idle_heartbeat <= expires/2` rule (#153);
     * the server validates the rest.
     *
     * @param array<string,mixed> $pull
     * @return array<string,mixed>
     */
    private function buildPullRequest(int $batch, int $expiresMs, array $pull): array
    {
        $request = [
            'batch' => $batch,
            'expires' => $expiresMs * 1_000_000,
        ];

        foreach (array_keys($pull) as $key) {
            if (!in_array($key, self::PULL_REQUEST_FIELDS, true)) {
                throw new JetStreamException(sprintf(
                    'Unknown pull request field "%s"; supported fields: %s',
                    $key,
                    implode(', ', self::PULL_REQUEST_FIELDS),
                ));
            }
        }

        if (isset($pull['group'])) {
            $group = $pull['group'];
            self::assertValidPriorityGroupName($group, 'Pull group');
        }

        if (isset($pull['priority'])) {
            $priority = $pull['priority'];
            if (!is_int($priority) || $priority < 0 || $priority > 9) {
                throw new JetStreamException('Pull priority must be an integer between 0 and 9');
            }
        }

        if (isset($pull['idle_heartbeat'])) {
            $idleHeartbeat = $pull['idle_heartbeat'];
            if (!is_int($idleHeartbeat) || $idleHeartbeat <= 0) {
                throw new \InvalidArgumentException('Pull idle_heartbeat must be a positive integer (nanoseconds)');
            }

            // ADR-13: the heartbeat interval may not exceed half the request expiry, otherwise the
            // server cannot fit two heartbeats into the pull window. Reject client-side with a
            // clear error instead of forwarding a value the server will refuse (#153).
            $expiresNs = $expiresMs * 1_000_000;
            if ($idleHeartbeat * 2 > $expiresNs) {
                throw new \InvalidArgumentException(sprintf(
                    'Pull idle_heartbeat (%d ns) must not exceed 50%% of expires (%d ns) per ADR-13',
                    $idleHeartbeat,
                    $expiresNs,
                ));
            }
        }

        foreach (self::PULL_REQUEST_FIELDS as $field) {
            if (array_key_exists($field, $pull)) {
                $request[$field] = $pull[$field];
            }
        }

        return $request;
    }

    /**
     * Validates ADR-42 priority-group consumer configuration (when present) before a consumer-create
     * round-trip.
     *
     * @param array<string,mixed> $config
     */
    private function assertValidPriorityConfig(array $config): void
    {
        if (array_key_exists('priority_policy', $config)
            && !in_array($config['priority_policy'], ['overflow', 'pinned_client', 'prioritized'], true)
        ) {
            throw new JetStreamException('priority_policy must be one of: overflow, pinned_client, prioritized');
        }

        if (!array_key_exists('priority_groups', $config)) {
            return;
        }

        $groups = $config['priority_groups'];
        if (!is_array($groups) || $groups === []) {
            throw new JetStreamException('priority_groups must be a non-empty array of group names');
        }

        foreach ($groups as $group) {
            self::assertValidPriorityGroupName($group, 'priority_groups names');
        }
    }

    /**
     * Applies JetStream's default explicit ack policy unless the caller overrides it.
     *
     * @param array<string,mixed> $options
     * @return array<string,mixed>
     */
    private function applyDefaultAckPolicy(array $options): array
    {
        if (!array_key_exists('ack_policy', $options)) {
            $options['ack_policy'] = 'explicit';
        }

        return $options;
    }

    /**
     * Fails a pull fetch whose publish the server refused for lack of permission (#260), as the connection recorded it
     * ({@see NatsClient::watchPublishRefusal()}); nothing while it recorded none. The pull reached no consumer, so no
     * message came for it, and a pull to the same subject is refused again on this connection until the user's
     * permissions change. A {@see PermissionViolationException}, as for a refused request, and not a
     * JetStreamException: a caller that reads the 408 of an empty pull as "nothing to do" must not take the refusal
     * for one.
     *
     * @param string|null $serverError The -ERR text the connection recorded; null while the server has not refused.
     * @param \Throwable|null $previous The error the fetch would have failed with otherwise, when there is one.
     */
    private function throwIfPullRefused(string $subject, ?string $serverError, ?\Throwable $previous = null): void
    {
        if ($serverError === null) {
            return;
        }

        throw $this->publishRefusedException('pull', $subject, $serverError, $previous);
    }

    /**
     * The error of an operation with a reply inbox of its own whose publish to $subject the server refused for lack of
     * permission (#260): a pull or a Direct Get batch request, $what naming it. It carries the server's text and names
     * the permission needed, as the error of a refused request does.
     */
    private function publishRefusedException(string $what, string $subject, string $serverError, ?\Throwable $previous = null): PermissionViolationException
    {
        return new PermissionViolationException(
            'The server refused the ' . $what . ' to "' . $subject . '": ' . trim($serverError, "' ") . '. No message was'
            . ' delivered for it. Grant this connection\'s user permission to publish to "' . $subject . '".',
            0,
            $previous,
            $subject,
        );
    }

    /**
     * Fails a pull fetch or a Direct Get batch whose reply inbox the server rejected, or may have rejected, as
     * its rejection handler recorded ({@see NatsClient::subscribeGuarded()}, #175); nothing while it recorded
     * none. For the subscription limit ({@see NatsClient::isSubscriptionLimitError()}) the error is a
     * {@see SubscriptionLimitException} (#242), worded like the one a request reports when the shared reply inbox is
     * dropped: the -ERR names no subject, so the inbox may have been rejected, and a retry subscribes a new one. A
     * permissions violation names the subject, and is quoted. Loud on purpose: an empty pull (a 408) would hide a
     * rejected inbox as a routine timeout.
     *
     * @param string $operation What fails, e.g. 'JetStream pull fetch'.
     * @param string|null $serverError The -ERR text the handler recorded, read in the operation's fiber right
     *        before this call; null while the server has not rejected the inbox.
     * @param \Throwable|null $previous The error the subscribe itself reported the rejection with, when it did.
     */
    private function throwIfInboxRejected(string $operation, string $inbox, ?string $serverError, ?\Throwable $previous = null): void
    {
        if ($serverError === null) {
            return;
        }

        if ($this->client->isSubscriptionLimitError($serverError)) {
            throw new SubscriptionLimitException(
                $operation . ' failed: the server may have rejected its reply-inbox subscription "' . $inbox
                . '" because the connection is at its subscription limit (maximum subscriptions exceeded). '
                . 'A retry subscribes a new one.',
                0,
                $previous,
            );
        }

        throw new ConnectionException(
            $operation . ' failed: the server rejected its reply-inbox subscription "' . $inbox . '": ' . $serverError,
            0,
            $previous,
        );
    }

    /**
     * The error a pull consumer run fails with when the server rejected its reply inbox, as the inbox's rejection
     * handler recorded: for the connection's subscription limit ({@see NatsClient::isSubscriptionLimitError()}),
     * where the -ERR names no subject and the inbox may have been rejected (#175), or for a permissions violation,
     * a configuration error (#167's pull twin). Surfaced through handle()'s future, mirroring request()'s
     * fail-fast, instead of polling forever on an inbox no reply can reach. A JetStreamException for the limit too,
     * as it always was, not a {@see SubscriptionLimitException}: a run's failures stay JetStream errors, and the typed
     * error the subscribe reported, when it did, is the previous one (#242).
     *
     * @param \Throwable|null $previous The error the subscribe itself reported the rejection with, when it did.
     */
    private function pullInboxRejectedException(string $base, string $inboxRejection, ?\Throwable $previous = null): JetStreamException
    {
        if ($this->client->isSubscriptionLimitError($inboxRejection)) {
            return new JetStreamException(
                'Pull consumer reply inbox "' . $base . '.*" may have been rejected by the server '
                . 'because the connection is at its subscription limit (' . $inboxRejection . '). '
                . 'Free a subscription, or raise the account\'s max_subscriptions, and start the '
                . 'pull consumer again.',
                0,
                $previous,
            );
        }

        return new JetStreamException(
            'Pull consumer reply inbox "' . $base . '.*" was rejected by server permissions: '
            . $inboxRejection . '. Grant the account subscribe permission for the pull '
            . 'reply-inbox wildcard "' . $this->client->options()->inboxPrefix . '.JS.PULL.>" '
            . 'to use pull consumers.',
            0,
            $previous,
        );
    }

    /**
     * The error a pull consumer run fails with once its latch holds the server's word ({@see PullInboxRejection}): for
     * a refusal of its pulls for lack of permission (#260), the {@see PermissionViolationException} of a refused pull,
     * naming $subject, the subject the run pulls on, prefix included; for a rejection of its reply inbox, the
     * JetStreamException of {@see pullInboxRejectedException()}.
     *
     * @param string $error The -ERR text the latch recorded.
     */
    private function pullRunEndedByTheServerException(PullInboxRejection $latch, string $base, string $subject, string $error): NatsException
    {
        return $latch->isPublishRefusal()
            ? $this->publishRefusedException('pull', $subject, $error)
            : $this->pullInboxRejectedException($base, $error);
    }

    /**
     * Formats a terminal pull-consumer status frame into an actionable exception message.
     */
    private function formatPullTerminalStatusMessage(int $status, string $description): string
    {
        $suffix = $description !== '' ? ': ' . $description : '';

        return sprintf('JetStream pull request ended with status %d%s', $status, $suffix);
    }

    /**
     * Runs a JetStream offset-paginated `*.NAMES` / `*.LIST` request to completion. For each page,
     * $mapPage extracts and maps that response's entries; iteration stops when the server reports no
     * more (via `total`) or returns an empty page - the empty-page guard prevents an infinite loop if
     * `total` is inconsistent. The running offset advances by each page's mapped-entry count, matching
     * the per-endpoint loops it replaces.
     *
     * @template T
     * @param array<string,mixed> $body extra request fields merged with the running offset
     * @param callable(array<string,mixed>): list<T> $mapPage
     * @return list<T>
     */
    private function paginateList(string $subject, array $body, callable $mapPage): array
    {
        $result = [];
        $offset = 0;

        do {
            $response = $this->requestJson($subject, ['offset' => $offset] + $body);
            $page = $mapPage($response);
            foreach ($page as $item) {
                $result[] = $item;
            }
            $offset += count($page);
            $total = is_int($response['total'] ?? null) ? $response['total'] : count($result);
        } while ($page !== [] && count($result) < $total);

        return $result;
    }

    /**
     * Executes a JetStream API request and returns decoded JSON response.
     *
     * A request nothing answers at once (no responders: JetStream is not enabled, or not for the account) fails with
     * JetStreamException(503), as on every other JetStream path ({@see jsRequest()}, #161). It went through to the
     * caller as the connection's bare NatsException, so getConsumer(), addStream() and the other API calls here
     * reported it differently from publish() and fetchBatch().
     *
     * @param array<string,mixed> $body
     * @return array<string,mixed>
     */
    private function requestJson(string $subject, array $body): array
    {
        $jsonBody = $body === [] ? (object) [] : $body;
        $json = json_encode($jsonBody, JSON_THROW_ON_ERROR);

        return $this->decodeApiResponse($this->jsRequest($subject, $json));
    }

    /**
     * Decodes a JetStream API reply, throwing the JetStreamException its error envelope describes.
     *
     * @return array<string,mixed>
     */
    private function decodeApiResponse(NatsMessage $message): array
    {
        try {
            $data = json_decode($message->payload, true, 512, JSON_THROW_ON_ERROR);
        } catch (\JsonException $e) {
            throw new JetStreamException('Malformed JetStream API response: ' . $e->getMessage(), 0, $e);
        }

        // JSON that is not an object or a list (a number, a string, true, null) went on as the array this returns, and
        // failed with a TypeError.
        if (!is_array($data)) {
            throw new JetStreamException('Malformed JetStream API response: not a JSON object');
        }

        /** @var array<string,mixed> $data */

        /** @var array<string,mixed>|null $error */
        $error = is_array($data['error'] ?? null) ? $data['error'] : null;
        if ($error !== null) {
            $this->throwApiError(
                (string) ($error['description'] ?? 'JetStream API error'),
                (int) ($error['code'] ?? 0),
                ApiErrCode::fromEnvelope($error),
            );
        }

        return $data;
    }

    /**
     * Raises a JetStream API error, upgrading it to an {@see \IDCT\NATS\Exception\UnsupportedFeatureException}
     * when the server's response shows the failure is a version-gated feature this server is too old for
     * (e.g. a strict server's `unknown field "allow_atomic"` rejection).
     */
    private function throwApiError(string $description, int $code, ?int $errCode = null): never
    {
        throw FeatureSupport::unsupportedFromApiError($description, $code, $this->serverVersion(), $errCode)
            ?? new JetStreamException($description, $code, null, $errCode);
    }

    /**
     * Returns $config with a list `metadata` (empty or keyed 0, 1, ...) cast to a JSON object, so it
     * serializes as `{}` or `{"0":"x"}` instead of `[]` or `["x"]`: the server's `metadata` is
     * `map[string]string`, and `json_encode()` of such an array always emits a JSON list, which the
     * server refuses the whole create/update for (#299). An array that is not a list (any non-list key,
     * including one starting with a NUL byte) already serializes as a JSON object and is left alone:
     * `json_encode()` of the cast `stdClass` would silently drop a NUL-leading name instead, since it
     * skips such object properties as private or protected. Anything that is not an array, such as a
     * `stdClass` a caller passed through `set('metadata', ...)` (e.g. symfony-nats-messenger's own
     * `array_is_list()` workaround), is left unchanged too. Only the config sent to {@see requestJson()}
     * is affected; {@see FeatureSupport::assertHonored()} keeps getting the caller's $config, unmodified.
     *
     * @param array<string,mixed> $config
     * @return array<string,mixed>
     */
    private static function withJsonObjectMetadata(array $config): array
    {
        if (is_array($config['metadata'] ?? null) && array_is_list($config['metadata'])) {
            $config['metadata'] = (object) $config['metadata'];
        }

        return $config;
    }

    /**
     * Returns $config with a `consumer_limits` that is exactly an empty PHP array (`=== []`) cast to a JSON
     * object, so it serializes as `{}` instead of `[]`. The server always returns `consumer_limits` on a
     * stream's config as `{}` (nats-server 2.10 through 2.15), which `json_decode()` turns into a PHP `[]`,
     * so a config read with {@see JetStreamContext::getStream()} and sent back as it is through
     * `createStream()`, `updateStream()` or `createOrUpdateStream()` fails with err_code 10025, "cannot
     * unmarshal array into Go struct field ... consumer_limits of type server.StreamConsumerLimits" (#387).
     *
     * Unlike {@see withJsonObjectMetadata()}, a non-empty list (a caller's mistaken `[10]`) is left as a
     * list rather than cast: measured raw, a cast `{"0":10}` is silently dropped by 2.10/2.11 (the field
     * comes back `{}` again) and refused with `unknown field "0"` by 2.12+, while the unchanged list is
     * refused loudly by every release, as it is today. Anything else - a non-empty array, a `stdClass`,
     * `null`, or a missing key - is left unchanged. Consumer configs have no `consumer_limits` field, so
     * {@see requestConsumerChange()} does not need this. Only the config sent to {@see requestJson()} is
     * affected; {@see FeatureSupport::assertHonored()} keeps getting the caller's $config, unmodified.
     *
     * @param array<string,mixed> $config
     * @return array<string,mixed>
     */
    private static function withJsonObjectConsumerLimits(array $config): array
    {
        if (($config['consumer_limits'] ?? null) === []) {
            $config['consumer_limits'] = (object) [];
        }

        return $config;
    }

    /**
     * Sends a stream create or update request and returns the server's answer. A server older than a
     * version-gated field of $config does not reject the field by default, it drops it (#266), so the call
     * fails when the server's reply does not confirm such a field: the returned config lacks it, or the
     * reply carries no config ({@see FeatureSupport::assertHonored()}). A strict server's own `unknown field`
     * rejection is mapped as well ({@see throwApiError()}).
     *
     * Nothing is decided before the request (ADR-44, #272): the server the client is connected to may be
     * neither the meta leader nor a server that will hold the stream, so its INFO version says nothing about
     * whether the field is honored. The request is always sent, and the reply is judged.
     *
     * Casts a list `metadata` ({@see withJsonObjectMetadata()}) and an empty-array `consumer_limits`
     * ({@see withJsonObjectConsumerLimits()}) on the way out; neither touches the $config this method's
     * caller keeps using for {@see FeatureSupport::assertHonored()}.
     *
     * @param array<string,mixed> $config The full request body.
     */
    private function requestStreamChange(string $subject, string $name, array $config): StreamInfo
    {
        $request = self::withJsonObjectConsumerLimits(self::withJsonObjectMetadata($config));
        $response = $this->requestJson($subject, $request);

        FeatureSupport::assertHonored(
            $config,
            $response['config'] ?? null,
            $this->serverVersion(),
            sprintf('stream "%s"', $name),
        );

        return StreamInfo::fromArray($response);
    }

    /**
     * Sends `$config` as STREAM.CREATE of the stream `$name` (#401). A config whose `subjects` is an empty list (a
     * mirror, or a stream that only sources) goes out without the key, as nats.go sends it, and when the server
     * answers err_code 10058 ("stream name already in use with a different configuration"), the same request is sent
     * once more with `"subjects":[]` and nothing else changed. The answer to that second request is the result,
     * success or error. Any other answer to the first request passes on as it is, and a config with subjects of its
     * own is always one request.
     *
     * The server compares a CREATE of an existing stream with the stream's config as a whole, and `[]` is not the same
     * as no list there. A stream made with `[]` holds the empty list only in the server's memory: the store writes the
     * config without the key, so after a restart the list is gone, and in a cluster every node reads the config
     * without it from the start. The form without the key matches those streams and the ones nats.go and the `nats`
     * CLI make; the second request matches a stream made with `[]` on a server that has not restarted since (earlier
     * releases of this client made every mirror and source-only stream that way).
     *
     * Shared by {@see createStream()} and {@see addStream()}; {@see updateStream()} leaves an empty list out without
     * a retry.
     *
     * @param array<string,mixed> $config The full request body.
     */
    private function requestStreamCreate(string $name, array $config): StreamInfo
    {
        $subject = $this->apiSubject(JetStreamApi::STREAM_CREATE_PREFIX) . $name;
        if (($config['subjects'] ?? null) !== []) {
            return $this->requestStreamChange($subject, $name, $config);
        }

        $withoutSubjects = $config;
        unset($withoutSubjects['subjects']);

        try {
            return $this->requestStreamChange($subject, $name, $withoutSubjects);
        } catch (JetStreamException $e) {
            if (!self::isStreamNameInUseError($e)) {
                throw $e;
            }
        }

        return $this->requestStreamChange($subject, $name, $config);
    }

    /**
     * Sends a consumer create (create-or-update) request with the checks of {@see requestStreamChange()}
     * for the version-gated consumer fields (`filter_subjects`, `priority_*`, `pause_until`, #266).
     *
     * A server that does not know `filter_subjects` at all (nats-server 2.9) does not always get as far as that
     * reply check: it refuses a `deliver_policy: last_per_subject` create with the field set exactly as
     * it would refuse one with no filter (err_code 10094, #371), before the client can see the reply's
     * config. That refusal is mapped to the same {@see UnsupportedFeatureException} here
     * ({@see FeatureSupport::unsupportedFromConsumerCreateRefusal()}); any other refusal is re-thrown
     * unchanged. With any other deliver policy a 2.9 server creates the consumer without the field, and the
     * reply check fails the call as it does for any dropped field (#375).
     *
     * @param array<string,mixed> $config The consumer config.
     */
    private function requestConsumerChange(string $subject, string $stream, array $config): ConsumerInfo
    {
        try {
            $response = $this->requestJson($subject, ['stream_name' => $stream, 'config' => self::withJsonObjectMetadata($config)]);
        } catch (JetStreamException $e) {
            throw FeatureSupport::unsupportedFromConsumerCreateRefusal($e, $config, $this->serverVersion()) ?? $e;
        }

        // The consumer's name comes from the reply, which describes what exists, else from the request's
        // durable name; an ephemeral consumer whose reply carries no name is described by its stream.
        $name = $response['name'] ?? $config['durable_name'] ?? null;
        FeatureSupport::assertHonored(
            $config,
            $response['config'] ?? null,
            $this->serverVersion(),
            is_string($name) && $name !== ''
                ? sprintf('consumer "%s" on stream "%s"', $name, $stream)
                : sprintf('the consumer on stream "%s"', $stream),
        );

        return ConsumerInfo::fromArray($response);
    }

    /**
     * The connected server's reported version (from the INFO handshake), or null when unknown. Only reported in
     * error messages: no request depends on it (ADR-44, #272).
     */
    private function serverVersion(): ?string
    {
        return $this->client->serverInfo()?->version;
    }

    /**
     * Whether the connected server's INFO version is 2.11 or later, the release that brought batched (ADR-31
     * `multi_last`) Direct Get. The check reads the version's numeric `major.minor` prefix (pre-release tags
     * ignored); an unknown or unparseable version returns false.
     *
     * KV `getAll()` and Object Store `list()` no longer call it: they send the batched request and fall back to
     * the per-subject fan-out when the reply shows that the server does not serve it (#272). The connected server
     * is not necessarily the one that answers a Direct Get.
     *
     * @deprecated ADR-44 forbids choosing a request from the server version a client is connected to; this
     *             decides nothing in the library any more and will be removed in the next major release. Send the
     *             batched request and handle the {@see UnsupportedFeatureException} of {@see directGetBatch()}.
     */
    public function supportsBatchedDirectGet(): bool
    {
        $version = $this->serverVersion();
        if ($version === null || preg_match('/^v?(\d+)(?:\.(\d+))?/', $version, $match) !== 1) {
            return false;
        }

        $major = (int) $match[1];
        $minor = (int) ($match[2] ?? 0);

        return $major > 2 || ($major === 2 && $minor >= 11);
    }

    /**
     * Returns the stream sequence carried by a JetStream-delivered message (from its $JS.ACK reply
     * subject), or null if the message was not delivered by a JetStream consumer. Useful to recover
     * the stream sequence (e.g. a KeyValue revision) from a push/ordered-consumer delivery.
     */
    public function streamSequenceOf(NatsMessage $message): ?int
    {
        return $this->extractStreamSequence($message);
    }

    /**
     * Returns the full JetStream delivery metadata for a consumed message - stream/consumer sequences,
     * redelivery count (`num_delivered`), pending backlog (`num_pending`), server timestamp, and the
     * JetStream domain - parsed from its `$JS.ACK` reply subject. Mirrors nats.go `Msg.Metadata()` /
     * nats.java `Message.metaData()` (#30).
     *
     * @throws JetStreamException When the message was not delivered by a JetStream consumer.
     */
    public function messageMetadata(NatsMessage $message): JsMessageMetadata
    {
        $metadata = JsMessageMetadata::fromMessage($message);
        if ($metadata === null) {
            throw new JetStreamException(
                'Message is not a JetStream delivery (no parseable $JS.ACK reply subject)',
            );
        }

        return $metadata;
    }

    /**
     * Extracts the stream sequence number from a JetStream reply subject.
     *
     * Reply subjects follow the pattern: $JS.ACK.{stream}.{consumer}.{delivered}.{sseq}.{cseq}.{tm}.{pending}
     */
    private function extractStreamSequence(NatsMessage $message): ?int
    {
        if ($message->replyTo === null) {
            return null;
        }

        $parts = explode('.', $message->replyTo);
        if ($parts[0] !== '$JS' || ($parts[1] ?? null) !== 'ACK') {
            return null;
        }

        // Two ACK reply-subject shapes exist:
        //   9 tokens:  $JS.ACK.<stream>.<consumer>.<delivered>.<sseq>.<cseq>.<ts>.<pending>
        //  >= 11 tokens: $JS.ACK.<domain>.<account>.<stream>.<consumer>.<delivered>.<sseq>.<cseq>.<ts>.<pending>[.<extra>...]
        // Offsets anchor from the front and trailing tokens are ignored - servers may append them
        // (nats.go parser parity, #155). The stream sequence sits at index 5 in the short form and
        // index 7 in the domain form.
        $count = count($parts);
        $streamSeqIndex = match (true) {
            $count === 9 => 5,
            $count >= 11 => 7,
            default => null,
        };

        if ($streamSeqIndex === null) {
            return null;
        }

        $seq = filter_var($parts[$streamSeqIndex], FILTER_VALIDATE_INT);

        return ($seq !== false) ? $seq : null;
    }
}
