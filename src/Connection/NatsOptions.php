<?php

declare(strict_types=1);

namespace IDCT\NATS\Connection;

use Amp\Socket\ClientTlsContext;
use IDCT\NATS\Auth\NonceSignerInterface;
use IDCT\NATS\Connection\Enum\SlowConsumerPolicy;
use Psr\Log\LoggerInterface;

/**
 * Configuration container for NATS connection, auth, reconnect, and protocol options.
 */
final class NatsOptions
{
    /** Default server endpoint used when none is configured. */
    public const DEFAULT_SERVER = 'nats://127.0.0.1:4222';

    /**
     * Configures connection and runtime behavior for a NATS client instance.
     *
      * @param list<string> $servers Ordered list of NATS server URLs. The client dials the first server and rotates
      *                              through the list on reconnect attempts.
      * @param string $name Logical client name sent in CONNECT; visible in server monitoring and logs.
      * @param string $inboxPrefix Prefix of every inbox the client subscribes to (for example `_INBOX`): the request
      *                            inbox (`<prefix>.<id>.*`) and JetStream's reply and delivery inboxes
      *                            (`<prefix>.JS.FETCH.<id>`, `<prefix>.JS.PULL.<id>.*`, `<prefix>.JS.DGET.<id>`,
      *                            `<prefix>.JS.PUSH.<id>`, `<prefix>.JS.ORD.<id>`, `<prefix>.KV.KEYS.<id>`,
      *                            `<prefix>.KV.HIST.<id>`), so a subscribe grant of `<prefix>.>` covers them all.
      * @param int $connectTimeoutMs Socket dial timeout in milliseconds for initial and reconnect connection attempts.
      * @param int $requestTimeoutMs Default request/reply timeout in milliseconds when no per-request timeout is provided.
      * @param bool $reconnectEnabled Enables automatic reconnect and subscription replay after transport loss.
      * @param int $maxReconnectAttempts Maximum reconnect attempts before failing the connection lifecycle.
      *                                  Set `0` to disable reconnect retries: a lost connection then makes no
      *                                  attempt and closes as with {@see $reconnectEnabled} off (#268). A lame duck
      *                                  notice starts no failover with any setting (#265).
      * @param int $reconnectDelayMs Base reconnect delay in milliseconds before exponential backoff and jitter.
      * @param int $reconnectMaxDelayMs Upper bound in milliseconds for reconnect backoff growth.
      * @param int $reconnectJitterMs Random jitter range in milliseconds added to reconnect delays to avoid thundering herd.
      * @param int|float $pingIntervalSeconds Interval in seconds for protocol PING probes while the
      *                                       connection is open. Fractional values are supported for
      *                                       sub-second intervals (e.g. `0.05`); `0` disables the heartbeat.
      * @param int $maxPingsOut Maximum outstanding PING frames allowed before treating the server as unresponsive.
      * @param bool $verbose Requests server `+OK` confirmations for protocol commands.
      * @param bool $pedantic Enables server-side strict subject and protocol validation checks.
      * @param bool $noEcho Requests that publishes from this connection are not echoed back to its own subscriptions.
      * @param bool $tlsRequired Forces TLS transport mode even when using `nats://` DSNs.
      * @param bool $tlsHandshakeFirst Enables immediate TLS handshake before normal protocol exchange when required.
      * @param string|null $tlsCaFile Optional CA bundle path used to verify server certificates.
      * @param string|null $tlsCertFile Optional client certificate path for mTLS authentication.
      * @param string|null $tlsKeyFile Optional private key path paired with `tlsCertFile`.
      * @param string|null $tlsKeyPassphrase Optional passphrase for encrypted client private keys.
      * @param string|null $tlsPeerName Optional TLS peer name override for certificate hostname validation.
      * @param bool $tlsVerifyPeer Whether TLS peer certificate validation is enforced.
      * @param string|null $token Optional token-based authentication credential (`auth_token` in CONNECT).
      * @param string|null $username Optional username for user/password CONNECT authentication.
      * @param string|null $password Optional password for user/password CONNECT authentication.
      * @param string|null $jwt Optional user JWT for NATS 2.0 decentralized auth mode.
      * @param string|null $nkey Optional public NKey used in JWT or standalone NKey challenge-response auth.
      * @param NonceSignerInterface|null $nonceSigner Signer used to produce Ed25519 signatures for server nonce challenges.
      * @param int $maxPendingMessagesPerSubscription In-memory per-subscription queue cap used by slow-consumer handling.
      *        Only what earlier reads left in the queue counts toward it (#490): a read that finds room is kept whole,
      *        so a queue holds at most this many messages and one read more (see $readChunkSizeBytes).
      *        This is a message COUNT bound only; there is no byte-based bound, so this many large payloads can pin
      *        proportional memory per slow subscription (nats.go's pending limits are both count- and byte-based) (#159).
     *        It does not bound the inboxes the client exempts, among them those of the JetStream fetches, pull
     *        consumers, Key/Value keys() and history(), and ordered consumers with the watches on them (#446).
      * @param SlowConsumerPolicy $slowConsumerPolicy Strategy applied when per-subscription pending queue reaches capacity.
      * @param (\Closure(\IDCT\NATS\Connection\Enum\ConnectionEvent,?\Throwable):void)|null $connectionListener
      *        Optional callback invoked on connection lifecycle transitions (connected, disconnected,
      *        reconnected, closed, discovered-servers, lame-duck). Exceptions thrown by the listener are
      *        swallowed so a faulty handler cannot break the connection runtime. A reconnect announces the
      *        new connection (Reconnected, or Connected when it completes a failed initial connect) once it
      *        is over: operations waiting for the reconnect resume without waiting for the listener, and an
      *        operation the listener calls that finds the new connection gone already reconnects it again,
      *        the listener hearing Disconnected and Reconnected, or Closed, while its call is still running.
      *        Such an announcement made while another Connected or Reconnected call runs is delivered from the
      *        event loop, and the messages the reconnect read can reach their handlers before it. Either way the
      *        listener is told of a connection only while it is still the open one: one closed, being closed,
      *        replaced or lost before it could be told is not announced, and when it was lost, neither is its
      *        loss, though a Closed still is.
      * @param (\Closure(\Throwable):void)|null $errorListener Optional callback invoked on asynchronous
      *        errors that do not surface to a specific caller, such as slow-consumer drops, server `-ERR`
      *        frames, a handler that throws while a drain, a service's run() loop or an operation's read
      *        delivers to it ({@see $handlerErrorsFailOperations}), and transport read failures that trigger
      *        reconnect. Exceptions thrown by the listener are swallowed.
      * @param (\Closure():?string)|null $jwtProvider Optional callback returning the user JWT, invoked on
      *        every (re)connect. Takes precedence over the static {@see $jwt} when set, so short-lived or
      *        rotated JWTs are picked up on reconnect without rebuilding the client. Pair with a
      *        {@see $nonceSigner} that reads the current seed for full credential reload.
      * @param (\Closure():?string)|null $tokenProvider Optional callback returning the auth token, invoked
      *        on every (re)connect. Takes precedence over the static {@see $token} when set.
      * @param int $reconnectBufferSize Max bytes of outbound publishes to buffer while the connection is
      *        down and reconnecting; the buffer is flushed on a successful reconnect. `0` disables
      *        buffering (publishes while disconnected throw). Default 8 MiB, matching nats.go.
      * @param ClientTlsContext|null $tlsContext Escape hatch: a pre-built Amp TLS context used verbatim
      *        for the handshake (in-memory PEM material, ALPN, custom verification, ...), overriding the
      *        individual tls* options. When set, the connection is treated as TLS-required.
      * @param bool $randomizeServers Shuffle the configured server pool once at construction so a fleet
      *        of clients spreads its initial connections across the cluster (no-randomize is the default,
      *        preserving the configured order).
      * @param bool $retryOnFailedInitialConnect Retry the very first connection (up to
      *        maxReconnectAttempts, with backoff) when it fails, even if {@see $reconnectEnabled} is off.
      *        With reconnect enabled the initial connect already retries; this decouples "try hard to
      *        connect once" from "reconnect forever after".
      * @param array<string,string> $webSocketHeaders Extra HTTP headers added to the WebSocket upgrade
      *        request (e.g. cookies, proxy auth) - used by {@see \IDCT\NATS\Transport\WebSocketTransport}.
      * @param bool $webSocketCompression Request permessage-deflate compression on the WebSocket
      *        connection; payloads are (de)compressed only when the server agrees in the handshake.
      * @param LoggerInterface|null $logger Optional PSR-3 logger; lifecycle events (connect/disconnect/
      *        reconnect/close, discovery, lame-duck), reconnect attempts, and async errors are logged to
      *        it. Defaults to a NullLogger (no output).
      * @param int $readChunkSizeBytes Max bytes a single transport socket read may return, applied via
      *        the Amp socket's chunk size (default 128 KiB, up from Amp's 8 KiB). A larger cap divides
      *        the per-chunk syscall + fiber-spawn + parser-push overhead for large payloads (e.g. an
      *        ObjectStore download) without forcing larger reads: the socket still returns only what is
      *        available, so small messages are unaffected (#119). Must be at least 1.
      * @param bool $waitForReconnect While a reconnect is in flight, operations that need an open
      *        connection - request()/requestWithHeaders()/requestMany(), subscribe(), flush(), rtt(),
      *        processIncoming()/readIncoming(), drain() and drainSubscription() - wait for it within their
      *        own timeout (or cancellation) instead of failing at once with "Connection is not open", and a
      *        publish buffered during the reconnect yields one event-loop tick. The wait is also what lets
      *        a synchronous application drive the reconnect: the reconnect only advances while something
      *        waits on the event loop, so a caller that only ever issued operations failing on the spot
      *        would starve it forever. An operation whose own read, control write or request PUB/HPUB
      *        write is the first to notice a lost connection
      *        starts the reconnect and waits for it the same way, within its own timeout (#178, #215).
      *        Requests never enter the reconnect publish buffer; a retry checks the same budget and
      *        reply inbox, and a transport write already in progress may finish after the request ends.
      *        Batch fetch setup uses its expiry plus a second; Direct Get renews that interval on replies,
      *        including during PUB backpressure. Their failed writes obey this flag too (#188). A plain
      *        publish (publish(), publishWithHeaders(), a JetStream ack()/nak()/term(), respond()) whose
      *        write is the first to notice the loss waits for neither setting: its frame goes to the
      *        reconnect buffer, the publish resolves once it is accepted there, and the reconnect it starts
      *        runs on its own (#244); with `true` the publish then yields one tick, as one buffered during
      *        the reconnect does. To wait for the frame to go out, call flush(). Your
      *        own processIncoming()/readIncoming(), a serving loop's read and the heartbeat run the reconnect
      *        themselves and wait for all of it. Set `false` to fail fast instead (the behavior before this
      *        option existed): an operation whose own read or write noticed the loss then fails at once with
      *        "Connection is not open" as well, unless what it
      *        waits for has come by then, and a requestMany() or a JetStream fetchBatch() returns what it
      *        has received instead; the reconnect it started advances only while something awaits on the
      *        event loop; drain() closes the connection and throws rather than leaving the reconnect to
      *        reopen a connection being shut down, and drainSubscription() delivers what already arrived
      *        and removes the subscription at once.
      * @param bool $slowConsumerErrorsFailOperations Under {@see SlowConsumerPolicy::Error}: whether a full
      *        subscription queue fails whichever operation's read ran into it. Operations read the socket
      *        themselves while they wait for a result of their own - request()/requestMany(), flush(),
      *        rtt(), JetStream fetches, directGetBatch() and consumePipelined(), Key/Value keys() and
      *        history(), SubscriptionQueue polling - and so pick up messages for every subscription. By
      *        default an overflow of another subscription is reported through the error listener and the
      *        operation completes: that subscriber fell behind, the operation did not (an overflow of the
      *        operation's own subscription still fails it). Set `true` for the behavior before this
      *        option existed: any overflow fails the operation that read it, even a request whose reply
      *        had already arrived - and an overflow of a SubscriptionQueue's polling buffer that is thrown
      *        is reported as well, as it was then, so that code swallowing the failure cannot lose it.
      *        processIncoming() and readIncoming() throw an overflow either way. Service::run(), which has
      *        no caller to fail, the heartbeat, a reconnect and drain()/drainSubscription() report it
      *        either way. A SubscriptionQueue's own polling buffer follows the same rules.
      * @param bool $handlerErrorsFailOperations Whether a subscription handler that throws fails whichever
      *        operation's read delivered to it. Operations read the socket themselves while they wait for a
      *        result of their own (the same ones as above) and so deliver messages for every subscription.
      *        By default the exception of another subscription's handler is reported through the error
      *        listener, the rest of the read is still delivered, and the operation completes: that handler
      *        failed, the operation did not. A request() made inside a service endpoint, for instance, no
      *        longer fails with it, so the endpoint no longer answers with a HANDLER_ERROR for it. A handler
      *        of the operation's own subscription that throws still fails it. Set `true` for the behavior
      *        before this option existed: any handler's exception fails the operation whose read delivered
      *        to it, even a request whose reply had already arrived, and a handler's CancelledException can
      *        end an operation's wait early, as it did then, unless the operation's own result arrived in
      *        the same read behind it: the read delivers it first and the operation completes with it. The
      *        read still delivers the other subscriptions' messages behind the failing one before it throws;
      *        only the failing subscription's later messages wait for your next read, or the next read that
      *        receives anything (#177, #186). processIncoming() and readIncoming() throw a handler's exception
      *        either way, after the same delivery. Service::run(), the heartbeat, a reconnect and
      *        drain()/drainSubscription() report it either way.
      * @param bool $resendJetStreamPublishOnReconnect Whether a JetStream publish() that carries a `$msgId`
      *        (`Nats-Msg-Id`) writes its frame once more on the new connection when the connection the frame went
      *        out on is replaced by a reconnect before its PubAck came (#249). Off by
      *        default: such a publish then waits out the rest of its request timeout and throws a TimeoutException
      *        (outcome unknown) when the server that took the frame went down with the connection, as it always
      *        did. On, the same frame (subject, payload, headers and reply subject) goes out once per publish, on
      *        the new connection, within the publish's own timeout, and whichever reply comes first resolves the
      *        publish: the stream's de-duplication answers a copy it already stored with a PubAck whose
      *        `duplicate` is true. A `409 duplicate message id is in process` (err_code 10158, NATS 2.11+) answering
      *        that second frame is not the outcome: the first frame is still being stored, and the publish waits
      *        for its ack. Only a reconnect triggers it, never a slow reply. With {@see $waitForReconnect} off, a
      *        publish whose read notices the lost connection still fails at once, with "Connection is not open", or
      *        with "Connection lost: the socket did not take the PONG" when it noticed by a PONG it could not write.
      *        Publishes without a `$msgId`, plain requests, JetStream API calls, atomic batches and Key/Value or
      *        Object Store writes are never sent again. The stream's `duplicate_window` must be longer than the
      *        request timeout (the 2-minute default is). On a NATS 2.10 cluster a new stream leader can take a
      *        publish before it has applied what the old leader replicated, so a copy may be stored twice there.
     */
    public function __construct(
        public readonly array $servers = [self::DEFAULT_SERVER],
        public readonly string $name = 'idct-php-nats-client',
        public readonly string $inboxPrefix = '_INBOX',
        public readonly int $connectTimeoutMs = 5_000,
        public readonly int $requestTimeoutMs = 10_000,
        public readonly bool $reconnectEnabled = true,
        public readonly int $maxReconnectAttempts = 10,
        public readonly int $reconnectDelayMs = 100,
        public readonly int $reconnectMaxDelayMs = 10_000,
        public readonly int $reconnectJitterMs = 50,
        public readonly int|float $pingIntervalSeconds = 30,
        public readonly int $maxPingsOut = 2,
        public readonly bool $verbose = false,
        public readonly bool $pedantic = false,
        public readonly bool $noEcho = false,
        public readonly bool $tlsRequired = false,
        public readonly bool $tlsHandshakeFirst = false,
        public readonly ?string $tlsCaFile = null,
        public readonly ?string $tlsCertFile = null,
        public readonly ?string $tlsKeyFile = null,
        public readonly ?string $tlsKeyPassphrase = null,
        public readonly ?string $tlsPeerName = null,
        public readonly bool $tlsVerifyPeer = true,
        public readonly ?string $token = null,
        public readonly ?string $username = null,
        public readonly ?string $password = null,
        public readonly ?string $jwt = null,
        public readonly ?string $nkey = null,
        public readonly ?NonceSignerInterface $nonceSigner = null,
        public readonly int $maxPendingMessagesPerSubscription = 1_024,
        public readonly SlowConsumerPolicy $slowConsumerPolicy = SlowConsumerPolicy::DropOldest,
        public readonly ?\Closure $connectionListener = null,
        public readonly ?\Closure $errorListener = null,
        public readonly ?\Closure $jwtProvider = null,
        public readonly ?\Closure $tokenProvider = null,
        public readonly int $reconnectBufferSize = 8_388_608,
        public readonly ?ClientTlsContext $tlsContext = null,
        public readonly bool $randomizeServers = false,
        public readonly bool $retryOnFailedInitialConnect = false,
        public readonly array $webSocketHeaders = [],
        public readonly bool $webSocketCompression = false,
        public readonly ?LoggerInterface $logger = null,
        public readonly int $readChunkSizeBytes = 131_072,
        public readonly bool $waitForReconnect = true,
        public readonly bool $slowConsumerErrorsFailOperations = false,
        public readonly bool $handlerErrorsFailOperations = false,
        public readonly bool $resendJetStreamPublishOnReconnect = false,
    ) {
        // Fail fast on values that have no valid meaning, rather than misbehaving later. Note that
        // pingIntervalSeconds <= 0 (disables the heartbeat) and an empty servers list (falls back to
        // the default server) are intentionally allowed.
        if ($connectTimeoutMs <= 0) {
            throw new \InvalidArgumentException('connectTimeoutMs must be greater than zero');
        }

        if ($requestTimeoutMs <= 0) {
            throw new \InvalidArgumentException('requestTimeoutMs must be greater than zero');
        }

        if ($maxPendingMessagesPerSubscription < 1) {
            throw new \InvalidArgumentException('maxPendingMessagesPerSubscription must be at least 1');
        }

        if ($readChunkSizeBytes < 1) {
            throw new \InvalidArgumentException('readChunkSizeBytes must be at least 1');
        }

        foreach ([
            'maxReconnectAttempts' => $maxReconnectAttempts,
            'reconnectDelayMs' => $reconnectDelayMs,
            'reconnectMaxDelayMs' => $reconnectMaxDelayMs,
            'reconnectJitterMs' => $reconnectJitterMs,
            'maxPingsOut' => $maxPingsOut,
        ] as $field => $value) {
            if ($value < 0) {
                throw new \InvalidArgumentException(sprintf('%s must not be negative', $field));
            }
        }
    }

    /**
     * Returns the preferred server endpoint used for initial connection attempts.
     */
    public function firstServer(): string
    {
        return $this->servers[0] ?? self::DEFAULT_SERVER;
    }
}
