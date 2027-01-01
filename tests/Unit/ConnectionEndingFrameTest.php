<?php

declare(strict_types=1);

namespace IDCT\NATS\Tests\Unit;

use Amp\ByteStream\StreamException;
use Amp\CancelledException;
use Amp\TimeoutCancellation;
use IDCT\NATS\Connection\Enum\ConnectionEvent;
use IDCT\NATS\Connection\Enum\ConnectionState;
use IDCT\NATS\Connection\Enum\SlowConsumerPolicy;
use IDCT\NATS\Connection\NatsConnection;
use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;
use IDCT\NATS\Core\NatsMessage;
use IDCT\NATS\Exception\ConnectionException;
use IDCT\NATS\Exception\SlowConsumerException;
use IDCT\NATS\Tests\Support\DispatchesByHand;
use IDCT\NATS\Tests\Support\LifecycleRecorder;
use IDCT\NATS\Tests\Support\ReconnectingTransport;
use IDCT\NATS\Tests\Support\ReconnectScenarios;
use IDCT\NATS\Transport\TransportClosedException;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

use function Amp\async;
use function Amp\delay;

/**
 * A frame that says the connection is finished - a fatal -ERR, which the server sends right before it closes
 * the socket, or a PONG the socket would not take - is a failed connection, like a failed read: the
 * connection recovers from it, or closes for good with reconnect off, and the operation that read the frame
 * is the only one to fail (#171).
 *
 * It used to stay Open. A server drops a client that stops answering its pings with -ERR 'Stale Connection',
 * which a synchronous process that sat idle for a few minutes meets on its next call: that call failed with
 * the -ERR, and the next one wrote into the socket the server had closed and failed as well - with reconnect
 * on, only after waiting out its whole timeout.
 */
final class ConnectionEndingFrameTest extends TestCase
{
    use DispatchesByHand;
    use ReconnectScenarios;

    private const STALE = "-ERR 'Stale Connection'\r\n";

    private const PONG_FAILED = 'Connection lost: the socket did not take the PONG';

    protected function tearDown(): void
    {
        $this->closeOpenedConnections();
    }

    /**
     * With reconnect off the -ERR closes the connection for good, once, and releases the socket. The read
     * that met it fails with the server's error, which says why the connection ended, rather than with
     * "Reconnect is disabled".
     */
    public function testFatalErrWithReconnectOffClosesTheConnection(): void
    {
        $transport = new ReconnectingTransport();
        $recorder = new LifecycleRecorder();
        $connection = $this->connectWithReconnectOff($transport, $recorder);
        $transport->pushFrame(self::STALE);

        try {
            $connection->processIncoming()->await();
            self::fail('expected ConnectionException');
        } catch (ConnectionException $e) {
            self::assertSame("Server sent error frame: 'Stale Connection'", $e->getMessage());
        }

        self::assertSame(ConnectionState::Closed, $connection->state());
        self::assertSame([ConnectionEvent::Connected, ConnectionEvent::Closed], $recorder->events, 'closed once');
        self::assertFalse($transport->sessionLive(), 'the socket is released');
    }

    /**
     * The operation after it fails at once, on the Closed connection, instead of writing into the socket the
     * server has closed.
     */
    public function testOperationAfterTheFatalErrWithReconnectOffFailsWithoutWritingToTheClosedSocket(): void
    {
        $transport = new ReconnectingTransport();
        $connection = $this->connectWithReconnectOff($transport, new LifecycleRecorder());
        $transport->pushFrame(self::STALE);
        try {
            $connection->processIncoming()->await();
        } catch (ConnectionException) {
            // The -ERR itself: the previous test covers it.
        }
        $writesBefore = count($transport->writes);

        try {
            $connection->publish('orders', 'o1')->await();
            self::fail('expected ConnectionException');
        } catch (ConnectionException) {
            // Refused by the Closed connection.
        }

        self::assertCount($writesBefore, $transport->writes, 'nothing was written into the old socket');
    }

    /**
     * With reconnect on the -ERR starts the reconnect, and the request that met it waits for it within its
     * own timeout before failing with the server's error: the next request then runs on the new connection.
     * Before, it was written into the old one, which the server no longer answered, and timed out.
     */
    public function testFatalErrWithReconnectOnReconnectsSoTheNextRequestSucceeds(): void
    {
        $transport = new ReconnectingTransport();
        $connection = $this->connect($transport, requestTimeoutMs: 1_000);
        $this->answerFirstRequestWithStaleConnection($transport);

        try {
            $connection->request('svc', 'one')->await();
            self::fail('expected ConnectionException');
        } catch (ConnectionException $e) {
            self::assertSame("Server sent error frame: 'Stale Connection'", $e->getMessage());
        }

        self::assertSame(ConnectionState::Open, $connection->state());
        self::assertSame(1, $transport->epoch(), 'the connection was re-established');
        self::assertSame('re: two', $connection->request('svc', 'two')->await()->payload);
    }

    /**
     * The request waits for that reconnect no longer than its own timeout allows, and fails with the
     * server's error even when the timeout ends the wait; the reconnect carries on without it. Its dial is
     * held until the test lets it through, whatever the connect timeout, so a request that waited for the
     * reconnect past its own timeout would never end: the test stops waiting for it after five seconds.
     */
    public function testRequestThatMeetsAFatalErrWaitsForTheReconnectOnlyWithinItsTimeout(): void
    {
        $transport = new ReconnectingTransport();
        $connection = $this->connect($transport, requestTimeoutMs: 300);
        $this->answerFirstRequestWithStaleConnection($transport);
        $transport->holdNextDial();

        $start = hrtime(true);
        try {
            $connection->request('svc', 'one')->await(new TimeoutCancellation(5));
            self::fail('expected ConnectionException');
        } catch (ConnectionException $e) {
            self::assertSame("Server sent error frame: 'Stale Connection'", $e->getMessage());
        } catch (CancelledException) {
            self::fail('the request still waited for the held reconnect after 5 s, past its own 300 ms timeout');
        }
        $elapsed = $this->secondsSince($start);

        self::assertGreaterThan(0.2, $elapsed, 'it waited for the reconnect');
        self::assertLessThan(2.0, $elapsed, 'but not past its own timeout');
        self::assertSame(ConnectionState::Connecting, $connection->state(), 'the reconnect carries on');

        $this->releaseTheHeldDial($transport);
        $this->waitUntilOpen($connection);
        self::assertSame('re: two', $connection->request('svc', 'two')->await()->payload);
    }

    /**
     * A request that may not wait for a reconnect does not wait for this one either: it fails at once, and
     * the reconnect has started by then, so the next operation does not reach the old socket. The reconnect's
     * dial is held until the test lets it through, so a request that waited for it would wait out its whole
     * ten-second timeout, five times the bound below.
     */
    public function testRequestThatMeetsAFatalErrWithWaitingDisabledFailsAtOnce(): void
    {
        $transport = new ReconnectingTransport();
        $connection = $this->connect($transport, waitForReconnect: false, requestTimeoutMs: 10_000);
        $this->answerFirstRequestWithStaleConnection($transport);
        $transport->holdNextDial();

        $start = hrtime(true);
        try {
            $connection->request('svc', 'one')->await();
            self::fail('expected ConnectionException');
        } catch (ConnectionException $e) {
            self::assertSame("Server sent error frame: 'Stale Connection'", $e->getMessage());
        }

        self::assertLessThan(2.0, $this->secondsSince($start));
        self::assertSame(ConnectionState::Connecting, $connection->state());

        $this->releaseTheHeldDial($transport);
        $this->waitUntilOpen($connection);
        self::assertSame('re: two', $connection->request('svc', 'two')->await()->payload);
    }

    /**
     * With waiting disabled nothing waits for the reconnect the -ERR starts. When that reconnect gives up,
     * its failure stays on its own fiber: it must not escape to the event loop as an unhandled error, which
     * would stop the application's loop.
     */
    public function testReconnectThatNothingWaitsForGivesUpWithoutAnUnhandledError(): void
    {
        $transport = new ReconnectingTransport();
        $connection = $this->connect($transport, waitForReconnect: false, maxReconnectAttempts: 1);
        $this->answerFirstRequestWithStaleConnection($transport);
        $transport->refuseDials();

        try {
            $connection->request('svc', 'one')->await();
            self::fail('expected ConnectionException');
        } catch (ConnectionException $e) {
            self::assertSame("Server sent error frame: 'Stale Connection'", $e->getMessage());
        }

        $this->waitUntil(static fn(): bool => $connection->state() === ConnectionState::Closed);
        // The reconnect's future is collected once its fiber is done: an unhandled error would surface here.
        gc_collect_cycles();
        delay(0.05);
        self::assertSame(ConnectionState::Closed, $connection->state());
    }

    /**
     * A fatal -ERR the heartbeat reads closes the connection the same way: left Open, it failed whichever
     * operation came next. It is still reported through the error listener.
     */
    public function testFatalErrReadByTheHeartbeatClosesTheConnectionWithReconnectOff(): void
    {
        $transport = new ReconnectingTransport();
        $recorder = new LifecycleRecorder();
        $connection = $this->own(new NatsConnection(
            new NatsOptions(
                connectTimeoutMs: 500,
                reconnectEnabled: false,
                pingIntervalSeconds: 0.05,
                maxPingsOut: 3,
                connectionListener: $recorder->connectionListener(),
                errorListener: $recorder->errorListener(),
            ),
            $transport,
        ));
        $this->opened[] = $connection;
        $connection->connect()->await();
        $transport->pushFrame(self::STALE);

        $this->waitUntil(static fn(): bool => $connection->state() === ConnectionState::Closed);

        self::assertContains(ConnectionEvent::Closed, $recorder->events);
        self::assertNotSame([], $recorder->errorsContaining('Stale Connection'), 'the -ERR is still reported');
    }

    /**
     * A PONG the socket will not take ends the connection too. The read fails with a ConnectionException, the
     * socket's error its previous one, and the connection no longer stays Open on that socket.
     */
    public function testServerPingWhosePongWriteFailsClosesTheConnectionWithReconnectOff(): void
    {
        $transport = new ReconnectingTransport();
        $connection = $this->connectWithReconnectOff($transport, new LifecycleRecorder());
        $socketError = new StreamException('Broken pipe');
        $transport->failNextWriteContaining('PONG', $socketError);
        $transport->pushFrame("PING\r\n");

        try {
            $connection->processIncoming()->await();
            self::fail('expected ConnectionException');
        } catch (ConnectionException $e) {
            self::assertSame(self::PONG_FAILED, $e->getMessage());
            self::assertSame($socketError, $e->getPrevious());
        }

        self::assertSame(ConnectionState::Closed, $connection->state());
    }

    /** @return iterable<string, array{string, bool}> */
    public static function operationsWhoseReadBringsAPing(): iterable
    {
        foreach (['request', 'requestMany', 'flush', 'rtt', 'processIncoming'] as $operation) {
            yield $operation . ', reconnect on' => [$operation, true];
            yield $operation . ', reconnect off' => [$operation, false];
        }
    }

    /**
     * The socket takes no PONG any more and says so with Amp's StreamException, which is not a NatsThrowable (#470):
     * each operation fails with a ConnectionException that carries it, so a caller's catch of the library's errors
     * holds. It used to fail with the StreamException itself. The connection recovers, or closes with reconnect off.
     */
    #[DataProvider('operationsWhoseReadBringsAPing')]
    public function testAPongTheSocketWouldNotTakeFailsTheOperationWithAConnectionException(string $operation, bool $reconnect): void
    {
        $transport = new ReconnectingTransport();
        $connection = $reconnect ? $this->connect($transport) : $this->connectWithReconnectOff($transport, new LifecycleRecorder());
        $socketError = new StreamException('Broken pipe');
        $transport->failNextWriteContaining('PONG', $socketError);
        if ($operation === 'request' || $operation === 'requestMany') {
            $transport->responder = static fn(): array => ["PING\r\n"];
        } else {
            $transport->pushFrame("PING\r\n");
        }

        $failure = null;
        try {
            match ($operation) {
                'request' => $connection->request('svc', 'one')->await(),
                'requestMany' => $connection->requestMany('svc', 'one')->await(),
                'flush' => $connection->flush()->await(),
                'rtt' => $connection->rtt()->await(),
                default => $connection->processIncoming()->await(),
            };
        } catch (\Throwable $e) {
            $failure = $e;
        }

        self::assertInstanceOf(ConnectionException::class, $failure, $failure === null ? 'no failure' : $failure::class . ': ' . $failure->getMessage());
        self::assertSame(self::PONG_FAILED, $failure->getMessage());
        self::assertSame($socketError, $failure->getPrevious());
        self::assertSame($reconnect ? ConnectionState::Open : ConnectionState::Closed, $connection->state());
        self::assertSame($reconnect ? 1 : 0, $transport->epoch());
    }

    /** @return iterable<string, array{string, bool}> */
    public static function collectionsWithOneMessageBeforeThePing(): iterable
    {
        foreach (['requestMany', 'fetchBatch'] as $operation) {
            yield $operation . ', reconnect on' => [$operation, true];
            yield $operation . ', reconnect off' => [$operation, false];
        }
    }

    /**
     * A collection that has received a message returns it when the PONG fails, as for any connection that went
     * (#196). Both catch only ConnectionException, so the socket's own error went past them and the message was
     * lost (#470).
     */
    #[DataProvider('collectionsWithOneMessageBeforeThePing')]
    public function testACollectionReturnsWhatItReceivedWhenThePongFails(string $operation, bool $reconnect): void
    {
        $transport = new ReconnectingTransport();
        $client = $this->own(new NatsClient(
            new NatsOptions(connectTimeoutMs: 500, requestTimeoutMs: 2_000, reconnectEnabled: $reconnect, reconnectDelayMs: 5, pingIntervalSeconds: 0),
            $transport,
        ));
        $this->opened[] = $client;
        $client->connect()->await();
        $transport->failNextWriteContaining('PONG', new StreamException('Broken pipe'));
        // The message and, behind it, the server's PING, in one read. A reply to requestMany() goes to its reply
        // subject; a fetched message keeps the stream's subject.
        $transport->responder = static fn(string $subject, ?string $replyTo): array => [
            ReconnectingTransport::msgFrame(
                $operation === 'requestMany' ? (string) $replyTo : 'orders.created',
                (int) $transport->sidFor((string) $replyTo),
                'm-1',
            ) . "PING\r\n",
        ];

        $messages = $operation === 'requestMany'
            ? $client->requestMany('svc', 'one', maxResponses: 2)->await()
            : $client->jetStream()->fetchBatch('ORDERS', 'worker', 2)->await();

        self::assertSame(['m-1'], array_map(static fn(NatsMessage $message): string => $message->payload, $messages));
    }

    /**
     * The application's own read while drain() runs: its PONG fails with the same ConnectionException, and the
     * drain, which closes the connection anyway, ends Closed without a reconnect.
     */
    public function testAPongTheSocketWouldNotTakeFailsTheApplicationsReadDuringADrain(): void
    {
        $transport = new ReconnectingTransport();
        $connection = $this->connect($transport);
        $connection->subscribe('orders', static function (): void {})->await();
        $read = async(static fn(): int => $connection->processIncoming()->await());
        // The application's read is the one on the socket when the drain starts.
        delay(0.05);
        $socketError = new StreamException('Broken pipe');
        $transport->answerPings = false;
        $transport->failNextWriteContaining('PONG', $socketError);
        $transport->afterWrite = static function (string $bytes) use ($transport): void {
            if (str_contains($bytes, "PING\r\n")) {
                $transport->afterWrite = null;
                $transport->pushFrame("PING\r\n");
            }
        };
        $drain = $connection->drain();

        $failure = null;
        try {
            $read->await(new TimeoutCancellation(5));
        } catch (\Throwable $e) {
            $failure = $e;
        }
        $drain->await(new TimeoutCancellation(5));

        self::assertInstanceOf(ConnectionException::class, $failure, $failure === null ? 'no failure' : $failure::class . ': ' . $failure->getMessage());
        self::assertSame(self::PONG_FAILED, $failure->getMessage());
        self::assertSame($socketError, $failure->getPrevious());
        self::assertSame(ConnectionState::Closed, $connection->state());
        self::assertCount(1, $transport->connectCalls, 'no reconnect dial');
    }

    /** @return iterable<string, array{string, string}> */
    public static function aFailedPongAndAFatalErrInOneChunk(): iterable
    {
        yield "a request's read: the PING ahead of the -ERR" => ['request', 'ping first'];
        yield "a request's read: the -ERR ahead of the PING" => ['request', 'err first'];
        yield "the application's read of a chunk with a pull's delivery: the PING ahead of the -ERR" => ['application', 'ping first'];
        yield "the application's read of a chunk with a pull's delivery: the -ERR ahead of the PING" => ['application', 'err first'];
    }

    /**
     * One chunk with a server PING whose PONG the socket will not take and a fatal -ERR: both end the connection, and
     * the read fails with the one that came first in wire order, the other reported through the error listener; the
     * connection closes once, reconnect off. The PONG of a read with a wake-up (a request's here), or of one whose
     * chunk carries a delivery for a pull in flight (the application's, the pull's inbox watched), is written in a
     * fiber of its own, and its failure is learnt only once the frames behind its PING are handled (review of #264).
     * It is ranked at its PING (third review of #264): ranked where it was learnt, the PING ahead of the -ERR threw the
     * -ERR and reported the PONG's failure, where the PONG written in place had thrown its own failure. Fails on the
     * code before the fix for the request's read, the PING ahead of the -ERR.
     */
    #[DataProvider('aFailedPongAndAFatalErrInOneChunk')]
    public function testAFailedPongAndAFatalErrInOneChunkFailTheReadWithTheFirstInWireOrder(string $reader, string $order): void
    {
        $transport = new ReconnectingTransport();
        $recorder = new LifecycleRecorder();
        $connection = $this->own(new NatsConnection(
            new NatsOptions(
                connectTimeoutMs: 500,
                requestTimeoutMs: 3_000,
                reconnectEnabled: false,
                pingIntervalSeconds: 0,
                connectionListener: $recorder->connectionListener(),
                errorListener: $recorder->errorListener(),
            ),
            $transport,
        ));
        $this->opened[] = $connection;
        $connection->connect()->await();
        $transport->failNextWriteContaining('PONG');

        $failure = null;
        if ($reader === 'request') {
            // The request's read, the only reader, takes the chunk that answers the request.
            $chunk = $order === 'ping first' ? "PING\r\n" . self::STALE : self::STALE . "PING\r\n";
            $transport->responder = static fn(string $subject, ?string $replyTo, string $payload): array => [$chunk];
            try {
                $connection->request('svc', 'one')->await(new TimeoutCancellation(5));
            } catch (\Throwable $e) {
                $failure = $e;
            }
        } else {
            $pull = '$JS.API.CONSUMER.MSG.NEXT.S.C';
            $inbox = '_INBOX.JS.FETCH.pull';
            $sid = $connection->subscribe($inbox, static function (): void {})->await();
            $connection->watchPublishRefusal($sid, $pull);
            $delivery = ReconnectingTransport::msgFrame($inbox, $sid, 'm-1');
            $transport->pushFrame($order === 'ping first' ? "PING\r\n" . $delivery . self::STALE : self::STALE . $delivery . "PING\r\n");
            try {
                $connection->processIncoming()->await(new TimeoutCancellation(5));
            } catch (\Throwable $e) {
                $failure = $e;
            } finally {
                $connection->unwatchPublishRefusal($sid);
            }
        }

        self::assertInstanceOf(ConnectionException::class, $failure, $failure === null ? 'no failure' : $failure::class . ': ' . $failure->getMessage());
        if ($order === 'ping first') {
            self::assertSame(self::PONG_FAILED, $failure->getMessage());
            self::assertInstanceOf(TransportClosedException::class, $failure->getPrevious());
            self::assertSame('The connection is gone', $failure->getPrevious()->getMessage());
            self::assertNotSame([], $recorder->errorsContaining('Stale Connection'), 'the -ERR is reported');
        } else {
            self::assertSame("Server sent error frame: 'Stale Connection'", $failure->getMessage());
            self::assertContains(self::PONG_FAILED, $recorder->errors, "the PONG's failure is reported");
        }
        self::assertSame(ConnectionState::Closed, $connection->state());
        self::assertSame(1, $recorder->closedEvents(), 'closed once');
    }

    /**
     * A full subscription queue says that one subscriber fell behind, not that the connection is finished:
     * the read still fails with it, and the connection stays Open.
     */
    public function testFullSubscriptionQueueDoesNotEndTheConnection(): void
    {
        $transport = new ReconnectingTransport();
        $connection = $this->own(new NatsConnection(
            new NatsOptions(
                connectTimeoutMs: 500,
                reconnectEnabled: false,
                pingIntervalSeconds: 0,
                maxPendingMessagesPerSubscription: 1,
                slowConsumerPolicy: SlowConsumerPolicy::Error,
            ),
            $transport,
        ));
        $this->opened[] = $connection;
        $connection->connect()->await();
        $sid = $connection->subscribe('updates', static function (): void {})->await();
        self::queueByHand($connection, ReconnectingTransport::msgFrame('updates', $sid, 'first'));
        $transport->pushFrame(ReconnectingTransport::msgFrame('updates', $sid, 'second'));

        try {
            $connection->processIncoming()->await();
            self::fail('expected SlowConsumerException');
        } catch (SlowConsumerException $e) {
            self::assertSame($sid, $e->sid);
        }

        self::assertSame(ConnectionState::Open, $connection->state());
        self::assertTrue($transport->sessionLive());
    }

    /**
     * During drain() a fatal -ERR does not reconnect, which would subscribe again what the drain has just
     * unsubscribed: drain() reports it and closes, as it does when the socket fails.
     */
    public function testFatalErrDuringDrainDoesNotReconnect(): void
    {
        $transport = new ReconnectingTransport();
        $recorder = new LifecycleRecorder();
        $connection = $this->connect($transport, errorListener: $recorder->errorListener());
        $connection->subscribe('orders', static function (): void {})->await();
        // The drain's flush PING is answered by the -ERR instead of a PONG.
        $transport->answerPings = false;
        $transport->afterWrite = static function (string $bytes) use ($transport): void {
            if (str_contains($bytes, "PING\r\n")) {
                $transport->afterWrite = null;
                $transport->pushFrame(self::STALE);
            }
        };

        $connection->drain()->await();

        self::assertSame(ConnectionState::Closed, $connection->state());
        self::assertCount(1, $transport->connectCalls, 'no reconnect dial');
        self::assertNotSame([], $recorder->errorsContaining('Stale Connection'), 'drain() reported the -ERR');
    }

    /** Releases the reconnect's held dial once it is parked: released earlier, the release would be lost. */
    private function releaseTheHeldDial(ReconnectingTransport $transport): void
    {
        $this->waitUntil(static fn(): bool => count($transport->connectCalls) === 2);
        $transport->releaseDial();
    }

    private function connectWithReconnectOff(ReconnectingTransport $transport, LifecycleRecorder $recorder): NatsConnection
    {
        $connection = $this->own(new NatsConnection(
            new NatsOptions(
                connectTimeoutMs: 500,
                reconnectEnabled: false,
                pingIntervalSeconds: 0,
                connectionListener: $recorder->connectionListener(),
            ),
            $transport,
        ));
        $this->opened[] = $connection;
        $connection->connect()->await();

        return $connection;
    }

    /**
     * The server answers the first request by dropping the client as stale: it says why, then answers
     * nothing more on that connection. A new connection is answered again.
     */
    private function answerFirstRequestWithStaleConnection(ReconnectingTransport $transport): void
    {
        $requests = 0;
        $transport->responder = static function (string $subject, ?string $replyTo, string $payload) use ($transport, &$requests): array {
            if (++$requests === 1) {
                $transport->silence();

                return [self::STALE];
            }

            return $transport->replyFrame((string) $replyTo, 're: ' . $payload);
        };
    }
}
