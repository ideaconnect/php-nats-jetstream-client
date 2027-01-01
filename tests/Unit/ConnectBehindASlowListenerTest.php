<?php

declare(strict_types=1);

namespace IDCT\NATS\Tests\Unit;

use Amp\Cancellation;
use Amp\DeferredFuture;
use Amp\Future;
use Amp\TimeoutCancellation;
use IDCT\NATS\Connection\Enum\ConnectionEvent;
use IDCT\NATS\Connection\Enum\ConnectionState;
use IDCT\NATS\Connection\NatsConnection;
use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Exception\ConnectionException;
use IDCT\NATS\Tests\Support\LifecycleRecorder;
use IDCT\NATS\Tests\Support\ReconnectingTransport;
use IDCT\NATS\Tests\Support\ReconnectScenarios;
use IDCT\NATS\Transport\TransportClosedException;
use IDCT\NATS\Transport\TransportInterface;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Revolt\EventLoop;

use function Amp\delay;

/**
 * A connect() tells its listener how it ended, and the listener may await. A second connect() made meanwhile is a
 * connect() of its own: the first one, once its listener returns, leaves the second one's outcome to it. Up to 2.52.31
 * the first one settled it instead, with its own outcome, so that whoever had joined the second one failed and the next
 * connect() dialled beside it; it also dropped the second one's guard against a connect() from its listener.
 *
 * Each test runs over the scripted server of `tests/Support/ReconnectingTransport.php`.
 */
final class ConnectBehindASlowListenerTest extends TestCase
{
    use ReconnectScenarios;

    private const REFUSED_LOGIN = 'Server rejected authentication during connect';

    private const ABORTED = 'Connect was aborted before the connection opened';

    private const NEW_SERVER = 'INFO {"server_id":"S1","version":"2.12.0","max_payload":1048576,"connect_urls":["10.0.0.2:4222"]}' . "\r\n";

    protected function tearDown(): void
    {
        $this->closeOpenedConnections();
    }

    /**
     * The ways out of a connect() that call the listener, a reconnect it handed over to that gives up included (#506).
     * Where the connect() opens the connection, a disconnect() closes it while the listener still waits.
     *
     * @return iterable<string, array{reconnect: bool, retry: bool, refuseDial: bool, refuseLogin: bool, disconnect: bool, givesUp: bool, error: string}>
     */
    public static function endsOfTheFirstConnect(): iterable
    {
        $case = static fn(bool $reconnect, string $error, bool $retry = false, bool $refuseDial = false, bool $refuseLogin = false, bool $disconnect = false, bool $givesUp = false): array
            => compact('reconnect', 'retry', 'refuseDial', 'refuseLogin', 'disconnect', 'givesUp', 'error');

        yield 'login refused, reconnect on' => $case(true, self::REFUSED_LOGIN, refuseLogin: true);
        yield 'login refused, reconnect off' => $case(false, self::REFUSED_LOGIN, refuseLogin: true);
        yield 'dial refused, reconnect off' => $case(false, 'Connection refused', refuseDial: true);
        yield 'dial refused, then login refused at the retry' => $case(false, self::REFUSED_LOGIN, retry: true, refuseDial: true, refuseLogin: true);
        yield 'Connected, reconnect on' => $case(true, self::ABORTED, disconnect: true);
        yield 'Connected, reconnect off' => $case(false, self::ABORTED, disconnect: true);
        yield 'Connected at the retry' => $case(false, self::ABORTED, retry: true, refuseDial: true, disconnect: true);
        yield 'Connected by the reconnect it handed over to' => $case(true, self::ABORTED, refuseDial: true, disconnect: true);
        yield 'dial refused, then login refused at the reconnect' => $case(true, self::REFUSED_LOGIN, refuseDial: true, refuseLogin: true);
        yield 'dial refused, then the reconnect gives up' => $case(true, 'Reconnect attempts exhausted', refuseDial: true, givesUp: true);
    }

    /**
     * @param non-empty-string $error The start of the message the first connect() fails with.
     */
    #[DataProvider('endsOfTheFirstConnect')]
    public function testTheNextConnectKeepsItsOwnOutcome(bool $reconnect, bool $retry, bool $refuseDial, bool $refuseLogin, bool $disconnect, bool $givesUp, string $error): void
    {
        $transport = new ReconnectingTransport();
        $transport->rejectAuthentication = $refuseLogin;
        if ($refuseDial) {
            $transport->refuseDials();
        }
        if (!$givesUp && ($retry || ($reconnect && $refuseDial))) {
            // The retry and the reconnect close the transport before they dial, and that dial gets through.
            $transport->beforeClose = static function () use ($transport): void {
                $transport->beforeClose = null;
                $transport->acceptDials();
            };
        }

        $recorder = new LifecycleRecorder();
        $record = $recorder->connectionListener();
        $listenerReturns = $this->gate();
        $connection = $this->unconnected($transport, $reconnect, static function (ConnectionEvent $event, ?\Throwable $cause) use ($record, $recorder, $listenerReturns): void {
            $record($event, $cause);
            if (count($recorder->events) === 1) {
                $listenerReturns->getFuture()->await();
            }
        }, retryOnFailedInitialConnect: $retry, maxReconnectAttempts: $givesUp ? 1 : 10);

        $first = $this->started($connection->connect());
        $this->waitUntil(static fn(): bool => $recorder->events !== []);
        if ($disconnect) {
            self::assertSame([ConnectionEvent::Connected], $recorder->events);
            $connection->disconnect()->await();
        }

        // The second connect() dials, and a third one joins it.
        $transport->acceptDials();
        $transport->rejectAuthentication = false;
        $this->resources()->onRelease($transport->releaseDial(...), 'the held dial');
        $transport->holdNextDial();
        $dials = count($transport->connectCalls) + 1;
        $second = $this->started($connection->connect());
        $this->waitUntil(static fn(): bool => count($transport->connectCalls) === $dials);
        $joined = $this->started($connection->connect());
        delay(0.002);

        $listenerReturns->complete();
        $this->assertFailsWith($error, $first);

        $late = $this->started($connection->connect());
        delay(0.005);
        self::assertCount($dials, $transport->connectCalls, 'a fourth connect() joins the second one');

        $transport->releaseDial();
        foreach ([$second, $joined, $late] as $connect) {
            $connect->await(new TimeoutCancellation(2));
        }
        self::assertSame(ConnectionState::Open, $connection->state());
        self::assertCount($dials, $transport->connectCalls);
    }

    public function testAListenerOfTheNextConnectStillCannotReEnterIt(): void
    {
        $transport = new ReconnectingTransport();
        $transport->rejectAuthentication = true;
        $recorder = new LifecycleRecorder();
        $record = $recorder->connectionListener();
        $listenerReturns = $this->gate();
        $connection = null;
        $reEntry = null;
        $connection = $this->unconnected($transport, true, function (ConnectionEvent $event, ?\Throwable $cause) use ($record, $recorder, $listenerReturns, &$connection, &$reEntry): void {
            $record($event, $cause);
            if (count($recorder->events) === 1) {
                $listenerReturns->getFuture()->await();
            } elseif ($event === ConnectionEvent::DiscoveredServers) {
                self::assertNotNull($connection);
                try {
                    $connection->connect()->await();
                } catch (ConnectionException $e) {
                    $reEntry = $e->getMessage();
                }
            }
        });

        $first = $this->started($connection->connect());
        $this->waitUntil(static fn(): bool => $recorder->events !== []);
        $transport->rejectAuthentication = false;
        // The second connect()'s handshake brings a new server, which its listener hears of inside that connect().
        $transport->handshakeTrailer = self::NEW_SERVER;
        $this->resources()->onRelease($transport->releaseDial(...), 'the held dial');
        $transport->holdNextDial();
        $second = $this->started($connection->connect());
        $this->waitUntil(static fn(): bool => count($transport->connectCalls) === 2);
        $listenerReturns->complete();
        $this->assertFailsWith(self::REFUSED_LOGIN, $first);

        $transport->releaseDial();
        $second->await(new TimeoutCancellation(2));

        self::assertStringStartsWith('connect() cannot be re-entered from a connection/error listener', (string) $reEntry);
        self::assertSame(ConnectionState::Open, $connection->state());
    }

    /** The reconnect a connect() handed over to, stopped by the close, opens nothing and leaves the connect() to end itself. */
    public function testADisconnectEndsAConnectThatHandedOverToAReconnect(): void
    {
        $transport = new ReconnectingTransport();
        $transport->refuseDials();
        $connection = $this->unconnected($transport, true, null, reconnectDelayMs: 200, connectTimeoutMs: 2_000);

        $connect = $this->started($connection->connect());
        $joined = $this->started($connection->connect());
        $this->waitUntil(static fn(): bool => count($transport->connectCalls) === 2);
        $start = hrtime(true);
        $connection->disconnect()->await();

        self::assertLessThan(1.0, $this->secondsSince($start), 'disconnect() does not wait out connectTimeoutMs');
        $this->assertFailsWith(self::ABORTED, $connect);
        $this->assertFailsWith(self::ABORTED, $joined);
        $transport->acceptDials();
        $connection->connect()->await(new TimeoutCancellation(2));
        self::assertSame(ConnectionState::Open, $connection->state());
    }

    /**
     * A transport may throw instead of returning a failed Future. When both its connect() and its close() do, the
     * connect() ends without suspending, and the connect() its Closed listener queued runs next on the same fiber. If
     * that fiber still counted as the connecting one, the queued connect() would be refused as the listener's own.
     */
    public function testAConnectQueuedByTheClosedListenerOfAThrowingTransportConnects(): void
    {
        $transport = new class (new ReconnectingTransport()) implements TransportInterface {
            private bool $connectThrows = true;

            private bool $closeThrows = true;

            public function __construct(private readonly ReconnectingTransport $inner) {}

            public function connect(string $dsn, int $timeoutMs): Future
            {
                if ($this->connectThrows) {
                    $this->connectThrows = false;

                    throw new TransportClosedException('connect() threw');
                }

                return $this->inner->connect($dsn, $timeoutMs);
            }

            public function upgradeTls(): Future
            {
                return $this->inner->upgradeTls();
            }

            public function write(string $bytes): Future
            {
                return $this->inner->write($bytes);
            }

            public function readLine(?Cancellation $cancellation = null): Future
            {
                return $this->inner->readLine($cancellation);
            }

            public function close(): Future
            {
                if ($this->closeThrows) {
                    $this->closeThrows = false;

                    throw new TransportClosedException('close() threw');
                }

                return $this->inner->close();
            }
        };
        $connection = null;
        /** @var list<Future<void>> $queued */
        $queued = [];
        $connection = $this->unconnected($transport, false, function (ConnectionEvent $event) use (&$connection, &$queued): void {
            if ($event === ConnectionEvent::Closed && $queued === []) {
                EventLoop::queue(function () use (&$connection, &$queued): void {
                    self::assertNotNull($connection);
                    $queued[] = $this->started($connection->connect());
                });
            }
        });

        $this->assertFailsWith('connect() threw', $this->started($connection->connect()));
        $this->waitUntil(static function () use (&$queued): bool {
            return $queued !== [];
        });
        $queued[0]->await(new TimeoutCancellation(2));
        self::assertSame(ConnectionState::Open, $connection->state());
    }

    /** @param (\Closure(ConnectionEvent, ?\Throwable): void)|null $connectionListener */
    private function unconnected(
        TransportInterface $transport,
        bool $reconnectEnabled,
        ?\Closure $connectionListener,
        bool $retryOnFailedInitialConnect = false,
        int $reconnectDelayMs = 5,
        int $connectTimeoutMs = 500,
        int $maxReconnectAttempts = 10,
    ): NatsConnection {
        $connection = $this->own(new NatsConnection(
            new NatsOptions(
                connectTimeoutMs: $connectTimeoutMs,
                reconnectEnabled: $reconnectEnabled,
                maxReconnectAttempts: $maxReconnectAttempts,
                reconnectDelayMs: $reconnectDelayMs,
                reconnectJitterMs: 0,
                pingIntervalSeconds: 0,
                connectionListener: $connectionListener,
                retryOnFailedInitialConnect: $retryOnFailedInitialConnect,
            ),
            $transport,
        ));
        $this->opened[] = $connection;

        return $connection;
    }

    /**
     * Holds a listener until the test completes it; the shutdown completes it when a test ends before that.
     *
     * @return DeferredFuture<null>
     */
    private function gate(): DeferredFuture
    {
        /** @var DeferredFuture<null> $gate */
        $gate = new DeferredFuture();
        $this->resources()->onRelease(static function () use ($gate): void {
            if (!$gate->isComplete()) {
                $gate->complete();
            }
        }, 'the waiting listener');

        return $gate;
    }

    /**
     * Hands a connect() to the test's scope: a test that fails before it awaits one leaves no unhandled future to the
     * next test, and the shutdown reports one that never settles.
     *
     * @param Future<void> $connect
     * @return Future<void>
     */
    private function started(Future $connect): Future
    {
        return $this->resources()->ownOperation($connect, label: 'a connect()');
    }

    /**
     * @param non-empty-string $message
     * @param Future<void> $connect
     */
    private function assertFailsWith(string $message, Future $connect): void
    {
        try {
            $connect->await(new TimeoutCancellation(2));
            self::fail('expected ConnectionException: ' . $message);
        } catch (ConnectionException $e) {
            self::assertStringStartsWith($message, $e->getMessage());
        }
    }
}
