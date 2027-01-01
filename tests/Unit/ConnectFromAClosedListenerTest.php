<?php

declare(strict_types=1);

namespace IDCT\NATS\Tests\Unit;

use Amp\DeferredFuture;
use Amp\Future;
use Amp\TimeoutCancellation;
use IDCT\NATS\Connection\Enum\ConnectionEvent;
use IDCT\NATS\Connection\Enum\ConnectionState;
use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;
use IDCT\NATS\Exception\ConnectionException;
use IDCT\NATS\Tests\Support\LifecycleRecorder;
use IDCT\NATS\Tests\Support\ReconnectingTransport;
use IDCT\NATS\Tests\Support\ReconnectScenarios;
use IDCT\NATS\Tests\Support\ViolatingReadTransport;
use IDCT\NATS\Tests\Support\WatchedTransport;
use IDCT\NATS\Transport\TransportInterface;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Revolt\EventLoop;

use function Amp\async;
use function Amp\delay;

/**
 * The Closed of a lost connection is announced once the reconnect is over (#506), so a connect() made while the
 * listener waits dials at once and has its own outcome. Up to 2.52.32 the listener ran inside the reconnect: such a
 * connect() joined it, waited for the listener and failed with the error that closed the connection.
 *
 * Each test runs over the scripted server of `tests/Support/ReconnectingTransport.php`. The listener is held at the
 * first Closed until the test releases it, and the server takes dials and logins again from then on.
 */
final class ConnectFromAClosedListenerTest extends TestCase
{
    use ReconnectScenarios;

    private const OFF = 'reconnect off';

    private const EXHAUSTED = 'attempts used up';

    private const REFUSED = 'login refused';

    /** What the reconnect fails with, by the way it ends. */
    private const ERRORS = [
        self::OFF => 'Reconnect is disabled',
        self::EXHAUSTED => 'Reconnect attempts exhausted',
        self::REFUSED => 'Server rejected authentication during connect',
    ];

    private ReconnectingTransport $transport;

    private LifecycleRecorder $recorder;

    private NatsClient $client;

    /** @var DeferredFuture<null> Lets the listener of the first Closed return. */
    private DeferredFuture $release;

    /** The dials made by the time the first Closed is heard; null until then. */
    private ?int $dialsAtClosed = null;

    private bool $listenerReturned = false;

    /** @var Future<void>|null The connect() the listener queued. */
    private ?Future $queued = null;

    /** How the connect() the listener awaited ended: "connected", or its error. */
    private ?string $awaited = null;

    protected function setUp(): void
    {
        $this->transport = new ReconnectingTransport();
        $this->recorder = new LifecycleRecorder();
        /** @var DeferredFuture<null> $release */
        $release = new DeferredFuture();
        $this->release = $release;
        $this->resources()->onRelease($this->releaseListener(...), 'the held Closed listener');
        // What a held listener waits for keeps the loop running, as real suspended I/O would: without it, a client
        // that waits for the listener ends in "Event loop terminated" instead of a failed assertion.
        $this->resources()->ownCallback(EventLoop::delay(30.0, static function (): void {}), 'the keep-alive');
    }

    protected function tearDown(): void
    {
        $this->closeOpenedConnections();
    }

    /** @return iterable<string, array{string}> */
    public static function ends(): iterable
    {
        foreach (array_keys(self::ERRORS) as $end) {
            yield $end => [$end];
        }
    }

    /** @return iterable<string, array{string, string}> */
    public static function lossesAndWhoNotices(): iterable
    {
        foreach (array_keys(self::ERRORS) as $end) {
            yield $end . ', your processIncoming()' => [$end, 'processIncoming'];
            // With reconnect on, the publish goes to the reconnect buffer and fails nothing.
            if ($end === self::OFF) {
                yield $end . ', a publish()' => [$end, 'publish'];
            }
            yield $end . ', heartbeat: a PING without an answer' => [$end, 'unanswered PING'];
            yield $end . ', heartbeat: a PING whose write fails' => [$end, 'failed PING write'];
            yield $end . ', heartbeat: its read meets the close' => [$end, 'close under the PING read'];
            yield $end . ', heartbeat: a fatal -ERR in its read' => [$end, 'fatal -ERR under the PING read'];
            yield $end . ', heartbeat: a ProtocolException from its read' => [$end, 'violation under the PING read'];
        }
    }

    #[DataProvider('lossesAndWhoNotices')]
    public function testAConnectQueuedByTheListenerConnectsWhileItWaits(string $end, string $noticedBy): void
    {
        $transport = new ViolatingReadTransport($this->transport);
        $heartbeat = !in_array($noticedBy, ['processIncoming', 'publish'], true);
        $this->connected($end, 'queue', $transport, $heartbeat ? 0.02 : 0, $noticedBy === 'unanswered PING' ? 1 : 2);

        $this->arm($end);
        $noticer = null;
        switch ($noticedBy) {
            case 'processIncoming':
                $noticer = $this->started($this->client->processIncoming());
                $this->transport->dropConnection();
                break;
            case 'publish':
                $this->transport->dropConnection();
                $noticer = $this->started($this->client->publish('jobs', 'x'));
                break;
            case 'unanswered PING':
                $this->transport->answerPings = false;
                break;
            case 'failed PING write':
                $this->transport->failNextWriteContaining('PING');
                break;
            case 'close under the PING read':
                $this->afterNextPing($this->transport->dropConnection(...));
                break;
            case 'fatal -ERR under the PING read':
                $this->transport->answerPings = false;
                $this->afterNextPing(fn() => $this->transport->pushFrame("-ERR 'Stale Connection'\r\n"));
                break;
            default:
                $transport->violateNextRead = true;
        }

        $this->waitUntil(fn(): bool => $this->queued !== null);
        self::assertNotNull($this->queued);
        $this->queued->await(new TimeoutCancellation(2));
        self::assertSame(ConnectionState::Open, $this->client->state(), 'connected while the listener is held');
        self::assertSame($this->dialsAtClosed + 1, count($this->transport->connectCalls));

        $this->releaseListener();
        if ($noticer !== null) {
            $this->assertFailsWith(self::ERRORS[$end], $noticer);
        }
        // The heartbeat's fiber goes on as the listener returns, and has run to its end by the next look.
        $this->waitUntil(fn(): bool => $this->listenerReturned);

        self::assertSame(ConnectionState::Open, $this->client->state(), 'still connected once the listener has returned');
        self::assertSame($this->dialsAtClosed + 1, count($this->transport->connectCalls));
        $this->client->publish('after', 'x')->await();
        self::assertSame(['PUB after 1'], $this->transport->controlLinesStartingWith('PUB after ', $this->transport->epoch()));
        self::assertSame(
            $end === self::OFF
                ? [ConnectionEvent::Connected, ConnectionEvent::Closed, ConnectionEvent::Connected]
                : [ConnectionEvent::Connected, ConnectionEvent::Disconnected, ConnectionEvent::Closed, ConnectionEvent::Connected],
            $this->recorder->events,
        );
    }

    #[DataProvider('ends')]
    public function testWhoWaitedForTheReconnectFailsWithItsErrorWhileTheListenerIsHeld(string $end): void
    {
        $this->connected($end, 'hold');

        // The reconnect is kept under way for the three to join it: its dial is held, or, with reconnect off and so
        // nothing to dial, the close of its socket takes a while.
        if ($end === self::OFF) {
            $this->transport->closeDelay = 0.05;
        } else {
            $this->resources()->onRelease($this->transport->releaseDial(...), 'the held dial');
            $this->transport->holdNextDial();
        }
        $this->transport->rejectAuthentication = $end === self::REFUSED;
        $noticer = $this->started($this->client->processIncoming());
        $this->transport->dropConnection();
        $this->waitUntil(fn(): bool => $this->client->state() !== ConnectionState::Open
            && ($end === self::OFF || count($this->transport->connectCalls) === 2));

        $waiters = [
            $this->started($this->client->connect()),
            $this->started($this->client->flush()),
            $this->started($this->client->request('svc.echo', 'x', 2_000)),
        ];
        delay(0.002);
        if ($end === self::EXHAUSTED) {
            $this->transport->refuseDials();
        }
        $this->transport->releaseDial();

        foreach ($waiters as $waiter) {
            $this->assertFailsWith(self::ERRORS[$end], $waiter);
        }
        self::assertNotNull($this->dialsAtClosed, 'the listener has been called');
        self::assertFalse($this->listenerReturned, 'and is still held');

        $this->releaseListener();
        $this->assertFailsWith(self::ERRORS[$end], $noticer);
    }

    /** @return iterable<string, array{string, string}> */
    public static function operationsThatRead(): iterable
    {
        foreach (array_keys(self::ERRORS) as $end) {
            yield $end . ', a request()' => [$end, 'request'];
            yield $end . ', a next()' => [$end, 'next'];
        }
    }

    #[DataProvider('operationsThatRead')]
    public function testTheOperationWhoseReadMetTheLossFailsWhileTheListenerIsHeld(string $end, string $operation): void
    {
        $watched = new WatchedTransport($this->transport);
        $this->connected($end, 'hold', $watched);
        $queue = $operation === 'next' ? $this->client->subscribeQueue('jobs')->await() : null;

        $result = $this->started($queue !== null
            ? async(static fn() => $queue->setTimeout(30.0)->next())
            : $this->client->request('svc.echo', 'x', 30_000));
        $this->waitUntil(static fn(): bool => $watched->readsUnderWay === 1);
        $this->arm($end);
        $this->transport->dropConnection();

        $this->assertFailsWith(self::ERRORS[$end], $result);
        self::assertNotNull($this->dialsAtClosed, 'the listener has been called');
        self::assertFalse($this->listenerReturned, 'and is still held');
    }

    #[DataProvider('ends')]
    public function testAConnectTheListenerAwaitsConnects(string $end): void
    {
        $this->connected($end, 'await');

        $this->arm($end);
        $noticer = $this->started($this->client->processIncoming());
        $this->transport->dropConnection();
        $this->waitUntil(fn(): bool => $this->awaited !== null);

        self::assertSame('connected', $this->awaited);
        $this->releaseListener();
        $this->assertFailsWith(self::ERRORS[$end], $noticer);
        self::assertSame(ConnectionState::Open, $this->client->state());
    }

    /** The first reconnect's listener returns while a later reconnect is under way, and leaves that one alone. */
    public function testTheListenerThatReturnsLateLeavesTheNextReconnectAlone(): void
    {
        $this->connected(self::EXHAUSTED, 'queue');

        $this->arm(self::EXHAUSTED);
        $first = $this->started($this->client->processIncoming());
        $this->transport->dropConnection();
        $this->waitUntil(fn(): bool => $this->queued !== null);
        self::assertNotNull($this->queued);
        $this->queued->await(new TimeoutCancellation(2));

        // That connection is lost too, and its reconnect is held mid-dial.
        $this->resources()->onRelease($this->transport->releaseDial(...), 'the held dial');
        $this->transport->holdNextDial();
        $second = $this->started($this->client->processIncoming());
        $this->transport->dropConnection();
        $dials = (int) $this->dialsAtClosed + 2;
        $this->waitUntil(fn(): bool => count($this->transport->connectCalls) === $dials);

        $this->releaseListener();
        $this->assertFailsWith(self::ERRORS[self::EXHAUSTED], $first);
        $flush = $this->started($this->client->flush());
        $connect = $this->started($this->client->connect());
        delay(0.002);
        self::assertCount($dials, $this->transport->connectCalls, 'both wait for the reconnect under way');

        $this->transport->releaseDial();
        $flush->await(new TimeoutCancellation(2));
        $connect->await(new TimeoutCancellation(2));
        $second->await(new TimeoutCancellation(2));
        self::assertSame(ConnectionState::Open, $this->client->state());
        self::assertCount($dials, $this->transport->connectCalls);
    }

    /**
     * Connects a client whose connection listener holds the first Closed. $then is what it does before that: "queue" a
     * connect(), "await" one, or nothing ("hold").
     */
    private function connected(
        string $end,
        string $then,
        ?TransportInterface $transport = null,
        int|float $pingIntervalSeconds = 0,
        int $maxPingsOut = 2,
    ): void {
        $record = $this->recorder->connectionListener();
        $listener = function (ConnectionEvent $event, ?\Throwable $error = null) use ($record, $then): void {
            $record($event, $error);
            if ($event !== ConnectionEvent::Closed || $this->dialsAtClosed !== null) {
                return;
            }

            $this->dialsAtClosed = count($this->transport->connectCalls);
            $this->transport->acceptDials();
            $this->transport->rejectAuthentication = false;
            $this->transport->answerPings = true;
            if ($then === 'queue') {
                EventLoop::queue(function (): void {
                    $this->queued = $this->started($this->client->connect());
                });
            } elseif ($then === 'await') {
                try {
                    $this->client->connect()->await();
                    $this->awaited = 'connected';
                } catch (ConnectionException $e) {
                    $this->awaited = $e->getMessage();
                }
            }

            $this->release->getFuture()->await();
            $this->listenerReturned = true;
        };

        $this->client = new NatsClient(
            new NatsOptions(
                connectTimeoutMs: 500,
                reconnectEnabled: $end !== self::OFF,
                maxReconnectAttempts: 1,
                reconnectDelayMs: 5,
                reconnectJitterMs: 0,
                pingIntervalSeconds: $pingIntervalSeconds,
                maxPingsOut: $maxPingsOut,
                connectionListener: $listener,
            ),
            $transport ?? $this->transport,
        );
        $this->opened[] = $this->own($this->client);
        $this->client->connect()->await();
    }

    /** Sets the server up so that the reconnect of the next loss ends as $end says. */
    private function arm(string $end): void
    {
        if ($end === self::EXHAUSTED) {
            $this->transport->refuseDials();
        }
        $this->transport->rejectAuthentication = $end === self::REFUSED;
    }

    /**
     * Runs $then once, right after the server has accepted and answered the next PING.
     *
     * @param \Closure(): void $then
     */
    private function afterNextPing(\Closure $then): void
    {
        $this->transport->afterWrite = function (string $bytes) use ($then): void {
            if (str_starts_with($bytes, 'PING')) {
                $this->transport->afterWrite = null;
                $then();
            }
        };
    }

    private function releaseListener(): void
    {
        if (!$this->release->isComplete()) {
            $this->release->complete();
        }
    }

    /**
     * Hands a call to the test's scope: a test that fails before it awaits one leaves no unhandled future to the next
     * test, and the shutdown reports one that never settles.
     *
     * @template T
     *
     * @param Future<T> $call
     * @return Future<T>
     */
    private function started(Future $call): Future
    {
        return $this->resources()->ownOperation($call, label: 'a call');
    }

    /**
     * @param non-empty-string $message
     * @param Future<mixed> $call
     */
    private function assertFailsWith(string $message, Future $call): void
    {
        try {
            $call->await(new TimeoutCancellation(2));
            self::fail('expected ConnectionException: ' . $message);
        } catch (ConnectionException $e) {
            self::assertStringStartsWith($message, $e->getMessage());
        }
    }
}
