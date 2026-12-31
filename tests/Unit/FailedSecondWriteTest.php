<?php

declare(strict_types=1);

namespace IDCT\NATS\Tests\Unit;

use Amp\ByteStream\StreamException;
use Amp\Future;
use Amp\TimeoutCancellation;
use IDCT\NATS\Connection\Enum\ConnectionEvent;
use IDCT\NATS\Connection\Enum\ConnectionState;
use IDCT\NATS\Connection\NatsConnection;
use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;
use IDCT\NATS\Core\NatsMessage;
use IDCT\NATS\Exception\ConnectionException;
use IDCT\NATS\Tests\Support\HeldFailingWriteTransport;
use IDCT\NATS\Tests\Support\PeerClosingTransport;
use IDCT\NATS\Tests\Support\ReconnectingTransport;
use IDCT\NATS\Tests\Support\ReconnectScenarios;
use IDCT\NATS\Transport\TransportClosedException;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Revolt\EventLoop;

use function Amp\async;
use function Amp\delay;

/** A write that fails on the old connection and fails again on the one after it (#471). */
final class FailedSecondWriteTest extends TestCase
{
    use ReconnectScenarios;

    private const MESSAGE = 'Connection lost again: the write failed on the new connection too';

    private const LOOKUP = '$JS.API.STREAM.MSG.GET.OBJ_assets';

    private const PURGE = '$JS.API.STREAM.PURGE.OBJ_assets';

    private const PULL = '$JS.API.CONSUMER.MSG.NEXT.ORDERS.worker';

    /** How long a call may take to end: only a broken one reaches it. */
    private const WATCHDOG = 1.0;

    protected function tearDown(): void
    {
        $this->closeOpenedConnections();
    }

    /** @return iterable<string, array{class-string<\Throwable>}> What a built-in transport's write throws. */
    public static function errors(): iterable
    {
        yield 'StreamException' => [StreamException::class];
        yield 'TransportClosedException' => [TransportClosedException::class];
    }

    /** @return iterable<string, array{string, class-string<\Throwable>, bool}> */
    public static function calls(): iterable
    {
        foreach (['request', 'requestMany', 'JetStream publish', 'fetchBatch', 'directGetBatch', 'finite pull run', 'infinite pull run'] as $call) {
            foreach (self::errors() as $error => [$class]) {
                yield $call . ', ' . $error => [$call, $class, false];
                yield $call . ', ' . $error . ', the next dial held' => [$call, $class, true];
            }
        }
    }

    /**
     * The call fails with a ConnectionException that carries the second write's error, without waiting for the
     * reconnect that failure starts, and the client reconnects with no further call. The frame is not tried a third
     * time.
     *
     * @param class-string<\Throwable> $errorClass
     */
    #[DataProvider('calls')]
    public function testASecondFailedWriteFailsTheCallAndStartsTheNextReconnect(string $call, string $errorClass, bool $holdTheDial): void
    {
        $transport = new ReconnectingTransport();
        [$needle, $issue] = self::call($call);
        $second = new $errorClass('the second write failed');
        $client = $this->client($transport, self::onTheFirstReconnect(static function () use ($transport, $needle, $second, $holdTheDial): void {
            if ($holdTheDial) {
                $transport->holdNextDial();
            }
            $transport->failNextWriteContaining($needle, $second);
        }));
        $this->resources()->onRelease($transport->releaseDial(...), 'the held reconnect dial');
        $transport->failNextWriteContaining($needle);

        $failure = self::failureOf($issue($client));

        self::assertNotNull($failure, 'the call must fail');
        self::assertSame(ConnectionException::class, $failure::class, $failure->getMessage());
        self::assertSame(self::MESSAGE, $failure->getMessage());
        self::assertSame(0, $failure->getCode());
        self::assertSame($second, $failure->getPrevious());
        self::assertNotSame(ConnectionState::Open, $client->state(), 'the connection is not left Open on the dead socket');

        if ($holdTheDial) {
            $this->waitUntil(static fn(): bool => count($transport->connectCalls) === 3);
            $transport->releaseDial();
        }
        $this->waitUntilOpen($client);
        delay(0.02);
        self::assertCount(3, $transport->connectCalls, 'one reconnect for each failed write, and no more');
        self::assertSame([], $transport->controlLinesStartingWith($needle . ' '), 'the frame was not tried a third time');
    }

    /** @param class-string<\Throwable> $errorClass */
    #[DataProvider('errors')]
    public function testFiveRequestsWhoseWritesFailAgainShareOneReconnect(string $errorClass): void
    {
        $transport = new ReconnectingTransport();
        $second = new $errorClass('the second write failed');
        $client = $this->client($transport, self::onTheFirstReconnect(static function () use ($transport, $second): void {
            $transport->failNextWriteContaining('PUB svc', $second);
        }));
        $transport->failNextWriteContaining('PUB svc');

        $requests = [];
        for ($i = 0; $i < 5; $i++) {
            $requests[] = $client->request('svc', 'payload');
        }

        $previous = [];
        foreach (array_map(self::failureOf(...), $requests) as $failure) {
            self::assertInstanceOf(ConnectionException::class, $failure);
            self::assertSame(self::MESSAGE, $failure->getMessage());
            $previous[] = $failure->getPrevious();
        }
        self::assertContains($second, $previous);

        $this->waitUntilOpen($client);
        delay(0.02);
        self::assertCount(3, $transport->connectCalls, 'the five failures share one reconnect');
        self::assertSame([], $transport->controlLinesStartingWith('PUB svc '));
    }

    /**
     * The second write is still under way when its connection is replaced once more: its failure says nothing about
     * the connection that is current by then, which stays.
     *
     * @param class-string<\Throwable> $errorClass
     */
    #[DataProvider('errors')]
    public function testAWriteThatFailsAfterItsConnectionWasReplacedLeavesTheNewOneAlone(string $errorClass): void
    {
        $transport = new ReconnectingTransport();
        $held = new HeldFailingWriteTransport($transport);
        $connection = $this->connection($held, self::onTheFirstReconnect(static function () use ($held): void {
            $held->holdNextWriteContaining('PUB svc');
        }));
        $transport->failNextWriteContaining('PUB svc');
        $request = $connection->request('svc', 'payload');
        $request->ignore();
        $this->waitUntil(static fn(): bool => $held->writeHeld());
        $this->replaceTheConnection($connection, $transport);
        $second = new $errorClass('the second write failed');

        $held->failHeldWrite($second);
        $failure = self::failureOf($request);

        self::assertInstanceOf(ConnectionException::class, $failure);
        self::assertSame($second, $failure->getPrevious());
        delay(0.05);
        self::assertSame(ConnectionState::Open, $connection->state());
        self::assertSame(2, $transport->epoch(), 'the newer connection is left alone');
        self::assertCount(3, $transport->connectCalls);
    }

    /**
     * A plain publish whose connection was replaced while its first write failed writes once on the new one. When that
     * write fails too, the publish does not: its frame goes to the reconnect buffer as after any failed write.
     *
     * @param class-string<\Throwable> $errorClass
     */
    #[DataProvider('errors')]
    public function testAPublishWhoseWriteOnANewerConnectionFailsGoesIntoTheReconnectBuffer(string $errorClass): void
    {
        $transport = new ReconnectingTransport();
        $held = new HeldFailingWriteTransport($transport);
        $connection = $this->connection($held);
        $held->holdNextWriteContaining('PUB orders');
        $publish = $connection->publish('orders', 'x');
        $publish->ignore();
        $this->waitUntil(static fn(): bool => $held->writeHeld());
        $this->replaceTheConnection($connection, $transport);
        $transport->failNextWriteContaining('PUB orders', new $errorClass('the second write failed'));

        $held->failHeldWrite(new $errorClass('the first write failed'));

        self::assertNull(self::failureOf($publish));
        $this->waitUntil(static fn(): bool => $transport->epoch() === 2 && $connection->state() === ConnectionState::Open);
        delay(0.02);
        self::assertSame(['PUB orders 1'], $transport->controlLinesStartingWith('PUB orders'), 'the frame goes out once');
        self::assertSame(['PUB orders 1'], $transport->controlLinesStartingWith('PUB orders', 2), 'on the third connection');
        self::assertSame(1, $connection->statistics()->outMsgs);
        self::assertCount(3, $transport->connectCalls);
    }

    /**
     * With the reconnect buffer off, that second failed write fails the publish. Its error is the one the publish
     * carries as its previous, not the first write's: it is the connection the frame could not be sent on.
     *
     * @param class-string<\Throwable> $errorClass
     */
    #[DataProvider('errors')]
    public function testAPublishTheReconnectBufferRefusesCarriesTheSecondWritesError(string $errorClass): void
    {
        $transport = new ReconnectingTransport();
        $held = new HeldFailingWriteTransport($transport);
        $connection = $this->own(new NatsConnection(
            new NatsOptions(reconnectDelayMs: 5, reconnectMaxDelayMs: 20, reconnectJitterMs: 0, reconnectBufferSize: 0, pingIntervalSeconds: 0),
            $held,
        ));
        $connection->connect()->await();
        $held->holdNextWriteContaining('PUB orders');
        $publish = $connection->publish('orders', 'x');
        $publish->ignore();
        $this->waitUntil(static fn(): bool => $held->writeHeld());
        $this->replaceTheConnection($connection, $transport);
        $second = new $errorClass('the second write failed');
        $transport->failNextWriteContaining('PUB orders', $second);

        $held->failHeldWrite(new $errorClass('the first write failed'));
        $failure = self::failureOf($publish);

        self::assertInstanceOf(ConnectionException::class, $failure);
        self::assertSame('Connection is not open', $failure->getMessage());
        self::assertSame($second, $failure->getPrevious());
        $this->waitUntil(static fn(): bool => $transport->epoch() === 2 && $connection->state() === ConnectionState::Open);
        self::assertSame([], $transport->controlLinesStartingWith('PUB orders'));
    }

    /**
     * With reconnect off, the application's own connect() is what replaces the connection. A publish whose write then
     * fails on it too fails, and the connection closes as after any failed write, with that write's error in its Closed
     * event.
     *
     * @param class-string<\Throwable> $errorClass
     */
    #[DataProvider('errors')]
    public function testWithReconnectOffASecondFailedWriteFailsThePublishAndClosesTheConnection(string $errorClass): void
    {
        $transport = new ReconnectingTransport();
        $held = new HeldFailingWriteTransport($transport);
        /** @var list<\Throwable|null> $closed What each Closed event carried. */
        $closed = [];
        $listener = static function (ConnectionEvent $event, ?\Throwable $error) use (&$closed): void {
            if ($event === ConnectionEvent::Closed) {
                $closed[] = $error;
            }
        };
        $connection = $this->own(new NatsConnection(new NatsOptions(reconnectEnabled: false, pingIntervalSeconds: 0, connectionListener: $listener), $held));
        $connection->connect()->await();
        $held->holdNextWriteContaining('PUB orders');
        $publish = $connection->publish('orders', 'x');
        $publish->ignore();
        $this->waitUntil(static fn(): bool => $held->writeHeld());
        $connection->disconnect()->await();
        $connection->connect()->await();
        $second = new $errorClass('the second write failed');
        $transport->failNextWriteContaining('PUB orders', $second);

        $held->failHeldWrite(new $errorClass('the first write failed'));
        $failure = self::failureOf($publish);

        self::assertInstanceOf(ConnectionException::class, $failure);
        self::assertSame(self::MESSAGE, $failure->getMessage());
        self::assertSame($second, $failure->getPrevious());
        // Not for the state: it is Closed before the event comes. The first event is the application's disconnect().
        $this->waitUntil(static function () use (&$closed): bool {
            return count($closed) === 2;
        });
        self::assertSame([null, $second], $closed);
        self::assertSame(ConnectionState::Closed, $connection->state());
        self::assertCount(2, $transport->connectCalls, 'no reconnect of the client\'s own');
        self::assertSame([], $transport->controlLinesStartingWith('PUB orders'));
    }

    /** @return iterable<string, array{string, string, class-string<\Throwable>}> */
    public static function bestEffortRequests(): iterable
    {
        // The lookup runs beside the upload of the chunks: the object is empty there, so that only the lookup's
        // write is under way when it fails.
        $rows = ['the lookup of the old revision' => [self::LOOKUP, ''], 'the purge of the old chunks' => [self::PURGE, 'new']];
        foreach ($rows as $name => [$subject, $data]) {
            foreach (self::errors() as $error => [$class]) {
                yield $name . ', ' . $error => [$subject, $data, $class];
            }
        }
    }

    /**
     * The lookup of the previous revision and the purge of its chunks are best-effort (#325): the second failed write
     * of either does not fail a put().
     *
     * @param class-string<\Throwable> $errorClass
     */
    #[DataProvider('bestEffortRequests')]
    public function testAPutWhoseBestEffortRequestFailsTwiceReturnsTheObject(string $subject, string $data, string $errorClass): void
    {
        $transport = new ReconnectingTransport();
        $transport->responder = self::objectStore($transport);
        $client = $this->client($transport, self::onTheFirstReconnect(static function () use ($transport, $subject, $errorClass): void {
            $transport->failNextWriteContaining('PUB ' . $subject, new $errorClass('the second write failed'));
        }));
        $transport->failNextWriteContaining('PUB ' . $subject, new $errorClass('the first write failed'));

        $stored = $client->jetStream()->objectStore('assets')->put('logo.txt', $data)->await(new TimeoutCancellation(self::WATCHDOG));

        self::assertSame('logo.txt', $stored->name);
        self::assertSame(strlen($data), $stored->size);
        $this->waitUntil(static fn(): bool => $transport->epoch() === 2 && $client->state() === ConnectionState::Open);
        self::assertSame([], $transport->controlLinesStartingWith('PUB ' . $subject), 'both of its writes failed');
    }

    /** @return iterable<string, array{string, string, class-string<\Throwable>}> */
    public static function closes(): iterable
    {
        foreach (['disconnect', 'drain'] as $close) {
            foreach (['request', 'pull'] as $write) {
                foreach (self::errors() as $error => [$class]) {
                    yield $close . '(), a ' . $write . ', ' . $error => [$close, $write, $class];
                }
            }
        }
    }

    /**
     * A disconnect() or drain() made as the second write fails: close-intent wins over the reconnect the failure
     * would start. "pull" is the guarded publish a pull consumer's pull goes out with.
     *
     * @param class-string<\Throwable> $errorClass
     */
    #[DataProvider('closes')]
    public function testACloseMadeAsTheSecondWriteFailsDialsNoMore(string $close, string $write, string $errorClass): void
    {
        $transport = new ReconnectingTransport();
        $held = new HeldFailingWriteTransport($transport);
        $needle = $write === 'request' ? 'PUB svc' : 'PUB ' . self::PULL;
        $connection = $this->connection($held, self::onTheFirstReconnect(static function () use ($held, $needle): void {
            $held->holdNextWriteContaining($needle);
        }));
        $transport->failNextWriteContaining($needle);
        $pending = $write === 'request'
            ? $connection->request('svc', 'payload')
            : $connection->publishGuarded(self::PULL, '{}', '_INBOX.pull', static function (): void {});
        $pending->ignore();
        $this->waitUntil(static fn(): bool => $held->writeHeld());
        $closing = new class {
            /** @var Future<void>|null */
            public ?Future $done = null;
        };

        $held->failHeldWrite(new $errorClass('the second write failed'));
        // Runs right after the writer's catch and before what that catch queued, so close-intent is set by then.
        EventLoop::queue(static function () use ($connection, $close, $closing): void {
            $closing->done = $close === 'drain' ? $connection->drain() : $connection->disconnect();
        });
        $failure = self::failureOf($pending);

        self::assertNotNull($closing->done);
        $closing->done->await(new TimeoutCancellation(self::WATCHDOG));
        self::assertInstanceOf(ConnectionException::class, $failure);
        delay(0.05);
        self::assertSame(ConnectionState::Closed, $connection->state());
        self::assertCount(2, $transport->connectCalls, 'no third dial');
    }

    /**
     * As {@see testAPublishWhoseWriteOnANewerConnectionFailsGoesIntoTheReconnectBuffer()}, but the server has closed
     * the newer connection and nothing has read that yet: the socket would take the frame and lose it.
     *
     * @param class-string<\Throwable> $errorClass
     */
    #[DataProvider('errors')]
    public function testAPublishLooksForAClosedSocketBeforeItsWriteOnANewerConnection(string $errorClass): void
    {
        $transport = new ReconnectingTransport();
        $server = new PeerClosingTransport($transport);
        $held = new HeldFailingWriteTransport($server);
        $connection = $this->connection($held);
        $held->holdNextWriteContaining('PUB orders');
        $publish = $connection->publish('orders', 'x');
        $publish->ignore();
        $this->waitUntil(static fn(): bool => $held->writeHeld());
        $this->replaceTheConnection($connection, $transport);
        $server->closeUnread();

        $held->failHeldWrite(new $errorClass('the first write failed'));

        self::assertNull(self::failureOf($publish));
        $this->waitUntil(static fn(): bool => $transport->epoch() === 2 && $connection->state() === ConnectionState::Open);
        delay(0.02);
        self::assertSame([], $server->lost, 'nothing was written into the closed socket');
        self::assertSame(['PUB orders 1'], $transport->controlLinesStartingWith('PUB orders'));
        self::assertSame(['PUB orders 1'], $transport->controlLinesStartingWith('PUB orders', 2));
    }

    /**
     * The needle of the frame a call writes, and the call.
     *
     * @return array{string, \Closure(NatsClient): Future<mixed>}
     */
    private static function call(string $call): array
    {
        return match ($call) {
            'request' => ['PUB svc', static fn(NatsClient $client): Future => $client->request('svc', 'payload')],
            'requestMany' => ['PUB svc', static fn(NatsClient $client): Future => $client->requestMany('svc', 'payload', maxResponses: 1)],
            'JetStream publish' => ['PUB orders.created', static fn(NatsClient $client): Future => $client->jetStream()->publish('orders.created', 'x')],
            'fetchBatch' => ['PUB ' . self::PULL, static fn(NatsClient $client): Future => $client->jetStream()->fetchBatch('ORDERS', 'worker', 1)],
            'directGetBatch' => [
                'PUB $JS.API.DIRECT.GET.ORDERS',
                static fn(NatsClient $client): Future => $client->jetStream()->directGetBatch('ORDERS', ['batch' => 1, 'next_by_subj' => 'orders.>']),
            ],
            default => [
                'PUB ' . self::PULL,
                static function (NatsClient $client) use ($call): Future {
                    $iterator = $client->jetStream()->pullConsumer('ORDERS', 'worker')->setBatching(1);
                    if ($call === 'finite pull run') {
                        $iterator->setIterations(1);
                    }

                    return $iterator->handle(static function (NatsMessage $message): void {});
                },
            ],
        };
    }

    /**
     * A connection listener that runs $then on the first Reconnected only: what arms the second failure.
     *
     * @param \Closure(): void $then
     * @return \Closure(ConnectionEvent): void
     */
    private static function onTheFirstReconnect(\Closure $then): \Closure
    {
        $done = false;

        return static function (ConnectionEvent $event) use ($then, &$done): void {
            if ($event === ConnectionEvent::Reconnected && !$done) {
                $done = true;
                $then();
            }
        };
    }

    /**
     * An Object Store "assets" holding one revision of every name: the lookup finds it, and chunk and meta publishes
     * are acked.
     *
     * @return \Closure(string, ?string, string): list<string>
     */
    private static function objectStore(ReconnectingTransport $transport): \Closure
    {
        $sequence = 2;

        return static function (string $subject, ?string $replyTo) use ($transport, &$sequence): array {
            if ($replyTo === null) {
                return [];
            }

            if (str_starts_with($subject, '$JS.API.STREAM.MSG.GET.')) {
                $record = ['name' => 'logo.txt', 'bucket' => 'assets', 'nuid' => 'oldnuid', 'size' => 1, 'chunks' => 1, 'deleted' => false];

                return $transport->replyFrame($replyTo, (string) json_encode(['message' => [
                    'subject' => '$O.assets.M.' . base64_encode('logo.txt'),
                    'seq' => 2,
                    'data' => base64_encode((string) json_encode($record)),
                ]]));
            }

            return $transport->replyFrame($replyTo, sprintf('{"stream":"OBJ_assets","seq":%d}', ++$sequence));
        };
    }

    /** @param \Closure(ConnectionEvent): void $listener */
    private function client(ReconnectingTransport $transport, \Closure $listener): NatsClient
    {
        $client = $this->own(new NatsClient($this->options(true, 2_000, 1_000, 0, 2, $listener, 5, 20, null), $transport));
        $client->connect()->await();

        return $client;
    }

    /** @param (\Closure(ConnectionEvent): void)|null $listener */
    private function connection(HeldFailingWriteTransport $transport, ?\Closure $listener = null): NatsConnection
    {
        $connection = $this->own(new NatsConnection($this->options(true, 2_000, 1_000, 0, 2, $listener, 5, 20, null), $transport));
        $connection->connect()->await();

        return $connection;
    }

    /** Drops the live session and lets the client reconnect. */
    private function replaceTheConnection(NatsConnection $connection, ReconnectingTransport $transport): void
    {
        $next = $transport->epoch() + 1;
        $transport->dropConnection();
        // A read notices the loss. With nothing to replay the reconnect can be over before a poll sees it begin.
        async(static fn(): int => $connection->readIncomingForOperation()->await()->frames)->ignore();
        $this->waitUntil(static fn(): bool => $transport->epoch() === $next && $connection->state() === ConnectionState::Open);
    }

    /** @param Future<mixed> $future */
    private static function failureOf(Future $future): ?\Throwable
    {
        try {
            $future->await(new TimeoutCancellation(self::WATCHDOG));
        } catch (\Throwable $failure) {
            return $failure;
        }

        return null;
    }
}
