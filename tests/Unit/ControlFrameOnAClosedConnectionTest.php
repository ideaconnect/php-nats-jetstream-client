<?php

declare(strict_types=1);

namespace IDCT\NATS\Tests\Unit;

use Amp\CancelledException;
use Amp\Future;
use Amp\TimeoutCancellation;
use IDCT\NATS\Connection\Enum\ConnectionEvent;
use IDCT\NATS\Connection\Enum\ConnectionState;
use IDCT\NATS\Connection\NatsConnection;
use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;
use IDCT\NATS\Core\NatsMessage;
use IDCT\NATS\Exception\ConnectionException;
use IDCT\NATS\Exception\SubscriptionLimitException;
use IDCT\NATS\Exception\TimeoutException;
use IDCT\NATS\Tests\Support\LoopbackNatsServer;
use IDCT\NATS\Tests\Support\OwnsTestResources;
use IDCT\NATS\Tests\Support\PeerClosingTransport;
use IDCT\NATS\Tests\Support\ReconnectingTransport;
use IDCT\NATS\Transport\AmpSocketTransport;
use IDCT\NATS\Transport\TransportInterface;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

use function Amp\delay;

/**
 * A SUB, an UNSUB, a PING or a PONG due on a connection the server has closed, with nothing having read that yet, is not
 * written (#482). Written there it reached no server, and the peer answered it with a reset, which took what stood
 * unread in front of the close: the messages were lost without a word.
 *
 * Each row of {@see calls()} meets one of the places that write such a frame, with two messages or more unread. The
 * scripted tests use `tests/Support/PeerClosingTransport.php`, which records what was written into the closed session;
 * the others a real loopback socket (`tests/Support/LoopbackNatsServer.php`), where such a write does lose messages. A
 * timeout given to an await only ends a broken test ({@see self::WATCHDOG}).
 */
final class ControlFrameOnAClosedConnectionTest extends TestCase
{
    use OwnsTestResources;

    /** Seconds after which a wait that should have ended fails the test. */
    private const WATCHDOG = 3;

    private const LOST = 'Connection lost before the server answered the PING';

    /** What a read that finds the close tells the error listener, whatever led to it. */
    private const CLOSE_FOUND = 'Socket closed by peer (EOF)';

    private ?LoopbackNatsServer $server = null;

    /** @var list<string> The payloads the handler of "in" got. */
    private array $got = [];

    /** @var list<string> What the error listener heard. */
    private array $errors = [];

    /** @var list<string> The connection events. */
    private array $events = [];

    /** What the flush() or rtt() of a row fails with. */
    private string $flushFailure = self::LOST;

    /** The sid of "other", the subscription the rows that release one release. */
    private int $other = 0;

    protected function tearDown(): void
    {
        $this->server?->close();
        $this->releaseOwnedResources();
    }

    /** @return iterable<string, array{string}> */
    public static function calls(): iterable
    {
        $calls = [
            'subscribe()',
            'subscribeGuarded()',
            'subscribeGuarded() with a budget',
            'a first request()',
            'unsubscribe()',
            'unsubscribe() with a maximum',
            'releaseSubscriptionWithin()',
            'flush()',
            'rtt()',
            'the heartbeat',
            'processIncoming(), a PING in front',
            'flush(), a PING in front',
        ];
        foreach ($calls as $call) {
            yield $call => [$call];
        }
    }

    /** Nothing goes into the closed session, both messages are handed over, and the client reconnects once. */
    #[DataProvider('calls')]
    public function testNothingIsWrittenIntoAClosedSocketAndWhatStoodThereIsHandedOver(string $call): void
    {
        [$transport, $client] = $this->connectedToScriptedServer();
        $inner = $transport->inner;
        $inner->responder = static fn(string $subject, ?string $replyTo, string $payload): array => $replyTo !== null
            ? $inner->replyFrame($replyTo, 'ok')
            : [];
        $transport->closeUnread(...self::unread($call, $this->msg('m1') . $this->msg('m2')));

        $this->make($call, $client);
        $this->readUntil($client, fn(): bool => count($this->got) >= 2 && in_array('Reconnected', $this->events, true));

        self::assertSame([], $transport->lost, 'nothing went into the closed socket');
        self::assertSame(['m1', 'm2'], $this->got);
        self::assertSame([], $this->errorsBesideTheClose());
        self::assertSame(['Connected', 'Disconnected', 'Reconnected'], $this->events);
        self::assertCount(2, $inner->connectCalls);
    }

    /**
     * With reconnect off nothing fails for the frame that is not written: the messages are handed over, and none is
     * reported as discarded. The heartbeat's tick does that with its own read, with nothing else reading.
     *
     * A first request() is not a row: its publish has to be sent, and fails.
     */
    #[DataProvider('callsWithReconnectOff')]
    public function testWithReconnectOffWhatStoodInFrontOfTheCloseIsHandedOver(string $call): void
    {
        [$transport, $client] = $this->connectedToScriptedServer(reconnect: false);
        $this->flushFailure = 'Reconnect is disabled';
        $transport->closeUnread(...self::unread($call, $this->msg('m1') . $this->msg('m2')));

        $this->make($call, $client);
        if ($call !== 'the heartbeat') {
            $this->readUntil($client, static fn(): bool => $client->state() === ConnectionState::Closed);
        }

        self::assertSame(['m1', 'm2'], $this->got);
        self::assertSame([], $this->errorsBesideTheClose(), 'nothing reported as discarded');
        self::assertSame([], $transport->lost);
        self::assertCount(1, $transport->inner->connectCalls, 'no reconnect');
    }

    /** @return iterable<string, array{string}> */
    public static function callsWithReconnectOff(): iterable
    {
        foreach (self::calls() as $name => $row) {
            if ($name !== 'a first request()') {
                yield $name => $row;
            }
        }
    }

    /**
     * A guarded inbox the client took for rejected owes an UNSUB, which the operation's unsubscribe() writes. Not into a
     * closed socket either.
     */
    public function testTheUnsubscribeARejectedInboxOwesIsNotWrittenIntoAClosedSocket(): void
    {
        [$transport, $client] = $this->connectedToScriptedServer();
        $sid = $this->rejectedInbox($transport, $client);
        $transport->closeUnread($this->msg('m1') . $this->msg('m2'));

        $client->unsubscribe($sid)->await(new TimeoutCancellation(self::WATCHDOG));
        $this->readUntil($client, fn(): bool => count($this->got) >= 2 && in_array('Reconnected', $this->events, true));

        self::assertSame([], $transport->lost, 'nothing went into the closed socket');
        self::assertSame(['m1', 'm2'], $this->got);
        self::assertCount(2, $transport->inner->connectCalls);
    }

    /** On an open socket that UNSUB is written, as before. Guard. */
    public function testTheUnsubscribeARejectedInboxOwesIsWrittenOnAnOpenSocket(): void
    {
        [$transport, $client] = $this->connectedToScriptedServer();
        $sid = $this->rejectedInbox($transport, $client);

        $client->unsubscribe($sid)->await(new TimeoutCancellation(self::WATCHDOG));

        self::assertSame(['UNSUB ' . $sid], $transport->inner->controlLinesStartingWith('UNSUB ', 0));
    }

    /** Subscribes a guarded inbox and has the server reject it: the sid, whose UNSUB is owed. */
    private function rejectedInbox(PeerClosingTransport $transport, NatsClient $client): int
    {
        // A PONG would confirm the inbox ahead of the -ERR, and no UNSUB would be owed.
        $transport->inner->answerPings = false;
        /** @var list<string> $rejections */
        $rejections = [];
        $sid = $client->subscribeGuarded('guarded', static function (): void {}, static function (string $error) use (&$rejections): void {
            $rejections[] = $error;
        })->await();
        $transport->inner->pushFrame("-ERR 'maximum subscriptions exceeded'\r\n");
        try {
            $client->processIncoming(new TimeoutCancellation(self::WATCHDOG))->await();
            self::fail('the read did not fail with the -ERR');
        } catch (SubscriptionLimitException) {
            // The inbox is dropped, and its UNSUB owed.
        }
        self::assertCount(1, $rejections);

        return $sid;
    }

    /**
     * subscribe() calls made at once on a closed connection return at once, whether or not the client waits for a
     * reconnect and whether or not the server comes back: none of them starts one. Their SUBs go out on the next
     * connection. Over TCP the second write into a closed socket fails, which used to start the reconnect.
     */
    #[DataProvider('subscribesOnAClosedConnection')]
    public function testSubscribeReturnsAtOnceAndGoesOutOnTheNextConnection(bool $wait, bool $serverReturns): void
    {
        [$server, $client] = $this->connectedToLoopbackServer(wait: $wait);
        if ($serverReturns) {
            $server->closeClient();
        } else {
            $server->close();
        }
        delay(0.05);

        $subscribes = [];
        for ($number = 1; $number <= 3; $number++) {
            $subscribes[] = $client->subscribe('new.' . $number, static function (): void {});
        }
        // Far below the request timeout of 10 s, which a subscribe that waits for the server would take.
        Future\await($subscribes, new TimeoutCancellation(1));

        self::assertSame(ConnectionState::Open, $client->state());
        self::assertSame(1, $server->connections());

        if (!$serverReturns) {
            return;
        }

        $client->publish('orders', 'x')->await(new TimeoutCancellation(self::WATCHDOG));
        $this->waitUntil(static fn(): bool => $server->sidFor('new.3') !== null && $server->published() !== []);

        self::assertNotNull($server->sidFor('new.1'));
        self::assertNotNull($server->sidFor('new.2'));
        self::assertSame(2, $server->connections());
    }

    /** @return iterable<string, array{bool, bool}> */
    public static function subscribesOnAClosedConnection(): iterable
    {
        yield 'waiting for a reconnect' => [true, true];
        yield 'not waiting for a reconnect' => [false, true];
        yield 'waiting for a reconnect, the server gone' => [true, false];
        yield 'not waiting for a reconnect, the server gone' => [false, false];
    }

    /**
     * On a real socket, with more unread than one read takes, a single write lost most of it. All 400 messages are
     * handed over.
     */
    #[DataProvider('calls')]
    public function testOverTcpEveryMessageIsHandedOver(string $call): void
    {
        [$server, $client] = $this->connectedToLoopbackServer();
        $payloads = array_map(static fn(int $number): string => str_pad($number . ' ', 1_000, '.'), range(1, 400));
        $server->send(implode('', self::unread($call, implode('', array_map($this->msg(...), $payloads)))));
        $server->closeClient();
        delay(0.05);

        $this->make($call, $client);
        $this->readUntil($client, fn(): bool => count($this->got) >= 400 && in_array('Reconnected', $this->events, true));

        self::assertSame($payloads, $this->got);
        self::assertSame([], $this->errorsBesideTheClose());
        self::assertSame(2, $server->connections());
    }

    /**
     * What the server left unread: for the rows with a PING in front, the PING as a chunk of its own ahead of $messages.
     *
     * @return list<string>
     */
    private static function unread(string $call, string $messages): array
    {
        return str_ends_with($call, 'a PING in front') ? ["PING\r\n", $messages] : [$messages];
    }

    /** Makes the one call of a row of {@see calls()}. */
    private function make(string $call, NatsClient $client): void
    {
        $watchdog = new TimeoutCancellation(self::WATCHDOG);
        $ignore = static function (): void {};

        match ($call) {
            'subscribe()' => $client->subscribe('new', $ignore)->await($watchdog),
            'subscribeGuarded()' => $client->subscribeGuarded('new', $ignore, $ignore)->await($watchdog),
            'subscribeGuarded() with a budget' => $client->subscribeGuarded('new', $ignore, $ignore, $watchdog)->await($watchdog),
            'a first request()' => $this->request($client),
            'unsubscribe()' => $client->unsubscribe($this->other)->await($watchdog),
            'unsubscribe() with a maximum' => $client->unsubscribe($this->other, 5)->await($watchdog),
            'releaseSubscriptionWithin()' => $client->releaseSubscriptionWithin($this->other, $watchdog)->await($watchdog),
            'flush()', 'flush(), a PING in front' => $this->assertLost($client->flush()),
            'rtt()' => $this->assertLost($client->rtt()),
            'the heartbeat' => $this->tick($client),
            'processIncoming(), a PING in front' => $client->processIncoming($watchdog)->await(),
            default => self::fail('unknown call ' . $call),
        };
    }

    /** A scripted server answers; the loopback server does not, and the request times out once it has been sent. */
    private function request(NatsClient $client): void
    {
        try {
            $client->request('svc', 'q', 500)->await(new TimeoutCancellation(self::WATCHDOG));
        } catch (TimeoutException) {
            // Nothing replies on the loopback server.
        }
    }

    /**
     * What a flush() was to confirm went to the connection the server closed: it fails all the same.
     *
     * @param Future<mixed> $flush
     */
    private function assertLost(Future $flush): void
    {
        try {
            $flush->await(new TimeoutCancellation(self::WATCHDOG));
            self::fail('the flush succeeded on a closed connection');
        } catch (ConnectionException $lost) {
            self::assertSame($this->flushFailure, $lost->getMessage());
        }
    }

    /** @return list<string> What the error listener heard, the close a read found left out. */
    private function errorsBesideTheClose(): array
    {
        return array_values(array_diff($this->errors, [self::CLOSE_FOUND]));
    }

    /** One tick of the heartbeat, which has no timer here. */
    private function tick(NatsClient $client): void
    {
        $connection = (new \ReflectionProperty(NatsClient::class, 'connection'))->getValue($client);
        self::assertInstanceOf(NatsConnection::class, $connection);
        (new \ReflectionMethod($connection, 'pingTimerTick'))->invoke($connection);
    }

    /**
     * Reads, as an application's own loop does, until $done.
     *
     * @param \Closure(): bool $done
     */
    private function readUntil(NatsClient $client, \Closure $done): void
    {
        $this->waitUntil(static function () use ($client, $done): bool {
            if ($done()) {
                return true;
            }

            try {
                $client->processIncoming(new TimeoutCancellation(0.02))->await();
            } catch (CancelledException|ConnectionException) {
                // Nothing to read yet, or the connection is gone: $done says whether that is all.
            }

            return $done();
        });
    }

    /** @return array{PeerClosingTransport, NatsClient} A client subscribed to "in" and "other", nothing unread. */
    private function connectedToScriptedServer(bool $reconnect = true): array
    {
        $transport = new PeerClosingTransport(new ReconnectingTransport());
        $client = $this->client($transport, reconnect: $reconnect);
        $this->subscribe($client);

        return [$transport, $client];
    }

    /** @return array{LoopbackNatsServer, NatsClient} As {@see connectedToScriptedServer()}, over a real socket. */
    private function connectedToLoopbackServer(bool $wait = true): array
    {
        $server = $this->server = LoopbackNatsServer::start();
        $client = $this->client(new AmpSocketTransport(new NatsOptions()), $server->url(), wait: $wait);
        $this->subscribe($client);

        return [$server, $client];
    }

    private function client(
        TransportInterface $transport,
        string $url = 'nats://127.0.0.1:4222',
        bool $reconnect = true,
        bool $wait = true,
    ): NatsClient {
        $client = $this->own(new NatsClient(new NatsOptions(
            servers: [$url],
            requestTimeoutMs: 10_000,
            reconnectEnabled: $reconnect,
            maxReconnectAttempts: 100,
            reconnectDelayMs: 1,
            reconnectMaxDelayMs: 2,
            reconnectJitterMs: 0,
            pingIntervalSeconds: 0,
            waitForReconnect: $wait,
            errorListener: function (\Throwable $error): void {
                $this->errors[] = $error->getMessage();
            },
            connectionListener: function (ConnectionEvent $event): void {
                $this->events[] = $event->name;
            },
        ), $transport));
        $client->connect()->await();

        return $client;
    }

    private function subscribe(NatsClient $client): void
    {
        $sid = $client->subscribe('in', function (NatsMessage $message): void {
            $this->got[] = $message->payload;
        })->await();
        self::assertSame(1, $sid);
        $this->other = $client->subscribe('other', static function (): void {})->await();
        $client->flush()->await(new TimeoutCancellation(self::WATCHDOG));
    }

    private function msg(string $payload): string
    {
        return ReconnectingTransport::msgFrame('in', 1, $payload);
    }

    private function waitUntil(\Closure $condition): void
    {
        $deadline = hrtime(true) + self::WATCHDOG * 1_000_000_000;
        while (!$condition()) {
            if (hrtime(true) > $deadline) {
                self::fail('condition not reached within ' . self::WATCHDOG . ' s');
            }

            delay(0.001);
        }
    }
}
