<?php

declare(strict_types=1);

namespace IDCT\NATS\Tests\Unit;

use Amp\TimeoutCancellation;
use IDCT\NATS\Connection\Enum\ConnectionEvent;
use IDCT\NATS\Connection\Enum\ConnectionState;
use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;
use IDCT\NATS\Core\NatsMessage;
use IDCT\NATS\Exception\ConnectionException;
use IDCT\NATS\Exception\TimeoutException;
use IDCT\NATS\Tests\Support\LoopbackNatsServer;
use IDCT\NATS\Tests\Support\OwnsTestResources;
use IDCT\NATS\Tests\Support\ReconnectingTransport;
use IDCT\NATS\Transport\AmpSocketTransport;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

use function Amp\async;
use function Amp\delay;

/**
 * A drain() whose budget runs out says what it lost (#500): each message it has read is handed over or counted in its
 * "drain deadline exceeded" report, and when the server's PONG was not read in time, a second report says so, since more
 * messages may have been on their way. Up to 2.52.31 the count was made at the deadline and left out what was read behind
 * it, and a flush without its PONG was not reported.
 *
 * Most tests leave 300 messages of 1 kB unread, which take many reads with the small `readChunkSizeBytes` used here, on a
 * real loopback socket (`tests/Support/LoopbackNatsServer.php`), over TCP and TLS. The handler computes for 1 ms per
 * message, so that the budget of 150 ms ends with about half of them handed over.
 */
final class DrainPastItsBudgetTest extends TestCase
{
    use OwnsTestResources;

    /** Seconds after which a wait that should have ended fails the test. */
    private const WATCHDOG = 3;

    private const MESSAGES = 300;

    /** The budget of each drain(), in milliseconds. */
    private const BUDGET_MS = 150;

    /** Seconds. */
    private const PAST_THE_BUDGET = 0.3;

    private const NO_PONG = 'Flush timed out waiting for server PONG';

    private const FOUND_CLOSED = 'Socket closed by peer (EOF), found before a write';

    private ?LoopbackNatsServer $server = null;

    /** @var list<int> The numbers of the messages the handler of "in" got. */
    private array $got = [];

    /** @var list<\Throwable> What the error listener heard. */
    private array $errors = [];

    /** @var list<string> The connection events. */
    private array $events = [];

    /** @var (\Closure(string): void)|null What the error listener does once it has recorded an error. */
    private ?\Closure $onError = null;

    protected function tearDown(): void
    {
        $this->server?->close();
        $this->releaseOwnedResources();
    }

    /** @return iterable<string, array{bool}> */
    public static function transports(): iterable
    {
        yield 'TCP' => [false];
        yield 'TLS' => [true];
    }

    /** The server has closed the connection, and the client does not reconnect first. A loop of reads runs beside the drain. */
    #[DataProvider('clientsThatDoNotReconnectFirst')]
    public function testBehindACloseEachMessageIsHandedOverOrCounted(bool $tls, bool $reconnect, int $attempts, bool $wait): void
    {
        [$server, $client] = $this->connected($tls, self::compute(...), reconnect: $reconnect, attempts: $attempts, wait: $wait);
        $this->readInALoop($client);
        $this->leaveABacklog($server, close: true);

        $this->drain($client);

        $this->assertEachMessageWasHandedOverOrCounted();
        // Behind a close everything is read, so nothing says that more may have been on its way.
        self::assertSame([self::FOUND_CLOSED, self::deadlineReport(self::MESSAGES - count($this->got))], $this->messages());
        self::assertSame(['Connected', 'Closed'], $this->events);
    }

    /** @return iterable<string, array{bool, bool, int, bool}> */
    public static function clientsThatDoNotReconnectFirst(): iterable
    {
        foreach (self::transports() as $transport => [$tls]) {
            yield $transport . ', waiting disabled' => [$tls, true, 1_000, false];
            yield $transport . ', reconnect off' => [$tls, false, 1_000, true];
            yield $transport . ', no attempt allowed' => [$tls, true, 0, true];
        }
    }

    /** It takes no close: the default client on a server that stays. */
    #[DataProvider('readers')]
    public function testOnAHealthyConnectionEachMessageIsHandedOverOrCounted(bool $tls, bool $loop): void
    {
        [$server, $client] = $this->connected($tls, self::compute(...));
        $loop && $this->readInALoop($client);
        $this->leaveABacklog($server);

        $this->drain($client);

        $this->assertEachMessageWasHandedOverOrCounted();
    }

    /** @return iterable<string, array{bool, bool}> */
    public static function readers(): iterable
    {
        foreach (self::transports() as $transport => [$tls]) {
            yield $transport . ', no read waits' => [$tls, false];
            yield $transport . ', beside a loop of reads' => [$tls, true];
        }
    }

    /** Another fiber computes past the budget before anything was read: at the deadline there was nothing to count. */
    #[DataProvider('transports')]
    public function testMessagesAreCountedAlsoWhenNoneWasQueuedAtTheDeadline(bool $tls): void
    {
        [$server, $client] = $this->connected($tls, static function (): void {});
        $this->readInALoop($client);
        $this->leaveABacklog($server);

        $drain = $client->drain();
        async(static fn() => usleep(200_000))->ignore();
        $drain->await(new TimeoutCancellation(self::WATCHDOG));

        self::assertSame([], $this->got);
        self::assertSame([self::deadlineReport(self::MESSAGES)], $this->countReports());
    }

    /** With a bound of 10, a message that comes behind the deadline is counted, and drops no other as an overflow. */
    #[DataProvider('transports')]
    public function testACountedMessageIsNoOverflow(bool $tls): void
    {
        [$server, $client] = $this->connected($tls, self::compute(...), wait: false, bound: 10);
        $this->readInALoop($client);
        $this->leaveABacklog($server, close: true);

        $this->drain($client);

        $overflows = array_filter($this->messages(), static fn(string $error): bool => str_starts_with($error, 'Slow consumer on sid 1: '));
        self::assertGreaterThan(0, $this->counted());
        self::assertSame(self::MESSAGES, count($this->got) + $this->counted() + count($overflows));
    }

    /** Replies that come behind the deadline are for requests that have ended, not messages a handler would have got. */
    public function testRepliesAreNotCounted(): void
    {
        [$server, $client] = $this->connected(false, self::compute(...), wait: false);
        $this->makeTheReplyInbox($client);
        $this->readInALoop($client);
        $this->leaveABacklog($server, behind: str_repeat(ReconnectingTransport::msgFrame('_INBOX.a.reply', 2, 'ok'), 3), close: true);

        $this->drain($client);

        self::assertSame(self::MESSAGES + 3, $client->statistics()->inMsgs, 'the replies were read');
        $this->assertEachMessageWasHandedOverOrCounted();
    }

    /** Guard: the count ends with the drain. The next connection of the same client hands its messages over. */
    public function testTheNextConnectionHandsItsMessagesOver(): void
    {
        [$server, $client] = $this->connected(false, self::compute(...));
        $this->leaveABacklog($server);
        $this->drain($client);
        self::assertGreaterThan(0, $this->counted());

        $client->connect()->await(new TimeoutCancellation(self::WATCHDOG));
        $next = [];
        $sid = $client->subscribe('in', static function (NatsMessage $message) use (&$next): void {
            $next[] = $message->payload;
        })->await();
        $client->flush()->await(new TimeoutCancellation(self::WATCHDOG));
        $server->send(ReconnectingTransport::msgFrame('in', $sid, 'next'));
        $client->processIncoming(new TimeoutCancellation(self::WATCHDOG))->await();

        self::assertSame(['next'], $next);
    }

    /**
     * Guard: what was counted at the deadline stays counted when its queue goes before the report is made. The deadline
     * ends the request the first handler waits for, and the handler then unsubscribes.
     */
    public function testWhatTheDeadlineCountedStaysCountedWhenTheHandlerUnsubscribes(): void
    {
        $unsubscribed = false;
        [$server, $client] = $this->connected(false, static function (NatsClient $client) use (&$unsubscribed): void {
            try {
                $client->request('nobody', 'x', 5_000)->await();
            } catch (ConnectionException) {
                // The deadline ended it.
            }

            $client->unsubscribe(1)->await();
            $unsubscribed = true;
        });
        $this->leaveABacklog($server);

        $this->drain($client);

        self::assertTrue($unsubscribed);
        self::assertSame([1], $this->got);
        self::assertSame([self::deadlineReport(self::MESSAGES - 1)], $this->countReports());
    }

    /** Nothing is queued, and the server does not answer the drain's PING: what it had sent may still be on its way. */
    public function testAFlushWithoutItsPongIsReported(): void
    {
        [$transport, $client] = $this->scripted(static function (): void {});
        $transport->answerPings = false;

        $this->drain($client);

        self::assertSame([self::NO_PONG], $this->messages());
        self::assertInstanceOf(TimeoutException::class, $this->errors[0]);
    }

    /** The count does not replace that report: it holds only what was read. */
    public function testACountAndAFlushWithoutItsPongAreBothReported(): void
    {
        [$transport, $client] = $this->scripted(static fn() => delay(self::PAST_THE_BUDGET));
        $transport->answerPings = false;
        $transport->pushFrame(ReconnectingTransport::msgFrame('in', 1, '1') . ReconnectingTransport::msgFrame('in', 1, '2') . ReconnectingTransport::msgFrame('in', 1, '3'));

        $this->drain($client);

        self::assertSame([1], $this->got);
        self::assertSame([self::deadlineReport(2), self::NO_PONG], $this->messages());
    }

    /**
     * The error listener awaits in the report of the count, and a loop of reads goes on meanwhile: it reads one more
     * message, which that count does not hold, and the PONG. The PONG came too late, so the drain still says so.
     */
    public function testAPongThatIsReadWhileTheCountIsReportedCameTooLate(): void
    {
        [$transport, $client] = $this->scripted(static fn() => delay(self::PAST_THE_BUDGET));
        $transport->answerPings = false;
        $this->onError = static function (string $error) use ($transport): void {
            if ($error === self::deadlineReport(1)) {
                $transport->pushFrame(ReconnectingTransport::msgFrame('in', 1, '3') . "PONG\r\n");
                delay(0.02);
            }
        };
        // The first loop is held up in the handler of message 1, the second one reads on.
        $this->readInALoop($client);
        $this->readInALoop($client);
        $transport->pushFrame(ReconnectingTransport::msgFrame('in', 1, '1') . ReconnectingTransport::msgFrame('in', 1, '2'));
        delay(0.01);

        $this->drain($client);

        self::assertSame([1], $this->got);
        self::assertSame(3, $client->statistics()->inMsgs, 'message 3 was read');
        self::assertSame([self::deadlineReport(1), self::NO_PONG], array_slice($this->messages(), 0, 2));
    }

    /** Guard: a disconnect() that interrupts the flush ends the drain. Its loss is the caller's choice, and no report. */
    public function testADisconnectThatInterruptsTheFlushIsNotReported(): void
    {
        [$transport, $client] = $this->scripted(static function (): void {});
        $transport->answerPings = false;

        $drain = $client->drain();
        delay(0.03);
        $client->disconnect()->await(new TimeoutCancellation(self::WATCHDOG));
        $drain->await(new TimeoutCancellation(self::WATCHDOG));

        self::assertNotContains(self::NO_PONG, $this->messages());
    }

    /** What the handlers do here: they compute, and give the event loop no turn. */
    private static function compute(): void
    {
        usleep(1_000);
    }

    private function assertEachMessageWasHandedOverOrCounted(): void
    {
        self::assertNotSame([], $this->got);
        self::assertSame(range(1, count($this->got)), $this->got);
        self::assertSame([self::deadlineReport(self::MESSAGES - count($this->got))], $this->countReports());
    }

    /** Drains $client, which takes about the budget and no more. */
    private function drain(NatsClient $client): void
    {
        $start = hrtime(true);
        $client->drain()->await(new TimeoutCancellation(self::WATCHDOG));

        self::assertLessThan(1.0, (hrtime(true) - $start) / 1e9);
        self::assertSame(ConnectionState::Closed, $client->state());
    }

    private static function deadlineReport(int $messages): string
    {
        return "drain deadline exceeded: {$messages} buffered message(s) were not delivered before close";
    }

    /** @return list<string> */
    private function messages(): array
    {
        return array_map(static fn(\Throwable $error): string => $error->getMessage(), $this->errors);
    }

    /** @return list<string> */
    private function countReports(): array
    {
        return array_values(array_filter($this->messages(), static fn(string $error): bool => str_starts_with($error, 'drain deadline exceeded: ')));
    }

    /** How many messages the drain reported as not delivered. */
    private function counted(): int
    {
        $counted = 0;
        foreach ($this->countReports() as $report) {
            $counted += (int) filter_var($report, FILTER_SANITIZE_NUMBER_INT);
        }

        return $counted;
    }

    /** Has the client subscribe its reply inbox, with the sid 2, by a request nobody answers. */
    private function makeTheReplyInbox(NatsClient $client): void
    {
        try {
            $client->request('nobody', 'x', 20)->await();
            self::fail('the request got a reply');
        } catch (TimeoutException) {
            // Nobody answers.
        }
    }

    /** Reads in a fiber of its own until the connection is closed, and returns once the first read waits on the socket. */
    private function readInALoop(NatsClient $client): void
    {
        async(static function () use ($client): void {
            while ($client->state() !== ConnectionState::Closed) {
                try {
                    $client->processIncoming(new TimeoutCancellation(self::WATCHDOG))->await();
                } catch (\Throwable) {
                    delay(0.001);
                }
            }
        })->ignore();
        delay(0.02);
    }

    /** The server sends the messages, then $behind, and closes the connection if told to. The event loop does not run meanwhile. */
    private function leaveABacklog(LoopbackNatsServer $server, string $behind = '', bool $close = false): void
    {
        foreach (range(1, self::MESSAGES) as $number) {
            // One by one: of one large write a part would wait for the event loop.
            $server->send(ReconnectingTransport::msgFrame('in', 1, str_pad($number . ' ', 1_000, '.')));
        }

        if ($behind !== '') {
            $server->send($behind);
        }

        if ($close) {
            $server->closeClient();
        }

        usleep(5_000);
    }

    /**
     * A client on a loopback server, subscribed to "in" with the sid 1, with nothing left unread.
     *
     * @param \Closure(NatsClient): void $handler Called for each message, once its number is recorded.
     * @return array{LoopbackNatsServer, NatsClient}
     */
    private function connected(
        bool $tls,
        \Closure $handler,
        bool $reconnect = true,
        int $attempts = 1_000,
        bool $wait = true,
        int $bound = 1_024,
    ): array {
        $server = $this->server = LoopbackNatsServer::start($tls);
        $options = new NatsOptions(
            servers: [$server->url()],
            requestTimeoutMs: self::BUDGET_MS,
            reconnectEnabled: $reconnect,
            maxReconnectAttempts: $attempts,
            reconnectDelayMs: 1,
            reconnectMaxDelayMs: 2,
            reconnectJitterMs: 0,
            pingIntervalSeconds: 0,
            tlsVerifyPeer: false,
            maxPendingMessagesPerSubscription: $bound,
            errorListener: $this->recordError(...),
            connectionListener: function (ConnectionEvent $event): void {
                $this->events[] = $event->name;
            },
            waitForReconnect: $wait,
            readChunkSizeBytes: 4_096,
        );
        $client = $this->own(new NatsClient($options, new AmpSocketTransport($options)));
        $this->subscribe($client, $handler);
        $client->flush()->await(new TimeoutCancellation(self::WATCHDOG));

        return [$server, $client];
    }

    /**
     * The same on a scripted server.
     *
     * @param \Closure(NatsClient): void $handler
     * @return array{ReconnectingTransport, NatsClient}
     */
    private function scripted(\Closure $handler): array
    {
        $transport = new ReconnectingTransport();
        $client = $this->own(new NatsClient(new NatsOptions(
            requestTimeoutMs: self::BUDGET_MS,
            pingIntervalSeconds: 0,
            errorListener: $this->recordError(...),
        ), $transport));
        $this->subscribe($client, $handler);

        return [$transport, $client];
    }

    private function recordError(\Throwable $error): void
    {
        $this->errors[] = $error;
        $this->onError?->__invoke($error->getMessage());
    }

    /** @param \Closure(NatsClient): void $handler */
    private function subscribe(NatsClient $client, \Closure $handler): void
    {
        $client->connect()->await();
        $sid = $client->subscribe('in', function (NatsMessage $message) use ($handler, $client): void {
            $this->got[] = (int) $message->payload;
            $handler($client);
        })->await();
        self::assertSame(1, $sid);
    }
}
