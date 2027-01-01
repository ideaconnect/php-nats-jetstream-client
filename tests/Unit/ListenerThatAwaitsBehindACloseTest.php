<?php

declare(strict_types=1);

namespace IDCT\NATS\Tests\Unit;

use Amp\CancelledException;
use Amp\DeferredFuture;
use Amp\Future;
use Amp\TimeoutCancellation;
use IDCT\NATS\Connection\Enum\ConnectionEvent;
use IDCT\NATS\Connection\Enum\ConnectionState;
use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;
use IDCT\NATS\Core\NatsMessage;
use IDCT\NATS\Exception\ConnectionException;
use IDCT\NATS\Tests\Support\LoopbackNatsServer;
use IDCT\NATS\Tests\Support\OwnsTestResources;
use IDCT\NATS\Tests\Support\ReconnectingTransport;
use IDCT\NATS\Tests\Support\SlowLogger;
use IDCT\NATS\Transport\AmpSocketTransport;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Psr\Log\LoggerInterface;
use Revolt\EventLoop;

use function Amp\async;
use function Amp\delay;

/**
 * The server has closed the connection with messages still unread, and a listener or the logger awaits something (#494):
 * an async log write, a `delay()`. What the server had sent is handed over, or counted once in a report, however long that
 * takes. Up to 2.52.29 the reconnect called the Disconnected listener first and read the old socket after it, so that a
 * drainSubscription() or a drain() that did not wait for the listener gave the messages up unread, without a word. And a
 * report of discarded messages was made before the messages were let go: while the errorListener awaited in it, they were
 * handed over as well, or counted again.
 *
 * Each test leaves 300 messages of 1 kB and the close unread, which take many reads with the small `readChunkSizeBytes`
 * used here, and blocks PHP meanwhile. On a real loopback socket (`tests/Support/LoopbackNatsServer.php`), over TCP and
 * TLS. {@see CloseBesideAReadLoopTest} has the same with listeners that return at once.
 */
final class ListenerThatAwaitsBehindACloseTest extends TestCase
{
    use OwnsTestResources;

    /** Seconds after which a wait that should have ended fails the test. */
    private const WATCHDOG = 3;

    private const MESSAGES = 300;

    /** The budget, in milliseconds, of a call that is to give up on a listener, which takes {@see self::PAST_THE_BUDGET}. */
    private const BUDGET_MS = 150;

    /** Seconds. */
    private const PAST_THE_BUDGET = 0.4;

    private const STALE = "-ERR 'Stale Connection'\r\n";

    private const STALE_REPORT = "The server the connection left sent an error frame: 'Stale Connection'";

    private ?LoopbackNatsServer $server = null;

    /** @var list<int> The numbers of the messages the handler of "in" got. */
    private array $got = [];

    /** @var list<string> What the error listener heard. */
    private array $errors = [];

    /** @var list<string> The connection events. */
    private array $events = [];

    /** @var list<string> What both listeners heard, in order. */
    private array $heard = [];

    /** @var (\Closure(ConnectionEvent): void)|null What the connection listener does once it has recorded an event. */
    private ?\Closure $onEvent = null;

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

    /** @return iterable<string, array{bool, bool}> */
    public static function readers(): iterable
    {
        foreach (self::transports() as $transport => [$tls]) {
            yield $transport . ', no read waits' => [$tls, false];
            yield $transport . ', beside a loop of reads' => [$tls, true];
        }
    }

    /** A client that does not wait for the reconnect gives it one turn of the event loop, which the listener took. */
    #[DataProvider('readers')]
    public function testDrainSubscriptionWithoutWaitingHandsOverEverything(bool $tls, bool $loop): void
    {
        $this->awaitAtDisconnected(0.02);
        [$server, $client] = $this->connected($tls, wait: false);
        $loop && $this->readInALoop($client);
        $this->leaveABacklogAndTheClose($server);

        $client->drainSubscription(1)->await(new TimeoutCancellation(self::WATCHDOG));

        $this->waitUntil(fn(): bool => in_array('Reconnected', $this->events, true));
        self::assertSame(range(1, self::MESSAGES), $this->got);
    }

    /** The same with a logger that awaits as it writes the line about the loss, and listeners that return at once. */
    #[DataProvider('readers')]
    public function testALoggerThatAwaitsCostsNothingEither(bool $tls, bool $loop): void
    {
        [$server, $client] = $this->connected($tls, wait: false, logger: new SlowLogger('NATS connection Disconnected', 0.02));
        $loop && $this->readInALoop($client);
        $this->leaveABacklogAndTheClose($server);

        $client->drainSubscription(1)->await(new TimeoutCancellation(self::WATCHDOG));

        $this->waitUntil(fn(): bool => in_array('Reconnected', $this->events, true));
        self::assertSame(range(1, self::MESSAGES), $this->got);
    }

    /** A client that waits, and a listener that outlasts the call's budget: everything is handed over when it returns. */
    #[DataProvider('readers')]
    public function testDrainSubscriptionPastItsBudgetHandsOverEverything(bool $tls, bool $loop): void
    {
        $this->awaitAtDisconnected(self::PAST_THE_BUDGET);
        [$server, $client] = $this->connected($tls, requestTimeoutMs: self::BUDGET_MS);
        $loop && $this->readInALoop($client);
        $this->leaveABacklogAndTheClose($server);

        $client->drainSubscription(1)->await(new TimeoutCancellation(self::WATCHDOG));

        self::assertSame(['Connected', 'Disconnected'], $this->events, 'the listener still awaits');
        self::assertSame(range(1, self::MESSAGES), $this->got);
    }

    /** An -ERR in front of the messages, and an errorListener that awaits at it: the messages behind it are read first. */
    #[DataProvider('transports')]
    public function testAnErrorListenerThatAwaitsAtTheErrHidesNoMessage(bool $tls): void
    {
        $this->awaitAtError(self::STALE_REPORT, 0.02);
        [$server, $client] = $this->connected($tls, wait: false);
        $server->send(self::STALE);
        $this->leaveABacklogAndTheClose($server);

        $client->drainSubscription(1)->await(new TimeoutCancellation(self::WATCHDOG));

        $this->waitUntil(fn(): bool => in_array('Reconnected', $this->events, true));
        self::assertSame(range(1, self::MESSAGES), $this->got);
    }

    /** The listeners hear of the loss first, and then of each -ERR that was read before, in the order they came. */
    #[DataProvider('readers')]
    public function testEveryErrIsReportedBehindTheDisconnected(bool $tls, bool $loop): void
    {
        [$server, $client] = $this->connected($tls);
        $loop && $this->readInALoop($client);
        $this->leaveABacklogAndTheClose($server, behind: "-ERR 'Slow Consumer'\r\n" . self::STALE);

        $client->publish('orders', 'x')->await(new TimeoutCancellation(self::WATCHDOG));
        $this->waitUntil(fn(): bool => count($this->got) >= self::MESSAGES);

        self::assertSame([
            'Connected',
            'Disconnected',
            "The server the connection left sent an error frame: 'Slow Consumer'",
            self::STALE_REPORT,
        ], array_slice($this->heard, 0, 4));
        self::assertSame(range(1, self::MESSAGES), $this->got);
    }

    /** A publish() found the close, and the drain() behind it gives up on the Disconnected listener. */
    #[DataProvider('transports')]
    public function testADrainBehindAPublishCountsWhatItDoesNotHandOver(bool $tls): void
    {
        $this->awaitAtDisconnected(self::PAST_THE_BUDGET);
        // The budget's timer can fire a moment before the deadline. The first message takes the drain past it.
        [$server, $client] = $this->connected($tls, requestTimeoutMs: self::BUDGET_MS, handler: static function (): void {
            delay(0.005);
        });
        $this->leaveABacklogAndTheClose($server);

        $client->publish('orders', 'x')->ignore();
        delay(0);
        self::assertSame(['Connected', 'Disconnected'], $this->events);
        $client->drain()->await(new TimeoutCancellation(self::WATCHDOG));

        self::assertSame([1], $this->got);
        self::assertContains('drain deadline exceeded: 299 buffered message(s) were not delivered before close', $this->errors);
        self::assertSame(299, $this->counted());
        self::assertSame(['Connected', 'Disconnected', 'Closed'], $this->events);
    }

    /**
     * A drain() that cannot wait, on a client that does not wait for a reconnect or called by the Disconnected listener:
     * it closes the connection, and counts the messages.
     */
    #[DataProvider('drainsThatCannotWait')]
    public function testADrainThatCannotWaitCountsTheMessages(bool $tls, bool $fromTheListener): void
    {
        [$server, $client] = $this->connected($tls, wait: $fromTheListener);
        $this->onEvent = static function (ConnectionEvent $event) use ($client, $fromTheListener): void {
            if ($event === ConnectionEvent::Disconnected) {
                if ($fromTheListener) {
                    $client->drain()->ignore();
                }

                delay(0.02);
            }
        };
        $this->leaveABacklogAndTheClose($server);

        $client->publish('orders', 'x')->ignore();
        delay(0);
        if (!$fromTheListener) {
            $this->assertTheDrainClosesInstead($client);
        }

        $this->waitUntil(fn(): bool => in_array('Closed', $this->events, true));
        self::assertSame([], $this->got);
        self::assertContains('Connection closed: 300 parsed inbound message(s) were discarded undelivered', $this->errors);
        self::assertSame(self::MESSAGES, $this->counted());
        self::assertSame(['Connected', 'Disconnected', 'Closed'], $this->events);
    }

    /** @return iterable<string, array{bool, bool}> */
    public static function drainsThatCannotWait(): iterable
    {
        foreach (self::transports() as $transport => [$tls]) {
            yield $transport . ', waiting disabled' => [$tls, false];
            yield $transport . ', from the Disconnected listener' => [$tls, true];
        }
    }

    /**
     * Such a drain() right behind a publish() that was awaited, which is back before the reconnect has read everything. The
     * socket is closed once it has: closed under it, all but the first few messages were lost without a word, whatever the
     * listeners do.
     */
    #[DataProvider('transports')]
    public function testADrainThatCannotWaitLetsTheReconnectReadToTheEnd(bool $tls): void
    {
        [$server, $client] = $this->connected($tls, wait: false);
        $this->leaveABacklogAndTheClose($server);

        $client->publish('orders', 'x')->await(new TimeoutCancellation(self::WATCHDOG));
        self::assertSame(['Connected'], $this->events, 'the reconnect still reads');
        $this->assertTheDrainClosesInstead($client);

        self::assertSame([], $this->got);
        self::assertSame(self::MESSAGES, $this->counted());
        self::assertSame(['Connected', 'Closed'], $this->events);
    }

    /**
     * The same -ERR in front, and a drain() without a connection, whose budget the errorListener outlasts at it: what stood
     * behind the -ERR is counted.
     */
    #[DataProvider('clientsWithoutAConnection')]
    public function testADrainCountsWhatStoodBehindTheErr(bool $tls, bool $reconnect): void
    {
        $this->awaitAtError(self::STALE_REPORT, self::PAST_THE_BUDGET);
        [$server, $client] = $this->connected($tls, reconnect: $reconnect, wait: false, requestTimeoutMs: self::BUDGET_MS);
        $server->send(self::STALE);
        $this->leaveABacklogAndTheClose($server);

        $client->drain()->await(new TimeoutCancellation(self::WATCHDOG));

        self::assertSame([], $this->got);
        self::assertSame([
            self::STALE_REPORT,
            'Socket closed by peer (EOF), found before a write',
            'drain deadline exceeded: 300 buffered message(s) were not delivered before close',
        ], $this->errors);
    }

    /** @return iterable<string, array{bool, bool}> */
    public static function clientsWithoutAConnection(): iterable
    {
        foreach (self::transports() as $transport => [$tls]) {
            yield $transport . ', reconnect off' => [$tls, false];
            yield $transport . ', waiting disabled' => [$tls, true];
        }
    }

    /**
     * With reconnect off, a handler that awaits and an errorListener that awaits in the report: a message is handed over or
     * counted in it, not both.
     */
    #[DataProvider('transports')]
    public function testWhatIsReportedAsDiscardedIsNotHandedOver(bool $tls): void
    {
        $this->onError = static function (): void {
            delay(0.05);
        };
        [$server, $client] = $this->connected($tls, reconnect: false, handler: static function (): void {
            delay(0.0001);
        });
        $this->readInALoop($client);
        $this->leaveABacklogAndTheClose($server);

        try {
            $client->publish('orders', 'x')->await(new TimeoutCancellation(self::WATCHDOG));
            self::fail('the publish resolved on a closed connection');
        } catch (ConnectionException $failure) {
            self::assertSame('Reconnect is disabled', $failure->getMessage());
        }

        // A delivery that goes on would hand over more by now.
        delay(0.02);
        self::assertCount(1, $this->errors);
        self::assertSame(1, preg_match('/^Connection closed: \d+ parsed inbound message/', $this->errors[0]));
        self::assertSame(self::MESSAGES, count($this->got) + $this->counted());
        self::assertSame(['Connected', 'Closed'], $this->events);
    }

    /**
     * A disconnect() made while the reconnect reads, or a little later: nothing comes behind its Closed, a Disconnected least
     * of all. The -ERR that was read by then is still reported. Each step is one callback of EventLoop::queue(), as many as
     * it takes to have the disconnect() come before the reading, in the middle of it and behind it.
     */
    #[DataProvider('transports')]
    public function testNoDisconnectedComesBehindTheClosedOfADisconnect(bool $tls): void
    {
        $orders = [];
        foreach ([0, 1, 3, 10, 30, 100, 200, 400, 800, 1_600] as $steps) {
            $this->events = $this->errors = [];
            [$server, $client] = $this->connected($tls);
            $server->send(self::STALE);
            $this->leaveABacklogAndTheClose($server);

            $client->publish('orders', 'x')->ignore();
            $this->afterSteps($steps, static fn(): Future => $client->disconnect());
            // Time for whatever would still come behind it.
            delay(0.002);

            $order = implode(', ', $this->events);
            self::assertStringEndsWith(', Closed', $order, $steps . ' steps');
            self::assertCount(1, array_keys($this->events, 'Closed', true), $steps . ' steps: ' . $order);
            if ($steps >= 30) {
                self::assertSame([self::STALE_REPORT], $this->errors, $steps . ' steps');
            }

            $orders[$order] = true;
            $server->close();
        }

        ksort($orders);
        self::assertSame(['Connected, Closed', 'Connected, Disconnected, Closed'], array_keys($orders), 'the steps reach both orders');
    }

    /**
     * drainSubscription() and drain() at once, the server gone for good, and an errorListener that awaits at every error:
     * both run past their budget, and one of them counts the messages. They were counted by both.
     */
    #[DataProvider('ordersOfTwoDrains')]
    public function testTwoDrainsPastTheirBudgetCountEachMessageOnce(bool $tls, bool $drainFirst): void
    {
        $this->onError = static function (): void {
            delay(0.25);
        };
        [$server, $client] = $this->connected($tls, requestTimeoutMs: self::BUDGET_MS);
        $this->leaveABacklogAndTheClose($server, forGood: true);

        $calls = $drainFirst
            ? [$client->drain(), $client->drainSubscription(1)]
            : [$client->drainSubscription(1), $client->drain()];
        Future\awaitAll($calls, new TimeoutCancellation(self::WATCHDOG));

        self::assertSame(self::MESSAGES, count($this->got) + $this->counted(), implode("\n", $this->errors));
    }

    /** @return iterable<string, array{bool, bool}> */
    public static function ordersOfTwoDrains(): iterable
    {
        foreach (self::transports() as $transport => [$tls]) {
            yield $transport . ', drainSubscription() first' => [$tls, false];
            yield $transport . ', drain() first' => [$tls, true];
        }
    }

    /**
     * The other way round: drainSubscription() gives up first and counts, and the drain() counts while the errorListener
     * awaits in that report.
     */
    #[DataProvider('transports')]
    public function testADrainDoesNotCountWhatDrainSubscriptionHasCounted(bool $tls): void
    {
        $this->awaitAtError('drainSubscription: ', 0.1);
        [$server, $client] = $this->connected($tls, requestTimeoutMs: self::BUDGET_MS, handler: static function (): void {
            usleep(1_000);
        });
        $this->leaveABacklogAndTheClose($server, forGood: true);

        $first = $client->drainSubscription(1);
        delay(0.03);
        Future\awaitAll([$first, $client->drain()], new TimeoutCancellation(self::WATCHDOG));

        self::assertNotSame([], preg_grep('/^drainSubscription: /', $this->errors), 'drainSubscription() counted nothing');
        self::assertSame(self::MESSAGES, count($this->got) + $this->counted(), implode("\n", $this->errors));
    }

    /**
     * A delivery under way, whose handler returns only once the drain() has counted the rest and reports the publish it
     * discards: it hands nothing more over, although the errorListener awaits there.
     */
    #[DataProvider('transports')]
    public function testADeliveryUnderWayHandsOverNothingTheDrainHasCounted(bool $tls): void
    {
        $counted = new DeferredFuture();
        $this->awaitAtDisconnected(self::PAST_THE_BUDGET);
        $this->onError = static function (string $error) use ($counted): void {
            if (str_starts_with($error, 'Drain ran out of time waiting for the reconnect: ')) {
                $counted->complete();
                delay(0.02);
            }
        };
        [$server, $client] = $this->connected($tls, requestTimeoutMs: self::BUDGET_MS, handler: static function () use ($counted): void {
            $counted->getFuture()->await(new TimeoutCancellation(self::WATCHDOG));
        });
        $this->readInALoop($client);
        $server->send(self::message(1));
        $this->waitUntil(fn(): bool => $this->got === [1]);
        $this->leaveABacklogAndTheClose($server, from: 2);

        $client->publish('orders', 'x')->ignore();
        delay(0);
        $client->drain()->await(new TimeoutCancellation(self::WATCHDOG));

        self::assertTrue($counted->isComplete(), 'the drain reported no discarded publish');
        self::assertSame([1], $this->got);
        self::assertSame(self::MESSAGES - 1, $this->counted());
    }

    private function awaitAtDisconnected(float $seconds): void
    {
        $this->onEvent = static function (ConnectionEvent $event) use ($seconds): void {
            if ($event === ConnectionEvent::Disconnected) {
                delay($seconds);
            }
        };
    }

    private function awaitAtError(string $start, float $seconds): void
    {
        $this->onError = static function (string $error) use ($start, $seconds): void {
            if (str_starts_with($error, $start)) {
                delay($seconds);
            }
        };
    }

    private function assertTheDrainClosesInstead(NatsClient $client): void
    {
        try {
            $client->drain()->await(new TimeoutCancellation(self::WATCHDOG));
            self::fail('the drain waited for the reconnect');
        } catch (ConnectionException $failure) {
            self::assertSame('Cannot drain while reconnecting: the connection was closed instead', $failure->getMessage());
        }
    }

    /** How many messages the error listener heard were discarded, over all reports. */
    private function counted(): int
    {
        $counted = 0;
        foreach ($this->errors as $error) {
            if (preg_match('/(\d+) (?:buffered|parsed inbound) message\(s\)/', $error, $match) === 1) {
                $counted += (int) $match[1];
            }
        }

        return $counted;
    }

    /**
     * Makes $call once $steps callbacks of EventLoop::queue() have run one behind the other, and waits for it to end.
     *
     * @param \Closure(): Future<void> $call
     */
    private function afterSteps(int $steps, \Closure $call): void
    {
        $ended = new DeferredFuture();
        $step = static function (int $left) use (&$step, $call, $ended): void {
            if ($left > 0) {
                EventLoop::queue($step, $left - 1);

                return;
            }

            $call()->finally(static fn() => $ended->complete())->ignore();
        };
        $step($steps);
        $ended->getFuture()->await(new TimeoutCancellation(self::WATCHDOG));
    }

    /** Reads in a fiber of its own until the connection is closed, and returns once the first read waits on the socket. */
    private function readInALoop(NatsClient $client): void
    {
        async(static function () use ($client): void {
            while ($client->state() !== ConnectionState::Closed) {
                try {
                    $client->processIncoming(new TimeoutCancellation(self::WATCHDOG))->await();
                } catch (ConnectionException) {
                    // Not open at the moment, on a client that does not wait for a reconnect.
                    delay(0.001);
                } catch (CancelledException) {
                    return;
                }
            }
        })->ignore();
        delay(0.02);
    }

    /**
     * The server sends the messages from number $from on, then $behind, and closes the connection, or goes $forGood. The
     * event loop does not run meanwhile.
     */
    private function leaveABacklogAndTheClose(LoopbackNatsServer $server, int $from = 1, string $behind = '', bool $forGood = false): void
    {
        foreach (range($from, self::MESSAGES) as $number) {
            // One by one: of one large write a part would wait for the event loop, and the close behind it.
            $server->send(self::message($number));
        }

        if ($behind !== '') {
            $server->send($behind);
        }

        $forGood ? $server->close() : $server->closeClient();
        usleep(5_000);
    }

    /** Message $number of "in", 1 kB long. */
    private static function message(int $number): string
    {
        return ReconnectingTransport::msgFrame('in', 1, str_pad($number . ' ', 1_000, '.'));
    }

    /**
     * A client on a loopback server, subscribed to "in", with nothing left unread.
     *
     * @param (\Closure(): void)|null $handler Called for each message, once its number is recorded.
     * @return array{LoopbackNatsServer, NatsClient}
     */
    private function connected(
        bool $tls,
        bool $reconnect = true,
        bool $wait = true,
        int $requestTimeoutMs = 10_000,
        ?\Closure $handler = null,
        ?LoggerInterface $logger = null,
    ): array {
        if ($tls && !\extension_loaded('openssl')) {
            self::markTestSkipped('ext-openssl is required to generate the self-signed test certificate');
        }

        $server = $this->server = LoopbackNatsServer::start($tls);
        $options = new NatsOptions(
            servers: [$server->url()],
            requestTimeoutMs: $requestTimeoutMs,
            reconnectEnabled: $reconnect,
            reconnectDelayMs: 1,
            reconnectMaxDelayMs: 2,
            reconnectJitterMs: 0,
            pingIntervalSeconds: 0,
            tlsVerifyPeer: false,
            logger: $logger,
            errorListener: function (\Throwable $error): void {
                $this->heard[] = $this->errors[] = $error->getMessage();
                $this->onError?->__invoke($error->getMessage());
            },
            connectionListener: function (ConnectionEvent $event): void {
                $this->heard[] = $this->events[] = $event->name;
                $this->onEvent?->__invoke($event);
            },
            waitForReconnect: $wait,
            readChunkSizeBytes: 4_096,
        );
        $client = $this->own(new NatsClient($options, new AmpSocketTransport($options)));
        $client->connect()->await();
        $sid = $client->subscribe('in', function (NatsMessage $message) use ($handler): void {
            $this->got[] = (int) $message->payload;
            $handler?->__invoke();
        })->await();
        self::assertSame(1, $sid);
        $client->flush()->await(new TimeoutCancellation(self::WATCHDOG));

        return [$server, $client];
    }

    private function waitUntil(\Closure $condition): void
    {
        $deadline = hrtime(true) + self::WATCHDOG * 1_000_000_000;
        while (!$condition()) {
            if (hrtime(true) > $deadline) {
                self::fail(sprintf('condition not reached within %d s, %d messages handed over', self::WATCHDOG, count($this->got)));
            }

            delay(0.001);
        }
    }
}
