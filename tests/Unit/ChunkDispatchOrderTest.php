<?php

declare(strict_types=1);

namespace IDCT\NATS\Tests\Unit;

use Amp\DeferredFuture;
use Amp\Future;
use Amp\TimeoutCancellation;
use IDCT\NATS\Connection\Enum\ConnectionEvent;
use IDCT\NATS\Connection\Enum\ConnectionState;
use IDCT\NATS\Connection\NatsConnection;
use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsMessage;
use IDCT\NATS\Exception\TimeoutException;
use IDCT\NATS\Tests\Support\HeldUpDelivery;
use IDCT\NATS\Tests\Support\ReconnectingTransport;
use IDCT\NATS\Tests\Support\ReconnectScenarios;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

use function Amp\async;
use function Amp\delay;

/**
 * Nothing waits, and no listener runs, before the whole chunk a read brought is queued (#488). The dispatch of a chunk
 * used to wait for the PONG at the server's PING, for most reads, and to announce the events of an INFO at the INFO, for
 * every read. A second fiber's read, or one the listener made, took the next chunk meanwhile and queued it first: the
 * messages of one subscription reached their handler out of order, and a LameDuck listener that called drain() or
 * drainSubscription() lost the rest of its chunk without a report. Two chunks can stand in a subscription's queue now, so
 * its bound does not count while an earlier chunk's dispatch waits, unless a handler of that subscription is running or
 * has failed and left the rest of its queue.
 *
 * Over the scripted server in `tests/Support/ReconnectingTransport.php`. A PONG held up on its way to the server, or whose
 * completion is held, stands for a socket under backpressure, so the order of events decides, not time. Each test that
 * does not call itself a guard fails on the code before the fix.
 */
final class ChunkDispatchOrderTest extends TestCase
{
    use ReconnectScenarios;

    private const LAME_DUCK = 'INFO {"server_id":"S1","version":"2.12.0","max_payload":1048576,"ldm":true}' . "\r\n";

    private const NEW_MEMBER = 'INFO {"server_id":"S1","version":"2.12.0","max_payload":1048576,"connect_urls":["10.0.0.2:4222"]}' . "\r\n";

    private const LAME_DUCK_WITH_A_NEW_MEMBER = 'INFO {"server_id":"S1","version":"2.12.0","max_payload":1048576,"ldm":true,"connect_urls":["10.0.0.2:4222"]}' . "\r\n";

    /** @var list<string> What the handler of {@see open()} got, in order. */
    private array $received = [];

    /** @var list<string> */
    private array $errors = [];

    /** @var list<ConnectionEvent> */
    private array $events = [];

    /** @var (\Closure(ConnectionEvent): void)|null What the connection listener does with an event, once it is recorded. */
    private ?\Closure $onEvent = null;

    protected function tearDown(): void
    {
        $this->closeOpenedConnections();
    }

    /** @return iterable<string, array{string}> */
    public static function secondReads(): iterable
    {
        yield 'processIncoming()' => ['processIncoming'];
        yield 'flush()' => ['flush'];
    }

    /**
     * Two fibers read, and the first one's chunk holds a server PING between messages. Its dispatch waits for the PONG,
     * and the second fiber's read brings the next chunk meanwhile: its messages are delivered behind the first chunk's.
     * They used to overtake what stood behind the PING.
     */
    #[DataProvider('secondReads')]
    public function testASecondReadDoesNotOvertakeTheMessagesBehindAPing(string $secondRead): void
    {
        [$transport, $connection, $sid] = $this->open();
        $transport->answerPings = false;
        // The flush's own PING has to go out behind the PONG, so that only the completion of the PONG is held.
        $transport->holdCompletionOfNextWriteContaining('PONG', 3.0);
        $transport->pushFrame(self::messages($sid, 'm1') . "PING\r\n" . self::messages($sid, 'm2', 'm3'));
        $first = $connection->processIncoming();
        $this->waitUntil(static fn(): bool => $transport->completionsHeld() > 0);

        $transport->pushFrame(self::messages($sid, 'm4', 'm5') . ($secondRead === 'flush' ? "PONG\r\n" : ''));
        if ($secondRead === 'flush') {
            $connection->flush()->await(new TimeoutCancellation(2));
        } else {
            $connection->processIncoming()->await(new TimeoutCancellation(2));
        }
        $receivedMeanwhile = $this->received;
        $transport->releaseHeldCompletions();
        $first->await(new TimeoutCancellation(2));

        self::assertSame(['m1', 'm2', 'm3', 'm4', 'm5'], $receivedMeanwhile, 'the second read delivers both chunks, in order');
        self::assertSame($receivedMeanwhile, $this->received, 'the first read finds nothing left to deliver');
        self::assertSame(['PONG'], $transport->controlLinesStartingWith('PONG'));
    }

    /**
     * A PONG whose bytes the socket does not take yet, rather than its completion: the same order.
     */
    public function testASecondReadDoesNotOvertakeTheMessagesBehindAPingWhosePongIsNotSentYet(): void
    {
        [$transport, $connection, $sid] = $this->open();
        $transport->stallNextWriteContaining('PONG', 3.0);
        $transport->pushFrame(self::messages($sid, 'm1') . "PING\r\n" . self::messages($sid, 'm2', 'm3'));
        $first = $connection->processIncoming();
        $this->waitUntil(static fn(): bool => $transport->writesStalled() > 0);

        $transport->pushFrame(self::messages($sid, 'm4', 'm5'));
        $connection->processIncoming()->await(new TimeoutCancellation(2));
        $transport->releaseStalledWrites();
        $first->await(new TimeoutCancellation(2));

        self::assertSame(['m1', 'm2', 'm3', 'm4', 'm5'], $this->received);
        self::assertSame(['PONG'], $transport->controlLinesStartingWith('PONG'));
    }

    /**
     * Guard: a request keeps to its own deadline while the PONG its read owes the server does not complete, with nothing
     * else to wake it. It ends with its timeout while the PONG is still held, and the connection stays open.
     */
    public function testARequestKeepsItsDeadlineWhileThePongItsReadOwesTheServerIsHeld(): void
    {
        [$transport, $connection] = $this->open();
        // The reply inbox is confirmed first, so that the request below waits for its reply alone.
        $transport->responder = static fn(string $subject, ?string $replyTo): array => $subject === 'known' && $replyTo !== null ? $transport->replyFrame($replyTo, '') : [];
        $connection->request('known', '', 1_000)->await();
        $transport->holdCompletionOfNextWriteContaining('PONG', 3.0);

        $start = hrtime(true);
        $request = $connection->request('svc', '', 300);
        $this->waitUntil(static fn(): bool => $transport->controlLinesStartingWith('PUB svc ') !== []);
        $transport->pushFrame("PING\r\n");
        $failure = null;
        try {
            $request->await(new TimeoutCancellation(2.9));
        } catch (\Throwable $e) {
            $failure = $e;
        }
        $elapsed = (hrtime(true) - $start) / 1e9;
        $heldAtTheEnd = $transport->completionsHeld();
        $transport->releaseHeldCompletions();

        self::assertInstanceOf(TimeoutException::class, $failure);
        self::assertSame(1, $heldAtTheEnd, sprintf('the PONG was still held when the request ended, after %.3f s', $elapsed));
        self::assertSame(['PONG'], $transport->controlLinesStartingWith('PONG'));
        self::assertSame(ConnectionState::Open, $connection->state());
    }

    /**
     * A loop of reads beside drain(). The loop's read brings [m1 | PING | m2] and its dispatch waits for the PONG; the
     * drain's own read brings m3 and the PONG of the drain's flush. All three messages are handed over before the drain
     * closes the connection. m2 used to be queued only once the drain had closed it, and was lost without a report.
     */
    public function testADrainDeliversTheMessagesBehindAPingWhosePongAnotherReadStillWaitsFor(): void
    {
        [$transport, $connection, $sid] = $this->open();
        $transport->answerPings = false;
        $transport->holdCompletionOfNextWriteContaining('PONG', 3.0);
        $transport->afterWrite = function (string $bytes) use ($transport, $sid): void {
            if ($bytes !== "PING\r\n") {
                return;
            }

            // The PING of the drain's flush is out, the connection is Draining.
            $transport->afterWrite = null;
            $transport->pushFrame(self::messages($sid, 'm1') . "PING\r\n" . self::messages($sid, 'm2'));
            $sendingTheRest = async(function () use ($transport, $sid): void {
                $this->waitUntil(static fn(): bool => $transport->completionsHeld() > 0);
                $transport->pushFrame(self::messages($sid, 'm3') . "PONG\r\n");
            });
            $sendingTheRest->ignore();
        };
        $loop = async(static function () use ($connection): void {
            while ($connection->state() !== ConnectionState::Closed) {
                try {
                    $connection->processIncoming(new TimeoutCancellation(0.5))->await();
                } catch (\Throwable) {
                    // An idle slice, or the closed connection, which ends the loop.
                    delay(0.001);
                }
            }
        });
        // The loop's read waits on the socket before the drain begins.
        delay(0.01);

        $connection->drain()->await(new TimeoutCancellation(3));
        $receivedByTheDrain = $this->received;
        $transport->releaseHeldCompletions();
        $loop->await(new TimeoutCancellation(3));

        self::assertSame(['m1', 'm2', 'm3'], $receivedByTheDrain);
        self::assertSame($receivedByTheDrain, $this->received);
        self::assertSame([], $this->errors);
    }

    /** @return iterable<string, array{string}> */
    public static function callsThatRead(): iterable
    {
        yield 'flush()' => ['flush'];
        yield 'drain()' => ['drain'];
        yield 'drainSubscription()' => ['drainSubscription'];
    }

    /**
     * One reader, and a LameDuck listener that reads itself: when its call returns, the messages on both sides of the
     * INFO and those of the next chunk have been handed over in order. flush() used to hand over the next chunk first,
     * and both drains lost what stood behind the INFO, with nothing reported.
     */
    #[DataProvider('callsThatRead')]
    public function testALameDuckListenerThatReadsGetsEveryMessageInOrder(string $call): void
    {
        [$transport, $connection, $sid] = $this->open();
        $transport->answerPings = false;
        /** @var list<string>|null $receivedAtReturn */
        $receivedAtReturn = null;
        $this->onEvent = function (ConnectionEvent $event) use ($transport, $connection, $sid, $call, &$receivedAtReturn): void {
            if ($event !== ConnectionEvent::LameDuck) {
                return;
            }

            // The next chunk answers the PING the call is about to write.
            $transport->pushFrame(self::messages($sid, 'm3', 'm4') . "PONG\r\n");
            match ($call) {
                'flush' => $connection->flush()->await(),
                'drain' => $connection->drain()->await(),
                default => $connection->drainSubscription($sid)->await(),
            };
            $receivedAtReturn = $this->received;
        };

        $transport->pushFrame(self::messages($sid, 'm1') . self::LAME_DUCK . self::messages($sid, 'm2'));
        $connection->processIncoming()->await(new TimeoutCancellation(3));

        self::assertSame(['m1', 'm2', 'm3', 'm4'], $receivedAtReturn, 'handed over by the time ' . $call . '() returned');
        self::assertSame($receivedAtReturn, $this->received, 'and nothing twice');
        self::assertSame([], $this->errors);
        self::assertSame($call === 'drain' ? ConnectionState::Closed : ConnectionState::Open, $connection->state());
    }

    /** @return iterable<string, array{string, ConnectionEvent}> */
    public static function infosWithAnEvent(): iterable
    {
        yield 'LameDuck' => [self::LAME_DUCK, ConnectionEvent::LameDuck];
        yield 'DiscoveredServers' => [self::NEW_MEMBER, ConnectionEvent::DiscoveredServers];
    }

    /**
     * Two fibers read, and the listener of an INFO's event waits, for an HTTP call say: the second fiber's read delivers
     * what stood behind the INFO ahead of its own chunk. The INFO itself applies before the listener is called.
     */
    #[DataProvider('infosWithAnEvent')]
    public function testASecondReadDoesNotOvertakeTheMessagesBehindAnInfoWhoseListenerWaits(string $info, ConnectionEvent $awaited): void
    {
        [$transport, $connection, $sid] = $this->open();
        $hold = new HeldUpDelivery(3.0);
        $this->onEvent = static function (ConnectionEvent $event) use ($hold, $awaited): void {
            if ($event === $awaited) {
                $hold->holdUp();
            }
        };
        $transport->pushFrame(self::messages($sid, 'm1') . $info . self::messages($sid, 'm2'));
        $first = $connection->processIncoming();
        $hold->began->getFuture()->await(new TimeoutCancellation(2));
        $lameDuckMode = $connection->serverInfo()?->lameDuckMode;
        $discovered = $connection->discoveredServers();

        $transport->pushFrame(self::messages($sid, 'm3'));
        $connection->processIncoming()->await(new TimeoutCancellation(2));
        $hold->end('the test');
        $first->await(new TimeoutCancellation(2));

        self::assertSame(['m1', 'm2', 'm3'], $this->received);
        self::assertSame($awaited === ConnectionEvent::LameDuck, $lameDuckMode);
        self::assertSame($awaited === ConnectionEvent::DiscoveredServers ? ['10.0.0.2:4222'] : [], $discovered);
    }

    /**
     * A bound of two messages, and two chunks of two: the second one is queued while the first one's dispatch waits for
     * its PONG. No handler has fallen behind, so all four messages are delivered and nothing is reported. Without that
     * exception to the bound, the right order cost the messages of the first chunk.
     */
    public function testTheBoundDoesNotCountBehindADispatchThatWaitsForItsPong(): void
    {
        [$transport, $connection, $sid] = $this->open(maxPendingMessages: 2);
        $transport->stallNextWriteContaining('PONG', 3.0);
        $transport->pushFrame("PING\r\n" . self::messages($sid, 'm1', 'm2'));
        $first = $connection->processIncoming();
        $this->waitUntil(static fn(): bool => $transport->writesStalled() > 0);

        $transport->pushFrame(self::messages($sid, 'm3', 'm4'));
        $connection->processIncoming()->await(new TimeoutCancellation(2));
        $transport->releaseStalledWrites();
        $first->await(new TimeoutCancellation(2));

        self::assertSame(['m1', 'm2', 'm3', 'm4'], $this->received);
        self::assertSame([], $this->errors);
        self::assertSame(0, self::dispatchesHeldUp($connection));
    }

    /**
     * The same with one reader and a LameDuck listener that calls flush(): the flush's read brings the second chunk.
     */
    public function testTheBoundDoesNotCountBehindADispatchWhoseListenerReads(): void
    {
        [$transport, $connection, $sid] = $this->open(maxPendingMessages: 2);
        $transport->answerPings = false;
        $this->onEvent = static function (ConnectionEvent $event) use ($transport, $connection, $sid): void {
            if ($event === ConnectionEvent::LameDuck) {
                $transport->pushFrame(self::messages($sid, 'm3', 'm4') . "PONG\r\n");
                $connection->flush()->await();
            }
        };

        $transport->pushFrame(self::LAME_DUCK . self::messages($sid, 'm1', 'm2'));
        $connection->processIncoming()->await(new TimeoutCancellation(3));

        self::assertSame(['m1', 'm2', 'm3', 'm4'], $this->received);
        self::assertSame([], $this->errors);
        self::assertSame(0, self::dispatchesHeldUp($connection));
    }

    /**
     * The bound still counts while a handler of the subscription is running, whatever a dispatch waits for: with m1 in
     * the handler, m2 and m3 fill a queue of two, and m4 drops the oldest, m2, with one report.
     */
    public function testTheBoundStillCountsForAHandlerThatIsBehind(): void
    {
        $hold = new HeldUpDelivery(3.0);
        [$transport, $connection, $sid] = $this->open(maxPendingMessages: 2, inTheHandler: $hold->handler());
        $transport->pushFrame(self::messages($sid, 'm1'));
        $delivering = $connection->processIncoming();
        $hold->began->getFuture()->await(new TimeoutCancellation(2));
        $transport->stallNextWriteContaining('PONG', 3.0);
        $transport->pushFrame("PING\r\n" . self::messages($sid, 'm2', 'm3'));
        $waiting = $connection->processIncoming();
        $this->waitUntil(static fn(): bool => $transport->writesStalled() > 0);

        $transport->pushFrame(self::messages($sid, 'm4'));
        $connection->processIncoming()->await(new TimeoutCancellation(2));
        $transport->releaseStalledWrites();
        $waiting->await(new TimeoutCancellation(2));
        $hold->end('the test');
        $delivering->await(new TimeoutCancellation(2));

        self::assertSame(['m1', 'm3', 'm4'], $this->received);
        self::assertSame(['Slow consumer on sid ' . $sid . ': dropped oldest message'], $this->errors);
    }

    /**
     * Guard: the bound still counts for a subscription whose handler failed and left the rest of its queue, which the
     * reads of operations do not continue. With handlerErrorsFailOperations each flush hands over one message, and its
     * handler throws. The first leaves m2 and m3, which fill the queue of two, and m4, which the second brings, drops m2.
     * Without a bound the queue grew with every such read, for as long as the LameDuck listener waited.
     */
    public function testTheBoundStillCountsForASubscriptionWhoseHandlerFailed(): void
    {
        [$transport, $connection, $sid] = $this->open(
            maxPendingMessages: 2,
            inTheHandler: static fn() => throw new \RuntimeException('poison'),
            handlerErrorsFailOperations: true,
        );
        $transport->answerPings = false;
        $hold = new HeldUpDelivery(3.0);
        $this->onEvent = static function (ConnectionEvent $event) use ($hold): void {
            if ($event === ConnectionEvent::LameDuck) {
                $hold->holdUp();
            }
        };
        $transport->pushFrame(self::LAME_DUCK);
        $waiting = $connection->processIncoming();
        $hold->began->getFuture()->await(new TimeoutCancellation(2));

        $failures = 0;
        $meetsAFailure = static function (Future $read) use (&$failures): void {
            try {
                $read->await(new TimeoutCancellation(2));
            } catch (\RuntimeException) {
                $failures++;
            }
        };
        foreach ([['m1', 'm2', 'm3'], ['m4']] as $payloads) {
            $transport->pushFrame(self::messages($sid, ...$payloads) . "PONG\r\n");
            $meetsAFailure($connection->flush());
        }
        $errorsMeanwhile = $this->errors;
        // The read the listener held up then hands over what is left.
        $hold->end('the test');
        $meetsAFailure($waiting);

        self::assertSame(['Slow consumer on sid ' . $sid . ': dropped oldest message'], $errorsMeanwhile);
        self::assertSame(['m1', 'm3', 'm4'], $this->received);
        self::assertSame(3, $failures, 'each read failed with its handler');
    }

    /**
     * Guard: a listener whose wait nothing can end any more, its Future gone, goes with its fiber when PHP collects it.
     * The dispatch it held up then no longer counts as waiting: counted for ever, it took the bound away from every
     * later read.
     */
    public function testADispatchWhoseListenerIsNeverResumedStopsCountingOnceItsFiberIsGone(): void
    {
        [$transport, $connection, $sid] = $this->open();
        $heldUpInTheListener = 0;
        $this->onEvent = static function (ConnectionEvent $event) use ($connection, &$heldUpInTheListener): void {
            if ($event === ConnectionEvent::LameDuck) {
                $heldUpInTheListener = self::dispatchesHeldUp($connection);
                /** @var DeferredFuture<null> $neverCompleted */
                $neverCompleted = new DeferredFuture();
                $neverCompleted->getFuture()->await();
            }
        };
        $transport->pushFrame(self::LAME_DUCK . self::messages($sid, 'm1'));
        $connection->processIncoming()->ignore();
        $this->waitUntil(static function () use (&$heldUpInTheListener): bool {
            return $heldUpInTheListener > 0;
        });
        // Out of the listener's own turn of the event loop.
        delay(0.01);
        gc_collect_cycles();

        self::assertSame(1, $heldUpInTheListener);
        self::assertSame(0, self::dispatchesHeldUp($connection));
    }

    /**
     * Guard: the connection is replaced while the dispatch of [PING | INFO ldm | m1] waits for its PONG. The LameDuck of
     * the server the connection has left is not announced behind the Reconnected, where a listener would take it for the
     * new server's. The message is delivered all the same. On the code before the fix the INFO was not handled at all
     * by then.
     */
    public function testAnInfoOfAConnectionReplacedMeanwhileIsNotAnnounced(): void
    {
        [$transport, $connection, $sid] = $this->open();
        $transport->stallNextWriteContaining('PONG', 3.0, outlivesSession: true);
        $transport->pushFrame("PING\r\n" . self::LAME_DUCK . self::messages($sid, 'm1'));
        $first = $connection->processIncoming();
        $first->ignore();
        $this->waitUntil(static fn(): bool => $transport->writesStalled() > 0);

        $transport->dropConnection();
        $connection->processIncoming()->await(new TimeoutCancellation(3));
        $this->waitUntil(fn(): bool => in_array(ConnectionEvent::Reconnected, $this->events, true));
        $transport->releaseStalledWrites();
        try {
            $first->await(new TimeoutCancellation(3));
        } catch (\Throwable) {
            // The PONG's write failed with its session.
        }

        self::assertSame([ConnectionEvent::Connected, ConnectionEvent::Disconnected, ConnectionEvent::Reconnected], $this->events);
        self::assertSame(['m1'], $this->received);
        self::assertSame(1, $transport->epoch());
    }

    /**
     * One INFO with both events, and a DiscoveredServers listener that closes the connection: the LameDuck of a connection
     * that has ended is not announced. It used to follow the Closed.
     */
    public function testALameDuckIsNotAnnouncedOnceTheListenerBeforeItClosedTheConnection(): void
    {
        [$transport, $connection] = $this->open();
        $this->onEvent = static function (ConnectionEvent $event) use ($connection): void {
            if ($event === ConnectionEvent::DiscoveredServers) {
                $connection->disconnect()->await();
            }
        };

        $transport->pushFrame(self::LAME_DUCK_WITH_A_NEW_MEMBER);
        $connection->processIncoming()->await(new TimeoutCancellation(3));

        self::assertSame([ConnectionEvent::Connected, ConnectionEvent::DiscoveredServers, ConnectionEvent::Closed], $this->events);
    }

    /**
     * A connection with one subscription on "a", whose handler records the payloads and then runs $inTheHandler.
     *
     * @param (\Closure(): mixed)|null $inTheHandler
     * @return array{ReconnectingTransport, NatsConnection, int} The server, the connection and the subscription's sid.
     */
    private function open(int $maxPendingMessages = 1_024, ?\Closure $inTheHandler = null, bool $handlerErrorsFailOperations = false): array
    {
        $transport = new ReconnectingTransport();
        $connection = $this->own(new NatsConnection(new NatsOptions(
            requestTimeoutMs: 2_000,
            reconnectDelayMs: 1,
            reconnectJitterMs: 0,
            pingIntervalSeconds: 0,
            maxPendingMessagesPerSubscription: $maxPendingMessages,
            handlerErrorsFailOperations: $handlerErrorsFailOperations,
            errorListener: function (\Throwable $error): void {
                $this->errors[] = $error->getMessage();
            },
            connectionListener: function (ConnectionEvent $event): void {
                $this->events[] = $event;
                if ($this->onEvent !== null) {
                    ($this->onEvent)($event);
                }
            },
        ), $transport));
        $connection->connect()->await();
        $sid = $connection->subscribe('a', function (NatsMessage $message) use ($inTheHandler): void {
            $this->received[] = $message->payload;
            if ($inTheHandler !== null) {
                $inTheHandler();
            }
        })->await();

        return [$transport, $connection, $sid];
    }

    private static function messages(int $sid, string ...$payloads): string
    {
        return implode('', array_map(static fn(string $payload): string => ReconnectingTransport::msgFrame('a', $sid, $payload), $payloads));
    }

    private static function dispatchesHeldUp(NatsConnection $connection): int
    {
        $count = (new \ReflectionProperty(NatsConnection::class, 'dispatchesHeldUp'))->getValue($connection);
        self::assertIsInt($count);

        return $count;
    }
}
