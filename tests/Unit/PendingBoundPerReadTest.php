<?php

declare(strict_types=1);

namespace IDCT\NATS\Tests\Unit;

use Amp\TimeoutCancellation;
use IDCT\NATS\Connection\Enum\SlowConsumerPolicy;
use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;
use IDCT\NATS\Core\NatsMessage;
use IDCT\NATS\Tests\Support\HeldUpDelivery;
use IDCT\NATS\Tests\Support\ReconnectingTransport;
use IDCT\NATS\Tests\Support\ReconnectScenarios;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * The bound of a subscription's queue counts what earlier reads left, not what the read that brings a message brought
 * with it (#490). A read queues everything it brought before the first message is handed over, and 128 KiB hold more than
 * 1,024 small messages: a handler that kept up, and a queue that was polled, lost the rest. It is the same for the
 * connection's queue and for the buffer of the SubscriptionQueue that subscribeQueue() returns, which a message passes
 * one after the other. A subscriber that has fallen behind still loses messages, by its policy.
 *
 * Over the scripted server in `tests/Support/ReconnectingTransport.php`, where a pushed frame is one read, with a bound of
 * two. Each test that does not call itself a guard fails on the code before the fix.
 */
final class PendingBoundPerReadTest extends TestCase
{
    use ReconnectScenarios;

    /** @var list<string> */
    private array $received = [];

    /** @var list<string> */
    private array $errors = [];

    /** @var (\Closure(): void)|null What the error listener does with a report, once it is recorded. */
    private ?\Closure $onError = null;

    protected function tearDown(): void
    {
        $this->closeOpenedConnections();
    }

    /** @return iterable<string, array{SlowConsumerPolicy}> */
    public static function policies(): iterable
    {
        foreach (SlowConsumerPolicy::cases() as $policy) {
            yield $policy->name => [$policy];
        }
    }

    /** One read brings five messages for a handler that is idle: it gets all five, and nothing is reported or thrown. */
    #[DataProvider('policies')]
    public function testOneReadDoesNotOverflowAnIdleSubscription(SlowConsumerPolicy $policy): void
    {
        [$transport, $client] = $this->open($policy);
        $sid = $this->record($client, 'a');
        $transport->pushFrame(self::messages('a', $sid, 1, 5));

        $client->processIncoming()->await(new TimeoutCancellation(2));

        self::assertSame(['m1', 'm2', 'm3', 'm4', 'm5'], $this->received);
        self::assertSame([], $this->errors);
    }

    /**
     * The handler is busy with m1, and nothing waits behind it. One read brings m2 to m5, and all are kept. The next
     * read's m6 finds the queue full: the oldest goes.
     */
    public function testABusyHandlersQueueCountsOnlyWhatEarlierReadsLeft(): void
    {
        [$transport, $client] = $this->open();
        $hold = new HeldUpDelivery(3.0);
        $sid = $this->record($client, 'a', $hold->handler());
        $transport->pushFrame(self::messages('a', $sid, 1, 1));
        $delivering = $client->processIncoming();
        $hold->began->getFuture()->await(new TimeoutCancellation(2));

        $transport->pushFrame(self::messages('a', $sid, 2, 5));
        $client->processIncoming()->await(new TimeoutCancellation(2));
        $errorsAfterTheFirstRead = $this->errors;
        $transport->pushFrame(self::messages('a', $sid, 6, 6));
        $client->processIncoming()->await(new TimeoutCancellation(2));
        $hold->end('the test');
        $delivering->await(new TimeoutCancellation(2));

        self::assertSame([], $errorsAfterTheFirstRead);
        self::assertSame(['m1', 'm3', 'm4', 'm5', 'm6'], $this->received);
        self::assertSame([self::droppedOldest($sid)], $this->errors);
    }

    /** @return iterable<string, array{string, SlowConsumerPolicy}> */
    public static function polls(): iterable
    {
        foreach (['fetch()', 'next()', 'next() with a timeout', 'fetchAll(5)', 'fetchAll(1)'] as $poll) {
            foreach (SlowConsumerPolicy::cases() as $policy) {
                yield $poll . ', ' . $policy->name => [$poll, $policy];
            }
        }
    }

    /**
     * A poll's own read brings five messages for the queue of subscribeQueue(): the polls return all five, and
     * droppedCount() stays 0. The connection's queue dropped three of them, which droppedCount() does not count.
     */
    #[DataProvider('polls')]
    public function testOneReadDoesNotOverflowAPolledQueue(string $poll, SlowConsumerPolicy $policy): void
    {
        [$transport, $client] = $this->open($policy);
        $queue = $client->subscribeQueue('jobs')->await();
        $transport->pushFrame(self::messages('jobs', $queue->sid, 1, 5));
        if ($poll === 'next() with a timeout') {
            $queue->setTimeout(0.5);
        }

        $polled = [];
        for ($call = 0; $call < ($poll === 'fetchAll(5)' ? 1 : 5); $call++) {
            $taken = match ($poll) {
                'fetch()' => [$queue->fetch()],
                'fetchAll(5)' => $queue->fetchAll(5),
                'fetchAll(1)' => $queue->fetchAll(1),
                default => [$queue->next()],
            };
            foreach ($taken as $message) {
                $polled[] = $message?->payload;
            }
        }

        self::assertSame(['m1', 'm2', 'm3', 'm4', 'm5'], $polled);
        self::assertSame(0, $queue->droppedCount());
        self::assertSame([], $this->errors);
    }

    /**
     * A request between two polls reads five messages for the queue, while no poll waits: none is lost. The next read
     * finds five that nobody has polled, and the oldest goes.
     */
    public function testARequestBetweenTwoPollsDoesNotOverflowTheQueue(): void
    {
        [$transport, $client] = $this->open();
        $queue = $client->subscribeQueue('jobs')->await();
        $transport->responder = static fn(string $subject, ?string $replyTo): array => $replyTo !== null
            ? [self::messages('jobs', $queue->sid, 1, 5) . implode('', $transport->replyFrame($replyTo, 'pong'))]
            : [];

        self::assertSame('pong', $client->request('svc', 'ping')->await()->payload);
        $droppedByTheRequestsRead = $queue->droppedCount();
        $transport->pushFrame(self::messages('jobs', $queue->sid, 6, 6));
        $client->processIncoming()->await(new TimeoutCancellation(2));

        self::assertSame(0, $droppedByTheRequestsRead);
        self::assertSame(1, $queue->droppedCount());
        self::assertSame(['m2', 'm3', 'm4', 'm5', 'm6'], self::payloads($queue->fetchAll(5)));
        self::assertSame([self::droppedOldest($queue->sid)], $this->errors);
    }

    /**
     * A queue that nobody polls, with room for one more: a read of three is kept whole, as the first read was. The
     * message of the read after that finds four, and the oldest goes.
     */
    public function testAQueueWithRoomForOneMoreTakesAWholeRead(): void
    {
        [$transport, $client] = $this->open();
        $queue = $client->subscribeQueue('jobs')->await();
        $dropped = [];
        foreach ([[1, 1], [2, 4], [5, 5]] as [$from, $to]) {
            $transport->pushFrame(self::messages('jobs', $queue->sid, $from, $to));
            $client->processIncoming()->await(new TimeoutCancellation(2));
            $dropped[] = $queue->droppedCount();
        }

        self::assertSame([0, 0, 1], $dropped);
        self::assertSame(['m2', 'm3', 'm4', 'm5'], self::payloads($queue->fetchAll(4)));
    }

    /**
     * Messages that arrive before subscribeQueue() has made its queue keep the number of their own read: one read brings
     * five while the SUB is on its way to the server, and the queue holds all five once it is there.
     */
    public function testOneReadBeforeTheQueueExistsDoesNotOverflowIt(): void
    {
        [$transport, $client] = $this->open();
        $sid = $client->subscribe('a', static function (): void {})->await() + 1;
        $transport->holdCompletionOfNextWriteContaining('SUB jobs', 3.0);
        $subscribing = $client->subscribeQueue('jobs');
        $this->waitUntil(static fn(): bool => $transport->completionsHeld() > 0);

        $transport->pushFrame(self::messages('jobs', $sid, 1, 5));
        $client->processIncoming()->await(new TimeoutCancellation(2));
        $transport->releaseHeldCompletions();
        $queue = $subscribing->await(new TimeoutCancellation(2));

        self::assertSame($sid, $queue->sid);
        self::assertSame(['m1', 'm2', 'm3', 'm4', 'm5'], self::payloads($queue->fetchAll(5)));
        self::assertSame(0, $queue->droppedCount());
        self::assertSame([], $this->errors);
    }

    /** @return iterable<string, array{bool}> */
    public static function orders(): iterable
    {
        yield 'the busy one first' => [false];
        yield 'the idle one first' => [true];
    }

    /**
     * One read brings a message for a subscription that is behind, its queue exactly full, and four for an idle one: only
     * the first drops, whichever comes first in the read.
     */
    #[DataProvider('orders')]
    public function testEachSubscriptionCountsItsOwnMessages(bool $idleFirst): void
    {
        [$transport, $client] = $this->open();
        $hold = new HeldUpDelivery(3.0);
        $busy = $client->subscribe('busy', $hold->handler())->await();
        $idle = $this->record($client, 'a');
        $transport->pushFrame(self::messages('busy', $busy, 1, 3));
        $delivering = $client->processIncoming();
        $hold->began->getFuture()->await(new TimeoutCancellation(2));

        $chunk = [self::messages('busy', $busy, 4, 4), self::messages('a', $idle, 1, 4)];
        $transport->pushFrame(implode('', $idleFirst ? array_reverse($chunk) : $chunk));
        $client->processIncoming()->await(new TimeoutCancellation(2));
        $hold->end('the test');
        $delivering->await(new TimeoutCancellation(2));

        self::assertSame(['m1', 'm2', 'm3', 'm4'], $this->received);
        self::assertSame([self::droppedOldest($busy)], $this->errors);
    }

    /** Guard: reads add up while nobody polls. Two reads of one message fill the queue, and the third drops the first. */
    public function testReadsAddUpForAQueueNobodyPolls(): void
    {
        [$transport, $client] = $this->open();
        $queue = $client->subscribeQueue('jobs')->await();
        foreach ([1, 2, 3] as $number) {
            $transport->pushFrame(self::messages('jobs', $queue->sid, $number, $number));
            $client->processIncoming()->await(new TimeoutCancellation(2));
        }

        self::assertSame(1, $queue->droppedCount());
        self::assertSame(['m2', 'm3'], self::payloads($queue->fetchAll(2)));
    }

    /**
     * Guard: the queue is full, and the errorListener polls it when it hears of the drop. The second message of the same
     * read finds room then, and is kept: one drop, not two.
     */
    public function testAListenerThatPollsTheQueueMakesRoomForTheRestOfTheRead(): void
    {
        [$transport, $client] = $this->open();
        $queue = $client->subscribeQueue('jobs')->await();
        foreach ([1, 2] as $number) {
            $transport->pushFrame(self::messages('jobs', $queue->sid, $number, $number));
            $client->processIncoming()->await(new TimeoutCancellation(2));
        }
        $polled = [];
        $this->onError = static function () use ($queue, &$polled): void {
            $polled = [...$polled, ...self::payloads($queue->fetchAll(1))];
        };

        $transport->pushFrame(self::messages('jobs', $queue->sid, 3, 4));
        $client->processIncoming()->await(new TimeoutCancellation(2));

        self::assertSame(['m2'], $polled, 'm1 was dropped for m3, and the listener took the next one');
        self::assertSame(['m3', 'm4'], self::payloads($queue->fetchAll(2)));
        self::assertSame(1, $queue->droppedCount());
    }

    /**
     * Guard: all requests share one reply inbox, and it is exempt from the bound, since a reply dropped there is a
     * request that times out. One read leaves the replies to r1 and r2 queued behind a handler that waits. The next
     * read, which a request makes, adds the reply to r3 to that full queue: all three requests get their reply while the
     * handler still waits, and nothing is reported.
     */
    public function testTheReplyInboxKeepsTheRepliesThatSeveralReadsLeaveQueued(): void
    {
        [$transport, $client] = $this->open();
        $hold = new HeldUpDelivery(3.0);
        $sid = $client->subscribe('slow', $hold->handler())->await();
        /** @var array<string, string> $inboxes */
        $inboxes = [];
        $transport->responder = static function (string $subject, ?string $replyTo) use ($transport, &$inboxes): array {
            if ($subject === 'first') {
                return $transport->replyFrame((string) $replyTo, 'pong');
            }
            $inboxes[$subject] = (string) $replyTo;

            return [];
        };
        // Sets the reply inbox up before the application's read starts.
        $client->request('first', 'ping')->await();

        // The application's read starts first. A request's own read would run the handler, and could not return.
        $delivering = $client->processIncoming();
        $requests = [];
        foreach (['r1', 'r2', 'r3'] as $subject) {
            $requests[] = $client->request($subject, 'ping');
        }
        $this->waitUntil(static function () use (&$inboxes): bool {
            return count($inboxes) === 3;
        });

        $transport->pushFrame(
            ReconnectingTransport::msgFrame('slow', $sid, 's')
            . implode('', $transport->replyFrame($inboxes['r1'], 'reply to r1'))
            . implode('', $transport->replyFrame($inboxes['r2'], 'reply to r2')),
        );
        $hold->began->getFuture()->await(new TimeoutCancellation(2));
        $transport->pushFrame(implode('', $transport->replyFrame($inboxes['r3'], 'reply to r3')));

        $replies = [];
        foreach ($requests as $request) {
            $replies[] = $request->await(new TimeoutCancellation(3))->payload;
        }
        $heldMeanwhile = $hold->held;
        $hold->end('the test');
        $delivering->await(new TimeoutCancellation(2));

        self::assertSame(['reply to r1', 'reply to r2', 'reply to r3'], $replies);
        self::assertTrue($heldMeanwhile, 'the replies came while the handler still waited');
        self::assertSame([], $this->errors);
    }

    /** @return array{ReconnectingTransport, NatsClient} */
    private function open(SlowConsumerPolicy $policy = SlowConsumerPolicy::DropOldest): array
    {
        $transport = new ReconnectingTransport();
        $client = $this->own(new NatsClient(new NatsOptions(
            connectTimeoutMs: 500,
            requestTimeoutMs: 2_000,
            pingIntervalSeconds: 0,
            errorListener: function (\Throwable $error): void {
                $this->errors[] = $error->getMessage();
                if ($this->onError !== null) {
                    ($this->onError)();
                }
            },
            maxPendingMessagesPerSubscription: 2,
            slowConsumerPolicy: $policy,
        ), $transport));
        $client->connect()->await();

        return [$transport, $client];
    }

    /**
     * Subscribes a handler that records the payloads, and then runs $inTheHandler.
     *
     * @param (\Closure(): void)|null $inTheHandler
     */
    private function record(NatsClient $client, string $subject, ?\Closure $inTheHandler = null): int
    {
        return $client->subscribe($subject, function (NatsMessage $message) use ($inTheHandler): void {
            $this->received[] = $message->payload;
            $inTheHandler?->__invoke();
        })->await();
    }

    /** The messages m$from to m$to in one piece. */
    private static function messages(string $subject, int $sid, int $from, int $to): string
    {
        return implode('', array_map(static fn(int $number): string => ReconnectingTransport::msgFrame($subject, $sid, 'm' . $number), range($from, $to)));
    }

    /**
     * @param list<NatsMessage> $messages
     * @return list<string>
     */
    private static function payloads(array $messages): array
    {
        return array_map(static fn(NatsMessage $message): string => $message->payload, $messages);
    }

    private static function droppedOldest(int $sid): string
    {
        return 'Slow consumer on sid ' . $sid . ': dropped oldest message';
    }
}
