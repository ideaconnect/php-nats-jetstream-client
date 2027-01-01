<?php

declare(strict_types=1);

namespace IDCT\NATS\Tests\Unit;

use Amp\DeferredCancellation;
use IDCT\NATS\Connection\Enum\SlowConsumerPolicy;
use IDCT\NATS\Connection\NatsConnection;
use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsMessage;
use IDCT\NATS\Exception\ConnectionException;
use IDCT\NATS\Tests\Support\FakeTransport;
use IDCT\NATS\Tests\Support\OwnsTestResources;
use PHPUnit\Framework\TestCase;

/**
 * White-box tests for the #118 muxed request inbox correctness invariants: token routing, uniqueness,
 * the no-late-leak discard, the foreign-base guard, the slow-consumer exemption, and terminal reset.
 * These drive the private mux primitives directly (reflection), so they pin the invariants regardless
 * of the request()/requestMany() wrappers.
 */
final class MuxRequestInboxInternalsTest extends TestCase
{
    use OwnsTestResources;

    protected function tearDown(): void
    {
        // Every client and connection a test makes is registered as it is constructed (#183), weakly: the shutdown
        // closes what is left and checks that nothing goes on running into the next test.
        $this->releaseOwnedResources();
    }

    private function connection(?NatsOptions $options = null): NatsConnection
    {
        return $this->own(new NatsConnection($options ?? new NatsOptions(), new FakeTransport()));
    }

    private function message(string $subject): NatsMessage
    {
        return new NatsMessage(subject: $subject, sid: 1, replyTo: null, payload: 'x');
    }

    /** dispatchMuxReply routes a reply to ONLY the waiter whose token matches the reply subject. */
    public function testDispatchMuxReplyRoutesReplyToItsTokenWaiter(): void
    {
        $connection = $this->connection();
        $this->setPrivate($connection, 'muxBase', '_INBOX.base');

        $aCalls = 0;
        $bCalls = 0;
        $this->invokePrivate($connection, 'registerMuxWaiter', 'a', function (NatsMessage $m) use (&$aCalls): void {
            $aCalls++;
        }, new DeferredCancellation(), 'svc.echo');
        $this->invokePrivate($connection, 'registerMuxWaiter', 'b', function (NatsMessage $m) use (&$bCalls): void {
            $bCalls++;
        }, new DeferredCancellation(), 'svc.echo');

        $this->invokePrivate($connection, 'dispatchMuxReply', $this->message('_INBOX.base.a'));

        self::assertSame(1, $aCalls);
        self::assertSame(0, $bCalls);
    }

    /** A reply whose token has no live waiter (removed / never registered) is discarded, not misrouted. */
    public function testDispatchMuxReplyDropsReplyForRemovedOrUnknownToken(): void
    {
        $connection = $this->connection();
        $this->setPrivate($connection, 'muxBase', '_INBOX.base');

        $calls = 0;
        $this->invokePrivate($connection, 'registerMuxWaiter', 'a', function (NatsMessage $m) use (&$calls): void {
            $calls++;
        }, new DeferredCancellation(), 'svc.echo');
        $this->invokePrivate($connection, 'removeMuxWaiter', 'a');

        // Late/duplicate reply for the now-removed token 'a', and a reply for a never-registered token.
        $this->invokePrivate($connection, 'dispatchMuxReply', $this->message('_INBOX.base.a'));
        $this->invokePrivate($connection, 'dispatchMuxReply', $this->message('_INBOX.base.zzz'));

        self::assertSame(0, $calls);
        self::assertSame([], $this->getPrivate($connection, 'muxRequests'), 'the wake-up goes with the request (#180)');
        self::assertSame([], $this->getPrivate($connection, 'muxRequestsBySubject'), 'and so does its listing by subject (#291)');
    }

    /** A reply addressed to a DIFFERENT base (wrong prefix) never reaches a waiter (the strncmp guard). */
    public function testDispatchMuxReplyRejectsForeignBaseSubject(): void
    {
        $connection = $this->connection();
        $this->setPrivate($connection, 'muxBase', '_INBOX.mine');

        $calls = 0;
        $this->invokePrivate($connection, 'registerMuxWaiter', 'a', function (NatsMessage $m) use (&$calls): void {
            $calls++;
        }, new DeferredCancellation(), 'svc.echo');

        // Foreign base of the SAME length as muxBase, so the token-strip (strlen(base)+1) lines up on the
        // 'a' suffix: WITHOUT the prefix guard the reply would be mis-delivered to waiter 'a'; WITH it the
        // strncmp mismatch drops it. Asserting 0 calls thus pins the guard (and kills its return removal).
        $this->invokePrivate($connection, 'dispatchMuxReply', $this->message('_INBOX.evil.a'));

        self::assertSame(0, $calls);
    }

    /** newMuxToken() yields pairwise-distinct tokens within an epoch (uniqueness by construction). */
    public function testNewMuxTokenProducesDistinctTokens(): void
    {
        $connection = $this->connection();

        $tokens = [];
        for ($i = 0; $i < 5000; $i++) {
            $tokens[] = $this->invokePrivate($connection, 'newMuxToken');
        }

        self::assertCount(5000, array_unique($tokens));
    }

    /** The mux sid is exempt from the slow-consumer count bound: it never drops, even far past the limit. */
    public function testUnboundedSidBypassesSlowConsumerDrop(): void
    {
        $connection = $this->connection(new NatsOptions(maxPendingMessagesPerSubscription: 2, slowConsumerPolicy: SlowConsumerPolicy::DropOldest));

        // An earlier read left the queue full.
        $sid = 1;
        $queue = new \SplQueue();
        $queue->enqueue($this->message('_INBOX.base.a'));
        $queue->enqueue($this->message('_INBOX.base.a'));
        $this->setPrivate($connection, 'pendingMessages', [$sid => $queue]);
        $this->setPrivate($connection, 'unboundedSids', [$sid => true]);

        for ($i = 0; $i < 3; $i++) {
            $this->enqueueMessage($connection, $sid, $this->message('_INBOX.base.a'));
        }

        /** @var array<int, \SplQueue<NatsMessage>> $pending */
        $pending = $this->getPrivate($connection, 'pendingMessages');
        // All 5 retained despite the limit of 2 - nothing dropped.
        self::assertSame(5, $pending[$sid]->count());
    }

    /** A NON-exempt sid keeps the bound: Error policy throws once the pending queue is full. */
    public function testNonExemptSidStillDropsUnderSlowConsumerPolicy(): void
    {
        $connection = $this->connection(new NatsOptions(maxPendingMessagesPerSubscription: 2, slowConsumerPolicy: SlowConsumerPolicy::Error));

        $sid = 1;
        $queue = new \SplQueue();
        $queue->enqueue($this->message('a'));
        $queue->enqueue($this->message('b'));
        $this->setPrivate($connection, 'pendingMessages', [$sid => $queue]);
        // Not in unboundedSids -> the bound applies.

        $this->expectException(ConnectionException::class);
        $this->expectExceptionMessage('Subscription queue overflow for sid ' . $sid);
        $this->enqueueMessage($connection, $sid, $this->message('c'));
    }

    /** A terminal close resets all mux state so the next connect() starts a fresh epoch. */
    public function testReleaseRuntimeStateClearsMuxState(): void
    {
        $connection = $this->connection();
        $this->setPrivate($connection, 'muxBase', '_INBOX.old');
        $this->setPrivate($connection, 'muxSid', 7);
        $wake = new DeferredCancellation();
        $this->invokePrivate($connection, 'registerMuxWaiter', 'a', static function (NatsMessage $m): void {}, $wake, 'svc.echo');
        $this->setPrivate($connection, 'unboundedSids', [7 => true]);

        $this->invokePrivate($connection, 'releaseRuntimeState');

        self::assertNull($this->getPrivate($connection, 'muxBase'));
        self::assertNull($this->getPrivate($connection, 'muxSid'));
        self::assertSame([], $this->getPrivate($connection, 'muxRequests'), 'the wake-ups go with the requests (#180)');
        self::assertSame([], $this->getPrivate($connection, 'muxRequestsBySubject'), 'and so do their listings by subject (#291)');
        self::assertFalse($wake->isCancelled(), 'a terminal close drops the wake-ups without firing them: the reads fail with the closed connection, and a fired one would make a read return at once');
        self::assertSame([], $this->getPrivate($connection, 'unboundedSids'));
    }

    /** dropSubscriptionState clears the unbounded flag so it never outlives its sid. */
    public function testDropSubscriptionStateClearsUnboundedFlag(): void
    {
        $connection = $this->connection();
        $this->setPrivate($connection, 'unboundedSids', [5 => true]);

        $this->invokePrivate($connection, 'dropSubscriptionState', 5);

        self::assertSame([], $this->getPrivate($connection, 'unboundedSids'));
    }

    /**
     * The set-up of the inbox writes every UNSUB it owes for muxes dropped before, in order, ahead of its SUB and in the
     * same write, taken as the write is made (#213): two owed sids, 7 and 8, go out as "UNSUB 7", "UNSUB 8", then the
     * SUB and its PING, and nothing is owed afterwards.
     */
    public function testTheSetUpWritesEveryOwedUnsubscribeAheadOfItsSub(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $transport->onWrite = static function (string $bytes): array {
            $head = strtok($bytes, "\r\n");
            if ($head === false || !str_starts_with($head, 'PUB svc.echo ')) {
                return [];
            }

            return [sprintf("MSG %s 1 2\r\nok\r\n", explode(' ', $head)[2])];
        };
        $connection = $this->own(new NatsConnection(new NatsOptions(pingIntervalSeconds: 0), $transport));
        $connection->connect()->await();
        $this->setPrivate($connection, 'muxSidsToRelease', [7, 8]);

        self::assertSame('ok', $connection->request('svc.echo', 'x', 1_000)->await()->payload);

        $installs = array_values(array_filter($transport->writes, static fn(string $bytes): bool => str_contains($bytes, 'SUB _INBOX.')));
        self::assertCount(1, $installs);
        self::assertMatchesRegularExpression('/^UNSUB 7\r\nUNSUB 8\r\nSUB _INBOX\.[0-9a-f]+\.\* 1\r\nPING\r\n$/', $installs[0]);
        self::assertSame([], $this->getPrivate($connection, 'muxSidsToRelease'));
        $connection->disconnect()->await();
    }

    /**
     * The drain releases the reply inbox together with every UNSUB still owed for muxes dropped before, in one write,
     * once its delivery phase is over (#213): with sid 7 owed and the inbox on sid 1, the drain writes "UNSUB 7" and
     * "UNSUB 1" together, and owes nothing afterwards.
     */
    public function testTheDrainReleasesTheReplyInboxWithEveryOwedUnsubscribeInOneWrite(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $transport->onWrite = static function (string $bytes): array {
            $frames = [];
            $head = strtok($bytes, "\r\n");
            if ($head !== false && str_starts_with($head, 'PUB svc.echo ')) {
                $frames[] = sprintf("MSG %s 1 2\r\nok\r\n", explode(' ', $head)[2]);
            }

            if (str_contains($bytes, "PING\r\n")) {
                $frames[] = "PONG\r\n";
            }

            return $frames;
        };
        $connection = $this->own(new NatsConnection(new NatsOptions(pingIntervalSeconds: 0), $transport));
        $connection->connect()->await();
        self::assertSame('ok', $connection->request('svc.echo', 'x', 1_000)->await()->payload);
        $this->setPrivate($connection, 'muxSidsToRelease', [7]);

        $connection->drain()->await();

        self::assertContains("UNSUB 7\r\nUNSUB 1\r\n", $transport->writes);
        self::assertSame([], $this->getPrivate($connection, 'muxSidsToRelease'));
    }

    private function invokePrivate(object $object, string $method, mixed ...$args): mixed
    {
        $ref = new \ReflectionMethod($object, $method);

        return $ref->invoke($object, ...$args);
    }

    /**
     * Queues a message through the real intake path, the way handleFrame() does, and returns what the
     * intake reported (a drop policy's report).
     *
     * @return list<array{\Throwable, string}>
     */
    private function enqueueMessage(NatsConnection $connection, int $sid, NatsMessage $message): array
    {
        $reports = [];
        (new \ReflectionMethod($connection, 'enqueueMessage'))->invokeArgs($connection, [$sid, $message, &$reports]);

        return $reports;
    }

    private function setPrivate(object $object, string $property, mixed $value): void
    {
        $ref = new \ReflectionProperty($object, $property);
        $ref->setValue($object, $value);
    }

    private function getPrivate(object $object, string $property): mixed
    {
        $ref = new \ReflectionProperty($object, $property);

        return $ref->getValue($object);
    }
}
