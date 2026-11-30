<?php

declare(strict_types=1);

namespace IDCT\NATS\Tests\Unit;

use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;
use IDCT\NATS\Core\NatsMessage;
use IDCT\NATS\Exception\JetStreamException;
use IDCT\NATS\JetStream\Consumers\PullPipelineConfig;
use IDCT\NATS\JetStream\Consumers\PullPipelineControl;
use IDCT\NATS\Tests\Support\FakeTransport;
use IDCT\NATS\Tests\Support\OwnsTestResources;
use IDCT\NATS\Tests\Support\PullServerTrait;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

use function Amp\delay;

/**
 * End-to-end tests for the #120 pipelined pull engine (JetStreamContext::consumePipelined via
 * PullConsumerIterator::handle()). Uses the shared {@see PullServerTrait} harness, which delivers
 * frames exactly as a real server does: DATA on the message's original subject with a $JS.ACK reply
 * (no token), STATUS on the pull's reply token - so token-less data is attributed FIFO to the oldest
 * open pull and statuses correlate by token.
 */
final class PullPipelineTest extends TestCase
{
    use OwnsTestResources;

    use PullServerTrait;

    protected function tearDown(): void
    {
        // Every client and connection a test makes is registered as it is constructed (#183), weakly: the shutdown
        // closes what is left and checks that nothing goes on running into the next test.
        $this->releaseOwnedResources();
    }

    public function testSinglePullDeliversItsBatch(): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        $this->pullServer($transport, 'S', 'C', [
            [['msg' => 'a'], ['msg' => 'b']],
        ]);
        $js = $this->context($transport);

        $received = [];
        $processed = $js->pullConsumer('S', 'C')
            ->setBatching(2)
            ->setIterations(1)
            ->handle(function (NatsMessage $m) use (&$received): void {
                $received[] = $m->payload;
            })->await();

        self::assertSame(2, $processed);
        self::assertSame(['a', 'b'], $received);

        // One long-lived pull inbox SUB, and exactly one UNSUB at teardown (no per-pull churn).
        $subs = array_filter($transport->writes, static fn(string $w): bool => str_starts_with($w, 'SUB _INBOX.JS.PULL.'));
        $unsubs = array_filter($transport->writes, static fn(string $w): bool => str_starts_with($w, 'UNSUB '));
        self::assertCount(1, $subs);
        self::assertCount(1, $unsubs);
    }

    /** @return int count of pull-request PUBs written so far */
    private function pullPubCount(FakeTransport $transport): int
    {
        return count(array_filter(
            $transport->writes,
            static fn(string $w): bool => str_starts_with($w, 'PUB $JS.API.CONSUMER.MSG.NEXT.'),
        ));
    }

    public function testOverlapIssuesSecondPullBeforeDrainingTheFirst(): void
    {
        // Infinite, depth=2: two pulls each deliver one message, then a terminal 409 stops the run.
        $transport = new FakeTransport($this->infoAndPong());
        $this->pullServer($transport, 'S', 'C', [
            [['msg' => 'a']],
            [['msg' => 'b']],
            [['status' => 409, 'desc' => 'Consumer Deleted']],
        ]);
        $js = $this->context($transport);

        $pubsAtFirstDelivery = null;
        $processed = $js->pullConsumer('S', 'C')
            ->setBatching(1)
            ->setDepth(2)
            ->handle(function (NatsMessage $m) use (&$pubsAtFirstDelivery, $transport): void {
                // batch=1 must STILL pipeline: with depth=2 both pulls are issued before the first is
                // drained, so by the first delivery there are already 2 pull PUBs on the wire.
                $pubsAtFirstDelivery ??= $this->pullPubCount($transport);
            })->await();

        self::assertSame(2, $processed);
        self::assertSame(2, $pubsAtFirstDelivery, 'depth=2 must issue pull #2 before draining pull #1 (overlap)');
    }

    public function testFiniteModeIssuesExactlyNPullsAndStopsOnFirstEmpty(): void
    {
        // Finite N=3 is serial (effDepth=1). Pull #1 delivers, pull #2 is a 404 -> finite stops there:
        // exactly 2 pulls on the wire, total = pull #1's messages, no 3rd pull.
        $transport = new FakeTransport($this->infoAndPong());
        $this->pullServer($transport, 'S', 'C', [
            [['msg' => 'a'], ['msg' => 'b']],
            [['status' => 404, 'desc' => 'No Messages']],
        ]);
        $js = $this->context($transport);

        $processed = $js->pullConsumer('S', 'C')
            ->setBatching(2)
            ->setIterations(3)
            ->handle(static function (): void {})->await();

        self::assertSame(2, $processed);
        self::assertSame(2, $this->pullPubCount($transport), 'finite mode must stop on the first empty (404), not issue N=3');
    }

    public function testTerminalStatusStopsAndReportsOnErrorExactlyOnce(): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        $this->pullServer($transport, 'S', 'C', [
            [['status' => 409, 'desc' => 'Consumer Deleted']],
        ]);
        $js = $this->context($transport);

        $errors = [];
        $processed = $js->pullConsumer('S', 'C')
            ->setOnError(static function (\Throwable $e) use (&$errors): void {
                $errors[] = $e;
            })
            ->handle(static function (): void {})->await();

        self::assertSame(0, $processed);
        self::assertCount(1, $errors);
        self::assertInstanceOf(JetStreamException::class, $errors[0]);
        self::assertStringContainsString('Consumer Deleted', $errors[0]->getMessage());
    }

    /**
     * A 503 (no JS API responder - server restart window, JetStream still wiring up after a
     * reconnect, a leader election) is TRANSIENT: an infinite run must poll through it like the
     * sibling "409 Leadership Change" (and like publish()'s ADR-21 retry), not die on it. The first
     * 503 of a streak fires onError once as an operator signal; delivery re-arms the signal, and a
     * genuinely terminal status afterwards still stops the run. Pre-fix the 503 was terminal.
     */
    public function testInfiniteRunPollsThroughTransientNoResponders(): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        $this->pullServer($transport, 'S', 'C', [
            [['status' => 503, 'desc' => 'No Responders Available For Request']],
            [['msg' => 'a']],
            [['status' => 409, 'desc' => 'Consumer Deleted']],
        ]);
        $js = $this->context($transport);

        $errors = [];
        $received = [];
        $processed = $js->pullConsumer('S', 'C')
            ->setOnError(static function (\Throwable $e) use (&$errors): void {
                $errors[] = $e;
            })
            ->handle(static function (NatsMessage $m) use (&$received): void {
                $received[] = $m->payload;
            })->await();

        self::assertSame(1, $processed, 'the run must survive the transient 503 and process the next pull');
        self::assertSame(['a'], $received);
        self::assertCount(2, $errors, 'exactly one 503 signal plus the terminal 409 report');
        self::assertInstanceOf(JetStreamException::class, $errors[0]);
        self::assertSame(503, $errors[0]->getCode());
        self::assertInstanceOf(JetStreamException::class, $errors[1]);
        self::assertStringContainsString('Consumer Deleted', $errors[1]->getMessage());
    }

    /**
     * The headline pre-fix failure: with NO onError configured, an infinite worker hitting a
     * momentary 503 terminated permanently and handle() resolved NORMALLY with the processed count -
     * indistinguishable from a clean drain, zero error signal, messages piling up in the stream. It
     * must keep consuming instead.
     */
    public function testInfiniteRunWithoutOnErrorSurvivesTransientNoResponders(): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        $this->pullServer($transport, 'S', 'C', [
            [['status' => 503, 'desc' => 'No Responders Available For Request']],
            [['msg' => 'a']],
            [['status' => 409, 'desc' => 'Consumer Deleted']],
        ]);
        $js = $this->context($transport);

        $processed = $js->pullConsumer('S', 'C')
            ->handle(static function (): void {})->await();

        self::assertSame(1, $processed, 'pre-fix this resolved 0: the worker died silently on the 503');
    }

    /**
     * The one-shot no-responders signal re-arms on any routine NON-503 retire (404/408/...), not
     * only on a delivery: a 404 proves the JS API answers again, so a LATER outage on an idle
     * stream (which may never deliver between outages) must be reported too - delivery-only
     * re-arm left every outage after the first invisible for exactly the consumers least able to
     * notice one any other way.
     */
    public function testNoRespondersSignalReArmsAfterRoutineNonEmptyGap(): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        $this->pullServer($transport, 'S', 'C', [
            [['status' => 503, 'desc' => 'No Responders Available For Request']],
            [['status' => 404, 'desc' => 'No Messages']],
            [['status' => 503, 'desc' => 'No Responders Available For Request']],
            [['status' => 409, 'desc' => 'Consumer Deleted']],
        ]);
        $js = $this->context($transport);

        $errors = [];
        $processed = $js->pullConsumer('S', 'C')
            ->setOnError(static function (\Throwable $e) use (&$errors): void {
                $errors[] = $e;
            })
            ->handle(static function (): void {})->await();

        self::assertSame(0, $processed);
        self::assertCount(3, $errors, 'both 503 outages plus the terminal 409 must be reported');
        self::assertSame(503, $errors[0]->getCode());
        self::assertSame(503, $errors[1]->getCode(), 'the second outage must be reported after the 404 re-armed the signal');
        self::assertStringContainsString('Consumer Deleted', $errors[2]->getMessage());
    }

    /**
     * A permission-rejected pull reply inbox can never deliver a reply: every pull retires as a
     * silent client-side deadline (classified routine), so pre-fix the engine spun FOREVER with
     * zero signal on any channel - handle() never returned and onError never fired. It must fail
     * fast with a clear, catchable configuration error (#167's pull twin). The message names the
     * wildcard of the connection's own inbox prefix, the one the pull inbox is under (#283):
     * `_INBOX.JS.PULL.>` by default, `acc.JS.PULL.>` with the prefix `acc`.
     */
    #[DataProvider('inboxPrefixes')]
    public function testPermissionRejectedPullInboxFailsFastInsteadOfSpinning(?string $inboxPrefix, string $wildcard): void
    {
        $transport = new FakeTransport($this->infoAndPong());

        // The pull harness's responder, for a pull nothing answers, under the connection's prefix: the
        // PING behind the pull inbox's SUB and behind an UNSUB is answered, and the SUB gets the
        // server's async permissions -ERR naming the exact subject, as a real server does.
        $pullInboxSub = 'SUB ' . ($inboxPrefix ?? '_INBOX') . '.JS.PULL.';
        $rejectedSubject = null;
        $transport->onWrite = static function (string $bytes) use ($pullInboxSub, &$rejectedSubject): array {
            $head = strtok($bytes, "\r\n");
            if (is_string($head) && str_starts_with($head, 'UNSUB ')) {
                return self::pongsFor($bytes);
            }

            if (!is_string($head) || !str_starts_with($head, $pullInboxSub)) {
                return [];
            }

            $subject = explode(' ', $head)[1] ?? '';
            $rejectedSubject = $subject;

            return [...self::pongsFor($bytes), "-ERR 'Permissions Violation for Subscription to \"" . $subject . "\"'\r\n"];
        };

        $options = $inboxPrefix === null ? new NatsOptions() : new NatsOptions(inboxPrefix: $inboxPrefix);
        $client = $this->own(new NatsClient($options, $transport));
        $client->connect()->await();
        $js = $client->jetStream();

        $startedNs = hrtime(true);
        try {
            $js->pullConsumer('S', 'C')
                ->setExpiresMs(300)
                ->handle(static function (): void {})->await(new \Amp\TimeoutCancellation(10.0));
            self::fail('a permission-rejected pull inbox must fail the run');
        } catch (JetStreamException $e) {
            // The message is the operator's signal for a permissions misconfiguration; pin the FULL
            // wording (subject, server error, wildcard to grant, remedy) so no fragment can be
            // dropped or reordered without failing here.
            self::assertIsString($rejectedSubject);
            self::assertSame(
                'Pull consumer reply inbox "' . $rejectedSubject . '" was rejected by server permissions: '
                . "'Permissions Violation for Subscription to \"" . $rejectedSubject . "\"'"
                . '. Grant the account subscribe permission for the pull '
                . 'reply-inbox wildcard "' . $wildcard . '" '
                . 'to use pull consumers.',
                $e->getMessage(),
            );
            if ($inboxPrefix !== null) {
                self::assertStringNotContainsString('_INBOX', $e->getMessage());
            }
        }

        self::assertLessThan(8.0, (hrtime(true) - $startedNs) / 1e9, 'the failure must be prompt, not an eventual timeout');
    }

    /**
     * The connection's inbox prefix (null: none, the default `_INBOX`) and the pull inbox wildcard the
     * rejection names under it.
     *
     * @return iterable<string, array{?string, string}>
     */
    public static function inboxPrefixes(): iterable
    {
        yield 'default' => [null, '_INBOX.JS.PULL.>'];
        yield 'acc' => ['acc', 'acc.JS.PULL.>'];
    }

    public function testStopAbandonsRemainingBatch(): void
    {
        // One pull of batch 3; the handler stops after the first message -> the rest are abandoned.
        $transport = new FakeTransport($this->infoAndPong());
        $this->pullServer($transport, 'S', 'C', [
            [['msg' => 'a'], ['msg' => 'b'], ['msg' => 'c']],
        ]);
        $js = $this->context($transport);

        $iter = $js->pullConsumer('S', 'C')->setBatching(3);
        $received = [];
        $processed = $iter->handle(function (NatsMessage $m) use (&$received, $iter): void {
            $received[] = $m->payload;
            $iter->stop();
        })->await();

        self::assertSame(1, $processed);
        self::assertSame(['a'], $received);
    }

    public function testGroupedUnpinnedRunFansOutAfterFirstDelivery(): void
    {
        // Review finding #1 (#120): a priority group under the overflow/prioritized policy never emits a
        // Nats-Pin-Id, so its pin stays null for the whole run. The engine must pull serially ONLY until
        // its first (bootstrap) delivery - not forever - then fan out to setDepth(). gen1 (serial): pull#0
        // delivers 'a'; gen2 (fanned to depth 2): pull#1 delivers 'b' and pull#2 is a terminal 409, so BOTH
        // gen2 pulls are already on the wire by the time 'b' is delivered (3 pull PUBs). If depth stayed
        // clamped to 1 (the bug), only 2 pulls would be on the wire at 'b'.
        $transport = new FakeTransport($this->infoAndPong());
        $this->pullServer($transport, 'S', 'C', [
            [['msg' => 'a']],
            [['msg' => 'b']],
            [['status' => 409, 'desc' => 'Consumer Deleted']],
        ]);
        $js = $this->context($transport);

        $pubsAtB = null;
        $received = [];
        $js->pullConsumer('S', 'C')
            ->setBatching(1)
            ->setDepth(2)
            ->setGroup('g')
            ->handle(function (NatsMessage $m) use (&$pubsAtB, &$received, $transport): void {
                $received[] = $m->payload;
                if ($m->payload === 'b') {
                    $pubsAtB = $this->pullPubCount($transport);
                }
            })->await();

        self::assertSame(['a', 'b'], $received);
        self::assertSame(3, $pubsAtB, 'an un-pinned group must fan out to setDepth() after its first delivery, not stay serial');
    }

    public function testPinnedGroupReserializesPinRecaptureAfterStalePin(): void
    {
        // #170: a pinned_client group (its deliveries carry a Nats-Pin-Id) captures a pin and fans out to
        // setDepth(). If a later 423 CLEARS the pin, the group must RE-SERIALIZE - pull one at a time to
        // re-capture the pin cleanly - rather than racing pin-less pulls at full depth again. gen1 (serial):
        // pull#0 delivers 'a' + pin p1 -> pinned, everPinned latched. gen2 (fanned to 2): pull#1 & pull#2
        // both 423 -> the pin is cleared. gen3 MUST be serial (everPinned && pin===null): pull#3 alone
        // re-captures with 'b' + p2. So exactly 4 pull PUBs are on the wire when 'b' is delivered. Without
        // the #170 re-serialization, gen3 would fan out (anyDelivered && pin===null), issuing pull#3 AND
        // pull#4 before 'b' -> 5 PUBs at 'b'.
        $transport = new FakeTransport($this->infoAndPong());
        $this->pullServer($transport, 'S', 'C', [
            [['msg' => 'a', 'pin' => 'p1']],                        // pull#0: bootstrap (serial), captures p1
            [['status' => 423, 'desc' => 'Nats-Pin-Id Mismatch']], // pull#1: stale pin -> clears pin
            [['status' => 423, 'desc' => 'Nats-Pin-Id Mismatch']], // pull#2: stale pin (fanned sibling)
            [['msg' => 'b', 'pin' => 'p2']],                       // pull#3: re-capture (must be serial)
            [['status' => 409, 'desc' => 'Consumer Deleted']],     // terminal
            [['status' => 409, 'desc' => 'Consumer Deleted']],     // terminal (spare, in case of fan-out)
        ]);
        $js = $this->context($transport);

        $pubsAtB = null;
        $received = [];
        $js->pullConsumer('S', 'C')
            ->setBatching(1)
            ->setDepth(2)
            ->setGroup('g')
            ->handle(function (NatsMessage $m) use (&$pubsAtB, &$received, $transport): void {
                $received[] = $m->payload;
                if ($m->payload === 'b') {
                    $pubsAtB = $this->pullPubCount($transport);
                }
            })->await();

        self::assertSame(['a', 'b'], $received);
        self::assertSame(4, $pubsAtB, 'after a 423 pin loss, a pinned group must re-serialize its pin re-capture, not fan out');
    }

    public function testDeliveringPipelineIsNotClampedByInterleavedNoWaitEmpties(): void
    {
        // #169 repro: no_wait + depth 2 with steady traffic below depth*batch, so tail pulls race an
        // already-drained stream and 404 immediately while head pulls keep delivering. A single tail
        // empty must NOT latch the idle drain (streak 1 < depth 2): the pipeline keeps refilling at
        // full depth with no backoff pause and no serial clamp. Pre-#169, each interleaved 404 latched
        // the drain and forced a backoff + serial generation: only 5 pulls would reach the wire.
        $transport = new FakeTransport($this->infoAndPong());
        $this->pullServer($transport, 'S', 'C', [
            [['msg' => 'a']],                                   // pull#0: delivers (streak 0, refills #2)
            [['status' => 404, 'desc' => 'No Messages']],       // pull#1: streak 1 < 2 -> NO latch, refills #3
            [['msg' => 'b']],                                   // pull#2: delivers (streak 0, refills #4)
            [['status' => 404, 'desc' => 'No Messages']],       // pull#3: streak 1 -> NO latch, refills #5
            [['status' => 409, 'desc' => 'Consumer Deleted']],  // pull#4: terminal stops the run
            [['status' => 409, 'desc' => 'Consumer Deleted']],  // pull#5: already on the wire at full depth
        ]);
        $js = $this->context($transport);

        $received = [];
        $js->pullConsumer('S', 'C')
            ->setBatching(1)
            ->setDepth(2)
            ->setNoWait(true)
            ->setOnError(static function (): void {})
            ->handle(function (NatsMessage $m) use (&$received): void {
                $received[] = $m->payload;
            })->await();

        self::assertSame(['a', 'b'], $received);
        self::assertSame(6, $this->pullPubCount($transport), 'interleaved no_wait empties must not clamp a delivering pipeline to serial');
    }

    public function testProductiveThenIdleStreamStillBacksOff(): void
    {
        // #169 soundness (the trap that sank the first fix attempt): the streak must survive the
        // engine's CONTINUOUS REFILL, so a stream that delivers and then goes idle still accumulates
        // consecutive empty retires to the latch and backs off - a per-generation "delivered" flag
        // would never reset (inflight rarely drains) and would disable the idle backoff forever.
        // Here: one delivery, then three no_wait 404s (streak 1 refill, 2 latch, 3 drain-out) ->
        // warranted boundary (>=10ms pacing) -> serial terminal generation: exactly 5 pulls.
        $transport = new FakeTransport($this->infoAndPong());
        $this->pullServer($transport, 'S', 'C', [
            [['msg' => 'a']],                                   // pull#0: delivers (streak resets)
            [['status' => 404, 'desc' => 'No Messages']],       // pull#1: streak 1 (refills #3)
            [['status' => 404, 'desc' => 'No Messages']],       // pull#2: streak 2 -> latch
            [['status' => 404, 'desc' => 'No Messages']],       // pull#3: drains out -> backoff boundary
            [['status' => 409, 'desc' => 'Consumer Deleted']],  // pull#4: serial terminal
        ]);
        $js = $this->context($transport);

        $startNs = hrtime(true);
        $received = [];
        $js->pullConsumer('S', 'C')
            ->setBatching(1)
            ->setDepth(2)
            ->setNoWait(true)
            ->setOnError(static function (): void {})
            ->handle(function (NatsMessage $m) use (&$received): void {
                $received[] = $m->payload;
            })->await();
        $elapsedNs = hrtime(true) - $startNs;

        self::assertSame(['a'], $received);
        self::assertSame(5, $this->pullPubCount($transport), 'the post-delivery idle streak must clamp the next generation serial');
        // The warranted boundary paced the relaunch (first backoff step is 10ms); a fix that disabled
        // the idle backoff after any delivery would relaunch instantly at full depth.
        self::assertGreaterThanOrEqual(9_000_000, $elapsedNs, 'a productive-then-idle no_wait stream must still be paced');
    }

    public function testDrainFinishesInFlightBatchThenStops(): void
    {
        // One pull of batch 3; the handler drains after the first message -> the whole in-flight batch
        // is delivered, but no further pull is issued.
        $transport = new FakeTransport($this->infoAndPong());
        $this->pullServer($transport, 'S', 'C', [
            [['msg' => 'a'], ['msg' => 'b'], ['msg' => 'c']],
        ]);
        $js = $this->context($transport);

        $iter = $js->pullConsumer('S', 'C')->setBatching(3)->setDepth(1);
        $received = [];
        $processed = $iter->handle(function (NatsMessage $m) use (&$received, $iter): void {
            $received[] = $m->payload;
            $iter->drain();
        })->await();

        self::assertSame(3, $processed);
        self::assertSame(['a', 'b', 'c'], $received);
        self::assertSame(1, $this->pullPubCount($transport), 'drain must not issue a further pull');
    }

    /**
     * stop() latched while the engine is suspended OUTSIDE the retire phase (here: inside a pull
     * request's own publish) must end the run at the next loop turn's stop check - before any
     * further pull is issued - not wait for a retire/deadline to notice it. The latch is armed
     * event-driven, by the wire itself: the harness responder calls stop() the instant the 3rd
     * CONSUMER.MSG.NEXT PUB is written, so there is no wall-clock race anywhere.
     */
    public function testStopLatchedOutsideRetirePhaseEndsRunAtNextLoopTurn(): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        $this->pullServer($transport, 'S', 'C', [
            [['status' => 404, 'desc' => 'No Messages']],
            [['status' => 404, 'desc' => 'No Messages']],
            [['status' => 404, 'desc' => 'No Messages']],
            // Spare: must never be pulled - a run that survives the stop would consume it.
            [['status' => 404, 'desc' => 'No Messages']],
        ]);
        $js = $this->context($transport);

        $iter = $js->pullConsumer('S', 'C')->setBatching(1)->setDepth(1);

        // Chain onto the harness responder: latch stop() the moment the 3rd pull request hits the
        // wire. The engine is then suspended in that pull's publish await, so the ONLY stop check
        // it can encounter next is the loop-top one (retire ran before the issue phase).
        $inner = $transport->onWrite;
        $pulls = 0;
        $transport->onWrite = static function (string $bytes) use ($inner, $iter, &$pulls): array {
            $frames = $inner !== null ? $inner($bytes) : [];
            if (str_starts_with($bytes, 'PUB $JS.API.CONSUMER.MSG.NEXT.') && ++$pulls === 3) {
                $iter->stop();
            }

            return $frames;
        };

        $processed = $iter->handle(static function (): void {})->await();

        self::assertSame(0, $processed);
        self::assertSame(3, $this->pullPubCount($transport), 'stop() latched at the 3rd pull must end the run without a 4th pull');
        // The long-lived pull inbox is still released exactly once on the stop exit path.
        $unsubs = array_filter($transport->writes, static fn(string $w): bool => str_starts_with($w, 'UNSUB '));
        self::assertCount(1, $unsubs);
    }

    /**
     * FIX2 heartbeat semantics of the engine (driven directly via consumePipelined(), since the
     * public iterator never sets idle_heartbeat): a route-wide heartbeat miss (2 x idle_heartbeat of
     * total silence) is a WAKE-UP, not a terminal error. The engine must bound its first read
     * segment by the miss deadline (a second read segment proves the early wake), then keep waiting
     * to the per-pull deadline, retire the silent pull as a routine empty, and - in finite mode with
     * a null status code - end WITHOUT onError. fetchBatch() by contrast throws on the same silence;
     * this pins the engine's deliberately different contract.
     */
    public function testIdleHeartbeatMissWakesTheEngineButIsNotTerminal(): void
    {
        $transport = new FakeTransport($this->infoAndPong(), blockWhenEmpty: true);
        $client = $this->own(new NatsClient(new NatsOptions(pingIntervalSeconds: 0), $transport));
        $client->connect()->await();

        $errors = [];
        $cfg = new PullPipelineConfig(
            batch: 1,
            expiresMs: 300,
            depth: 1,
            iterations: 1,
            noWait: false,
            grouped: false,
            pullFields: [],
            // Miss deadline (2 x 100ms = 200ms) fires long before the pull deadline (300+1000ms).
            idleHeartbeatNs: 100_000_000,
            onError: static function (JetStreamException $e) use (&$errors): void {
                $errors[] = $e;
            },
        );
        $ctl = new PullPipelineControl(
            stopFn: static fn(): bool => false,
            drainFn: static fn(): bool => false,
            getPinFn: static fn(): ?string => null,
            setPinFn: static function (?string $pinId): void {},
        );

        $startNs = hrtime(true);
        $processed = $client->jetStream()->consumePipelined('S', 'C', $cfg, static function (): void {}, $ctl)->await();
        $elapsedNs = hrtime(true) - $startNs;

        self::assertSame(0, $processed);
        self::assertSame([], $errors, 'a silent-deadline finite retire is terminal WITHOUT onError; the heartbeat miss alone must never be reported');
        // Non-terminal: the run rode all the way to the per-pull deadline (expires + 1000ms slack)
        // instead of dying at the 200ms miss the way fetchBatch() does.
        self::assertGreaterThanOrEqual(1_250_000_000, $elapsedNs, 'a heartbeat miss must not terminate the pull early');
        // The wake happened: the wait was split into a read bounded by the miss deadline plus at
        // least one more to the pull deadline - a SINGLE deadline-bounded read means no wake
        // occurred (the regression this pins). >= 2 rather than exactly 2: an instrumented (xdebug
        // coverage) run can skew the cancellation timers enough to split the wait into an extra
        // segment, which is still a correct early wake (#70 family).
        self::assertGreaterThanOrEqual(2, $transport->startedReads, 'the miss deadline must bound the first read segment');
    }

    /**
     * A sibling pull whose deadline expires while the handler is busy must be retired on the next
     * loop turn WITHOUT the engine trying to build a read wait from the already-negative remainder
     * (a negative TimeoutCancellation throws) and without blocking on a read first: the pump phase
     * loops straight back to retire when the earliest deadline is already due. The run then
     * continues - refilling the pipeline and surfacing the real terminal status - rather than
     * crashing or hanging.
     */
    public function testExpiredSiblingDeadlineDuringSlowHandlerRetiresWithoutBlocking(): void
    {
        $transport = new FakeTransport($this->infoAndPong(), blockWhenEmpty: true);
        $this->pullServer($transport, 'S', 'C', [
            [['msg' => 'a']],                                   // pull#0: delivers; its handler is slow
            [],                                                 // pull#1: never answered -> expires mid-handler
            [['status' => 409, 'desc' => 'Consumer Deleted']],  // pull#2: refill, real terminal
            [['status' => 409, 'desc' => 'Consumer Deleted']],  // pull#3: refill sibling (fan-out)
        ]);
        $js = $this->context($transport);

        $errors = [];
        $received = [];
        $processed = $js->pullConsumer('S', 'C')
            ->setBatching(1)
            ->setDepth(2)
            ->setExpiresMs(100)
            ->setOnError(static function (\Throwable $e) use (&$errors): void {
                $errors[] = $e;
            })
            ->handle(static function (NatsMessage $m) use (&$received): void {
                $received[] = $m->payload;
                // Slow handler: suspends the engine fiber past pull#1's deadline (100+1000ms after
                // its issue, which precedes this handler's start - the margin is structural, the
                // delay is a floor, so this cannot flake under load).
                delay(1.2);
            })->await();

        self::assertSame(1, $processed);
        self::assertSame(['a'], $received);
        // The expired silent pull#1 was retired as a routine empty; the run went on to issue the
        // refills and stopped on the genuine terminal 409 - reported exactly once.
        self::assertCount(1, $errors);
        self::assertStringContainsString('Consumer Deleted', $errors[0]->getMessage());
        self::assertSame(4, $this->pullPubCount($transport), 'the engine must keep refilling after retiring the expired pull');
    }

    /**
     * Each handle() run has its own stop/drain flags (#189), but the pin is deliberately the
     * iterator's: a pinned group's captured pin must survive into the next handle() run, so its very
     * first pull re-joins the server-side pin instead of racing an unpinned bootstrap (buildPull()
     * emits the `id` field from the retained pin).
     */
    public function testCapturedPinPersistsIntoTheNextRun(): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        $this->pullServer($transport, 'S', 'C', [
            [['msg' => 'a', 'pin' => 'p1']],                    // run 1 bootstrap: captures p1
            [['status' => 409, 'desc' => 'Consumer Deleted']],  // run 1: terminal
            [['status' => 409, 'desc' => 'Consumer Deleted']],  // run 1: fan-out sibling
            [['status' => 409, 'desc' => 'Consumer Deleted']],  // run 2: terminal
            [['status' => 409, 'desc' => 'Consumer Deleted']],  // run 2: fan-out sibling
        ]);
        $js = $this->context($transport);

        $iter = $js->pullConsumer('S', 'C')
            ->setBatching(1)
            ->setDepth(2)
            ->setGroup('g')
            ->setOnError(static function (): void {});

        self::assertSame(1, $iter->handle(static function (): void {})->await());
        $pullsAfterRun1 = count($this->pullWrites($transport));

        self::assertSame(0, $iter->handle(static function (): void {})->await());

        $pulls = $this->pullWrites($transport);
        self::assertStringNotContainsString('"id"', $pulls[0], 'the run-1 bootstrap pull has no pin yet');
        self::assertStringContainsString('"id":"p1"', $pulls[$pullsAfterRun1], "run 2's first pull must carry the pin captured in run 1");
    }

    /**
     * A delivery must RE-ARM the one-shot no-responders signal (set it back to un-signaled), so a
     * 503 outage that starts AFTER a productive stretch is still reported. A latch that a delivery
     * wrongly SET would swallow the first 503 of the following outage entirely.
     */
    public function testFirstNoRespondersAfterADeliveryIsStillSignaled(): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        $this->pullServer($transport, 'S', 'C', [
            [['msg' => 'a']],                                              // pull#0: delivers
            [['status' => 503, 'desc' => 'No Responders Available For Request']], // pull#1: outage starts
            [['status' => 409, 'desc' => 'Consumer Deleted']],             // pull#2: terminal
        ]);
        $js = $this->context($transport);

        $errors = [];
        $processed = $js->pullConsumer('S', 'C')
            ->setOnError(static function (\Throwable $e) use (&$errors): void {
                $errors[] = $e;
            })
            ->handle(static function (): void {})->await();

        self::assertSame(1, $processed);
        self::assertCount(2, $errors, 'the post-delivery 503 outage must be signaled, then the terminal 409');
        self::assertInstanceOf(JetStreamException::class, $errors[0]);
        self::assertSame(503, $errors[0]->getCode());
        self::assertStringContainsString('Consumer Deleted', $errors[1]->getMessage());
    }

    /**
     * The no-responders signal is ONE-SHOT per outage episode: the first 503 of a streak fires
     * onError and LATCHES; the second consecutive 503 must NOT fire again (no per-poll spam while
     * JetStream is down). Only the terminal 409 afterwards adds a second report.
     */
    public function testConsecutiveNoRespondersSignalOnlyOnce(): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        $this->pullServer($transport, 'S', 'C', [
            [['status' => 503, 'desc' => 'No Responders Available For Request']],
            [['status' => 503, 'desc' => 'No Responders Available For Request']],
            [['status' => 409, 'desc' => 'Consumer Deleted']],
        ]);
        $js = $this->context($transport);

        $errors = [];
        $processed = $js->pullConsumer('S', 'C')
            ->setOnError(static function (\Throwable $e) use (&$errors): void {
                $errors[] = $e;
            })
            ->handle(static function (): void {})->await();

        self::assertSame(0, $processed);
        self::assertCount(2, $errors, 'one 503 signal for the whole streak plus the terminal 409 - never one per poll');
        self::assertSame(503, $errors[0]->getCode());
        self::assertStringContainsString('Consumer Deleted', $errors[1]->getMessage());
    }

    /**
     * A 503 empty retire is an IMMEDIATELY answered empty, so it must warrant the escalating idle
     * backoff (#153): three consecutive 503 generations pace their relaunches by 10 + 20 + 40 ms
     * before the terminal pull. Without the 503 code in the backoff-warranted set the engine would
     * hot-poll a downed JetStream API with zero pacing.
     */
    public function testNoRespondersEmptiesPaceTheirRelaunches(): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        $this->pullServer($transport, 'S', 'C', [
            [['status' => 503, 'desc' => 'No Responders Available For Request']],
            [['status' => 503, 'desc' => 'No Responders Available For Request']],
            [['status' => 503, 'desc' => 'No Responders Available For Request']],
            [['status' => 409, 'desc' => 'Consumer Deleted']],
        ]);
        $js = $this->context($transport);

        $startNs = hrtime(true);
        $processed = $js->pullConsumer('S', 'C')
            ->setDepth(1)
            ->setOnError(static function (): void {})
            ->handle(static function (): void {})->await();
        $elapsedNs = hrtime(true) - $startNs;

        self::assertSame(0, $processed);
        self::assertSame(4, $this->pullPubCount($transport));
        // Escalating backoff boundaries: 10 + 20 + 40 ms of guaranteed pacing (timers never fire early).
        self::assertGreaterThanOrEqual(60_000_000, $elapsedNs, 'consecutive 503 empties must pace their relaunches');
    }

    /**
     * The retire phase must retire EVERY due head pull in one turn (a routine empty continues the
     * retire loop): with depth 2 and both in-flight pulls answered 404 under drain(), the run ends
     * promptly. A retire loop that stopped after the first empty would leave the second (already
     * done) pull in flight and sit out its ~1.3 s client-side deadline on a blocking read first.
     */
    public function testDrainRetiresAllDueEmptiesInOneTurnWithoutDeadlineWait(): void
    {
        $transport = new FakeTransport($this->infoAndPong(), blockWhenEmpty: true);
        $js = $this->context($transport);

        $iter = $js->pullConsumer('S', 'C')
            ->setBatching(1)
            ->setDepth(2)
            ->setExpiresMs(300);

        // Custom responder: capture each pull's reply token; when the 2nd pull request hits the
        // wire, latch drain() and answer BOTH pulls' 404s in a SINGLE read chunk - so one pump
        // turn buffers both due heads and the retire phase faces them together.
        $pullSid = 1;
        $replyTos = [];
        $transport->onWrite = static function (string $bytes) use ($iter, &$pullSid, &$replyTos): array {
            $head = strtok($bytes, "\r\n");
            if ($head === false) {
                return [];
            }

            if (str_starts_with($head, 'SUB _INBOX.JS.PULL.') && str_contains($head, '.* ')) {
                $pullSid = (int) (explode(' ', $head)[2] ?? 1);

                return [];
            }

            if (!str_starts_with($head, 'PUB $JS.API.CONSUMER.MSG.NEXT.')) {
                return [];
            }

            $replyTos[] = explode(' ', $head)[2] ?? '';
            if (count($replyTos) < 2) {
                return [];
            }

            $iter->drain();
            $hdr = "NATS/1.0 404 No Messages\r\n\r\n";
            $chunk = '';
            foreach ($replyTos as $replyTo) {
                $chunk .= sprintf("HMSG %s %d %d %d\r\n%s\r\n", $replyTo, $pullSid, strlen($hdr), strlen($hdr), $hdr);
            }

            return [$chunk];
        };

        $startNs = hrtime(true);
        $processed = $iter->handle(static function (): void {})->await();
        $elapsedNs = hrtime(true) - $startNs;

        self::assertSame(0, $processed);
        self::assertSame(2, $this->pullPubCount($transport));
        self::assertLessThan(800_000_000, $elapsedNs, 'both due empties must retire in one turn - no deadline sit-out on a blocking read');
    }
}
