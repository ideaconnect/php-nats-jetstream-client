<?php

declare(strict_types=1);

namespace IDCT\NATS\Tests\Unit;

use Amp\CancelledException;
use IDCT\NATS\JetStream\Consumers\PullInboxRejection;
use PHPUnit\Framework\TestCase;
use Revolt\EventLoop;

use function Amp\delay;

/**
 * The rejection state of one pull consumer run's inbox (#206, PullInboxRejection): what the inbox's rejection handler
 * records, whichever fiber's read meets the -ERR, and the wake-up that ends the engine's waits.
 */
final class PullInboxRejectionTest extends TestCase
{
    /**
     * Nothing is recorded and the wake-up has not fired until the first rejection, which is then kept, with the
     * wake-up fired; a second rejection changes neither.
     */
    public function testItKeepsTheFirstRejectionWithItsWakeUpFired(): void
    {
        $rejection = new PullInboxRejection();

        self::assertNull($rejection->error());
        self::assertFalse($rejection->wakeUp()->isRequested());

        $rejection->reject('Permissions Violation for Subscription to "_INBOX.JS.PULL.a.*"');
        self::assertSame('Permissions Violation for Subscription to "_INBOX.JS.PULL.a.*"', $rejection->error());
        self::assertTrue($rejection->wakeUp()->isRequested());

        $rejection->reject('maximum subscriptions exceeded');
        self::assertSame('Permissions Violation for Subscription to "_INBOX.JS.PULL.a.*"', $rejection->error(), 'the first rejection is kept');
        self::assertTrue($rejection->wakeUp()->isRequested());
    }

    /**
     * A wait composed with the wake-up ends once another fiber records the rejection, here a timer 10 ms into a 5 s
     * wait, rather than at its end; the error is there when the wait has ended.
     */
    public function testTheWakeUpEndsAWaitOnceTheRejectionIsRecorded(): void
    {
        $rejection = new PullInboxRejection();
        EventLoop::delay(0.01, static function () use ($rejection): void {
            $rejection->reject('maximum subscriptions exceeded');
        });

        $start = hrtime(true);
        try {
            delay(5, cancellation: $rejection->wakeUp());
            self::fail('expected the wake-up to end the wait');
        } catch (CancelledException) {
            // Woken.
        }

        self::assertLessThan(1.0, (hrtime(true) - $start) / 1e9);
        self::assertSame('maximum subscriptions exceeded', $rejection->error());
    }

    /**
     * A refusal of the run's pulls (#260) is recorded in the same latch: until it is, nothing is recorded, nothing is
     * told a refusal and the wake-up has not fired; then the refusal is the error, told apart from a rejection of the
     * inbox, with the wake-up fired; a later rejection or refusal changes neither.
     */
    public function testARefusalOfThePullsIsKeptAsTheFirstErrorAndToldApartFromARejection(): void
    {
        $latch = new PullInboxRejection();
        self::assertFalse($latch->isPublishRefusal());

        $latch->refusePublish("'Permissions Violation for Publish to \"\$JS.API.CONSUMER.MSG.NEXT.S.C\"'");
        self::assertSame("'Permissions Violation for Publish to \"\$JS.API.CONSUMER.MSG.NEXT.S.C\"'", $latch->error());
        self::assertTrue($latch->isPublishRefusal());
        self::assertTrue($latch->wakeUp()->isRequested());

        $latch->reject('maximum subscriptions exceeded');
        $latch->refusePublish('a later refusal');
        self::assertSame("'Permissions Violation for Publish to \"\$JS.API.CONSUMER.MSG.NEXT.S.C\"'", $latch->error(), 'the first error is kept');
        self::assertTrue($latch->isPublishRefusal());
    }

    /**
     * A rejection of the inbox recorded first stays the error, and is not told a refusal, when a refusal of the pulls
     * follows; the refusal fires the wake-up, already fired, again without effect.
     */
    public function testARejectionRecordedFirstIsNotToldARefusalWhenOneFollows(): void
    {
        $latch = new PullInboxRejection();
        $latch->reject('Permissions Violation for Subscription to "_INBOX.JS.PULL.a.*"');
        $latch->refusePublish("'Permissions Violation for Publish to \"\$JS.API.CONSUMER.MSG.NEXT.S.C\"'");

        self::assertSame('Permissions Violation for Subscription to "_INBOX.JS.PULL.a.*"', $latch->error());
        self::assertFalse($latch->isPublishRefusal());
        self::assertTrue($latch->wakeUp()->isRequested());
    }

    /** A refusal recorded by a timer 10 ms into a 5 s wait composed with the wake-up ends that wait, as a rejection does. */
    public function testTheWakeUpEndsAWaitOnceARefusalIsRecorded(): void
    {
        $latch = new PullInboxRejection();
        EventLoop::delay(0.01, static function () use ($latch): void {
            $latch->refusePublish('refused');
        });

        $start = hrtime(true);
        try {
            delay(5, cancellation: $latch->wakeUp());
            self::fail('expected the wake-up to end the wait');
        } catch (CancelledException) {
            // Woken.
        }

        self::assertLessThan(1.0, (hrtime(true) - $start) / 1e9);
        self::assertTrue($latch->isPublishRefusal());
    }
}
