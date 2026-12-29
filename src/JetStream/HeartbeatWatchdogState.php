<?php

declare(strict_types=1);

namespace IDCT\NATS\JetStream;

use Amp\DeferredFuture;
use IDCT\NATS\Core\NatsMessage;

/**
 * Mutable last-frame-arrival tracker shared between a JetStream push/ordered subscription handler and
 * its idle-heartbeat watchdog (#113).
 *
 * The subscription handler refreshes {@see $lastActivityNs} (monotonic hrtime) on EVERY inbound frame
 * - data, status-100 heartbeat, or flow-control - and clears {@see $notified}. The watchdog reads
 * {@see $lastActivityNs} to decide whether the consumer stopped delivering and, on a miss, invokes
 * {@see $onMiss} (recreate for an ordered consumer; an error-listener notification for a caller-owned
 * push consumer) at most once per silence episode via {@see $notified}.
 *
 * Frames that arrive while the user's handler runs wait behind it, which is not the consumer's silence.
 * The handler is therefore called through {@see callHandler()}: the watchdog leaves the subscription
 * alone meanwhile, and the silence is counted again from the end of the call (#454).
 *
 * The handler holds the only strong reference to this object, so when the subscription is dropped the
 * object becomes collectible and the weakly-referencing watchdog timer stops guarding a dead
 * subscription (mirrors the #126 ping-timer teardown).
 *
 * @internal Not part of the supported API.
 */
final class HeartbeatWatchdogState
{
    /** @var \Closure():void Invoked by the watchdog on a missed-heartbeat episode; a no-op until armed. */
    public \Closure $onMiss;

    /** True once the current silence episode has been surfaced; cleared by the next inbound frame. */
    public bool $notified = false;

    /**
     * True while the user's handler runs ({@see callHandler()}). The watchdog neither recreates nor reports then
     * (#454).
     */
    public bool $handlerRunning = false;

    /**
     * Completed when the running call ends; null while nothing waits for that ({@see awaitHandlerReturn()}).
     *
     * @var DeferredFuture<null>|null
     */
    private ?DeferredFuture $callEnded = null;

    /**
     * True while a recreate is in flight, serializing the two fibers that can trigger one for an ordered
     * consumer - the message-dispatch handler (sequence-gap / tail-gap) and the watchdog timer (onMiss).
     * The dispatch handler is serialized against itself by NatsConnection's per-sid dispatch guard, but
     * the watchdog runs in its own timer fiber the per-sid guard does not cover, so without this flag a
     * frame arriving after the watchdog computed opt_start_seq (from a now-stale lastStreamSeq) but
     * before its first await could drive a second concurrent CONSUMER.CREATE and orphan an ephemeral
     * consumer. Only the ordered recreate closure reads/writes it (the caller-owned push path never
     * recreates); it must be cleared in a finally so a legitimately-needed later recreate is not blocked.
     */
    public bool $recreateInFlight = false;

    /**
     * The deliver-inbox subscription id an ordered consumer guards, set once the subscription is
     * established. On a TERMINAL recreate failure the recreate closure unsubscribes it so the dead
     * consumer's inbox stops receiving traffic (including filtered orphan/stale frames) (#122). Null
     * until armed and for caller-owned push consumers (which never recreate).
     */
    public ?int $deliverSid = null;

    /**
     * Latched by stopOrderedConsumer()'s stop closure BEFORE any of its awaits. The recreate closure
     * checks it at entry AND again before installing a freshly-created replacement instance: a stop
     * racing an in-flight recreate (the recreate suspended in its delete/subscribe/create awaits -
     * seconds during a leadership election, exactly when an operator stops a misbehaving watch)
     * would otherwise resurrect the consumer AFTER the stop returned - with the registry entry
     * already gone, permanently unstoppable. Once set it is never cleared: a stopped ordered
     * consumer is terminally stopped.
     */
    public bool $stopped = false;

    /**
     * The EventLoop id of the currently-armed watchdog timer, so a deliver-inbox rotation (#122) or a
     * teardown can cancel it explicitly instead of relying on its next self-cancel tick - which would
     * otherwise keep ticking if the old inbox's best-effort UNSUB failed while the connection stayed
     * Open. Null when no timer is armed.
     */
    public ?string $watchdogTimerId = null;

    /**
     * Cleanup hook the watchdog's self-cancel tick invokes when the subscription it guards is found
     * dead (a plain unsubscribe($sid) - the baseline watch() stop path - or a Closed connection).
     * The timer holds only WeakReferences, so without this hook it structurally cannot release the
     * ordered-consumer stop-registry entry: every legacy-path stop stranded one entry (rooting the
     * stop closure, this state, and the user handler) per watch, forever, and left the ephemeral to
     * server-side interest-loss reaping. The tick guards the call to the CURRENT timer
     * ({@see $watchdogTimerId}) - a rotated-out old timer's sid is dead by design while the consumer
     * lives on under a new sid, so it must never release the registry or delete the live consumer.
     * Null for caller-owned push consumers (no registry entry to release).
     */
    public ?\Closure $onDefunct = null;

    public function __construct(public int $lastActivityNs)
    {
        $this->onMiss = static function (): void {};
    }

    /**
     * Records that an inbound frame just arrived: rearms the silence window (monotonic hrtime) and
     * clears the surfaced-episode latch so a fresh stall can be reported later.
     */
    public function touch(): void
    {
        $this->lastActivityNs = hrtime(true);
        $this->notified = false;
    }

    /**
     * Calls the user's handler and counts the silence again from the end of the call, also when it throws. Nothing is
     * handed over once the consumer is stopped: a recreate under way at the stop can still bring messages (#462).
     *
     * @param callable(NatsMessage):void $handler
     */
    public function callHandler(callable $handler, NatsMessage $message): void
    {
        if ($this->stopped) {
            return;
        }

        $this->handlerRunning = true;

        try {
            $handler($message);
        } finally {
            $this->handlerRunning = false;
            $this->touch();
            $this->callEnded?->complete();
            $this->callEnded = null;
        }
    }

    /**
     * Returns once no call of the handler runs. The next queued message can start another call before the waiting
     * fiber goes on, so it looks again after each wake-up (#462).
     */
    public function awaitHandlerReturn(): void
    {
        while ($this->handlerRunning) {
            $this->callEnded ??= new DeferredFuture();
            $this->callEnded->getFuture()->await();
        }
    }
}
