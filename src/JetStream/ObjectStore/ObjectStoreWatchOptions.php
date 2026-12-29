<?php

declare(strict_types=1);

namespace IDCT\NATS\JetStream\ObjectStore;

/**
 * Options for {@see ObjectStoreBucket::watch()}, mirroring the nats.go / nats.java Object Store watch
 * option matrix.
 *
 * Delivery-policy precedence (highest first): {@see $includeHistory}, {@see $updatesOnly}. With none set,
 * the watcher first replays the current metadata of every existing object (last-per-subject) and then
 * streams live updates - the reference-client ObjectStore.Watch default.
 *
 * Note: calling `watch()` with `$options = null` keeps the original updates-only behavior
 * (deliver_policy=new) for backward compatibility; pass an instance of this class (even with no flags
 * set) to opt into the reference "snapshot then follow" semantics.
 */
final class ObjectStoreWatchOptions
{
    /**
     * @param bool $updatesOnly    Deliver only objects changed after the watch starts (deliver_policy=new);
     *                             no existing objects are replayed.
     * @param bool $includeHistory Deliver every metadata revision of each object (deliver_policy=all),
     *                             not just its current state.
     * @param int|null $idleHeartbeat Idle-heartbeat interval in nanoseconds the watch consumer requests.
     *                                The watch runs on an ordered consumer, so this interval also drives
     *                                its missed-heartbeat watchdog: after two intervals with no inbound
     *                                frame at all (data, heartbeat or flow control) the watch RECREATES
     *                                its consumer and resumes just after the last delivered revision,
     *                                so a silent or reaped consumer recovers on its own instead of
     *                                hanging forever (#113 parity with the KV watch). While the watch
     *                                handler runs the consumer is left alone, and the two intervals are
     *                                counted from the end of the call (#454). An error reaches the client
     *                                only if every recreate attempt fails. A shorter interval detects
     *                                the silence sooner at the cost of more heartbeat traffic.
     *                                Null keeps the bucket default
     *                                ({@see ObjectStoreBucket::WATCH_IDLE_HEARTBEAT_NS}).
     */
    public function __construct(
        public readonly bool $updatesOnly = false,
        public readonly bool $includeHistory = false,
        public readonly ?int $idleHeartbeat = null,
    ) {
        if ($idleHeartbeat !== null && $idleHeartbeat <= 0) {
            throw new \InvalidArgumentException('idleHeartbeat must be a positive integer (nanoseconds)');
        }
    }

    /**
     * Resolves the consumer config fragment (delivery policy) implied by these options.
     *
     * @return array<string,mixed>
     */
    public function toConsumerConfig(): array
    {
        $config = ['ack_policy' => 'none'];

        if ($this->includeHistory) {
            $config['deliver_policy'] = 'all';
        } elseif ($this->updatesOnly) {
            $config['deliver_policy'] = 'new';
        } else {
            // Reference ObjectStore.Watch default: current metadata of every existing object, then follow.
            $config['deliver_policy'] = 'last_per_subject';
        }

        if ($this->idleHeartbeat !== null) {
            $config['idle_heartbeat'] = $this->idleHeartbeat;
        }

        return $config;
    }
}
