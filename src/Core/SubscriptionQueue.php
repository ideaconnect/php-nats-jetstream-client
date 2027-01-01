<?php

declare(strict_types=1);

namespace IDCT\NATS\Core;

use Amp\CancelledException;
use Amp\Future;
use Amp\TimeoutCancellation;
use IDCT\NATS\Connection\Enum\SlowConsumerPolicy;
use IDCT\NATS\Exception\NatsException;
use IDCT\NATS\Exception\SlowConsumerException;
use SplQueue;

use function Amp\delay;

/**
 * A queue-based subscription that collects messages for polling access.
 *
 * Provides `fetch()`, `next()`, and `fetchAll()` methods similar to
 * basis-company/nats.php queue interface.
 */
final class SubscriptionQueue
{
    /**
     * Bounds a single "non-blocking" / no-timeout poll so the underlying socket read cannot suspend
     * the calling fiber indefinitely on an idle subject. Small enough to be effectively immediate,
     * large enough not to race past bytes already in flight.
     */
    private const NON_BLOCKING_TIMEOUT = 0.001;

    /** @var SplQueue<NatsMessage> */
    private SplQueue $messages;
    private float $timeout = 0;

    /** Monotonic count of messages discarded by the slow-consumer policy; never resets. */
    private int $droppedCount = 0;

    /** The read that brought the latest message, and how many messages the buffer held before that read (#490). */
    private ?int $read = null;
    private int $bufferedBeforeTheRead = 0;

    /**
     * @param NatsClient $client Client used to drive processIncoming polling while waiting for queued deliveries.
     * @param int $sid Subscription ID backing this queue instance.
     */
    public function __construct(
        private readonly NatsClient $client,
        public readonly int $sid,
        private readonly int $maxPending = 1024,
        private readonly SlowConsumerPolicy $slowConsumerPolicy = SlowConsumerPolicy::DropOldest,
    ) {
        $this->messages = new SplQueue();
    }

    /**
     * Enqueues a message received from the subscription callback.
     *
     * @internal Called by the subscribe handler.
     *
     * @param int|null $read Which read brought the message ({@see \IDCT\NATS\Connection\NatsConnection::chunksDispatched()}):
     *        the messages of one read do not count against one another, only those that earlier reads left do (#490).
     *        Null counts every message.
     */
    public function enqueue(NatsMessage $message, ?int $read = null): void
    {
        // Bound the polling backlog with the same cap + slow-consumer policy as the connection's
        // callback queue. Without this the connection's per-chunk drain empties its (capped) queue
        // into this one unbounded, so a queue fed faster than it is polled would grow until OOM.
        $limit = max(1, $this->maxPending);

        // As there, only what earlier reads left counts (#490): one read can bring more small messages than the cap, and
        // the application could not have polled one of them yet.
        if ($read === null || $read !== $this->read) {
            $this->read = $read;
            $this->bufferedBeforeTheRead = $this->messages->count();
        }

        // The buffer is looked at as well: an error listener that polls the queue when it hears of a drop makes room for
        // the rest of the read.
        if ($this->bufferedBeforeTheRead >= $limit && $this->messages->count() >= $limit) {
            // A drop must never be silent (#134): this queue is where connection-level drains land
            // for polling consumers, so overflow here is the real slow-consumer signal. Count it and
            // route it through the client's error listener exactly like the connection layer does
            // for its own queue (same message shape; the drop policies' reports log at debug level -
            // drops are a per-message hot path and must not flood error logs).
            if ($this->slowConsumerPolicy === SlowConsumerPolicy::DropOldest) {
                $this->messages->dequeue();
                $this->droppedCount++;
                $this->client->emitError(new NatsException('Slow consumer on sid ' . $this->sid . ': dropped oldest message'), 'debug');
            } elseif ($this->slowConsumerPolicy === SlowConsumerPolicy::DropNewest) {
                $this->droppedCount++;
                $this->client->emitError(new NatsException('Slow consumer on sid ' . $this->sid . ': dropped newest message'), 'debug');

                return;
            } else {
                // Error policy: the overflowing message is dropped and counted, like DropOldest and
                // DropNewest (#134/#159), and the loss is surfaced as a SlowConsumerException for this
                // queue's subscription. The connection's read that delivered the message decides where it
                // goes, as for an overflow of the subscription itself: the application's own read and this
                // queue's own poll throw it; another operation, the heartbeat, a reconnect or a drain
                // reports it through the error listener, logged at error level. Each overflow reaches the
                // application once - except that with NatsOptions::$slowConsumerErrorsFailOperations one
                // that is thrown is reported as well, as it was before that option existed.
                $this->droppedCount++;

                throw new SlowConsumerException($this->sid);
            }
        }

        $this->messages->enqueue($message);
    }

    /**
     * Monotonic count of messages this queue has discarded under the slow-consumer policy
     * (DropOldest dequeues, DropNewest rejections, and Error-policy overflows before the throw).
     * Never resets for the lifetime of the queue, so applications can detect delivery gaps by
     * observing increases (#134/#159).
     */
    public function droppedCount(): int
    {
        return $this->droppedCount;
    }

    /**
     * Cancels the underlying subscription so this queue stops receiving messages.
     *
     * Convenience for `$client->unsubscribe($queue->sid)`.
     *
     * @return Future<void>
     */
    public function unsubscribe(): Future
    {
        return $this->client->unsubscribe($this->sid);
    }

    /**
     * Alias of {@see unsubscribe()}.
     *
     * @return Future<void>
     */
    public function close(): Future
    {
        return $this->client->unsubscribe($this->sid);
    }

    /**
     * Sets the timeout in seconds for blocking operations.
     *
     * @return $this
     */
    public function setTimeout(float $seconds): self
    {
        $this->timeout = $seconds;

        return $this;
    }

    /**
     * Monotonic clock in seconds (hrtime-based) for deadline math, immune to wall-clock jumps
     * (the underlying read is also bounded by a monotonic TimeoutCancellation) (#70).
     */
    private function monotonicSeconds(): float
    {
        return hrtime(true) / 1e9;
    }

    /**
     * Returns the next buffered message without blocking, or null if none available.
     */
    public function fetch(): ?NatsMessage
    {
        if (!$this->messages->isEmpty()) {
            return $this->messages->dequeue();
        }

        // Try one bounded processIncoming cycle so an idle socket read cannot park the caller.
        $cancellation = new TimeoutCancellation(self::NON_BLOCKING_TIMEOUT);

        try {
            $this->client->readIncomingForOperation($cancellation, $this->sid)->await();
        } catch (CancelledException) {
            // Nothing was immediately available; honor the non-blocking contract.
        }

        return $this->messages->count() > 0 ? $this->messages->dequeue() : null;
    }

    /**
     * Blocks until a message is available, up to the configured timeout.
     *
     * Returns the next message, or `null` when no message arrives within the configured timeout.
     * When no timeout is configured (`timeout <= 0`) a single `processIncoming()` cycle is
     * attempted, matching {@see fetch()} rather than blocking indefinitely.
     */
    public function next(): ?NatsMessage
    {
        if (!$this->messages->isEmpty()) {
            return $this->messages->dequeue();
        }

        if ($this->timeout <= 0) {
            // No timeout configured: a single bounded cycle, matching fetch() rather than blocking.
            $cancellation = new TimeoutCancellation(self::NON_BLOCKING_TIMEOUT);

            try {
                $this->client->readIncomingForOperation($cancellation, $this->sid)->await();
            } catch (CancelledException) {
                // Nothing was immediately available.
            }

            return $this->messages->count() > 0 ? $this->messages->dequeue() : null;
        }

        // Bound the wait with a cancellation so the underlying socket read cannot block past the
        // configured timeout, then yield cooperatively between cycles to avoid a tight spin.
        $cancellation = new TimeoutCancellation($this->timeout);
        $deadline = $this->monotonicSeconds() + $this->timeout;

        try {
            // The queue is checked before every further read, not only right after one: another fiber's
            // read (an application's processIncoming() loop, say) can deliver to it during the pause below,
            // and a read started then would wait on the socket, with the message already here, for the
            // server's next bytes or the whole timeout (#174). A delivery that reaches the queue while the
            // read waits ends that read without reading, and the check runs then as well.
            do {
                $read = $this->client->readIncomingForOperation($cancellation, $this->sid)->await();

                if ($this->bufferIsEmpty() && !$read->consumedBytes) {
                    // Genuinely idle read: yield so the deadline can fire without a busy-spin. A read
                    // that consumed bytes but did not complete a message yet (a large payload arriving
                    // in chunks) loops immediately - no 1 ms sleep is paid per partial chunk (#119).
                    delay(0.001, cancellation: $cancellation);
                }
            } while ($this->bufferIsEmpty() && $this->monotonicSeconds() < $deadline);
        } catch (CancelledException) {
            // Timeout elapsed without a message.
        }

        return $this->messages->count() > 0 ? $this->messages->dequeue() : null;
    }

    /**
     * Fetches all available messages up to the given limit.
     *
     * With a configured timeout (see {@see setTimeout()}), waits up to the full window for up to
     * `$limit` messages, tolerating transient empty reads within the window. With no timeout
     * configured it performs a single best-effort `processIncoming()` cycle and returns whatever is
     * buffered (it does not block).
     *
     * @param int|null $limit Maximum messages to return (null = unlimited).
     * @return list<NatsMessage>
     */
    public function fetchAll(?int $limit = null): array
    {
        $collected = [];

        // Drain anything already buffered first.
        $this->takeBuffered($collected, $limit);

        if ($limit !== null && count($collected) >= $limit) {
            return $collected;
        }

        // A finite cancellation always bounds each read so a real socket cannot block past the
        // timeout window - and, when no timeout is configured, past a single non-blocking cycle.
        $hasTimeout = $this->timeout > 0;
        $cancellation = new TimeoutCancellation($hasTimeout ? $this->timeout : self::NON_BLOCKING_TIMEOUT);

        try {
            while ($limit === null || count($collected) < $limit) {
                try {
                    $read = $this->client->readIncomingForOperation($cancellation, $this->sid)->await();
                } catch (CancelledException $cancelled) {
                    throw $cancelled;
                } catch (\Throwable $failure) {
                    // The read failed - an overflow of this queue's own subscription, say. The messages this
                    // call already took from the buffer go back to its front, in order, for the next call:
                    // failing must not lose them.
                    for ($i = count($collected) - 1; $i >= 0; $i--) {
                        $this->messages->unshift($collected[$i]);
                    }

                    throw $failure;
                }

                $frames = $read->frames;

                $this->takeBuffered($collected, $limit);

                if ($frames === 0 && $this->messages->isEmpty()) {
                    if (!$hasTimeout) {
                        // No timeout configured: best-effort single cycle, return what is buffered.
                        break;
                    }

                    if (!$read->consumedBytes) {
                        // With a timeout, keep waiting for the full window instead of bailing on a
                        // transient idle read (e.g. the heartbeat self-read briefly owning the socket).
                        // The cancellation ends the wait by throwing CancelledException. A read that
                        // consumed bytes but completed no frame yet (a large payload arriving in chunks)
                        // loops immediately - no 1 ms sleep is paid per partial chunk (#119).
                        delay(0.001, cancellation: $cancellation);

                        // Another fiber's read (an application's processIncoming() loop, say) can deliver
                        // to this queue during that pause. Take it now, so that a call it completes ends
                        // here instead of starting a read that would wait on the socket, with the messages
                        // already here, for the server's next bytes or the whole window (#174). A delivery
                        // that reaches the queue while the read waits ends that read without reading.
                        $this->takeBuffered($collected, $limit);
                    }
                }
            }
        } catch (CancelledException) {
            // Timeout window elapsed; return what was collected.
        }

        // Final drain of any remaining buffered messages.
        $this->takeBuffered($collected, $limit);

        return $collected;
    }

    /**
     * Whether the polling buffer holds no message.
     *
     * @phpstan-impure Reads the buffer, which any read fills while the caller is suspended: its own, or another
     *                 fiber's, such as an application's processIncoming() loop.
     */
    private function bufferIsEmpty(): bool
    {
        return $this->messages->isEmpty();
    }

    /**
     * Moves buffered messages into $collected, oldest first, until it holds $limit of them.
     *
     * @param list<NatsMessage> $collected
     * @param-out list<NatsMessage> $collected
     */
    private function takeBuffered(array &$collected, ?int $limit): void
    {
        while (!$this->messages->isEmpty() && ($limit === null || count($collected) < $limit)) {
            $collected[] = $this->messages->dequeue();
        }
    }
}
