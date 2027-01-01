<?php

declare(strict_types=1);

namespace IDCT\NATS\Transport;

use Amp\Cancellation;
use Amp\CancelledException;
use Amp\CompositeCancellation;
use Amp\DeferredCancellation;
use Amp\Socket\ResourceSocket;
use Amp\Socket\Socket;
use Revolt\EventLoop;

use function Amp\delay;

/**
 * The check behind {@see PeerCloseAwareTransportInterface::peerClosed()} for a transport over an Amp socket, and the
 * read that returns what the check took.
 *
 * What nothing reads stays in the socket in front of the server's close: the PING nats-server sends about 2 s after
 * the connect, deliveries, the -ERR 'Stale Connection' of a server that has given up on a blocked client, over TLS a
 * close_notify, over WebSocket a Close frame. A check that finds bytes therefore takes them, to see whether the stream
 * ends behind them (#469, #472). What they are does not matter: the next reads return them first, whatever the answer.
 * It takes them through the stream, as Amp reads, because over TLS the socket itself shows only ciphertext.
 *
 * A read can wait for those very bytes meanwhile, another fiber's. They would not wake it any more once a check has
 * them, so the check does (#489).
 */
trait ChecksForAPeerClose
{
    /**
     * The most bytes checks hold for the next reads. A close behind that much is not seen. A worker's prefetched
     * messages have to fit: nats-server sends a push consumer up to 1,000 of them ahead of their acks
     * (`max_ack_pending`), which at 1 KB each is more than 1 MiB.
     */
    private const READ_AHEAD_LIMIT = 4_194_304;

    /**
     * How often checks take bytes before the event loop has had a turn. Amp's read gives it one after eleven reads
     * in a row that found data. A read that returns what a check took skips that, so a handler that publishes while
     * the server keeps sending would keep every timer waiting.
     */
    private const TAKES_PER_TURN = 10;

    /** What checks took from the socket, and reads have not returned beyond {@see $readAheadOffset}. */
    private string $readAhead = '';

    /** How much of $readAhead reads have returned. Cutting that off at every read would copy the rest every time. */
    private int $readAheadOffset = 0;

    /**
     * Wakes the read that waits on the socket. It fires once, so a read that waits again makes a new one. A second read,
     * which Amp refuses while the first one waits, shares it.
     */
    private ?DeferredCancellation $readWake = null;

    /** Whether the last check that looked behind unread bytes found the close there. */
    private bool $closeFound = false;

    private int $takesThisTurn = 0;

    /**
     * Whether the peer of $socket has closed it, whatever stands unread in front of the close, or with a read having met
     * the close already. Does not wait: the socket is non-blocking. A read that waits on it goes on with what was taken.
     *
     * With nothing unread this is one peek at the socket (MSG_PEEK), about half a microsecond.
     */
    private function peerHasClosed(?Socket $socket): bool
    {
        if (!$socket instanceof ResourceSocket) {
            return false;
        }

        $resource = $socket->getResource();
        if (!\is_resource($resource)) {
            // A read has met the end of the stream, and let go of it. The socket would still take a write, and lose it.
            return true;
        }

        $next = @\stream_socket_recvfrom($resource, 1, \STREAM_PEEK);
        if ($next === false) {
            return false;
        }

        if ($next !== '') {
            if ($this->takesThisTurn === self::TAKES_PER_TURN) {
                return false;
            }

            if ($this->takesThisTurn++ === 0) {
                EventLoop::defer(function (): void {
                    $this->takesThisTurn = 0;
                });
            }
        }

        $this->closeFound = $this->readAheadToTheEnd($resource);
        // At once, before the event loop can hand the read bytes that came behind these. Also when nothing was taken:
        // over TLS, asking for the end of the stream can move a record out of the socket, which then wakes nobody.
        $this->readWake?->cancel();

        return $this->closeFound;
    }

    /**
     * Takes what stands unread, as far as there is room for it. Returns whether the stream ends behind it.
     *
     * @param resource $resource
     */
    private function readAheadToTheEnd($resource): bool
    {
        $this->readAhead = \substr($this->readAhead, $this->readAheadOffset);
        $this->readAheadOffset = 0;

        // Also at the end of the socket: OpenSSL can still hold bytes it has decrypted.
        while (($room = self::READ_AHEAD_LIMIT - \strlen($this->readAhead)) > 0) {
            $bytes = (string) @\stream_get_contents($resource, $room);
            if ($bytes === '') {
                return \feof($resource);
            }

            $this->readAhead .= $bytes;
        }

        return false;
    }

    /**
     * Reads $socket for the transport's readLine(): what checks took comes first. Null at the end of the stream.
     *
     * What they took is handed out joined, in pieces no larger than a read of the socket. In one piece of any size it
     * would bring more messages at once than a subscription's queue holds. In the pieces the checks took, one per
     * message when a check runs behind each of them, a connection that publishes a lot would read them one at a time,
     * and reach the server's PONG too late for the heartbeat.
     *
     * For the same reason a read that a check has woken goes on one turn of the event loop later: the checks of that turn
     * then fill one read. Behind the server's close nothing more comes, and the recovery waits for the read: it goes on
     * at once.
     */
    private function readSocket(Socket $socket, ?Cancellation $cancellation): ?string
    {
        while ($this->readAhead === '') {
            if ($this->readWake === null || $this->readWake->isCancelled()) {
                $this->readWake = new DeferredCancellation();
            }

            $wake = $this->readWake;
            try {
                return $socket->read(
                    $cancellation === null
                        ? $wake->getCancellation()
                        : new CompositeCancellation($cancellation, $wake->getCancellation()),
                );
            } catch (\Throwable $ended) {
                // Once a check has woken the read, what it took comes before the caller's own cancellation.
                if (!$ended instanceof CancelledException || !$wake->isCancelled()) {
                    throw $ended;
                }
            }

            if (!$this->closeFound) {
                delay(0);
            }
        }

        $bytes = \substr($this->readAhead, $this->readAheadOffset, $this->options->readChunkSizeBytes);
        $this->readAheadOffset += \strlen($bytes);
        if ($this->readAheadOffset === \strlen($this->readAhead)) {
            $this->forgetReadAhead();
        }

        return $bytes;
    }

    /** What was read ahead belongs to one socket: it goes when that one is closed, and a new one starts without it. */
    private function forgetReadAhead(): void
    {
        $this->readAhead = '';
        $this->readAheadOffset = 0;
    }
}
