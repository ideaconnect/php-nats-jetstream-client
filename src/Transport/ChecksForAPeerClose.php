<?php

declare(strict_types=1);

namespace IDCT\NATS\Transport;

use Amp\Cancellation;
use Amp\Socket\ResourceSocket;
use Amp\Socket\Socket;
use Revolt\EventLoop;

/**
 * The check behind {@see PeerCloseAwareTransportInterface::peerClosed()} for a transport over an Amp socket, and the
 * read that returns what the check took.
 *
 * What nothing reads stays in the socket in front of the server's close: the PING nats-server sends about 2 s after
 * the connect, the PONG behind it, over TLS a close_notify, over WebSocket a Close frame. A check that finds bytes
 * therefore takes them and looks at what they are (#469). It takes them through the stream, as Amp reads, because
 * over TLS the socket itself shows only ciphertext. The next read returns them first.
 */
trait ChecksForAPeerClose
{
    /** The most bytes checks hold for the next read. */
    private const READ_AHEAD_LIMIT = 65_536;

    /**
     * How often checks take bytes before the event loop has had a turn. Amp's read gives it one after eleven reads
     * in a row that found data. A read that returns what a check took skips that, so a handler that publishes while
     * the server keeps sending would keep every timer waiting.
     */
    private const TAKES_PER_TURN = 10;

    /** What checks took from the socket and no read has returned yet. */
    private string $readAhead = '';

    /** Whether $readAhead holds more than {@see onlyProtocolReadAhead()} allows. No check takes more until it is read. */
    private bool $deliveryReadAhead = false;

    /** Reads waiting on the socket. A count, because Amp refuses a second read while the first one goes on waiting. */
    private int $readsWaiting = 0;

    private int $takesThisTurn = 0;

    /** Whether a close may follow what was read ahead without anything being lost ({@see isOnlyProtocol()}). */
    abstract private function onlyProtocolReadAhead(): bool;

    /**
     * Whether the peer of $socket has closed it with nothing in front of the close that a read has to deliver. Does
     * not wait: the socket is non-blocking.
     *
     * With nothing unread this is one peek at the socket (MSG_PEEK), about half a microsecond.
     */
    private function peerHasClosed(?Socket $socket): bool
    {
        $resource = $socket instanceof ResourceSocket ? $socket->getResource() : null;
        if (!\is_resource($resource) || $this->deliveryReadAhead) {
            return false;
        }

        $next = @\stream_socket_recvfrom($resource, 1, \STREAM_PEEK);
        if ($next === false) {
            return false;
        }

        // The bytes are the waiting read's. Taken here, they would not wake it.
        if ($this->readsWaiting > 0) {
            return $next === '';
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

        // Also at the end of the socket: OpenSSL can still hold bytes it has decrypted.
        while (\strlen($this->readAhead) < self::READ_AHEAD_LIMIT) {
            $bytes = (string) @\stream_get_contents($resource, self::READ_AHEAD_LIMIT - \strlen($this->readAhead));
            if ($bytes === '') {
                return \feof($resource);
            }

            $this->readAhead .= $bytes;
            if (!$this->onlyProtocolReadAhead()) {
                $this->deliveryReadAhead = true;

                return false;
            }
        }

        return false;
    }

    /**
     * Whether $bytes, the last ones a server sent, are of no use once it is gone: whole PING, PONG and INFO lines, and
     * at the end one of them that is not complete yet. Everything else has to reach a read: a delivery, an -ERR. So
     * does +OK, which comes once per publish with `verbose` on: a publisher that never reads would pile them up here.
     */
    private static function isOnlyProtocol(string $bytes): bool
    {
        return \preg_match('/\A(?:(?:PING|PONG|INFO [^\r\n]*)\r\n)*+(?:[PI][^\r\n]*\r?)?\z/', $bytes) === 1;
    }

    /** Reads $socket for the transport's readLine(): what a check took comes first. Null at the end of the stream. */
    private function readSocket(Socket $socket, ?Cancellation $cancellation): ?string
    {
        if ($this->readAhead !== '') {
            $bytes = $this->readAhead;
            $this->forgetReadAhead();

            return $bytes;
        }

        $this->readsWaiting++;
        try {
            return $socket->read($cancellation);
        } finally {
            $this->readsWaiting--;
        }
    }

    /** What was read ahead belongs to one socket: a new one starts without it. */
    private function forgetReadAhead(): void
    {
        $this->readAhead = '';
        $this->deliveryReadAhead = false;
    }
}
