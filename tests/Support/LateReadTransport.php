<?php

declare(strict_types=1);

namespace IDCT\NATS\Tests\Support;

use Amp\Cancellation;
use Amp\DeferredFuture;
use Amp\Future;
use IDCT\NATS\Transport\PeerCloseAwareTransportInterface;
use Revolt\EventLoop;

use function Amp\async;

/**
 * A pass-through decorator of a transport whose reads hand their bytes on one turn of the event loop after they came, as
 * the ext-ev driver does for a timer that is due: it runs the timer first, and reports the socket readable behind it. A
 * test then shows what that order does whichever driver it runs on.
 *
 * Until the bytes are handed on, the read counts as waiting on the socket: {@see peerClosed()} answers false, as the
 * built-in transports do while one waits.
 */
final class LateReadTransport implements PeerCloseAwareTransportInterface
{
    /** @var list<string> What the client wrote, write by write. */
    public array $written = [];

    private int $readsUnderWay = 0;

    public function __construct(private readonly PeerCloseAwareTransportInterface $inner) {}

    public function connect(string $dsn, int $timeoutMs): Future
    {
        return $this->inner->connect($dsn, $timeoutMs);
    }

    public function upgradeTls(): Future
    {
        return $this->inner->upgradeTls();
    }

    public function write(string $bytes): Future
    {
        $this->written[] = $bytes;

        return $this->inner->write($bytes);
    }

    public function readLine(?Cancellation $cancellation = null): Future
    {
        return async(function () use ($cancellation): string {
            $this->readsUnderWay++;
            try {
                $bytes = $this->inner->readLine($cancellation)->await();
                $turn = new DeferredFuture();
                EventLoop::defer(static function () use ($turn): void {
                    $turn->complete();
                });
                $turn->getFuture()->await();

                return $bytes;
            } finally {
                $this->readsUnderWay--;
            }
        });
    }

    public function peerClosed(): bool
    {
        return $this->readsUnderWay === 0 && $this->inner->peerClosed();
    }

    public function close(): Future
    {
        return $this->inner->close();
    }
}
