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
 * A pass-through decorator of a transport whose reads hand their bytes on one turn of the event loop after they came, so
 * that a read is still under way when what came with it has been found out already. It records what the client wrote.
 */
final class LateReadTransport implements PeerCloseAwareTransportInterface
{
    /** @var list<string> What the client wrote, write by write. */
    public array $written = [];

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
            $bytes = $this->inner->readLine($cancellation)->await();
            $turn = new DeferredFuture();
            EventLoop::defer(static function () use ($turn): void {
                $turn->complete();
            });
            $turn->getFuture()->await();

            return $bytes;
        });
    }

    public function peerClosed(): bool
    {
        return $this->inner->peerClosed();
    }

    public function close(): Future
    {
        return $this->inner->close();
    }
}
