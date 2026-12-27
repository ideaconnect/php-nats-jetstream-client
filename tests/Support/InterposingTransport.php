<?php

declare(strict_types=1);

namespace IDCT\NATS\Tests\Support;

use Amp\Cancellation;
use Amp\Future;
use IDCT\NATS\Transport\TlsAwareTransportInterface;

use function Amp\async;

/**
 * A transport decorator for a live server that runs a callback before one write goes out: the first write that starts
 * with a given prefix. That write waits for the callback, so that what the callback does, such as another client's
 * write, reaches the server between two requests of this client, without timing. Everything else passes through.
 */
final class InterposingTransport implements TlsAwareTransportInterface
{
    private bool $done = false;

    /**
     * @param \Closure():void $first Runs before the write; what it throws fails that write.
     */
    public function __construct(
        private readonly TlsAwareTransportInterface $inner,
        private readonly string $prefix,
        private readonly \Closure $first,
    ) {}

    public function connect(string $dsn, int $timeoutMs): Future
    {
        return $this->inner->connect($dsn, $timeoutMs);
    }

    public function upgradeTls(): Future
    {
        return $this->inner->upgradeTls();
    }

    public function tlsActive(): bool
    {
        return $this->inner->tlsActive();
    }

    public function write(string $bytes): Future
    {
        if ($this->done || !str_starts_with($bytes, $this->prefix)) {
            return $this->inner->write($bytes);
        }

        $this->done = true;

        return async(function () use ($bytes): void {
            ($this->first)();
            $this->inner->write($bytes)->await();
        });
    }

    public function readLine(?Cancellation $cancellation = null): Future
    {
        return $this->inner->readLine($cancellation);
    }

    public function close(): Future
    {
        return $this->inner->close();
    }
}
