<?php

declare(strict_types=1);

namespace IDCT\NATS\Tests\Support;

use Amp\Cancellation;
use Amp\Future;
use IDCT\NATS\Exception\ProtocolException;
use IDCT\NATS\Transport\TransportInterface;

/**
 * A pass-through decorator of a transport that can be told to fail one read with a {@see ProtocolException}, as a
 * transport that meets bytes it cannot take does (the WebSocket transport's inflate failure, say).
 */
final class ViolatingReadTransport implements TransportInterface
{
    /** One-shot: the next read that starts fails instead of reaching the inner transport. */
    public bool $violateNextRead = false;

    public function __construct(private readonly TransportInterface $inner) {}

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
        return $this->inner->write($bytes);
    }

    public function readLine(?Cancellation $cancellation = null): Future
    {
        if ($this->violateNextRead) {
            $this->violateNextRead = false;

            return Future::error(new ProtocolException('Invalid frame'));
        }

        return $this->inner->readLine($cancellation);
    }

    public function close(): Future
    {
        return $this->inner->close();
    }
}
