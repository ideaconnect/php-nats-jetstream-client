<?php

declare(strict_types=1);

namespace IDCT\NATS\Tests\Unit;

use Amp\CancelledException;
use Amp\TimeoutCancellation;
use IDCT\NATS\Tests\Support\FakeTransport;
use IDCT\NATS\Tests\Support\FrameAtATimeTransport;
use PHPUnit\Framework\TestCase;

final class FrameAtATimeTransportTest extends TestCase
{
    public function testAHeldFrameIsHandedOverOnlyOnceACompleteMsgStandsBehindIt(): void
    {
        $headers = "NATS/1.0 409 Consumer Deleted\r\n\r\n";
        $status = sprintf("HMSG inbox.2 1 %1\$d %1\$d\r\n%2\$s\r\n", strlen($headers), $headers);
        $delivery = "MSG orders 1 3\r\nm-2\r\n";
        $inner = new FakeTransport(["PONG\r\n" . $status . "PING\r\n" . substr($delivery, 0, -4)], blockWhenEmpty: true);
        $transport = new FrameAtATimeTransport($inner, '409 Consumer Deleted');

        self::assertSame("PONG\r\n", $transport->readLine(new TimeoutCancellation(1))->await());

        try {
            $transport->readLine(new TimeoutCancellation(0.05))->await();
            self::fail('the status was handed over with no complete MSG behind it');
        } catch (CancelledException) {
        }

        $inner->pushReadChunk(substr($delivery, -4));

        self::assertSame($status, $transport->readLine(new TimeoutCancellation(1))->await());
        self::assertSame("PING\r\n", $transport->readLine(new TimeoutCancellation(1))->await());
        self::assertSame($delivery, $transport->readLine(new TimeoutCancellation(1))->await());
    }
}
