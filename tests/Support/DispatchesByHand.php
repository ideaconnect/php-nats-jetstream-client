<?php

declare(strict_types=1);

namespace IDCT\NATS\Tests\Support;

use IDCT\NATS\Connection\NatsConnection;
use IDCT\NATS\Core\NatsClient;
use IDCT\NATS\Protocol\ProtocolParser;

/**
 * Handles a chunk the way the fiber whose read brought it does, without a read: for tests of what a chunk does to an
 * operation whose own read is on the socket by then.
 *
 * A read used to get there by itself. Its dispatch waited in the middle of the chunk, for the PONG a server PING asks for
 * or in the listener of an INFO's event, with the read slot free, and the operation's read took the socket meanwhile.
 * Since #488 a dispatch handles every frame of its chunk before it waits for anything. The wake-ups and deliveries these
 * tests pin stay, so the tests stage the shape by hand: take the application's loop off the socket (hold it up in a
 * handler, or stop it), wait until the operation's read has the socket, then call {@see dispatchByHand()}. Without that
 * wait a test passes whether or not the wake-up it is for is there.
 */
trait DispatchesByHand
{
    /**
     * Dispatches each of $reads as a read of its own, without the delivery behind it: what they bring stays queued for
     * its subscriptions, as what an earlier read left for a subscriber that has fallen behind does. The bound of a
     * subscription's queue counts only what earlier reads left (#490), so a test of an overflow queues the first
     * messages with this, and its own read then brings the one that finds the queue full. An operation takes what is
     * queued for its own inbox before it reads: a test of an inbox that is exempt from the bound queues two reads.
     */
    private static function queueByHand(NatsConnection|NatsClient $on, string ...$reads): void
    {
        $connection = $on instanceof NatsConnection ? $on : (new \ReflectionProperty(NatsClient::class, 'connection'))->getValue($on);
        foreach ($reads as $bytes) {
            (new \ReflectionMethod(NatsConnection::class, 'dispatchFrames'))->invoke($connection, (new ProtocolParser())->push($bytes));
        }
    }

    /**
     * Dispatches the frames of $bytes on $connection and delivers what they queued. Returns what the dispatch threw,
     * which a read throws once it has delivered.
     */
    private static function dispatchByHand(NatsConnection $connection, string $bytes): ?\Throwable
    {
        $frames = (new ProtocolParser())->push($bytes);
        $failure = null;
        try {
            (new \ReflectionMethod(NatsConnection::class, 'dispatchFrames'))->invoke($connection, $frames);
        } catch (\Throwable $e) {
            $failure = $e;
        }

        (new \ReflectionMethod(NatsConnection::class, 'deliverPending'))->invoke($connection, false);

        return $failure;
    }
}
