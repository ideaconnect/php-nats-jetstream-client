<?php

declare(strict_types=1);

namespace IDCT\NATS\JetStream\ObjectStore;

/**
 * How many chunks an Object Store download asks for in its next pull (#410).
 *
 * The chunks of one pull are sent at once. What has not arrived when the pull's window ends, 11 s with the client's
 * slack, is lost, and nats-server closes a connection on which one write takes 10 s (`write_deadline`). So a pull asks
 * for what the link brings in 2 s, going by the speed of the one before it.
 *
 * @internal
 */
final class DownloadBatchSize
{
    /** The most one pull asks for: it bounds the memory a download holds to about this many chunks. */
    public const MAX_CHUNKS = 64;

    /** What the first pull asks for, in bytes: nothing is known about the link yet. */
    private const FIRST_PULL_BYTES = 524_288;

    /** How long a pull should take, in nanoseconds. */
    private const TARGET_NS = 2_000_000_000;

    /**
     * The first pull of an object of $size bytes stored in $chunks chunks: at least one chunk.
     *
     * @param int<1, max> $chunks
     */
    public static function first(int $size, int $chunks): int
    {
        $chunkBytes = intdiv($size, $chunks);

        // The record's size is not checked against its chunks: below a byte a chunk there is nothing to go by.
        if ($chunkBytes === 0) {
            return self::MAX_CHUNKS;
        }

        return max(1, min(self::MAX_CHUNKS, intdiv(self::FIRST_PULL_BYTES, $chunkBytes)));
    }

    /**
     * The pull after one that asked for $batch chunks and took $elapsedNs: at most twice as many, at least one.
     */
    public static function next(int $batch, int $elapsedNs): int
    {
        return max(1, min(self::MAX_CHUNKS, 2 * $batch, intdiv($batch * self::TARGET_NS, max(1, $elapsedNs))));
    }
}
