<?php

declare(strict_types=1);

namespace IDCT\NATS\JetStream\Models;

use IDCT\NATS\Exception\JetStreamException;

/**
 * What {@see \IDCT\NATS\JetStream\FastPublisher::settle()} returns: the server's word on a fast-ingest batch (ADR-50),
 * or that the publisher sent nothing.
 *
 * - {@see $pubAck} set, {@see $failure} null: the PubAck counts every message the publisher sent (the batch sequence
 *   of the commit it answers, or of the EOB commit it answers minus one). In gap mode `ok` that is a batch sequence,
 *   not the number of messages stored, as for commit().
 * - Both set: the server ended the batch with a PubAck of another count (after a gap or a refused message in gap mode
 *   `fail`), or with a plain PubAck (a server before 2.14 stored the message as a plain publish). {@see $failure} is
 *   the exception add() and commit() throw for that end.
 * - {@see $pubAck} null, {@see $failure} set: the server ended the batch with an error (for instance err_code 10208,
 *   the batch is unknown) or a status.
 * - Both null ({@see nothingSent()}): the publisher never sent a message, so there is no batch on the server.
 */
final class FastBatchEnd
{
    /**
     * @param PubAck|null             $pubAck  The PubAck the server ended the batch with, whatever its count; null when
     *                                         the end was an error or a status, or nothing was sent.
     * @param JetStreamException|null $failure Null when $pubAck counts every message sent, or nothing was sent;
     *                                         otherwise why the batch ended without every message stored.
     */
    public function __construct(
        public readonly ?PubAck $pubAck,
        public readonly ?JetStreamException $failure,
    ) {}

    /**
     * Whether the publisher never sent a message: there is no batch on the server, and nothing of it was stored.
     */
    public function nothingSent(): bool
    {
        return $this->pubAck === null && $this->failure === null;
    }
}
