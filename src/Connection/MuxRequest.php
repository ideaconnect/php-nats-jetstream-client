<?php

declare(strict_types=1);

namespace IDCT\NATS\Connection;

use Amp\DeferredCancellation;
use IDCT\NATS\Core\NatsMessage;

/**
 * A request in flight on the connection's shared reply inbox (#118): request()'s or requestMany()'s, keyed by its token
 * in {@see NatsConnection::$muxRequests} from before its publish is written until it ends. It carries what routes its
 * replies, what wakes its waits, the subject an -ERR names, and the refusal that -ERR records
 * ({@see NatsConnection::refuseRequestsTo()}, #291). The connection also lists it by its subject while an -ERR for the
 * subject can still refuse it.
 *
 * PHP turns a token made only of digits into an int array key, so the connection reads a request's token and subject
 * from this record, never from an array key.
 *
 * @internal For {@see NatsConnection} alone; not part of the supported API.
 */
final class MuxRequest
{
    /**
     * The server's -ERR text once it refused the request's publish for lack of permission, null while it has not. A
     * requestMany() clears it at its first reply, which proves that its own publish got through (#258).
     */
    public ?string $refusal = null;

    /**
     * @param string $token The suffix of the request's reply subject, "<muxBase>.<token>".
     * @param \Closure(NatsMessage): void $handler Routes one reply to the request ({@see NatsConnection::dispatchMuxReply()}).
     * @param DeferredCancellation $wake The wake-up of the request's waits: the request fires it with its reply, and
     *        the connection fires it when it drops or rejects the reply inbox (#180) or refuses the request.
     *        requestMany() replaces it at each reply ({@see NatsConnection::renewMuxWake()}).
     * @param string $subject The subject the request is sent to, which a refusal of its publish names.
     */
    public function __construct(
        public readonly string $token,
        public readonly \Closure $handler,
        public DeferredCancellation $wake,
        public readonly string $subject,
    ) {}
}
