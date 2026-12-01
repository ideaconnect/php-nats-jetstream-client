<?php

declare(strict_types=1);

namespace IDCT\NATS\Connection;

/**
 * The watch of an operation's publish for a refusal by the server for lack of permission, such as a pull's
 * ({@see NatsConnection::watchPublishRefusal()}), keyed by the sid of the operation's own reply inbox in
 * {@see NatsConnection::$publishRefusalWatches} until the operation ends it. The connection also lists it by its subject
 * until an -ERR for the subject refuses it (#291).
 *
 * @internal For {@see NatsConnection} alone; not part of the supported API.
 */
final class PublishRefusalWatch
{
    /** The server's -ERR text once it refused the watched publish, null while it has not. */
    public ?string $refusal = null;

    /**
     * @param int $sid The operation's own reply inbox.
     * @param string $subject The subject the operation publishes to.
     * @param (\Closure(): void)|null $onRefused Called once the refusal is recorded; must not suspend.
     */
    public function __construct(
        public readonly int $sid,
        public readonly string $subject,
        public readonly ?\Closure $onRefused,
    ) {}
}
