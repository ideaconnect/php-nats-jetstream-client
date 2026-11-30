<?php

declare(strict_types=1);

namespace IDCT\NATS\Exception;

/**
 * The server refused the publish of a request for lack of permission: it answered with
 * "-ERR 'Permissions Violation for Publish to "<subject>"'" and kept the connection open. No responder received the
 * request, so nothing it asked for was done: a JetStream API call made no change, and a JetStream publish stored
 * nothing. Permissions belong to the connection's user, so a request to the same subject on this connection is refused
 * again until they change.
 *
 * Thrown by request(), requestWithHeaders() and requestMany() (one that has collected no reply - one that has
 * collected a reply is not refused by an -ERR for its subject any more, and goes on collecting), and so by the
 * JetStream API calls and JetStream publishes made through them, as soon as the -ERR is read, whichever fiber's read
 * meets it. Before, request() and requestWithHeaders() waited out their timeout and failed with a
 * {@see TimeoutException}, and requestMany() returned an empty list. Not a {@see ConnectionException}: the connection is
 * fine, and reconnecting would not help. The -ERR still reaches the error listener as before.
 *
 * Thrown as well by fetchBatch() and fetchNext() (one that has received no message), whose pull to
 * "$JS.API.CONSUMER.MSG.NEXT.<stream>.<consumer>" the server refused, at once, where they used to end at their expiry
 * with the {@see JetStreamException} (408) of an empty pull (#260). Not a JetStreamException, so a caller that reads a
 * 408 as "nothing to fetch" does not take it for one. Thrown by a pull consumer run (PullConsumerIterator::handle())
 * whose pulls to that subject the server refused, finite or infinite, once the handler has got what the run's pulls
 * held, where a finite run used to end at its pull's expiry as if the stream were empty and an infinite one pulled
 * for ever; the run's onError is not called for it. And by directGetBatch() (one that has received no reply), whose
 * request to "$JS.API.DIRECT.GET.<stream>" the server refused, and so by KeyValueBucket::getAll() and
 * ObjectStoreBucket::list(), which read through it on every server since 2.37.0, where they used to end with the
 * JetStreamException of a stalled batch after its no-progress interval. Neither of their fallbacks takes it: they
 * catch the {@see UnsupportedFeatureException} of a server without batched Direct Get and a 503.
 * The -ERR names the subject and not the publish: one left unread from an earlier refused publish to the subject
 * refuses a later request, a pull that has received no message, or a Direct Get batch that has received no reply, to
 * it as well, whatever the server did with that request's own publish, and a pull consumer run whatever its pulls
 * received. A pull, or a Direct Get batch, that has received a message is not refused: its own publish got through.
 *
 * Not thrown for a subject the account maps to another one: the server checks the permission on the mapped subject
 * and names that one in the -ERR, not the subject the request or the pull published to (#259). Such a request
 * still fails with its {@see TimeoutException} at its timeout, and such a pull ends as one nothing answers, by
 * default with its 408 at its expiry, or, with an idle_heartbeat, with the missed-heartbeat JetStreamException
 * (code 0) once two heartbeat intervals pass with nothing. A pull consumer run goes on pulling then, and a Direct Get
 * batch stalls.
 */
final class PermissionViolationException extends NatsException
{
    /**
     * @param string $subject The subject the server refused the publish to.
     */
    public function __construct(
        string $message = '',
        int $code = 0,
        ?\Throwable $previous = null,
        private readonly string $subject = '',
    ) {
        parent::__construct($message, $code, $previous);
    }

    /**
     * The subject the server refused the publish to.
     */
    public function getSubject(): string
    {
        return $this->subject;
    }
}
