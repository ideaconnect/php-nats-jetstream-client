<?php

declare(strict_types=1);

namespace IDCT\NATS\JetStream;

/**
 * Stable JetStream API error numbers (the envelope's `err_code`, ADR-1) - the field error kinds are
 * discriminated on, since `code` carries only an HTTP-like class and `description` wording varies
 * between server versions. Mirrors nats.go `JSErrCode*`.
 */
final class ApiErrCode
{
    /** `404 consumer not found` (nats-server `JSConsumerNotFoundErr`). */
    public const CONSUMER_NOT_FOUND = 10014;

    /** `404 stream not found` (nats-server `JSStreamNotFoundErr`). */
    public const STREAM_NOT_FOUND = 10059;

    public const STREAM_NAME_IN_USE = 10058;

    /** `400 wrong last sequence: N` (nats-server `JSStreamWrongLastSequenceErrF`). */
    public const STREAM_WRONG_LAST_SEQUENCE = 10071;

    /**
     * `400 wrong last sequence` (nats-server `JSStreamWrongLastSequenceConstantErr`, NATS 2.11+): a write with
     * `Nats-Expected-Last-Subject-Sequence` that reaches a replicated stream while another write to the same subject is
     * still being proposed (https://github.com/nats-io/nats-server/blob/v2.15.3/server/errors.json#L1622-L1631). nats.go
     * `JSErrCodeStreamWrongLastSequenceConstant`. A KeyValue bucket reports it as {@see STREAM_WRONG_LAST_SEQUENCE},
     * with the server's error as the previous exception; `JetStreamContext::publish()` passes it on unchanged.
     */
    public const STREAM_WRONG_LAST_SEQUENCE_CONSTANT = 10164;

    /**
     * `409 duplicate message id is in process` (nats-server `JSStreamDuplicateMessageConflict`, NATS 2.11+): a publish
     * whose Nats-Msg-Id matches one the stream is still storing. Not a refusal: the earlier publish's ack decides.
     */
    public const STREAM_DUPLICATE_MESSAGE_CONFLICT = 10158;

    /**
     * `400 invalid reset: ...` (nats-server `JSConsumerInvalidResetErr`, NATS 2.14+): a consumer reset to a sequence the
     * consumer's config does not allow (a `deliver_policy` other than `all`, `by_start_sequence` or `by_start_time`, or a
     * sequence before the consumer's start). nats.go `JSErrCodeConsumerInvalidReset`.
     */
    public const CONSUMER_INVALID_RESET = 10204;

    /**
     * `400 batch publish is disabled` (nats-server `JSBatchPublishDisabledErr`, NATS 2.14+): a fast-ingest batch (ADR-50)
     * sent to a stream without `allow_batched`
     * (https://github.com/nats-io/nats-server/blob/v2.14.10/server/errors.json#L2033-L2036).
     */
    public const BATCH_PUBLISH_DISABLED = 10205;

    /**
     * Extracts `err_code` from a decoded error envelope, or null when absent (a server predating the
     * field). A zero is treated as absent: real servers never emit `err_code: 0` (Go omitempty), so
     * it can only come from a malformed proxy - taking it as authoritative would disable the
     * description fallback and silently break error discrimination.
     *
     * @param array<string,mixed> $error
     */
    public static function fromEnvelope(array $error): ?int
    {
        $code = isset($error['err_code']) ? (int) $error['err_code'] : 0;

        return $code !== 0 ? $code : null;
    }
}
