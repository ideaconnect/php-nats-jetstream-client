<?php

declare(strict_types=1);

namespace IDCT\NATS\JetStream\Models;

use IDCT\NATS\JetStream\Enum\AckPolicy;
use IDCT\NATS\JetStream\Enum\DeliverPolicy;
use IDCT\NATS\JetStream\Enum\ReplayPolicy;

/**
 * Immutable subset of JetStream consumer metadata.
 *
 * The readers (`maxDeliver()`, `filterSubjects()`, the three policies, `description()`, `numPending()`,
 * `numAckPending()`) compute their answer from `raw` at each call, so an object built with `raw` only answers as one
 * from {@see self::fromArray()} does. A field that is missing or of another type gives the reader's default.
 */
final class ConsumerInfo
{
    /**
     * Represents a subset of consumer metadata returned by JetStream APIs.
     *
     * @param string $streamName Stream name that owns this consumer.
     * @param string $name Consumer name (durable name for durable consumers).
     * @param bool $push Whether consumer is push-based (`deliver_subject` configured) versus pull-based.
     * @param array<string,mixed> $raw Full consumer info payload returned by `$JS.API.CONSUMER.INFO`.
     * @param int|null $resetSequence The stream sequence a consumer reset moved the consumer to (`reset_seq`): the
     *        next message delivered is the first one at or after it. Only the reply of
     *        {@see \IDCT\NATS\JetStream\JetStreamContext::resetConsumer()} carries it; null otherwise.
     */
    public function __construct(
        public readonly string $streamName,
        public readonly string $name,
        public readonly bool $push,
        /** @var array<string,mixed> */
        public readonly array $raw,
        public readonly ?int $resetSequence = null,
    ) {}

    /**
     * Hydrates consumer info from JetStream API JSON.
     *
     * @param array<string,mixed> $data
     */
    public static function fromArray(array $data): self
    {
        /** @var array<string,mixed> $config */
        $config = is_array($data['config'] ?? null) ? $data['config'] : [];
        $deliverSubject = (string) ($config['deliver_subject'] ?? '');
        $resetSequence = $data['reset_seq'] ?? null;

        return new self(
            streamName: (string) ($data['stream_name'] ?? ''),
            name: (string) ($data['name'] ?? ($config['durable_name'] ?? '')),
            push: $deliverSubject !== '',
            raw: $data,
            resetSequence: is_int($resetSequence) ? $resetSequence : null,
        );
    }

    /**
     * How many times the server delivers one message at most (`config.max_deliver`), or null for no limit.
     *
     * The server reports no limit as -1: a consumer created with 0 or -1 comes back with -1. Null as well when the
     * field is missing, 0 or not an int.
     */
    public function maxDeliver(): ?int
    {
        $maxDeliver = $this->config()['max_deliver'] ?? null;

        return is_int($maxDeliver) && $maxDeliver > 0 ? $maxDeliver : null;
    }

    /**
     * The consumer's filters: `config.filter_subject` first, then `config.filter_subjects` in their order, without
     * non-strings and empty strings; an empty list for a consumer without a filter.
     *
     * The server sends one of the two fields, and no `filter_subject` for an empty one; both together, or an empty
     * string, come only from an object built by hand.
     *
     * @return list<string>
     */
    public function filterSubjects(): array
    {
        $config = $this->config();
        $filters = [$config['filter_subject'] ?? null];
        $more = $config['filter_subjects'] ?? null;
        if (is_array($more)) {
            $filters = array_merge($filters, $more);
        }

        return array_values(array_filter(
            $filters,
            static fn(mixed $filter): bool => is_string($filter) && $filter !== '',
        ));
    }

    /**
     * The ack policy (`config.ack_policy`); null when the field is missing, not a string or a policy this client
     * does not know.
     */
    public function ackPolicy(): ?AckPolicy
    {
        $policy = $this->configString('ack_policy');

        return $policy === null ? null : AckPolicy::tryFrom($policy);
    }

    /**
     * The deliver policy (`config.deliver_policy`); null when the field is missing, not a string or a policy this
     * client does not know.
     */
    public function deliverPolicy(): ?DeliverPolicy
    {
        $policy = $this->configString('deliver_policy');

        return $policy === null ? null : DeliverPolicy::tryFrom($policy);
    }

    /**
     * The replay policy (`config.replay_policy`); null when the field is missing, not a string or a policy this
     * client does not know.
     */
    public function replayPolicy(): ?ReplayPolicy
    {
        $policy = $this->configString('replay_policy');

        return $policy === null ? null : ReplayPolicy::tryFrom($policy);
    }

    /**
     * The consumer's description (`config.description`) when it is a non-empty string, otherwise null. The server
     * leaves the field out when there is none.
     */
    public function description(): ?string
    {
        $description = $this->configString('description');

        return $description === '' ? null : $description;
    }

    /**
     * How many messages of the stream the consumer has not delivered yet (`num_pending`); 0 when the field is
     * missing or not an int.
     */
    public function numPending(): int
    {
        $pending = $this->raw['num_pending'] ?? null;

        return is_int($pending) ? $pending : 0;
    }

    /**
     * How many delivered messages wait for their acknowledgement (`num_ack_pending`); 0 when the field is missing
     * or not an int.
     */
    public function numAckPending(): int
    {
        $pending = $this->raw['num_ack_pending'] ?? null;

        return is_int($pending) ? $pending : 0;
    }

    /**
     * `raw['config']` when it is an array, otherwise an empty one.
     *
     * @return array<mixed>
     */
    private function config(): array
    {
        $config = $this->raw['config'] ?? null;

        return is_array($config) ? $config : [];
    }

    /** The config field `$key` when it is a string, otherwise null. */
    private function configString(string $key): ?string
    {
        $value = $this->config()[$key] ?? null;

        return is_string($value) ? $value : null;
    }
}
