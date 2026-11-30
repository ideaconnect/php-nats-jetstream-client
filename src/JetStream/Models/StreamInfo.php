<?php

declare(strict_types=1);

namespace IDCT\NATS\JetStream\Models;

use IDCT\NATS\JetStream\Enum\RetentionPolicy;

/**
 * Immutable subset of JetStream stream metadata.
 *
 * The readers (`retention()`, `replicas()`, `clusterName()`, `messages()`) compute their answer from `raw` at each
 * call, so an object built with `raw` only answers as one from {@see self::fromArray()} does. A field that is
 * missing or of another type gives the reader's default.
 */
final class StreamInfo
{
    /**
     * Represents the selected stream metadata returned by JetStream APIs.
     *
     * @param string $name Stream name from stream configuration.
     * @param list<string> $subjects Subject filters bound to the stream.
     * @param array<string,mixed> $raw Full stream info payload returned by `$JS.API.STREAM.INFO`.
     */
    public function __construct(
        public readonly string $name,
        /** @var list<string> */
        public readonly array $subjects,
        /** @var array<string,mixed> */
        public readonly array $raw,
    ) {}

    /**
     * Hydrates stream information from JetStream API JSON.
     *
     * @param array<string,mixed> $data
     */
    public static function fromArray(array $data): self
    {
        /** @var array<string,mixed> $config */
        $config = is_array($data['config'] ?? null) ? $data['config'] : [];
        /** @var list<string> $subjects */
        $subjects = array_values(array_filter(
            is_array($config['subjects'] ?? null) ? $config['subjects'] : [],
            static fn(mixed $value): bool => is_string($value),
        ));

        return new self(
            name: (string) ($config['name'] ?? ''),
            subjects: $subjects,
            raw: $data,
        );
    }

    /**
     * The retention policy (`config.retention`): `Limits` when the field is missing, the server's default; null when
     * it is not a string or a policy this client does not know, so that a newer server's policy is not reported as
     * `Limits`.
     */
    public function retention(): ?RetentionPolicy
    {
        $config = $this->config();
        if (!array_key_exists('retention', $config)) {
            return RetentionPolicy::Limits;
        }

        $retention = $config['retention'];

        return is_string($retention) ? RetentionPolicy::tryFrom($retention) : null;
    }

    /** How many replicas the stream has (`config.num_replicas`) when it is an int above 0, otherwise 1. */
    public function replicas(): int
    {
        $replicas = $this->config()['num_replicas'] ?? null;

        return is_int($replicas) && $replicas > 0 ? $replicas : 1;
    }

    /**
     * The name of the cluster the stream is on (`cluster.name`) when it is a non-empty string, otherwise null. The
     * server leaves `cluster` and its `name` out when they are empty: a single server sends `cluster` with its
     * `leader` only, without a `name`.
     */
    public function clusterName(): ?string
    {
        $cluster = $this->raw['cluster'] ?? null;
        $name = is_array($cluster) ? ($cluster['name'] ?? null) : null;

        return is_string($name) && $name !== '' ? $name : null;
    }

    /** How many messages the stream holds (`state.messages`); 0 when the field is missing or not an int. */
    public function messages(): int
    {
        $state = $this->raw['state'] ?? null;
        $messages = is_array($state) ? ($state['messages'] ?? null) : null;

        return is_int($messages) ? $messages : 0;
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
}
