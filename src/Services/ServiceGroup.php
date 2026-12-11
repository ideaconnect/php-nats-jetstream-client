<?php

declare(strict_types=1);

namespace IDCT\NATS\Services;

use IDCT\NATS\Core\NatsMessage;
use IDCT\NATS\Core\Subject;

/**
 * Subject-prefix helper for grouping related service endpoints.
 */
final class ServiceGroup
{
    /**
     * The group's queue group for its endpoints and nested groups that set none: {@see Service::INHERIT_QUEUE_GROUP}
     * for the service's, `null` for no queue group.
     */
    private readonly ?string $queueGroup;

    /**
     * Creates a grouped endpoint registrar using a fixed subject prefix.
     *
     * @param Service $service Service runtime that owns subscriptions.
     * @param string $prefix Subject token prefix (dot-joined) applied to added endpoints.
     * @param ?string $queueGroup The group's queue group (ADR-32): {@see Service::INHERIT_QUEUE_GROUP} (the default) for
     *        the service's, `null` or `''` for no queue group, any other string for that queue group.
     *
     * @throws \InvalidArgumentException When the queue group contains whitespace, or `$prefix`, trimmed of
     *         surrounding dots, cannot be part of a subject (empty prefixes are allowed; wildcard tokens are).
     */
    public function __construct(
        private readonly Service $service,
        private readonly string $prefix,
        ?string $queueGroup = Service::INHERIT_QUEUE_GROUP,
    ) {
        // Every endpoint subject under this group contains the trimmed prefix, so anything this refuses could
        // never be subscribed either; wildcards are allowed, as they are for an endpoint subject (#359).
        $trimmedPrefix = trim($prefix, '.');
        if ($trimmedPrefix !== '') {
            $problem = Subject::problem($trimmedPrefix, allowWildcards: true);
            if ($problem !== null) {
                throw new \InvalidArgumentException(sprintf('Service group name "%s" is invalid: %s', $trimmedPrefix, $problem));
            }
        }

        $this->queueGroup = Service::queueGroupSetting($queueGroup);
    }

    /**
     * @param callable(NatsMessage):(string|array<string,mixed>|null)|ServiceEndpointHandlerInterface|class-string<ServiceEndpointHandlerInterface>|object $handler
     * @param ?string $queueGroup The endpoint's queue group: {@see Service::INHERIT_QUEUE_GROUP} (the default) for the
     *        group's, `null` or `''` for no queue group, any other string for that queue group.
     * @param array<string,mixed>|null $schema
     * @param array<string,string> $metadata Per-endpoint metadata, forwarded to the underlying endpoint (#40).
     * @param (callable(ServiceEndpoint):array<string,mixed>)|null $statsHandler Per-endpoint stats supplier, forwarded (#40/#50).
     *
     * @throws \InvalidArgumentException When the name, the queue group or the handler is invalid, when the full
     *         subject (this group's prefix joined with $subject) could not be subscribed, or when it is taken
     *         (before anything is stored).
     */
    public function addEndpoint(string $name, string $subject, callable|object|string $handler, ?string $queueGroup = Service::INHERIT_QUEUE_GROUP, ?array $schema = null, array $metadata = [], ?callable $statsHandler = null): self
    {
        $fullSubject = $this->joinSubject($this->prefix, $subject);
        $this->service->addEndpoint($name, $fullSubject, $handler, $this->ownOrInherited($queueGroup), $schema, $metadata, $statsHandler);

        return $this;
    }

    /**
     * Creates nested endpoint group within current prefix.
     *
     * @param ?string $queueGroup The nested group's queue group: {@see Service::INHERIT_QUEUE_GROUP} (the default) for
     *        this group's, `null` or `''` for no queue group, any other string for that queue group.
     *
     * @throws \InvalidArgumentException When the queue group contains whitespace, or the full name (this group's
     *         prefix joined with $name), trimmed of surrounding dots, cannot be part of a subject.
     */
    public function addGroup(string $name, ?string $queueGroup = Service::INHERIT_QUEUE_GROUP): self
    {
        return new self($this->service, $this->joinSubject($this->prefix, $name), $this->ownOrInherited($queueGroup));
    }

    /**
     * The queue group given to an endpoint or a nested group, or this group's when it sets none. A `null` (no queue
     * group) of either is kept: it is a setting, not the absence of one.
     */
    private function ownOrInherited(?string $queueGroup): ?string
    {
        return $queueGroup === Service::INHERIT_QUEUE_GROUP ? $this->queueGroup : $queueGroup;
    }

    private function joinSubject(string $prefix, string $subject): string
    {
        $left = trim($prefix, '.');
        $right = trim($subject, '.');

        if ($left === '') {
            return $right;
        }

        if ($right === '') {
            return $left;
        }

        return $left . '.' . $right;
    }
}
