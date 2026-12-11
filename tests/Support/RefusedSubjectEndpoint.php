<?php

declare(strict_types=1);

namespace IDCT\NATS\Tests\Support;

use IDCT\NATS\Core\NatsMessage;
use IDCT\NATS\Services\Service;
use IDCT\NATS\Services\ServiceEndpoint;

/**
 * Stores an endpoint directly on a {@see Service}'s `endpoints` and `handlers` properties, the way its own
 * addEndpoint() used to store any subject before it was checked at the call (#359). A few tests give an
 * endpoint a subject the connection refuses (such as `bad subject`, with whitespace) to make start() or a late
 * subscribe fail once the stored endpoint reaches the SUB check; addEndpoint() itself now refuses such a
 * subject before anything is stored, so those tests reach the same stored state through this helper instead.
 */
final class RefusedSubjectEndpoint
{
    public static function storeOn(Service $service, string $name, string $subject): void
    {
        $handler = static fn(NatsMessage $message): string => 'no';
        $endpoint = new ServiceEndpoint($name, $subject, 'q');

        foreach (['endpoints' => $endpoint, 'handlers' => $handler] as $property => $value) {
            $reflection = new \ReflectionProperty($service, $property);
            $stored = $reflection->getValue($service);
            $stored[$subject] = $value;
            $reflection->setValue($service, $stored);
        }
    }
}
