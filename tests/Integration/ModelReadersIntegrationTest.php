<?php

declare(strict_types=1);

namespace IDCT\NATS\Tests\Integration;

use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;
use IDCT\NATS\JetStream\Configuration\ConsumerConfiguration;
use IDCT\NATS\JetStream\Configuration\StreamConfiguration;
use IDCT\NATS\JetStream\Enum\AckPolicy;
use IDCT\NATS\JetStream\Enum\DeliverPolicy;
use IDCT\NATS\JetStream\Enum\ReplayPolicy;
use IDCT\NATS\JetStream\Enum\RetentionPolicy;
use PHPUnit\Framework\TestCase;

use function Amp\delay;

/**
 * The readers of `StreamInfo` and `ConsumerInfo` against what a live server answers. It runs in both
 * `composer test:e2e` integration stages: against the `nats` fixture (2.12) and against `nats-214` (2.14).
 */
final class ModelReadersIntegrationTest extends TestCase
{
    use IntegrationTestBootstrap;

    private ?NatsClient $client = null;

    private ?string $stream = null;

    protected function tearDown(): void
    {
        if ($this->client === null) {
            return;
        }

        if ($this->stream !== null) {
            try {
                $this->client->jetStream()->deleteStream($this->stream)->await();
            } catch (\Throwable) {
            }
        }

        try {
            $this->client->disconnect()->await();
        } catch (\Throwable) {
        }
    }

    /**
     * An interest stream and a consumer with explicit acks, `max_deliver` 5 and two filters that do not overlap,
     * created before three messages that the first filter takes (an interest stream keeps only what a consumer's
     * filter takes). The stream reads as interest, one replica, no cluster name, three messages; the consumer as
     * 5, the two filters, explicit, all, instant, no description, three pending and none waiting for an ack.
     */
    public function testTheReadersAnswerWhatTheServerReports(): void
    {
        $this->requireIntegrationEnabled();

        $this->client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $this->client->connect()->await();
        $js = $this->client->jetStream();

        $this->stream = 'ITREADERS' . strtoupper(bin2hex(random_bytes(3)));
        $base = 'it.' . strtolower($this->stream);
        $filters = [$base . '.orders.*', $base . '.audit.>'];

        $js->addStream(StreamConfiguration::create($this->stream)->subjects($base . '.>')->retention(RetentionPolicy::Interest))->await();
        $js->addConsumer(
            $this->stream,
            ConsumerConfiguration::create()->durable('READER')->ackPolicy(AckPolicy::Explicit)->maxDeliver(5)->filterSubjects($filters),
        )->await();
        foreach (['created', 'paid', 'shipped'] as $event) {
            $js->publish($base . '.orders.' . $event, $event)->await();
        }

        $stream = $js->getStream($this->stream)->await();
        self::assertSame(RetentionPolicy::Interest, $stream->retention());
        self::assertSame(1, $stream->replicas());
        self::assertNull($stream->clusterName());
        self::assertSame(3, $stream->messages());

        // The server acknowledges a publish before it counts the message for the consumer (#413).
        $deadline = $this->monotonic() + 5.0;
        $consumer = $js->getConsumer($this->stream, 'READER')->await();
        while ($consumer->numPending() !== 3 && $this->monotonic() < $deadline) {
            delay(0.01);
            $consumer = $js->getConsumer($this->stream, 'READER')->await();
        }
        self::assertSame(5, $consumer->maxDeliver());
        self::assertSame($filters, $consumer->filterSubjects());
        self::assertSame(AckPolicy::Explicit, $consumer->ackPolicy());
        self::assertSame(DeliverPolicy::All, $consumer->deliverPolicy());
        self::assertSame(ReplayPolicy::Instant, $consumer->replayPolicy());
        self::assertNull($consumer->description());
        self::assertSame(3, $consumer->numPending());
        self::assertSame(0, $consumer->numAckPending());
    }
}
