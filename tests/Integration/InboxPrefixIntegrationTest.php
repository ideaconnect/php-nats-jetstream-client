<?php

declare(strict_types=1);

namespace IDCT\NATS\Tests\Integration;

use Amp\CancelledException;
use Amp\TimeoutCancellation;
use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;
use IDCT\NATS\Core\NatsMessage;
use IDCT\NATS\JetStream\JetStreamContext;
use IDCT\NATS\JetStream\KeyValue\KeyValueBucket;
use IDCT\NATS\JetStream\KeyValue\KeyValueEntry;
use PHPUnit\Framework\TestCase;

/**
 * A user who may subscribe only under its own inbox prefix uses JetStream's reply and delivery inboxes (#283). The
 * fixture user `prefixed-user` of `build/nats/userpass.conf` may subscribe under `acc.>` only, and the client connects
 * as that user with `inboxPrefix: 'acc'`. Each of these calls failed while JetStream's inboxes started with a fixed
 * `_INBOX.` literal: the fetch, the pull consumer and the Direct Get batch threw at once, `keys()` and `history()`
 * stalled until their progress timeout, and a watch and a push subscription received nothing, the violation reaching
 * the error listener only.
 *
 * Over the userpass fixture (nats-server 2.12), in both `composer test:e2e` integration stages: every stream and
 * bucket has a name of its own and is deleted at the end.
 */
final class InboxPrefixIntegrationTest extends TestCase
{
    use IntegrationTestBootstrap;

    private const USERNAME = 'prefixed-user';

    private const PASSWORD = 'prefixed-pass';

    private ?NatsClient $client = null;

    /** @var list<string> What the error listener heard. */
    private array $errors = [];

    /** @var list<string> Streams to delete at the end. */
    private array $streams = [];

    /** @var list<KeyValueBucket> Buckets to delete at the end. */
    private array $buckets = [];

    protected function tearDown(): void
    {
        if ($this->client === null) {
            return;
        }

        $js = $this->client->jetStream();
        foreach ($this->buckets as $bucket) {
            try {
                $bucket->deleteBucket()->await();
            } catch (\Throwable) {
            }
        }
        foreach ($this->streams as $stream) {
            try {
                $js->deleteStream($stream)->await();
            } catch (\Throwable) {
            }
        }

        try {
            $this->client->disconnect()->await();
        } catch (\Throwable) {
        }
        $this->client = null;
    }

    public function testFetchBatchWorksForAUserLimitedToItsInboxPrefix(): void
    {
        [$js, $stream, $subject] = $this->streamWithConsumer();
        $js->publish($subject, 'one')->await();

        $messages = $js->fetchBatch($stream, 'reader', 1, 2000)->await();

        self::assertCount(1, $messages);
        self::assertSame('one', $messages[0]->payload);
        $js->ackSync($messages[0])->await();
        self::assertSame([], $this->violations());
    }

    public function testPullConsumerWorksForAUserLimitedToItsInboxPrefix(): void
    {
        [$js, $stream, $subject] = $this->streamWithConsumer();
        $js->publish($subject, 'one')->await();

        $handled = [];
        $consumed = $js->pullConsumer($stream, 'reader')
            ->setBatching(1)->setDepth(1)->setExpiresMs(2000)->setIterations(1)
            ->handle(static function (NatsMessage $message, JetStreamContext $context) use (&$handled): void {
                $handled[] = $message->payload;
                $context->ackSync($message)->await();
            })->await();

        self::assertSame(1, $consumed);
        self::assertSame(['one'], $handled);
        self::assertSame([], $this->violations());
    }

    public function testDirectGetBatchWorksForAUserLimitedToItsInboxPrefix(): void
    {
        [$js, $stream, $subject] = $this->streamWithConsumer();
        foreach (['one', 'two', 'three'] as $payload) {
            $js->publish($subject, $payload)->await();
        }

        $messages = $js->directGetBatch($stream, ['seq' => 1, 'batch' => 3], 2000)->await();

        self::assertSame(['one', 'two', 'three'], array_map(static fn(NatsMessage $message): string => $message->payload, $messages));
        self::assertSame([], $this->violations());
    }

    public function testEphemeralPushSubscriptionWorksForAUserLimitedToItsInboxPrefix(): void
    {
        [$js, $stream, $subject] = $this->streamWithConsumer();
        foreach (['one', 'two'] as $payload) {
            $js->publish($subject, $payload)->await();
        }

        $received = [];
        $sid = $js->subscribeEphemeralPushConsumer(
            $stream,
            static function (NatsMessage $message) use (&$received): void {
                $received[] = $message->payload;
            },
            consumerOptions: ['deliver_policy' => 'all', 'ack_policy' => 'none'],
        )->await();
        $this->pumpUntil(static function () use (&$received): bool {
            return count($received) >= 2;
        });
        $this->clientOrFail()->unsubscribe($sid)->await();

        self::assertSame([], $this->violations());
        self::assertSame(['one', 'two'], $received);
    }

    public function testKeyValueKeysWorksForAUserLimitedToItsInboxPrefix(): void
    {
        $kv = $this->bucket();
        $kv->put('color', 'blue')->await();
        $kv->put('size', 'm')->await();

        $keys = $kv->keys(2.0)->await();
        sort($keys);

        self::assertSame(['color', 'size'], $keys);
        self::assertSame([], $this->violations());
    }

    public function testKeyValueHistoryWorksForAUserLimitedToItsInboxPrefix(): void
    {
        $kv = $this->bucket();
        $kv->put('color', 'blue')->await();
        $kv->put('color', 'green')->await();

        $history = $kv->history('color', 2.0)->await();

        self::assertSame(['blue', 'green'], array_map(static fn(KeyValueEntry $entry): ?string => $entry->value, $history));
        self::assertSame([], $this->violations());
    }

    public function testKeyValueWatchWorksForAUserLimitedToItsInboxPrefix(): void
    {
        $kv = $this->bucket();

        $watched = [];
        $sid = $kv->watch(static function (KeyValueEntry $entry) use (&$watched): void {
            $watched[] = $entry->key . '=' . $entry->value;
        })->await();
        $kv->put('color', 'red')->await();
        $this->pumpUntil(static function () use (&$watched): bool {
            return $watched !== [];
        });
        $this->clientOrFail()->unsubscribe($sid)->await();

        self::assertSame([], $this->violations());
        self::assertSame(['color=red'], $watched);
    }

    // ─── Helpers ──────────────────────────────────────────────────────────

    /**
     * A stream of its own with Direct Get and a durable pull consumer "reader" with explicit acks.
     *
     * @return array{JetStreamContext, string, string} The context, the stream and the subject it stores.
     */
    private function streamWithConsumer(): array
    {
        $js = $this->connectLimitedUser()->jetStream();
        $suffix = strtolower(bin2hex(random_bytes(4)));
        $stream = 'PFX_' . strtoupper($suffix);
        $subject = 'pfx.' . $suffix . '.created';

        $js->createStream($stream, [$subject], ['allow_direct' => true])->await();
        $this->streams[] = $stream;
        $js->createConsumer($stream, 'reader', options: ['ack_policy' => 'explicit'])->await();

        return [$js, $stream, $subject];
    }

    /** A KV bucket of its own, keeping 5 revisions of a key. */
    private function bucket(): KeyValueBucket
    {
        $kv = $this->connectLimitedUser()->jetStream()->keyValue('pfx' . strtolower(bin2hex(random_bytes(4))));
        $kv->create(['history' => 5])->await();
        $this->buckets[] = $kv;

        return $kv;
    }

    /** Connects as the fixture user who may subscribe under `acc.>` only, with `inboxPrefix: 'acc'`. */
    private function connectLimitedUser(): NatsClient
    {
        $this->requireIntegrationEnabled();

        $client = new NatsClient(new NatsOptions(
            servers: [$this->integrationUserPassServerUrl()],
            inboxPrefix: 'acc',
            requestTimeoutMs: 5000,
            username: self::USERNAME,
            password: self::PASSWORD,
            errorListener: function (\Throwable $error): void {
                $this->errors[] = $error->getMessage();
            },
        ));
        $client->connect()->await();
        $this->client = $client;

        return $client;
    }

    private function clientOrFail(): NatsClient
    {
        self::assertNotNull($this->client);

        return $this->client;
    }

    /** Reads from the connection until $done holds or 4 s have passed. */
    private function pumpUntil(\Closure $done): void
    {
        $client = $this->clientOrFail();
        $cancellation = new TimeoutCancellation(4.0);
        try {
            while (!$done()) {
                $client->processIncoming($cancellation)->await();
            }
        } catch (CancelledException) {
        }
    }

    /**
     * The permissions violations the error listener heard.
     *
     * @return list<string>
     */
    private function violations(): array
    {
        return array_values(array_filter(
            $this->errors,
            static fn(string $error): bool => str_contains($error, 'Permissions Violation'),
        ));
    }
}
