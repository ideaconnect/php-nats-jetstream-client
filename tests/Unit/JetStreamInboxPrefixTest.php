<?php

declare(strict_types=1);

namespace IDCT\NATS\Tests\Unit;

use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;
use IDCT\NATS\Core\NatsMessage;
use IDCT\NATS\Exception\NatsException;
use IDCT\NATS\Tests\Support\FakeTransport;
use IDCT\NATS\Tests\Support\OrderedConsumerResetServer;
use IDCT\NATS\Tests\Support\OwnsTestResources;
use IDCT\NATS\Tests\Support\PrefixedJetStreamServer;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * Every inbox JetStream subscribes to starts with the connection's `NatsOptions::inboxPrefix` (#283). Each of them
 * started with a fixed `_INBOX.` literal, so a user who may subscribe only under its own prefix (`acc.>`) could not
 * fetch, pull, read a Direct Get batch, list keys, read a key's history or receive anything on a push subscription,
 * an ordered consumer or a watch, and an account import had to export prefixes that every client of the library
 * shares. With the default prefix the subjects are those of before: `_INBOX.JS.FETCH.<24 hex>` and so on.
 *
 * Each test runs with the prefix `acc` and with the default, and asserts the whole subject by pattern: the prefix,
 * a dot, the kind of the inbox (`JS.FETCH`, `KV.KEYS`, ...) and the 24 hex digits of {@see \IDCT\NATS\Core\Inbox}
 * (and `.*` for the pull inbox's wildcard), the subscription the client writes and, for a push delivery, the
 * `deliver_subject` of the consumer it creates. The scripted servers are {@see PrefixedJetStreamServer} (under
 * `$JS.API.`) and, for the ordered consumer's recreate, {@see OrderedConsumerResetServer}.
 */
final class JetStreamInboxPrefixTest extends TestCase
{
    use OwnsTestResources;

    private const CREATE_PREFIX = '$JS.API.CONSUMER.CREATE.';

    protected function setUp(): void
    {
        $this->resources();
    }

    protected function tearDown(): void
    {
        $this->releaseOwnedResourcesAndTheirWatchdogs();
    }

    /**
     * The prefix the connection is given (null: none, the default `_INBOX`).
     *
     * @return iterable<string, array{?string}>
     */
    public static function inboxPrefixes(): iterable
    {
        yield 'default' => [null];
        yield 'acc' => ['acc'];
    }

    /**
     * `fetchBatch()` (and `fetchNext()`, which fetches through it) pulls into `<prefix>.JS.FETCH.<id>`: the pull
     * request's reply subject, and the subscription that receives the message.
     */
    #[DataProvider('inboxPrefixes')]
    public function testFetchBatchPullsIntoAnInboxUnderThePrefix(?string $inboxPrefix): void
    {
        [$client, $server, $transport] = $this->connect($inboxPrefix);
        $js = $client->jetStream();
        $js->createStream('ORDERS', ['orders.>'])->await();
        $js->createConsumer('ORDERS', 'worker')->await();
        $js->publish('orders.created', '{"id":1}')->await();

        $messages = $js->fetchBatch('ORDERS', 'worker', 1, 1000)->await();

        self::assertCount(1, $messages);
        $reply = self::replyOf($server, '$JS.API.CONSUMER.MSG.NEXT.ORDERS.worker');
        self::assertMatchesRegularExpression(self::inboxPattern($inboxPrefix, 'JS\.FETCH'), $reply);
        self::assertContains($reply, self::subscribedSubjects($transport));
    }

    /**
     * `pullConsumer()->handle()` subscribes one wildcard inbox, `<prefix>.JS.PULL.<id>.*`, and each pull asks for its
     * replies on a token under it.
     */
    #[DataProvider('inboxPrefixes')]
    public function testPullConsumerSubscribesItsInboxUnderThePrefix(?string $inboxPrefix): void
    {
        [$client, $server, $transport] = $this->connect($inboxPrefix);
        $js = $client->jetStream();
        $js->createStream('ORDERS', ['orders.>'])->await();
        $js->createConsumer('ORDERS', 'worker')->await();
        $js->publish('orders.created', '{"id":1}')->await();

        $consumed = $js->pullConsumer('ORDERS', 'worker')
            ->setBatching(1)->setDepth(1)->setExpiresMs(1000)->setIterations(1)
            ->handle(static function (): void {})->await();

        self::assertSame(1, $consumed);
        $inboxes = array_values(preg_grep(self::inboxPattern($inboxPrefix, 'JS\.PULL', '\.\*'), self::subscribedSubjects($transport)) ?: []);
        self::assertCount(1, $inboxes, 'one pull inbox, under the prefix');
        $reply = self::replyOf($server, '$JS.API.CONSUMER.MSG.NEXT.ORDERS.worker');
        $base = substr($inboxes[0], 0, -1);
        self::assertSame($base, substr($reply, 0, strlen($base)), 'the pull asks for its replies under the pull inbox');
        self::assertMatchesRegularExpression(self::inboxPattern($inboxPrefix, 'JS\.PULL', '\.[^.*>]+'), $reply);
    }

    /**
     * `directGetBatch()` reads into `<prefix>.JS.DGET.<id>`. The scripted server answers with one message and no
     * end-of-batch marker, so the call ends with a stall: only the subjects matter here.
     */
    #[DataProvider('inboxPrefixes')]
    public function testDirectGetBatchReadsIntoAnInboxUnderThePrefix(?string $inboxPrefix): void
    {
        [$client, $server, $transport] = $this->connect($inboxPrefix);
        $js = $client->jetStream();
        $js->createStream('ORDERS', ['orders.>'], ['allow_direct' => true])->await();
        $js->publish('orders.created', '{"id":1}')->await();

        try {
            $js->directGetBatch('ORDERS', ['seq' => 1, 'batch' => 1], 200)->await();
        } catch (NatsException) {
        }

        $reply = self::replyOf($server, '$JS.API.DIRECT.GET.ORDERS');
        self::assertMatchesRegularExpression(self::inboxPattern($inboxPrefix, 'JS\.DGET'), $reply);
        self::assertContains($reply, self::subscribedSubjects($transport));
    }

    /**
     * `subscribePushConsumer()` without a `deliverSubject` creates its durable consumer with the delivery subject
     * `<prefix>.JS.PUSH.<id>` and subscribes it.
     */
    #[DataProvider('inboxPrefixes')]
    public function testDurablePushSubscriptionDeliversToAnInboxUnderThePrefix(?string $inboxPrefix): void
    {
        [$client, $server, $transport] = $this->connect($inboxPrefix);

        $client->jetStream()->subscribePushConsumer('ORDERS', 'pusher', static function (NatsMessage $message): void {})->await();

        self::assertDeliveryUnderThePrefix($server, $transport, $inboxPrefix, 'JS\.PUSH');
    }

    /**
     * `subscribeEphemeralPushConsumer()` without a `deliverSubject` does the same with an ephemeral consumer.
     */
    #[DataProvider('inboxPrefixes')]
    public function testEphemeralPushSubscriptionDeliversToAnInboxUnderThePrefix(?string $inboxPrefix): void
    {
        [$client, $server, $transport] = $this->connect($inboxPrefix);

        $client->jetStream()->subscribeEphemeralPushConsumer('ORDERS', static function (NatsMessage $message): void {})->await();

        self::assertDeliveryUnderThePrefix($server, $transport, $inboxPrefix, 'JS\.PUSH');
    }

    /**
     * `subscribeOrderedConsumer()` creates its first consumer with the delivery subject `<prefix>.JS.ORD.<id>` and
     * subscribes it.
     */
    #[DataProvider('inboxPrefixes')]
    public function testOrderedConsumerDeliversToAnInboxUnderThePrefix(?string $inboxPrefix): void
    {
        [$client, $server, $transport] = $this->connect($inboxPrefix);
        $client->jetStream()->createStream('ORDERS', ['orders.>'])->await();

        $client->jetStream()->subscribeOrderedConsumer('ORDERS', static function (NatsMessage $message): void {})->await();

        self::assertDeliveryUnderThePrefix($server, $transport, $inboxPrefix, 'JS\.ORD');
    }

    /**
     * The ordered consumer's recreate, after a reset made by another client (ADR-60) delivered a message it had
     * already, rotates to a new delivery subject, `<prefix>.JS.ORD.<id>` too: the second create names it, and the
     * client subscribes it.
     */
    #[DataProvider('inboxPrefixes')]
    public function testOrderedConsumerRecreateDeliversToANewInboxUnderThePrefix(?string $inboxPrefix): void
    {
        $server = new OrderedConsumerResetServer(
            [1 => 'm-1', 2 => 'm-2', 3 => 'm-3', 4 => 'm-4'],
            3,
            static fn(string $deliver, int $sid, string $name): array => [OrderedConsumerResetServer::delivery($deliver, $sid, 'EVENTS', $name, 2, 1, 'm-2')],
        );
        $client = $this->own(new NatsClient(self::options($inboxPrefix), $server->transport));
        $client->connect()->await();

        $handled = [];
        $client->jetStream()->subscribeOrderedConsumer('EVENTS', static function (NatsMessage $message) use (&$handled): void {
            $handled[] = $message->payload;
        })->await();
        for ($i = 0; $i < 20 && count($handled) < 4; $i++) {
            $client->processIncoming()->await();
        }

        self::assertSame(['m-1', 'm-2', 'm-3', 'm-4'], $handled);
        self::assertCount(2, $server->creates, 'the first consumer and one recreate');
        $recreated = $server->creates[1]['deliver_subject'] ?? null;
        self::assertIsString($recreated);
        self::assertMatchesRegularExpression(self::inboxPattern($inboxPrefix, 'JS\.ORD'), $recreated);
        self::assertNotSame($server->creates[0]['deliver_subject'] ?? null, $recreated, 'the recreate delivers to a new inbox');
        self::assertContains($recreated, self::subscribedSubjects($server->transport));
    }

    /**
     * A KV `watch()`, an ordered consumer on the bucket's stream, delivers to `<prefix>.JS.ORD.<id>`.
     */
    #[DataProvider('inboxPrefixes')]
    public function testKeyValueWatchDeliversToAnInboxUnderThePrefix(?string $inboxPrefix): void
    {
        [$client, $server, $transport] = $this->connect($inboxPrefix);
        $kv = $client->jetStream()->keyValue('cfg');
        $kv->create()->await();

        $kv->watch(static function (): void {})->await();

        self::assertDeliveryUnderThePrefix($server, $transport, $inboxPrefix, 'JS\.ORD');
    }

    /**
     * `keys()` delivers the bucket's latest records to `<prefix>.KV.KEYS.<id>`. It subscribes only when the bucket
     * holds a record, and the scripted server delivers nothing to a push consumer, so the call stalls after its
     * progress timeout: only the subjects matter here.
     */
    #[DataProvider('inboxPrefixes')]
    public function testKeysDeliversToAnInboxUnderThePrefix(?string $inboxPrefix): void
    {
        [$client, $server, $transport] = $this->connect($inboxPrefix);
        $kv = $client->jetStream()->keyValue('cfg');
        $kv->create()->await();
        $kv->put('color', 'blue')->await();

        try {
            $kv->keys(0.2)->await();
        } catch (NatsException) {
        }

        self::assertDeliveryUnderThePrefix($server, $transport, $inboxPrefix, 'KV\.KEYS');
    }

    /**
     * `history()` delivers a key's revisions to `<prefix>.KV.HIST.<id>`, with the same stall as `keys()`.
     */
    #[DataProvider('inboxPrefixes')]
    public function testHistoryDeliversToAnInboxUnderThePrefix(?string $inboxPrefix): void
    {
        [$client, $server, $transport] = $this->connect($inboxPrefix);
        $kv = $client->jetStream()->keyValue('cfg');
        $kv->create()->await();
        $kv->put('color', 'blue')->await();

        try {
            $kv->history('color', 0.2)->await();
        } catch (NatsException) {
        }

        self::assertDeliveryUnderThePrefix($server, $transport, $inboxPrefix, 'KV\.HIST');
    }

    // ─── Helpers ──────────────────────────────────────────────────────────

    /**
     * The one consumer created over $server delivers to an inbox of $kind under the prefix, and the client
     * subscribed that inbox.
     */
    private static function assertDeliveryUnderThePrefix(PrefixedJetStreamServer $server, FakeTransport $transport, ?string $inboxPrefix, string $kind): void
    {
        $creates = self::consumerCreates($server);
        self::assertCount(1, $creates, 'one consumer created');
        $deliver = $creates[0]['deliver_subject'] ?? null;
        self::assertIsString($deliver);
        self::assertMatchesRegularExpression(self::inboxPattern($inboxPrefix, $kind), $deliver);
        self::assertContains($deliver, self::subscribedSubjects($transport));
    }

    /**
     * The pattern of a whole inbox subject: the prefix (`_INBOX` by default), a dot, $kind (a regex, e.g.
     * `JS\.FETCH`), a dot, 24 hex digits and $tail (a regex, e.g. `\.\*`).
     *
     * @return non-empty-string
     */
    private static function inboxPattern(?string $inboxPrefix, string $kind, string $tail = ''): string
    {
        return '/^' . preg_quote($inboxPrefix ?? '_INBOX', '/') . '\.' . $kind . '\.[0-9a-f]{24}' . $tail . '$/';
    }

    private static function options(?string $inboxPrefix): NatsOptions
    {
        return $inboxPrefix === null
            ? new NatsOptions(requestTimeoutMs: 1000)
            : new NatsOptions(inboxPrefix: $inboxPrefix, requestTimeoutMs: 1000);
    }

    /**
     * The subjects of every SUB the client wrote, in order.
     *
     * @return list<string>
     */
    private static function subscribedSubjects(FakeTransport $transport): array
    {
        $subjects = [];
        foreach ($transport->writes as $write) {
            foreach (explode("\r\n", $write) as $line) {
                if (str_starts_with($line, 'SUB ')) {
                    $subjects[] = explode(' ', $line)[1] ?? '';
                }
            }
        }

        return $subjects;
    }

    /** The reply subject of the one publish to $subject. */
    private static function replyOf(PrefixedJetStreamServer $server, string $subject): string
    {
        $replies = [];
        foreach ($server->published as $publish) {
            if ($publish['subject'] === $subject) {
                $replies[] = $publish['reply'];
            }
        }

        self::assertCount(1, $replies, 'one publish to ' . $subject);
        self::assertIsString($replies[0]);

        return $replies[0];
    }

    /**
     * The config of each CONSUMER.CREATE request written, in order.
     *
     * @return list<array<string, mixed>>
     */
    private static function consumerCreates(PrefixedJetStreamServer $server): array
    {
        $creates = [];
        foreach ($server->published as $publish) {
            if (!str_starts_with($publish['subject'], self::CREATE_PREFIX)) {
                continue;
            }

            $request = json_decode($publish['payload'], true, 16, JSON_THROW_ON_ERROR);
            /** @var array<string, mixed> $config */
            $config = is_array($request) && is_array($request['config'] ?? null) ? $request['config'] : [];
            $creates[] = $config;
        }

        return $creates;
    }

    /**
     * A client with $inboxPrefix connected over a {@see FakeTransport} to a {@see PrefixedJetStreamServer} answering
     * under `$JS.API.`.
     *
     * @return array{NatsClient, PrefixedJetStreamServer, FakeTransport}
     */
    private function connect(?string $inboxPrefix): array
    {
        $server = new PrefixedJetStreamServer('$JS.API.');
        $transport = new FakeTransport([PrefixedJetStreamServer::info()]);
        $server->install($transport);
        $client = $this->own(new NatsClient(self::options($inboxPrefix), $transport));
        $client->connect()->await();

        return [$client, $server, $transport];
    }
}
