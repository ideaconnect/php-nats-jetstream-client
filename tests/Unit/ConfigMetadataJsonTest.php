<?php

declare(strict_types=1);

namespace IDCT\NATS\Tests\Unit;

use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;
use IDCT\NATS\JetStream\Configuration\ConsumerConfiguration;
use IDCT\NATS\JetStream\Configuration\StreamConfiguration;
use IDCT\NATS\JetStream\JetStreamContext;
use IDCT\NATS\Tests\Support\FakeTransport;
use IDCT\NATS\Tests\Support\OwnsTestResources;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * #299: `StreamConfiguration::metadata()` / `ConsumerConfiguration::metadata()` and every other way to set an
 * array `metadata` on a stream or consumer config (the array-based `createStream()`/`updateStream()`/
 * `createConsumer()`/`createEphemeralConsumer()`/`createPushConsumer()`, the typed builders' `set('metadata', ...)`
 * escape hatch, and the KeyValue/Object Store bucket `create()` calls that hand their config on to `createStream()`)
 * must serialize that array as a JSON object on the wire, never as a list: the server's `metadata` is a
 * `map[string]string`, and `json_encode()` of an array - even a non-empty one keyed 0, 1, 2, ... - always emits a
 * list, which nats-server (measured 2.10 through 2.15) refuses the whole create/update for.
 *
 * `json_decode(..., true)` is never used to inspect a write here: it turns `{}` and `[]` back into the same PHP
 * array, which would make a test pass on `main` too.
 */
final class ConfigMetadataJsonTest extends TestCase
{
    use OwnsTestResources;

    private const INFO_2_12 = 'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n";

    protected function tearDown(): void
    {
        $this->releaseOwnedResources();
    }

    /**
     * A JetStream context whose API answers every request with a minimal `{"config":{}}` - enough for
     * StreamInfo::fromArray()/ConsumerInfo::fromArray() to resolve without error. Each test inspects only what the
     * client WROTE, never the reply.
     *
     * @return array{JetStreamContext, FakeTransport}
     */
    private function jetStreamContext(): array
    {
        $transport = new FakeTransport([self::INFO_2_12, "PONG\r\n"]);
        $reply = '{"config":{}}';
        $this->muxReplies($transport, array_fill(
            0,
            4,
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($reply), $reply),
        ));

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        return [$client->jetStream(), $transport];
    }

    /**
     * Installs a dynamic mux responder (copy of {@see JetStreamContextTest::muxReplies()}): it learns the mux base
     * from the wildcard SUB, and for each request PUB/HPUB under that base pops the next reply frame and re-emits
     * it on the captured reply-to with the mux sid (1).
     *
     * @param list<string> $frames Pre-built MSG/HMSG reply frames; only their subject+sid are rewritten.
     */
    private function muxReplies(FakeTransport $transport, array $frames): void
    {
        $queue = $frames;
        $base = null;

        $transport->onWrite = static function (string $bytes) use (&$queue, &$base): array {
            $head = strtok($bytes, "\r\n");
            if ($head === false) {
                return [];
            }

            if (str_starts_with($head, 'SUB ')) {
                $subject = explode(' ', $head)[1] ?? '';
                if (str_starts_with($subject, '_INBOX.') && str_ends_with($subject, '.*')) {
                    $base = substr($subject, 0, -1);
                }

                return [];
            }

            if ($base === null || (!str_starts_with($head, 'PUB ') && !str_starts_with($head, 'HPUB '))) {
                return [];
            }

            $replyTo = explode(' ', $head)[2] ?? '';
            if (!str_starts_with($replyTo, $base) || $queue === []) {
                return [];
            }

            return [self::rewriteReplyFrame(array_shift($queue), $replyTo)];
        };
    }

    /**
     * Rewrites a pre-built MSG/HMSG reply frame's subject and sid to the request's captured mux reply-to and the
     * mux sid (1), preserving the payload/header bytes verbatim.
     */
    private static function rewriteReplyFrame(string $frame, string $replyTo): string
    {
        $pos = strpos($frame, "\r\n");
        self::assertNotFalse($pos, 'reply frame must have a head line');

        $tokens = explode(' ', substr($frame, 0, $pos));
        $tokens[1] = $replyTo;
        $tokens[2] = '1';

        return implode(' ', $tokens) . substr($frame, $pos);
    }

    /**
     * The eleven public paths that build a stream or consumer config and send it, each as a closure taking the
     * JetStream context and the `metadata` value to apply.
     *
     * @return iterable<string,array{\Closure(JetStreamContext,mixed):\Amp\Future<mixed>}>
     */
    public static function metadataPaths(): iterable
    {
        yield 'addStream metadata()' => [
            static fn(JetStreamContext $js, array $metadata) => $js->addStream(
                StreamConfiguration::create('ORDERS')->subjects('orders.>')->metadata($metadata),
            ),
        ];
        yield 'addStream set(metadata)' => [
            static fn(JetStreamContext $js, mixed $metadata) => $js->addStream(
                StreamConfiguration::create('ORDERS')->subjects('orders.>')->set('metadata', $metadata),
            ),
        ];
        yield 'createStream' => [
            static fn(JetStreamContext $js, mixed $metadata) => $js->createStream('ORDERS', ['orders.>'], ['metadata' => $metadata]),
        ];
        yield 'updateStream' => [
            static fn(JetStreamContext $js, mixed $metadata) => $js->updateStream('ORDERS', ['subjects' => ['orders.>'], 'metadata' => $metadata]),
        ];
        yield 'KeyValueBucket::create' => [
            static fn(JetStreamContext $js, mixed $metadata) => $js->keyValue('kv1')->create(['metadata' => $metadata]),
        ];
        yield 'ObjectStoreBucket::create' => [
            static fn(JetStreamContext $js, mixed $metadata) => $js->objectStore('os1')->create(['metadata' => $metadata]),
        ];
        yield 'addConsumer metadata()' => [
            static fn(JetStreamContext $js, array $metadata) => $js->addConsumer(
                'ORDERS',
                ConsumerConfiguration::create()->durable('WORKER')->metadata($metadata),
            ),
        ];
        yield 'addConsumer set(metadata)' => [
            static fn(JetStreamContext $js, mixed $metadata) => $js->addConsumer(
                'ORDERS',
                ConsumerConfiguration::create()->durable('WORKER')->set('metadata', $metadata),
            ),
        ];
        yield 'createConsumer' => [
            static fn(JetStreamContext $js, mixed $metadata) => $js->createConsumer('ORDERS', 'WORKER', null, ['metadata' => $metadata]),
        ];
        yield 'createEphemeralConsumer' => [
            static fn(JetStreamContext $js, mixed $metadata) => $js->createEphemeralConsumer('ORDERS', null, ['metadata' => $metadata]),
        ];
        yield 'createPushConsumer' => [
            static fn(JetStreamContext $js, mixed $metadata) => $js->createPushConsumer('ORDERS', 'WORKER', '_INBOX.deliver', null, ['metadata' => $metadata]),
        ];
    }

    /**
     * The metadata shapes measured against nats-server 2.10 through 2.15 (#299): the first three were refused on
     * `main`, the rest were already accepted and must serialize unchanged. A name starting with a NUL byte is
     * never a list key (review on #301, finding 1): `json_encode()` already writes it as part of a JSON object,
     * escaping the NUL byte as `\u0000`; only the fix's own cast to a `stdClass` would drop it, because
     * `json_encode()` skips a NUL-leading object property as private or protected.
     *
     * @return iterable<string,array{array<int|string,string>,string}>
     */
    public static function metadataShapes(): iterable
    {
        yield 'empty' => [[], '{}'];
        yield 'one key, 0' => [['0' => 'x'], '{"0":"x"}'];
        yield 'two keys, 0 and 1' => [['0' => 'x', '1' => 'y'], '{"0":"x","1":"y"}'];
        yield 'one key, 1' => [['1' => 'x'], '{"1":"x"}'];
        yield 'one string key' => [['k' => 'v'], '{"k":"v"}'];
        yield 'a key starting with a NUL byte' => [['a' => 'b', "\0k" => 'v'], '{"a":"b","\u0000k":"v"}'];
    }

    /**
     * @return iterable<string,array{\Closure(JetStreamContext,mixed):\Amp\Future<mixed>,array<int|string,string>,string}>
     */
    public static function pathsTimesShapes(): iterable
    {
        foreach (self::metadataPaths() as $pathLabel => [$call]) {
            foreach (self::metadataShapes() as $shapeLabel => [$metadata, $expectedJson]) {
                yield $pathLabel . ' / ' . $shapeLabel => [$call, $metadata, $expectedJson];
            }
        }
    }

    /**
     * @param \Closure(JetStreamContext,mixed):\Amp\Future<mixed> $call
     * @param array<int|string,string> $metadata
     */
    #[DataProvider('pathsTimesShapes')]
    public function testArrayMetadataSerializesAsJsonObject(\Closure $call, array $metadata, string $expectedJson): void
    {
        [$js, $transport] = $this->jetStreamContext();

        $call($js, $metadata)->await();

        $writes = implode('', $transport->writes);
        self::assertStringContainsString('"metadata":' . $expectedJson, $writes);
    }

    /**
     * `StreamConfiguration`'s `set('metadata', ...)` escape hatch (used by callers such as
     * symfony-nats-messenger's own `array_is_list() ? (object) ... : ...` workaround) must leave a `stdClass`
     * metadata value unchanged: the fix only casts an array, never an object that is already one.
     */
    public function testStreamConfigurationSetWithStdClassMetadataIsSentUnchanged(): void
    {
        [$js, $transport] = $this->jetStreamContext();

        $js->addStream(
            StreamConfiguration::create('ORDERS')->subjects('orders.>')->set('metadata', (object) ['team' => 'core']),
        )->await();

        $writes = implode('', $transport->writes);
        self::assertStringContainsString('"metadata":{"team":"core"}', $writes);
    }

    /**
     * Same as above for `ConsumerConfiguration`'s `set('metadata', ...)`.
     */
    public function testConsumerConfigurationSetWithStdClassMetadataIsSentUnchanged(): void
    {
        [$js, $transport] = $this->jetStreamContext();

        $js->addConsumer(
            'ORDERS',
            ConsumerConfiguration::create()->durable('WORKER')->set('metadata', (object) ['team' => 'core']),
        )->await();

        $writes = implode('', $transport->writes);
        self::assertStringContainsString('"metadata":{"team":"core"}', $writes);
    }

    /**
     * `StreamConfiguration::toArray()` keeps returning the plain PHP array `metadata([])` stored - the cast to a
     * JSON object happens only on the way to `requestJson()`, never on the builder's own `toArray()` (pinned
     * already for a non-empty map by `ConfigurationBuildersTest::testStreamConfigurationMapsEverySetter`).
     */
    public function testStreamConfigurationToArrayKeepsEmptyMetadataAsPhpArray(): void
    {
        $array = StreamConfiguration::create('ORDERS')->subjects('orders.>')->metadata([])->toArray();

        self::assertSame([], $array['metadata']);
    }

    /**
     * Same as above for `ConsumerConfiguration::toArray()`.
     */
    public function testConsumerConfigurationToArrayKeepsEmptyMetadataAsPhpArray(): void
    {
        $array = ConsumerConfiguration::create()->durable('WORKER')->metadata([])->toArray();

        self::assertSame([], $array['metadata']);
    }
}
