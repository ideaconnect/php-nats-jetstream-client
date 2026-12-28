<?php

declare(strict_types=1);

namespace IDCT\NATS\Tests\Unit;

use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;
use IDCT\NATS\Exception\ConnectionException;
use IDCT\NATS\Exception\FastBatchException;
use IDCT\NATS\Exception\JetStreamException;
use IDCT\NATS\Exception\PermissionViolationException;
use IDCT\NATS\Exception\TimeoutException;
use IDCT\NATS\Exception\UnsupportedFeatureException;
use IDCT\NATS\JetStream\ObjectStore\DownloadBatchSize;
use IDCT\NATS\JetStream\ObjectStore\ObjectData;
use IDCT\NATS\JetStream\ObjectStore\ObjectInfo;
use IDCT\NATS\JetStream\ObjectStore\ObjectStoreBucket;
use IDCT\NATS\JetStream\ObjectStore\ObjectStoreConfig;
use IDCT\NATS\JetStream\ObjectStore\ObjectStoreWatchOptions;
use IDCT\NATS\Tests\Support\FakeTransport;
use IDCT\NATS\Tests\Support\OwnsTestResources;
use IDCT\NATS\Tests\Support\ScriptedFastIngestServer;
use IDCT\NATS\Tests\Support\ServerWithoutBatchedDirectGet;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Revolt\EventLoop;

use function Amp\delay;

final class ObjectStoreBucketTest extends TestCase
{
    use OwnsTestResources;

    protected function tearDown(): void
    {
        // Every client and connection a test makes is registered as it is constructed (#183), weakly: the shutdown
        // closes what is left and checks that nothing goes on running into the next test.
        // The heartbeat watchdogs (#113) the test armed are cancelled by the ids recorded since setUp().
        $this->releaseOwnedResourcesAndTheirWatchdogs();
    }

    /** The scope is made first, so that it knows the loop callbacks registered before the test (#183). */
    protected function setUp(): void
    {
        $this->resources();
    }

    /** URL-safe base64 (with padding), matching the official Object Store meta-subject encoding. */
    private function encodeName(string $name): string
    {
        return strtr(base64_encode($name), '+/', '-_');
    }

    private function digestOf(string $data): string
    {
        return 'SHA-256=' . strtr(base64_encode(hash('sha256', $data, true)), '+/', '-_');
    }

    /**
     * @param array<string,mixed> $extra
     * @param array<string,mixed> $messageFields further fields of the reply's `message`, such as `time`
     */
    private function metaGetResponse(string $name, array $extra, array $messageFields = []): string
    {
        $meta = array_merge([
            'name' => $name,
            'bucket' => 'assets',
            'mtime' => '2030-01-01T00:00:00Z',
            'deleted' => false,
        ], $extra);

        return (string) json_encode([
            'message' => [
                'subject' => '$O.assets.M.' . $this->encodeName($name),
                'seq' => 2,
                'data' => base64_encode((string) json_encode($meta, JSON_THROW_ON_ERROR)),
            ] + $messageFields,
        ], JSON_THROW_ON_ERROR);
    }

    private function notFound(): string
    {
        return '{"error":{"code":404,"description":"message not found"}}';
    }

    /**
     * Builds a Direct Get reply (HMSG) whose body is the raw meta JSON, as list() now reads it.
     *
     * @param array<string,mixed> $extra
     * @param string $moreHeaders further header lines, each with its CRLF
     */
    private function directMetaReply(string $name, array $extra, int $sid, string $moreHeaders = ''): string
    {
        $meta = array_merge([
            'name' => $name,
            'bucket' => 'assets',
            'mtime' => '2030-01-01T00:00:00Z',
            'deleted' => false,
        ], $extra);
        $body = (string) json_encode($meta, JSON_THROW_ON_ERROR);
        $hdrs = "NATS/1.0\r\nNats-Stream: OBJ_assets\r\nNats-Subject: \$O.assets.M." . $this->encodeName($name) . "\r\nNats-Sequence: 2\r\n{$moreHeaders}\r\n";
        $h = strlen($hdrs);

        return sprintf("HMSG _INBOX.x %d %d %d\r\n%s%s\r\n", $sid, $h, $h + strlen($body), $hdrs, $body);
    }

    /** Builds a Direct Get reply (HMSG) for a single object chunk (raw bytes body on the NUID subject). */
    private function directChunkReply(string $nuid, string $payload, int $sid): string
    {
        $hdrs = "NATS/1.0\r\nNats-Stream: OBJ_assets\r\nNats-Subject: \$O.assets.C.{$nuid}\r\nNats-Sequence: 3\r\n\r\n";
        $h = strlen($hdrs);

        return sprintf("HMSG _INBOX.x %d %d %d\r\n%s%s\r\n", $sid, $h, $h + strlen($payload), $hdrs, $payload);
    }

    /**
     * Converts a metaGetResponse() STREAM.MSG.GET envelope into the equivalent Direct Get reply
     * (HMSG with the raw meta JSON as the body), as info()/get()/getToCallback() now read it.
     */
    private function directReplyFromEnvelope(string $envelope, int $sid): string
    {
        /** @var array{message: array{seq?: int, data?: string}} $decoded */
        $decoded = json_decode($envelope, true, 512, JSON_THROW_ON_ERROR);
        $metaJson = (string) base64_decode((string) ($decoded['message']['data'] ?? ''), true);
        $seq = (int) ($decoded['message']['seq'] ?? 1);
        $hdrs = "NATS/1.0\r\nNats-Stream: OBJ_assets\r\nNats-Sequence: {$seq}\r\n\r\n";
        $h = strlen($hdrs);

        return sprintf("HMSG _INBOX.x %d %d %d\r\n%s%s\r\n", $sid, $h, $h + strlen($metaJson), $hdrs, $metaJson);
    }

    /** Builds a Direct Get status-only reply (HMSG) such as a 404 miss or a non-404 error. */
    private function directStatusReply(int $sid, int $code, string $description): string
    {
        $hdrs = "NATS/1.0 {$code} {$description}\r\nStatus: {$code}\r\nDescription: {$description}\r\n\r\n";
        $h = strlen($hdrs);

        return sprintf("HMSG _INBOX.x %d %d %d\r\n%s\r\n", $sid, $h, $h, $hdrs);
    }

    private function pubAck(int $seq): string
    {
        return sprintf('{"stream":"OBJ_assets","seq":%d,"duplicate":false}', $seq);
    }

    /**
     * Post-#118 the request inbox is MUXED: request()/requestWithHeaders() no longer subscribe a fresh
     * inbox per call; instead ONE long-lived wildcard "<base>.*" (sid 1) serves every reply, and each
     * request publishes reply-to "<base>.<token>" and routes by that token. A pre-seeded fixed-subject
     * "MSG/HMSG _INBOX.x <sid>" therefore no longer reaches the waiting request and it times out.
     *
     * Every Object Store operation that awaits a reply - JS publish acks (put/putStream chunk+meta),
     * Direct Get (info/get/list per-subject), STREAM.INFO/PURGE/CREATE/DELETE, CONSUMER.CREATE/DELETE -
     * funnels through request(), so their replies are mux replies. This installs a dynamic responder
     * that learns the mux base from the wildcard SUB and, for each request PUB/HPUB (a publish whose
     * reply-to lives under that base), pops the next reply frame FIFO and re-emits it on the CAPTURED
     * reply-to with the mux sid (1). Frames are delivered in the order requests are written, matching
     * the request/SID order the tests already encoded.
     *
     * Only request replies belong here; subscription deliveries (a pull fetch inbox, a batched Direct
     * Get inbox, a watch push-consumer deliver subject) are NOT mux replies - enqueue those on their SUB
     * via FakeTransport::$enqueueOnWriteContaining so they arrive with the sid the server assigned.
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
                // Learn the mux base from the wildcard registration "SUB <base>.* <sid>".
                $subject = explode(' ', $head)[1] ?? '';
                if (str_starts_with($subject, '_INBOX.') && str_ends_with($subject, '.*')) {
                    $base = substr($subject, 0, -1); // strip the trailing "*" -> "_INBOX.<hex>."
                }

                return [];
            }

            if ($base === null || (!str_starts_with($head, 'PUB ') && !str_starts_with($head, 'HPUB '))) {
                return [];
            }

            // PUB <subject> <replyTo> <len>  |  HPUB <subject> <replyTo> <hdrLen> <totLen>
            $replyTo = explode(' ', $head)[2] ?? '';
            if (!str_starts_with($replyTo, $base) || $queue === []) {
                // A plain publish, or a subscription's own inbox (fetch/direct-get) - not a mux request.
                return [];
            }

            return [self::rewriteReplyFrame(array_shift($queue), $replyTo)];
        };
    }

    /**
     * Rewrites a pre-built MSG/HMSG reply frame's subject and sid to the request's captured mux reply-to
     * and the mux sid (1), preserving the payload/header bytes and declared lengths verbatim so the
     * reply's content is delivered unchanged - only its addressing is corrected for the mux inbox.
     */
    private static function rewriteReplyFrame(string $frame, string $replyTo): string
    {
        $pos = strpos($frame, "\r\n");
        self::assertNotFalse($pos, 'reply frame must have a head line');

        $tokens = explode(' ', substr($frame, 0, $pos));
        $tokens[1] = $replyTo; // subject
        $tokens[2] = '1';      // mux sid

        return implode(' ', $tokens) . substr($frame, $pos);
    }

    /**
     * Verifies Object Store bucket create maps to a stream with chunk+meta subjects and rollup.
     */
    public function testBucketCreateAndDelete(): void
    {
        $createPayload = '{"config":{"name":"OBJ_assets","subjects":["$O.assets.C.>","$O.assets.M.>"]}}';
        $deletePayload = '{"success":true}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createPayload), $createPayload),
            sprintf("MSG _INBOX.b 2 %d\r\n%s\r\n", strlen($deletePayload), $deletePayload),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $bucket = $client->jetStream()->objectStore('assets');
        $created = $bucket->create()->await();
        $deleted = $bucket->deleteBucket()->await();

        self::assertSame('OBJ_assets', $created->name);
        self::assertTrue($deleted);
        self::assertStringContainsString('$JS.API.STREAM.CREATE.OBJ_assets', $transport->writes[3]);
        self::assertStringContainsString('"allow_rollup_hdrs":true', $transport->writes[3]);
        // Post-#118 the mux inbox has one shared "SUB <base>.* 1" and NO per-request UNSUB, so the
        // second request's PUB is writes[4] (was writes[6] under the per-request SUB+UNSUB scheme).
        self::assertStringContainsString('$JS.API.STREAM.DELETE.OBJ_assets', $transport->writes[4]);
    }

    /**
     * Verifies put writes chunks under a NUID subject and rollup meta under the encoded name subject.
     */
    public function testPutUsesEncodedMetaSubjectAndNuidChunks(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            // 1) existing-object lookup -> not found
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($this->notFound()), $this->notFound()),
            // 2) chunk publish ack
            sprintf("MSG _INBOX.b 2 %d\r\n%s\r\n", strlen($this->pubAck(1)), $this->pubAck(1)),
            // 3) meta publish ack
            sprintf("MSG _INBOX.c 3 %d\r\n%s\r\n", strlen($this->pubAck(2)), $this->pubAck(2)),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $stored = $client->jetStream()->objectStore('assets')
            ->put('logo.txt', 'hello', ['content-type' => 'text/plain'])->await();

        self::assertInstanceOf(ObjectInfo::class, $stored);
        self::assertSame('logo.txt', $stored->name);
        self::assertSame(5, $stored->size);
        self::assertSame(1, $stored->chunks);
        self::assertNotSame('', $stored->nuid);
        self::assertSame($this->digestOf('hello'), $stored->digest);

        $writes = implode('||', $transport->writes);
        self::assertStringContainsString('PUB $O.assets.C.' . $stored->nuid . ' ', $writes);
        self::assertStringContainsString('HPUB $O.assets.M.' . $this->encodeName('logo.txt') . ' ', $writes);
        self::assertStringContainsString('Nats-Rollup:sub', $writes);
    }

    public function testPutOmitsEmptyMetadataSoOfficialClientsCanRead(): void
    {
        // #109: empty metadata must NOT serialize as a JSON array ("metadata":[]). The official Go client
        // unmarshals metadata into map[string]string and rejects an array with
        // "object-store meta information invalid"; it omits the field when empty. Match that so an object
        // stored with default metadata stays readable by the nats CLI / nats.go.
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($this->notFound()), $this->notFound()),
            sprintf("MSG _INBOX.b 2 %d\r\n%s\r\n", strlen($this->pubAck(1)), $this->pubAck(1)),
            sprintf("MSG _INBOX.c 3 %d\r\n%s\r\n", strlen($this->pubAck(2)), $this->pubAck(2)),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $client->jetStream()->objectStore('assets')->put('logo.txt', 'hello')->await();

        $writes = implode('||', $transport->writes);
        self::assertStringContainsString('HPUB $O.assets.M.' . $this->encodeName('logo.txt') . ' ', $writes);
        self::assertStringNotContainsString('"metadata":[]', $writes);
        // Omitted entirely when empty, exactly like the official client.
        self::assertStringNotContainsString('"metadata":', $writes);
    }

    public function testPutSerializesNonEmptyMetadataAsJsonObject(): void
    {
        // #109: a populated metadata map must serialize as a JSON object so other clients can read it.
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($this->notFound()), $this->notFound()),
            sprintf("MSG _INBOX.b 2 %d\r\n%s\r\n", strlen($this->pubAck(1)), $this->pubAck(1)),
            sprintf("MSG _INBOX.c 3 %d\r\n%s\r\n", strlen($this->pubAck(2)), $this->pubAck(2)),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $client->jetStream()->objectStore('assets')->put('logo.txt', 'hello', ['team' => 'brand'])->await();

        $writes = implode('||', $transport->writes);
        self::assertStringContainsString('"metadata":{"team":"brand"}', $writes);
    }

    public function testPutSerializesMetadataKeyedZeroOneAsJsonObject(): void
    {
        // #299: a metadata map keyed 0, 1, ... must serialize as a JSON object too, not just a non-empty one keyed
        // by strings: json_encode() of ['0' => 'x'] emits a JSON list ("metadata":["x"]) the same way [] does.
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($this->notFound()), $this->notFound()),
            sprintf("MSG _INBOX.b 2 %d\r\n%s\r\n", strlen($this->pubAck(1)), $this->pubAck(1)),
            sprintf("MSG _INBOX.c 3 %d\r\n%s\r\n", strlen($this->pubAck(2)), $this->pubAck(2)),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->putWithMetadata($client->jetStream()->objectStore('assets'), 'logo.txt', 'hello', ['0' => 'x']);

        $writes = implode('||', $transport->writes);
        self::assertStringContainsString('"metadata":{"0":"x"}', $writes);
    }

    /**
     * #299 (review on #301, finding 1): a metadata name starting with a NUL byte is never a list key, so it must
     * reach the wire as `json_encode()` already writes it, with the NUL byte escaped as `\u0000`. Casting the
     * array to a `stdClass` instead would silently drop that name, because `json_encode()` skips a NUL-leading
     * object property as private or protected.
     */
    public function testPutSerializesMetadataWithNulLeadingKeyAsJsonObject(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($this->notFound()), $this->notFound()),
            sprintf("MSG _INBOX.b 2 %d\r\n%s\r\n", strlen($this->pubAck(1)), $this->pubAck(1)),
            sprintf("MSG _INBOX.c 3 %d\r\n%s\r\n", strlen($this->pubAck(2)), $this->pubAck(2)),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->putWithMetadata($client->jetStream()->objectStore('assets'), 'logo.txt', 'hello', ['a' => 'b', "\0k" => 'v']);

        $writes = implode('||', $transport->writes);
        self::assertStringContainsString('"metadata":{"a":"b","\u0000k":"v"}', $writes);
        self::assertStringNotContainsString('"metadata":{"a":"b"}', $writes, 'the NUL-leading name must not be dropped');
    }

    /**
     * Calls put() with a metadata value typed `mixed`: the literal `['0' => 'x']` is `array<int,string>` to
     * PHPStan (PHP stores the key '0' as int 0, `#299`'s whole point), while put()'s own docblock says
     * `array<string,string>` - exactly the caller-side mismatch the bug describes. Routing it through a `mixed`
     * parameter keeps that mismatch out of the assertion below, without touching put()'s own type.
     */
    private function putWithMetadata(ObjectStoreBucket $bucket, string $name, string $data, mixed $metadata): void
    {
        $bucket->put($name, $data, $metadata)->await();
    }

    public function testPutStreamReChunksAndComputesDigestIncrementally(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        // lookup (concurrent), two chunk acks, meta ack - all mux request replies, FIFO by write order.
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($this->notFound()), $this->notFound()),
            sprintf("MSG _INBOX.b 2 %d\r\n%s\r\n", strlen($this->pubAck(1)), $this->pubAck(1)),
            sprintf("MSG _INBOX.c 3 %d\r\n%s\r\n", strlen($this->pubAck(2)), $this->pubAck(2)),
            sprintf("MSG _INBOX.d 4 %d\r\n%s\r\n", strlen($this->pubAck(3)), $this->pubAck(3)),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        // 3-byte chunks: a single 'hello' block re-chunks to 'hel' + 'lo' (2 chunks).
        $store = new ObjectStoreBucket($client, $client->jetStream(), 'assets', 3);
        $blocks = ['hello'];
        $index = 0;
        $stored = $store->putStream('big.txt', static function () use (&$index, $blocks): ?string {
            return $blocks[$index++] ?? null;
        })->await();

        self::assertSame(5, $stored->size);
        self::assertSame(2, $stored->chunks);
        self::assertSame($this->digestOf('hello'), $stored->digest);

        $writes = implode('||', $transport->writes);
        self::assertSame(2, substr_count($writes, 'PUB $O.assets.C.' . $stored->nuid . ' '));
        self::assertStringContainsString('HPUB $O.assets.M.' . $this->encodeName('big.txt'), $writes);
    }

    public function testPutStreamReChunksLargeBlockAcrossManyChunks(): void
    {
        // A single producer block larger than chunkSize must split into multiple chunks via the
        // offset loop (no O(n^2) tail recopy), preserving order and digest.
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($this->notFound()), $this->notFound()),  // lookup
            sprintf("MSG _INBOX.b 2 %d\r\n%s\r\n", strlen($this->pubAck(1)), $this->pubAck(1)),       // chunk1
            sprintf("MSG _INBOX.c 3 %d\r\n%s\r\n", strlen($this->pubAck(2)), $this->pubAck(2)),       // chunk2
            sprintf("MSG _INBOX.d 4 %d\r\n%s\r\n", strlen($this->pubAck(3)), $this->pubAck(3)),       // chunk3
            sprintf("MSG _INBOX.e 5 %d\r\n%s\r\n", strlen($this->pubAck(4)), $this->pubAck(4)),       // meta
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        // 2-byte chunks: one 'abcdef' block re-chunks to 'ab' + 'cd' + 'ef' (3 chunks).
        $store = new ObjectStoreBucket($client, $client->jetStream(), 'assets', 2);
        $blocks = ['abcdef'];
        $index = 0;
        $stored = $store->putStream('big.bin', static function () use (&$index, $blocks): ?string {
            return $blocks[$index++] ?? null;
        })->await();

        self::assertSame(6, $stored->size);
        self::assertSame(3, $stored->chunks);
        self::assertSame($this->digestOf('abcdef'), $stored->digest);
        self::assertSame(3, substr_count(implode('||', $transport->writes), 'PUB $O.assets.C.' . $stored->nuid . ' '));
    }

    public function testConstructorRejectsNonPositiveChunkSize(): void
    {
        $client = $this->own(new NatsClient(new NatsOptions(), new FakeTransport()));

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('chunk size');

        new ObjectStoreBucket($client, $client->jetStream(), 'assets', 0);
    }

    /**
     * Verifies an empty object stores zero chunks and publishes no chunk message (only meta).
     */
    public function testPutStoresEmptyObjectWithZeroChunks(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        // The lookup is awaited before the meta is written (#325), so the mux replies arrive the
        // not-found lookup first, then the meta ack (FIFO by write order).
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($this->notFound()), $this->notFound()),
            sprintf("MSG _INBOX.b 2 %d\r\n%s\r\n", strlen($this->pubAck(1)), $this->pubAck(1)),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $stored = $client->jetStream()->objectStore('assets')->put('empty.txt', '')->await();

        self::assertSame(0, $stored->size);
        self::assertSame(0, $stored->chunks);

        $writes = implode('||', $transport->writes);
        // No chunk was published for the empty object; only the meta record.
        self::assertStringNotContainsString('PUB $O.assets.C.', $writes);
        self::assertStringContainsString('HPUB $O.assets.M.' . $this->encodeName('empty.txt') . ' ', $writes);
    }

    /**
     * Verifies an overwrite purges the previous revision's chunk subject.
     */
    public function testPutOverwritePurgesPreviousChunks(): void
    {
        $oldNuid = 'oldnuid0001';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            // 1) existing-object lookup -> returns previous meta with old nuid
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($this->metaGetResponse('logo.txt', ['nuid' => $oldNuid, 'size' => 3, 'chunks' => 1, 'digest' => $this->digestOf('old')])), $this->metaGetResponse('logo.txt', ['nuid' => $oldNuid, 'size' => 3, 'chunks' => 1, 'digest' => $this->digestOf('old')])),
            // 2) chunk publish ack
            sprintf("MSG _INBOX.b 2 %d\r\n%s\r\n", strlen($this->pubAck(3)), $this->pubAck(3)),
            // 3) meta publish ack
            sprintf("MSG _INBOX.c 3 %d\r\n%s\r\n", strlen($this->pubAck(4)), $this->pubAck(4)),
            // 4) purge old chunks ack
            sprintf("MSG _INBOX.d 4 %d\r\n%s\r\n", strlen('{"success":true,"purged":1}'), '{"success":true,"purged":1}'),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $client->jetStream()->objectStore('assets')->put('logo.txt', 'world')->await();

        $writes = implode('||', $transport->writes);
        self::assertStringContainsString('$JS.API.STREAM.PURGE.OBJ_assets', $writes);
        self::assertStringContainsString('$O.assets.C.' . $oldNuid, $writes);
    }

    /**
     * Verifies get downloads chunks via NUID subject and verifies the content digest.
     */
    public function testGetReturnsPayloadAndVerifiesDigest(): void
    {
        $nuid = 'nuidget0001';
        $meta = $this->metaGetResponse('doc.txt', [
            'nuid' => $nuid,
            'size' => 5,
            'chunks' => 1,
            'digest' => $this->digestOf('hello'),
        ]);
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            $this->directReplyFromEnvelope($meta, 1),     // info() (Direct Get)
            $this->directChunkReply($nuid, 'hello', 2),   // single-chunk fast path (Direct Get on the NUID subject)
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $fetched = $client->jetStream()->objectStore('assets')->get('doc.txt')->await();

        self::assertInstanceOf(ObjectData::class, $fetched);
        self::assertSame('hello', $fetched->data);
        self::assertSame('doc.txt', $fetched->info->name);
        self::assertSame($nuid, $fetched->info->nuid);

        // The single chunk is fetched via Direct Get on its NUID subject (no ephemeral consumer).
        $writes = implode('||', $transport->writes);
        self::assertStringContainsString('"last_by_subj":"$O.assets.C.' . $nuid . '"', $writes);
        self::assertStringNotContainsString('CONSUMER.CREATE', $writes);
    }

    public function testGetVerifiesUnpaddedBase64UrlDigest(): void
    {
        $nuid = 'nuidunpad01';
        // A non-Go client may store the digest as UNPADDED base64url; byte comparison must still
        // verify it against our padded computation instead of throwing a spurious mismatch.
        $unpadded = rtrim($this->digestOf('hello'), '=');
        self::assertNotSame($unpadded, $this->digestOf('hello')); // guard: the fixture is actually unpadded

        $meta = $this->metaGetResponse('doc.txt', ['nuid' => $nuid, 'size' => 5, 'chunks' => 1, 'digest' => $unpadded]);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            $this->directReplyFromEnvelope($meta, 1),
            $this->directChunkReply($nuid, 'hello', 2),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $fetched = $client->jetStream()->objectStore('assets')->get('doc.txt')->await();

        self::assertInstanceOf(ObjectData::class, $fetched);
        self::assertSame('hello', $fetched->data);
    }

    /**
     * Verifies get throws on a content digest mismatch.
     */
    public function testGetThrowsOnDigestMismatch(): void
    {
        $nuid = 'nuidbad0001';
        $meta = $this->metaGetResponse('doc.txt', [
            'nuid' => $nuid,
            'size' => 11,
            'chunks' => 1,
            'digest' => $this->digestOf('hello world'),
        ]);
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            $this->directReplyFromEnvelope($meta, 1),
            $this->directChunkReply($nuid, 'CORRUPTED!!', 2), // body does not match the metadata digest
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Object digest mismatch');
        $client->jetStream()->objectStore('assets')->get('doc.txt')->await();
    }

    /**
     * Verifies getToCallback invokes the callback exactly once for a single-chunk object and
     * streams that chunk's payload to the handler. (Multi-chunk per-chunk streaming is proven by
     * testGetToCallbackInvokesCallbackOncePerChunk.)
     */
    public function testGetToCallbackInvokesCallbackOnceForSingleChunkObject(): void
    {
        $nuid = 'nuidcb00001';
        $meta = $this->metaGetResponse('report.txt', [
            'nuid' => $nuid,
            'size' => 5,
            'chunks' => 1,
            'digest' => $this->digestOf('hello'),
        ]);
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            $this->directReplyFromEnvelope($meta, 1),
            $this->directChunkReply($nuid, 'hello', 2),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $captured = '';
        $calls = 0;
        $info = $client->jetStream()->objectStore('assets')->getToCallback(
            'report.txt',
            static function (string $chunk) use (&$captured, &$calls): void {
                $captured .= $chunk;
                $calls++;
            },
        )->await();

        self::assertSame('hello', $captured);
        self::assertSame(1, $calls);
        self::assertNotNull($info);
        self::assertSame('report.txt', $info->name);
    }

    /**
     * Verifies getToCallback invokes the callback once per stored chunk (in order) for a multi-chunk
     * object, rather than buffering the whole object and calling back once.
     */
    public function testGetToCallbackInvokesCallbackOncePerChunk(): void
    {
        $nuid = 'nuidcbmulti';
        $chunks = ['abc', 'def', 'ghi'];
        $assembled = implode('', $chunks);
        $meta = $this->metaGetResponse('multi.txt', [
            'nuid' => $nuid,
            'size' => strlen($assembled),
            'chunks' => count($chunks),
            'digest' => $this->digestOf($assembled),
        ]);
        $consumer = '{"stream_name":"OBJ_assets","name":"EPHCBM","config":{"ack_policy":"explicit"}}';
        $deleteConsumer = '{"success":true}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        // The three chunks arrive on the pull fetch inbox (sid 2: mux SUB=1, ephemeral consumer create
        // is a mux request, fetch SUB=2), not on the mux request inbox - enqueue on the fetch SUB.
        $transport->enqueueOnWriteContaining = [
            '_INBOX.JS.FETCH' => [
                "MSG _INBOX.JS.FETCH.c 2 3\r\nabc\r\n",
                "MSG _INBOX.JS.FETCH.c 2 3\r\ndef\r\n",
                "MSG _INBOX.JS.FETCH.c 2 3\r\nghi\r\n",
            ],
        ];
        $this->muxReplies($transport, [
            $this->directReplyFromEnvelope($meta, 1),                                     // info() Direct Get
            sprintf("MSG _INBOX.b 2 %d\r\n%s\r\n", strlen($consumer), $consumer),         // CONSUMER.CREATE
            sprintf("MSG _INBOX.d 4 %d\r\n%s\r\n", strlen($deleteConsumer), $deleteConsumer), // CONSUMER.DELETE
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $captured = [];
        $info = $client->jetStream()->objectStore('assets')->getToCallback(
            'multi.txt',
            static function (string $chunk) use (&$captured): void {
                $captured[] = $chunk;
            },
        )->await();

        // One invocation per stored chunk, in order - the whole object is never assembled.
        self::assertSame(['abc', 'def', 'ghi'], $captured);
        self::assertNotNull($info);
        self::assertSame('multi.txt', $info->name);
        self::assertSame(3, $info->chunks);
    }

    /**
     * streamChunks()'s cleanup delete is a request (unlike KeyValueBucket's #367 fix), so a reply that
     * never arrives times out with a TimeoutException. That must not turn a download which already
     * received every chunk into a failure: the delete's cleanup catches \Throwable, not only
     * JetStreamException, so a TimeoutException from it is swallowed the same way (#367 part B).
     */
    public function testGetToCallbackSucceedsWhenTheCleanupDeleteTimesOut(): void
    {
        $nuid = 'nuidcbnoreply';
        $chunks = ['abc', 'def', 'ghi'];
        $assembled = implode('', $chunks);
        $meta = $this->metaGetResponse('multi.txt', [
            'nuid' => $nuid,
            'size' => strlen($assembled),
            'chunks' => count($chunks),
            'digest' => $this->digestOf($assembled),
        ]);
        $consumer = '{"stream_name":"OBJ_assets","name":"EPHCBM","config":{"ack_policy":"explicit"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $transport->enqueueOnWriteContaining = [
            '_INBOX.JS.FETCH' => [
                "MSG _INBOX.JS.FETCH.c 2 3\r\nabc\r\n",
                "MSG _INBOX.JS.FETCH.c 2 3\r\ndef\r\n",
                "MSG _INBOX.JS.FETCH.c 2 3\r\nghi\r\n",
            ],
        ];
        // No reply queued for the CONSUMER.DELETE cleanup: it never answers and times out.
        $this->muxReplies($transport, [
            $this->directReplyFromEnvelope($meta, 1),                             // info() Direct Get
            sprintf("MSG _INBOX.b 2 %d\r\n%s\r\n", strlen($consumer), $consumer), // CONSUMER.CREATE
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 200), $transport));
        $client->connect()->await();

        $captured = [];
        $info = $client->jetStream()->objectStore('assets')->getToCallback(
            'multi.txt',
            static function (string $chunk) use (&$captured): void {
                $captured[] = $chunk;
            },
        )->await();

        self::assertSame(['abc', 'def', 'ghi'], $captured);
        self::assertNotNull($info);
        self::assertSame('multi.txt', $info->name);
        self::assertSame(3, $info->chunks);
    }

    /**
     * The other half of streamChunks()'s cleanup (#367 part B): a cleanup delete whose write meets a closed
     * connection (reconnect disabled) fails with a ConnectionException, not a TimeoutException. The download
     * has already handed every chunk to the callback, so it still returns its info.
     */
    public function testGetToCallbackSucceedsWhenTheCleanupDeleteMeetsAClosedConnection(): void
    {
        $nuid = 'nuidcbclosed';
        $chunks = ['abc', 'def', 'ghi'];
        $assembled = implode('', $chunks);
        $meta = $this->metaGetResponse('multi.txt', [
            'nuid' => $nuid,
            'size' => strlen($assembled),
            'chunks' => count($chunks),
            'digest' => $this->digestOf($assembled),
        ]);
        $consumer = '{"stream_name":"OBJ_assets","name":"EPHCBM","config":{"ack_policy":"explicit"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $transport->enqueueOnWriteContaining = [
            '_INBOX.JS.FETCH' => [
                "MSG _INBOX.JS.FETCH.c 2 3\r\nabc\r\n",
                "MSG _INBOX.JS.FETCH.c 2 3\r\ndef\r\n",
                "MSG _INBOX.JS.FETCH.c 2 3\r\nghi\r\n",
            ],
        ];
        $this->muxReplies($transport, [
            $this->directReplyFromEnvelope($meta, 1),                             // info() Direct Get
            sprintf("MSG _INBOX.b 2 %d\r\n%s\r\n", strlen($consumer), $consumer), // CONSUMER.CREATE
        ]);
        // The cleanup's CONSUMER.DELETE write fails, and with reconnect off nothing replaces the connection.
        $transport->throwOnWriteContaining = 'CONSUMER.DELETE';

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000, reconnectEnabled: false), $transport));
        $client->connect()->await();

        $captured = [];
        $info = $client->jetStream()->objectStore('assets')->getToCallback(
            'multi.txt',
            static function (string $chunk) use (&$captured): void {
                $captured[] = $chunk;
            },
        )->await();

        self::assertSame(['abc', 'def', 'ghi'], $captured);
        self::assertNotNull($info);
        self::assertSame('multi.txt', $info->name);
        self::assertSame(3, $info->chunks);
    }

    /**
     * Verifies getToCallback returns null for a deleted object without invoking the callback.
     */
    public function testGetToCallbackReturnsNullForDeletedObjects(): void
    {
        $meta = $this->metaGetResponse('gone.txt', ['nuid' => '', 'size' => 0, 'chunks' => 0, 'digest' => '', 'deleted' => true]);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            $this->directReplyFromEnvelope($meta, 1),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $called = false;
        $info = $client->jetStream()->objectStore('assets')->getToCallback(
            'gone.txt',
            static function (string $chunk) use (&$called): void {
                $called = true;
            },
        )->await();

        self::assertFalse($called);
        // A deleted object reads as not-available; the tombstone stays visible via info().
        self::assertNull($info);
    }

    /**
     * Verifies delete writes a tombstone via the encoded meta subject and purges chunks.
     */
    public function testDeleteWritesTombstoneAndPurgesChunks(): void
    {
        $oldNuid = 'delnuid0001';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        // The lookup is awaited before the tombstone is written (#325), then the purge; mux replies
        // arrive in that write order.
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($this->metaGetResponse('logo.txt', ['nuid' => $oldNuid, 'size' => 3, 'chunks' => 1, 'digest' => $this->digestOf('old')])), $this->metaGetResponse('logo.txt', ['nuid' => $oldNuid, 'size' => 3, 'chunks' => 1, 'digest' => $this->digestOf('old')])),
            sprintf("MSG _INBOX.b 2 %d\r\n%s\r\n", strlen($this->pubAck(7)), $this->pubAck(7)),
            sprintf("MSG _INBOX.c 3 %d\r\n%s\r\n", strlen('{"success":true,"purged":1}'), '{"success":true,"purged":1}'),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $deleted = $client->jetStream()->objectStore('assets')->delete('logo.txt')->await();

        self::assertTrue($deleted->deleted);
        $writes = implode('||', $transport->writes);
        self::assertStringContainsString('HPUB $O.assets.M.' . $this->encodeName('logo.txt') . ' ', $writes);
        self::assertStringContainsString('$JS.API.STREAM.PURGE.OBJ_assets', $writes);
        self::assertStringContainsString('$O.assets.C.' . $oldNuid, $writes);
    }

    /**
     * Verifies put() stores a description and surfaces it on ObjectInfo (#58).
     */
    public function testPutWithDescription(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($this->notFound()), $this->notFound()),     // lookupExisting -> none
            sprintf("MSG _INBOX.b 2 %d\r\n%s\r\n", strlen($this->pubAck(1)), $this->pubAck(1)),       // chunk publish ack
            sprintf("MSG _INBOX.c 3 %d\r\n%s\r\n", strlen($this->pubAck(2)), $this->pubAck(2)),       // meta publish ack
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $info = $client->jetStream()->objectStore('assets')->put('doc.txt', 'hello', [], 'A friendly doc')->await();

        self::assertSame('A friendly doc', $info->description);
        $writes = implode('||', $transport->writes);
        self::assertStringContainsString('"description":"A friendly doc"', $writes);

        $client->disconnect()->await();
    }

    /**
     * Verifies get() transparently follows an object link to the target's content (#59).
     */
    public function testGetFollowsObjectLink(): void
    {
        $nuid = 'nuidlink001';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            // info('shortcut') -> link meta pointing at doc.txt (Direct Get).
            $this->directMetaReply('shortcut', ['options' => ['link' => ['bucket' => 'assets', 'name' => 'doc.txt']]], 1),
            // info('doc.txt') -> the real object meta.
            $this->directMetaReply('doc.txt', ['nuid' => $nuid, 'size' => 5, 'chunks' => 1, 'digest' => $this->digestOf('hello')], 2),
            // single-chunk Direct Get on the target NUID subject.
            $this->directChunkReply($nuid, 'hello', 3),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $fetched = $client->jetStream()->objectStore('assets')->get('shortcut')->await();

        self::assertInstanceOf(ObjectData::class, $fetched);
        self::assertSame('hello', $fetched->data);
        self::assertSame('doc.txt', $fetched->info->name);

        $client->disconnect()->await();
    }

    /**
     * Verifies create() accepts a typed ObjectStoreConfig and maps it to stream config (#39).
     */
    public function testCreateWithTypedConfig(): void
    {
        $reply = '{"config":{"name":"OBJ_assets"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($reply), $reply),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $client->jetStream()->objectStore('assets')->create(
            new \IDCT\NATS\JetStream\ObjectStore\ObjectStoreConfig(ttlSeconds: 60, maxBytes: 4096, storage: 'memory', replicas: 3, compression: 's2'),
        )->await();

        $create = $transport->writes[3];
        self::assertStringContainsString('$JS.API.STREAM.CREATE.OBJ_assets', $create);
        self::assertStringContainsString('"max_age":60000000000', $create);
        self::assertStringContainsString('"max_bytes":4096', $create);
        self::assertStringContainsString('"storage":"memory"', $create);
        self::assertStringContainsString('"num_replicas":3', $create);
        self::assertStringContainsString('"compression":"s2"', $create);
    }

    /**
     * Verifies seal() updates the backing stream with sealed=true, preserving existing config (#38).
     */
    public function testSeal(): void
    {
        $info = '{"config":{"name":"OBJ_assets","subjects":["$O.assets.>"],"max_bytes":1000}}';
        $updated = '{"config":{"name":"OBJ_assets","sealed":true}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($info), $info),       // STREAM.INFO
            sprintf("MSG _INBOX.b 2 %d\r\n%s\r\n", strlen($updated), $updated), // STREAM.UPDATE
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        self::assertTrue($client->jetStream()->objectStore('assets')->seal()->await());

        // seal() issues STREAM.INFO then STREAM.UPDATE; post-#118 (one shared mux SUB, no per-request
        // UNSUB) the second request's PUB is writes[4] (was writes[6] under the old per-request scheme).
        self::assertStringContainsString('$JS.API.STREAM.UPDATE.OBJ_assets', $transport->writes[4]);
        self::assertStringContainsString('"sealed":true', $transport->writes[4]);
        self::assertStringContainsString('"max_bytes":1000', $transport->writes[4]);
    }

    /**
     * Verifies addLink() writes a link meta record pointing at a target object (#48).
     */
    public function testAddLink(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            // Name-free check (STREAM.MSG.GET): no existing object under "shortcut".
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($this->notFound()), $this->notFound()),
            // Target check (STREAM.MSG.GET): "real.bin" exists and is a live stored object.
            $this->jsonReply($this->metaGetResponse('real.bin', ['nuid' => 'n1', 'size' => 3, 'chunks' => 1, 'digest' => $this->digestOf('abc')])),
            sprintf("MSG _INBOX.b 3 %d\r\n%s\r\n", strlen($this->pubAck(3)), $this->pubAck(3)),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $link = $client->jetStream()->objectStore('assets')->addLink('shortcut', 'real.bin')->await();

        self::assertTrue($link->isLink());
        self::assertSame(['bucket' => 'assets', 'name' => 'real.bin'], $link->link);

        $write = $transport->writes[5];
        self::assertStringContainsString('HPUB $O.assets.M.' . $this->encodeName('shortcut') . ' ', $write);
        self::assertStringContainsString('"link":{"bucket":"assets","name":"real.bin"}', $write);
    }

    /**
     * addLink() must refuse to overwrite a LIVE object (nats.go ErrObjectAlreadyExists): the
     * rollup meta publish would make the object's content unreachable in one call and orphan its
     * chunks forever (no purge runs on the link path). Pre-fix this silently succeeded.
     */
    public function testAddLinkRejectsExistingLiveObject(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            // "shortcut" already holds a live stored object (STREAM.MSG.GET envelope).
            sprintf(
                "MSG _INBOX.a 1 %d\r\n%s\r\n",
                strlen($this->metaGetResponse('shortcut', ['nuid' => 'nLive', 'size' => 3, 'chunks' => 1, 'digest' => $this->digestOf('abc')])),
                $this->metaGetResponse('shortcut', ['nuid' => 'nLive', 'size' => 3, 'chunks' => 1, 'digest' => $this->digestOf('abc')]),
            ),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        try {
            $client->jetStream()->objectStore('assets')->addLink('shortcut', 'real.bin')->await();
            self::fail('a link must not silently replace a live object');
        } catch (JetStreamException $e) {
            self::assertStringContainsString('already exists', $e->getMessage());
        }

        self::assertStringNotContainsString('HPUB $O.assets.M.', implode('', $transport->writes), 'no meta record may be written');
    }

    /**
     * Re-pointing an existing LINK is allowed (nats.go parity: `if !einfo.isLink() { return
     * ErrObjectAlreadyExists }`): a link stores no chunks, so nothing is orphaned - the standard
     * "latest"-alias flow must keep working.
     */
    public function testAddLinkAllowsRepointingAnExistingLink(): void
    {
        $existingLink = $this->metaGetResponse('latest', ['nuid' => '', 'options' => ['link' => ['bucket' => 'assets', 'name' => 'v1.bin']]]);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            // Name check: "latest" currently holds a LINK -> allowed to re-point.
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($existingLink), $existingLink),
            // Target check: v2.bin is a live stored object.
            $this->jsonReply($this->metaGetResponse('v2.bin', ['nuid' => 'n2', 'size' => 3, 'chunks' => 1, 'digest' => $this->digestOf('two')])),
            sprintf("MSG _INBOX.b 3 %d\r\n%s\r\n", strlen($this->pubAck(9)), $this->pubAck(9)),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $link = $client->jetStream()->objectStore('assets')->addLink('latest', 'v2.bin')->await();

        self::assertTrue($link->isLink());
        self::assertSame(['bucket' => 'assets', 'name' => 'v2.bin'], $link->link);
    }

    /** The NUID of "real.bin", the target of the links of the tests below: 22 hex digits, as nuid() makes them. */
    private const TARGET_NUID = '0123456789abcdef012345';

    /** @return iterable<string, array{string}> */
    public static function linkMethods(): iterable
    {
        yield 'addLink()' => ['addLink'];
        yield 'addBucketLink()' => ['addBucketLink'];
    }

    /** @return iterable<string, array{string, string}> */
    public static function deletedRecordsToLinkOver(): iterable
    {
        $record = '{"name":"shortcut","bucket":"assets","deleted":true,"size":0,"chunks":0,';

        foreach (self::linkMethods() as $call => [$method]) {
            yield $call . ' over our own tombstone' => [$method, $record . '"nuid":"","options":{"max_chunk_size":131072}}'];
            yield $call . ' over the marker nats.go leaves of an object' => [
                $method,
                $record . '"nuid":"kRVvOD7xFB9SMSIR0SP3FT","options":{"max_chunk_size":131072}}',
            ];
            yield $call . ' over the marker nats.go leaves of a link' => [
                $method,
                $record . '"nuid":"kRVvOD7xFB9SMSIR0SP3FT","options":{"link":{"bucket":"assets","name":"old.bin"}}}',
            ];
        }
    }

    /**
     * The name of a deleted record is free for a link, whether the record was an object or a link (ADR-20, #406).
     */
    #[DataProvider('deletedRecordsToLinkOver')]
    public function testALinkTakesTheNameOfADeletedRecord(string $method, string $stored): void
    {
        [$transport, $store] = $this->storeReplying($this->linkReplies($method, $stored));

        $link = $this->makeLink($store, $method);

        $published = $this->publishedMeta($transport);
        self::assertSame(['shortcut'], array_column($published, 0));
        $record = json_decode($published[0][1], true, 512, JSON_THROW_ON_ERROR);
        self::assertIsArray($record);
        $target = $method === 'addLink' ? ['bucket' => 'assets', 'name' => 'real.bin'] : ['bucket' => 'other-bucket'];
        self::assertSame(['link' => $target], $record['options'] ?? null);
        self::assertFalse($record['deleted'] ?? null);
        self::assertSame($target, $link->link);
    }

    /**
     * A link has a NUID of its own (#406): nats.go refuses to read or delete a record without one. It is never the
     * target's, since delete() of the link and put() over it purge the chunks of the NUID in the record. The second
     * call writes over a link without a NUID, as releases up to 2.51.7 stored it.
     */
    #[DataProvider('linkMethods')]
    public function testEveryLinkGetsANuidOfItsOwn(string $method): void
    {
        $old = '{"name":"shortcut","bucket":"assets","nuid":"","options":{"link":{"bucket":"assets","name":"real.bin"}}}';
        [$transport, $store] = $this->storeReplying([...$this->linkReplies($method), ...$this->linkReplies($method, $old)]);

        $links = [$this->makeLink($store, $method), $this->makeLink($store, $method)];

        $published = $this->publishedMeta($transport);
        self::assertCount(2, $published);
        foreach ($links as $call => $link) {
            self::assertMatchesRegularExpression('/^[0-9a-f]{22}$/D', $link->nuid);
            self::assertNotSame(self::TARGET_NUID, $link->nuid);
            self::assertStringContainsString('"nuid":"' . $link->nuid . '"', $published[$call][1]);
        }
        self::assertNotSame($links[0]->nuid, $links[1]->nuid);
    }

    /** @return iterable<string, array{array<string,string>, bool}> */
    public static function deletedLinkReads(): iterable
    {
        $links = [
            'object link' => ['bucket' => 'assets', 'name' => 'real.bin'],
            'bucket link' => ['bucket' => 'other-bucket'],
        ];

        foreach ($links as $kind => $link) {
            yield $kind . ', get()' => [$link, false];
            yield $kind . ', getToCallback()' => [$link, true];
        }
    }

    /**
     * nats.go deletes a link by marking its record, which keeps options.link: such a record reads as deleted, not as
     * a link (#406). The target's replies are scripted too, so that a read that followed the link returns content.
     *
     * @param array<string,string> $link
     */
    #[DataProvider('deletedLinkReads')]
    public function testADeletedLinkReadsAsNull(array $link, bool $toCallback): void
    {
        [$transport, $store] = $this->storeReplying([
            $this->directMetaReply('shortcut', ['nuid' => 'kRVvOD7xFB9SMSIR0SP3FT', 'deleted' => true, 'options' => ['link' => $link]], 1),
            $this->directMetaReply('real.bin', ['nuid' => self::TARGET_NUID, 'size' => 3, 'chunks' => 1, 'digest' => $this->digestOf('abc')], 1),
            $this->directChunkReply(self::TARGET_NUID, 'abc', 1),
        ]);

        $chunks = [];
        $read = $toCallback
            ? $store->getToCallback('shortcut', static function (string $chunk) use (&$chunks): void {
                $chunks[] = $chunk;
            })->await()
            : $store->get('shortcut')->await();

        self::assertNull($read);
        self::assertSame([], $chunks);
        self::assertSame(1, substr_count(implode('', $transport->writes), 'PUB $JS.API.DIRECT.GET.'));
    }

    /** @return iterable<string, array{string}> */
    public static function storedLinks(): iterable
    {
        yield 'object link' => [self::STORED_LINK];
        yield 'bucket link' => [self::STORED_BUCKET_LINK];
    }

    /**
     * delete() of a link writes the plain tombstone, without options.link: releases up to 2.51.7 follow a link before
     * they look at `deleted`, and would go on reading the target (#406).
     */
    #[DataProvider('storedLinks')]
    public function testDeleteOfALinkPublishesThePlainTombstone(string $stored): void
    {
        $since = time();
        $record = json_encode(['message' => ['seq' => 2, 'data' => base64_encode($stored)]], JSON_THROW_ON_ERROR);
        [$transport, $store] = $this->storeReplying([
            $this->jsonReply($record),
            $this->jsonReply($this->pubAck(8)),
            $this->jsonReply('{"success":true,"purged":0}'),
        ]);

        $store->delete('shortcut')->await();

        $published = $this->publishedMeta($transport);
        self::assertSame(['shortcut'], array_column($published, 0));
        self::assertPublishedRecord(
            '{"name":"shortcut","bucket":"assets","nuid":"","size":0,"chunks":0,"digest":"","deleted":true,'
                . '"options":{"max_chunk_size":131072}}',
            [],
            $published[0][1],
            $since,
        );
    }

    private function jsonReply(string $body): string
    {
        return sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($body), $body);
    }

    /**
     * A handle of the bucket `assets` on a connected client whose requests are answered by $frames in order.
     *
     * @param list<string> $frames
     * @return array{FakeTransport, ObjectStoreBucket}
     */
    private function storeReplying(array $frames): array
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, $frames);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        return [$transport, $client->jetStream()->objectStore('assets')];
    }

    /**
     * What one link call of "shortcut" reads, in request order: the record under the name ($stored, or none), for
     * addLink() the target "real.bin", and the ack of the publish.
     *
     * @return list<string>
     */
    private function linkReplies(string $method, ?string $stored = null): array
    {
        $lookup = $stored === null
            ? $this->notFound()
            : json_encode(['message' => ['seq' => 2, 'data' => base64_encode($stored)]], JSON_THROW_ON_ERROR);
        $target = $this->jsonReply($this->metaGetResponse('real.bin', ['nuid' => self::TARGET_NUID, 'size' => 3, 'chunks' => 1, 'digest' => $this->digestOf('abc')]));

        return [$this->jsonReply($lookup), ...($method === 'addLink' ? [$target] : []), $this->jsonReply($this->pubAck(3))];
    }

    private function makeLink(ObjectStoreBucket $store, string $method): ObjectInfo
    {
        return $method === 'addLink'
            ? $store->addLink('shortcut', 'real.bin')->await()
            : $store->addBucketLink('shortcut', 'other-bucket')->await();
    }

    /**
     * @return list<array{string, string}> the object name and the body of each meta record published, in write order
     */
    private function publishedMeta(FakeTransport $transport): array
    {
        $published = [];
        foreach ($transport->writes as $write) {
            // HPUB <subject> <reply-to> <header bytes> <total bytes>, then the headers and the body.
            if (preg_match('/\AHPUB \$O\.assets\.M\.(\S+) \S+ (\d+) (\d+)\r\n/', $write, $match) === 1) {
                $published[] = [
                    (string) base64_decode(strtr($match[1], '-_', '+/'), true),
                    substr($write, strlen($match[0]) + (int) $match[2], (int) $match[3] - (int) $match[2]),
                ];
            }
        }

        return $published;
    }

    /**
     * addLink() must reject a deleted (or absent) target and a target that is itself a link -
     * both dangle by construction (nats.go parity).
     */
    public function testAddLinkRejectsDeletedTargetAndLinkTarget(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            // Case 1: name free (STREAM.MSG.GET 404), target deleted.
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($this->notFound()), $this->notFound()),
            $this->jsonReply($this->metaGetResponse('gone.bin', ['nuid' => 'n1', 'deleted' => true])),
            // Case 2: name free, target is itself a link.
            sprintf("MSG _INBOX.b 3 %d\r\n%s\r\n", strlen($this->notFound()), $this->notFound()),
            $this->jsonReply($this->metaGetResponse('alias.bin', ['nuid' => '', 'options' => ['link' => ['bucket' => 'assets', 'name' => 'real.bin']]])),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();
        $bucket = $client->jetStream()->objectStore('assets');

        try {
            $bucket->addLink('l1', 'gone.bin')->await();
            self::fail('a link to a deleted target must be rejected');
        } catch (JetStreamException $e) {
            self::assertStringContainsString('deleted', $e->getMessage());
        }

        try {
            $bucket->addLink('l2', 'alias.bin')->await();
            self::fail('a link to another link must be rejected');
        } catch (JetStreamException $e) {
            self::assertStringContainsString('itself a link', $e->getMessage());
        }
    }

    /**
     * A no-responders reply to the meta-record rollup publish (publishMeta, reached by every
     * put/link/updateMeta) must surface as JetStreamException(503) - the same taxonomy jsRequest()
     * produces - not a bare NatsException, so a JetStream-disabled server / unbound subject is
     * catchable as JetStreamException like every other JS path (#161).
     */
    public function testMetaPublishNormalizesNoRespondersTo503(): void
    {
        $status = "NATS/1.0 503\r\n\r\n";

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        // addLink() issues one HPUB meta-publish request on the mux inbox; the server has no responder,
        // so it replies with a 503 no-responders status (echoed on the captured mux reply-to).
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($this->notFound()), $this->notFound()),
            $this->jsonReply($this->metaGetResponse('real.bin', ['nuid' => 'n1', 'size' => 3, 'chunks' => 1, 'digest' => $this->digestOf('abc')])),
            'HMSG _INBOX.b 3 ' . strlen($status) . ' ' . strlen($status) . "\r\n" . $status . "\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionCode(503);
        $this->expectExceptionMessage('No JetStream responder');

        $client->jetStream()->objectStore('assets')->addLink('shortcut', 'real.bin')->await();
    }

    /**
     * Verifies addBucketLink() writes a link meta record pointing at a whole bucket (#48).
     */
    public function testAddBucketLink(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($this->notFound()), $this->notFound()),
            sprintf("MSG _INBOX.b 2 %d\r\n%s\r\n", strlen($this->pubAck(3)), $this->pubAck(3)),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $link = $client->jetStream()->objectStore('assets')->addBucketLink('mirror', 'other-bucket')->await();

        self::assertTrue($link->isLink());
        self::assertSame(['bucket' => 'other-bucket'], $link->link);
        self::assertStringContainsString('"link":{"bucket":"other-bucket"}', $transport->writes[4]);
    }

    /**
     * addBucketLink() refuses the name of a live object, as addLink() does.
     */
    public function testAddBucketLinkRejectsExistingLiveObject(): void
    {
        $stored = '{"name":"shortcut","bucket":"assets","nuid":"nLive","size":3,"chunks":1}';
        [$transport, $store] = $this->storeReplying($this->linkReplies('addBucketLink', $stored));

        try {
            $this->makeLink($store, 'addBucketLink');
            self::fail('a bucket link must not silently replace a live object');
        } catch (JetStreamException $e) {
            self::assertStringContainsString('already exists', $e->getMessage());
        }

        self::assertSame([], $this->publishedMeta($transport));
    }

    /**
     * Verifies updateMeta() renames an object without re-upload: preserves the NUID, writes the new
     * meta, and tombstones the old name without purging chunks (#28).
     */
    public function testUpdateMetaRenamesPreservingNuid(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            // logo.txt at the leader -> existing object on nuid n1.
            $this->jsonReply($this->metaGetResponse('logo.txt', ['nuid' => 'n1', 'size' => 3, 'chunks' => 1, 'digest' => $this->digestOf('old'), 'metadata' => ['team' => 'design']])),
            // brand.txt clash check at the leader -> 404 (target free).
            $this->jsonReply($this->notFound()),
            // publishMeta('brand.txt') ack.
            sprintf("MSG _INBOX.c 3 %d\r\n%s\r\n", strlen($this->pubAck(8)), $this->pubAck(8)),
            // publishMeta('logo.txt' tombstone) ack.
            sprintf("MSG _INBOX.d 4 %d\r\n%s\r\n", strlen($this->pubAck(9)), $this->pubAck(9)),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $info = $client->jetStream()->objectStore('assets')->updateMeta('logo.txt', 'brand.txt')->await();

        self::assertSame('brand.txt', $info->name);
        self::assertSame('n1', $info->nuid);     // chunks preserved by NUID, not re-uploaded
        self::assertSame(3, $info->size);

        $writes = implode('||', $transport->writes);
        // New meta written under the new name's encoded subject...
        self::assertStringContainsString('HPUB $O.assets.M.' . $this->encodeName('brand.txt') . ' ', $writes);
        // ...and the old name tombstoned (deleted:true) without any STREAM.PURGE of chunks.
        self::assertStringContainsString('HPUB $O.assets.M.' . $this->encodeName('logo.txt') . ' ', $writes);
        self::assertStringContainsString('"deleted":true', $writes);
        self::assertStringNotContainsString('$JS.API.STREAM.PURGE', $writes);
    }

    /**
     * Verifies updateMeta() replaces the metadata bag in place (no rename, no chunk churn) (#28).
     */
    public function testUpdateMetaReplacesMetadataInPlace(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            $this->jsonReply($this->metaGetResponse('logo.txt', ['nuid' => 'n1', 'size' => 3, 'chunks' => 1, 'digest' => $this->digestOf('old'), 'metadata' => ['team' => 'design']])),
            sprintf("MSG _INBOX.c 2 %d\r\n%s\r\n", strlen($this->pubAck(8)), $this->pubAck(8)),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $info = $client->jetStream()->objectStore('assets')->updateMeta('logo.txt', null, ['team' => 'brand', 'owner' => 'x'])->await();

        self::assertSame('logo.txt', $info->name);
        self::assertSame(['team' => 'brand', 'owner' => 'x'], $info->metadata);

        $writes = implode('||', $transport->writes);
        self::assertStringContainsString('HPUB $O.assets.M.' . $this->encodeName('logo.txt') . ' ', $writes);
        self::assertStringContainsString('"team":"brand"', $writes);
        // No tombstone / no second name involved.
        self::assertStringNotContainsString('"deleted":true', $writes);
    }

    /** A link record as nats.go writes one: Go's zero `mtime`, and no `deleted` or `digest` key. */
    private const STORED_LINK = '{"name":"shortcut","description":"The brand logo","bucket":"assets","nuid":"n9",'
        . '"size":0,"chunks":0,"mtime":"0001-01-01T00:00:00Z","options":{"link":{"bucket":"assets","name":"real.bin"}}}';

    private const STORED_BUCKET_LINK = '{"name":"shortcut","bucket":"assets","nuid":"n9","size":0,"chunks":0,'
        . '"mtime":"0001-01-01T00:00:00Z","options":{"link":{"bucket":"other-bucket"}}}';

    /** An object record with all that a rename or a re-tag has to keep, and a field this client does not know. */
    private const STORED_OBJECT = '{"name":"logo.txt","description":"The company logo",'
        . '"headers":{"Content-Type":["image/png"]},"metadata":{"team":"design"},"options":{"max_chunk_size":1024},'
        . '"bucket":"assets","nuid":"n1","size":3,"chunks":1,"mtime":"0001-01-01T00:00:00Z","digest":"SHA-256=abc",'
        . '"x_unknown":{"tier":1,"tags":["a"]}}';

    /** @return iterable<string, array{bool}> whether the leader refuses updateMeta()'s reads */
    public static function metaRecordReads(): iterable
    {
        yield 'the leader' => [false];
        yield 'the leader refuses, then Direct Get' => [true];
    }

    /** @return iterable<string, array{string, array<string,string>, bool}> */
    public static function linkRecords(): iterable
    {
        foreach (self::metaRecordReads() as $read => [$leaderRefused]) {
            yield 'object link, ' . $read => [self::STORED_LINK, ['bucket' => 'assets', 'name' => 'real.bin'], $leaderRefused];
            yield 'bucket link, ' . $read => [self::STORED_BUCKET_LINK, ['bucket' => 'other-bucket'], $leaderRefused];
        }
    }

    /** @return iterable<string, array{string, string}> */
    public static function recordsToRename(): iterable
    {
        yield 'link' => [self::STORED_LINK, 'shortcut'];
        yield 'object' => [self::STORED_OBJECT, 'logo.txt'];
    }

    /**
     * updateMeta() changes the stored record instead of building a new one (#404): a link that is re-tagged keeps
     * options.link and every other field, and gets no chunk size.
     */
    #[DataProvider('metaRecordReads')]
    public function testUpdateMetaOfALinkKeepsItsRecord(bool $leaderRefused): void
    {
        $since = time();
        [$info, $published] = $this->updateStoredMeta(self::STORED_LINK, 'shortcut', null, ['team' => 'brand'], $leaderRefused);

        self::assertSame(['shortcut'], array_keys($published));
        self::assertPublishedRecord(self::STORED_LINK, ['metadata' => ['team' => 'brand']], $published['shortcut'], $since);
        self::assertSame(['bucket' => 'assets', 'name' => 'real.bin'], $info->link);
    }

    /**
     * A renamed link, to an object or to a bucket, is still that link (#404).
     *
     * @param array<string,string> $link
     */
    #[DataProvider('linkRecords')]
    public function testUpdateMetaRenamesALinkAsALink(string $stored, array $link, bool $leaderRefused): void
    {
        $since = time();
        [$info, $published] = $this->updateStoredMeta($stored, 'shortcut', 'alias', null, $leaderRefused);

        self::assertSame(['alias', 'shortcut'], array_keys($published));
        self::assertPublishedRecord($stored, ['name' => 'alias'], $published['alias'], $since);
        self::assertSame($link, $info->link);
    }

    /**
     * A rename changes `name` and `mtime` only: the description, the headers, the record's own chunk size (the
     * handle's is another one) and an unknown field go back as they were (#404).
     */
    #[DataProvider('metaRecordReads')]
    public function testUpdateMetaRenameChangesOnlyTheNameAndTheTime(bool $leaderRefused): void
    {
        $since = time();
        [$info, $published] = $this->updateStoredMeta(self::STORED_OBJECT, 'logo.txt', 'brand.txt', null, $leaderRefused);

        self::assertPublishedRecord(self::STORED_OBJECT, ['name' => 'brand.txt'], $published['brand.txt'], $since);
        self::assertSame('The company logo', $info->description);
    }

    /**
     * New metadata replaces the whole bag, and nothing else of the record (#404).
     */
    #[DataProvider('metaRecordReads')]
    public function testUpdateMetaReplacesTheMetadataBagAndNothingElse(bool $leaderRefused): void
    {
        $since = time();
        [, $published] = $this->updateStoredMeta(self::STORED_OBJECT, 'logo.txt', null, ['owner' => 'brand'], $leaderRefused);

        self::assertPublishedRecord(self::STORED_OBJECT, ['metadata' => ['owner' => 'brand']], $published['logo.txt'], $since);
    }

    /**
     * An empty map of the stored record decodes to an empty PHP array, which must not go out as a JSON list (#404).
     */
    public function testUpdateMetaPublishesNoJsonListForAnEmptyMap(): void
    {
        [, $published] = $this->updateStoredMeta(
            '{"name":"logo.txt","bucket":"assets","nuid":"n1","headers":{},"options":{},"metadata":{}}',
            'logo.txt',
        );

        self::assertStringContainsString('"name":"logo.txt"', $published['logo.txt']);
        self::assertStringNotContainsString('[]', $published['logo.txt']);
    }

    /**
     * Maps keyed 0, 1, ... decode to PHP lists and still go out as maps (#404).
     */
    public function testUpdateMetaKeepsMapsWithNumberKeysAsMaps(): void
    {
        $stored = '{"name":"logo.txt","bucket":"assets","nuid":"n1","headers":{"0":["x"]},"metadata":{"0":"x","1":"y"}}';

        $since = time();
        [, $published] = $this->updateStoredMeta($stored, 'logo.txt');

        self::assertPublishedRecord($stored, [], $published['logo.txt'], $since);
    }

    /**
     * A header or metadata name that starts with a NUL byte is not lost (#299, #404).
     */
    public function testUpdateMetaKeepsNamesThatStartWithANulByte(): void
    {
        [, $published] = $this->updateStoredMeta(
            '{"name":"logo.txt","bucket":"assets","nuid":"n1","headers":{"\u0000h":["v"]},"metadata":{"\u0000k":"v"}}',
            'logo.txt',
        );

        // Decoded to arrays: json_decode() refuses to make an object property of such a name.
        $record = json_decode($published['logo.txt'], true, 512, JSON_THROW_ON_ERROR);
        self::assertIsArray($record);
        self::assertSame(["\0h" => ['v']], $record['headers'] ?? null);
        self::assertSame(["\0k" => 'v'], $record['metadata'] ?? null);
    }

    /**
     * `[]` clears the metadata bag, which is not the same as leaving the argument out (#404).
     */
    public function testUpdateMetaClearsTheMetadataBagForAnEmptyArray(): void
    {
        [, $published] = $this->updateStoredMeta(self::STORED_OBJECT, 'logo.txt', null, []);

        $record = json_decode($published['logo.txt'], false, 512, JSON_THROW_ON_ERROR);
        self::assertInstanceOf(\stdClass::class, $record);
        self::assertObjectNotHasProperty('metadata', $record);
        self::assertSame('The company logo', $record->description ?? null);
    }

    /**
     * The old name of a rename gets the plain tombstone, with nothing of the record: releases up to 2.51.7 follow a
     * link before they look at `deleted`, so a tombstone that kept options.link would leave the old name readable
     * to them (#404).
     */
    #[DataProvider('recordsToRename')]
    public function testUpdateMetaRenameLeavesAPlainTombstoneUnderTheOldName(string $stored, string $name): void
    {
        $since = time();
        [, $published] = $this->updateStoredMeta($stored, $name, 'alias');

        self::assertPublishedRecord(
            '{"name":"' . $name . '","bucket":"assets","nuid":"","size":0,"chunks":0,"digest":"","deleted":true,'
                . '"options":{"max_chunk_size":4096}}',
            [],
            $published[$name],
            $since,
        );
    }

    /**
     * Runs updateMeta() of $name, on a handle with a chunk size of 4096, against a store that holds the JSON text
     * $stored as the record of $name: read with STREAM.MSG.GET, or with $leaderRefused with a Direct Get after a 503. A
     * new name has no record, and every publish is acked. The replies go out in request order, so a second read of
     * the record would take the place of an ack.
     *
     * @param array<string,string>|null $metadata
     * @return array{ObjectInfo, array<string,string>} the result, and the published meta bodies by object name
     */
    private function updateStoredMeta(
        string $stored,
        string $name,
        ?string $newName = null,
        ?array $metadata = null,
        bool $leaderRefused = false,
    ): array {
        $reply = static fn(string $body): string => sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($body), $body);
        $envelope = json_encode(['message' => ['seq' => 2, 'data' => base64_encode($stored)]], JSON_THROW_ON_ERROR);
        $unavailable = $this->directStatusReply(1, 503, 'No Responders');

        $replies = $leaderRefused ? [$unavailable, $this->directReplyFromEnvelope($envelope, 1)] : [$reply($envelope)];
        if ($newName !== null && $newName !== $name) {
            $free = $leaderRefused
                ? [$unavailable, $this->directStatusReply(1, 404, 'Message Not Found')]
                : [$reply($this->notFound())];
            $replies = [...$replies, ...$free];
        }

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [...$replies, $reply($this->pubAck(8)), $reply($this->pubAck(9))]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $store = new ObjectStoreBucket($client, $client->jetStream(), 'assets', 4096);
        $info = $store->updateMeta($name, $newName, $metadata)->await();

        return [$info, array_column($this->publishedMeta($transport), 1, 0)];
    }

    /**
     * Asserts that the published body is the record $record with the fields of $changed and an `mtime` of this call.
     *
     * @param array<string,mixed> $changed
     */
    private static function assertPublishedRecord(string $record, array $changed, string $published, int $since): void
    {
        $body = json_decode($published, false, 512, JSON_THROW_ON_ERROR);
        self::assertInstanceOf(\stdClass::class, $body);
        $mtime = (string) ($body->mtime ?? '');
        self::assertMatchesRegularExpression('/\A\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z\z/', $mtime);
        self::assertGreaterThanOrEqual($since, strtotime($mtime));
        self::assertLessThanOrEqual(time(), strtotime($mtime));

        $expected = json_decode($record, false, 512, JSON_THROW_ON_ERROR);
        self::assertInstanceOf(\stdClass::class, $expected);
        foreach ($changed + ['mtime' => $mtime] as $field => $value) {
            $expected->{$field} = $value;
        }

        self::assertSame(self::canonicalJson(json_encode($expected, JSON_THROW_ON_ERROR)), self::canonicalJson($published));
    }

    /**
     * $json with the keys of every object sorted, so that two records compare field by field and with their JSON
     * types: `{}` stays apart from `[]`, and `1` from `"1"`.
     */
    private static function canonicalJson(string $json): string
    {
        $sorted = static function (mixed $value) use (&$sorted): mixed {
            if ($value instanceof \stdClass) {
                $properties = get_object_vars($value);
                ksort($properties, SORT_STRING);

                return (object) array_map($sorted, $properties);
            }

            return is_array($value) ? array_map($sorted, $value) : $value;
        };

        return json_encode($sorted(json_decode($json, false, 512, JSON_THROW_ON_ERROR)), JSON_THROW_ON_ERROR);
    }

    /**
     * Verifies list enumerates meta subjects and reads the latest record per object.
     */
    public function testListEnumeratesMetaSubjects(): void
    {
        $logoEnc = $this->encodeName('logo.txt');
        $oldEnc = $this->encodeName('old.txt');

        $streamInfo = json_encode([
            'config' => ['name' => 'OBJ_assets'],
            'state' => [
                'messages' => 3,
                'last_seq' => 3,
                'subjects' => [
                    '$O.assets.M.' . $logoEnc => 1,
                    '$O.assets.M.' . $oldEnc => 1,
                ],
            ],
        ], JSON_THROW_ON_ERROR);

        $logoExtra = ['nuid' => 'n1', 'size' => 5, 'chunks' => 1, 'digest' => $this->digestOf('hello')];
        $oldExtra = ['nuid' => '', 'size' => 0, 'chunks' => 0, 'digest' => '', 'deleted' => true];

        $emptyPage = '{"state":{"subjects":{}}}';

        // A server without batched Direct Get (2.10): it answers the batched multi_last request 408 Empty Request
        // (ServerWithoutBatchedDirectGet below), and list() takes the per-subject fan-out this test scripts (#272).
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.10.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        // Pre-2.11 per-subject Direct Get fan-out, all mux requests: page 1 returns the subjects, the
        // empty page 2 terminates the loop, then a concurrent Direct Get per meta subject (logo, old,
        // in map order). list(includeDeleted: true) repeats the same sequence.
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen((string) $streamInfo), (string) $streamInfo),
            sprintf("MSG _INBOX.b 2 %d\r\n%s\r\n", strlen($emptyPage), $emptyPage),
            $this->directMetaReply('logo.txt', $logoExtra, 3),
            $this->directMetaReply('old.txt', $oldExtra, 4),
            sprintf("MSG _INBOX.e 5 %d\r\n%s\r\n", strlen((string) $streamInfo), (string) $streamInfo),
            sprintf("MSG _INBOX.f 6 %d\r\n%s\r\n", strlen($emptyPage), $emptyPage),
            $this->directMetaReply('logo.txt', $logoExtra, 7),
            $this->directMetaReply('old.txt', $oldExtra, 8),
        ]);
        ServerWithoutBatchedDirectGet::install($transport);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $bucket = $client->jetStream()->objectStore('assets');
        $active = $bucket->list()->await();
        $all = $bucket->list(includeDeleted: true)->await();

        self::assertCount(1, $active);
        self::assertSame('logo.txt', $active[0]->name);
        self::assertCount(2, $all);

        $writes = implode('', $transport->writes);
        self::assertStringContainsString('"subjects_filter":"$O.assets.M.>"', $writes);
        self::assertStringContainsString('$JS.API.DIRECT.GET.OBJ_assets', $writes);
    }

    public function testListPaginatesAcrossSubjectPages(): void
    {
        // The subjects map is server-capped, so a large bucket is enumerated across pages. Here each
        // object arrives on its own page; list() must collect both (not truncate to the first page).
        $page1 = (string) json_encode(['state' => ['subjects' => ['$O.assets.M.' . $this->encodeName('a.txt') => 1]]], JSON_THROW_ON_ERROR);
        $page2 = (string) json_encode(['state' => ['subjects' => ['$O.assets.M.' . $this->encodeName('b.txt') => 1]]], JSON_THROW_ON_ERROR);
        $emptyPage = '{"state":{"subjects":{}}}';
        $extra = ['nuid' => 'n1', 'size' => 5, 'chunks' => 1, 'digest' => $this->digestOf('hello')];

        // A server without batched Direct Get (2.10): it answers the batched multi_last request 408 Empty Request
        // (ServerWithoutBatchedDirectGet below), and list() takes the per-subject fan-out this test scripts (#272).
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.10.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($page1), $page1),           // page 1: a.txt
            sprintf("MSG _INBOX.b 2 %d\r\n%s\r\n", strlen($page2), $page2),           // page 2: b.txt
            sprintf("MSG _INBOX.c 3 %d\r\n%s\r\n", strlen($emptyPage), $emptyPage),   // page 3: empty -> stop
            $this->directMetaReply('a.txt', $extra, 4),
            $this->directMetaReply('b.txt', $extra, 5),
        ]);
        ServerWithoutBatchedDirectGet::install($transport);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $objects = $client->jetStream()->objectStore('assets')->list()->await();

        // Both objects are returned (one came from page 2 - the old single-page code would miss it).
        self::assertCount(2, $objects);
        $names = array_map(static fn($o): string => $o->name, $objects);
        sort($names);
        self::assertSame(['a.txt', 'b.txt'], $names);

        // Verify three STREAM.INFO pages were requested at increasing offsets.
        $writes = implode('', $transport->writes);
        self::assertStringContainsString('"offset":0', $writes);
        self::assertStringContainsString('"offset":1', $writes);
        self::assertStringContainsString('"offset":2', $writes);
    }

    /**
     * Verifies list() on a 2.11+ server issues exactly ONE batched multi_last Direct Get for all
     * objects (instead of one Direct Get per object), returns the identical objects, and honours the
     * deleted filter (#110). The single-request assertion FAILS on the pre-#110 per-subject fan-out,
     * which writes one Direct Get PUB per object.
     */
    public function testListUsesSingleBatchedDirectGetOnModernServer(): void
    {
        $logoEnc = $this->encodeName('logo.txt');
        $docEnc = $this->encodeName('doc.txt');
        $streamInfo = (string) json_encode([
            'config' => ['name' => 'OBJ_assets'],
            'state' => ['subjects' => ['$O.assets.M.' . $logoEnc => 1, '$O.assets.M.' . $docEnc => 1]],
        ], JSON_THROW_ON_ERROR);
        $emptyPage = '{"state":{"subjects":{}}}';

        $logoMeta = (string) json_encode([
            'name' => 'logo.txt', 'bucket' => 'assets', 'mtime' => '2030-01-01T00:00:00Z', 'deleted' => false,
            'nuid' => 'n1', 'size' => 5, 'chunks' => 1, 'digest' => $this->digestOf('hello'),
        ], JSON_THROW_ON_ERROR);
        $docMeta = (string) json_encode([
            'name' => 'doc.txt', 'bucket' => 'assets', 'mtime' => '2030-01-01T00:00:00Z', 'deleted' => false,
            'nuid' => 'n2', 'size' => 3, 'chunks' => 1, 'digest' => $this->digestOf('abc'),
        ], JSON_THROW_ON_ERROR);
        // One batched reply stream on a single inbox (sid 3); the last frame carries Nats-Num-Pending: 0.
        // TWO active objects so the batch result is not silently truncated to a single entry.
        $logoHdrs = "NATS/1.0\r\nNats-Stream: OBJ_assets\r\nNats-Subject: \$O.assets.M." . $logoEnc . "\r\nNats-Sequence: 3\r\nNats-Num-Pending: 1\r\n\r\n";
        $docHdrs = "NATS/1.0\r\nNats-Stream: OBJ_assets\r\nNats-Subject: \$O.assets.M." . $docEnc . "\r\nNats-Sequence: 4\r\nNats-Num-Pending: 0\r\n\r\n";
        $lh = strlen($logoHdrs);
        $dh = strlen($docHdrs);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        // The batched multi_last Direct Get streams its replies on its OWN inbox (sid 2: mux SUB=1, the
        // two STREAM.INFO enumeration pages are mux requests, the batched Direct Get SUB=2), terminated
        // by the last frame's Nats-Num-Pending: 0. Enqueue those on the batched Direct Get SUB.
        $transport->enqueueOnWriteContaining = [
            '_INBOX.JS.DGET' => [
                sprintf("HMSG \$O.assets.M.%s 2 %d %d\r\n%s%s\r\n", $logoEnc, $lh, $lh + strlen($logoMeta), $logoHdrs, $logoMeta), // batched: logo (active)
                sprintf("HMSG \$O.assets.M.%s 2 %d %d\r\n%s%s\r\n", $docEnc, $dh, $dh + strlen($docMeta), $docHdrs, $docMeta),     // batched: doc (active, terminator)
            ],
        ];
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($streamInfo), $streamInfo),   // metaSubjects() page 1
            sprintf("MSG _INBOX.b 2 %d\r\n%s\r\n", strlen($emptyPage), $emptyPage),      // terminator page
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $objects = $client->jetStream()->objectStore('assets')->list()->await();

        // Identical returned data: BOTH active objects are listed, in batch-reply order.
        self::assertCount(2, $objects);
        self::assertSame('logo.txt', $objects[0]->name);
        self::assertSame(3, $objects[0]->revision);
        self::assertSame('doc.txt', $objects[1]->name);
        self::assertSame(4, $objects[1]->revision);

        // The win: exactly ONE Direct Get request for all objects (the batched multi_last).
        $directGetPubs = array_values(array_filter(
            $transport->writes,
            static fn(string $w): bool => str_starts_with($w, 'PUB $JS.API.DIRECT.GET.OBJ_assets'),
        ));
        self::assertCount(1, $directGetPubs);
        self::assertStringContainsString('"multi_last":["$O.assets.M.' . $logoEnc . '","$O.assets.M.' . $docEnc . '"]', $directGetPubs[0]);
    }

    public function testInfoIncludesRevisionFromSequenceHeader(): void
    {
        // ObjectInfo::revision is the record's stream sequence, carried in the Direct Get Nats-Sequence
        // header (directReplyFromEnvelope encodes the envelope's seq=2).
        $meta = $this->metaGetResponse('doc.txt', ['nuid' => 'n1', 'size' => 5, 'chunks' => 1, 'digest' => $this->digestOf('hello')]);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            $this->directReplyFromEnvelope($meta, 1),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $info = $client->jetStream()->objectStore('assets')->info('doc.txt')->await();

        self::assertNotNull($info);
        self::assertSame(2, $info->revision);
    }

    public function testInfoFallsBackToStreamMessageWhenDirectGetUnavailable(): void
    {
        // Direct Get -> 503 no-responders (allow_direct disabled / interop bucket); info() must fall
        // back to the leader STREAM.MSG.GET path and still return the metadata.
        $meta = $this->metaGetResponse('doc.txt', ['nuid' => 'n1', 'size' => 5, 'chunks' => 1, 'digest' => $this->digestOf('hello')]);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            $this->directStatusReply(1, 503, 'No Responders'),                       // Direct Get -> 503
            sprintf("MSG _INBOX.y 2 %d\r\n%s\r\n", strlen($meta), $meta),            // STREAM.MSG.GET fallback
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $info = $client->jetStream()->objectStore('assets')->info('doc.txt')->await();

        self::assertNotNull($info);
        self::assertSame('doc.txt', $info->name);

        $writes = implode('||', $transport->writes);
        self::assertStringContainsString('$JS.API.DIRECT.GET.OBJ_assets', $writes);
        self::assertStringContainsString('$JS.API.STREAM.MSG.GET.OBJ_assets', $writes);
    }

    /**
     * list() must survive a bucket without Direct Get (allow_direct disabled / legacy interop
     * bucket): the per-subject fan-out (pre-2.11 servers) falls back to the leader STREAM.MSG.GET
     * path like info() does, instead of failing the whole enumeration with the 503.
     */
    public function testListFallsBackToStreamMessageWhenDirectGetUnavailable(): void
    {
        $enc = $this->encodeName('doc.txt');
        $subjectsReply = sprintf('{"state":{"subjects":{"$O.assets.M.%s":1}}}', $enc);
        $meta = $this->metaGetResponse('doc.txt', ['nuid' => 'n1', 'size' => 5, 'chunks' => 1, 'digest' => $this->digestOf('hello')]);

        $transport = new FakeTransport([
            // 2.10 server: no batched Direct Get -> the per-subject fan-out path under test.
            'INFO {"server_id":"S1","server_name":"n1","version":"2.10.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($subjectsReply), $subjectsReply),  // STREAM.INFO subjects page 1
            sprintf("MSG _INBOX.a2 1 %d\r\n%s\r\n", strlen('{"state":{"subjects":{}}}'), '{"state":{"subjects":{}}}'),  // page 2: empty -> pagination ends
            $this->directStatusReply(1, 503, 'No Responders'),                               // Direct Get -> 503
            sprintf("MSG _INBOX.y 2 %d\r\n%s\r\n", strlen($meta), $meta),                    // STREAM.MSG.GET fallback
        ]);
        ServerWithoutBatchedDirectGet::install($transport);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $objects = $client->jetStream()->objectStore('assets')->list()->await();

        self::assertCount(1, $objects, 'the enumeration must fall back per object, not fail on the 503');
        self::assertSame('doc.txt', $objects[0]->name);
        $writes = implode('||', $transport->writes);
        self::assertStringContainsString('$JS.API.STREAM.MSG.GET.OBJ_assets', $writes);
    }

    /**
     * The list() 503 fallback must query the leader by the ENUMERATED meta subject verbatim, so a
     * record stored under a NON-CANONICAL token survives the fallback: "QQ" (unpadded base64url of
     * "A", as some non-Go clients write it) decodes to "A" but re-encodes padded as "QQ==" - a
     * different subject the leader 404s on. Pre-fix the fallback round-tripped token -> name ->
     * padded re-encode, silently dropping such records from the listing while the Direct Get paths
     * (which never rebuild the subject) returned them.
     */
    public function testListFallbackQueriesLeaderByEnumeratedSubjectForNonCanonicalToken(): void
    {
        // "QQ" = unpadded base64url("A"); canonical padded form would be "QQ==".
        $subjectsReply = '{"state":{"subjects":{"$O.assets.M.QQ":1}}}';
        $metaJson = (string) json_encode([
            'name' => 'A',
            'bucket' => 'assets',
            'nuid' => 'nA',
            'size' => 1,
            'chunks' => 1,
            'mtime' => '2030-01-01T00:00:00Z',
            'deleted' => false,
        ], JSON_THROW_ON_ERROR);
        $envelope = (string) json_encode([
            'message' => [
                'subject' => '$O.assets.M.QQ',
                'seq' => 6,
                'data' => base64_encode($metaJson),
            ],
        ], JSON_THROW_ON_ERROR);

        $transport = new FakeTransport([
            // 2.10 server: no batched Direct Get -> the per-subject fan-out path under test.
            'INFO {"server_id":"S1","server_name":"n1","version":"2.10.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($subjectsReply), $subjectsReply),  // STREAM.INFO subjects page 1
            sprintf("MSG _INBOX.a2 1 %d\r\n%s\r\n", strlen('{"state":{"subjects":{}}}'), '{"state":{"subjects":{}}}'),  // page 2: empty -> pagination ends
            $this->directStatusReply(1, 503, 'No Responders'),                               // Direct Get -> 503
            sprintf("MSG _INBOX.y 2 %d\r\n%s\r\n", strlen($envelope), $envelope),            // STREAM.MSG.GET fallback
        ]);
        ServerWithoutBatchedDirectGet::install($transport);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $objects = $client->jetStream()->objectStore('assets')->list()->await();

        self::assertCount(1, $objects, 'the non-canonical token\'s record must survive the fallback');
        self::assertSame('A', $objects[0]->name);
        self::assertSame(6, $objects[0]->revision);

        // The leader read carries the ENUMERATED subject byte-for-byte - never a padded re-encode.
        $msgGetWrites = array_values(array_filter(
            $transport->writes,
            static fn(string $w): bool => str_contains($w, '$JS.API.STREAM.MSG.GET.OBJ_assets'),
        ));
        self::assertCount(1, $msgGetWrites);
        self::assertStringContainsString('"last_by_subj":"$O.assets.M.QQ"', $msgGetWrites[0]);
        self::assertStringNotContainsString('QQ==', $msgGetWrites[0]);
    }

    /**
     * Verifies info returns null when JetStream reports the object metadata is not found.
     */
    public function testInfoReturnsNullWhenNotFound(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            $this->directStatusReply(1, 404, 'Message Not Found'),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        self::assertNull($client->jetStream()->objectStore('assets')->info('missing.txt')->await());
    }

    /**
     * Verifies watch parses metadata payloads and dispatches ObjectInfo updates.
     */
    public function testWatchDispatchesObjectInfo(): void
    {
        $enc = $this->encodeName('logo.txt');
        $metadata = json_encode([
            'name' => 'logo.txt',
            'bucket' => 'assets',
            'nuid' => 'wnuid1',
            'size' => 5,
            'chunks' => 1,
            'digest' => $this->digestOf('hello'),
            'mtime' => '2030-01-01T00:00:00Z',
            'deleted' => false,
        ], JSON_THROW_ON_ERROR);

        // watch() runs over a JetStream push consumer: create it (sid 1), then the update is delivered
        // on the deliver inbox (sid 2) carrying its stream sequence in the $JS.ACK reply -> revision.
        $createReply = '{"stream_name":"OBJ_assets","name":"OBJWATCH","config":{"deliver_subject":"_INBOX.JS.PUSH.x","ack_policy":"none"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        // The metadata update is delivered on the push consumer's deliver subscription (sid 2: mux
        // SUB=1, CONSUMER.CREATE is a mux request, deliver SUB=2), not the mux inbox - enqueue it when
        // that deliver SUB is written.
        $transport->enqueueOnWriteContaining = [
            'SUB _INBOX.JS.ORD' => [
                sprintf("MSG \$O.assets.M.%s 2 \$JS.ACK.OBJ_assets.OBJWATCH.1.7.1.0.0 %d\r\n%s\r\n", $enc, strlen((string) $metadata), (string) $metadata),
            ],
        ];
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createReply), $createReply),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $seen = null;
        $sid = $client->jetStream()->objectStore('assets')->watch(static function (ObjectInfo $info) use (&$seen): void {
            $seen = $info;
        })->await();

        self::assertSame(2, $sid);
        self::assertSame(1, $client->processIncoming()->await());
        self::assertInstanceOf(ObjectInfo::class, $seen);
        /** @var ObjectInfo $seenInfo */
        $seenInfo = $seen;
        self::assertSame('logo.txt', $seenInfo->name);
        self::assertSame('wnuid1', $seenInfo->nuid);
        // The revision is the delivery's stream sequence (from the $JS.ACK reply).
        self::assertSame(7, $seenInfo->revision);

        $writes = implode('', $transport->writes);
        self::assertStringContainsString('"deliver_policy":"new"', $writes);
        self::assertStringContainsString('"ack_policy":"none"', $writes);
    }

    /**
     * An option-less Object Store watch must request the default idle heartbeat so the missed-
     * heartbeat watchdog arms (#113 KV-watch parity): previously the OS watch requested no
     * idle_heartbeat, so a reaped/lost watch consumer hung forever with no data and no error -
     * total silence indistinguishable from an idle bucket.
     */
    public function testWatchRequestsDefaultIdleHeartbeat(): void
    {
        $createReply = '{"stream_name":"OBJ_assets","name":"OBJWATCH","config":{"deliver_subject":"_INBOX.JS.PUSH.x","ack_policy":"none"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createReply), $createReply),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $client->jetStream()->objectStore('assets')->watch(static function (ObjectInfo $info): void {})->await();

        self::assertStringContainsString(
            '"idle_heartbeat":' . ObjectStoreBucket::WATCH_IDLE_HEARTBEAT_NS,
            implode('', $transport->writes),
            'an option-less OS watch must request the default idle heartbeat so the watchdog arms',
        );

        $client->disconnect()->await();
    }

    /**
     * A silent/reaped Object Store watch consumer is RECREATED by the ordered-consumer watchdog
     * instead of hanging forever (#113 KV-watch parity), with the heartbeat interval tunable
     * through ObjectStoreWatchOptions::$idleHeartbeat. Having delivered nothing yet, the
     * replacement re-applies the watch's INITIAL deliver policy (never a by_start_sequence replay
     * from sequence 1). Falsifiable: pre-fix the OS watch never requested a heartbeat, so no
     * watchdog armed and a dead watch stayed silent forever.
     */
    public function testWatchSilentConsumerIsRecreatedByWatchdog(): void
    {
        $createReply = '{"stream_name":"OBJ_assets","name":"OBJWATCH","config":{"deliver_subject":"_INBOX.JS.ORD.x","ack_policy":"none"}}';
        $deleteReply = '{"success":true}';
        $recreateReply = '{"stream_name":"OBJ_assets","name":"OBJWATCH2","config":{"deliver_subject":"_INBOX.JS.ORD.y","ack_policy":"none"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ], blockWhenEmpty: true);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createReply), $createReply),
            sprintf("MSG _INBOX.b 1 %d\r\n%s\r\n", strlen($deleteReply), $deleteReply),
            sprintf("MSG _INBOX.c 1 %d\r\n%s\r\n", strlen($recreateReply), $recreateReply),
        ]);

        $errors = [];
        $options = new NatsOptions(pingIntervalSeconds: 0, errorListener: static function (\Throwable $e) use (&$errors): void {
            $errors[] = $e;
        });
        $client = $this->own(new NatsClient($options, $transport));
        $client->connect()->await();

        // 30 ms heartbeat -> the watchdog reacts after ~60 ms of silence.
        $client->jetStream()->objectStore('assets')->watch(
            static function (ObjectInfo $info): void {},
            '>',
            new ObjectStoreWatchOptions(idleHeartbeat: 30_000_000),
        )->await();

        // The watch consumer must actually request the heartbeat, or the server would never emit
        // the status-100 frames the watchdog relies on.
        self::assertStringContainsString('"idle_heartbeat":30000000', implode('', $transport->writes));

        $deadlineNs = hrtime(true) + 2_000_000_000;
        while (substr_count(implode('', $transport->writes), '$JS.API.CONSUMER.CREATE.OBJ_assets') < 2 && hrtime(true) < $deadlineNs) {
            \Amp\delay(0.01);
        }

        $client->disconnect()->await();

        $writes = implode('', $transport->writes);
        self::assertStringContainsString('$JS.API.CONSUMER.DELETE.OBJ_assets.OBJWATCH', $writes, 'the silent instance must be replaced');
        self::assertGreaterThanOrEqual(2, substr_count($writes, '$JS.API.CONSUMER.CREATE.OBJ_assets'), 'a replacement consumer must be created');
        self::assertStringNotContainsString('by_start_sequence', $writes);
        self::assertSame([], $errors, 'watchdog recreation is recovery, not an error');
    }

    /**
     * Meta subjects carry base64url-ENCODED names, so watch() must encode an exact-name pattern
     * (a raw name could never match) and REJECT wildcard patterns outright - previously a pattern
     * like "logs-*" subscribed successfully and silently observed nothing, indistinguishable from
     * an idle bucket.
     */
    public function testWatchEncodesExactNamePatternAndRejectsWildcards(): void
    {
        $createReply = '{"stream_name":"OBJ_assets","name":"OBJWATCH","config":{"deliver_subject":"_INBOX.JS.ORD.x","ack_policy":"none"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createReply), $createReply),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();
        $bucket = $client->jetStream()->objectStore('assets');

        // Exact object name: the consumer filter must carry the ENCODED token.
        $bucket->watch(static function (ObjectInfo $info): void {}, 'logo.txt')->await();
        self::assertStringContainsString(
            '$O.assets.M.' . $this->encodeName('logo.txt'),
            implode('', $transport->writes),
            'an exact-name pattern must be base64url-encoded into the filter subject',
        );

        // Wildcards can never match encoded tokens: loud rejection, not a silent no-op watch. The
        // message is the operator's ONLY explanation of why the watch cannot work and what to do
        // instead, so it is pinned VERBATIM.
        try {
            $bucket->watch(static function (ObjectInfo $info): void {}, 'logs-*')->await();
            self::fail('a wildcard watch pattern must be rejected');
        } catch (JetStreamException $e) {
            self::assertSame(
                'Object Store watch patterns cannot use subject wildcards: meta subjects encode '
                . 'object names (base64url), so a wildcard never matches. Use ">" for all objects '
                . 'or an exact object name (pass exactName: true for a name that itself contains '
                . '"*" or ">"), and filter client-side for anything else.',
                $e->getMessage(),
            );
        }
    }

    /**
     * Object names may legally contain '*'/'>' (they are stored as base64url tokens), so watch()
     * offers `exactName: true` to bypass the wildcard guard and ALWAYS encode the pattern as a
     * name - pre-fix such names were watchable only via '>' plus client-side filtering, while the
     * guard's own message told the caller to pass "an exact object name". The default (no
     * exactName) still rejects the pattern, with the message naming the escape hatch.
     */
    public function testWatchExactNameEncodesNameContainingWildcardChars(): void
    {
        $createReply = '{"stream_name":"OBJ_assets","name":"OBJWATCH","config":{"deliver_subject":"_INBOX.JS.ORD.x","ack_policy":"none"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createReply), $createReply),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();
        $bucket = $client->jetStream()->objectStore('assets');

        // Without the escape the name still reads as a wildcard pattern and is rejected - and the
        // rejection tells the caller how to watch such a name.
        try {
            $bucket->watch(static function (ObjectInfo $info): void {}, 'report>2024')->await();
            self::fail('a ">"-containing pattern must be rejected without exactName');
        } catch (JetStreamException $e) {
            self::assertStringContainsString('wildcard', $e->getMessage());
            self::assertStringContainsString('exactName: true', $e->getMessage());
        }
        self::assertStringNotContainsString('CONSUMER.CREATE', implode('', $transport->writes), 'the rejected watch must not create a consumer');

        // With exactName the pattern is a NAME: the consumer filter carries the encoded token.
        $bucket->watch(static function (ObjectInfo $info): void {}, 'report>2024', exactName: true)->await();
        self::assertStringContainsString(
            '"filter_subject":"$O.assets.M.' . $this->encodeName('report>2024') . '"',
            implode('', $transport->writes),
            'exactName must base64url-encode the name into the meta filter',
        );
    }

    public function testWatchWithOptionsRequestsSnapshotDeliverPolicy(): void
    {
        // #98: supplying ObjectStoreWatchOptions (no flags) must request the reference snapshot-then-follow
        // policy (last_per_subject) on the CONSUMER.CREATE, so existing objects are replayed - unlike the
        // null-options default which stays updates-only (deliver_policy=new).
        $createReply = '{"stream_name":"OBJ_assets","name":"OBJWATCH","config":{"deliver_subject":"_INBOX.JS.PUSH.x","ack_policy":"none"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createReply), $createReply),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $client->jetStream()->objectStore('assets')->watch(
            static function (ObjectInfo $info): void {},
            options: new ObjectStoreWatchOptions(),
        )->await();

        $writes = implode('', $transport->writes);
        self::assertStringContainsString('"deliver_policy":"last_per_subject"', $writes);
        self::assertStringNotContainsString('"deliver_policy":"new"', $writes);
        self::assertStringContainsString('"ack_policy":"none"', $writes);
    }

    public function testWatchToleratesMalformedMetadataAndKeepsDispatching(): void
    {
        $enc = $this->encodeName('logo.txt');
        $valid = json_encode([
            'name' => 'logo.txt',
            'bucket' => 'assets',
            'nuid' => 'wnuid2',
            'size' => 5,
            'chunks' => 1,
            'digest' => $this->digestOf('hello'),
        ], JSON_THROW_ON_ERROR);

        $createReply = '{"stream_name":"OBJ_assets","name":"OBJWATCH","config":{"deliver_subject":"_INBOX.JS.PUSH.x","ack_policy":"none"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        // Both meta frames arrive on the push consumer's deliver subscription (sid 2), not the mux
        // inbox; enqueue them when that deliver SUB is written.
        $transport->enqueueOnWriteContaining = [
            'SUB _INBOX.JS.ORD' => [
                // A malformed (non-JSON) meta delivery must be skipped, not throw out of the loop.
                sprintf("MSG \$O.assets.M.%s 2 \$JS.ACK.OBJ_assets.OBJWATCH.1.5.1.0.0 %d\r\n%s\r\n", $enc, strlen('not-json'), 'not-json'),
                // A subsequent valid meta on the same subscription is still delivered.
                sprintf("MSG \$O.assets.M.%s 2 \$JS.ACK.OBJ_assets.OBJWATCH.2.6.2.0.0 %d\r\n%s\r\n", $enc, strlen((string) $valid), (string) $valid),
            ],
        ];
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createReply), $createReply),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $seen = [];
        $client->jetStream()->objectStore('assets')->watch(static function (ObjectInfo $info) use (&$seen): void {
            $seen[] = $info->nuid;
        })->await();

        // Both frames are processed; the malformed one is silently skipped, the valid one delivered.
        $client->processIncoming()->await();
        $client->processIncoming()->await();

        self::assertSame(['wnuid2'], $seen);
    }

    /**
     * Verifies watch() skips a server delete-marker (Nats-Marker-Reason) instead of surfacing it as a
     * bogus ObjectInfo, while still delivering a subsequent valid metadata update (issue #5).
     */
    public function testWatchSkipsDeleteMarker(): void
    {
        $enc = $this->encodeName('logo.txt');
        $valid = json_encode([
            'name' => 'logo.txt',
            'bucket' => 'assets',
            'nuid' => 'wnuid3',
            'size' => 5,
            'chunks' => 1,
            'digest' => $this->digestOf('hello'),
        ], JSON_THROW_ON_ERROR);

        $createReply = '{"stream_name":"OBJ_assets","name":"OBJWATCH","config":{"deliver_subject":"_INBOX.JS.PUSH.x","ack_policy":"none"}}';
        // The marker carries a NON-EMPTY, valid-JSON body so the marker-header check is the only thing
        // preventing emission (an empty body would be skipped by the malformed-JSON guard regardless).
        $markerBody = json_encode([
            'name' => 'logo.txt',
            'bucket' => 'assets',
            'nuid' => 'stale',
            'size' => 5,
            'chunks' => 1,
            'digest' => $this->digestOf('hello'),
        ], JSON_THROW_ON_ERROR);
        $markerHdrs = "NATS/1.0\r\nNats-Marker-Reason: MaxAge\r\n\r\n";
        $mh = strlen($markerHdrs);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        // Both frames arrive on the push consumer's deliver subscription (sid 2), not the mux inbox;
        // enqueue them when that deliver SUB is written.
        $transport->enqueueOnWriteContaining = [
            'SUB _INBOX.JS.ORD' => [
                // A server delete-marker must be skipped, not surfaced as an ObjectInfo.
                sprintf("HMSG \$O.assets.M.%s 2 \$JS.ACK.OBJ_assets.OBJWATCH.1.5.1.0.0 %d %d\r\n%s%s\r\n", $enc, $mh, $mh + strlen((string) $markerBody), $markerHdrs, (string) $markerBody),
                // A subsequent valid meta on the same subscription is still delivered.
                sprintf("MSG \$O.assets.M.%s 2 \$JS.ACK.OBJ_assets.OBJWATCH.2.6.2.0.0 %d\r\n%s\r\n", $enc, strlen((string) $valid), (string) $valid),
            ],
        ];
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createReply), $createReply),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $seen = [];
        $client->jetStream()->objectStore('assets')->watch(static function (ObjectInfo $info) use (&$seen): void {
            $seen[] = $info->nuid;
        })->await();

        $client->processIncoming()->await();
        $client->processIncoming()->await();

        self::assertSame(['wnuid3'], $seen);
    }

    /**
     * Verifies info() returns null when the latest meta record is a server delete-marker, even when it
     * carries a non-empty body (issue #5).
     */
    public function testInfoReturnsNullForDeleteMarker(): void
    {
        $enc = $this->encodeName('logo.txt');
        $markerBody = json_encode([
            'name' => 'logo.txt',
            'bucket' => 'assets',
            'nuid' => 'stale',
            'deleted' => false,
        ], JSON_THROW_ON_ERROR);
        $hdrs = "NATS/1.0\r\nNats-Stream: OBJ_assets\r\nNats-Subject: \$O.assets.M.{$enc}\r\nNats-Sequence: 9\r\nNats-Marker-Reason: MaxAge\r\n\r\n";
        $h = strlen($hdrs);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("HMSG _INBOX.x 1 %d %d\r\n%s%s\r\n", $h, $h + strlen((string) $markerBody), $hdrs, (string) $markerBody),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $info = $client->jetStream()->objectStore('assets')->info('logo.txt')->await();

        self::assertNull($info);
    }

    public function testBucketSubjectHelpers(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $bucket = $client->jetStream()->objectStore('assets');
        self::assertSame('OBJ_assets', $bucket->streamName());
        self::assertSame('$O.assets.C.', $bucket->chunkPrefix());
        self::assertSame('$O.assets.M.', $bucket->metaPrefix());
    }

    /** A server time with a fraction above .5, so that rounding it would give the next second. */
    private const SERVER_TIME = '2026-12-25T07:12:38.951037251Z';

    /** The server leaves the fraction out when it is zero. */
    private const SERVER_TIME_WITHOUT_FRACTION = '2026-12-25T07:12:38Z';

    /**
     * Every way a stored meta record is read back.
     *
     * @return iterable<string, array{string}>
     */
    public static function storedRecordReads(): iterable
    {
        yield 'info() over Direct Get' => ['info-direct'];
        yield 'info() over STREAM.MSG.GET' => ['info-fallback'];
        yield 'list() batched' => ['list-batched'];
        yield 'list() per object over Direct Get' => ['list-direct'];
        yield 'list() per object over STREAM.MSG.GET' => ['list-fallback'];
        yield 'watch()' => ['watch'];
    }

    /**
     * The reads above, and a watch delivery that has no ack subject to carry a time.
     *
     * @return iterable<string, array{string}>
     */
    public static function storedRecordReadsWithoutATime(): iterable
    {
        yield from self::storedRecordReads();
        yield 'watch(), a delivery without an ack subject' => ['watch-no-ack'];
    }

    /**
     * Text the server does not send as a message time. watch() is left out: its time is a number in the ack subject.
     *
     * @return iterable<string, array{string, string|int}>
     */
    public static function unreadableServerTimes(): iterable
    {
        foreach (self::storedRecordReads() as $label => [$read]) {
            if ($read === 'watch') {
                continue;
            }

            yield "{$label}: now" => [$read, 'now'];
            yield "{$label}: text before the time" => [$read, 'at 2026-12-25T07:12:38Z'];
            yield "{$label}: text after the time" => [$read, '2026-12-25T07:12:38Z or so'];
            yield "{$label}: an offset" => [$read, '2026-12-25T07:12:38+01:00'];
        }

        yield 'info() over STREAM.MSG.GET: a number' => ['info-fallback', 1798182758];
    }

    /** ADR-20 does not store the time: nats.go and the nats CLI write Go's zero time into `mtime` (#405). */
    #[DataProvider('storedRecordReads')]
    public function testModifiedIsTheServersTimeWhereTheRecordHasGosZeroTime(string $read): void
    {
        $info = $this->readStoredRecord($read, '0001-01-01T00:00:00Z', self::SERVER_TIME);

        self::assertSame('2026-12-25T07:12:38Z', $info->modified);
    }

    #[DataProvider('storedRecordReads')]
    public function testModifiedIsTheServersTimeAlsoWhereTheRecordHasALaterMtime(string $read): void
    {
        $info = $this->readStoredRecord($read, '2030-01-01T00:00:00Z', self::SERVER_TIME);

        self::assertSame('2026-12-25T07:12:38Z', $info->modified);
    }

    #[DataProvider('storedRecordReadsWithoutATime')]
    public function testModifiedIsTheRecordsMtimeWhenTheMessageHasNoTime(string $read): void
    {
        $info = $this->readStoredRecord($read, '2030-01-01T00:00:00Z', null);

        self::assertSame('2030-01-01T00:00:00Z', $info->modified);
    }

    #[DataProvider('unreadableServerTimes')]
    public function testModifiedIsTheRecordsMtimeWhenTheMessagesTimeIsNotATime(string $read, string|int $serverTime): void
    {
        $info = $this->readStoredRecord($read, '2030-01-01T00:00:00Z', $serverTime);

        self::assertSame('2030-01-01T00:00:00Z', $info->modified);
    }

    #[DataProvider('storedRecordReads')]
    public function testModifiedReadsAServerTimeWithoutAFraction(string $read): void
    {
        $info = $this->readStoredRecord($read, '2030-01-01T00:00:00Z', self::SERVER_TIME_WITHOUT_FRACTION);

        self::assertSame('2026-12-25T07:12:38Z', $info->modified);
    }

    /** Earlier releases of this client read `mtime`, so put() goes on writing it. */
    public function testPutStillWritesMtimeWithThisClientsClock(): void
    {
        $transport = $this->scriptedServer();
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($this->notFound()), $this->notFound()),
            sprintf("MSG _INBOX.b 2 %d\r\n%s\r\n", strlen($this->pubAck(1)), $this->pubAck(1)),
            sprintf("MSG _INBOX.c 3 %d\r\n%s\r\n", strlen($this->pubAck(2)), $this->pubAck(2)),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $before = time();
        $stored = $client->jetStream()->objectStore('assets')->put('logo.txt', 'hello')->await();
        $after = time();

        $published = array_values(array_filter(
            $transport->writes,
            static fn(string $write): bool => str_starts_with($write, 'HPUB $O.assets.M.'),
        ));
        self::assertCount(1, $published);
        if (preg_match('/"mtime":"([^"]*)"/', $published[0], $mtime) !== 1) {
            self::fail('the published record has no mtime');
        }
        self::assertSame($stored->modified, $mtime[1]);
        self::assertGreaterThanOrEqual($before, strtotime($mtime[1]));
        self::assertLessThanOrEqual($after, strtotime($mtime[1]));
    }

    /**
     * Reads logo.txt through $read and returns what it reports. The stored record carries $mtime, and the server gives
     * $serverTime as the time of the stored message: the Nats-Time-Stamp header, message.time, or the ack subject of a
     * watch delivery. Null leaves the time out (0 in the ack subject).
     */
    private function readStoredRecord(string $read, string $mtime, string|int|null $serverTime): ObjectInfo
    {
        $meta = ['mtime' => $mtime, 'nuid' => 'n1', 'size' => 5, 'chunks' => 1, 'digest' => $this->digestOf('hello')];
        $timeHeader = $serverTime === null ? '' : "Nats-Time-Stamp: {$serverTime}\r\n";
        $envelope = $this->metaGetResponse('logo.txt', $meta, $serverTime === null ? [] : ['time' => $serverTime]);

        $subjects = sprintf('{"state":{"subjects":{"$O.assets.M.%s":1}}}', $this->encodeName('logo.txt'));
        $lastPage = '{"state":{"subjects":{}}}';
        $subjectPages = [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($subjects), $subjects),
            sprintf("MSG _INBOX.b 1 %d\r\n%s\r\n", strlen($lastPage), $lastPage),
        ];
        $direct = $this->directMetaReply('logo.txt', $meta, 1, $timeHeader);
        $fallback = [
            $this->directStatusReply(1, 503, 'No Responders'),
            sprintf("MSG _INBOX.y 1 %d\r\n%s\r\n", strlen($envelope), $envelope),
        ];
        $created = '{"stream_name":"OBJ_assets","name":"OBJWATCH","config":{"deliver_subject":"_INBOX.JS.PUSH.x","ack_policy":"none"}}';

        $transport = $this->scriptedServer();
        $this->muxReplies($transport, match ($read) {
            'info-direct' => [$direct],
            'info-fallback' => $fallback,
            'list-batched' => $subjectPages,
            'list-direct' => [...$subjectPages, $direct],
            'list-fallback' => [...$subjectPages, ...$fallback],
            'watch', 'watch-no-ack' => [sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($created), $created)],
            default => self::fail("unknown read {$read}"),
        });

        if ($read === 'list-batched') {
            $transport->enqueueOnWriteContaining = [
                '_INBOX.JS.DGET' => [$this->directMetaReply('logo.txt', $meta, 2, "Nats-Num-Pending: 0\r\n" . $timeHeader)],
            ];
        } elseif ($read === 'list-direct' || $read === 'list-fallback') {
            ServerWithoutBatchedDirectGet::install($transport);
        } elseif ($read === 'watch' || $read === 'watch-no-ack') {
            $body = (string) json_encode(['name' => 'logo.txt', 'bucket' => 'assets', 'deleted' => false] + $meta, JSON_THROW_ON_ERROR);
            $nanos = match ($serverTime) {
                null => '0',
                self::SERVER_TIME => '1798182758951037251',
                self::SERVER_TIME_WITHOUT_FRACTION => '1798182758000000000',
                default => self::fail("no ack subject timestamp for {$serverTime}"),
            };
            $ack = $read === 'watch' ? " \$JS.ACK.OBJ_assets.OBJWATCH.1.7.1.{$nanos}.0" : '';
            $transport->enqueueOnWriteContaining = [
                'SUB _INBOX.JS.ORD' => [
                    sprintf("MSG \$O.assets.M.%s 2%s %d\r\n%s\r\n", $this->encodeName('logo.txt'), $ack, strlen($body), $body),
                ],
            ];
        }

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();
        $store = $client->jetStream()->objectStore('assets');

        $seen = [];
        if ($read === 'watch' || $read === 'watch-no-ack') {
            $store->watch(static function (ObjectInfo $info) use (&$seen): void {
                $seen[] = $info;
            })->await();
            $client->processIncoming()->await();
        } elseif (str_starts_with($read, 'list-')) {
            $seen = $store->list()->await();
        } else {
            $seen = array_filter([$store->info('logo.txt')->await()]);
        }

        // The read went the way its name says.
        self::assertSame(
            str_ends_with($read, '-fallback'),
            str_contains(implode('', $transport->writes), '$JS.API.STREAM.MSG.GET.OBJ_assets'),
        );
        self::assertCount(1, $seen);

        return $seen[0];
    }

    public function testPutRejectsEmptyName(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Invalid object name');
        $client->jetStream()->objectStore('assets')->put('', 'x')->await();
    }

    public function testPutSplitsIntoMultipleChunksWithSmallChunkSize(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            // existing-object lookup -> not found
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($this->notFound()), $this->notFound()),
            // three chunk acks
            sprintf("MSG _INBOX.b 2 %d\r\n%s\r\n", strlen($this->pubAck(1)), $this->pubAck(1)),
            sprintf("MSG _INBOX.c 3 %d\r\n%s\r\n", strlen($this->pubAck(2)), $this->pubAck(2)),
            sprintf("MSG _INBOX.d 4 %d\r\n%s\r\n", strlen($this->pubAck(3)), $this->pubAck(3)),
            // meta ack
            sprintf("MSG _INBOX.e 5 %d\r\n%s\r\n", strlen($this->pubAck(4)), $this->pubAck(4)),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $bucket = new ObjectStoreBucket($client, $client->jetStream(), 'assets', 4);
        $stored = $bucket->put('multi.bin', 'abcdefghij')->await();

        self::assertSame(3, $stored->chunks);
        $writes = implode('', $transport->writes);
        self::assertSame(3, substr_count($writes, 'PUB $O.assets.C.' . $stored->nuid));
        self::assertStringContainsString('"chunks":3', $writes);
    }

    /**
     * A pipelined upload whose acked stream sequences are NOT strictly increasing in chunk order
     * (a 503-retried chunk landed after later chunks - ADR-21 retry inside publish()) must ABORT:
     * reassembly is in stream order, so completing the meta publish would store a permanently
     * corrupted object that put() reports as success (the digest check would only catch it at
     * read time). The partial NUID is purged and no meta record is written.
     */
    public function testPutAbortsAndPurgesWhenChunkAcksArriveReordered(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($this->notFound()), $this->notFound()),
            // Chunk acks with sequence 2 BEFORE sequence 1: chunk #2 was stored ahead of chunk #1.
            sprintf("MSG _INBOX.b 2 %d\r\n%s\r\n", strlen($this->pubAck(2)), $this->pubAck(2)),
            sprintf("MSG _INBOX.c 3 %d\r\n%s\r\n", strlen($this->pubAck(1)), $this->pubAck(1)),
            sprintf("MSG _INBOX.d 4 %d\r\n%s\r\n", strlen($this->pubAck(3)), $this->pubAck(3)),
            // Purge of the partial NUID (abandonPartialUpload).
            sprintf("MSG _INBOX.e 5 %d\r\n%s\r\n", strlen('{"success":true,"purged":2}'), '{"success":true,"purged":2}'),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $bucket = new ObjectStoreBucket($client, $client->jetStream(), 'assets', 4);

        try {
            $bucket->put('multi.bin', 'abcdefghij')->await();
            self::fail('a reordered upload must abort, not report success');
        } catch (JetStreamException $e) {
            self::assertStringContainsString('reordered', $e->getMessage());
        }

        $writes = implode('', $transport->writes);
        // The partial chunks were purged and the corrupt object was never made visible via meta.
        self::assertStringContainsString('$JS.API.STREAM.PURGE.OBJ_assets', $writes);
        self::assertStringContainsString('$O.assets.C.', $writes);
        self::assertStringNotContainsString('PUB $O.assets.M.', $writes, 'no meta record may be published for a corrupt upload');
    }

    /**
     * The REAL-WORLD reorder shape: on a single connection, ack ARRIVAL order always equals server
     * storage order, so a 503-retried chunk's ack arrives LAST carrying the HIGHEST sequence while
     * the earlier-published chunk stored later. A completion-order collection (Amp Future\await
     * returns results in resolution order) sees a monotonic list and misses the corruption - the
     * sequences must be collected in CHUNK order for the guard to fire. Here chunk #1's ack is
     * withheld until after chunk #2's: arrival order [seq 1 (chunk2), seq 2 (chunk1)] is monotonic,
     * chunk order [2, 1] is not - the upload must abort and purge.
     */
    public function testPutDetectsReorderEvenWhenAcksArriveInMonotonicCompletionOrder(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);

        // Token-aware responder: replies to the lookup and purge immediately, but withholds chunk
        // #1's ack until chunk #2's request is seen, then answers #2 first (seq 1) and #1 second
        // (seq 2) - the ack pattern an actual delayed 503 retry produces.
        $base = null;
        $chunkReplyTos = [];
        $transport->onWrite = static function (string $bytes) use (&$base, &$chunkReplyTos): array {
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

            if (!str_starts_with($head, 'PUB ') || $base === null) {
                return [];
            }

            $parts = explode(' ', $head);
            $subject = $parts[1] ?? '';
            $replyTo = $parts[2] ?? '';

            $msg = static fn(string $rt, string $body): string => sprintf("MSG %s 1 %d\r\n%s\r\n", $rt, strlen($body), $body);

            if (str_starts_with($subject, '$JS.API.DIRECT.GET') || str_starts_with($subject, '$JS.API.STREAM.MSG.GET')) {
                return [$msg($replyTo, '{"error":{"code":404,"description":"message not found"}}')];
            }

            if (str_starts_with($subject, '$JS.API.STREAM.PURGE')) {
                return [$msg($replyTo, '{"success":true,"purged":2}')];
            }

            if (str_starts_with($subject, '$O.assets.C.')) {
                $chunkReplyTos[] = $replyTo;
                if (count($chunkReplyTos) === 2) {
                    // Storage order was 2 then 1: acks arrive monotonically (seq 1 then seq 2) but
                    // belong to chunks [2, 1].
                    return [
                        $msg($chunkReplyTos[1], '{"stream":"OBJ_assets","seq":1,"duplicate":false}'),
                        $msg($chunkReplyTos[0], '{"stream":"OBJ_assets","seq":2,"duplicate":false}'),
                    ];
                }

                return [];
            }

            return [];
        };

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        // chunkSize 4, 8 bytes -> exactly 2 chunks.
        $bucket = new ObjectStoreBucket($client, $client->jetStream(), 'assets', 4);

        try {
            $bucket->put('multi.bin', 'abcdefgh')->await();
            self::fail('the reordered upload must abort even though ack arrival order was monotonic');
        } catch (JetStreamException $e) {
            self::assertStringContainsString('reordered', $e->getMessage());
        }

        $writes = implode('', $transport->writes);
        self::assertStringContainsString('$JS.API.STREAM.PURGE.OBJ_assets', $writes);
        self::assertStringNotContainsString('PUB $O.assets.M.', $writes);
    }

    /**
     * ONE seq-less ack (seq 0, a success-shaped PubAck without `seq`) must not disable the order
     * check for the REST of the upload: the unverifiable pair is skipped, later pairs are still
     * checked, and an inversion after the gap aborts the upload. Pre-fix the check returned at the
     * first non-positive sequence, silently reverting all later chunks to corrupt-as-success.
     */
    public function testPutOrderCheckStillDetectsInversionAfterSeqlessAck(): void
    {
        $seqlessAck = '{"stream":"OBJ_assets","seq":0,"duplicate":false}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($this->notFound()), $this->notFound()),
            // Chunk acks in chunk order: seq 1, NO seq (0), seq 5, then the INVERSION seq 3.
            sprintf("MSG _INBOX.b 2 %d\r\n%s\r\n", strlen($this->pubAck(1)), $this->pubAck(1)),
            sprintf("MSG _INBOX.c 3 %d\r\n%s\r\n", strlen($seqlessAck), $seqlessAck),
            sprintf("MSG _INBOX.d 4 %d\r\n%s\r\n", strlen($this->pubAck(5)), $this->pubAck(5)),
            sprintf("MSG _INBOX.e 5 %d\r\n%s\r\n", strlen($this->pubAck(3)), $this->pubAck(3)),
            // Purge of the partial NUID (abandonPartialUpload).
            sprintf("MSG _INBOX.f 6 %d\r\n%s\r\n", strlen('{"success":true,"purged":4}'), '{"success":true,"purged":4}'),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        // chunkSize 4, 14 bytes -> 4 pipelined chunks matching the four acks above.
        $bucket = new ObjectStoreBucket($client, $client->jetStream(), 'assets', 4);

        try {
            $bucket->put('multi.bin', 'abcdefghijklmn')->await();
            self::fail('the inversion after the seq-less ack must abort the upload');
        } catch (JetStreamException $e) {
            self::assertStringContainsString('reordered', $e->getMessage());
            // The violating pair straddles the unreported sequence: 5 (chunk 3) then 3 (chunk 4).
            self::assertStringContainsString('ack sequence 3 after 5', $e->getMessage());
        }

        $writes = implode('', $transport->writes);
        self::assertStringContainsString('$JS.API.STREAM.PURGE.OBJ_assets', $writes, 'the partial NUID must be purged');
        self::assertStringNotContainsString('PUB $O.assets.M.', $writes, 'no meta record may be published for a corrupt upload');
    }

    /**
     * A chunk publish failing outright mid-upload must purge the already-stored chunks of the fresh
     * NUID before rethrowing: no meta record ever references that NUID, so without the purge the
     * chunks were orphaned in the stream FOREVER (nats.go purgePartial parity).
     */
    public function testPutFailurePurgesPartialChunksBeforeRethrowing(): void
    {
        $failure = '{"error":{"code":400,"err_code":10077,"description":"maximum bytes exceeded"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($this->notFound()), $this->notFound()),
            sprintf("MSG _INBOX.b 2 %d\r\n%s\r\n", strlen($this->pubAck(1)), $this->pubAck(1)),
            // Chunk #2 is rejected by the server.
            sprintf("MSG _INBOX.c 3 %d\r\n%s\r\n", strlen($failure), $failure),
            sprintf("MSG _INBOX.d 4 %d\r\n%s\r\n", strlen($this->pubAck(3)), $this->pubAck(3)),
            // Purge of the partial NUID (abandonPartialUpload).
            sprintf("MSG _INBOX.e 5 %d\r\n%s\r\n", strlen('{"success":true,"purged":2}'), '{"success":true,"purged":2}'),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $bucket = new ObjectStoreBucket($client, $client->jetStream(), 'assets', 4);

        try {
            $bucket->put('multi.bin', 'abcdefghij')->await();
            self::fail('a failed chunk publish must abort the upload');
        } catch (JetStreamException $e) {
            self::assertStringContainsString('maximum bytes exceeded', $e->getMessage(), 'the ORIGINAL failure must surface, not a cleanup error');
        }

        $writes = implode('', $transport->writes);
        self::assertStringContainsString('$JS.API.STREAM.PURGE.OBJ_assets', $writes, 'the partial chunks must be purged (no meta references the NUID)');
        self::assertStringNotContainsString('PUB $O.assets.M.', $writes);
    }

    /**
     * Verifies a multi-chunk object is downloaded with a single batched pull (not one pull per
     * chunk), reassembled in order, and digest-verified.
     */
    public function testGetDownloadsMultipleChunksInSingleBatch(): void
    {
        $nuid = 'nuidbatch01';
        $chunks = ['abc', 'def', 'ghi'];
        $assembled = implode('', $chunks);
        $meta = $this->metaGetResponse('multi.bin', [
            'nuid' => $nuid,
            'size' => strlen($assembled),
            'chunks' => count($chunks),
            'digest' => $this->digestOf($assembled),
        ]);
        $consumer = '{"stream_name":"OBJ_assets","name":"EPHB","config":{"ack_policy":"explicit"}}';
        $deleteConsumer = '{"success":true}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        // All three chunks arrive on the single fetch-batch inbox (sid 2: mux SUB=1, ephemeral consumer
        // create is a mux request, fetch SUB=2), no per-chunk pull - enqueue on the fetch SUB.
        $transport->enqueueOnWriteContaining = [
            '_INBOX.JS.FETCH' => [
                "MSG _INBOX.JS.FETCH.c 2 3\r\nabc\r\n",
                "MSG _INBOX.JS.FETCH.c 2 3\r\ndef\r\n",
                "MSG _INBOX.JS.FETCH.c 2 3\r\nghi\r\n",
            ],
        ];
        $this->muxReplies($transport, [
            $this->directReplyFromEnvelope($meta, 1),                     // info()
            sprintf("MSG _INBOX.b 2 %d\r\n%s\r\n", strlen($consumer), $consumer),             // create ephemeral consumer
            sprintf("MSG _INBOX.d 4 %d\r\n%s\r\n", strlen($deleteConsumer), $deleteConsumer),  // delete consumer
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $fetched = $client->jetStream()->objectStore('assets')->get('multi.bin')->await();

        self::assertInstanceOf(ObjectData::class, $fetched);
        self::assertSame($assembled, $fetched->data);
        self::assertSame(count($chunks), $fetched->info->chunks);
        self::assertSame($this->digestOf($assembled), $fetched->info->digest);

        $writes = implode('||', $transport->writes);
        // One batched pull request for all chunks (batch == chunk count), not three separate pulls.
        self::assertStringContainsString('"filter_subject":"$O.assets.C.' . $nuid . '"', $writes);
        self::assertSame(1, substr_count($writes, 'PUB $JS.API.CONSUMER.MSG.NEXT.OBJ_assets'));
        self::assertStringContainsString('"batch":3', $writes);
    }

    private const DOWNLOAD_CONSUMER_CREATED = '{"stream_name":"OBJ_assets","name":"EPHDL","config":{"ack_policy":"none"}}';

    /** The refusal of a consumer above the stream's `consumer_limits.inactive_threshold`. */
    private const THRESHOLD_ABOVE_THE_LIMIT = '{"error":{"code":400,"err_code":10153,'
        . '"description":"consumer inactive threshold exceeds system limit of 1m0s"}}';

    /**
     * A connected handle of the bucket `assets` holding `multi.bin` in the chunks "abc", "def" and "ghi", whose
     * CONSUMER.CREATE requests are answered by $createReplies in order, ahead of the reply to CONSUMER.DELETE (#403).
     *
     * @param list<string> $createReplies
     * @return array{transport: FakeTransport, store: ObjectStoreBucket}
     */
    private function storeHoldingThreeChunks(array $createReplies): array
    {
        $meta = $this->metaGetResponse('multi.bin', [
            'nuid' => 'nuiddl',
            'size' => 9,
            'chunks' => 3,
            'digest' => $this->digestOf('abcdefghi'),
        ]);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $transport->enqueueOnWriteContaining = [
            '_INBOX.JS.FETCH' => [
                "MSG _INBOX.JS.FETCH.c 2 3\r\nabc\r\n",
                "MSG _INBOX.JS.FETCH.c 2 3\r\ndef\r\n",
                "MSG _INBOX.JS.FETCH.c 2 3\r\nghi\r\n",
            ],
        ];
        $this->muxReplies($transport, [
            $this->directReplyFromEnvelope($meta, 1), // info()
            ...array_map(
                static fn(string $reply): string => sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($reply), $reply),
                [...$createReplies, '{"success":true}'],
            ),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        return ['transport' => $transport, 'store' => $client->jetStream()->objectStore('assets')];
    }

    /**
     * The configs of the CONSUMER.CREATE requests written, in write order (#403).
     *
     * @return list<array<string,mixed>>
     */
    private static function consumerCreateConfigs(FakeTransport $transport): array
    {
        $written = implode('', $transport->writes);
        preg_match_all('/PUB \$JS\.API\.CONSUMER\.CREATE\.OBJ_assets \S+ (\d+)\r\n/', $written, $heads, PREG_OFFSET_CAPTURE | PREG_SET_ORDER);

        $configs = [];
        foreach ($heads as $head) {
            $payload = substr($written, $head[0][1] + strlen($head[0][0]), (int) $head[1][0]);
            $request = json_decode($payload, true, 16, JSON_THROW_ON_ERROR);
            self::assertIsArray($request);
            self::assertIsArray($request['config'] ?? null);
            /** @var array<string,mixed> $config */
            $config = $request['config'];
            $configs[] = $config;
        }

        return $configs;
    }

    /**
     * Downloads `multi.bin` with get() or getToCallback() and returns the bytes it handed over.
     */
    private static function downloadWith(string $method, ObjectStoreBucket $store): string
    {
        if ($method === 'get') {
            return (string) $store->get('multi.bin')->await()?->data;
        }

        $received = '';
        $store->getToCallback('multi.bin', static function (string $chunk) use (&$received): void {
            $received .= $chunk;
        })->await();

        return $received;
    }

    /** @return iterable<string, array{string}> */
    public static function downloadMethods(): iterable
    {
        yield 'get()' => ['get'];
        yield 'getToCallback()' => ['getToCallback'];
    }

    /**
     * The download consumer asks to be kept for 5 minutes between two pulls (#403): without an inactive_threshold the
     * server deletes it after 5 s, while the callback still handles a batch or the batch is still on the wire.
     */
    #[DataProvider('downloadMethods')]
    public function testADownloadCreatesItsConsumerWithAnInactiveThresholdOfFiveMinutes(string $method): void
    {
        $download = $this->storeHoldingThreeChunks([self::DOWNLOAD_CONSUMER_CREATED]);

        self::assertSame('abcdefghi', self::downloadWith($method, $download['store']));

        $configs = self::consumerCreateConfigs($download['transport']);
        self::assertCount(1, $configs);
        self::assertSame(
            [
                'ack_policy' => 'none',
                'deliver_policy' => 'all',
                'filter_subject' => '$O.assets.C.nuiddl',
                'inactive_threshold' => 300_000_000_000,
            ],
            self::sortedByKey($configs[0]),
        );
    }

    /**
     * A bucket whose stream limits `consumer_limits.inactive_threshold` below 5 minutes refuses that create with
     * err_code 10153 (#403): the same create is sent once more without the threshold, which the server then takes
     * from the stream's limit.
     */
    public function testADownloadWhoseThresholdIsAboveTheStreamsLimitCreatesItsConsumerWithoutOne(): void
    {
        $download = $this->storeHoldingThreeChunks([self::THRESHOLD_ABOVE_THE_LIMIT, self::DOWNLOAD_CONSUMER_CREATED]);

        self::assertSame('abcdefghi', self::downloadWith('get', $download['store']));

        $configs = self::consumerCreateConfigs($download['transport']);
        self::assertCount(2, $configs);
        $expected = $configs[0];
        self::assertArrayHasKey('inactive_threshold', $expected);
        unset($expected['inactive_threshold']);
        self::assertSame(self::sortedByKey($expected), self::sortedByKey($configs[1]));
        self::assertStringContainsString(
            'PUB $JS.API.CONSUMER.DELETE.OBJ_assets.EPHDL ',
            implode('', $download['transport']->writes),
        );
    }

    /**
     * Only err_code 10153 is answered with a second create (#403): another refusal of the same code 400 reaches the
     * caller after one request, although a second create would have been accepted.
     */
    public function testADownloadWhoseConsumerIsRefusedForAnotherReasonSendsOneCreate(): void
    {
        $refused = '{"error":{"code":400,"err_code":10026,"description":"maximum consumers limit reached"}}';
        $download = $this->storeHoldingThreeChunks([$refused, self::DOWNLOAD_CONSUMER_CREATED]);

        try {
            self::downloadWith('get', $download['store']);
            self::fail('Expected a JetStreamException');
        } catch (JetStreamException $e) {
            self::assertSame(10026, $e->getErrCode());
        }

        self::assertCount(1, self::consumerCreateConfigs($download['transport']));
    }

    /** A second refusal reaches the caller: the create without a threshold is not repeated (#403). */
    public function testADownloadWhoseSecondCreateIsRefusedTooSendsNoThird(): void
    {
        $download = $this->storeHoldingThreeChunks(
            [self::THRESHOLD_ABOVE_THE_LIMIT, self::THRESHOLD_ABOVE_THE_LIMIT, self::DOWNLOAD_CONSUMER_CREATED],
        );

        try {
            self::downloadWith('get', $download['store']);
            self::fail('Expected a JetStreamException');
        } catch (JetStreamException $e) {
            self::assertSame(10153, $e->getErrCode());
        }

        self::assertCount(2, self::consumerCreateConfigs($download['transport']));
    }

    /**
     * A connected handle of the bucket `assets` holding `big.bin` in $chunks chunks of one byte each, while its record
     * claims $chunkBytes per chunk: the record's size is not checked against the payload. A pull is answered with the
     * next chunks, as many as its `batch` asks for (#410). Each chunk comes with the `$JS.ACK` reply subject of its
     * delivery: the first chunk has the stream sequence 1.
     *
     * @param list<int> $pulls receives the `batch` of each pull, in order
     * @param array<int,float> $delays the seconds that pull number N (from 1) waits for its answer
     * @param array<int,int> $cutShort pull number N ends after this many chunks, with 409 Leadership Change
     * @param list<int> $refused the pulls that meet no responder: status 503 and no chunk (#436)
     * @param array<int,int> $sentAgain pull number N starts this many chunks back, as a consumer that started again from
     *                                  an older position does (#436)
     * @param bool $withDigest whether the record carries the object's digest
     * @param-out FakeTransport $transport
     */
    private function storeHoldingChunks(
        int $chunks,
        int $chunkBytes,
        array &$pulls,
        array $delays = [],
        array $cutShort = [],
        array $refused = [],
        array $sentAgain = [],
        bool $withDigest = true,
        ?FakeTransport &$transport = null,
    ): ObjectStoreBucket {
        $data = self::oneByteChunks($chunks);
        $meta = $this->metaGetResponse('big.bin', [
            'nuid' => 'nuidbig',
            'size' => $chunks * $chunkBytes,
            'chunks' => $chunks,
            'digest' => $withDigest ? $this->digestOf($data) : '',
        ]);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            $this->directReplyFromEnvelope($meta, 1), // info()
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen(self::DOWNLOAD_CONSUMER_CREATED), self::DOWNLOAD_CONSUMER_CREATED),
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen('{"success":true}'), '{"success":true}'), // CONSUMER.DELETE
        ]);

        $requests = $transport->onWrite;
        self::assertNotNull($requests);
        $sid = 0;
        $sent = 0;
        $deliveries = 0;
        $transport->onWrite = static function (string $bytes) use ($requests, $data, $delays, $cutShort, $refused, $sentAgain, &$pulls, &$sid, &$sent, &$deliveries): array {
            if (preg_match('/^SUB _INBOX\.JS\.FETCH\.\S+ (\d+)\r\n/', $bytes, $subscribed) === 1) {
                $sid = (int) $subscribed[1];

                return [];
            }

            if (preg_match('/^PUB \$JS\.API\.CONSUMER\.MSG\.NEXT\.\S+ \S+ \d+\r\n(\{.*\})\r\n/', $bytes, $published) !== 1) {
                return $requests($bytes);
            }

            /** @var array{batch: int} $pull */
            $pull = json_decode($published[1], true, 16, JSON_THROW_ON_ERROR);
            $pulls[] = $pull['batch'];
            $number = count($pulls);

            if (isset($delays[$number])) {
                delay($delays[$number]);
            }

            if (in_array($number, $refused, true)) {
                $status = "NATS/1.0 503\r\n\r\n";

                return [sprintf("HMSG _INBOX.JS.FETCH.c %d %d %d\r\n%s\r\n", $sid, strlen($status), strlen($status), $status)];
            }

            $sent -= $sentAgain[$number] ?? 0;

            $frames = [];
            foreach (str_split(substr($data, $sent, min($pull['batch'], $cutShort[$number] ?? $pull['batch']))) as $chunk) {
                ++$sent;
                ++$deliveries;
                $frames[] = "MSG _INBOX.JS.FETCH.c {$sid} \$JS.ACK.OBJ_assets.EPHDL.1.{$sent}.{$deliveries}.0.0 1\r\n{$chunk}\r\n";
            }

            if (isset($cutShort[$number])) {
                $status = "NATS/1.0 409 Leadership Change\r\nStatus: 409\r\nDescription: Leadership Change\r\n\r\n";
                $frames[] = sprintf("HMSG _INBOX.JS.FETCH.c %d %d %d\r\n%s\r\n", $sid, strlen($status), strlen($status), $status);
            }

            return $frames;
        };

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        return $client->jetStream()->objectStore('assets');
    }

    /** The content of an object of $chunks chunks of one byte each, so that a chunk out of place shows. */
    private static function oneByteChunks(int $chunks): string
    {
        return substr(str_repeat('abcdefghijklmnopqrstuvwxyz', intdiv($chunks, 26) + 1), 0, $chunks);
    }

    /** @return iterable<string, array{int, int, list<int>}> */
    public static function downloadPullSizes(): iterable
    {
        yield '200 chunks of 128 KiB' => [200, 131_072, [4, 8, 16, 32, 64, 64, 12]];
        yield '10 chunks of 512 KiB' => [10, 524_288, [1, 2, 4, 3]];
        yield '3 chunks of 1 MiB' => [3, 1_048_576, [1, 2]];
        yield '100 chunks of 64 bytes' => [100, 64, [64, 36]];
        yield '70 chunks of a record with size 0' => [70, 0, [64, 6]];
    }

    /**
     * The first pull asks for about 512 KiB, and on a fast link each later one asks for twice as many chunks, up to 64
     * (#410).
     *
     * @param list<int> $expected
     */
    #[DataProvider('downloadPullSizes')]
    public function testADownloadStartsWithASmallPullAndDoublesItOnAFastLink(int $chunks, int $chunkBytes, array $expected): void
    {
        $pulls = [];
        $store = $this->storeHoldingChunks($chunks, $chunkBytes, $pulls);

        self::assertSame(self::oneByteChunks($chunks), $store->get('big.bin')->await()?->data);
        self::assertSame($expected, $pulls);
    }

    /** 4 chunks that take 1.2 s to arrive bring 6 in the 2 s a pull aims at, not twice the 4 (#410). */
    public function testADownloadAsksForLessWhenABatchArrivesSlowly(): void
    {
        $pulls = [];
        $store = $this->storeHoldingChunks(20, 131_072, $pulls, delays: [1 => 1.2]);

        self::assertSame(self::oneByteChunks(20), $store->get('big.bin')->await()?->data);
        self::assertSame(4, $pulls[0]);
        // "At most": a loaded machine adds to the 1.2 s.
        self::assertLessThanOrEqual(6, $pulls[1]);
    }

    /**
     * Only the pull is timed: how long the chunk callback takes says nothing about the link. The object is long enough
     * for a third pull of its full size: that one shows that each pull has a clock of its own (#410).
     */
    public function testASlowChunkCallbackDoesNotShrinkTheNextPull(): void
    {
        $pulls = [];
        $store = $this->storeHoldingChunks(40, 131_072, $pulls);

        $received = '';
        $store->getToCallback('big.bin', static function (string $chunk) use (&$received): void {
            if ($received === '') {
                delay(1.2);
            }

            $received .= $chunk;
        })->await();

        self::assertSame(self::oneByteChunks(40), $received);
        self::assertSame([4, 8, 16, 12], $pulls);
    }

    /**
     * The server can end a pull early and lose nothing: the next pull asks for the rest, sized from what the cut one
     * asked for, not from what it delivered (#410).
     */
    public function testADownloadPullsTheRestAfterTheServerCutsAPullShort(): void
    {
        $pulls = [];
        $store = $this->storeHoldingChunks(20, 131_072, $pulls, cutShort: [2 => 3]);

        self::assertSame(self::oneByteChunks(20), $store->get('big.bin')->await()?->data);
        self::assertSame([4, 8, 13], $pulls);
    }

    /**
     * On a cluster, a pull can meet no responder for the consumer that was just made (#436). It is sent again, ten times
     * in all. Each attempt is timed on its own: the pauses say nothing about the link, so the pull after the served one
     * asks for twice as much.
     */
    public function testADownloadSendsARefusedPullAgainUntilItIsServed(): void
    {
        $pulls = [];
        $store = $this->storeHoldingChunks(20, 131_072, $pulls, refused: range(1, 9));

        self::assertSame(self::oneByteChunks(20), $store->get('big.bin')->await()?->data);
        self::assertSame([...array_fill(0, 10, 4), 8, 8], $pulls);
    }

    /** @return iterable<string, array{int, list<int>}> the first refused pull, the pulls that are sent */
    public static function refusedDownloadPulls(): iterable
    {
        yield 'from the first pull' => [1, array_fill(0, 10, 4)];
        yield 'from the second pull, after a served one' => [2, [4, ...array_fill(0, 10, 8)]];
    }

    /**
     * The tenth 503 in a row reaches the caller, after 1.35 s of pauses, and the consumer is deleted (#436). More pulls
     * are refused than the download may send.
     *
     * @param list<int> $expected
     */
    #[DataProvider('refusedDownloadPulls')]
    public function testADownloadWhosePullIsRefusedTenTimesFailsWithThe503(int $firstRefused, array $expected): void
    {
        $pulls = [];
        $transport = null;
        $store = $this->storeHoldingChunks(20, 131_072, $pulls, refused: range($firstRefused, $firstRefused + 19), transport: $transport);
        $startedAt = hrtime(true);

        try {
            $store->get('big.bin')->await();
            self::fail('Expected a JetStreamException');
        } catch (JetStreamException $e) {
            self::assertSame(503, $e->getCode());
        }

        // Only a lower bound: a loaded machine makes it longer.
        self::assertGreaterThanOrEqual(1.2, (hrtime(true) - $startedAt) / 1e9);
        self::assertSame($expected, $pulls);
        self::assertSame(1, substr_count(implode('', $transport->writes), 'PUB $JS.API.CONSUMER.DELETE.OBJ_assets.EPHDL '));
    }

    /** The attempts are counted for each pull: ten refusals in all, five before and five after a served pull (#436). */
    public function testADownloadCountsTheRefusalsAnewAfterAServedPull(): void
    {
        $pulls = [];
        $store = $this->storeHoldingChunks(20, 131_072, $pulls, refused: [...range(1, 5), ...range(7, 11)]);

        self::assertSame(self::oneByteChunks(20), $store->get('big.bin')->await()?->data);
        self::assertSame([...array_fill(0, 6, 4), ...array_fill(0, 7, 8)], $pulls);
    }

    /**
     * A consumer that started again from an older position sends chunks a second time, as after its server was killed
     * (#436). Each chunk reaches the callback once, told by its stream sequence, and the next pull asks for what is still
     * missing. The record has no digest, so nothing else would notice a chunk handed over twice.
     */
    public function testADownloadHandsAChunkThatIsSentAgainToTheCallbackOnce(): void
    {
        $pulls = [];
        $store = $this->storeHoldingChunks(20, 131_072, $pulls, refused: [2], sentAgain: [3 => 2], withDigest: false);

        $received = [];
        $store->getToCallback('big.bin', static function (string $chunk) use (&$received): void {
            $received[] = $chunk;
        })->await();

        self::assertSame(str_split(self::oneByteChunks(20)), $received);
        self::assertSame([4, 8, 8, 10], $pulls);
    }

    /** @return iterable<string, array{int, int, int}> batch, nanoseconds, the next batch */
    public static function nextDownloadBatchSizes(): iterable
    {
        yield 'twice the batch on a fast link' => [4, 1_000, 8];
        yield 'no more than 64 after 40' => [40, 1_000, 64];
        yield 'no more than 64 after 64' => [64, 1_000, 64];
        yield '8 in 1 s' => [8, 1_000_000_000, 16];
        yield '8 in 2 s' => [8, 2_000_000_000, 8];
        yield '8 in 4 s' => [8, 4_000_000_000, 4];
        yield 'at least one' => [1, 11_000_000_000, 1];
        yield 'no time measured' => [4, 0, 8];
    }

    /** The next pull asks for what the last one's speed brings in 2 s: at most twice the batch and 64, at least 1 (#410). */
    #[DataProvider('nextDownloadBatchSizes')]
    public function testTheNextDownloadBatchFollowsTheSpeedOfTheLastOne(int $batch, int $elapsedNs, int $expected): void
    {
        self::assertSame($expected, DownloadBatchSize::next($batch, $elapsedNs));
    }

    /**
     * Verifies list() rethrows a non-404 error raised while reading a meta record.
     */
    public function testListRethrowsNonNotFoundError(): void
    {
        $streamInfo = (string) json_encode([
            'state' => ['subjects' => ['$O.assets.M.' . $this->encodeName('doc.txt') => 1]],
        ], JSON_THROW_ON_ERROR);

        // A server without batched Direct Get (2.10): it answers the batched multi_last request 408 Empty Request
        // (ServerWithoutBatchedDirectGet below), and list() takes the per-subject fan-out this test scripts (#272).
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.10.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($streamInfo), $streamInfo),  // metaSubjects() page 1
            sprintf("MSG _INBOX.b 2 %d\r\n%s\r\n", strlen('{"state":{"subjects":{}}}'), '{"state":{"subjects":{}}}'), // terminator page
            $this->directStatusReply(3, 500, 'boom'),                                 // Direct Get -> non-404 error
        ]);
        ServerWithoutBatchedDirectGet::install($transport);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('boom');
        $client->jetStream()->objectStore('assets')->list()->await();
    }

    /**
     * Verifies list() surfaces an error from the meta-subject enumeration request.
     */
    public function testListThrowsWhenSubjectEnumerationFails(): void
    {
        $error = '{"error":{"code":500,"description":"info failed"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($error), $error),  // metaSubjects() -> error
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('info failed');
        $client->jetStream()->objectStore('assets')->list()->await();
    }

    /**
     * A STREAM.INFO subjects page of list() nothing answers (status 503, no responders) fails with
     * JetStreamException(503), as every JetStream path reports no responders (#161). It used to let the connection's
     * bare NatsException through.
     */
    public function testListReportsNoRespondersToItsSubjectEnumerationAsAJetStreamException(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            $this->directStatusReply(1, 503, 'No Responders'),  // metaSubjects() STREAM.INFO -> no responders
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionCode(503);
        $this->expectExceptionMessage('No JetStream responder for subject $JS.API.STREAM.INFO.OBJ_assets');
        $client->jetStream()->objectStore('assets')->list()->await();
    }

    /**
     * The STREAM.MSG.GET fallback of info() nothing answers fails with JetStreamException(503) (#161), not with the
     * connection's bare NatsException.
     */
    public function testInfoFallbackReportsNoRespondersAsAJetStreamException(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            $this->directStatusReply(1, 503, 'No Responders'),  // Direct Get -> 503 fallback trigger
            $this->directStatusReply(2, 503, 'No Responders'),  // STREAM.MSG.GET -> no responders
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionCode(503);
        $this->expectExceptionMessage('No JetStream responder for subject $JS.API.STREAM.MSG.GET.OBJ_assets');
        $client->jetStream()->objectStore('assets')->info('doc.txt')->await();
    }

    /**
     * Verifies delete() still succeeds when the best-effort chunk purge fails.
     */
    public function testDeleteToleratesPurgeFailure(): void
    {
        $meta = $this->metaGetResponse('logo.txt', ['nuid' => 'delnuidfail', 'size' => 3, 'chunks' => 1, 'digest' => $this->digestOf('old')]);
        $purgeError = '{"error":{"code":500,"description":"purge failed"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        // delete() awaits the lookup before it publishes the tombstone (#325), then purges - so the mux
        // replies arrive lookup, tombstone-ack, purge (FIFO by write order).
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($meta), $meta),                       // existing-object lookup
            sprintf("MSG _INBOX.b 2 %d\r\n%s\r\n", strlen($this->pubAck(7)), $this->pubAck(7)),  // tombstone ack
            sprintf("MSG _INBOX.c 3 %d\r\n%s\r\n", strlen($purgeError), $purgeError),            // purge -> error (swallowed)
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $deleted = $client->jetStream()->objectStore('assets')->delete('logo.txt')->await();

        self::assertTrue($deleted->deleted);
        // The purge was made and failed: a script in the wrong order would skip it and pass anyway.
        self::assertStringContainsString('$O.assets.C.delnuidfail', implode('', $transport->writes));
    }

    /**
     * Verifies list() skips a meta subject whose record is no longer present (404).
     */
    public function testListSkipsNotFoundSubject(): void
    {
        $streamInfo = (string) json_encode([
            'state' => ['subjects' => [
                '$O.assets.M.' . $this->encodeName('gone.txt') => 1,
                '$O.assets.M.' . $this->encodeName('logo.txt') => 1,
            ]],
        ], JSON_THROW_ON_ERROR);
        // A server without batched Direct Get (2.10): it answers the batched multi_last request 408 Empty Request
        // (ServerWithoutBatchedDirectGet below), and list() takes the per-subject fan-out this test scripts (#272).
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.10.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($streamInfo), $streamInfo), // metaSubjects() page 1
            sprintf("MSG _INBOX.b 2 %d\r\n%s\r\n", strlen('{"state":{"subjects":{}}}'), '{"state":{"subjects":{}}}'), // terminator page
            $this->directStatusReply(3, 404, 'message not found'),                    // gone.txt -> 404 (skipped)
            $this->directMetaReply('logo.txt', ['nuid' => 'n1', 'size' => 5, 'chunks' => 1, 'digest' => $this->digestOf('hello')], 4), // logo.txt -> present
        ]);
        ServerWithoutBatchedDirectGet::install($transport);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $objects = $client->jetStream()->objectStore('assets')->list()->await();

        self::assertCount(1, $objects);
        self::assertSame('logo.txt', $objects[0]->name);
    }

    /**
     * Verifies delete() proceeds when the previous-metadata lookup fails with a non-404 error.
     */
    public function testDeleteToleratesMissingPreviousMetadata(): void
    {
        $lookupError = '{"error":{"code":500,"description":"lookup failed"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($lookupError), $lookupError),               // lookup -> 500 swallowed
            sprintf("MSG _INBOX.b 2 %d\r\n%s\r\n", strlen($this->pubAck(7)), $this->pubAck(7)),        // tombstone ack
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $deleted = $client->jetStream()->objectStore('assets')->delete('logo.txt')->await();

        self::assertTrue($deleted->deleted);
    }

    /**
     * Verifies delete() surfaces an error when the metadata (tombstone) publish is rejected.
     */
    public function testDeleteThrowsWhenMetadataPublishFails(): void
    {
        $publishError = '{"error":{"code":400,"description":"publish rejected"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($this->notFound()), $this->notFound()),    // lookup -> 404
            sprintf("MSG _INBOX.b 2 %d\r\n%s\r\n", strlen($publishError), $publishError),            // tombstone publish -> error
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('publish rejected');
        $client->jetStream()->objectStore('assets')->delete('logo.txt')->await();
    }

    /**
     * Verifies a pull timeout (408) during download stops the loop and fails the completeness gate
     * (fewer chunks received than the metadata declares), rather than returning a truncated object.
     */
    public function testGetStopsOnPullTimeoutAndFailsCompleteness(): void
    {
        $meta = $this->metaGetResponse('doc.txt', ['nuid' => 'nuidto01', 'size' => 5, 'chunks' => 2, 'digest' => $this->digestOf('hello')]);
        $consumer = '{"stream_name":"OBJ_assets","name":"EPHTO","config":{"ack_policy":"none"}}';
        $deleteConsumer = '{"success":true}';
        $status = "NATS/1.0 408 Request Timeout\r\nStatus: 408\r\nDescription: Request Timeout\r\n\r\n";
        $hb = strlen($status);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        // The 408 pull-timeout status arrives on the fetch inbox (sid 2), not the mux inbox.
        $transport->enqueueOnWriteContaining = [
            '_INBOX.JS.FETCH' => [
                sprintf("HMSG _INBOX.JS.FETCH.c 2 %d %d\r\n%s\r\n", $hb, $hb, $status), // pull -> 408 (break)
            ],
        ];
        $this->muxReplies($transport, [
            $this->directReplyFromEnvelope($meta, 1),                          // info()
            sprintf("MSG _INBOX.b 2 %d\r\n%s\r\n", strlen($consumer), $consumer),                  // create consumer
            sprintf("MSG _INBOX.d 4 %d\r\n%s\r\n", strlen($deleteConsumer), $deleteConsumer),       // delete consumer
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Incomplete object download');
        $client->jetStream()->objectStore('assets')->get('doc.txt')->await();
    }

    /**
     * Verifies the completeness gate is digest-independent: a truncated download of an object whose
     * metadata has no digest (e.g. written by another client) still fails instead of returning a
     * partial payload.
     */
    public function testGetFailsTruncatedDownloadEvenWithoutDigest(): void
    {
        $meta = $this->metaGetResponse('doc.txt', ['nuid' => 'nuidnd01', 'size' => 6, 'chunks' => 2, 'digest' => '']);
        $consumer = '{"stream_name":"OBJ_assets","name":"EPHND","config":{"ack_policy":"none"}}';
        $deleteConsumer = '{"success":true}';
        $status = "NATS/1.0 408 Request Timeout\r\nStatus: 408\r\nDescription: Request Timeout\r\n\r\n";
        $hb = strlen($status);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        // The 408 pull-timeout status arrives on the fetch inbox (sid 2), not the mux inbox.
        $transport->enqueueOnWriteContaining = [
            '_INBOX.JS.FETCH' => [
                sprintf("HMSG _INBOX.JS.FETCH.c 2 %d %d\r\n%s\r\n", $hb, $hb, $status), // pull -> 408, 0 of 2 chunks
            ],
        ];
        $this->muxReplies($transport, [
            $this->directReplyFromEnvelope($meta, 1),                          // info() (chunks=2, no digest)
            sprintf("MSG _INBOX.b 2 %d\r\n%s\r\n", strlen($consumer), $consumer),                  // create consumer
            sprintf("MSG _INBOX.d 4 %d\r\n%s\r\n", strlen($deleteConsumer), $deleteConsumer),       // delete consumer
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        // No digest to verify against, but the chunk-count gate still rejects the short read.
        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Incomplete object download');
        $client->jetStream()->objectStore('assets')->get('doc.txt')->await();
    }

    /**
     * Verifies a non-timeout pull error during download is propagated rather than swallowed.
     */
    public function testGetRethrowsNonTimeoutPullError(): void
    {
        $meta = $this->metaGetResponse('doc.txt', ['nuid' => 'nuiderr01', 'size' => 5, 'chunks' => 2, 'digest' => $this->digestOf('hello')]);
        $consumer = '{"stream_name":"OBJ_assets","name":"EPHERR","config":{"ack_policy":"explicit"}}';
        $deleteConsumer = '{"success":true}';
        $status = "NATS/1.0 409 Consumer Deleted\r\nStatus: 409\r\nDescription: Consumer Deleted\r\n\r\n";
        $hb = strlen($status);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        // The 409 pull status arrives on the fetch inbox (sid 2), not the mux inbox.
        $transport->enqueueOnWriteContaining = [
            '_INBOX.JS.FETCH' => [
                sprintf("HMSG _INBOX.JS.FETCH.c 2 %d %d\r\n%s\r\n", $hb, $hb, $status), // pull -> 409 (rethrow)
            ],
        ];
        $this->muxReplies($transport, [
            $this->directReplyFromEnvelope($meta, 1),
            sprintf("MSG _INBOX.b 2 %d\r\n%s\r\n", strlen($consumer), $consumer),
            sprintf("MSG _INBOX.d 4 %d\r\n%s\r\n", strlen($deleteConsumer), $deleteConsumer),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('status 409');
        $client->jetStream()->objectStore('assets')->get('doc.txt')->await();
    }

    /**
     * get() returns null when info() finds no object (Direct Get returns 404).
     */
    public function testGetReturnsNullWhenObjectNotFound(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            $this->directStatusReply(1, 404, 'Message Not Found'), // info() -> 404
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $result = $client->jetStream()->objectStore('assets')->get('missing.txt')->await();

        self::assertNull($result);
    }

    /**
     * get() returns null for a deleted (tombstoned) object.
     */
    public function testGetReturnsNullForDeletedObject(): void
    {
        $meta = $this->metaGetResponse('gone.txt', ['nuid' => '', 'size' => 0, 'chunks' => 0, 'digest' => '', 'deleted' => true]);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            $this->directReplyFromEnvelope($meta, 1), // info() -> deleted tombstone
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $result = $client->jetStream()->objectStore('assets')->get('gone.txt')->await();

        self::assertNull($result);
    }

    /**
     * get() throws after too many link hops (MAX_LINK_HOPS = 8, so depth 9 triggers).
     * We chain 9 self-referential links; on the 9th recursion depth > 8 and the exception is thrown.
     */
    public function testGetThrowsOnTooManyLinkHops(): void
    {
        // Build 9 link meta replies all pointing at the same name "loop.txt" to force a cycle.
        // The first info() call returns a link, which recursively calls getInternal with depth+1.
        // At depth > MAX_LINK_HOPS (8) the exception fires.
        $linkMeta = ['options' => ['link' => ['bucket' => 'assets', 'name' => 'loop.txt']]];

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        // MAX_LINK_HOPS = 8; we need 9 info() replies (depth 0..8) before the 9th depth check fires.
        // Each info() is a sequential Direct Get mux request, so the replies are FIFO by hop depth.
        $frames = [];
        for ($i = 1; $i <= 9; $i++) {
            $frames[] = $this->directMetaReply('loop.txt', $linkMeta, $i);
        }
        $this->muxReplies($transport, $frames);
        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Too many Object Store link hops');
        $client->jetStream()->objectStore('assets')->get('loop.txt')->await();
    }

    /**
     * get() throws when a bucket link is followed (link has no 'name' key).
     */
    public function testGetThrowsOnBucketLink(): void
    {
        // A bucket link has options.link = {bucket: 'other'} - no 'name' key.
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            $this->directMetaReply('bucket-link', ['options' => ['link' => ['bucket' => 'other-bucket']]], 1),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('it points to a bucket, not an object');
        $client->jetStream()->objectStore('assets')->get('bucket-link')->await();
    }

    /**
     * getToCallback() throws after too many link hops.
     */
    public function testGetToCallbackThrowsOnTooManyLinkHops(): void
    {
        $linkMeta = ['options' => ['link' => ['bucket' => 'assets', 'name' => 'loop.txt']]];

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $frames = [];
        for ($i = 1; $i <= 9; $i++) {
            $frames[] = $this->directMetaReply('loop.txt', $linkMeta, $i);
        }
        $this->muxReplies($transport, $frames);
        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Too many Object Store link hops');
        $client->jetStream()->objectStore('assets')->getToCallback('loop.txt', static function (string $c): void {})->await();
    }

    /**
     * getToCallback() returns null when object is not found.
     */
    public function testGetToCallbackReturnsNullWhenNotFound(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            $this->directStatusReply(1, 404, 'Message Not Found'),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $called = false;
        $result = $client->jetStream()->objectStore('assets')->getToCallback(
            'missing.txt',
            static function (string $chunk) use (&$called): void {
                $called = true;
            },
        )->await();

        self::assertNull($result);
        self::assertFalse($called);
    }

    /**
     * getToCallback() follows an object link and streams the target's content.
     */
    public function testGetToCallbackFollowsObjectLink(): void
    {
        $nuid = 'nuidcblink1';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            // info('shortcut') -> link pointing at doc.txt in same bucket
            $this->directMetaReply('shortcut', ['options' => ['link' => ['bucket' => 'assets', 'name' => 'doc.txt']]], 1),
            // info('doc.txt') -> real object
            $this->directMetaReply('doc.txt', ['nuid' => $nuid, 'size' => 5, 'chunks' => 1, 'digest' => $this->digestOf('hello')], 2),
            // single-chunk Direct Get on the NUID subject
            $this->directChunkReply($nuid, 'hello', 3),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $captured = '';
        $info = $client->jetStream()->objectStore('assets')->getToCallback(
            'shortcut',
            static function (string $chunk) use (&$captured): void {
                $captured .= $chunk;
            },
        )->await();

        self::assertSame('hello', $captured);
        self::assertNotNull($info);
        self::assertSame('doc.txt', $info->name);
    }

    /**
     * streamChunks single-chunk path throws "Incomplete object download" on 404.
     */
    public function testGetSingleChunkThrowsIncompleteDownloadOnNotFound(): void
    {
        $nuid = 'nuidsingle04';
        $meta = $this->metaGetResponse('doc.txt', [
            'nuid' => $nuid,
            'size' => 5,
            'chunks' => 1,
            'digest' => $this->digestOf('hello'),
        ]);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            $this->directReplyFromEnvelope($meta, 1),          // info() Direct Get
            $this->directStatusReply(2, 404, 'Not Found'),     // single-chunk Direct Get -> 404
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Incomplete object download: expected 1 chunks, received 0');
        $client->jetStream()->objectStore('assets')->get('doc.txt')->await();
    }

    /**
     * streamChunks single-chunk path rethrows non-404, non-503 Direct Get errors.
     */
    public function testGetSingleChunkRethrowsNonNotFoundNonUnavailableError(): void
    {
        $nuid = 'nuidsingle05';
        $meta = $this->metaGetResponse('doc.txt', [
            'nuid' => $nuid,
            'size' => 5,
            'chunks' => 1,
            'digest' => $this->digestOf('hello'),
        ]);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            $this->directReplyFromEnvelope($meta, 1),          // info() Direct Get
            $this->directStatusReply(2, 500, 'Stream Error Occurred'), // single-chunk Direct Get -> 500 (rethrow)
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Stream Error Occurred');
        $client->jetStream()->objectStore('assets')->get('doc.txt')->await();
    }

    /**
     * streamChunks() 503 fall-through: single-chunk object, Direct Get returns 503 -> falls through to
     * the ephemeral consumer path and successfully downloads the chunk.
     */
    public function testGetSingleChunkFallsThrough503ToEphemeralConsumer(): void
    {
        $nuid = 'nuidsingle06';
        $meta = $this->metaGetResponse('doc.txt', [
            'nuid' => $nuid,
            'size' => 5,
            'chunks' => 1,
            'digest' => $this->digestOf('hello'),
        ]);
        $consumer = '{"stream_name":"OBJ_assets","name":"EPHSINGLE","config":{"ack_policy":"none"}}';
        $deleteConsumer = '{"success":true}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        // The lone chunk arrives on the fetch inbox after the 503 fall-through (sid 2: mux SUB=1, the
        // info + single-chunk Direct Get + CONSUMER.CREATE are mux requests, fetch SUB=2).
        $transport->enqueueOnWriteContaining = [
            '_INBOX.JS.FETCH' => [
                "MSG _INBOX.JS.FETCH.c 2 5\r\nhello\r\n", // chunk delivered via pull
            ],
        ];
        $this->muxReplies($transport, [
            $this->directReplyFromEnvelope($meta, 1),                                                          // info() Direct Get
            $this->directStatusReply(2, 503, 'No Responders'),                                                 // single-chunk Direct Get -> 503 (fall-through)
            sprintf("MSG _INBOX.b 3 %d\r\n%s\r\n", strlen($consumer), $consumer),                            // create ephemeral consumer
            sprintf("MSG _INBOX.d 5 %d\r\n%s\r\n", strlen($deleteConsumer), $deleteConsumer),                 // delete consumer
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $fetched = $client->jetStream()->objectStore('assets')->get('doc.txt')->await();

        self::assertInstanceOf(\IDCT\NATS\JetStream\ObjectStore\ObjectData::class, $fetched);
        self::assertSame('hello', $fetched->data);
    }

    /**
     * verifyDigest returns early (no throw) when the object's stored digest is empty.
     * The downloaded content digest does not match what was stored (but stored is ''), so no throw.
     */
    public function testGetSucceedsWhenStoredDigestIsEmpty(): void
    {
        $nuid = 'nuidnodigest';
        $meta = $this->metaGetResponse('doc.txt', [
            'nuid' => $nuid,
            'size' => 5,
            'chunks' => 1,
            'digest' => '', // empty -> verifyDigest returns early, no check performed
        ]);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            $this->directReplyFromEnvelope($meta, 1),
            $this->directChunkReply($nuid, 'hello', 2),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        // No digest to check -> must succeed even though digest field is empty.
        $fetched = $client->jetStream()->objectStore('assets')->get('doc.txt')->await();

        self::assertInstanceOf(\IDCT\NATS\JetStream\ObjectStore\ObjectData::class, $fetched);
        self::assertSame('hello', $fetched->data);
    }

    /**
     * decodeDigest returns null for a non-"SHA-256=" prefixed digest, causing verifyDigest
     * to throw a mismatch exception even though the bytes match.
     */
    public function testGetThrowsOnUnknownDigestPrefix(): void
    {
        $nuid = 'nuidbadpfx01';
        // Store a digest with an unrecognised prefix - decodeDigest() returns null for both sides,
        // and verifyDigest throws because $expected === null.
        $badDigest = 'MD5=abc123'; // not SHA-256 prefixed
        $meta = $this->metaGetResponse('doc.txt', [
            'nuid' => $nuid,
            'size' => 5,
            'chunks' => 1,
            'digest' => $badDigest,
        ]);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            $this->directReplyFromEnvelope($meta, 1),
            $this->directChunkReply($nuid, 'hello', 2),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Object digest mismatch');
        $client->jetStream()->objectStore('assets')->get('doc.txt')->await();
    }

    /**
     * info() rethrows non-404, non-503 errors from Direct Get.
     */
    public function testInfoRethrowsNonNotFoundNonUnavailableError(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            $this->directStatusReply(1, 500, 'Downstream Error'),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Downstream Error');
        $client->jetStream()->objectStore('assets')->info('doc.txt')->await();
    }

    /**
     * info() returns null when the Direct Get body is not valid JSON.
     */
    public function testInfoReturnsNullWhenPayloadIsNotJson(): void
    {
        // Build a Direct-Get-style HMSG reply whose body is not valid JSON.
        $hdrs = "NATS/1.0\r\nNats-Stream: OBJ_assets\r\nNats-Sequence: 3\r\n\r\n";
        $h = strlen($hdrs);
        $body = 'NOT_JSON';
        $frame = sprintf("HMSG _INBOX.x 1 %d %d\r\n%s%s\r\n", $h, $h + strlen($body), $hdrs, $body);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            $frame,
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $result = $client->jetStream()->objectStore('assets')->info('doc.txt')->await();

        self::assertNull($result);
    }

    /**
     * fetchInfo (used as info() fallback via 503) rethrows a non-404 error when
     * swallowErrors=false (i.e. when called from the 503 fallback path in info()).
     */
    public function testInfoFallbackRethrowsNon404Error(): void
    {
        // Direct Get returns 503 -> falls back to STREAM.MSG.GET; that returns a 500 error -> thrown.
        $msgGetError = '{"error":{"code":500,"description":"stream error"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            $this->directStatusReply(1, 503, 'No Responders'),                                      // Direct Get -> 503
            sprintf("MSG _INBOX.y 2 %d\r\n%s\r\n", strlen($msgGetError), $msgGetError),              // STREAM.MSG.GET -> 500
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('stream error');
        $client->jetStream()->objectStore('assets')->info('doc.txt')->await();
    }

    /**
     * info()'s STREAM.MSG.GET fallback fails when the store's stream does not exist (#303), instead
     * of reading the server's 404 "stream not found" (err_code 10059) as a missing object.
     */
    public function testInfoFallbackFailsWhenTheStoreDoesNotExist(): void
    {
        $reply = '{"type":"io.nats.jetstream.api.v1.stream_msg_get_response","error":{"code":404,"err_code":10059,"description":"stream not found"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            $this->directStatusReply(1, 503, 'No Responders'),
            sprintf("MSG _INBOX.y 2 %d\r\n%s\r\n", strlen($reply), $reply),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        try {
            $client->jetStream()->objectStore('assets')->info('doc.txt')->await();
            self::fail('a store whose stream does not exist must fail');
        } catch (JetStreamException $e) {
            self::assertSame(404, $e->getCode(), $e->getMessage());
            self::assertSame(10059, $e->getErrCode(), $e->getMessage());
            self::assertSame('stream not found', $e->getMessage());
        }
    }

    /**
     * info()'s STREAM.MSG.GET fallback still returns null for the server's other 404, "no message
     * found" (err_code 10037), a real server's reply for a missing object.
     */
    public function testInfoFallbackReturnsNullOnNoMessageFound(): void
    {
        $reply = '{"type":"io.nats.jetstream.api.v1.stream_msg_get_response","error":{"code":404,"err_code":10037,"description":"no message found"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            $this->directStatusReply(1, 503, 'No Responders'),
            sprintf("MSG _INBOX.y 2 %d\r\n%s\r\n", strlen($reply), $reply),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $result = $client->jetStream()->objectStore('assets')->info('doc.txt')->await();

        self::assertNull($result);
    }

    /**
     * get() fails the same way through info()'s fallback (#303) when the store's stream does not
     * exist.
     */
    public function testGetFailsWhenTheStoreDoesNotExist(): void
    {
        $reply = '{"type":"io.nats.jetstream.api.v1.stream_msg_get_response","error":{"code":404,"err_code":10059,"description":"stream not found"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            $this->directStatusReply(1, 503, 'No Responders'),
            sprintf("MSG _INBOX.y 2 %d\r\n%s\r\n", strlen($reply), $reply),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        try {
            $client->jetStream()->objectStore('assets')->get('doc.txt')->await();
            self::fail('a store whose stream does not exist must fail');
        } catch (JetStreamException $e) {
            self::assertSame(404, $e->getCode(), $e->getMessage());
            self::assertSame(10059, $e->getErrCode(), $e->getMessage());
            self::assertSame('stream not found', $e->getMessage());
        }
    }

    /**
     * get() returns null for the 404 "no message found" through info()'s fallback.
     */
    public function testGetReturnsNullOnNoMessageFound(): void
    {
        $reply = '{"type":"io.nats.jetstream.api.v1.stream_msg_get_response","error":{"code":404,"err_code":10037,"description":"no message found"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            $this->directStatusReply(1, 503, 'No Responders'),
            sprintf("MSG _INBOX.y 2 %d\r\n%s\r\n", strlen($reply), $reply),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $result = $client->jetStream()->objectStore('assets')->get('doc.txt')->await();

        self::assertNull($result);
    }

    /**
     * fetchInfo returns null when decodeMetadataFromApiMessage returns null (empty data field).
     * Triggered via info() 503 fallback -> fetchInfo(name, false); response has no 'data' key.
     */
    public function testInfoFallbackReturnsNullWhenMessageDataIsEmpty(): void
    {
        // Direct Get -> 503; STREAM.MSG.GET returns a message with empty 'data' field.
        $msgGetNoData = '{"message":{"subject":"$O.assets.M.doc","seq":5}}'; // no 'data' key

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            $this->directStatusReply(1, 503, 'No Responders'),
            sprintf("MSG _INBOX.y 2 %d\r\n%s\r\n", strlen($msgGetNoData), $msgGetNoData),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $result = $client->jetStream()->objectStore('assets')->info('doc.txt')->await();

        self::assertNull($result);
    }

    /**
     * updateMeta() throws 404 when the object is deleted (tombstoned).
     */
    public function testUpdateMetaThrowsWhenObjectIsDeleted(): void
    {
        $meta = $this->metaGetResponse('gone.txt', ['nuid' => '', 'size' => 0, 'chunks' => 0, 'digest' => '', 'deleted' => true]);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            $this->jsonReply($meta), // the leader: deleted tombstone
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Object not found: gone.txt');
        $client->jetStream()->objectStore('assets')->updateMeta('gone.txt')->await();
    }

    /**
     * updateMeta() throws 404 when the object does not exist at all.
     */
    public function testUpdateMetaThrowsWhenObjectNotFound(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            $this->jsonReply($this->notFound()), // the leader -> 404
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Object not found: missing.txt');
        $client->jetStream()->objectStore('assets')->updateMeta('missing.txt')->await();
    }

    /**
     * updateMeta() throws when renaming onto an existing non-deleted object.
     */
    public function testUpdateMetaThrowsWhenRenameTargetExists(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            // logo.txt at the leader -> found
            $this->jsonReply($this->metaGetResponse('logo.txt', ['nuid' => 'n1', 'size' => 3, 'chunks' => 1, 'digest' => $this->digestOf('old')])),
            // brand.txt clash check -> found and not deleted
            $this->jsonReply($this->metaGetResponse('brand.txt', ['nuid' => 'n2', 'size' => 5, 'chunks' => 1, 'digest' => $this->digestOf('hello')])),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Cannot rename to an existing object: brand.txt');
        $client->jetStream()->objectStore('assets')->updateMeta('logo.txt', 'brand.txt')->await();
    }

    /**
     * list() returns an empty array when there are no meta subjects in the bucket.
     */
    public function testListReturnsEmptyArrayWhenBucketIsEmpty(): void
    {
        // metaSubjects() returns [] when subjects map is empty.
        $emptyStreamInfo = '{"state":{"subjects":{}}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($emptyStreamInfo), $emptyStreamInfo),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $result = $client->jetStream()->objectStore('assets')->list()->await();

        self::assertSame([], $result);
    }

    /**
     * list() skips a meta subject whose Direct Get reply body is not valid JSON.
     */
    public function testListSkipsSubjectWithNonJsonBody(): void
    {
        $enc = $this->encodeName('corrupt.txt');
        $streamInfo = (string) json_encode([
            'state' => ['subjects' => [
                '$O.assets.M.' . $enc => 1,
                '$O.assets.M.' . $this->encodeName('good.txt') => 1,
            ]],
        ], JSON_THROW_ON_ERROR);
        $emptyPage = '{"state":{"subjects":{}}}';

        // Build a Direct Get reply with a non-JSON body for corrupt.txt.
        $badHdrs = "NATS/1.0\r\nNats-Stream: OBJ_assets\r\nNats-Sequence: 1\r\n\r\n";
        $bh = strlen($badHdrs);
        $badBody = 'NOT_VALID_JSON';
        $badReply = sprintf("HMSG _INBOX.x 3 %d %d\r\n%s%s\r\n", $bh, $bh + strlen($badBody), $badHdrs, $badBody);

        // A server without batched Direct Get (2.10): it answers the batched multi_last request 408 Empty Request
        // (ServerWithoutBatchedDirectGet below), and list() takes the per-subject fan-out this test scripts (#272).
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.10.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($streamInfo), $streamInfo), // page 1
            sprintf("MSG _INBOX.b 2 %d\r\n%s\r\n", strlen($emptyPage), $emptyPage),   // page 2 terminator
            $badReply,                                                                  // corrupt.txt -> non-JSON body
            $this->directMetaReply('good.txt', ['nuid' => 'n1', 'size' => 5, 'chunks' => 1, 'digest' => $this->digestOf('hello')], 4),
        ]);
        ServerWithoutBatchedDirectGet::install($transport);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $objects = $client->jetStream()->objectStore('assets')->list()->await();

        // corrupt.txt is skipped (null returned for non-JSON); only good.txt remains.
        self::assertCount(1, $objects);
        self::assertSame('good.txt', $objects[0]->name);
    }

    /**
     * getStatus() returns the correct mapped fields from stream state.
     */
    public function testGetStatusReturnsMappedStreamState(): void
    {
        $streamReply = (string) json_encode([
            'config' => ['name' => 'OBJ_assets'],
            'state' => [
                'messages' => 42,
                'last_seq' => 100,
                'bytes' => 8192,
                'subjects' => ['$O.assets.M.abc' => 1],
            ],
        ], JSON_THROW_ON_ERROR);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($streamReply), $streamReply),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $status = $client->jetStream()->objectStore('assets')->getStatus()->await();

        self::assertSame('assets', $status['bucket']);
        self::assertSame('OBJ_assets', $status['stream']);
        self::assertSame(42, $status['messages']);
        self::assertSame(100, $status['last_sequence']);
        self::assertSame(8192, $status['bytes']);
        self::assertSame(['$O.assets.M.abc' => 1], $status['subjects']);
    }

    /**
     * getStatus() defaults state fields to zero/empty when state is missing.
     */
    public function testGetStatusDefaultsWhenStateIsAbsent(): void
    {
        $streamReply = '{"config":{"name":"OBJ_assets"}}'; // no 'state' key

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($streamReply), $streamReply),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $status = $client->jetStream()->objectStore('assets')->getStatus()->await();

        self::assertSame(0, $status['messages']);
        self::assertSame(0, $status['last_sequence']);
        self::assertSame(0, $status['bytes']);
        self::assertSame([], $status['subjects']);
    }

    /**
     * putStream() skips empty-string blocks from the producer without hashing or buffering them.
     */
    public function testPutStreamSkipsEmptyBlocks(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            // lookup -> not found
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($this->notFound()), $this->notFound()),
            // one chunk ack for the non-empty 'hello' block
            sprintf("MSG _INBOX.b 2 %d\r\n%s\r\n", strlen($this->pubAck(1)), $this->pubAck(1)),
            // meta ack
            sprintf("MSG _INBOX.c 3 %d\r\n%s\r\n", strlen($this->pubAck(2)), $this->pubAck(2)),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        // Producer yields: empty, empty, 'hello', empty, null.
        $blocks = ['', '', 'hello', '', null];
        $index = 0;
        $store = new ObjectStoreBucket($client, $client->jetStream(), 'assets');
        $stored = $store->putStream('skip-empty.txt', static function () use (&$index, $blocks): ?string {
            return $blocks[$index++];
        })->await();

        // Only 'hello' was processed; empty blocks are silently skipped.
        self::assertSame(5, $stored->size);
        self::assertSame(1, $stored->chunks);
        self::assertSame($this->digestOf('hello'), $stored->digest);
    }

    /**
     * putStream() purges previous revision's chunks when a previous nuid exists.
     */
    public function testPutStreamPurgesPreviousChunks(): void
    {
        $oldNuid = 'oldnuidstr01';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            // lookup -> returns previous meta with old nuid
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($this->metaGetResponse('data.bin', ['nuid' => $oldNuid, 'size' => 3, 'chunks' => 1, 'digest' => $this->digestOf('old')])), $this->metaGetResponse('data.bin', ['nuid' => $oldNuid, 'size' => 3, 'chunks' => 1, 'digest' => $this->digestOf('old')])),
            // chunk ack
            sprintf("MSG _INBOX.b 2 %d\r\n%s\r\n", strlen($this->pubAck(3)), $this->pubAck(3)),
            // meta ack
            sprintf("MSG _INBOX.c 3 %d\r\n%s\r\n", strlen($this->pubAck(4)), $this->pubAck(4)),
            // purge old chunks ack
            sprintf("MSG _INBOX.d 4 %d\r\n%s\r\n", strlen('{"success":true,"purged":1}'), '{"success":true,"purged":1}'),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $store = new ObjectStoreBucket($client, $client->jetStream(), 'assets');
        $blocks = ['new'];
        $index = 0;
        $stored = $store->putStream('data.bin', static function () use (&$index, $blocks): ?string {
            return $blocks[$index++] ?? null;
        })->await();

        self::assertSame(3, $stored->size);

        $writes = implode('||', $transport->writes);
        self::assertStringContainsString('$JS.API.STREAM.PURGE.OBJ_assets', $writes);
        self::assertStringContainsString('$O.assets.C.' . $oldNuid, $writes);
    }

    /**
     * decodeMetadataFromApiMessage returns null (covered via fetchInfo 503 path)
     * when the STREAM.MSG.GET response has no 'message' key at all.
     */
    public function testInfoFallbackReturnsNullWhenMessageKeyAbsent(): void
    {
        // Direct Get -> 503; STREAM.MSG.GET returns a response with no 'message' key.
        $msgGetNoMessage = '{"ok":true}'; // no 'message' key

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            $this->directStatusReply(1, 503, 'No Responders'),
            sprintf("MSG _INBOX.y 2 %d\r\n%s\r\n", strlen($msgGetNoMessage), $msgGetNoMessage),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $result = $client->jetStream()->objectStore('assets')->info('doc.txt')->await();

        self::assertNull($result);
    }

    /**
     * decodeMetadataFromApiMessage returns null when base64 decodes to empty.
     * This happens via the fetchInfo/503 fallback path when the message data field is not valid base64.
     */
    public function testInfoFallbackReturnsNullWhenDataIsInvalidBase64(): void
    {
        // Direct Get -> 503; STREAM.MSG.GET returns a message with invalid base64 in 'data'.
        $invalidB64Data = '{"message":{"subject":"subj","seq":1,"data":"!!!NOT_BASE64!!!"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            $this->directStatusReply(1, 503, 'No Responders'),
            sprintf("MSG _INBOX.y 2 %d\r\n%s\r\n", strlen($invalidB64Data), $invalidB64Data),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $result = $client->jetStream()->objectStore('assets')->info('doc.txt')->await();

        self::assertNull($result);
    }

    /**
     * purgeChunks swallows JetStreamException (the surrounding operation succeeds).
     * Already covered by testDeleteToleratesPurgeFailure. This additional test verifies the same
     * behaviour via put() overwrite path: purge failure does NOT propagate.
     */
    public function testPutOverwriteSwallowsPurgeFailure(): void
    {
        $oldNuid = 'oldnuidswallow';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            // lookup -> returns previous meta
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($this->metaGetResponse('f.txt', ['nuid' => $oldNuid, 'size' => 3, 'chunks' => 1, 'digest' => $this->digestOf('old')])), $this->metaGetResponse('f.txt', ['nuid' => $oldNuid, 'size' => 3, 'chunks' => 1, 'digest' => $this->digestOf('old')])),
            // chunk publish ack
            sprintf("MSG _INBOX.b 2 %d\r\n%s\r\n", strlen($this->pubAck(3)), $this->pubAck(3)),
            // meta publish ack
            sprintf("MSG _INBOX.c 3 %d\r\n%s\r\n", strlen($this->pubAck(4)), $this->pubAck(4)),
            // purge -> error (must be swallowed)
            sprintf("MSG _INBOX.d 4 %d\r\n%s\r\n", strlen('{"error":{"code":500,"description":"purge failed"}}'), '{"error":{"code":500,"description":"purge failed"}}'),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        // Should not throw despite the purge failure.
        $stored = $client->jetStream()->objectStore('assets')->put('f.txt', 'new')->await();

        self::assertSame('f.txt', $stored->name);
    }

    /**
     * Complement of the rename-conflict guard: updateMeta() succeeds when rename target exists but IS deleted (tombstoned).
     */
    public function testUpdateMetaSucceedsWhenRenameTargetIsDeleted(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            // logo.txt at the leader -> found
            $this->jsonReply($this->metaGetResponse('logo.txt', ['nuid' => 'n1', 'size' => 3, 'chunks' => 1, 'digest' => $this->digestOf('old')])),
            // brand.txt clash check -> found but DELETED
            $this->jsonReply($this->metaGetResponse('brand.txt', ['nuid' => '', 'size' => 0, 'chunks' => 0, 'digest' => '', 'deleted' => true])),
            // publishMeta('brand.txt') ack
            sprintf("MSG _INBOX.c 3 %d\r\n%s\r\n", strlen($this->pubAck(8)), $this->pubAck(8)),
            // publishMeta('logo.txt' tombstone) ack
            sprintf("MSG _INBOX.d 4 %d\r\n%s\r\n", strlen($this->pubAck(9)), $this->pubAck(9)),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        // Renaming onto a deleted target must succeed (deleted != live conflict).
        $info = $client->jetStream()->objectStore('assets')->updateMeta('logo.txt', 'brand.txt')->await();

        self::assertSame('brand.txt', $info->name);
        self::assertSame('n1', $info->nuid);
    }

    /**
     * Complement of the bucket-link guard: linkTargetBucket throws when the link object has an explicit empty name.
     * An options.link = {bucket:'b', name:''} is treated the same as a bucket link (name absent).
     */
    public function testGetThrowsOnBucketLinkWithEmptyName(): void
    {
        // options.link with name='' - ObjectInfo.fromArray will NOT set 'name' in $link
        // because of the `$options['link']['name'] !== ''` guard.
        // So $info->link = ['bucket' => 'assets'] (no 'name' key) -> bucket link guard fires.
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            $this->directMetaReply('blink', ['options' => ['link' => ['bucket' => 'assets', 'name' => '']]], 1),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('it points to a bucket, not an object');
        $client->jetStream()->objectStore('assets')->get('blink')->await();
    }

    /**
     * The 503 path in streamChunks(): getToCallback on a single-chunk object where Direct Get
     * returns 503 falls through to ephemeral consumer and delivers to the callback.
     */
    public function testGetToCallbackSingleChunkFallsThrough503(): void
    {
        $nuid = 'nuidsingle07';
        $meta = $this->metaGetResponse('doc.txt', [
            'nuid' => $nuid,
            'size' => 5,
            'chunks' => 1,
            'digest' => $this->digestOf('hello'),
        ]);
        $consumer = '{"stream_name":"OBJ_assets","name":"EPHCB503","config":{"ack_policy":"none"}}';
        $deleteConsumer = '{"success":true}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        // The lone chunk arrives on the fetch inbox after the 503 fall-through (sid 2: mux SUB=1, the
        // info + single-chunk Direct Get + CONSUMER.CREATE are mux requests, fetch SUB=2).
        $transport->enqueueOnWriteContaining = [
            '_INBOX.JS.FETCH' => [
                "MSG _INBOX.JS.FETCH.c 2 5\r\nhello\r\n", // chunk delivered via pull
            ],
        ];
        $this->muxReplies($transport, [
            $this->directReplyFromEnvelope($meta, 1),                                                      // info() Direct Get
            $this->directStatusReply(2, 503, 'No Responders'),                                             // single-chunk Direct Get -> 503
            sprintf("MSG _INBOX.b 3 %d\r\n%s\r\n", strlen($consumer), $consumer),                        // create ephemeral consumer
            sprintf("MSG _INBOX.d 5 %d\r\n%s\r\n", strlen($deleteConsumer), $deleteConsumer),             // delete consumer
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $captured = '';
        $info = $client->jetStream()->objectStore('assets')->getToCallback(
            'doc.txt',
            static function (string $chunk) use (&$captured): void {
                $captured .= $chunk;
            },
        )->await();

        self::assertSame('hello', $captured);
        self::assertNotNull($info);
        self::assertSame('doc.txt', $info->name);
    }

    /**
     * Empty-subjects variant: list() with an empty state (no 'state' key) returns empty array.
     */
    public function testListReturnsEmptyWhenStateKeyAbsent(): void
    {
        // STREAM.INFO response with no state/subjects at all (e.g. fresh empty stream).
        $emptyStreamInfo = '{"config":{"name":"OBJ_assets"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($emptyStreamInfo), $emptyStreamInfo),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $result = $client->jetStream()->objectStore('assets')->list()->await();

        self::assertSame([], $result);
    }

    /**
     * putStream() twin of testPutFailurePurgesPartialChunksBeforeRethrowing: when a chunk publish of
     * a STREAMED upload fails, the partial upload must be abandoned - the already-stored chunks of
     * the fresh NUID purged (nothing references them; without the purge they leak forever) and the
     * ORIGINAL failure rethrown. No meta record may be published for the failed object.
     */
    public function testPutStreamFailurePurgesPartialChunksBeforeRethrowing(): void
    {
        $failure = '{"error":{"code":400,"err_code":10077,"description":"maximum bytes exceeded"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($this->notFound()), $this->notFound()),  // lookup
            sprintf("MSG _INBOX.b 2 %d\r\n%s\r\n", strlen($this->pubAck(1)), $this->pubAck(1)),       // chunk1 ack
            sprintf("MSG _INBOX.c 3 %d\r\n%s\r\n", strlen($failure), $failure),                       // chunk2 rejected
            // Purge of the partial NUID (abandonPartialUpload).
            sprintf("MSG _INBOX.d 4 %d\r\n%s\r\n", strlen('{"success":true,"purged":1}'), '{"success":true,"purged":1}'),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        // 3-byte chunks: one 'hello' block re-chunks to 'hel' + 'lo'; the second chunk's ack fails.
        $store = new ObjectStoreBucket($client, $client->jetStream(), 'assets', 3);
        $blocks = ['hello'];
        $index = 0;

        try {
            $store->putStream('big.txt', static function () use (&$index, $blocks): ?string {
                return $blocks[$index++] ?? null;
            })->await();
            self::fail('a failed chunk publish must abort the streamed upload');
        } catch (JetStreamException $e) {
            self::assertStringContainsString('maximum bytes exceeded', $e->getMessage(), 'the ORIGINAL failure must surface, not a cleanup error');
        }

        $writes = implode('', $transport->writes);
        self::assertStringContainsString('$JS.API.STREAM.PURGE.OBJ_assets', $writes, 'the partial chunks must be purged (no meta references the NUID)');
        self::assertStringNotContainsString('HPUB $O.assets.M.', $writes, 'no meta record may be published for the failed upload');
    }

    /**
     * list() batched fast path (2.11+ server): an error that is NOT the 503 "stream lacks Direct
     * Get" fallback trigger must propagate verbatim - code and description - instead of being
     * silently retried through the per-subject fan-out (which would double-report a genuine fault).
     */
    public function testListBatchedRethrowsNonUnavailableError(): void
    {
        $streamInfo = (string) json_encode([
            'config' => ['name' => 'OBJ_assets'],
            'state' => ['subjects' => ['$O.assets.M.' . $this->encodeName('doc.txt') => 1]],
        ], JSON_THROW_ON_ERROR);
        $emptyPage = '{"state":{"subjects":{}}}';
        // Batch reply: a single 500 error status frame on the batched Direct Get inbox (sid 2).
        $errHdrs = "NATS/1.0 500 Internal Error\r\nStatus: 500\r\nDescription: direct get batch exploded\r\n\r\n";
        $eh = strlen($errHdrs);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $transport->enqueueOnWriteContaining = [
            '_INBOX.JS.DGET' => [
                sprintf("HMSG _INBOX.JS.DGET.x 2 %d %d\r\n%s\r\n", $eh, $eh, $errHdrs),
            ],
        ];
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($streamInfo), $streamInfo),  // metaSubjects() page 1
            sprintf("MSG _INBOX.b 2 %d\r\n%s\r\n", strlen($emptyPage), $emptyPage),     // terminator page
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        try {
            $client->jetStream()->objectStore('assets')->list()->await();
            self::fail('a non-503 batched Direct Get error must fail list()');
        } catch (JetStreamException $e) {
            self::assertSame(500, $e->getCode());
            self::assertSame('direct get batch exploded', $e->getMessage());
        }

        // No fallback was attempted: neither a per-subject Direct Get fan-out nor a leader read.
        self::assertStringNotContainsString('"last_by_subj"', implode('', $transport->writes));
        self::assertStringNotContainsString('STREAM.MSG.GET', implode('', $transport->writes));
    }

    /**
     * The pipelined-upload reorder check is gated on the server actually REPORTING ack sequences: a
     * server (or interop layer) that acks without a `seq` must not false-positive as a reordered
     * upload - the put succeeds and the object meta is published normally.
     */
    public function testPutSucceedsWhenServerReportsNoAckSequences(): void
    {
        $seqlessAck = '{"stream":"OBJ_assets","seq":0,"duplicate":false}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($this->notFound()), $this->notFound()),  // lookup
            sprintf("MSG _INBOX.b 2 %d\r\n%s\r\n", strlen($seqlessAck), $seqlessAck),                 // chunk1 (no seq)
            sprintf("MSG _INBOX.c 3 %d\r\n%s\r\n", strlen($seqlessAck), $seqlessAck),                 // chunk2 (no seq)
            sprintf("MSG _INBOX.d 4 %d\r\n%s\r\n", strlen($seqlessAck), $seqlessAck),                 // chunk3 (no seq)
            sprintf("MSG _INBOX.e 5 %d\r\n%s\r\n", strlen($this->pubAck(9)), $this->pubAck(9)),       // meta ack
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        // 4-byte chunks: 10 bytes split into 3 pipelined chunks, exercising the order check.
        $store = new ObjectStoreBucket($client, $client->jetStream(), 'assets', 4);
        $stored = $store->put('multi.bin', 'abcdefghij')->await();

        self::assertSame(10, $stored->size);
        self::assertSame(3, $stored->chunks);
        self::assertSame($this->digestOf('abcdefghij'), $stored->digest);

        $writes = implode('', $transport->writes);
        // The upload completed: meta published, and no reorder abort purged the fresh NUID.
        self::assertStringContainsString('HPUB $O.assets.M.' . $this->encodeName('multi.bin'), $writes);
        self::assertStringNotContainsString('$JS.API.STREAM.PURGE.OBJ_assets', $writes);
    }

    /**
     * ObjectStoreWatchOptions rejects a non-positive idleHeartbeat at construction: a zero/negative
     * interval could never drive the missed-heartbeat watchdog and would otherwise be sent to the
     * server as a nonsense consumer config (#113 parity with the KV watch options).
     */
    public function testWatchOptionsRejectNonPositiveIdleHeartbeat(): void
    {
        try {
            new ObjectStoreWatchOptions(idleHeartbeat: 0);
            self::fail('idleHeartbeat: 0 must be rejected');
        } catch (\InvalidArgumentException $e) {
            self::assertSame('idleHeartbeat must be a positive integer (nanoseconds)', $e->getMessage());
        }

        $this->expectException(\InvalidArgumentException::class);
        new ObjectStoreWatchOptions(idleHeartbeat: -1);
    }

    /**
     * addLink()'s name-free guard must PROPAGATE a lookup failure, never swallow it: a transient
     * error read as "name free" would let the rollup meta publish overwrite a live object - the
     * exact loss the guard exists to prevent. Nothing may be published after the failed lookup.
     */
    public function testAddLinkPropagatesNameLookupErrorAndPublishesNothing(): void
    {
        $lookupError = '{"error":{"code":500,"description":"name lookup failed"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($lookupError), $lookupError),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 300), $transport));
        $client->connect()->await();

        try {
            $client->jetStream()->objectStore('assets')->addLink('shortcut', 'real.bin')->await();
            self::fail('a failed name-free lookup must fail the addLink, not read as "name free"');
        } catch (JetStreamException $e) {
            self::assertSame('name lookup failed', $e->getMessage());
            self::assertSame(500, $e->getCode());
        }

        self::assertSame(
            ['$JS.API.STREAM.MSG.GET.OBJ_assets'],
            self::jetStreamApiRequestSubjects($transport),
            'the target lookup must never run after the failed guard',
        );
        self::assertStringNotContainsString(
            'HPUB $O.assets.M.',
            implode('', $transport->writes),
            'no link meta may be published after the failed guard',
        );
    }

    /**
     * The upload pipeline window is a hard in-flight bound: when the flush of a FULL window
     * (exactly DEFAULT_UPLOAD_WINDOW = 16 chunks) fails, NO further chunk is published - the 17th
     * chunk must never reach the wire past the failed window.
     */
    public function testPutStopsPublishingChunksWhenAWindowFlushFails(): void
    {
        $windowError = '{"error":{"code":400,"description":"window flush rejected"}}';

        $reads = [sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($this->notFound()), $this->notFound())];
        for ($i = 1; $i <= 15; $i++) {
            $reads[] = sprintf("MSG _INBOX.c%d 1 %d\r\n%s\r\n", $i, strlen($this->pubAck($i)), $this->pubAck($i));
        }
        // The 16th chunk of the full window is rejected -> the flush fails.
        $reads[] = sprintf("MSG _INBOX.e 1 %d\r\n%s\r\n", strlen($windowError), $windowError);
        $reads[] = sprintf("MSG _INBOX.p 1 %d\r\n%s\r\n", strlen('{"success":true,"purged":16}'), '{"success":true,"purged":16}');

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, $reads);

        // Every reply is queued: the timeout only bounds a failure, and a short one let a slow runner time out a
        // chunk's request.
        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 5_000), $transport));
        $client->connect()->await();

        $bucket = new ObjectStoreBucket($client, $client->jetStream(), 'assets', 1);

        try {
            $bucket->put('many.bin', str_repeat('x', 17))->await();
            self::fail('the failed window flush must abort the upload');
        } catch (JetStreamException $e) {
            self::assertStringContainsString('window flush rejected', $e->getMessage());
        }

        $writes = implode('', $transport->writes);
        self::assertSame(16, substr_count($writes, 'PUB $O.assets.C.'), 'exactly one full window may reach the wire; chunk 17 must be gated on the flush');
        self::assertStringContainsString('$JS.API.STREAM.PURGE.OBJ_assets', $writes);
        self::assertStringNotContainsString('PUB $O.assets.M.', $writes);
    }

    /**
     * putStream() twin of the pipeline-window bound above: a failed flush of the full 16-chunk
     * window stops the streaming upload before chunk 17 is published.
     */
    public function testPutStreamStopsPublishingChunksWhenAWindowFlushFails(): void
    {
        $windowError = '{"error":{"code":400,"description":"window flush rejected"}}';

        $reads = [sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($this->notFound()), $this->notFound())];
        for ($i = 1; $i <= 15; $i++) {
            $reads[] = sprintf("MSG _INBOX.c%d 1 %d\r\n%s\r\n", $i, strlen($this->pubAck($i)), $this->pubAck($i));
        }
        $reads[] = sprintf("MSG _INBOX.e 1 %d\r\n%s\r\n", strlen($windowError), $windowError);
        $reads[] = sprintf("MSG _INBOX.p 1 %d\r\n%s\r\n", strlen('{"success":true,"purged":16}'), '{"success":true,"purged":16}');

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, $reads);

        // Every reply is queued: the timeout only bounds a failure, and a short one let a slow runner time out a
        // chunk's request.
        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 5_000), $transport));
        $client->connect()->await();

        $bucket = new ObjectStoreBucket($client, $client->jetStream(), 'assets', 1);
        $blocks = [str_repeat('y', 17)];
        $i = 0;

        try {
            $bucket->putStream('many.bin', static function () use (&$i, $blocks): ?string {
                return $blocks[$i++] ?? null;
            })->await();
            self::fail('the failed window flush must abort the streaming upload');
        } catch (JetStreamException $e) {
            self::assertStringContainsString('window flush rejected', $e->getMessage());
        }

        $writes = implode('', $transport->writes);
        self::assertSame(16, substr_count($writes, 'PUB $O.assets.C.'), 'the streaming path must gate chunk 17 on the full window\'s flush too');
        self::assertStringContainsString('$JS.API.STREAM.PURGE.OBJ_assets', $writes);
        self::assertStringNotContainsString('PUB $O.assets.M.', $writes);
    }

    /** @return iterable<string, array{string, int}> */
    public static function setUploadWindows(): iterable
    {
        foreach (['put', 'putStream'] as $method) {
            // No multiple of the default 16: such a window cannot tell a set window from the default.
            foreach ([1, 4, 40] as $window) {
                yield $method . '() at window ' . $window => [$method, $window];
            }
        }
    }

    /**
     * A window set through the constructor is the in-flight bound of put() and putStream() (#328): when
     * the flush of the first full window fails, exactly that many chunk PUBs have reached the wire, the
     * partial NUID is purged and no meta record is published.
     */
    #[DataProvider('setUploadWindows')]
    public function testASetUploadWindowStopsPublishingChunksWhenItsFlushFails(string $method, int $window): void
    {
        $transport = $this->transportFailingTheFirstWindowFlush($window);
        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 5_000), $transport));
        $client->connect()->await();

        $bucket = new ObjectStoreBucket($client, $client->jetStream(), 'assets', 1, $window);

        try {
            $this->uploadWith($method, $bucket, 'many.bin', str_repeat('x', $window + 1));
            self::fail('the failed flush of the first full window must abort the upload');
        } catch (JetStreamException $e) {
            self::assertStringContainsString('window flush rejected', $e->getMessage());
        }

        $writes = implode('', $transport->writes);
        self::assertSame($window, substr_count($writes, 'PUB $O.assets.C.'), 'exactly one full window may reach the wire before its flush');
        self::assertStringContainsString('$JS.API.STREAM.PURGE.OBJ_assets', $writes);
        self::assertStringNotContainsString('PUB $O.assets.M.', $writes);
    }

    /** @return iterable<string, array{string}> */
    public static function uploadMethods(): iterable
    {
        yield 'put()' => ['put'];
        yield 'putStream()' => ['putStream'];
    }

    /**
     * objectStore() hands its upload window to the handle it builds (#328): through
     * `objectStore('assets', 4)` an upload of five 128 KiB chunks (the default chunk size) stops after the
     * fourth PUB when the first window's flush fails. With the default window all five would be published.
     */
    #[DataProvider('uploadMethods')]
    public function testObjectStoreHandsItsUploadWindowToTheHandle(string $method): void
    {
        $transport = $this->transportFailingTheFirstWindowFlush(4);
        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 5_000), $transport));
        $client->connect()->await();

        $bucket = $client->jetStream()->objectStore('assets', 4);

        try {
            $this->uploadWith($method, $bucket, 'large.bin', str_repeat('z', 5 * 131072));
            self::fail('the failed flush of the first full window must abort the upload');
        } catch (JetStreamException $e) {
            self::assertStringContainsString('window flush rejected', $e->getMessage());
        }

        $writes = implode('', $transport->writes);
        self::assertSame(4, substr_count($writes, 'PUB $O.assets.C.'), 'the window of 4 given to objectStore() must bound the upload');
        self::assertStringContainsString('$JS.API.STREAM.PURGE.OBJ_assets', $writes);
        self::assertStringNotContainsString('PUB $O.assets.M.', $writes);
    }

    /** @return iterable<string, array{int}> */
    public static function uploadWindowsOutOfRange(): iterable
    {
        yield 'zero' => [0];
        yield 'negative' => [-1];
        yield 'one above the maximum' => [65];
    }

    /**
     * An upload window outside 1 to 64 is refused by the constructor with a JetStreamException that names
     * the range and the value (#328). The constructor sends nothing, so the refusal comes before any upload.
     */
    #[DataProvider('uploadWindowsOutOfRange')]
    public function testTheConstructorRefusesAnUploadWindowOutOfRange(int $window): void
    {
        $client = $this->own(new NatsClient(new NatsOptions(), new FakeTransport()));

        try {
            new ObjectStoreBucket($client, $client->jetStream(), 'assets', uploadWindow: $window);
            self::fail('an upload window of ' . $window . ' must be refused');
        } catch (JetStreamException $e) {
            self::assertSame(
                sprintf('Object Store upload window must be between 1 and 64 chunks, got %d', $window),
                $e->getMessage(),
            );
        }
    }

    /** objectStore() refuses an upload window out of range at the call, with the constructor's message (#328). */
    public function testObjectStoreRefusesAnUploadWindowOutOfRange(): void
    {
        $client = $this->own(new NatsClient(new NatsOptions(), new FakeTransport()));

        try {
            $client->jetStream()->objectStore('assets', 65);
            self::fail('objectStore() must refuse an upload window of 65');
        } catch (JetStreamException $e) {
            self::assertSame('Object Store upload window must be between 1 and 64 chunks, got 65', $e->getMessage());
        }
    }

    /** @return iterable<string, array{int}> */
    public static function uploadWindowsAtTheEndsOfTheRange(): iterable
    {
        yield 'the minimum, 1' => [1];
        yield 'the maximum, 64' => [ObjectStoreBucket::MAX_UPLOAD_WINDOW];
    }

    /**
     * 1 and 64, the two ends of the range, are accepted (#328): objectStore() builds the same handle as
     * the constructor given that window, and an upload through a handle with it completes.
     */
    #[DataProvider('uploadWindowsAtTheEndsOfTheRange')]
    public function testAnUploadWindowAtEitherEndOfTheRangeIsAccepted(int $window): void
    {
        $reads = [sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($this->notFound()), $this->notFound())];
        for ($i = 1; $i <= 3; $i++) {
            $reads[] = sprintf("MSG _INBOX.c%d 1 %d\r\n%s\r\n", $i, strlen($this->pubAck($i)), $this->pubAck($i));
        }
        $reads[] = sprintf("MSG _INBOX.m 1 %d\r\n%s\r\n", strlen($this->pubAck(4)), $this->pubAck(4));

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, $reads);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 5_000), $transport));
        $client->connect()->await();

        self::assertEquals(
            new ObjectStoreBucket($client, $client->jetStream(), 'assets', uploadWindow: $window),
            $client->jetStream()->objectStore('assets', $window),
        );

        $bucket = new ObjectStoreBucket($client, $client->jetStream(), 'assets', 1, $window);
        $stored = $bucket->put('three.bin', 'abc')->await();

        self::assertSame(3, $stored->chunks);
        self::assertSame($this->digestOf('abc'), $stored->digest);
        self::assertSame(3, substr_count(implode('', $transport->writes), 'PUB $O.assets.C.'));
    }

    /**
     * objectStore() without a window builds the handle the constructor builds without one (#333): the factory's own
     * default is the constructor's, DEFAULT_UPLOAD_WINDOW. assertEquals() compares every property, the window included.
     */
    public function testObjectStoreKeepsTheDefaultUploadWindow(): void
    {
        $client = $this->own(new NatsClient(new NatsOptions(), new FakeTransport()));

        self::assertEquals(
            new ObjectStoreBucket($client, $client->jetStream(), 'assets'),
            $client->jetStream()->objectStore('assets'),
        );
    }

    /**
     * The order check covers the whole upload, not each window on its own (#328): at window 1 every
     * chunk is its own window, and acks with the sequences 2, 1, 3 still fail the upload as reordered,
     * purge the partial NUID and publish no meta record.
     */
    #[DataProvider('uploadMethods')]
    public function testTheOrderCheckSpansWindowsAtWindowOne(string $method): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($this->notFound()), $this->notFound()),
            sprintf("MSG _INBOX.b 1 %d\r\n%s\r\n", strlen($this->pubAck(2)), $this->pubAck(2)),
            sprintf("MSG _INBOX.c 1 %d\r\n%s\r\n", strlen($this->pubAck(1)), $this->pubAck(1)),
            sprintf("MSG _INBOX.d 1 %d\r\n%s\r\n", strlen($this->pubAck(3)), $this->pubAck(3)),
            sprintf("MSG _INBOX.p 1 %d\r\n%s\r\n", strlen('{"success":true,"purged":3}'), '{"success":true,"purged":3}'),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 5_000), $transport));
        $client->connect()->await();

        $bucket = new ObjectStoreBucket($client, $client->jetStream(), 'assets', 1, 1);

        try {
            $this->uploadWith($method, $bucket, 'order.bin', 'abc');
            self::fail('acks reordered across windows must abort the upload');
        } catch (JetStreamException $e) {
            self::assertSame(
                'Object upload for "order.bin" was reordered on the wire (ack sequence 1 after 2): a '
                . 'retried chunk publish landed out of order, which would corrupt the stored object. '
                . 'The partial upload is purged - retry the upload.',
                $e->getMessage(),
            );
        }

        $writes = implode('', $transport->writes);
        self::assertSame(3, substr_count($writes, 'PUB $O.assets.C.'));
        self::assertStringContainsString('$JS.API.STREAM.PURGE.OBJ_assets', $writes);
        self::assertStringNotContainsString('PUB $O.assets.M.', $writes);
    }

    /**
     * A connected-to fake server for an upload whose first full window of `$window` chunks fails its
     * flush: the previous-revision lookup finds nothing, the first `$window - 1` chunks are acked, the
     * last chunk of the window is rejected ("window flush rejected") and the purge succeeds.
     */
    private function transportFailingTheFirstWindowFlush(int $window): FakeTransport
    {
        $windowError = '{"error":{"code":400,"description":"window flush rejected"}}';
        $purged = sprintf('{"success":true,"purged":%d}', $window);

        $reads = [sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($this->notFound()), $this->notFound())];
        for ($i = 1; $i < $window; $i++) {
            $reads[] = sprintf("MSG _INBOX.c%d 1 %d\r\n%s\r\n", $i, strlen($this->pubAck($i)), $this->pubAck($i));
        }
        $reads[] = sprintf("MSG _INBOX.e 1 %d\r\n%s\r\n", strlen($windowError), $windowError);
        $reads[] = sprintf("MSG _INBOX.p 1 %d\r\n%s\r\n", strlen($purged), $purged);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, $reads);

        return $transport;
    }

    /** Uploads `$data` with put(), or with putStream() from a producer that returns it as one block. */
    private function uploadWith(string $method, ObjectStoreBucket $bucket, string $name, string $data): ObjectInfo
    {
        if ($method === 'put') {
            return $bucket->put($name, $data)->await();
        }

        $blocks = [$data];
        $i = 0;

        return $bucket->putStream($name, static function () use (&$i, $blocks): ?string {
            return $blocks[$i++] ?? null;
        })->await();
    }

    /**
     * putStream() runs the same upload-order guard as put(): acked sequences that are not strictly
     * increasing in chunk order abort the streaming upload with the full diagnostic, purge the
     * partial NUID, and never publish meta. The message is pinned VERBATIM - it is the operator's
     * only signal that a reported-success upload would have been corrupt.
     */
    public function testPutStreamAbortsAndPurgesWhenChunkAcksArriveReordered(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($this->notFound()), $this->notFound()),
            // Chunk order [seq 2, seq 1]: chunk #2 was stored ahead of chunk #1.
            sprintf("MSG _INBOX.b 1 %d\r\n%s\r\n", strlen($this->pubAck(2)), $this->pubAck(2)),
            sprintf("MSG _INBOX.c 1 %d\r\n%s\r\n", strlen($this->pubAck(1)), $this->pubAck(1)),
            sprintf("MSG _INBOX.p 1 %d\r\n%s\r\n", strlen('{"success":true,"purged":2}'), '{"success":true,"purged":2}'),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $bucket = new ObjectStoreBucket($client, $client->jetStream(), 'assets', 4);
        $blocks = ['abcd', 'efgh'];
        $i = 0;

        try {
            $bucket->putStream('s.bin', static function () use (&$i, $blocks): ?string {
                return $blocks[$i++] ?? null;
            })->await();
            self::fail('a reordered streaming upload must abort, not report success');
        } catch (JetStreamException $e) {
            self::assertSame(
                'Object upload for "s.bin" was reordered on the wire (ack sequence 1 after 2): a '
                . 'retried chunk publish landed out of order, which would corrupt the stored object. '
                . 'The partial upload is purged - retry the upload.',
                $e->getMessage(),
            );
        }

        $writes = implode('', $transport->writes);
        self::assertStringContainsString('$JS.API.STREAM.PURGE.OBJ_assets', $writes);
        self::assertStringNotContainsString('PUB $O.assets.M.', $writes, 'no meta record may be published for a corrupt streaming upload');
    }

    /**
     * The order guard is STRICTLY increasing: a REPEATED ack sequence (the stream cannot store two
     * chunks at one sequence - a duplicate means a lost/deduped chunk) aborts the upload exactly
     * like an inversion. `<=` at the boundary, not `<`.
     */
    public function testPutAbortsWhenAckSequenceRepeats(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($this->notFound()), $this->notFound()),
            sprintf("MSG _INBOX.b 1 %d\r\n%s\r\n", strlen($this->pubAck(5)), $this->pubAck(5)),
            sprintf("MSG _INBOX.c 1 %d\r\n%s\r\n", strlen($this->pubAck(5)), $this->pubAck(5)),
            sprintf("MSG _INBOX.p 1 %d\r\n%s\r\n", strlen('{"success":true,"purged":2}'), '{"success":true,"purged":2}'),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $bucket = new ObjectStoreBucket($client, $client->jetStream(), 'assets', 4);

        try {
            $bucket->put('dup.bin', 'abcdefgh')->await();
            self::fail('a repeated ack sequence must abort the upload (strictly increasing guard)');
        } catch (JetStreamException $e) {
            self::assertSame(
                'Object upload for "dup.bin" was reordered on the wire (ack sequence 5 after 5): a '
                . 'retried chunk publish landed out of order, which would corrupt the stored object. '
                . 'The partial upload is purged - retry the upload.',
                $e->getMessage(),
            );
        }

        self::assertStringContainsString('$JS.API.STREAM.PURGE.OBJ_assets', implode('', $transport->writes));
    }

    /**
     * abandonPartialUpload() must DRAIN the still-in-flight chunk publishes BEFORE purging: a
     * sibling chunk sitting in publish()'s 503-retry delay would otherwise re-publish AFTER the
     * purge and re-orphan its chunk under the meta-less NUID - the exact leak the cleanup exists to
     * prevent. Pinned on the wire: the retried chunk PUB lands BEFORE the purge request.
     */
    public function testAbandonedUploadDrainsInFlightRetryBeforePurging(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);

        // Token-aware responder: chunk #1's ack is a hard 400 (fails the upload); chunk #2's first
        // request draws a no-responders STATUS (the transport-level 503 publishWithRetry() actually
        // retries after its delay); the retry is acked cleanly; lookup/purge answer immediately.
        $base = null;
        $chunkPubs = 0;
        $transport->onWrite = static function (string $bytes) use (&$base, &$chunkPubs): array {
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

            if (!str_starts_with($head, 'PUB ') || $base === null) {
                return [];
            }

            $parts = explode(' ', $head);
            $subject = $parts[1] ?? '';
            $replyTo = $parts[2] ?? '';
            $msg = static fn(string $rt, string $body): string => sprintf("MSG %s 1 %d\r\n%s\r\n", $rt, strlen($body), $body);
            $noResponders = static function (string $rt): string {
                $status = "NATS/1.0 503\r\n\r\n";

                return sprintf("HMSG %s 1 %d %d\r\n%s\r\n", $rt, strlen($status), strlen($status), $status);
            };

            if (str_starts_with($subject, '$JS.API.STREAM.MSG.GET')) {
                return [$msg($replyTo, '{"error":{"code":404,"description":"message not found"}}')];
            }

            if (str_starts_with($subject, '$JS.API.STREAM.PURGE')) {
                return [$msg($replyTo, '{"success":true,"purged":2}')];
            }

            if (str_starts_with($subject, '$O.assets.C.')) {
                $chunkPubs++;

                return [match ($chunkPubs) {
                    1 => $msg($replyTo, '{"error":{"code":400,"description":"chunk one rejected"}}'),
                    2 => $noResponders($replyTo),
                    default => $msg($replyTo, '{"stream":"OBJ_assets","seq":9,"duplicate":false}'),
                }];
            }

            return [];
        };

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $bucket = new ObjectStoreBucket($client, $client->jetStream(), 'assets', 4);

        try {
            $bucket->put('drain.bin', 'abcdefgh')->await();
            self::fail('the rejected chunk must abort the upload');
        } catch (JetStreamException $e) {
            self::assertStringContainsString('chunk one rejected', $e->getMessage(), 'the ORIGINAL failure must surface');
        }

        // Locate the purge request among the recorded frames and count the chunk publishes that
        // PRECEDED it: the drain must have let chunk #2's delayed retry (the 3rd chunk PUB) land
        // before the purge was issued - otherwise the retry re-orphans its chunk post-purge.
        $purgeIndex = null;
        foreach ($transport->writes as $index => $frame) {
            if (str_contains($frame, '$JS.API.STREAM.PURGE.OBJ_assets')) {
                $purgeIndex = $index;
                break;
            }
        }
        self::assertNotNull($purgeIndex, 'the partial NUID must be purged');

        $chunkPubsBeforePurge = 0;
        foreach ($transport->writes as $index => $frame) {
            if ($index < $purgeIndex && str_starts_with($frame, 'PUB $O.assets.C.')) {
                $chunkPubsBeforePurge++;
            }
        }
        self::assertSame(3, $chunkPubsBeforePurge, 'both original publishes AND the drained 503-retry must precede the purge');

        // Closed here as well as at tearDown (#183), which joins the close and checks nothing is left running.
        $client->disconnect()->await();
    }

    /**
     * list() batched fast path: a 503 (the STREAM lacks Direct Get - allow_direct disabled /
     * legacy interop bucket) falls through to the per-subject fan-out instead of failing the
     * enumeration, exactly at the 503 code.
     */
    public function testListBatched503FallsBackToPerSubjectFanOut(): void
    {
        $logoEnc = $this->encodeName('logo.txt');
        $streamInfo = (string) json_encode([
            'config' => ['name' => 'OBJ_assets'],
            'state' => ['subjects' => ['$O.assets.M.' . $logoEnc => 1]],
        ], JSON_THROW_ON_ERROR);
        $emptyPage = '{"state":{"subjects":{}}}';
        $batch503 = "NATS/1.0 503 No Responders Available For Request\r\n\r\n";

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        // The batched request's reply arrives on the DGET inbox (sid 2: mux SUB=1, DGET SUB=2).
        $transport->enqueueOnWriteContaining = [
            'SUB _INBOX.JS.DGET' => [
                sprintf("HMSG _INBOX.JS.DGET.x 2 %d %d\r\n%s\r\n", strlen($batch503), strlen($batch503), $batch503),
            ],
        ];
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($streamInfo), $streamInfo),  // metaSubjects() page 1
            sprintf("MSG _INBOX.b 1 %d\r\n%s\r\n", strlen($emptyPage), $emptyPage),     // terminator page
            // Per-subject fan-out Direct Get answers the meta record.
            $this->directMetaReply('logo.txt', ['nuid' => 'n1', 'size' => 5, 'chunks' => 1, 'digest' => $this->digestOf('hello')], 1),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $objects = $client->jetStream()->objectStore('assets')->list()->await();

        self::assertCount(1, $objects, 'the batched 503 must fall through to the fan-out');
        self::assertSame('logo.txt', $objects[0]->name);
        self::assertStringContainsString(
            '"last_by_subj":"$O.assets.M.' . $logoEnc . '"',
            implode('', $transport->writes),
            'the fallback must query the meta record per subject',
        );
    }

    /**
     * The reply decides, not the version (ADR-31, ADR-44, #272): the connected server reports 2.14.10, but the server
     * that holds the bucket answers the batched multi_last request with ONE meta record and no Nats-Num-Pending
     * header, as a server without batched Direct Get answers a batch request. list() takes the per-subject fan-out and
     * lists both objects, instead of reading that lone record as the whole bucket.
     */
    public function testListFallsBackToFanOutWhenTheBatchedReplyLacksNumPending(): void
    {
        $logoEnc = $this->encodeName('logo.txt');
        $readmeEnc = $this->encodeName('readme.md');
        $streamInfo = (string) json_encode([
            'config' => ['name' => 'OBJ_assets'],
            'state' => ['subjects' => ['$O.assets.M.' . $logoEnc => 1, '$O.assets.M.' . $readmeEnc => 1]],
        ], JSON_THROW_ON_ERROR);
        $emptyPage = '{"state":{"subjects":{}}}';
        $logo = ['nuid' => 'n1', 'size' => 5, 'chunks' => 1, 'digest' => $this->digestOf('hello')];
        $readme = ['nuid' => 'n2', 'size' => 5, 'chunks' => 1, 'digest' => $this->digestOf('world')];

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.14.10","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        // The batched request's reply on the DGET inbox (sid 2: mux SUB=1, DGET SUB=2): one record, no Nats-Num-Pending.
        $transport->enqueueOnWriteContaining = [
            'SUB _INBOX.JS.DGET' => [
                str_replace('HMSG _INBOX.x ', 'HMSG _INBOX.JS.DGET.x ', $this->directMetaReply('logo.txt', $logo, 2)),
            ],
        ];
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($streamInfo), $streamInfo),  // metaSubjects() page 1
            sprintf("MSG _INBOX.b 1 %d\r\n%s\r\n", strlen($emptyPage), $emptyPage),     // terminator page
            $this->directMetaReply('logo.txt', $logo, 1),
            $this->directMetaReply('readme.md', $readme, 1),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $objects = $client->jetStream()->objectStore('assets')->list()->await();

        self::assertSame(['logo.txt', 'readme.md'], array_map(static fn(ObjectInfo $info): string => $info->name, $objects));
        $writes = implode('', $transport->writes);
        self::assertSame(1, substr_count($writes, 'multi_last'), 'the batched request is tried once');
        self::assertStringContainsString('"last_by_subj":"$O.assets.M.' . $readmeEnc . '"', $writes, 'the fan-out reads each object');
    }

    // ---------------------------------------------------------------------------------------------
    // #325: a meta whose outcome is unknown, the previous revision's purge and lookup, the lookup's order
    // ---------------------------------------------------------------------------------------------

    private const OLD_NUID = 'oldnuid325';

    private const LOOKUP = '$JS.API.STREAM.MSG.GET.OBJ_assets';

    private const PURGE = '$JS.API.STREAM.PURGE.OBJ_assets';

    private const META = '$O.assets.M.';

    /** @return iterable<string, array{string}> */
    public static function uploads(): iterable
    {
        yield 'put()' => ['put'];
        yield 'putStream()' => ['putStream'];
    }

    /**
     * A meta whose answer never comes may have been stored: the upload purges nothing, neither its own chunks nor
     * the previous revision's, and the TimeoutException goes through as it is (#325). It used to purge the new
     * chunks, which a stored meta names, and leave a meta whose object get() cannot read.
     */
    #[DataProvider('uploads')]
    public function testAnUploadWhoseMetaGetsNoAnswerPurgesNothing(string $method): void
    {
        $log = [];
        $transport = $this->scriptedServer();
        $this->answerBySubject($transport, [self::LOOKUP => $this->previousRevision(), self::META => null], [], $log);
        $client = $this->quickClient($transport);
        $bucket = new ObjectStoreBucket($client, $client->jetStream(), 'assets', 4);

        try {
            $this->upload($bucket, $method, 'abcdefghij');
            self::fail('a meta whose answer never comes must fail the upload');
        } catch (TimeoutException) {
            // The outcome is unknown: the meta may be stored.
        }

        self::assertCount(3, $this->uploadedNuids($transport), 'three chunks went out under one NUID');
        self::assertContains('write ' . self::META . $this->encodeName('logo.txt'), $log);
        self::assertSame([], $this->purgedNuids($transport), 'no chunks are purged when the meta may be stored');
    }

    /**
     * A meta the server refuses was not stored: the new chunks are purged, and only those (#325 keeps this).
     */
    #[DataProvider('uploads')]
    public function testAnUploadWhoseMetaIsRefusedPurgesOnlyTheNewChunks(string $method): void
    {
        $refusal = '{"error":{"code":400,"err_code":10054,"description":"message size exceeds maximum allowed"}}';
        $log = [];
        $transport = $this->scriptedServer();
        $this->answerBySubject($transport, [self::LOOKUP => $this->previousRevision(), self::META => $refusal, self::PURGE => '{"success":true,"purged":3}'], [], $log);
        $client = $this->quickClient($transport);
        $bucket = new ObjectStoreBucket($client, $client->jetStream(), 'assets', 4);

        try {
            $this->upload($bucket, $method, 'abcdefghij');
            self::fail('a refused meta must fail the upload');
        } catch (JetStreamException $e) {
            self::assertSame(10054, $e->getErrCode());
        }

        $nuids = array_values(array_unique($this->uploadedNuids($transport)));
        self::assertCount(1, $nuids);
        self::assertSame($nuids, $this->purgedNuids($transport), 'the new chunks are purged, the previous revision is kept');
    }

    /**
     * A meta that cannot be encoded never left the client: the new chunks are purged (#325 keeps this), and the
     * JsonException goes through.
     */
    #[DataProvider('uploads')]
    public function testAnUploadWhoseMetaCannotBeEncodedPurgesTheNewChunks(string $method): void
    {
        $log = [];
        $transport = $this->scriptedServer();
        $this->answerBySubject($transport, [self::LOOKUP => $this->previousRevision(), self::PURGE => '{"success":true,"purged":3}'], [], $log);
        $client = $this->quickClient($transport);
        $bucket = new ObjectStoreBucket($client, $client->jetStream(), 'assets', 4);

        try {
            $this->upload($bucket, $method, 'abcdefghij', ['bad' => "\xff"]);
            self::fail('a meta that cannot be encoded must fail the upload');
        } catch (\JsonException) {
            // The meta was never written.
        }

        $nuids = array_values(array_unique($this->uploadedNuids($transport)));
        self::assertCount(1, $nuids);
        self::assertSame($nuids, $this->purgedNuids($transport));
        self::assertNotContains('write ' . self::META . $this->encodeName('logo.txt'), $log);
    }

    /**
     * The previous revision's purge whose answer never comes does not fail an overwrite that was stored (#325): put()
     * returns the new object.
     */
    public function testAPutWhosePurgeOfThePreviousRevisionGetsNoAnswerReturnsTheObject(): void
    {
        $log = [];
        $transport = $this->scriptedServer();
        $this->answerBySubject($transport, [self::LOOKUP => $this->previousRevision(), self::META => $this->pubAck(9), self::PURGE => null], [], $log);
        $client = $this->quickClient($transport);

        $stored = $client->jetStream()->objectStore('assets')->put('logo.txt', 'new')->await();

        self::assertSame('logo.txt', $stored->name);
        self::assertSame(3, $stored->size);
        self::assertSame([self::OLD_NUID], $this->purgedNuids($transport), 'the purge went out and was not answered');
    }

    /**
     * The same for delete(): the tombstone is stored, and a purge whose answer never comes does not fail it (#325).
     */
    public function testADeleteWhosePurgeGetsNoAnswerReturnsTheTombstone(): void
    {
        $log = [];
        $transport = $this->scriptedServer();
        $this->answerBySubject($transport, [self::LOOKUP => $this->previousRevision(), self::META => $this->pubAck(9), self::PURGE => null], [], $log);
        $client = $this->quickClient($transport);

        $deleted = $client->jetStream()->objectStore('assets')->delete('logo.txt')->await();

        self::assertTrue($deleted->deleted);
        self::assertSame([self::OLD_NUID], $this->purgedNuids($transport), 'the purge went out and was not answered');
    }

    /**
     * The previous revision's lookup whose answer never comes does not fail the put (#325): it is stored, and nothing
     * is purged, since no previous revision is known.
     */
    public function testAPutWhoseLookupGetsNoAnswerReturnsTheObjectAndPurgesNothing(): void
    {
        $log = [];
        $transport = $this->scriptedServer();
        $this->answerBySubject($transport, [self::LOOKUP => null, self::META => $this->pubAck(9)], [], $log);
        $client = $this->quickClient($transport);

        $stored = $client->jetStream()->objectStore('assets')->put('logo.txt', 'new')->await();

        self::assertSame('logo.txt', $stored->name);
        self::assertContains('write ' . self::LOOKUP, $log);
        self::assertSame([], $this->purgedNuids($transport));
    }

    /**
     * A lookup refused for lack of permission does not fail the put either (#325): every NatsException of the lookup
     * means "no previous revision known", not only a JetStreamException or a timeout.
     */
    public function testAPutWhoseLookupIsRefusedReturnsTheObjectAndPurgesNothing(): void
    {
        $log = [];
        $transport = $this->scriptedServer();
        $refusal = "-ERR 'Permissions Violation for Publish to \"" . self::LOOKUP . "\"'\r\n";
        $this->answerBySubject($transport, [self::LOOKUP => $refusal, self::META => $this->pubAck(9)], [], $log);
        $client = $this->quickClient($transport);

        $stored = $client->jetStream()->objectStore('assets')->put('logo.txt', 'new')->await();

        self::assertSame('logo.txt', $stored->name);
        self::assertContains('write ' . self::LOOKUP, $log);
        self::assertSame([], $this->purgedNuids($transport));
    }

    /** @return iterable<string, array{string}> */
    public static function writesThatReplaceAnObject(): iterable
    {
        yield 'delete()' => ['delete'];
        yield 'put() of an empty object' => ['empty put'];
        yield 'putStream() with chunks' => ['putStream'];
    }

    /**
     * The previous revision's lookup has its answer before the new meta is written, however late that answer comes
     * (#325). A lookup that reached the server after the meta read the new record: after delete() the tombstone,
     * whose NUID is empty, so the deleted object's chunks were never purged, and after an empty put() the new meta.
     * Here the lookup's answer is held back 50 ms.
     */
    #[DataProvider('writesThatReplaceAnObject')]
    public function testThePreviousRevisionIsReadBeforeTheNewMetaIsWritten(string $write): void
    {
        $log = [];
        $transport = $this->scriptedServer();
        $this->answerBySubject(
            $transport,
            [self::LOOKUP => $this->previousRevision(), self::META => $this->pubAck(9), self::PURGE => '{"success":true,"purged":4}'],
            [self::LOOKUP => 0.05],
            $log,
        );
        $client = $this->quickClient($transport);
        $bucket = new ObjectStoreBucket($client, $client->jetStream(), 'assets', 4);

        match ($write) {
            'delete' => $bucket->delete('logo.txt')->await(),
            'empty put' => $bucket->put('logo.txt', '')->await(),
            default => $this->upload($bucket, 'putStream', 'abcdefghij'),
        };

        $answered = array_search('answer ' . self::LOOKUP, $log, true);
        $metaWritten = array_search('write ' . self::META . $this->encodeName('logo.txt'), $log, true);
        self::assertIsInt($answered, 'the lookup was answered');
        self::assertIsInt($metaWritten, 'the meta was written');
        self::assertLessThan($metaWritten, $answered, 'the lookup is answered before the meta is written: ' . implode(', ', $log));
        self::assertSame([self::OLD_NUID], $this->purgedNuids($transport));
    }

    private function scriptedServer(): FakeTransport
    {
        return new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
    }

    /** A connected client with a short request timeout, for the answers that never come. */
    private function quickClient(FakeTransport $transport): NatsClient
    {
        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 300), $transport));
        $client->connect()->await();

        return $client;
    }

    /** The STREAM.MSG.GET answer of the object's previous revision: four chunks under OLD_NUID. */
    private function previousRevision(): string
    {
        return $this->metaGetResponse('logo.txt', ['nuid' => self::OLD_NUID, 'size' => 16, 'chunks' => 4, 'digest' => $this->digestOf('0123456789abcdef')]);
    }

    /**
     * Uploads $data as logo.txt with put() or putStream() (in blocks of 3 bytes).
     *
     * @param array<string,string> $metadata
     */
    private function upload(ObjectStoreBucket $bucket, string $method, string $data, array $metadata = []): ObjectInfo
    {
        if ($method === 'put') {
            return $bucket->put('logo.txt', $data, $metadata)->await();
        }

        $blocks = $data === '' ? [] : str_split($data, 3);
        $index = 0;

        return $bucket->putStream('logo.txt', static function () use (&$index, $blocks): ?string {
            return $blocks[$index++] ?? null;
        }, $metadata)->await();
    }

    /**
     * A scripted server that answers each request by its subject, not in the order the requests are written (#325),
     * so that a test does not encode the order it checks. $answers maps a subject prefix to the reply's body: null
     * takes the request and never answers it (the answer lost), and a value starting with "-ERR" is sent as that
     * frame. Chunk publishes are acked with rising sequences. $hold delays the answer to a prefix by that many
     * seconds. $log gets "write <subject>" for each request as it is written and "answer <subject>" for each held
     * answer as it is delivered to the read queue.
     *
     * @param array<string, string|null> $answers
     * @param array<string, float> $hold
     * @param list<string> $log
     */
    private function answerBySubject(FakeTransport $transport, array $answers, array $hold, array &$log): void
    {
        $base = null;
        $sequence = 0;

        $transport->onWrite = function (string $bytes) use ($transport, $answers, $hold, &$log, &$base, &$sequence): array {
            $head = strtok($bytes, "\r\n");
            if ($head === false) {
                return [];
            }

            $tokens = explode(' ', $head);
            if ($tokens[0] === 'SUB') {
                $subject = $tokens[1] ?? '';
                if (str_starts_with($subject, '_INBOX.') && str_ends_with($subject, '.*')) {
                    $base = substr($subject, 0, -1);
                }

                return [];
            }

            if ($base === null || ($tokens[0] !== 'PUB' && $tokens[0] !== 'HPUB')) {
                return [];
            }

            $subject = $tokens[1] ?? '';
            $replyTo = $tokens[2] ?? '';
            if (!str_starts_with($replyTo, $base)) {
                return [];
            }

            $log[] = 'write ' . $subject;

            $prefix = null;
            foreach (array_keys($answers) as $candidate) {
                if (str_starts_with($subject, $candidate)) {
                    $prefix = $candidate;

                    break;
                }
            }

            if ($prefix !== null) {
                $answer = $answers[$prefix];
            } elseif (str_starts_with($subject, '$O.assets.C.')) {
                $answer = $this->pubAck(++$sequence);
            } else {
                $answer = null;
            }

            if ($answer === null) {
                return [];
            }

            $frame = str_starts_with($answer, '-ERR')
                ? $answer
                : sprintf("MSG %s 1 %d\r\n%s\r\n", $replyTo, strlen($answer), $answer);

            if ($prefix !== null && isset($hold[$prefix])) {
                EventLoop::delay($hold[$prefix], static function () use ($transport, $frame, $subject, &$log): void {
                    $log[] = 'answer ' . $subject;
                    $transport->pushReadChunk($frame);
                });

                return [];
            }

            return [$frame];
        };
    }

    /** @return list<string> the NUID of every chunk publish written, one entry per chunk */
    private function uploadedNuids(FakeTransport $transport): array
    {
        $nuids = [];
        foreach ($transport->writes as $write) {
            if (preg_match('/^PUB \$O\.assets\.C\.(\S+) /', $write, $match) === 1) {
                $nuids[] = $match[1];
            }
        }

        return $nuids;
    }

    /** @return list<string> the NUID each STREAM.PURGE written filters on, in write order */
    private function purgedNuids(FakeTransport $transport): array
    {
        $nuids = [];
        foreach ($transport->writes as $write) {
            if (str_starts_with($write, 'PUB ' . self::PURGE . ' ')
                && preg_match('/"filter":"\$O\.assets\.C\.([^"]+)"/', $write, $match) === 1) {
                $nuids[] = $match[1];
            }
        }

        return $nuids;
    }

    // ---------------------------------------------------------------------------------------------
    // #327: fast-ingest uploads, putFast() and putStreamFast()
    // ---------------------------------------------------------------------------------------------

    private const INFO_2_14 = 'INFO {"server_id":"S1","server_name":"n1","version":"2.14.10","jetstream":true,"max_payload":1048576,"headers":true}';

    /** The answer of a 2.14 server to the first message of a batch on a stream without `allow_batched`. */
    private const BATCH_PUBLISH_DISABLED = '{"error":{"code":400,"err_code":10205,"description":"batch publish is disabled"},"stream":"OBJ_assets","seq":0}';

    /** @return iterable<string, array{string}> */
    public static function fastUploads(): iterable
    {
        yield 'putFast()' => ['putFast'];
        yield 'putStreamFast()' => ['putStreamFast'];
    }

    /**
     * A connected client for the fast-ingest uploads: the requests (the lookup, the meta, the purge) are answered by
     * subject, as answerBySubject() does, and the batch's messages by a ScriptedFastIngestServer attached after
     * connect(). Both set FakeTransport::$onWrite, so whichever is set second would replace the first: onWrite returns
     * what both return. $log gets "fi <seq>.<op>" for each batch message as it is written, beside answerBySubject()'s
     * "write <subject>" and "answer <subject>".
     *
     * @param array<string, string|null> $answers
     * @param \Closure(array{subject:string,reply:string,flow:int,gap:string,seq:int,op:int,headers:string,payload:string}): list<string> $respond
     * @param list<string> $log
     * @param array<string, float> $hold
     * @return array{NatsClient, ScriptedFastIngestServer, FakeTransport}
     */
    private function fastIngestClient(array $answers, \Closure $respond, array &$log, array $hold = [], ?\Closure $errorListener = null): array
    {
        $transport = new FakeTransport([self::INFO_2_14 . "\r\n", "PONG\r\n"]);
        $this->answerBySubject($transport, $answers, $hold, $log);
        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 300, pingIntervalSeconds: 0, errorListener: $errorListener), $transport));
        $client->connect()->await();

        $requests = $transport->onWrite;
        self::assertNotNull($requests);
        $server = new ScriptedFastIngestServer($transport, $respond);
        $batch = $transport->onWrite;
        self::assertNotNull($batch);

        $transport->onWrite = static function (string $bytes) use ($requests, $batch, $server, &$log): array {
            $before = count($server->messages);
            $out = [...$requests($bytes), ...$batch($bytes)];
            foreach (array_slice($server->messages, $before) as $message) {
                $log[] = 'fi ' . $message['seq'] . '.' . $message['op'];
            }

            return $out;
        };

        return [$client, $server, $transport];
    }

    /**
     * The replies of a 2.14 server to a batch that goes well: the first message starts it at flow 100, and the commit
     * is answered with the PubAck that counts $count messages.
     *
     * @return \Closure(array{subject:string,reply:string,flow:int,gap:string,seq:int,op:int,headers:string,payload:string}): list<string>
     */
    private static function startsAndCommits(int $count): \Closure
    {
        return static fn(array $m): array => match ($m['op']) {
            0 => [self::flowAck(0)],
            2 => [self::batchPubAck($m['reply'], $count)],
            default => [],
        };
    }

    private static function flowAck(int $seq): string
    {
        return sprintf('{"type":"ack","seq":%d,"msgs":100}', $seq);
    }

    /**
     * The PubAck that ends the batch whose message has the reply subject $reply, counting $count messages.
     */
    private static function batchPubAck(string $reply, int $count): string
    {
        $tokens = explode('.', $reply);

        return sprintf('{"stream":"OBJ_assets","seq":%d,"batch":"%s","count":%d}', 20 + $count, $tokens[count($tokens) - 6], $count);
    }

    /**
     * Uploads $data as logo.txt with putFast() or putStreamFast() (in blocks of 3 bytes).
     */
    private function uploadFast(ObjectStoreBucket $bucket, string $method, string $data, ?int $ackTimeoutMs = null): ObjectInfo
    {
        if ($method === 'putFast') {
            return $bucket->putFast('logo.txt', $data, ackTimeoutMs: $ackTimeoutMs)->await();
        }

        $blocks = $data === '' ? [] : str_split($data, 3);
        $index = 0;

        return $bucket->putStreamFast('logo.txt', static function () use (&$index, $blocks): ?string {
            return $blocks[$index++] ?? null;
        }, ackTimeoutMs: $ackTimeoutMs)->await();
    }

    /**
     * The `<seq>.<op>` of each batch message written, pings left out.
     *
     * @return list<string>
     */
    private static function batchMessages(ScriptedFastIngestServer $server): array
    {
        return array_values(array_filter($server->sequenceAndOperations(), static fn(string $message): bool => !str_ends_with($message, '.4')));
    }

    /** The one NUID the batch's messages went to. */
    private function fastUploadNuid(FakeTransport $transport): string
    {
        $nuids = array_values(array_unique($this->uploadedNuids($transport)));
        self::assertCount(1, $nuids, 'every batch message goes to one NUID');

        return $nuids[0];
    }

    /**
     * A commit that gets no answer (ackTimeoutMs 200, only the start acked): the commit's TimeoutException surfaces.
     * settle() sends its EOB commit at 4 and waits for it, and only then is the new NUID purged, once. The upload takes
     * the commit's ack timeout and settle()'s: twice the ack timeout.
     */
    public function testAFastUploadWhoseCommitGetsNoAnswerSettlesThenPurgesOnce(): void
    {
        $log = [];
        [$client, $server, $transport] = $this->fastIngestClient(
            [self::LOOKUP => $this->previousRevision(), self::PURGE => '{"success":true,"purged":3}'],
            static fn(array $m): array => $m['op'] === 0 ? [self::flowAck(0)] : [],
            $log,
        );
        $bucket = new ObjectStoreBucket($client, $client->jetStream(), 'assets', 4);

        $startNs = hrtime(true);
        try {
            $this->uploadFast($bucket, 'putFast', 'abcdefghij', 200);
            self::fail('a commit without an answer must fail the upload');
        } catch (TimeoutException $e) {
            self::assertStringContainsString('no PubAck for the commit at batch sequence 3 within 200 ms', $e->getMessage());
        }
        self::assertGreaterThanOrEqual(0.39, (hrtime(true) - $startNs) / 1e9, 'the commit and settle() each waited 200 ms');

        self::assertSame(['1.0', '2.1', '3.2', '4.3'], self::batchMessages($server));
        self::assertSame([$this->fastUploadNuid($transport)], $this->purgedNuids($transport), 'one purge, of the new chunks');
        $eob = array_search('fi 4.3', $log, true);
        $purge = array_search('write ' . self::PURGE, $log, true);
        self::assertIsInt($eob);
        self::assertIsInt($purge);
        self::assertGreaterThan($eob, $purge, 'the purge follows settle()\'s EOB commit: ' . implode(', ', $log));
        self::assertNotContains('write ' . self::META . $this->encodeName('logo.txt'), $log, 'no meta is written');
    }

    /**
     * A producer that throws after three blocks of 4 bytes (chunk size 4): its own exception surfaces, the batch is
     * ended by settle()'s EOB commit at 3 (the third block was held back, never sent), the control inbox is released
     * once, and the new NUID is purged after the EOB commit's answer.
     */
    public function testAProducerThatThrowsMidBatchEndsTheBatchAndPurgesItsChunks(): void
    {
        $log = [];
        [$client, $server, $transport] = $this->fastIngestClient(
            [self::LOOKUP => $this->notFound(), self::PURGE => '{"success":true,"purged":2}'],
            static fn(array $m): array => match ($m['op']) {
                0 => [self::flowAck(0)],
                3 => [self::batchPubAck($m['reply'], 2)],
                default => [],
            },
            $log,
        );
        $bucket = new ObjectStoreBucket($client, $client->jetStream(), 'assets', 4);
        $failure = new \RuntimeException('the producer failed');
        $blocks = ['abcd', 'efgh', 'ijkl'];

        try {
            $bucket->putStreamFast('logo.txt', static function () use (&$blocks, $failure): string {
                return array_shift($blocks) ?? throw $failure;
            })->await();
            self::fail('the producer\'s exception must fail the upload');
        } catch (\RuntimeException $e) {
            self::assertSame($failure, $e);
        }

        self::assertSame(['1.0', '2.1', '3.3'], self::batchMessages($server));
        self::assertSame(1, $server->subscribes);
        self::assertCount(1, $server->unsubscribes, 'the control inbox is released');
        self::assertSame([$this->fastUploadNuid($transport)], $this->purgedNuids($transport));
        self::assertGreaterThan(array_search('fi 3.3', $log, true), array_search('write ' . self::PURGE, $log, true), implode(', ', $log));
    }

    /**
     * A commit answered with an earlier end (count 2 of 3): the FastBatchException surfaces, settle() sends nothing
     * after the commit, the new NUID is purged once, and no meta is written.
     */
    public function testAFastUploadWhoseCommitIsAnsweredWithAnEarlierEndPurgesAndWritesNoMeta(): void
    {
        $log = [];
        [$client, $server, $transport] = $this->fastIngestClient(
            [self::LOOKUP => $this->notFound(), self::PURGE => '{"success":true,"purged":2}'],
            self::startsAndCommits(2),
            $log,
        );
        $bucket = new ObjectStoreBucket($client, $client->jetStream(), 'assets', 4);

        try {
            $this->uploadFast($bucket, 'putFast', 'abcdefghij');
            self::fail('a batch that ended before its commit must fail the upload');
        } catch (FastBatchException $e) {
            self::assertSame(2, $e->pubAck?->batchCount);
        }

        self::assertSame(['1.0', '2.1', '3.2'], $server->sequenceAndOperations());
        self::assertSame([$this->fastUploadNuid($transport)], $this->purgedNuids($transport));
        self::assertNotContains('write ' . self::META . $this->encodeName('logo.txt'), $log);
    }

    /**
     * The meta step is put()'s (#325): a meta whose answer never comes may have been stored, so the upload purges
     * nothing, neither its own chunks nor the previous revision's, and the TimeoutException goes through.
     */
    #[DataProvider('fastUploads')]
    public function testAFastUploadWhoseMetaGetsNoAnswerPurgesNothing(string $method): void
    {
        $log = [];
        [$client, $server, $transport] = $this->fastIngestClient([self::LOOKUP => $this->previousRevision(), self::META => null], self::startsAndCommits(3), $log);
        $bucket = new ObjectStoreBucket($client, $client->jetStream(), 'assets', 4);

        try {
            $this->uploadFast($bucket, $method, 'abcdefghij');
            self::fail('a meta whose answer never comes must fail the upload');
        } catch (TimeoutException) {
            // The outcome is unknown: the meta may be stored.
        }

        self::assertSame(['1.0', '2.1', '3.2'], $server->sequenceAndOperations());
        self::assertContains('write ' . self::META . $this->encodeName('logo.txt'), $log);
        self::assertSame([], $this->purgedNuids($transport), 'no chunks are purged when the meta may be stored');
    }

    /**
     * A meta the server refuses was not stored: the new chunks are purged, and only those, as put() does (#325).
     */
    #[DataProvider('fastUploads')]
    public function testAFastUploadWhoseMetaIsRefusedPurgesOnlyTheNewChunks(string $method): void
    {
        $refusal = '{"error":{"code":400,"err_code":10054,"description":"message size exceeds maximum allowed"}}';
        $log = [];
        [$client, , $transport] = $this->fastIngestClient(
            [self::LOOKUP => $this->previousRevision(), self::META => $refusal, self::PURGE => '{"success":true,"purged":3}'],
            self::startsAndCommits(3),
            $log,
        );
        $bucket = new ObjectStoreBucket($client, $client->jetStream(), 'assets', 4);

        try {
            $this->uploadFast($bucket, $method, 'abcdefghij');
            self::fail('a refused meta must fail the upload');
        } catch (JetStreamException $e) {
            self::assertSame(10054, $e->getErrCode());
        }

        self::assertSame([$this->fastUploadNuid($transport)], $this->purgedNuids($transport), 'the new chunks are purged, the previous revision is kept');
    }

    /**
     * A fast upload over an object: the previous revision's lookup, its answer held back 50 ms, is answered before the
     * meta's HPUB is written (#325), the meta names the three chunks and the digest, and the previous revision's
     * chunks are purged after it.
     */
    #[DataProvider('fastUploads')]
    public function testAFastUploadReadsThePreviousRevisionBeforeItsMetaAndPurgesIt(string $method): void
    {
        $log = [];
        [$client, , $transport] = $this->fastIngestClient(
            [self::LOOKUP => $this->previousRevision(), self::META => $this->pubAck(9), self::PURGE => '{"success":true,"purged":4}'],
            self::startsAndCommits(3),
            $log,
            [self::LOOKUP => 0.05],
        );
        $bucket = new ObjectStoreBucket($client, $client->jetStream(), 'assets', 4);

        $stored = $this->uploadFast($bucket, $method, 'abcdefghij');

        self::assertSame(10, $stored->size);
        self::assertSame(3, $stored->chunks);
        self::assertSame($this->digestOf('abcdefghij'), $stored->digest);
        $answered = array_search('answer ' . self::LOOKUP, $log, true);
        $metaWritten = array_search('write ' . self::META . $this->encodeName('logo.txt'), $log, true);
        self::assertIsInt($answered, 'the lookup was answered');
        self::assertIsInt($metaWritten, 'the meta was written');
        self::assertLessThan($metaWritten, $answered, 'the lookup is answered before the meta is written: ' . implode(', ', $log));
        self::assertSame([self::OLD_NUID], $this->purgedNuids($transport));
        $meta = implode('', array_filter($transport->writes, static fn(string $write): bool => str_starts_with($write, 'HPUB ' . self::META)));
        self::assertStringContainsString('"chunks":3', $meta);
        self::assertStringContainsString('"nuid":"' . $this->fastUploadNuid($transport) . '"', $meta);
    }

    /**
     * A bucket without `allow_batched` (10205 at the first chunk): after the cleanup, the upload throws a
     * JetStreamException that names the bucket and the ways to set the flag, with code 400, err_code 10205 and the
     * server's error as its previous. Only the first chunk was sent, and the new NUID is purged once.
     */
    #[DataProvider('fastUploads')]
    public function testAFastUploadToABucketWithoutAllowBatchedNamesTheBucketAndTheWaysToAllowIt(string $method): void
    {
        $log = [];
        [$client, $server, $transport] = $this->fastIngestClient(
            [self::LOOKUP => $this->notFound(), self::PURGE => '{"success":true,"purged":0}'],
            static fn(array $m): array => $m['op'] === 0 ? [self::BATCH_PUBLISH_DISABLED] : [],
            $log,
        );
        $bucket = new ObjectStoreBucket($client, $client->jetStream(), 'assets', 4);

        try {
            $this->uploadFast($bucket, $method, 'abcdefghij');
            self::fail('a bucket without allow_batched must fail the upload');
        } catch (JetStreamException $e) {
            self::assertSame(JetStreamException::class, $e::class);
            self::assertSame(
                'Object Store bucket "assets" does not allow fast-ingest uploads (batch publish is disabled): create the bucket'
                . ' with new ObjectStoreConfig(allowBatched: true) (or the option allow_batched), or call enableFastIngest()'
                . ' on the existing bucket',
                $e->getMessage(),
            );
            self::assertSame(400, $e->getCode());
            self::assertSame(10205, $e->getErrCode());
            $original = $e->getPrevious();
            self::assertInstanceOf(JetStreamException::class, $original);
            self::assertSame('batch publish is disabled', $original->getMessage());
            self::assertSame(10205, $original->getErrCode());
        }

        self::assertSame(['1.0'], $server->sequenceAndOperations());
        self::assertSame([$this->fastUploadNuid($transport)], $this->purgedNuids($transport));
    }

    /**
     * A server before 2.14 answers the first chunk with a plain PubAck: it stored the chunk as a plain publish. The
     * UnsupportedFeatureException surfaces, nothing more was sent, and the new NUID is purged once.
     */
    #[DataProvider('fastUploads')]
    public function testAFastUploadToAServerBefore214PurgesTheChunkItStoredAsAPlainPublish(string $method): void
    {
        $log = [];
        [$client, $server, $transport] = $this->fastIngestClient(
            [self::LOOKUP => $this->notFound(), self::PURGE => '{"success":true,"purged":1}'],
            static fn(array $m): array => ['{"stream":"OBJ_assets","seq":7}'],
            $log,
        );
        $bucket = new ObjectStoreBucket($client, $client->jetStream(), 'assets', 4);

        try {
            $this->uploadFast($bucket, $method, 'abcdefghij');
            self::fail('a server before 2.14 must fail the upload');
        } catch (UnsupportedFeatureException $e) {
            self::assertSame('allow_batched', $e->feature);
        }

        self::assertSame(['1.0'], $server->sequenceAndOperations());
        self::assertSame([$this->fastUploadNuid($transport)], $this->purgedNuids($transport));
    }

    /**
     * A client that was never connected: the control inbox's subscribe fails, nothing was sent, and the purge fails at
     * once. The subscribe's ConnectionException surfaces, and nothing at all is written.
     */
    #[DataProvider('fastUploads')]
    public function testAFastUploadOnAClientThatIsNotConnectedWritesNothing(string $method): void
    {
        $transport = new FakeTransport([self::INFO_2_14 . "\r\n", "PONG\r\n"]);
        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 300, pingIntervalSeconds: 0), $transport));
        $bucket = new ObjectStoreBucket($client, $client->jetStream(), 'assets', 4);

        try {
            $this->uploadFast($bucket, $method, 'abcdefghij');
            self::fail('an upload on a client that is not connected must fail');
        } catch (ConnectionException $e) {
            self::assertSame('Connection is not open', $e->getMessage());
        }

        delay(0.05);
        self::assertSame([], $transport->writes);
    }

    /** @return iterable<string, array{string, int, int, int, string}> */
    public static function settingsOutOfRange(): iterable
    {
        foreach (['putFast', 'putStreamFast'] as $method) {
            yield $method . ', flow 0' => [$method, 0, 2, 300, 'Fast batch flow must be between 1 and 65535, 0 given'];
            yield $method . ', maxOutstandingAcks 4' => [$method, 100, 4, 300, 'Fast batch maxOutstandingAcks must be between 1 and 3, 4 given'];
            yield $method . ', ackTimeoutMs 0' => [$method, 100, 2, 0, 'Fast batch ackTimeoutMs must be greater than zero, 0 given'];
        }
    }

    /**
     * A setting out of range fails the upload with FastPublisher's JetStreamException before anything is sent: the
     * publisher is constructed before the previous revision's lookup starts. The lookup runs in a fiber of its own and
     * writes at the next suspension, so nothing written is checked after a delay.
     */
    #[DataProvider('settingsOutOfRange')]
    public function testAFastUploadWithASettingOutOfRangeSendsNothing(string $method, int $flow, int $maxOutstandingAcks, int $ackTimeoutMs, string $message): void
    {
        $log = [];
        [$client, , $transport] = $this->fastIngestClient([self::LOOKUP => $this->notFound()], self::startsAndCommits(1), $log);
        $bucket = new ObjectStoreBucket($client, $client->jetStream(), 'assets', 4);
        $written = count($transport->writes);

        $upload = $method === 'putFast'
            ? $bucket->putFast('logo.txt', 'abc', [], null, $flow, $maxOutstandingAcks, $ackTimeoutMs)
            : $bucket->putStreamFast('logo.txt', static fn(): ?string => null, [], $flow, $maxOutstandingAcks, $ackTimeoutMs);

        try {
            $upload->await();
            self::fail('a setting out of range must fail the upload');
        } catch (JetStreamException $e) {
            self::assertSame($message, $e->getMessage());
        }

        delay(0.05);
        self::assertSame($written, count($transport->writes), 'nothing was written: ' . implode(' | ', array_slice($transport->writes, $written)));
    }

    /**
     * An empty object name is refused with put()'s JetStreamException ('Invalid object name') before anything is sent.
     */
    #[DataProvider('fastUploads')]
    public function testAFastUploadWithAnEmptyNameSendsNothing(string $method): void
    {
        $log = [];
        [$client, , $transport] = $this->fastIngestClient([self::LOOKUP => $this->notFound()], self::startsAndCommits(1), $log);
        $bucket = new ObjectStoreBucket($client, $client->jetStream(), 'assets', 4);
        $written = count($transport->writes);

        $upload = $method === 'putFast'
            ? $bucket->putFast('', 'abc')
            : $bucket->putStreamFast('', static fn(): ?string => null);

        try {
            $upload->await();
            self::fail('an empty name must fail the upload');
        } catch (JetStreamException $e) {
            self::assertSame('Invalid object name', $e->getMessage());
        }

        delay(0.05);
        self::assertSame($written, count($transport->writes), 'nothing was written: ' . implode(' | ', array_slice($transport->writes, $written)));
    }

    /**
     * The batch's shape for putFast(): every chunk but the last is added and the last one commits (1.0, 2.1, 3.2),
     * each reply subject asks for gap mode `fail` and the flow given, and the chunks are sliced in order.
     */
    public function testAFastUploadAddsEveryChunkButTheLastAndCommitsTheLastInGapModeFail(): void
    {
        $log = [];
        [$client, $server] = $this->fastIngestClient([self::LOOKUP => $this->notFound(), self::META => $this->pubAck(9)], self::startsAndCommits(3), $log);
        $bucket = new ObjectStoreBucket($client, $client->jetStream(), 'assets', 4);

        $stored = $bucket->putFast('logo.txt', 'abcdefghij', flow: 7)->await();

        self::assertSame(3, $stored->chunks);
        self::assertSame(['1.0', '2.1', '3.2'], $server->sequenceAndOperations());
        self::assertSame(['abcd', 'efgh', 'ij'], array_column($server->messages, 'payload'));
        self::assertSame(['fail', 'fail', 'fail'], array_column($server->messages, 'gap'));
        self::assertSame([7, 7, 7], array_column($server->messages, 'flow'));
    }

    /** @return iterable<string, array{string, list<string>}> */
    public static function oneChunkAndEmptyObjects(): iterable
    {
        yield 'one chunk' => ['abc', ['1.2']];
        yield 'one full chunk' => ['abcd', ['1.2']];
        yield 'empty' => ['', []];
    }

    /**
     * putFast(): a one-chunk object is a batch of one, its commit at 1 (1.2); an empty object sends no batch and
     * subscribes no control inbox, only the meta (chunks 0).
     *
     * @param list<string> $expected
     */
    #[DataProvider('oneChunkAndEmptyObjects')]
    public function testAOneChunkFastUploadIsABatchOfOneAndAnEmptyOneSendsNoBatch(string $data, array $expected): void
    {
        $log = [];
        [$client, $server] = $this->fastIngestClient([self::LOOKUP => $this->notFound(), self::META => $this->pubAck(9)], self::startsAndCommits(1), $log);
        $bucket = new ObjectStoreBucket($client, $client->jetStream(), 'assets', 4);

        $stored = $this->uploadFast($bucket, 'putFast', $data);

        self::assertSame($expected, $server->sequenceAndOperations());
        self::assertSame(count($expected), $stored->chunks);
        self::assertSame(strlen($data), $stored->size);
        self::assertSame($expected === [] ? 0 : 1, $server->subscribes);
        self::assertContains('write ' . self::META . $this->encodeName('logo.txt'), $log);
    }

    /** @return iterable<string, array{list<string>, list<string>, list<string>}> */
    public static function producedBlocks(): iterable
    {
        yield 'two blocks on chunk boundaries' => [['abcd', 'efgh'], ['1.0', '2.2'], ['abcd', 'efgh']];
        yield 'one block of a chunk and a half' => [['abcdef'], ['1.0', '2.2'], ['abcd', 'ef']];
        yield 'one block of two chunks and a half' => [['abcdefghij'], ['1.0', '2.1', '3.2'], ['abcd', 'efgh', 'ij']];
        yield 'an empty block, then a short one' => [['', 'abc'], ['1.2'], ['abc']];
        yield 'only an empty block' => [[''], [], []];
    }

    /**
     * putStreamFast() re-chunks the producer's blocks to the chunk size (4) and holds one chunk back, so that the last
     * chunk is the commit; a producer that returns only an empty block sends no batch and subscribes nothing.
     *
     * @param list<string> $blocks
     * @param list<string> $expected
     * @param list<string> $payloads
     */
    #[DataProvider('producedBlocks')]
    public function testAStreamedFastUploadHoldsTheLastChunkBackForTheCommit(array $blocks, array $expected, array $payloads): void
    {
        $log = [];
        [$client, $server] = $this->fastIngestClient([self::LOOKUP => $this->notFound(), self::META => $this->pubAck(9)], self::startsAndCommits(count($expected)), $log);
        $bucket = new ObjectStoreBucket($client, $client->jetStream(), 'assets', 4);

        $stored = $bucket->putStreamFast('logo.txt', static function () use (&$blocks): ?string {
            return array_shift($blocks);
        })->await();

        self::assertSame($expected, $server->sequenceAndOperations());
        self::assertSame($payloads, array_column($server->messages, 'payload'));
        self::assertSame(count($expected), $stored->chunks);
        self::assertSame($this->digestOf(implode('', $payloads)), $stored->digest);
        self::assertSame($expected === [] ? 0 : 1, $server->subscribes);
    }

    /** @return iterable<string, array{?string, ?string}> */
    public static function descriptions(): iterable
    {
        yield 'none' => [null, null];
        yield 'empty' => ['', null];
        yield 'set' => ['The logo', 'The logo'];
    }

    /**
     * putFast() writes the description into the meta as put() does: only a non-empty one.
     */
    #[DataProvider('descriptions')]
    public function testAFastUploadWritesTheDescriptionAsPutDoes(?string $description, ?string $expected): void
    {
        $log = [];
        [$client, , $transport] = $this->fastIngestClient([self::LOOKUP => $this->notFound(), self::META => $this->pubAck(9)], self::startsAndCommits(1), $log);
        $bucket = new ObjectStoreBucket($client, $client->jetStream(), 'assets', 4);

        $stored = $bucket->putFast('logo.txt', 'abc', [], $description)->await();

        self::assertSame($expected ?? '', $stored->description);
        $meta = implode('', array_filter($transport->writes, static fn(string $write): bool => str_starts_with($write, 'HPUB ' . self::META)));
        self::assertNotSame('', $meta);
        if ($expected === null) {
            self::assertStringNotContainsString('"description"', $meta);
        } else {
            self::assertStringContainsString('"description":"' . $expected . '"', $meta);
        }
    }

    /**
     * The notices that do not end the batch reach the client's error listener: a control reply that is not JSON comes
     * to NatsOptions::$errorListener as a FastBatchException, and the upload goes on and stores the object.
     */
    public function testANoticeOfTheBatchReachesTheErrorListener(): void
    {
        $errors = [];
        $log = [];
        [$client] = $this->fastIngestClient(
            [self::LOOKUP => $this->notFound(), self::META => $this->pubAck(9)],
            static fn(array $m): array => match ($m['op']) {
                0 => [self::flowAck(0)],
                1 => ['not json'],
                2 => [self::batchPubAck($m['reply'], 3)],
                default => [],
            },
            $log,
            [],
            static function (\Throwable $error) use (&$errors): void {
                $errors[] = $error;
            },
        );
        $bucket = new ObjectStoreBucket($client, $client->jetStream(), 'assets', 4);

        $stored = $bucket->putFast('logo.txt', 'abcdefghij')->await();

        self::assertSame(3, $stored->chunks);
        self::assertCount(1, $errors);
        self::assertInstanceOf(FastBatchException::class, $errors[0]);
        self::assertStringContainsString('malformed control reply: not json', $errors[0]->getMessage());
    }

    /**
     * enableFastIngest() updates the backing stream with allow_batched=true, keeping the rest of its config, and returns
     * the StreamInfo of the update.
     */
    public function testEnableFastIngest(): void
    {
        $info = '{"config":{"name":"OBJ_assets","subjects":["$O.assets.>"],"max_bytes":1000}}';
        $updated = '{"config":{"name":"OBJ_assets","allow_batched":true,"max_bytes":1000}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.14.10","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($info), $info),       // STREAM.INFO
            sprintf("MSG _INBOX.b 2 %d\r\n%s\r\n", strlen($updated), $updated), // STREAM.UPDATE
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $stream = $client->jetStream()->objectStore('assets')->enableFastIngest()->await();

        self::assertSame('OBJ_assets', $stream->name);
        self::assertSame(['name' => 'OBJ_assets', 'allow_batched' => true, 'max_bytes' => 1000], $stream->raw['config'] ?? null);
        self::assertStringContainsString('$JS.API.STREAM.INFO.OBJ_assets', $transport->writes[3]);
        self::assertStringContainsString('$JS.API.STREAM.UPDATE.OBJ_assets', $transport->writes[4]);
        self::assertStringContainsString('"allow_batched":true', $transport->writes[4]);
        self::assertStringContainsString('"max_bytes":1000', $transport->writes[4]);
    }

    /**
     * A STREAM.INFO, STREAM.CREATE or STREAM.UPDATE reply for `assets` whose config holds a TTL of 60 s, 4096 bytes,
     * compression and fast ingest, the way an existing bucket created with them reads back (#390).
     */
    private const ASSETS_WITH_LIMITS = '{"config":{"name":"OBJ_assets","subjects":["$O.assets.C.>","$O.assets.M.>"],'
        . '"max_age":60000000000,"max_bytes":4096,"compression":"s2","allow_batched":true}}';

    /**
     * The STREAM.CREATE and STREAM.UPDATE requests written, in write order (#390): the API subject after
     * `$JS.API.STREAM.` (e.g. `UPDATE.OBJ_assets`) and the config decoded from the body.
     *
     * @return list<array{subject: string, config: array<string,mixed>}>
     */
    private static function streamChangeRequests(FakeTransport $transport): array
    {
        $written = implode('', $transport->writes);
        preg_match_all('/PUB \$JS\.API\.STREAM\.((?:CREATE|UPDATE)\.\S+) \S+ (\d+)\r\n/', $written, $heads, PREG_OFFSET_CAPTURE | PREG_SET_ORDER);

        $requests = [];
        foreach ($heads as $head) {
            $payload = substr($written, $head[0][1] + strlen($head[0][0]), (int) $head[2][0]);
            $config = json_decode($payload, true, 16, JSON_THROW_ON_ERROR);
            self::assertIsArray($config);
            /** @var array<string,mixed> $config */
            $requests[] = ['subject' => $head[1][0], 'config' => $config];
        }

        return $requests;
    }

    /**
     * The subjects of the JetStream API requests written, in write order (#390).
     *
     * @return list<string>
     */
    private static function jetStreamApiRequestSubjects(FakeTransport $transport): array
    {
        preg_match_all('/^PUB (\$JS\.API\.\S+) /m', implode('', $transport->writes), $matches);

        return $matches[1];
    }

    /**
     * $config with its keys sorted: create() and an update put `name` and `subjects` in different places, so two
     * configs with equal fields are compared without their key order, but still strictly on types (#390).
     *
     * @param array<string,mixed> $config
     * @return array<string,mixed>
     */
    private static function sortedByKey(array $config): array
    {
        ksort($config);

        return $config;
    }

    /**
     * A connected handle of the bucket `assets` whose requests are answered by $replies (JSON API replies) in order
     * (#390).
     *
     * @param list<string> $replies
     * @return array{transport: FakeTransport, store: ObjectStoreBucket}
     */
    private function storeAnswering(array $replies): array
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.14.10","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, array_map(
            static fn(string $reply): string => sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($reply), $reply),
            $replies,
        ));

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        return ['transport' => $transport, 'store' => $client->jetStream()->objectStore('assets')];
    }

    /**
     * The same options as a typed config and as raw stream fields (#390).
     *
     * @return iterable<string, array{ObjectStoreConfig|array<string,mixed>}>
     */
    public static function ttlSizeAndCompressionOptions(): iterable
    {
        yield 'typed config' => [new ObjectStoreConfig(ttlSeconds: 60, maxBytes: 4096, compression: 's2')];
        yield 'raw stream fields' => [['max_age' => 60_000_000_000, 'max_bytes' => 4096, 'compression' => 's2']];
    }

    /**
     * updateBucket() (nats.go UpdateObjectStore, #390) writes exactly one JetStream API request, a STREAM.UPDATE whose
     * config is the one create() writes for the same options: the bucket's chunk and meta subjects, the Object Store
     * defaults, and the options, with no description (#394).
     *
     * @param ObjectStoreConfig|array<string,mixed> $options
     */
    #[DataProvider('ttlSizeAndCompressionOptions')]
    public function testUpdateBucketSendsTheConfigCreateSendsAsOneStreamUpdate(ObjectStoreConfig|array $options): void
    {
        $created = $this->storeAnswering([self::ASSETS_WITH_LIMITS]);
        $created['store']->create($options)->await();
        $updated = $this->storeAnswering([self::ASSETS_WITH_LIMITS]);
        $updated['store']->updateBucket($options)->await();

        self::assertSame(['$JS.API.STREAM.UPDATE.OBJ_assets'], self::jetStreamApiRequestSubjects($updated['transport']));
        $createRequests = self::streamChangeRequests($created['transport']);
        $updateRequests = self::streamChangeRequests($updated['transport']);
        self::assertSame(['CREATE.OBJ_assets'], array_column($createRequests, 'subject'));
        self::assertSame(['UPDATE.OBJ_assets'], array_column($updateRequests, 'subject'));
        self::assertSame(self::sortedByKey($createRequests[0]['config']), self::sortedByKey($updateRequests[0]['config']));

        $config = $updateRequests[0]['config'];
        self::assertSame('OBJ_assets', $config['name'] ?? null);
        self::assertSame(['$O.assets.C.>', '$O.assets.M.>'], $config['subjects'] ?? null);
        self::assertArrayNotHasKey('description', $config);
        self::assertSame(true, $config['allow_direct'] ?? null);
        self::assertSame(true, $config['allow_rollup_hdrs'] ?? null);
        self::assertSame('new', $config['discard'] ?? null);
        self::assertSame(60_000_000_000, $config['max_age'] ?? null);
        self::assertSame(4096, $config['max_bytes'] ?? null);
        self::assertSame('s2', $config['compression'] ?? null);
    }

    /**
     * updateBucket()'s options are the bucket's whole config, not a patch (#390): `new ObjectStoreConfig()` writes no
     * max_age, max_bytes, compression, allow_batched or description (#394), although the server's answers carry the
     * first four the way the existing bucket's STREAM.INFO would, and `new ObjectStoreConfig(allowBatched: true)`
     * writes allow_batched true.
     */
    public function testUpdateBucketSendsTheWholeConfigNotAPatch(): void
    {
        $defaults = $this->storeAnswering([self::ASSETS_WITH_LIMITS, self::ASSETS_WITH_LIMITS]);
        $defaults['store']->updateBucket(new ObjectStoreConfig())->await();
        $batched = $this->storeAnswering([self::ASSETS_WITH_LIMITS, self::ASSETS_WITH_LIMITS]);
        $batched['store']->updateBucket(new ObjectStoreConfig(allowBatched: true))->await();

        $defaultsRequests = self::streamChangeRequests($defaults['transport']);
        self::assertSame(['UPDATE.OBJ_assets'], array_column($defaultsRequests, 'subject'));
        $config = $defaultsRequests[0]['config'];
        self::assertArrayNotHasKey('max_age', $config);
        self::assertArrayNotHasKey('max_bytes', $config);
        self::assertArrayNotHasKey('compression', $config);
        self::assertArrayNotHasKey('allow_batched', $config);
        self::assertArrayNotHasKey('description', $config);

        $batchedRequests = self::streamChangeRequests($batched['transport']);
        self::assertSame(['UPDATE.OBJ_assets'], array_column($batchedRequests, 'subject'));
        self::assertSame(true, $batchedRequests[0]['config']['allow_batched'] ?? null);
    }

    /**
     * createOrUpdateBucket() (nats.go CreateOrUpdateObjectStore, #390) writes create()'s config as STREAM.CREATE first
     * and, when the server answers err_code 10058 (the bucket exists with another config), the same config as
     * STREAM.UPDATE, with the bucket's own subjects.
     */
    public function testCreateOrUpdateBucketSendsTheSameConfigAsStreamUpdateWhenTheBucketExists(): void
    {
        $store = $this->storeAnswering([
            '{"error":{"code":400,"err_code":10058,"description":"stream name already in use with a different configuration"}}',
            self::ASSETS_WITH_LIMITS,
        ]);
        $store['store']->createOrUpdateBucket(new ObjectStoreConfig(ttlSeconds: 60, maxBytes: 4096, compression: 's2'))->await();

        $requests = self::streamChangeRequests($store['transport']);
        self::assertSame(['CREATE.OBJ_assets', 'UPDATE.OBJ_assets'], array_column($requests, 'subject'));
        self::assertSame(self::sortedByKey($requests[0]['config']), self::sortedByKey($requests[1]['config']));
        self::assertSame(['$O.assets.C.>', '$O.assets.M.>'], $requests[1]['config']['subjects'] ?? null);
        self::assertSame(true, $requests[1]['config']['allow_rollup_hdrs'] ?? null);
        self::assertSame(60_000_000_000, $requests[1]['config']['max_age'] ?? null);
    }

    // ─── create() of a bucket that differs only in its description (#394) ─────────────────────────

    /** The server's answer to a STREAM.CREATE of a bucket that exists with another config. */
    private const NAME_IN_USE = '{"error":{"code":400,"err_code":10058,"description":"stream name already in use with a different configuration"}}';

    /**
     * STREAM.INFO of `assets` as an earlier release of this client made it, with `max_bytes` 4096: its default
     * description and the other fields a real bucket reports.
     */
    private const ASSETS_WITH_THE_OLD_DESCRIPTION = '{"config":{"name":"OBJ_assets","subjects":["$O.assets.C.>","$O.assets.M.>"],'
        . '"description":"Object Store bucket assets","retention":"limits","max_consumers":-1,"max_msgs":-1,'
        . '"max_bytes":4096,"max_age":0,"max_msgs_per_subject":-1,"max_msg_size":-1,"storage":"file","num_replicas":1,'
        . '"duplicate_window":120000000000,"discard":"new","allow_direct":true,"allow_rollup_hdrs":true},"state":{"messages":0}}';

    /** STREAM.INFO of `assets` as nats.go makes it: no description. */
    private const ASSETS_WITHOUT_A_DESCRIPTION = '{"config":{"name":"OBJ_assets","subjects":["$O.assets.C.>","$O.assets.M.>"],'
        . '"retention":"limits","max_bytes":4096,"storage":"file","num_replicas":1,"discard":"new","allow_direct":true,'
        . '"allow_rollup_hdrs":true},"state":{"messages":0}}';

    /** The reply to the STREAM.CREATE sent once more with the bucket's description. */
    private const ASSETS_CREATED_WITH_ITS_DESCRIPTION = '{"config":{"name":"OBJ_assets","subjects":["$O.assets.C.>","$O.assets.M.>"],'
        . '"description":"Object Store bucket assets","max_bytes":4096},"state":{"messages":2}}';

    /**
     * create() without a description of a bucket whose description is the only difference (#394): after the server's
     * 10058, create() reads the bucket and sends the same STREAM.CREATE once more with the bucket's description and
     * nothing else changed, never a STREAM.UPDATE, and returns that second reply's StreamInfo. The first request
     * carries no description at all (nats.go parity: a new bucket gets none).
     */
    public function testCreateOfABucketThatDiffersOnlyInItsDescriptionSendsTheCreateOnceMoreWithThatDescription(): void
    {
        $store = $this->storeAnswering([self::NAME_IN_USE, self::ASSETS_WITH_THE_OLD_DESCRIPTION, self::ASSETS_CREATED_WITH_ITS_DESCRIPTION]);
        $info = $store['store']->create(new ObjectStoreConfig(maxBytes: 4096))->await();

        self::assertSame(
            ['$JS.API.STREAM.CREATE.OBJ_assets', '$JS.API.STREAM.INFO.OBJ_assets', '$JS.API.STREAM.CREATE.OBJ_assets'],
            self::jetStreamApiRequestSubjects($store['transport']),
        );
        $requests = self::streamChangeRequests($store['transport']);
        self::assertArrayNotHasKey('description', $requests[0]['config']);
        self::assertSame(
            self::sortedByKey(array_merge($requests[0]['config'], ['description' => 'Object Store bucket assets'])),
            self::sortedByKey($requests[1]['config']),
        );
        self::assertSame(json_decode(self::ASSETS_CREATED_WITH_ITS_DESCRIPTION, true, 16, JSON_THROW_ON_ERROR), $info->raw);
    }

    /**
     * create() of a bucket that differs in more than its description (#394): the STREAM.CREATE sent once more with the
     * bucket's description is refused with 10058 as well, and that refusal is the call's answer, a plain
     * JetStreamException. Nothing else is sent.
     */
    public function testCreateOfABucketThatDiffersInMoreThanItsDescriptionThrowsTheSecondRefusal(): void
    {
        $store = $this->storeAnswering([self::NAME_IN_USE, self::ASSETS_WITH_THE_OLD_DESCRIPTION, self::NAME_IN_USE]);

        try {
            $store['store']->create()->await();
            self::fail('Expected a JetStreamException');
        } catch (JetStreamException $e) {
            self::assertSame(JetStreamException::class, $e::class);
            self::assertSame(10058, $e->getErrCode());
        }

        self::assertSame(
            ['$JS.API.STREAM.CREATE.OBJ_assets', '$JS.API.STREAM.INFO.OBJ_assets', '$JS.API.STREAM.CREATE.OBJ_assets'],
            self::jetStreamApiRequestSubjects($store['transport']),
        );
    }

    /**
     * create() with a description of its own (#394), as a typed config and as a raw array: the caller asked for that
     * description, so the server's 10058 is the answer at once. The bucket is not read and no second create is sent.
     */
    public function testCreateWithADescriptionOfItsOwnThrowsTheRefusalWithoutALookup(): void
    {
        foreach ([new ObjectStoreConfig(description: 'mine'), ['description' => 'mine']] as $options) {
            $store = $this->storeAnswering([self::NAME_IN_USE, self::ASSETS_WITH_THE_OLD_DESCRIPTION, self::ASSETS_CREATED_WITH_ITS_DESCRIPTION]);

            try {
                $store['store']->create($options)->await();
                self::fail('Expected a JetStreamException');
            } catch (JetStreamException $e) {
                self::assertSame(10058, $e->getErrCode());
            }

            self::assertSame(['$JS.API.STREAM.CREATE.OBJ_assets'], self::jetStreamApiRequestSubjects($store['transport']));
        }
    }

    /**
     * create() of a bucket that has no description (#394): its description cannot be what differs, so a second create
     * would get the same answer. The call throws the 10058 after the lookup and sends nothing else.
     */
    public function testCreateOfABucketWithoutADescriptionThrowsTheRefusalAfterTheLookup(): void
    {
        $store = $this->storeAnswering([self::NAME_IN_USE, self::ASSETS_WITHOUT_A_DESCRIPTION, self::ASSETS_CREATED_WITH_ITS_DESCRIPTION]);

        try {
            $store['store']->create()->await();
            self::fail('Expected a JetStreamException');
        } catch (JetStreamException $e) {
            self::assertSame(10058, $e->getErrCode());
        }

        self::assertSame(
            ['$JS.API.STREAM.CREATE.OBJ_assets', '$JS.API.STREAM.INFO.OBJ_assets'],
            self::jetStreamApiRequestSubjects($store['transport']),
        );
    }

    /**
     * create() whose lookup of the existing bucket is refused (#394; here 404/10059, the bucket deleted in between):
     * the call throws the create's 10058, not the lookup's error, and sends nothing else.
     */
    public function testCreateWhoseLookupIsRefusedThrowsTheFirstRefusal(): void
    {
        $store = $this->storeAnswering([
            self::NAME_IN_USE,
            '{"error":{"code":404,"err_code":10059,"description":"stream not found"}}',
            self::ASSETS_CREATED_WITH_ITS_DESCRIPTION,
        ]);

        try {
            $store['store']->create()->await();
            self::fail('Expected a JetStreamException');
        } catch (JetStreamException $e) {
            self::assertSame(10058, $e->getErrCode());
        }

        self::assertSame(
            ['$JS.API.STREAM.CREATE.OBJ_assets', '$JS.API.STREAM.INFO.OBJ_assets'],
            self::jetStreamApiRequestSubjects($store['transport']),
        );
    }

    /**
     * create() with a raw `duplicate_window` of its own, of a bucket without a window or a description (#399): the
     * Object Store has no default window (nats.go's `CreateObjectStore` sends none), so a window in its config is
     * always the caller's and is never left out of a second create, as KeyValueBucket::create() leaves out its default
     * one. No correction applies, and the call throws the first 10058 after the lookup.
     */
    public function testCreateNeverLeavesARawDuplicateWindowOut(): void
    {
        $store = $this->storeAnswering([self::NAME_IN_USE, self::ASSETS_WITHOUT_A_DESCRIPTION, self::ASSETS_CREATED_WITH_ITS_DESCRIPTION]);

        try {
            $store['store']->create(['duplicate_window' => 30_000_000_000])->await();
            self::fail('Expected a JetStreamException');
        } catch (JetStreamException $e) {
            self::assertSame(JetStreamException::class, $e::class);
            self::assertSame(10058, $e->getErrCode());
        }

        self::assertSame(
            ['$JS.API.STREAM.CREATE.OBJ_assets', '$JS.API.STREAM.INFO.OBJ_assets'],
            self::jetStreamApiRequestSubjects($store['transport']),
        );
        self::assertSame(30_000_000_000, self::streamChangeRequests($store['transport'])[0]['config']['duplicate_window'] ?? null);
    }

    /**
     * create() and updateBucket() without a description send no `description` key (#394, nats.go parity: nats.go sends
     * the caller's description, empty by default, and leaves an empty one out). An update therefore clears the
     * description an earlier release of this client gave the bucket.
     */
    public function testCreateAndUpdateBucketWithoutADescriptionSendNone(): void
    {
        $created = $this->storeAnswering([self::ASSETS_CREATED_WITH_ITS_DESCRIPTION]);
        $created['store']->create()->await();
        $updated = $this->storeAnswering([self::ASSETS_CREATED_WITH_ITS_DESCRIPTION]);
        $updated['store']->updateBucket(new ObjectStoreConfig())->await();

        $createRequests = self::streamChangeRequests($created['transport']);
        $updateRequests = self::streamChangeRequests($updated['transport']);
        self::assertSame(['CREATE.OBJ_assets'], array_column($createRequests, 'subject'));
        self::assertSame(['UPDATE.OBJ_assets'], array_column($updateRequests, 'subject'));
        self::assertArrayNotHasKey('description', $createRequests[0]['config']);
        self::assertArrayNotHasKey('description', $updateRequests[0]['config']);
    }

    /**
     * createOrUpdateBucket() of a bucket the server creates (#390) writes the STREAM.CREATE and nothing else.
     */
    public function testCreateOrUpdateBucketOfANewBucketSendsOnlyTheCreate(): void
    {
        $store = $this->storeAnswering([self::ASSETS_WITH_LIMITS, self::ASSETS_WITH_LIMITS]);
        $store['store']->createOrUpdateBucket(new ObjectStoreConfig(ttlSeconds: 60))->await();

        self::assertSame(['$JS.API.STREAM.CREATE.OBJ_assets'], self::jetStreamApiRequestSubjects($store['transport']));
    }

    /**
     * updateBucket() of a bucket that does not exist (#390): the server's 404/10059 comes out as its plain
     * JetStreamException, and the call wrote nothing but the one STREAM.UPDATE, so nothing is created.
     */
    public function testUpdateBucketOfAMissingBucketPassesTheServers10059OnAndSendsNothingElse(): void
    {
        $store = $this->storeAnswering(['{"error":{"code":404,"err_code":10059,"description":"stream not found"}}']);

        try {
            $store['store']->updateBucket(new ObjectStoreConfig(ttlSeconds: 60))->await();
            self::fail('Expected a JetStreamException');
        } catch (JetStreamException $e) {
            self::assertSame(JetStreamException::class, $e::class);
            self::assertSame(10059, $e->getErrCode());
        }

        self::assertSame(['$JS.API.STREAM.UPDATE.OBJ_assets'], self::jetStreamApiRequestSubjects($store['transport']));
    }

    // ---------------------------------------------------------------------------------------------
    // #422: updateMeta() writes over the revision it read
    // ---------------------------------------------------------------------------------------------

    private const WRONG_LAST_SEQUENCE = '{"error":{"code":400,"err_code":10071,"description":"wrong last sequence: 31"}}';

    private const WRONG_LAST_SEQUENCE_CONSTANT = '{"error":{"code":400,"err_code":10164,"description":"wrong last sequence"}}';

    private const MAXIMUM_BYTES = '{"error":{"code":503,"err_code":10077,"description":"maximum bytes exceeded"}}';

    /**
     * The meta write of updateMeta() expects the revision that was read, with either read, and keeps its rollup.
     */
    #[DataProvider('metaRecordReads')]
    public function testUpdateMetaWritesOverTheRevisionItRead(bool $leaderRefused): void
    {
        $log = [];
        [$store, $transport] = $this->metaStore(
            self::reads('logo.txt', $leaderRefused, 4, self::metaOf('logo.txt')) + ['write logo.txt' => [$this->pubAck(8)]],
            $log,
        );

        $store->updateMeta('logo.txt', null, ['tag' => 'x'])->await();

        self::assertSame(['logo.txt over 4: n1'], $this->metaWrites($transport));
        self::assertStringContainsString("\r\nNats-Rollup:sub\r\n", implode('', $transport->writes));
    }

    /** @return iterable<string, array{string}> */
    public static function wrongLastSequence(): iterable
    {
        yield '10071' => [self::WRONG_LAST_SEQUENCE];
        yield '10164, a replicated bucket' => [self::WRONG_LAST_SEQUENCE_CONSTANT];
    }

    /**
     * A refused write is answered by another read from the leader, and the change goes onto the newer record: its NUID,
     * size and digest, with the new metadata in place of its bag. A Direct Get would go on answering with the old record.
     */
    #[DataProvider('wrongLastSequence')]
    public function testUpdateMetaAppliesTheChangeToTheNewerRecordAfterARefusedWrite(string $refusal): void
    {
        $newer = self::metaOf('logo.txt', ['nuid' => 'n2', 'size' => 6, 'digest' => 'SHA-256=new', 'metadata' => ['by' => 'put']]);
        $old = self::metaOf('logo.txt', ['metadata' => ['team' => 'design']]);
        $log = [];
        [$store, $transport] = $this->metaStore([
            'direct logo.txt' => [self::directAt(4, $old)],
            'leader logo.txt' => [self::leaderAt(4, $old), self::leaderAt(9, $newer)],
            'write logo.txt' => [$refusal, $this->pubAck(10)],
        ], $log);

        $info = $store->updateMeta('logo.txt', null, ['tag' => 'x'])->await();

        self::assertSame(['leader logo.txt', 'write logo.txt', 'leader logo.txt', 'write logo.txt'], $log);
        self::assertSame(['logo.txt over 4: n1', 'logo.txt over 9: n2'], $this->metaWrites($transport));
        $written = json_decode($this->publishedMeta($transport)[1][1], true, 512, JSON_THROW_ON_ERROR);
        self::assertIsArray($written);
        self::assertSame(
            ['n2', 6, 'SHA-256=new', ['tag' => 'x']],
            [$written['nuid'] ?? null, $written['size'] ?? null, $written['digest'] ?? null, $written['metadata'] ?? null],
        );
        self::assertSame('n2', $info->nuid);
    }

    /** @return iterable<string, array{string}> */
    public static function goneMeanwhile(): iterable
    {
        yield 'a tombstone' => [self::leaderAt(9, self::metaOf('logo.txt', ['nuid' => '', 'deleted' => true]))];
        yield 'no record' => ['{"error":{"code":404,"err_code":10037,"description":"no message found"}}'];
    }

    /**
     * An object deleted between the read and the write is not brought back: 404, and nothing more is written.
     */
    #[DataProvider('goneMeanwhile')]
    public function testUpdateMetaThrows404WhenTheObjectWasDeletedMeanwhile(string $leader): void
    {
        $log = [];
        [$store, $transport] = $this->metaStore([
            'leader logo.txt' => [self::leaderAt(4, self::metaOf('logo.txt')), $leader],
            'write logo.txt' => [self::WRONG_LAST_SEQUENCE, $this->pubAck(10)],
        ], $log);

        try {
            $store->updateMeta('logo.txt', null, ['tag' => 'x'])->await();
            self::fail('Expected a JetStreamException');
        } catch (JetStreamException $e) {
            self::assertSame(404, $e->getCode());
            self::assertSame('Object not found: logo.txt', $e->getMessage());
        }

        self::assertSame(['logo.txt over 4: n1'], $this->metaWrites($transport));
    }

    /**
     * Ten writes in all, then the server's error as it came. No pause after err_code 10071: the newer record can be
     * read at once. Pauses would add up to 0.9 s.
     */
    public function testUpdateMetaThrowsTheServersErrorAfterTenRefusedWrites(): void
    {
        $log = [];
        [$store, $transport] = $this->metaStore([
            'direct logo.txt' => [self::directAt(4, self::metaOf('logo.txt'))],
            'leader logo.txt' => [self::leaderAt(9, self::metaOf('logo.txt'))],
            'write logo.txt' => [self::WRONG_LAST_SEQUENCE],
        ], $log);

        $started = hrtime(true);
        try {
            $store->updateMeta('logo.txt', null, ['tag' => 'x'])->await();
            self::fail('Expected a JetStreamException');
        } catch (JetStreamException $e) {
            self::assertSame(10071, $e->getErrCode());
            self::assertSame('wrong last sequence: 31', $e->getMessage());
        }

        self::assertLessThan(0.85, (hrtime(true) - $started) / 1e9);
        self::assertCount(10, $this->metaWrites($transport));
    }

    /**
     * On a replicated bucket the server answers 10164 while another write of the name is not stored yet. The call
     * pauses longer after each such refusal, so that its attempts last until that write is there: here 250 ms after
     * the first refusal.
     */
    public function testUpdateMetaWaitsForAWriteThatIsNotStoredYet(): void
    {
        $firstRefusal = null;
        $write = function () use (&$firstRefusal): string {
            $firstRefusal ??= hrtime(true);

            return hrtime(true) - $firstRefusal < 250_000_000 ? self::WRONG_LAST_SEQUENCE_CONSTANT : $this->pubAck(10);
        };
        $log = [];
        [$store] = $this->metaStore([
            'direct logo.txt' => [self::directAt(4, self::metaOf('logo.txt'))],
            'leader logo.txt' => [self::leaderAt(4, self::metaOf('logo.txt'))],
            'write logo.txt' => [$write],
        ], $log);

        self::assertSame(['tag' => 'x'], $store->updateMeta('logo.txt', null, ['tag' => 'x'])->await()->metadata);
    }

    /**
     * Only a wrong last sequence is tried again.
     */
    public function testUpdateMetaThrowsAnyOtherRefusalOfTheWriteAtOnce(): void
    {
        $log = [];
        [$store] = $this->metaStore([
            'leader logo.txt' => [self::leaderAt(4, self::metaOf('logo.txt'))],
            'write logo.txt' => [self::MAXIMUM_BYTES, $this->pubAck(10)],
        ], $log);

        try {
            $store->updateMeta('logo.txt', null, ['tag' => 'x'])->await();
            self::fail('Expected a JetStreamException');
        } catch (JetStreamException $e) {
            self::assertSame(10077, $e->getErrCode());
        }

        self::assertSame(['leader logo.txt', 'write logo.txt'], $log);
    }

    /**
     * A rename onto a name without a message expects 0 there, which has to be sent, and its tombstone expects the
     * revision of the record that was renamed.
     */
    #[DataProvider('metaRecordReads')]
    public function testUpdateMetaRenameExpectsNoMessageUnderAFreeName(bool $leaderRefused): void
    {
        $log = [];
        [$store, $transport] = $this->metaStore(
            self::reads('logo.txt', $leaderRefused, 4, self::metaOf('logo.txt'))
            + self::reads('brand.txt', $leaderRefused)
            + ['write brand.txt' => [$this->pubAck(20)], 'write logo.txt' => [$this->pubAck(21)]],
            $log,
        );

        $store->updateMeta('logo.txt', 'brand.txt')->await();

        self::assertSame(['brand.txt over 0: n1', 'logo.txt over 4: deleted'], $this->metaWrites($transport));
    }

    /**
     * @return iterable<string, array{bool, array<string,mixed>|string, string}> the read path, the body of the last
     *         message under the new name, and the further headers of its Direct Get answer
     */
    public static function lastMessagesOfAFreeName(): iterable
    {
        foreach (self::metaRecordReads() as $read => [$leaderRefused]) {
            yield 'a tombstone, ' . $read => [$leaderRefused, self::metaOf('brand.txt', ['nuid' => '', 'deleted' => true]), ''];
            yield "the server's delete marker, " . $read => [$leaderRefused, '', "Nats-Marker-Reason: MaxAge\r\n"];
            yield 'a message that is no record, ' . $read => [$leaderRefused, 'not a record', ''];
        }
    }

    /**
     * A free name can hold a message: the rename expects its sequence, also when it is no object record.
     *
     * @param array<string,mixed>|string $body
     */
    #[DataProvider('lastMessagesOfAFreeName')]
    public function testUpdateMetaRenameExpectsTheLastMessageUnderAFreeName(bool $leaderRefused, array|string $body, string $headers): void
    {
        $log = [];
        [$store, $transport] = $this->metaStore(
            self::reads('logo.txt', $leaderRefused, 4, self::metaOf('logo.txt'))
            + self::reads('brand.txt', $leaderRefused, 7, $body, $headers)
            + ['write brand.txt' => [$this->pubAck(20)], 'write logo.txt' => [$this->pubAck(21)]],
            $log,
        );

        self::assertSame('brand.txt', $store->updateMeta('logo.txt', 'brand.txt')->await()->name);

        self::assertSame(['brand.txt over 7: n1', 'logo.txt over 4: deleted'], $this->metaWrites($transport));
    }

    /**
     * The last message under the new name expires between two tries: the second write expects 0, not the sequence
     * that the first read saw.
     */
    public function testUpdateMetaRenameForgetsTheSequenceOfAMessageThatIsGone(): void
    {
        $log = [];
        [$store, $transport] = $this->metaStore([
            'leader logo.txt' => [self::leaderAt(4, self::metaOf('logo.txt'))],
            'leader brand.txt' => [self::leaderAt(7, self::metaOf('brand.txt', ['nuid' => '', 'deleted' => true])), self::NO_MESSAGE],
            'write brand.txt' => [self::WRONG_LAST_SEQUENCE, $this->pubAck(20)],
            'write logo.txt' => [$this->pubAck(21)],
        ], $log);

        $store->updateMeta('logo.txt', 'brand.txt')->await();

        self::assertSame(
            ['brand.txt over 7: n1', 'brand.txt over 0: n1', 'logo.txt over 4: deleted'],
            $this->metaWrites($transport),
        );
    }

    /**
     * The new name was taken between the check and the write, while the Direct Get still says 404: the second check
     * reads the leader and refuses the rename, and nothing is written over the other object.
     */
    public function testUpdateMetaRenameIsRefusedWhenTheNewNameWasTakenMeanwhile(): void
    {
        $log = [];
        [$store, $transport] = $this->metaStore([
            'direct brand.txt' => [$this->directStatusReply(1, 404, 'Message Not Found')],
            'leader logo.txt' => [self::leaderAt(4, self::metaOf('logo.txt'))],
            'leader brand.txt' => [self::NO_MESSAGE, self::leaderAt(12, self::metaOf('brand.txt', ['nuid' => 'n2']))],
            'write brand.txt' => [self::WRONG_LAST_SEQUENCE, $this->pubAck(20)],
            'write logo.txt' => [$this->pubAck(21)],
        ], $log);

        try {
            $store->updateMeta('logo.txt', 'brand.txt')->await();
            self::fail('Expected a JetStreamException');
        } catch (JetStreamException $e) {
            self::assertSame('Cannot rename to an existing object: brand.txt', $e->getMessage());
        }

        self::assertSame(['brand.txt over 0: n1'], $this->metaWrites($transport));
    }

    /**
     * Both names change before the write and the new one stays free: the second try reads both again, and
     * the newer record of the old name is the one renamed.
     */
    public function testUpdateMetaRenameTakesTheNewerRecordOfTheOldName(): void
    {
        $log = [];
        [$store, $transport] = $this->metaStore([
            'leader logo.txt' => [self::leaderAt(4, self::metaOf('logo.txt')), self::leaderAt(9, self::metaOf('logo.txt', ['nuid' => 'n2', 'metadata' => ['by' => 'put']]))],
            'leader brand.txt' => [self::NO_MESSAGE, self::leaderAt(12, self::metaOf('brand.txt', ['nuid' => '', 'deleted' => true]))],
            'write brand.txt' => [self::WRONG_LAST_SEQUENCE_CONSTANT, $this->pubAck(20)],
            'write logo.txt' => [$this->pubAck(21)],
        ], $log);

        $info = $store->updateMeta('logo.txt', 'brand.txt')->await();

        self::assertSame(
            ['leader logo.txt', 'leader brand.txt', 'write brand.txt', 'leader logo.txt', 'leader brand.txt', 'write brand.txt', 'write logo.txt'],
            $log,
        );
        self::assertSame(
            ['brand.txt over 0: n1', 'brand.txt over 12: n2', 'logo.txt over 9: deleted'],
            $this->metaWrites($transport),
        );
        self::assertSame(['by' => 'put'], $info->metadata);
    }

    /** @return iterable<string, array{string, int}> */
    public static function refusedTombstones(): iterable
    {
        yield '10071' => [self::WRONG_LAST_SEQUENCE, 10071];
        yield '10164, a replicated bucket' => [self::WRONG_LAST_SEQUENCE_CONSTANT, 10164];
        yield 'another refusal' => [self::MAXIMUM_BYTES, 10077];
    }

    /**
     * A refused tombstone of the old name: the new record is taken back with a tombstone that expects the sequence its
     * own write got, no chunks are purged (they are the old name's), and the tombstone's error is thrown, without a
     * second try.
     */
    #[DataProvider('refusedTombstones')]
    public function testUpdateMetaRenameTakesTheNewRecordBackWhenTheTombstoneIsRefused(string $refusal, int $errCode): void
    {
        $log = [];
        [$store, $transport] = $this->metaStore([
            'leader logo.txt' => [self::leaderAt(4, self::metaOf('logo.txt'))],
            // Free at the first read. Then what a delete() of the new name would look up before it purges.
            'leader brand.txt' => [self::NO_MESSAGE, self::leaderAt(20, self::metaOf('brand.txt'))],
            'write brand.txt' => [$this->pubAck(20), $this->pubAck(22)],
            'write logo.txt' => [$refusal],
        ], $log);

        try {
            $store->updateMeta('logo.txt', 'brand.txt')->await();
            self::fail('Expected a JetStreamException');
        } catch (JetStreamException $e) {
            self::assertSame($errCode, $e->getErrCode());
        }

        self::assertSame(
            ['brand.txt over 0: n1', 'logo.txt over 4: deleted', 'brand.txt over 20: deleted'],
            $this->metaWrites($transport),
        );
        self::assertSame([], $this->purgedNuids($transport));
        self::assertSame(['leader logo.txt', 'leader brand.txt', 'write brand.txt', 'write logo.txt', 'write brand.txt'], $log);
    }

    /**
     * A tombstone refused for lack of permission was not stored either: the new record is taken back, so that the two
     * names are not both live on the same chunks, and the refusal is thrown.
     */
    public function testUpdateMetaRenameTakesTheNewRecordBackWhenTheTombstoneIsNotPermitted(): void
    {
        $subject = '$O.assets.M.' . $this->encodeName('logo.txt');
        $log = [];
        [$store, $transport] = $this->metaStore([
            'leader logo.txt' => [self::leaderAt(4, self::metaOf('logo.txt'))],
            'leader brand.txt' => [self::NO_MESSAGE],
            'write brand.txt' => [$this->pubAck(20), $this->pubAck(22)],
            'write logo.txt' => ["-ERR 'Permissions Violation for Publish to \"{$subject}\"'\r\n"],
        ], $log);

        try {
            $store->updateMeta('logo.txt', 'brand.txt')->await();
            self::fail('Expected a PermissionViolationException');
        } catch (PermissionViolationException $e) {
            self::assertSame($subject, $e->getSubject());
        }

        self::assertSame(
            ['brand.txt over 0: n1', 'logo.txt over 4: deleted', 'brand.txt over 20: deleted'],
            $this->metaWrites($transport),
        );
        self::assertSame([], $this->purgedNuids($transport));
    }

    /** @return iterable<string, array{string|null}> */
    public static function failedTakeBacks(): iterable
    {
        // The new name's upload stays: the server refuses a tombstone that expects the sequence before it.
        yield 'the new name was overwritten meanwhile' => ['{"error":{"code":400,"err_code":10071,"description":"wrong last sequence: 21"}}'];
        yield 'another refusal' => [self::MAXIMUM_BYTES];
        yield 'no answer' => [null];
    }

    /**
     * A new record that cannot be taken back does not hide why the rename failed.
     */
    #[DataProvider('failedTakeBacks')]
    public function testUpdateMetaRenameThrowsTheTombstonesErrorWhenTheTakeBackFails(?string $takeBack): void
    {
        $log = [];
        [$store, $transport] = $this->metaStore([
            'leader logo.txt' => [self::leaderAt(4, self::metaOf('logo.txt'))],
            'leader brand.txt' => [self::NO_MESSAGE],
            'write brand.txt' => [$this->pubAck(20), $takeBack],
            'write logo.txt' => [self::WRONG_LAST_SEQUENCE],
        ], $log);

        try {
            $store->updateMeta('logo.txt', 'brand.txt')->await();
            self::fail('Expected a JetStreamException');
        } catch (JetStreamException $e) {
            self::assertSame(10071, $e->getErrCode());
            self::assertSame('wrong last sequence: 31', $e->getMessage());
        }

        self::assertSame(
            ['brand.txt over 0: n1', 'logo.txt over 4: deleted', 'brand.txt over 20: deleted'],
            $this->metaWrites($transport),
        );
    }

    /**
     * A tombstone without an answer may have been stored, so the new record stays: taking it back could leave both
     * names deleted.
     */
    public function testUpdateMetaRenameTakesNothingBackWhenTheTombstoneGetsNoAnswer(): void
    {
        $log = [];
        [$store, $transport] = $this->metaStore([
            'leader logo.txt' => [self::leaderAt(4, self::metaOf('logo.txt'))],
            'leader brand.txt' => [self::NO_MESSAGE],
            'write brand.txt' => [$this->pubAck(20)],
            'write logo.txt' => [null],
        ], $log);

        try {
            $store->updateMeta('logo.txt', 'brand.txt')->await();
            self::fail('Expected a TimeoutException');
        } catch (TimeoutException) {
        }

        self::assertSame(['brand.txt over 0: n1', 'logo.txt over 4: deleted'], $this->metaWrites($transport));
    }

    /**
     * A handle whose server answers each request from the queue of its kind and object name, so that a test gives each
     * name its own records and sequences. The kinds are "direct" (Direct Get), "leader" (STREAM.MSG.GET) and "write"
     * (a meta publish). The last answer of a queue stands for every later request of it. A null answer, and a request
     * without a queue, get none. An answer is a JSON body, a whole HMSG or -ERR frame, or a closure that returns one of
     * these when the request comes in. $log gets "<kind> <name>" for each request. A STREAM.PURGE is answered with
     * success and not logged: see purgedNuids().
     *
     * @param array<string, list<string|\Closure|null>> $answers by "<kind> <name>"
     * @param list<string> $log
     * @return array{ObjectStoreBucket, FakeTransport}
     */
    private function metaStore(array $answers, array &$log): array
    {
        $transport = $this->scriptedServer();
        $base = null;

        $transport->onWrite = static function (string $bytes) use (&$answers, &$log, &$base): array {
            [$head, $rest] = explode("\r\n", $bytes, 2) + [1 => ''];
            $tokens = explode(' ', $head);
            if ($tokens[0] === 'SUB' && str_ends_with($tokens[1] ?? '', '.*')) {
                $base = substr($tokens[1], 0, -1);

                return [];
            }

            $subject = $tokens[1] ?? '';
            $replyTo = $tokens[2] ?? '';
            if ($base === null || !str_starts_with($replyTo, $base)) {
                return [];
            }

            if (str_starts_with($subject, '$JS.API.STREAM.PURGE.')) {
                return [sprintf("MSG %s 1 16\r\n{\"success\":true}\r\n", $replyTo)];
            }

            $kind = match (true) {
                str_starts_with($subject, '$JS.API.DIRECT.GET.') => 'direct',
                str_starts_with($subject, '$JS.API.STREAM.MSG.GET.') => 'leader',
                str_starts_with($subject, '$O.assets.M.') => 'write',
                default => null,
            };
            if ($kind === null || preg_match('/\$O\.(?:assets|other)\.M\.([A-Za-z0-9_=-]+)/', $kind === 'write' ? $subject : $rest, $match) !== 1) {
                return [];
            }

            $request = $kind . ' ' . base64_decode(strtr($match[1], '-_', '+/'), true);
            $log[] = $request;

            $queue = $answers[$request] ?? [null];
            $answer = $queue[0];
            if (count($queue) > 1) {
                array_shift($answers[$request]);
            }

            if ($answer instanceof \Closure) {
                $answer = $answer();
            }
            if ($answer === null) {
                return [];
            }

            return [match (true) {
                str_starts_with($answer, 'HMSG ') => self::rewriteReplyFrame($answer, $replyTo),
                str_starts_with($answer, '-ERR') => $answer,
                default => sprintf("MSG %s 1 %d\r\n%s\r\n", $replyTo, strlen($answer), $answer),
            }];
        };

        $client = $this->quickClient($transport);

        return [new ObjectStoreBucket($client, $client->jetStream(), 'assets'), $transport];
    }

    /**
     * The record of a live object of $name, on the NUID n1 unless $fields says otherwise.
     *
     * @param array<string,mixed> $fields
     * @return array<string,mixed>
     */
    private static function metaOf(string $name, array $fields = []): array
    {
        return array_merge(
            ['name' => $name, 'bucket' => 'assets', 'nuid' => 'n1', 'size' => 3, 'chunks' => 1, 'digest' => 'SHA-256=old', 'deleted' => false],
            $fields,
        );
    }

    /**
     * The Direct Get answer for a message stored at $sequence.
     *
     * @param array<string,mixed>|string $body
     */
    private static function directAt(int $sequence, array|string $body, string $moreHeaders = ''): string
    {
        $body = is_array($body) ? json_encode($body, JSON_THROW_ON_ERROR) : $body;
        $headers = "NATS/1.0\r\nNats-Stream: OBJ_assets\r\nNats-Sequence: {$sequence}\r\n{$moreHeaders}\r\n";
        $length = strlen($headers);

        return sprintf("HMSG _INBOX.x 1 %d %d\r\n%s%s\r\n", $length, $length + strlen($body), $headers, $body);
    }

    /**
     * The STREAM.MSG.GET answer for a message stored at $sequence. An empty body is a message without `data`.
     *
     * @param array<string,mixed>|string $body
     */
    private static function leaderAt(int $sequence, array|string $body): string
    {
        $body = is_array($body) ? json_encode($body, JSON_THROW_ON_ERROR) : $body;

        return json_encode(
            ['message' => ['seq' => $sequence] + ($body === '' ? [] : ['data' => base64_encode($body)])],
            JSON_THROW_ON_ERROR,
        );
    }

    /**
     * The queues of metaStore() for updateMeta()'s read of $name, by STREAM.MSG.GET or, with $leaderRefused, by Direct
     * Get after a 503 from the leader: the message at $sequence, or none.
     *
     * @param array<string,mixed>|string $body
     * @return array<string, list<string>>
     */
    private static function reads(string $name, bool $leaderRefused, ?int $sequence = null, array|string $body = '', string $moreHeaders = ''): array
    {
        if (!$leaderRefused) {
            return ['leader ' . $name => [$sequence === null ? self::NO_MESSAGE : self::leaderAt($sequence, $body)]];
        }

        $status = static function (int $code, string $description): string {
            $headers = "NATS/1.0 {$code} {$description}\r\n\r\n";

            return sprintf("HMSG _INBOX.x 1 %d %d\r\n%s\r\n", strlen($headers), strlen($headers), $headers);
        };

        return [
            'leader ' . $name => [$status(503, 'No Responders')],
            'direct ' . $name => [$sequence === null ? $status(404, 'Message Not Found') : self::directAt($sequence, $body, $moreHeaders)],
        ];
    }

    /**
     * @return list<string> "<name> over <expected revision>: <NUID, or deleted>" of each meta record written, in write
     *         order; "-" for a write without an expected revision
     */
    private function metaWrites(FakeTransport $transport): array
    {
        $writes = [];
        foreach ($transport->writes as $write) {
            if (preg_match('/\AHPUB \$O\.assets\.M\.(\S+) \S+ (\d+) \d+\r\n/', $write, $match) !== 1) {
                continue;
            }

            $headers = substr($write, strlen($match[0]), (int) $match[2]);
            $expected = preg_match('/\r\nNats-Expected-Last-Subject-Sequence:(\d+)\r\n/', $headers, $sequence) === 1
                ? $sequence[1]
                : '-';
            /** @var array{deleted?: bool, nuid?: string} $record */
            $record = json_decode(substr($write, strlen($match[0]) + (int) $match[2], -2), true, 512, JSON_THROW_ON_ERROR);

            $writes[] = sprintf(
                '%s over %s: %s',
                base64_decode(strtr($match[1], '-_', '+/'), true),
                $expected,
                ($record['deleted'] ?? false) ? 'deleted' : ($record['nuid'] ?? ''),
            );
        }

        return $writes;
    }

    // ---------------------------------------------------------------------------------------------
    // #424: uploads, delete() and links write over the revision they read
    // ---------------------------------------------------------------------------------------------

    private const NO_MESSAGE = '{"error":{"code":404,"err_code":10037,"description":"no message found"}}';

    private const LOOKUP_NOT_PERMITTED = "-ERR 'Permissions Violation for Publish to \"\$JS.API.STREAM.MSG.GET.OBJ_assets\"'\r\n";

    /** @return iterable<string, array{string}> */
    public static function writesOverTheRecordRead(): iterable
    {
        yield 'put()' => ['put'];
        yield 'putStream()' => ['putStream'];
        yield 'putFast()' => ['putFast'];
        yield 'putStreamFast()' => ['putStreamFast'];
        yield 'delete()' => ['delete'];
    }

    /**
     * @return iterable<string, array{string, string, string, list<string>}> the call, the answer to its lookup, the
     *         revision its write expects and the NUIDs it purges
     */
    public static function lookupsBeforeAWrite(): iterable
    {
        $tombstone = self::metaOf('logo.txt', ['nuid' => '', 'deleted' => true]);
        $states = [
            'a record' => [self::leaderAt(4, self::metaOf('logo.txt')), '4', ['n1']],
            'no record' => [self::NO_MESSAGE, '0', []],
            'a tombstone' => [self::leaderAt(7, $tombstone), '7', []],
            "the server's delete marker" => [self::leaderAt(7, ''), '7', []],
            'a message that is no record' => [self::leaderAt(7, 'not a record'), '7', []],
        ];

        foreach (self::writesOverTheRecordRead() as $name => [$call]) {
            foreach ($states as $state => [$lookup, $revision, $purged]) {
                yield $name . ', ' . $state => [$call, $lookup, $revision, $purged];
            }
        }
    }

    /**
     * Without a conflict there is one write, over the sequence of the last message of the name, 0 when there is none.
     * Only the chunks of a record that was there are purged.
     *
     * @param list<string> $purged
     */
    #[DataProvider('lookupsBeforeAWrite')]
    public function testAnUploadOrDeleteWritesOverTheRevisionItsLookupRead(string $call, string $lookup, string $revision, array $purged): void
    {
        $log = [];
        [$store, $transport] = $this->metaStore(['leader logo.txt' => [$lookup], 'write logo.txt' => [$this->pubAck(8)]], $log);

        $this->writeLogo($store, $call);

        self::assertSame([$revision], $this->expectedRevisions($transport));
        self::assertSame($purged, $this->purgedNuids($transport));
    }

    /**
     * @return iterable<string, array{string, string, string, string, list<string>}> the call, the refusal of its first
     *         write, the answer to its second lookup, the revision its second write expects and the NUIDs it purges
     */
    public static function refusedUploadsAndDeletes(): iterable
    {
        $tombstone = self::metaOf('logo.txt', ['nuid' => '', 'deleted' => true]);
        $states = [
            'a tombstone by then' => [self::WRONG_LAST_SEQUENCE, self::leaderAt(9, $tombstone), '9', []],
            'a newer object by then, 10164' => [self::WRONG_LAST_SEQUENCE_CONSTANT, self::leaderAt(9, self::metaOf('logo.txt', ['nuid' => 'n2'])), '9', ['n2']],
            'no message by then' => [self::WRONG_LAST_SEQUENCE, self::NO_MESSAGE, '0', []],
        ];

        foreach (self::writesOverTheRecordRead() as $name => [$call]) {
            foreach ($states as $state => [$refusal, $lookup, $revision, $purged]) {
                yield $name . ', ' . $state => [$call, $refusal, $lookup, $revision, $purged];
            }
        }
    }

    /**
     * A refused write is followed by a second lookup at the leader, while the Direct Get goes on answering with the old
     * record, and the same meta is written over what that lookup read. Only the chunks of the record that the accepted
     * write replaced are purged: not those of the first lookup's record, and never the upload's own.
     *
     * @param list<string> $purged
     */
    #[DataProvider('refusedUploadsAndDeletes')]
    public function testARefusedUploadOrDeleteWritesOverTheRecordItReadsNext(string $call, string $refusal, string $lookup, string $revision, array $purged): void
    {
        $log = [];
        [$store, $transport] = $this->metaStore([
            'direct logo.txt' => [self::directAt(4, self::metaOf('logo.txt'))],
            'leader logo.txt' => [self::leaderAt(4, self::metaOf('logo.txt')), $lookup],
            'write logo.txt' => [$refusal, $this->pubAck(10)],
        ], $log);

        $this->writeLogo($store, $call);

        self::assertSame(['leader logo.txt', 'write logo.txt', 'leader logo.txt', 'write logo.txt'], $log);
        self::assertSame(['4', $revision], $this->expectedRevisions($transport));
        $published = $this->publishedMeta($transport);
        self::assertSame($published[0][1], $published[1][1]);
        self::assertSame($purged, $this->purgedNuids($transport));
    }

    /**
     * A meta write can reach the server twice, when the socket fails under it and it is written again after the
     * reconnect (#215). The second copy is refused and the lookup finds the record this call has just stored. The write
     * over it is accepted, and the chunks that record names are the call's own, which stay.
     */
    #[DataProvider('writesOverTheRecordRead')]
    public function testAnUploadOrDeleteThatReadsItsOwnRecordPurgesNothing(string $call): void
    {
        $transport = null;
        $ownRecord = function () use (&$transport): string {
            self::assertInstanceOf(FakeTransport::class, $transport);

            return self::leaderAt(9, $this->publishedMeta($transport)[0][1]);
        };
        $log = [];
        [$store, $transport] = $this->metaStore([
            'leader logo.txt' => [self::leaderAt(4, self::metaOf('logo.txt')), $ownRecord],
            'write logo.txt' => [self::WRONG_LAST_SEQUENCE, $this->pubAck(10)],
        ], $log);

        $this->writeLogo($store, $call);

        self::assertSame(['4', '9'], $this->expectedRevisions($transport));
        self::assertSame([], $this->purgedNuids($transport));
    }

    /**
     * Ten writes at most: the tenth expects no revision, so the call does not fail because others write the same name,
     * and it purges nothing, since what it replaced is not known. No pause after err_code 10071.
     */
    #[DataProvider('writesOverTheRecordRead')]
    public function testTheTenthWriteOfAnUploadOrDeleteExpectsNoRevision(string $call): void
    {
        $log = [];
        [$store, $transport] = $this->metaStore([
            'leader logo.txt' => [self::leaderAt(4, self::metaOf('logo.txt')), self::leaderAt(9, self::metaOf('logo.txt', ['nuid' => 'n2']))],
            'write logo.txt' => [...array_fill(0, 9, self::WRONG_LAST_SEQUENCE), $this->pubAck(10)],
        ], $log);

        $started = hrtime(true);
        $this->writeLogo($store, $call);

        self::assertLessThan(0.85, (hrtime(true) - $started) / 1e9);
        self::assertSame(['4', ...array_fill(0, 8, '9'), '-'], $this->expectedRevisions($transport));
        self::assertSame([], $this->purgedNuids($transport));
    }

    /** @return iterable<string, array{string, string|null}> the call and the answer to a lookup that fails */
    public static function failedLookups(): iterable
    {
        foreach (self::writesOverTheRecordRead() as $name => [$call]) {
            yield $name . ', no answer' => [$call, null];
            yield $name . ', not permitted' => [$call, self::LOOKUP_NOT_PERMITTED];
        }
    }

    /**
     * A lookup that fails says nothing about the name: the one write expects no revision, not 0, and purges nothing.
     */
    #[DataProvider('failedLookups')]
    public function testAnUploadOrDeleteWhoseLookupFailsExpectsNoRevision(string $call, ?string $failure): void
    {
        $log = [];
        [$store, $transport] = $this->metaStore(['leader logo.txt' => [$failure], 'write logo.txt' => [$this->pubAck(8)]], $log);

        $this->writeLogo($store, $call);

        self::assertSame(['-'], $this->expectedRevisions($transport));
        self::assertSame([], $this->purgedNuids($transport));
    }

    /**
     * The same for the second lookup, after a refused write: the next write expects no revision, not the one the first
     * lookup read, and the record of the first lookup keeps its chunks.
     */
    #[DataProvider('failedLookups')]
    public function testAnUploadOrDeleteWhoseSecondLookupFailsExpectsNoRevision(string $call, ?string $failure): void
    {
        $log = [];
        [$store, $transport] = $this->metaStore([
            'leader logo.txt' => [self::leaderAt(4, self::metaOf('logo.txt')), $failure],
            'write logo.txt' => [self::WRONG_LAST_SEQUENCE, $this->pubAck(10)],
        ], $log);

        $this->writeLogo($store, $call);

        self::assertSame(['4', '-'], $this->expectedRevisions($transport));
        self::assertSame([], $this->purgedNuids($transport));
    }

    /**
     * On a replicated bucket the server answers 10164 while another write of the name is not stored yet: the pauses
     * grow, so that the attempts last until that write is there, here 250 ms after the first refusal. The write that is
     * accepted expects its sequence, and its chunks are purged.
     */
    #[DataProvider('writesOverTheRecordRead')]
    public function testAnUploadOrDeleteWaitsForAWriteThatIsNotStoredYet(string $call): void
    {
        $server = new class {
            public ?int $firstRefusal = null;
            public bool $readTheNewRecord = false;
        };
        $lookup = static function () use ($server): string {
            $server->readTheNewRecord = $server->firstRefusal !== null && hrtime(true) - $server->firstRefusal >= 250_000_000;

            return $server->readTheNewRecord
                ? self::leaderAt(12, self::metaOf('logo.txt', ['nuid' => 'n2']))
                : self::leaderAt(4, self::metaOf('logo.txt'));
        };
        $write = function () use ($server): string {
            $server->firstRefusal ??= (int) hrtime(true);

            return $server->readTheNewRecord ? $this->pubAck(13) : self::WRONG_LAST_SEQUENCE_CONSTANT;
        };
        $log = [];
        [$store, $transport] = $this->metaStore(['leader logo.txt' => [$lookup], 'write logo.txt' => [$write]], $log);

        $this->writeLogo($store, $call);

        self::assertSame(['12'], array_slice($this->expectedRevisions($transport), -1));
        self::assertSame(['n2'], $this->purgedNuids($transport));
    }

    /**
     * Only a wrong last sequence is tried again: any other refusal is thrown at once, and the chunks of the record that
     * is there stay. An upload purges its own, since no meta names them.
     */
    #[DataProvider('writesOverTheRecordRead')]
    public function testAnUploadOrDeleteThrowsAnyOtherRefusalOfTheWriteAtOnce(string $call): void
    {
        $log = [];
        [$store, $transport] = $this->metaStore([
            'leader logo.txt' => [self::leaderAt(4, self::metaOf('logo.txt'))],
            'write logo.txt' => [self::MAXIMUM_BYTES, $this->pubAck(10)],
        ], $log);

        try {
            $this->writeLogo($store, $call);
            self::fail('Expected a JetStreamException');
        } catch (JetStreamException $e) {
            self::assertSame(10077, $e->getErrCode());
        }

        self::assertSame(['leader logo.txt', 'write logo.txt'], $log);
        $record = json_decode($this->publishedMeta($transport)[0][1], true, 512, JSON_THROW_ON_ERROR);
        self::assertIsArray($record);
        self::assertSame($call === 'delete' ? [] : [$record['nuid']], $this->purgedNuids($transport));
    }

    /**
     * @return iterable<string, array{string, string, string}> the call, the answer to its check of the name and the
     *         revision its write expects
     */
    public static function freeNamesForALink(): iterable
    {
        $states = [
            'no record' => [self::NO_MESSAGE, '0'],
            'a tombstone' => [self::leaderAt(7, self::metaOf('shortcut', ['nuid' => '', 'deleted' => true])), '7'],
            "the server's delete marker" => [self::leaderAt(7, ''), '7'],
            'an existing link' => [self::leaderAt(7, self::linkTo('real.bin')), '7'],
        ];

        foreach (self::linkMethods() as $name => [$method]) {
            foreach ($states as $state => [$check, $revision]) {
                yield $name . ', ' . $state => [$method, $check, $revision];
            }
        }
    }

    #[DataProvider('freeNamesForALink')]
    public function testALinkWritesOverTheRevisionItsCheckRead(string $method, string $check, string $revision): void
    {
        $log = [];
        [$store, $transport] = $this->linkStore([$check], [$this->pubAck(8)], $log);

        $this->makeLink($store, $method);

        self::assertSame([$revision], $this->expectedRevisions($transport));
    }

    /**
     * An object stored under the name between the check and the write: the check runs again and refuses the link.
     */
    #[DataProvider('linkMethods')]
    public function testALinkIsRefusedWhenTheNameWasTakenMeanwhile(string $method): void
    {
        $log = [];
        [$store, $transport] = $this->linkStore(
            [self::NO_MESSAGE, self::leaderAt(12, self::metaOf('shortcut', ['nuid' => 'n2']))],
            [self::WRONG_LAST_SEQUENCE, $this->pubAck(13)],
            $log,
        );

        try {
            $this->makeLink($store, $method);
            self::fail('Expected a JetStreamException');
        } catch (JetStreamException $e) {
            self::assertSame('Cannot create link "shortcut": an object record with that name already exists', $e->getMessage());
        }

        self::assertSame(['0'], $this->expectedRevisions($transport));
    }

    /** @return iterable<string, array{string, string}> */
    public static function refusedLinks(): iterable
    {
        foreach (self::linkMethods() as $name => [$method]) {
            foreach (self::wrongLastSequence() as $error => [$refusal]) {
                yield $name . ', ' . $error => [$method, $refusal];
            }
        }
    }

    /**
     * A name that is still free after a refused write, such as a link that someone else re-pointed, gets another write,
     * over the newer sequence.
     */
    #[DataProvider('refusedLinks')]
    public function testARefusedLinkOfAFreeNameIsWrittenOverTheNewerRecord(string $method, string $refusal): void
    {
        $log = [];
        [$store, $transport] = $this->linkStore(
            [self::leaderAt(4, self::linkTo('real.bin')), self::leaderAt(9, self::linkTo('other.bin'))],
            [$refusal, $this->pubAck(10)],
            $log,
        );

        $this->makeLink($store, $method);

        self::assertSame(['4', '9'], $this->expectedRevisions($transport));
    }

    /**
     * Ten refused writes end a link call with the server's error: it never writes without an expected revision, which
     * could write over an object.
     */
    #[DataProvider('linkMethods')]
    public function testALinkRefusedTenTimesThrowsTheServersError(string $method): void
    {
        $log = [];
        [$store, $transport] = $this->linkStore(
            [self::leaderAt(4, self::linkTo('real.bin'))],
            [self::WRONG_LAST_SEQUENCE],
            $log,
        );

        $started = hrtime(true);
        try {
            $this->makeLink($store, $method);
            self::fail('Expected a JetStreamException');
        } catch (JetStreamException $e) {
            self::assertSame(10071, $e->getErrCode());
        }

        self::assertLessThan(0.85, (hrtime(true) - $started) / 1e9);
        self::assertSame(array_fill(0, 10, '4'), $this->expectedRevisions($transport));
    }

    /**
     * put(), putStream(), putFast() or putStreamFast() of an empty logo.txt, which sends no chunk, or delete() of it.
     */
    private function writeLogo(ObjectStoreBucket $store, string $call): ObjectInfo
    {
        $noBlocks = static fn(): ?string => null;

        return match ($call) {
            'put' => $store->put('logo.txt', '')->await(),
            'putStream' => $store->putStream('logo.txt', $noBlocks)->await(),
            'putFast' => $store->putFast('logo.txt', '')->await(),
            'putStreamFast' => $store->putStreamFast('logo.txt', $noBlocks)->await(),
            default => $store->delete('logo.txt')->await(),
        };
    }

    /**
     * A metaStore() for makeLink(): "real.bin" is there, and "shortcut" gets the answers of $checks and $writes.
     *
     * @param list<string> $checks
     * @param list<string> $writes
     * @param list<string> $log
     * @return array{ObjectStoreBucket, FakeTransport}
     */
    private function linkStore(array $checks, array $writes, array &$log): array
    {
        return $this->metaStore([
            'leader real.bin' => [self::leaderAt(2, self::metaOf('real.bin'))],
            'leader shortcut' => $checks,
            'write shortcut' => $writes,
        ], $log);
    }

    /** @return array<string,mixed> the record of the link "shortcut" to the object $target */
    private static function linkTo(string $target): array
    {
        return self::metaOf('shortcut', ['size' => 0, 'chunks' => 0, 'digest' => '', 'options' => ['link' => ['bucket' => 'assets', 'name' => $target]]]);
    }

    /** @return list<string> the revision each meta record written expects, in write order; "-" for none */
    private function expectedRevisions(FakeTransport $transport): array
    {
        return array_map(
            static fn(string $write): string => (string) preg_replace('/\A.* over (\S+): .*\z/', '$1', $write),
            $this->metaWrites($transport),
        );
    }

    // ---------------------------------------------------------------------------------------------
    // #434: updateMeta() and addLink() read from the leader, and by Direct Get when that is refused
    // ---------------------------------------------------------------------------------------------

    /** The server's answer to a request nobody takes: an account that does not import the subject gets it. */
    private const NO_RESPONDERS = "HMSG _INBOX.x 1 16 16\r\nNATS/1.0 503\r\n\r\n\r\n";

    /** @return iterable<string, array{string}> the two forms of a refused read of the leader */
    public static function refusedLeaderReads(): iterable
    {
        yield '-ERR' => [self::LOOKUP_NOT_PERMITTED];
        yield '503' => [self::NO_RESPONDERS];
    }

    /**
     * A re-tag right after a put(): the replica that answers a Direct Get does not have the object yet.
     */
    public function testUpdateMetaRetagsAnObjectThatDirectGetDoesNotHaveYet(): void
    {
        $log = [];
        [$store, $transport] = $this->metaStore([
            'direct logo.txt' => [$this->directStatusReply(1, 404, 'Message Not Found')],
            'leader logo.txt' => [self::leaderAt(4, self::metaOf('logo.txt'))],
            'write logo.txt' => [$this->pubAck(8)],
        ], $log);

        self::assertSame(['tag' => 'x'], $store->updateMeta('logo.txt', null, ['tag' => 'x'])->await()->metadata);

        self::assertSame(['leader logo.txt', 'write logo.txt'], $log);
        self::assertSame(['logo.txt over 4: n1'], $this->metaWrites($transport));
    }

    /**
     * A rename onto a name that was just freed: Direct Get still has the object that was there, and the leader has its
     * tombstone.
     */
    public function testUpdateMetaRenamesOntoANameThatDirectGetStillHasAnObjectUnder(): void
    {
        $log = [];
        [$store, $transport] = $this->metaStore([
            'direct logo.txt' => [self::directAt(4, self::metaOf('logo.txt'))],
            'direct brand.txt' => [self::directAt(5, self::metaOf('brand.txt', ['nuid' => 'n2']))],
            'leader logo.txt' => [self::leaderAt(4, self::metaOf('logo.txt'))],
            'leader brand.txt' => [self::leaderAt(7, self::metaOf('brand.txt', ['nuid' => '', 'deleted' => true]))],
            'write brand.txt' => [$this->pubAck(20)],
            'write logo.txt' => [$this->pubAck(21)],
        ], $log);

        $store->updateMeta('logo.txt', 'brand.txt')->await();

        self::assertSame(['leader logo.txt', 'leader brand.txt', 'write brand.txt', 'write logo.txt'], $log);
        self::assertSame(['brand.txt over 7: n1', 'logo.txt over 4: deleted'], $this->metaWrites($transport));
    }

    /** @return iterable<string, array{string, bool}> the refusal, and whether the first write is refused as well */
    public static function refusedLeaderReadsOfARename(): iterable
    {
        foreach (self::refusedLeaderReads() as $form => [$refusal]) {
            yield $form => [$refusal, false];
            yield $form . ', and a refused write' => [$refusal, true];
        }
    }

    /**
     * A user who may not ask the leader renames with Direct Get reads of both names, in every attempt.
     */
    #[DataProvider('refusedLeaderReadsOfARename')]
    public function testUpdateMetaRenameReadsWithDirectGetWhenTheLeaderRefuses(string $refusal, bool $writeRefused): void
    {
        $log = [];
        [$store, $transport] = $this->metaStore([
            'leader logo.txt' => [$refusal],
            'leader brand.txt' => [$refusal],
            'direct logo.txt' => [self::directAt(4, self::metaOf('logo.txt'))],
            'direct brand.txt' => [$this->directStatusReply(1, 404, 'Message Not Found')],
            'write brand.txt' => $writeRefused ? [self::WRONG_LAST_SEQUENCE, $this->pubAck(20)] : [$this->pubAck(20)],
            'write logo.txt' => [$this->pubAck(21)],
        ], $log);

        $store->updateMeta('logo.txt', 'brand.txt')->await();

        $attempt = ['leader logo.txt', 'direct logo.txt', 'leader brand.txt', 'direct brand.txt', 'write brand.txt'];
        self::assertSame([...($writeRefused ? [...$attempt, ...$attempt] : $attempt), 'write logo.txt'], $log);
        self::assertSame('logo.txt over 4: deleted', $this->metaWrites($transport)[$writeRefused ? 2 : 1]);
    }

    /** @return iterable<string, array{string|null, class-string<\Throwable>}> a failed read that is no refusal */
    public static function otherFailuresOfALeaderRead(): iterable
    {
        yield 'an API error' => ['{"error":{"code":500,"err_code":10000,"description":"internal error"}}', JetStreamException::class];
        yield 'no stream' => ['{"error":{"code":404,"err_code":10059,"description":"stream not found"}}', JetStreamException::class];
        yield 'no answer' => [null, TimeoutException::class];
    }

    /**
     * @param class-string<\Throwable> $exception
     */
    #[DataProvider('otherFailuresOfALeaderRead')]
    public function testUpdateMetaThrowsAnyOtherFailureOfTheLeaderReadWithoutADirectGet(?string $answer, string $exception): void
    {
        $log = [];
        [$store] = $this->metaStore([
            'direct logo.txt' => [self::directAt(4, self::metaOf('logo.txt'))],
            'leader logo.txt' => [$answer],
            'write logo.txt' => [$this->pubAck(8)],
        ], $log);

        try {
            $store->updateMeta('logo.txt', null, ['tag' => 'x'])->await();
            self::fail('Expected ' . $exception);
        } catch (JetStreamException|TimeoutException $e) {
            self::assertInstanceOf($exception, $e);
        }

        self::assertSame(['leader logo.txt'], $log);
    }

    /**
     * @param class-string<\Throwable> $exception
     */
    #[DataProvider('otherFailuresOfALeaderRead')]
    public function testAddLinkThrowsAnyOtherFailureOfTheTargetReadWithoutADirectGet(?string $answer, string $exception): void
    {
        $log = [];
        [$store] = $this->metaStore([
            'leader shortcut' => [self::NO_MESSAGE],
            'direct real.bin' => [self::directAt(2, self::metaOf('real.bin'))],
            'leader real.bin' => [$answer],
            'write shortcut' => [$this->pubAck(3)],
        ], $log);

        try {
            $store->addLink('shortcut', 'real.bin')->await();
            self::fail('Expected ' . $exception);
        } catch (JetStreamException|TimeoutException $e) {
            self::assertInstanceOf($exception, $e);
        }

        self::assertSame(['leader shortcut', 'leader real.bin'], $log);
    }

    /** @return iterable<string, array{array<string,mixed>}> a meta record that a Direct Get takes for no object */
    public static function recordsWithoutAName(): iterable
    {
        $record = self::metaOf('logo.txt');
        unset($record['name']);

        yield 'no name' => [$record];
        yield 'an empty name' => [self::metaOf('')];
    }

    /**
     * @param array<string,mixed> $record
     */
    #[DataProvider('recordsWithoutAName')]
    public function testUpdateMetaTakesARecordWithoutANameForNoObject(array $record): void
    {
        $log = [];
        [$store, $transport] = $this->metaStore([
            'leader logo.txt' => [self::leaderAt(4, $record)],
            'write logo.txt' => [$this->pubAck(8)],
        ], $log);

        try {
            $store->updateMeta('logo.txt', null, ['tag' => 'x'])->await();
            self::fail('Expected a JetStreamException');
        } catch (JetStreamException $e) {
            self::assertSame(404, $e->getCode());
            self::assertSame('Object not found: logo.txt', $e->getMessage());
        }

        self::assertSame([], $this->metaWrites($transport));
    }

    /**
     * @param array<string,mixed> $record
     */
    #[DataProvider('recordsWithoutAName')]
    public function testAddLinkRefusesATargetWhoseRecordHasNoName(array $record): void
    {
        $log = [];
        [$store, $transport] = $this->metaStore([
            'leader shortcut' => [self::NO_MESSAGE],
            'leader real.bin' => [self::leaderAt(2, $record)],
            'write shortcut' => [$this->pubAck(3)],
        ], $log);

        try {
            $store->addLink('shortcut', 'real.bin')->await();
            self::fail('Expected a JetStreamException');
        } catch (JetStreamException $e) {
            self::assertSame('Cannot link to "real.bin": the target object does not exist or is deleted', $e->getMessage());
        }

        self::assertSame([], $this->metaWrites($transport));
    }

    /**
     * The name of such a record is free, and the rename expects its sequence.
     *
     * @param array<string,mixed> $record
     */
    #[DataProvider('recordsWithoutAName')]
    public function testUpdateMetaRenamesOntoARecordWithoutAName(array $record): void
    {
        $log = [];
        [$store, $transport] = $this->metaStore([
            'leader logo.txt' => [self::leaderAt(4, self::metaOf('logo.txt'))],
            'leader brand.txt' => [self::leaderAt(7, $record)],
            'write brand.txt' => [$this->pubAck(20)],
            'write logo.txt' => [$this->pubAck(21)],
        ], $log);

        $store->updateMeta('logo.txt', 'brand.txt')->await();

        self::assertSame(['brand.txt over 7: n1', 'logo.txt over 4: deleted'], $this->metaWrites($transport));
    }

    public function testAddLinkFindsATargetThatDirectGetDoesNotHaveYet(): void
    {
        $log = [];
        [$store, $transport] = $this->metaStore([
            'leader shortcut' => [self::NO_MESSAGE],
            'direct real.bin' => [$this->directStatusReply(1, 404, 'Message Not Found')],
            'leader real.bin' => [self::leaderAt(2, self::metaOf('real.bin'))],
            'write shortcut' => [$this->pubAck(3)],
        ], $log);

        self::assertTrue($store->addLink('shortcut', 'real.bin')->await()->isLink());

        self::assertSame(['leader shortcut', 'leader real.bin', 'write shortcut'], $log);
        self::assertSame(['0'], $this->expectedRevisions($transport));
    }

    /**
     * A target that was just deleted or renamed away: a replica can still have its record, and a link to it would
     * dangle.
     */
    public function testAddLinkRefusesADeletedTargetThatDirectGetStillHas(): void
    {
        $log = [];
        [$store, $transport] = $this->metaStore([
            'leader shortcut' => [self::NO_MESSAGE],
            'direct real.bin' => [self::directAt(2, self::metaOf('real.bin'))],
            'leader real.bin' => [self::leaderAt(3, self::metaOf('real.bin', ['nuid' => '', 'deleted' => true]))],
            'write shortcut' => [$this->pubAck(4)],
        ], $log);

        try {
            $store->addLink('shortcut', 'real.bin')->await();
            self::fail('Expected a JetStreamException');
        } catch (JetStreamException $e) {
            self::assertSame('Cannot link to "real.bin": the target object does not exist or is deleted', $e->getMessage());
        }

        self::assertSame(['leader shortcut', 'leader real.bin'], $log);
        self::assertSame([], $this->metaWrites($transport));
    }

    /** @return iterable<string, array{string}> a refused read of the leader of the bucket `other` */
    public static function refusedLeaderReadsOfAnotherBucket(): iterable
    {
        yield '-ERR' => ["-ERR 'Permissions Violation for Publish to \"\$JS.API.STREAM.MSG.GET.OBJ_other\"'\r\n"];
        yield '503' => [self::NO_RESPONDERS];
    }

    /**
     * A target in a bucket the user reads by Direct Get only: the leader of that bucket is asked, and then any replica.
     */
    #[DataProvider('refusedLeaderReadsOfAnotherBucket')]
    public function testAddLinkReadsTheTargetWithDirectGetWhenTheLeaderRefuses(string $refusal): void
    {
        $log = [];
        [$store, $transport] = $this->metaStore([
            'leader shortcut' => [self::NO_MESSAGE],
            'leader real.bin' => [$refusal],
            'direct real.bin' => [self::directAt(2, self::metaOf('real.bin', ['bucket' => 'other']))],
            'write shortcut' => [$this->pubAck(3)],
        ], $log);

        $link = $store->addLink('shortcut', 'real.bin', 'other')->await();

        self::assertSame(['bucket' => 'other', 'name' => 'real.bin'], $link->link);
        self::assertSame(['leader shortcut', 'leader real.bin', 'direct real.bin', 'write shortcut'], $log);
        self::assertSame(
            ['$JS.API.STREAM.MSG.GET.OBJ_assets', '$JS.API.STREAM.MSG.GET.OBJ_other', '$JS.API.DIRECT.GET.OBJ_other'],
            self::jetStreamApiRequestSubjects($transport),
        );
    }

    public function testAddLinkRejectsAnEmptyTargetNameBeforeReadingIt(): void
    {
        $log = [];
        [$store, $transport] = $this->metaStore(['leader shortcut' => [self::NO_MESSAGE]], $log);

        try {
            $store->addLink('shortcut', '')->await();
            self::fail('Expected a JetStreamException');
        } catch (JetStreamException $e) {
            self::assertSame('Invalid object name', $e->getMessage());
        }

        self::assertSame(['$JS.API.STREAM.MSG.GET.OBJ_assets'], self::jetStreamApiRequestSubjects($transport));
    }
}
