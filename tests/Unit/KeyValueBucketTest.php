<?php

declare(strict_types=1);

namespace IDCT\NATS\Tests\Unit;

use Amp\CancelledException;
use Amp\DeferredCancellation;
use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;
use IDCT\NATS\Exception\JetStreamException;
use IDCT\NATS\Exception\TimeoutException;
use IDCT\NATS\Exception\UnsupportedFeatureException;
use IDCT\NATS\JetStream\KeyValue\KeyValueBucket;
use IDCT\NATS\JetStream\KeyValue\KeyValueEntry;
use IDCT\NATS\JetStream\KeyValue\KeyWatchOptions;
use IDCT\NATS\Tests\Support\FakeTransport;
use IDCT\NATS\Tests\Support\OwnsTestResources;
use IDCT\NATS\Tests\Support\ReconnectingTransport;
use IDCT\NATS\Tests\Support\ServerWithoutBatchedDirectGet;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Revolt\EventLoop;

use function Amp\async;
use function Amp\delay;

final class KeyValueBucketTest extends TestCase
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

    /**
     * Post-#118 the request inbox is MUXED: request()/requestWithHeaders() no longer subscribe a fresh
     * inbox per call; instead ONE long-lived wildcard "<base>.*" serves every reply, and each request
     * publishes reply-to "<base>.<token>" and routes by that token. A pre-seeded fixed-subject
     * "MSG _INBOX.x <sid>" / "HMSG _INBOX.x <sid>" therefore no longer reaches the waiting request (its
     * subject is not the request's random "<base>.<token>", so dispatchMuxReply drops it and the request
     * times out).
     *
     * This installs a dynamic responder that mirrors a real server: it learns the mux base + sid from the
     * wildcard SUB, and for each request PUB/HPUB (a publish whose reply-to lives under that base) pops the
     * next reply frame and re-emits it on the CAPTURED reply-to with the learned mux sid. Frames are
     * delivered FIFO in the order requests are written, so a method that issues several requests (KV get's
     * Direct-Get->STREAM.MSG.GET fallback, createKey's put->get->put, getAll's STREAM.INFO pages then the
     * per-key Direct-Get fan-out) still gets its replies in sequence.
     *
     * Subscription deliveries are NOT mux replies (a push consumer's deliver subject for keys/history/
     * watch, or the batched Direct-Get inbox); pass those via $deliverOnSub keyed by a substring of their
     * own SUB subject, and they are enqueued VERBATIM (own sid preserved) once that SUB is written - after
     * the request that created the consumer has already drained its own reply, so they land on the live
     * deliver subscription instead of being dropped during the request read.
     *
     * @param list<string> $replyFrames Pre-built MSG/HMSG reply frames; only their subject+sid are rewritten.
     * @param array<string,list<string>> $deliverOnSub SUB-subject substring => frames emitted on that SUB.
     */
    private function muxServer(FakeTransport $transport, array $replyFrames, array $deliverOnSub = []): void
    {
        $queue = $replyFrames;
        $base = null;
        $muxSid = 1;
        // Tracks which $deliverOnSub groups have already fired (each emits at most once). Kept separate
        // from $deliverOnSub - captured by reference for persistence - so the map itself stays captured by
        // value and its precise list<string> frame type is preserved for the closure's return.
        $fired = [];

        $transport->onWrite = static function (string $bytes) use (&$queue, $deliverOnSub, &$fired, &$base, &$muxSid): array {
            $head = strtok($bytes, "\r\n");
            if ($head === false) {
                return [];
            }

            if (str_starts_with($head, 'SUB ')) {
                $subject = explode(' ', $head)[1] ?? '';
                if (str_starts_with($subject, '_INBOX.') && str_ends_with($subject, '.*')) {
                    // Learn the mux base "<hex>." (strip trailing "*") and the sid the server assigned it.
                    $base = substr($subject, 0, -1);
                    $muxSid = (int) (explode(' ', $head)[2] ?? 1);

                    return [];
                }

                // A non-mux SUB (a push deliver subject / Direct-Get inbox): emit its scripted frames now,
                // once the subscription that will receive them exists.
                foreach ($deliverOnSub as $needle => $frames) {
                    if (!isset($fired[$needle]) && str_contains($subject, $needle)) {
                        $fired[$needle] = true;

                        return $frames;
                    }
                }

                return [];
            }

            if ($base === null || (!str_starts_with($head, 'PUB ') && !str_starts_with($head, 'HPUB '))) {
                return [];
            }

            // PUB <subject> <replyTo> <len>  |  HPUB <subject> <replyTo> <hdrLen> <totLen>
            $replyTo = explode(' ', $head)[2] ?? '';
            if (!str_starts_with($replyTo, $base) || $queue === []) {
                // A plain publish, or a subscription's own inbox (Direct-Get batch) - not a mux request.
                return [];
            }

            return [self::rewriteReplyFrame(array_shift($queue), $replyTo, $muxSid)];
        };
    }

    /**
     * Rewrites a pre-built MSG/HMSG reply frame's subject and sid to the request's captured mux reply-to
     * and the learned mux sid, preserving the payload/header bytes and declared lengths verbatim so the
     * reply's content is delivered unchanged - only its addressing is corrected for the mux inbox.
     */
    private static function rewriteReplyFrame(string $frame, string $replyTo, int $muxSid): string
    {
        $pos = strpos($frame, "\r\n");
        self::assertNotFalse($pos, 'reply frame must have a head line');

        $tokens = explode(' ', substr($frame, 0, $pos));
        $tokens[1] = $replyTo;          // subject
        $tokens[2] = (string) $muxSid;  // mux sid

        return implode(' ', $tokens) . substr($frame, $pos);
    }

    /** Builds a Direct Get reply (HMSG): the stored value as the body, with Nats-* + optional KV-Operation. */
    private function kvDirectReply(string $subject, string $value, int $seq, int $sid, ?string $operation = null): string
    {
        $hdrs = "NATS/1.0\r\nNats-Stream: KV_cfg\r\nNats-Subject: {$subject}\r\nNats-Sequence: {$seq}\r\n";
        if ($operation !== null) {
            $hdrs .= "KV-Operation: {$operation}\r\n";
        }
        $hdrs .= "\r\n";
        $h = strlen($hdrs);

        return sprintf("HMSG _INBOX.x %d %d %d\r\n%s%s\r\n", $sid, $h, $h + strlen($value), $hdrs, $value);
    }

    /** Builds a Direct Get status-only reply (HMSG), e.g. a 404 miss or a non-404 error. */
    private function kvDirectStatus(int $sid, int $code, string $description): string
    {
        $hdrs = "NATS/1.0 {$code} {$description}\r\nStatus: {$code}\r\n\r\n";
        $h = strlen($hdrs);

        return sprintf("HMSG _INBOX.x %d %d %d\r\n%s\r\n", $sid, $h, $h, $hdrs);
    }

    public function testGetFallsBackToStreamMessageWhenDirectGetUnavailable(): void
    {
        // Direct Get -> 503 no-responders (allow_direct disabled / interop bucket); get() must fall
        // back to the leader STREAM.MSG.GET path and still return the value.
        $envelope = sprintf(
            '{"message":{"subject":"$KV.cfg.theme","seq":9,"data":"%s"}}',
            base64_encode('blue'),
        );

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            $this->kvDirectStatus(1, 503, 'No Responders'),                          // Direct Get -> 503
            sprintf("MSG _INBOX.y 2 %d\r\n%s\r\n", strlen($envelope), $envelope),    // STREAM.MSG.GET fallback
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $entry = $client->jetStream()->keyValue('cfg')->get('theme')->await();

        self::assertNotNull($entry);
        self::assertSame('blue', $entry->value);
        self::assertSame('PUT', $entry->operation);
        self::assertSame(9, $entry->revision);

        $writes = implode('||', $transport->writes);
        self::assertStringContainsString('PUB $JS.API.DIRECT.GET.KV_cfg', $writes);
        self::assertStringContainsString('PUB $JS.API.STREAM.MSG.GET.KV_cfg', $writes);
    }

    /**
     * Verifies KV bucket create/delete map to KV stream lifecycle APIs.
     */
    public function testBucketCreateAndDelete(): void
    {
        $createPayload = '{"config":{"name":"KV_cfg","subjects":["$KV.cfg.>"]}}';
        $deletePayload = '{"success":true}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createPayload), $createPayload),
            sprintf("MSG _INBOX.b 2 %d\r\n%s\r\n", strlen($deletePayload), $deletePayload),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $kv = $client->jetStream()->keyValue('cfg');
        $created = $kv->create()->await();
        $deleted = $kv->deleteBucket()->await();

        self::assertSame('KV_cfg', $created->name);
        self::assertTrue($deleted);
        // Post-#118 there is one shared mux SUB (writes[2]) and no per-request SUB/UNSUB, so the two
        // request PUBs are consecutive: create at writes[3], delete at writes[4].
        self::assertStringContainsString('$JS.API.STREAM.CREATE.KV_cfg', $transport->writes[3]);
        self::assertStringContainsString('$JS.API.STREAM.DELETE.KV_cfg', $transport->writes[4]);
    }

    /**
     * Verifies create() defaults include deny_delete and discard:new (ADR-8 / nats.go parity) and
     * that a user override wins (#132).
     */
    public function testBucketCreateSendsKvDefaultsAndAllowsOverride(): void
    {
        $createPayload = '{"config":{"name":"KV_cfg","subjects":["$KV.cfg.>"]}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createPayload), $createPayload),
            sprintf("MSG _INBOX.b 2 %d\r\n%s\r\n", strlen($createPayload), $createPayload),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $kv = $client->jetStream()->keyValue('cfg');
        $kv->create()->await();
        $kv->create(['deny_delete' => false, 'discard' => 'old'])->await();

        // Two consecutive request PUBs over the shared mux inbox: default create at writes[3], override at [4].
        self::assertStringContainsString('"deny_delete":true', $transport->writes[3]);
        self::assertStringContainsString('"discard":"new"', $transport->writes[3]);
        self::assertStringContainsString('"deny_delete":false', $transport->writes[4]);
        self::assertStringContainsString('"discard":"old"', $transport->writes[4]);
    }

    /**
     * Verifies KV put/get/delete operations map and parse values correctly.
     */
    public function testPutGetDelete(): void
    {
        $putAck = '{"stream":"KV_cfg","seq":1,"duplicate":false}';
        $deleteAck = '{"stream":"KV_cfg","seq":2,"duplicate":false}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($putAck), $putAck),
            $this->kvDirectReply('$KV.cfg.theme', 'blue', 1, 2),
            sprintf("MSG _INBOX.c 3 %d\r\n%s\r\n", strlen($deleteAck), $deleteAck),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $kv = $client->jetStream()->keyValue('cfg');
        $put = $kv->put('theme', 'blue')->await();
        $entry = $kv->get('theme')->await();
        $delete = $kv->delete('theme')->await();

        self::assertSame('KV_cfg', $put->stream);
        self::assertInstanceOf(KeyValueEntry::class, $entry);
        self::assertSame('theme', $entry->key);
        self::assertSame('blue', $entry->value);
        self::assertSame('PUT', $entry->operation);
        self::assertSame('KV_cfg', $delete->stream);

        // Three consecutive request publishes over the shared mux inbox (writes[2] is the mux SUB):
        // put HPUB at [3], Direct-Get PUB at [4], delete HPUB at [5].
        self::assertStringStartsWith('PUB $KV.cfg.theme _INBOX.', $transport->writes[3]);
        self::assertStringStartsWith('PUB $JS.API.DIRECT.GET.KV_cfg _INBOX.', $transport->writes[4]);
        self::assertStringStartsWith('HPUB $KV.cfg.theme _INBOX.', $transport->writes[5]);
        self::assertStringContainsString('KV-Operation:DEL', $transport->writes[5]);
    }

    /**
     * A no-responders reply to a KV header request (every put/update/delete with headers routes
     * through publishWithHeadersAck) must surface as JetStreamException(503) - the same taxonomy
     * jsRequest() produces - not a bare NatsException, so a caller catching JetStreamException on a
     * JetStream-disabled server or unbound subject is not surprised (#161).
     */
    public function testDeleteHeaderRequestNormalizesNoRespondersTo503(): void
    {
        $status = "NATS/1.0 503\r\n\r\n";

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        // delete() issues an HPUB request over the mux inbox; the server has no responder bound, so it
        // replies with a 503 no-responders status echoed on the captured reply-to.
        $this->muxServer($transport, [
            'HMSG _INBOX.a 1 ' . strlen($status) . ' ' . strlen($status) . "\r\n" . $status . "\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionCode(503);
        $this->expectExceptionMessage('No JetStream responder');

        $client->jetStream()->keyValue('cfg')->delete('theme')->await();
    }

    /**
     * Verifies createKey() succeeds on an absent key, asserting expected-last-subject-sequence 0 (#19).
     */
    public function testCreateKeySucceedsWhenAbsent(): void
    {
        $putAck = '{"stream":"KV_cfg","seq":1,"duplicate":false}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($putAck), $putAck),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $ack = $client->jetStream()->keyValue('cfg')->createKey('theme', 'blue')->await();

        self::assertSame(1, $ack->seq);
        self::assertStringStartsWith('HPUB $KV.cfg.theme _INBOX.', $transport->writes[3]);
        self::assertStringContainsString('Nats-Expected-Last-Subject-Sequence:0', $transport->writes[3]);
    }

    /**
     * Verifies createKey() throws when the key already has a live value (#19).
     */
    public function testCreateKeyThrowsWhenKeyExists(): void
    {
        // First attempt (expected seq 0) is rejected with a wrong-last-sequence error ack...
        $errAck = '{"error":{"code":400,"err_code":10071,"description":"wrong last sequence: 4"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($errAck), $errAck),
            // ...then the leader shows a live value, so the key really exists.
            self::leaderReply(4, 'green'),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Key already exists');
        $client->jetStream()->keyValue('cfg')->createKey('theme', 'blue')->await();
    }

    /**
     * Verifies createKey() detects the wrong-last-sequence rejection by err_code 10071 even when the
     * server description is reworded (#154).
     */
    public function testCreateKeyDetectsWrongLastSequenceByErrCode(): void
    {
        // Same rejection as testCreateKeyThrowsWhenKeyExists, but the description shares no wording
        // with "wrong last sequence" - only err_code 10071 identifies it.
        $errAck = '{"error":{"code":400,"err_code":10071,"description":"expected stream sequence does not match"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($errAck), $errAck),
            self::leaderReply(4, 'green'),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Key already exists');
        $client->jetStream()->keyValue('cfg')->createKey('theme', 'blue')->await();
    }

    /**
     * Verifies createKey() still detects wrong-last-sequence via the description substring when the
     * envelope carries no err_code (old servers) (#154).
     */
    public function testCreateKeyDetectsWrongLastSequenceWithoutErrCode(): void
    {
        $errAck = '{"error":{"code":400,"description":"wrong last sequence: 4"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($errAck), $errAck),
            self::leaderReply(4, 'green'),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Key already exists');
        $client->jetStream()->keyValue('cfg')->createKey('theme', 'blue')->await();
    }

    /**
     * Verifies a present err_code wins over a misleading description: an envelope whose err_code is
     * NOT 10071 must be rethrown as-is even when the description says "wrong last sequence", so a
     * different API error can never be misread as a key collision (#154).
     */
    public function testCreateKeyRethrowsWhenErrCodeIsNotWrongLastSequence(): void
    {
        $errAck = '{"error":{"code":400,"err_code":10052,"description":"wrong last sequence wording, different error"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($errAck), $errAck),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        try {
            $client->jetStream()->keyValue('cfg')->createKey('theme', 'blue')->await();
            self::fail('a non-10071 err_code must be rethrown, not treated as a key collision');
        } catch (JetStreamException $e) {
            self::assertSame(10052, $e->getErrCode());
            self::assertStringNotContainsString('Key already exists', $e->getMessage());
        }
    }

    /**
     * Verifies the "Key already exists" collision exception keeps the server taxonomy: the HTTP-like
     * 400 in getCode() and the API err_code 10071 in getErrCode() (#154), with no previous exception (#352).
     */
    public function testCreateKeyExistsExceptionCarriesBothCodes(): void
    {
        $errAck = '{"error":{"code":400,"err_code":10071,"description":"wrong last sequence: 4"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($errAck), $errAck),
            self::leaderReply(4, 'green'),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        try {
            $client->jetStream()->keyValue('cfg')->createKey('theme', 'blue')->await();
            self::fail('Expected a JetStreamException');
        } catch (JetStreamException $e) {
            self::assertStringContainsString('Key already exists', $e->getMessage());
            self::assertSame(400, $e->getCode());
            self::assertSame(10071, $e->getErrCode());
            self::assertNull($e->getPrevious());
        }
    }

    /**
     * A replicated bucket refuses a lost exclusive create with err_code 10164 (nats-server 2.11+): createKey() takes it
     * as the conflict it is, re-reads the key, finds a live value and throws its "Key already exists" error with
     * 400 / 10071 and no previous exception (#347, #352).
     */
    public function testCreateKeyTakesErrCode10164AsAConflictAndThrowsKeyExists(): void
    {
        $transport = $this->kvTransport([
            self::apiReply(self::CONFLICT_10164),
            self::leaderReply(4, 'green'),
        ]);
        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        try {
            $client->jetStream()->keyValue('cfg')->createKey('theme', 'blue')->await();
            self::fail('Expected a JetStreamException');
        } catch (JetStreamException $e) {
            self::assertSame('Key already exists: theme', $e->getMessage());
            self::assertSame(400, $e->getCode());
            self::assertSame(10071, $e->getErrCode());
            self::assertNull($e->getPrevious());
        }
    }

    /**
     * A 10164 on the first attempt and a delete tombstone at revision 5: createKey() recreates the key against the
     * tombstone's revision and returns that write's ack (#347).
     */
    public function testCreateKeyRecreatesOverATombstoneAfterErrCode10164(): void
    {
        $ack = '{"stream":"KV_cfg","seq":6,"duplicate":false}';
        $transport = $this->kvTransport([
            self::apiReply(self::CONFLICT_10164),
            self::leaderReply(5, '', 'DEL'),
            self::apiReply($ack),
        ]);
        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $result = $client->jetStream()->keyValue('cfg')->createKey('theme', 'newval')->await();

        self::assertSame(6, $result->seq);
        // writes[3] is the first attempt, [4] the leader read, [5] the second attempt.
        self::assertStringStartsWith('HPUB $KV.cfg.theme _INBOX.', $transport->writes[5]);
        self::assertStringContainsString('Nats-Expected-Last-Subject-Sequence:5', $transport->writes[5]);
    }

    /**
     * Another writer gets in between the re-read that found a tombstone and the second attempt, and the replicated
     * bucket refuses that attempt with 10164: createKey() throws "Key already exists", 400 / 10071, with the server's
     * 10164 in the previous chain - not the server's error itself (#347).
     */
    public function testCreateKeyThrowsKeyExistsWhenItsSecondAttemptGetsErrCode10164(): void
    {
        $transport = $this->kvTransport([
            self::apiReply('{"error":{"code":400,"err_code":10071,"description":"wrong last sequence: 5"}}'),
            self::leaderReply(5, '', 'DEL'),
            self::apiReply(self::CONFLICT_10164),
        ]);
        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        try {
            $client->jetStream()->keyValue('cfg')->createKey('theme', 'newval')->await();
            self::fail('Expected a JetStreamException');
        } catch (JetStreamException $e) {
            self::assertSame('Key already exists: theme', $e->getMessage());
            self::assertSame(400, $e->getCode());
            self::assertSame(10071, $e->getErrCode());
            self::assertSame([10071, 10164], self::errCodesOfPreviousChain($e));
        }
        self::assertStringContainsString('Nats-Expected-Last-Subject-Sequence:5', $transport->writes[5]);
    }

    /**
     * A 10164 on the first attempt, nothing found by the re-read, and a plain 10071 on the second attempt: createKey()
     * throws "Key already exists" with the server's 10071 as the previous (#347). It used to pass the server's error
     * on.
     */
    public function testCreateKeyThrowsKeyExistsWhenItsSecondAttemptGetsErrCode10071(): void
    {
        $transport = $this->kvTransport([
            self::apiReply(self::CONFLICT_10164),
            self::apiReply(self::NO_MESSAGE),
            self::apiReply('{"error":{"code":400,"err_code":10071,"description":"wrong last sequence: 6"}}'),
        ]);
        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        try {
            $client->jetStream()->keyValue('cfg')->createKey('theme', 'newval')->await();
            self::fail('Expected a JetStreamException');
        } catch (JetStreamException $e) {
            self::assertSame('Key already exists: theme', $e->getMessage());
            self::assertSame(400, $e->getCode());
            self::assertSame(10071, $e->getErrCode());
            $previous = $e->getPrevious();
            self::assertInstanceOf(JetStreamException::class, $previous);
            self::assertSame(10071, $previous->getErrCode());
            self::assertSame('wrong last sequence: 6', $previous->getMessage());
        }
        self::assertStringContainsString('Nats-Expected-Last-Subject-Sequence:0', $transport->writes[5]);
    }

    /**
     * Guard: an error other than a revision conflict on createKey()'s second attempt is passed on as it came, even
     * when its description says "wrong last sequence" - the err_code decides (#347).
     */
    public function testCreateKeyPassesOnAnotherErrorOfItsSecondAttempt(): void
    {
        $transport = $this->kvTransport([
            self::apiReply('{"error":{"code":400,"err_code":10071,"description":"wrong last sequence: 5"}}'),
            self::leaderReply(5, '', 'DEL'),
            self::apiReply(self::OTHER_ERROR_10052),
        ]);
        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        try {
            $client->jetStream()->keyValue('cfg')->createKey('theme', 'newval')->await();
            self::fail('Expected a JetStreamException');
        } catch (JetStreamException $e) {
            self::assertSame('wrong last sequence wording, different error', $e->getMessage());
            self::assertSame(400, $e->getCode());
            self::assertSame(10052, $e->getErrCode());
            self::assertNull($e->getPrevious());
        }
    }

    /**
     * update(), delete() and purge() with an expected revision on a replicated bucket: the server's 10164 is thrown
     * again with the same message and code and err_code 10071, the server's error as the previous, so that a revision
     * conflict has one err_code on every bucket (#347).
     *
     * @param 'update'|'delete'|'purge' $operation
     */
    #[DataProvider('writesWithAnExpectedRevision')]
    public function testARevisionConflictWithErrCode10164IsThrownAs10071WithTheServersErrorAsPrevious(string $operation): void
    {
        $e = $this->failureOfAWriteWithAnExpectedRevision($operation, self::CONFLICT_10164);

        self::assertSame('wrong last sequence', $e->getMessage());
        self::assertSame(400, $e->getCode());
        self::assertSame(10071, $e->getErrCode());
        $previous = $e->getPrevious();
        self::assertInstanceOf(JetStreamException::class, $previous);
        self::assertSame(10164, $previous->getErrCode());
        self::assertSame(400, $previous->getCode());
        self::assertSame('wrong last sequence', $previous->getMessage());
    }

    /**
     * Guard: a plain 10071 conflict of update(), delete() and purge() with an expected revision is passed on
     * unchanged, with no previous (#347).
     *
     * @param 'update'|'delete'|'purge' $operation
     */
    #[DataProvider('writesWithAnExpectedRevision')]
    public function testARevisionConflictWithErrCode10071IsPassedOnUnchanged(string $operation): void
    {
        $e = $this->failureOfAWriteWithAnExpectedRevision(
            $operation,
            '{"error":{"code":400,"err_code":10071,"description":"wrong last sequence: 5"}}',
        );

        self::assertSame('wrong last sequence: 5', $e->getMessage());
        self::assertSame(400, $e->getCode());
        self::assertSame(10071, $e->getErrCode());
        self::assertNull($e->getPrevious());
    }

    /**
     * Guard: another error of update(), delete() and purge() with an expected revision keeps its err_code, even when
     * its description says "wrong last sequence" (#347).
     *
     * @param 'update'|'delete'|'purge' $operation
     */
    #[DataProvider('writesWithAnExpectedRevision')]
    public function testAnotherErrorOfAWriteWithAnExpectedRevisionIsPassedOnUnchanged(string $operation): void
    {
        $e = $this->failureOfAWriteWithAnExpectedRevision($operation, self::OTHER_ERROR_10052);

        self::assertSame('wrong last sequence wording, different error', $e->getMessage());
        self::assertSame(400, $e->getCode());
        self::assertSame(10052, $e->getErrCode());
        self::assertNull($e->getPrevious());
    }

    /**
     * @return iterable<string, array{'update'|'delete'|'purge'}>
     */
    public static function writesWithAnExpectedRevision(): iterable
    {
        yield 'update()' => ['update'];
        yield 'delete() with an expected revision' => ['delete'];
        yield 'purge() with an expected revision' => ['purge'];
    }

    /** A replicated stream's refusal of a write whose subject has another write in flight (nats-server 2.11+). */
    private const CONFLICT_10164 = '{"error":{"code":400,"err_code":10164,"description":"wrong last sequence"}}';

    /** Another API error whose description misleadingly says "wrong last sequence". */
    private const OTHER_ERROR_10052 = '{"error":{"code":400,"err_code":10052,"description":"wrong last sequence wording, different error"}}';

    /**
     * Writes 'theme' with expected revision 4 through $operation against a server that answers $reply, checks the
     * header went out, and returns what the write threw.
     *
     * @param 'update'|'delete'|'purge' $operation
     */
    private function failureOfAWriteWithAnExpectedRevision(string $operation, string $reply): JetStreamException
    {
        $transport = $this->kvTransport([self::apiReply($reply)]);
        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();
        $kv = $client->jetStream()->keyValue('cfg');

        $write = match ($operation) {
            'update' => $kv->update('theme', 'green', 4),
            'delete' => $kv->delete('theme', null, 4),
            'purge' => $kv->purge('theme', null, 4),
        };

        try {
            $write->await();
        } catch (JetStreamException $e) {
            self::assertStringStartsWith('HPUB $KV.cfg.theme _INBOX.', $transport->writes[3]);
            self::assertStringContainsString('Nats-Expected-Last-Subject-Sequence:4', $transport->writes[3]);

            return $e;
        }

        self::fail('Expected a JetStreamException');
    }

    /**
     * A connected-server transport whose requests are answered by $replyFrames in order ({@see muxServer()}).
     *
     * @param list<string> $replyFrames
     */
    private function kvTransport(array $replyFrames): FakeTransport
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, $replyFrames);

        return $transport;
    }

    /** A MSG frame carrying a JSON API reply (its subject and sid are rewritten by {@see muxServer()}). */
    private static function apiReply(string $json): string
    {
        return sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($json), $json);
    }

    /**
     * The err_codes of the exceptions in $e's previous chain, outermost first (null for one without an err_code).
     *
     * @return list<int|null>
     */
    private static function errCodesOfPreviousChain(\Throwable $e): array
    {
        $codes = [];
        for ($previous = $e->getPrevious(); $previous !== null; $previous = $previous->getPrevious()) {
            $codes[] = $previous instanceof JetStreamException ? $previous->getErrCode() : null;
        }

        return $codes;
    }

    /**
     * Verifies create() with a mirror translates the bucket name to KV_ and emits no subjects (#62).
     */
    public function testCreateWithMirrorTranslatesBucketName(): void
    {
        $reply = '{"config":{"name":"KV_dst"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($reply), $reply),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $client->jetStream()->keyValue('dst')->create(['mirror' => 'src'])->await();

        $create = $transport->writes[3];
        self::assertStringContainsString('$JS.API.STREAM.CREATE.KV_dst', $create);
        self::assertStringContainsString('"mirror":{"name":"KV_src"}', $create);
        // No `subjects` key at all, as nats.go sends it (#401).
        self::assertStringNotContainsString('"subjects"', $create);
    }

    /**
     * Verifies create() with sources + extended config translates source names and passes config (#62).
     */
    public function testCreateWithSourcesAndExtendedConfig(): void
    {
        $reply = '{"config":{"name":"KV_agg"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($reply), $reply),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $client->jetStream()->keyValue('agg')->create([
            'sources' => ['b1', 'b2'],
            'compression' => 's2',
            'placement' => ['cluster' => 'c1'],
        ])->await();

        $create = $transport->writes[3];
        // Each KV source carries the mandatory ADR-57 transform re-subjecting copied records into
        // THIS bucket's prefix - without it, sourced entries are invisible to every read/watch path.
        self::assertStringContainsString(
            '"sources":[{"name":"KV_b1","subject_transforms":[{"src":"$KV.b1.>","dest":"$KV.agg.>"}]},'
            . '{"name":"KV_b2","subject_transforms":[{"src":"$KV.b2.>","dest":"$KV.agg.>"}]}]',
            $create,
        );
        // A sourced bucket keeps its OWN subjects (only mirrors omit them).
        self::assertStringContainsString('"subjects":["$KV.agg.>"]', $create);
        self::assertStringContainsString('"compression":"s2"', $create);
        self::assertStringContainsString('"placement":{"cluster":"c1"}', $create);
    }

    /**
     * A source carrying its own subject_transforms passes through VERBATIM (nats.go jetstream /
     * ADR-57 full-control rule): no KV_ name prefixing, no auto transform - this is how non-KV
     * streams are sourced into a bucket.
     */
    public function testCreateSourceWithCustomTransformsPassesThroughVerbatim(): void
    {
        $reply = '{"config":{"name":"KV_agg"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($reply), $reply),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $client->jetStream()->keyValue('agg')->create([
            'sources' => [[
                'name' => 'RAW_EVENTS',
                'subject_transforms' => [['src' => 'raw.>', 'dest' => '$KV.agg.>']],
            ]],
        ])->await();

        $create = $transport->writes[3];
        self::assertStringContainsString(
            '"sources":[{"name":"RAW_EVENTS","subject_transforms":[{"src":"raw.>","dest":"$KV.agg.>"}]}]',
            $create,
            'a source with custom transforms must pass through untouched (no KV_ prefix, no auto transform)',
        );
    }

    /**
     * A mirror bucket gets mirror_direct (nats.go CreateKeyValue parity) and this handle's WRITES
     * go through to the ORIGIN's prefix: the mirror stream ingests no subjects of its own, so a
     * put to the mirror bucket's own `$KV.<bucket>.` prefix would answer 503 no-responders - the
     * pre-fix behavior that made mirror buckets unwritable.
     */
    public function testCreateMirrorEnablesMirrorDirectAndWritesThroughToOrigin(): void
    {
        $createReply = '{"config":{"name":"KV_dst"}}';
        $putAck = '{"stream":"KV_src","seq":11}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createReply), $createReply),
            sprintf("MSG _INBOX.b 1 %d\r\n%s\r\n", strlen($putAck), $putAck),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $kv = $client->jetStream()->keyValue('dst');
        $kv->create(['mirror' => 'src'])->await();
        $ack = $kv->put('theme', 'blue')->await();

        $writes = implode('', $transport->writes);
        self::assertStringContainsString('"mirror_direct":true', $writes);
        self::assertStringContainsString('"mirror":{"name":"KV_src"}', $writes);
        // Write-through: the put publishes to the ORIGIN's subject, not the mirror's own prefix.
        self::assertStringContainsString('PUB $KV.src.theme ', $writes);
        self::assertStringNotContainsString('PUB $KV.dst.theme', $writes);
        self::assertSame(11, $ack->seq);
    }

    /**
     * A cross-domain mirror (`domain` shorthand) converts to the external JetStream API prefix and
     * routes WRITES through `<api>.$KV.<origin>.` while READS use the ORIGIN's prefix against the
     * local mirror stream - mirrored records keep the origin's subjects (nats.go mapStreamToKVS
     * parity; pre-fix both sides used the mirror's own prefix and found nothing).
     */
    public function testCreateCrossDomainMirrorRoutesWritesAndReadsThroughOrigin(): void
    {
        $createReply = '{"config":{"name":"KV_dst"}}';
        $putAck = '{"stream":"KV_src","seq":3}';
        // Direct-get reply carrying the ORIGIN-prefixed subject the mirror stream stores.
        $direct = $this->kvDirectReply('$KV.src.cache', 'warm', 3, 1);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createReply), $createReply),
            sprintf("MSG _INBOX.b 1 %d\r\n%s\r\n", strlen($putAck), $putAck),
            $direct,
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $kv = $client->jetStream()->keyValue('dst');
        $kv->create(['mirror' => ['bucket' => 'src', 'domain' => 'HUB']])->await();

        $writes = implode('', $transport->writes);
        self::assertStringContainsString('"external":{"api":"$JS.HUB.API"}', $writes);
        self::assertStringNotContainsString('"domain"', $writes, 'domain is a client-side shorthand, never sent');

        $kv->put('cache', 'warm')->await();
        $kv->get('cache')->await();

        $writes = implode('', $transport->writes);
        // Writes cross domains through the external API prefix to the origin subject.
        self::assertStringContainsString('PUB $JS.HUB.API.$KV.src.cache ', $writes);
        // Reads hit the LOCAL mirror stream, but under the ORIGIN's subject.
        self::assertStringContainsString('"last_by_subj":"$KV.src.cache"', $writes);
        self::assertStringNotContainsString('$KV.dst.cache', $writes);
    }

    /**
     * bind() resolves the mirror prefixes for a handle ATTACHED to an existing mirror bucket
     * (created elsewhere): STREAM.INFO reveals the mirror config, after which writes go through to
     * the origin exactly as on a created handle. Pre-fix an attached mirror handle was unusable.
     */
    public function testBindResolvesMirrorPrefixesFromStreamInfo(): void
    {
        $info = '{"config":{"name":"KV_dst","max_msgs_per_subject":1,"mirror":{"name":"KV_src"}}}';
        $putAck = '{"stream":"KV_src","seq":4}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($info), $info),
            sprintf("MSG _INBOX.b 1 %d\r\n%s\r\n", strlen($putAck), $putAck),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $kv = $client->jetStream()->keyValue('dst')->bind()->await();
        $kv->put('theme', 'blue')->await();

        $writes = implode('', $transport->writes);
        self::assertStringContainsString('$JS.API.STREAM.INFO.KV_dst', $writes);
        self::assertStringContainsString('PUB $KV.src.theme ', $writes, 'an attached mirror handle must write through to the origin after bind()');
        self::assertStringNotContainsString('PUB $KV.dst.theme', $writes);
    }

    /**
     * A mirror's server stores a record under the origin's subject, unless a subject transform of the mirror puts it
     * under the mirror's own prefix, and the handle reads it there, whether the origin is in the same domain or another
     * (#435). Writes go to the origin in every row. A row is the mirror without its name, as create() sends it and
     * STREAM.INFO reports it, the subject a get() asks for and the subject a put() publishes to.
     *
     * @return iterable<string, array{array<string,mixed>, string, string}>
     */
    public static function mirrorConfigsAndTheirSubjects(): iterable
    {
        $hub = ['external' => ['api' => '$JS.HUB.API']];
        $toOwnPrefix = ['src' => '$KV.src.>', 'dest' => '$KV.dst.>'];
        $put = '$KV.src.k';
        $putThroughHub = '$JS.HUB.API.$KV.src.k';
        $transforms = static fn(array ...$entries): array => ['subject_transforms' => array_values($entries)];

        yield 'no transform' => [[], '$KV.src.k', $put];
        yield 'an empty external api' => [['external' => ['api' => '']], '$KV.src.k', $put];
        yield 'an empty transform list' => [$transforms(), '$KV.src.k', $put];
        yield 'a filter_subject' => [['filter_subject' => '$KV.src.k'], '$KV.src.k', $put];
        yield 'a transform without dest' => [$transforms(['src' => '$KV.src.>']), '$KV.src.k', $put];
        yield 'a transform with an empty dest' => [$transforms(['src' => '$KV.src.>', 'dest' => '']), '$KV.src.k', $put];
        yield 'a transform with dest equal to src' => [
            $transforms(['src' => '$KV.src.>', 'dest' => '$KV.src.>']), '$KV.src.k', $put,
        ];
        yield 'a transform to $KV.dst-2.>' => [
            $transforms(['src' => '$KV.src.>', 'dest' => '$KV.dst-2.>']), '$KV.src.k', $put,
        ];
        yield 'another domain without a transform' => [$hub, '$KV.src.k', $putThroughHub];
        yield 'a transform to $KV.dst.>' => [$transforms($toOwnPrefix), '$KV.dst.k', $put];
        yield 'a filter-only transform, then one to $KV.dst.a.>' => [
            $transforms(['src' => '$KV.src.b.>'], ['src' => '$KV.src.>', 'dest' => '$KV.dst.a.>']), '$KV.dst.k', $put,
        ];
        yield 'a transform to $KV.dst.a.>, then a filter-only one' => [
            $transforms(['src' => '$KV.src.a.>', 'dest' => '$KV.dst.a.>'], ['src' => '$KV.src.b.>']), '$KV.dst.k', $put,
        ];
        yield 'another domain with a transform to $KV.dst.>' => [
            $hub + $transforms($toOwnPrefix), '$KV.dst.k', $putThroughHub,
        ];
    }

    /**
     * @param array<string,mixed> $mirror
     */
    #[DataProvider('mirrorConfigsAndTheirSubjects')]
    public function testMirrorHandleReadsWhereTheMirrorStoresItsRecords(array $mirror, string $readSubject, string $writeSubject): void
    {
        $mirror = ['name' => 'KV_src'] + $mirror;
        $config = ['name' => 'KV_dst', 'max_msgs_per_subject' => 1, 'mirror' => $mirror];

        foreach (['create()', 'bind()'] as $madeBy) {
            $transport = $this->kvTransport([
                self::apiReply(json_encode(['config' => $config], JSON_THROW_ON_ERROR)),
                $this->kvDirectReply($readSubject, 'v', 1, 1),
                self::apiReply('{"stream":"KV_src","seq":2}'),
            ]);
            $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
            $client->connect()->await();

            $kv = $client->jetStream()->keyValue('dst');
            if ($madeBy === 'create()') {
                $kv->create(['mirror' => $mirror])->await();
            } else {
                $kv->bind()->await();
            }
            $kv->get('k')->await();
            $kv->put('k', 'v')->await();

            $writes = implode('', $transport->writes);
            preg_match_all('/"last_by_subj":"([^"]*)"/', $writes, $asked);
            self::assertSame([$readSubject], $asked[1], 'the read of a handle after ' . $madeBy);
            preg_match_all('/^H?PUB (\S+) /m', $writes, $published);
            $keyWrites = array_filter($published[1], static fn(string $subject): bool => !str_starts_with($subject, '$JS.API.'));
            self::assertSame([$writeSubject], array_values($keyWrites), 'the write of a handle after ' . $madeBy);
        }
    }

    /**
     * createKey() of a deleted key through a mirror handle: the read that finds the delete marker asks the leader of the
     * mirror's stream for the origin's subject (#434), and a mirror keeps the origin's sequences, so the second write
     * expects the marker's revision (#435). Reading under its own prefix, the handle found nothing, expected 0 again and
     * was refused with "Key already exists".
     */
    public function testCreateKeyThroughAMirrorHandleOverADeleteMarkerExpectsTheMarkersSequence(): void
    {
        $transport = $this->kvTransport([
            self::apiReply('{"config":{"name":"KV_dst"}}'),
            self::apiReply('{"error":{"code":400,"err_code":10071,"description":"wrong last sequence: 7"}}'),
            self::apiReply(json_encode(['message' => [
                'subject' => '$KV.src.k',
                'seq' => 7,
                'hdrs' => base64_encode("NATS/1.0\r\nKV-Operation: DEL\r\n\r\n"),
            ]], JSON_THROW_ON_ERROR)),
            self::apiReply('{"stream":"KV_src","seq":8}'),
        ]);
        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $kv = $client->jetStream()->keyValue('dst');
        $kv->create(['mirror' => 'src'])->await();
        $ack = $kv->createKey('k', 'again')->await();

        self::assertSame(8, $ack->seq);
        $sent = [];
        foreach ($transport->writes as $write) {
            if (preg_match('/^HPUB (\S+) .*Nats-Expected-Last-Subject-Sequence:(\d+)/s', $write, $match) === 1) {
                $sent[] = ['write', $match[1], $match[2]];
            } elseif (preg_match('/^PUB \$JS\.API\.STREAM\.MSG\.GET\.(\S+) .*"last_by_subj":"([^"]*)"/s', $write, $match) === 1) {
                $sent[] = ['read', $match[1], $match[2]];
            }
        }
        self::assertSame(
            [['write', '$KV.src.k', '0'], ['read', 'KV_dst', '$KV.src.k'], ['write', '$KV.src.k', '7']],
            $sent,
        );
    }

    /**
     * A FAILED mirror create must not poison the handle: mirror prefixes are applied only after
     * createStream() succeeds (nats.go builds the KV handle only from a successful create). Pre-fix
     * the prefixes were applied BEFORE the await and never reset, so after a rejected cross-domain
     * mirror create every put published through the foreign API to the origin bucket and every get
     * read the origin subject - silent write misdirection and read blindness on a bucket whose
     * create failed. Both forms of the create (no `subjects` key, then `"subjects":[]`, #401) are
     * refused, and the lookup create() makes after the 10058 (#394) finds a bucket without a
     * description and with a duplicate window of its own (#399), so no correction applies and the
     * 10058 is the call's answer.
     */
    public function testFailedMirrorCreateLeavesHandleOnPlainBucketSubjects(): void
    {
        $createError = '{"error":{"code":400,"err_code":10058,"description":"stream name already in use with a different configuration"}}';
        $putAck = '{"stream":"KV_dst","seq":1}';
        $noDescription = '{"config":{"name":"KV_dst","duplicate_window":120000000000}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createError), $createError),   // STREAM.CREATE -> rejected
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createError), $createError),   // STREAM.CREATE with [] -> rejected (#401)
            sprintf("MSG _INBOX.i 1 %d\r\n%s\r\n", strlen($noDescription), $noDescription), // STREAM.INFO: no description (#394)
            sprintf("MSG _INBOX.b 1 %d\r\n%s\r\n", strlen($putAck), $putAck),             // put ack
            $this->kvDirectReply('$KV.dst.theme', 'blue', 1, 1),                          // Direct Get
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $kv = $client->jetStream()->keyValue('dst');
        try {
            $kv->create(['mirror' => ['bucket' => 'src', 'domain' => 'HUB']])->await();
            self::fail('the rejected mirror create must surface as an error');
        } catch (JetStreamException $e) {
            self::assertStringContainsString('already in use', $e->getMessage());
        }

        $kv->put('theme', 'blue')->await();
        $entry = $kv->get('theme')->await();

        self::assertNotNull($entry);
        self::assertSame('blue', $entry->value);

        $writes = implode('', $transport->writes);
        // Writes stay on THIS bucket's own subject - not routed through the foreign API to the
        // origin of the mirror that was never created. (The STREAM.CREATE payload legitimately
        // carries the external api string, so only PUBLISH frames are pinned here.)
        self::assertStringContainsString('PUB $KV.dst.theme ', $writes);
        self::assertStringNotContainsString('PUB $JS.HUB.API.', $writes);
        // Reads target this bucket's own subject too, not the origin's.
        self::assertStringContainsString('"last_by_subj":"$KV.dst.theme"', $writes);
        self::assertStringNotContainsString('$KV.src.theme', $writes);
    }

    /**
     * Re-binding a handle to a stream that is NO LONGER a mirror must clear the stale mirror
     * prefixes: bind() re-resolves from the confirmed server config. Pre-fix bind() only ever SET
     * prefixes, so a handle that once fronted a mirror kept routing writes to the old origin after
     * the bucket was re-created as a plain bucket.
     */
    public function testRebindToNonMirrorStreamClearsStalePrefixes(): void
    {
        $mirrorInfo = '{"config":{"name":"KV_dst","max_msgs_per_subject":1,"mirror":{"name":"KV_src"}}}';
        $plainInfo = '{"config":{"name":"KV_dst","max_msgs_per_subject":1}}';
        $putAck = '{"stream":"KV_dst","seq":4}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($mirrorInfo), $mirrorInfo),  // bind #1: mirror
            sprintf("MSG _INBOX.b 1 %d\r\n%s\r\n", strlen($putAck), $putAck),          // put #1 ack
            sprintf("MSG _INBOX.c 1 %d\r\n%s\r\n", strlen($plainInfo), $plainInfo),    // bind #2: plain
            sprintf("MSG _INBOX.d 1 %d\r\n%s\r\n", strlen($putAck), $putAck),          // put #2 ack
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $kv = $client->jetStream()->keyValue('dst');

        // While bound to the mirror, writes go through to the origin.
        $kv->bind()->await();
        $kv->put('theme', 'blue')->await();
        self::assertStringContainsString('PUB $KV.src.theme ', implode('', $transport->writes));

        // Re-bound to a non-mirror stream: the stale origin prefixes are gone.
        $kv->bind()->await();
        $kv->put('theme', 'green')->await();

        $writes = implode('', $transport->writes);
        self::assertSame(1, substr_count($writes, 'PUB $KV.src.theme '), 'only the pre-rebind put may target the origin');
        self::assertStringContainsString('PUB $KV.dst.theme ', $writes, 'after re-bind writes must use the bucket\'s own subject');
    }

    /**
     * The `bucket` source alias explicitly declares a KV BUCKET, so it is KV_-prefixed
     * UNCONDITIONALLY: a bucket legitimately named "KV_x" is backed by stream KV_KV_x and its
     * records live under $KV.KV_x.>. Pre-fix the name-key idempotence guard was also applied to
     * the alias, silently resolving `['bucket' => 'KV_x']` to bucket x's stream and subjects -
     * the aggregate then copied the WRONG bucket's records.
     */
    public function testCreateSourceBucketAliasIsKvPrefixedUnconditionally(): void
    {
        $reply = '{"config":{"name":"KV_agg"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($reply), $reply),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $client->jetStream()->keyValue('agg')->create(['sources' => [['bucket' => 'KV_x']]])->await();

        $create = $transport->writes[3];
        self::assertStringContainsString(
            '"sources":[{"name":"KV_KV_x","subject_transforms":[{"src":"$KV.KV_x.>","dest":"$KV.agg.>"}]}]',
            $create,
            'the bucket alias must map bucket "KV_x" to ITS backing stream/subjects, not bucket "x"\'s',
        );
    }

    /**
     * The `name` source key keeps nats.go's stream-name semantics: "KV_x" already names the
     * backing stream (of bucket x) and is used as-is - no double prefix, transform on bucket x's
     * subjects. Complements the unconditional `bucket`-alias prefixing above.
     */
    public function testCreateSourceNameKeyKeepsKvStreamNameSemantics(): void
    {
        $reply = '{"config":{"name":"KV_agg"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($reply), $reply),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $client->jetStream()->keyValue('agg')->create(['sources' => [['name' => 'KV_x']]])->await();

        $create = $transport->writes[3];
        self::assertStringContainsString(
            '"sources":[{"name":"KV_x","subject_transforms":[{"src":"$KV.x.>","dest":"$KV.agg.>"}]}]',
            $create,
            'a KV_-prefixed name key must resolve as the backing stream name itself (nats.go idempotence)',
        );
        self::assertStringNotContainsString('KV_KV_', $create);
    }

    /**
     * The `bucket` MIRROR alias is KV_-prefixed unconditionally too: mirroring bucket "KV_x"
     * targets stream KV_KV_x, and this handle's write-through prefix resolves to that bucket's
     * live subjects ($KV.KV_x.). Pre-fix the alias resolved to bucket x's stream and
     * applyMirrorPrefixes routed the mirror's writes into the wrong bucket.
     */
    public function testCreateMirrorBucketAliasIsKvPrefixedUnconditionally(): void
    {
        $createReply = '{"config":{"name":"KV_dst"}}';
        $putAck = '{"stream":"KV_KV_x","seq":2}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createReply), $createReply),
            sprintf("MSG _INBOX.b 1 %d\r\n%s\r\n", strlen($putAck), $putAck),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $kv = $client->jetStream()->keyValue('dst');
        $kv->create(['mirror' => ['bucket' => 'KV_x']])->await();
        $kv->put('theme', 'blue')->await();

        $writes = implode('', $transport->writes);
        self::assertStringContainsString('"mirror":{"name":"KV_KV_x"}', $writes);
        // Write-through targets bucket "KV_x"'s live subjects, not bucket "x"'s.
        self::assertStringContainsString('PUB $KV.KV_x.theme ', $writes);
        self::assertStringNotContainsString('PUB $KV.x.theme', $writes);
    }

    /**
     * A mirror NAME that is already the backing `KV_` stream name keeps nats.go's stream-name
     * semantics: used as-is, never double-prefixed (the counterpart of the unconditional
     * `bucket`-alias prefixing - only the alias escapes the ambiguity).
     */
    public function testCreateMirrorNameKeyKeepsKvStreamNameSemantics(): void
    {
        $createReply = '{"config":{"name":"KV_dst"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createReply), $createReply),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $client->jetStream()->keyValue('dst')->create(['mirror' => ['name' => 'KV_src']])->await();

        $create = $transport->writes[3];
        self::assertStringContainsString('"mirror":{"name":"KV_src"}', $create);
        self::assertStringNotContainsString('KV_KV_', $create, 'an already-prefixed mirror name must not be double-prefixed');
    }

    /**
     * Verifies getRevision returns the entry stored at a specific sequence (#33).
     */
    public function testGetRevisionReturnsEntryAtSequence(): void
    {
        $reply = '{"message":{"subject":"$KV.cfg.theme","seq":2,"data":"' . base64_encode('blue') . '"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($reply), $reply),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $entry = $client->jetStream()->keyValue('cfg')->getRevision('theme', 2)->await();

        self::assertNotNull($entry);
        self::assertSame('theme', $entry->key);
        self::assertSame('blue', $entry->value);
        self::assertSame(2, $entry->revision);
        self::assertStringContainsString('$JS.API.STREAM.MSG.GET.KV_cfg', $transport->writes[3]);
        self::assertStringContainsString('"seq":2', $transport->writes[3]);
    }

    /**
     * Verifies getRevision returns null when the sequence stores a different key (#33).
     */
    public function testGetRevisionReturnsNullForDifferentKey(): void
    {
        $reply = '{"message":{"subject":"$KV.cfg.other","seq":2,"data":"' . base64_encode('x') . '"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($reply), $reply),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        self::assertNull($client->jetStream()->keyValue('cfg')->getRevision('theme', 2)->await());
    }

    /**
     * Verifies delete() with an expected revision emits the compare-and-delete header (#34).
     */
    public function testDeleteWithExpectedRevisionSendsHeader(): void
    {
        $ack = '{"stream":"KV_cfg","seq":5,"duplicate":false}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($ack), $ack),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $client->jetStream()->keyValue('cfg')->delete('theme', null, 4)->await();

        self::assertStringStartsWith('HPUB $KV.cfg.theme _INBOX.', $transport->writes[3]);
        self::assertStringContainsString('KV-Operation:DEL', $transport->writes[3]);
        self::assertStringContainsString('Nats-Expected-Last-Subject-Sequence:4', $transport->writes[3]);
    }

    /**
     * Verifies history() returns an empty list when the key has no stored revisions (#41).
     */
    public function testHistoryReturnsEmptyWhenNoPending(): void
    {
        $createReply = '{"stream_name":"KV_cfg","name":"HIST","num_pending":0,"config":{"deliver_subject":"d","ack_policy":"none"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createReply), $createReply),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        self::assertSame([], $client->jetStream()->keyValue('cfg')->history('theme')->await());
    }

    /**
     * Verifies history() collects all stored revisions in order, stopping when caught up (#41).
     */
    public function testHistoryCollectsAllRevisions(): void
    {
        $createReply = '{"stream_name":"KV_cfg","name":"HIST","num_pending":2,"config":{"deliver_subject":"d","ack_policy":"none"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        // CONSUMER.CREATE is a mux request; the two replay deliveries land on the push deliver
        // subscription (sid 2), enqueued once its SUB is written so the request read cannot drain them.
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createReply), $createReply),
        ], [
            '_INBOX.KV.HIST' => [
                // Two deliveries on the push deliver subject (sid 2); pending counts down to 0.
                "MSG dlv 2 \$JS.ACK.KV_cfg.HIST.1.5.1.0.1 2\r\nv1\r\n",
                "MSG dlv 2 \$JS.ACK.KV_cfg.HIST.1.6.2.0.0 2\r\nv2\r\n",
            ],
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $history = $client->jetStream()->keyValue('cfg')->history('theme')->await();

        self::assertCount(2, $history);
        self::assertSame(['v1', 'v2'], array_map(static fn($e): ?string => $e->value, $history));
        self::assertSame([5, 6], array_map(static fn($e): ?int => $e->revision, $history));

        // The replay consumer lives in the server's memory (#427).
        $configs = self::kvConsumerCreateConfigs($transport);
        self::assertCount(1, $configs);
        self::assertTrue($configs[0]['mem_storage'] ?? null);
    }

    public function testHistoryToleratesDeliveryWithoutMetadataAndKeepsCollecting(): void
    {
        // #96: a delivery lacking a parseable $JS.ACK reply subject (a control / non-conformant frame)
        // must be skipped - not thrown out of the shared dispatch loop (which would tear down delivery for
        // every subscription, the #90 class) and not recorded as a bogus history entry.
        $createReply = '{"stream_name":"KV_cfg","name":"HIST","num_pending":1,"config":{"deliver_subject":"d","ack_policy":"none"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createReply), $createReply),
        ], [
            '_INBOX.KV.HIST' => [
                // A metadata-less delivery (no $JS.ACK reply subject) on the history subscription (sid 2).
                "MSG dlv 2 2\r\nxx\r\n",
                // A well-formed delivery follows and completes the replay (num_pending=0, last token).
                "MSG dlv 2 \$JS.ACK.KV_cfg.HIST.1.6.1.0.0 2\r\nv1\r\n",
            ],
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $history = $client->jetStream()->keyValue('cfg')->history('theme')->await();

        // The metadata-less frame was skipped; only the valid revision is recorded.
        self::assertCount(1, $history);
        self::assertSame('v1', $history[0]->value);
        self::assertSame(6, $history[0]->revision);
    }

    /**
     * Verifies keys() returns the live key names (deleted keys excluded) WITHOUT downloading any value
     * bytes: it drives a last_per_subject + headers_only ephemeral consumer and filters DEL tombstones
     * by the KV-Operation header alone (#25/#110). The consumer replays each key's latest record with
     * headers only; the DEL record is excluded and no Direct Get / value body crosses the wire.
     */
    public function testKeysReturnsLiveKeyNames(): void
    {
        // CONSUMER.CREATE reply (sid 1): a headers-only last_per_subject consumer with four records pending.
        $consumerReply = '{"stream_name":"KV_cfg","name":"KEYS","num_pending":4,'
            . '"config":{"deliver_subject":"_INBOX.KV.KEYS.x","ack_policy":"none",'
            . '"deliver_policy":"last_per_subject","headers_only":true}}';
        // Headers-only deliveries on the deliver subscription (sid 2). The $JS.ACK reply subject's last
        // token is num_pending; the final delivery reports 0, signalling the replay has caught up.
        // A frame on a subject OUTSIDE this bucket's prefix (keyFromSubject -> null) must be dropped, not
        // enumerated - a non-null-AND-non-empty guard, so a truthy key is required.
        $otherHdrs = "NATS/1.0\r\nNats-Sequence: 2\r\n\r\n";                              // $KV.other.k -> non-key (excluded)
        $usernameHdrs = "NATS/1.0\r\nNats-Sequence: 3\r\nKV-Operation: DEL\r\n\r\n";      // username -> DEL (excluded)
        $emailHdrs = "NATS/1.0\r\nNats-Sequence: 4\r\n\r\n";                              // email -> live
        $phoneHdrs = "NATS/1.0\r\nNats-Sequence: 5\r\n\r\n";                              // phone -> live (caught up)
        $oh = strlen($otherHdrs);
        $uh = strlen($usernameHdrs);
        $eh = strlen($emailHdrs);
        $ph = strlen($phoneHdrs);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        // CONSUMER.CREATE is a mux request; the headers-only replay lands on the deliver subscription
        // (sid 2), enqueued once its SUB is written so the request read cannot drain it first.
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($consumerReply), $consumerReply),
        ], [
            '_INBOX.KV.KEYS' => [
                sprintf("HMSG \$KV.other.k 2 \$JS.ACK.KV_cfg.KEYS.1.2.1.0.3 %d %d\r\n%s\r\n", $oh, $oh, $otherHdrs),
                sprintf("HMSG \$KV.cfg.username 2 \$JS.ACK.KV_cfg.KEYS.1.3.2.0.2 %d %d\r\n%s\r\n", $uh, $uh, $usernameHdrs),
                sprintf("HMSG \$KV.cfg.email 2 \$JS.ACK.KV_cfg.KEYS.1.4.3.0.1 %d %d\r\n%s\r\n", $eh, $eh, $emailHdrs),
                sprintf("HMSG \$KV.cfg.phone 2 \$JS.ACK.KV_cfg.KEYS.1.5.4.0.0 %d %d\r\n%s\r\n", $ph, $ph, $phoneHdrs),
            ],
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $keys = $client->jetStream()->keyValue('cfg')->keys()->await();

        // BOTH live keys are returned (the DEL tombstone and the out-of-prefix frame are excluded). The
        // replay order (stream-sequence order) is unspecified, so compare canonically.
        self::assertCount(2, $keys);
        self::assertEqualsCanonicalizing(['email', 'phone'], $keys);

        // The enumeration consumer must filter on this bucket's whole keyspace (prefix + '>'), request
        // headers_only + last_per_subject (no value bytes), and keys() must never issue a Direct Get.
        $consumerCreate = '';
        foreach ($transport->writes as $w) {
            if (str_contains($w, '$JS.API.CONSUMER.CREATE.KV_cfg')) {
                $consumerCreate = $w;
                break;
            }
        }
        self::assertStringContainsString('"$KV.cfg.>"', $consumerCreate);
        self::assertStringContainsString('"headers_only":true', $consumerCreate);
        self::assertStringContainsString('"deliver_policy":"last_per_subject"', $consumerCreate);
        self::assertStringNotContainsString('$JS.API.DIRECT.GET', implode('', $transport->writes));

        // The ephemeral deliver subscription (sid 2) is torn down once enumeration completes.
        self::assertStringContainsString("UNSUB 2\r\n", implode('', $transport->writes));
    }

    /**
     * Connects a client whose CONSUMER.CREATE reply is $consumerReply (a mux request, echoed on its
     * captured reply-to) and whose deliver subscription (sid 2) is fed $deliverFrames once its SUB is
     * written, for the keys() enumeration tests. When keys() short-circuits without subscribing (no live
     * keys), $deliverFrames are never enqueued - so a seeded "ghost" frame stays unconsumed unless a
     * mutant wrongly proceeds to subscribe.
     *
     * @param list<string> $deliverFrames
     * @return array{0: NatsClient, 1: FakeTransport}
     */
    private function connectForKeys(string $consumerReply, array $deliverFrames = []): array
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($consumerReply), $consumerReply),
        ], $deliverFrames === [] ? [] : ['_INBOX.KV.KEYS' => $deliverFrames]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        return [$client, $transport];
    }

    /** A single live headers-only delivery on sid 2 whose ACK reports num_pending 0 (immediately caught up). */
    private function keysLiveTerminatorFrame(string $key): string
    {
        $hdrs = "NATS/1.0\r\nNats-Sequence: 3\r\n\r\n";
        $h = strlen($hdrs);

        return sprintf("HMSG \$KV.cfg.%s 2 \$JS.ACK.KV_cfg.KEYS.1.3.1.0.0 %d %d\r\n%s\r\n", $key, $h, $h, $hdrs);
    }

    /**
     * A consumer reporting num_pending 0 means the bucket has no live keys: keys() must short-circuit to
     * [] WITHOUT ever subscribing to the deliver inbox (no replay to consume). A live frame is seeded so
     * that any code path which wrongly proceeds past the short-circuit would enumerate it and be caught.
     *
     * Falsifies the `=== 0` -> `=== -1` mutation of the short-circuit guard, which would proceed to the
     * replay, subscribe, drain the seeded frame, and return ['ghost'].
     */
    public function testKeysReturnsEmptyWithoutSubscribingWhenConsumerReportsNoPending(): void
    {
        $consumerReply = '{"stream_name":"KV_cfg","name":"KEYS","num_pending":0,'
            . '"config":{"deliver_subject":"_INBOX.KV.KEYS.x","ack_policy":"none",'
            . '"deliver_policy":"last_per_subject","headers_only":true}}';

        [$client, $transport] = $this->connectForKeys($consumerReply, [$this->keysLiveTerminatorFrame('ghost')]);

        $keys = $client->jetStream()->keyValue('cfg')->keys()->await();

        self::assertSame([], $keys);
        self::assertStringNotContainsString('SUB _INBOX.KV.KEYS', implode('', $transport->writes));
    }

    /**
     * An ABSENT num_pending must be read as 0 (the `?? 0` default) and short-circuit to []. A seeded live
     * frame catches any mutation that resolves the absent value to a non-zero pending and proceeds.
     *
     * Falsifies the `?? 0` -> `?? -1` and `?? 1` mutations (both make an absent num_pending non-zero, so
     * keys() would subscribe, drain the seeded frame, and return ['ghost']).
     */
    public function testKeysTreatsAbsentNumPendingAsNoLiveKeys(): void
    {
        // No num_pending field at all.
        $consumerReply = '{"stream_name":"KV_cfg","name":"KEYS",'
            . '"config":{"deliver_subject":"_INBOX.KV.KEYS.x","ack_policy":"none",'
            . '"deliver_policy":"last_per_subject","headers_only":true}}';

        [$client, $transport] = $this->connectForKeys($consumerReply, [$this->keysLiveTerminatorFrame('ghost')]);

        $keys = $client->jetStream()->keyValue('cfg')->keys()->await();

        self::assertSame([], $keys);
        self::assertStringNotContainsString('SUB _INBOX.KV.KEYS', implode('', $transport->writes));
    }

    /**
     * num_pending must be coerced with (int) before the `=== 0` test: a JSON float 0.0 (as a proxy or
     * non-canonical server might send) is a zero pending count and must short-circuit to []. Without the
     * cast, `0.0 === 0` is false and keys() would wrongly proceed.
     *
     * Falsifies the (int) cast removal on the num_pending read.
     */
    public function testKeysCastsFloatZeroNumPendingToNoLiveKeys(): void
    {
        $consumerReply = '{"stream_name":"KV_cfg","name":"KEYS","num_pending":0.0,'
            . '"config":{"deliver_subject":"_INBOX.KV.KEYS.x","ack_policy":"none",'
            . '"deliver_policy":"last_per_subject","headers_only":true}}';

        [$client, $transport] = $this->connectForKeys($consumerReply, [$this->keysLiveTerminatorFrame('ghost')]);

        $keys = $client->jetStream()->keyValue('cfg')->keys()->await();

        self::assertSame([], $keys);
        self::assertStringNotContainsString('SUB _INBOX.KV.KEYS', implode('', $transport->writes));
    }

    /**
     * When the consumer reports pending records but the replay makes NO progress (no delivery ever
     * arrives), keys() must fail with a JetStreamException bounded by the CALLER-supplied progress
     * timeout - and it must still tear down the deliver subscription (the finally), never leak it.
     *
     * Falsifies (a) the `??=` -> `=` mutation that discards the caller's timeout and uses the 5 s default
     * (the message would quote 5.000 s, not the caller's 0.050 s); (b) the finally-unwrap mutation,
     * which on the throw path would skip the unsubscribe, leaving no UNSUB for the deliver sid; and (c)
     * a wrong `$replayed` starting value (`-1` or `1` in place of `0`): since nothing is ever delivered,
     * the quoted count exposes it directly (#372).
     */
    public function testKeysThrowsOnStalledReplayAndStillUnsubscribes(): void
    {
        // num_pending > 0 so keys() proceeds to the replay, but no deliver frame is ever seeded, so the
        // consumer never reports "caught up" and the progress clock expires.
        $consumerReply = '{"stream_name":"KV_cfg","name":"KEYS","num_pending":2,'
            . '"config":{"deliver_subject":"_INBOX.KV.KEYS.x","ack_policy":"none",'
            . '"deliver_policy":"last_per_subject","headers_only":true}}';

        [$client, $transport] = $this->connectForKeys($consumerReply);

        try {
            $client->jetStream()->keyValue('cfg')->keys(0.05)->await();
            self::fail('expected a stalled-replay JetStreamException');
        } catch (JetStreamException $e) {
            // Pin the whole message shape: it must OPEN with the stalled banner, quote the CALLER's
            // 0.05 s bound (not the 5 s default), count 0 replayed records, and CLOSE with the
            // not-caught-up tail.
            self::assertStringStartsWith('Key enumeration stalled', $e->getMessage());
            self::assertStringContainsString('0.050 s', $e->getMessage());
            self::assertStringContainsString('collected 0 key(s)', $e->getMessage());
            self::assertStringContainsString('replay not caught up', $e->getMessage());
        }

        // The deliver subscription (sid 2) is unsubscribed even on the throw path.
        self::assertStringContainsString("UNSUB 2\r\n", implode('', $transport->writes));

        // Closed here as well as at tearDown (#183), which joins the close and checks nothing is left running.
        $client->disconnect()->await();
    }

    /**
     * The record count N that keys()' stall message quotes counts every replayed record, markers
     * included, matching the stall clock's own count (#370): a DEL marker, a PURGE marker and a live
     * key are delivered, each still reporting pending records, and then nothing more, so the replay
     * stalls having counted all three rather than falling back to live keys only (#372).
     */
    public function testKeysStalledReplayMessageCountsMarkersAndLiveKeys(): void
    {
        [$client] = $this->connectForPurgeDeletes(20, [
            $this->replayRecordFrame('k0', 'DEL', 1, 0, 10),
            $this->replayRecordFrame('k1', 'PURGE', 2, 0, 10, consumerSeq: 2),
            $this->replayRecordFrame('k2', null, 3, 0, 10, consumerSeq: 3),
        ]);

        try {
            $client->jetStream()->keyValue('cfg')->keys(0.1)->await();
            self::fail('expected a stalled-replay JetStreamException');
        } catch (JetStreamException $e) {
            self::assertStringContainsString('collected 3 key(s)', $e->getMessage());
        }

        $client->disconnect()->await();
    }

    /**
     * The two replay methods that create an ephemeral push consumer and must delete it once they are done
     * (#367): keys() scripted with the consumer name KEYS, history('theme') with HIST. Every test below
     * runs against both via this provider.
     *
     * @return iterable<string, array{string}>
     */
    public static function replayOperations(): iterable
    {
        yield 'keys()' => ['keys'];
        yield "history('theme')" => ['history'];
    }

    /** The consumer name a connectForReplay() create reply scripts for $op ('keys' or 'history'). */
    private function replayConsumerName(string $op): string
    {
        return $op === 'keys' ? 'KEYS' : 'HIST';
    }

    /** The substring of $op's own deliver SUB subject, as muxServer()'s $deliverOnSub expects. */
    private function replayDeliverNeedle(string $op): string
    {
        return $op === 'keys' ? '_INBOX.KV.KEYS' : '_INBOX.KV.HIST';
    }

    /** A CONSUMER.CREATE reply for $op; $named = false omits `name`, as a server that assigns none would. */
    private function replayCreateReply(string $op, int $numPending, bool $named = true): string
    {
        $name = $named ? sprintf(',"name":"%s"', $this->replayConsumerName($op)) : '';

        return sprintf(
            '{"stream_name":"KV_cfg"%s,"num_pending":%d,"config":{"deliver_subject":"d","ack_policy":"none"}}',
            $name,
            $numPending,
        );
    }

    /** The one delivery that reports num_pending 0 (caught up at once) for $op, key/revision 'theme'/v1. */
    private function replayCaughtUpFrame(string $op): string
    {
        if ($op === 'keys') {
            return $this->keysLiveTerminatorFrame('theme');
        }

        return "MSG dlv 2 \$JS.ACK.KV_cfg.HIST.1.3.1.0.0 2\r\nv1\r\n";
    }

    /** Calls $op on bucket 'cfg' through a client with an optional domain, and awaits the result. */
    private function callReplay(NatsClient $client, string $op, ?string $domain = null, ?float $progressTimeoutSeconds = null): mixed
    {
        $kv = $client->jetStream(domain: $domain)->keyValue('cfg');

        return $op === 'keys'
            ? $kv->keys($progressTimeoutSeconds)->await()
            : $kv->history('theme', $progressTimeoutSeconds)->await();
    }

    /**
     * Connects a client for a keys()/history() replay test, the same way connectForKeys() does: the create
     * reply is a mux request, and $deliverFrames (when given) are enqueued verbatim on the deliver
     * subscription for $op once its SUB is written.
     *
     * @param list<string> $deliverFrames
     * @return array{0: NatsClient, 1: FakeTransport}
     */
    private function connectForReplay(string $op, string $createReply, array $deliverFrames = [], ?NatsOptions $options = null): array
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createReply), $createReply),
        ], $deliverFrames === [] ? [] : [$this->replayDeliverNeedle($op) => $deliverFrames]);

        $client = $this->own(new NatsClient($options ?? new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        return [$client, $transport];
    }

    /**
     * keys() and history() delete their replay consumer exactly once, with a bare publish (no reply
     * subject - never a request) to `$JS.API.CONSUMER.DELETE.<stream>.<consumer>`, after the deliver
     * subscription (sid 2) is unsubscribed (#367).
     */
    #[DataProvider('replayOperations')]
    public function testReplayDeletesItsConsumerExactlyOnceAfterUnsubscribing(string $op): void
    {
        $name = $this->replayConsumerName($op);
        [$client, $transport] = $this->connectForReplay($op, $this->replayCreateReply($op, 1), [$this->replayCaughtUpFrame($op)]);

        $this->callReplay($client, $op);

        $writes = implode('', $transport->writes);
        $deleteFrame = "PUB \$JS.API.CONSUMER.DELETE.KV_cfg.{$name} 0\r\n\r\n";
        self::assertSame(1, substr_count($writes, $deleteFrame), 'the delete must be written exactly once');
        self::assertGreaterThan(
            strpos($writes, "UNSUB 2\r\n"),
            strpos($writes, $deleteFrame),
            'the delete must be written after the deliver subscription is torn down',
        );
    }

    /**
     * A create reply reporting no pending records short-circuits keys()/history() to an empty result
     * without ever subscribing to the deliver inbox - but the consumer still exists on the server and
     * must still be deleted (#367).
     */
    #[DataProvider('replayOperations')]
    public function testReplayDeletesItsConsumerWhenThereIsNoPending(string $op): void
    {
        $name = $this->replayConsumerName($op);
        [$client, $transport] = $this->connectForReplay($op, $this->replayCreateReply($op, 0));

        $this->callReplay($client, $op);

        $writes = implode('', $transport->writes);
        self::assertSame(1, substr_count($writes, "PUB \$JS.API.CONSUMER.DELETE.KV_cfg.{$name} 0\r\n\r\n"));
        self::assertStringNotContainsString('SUB ' . $this->replayDeliverNeedle($op), $writes);
    }

    /**
     * A stalled replay (no delivery arrives within the caller's progress bound) still deletes the
     * consumer, after the deliver subscription is unsubscribed - the stall exception still reaches the
     * caller (#367).
     */
    #[DataProvider('replayOperations')]
    public function testReplayDeletesItsConsumerAfterAStalledReplayThrows(string $op): void
    {
        $name = $this->replayConsumerName($op);
        // num_pending > 0 so the replay proceeds, but no deliver frame is ever seeded: the progress
        // clock expires and the call throws (mirrors testKeysThrowsOnStalledReplayAndStillUnsubscribes).
        [$client, $transport] = $this->connectForReplay($op, $this->replayCreateReply($op, 2));

        try {
            $this->callReplay($client, $op, progressTimeoutSeconds: 0.05);
            self::fail('expected a stalled-replay JetStreamException');
        } catch (JetStreamException $e) {
            // Expected: the stall bound is #121's own check, not this one's concern. Pin that it is the
            // stall exception (both methods' messages contain "stalled"), not any other JetStreamException.
            self::assertStringContainsString('stalled', $e->getMessage());
        }

        $writes = implode('', $transport->writes);
        $deleteFrame = "PUB \$JS.API.CONSUMER.DELETE.KV_cfg.{$name} 0\r\n\r\n";
        self::assertSame(1, substr_count($writes, $deleteFrame));
        self::assertGreaterThan(strpos($writes, "UNSUB 2\r\n"), strpos($writes, $deleteFrame));

        $client->disconnect()->await();
    }

    /**
     * On a context with a JetStream domain, the delete goes through the domain's own API prefix, exactly
     * as the consumer's own create did (#367).
     */
    #[DataProvider('replayOperations')]
    public function testReplayDeletesThroughTheDomainPrefix(string $op): void
    {
        $name = $this->replayConsumerName($op);
        [$client, $transport] = $this->connectForReplay($op, $this->replayCreateReply($op, 1), [$this->replayCaughtUpFrame($op)]);

        $this->callReplay($client, $op, domain: 'hub');

        $writes = implode('', $transport->writes);
        self::assertStringContainsString("PUB \$JS.hub.API.CONSUMER.DELETE.KV_cfg.{$name} 0\r\n\r\n", $writes);
    }

    /**
     * A delete whose write fails (a closed connection, an invalid subject, a lost write) is swallowed: it
     * must never turn a successful keys()/history() call into an error (#367).
     */
    #[DataProvider('replayOperations')]
    public function testReplayReturnsItsResultWhenTheDeleteWriteFails(string $op): void
    {
        [$client, $transport] = $this->connectForReplay(
            $op,
            $this->replayCreateReply($op, 1),
            [$this->replayCaughtUpFrame($op)],
            new NatsOptions(requestTimeoutMs: 1000, reconnectEnabled: false),
        );
        $transport->throwOnWriteContaining = 'CONSUMER.DELETE';

        $result = $this->callReplay($client, $op);

        self::assertNotSame([], $result, 'the call must still return its own result');
    }

    /**
     * A create reply without `name` is read as an empty consumer name (#367's "do not special-case"): the
     * delete publish()'s subject then ends in a bare dot, which fails validation before anything reaches
     * the wire. That failure is caught the same as any other, so the call still returns its result, and
     * nothing containing CONSUMER.DELETE is ever written.
     */
    #[DataProvider('replayOperations')]
    public function testReplayWithoutAConsumerNameWritesNoDelete(string $op): void
    {
        [$client, $transport] = $this->connectForReplay(
            $op,
            $this->replayCreateReply($op, 1, named: false),
            [$this->replayCaughtUpFrame($op)],
        );

        $result = $this->callReplay($client, $op);

        self::assertNotSame([], $result, 'the call must still return its own result');
        self::assertStringNotContainsString('CONSUMER.DELETE', implode('', $transport->writes));
    }

    /**
     * Replays that miss a record or get one twice, each delivery written as (consumer sequence, num_pending):
     * the consumer sequence of a complete replay goes up by one with each delivery, from 1. Each comes once with
     * a read per delivery and once in a single read.
     *
     * @return iterable<string, array{string, list<array{int, int}>, bool}>
     */
    public static function interruptedReplays(): iterable
    {
        $replays = [
            'a gap' => [[1, 2], [3, 0]],
            'the first delivery missing' => [[2, 0]],
            'the replay starting again' => [[1, 2], [2, 1], [1, 2], [2, 1], [3, 0]],
            'a repeat and a gap that add up' => [[1, 2], [1, 2], [3, 0]],
        ];

        foreach (self::replayOperations() as $opName => [$op]) {
            foreach ($replays as $name => $deliveries) {
                yield "{$opName}, {$name}, a read each" => [$op, $deliveries, false];
                yield "{$opName}, {$name}, one read" => [$op, $deliveries, true];
            }
        }
    }

    /**
     * A delivery of $op's replay on the deliver subscription (sid 2) with consumer sequence $consumerSeq and
     * $pending: a live key for keys(), a revision of `theme` for history().
     */
    private function replayDelivery(string $op, int $consumerSeq, int $pending): string
    {
        return $op === 'keys'
            ? $this->replayRecordFrame('k' . $consumerSeq, null, $consumerSeq, 0, $pending, consumerSeq: $consumerSeq)
            : "MSG \$KV.cfg.theme 2 \$JS.ACK.KV_cfg.HIST.1.{$consumerSeq}.{$consumerSeq}.0.{$pending} 2\r\nv1\r\n";
    }

    /**
     * keys() and history() fail when their replay misses a record or gets one twice, also when the delivery that
     * shows it comes in the read that ends the replay: they return nothing, unsubscribe, and delete the consumer
     * once (#430).
     *
     * @param list<array{int, int}> $deliveries
     */
    #[DataProvider('interruptedReplays')]
    public function testAnInterruptedReplayFailsTheCallAndDeletesItsConsumer(string $op, array $deliveries, bool $oneRead): void
    {
        $frames = array_map(fn(array $delivery): string => $this->replayDelivery($op, ...$delivery), $deliveries);
        [$client, $transport] = $this->connectForReplay(
            $op,
            $this->replayCreateReply($op, 3),
            $oneRead ? [implode('', $frames)] : $frames,
        );

        try {
            $this->callReplay($client, $op);
            self::fail('expected the replay to be reported as interrupted');
        } catch (JetStreamException $e) {
            self::assertStringStartsWith(
                $op === 'keys' ? 'Key enumeration interrupted: ' : 'Key history for "theme" interrupted: ',
                $e->getMessage(),
            );
            self::assertStringContainsString('records are missing or repeated', $e->getMessage());
            self::assertStringContainsString('the call can be repeated', $e->getMessage());
        }

        $writes = implode('', $transport->writes);
        $deleteFrame = "PUB \$JS.API.CONSUMER.DELETE.KV_cfg.{$this->replayConsumerName($op)} 0\r\n\r\n";
        self::assertSame(1, substr_count($writes, $deleteFrame));
        self::assertStringContainsString("UNSUB 2\r\n", $writes);
        self::assertGreaterThan(strpos($writes, "UNSUB 2\r\n"), strpos($writes, $deleteFrame));
    }

    /**
     * The deliver handler only notes the interruption. It can run in a read of the application's own, here a
     * processIncoming() loop in a fiber of its own, and that read must not get the call's error (#430, #90).
     */
    #[DataProvider('replayOperations')]
    public function testAnInterruptedReplayDoesNotFailTheApplicationsOwnRead(string $op): void
    {
        $transport = new ReconnectingTransport();
        $client = $this->own(new NatsClient(new NatsOptions(connectTimeoutMs: 500, pingIntervalSeconds: 0), $transport));
        $client->connect()->await();
        $createReply = $this->replayCreateReply($op, 3);
        $transport->responder = static fn(string $subject, ?string $replyTo, string $payload): array => str_starts_with($subject, '$JS.API.CONSUMER.CREATE.') && $replyTo !== null
            ? $transport->replyFrame($replyTo, $createReply)
            : [];
        // The first delivery is number 2.
        $transport->afterWrite = function (string $bytes) use ($transport, $op): void {
            if (str_starts_with($bytes, 'SUB _INBOX.KV.')) {
                $transport->pushFrame($this->replayDelivery($op, 2, 1));
            }
        };

        $stop = new DeferredCancellation();
        $failures = [];
        $reader = async(static function () use ($client, $stop, &$failures): void {
            while (!$stop->getCancellation()->isRequested()) {
                try {
                    $client->processIncoming($stop->getCancellation())->await();
                } catch (CancelledException) {
                    return;
                } catch (\Throwable $e) {
                    $failures[] = $e;

                    return;
                }
            }
        });
        delay(0.01); // The application's read is under way before the call starts.

        try {
            $this->callReplay($client, $op, progressTimeoutSeconds: 1.0);
            self::fail('expected the replay to be reported as interrupted');
        } catch (JetStreamException $e) {
            self::assertStringContainsString('interrupted', $e->getMessage());
        } finally {
            $stop->cancel();
            $reader->await();
        }

        self::assertSame([], $failures, "the application's read must not get the call's error");
    }

    /**
     * purgeDeletes() runs on keys()' replay: one that misses a record, here between two markers, fails the call
     * before any STREAM.PURGE, and its consumer is deleted once (#430).
     */
    public function testPurgeDeletesSendsNoPurgeWhenItsReplayIsInterrupted(): void
    {
        [$client, $transport] = $this->connectForPurgeDeletes(
            3,
            [
                $this->replayRecordFrame('a', 'DEL', 4, 0, 2),
                $this->replayRecordFrame('c', 'DEL', 6, 0, 0, consumerSeq: 3),
            ],
            [self::purgeReply(1), self::purgeReply(1)],
        );

        try {
            $client->jetStream()->keyValue('cfg')->purgeDeletes()->await();
            self::fail('expected the replay to be reported as interrupted');
        } catch (JetStreamException $e) {
            self::assertStringStartsWith('Key enumeration interrupted: ', $e->getMessage());
        }

        self::assertSame([], self::streamPurgeRequests($transport));
        self::assertSame(1, substr_count(implode('', $transport->writes), "PUB \$JS.API.CONSUMER.DELETE.KV_cfg.KEYS 0\r\n\r\n"));
    }

    /** A key written while the replay runs is delivered again: keys() lists it once (#430). */
    public function testKeysListsAKeyWrittenDuringTheReplayOnce(): void
    {
        [$client] = $this->connectForReplay('keys', $this->replayCreateReply('keys', 2), [
            $this->replayRecordFrame('a', null, 1, 0, 1),
            $this->replayRecordFrame('b', null, 2, 0, 1, consumerSeq: 2),
            $this->replayRecordFrame('a', null, 3, 0, 0, consumerSeq: 3),
        ]);

        self::assertSame(['a', 'b'], $client->jetStream()->keyValue('cfg')->keys()->await());
    }

    /** @return iterable<string, array{string}> */
    public static function markerOperations(): iterable
    {
        yield 'DEL' => ['DEL'];
        yield 'PURGE' => ['PURGE'];
    }

    /** A key deleted or purged while the replay runs was delivered as live first: keys() leaves it out (#430). */
    #[DataProvider('markerOperations')]
    public function testKeysLeavesOutAKeyDeletedDuringTheReplay(string $operation): void
    {
        [$client] = $this->connectForReplay('keys', $this->replayCreateReply('keys', 2), [
            $this->replayRecordFrame('a', null, 1, 0, 1),
            $this->replayRecordFrame('b', null, 2, 0, 1, consumerSeq: 2),
            $this->replayRecordFrame('a', $operation, 3, 0, 0, consumerSeq: 3),
        ]);

        self::assertSame(['b'], $client->jetStream()->keyValue('cfg')->keys()->await());
    }

    /** PHP turns the array key "123" into an int: keys() still returns the name as a string (#430). */
    public function testKeysReturnsANumericKeyNameAsAString(): void
    {
        [$client] = $this->connectForReplay('keys', $this->replayCreateReply('keys', 1), [
            $this->replayRecordFrame('123', null, 1, 0, 0),
        ]);

        self::assertSame(['123'], $client->jetStream()->keyValue('cfg')->keys()->await());
    }

    /**
     * A headers-only replay delivery of the `cfg` bucket's key $key on the deliver subscription (sid 2) of
     * keys() and purgeDeletes(), whose `$JS.ACK` reply subject carries the stream sequence $seq, the consumer
     * sequence $consumerSeq (the number of the delivery, from 1), the store timestamp $timestampNanos and
     * $pending, as a server's does (#368/#430). A null $operation is a live key (no `KV-Operation` header);
     * $markerReason adds the `Nats-Marker-Reason` of a server-written marker.
     */
    private function replayRecordFrame(string $key, ?string $operation, int $seq, int $timestampNanos, int $pending, ?string $markerReason = null, int $consumerSeq = 1): string
    {
        $hdrs = "NATS/1.0\r\nNats-Sequence: {$seq}\r\n";
        if ($operation !== null) {
            $hdrs .= "KV-Operation: {$operation}\r\n";
        }
        if ($markerReason !== null) {
            $hdrs .= "Nats-Marker-Reason: {$markerReason}\r\n";
        }
        $hdrs .= "\r\n";
        $h = strlen($hdrs);

        return sprintf(
            "HMSG \$KV.cfg.%s 2 \$JS.ACK.KV_cfg.KEYS.1.%d.%d.%d.%d %d %d\r\n%s\r\n",
            $key,
            $seq,
            $consumerSeq,
            $timestampNanos,
            $pending,
            $h,
            $h,
            $hdrs,
        );
    }

    /**
     * The store timestamp, in nanoseconds since the epoch, of a record $ageSeconds old by this machine's
     * clock; a negative age is a record stamped ahead of it (clock skew).
     */
    private static function timestampAged(float $ageSeconds): int
    {
        return (int) ((microtime(true) - $ageSeconds) * 1e9);
    }

    /**
     * Connects a client for the purgeDeletes() tests (#368): the CONSUMER.CREATE reply names the consumer
     * KEYS and reports $numPending records, $records are delivered on the deliver subscription once its SUB
     * is written, and the STREAM.PURGE requests get $purgeReplies (JSON) one each, in order. The consumer's
     * delete is a plain publish and takes no reply.
     *
     * @param list<string> $records
     * @param list<string> $purgeReplies
     * @return array{0: NatsClient, 1: FakeTransport}
     */
    private function connectForPurgeDeletes(int $numPending, array $records, array $purgeReplies = []): array
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $frames = [];
        foreach ([$this->replayCreateReply('keys', $numPending), ...$purgeReplies] as $reply) {
            $frames[] = sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($reply), $reply);
        }
        $this->muxServer($transport, $frames, $records === [] ? [] : ['_INBOX.KV.KEYS' => $records]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        return [$client, $transport];
    }

    /**
     * The STREAM.PURGE requests written, in write order, each as its request subject and its decoded body
     * (#368). Asserting on the decoded body, not on a substring of the bytes, pins every field it carries.
     *
     * @return list<array{subject: string, body: array<string,mixed>}>
     */
    private static function streamPurgeRequests(FakeTransport $transport): array
    {
        $written = implode('', $transport->writes);
        preg_match_all('/PUB (\S+\.STREAM\.PURGE\.\S+) \S+ (\d+)\r\n/', $written, $heads, PREG_OFFSET_CAPTURE | PREG_SET_ORDER);

        $requests = [];
        foreach ($heads as $head) {
            $payload = substr($written, $head[0][1] + strlen($head[0][0]), (int) $head[2][0]);
            $body = json_decode($payload, true, 16, JSON_THROW_ON_ERROR);
            self::assertIsArray($body);
            /** @var array<string,mixed> $body */
            $requests[] = ['subject' => $head[1][0], 'body' => $body];
        }

        return $requests;
    }

    /** A STREAM.PURGE reply that reports $purged records removed. */
    private static function purgeReply(int $purged): string
    {
        return sprintf('{"type":"io.nats.jetstream.api.v1.stream_purge_response","success":true,"purged":%d}', $purged);
    }

    /**
     * purgeDeletes() purges a key whose latest record is an old DEL marker from the record after the
     * marker: `seq` is the marker's stream sequence + 1, so the marker and every earlier record of the key
     * go, while a record written after the replay would stay (#368). The replay is keys()' own:
     * `last_per_subject`, headers only, over the whole bucket.
     */
    public function testPurgeDeletesPurgesAnOldMarkerUpToItsOwnSequence(): void
    {
        [$client, $transport] = $this->connectForPurgeDeletes(
            1,
            [$this->replayRecordFrame('k', 'DEL', 7, 0, 0)],
            [self::purgeReply(2)],
        );

        $purged = $client->jetStream()->keyValue('cfg')->purgeDeletes()->await();

        self::assertSame(2, $purged);
        self::assertSame(
            [['subject' => '$JS.API.STREAM.PURGE.KV_cfg', 'body' => ['filter' => '$KV.cfg.k', 'seq' => 8]]],
            self::streamPurgeRequests($transport),
        );

        $configs = self::kvConsumerCreateConfigs($transport);
        self::assertCount(1, $configs);
        self::assertSame('$KV.cfg.>', $configs[0]['filter_subject'] ?? null);
        self::assertSame('last_per_subject', $configs[0]['deliver_policy'] ?? null);
        self::assertTrue($configs[0]['headers_only'] ?? null);
        self::assertTrue($configs[0]['mem_storage'] ?? null);
    }

    /**
     * A marker younger than the threshold keeps itself: the purge carries `seq: <marker's own sequence>`,
     * which removes the revisions under the marker and leaves the marker in place (#368/#379).
     */
    public function testPurgeDeletesKeepsAYoungMarkerItself(): void
    {
        [$client, $transport] = $this->connectForPurgeDeletes(
            1,
            [$this->replayRecordFrame('k', 'DEL', 7, self::timestampAged(0.0), 0)],
            [self::purgeReply(3)],
        );

        self::assertSame(3, $client->jetStream()->keyValue('cfg')->purgeDeletes()->await());
        self::assertSame(
            [['subject' => '$JS.API.STREAM.PURGE.KV_cfg', 'body' => ['filter' => '$KV.cfg.k', 'seq' => 7]]],
            self::streamPurgeRequests($transport),
        );
    }

    /**
     * A young marker at stream sequence 1 has nothing under it (nats-server 2.10/2.11 would remove the
     * marker and every later record of the key for `seq: 1`), so purgeDeletes() sends no request for it
     * and goes on to the next marker rather than stopping there (#379). The second marker sits at
     * sequence 2, the lowest sequence the skip must not reach: a skip widened past sequence 1 (`<= 2` in
     * place of `=== 1`) would also skip this one and turn the test red (#385).
     */
    public function testPurgeDeletesSkipsAYoungMarkerAtSequenceOneAndPurgesTheNextOne(): void
    {
        [$client, $transport] = $this->connectForPurgeDeletes(
            2,
            [
                $this->replayRecordFrame('a', 'DEL', 1, self::timestampAged(0.0), 1),
                $this->replayRecordFrame('b', 'DEL', 2, self::timestampAged(0.0), 0, consumerSeq: 2),
            ],
            [self::purgeReply(4)],
        );

        self::assertSame(4, $client->jetStream()->keyValue('cfg')->purgeDeletes()->await());
        self::assertSame(
            [['subject' => '$JS.API.STREAM.PURGE.KV_cfg', 'body' => ['filter' => '$KV.cfg.b', 'seq' => 2]]],
            self::streamPurgeRequests($transport),
        );
    }

    /**
     * An old marker at stream sequence 1 still gets purged up to its own sequence + 1: the sequence-1
     * skip applies only to a young marker, never to an old one (#379).
     */
    public function testPurgeDeletesPurgesAnOldMarkerAtSequenceOne(): void
    {
        [$client, $transport] = $this->connectForPurgeDeletes(
            1,
            [$this->replayRecordFrame('k', 'DEL', 1, 0, 0)],
            [self::purgeReply(0)],
        );

        self::assertSame(0, $client->jetStream()->keyValue('cfg')->purgeDeletes()->await());
        self::assertSame(
            [['subject' => '$JS.API.STREAM.PURGE.KV_cfg', 'body' => ['filter' => '$KV.cfg.k', 'seq' => 2]]],
            self::streamPurgeRequests($transport),
        );
    }

    /**
     * A PURGE marker and a server-written `Nats-Marker-Reason` marker are purged as a DEL marker is, in
     * replay order, and a live key - with no `KV-Operation` header or with `PUT` - gets no purge (#368).
     */
    public function testPurgeDeletesTreatsPurgeAndServerMarkersAsDeleteMarkersAndSkipsLiveKeys(): void
    {
        [$client, $transport] = $this->connectForPurgeDeletes(
            4,
            [
                $this->replayRecordFrame('live', null, 3, 0, 3),
                $this->replayRecordFrame('p', 'PURGE', 4, 0, 2, consumerSeq: 2),
                $this->replayRecordFrame('m', null, 5, 0, 1, markerReason: 'MaxAge', consumerSeq: 3),
                $this->replayRecordFrame('put', 'PUT', 6, 0, 0, consumerSeq: 4),
            ],
            [self::purgeReply(1), self::purgeReply(1)],
        );

        self::assertSame(2, $client->jetStream()->keyValue('cfg')->purgeDeletes()->await());
        self::assertSame(
            [
                ['subject' => '$JS.API.STREAM.PURGE.KV_cfg', 'body' => ['filter' => '$KV.cfg.p', 'seq' => 5]],
                ['subject' => '$JS.API.STREAM.PURGE.KV_cfg', 'body' => ['filter' => '$KV.cfg.m', 'seq' => 6]],
            ],
            self::streamPurgeRequests($transport),
        );
    }

    /**
     * The threshold rows of purgeDeletes() (#368/#379): the threshold, the marker's age in seconds by
     * this machine's clock (negative: stamped ahead of it), and whether the marker counts as young or
     * old. A positive threshold keeps a marker younger than itself; 0 or a negative one treats every
     * marker as old, also one stamped ahead of the client's clock; null is 1800 s.
     *
     * @return iterable<string, array{int|null, float, string}>
     */
    public static function purgeDeletesThresholds(): iterable
    {
        yield 'threshold 60, a marker 120 s old' => [60, 120.0, 'old'];
        yield 'threshold 60, a marker 30 s old' => [60, 30.0, 'young'];
        yield 'threshold 60, a marker 60.5 s old' => [60, 60.5, 'old'];
        yield 'threshold 60, a marker 59.5 s old' => [60, 59.5, 'young'];
        yield 'threshold 1, a marker written just now' => [1, 0.0, 'young'];
        yield 'threshold 0, a marker written just now' => [0, 0.0, 'old'];
        yield 'threshold 0, a marker stamped 60 s ahead' => [0, -60.0, 'old'];
        yield 'threshold -1, a marker written just now' => [-1, 0.0, 'old'];
        yield 'threshold -1, a marker stamped 60 s ahead' => [-1, -60.0, 'old'];
        yield 'default threshold, a marker 10 minutes old' => [null, 600.0, 'young'];
        yield 'default threshold, a marker 2 hours old' => [null, 7200.0, 'old'];
        yield 'default threshold, a marker 1799.5 s old' => [null, 1799.5, 'young'];
        yield 'default threshold, a marker 1800.5 s old' => [null, 1800.5, 'old'];
    }

    #[DataProvider('purgeDeletesThresholds')]
    public function testPurgeDeletesKeepsOnlyMarkersYoungerThanAPositiveThreshold(?int $olderThanSeconds, float $ageSeconds, string $expected): void
    {
        [$client, $transport] = $this->connectForPurgeDeletes(
            1,
            [$this->replayRecordFrame('k', 'DEL', 7, self::timestampAged($ageSeconds), 0)],
            [self::purgeReply(1)],
        );

        $client->jetStream()->keyValue('cfg')->purgeDeletes($olderThanSeconds)->await();

        $body = $expected === 'young' ? ['filter' => '$KV.cfg.k', 'seq' => 7] : ['filter' => '$KV.cfg.k', 'seq' => 8];
        self::assertSame(
            [['subject' => '$JS.API.STREAM.PURGE.KV_cfg', 'body' => $body]],
            self::streamPurgeRequests($transport),
        );
    }

    /**
     * An empty bucket (the create reply reports no pending record) sends no STREAM.PURGE and returns 0,
     * without subscribing to the deliver inbox - a seeded marker would be purged if it did - and still
     * deletes the consumer once (#368, as testReplayDeletesItsConsumerWhenThereIsNoPending for keys()).
     */
    public function testPurgeDeletesOnAnEmptyBucketSendsNoPurgeAndReturnsZero(): void
    {
        [$client, $transport] = $this->connectForPurgeDeletes(
            0,
            [$this->replayRecordFrame('ghost', 'DEL', 7, 0, 0)],
            [self::purgeReply(1)],
        );

        self::assertSame(0, $client->jetStream()->keyValue('cfg')->purgeDeletes()->await());

        $writes = implode('', $transport->writes);
        self::assertSame([], self::streamPurgeRequests($transport));
        self::assertStringNotContainsString('SUB _INBOX.KV.KEYS', $writes);
        self::assertSame(1, substr_count($writes, "PUB \$JS.API.CONSUMER.DELETE.KV_cfg.KEYS 0\r\n\r\n"));
    }

    /** purgeDeletes() returns the sum of the replies' `purged` counts: the records removed, not the keys (#368). */
    public function testPurgeDeletesReturnsTheSumOfThePurgedCounts(): void
    {
        [$client] = $this->connectForPurgeDeletes(
            3,
            [
                $this->replayRecordFrame('a', 'DEL', 4, 0, 2),
                $this->replayRecordFrame('b', 'DEL', 5, 0, 1, consumerSeq: 2),
                $this->replayRecordFrame('c', 'PURGE', 6, 0, 0, consumerSeq: 3),
            ],
            [self::purgeReply(2), self::purgeReply(3), self::purgeReply(5)],
        );

        self::assertSame(10, $client->jetStream()->keyValue('cfg')->purgeDeletes()->await());
    }

    /**
     * The replay is over before the first purge: the deliver subscription's `UNSUB 2` is written, then the
     * consumer's delete - exactly once, a bare publish - and only then the first STREAM.PURGE (#368; the
     * order of testReplayDeletesItsConsumerExactlyOnceAfterUnsubscribing).
     */
    public function testPurgeDeletesEndsItsReplayBeforeTheFirstPurge(): void
    {
        [$client, $transport] = $this->connectForPurgeDeletes(
            2,
            [
                $this->replayRecordFrame('a', 'DEL', 4, 0, 1),
                $this->replayRecordFrame('b', 'DEL', 5, 0, 0, consumerSeq: 2),
            ],
            [self::purgeReply(1), self::purgeReply(1)],
        );

        $client->jetStream()->keyValue('cfg')->purgeDeletes()->await();

        $writes = implode('', $transport->writes);
        $deleteFrame = "PUB \$JS.API.CONSUMER.DELETE.KV_cfg.KEYS 0\r\n\r\n";
        self::assertSame(1, substr_count($writes, $deleteFrame), 'the delete must be written exactly once');
        self::assertCount(2, self::streamPurgeRequests($transport));
        $unsubAt = strpos($writes, "UNSUB 2\r\n");
        $deleteAt = strpos($writes, $deleteFrame);
        $firstPurgeAt = strpos($writes, '$JS.API.STREAM.PURGE.KV_cfg');
        self::assertNotFalse($unsubAt);
        self::assertNotFalse($deleteAt);
        self::assertNotFalse($firstPurgeAt);
        self::assertGreaterThan($unsubAt, $deleteAt, 'the delete must follow the UNSUB');
        self::assertGreaterThan($deleteAt, $firstPurgeAt, 'the first purge must follow the delete');
    }

    /**
     * A purge the server refuses throws its error: the purge before it stays done and the one after it is
     * never sent (#368).
     */
    public function testPurgeDeletesThrowsARefusedPurgeAndSendsNoFurtherPurge(): void
    {
        [$client, $transport] = $this->connectForPurgeDeletes(
            3,
            [
                $this->replayRecordFrame('a', 'DEL', 4, 0, 2),
                $this->replayRecordFrame('b', 'DEL', 5, 0, 1, consumerSeq: 2),
                $this->replayRecordFrame('c', 'DEL', 6, 0, 0, consumerSeq: 3),
            ],
            [
                self::purgeReply(2),
                '{"type":"io.nats.jetstream.api.v1.stream_purge_response","error":{"code":500,"err_code":10010,"description":"purge refused"}}',
                self::purgeReply(2),
            ],
        );

        try {
            $client->jetStream()->keyValue('cfg')->purgeDeletes()->await();
            self::fail('expected the refused purge to be thrown');
        } catch (JetStreamException $e) {
            self::assertStringContainsString('purge refused', $e->getMessage());
            self::assertSame(500, $e->getCode());
            self::assertSame(10010, $e->getErrCode());
        }

        $requests = self::streamPurgeRequests($transport);
        self::assertCount(2, $requests, 'the purge after the refused one must never be written');
        self::assertSame(['filter' => '$KV.cfg.b', 'seq' => 6], $requests[1]['body']);
    }

    /**
     * The mirror handles purgeDeletes() refuses (#368): one created with a same-domain mirror, one created
     * with a cross-domain mirror, and one bound to a mirror. Each row is the server's reply to the create or
     * the STREAM.INFO, and how the handle is made.
     *
     * @return iterable<string, array{string, string}>
     */
    public static function mirrorHandles(): iterable
    {
        yield 'created with a same-domain mirror' => ['{"config":{"name":"KV_dst"}}', 'same-domain'];
        yield 'created with a cross-domain mirror' => ['{"config":{"name":"KV_dst"}}', 'cross-domain'];
        yield 'bound to a mirror' => ['{"config":{"name":"KV_dst","max_msgs_per_subject":1,"mirror":{"name":"KV_src"}}}', 'bind'];
    }

    /**
     * On a handle that fronts a mirror, purgeDeletes() throws before anything is sent: no CONSUMER.CREATE,
     * no STREAM.PURGE. Through it the call would clean only the mirror's own copies, since a purge of the
     * origin does not reach a mirror, and look as if it had worked (#368).
     */
    #[DataProvider('mirrorHandles')]
    public function testPurgeDeletesRefusesAMirrorHandleBeforeSendingAnything(string $reply, string $made): void
    {
        [$client, $transport] = $this->connectForWatch([$reply]);
        $kv = $client->jetStream()->keyValue('dst');
        match ($made) {
            'same-domain' => $kv->create(['mirror' => 'src'])->await(),
            'cross-domain' => $kv->create(['mirror' => ['bucket' => 'src', 'domain' => 'HUB']])->await(),
            default => $kv->bind()->await(),
        };

        try {
            $kv->purgeDeletes()->await();
            self::fail('expected purgeDeletes() on a mirror handle to be refused');
        } catch (JetStreamException $e) {
            self::assertSame(
                'purgeDeletes() refused: KV bucket "dst" is a mirror, and a purge of the origin does not reach it; '
                    . 'call purgeDeletes() on the origin bucket',
                $e->getMessage(),
            );
        }

        $writes = implode('', $transport->writes);
        self::assertStringNotContainsString('CONSUMER.CREATE', $writes);
        self::assertStringNotContainsString('STREAM.PURGE', $writes);
    }

    /**
     * On a context with a JetStream domain, the purge request goes through the domain's API prefix, while
     * its filter stays the stored subject `$KV.cfg.k`: a `$JS.hub.API.`-prefixed write subject would match
     * nothing, and the purge would remove 0 records as if it had worked (#368).
     */
    public function testPurgeDeletesThroughTheDomainPrefixFiltersOnTheStoredSubject(): void
    {
        [$client, $transport] = $this->connectForPurgeDeletes(
            1,
            [$this->replayRecordFrame('k', 'DEL', 7, 0, 0)],
            [self::purgeReply(2)],
        );

        $client->jetStream(domain: 'hub')->keyValue('cfg')->purgeDeletes()->await();

        self::assertSame(
            [['subject' => '$JS.hub.API.STREAM.PURGE.KV_cfg', 'body' => ['filter' => '$KV.cfg.k', 'seq' => 8]]],
            self::streamPurgeRequests($transport),
        );
        self::assertStringContainsString("PUB \$JS.hub.API.CONSUMER.DELETE.KV_cfg.KEYS 0\r\n\r\n", implode('', $transport->writes));
    }

    /**
     * purgeDeletes() shares keys()'s stall message and its record count (#370): a DEL marker, a PURGE
     * marker and a live key delivered with pending records remaining count as 3, and the stalled
     * replay sends no STREAM.PURGE for any of them (#368/#372).
     */
    public function testPurgeDeletesStalledReplayMessageCountsMarkersAndSendsNoPurge(): void
    {
        [$client, $transport] = $this->connectForPurgeDeletes(20, [
            $this->replayRecordFrame('k0', 'DEL', 1, 0, 10),
            $this->replayRecordFrame('k1', 'PURGE', 2, 0, 10, consumerSeq: 2),
            $this->replayRecordFrame('k2', null, 3, 0, 10, consumerSeq: 3),
        ]);

        try {
            $client->jetStream()->keyValue('cfg')->purgeDeletes(null, 0.1)->await();
            self::fail('expected a stalled-replay JetStreamException');
        } catch (JetStreamException $e) {
            self::assertStringContainsString('collected 3 key(s)', $e->getMessage());
        }

        self::assertSame([], self::streamPurgeRequests($transport));

        $client->disconnect()->await();
    }

    /**
     * A replay that stalls fails purgeDeletes() with keys()' stall exception, bounded by the caller's
     * progress timeout, sends no purge, and still deletes its consumer once, after the UNSUB (#368).
     */
    public function testPurgeDeletesFailsOnAStalledReplayAndDeletesItsConsumer(): void
    {
        [$client, $transport] = $this->connectForPurgeDeletes(2, []);

        try {
            $client->jetStream()->keyValue('cfg')->purgeDeletes(null, 0.05)->await();
            self::fail('expected a stalled-replay JetStreamException');
        } catch (JetStreamException $e) {
            self::assertStringStartsWith('Key enumeration stalled', $e->getMessage());
            self::assertStringContainsString('0.050 s', $e->getMessage());
        }

        $writes = implode('', $transport->writes);
        $deleteFrame = "PUB \$JS.API.CONSUMER.DELETE.KV_cfg.KEYS 0\r\n\r\n";
        self::assertSame(1, substr_count($writes, $deleteFrame));
        self::assertGreaterThan(strpos($writes, "UNSUB 2\r\n"), strpos($writes, $deleteFrame));
        self::assertSame([], self::streamPurgeRequests($transport));

        $client->disconnect()->await();
    }

    /**
     * Connects a client whose replay delivers $count DEL markers (keys `k0`...), one every 0.1 s from timers
     * started when the deliver SUB is written, each with timestamp 0; the STREAM.PURGE requests that follow
     * get one `purged: 1` reply each (#368).
     *
     * @return array{0: NatsClient, 1: FakeTransport}
     */
    private function connectWithPacedMarkers(int $count): array
    {
        [$client, $transport] = $this->connectForPurgeDeletes($count, [], array_fill(0, $count, self::purgeReply(1)));

        $mux = $transport->onWrite;
        self::assertNotNull($mux);
        $transport->onWrite = function (string $bytes) use ($mux, $transport, $count): array {
            if (str_starts_with($bytes, 'SUB _INBOX.KV.KEYS')) {
                for ($i = 0; $i < $count; ++$i) {
                    $frame = $this->replayRecordFrame('k' . $i, 'DEL', $i + 1, 0, $count - 1 - $i, consumerSeq: $i + 1);
                    EventLoop::delay(0.1 * ($i + 1), static function () use ($transport, $frame): void {
                        $transport->pushReadChunk($frame);
                    });
                }
            }

            return $mux($bytes);
        };

        return [$client, $transport];
    }

    /**
     * keys()' stall clock counts every replayed record, markers included: twelve DEL markers 0.1 s apart
     * under a 1.0 s progress bound are a replay making progress, and keys() returns [] once it has caught
     * up (#368). Counting live keys only, it threw "Key enumeration stalled" after 1.0 s. The bound leaves
     * 0.9 s of margin for a stop of the test process (a garbage-collector run, a coverage driver; `main`'s
     * Mutation run failed the 0.25 s version, #373), and the 1.2 s replay still outlasts it.
     */
    public function testKeysCountsMarkersAsReplayProgress(): void
    {
        [$client, $transport] = $this->connectWithPacedMarkers(12);

        self::assertSame([], $client->jetStream()->keyValue('cfg')->keys(1.0)->await());
        self::assertStringContainsString("UNSUB 2\r\n", implode('', $transport->writes));
    }

    /**
     * purgeDeletes() runs on the same replay as keys(), so twelve DEL markers 0.1 s apart under a 1.0 s
     * progress bound are replayed in full, and each gets its purge (#368): the call is meant for buckets
     * that hold mostly markers. The bound leaves 0.9 s of margin for a stop of the test process (a
     * garbage-collector run, a coverage driver; `main`'s Mutation run failed the 0.25 s version, #373), and
     * the 1.2 s replay still outlasts it.
     */
    public function testPurgeDeletesCountsMarkersAsReplayProgress(): void
    {
        [$client, $transport] = $this->connectWithPacedMarkers(12);

        self::assertSame(12, $client->jetStream()->keyValue('cfg')->purgeDeletes(null, 1.0)->await());

        $filters = array_map(static fn(array $request): mixed => $request['body']['filter'] ?? null, self::streamPurgeRequests($transport));
        self::assertSame(['$KV.cfg.k0', '$KV.cfg.k1', '$KV.cfg.k2', '$KV.cfg.k3', '$KV.cfg.k4', '$KV.cfg.k5', '$KV.cfg.k6', '$KV.cfg.k7', '$KV.cfg.k8', '$KV.cfg.k9', '$KV.cfg.k10', '$KV.cfg.k11'], $filters);
    }

    /**
     * The decoded `config` of every CONSUMER.CREATE request on $stream's stream (the `cfg` bucket's
     * `KV_cfg` by default), in write order (#361/#363). Asserting on the decoded config, not on the
     * request's bytes, tells `filter_subject` from a `filter_subjects` array that holds the same subject.
     *
     * @return list<array<string,mixed>>
     */
    private static function kvConsumerCreateConfigs(FakeTransport $transport, string $stream = 'KV_cfg'): array
    {
        $written = implode('', $transport->writes);
        preg_match_all('/PUB \$JS\.API\.CONSUMER\.CREATE\.' . preg_quote($stream, '/') . '\S* \S+ (\d+)\r\n/', $written, $heads, PREG_OFFSET_CAPTURE | PREG_SET_ORDER);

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
     * One pattern, a string or a list of one, is sent as the consumer's single `filter_subject`.
     *
     * @return iterable<string, array{string|list<string>}>
     */
    public static function onePatternForms(): iterable
    {
        yield 'a string' => ['user.>'];
        yield 'a list of one' => [['user.>']];
    }

    /**
     * keys() with one key pattern, given as a string or as a list of one, filters its consumer on that
     * pattern under the bucket's prefix as the single `filter_subject`, which NATS 2.9 takes, and sends no
     * `filter_subjects` (#361).
     *
     * @param string|list<string> $filter
     */
    #[DataProvider('onePatternForms')]
    public function testKeysSendsOnePatternAsTheSingleFilterSubject(string|array $filter): void
    {
        $consumerReply = '{"stream_name":"KV_cfg","name":"KEYS","num_pending":0,'
            . '"config":{"deliver_subject":"_INBOX.KV.KEYS.x","ack_policy":"none",'
            . '"deliver_policy":"last_per_subject","headers_only":true,"filter_subject":"$KV.cfg.user.>"}}';

        [$client, $transport] = $this->connectForKeys($consumerReply);

        self::assertSame([], $client->jetStream()->keyValue('cfg')->keys(filter: $filter)->await());

        $configs = self::kvConsumerCreateConfigs($transport);
        self::assertCount(1, $configs);
        self::assertSame('$KV.cfg.user.>', $configs[0]['filter_subject'] ?? null);
        self::assertArrayNotHasKey('filter_subjects', $configs[0]);
        self::assertTrue($configs[0]['mem_storage'] ?? null);
    }

    /**
     * keys() with two key patterns filters ONE consumer on both, each under the bucket's prefix, as
     * `filter_subjects` with no `filter_subject`, and lists the keys the server replays for them (#361).
     * The reply echoes `filter_subjects`, as a 2.10+ server does, so the #266 reply check passes.
     */
    public function testKeysSendsSeveralPatternsAsFilterSubjectsUnderTheBucketPrefix(): void
    {
        $consumerReply = '{"stream_name":"KV_cfg","name":"KEYS","num_pending":2,'
            . '"config":{"deliver_subject":"_INBOX.KV.KEYS.x","ack_policy":"none",'
            . '"deliver_policy":"last_per_subject","headers_only":true,'
            . '"filter_subjects":["$KV.cfg.a.>","$KV.cfg.c.*"]}}';
        $hdrs = "NATS/1.0\r\nNats-Sequence: 3\r\n\r\n";
        $h = strlen($hdrs);

        [$client, $transport] = $this->connectForKeys($consumerReply, [
            sprintf("HMSG \$KV.cfg.a.1 2 \$JS.ACK.KV_cfg.KEYS.1.3.1.0.1 %d %d\r\n%s\r\n", $h, $h, $hdrs),
            sprintf("HMSG \$KV.cfg.c.1 2 \$JS.ACK.KV_cfg.KEYS.1.5.2.0.0 %d %d\r\n%s\r\n", $h, $h, $hdrs),
        ]);

        $keys = $client->jetStream()->keyValue('cfg')->keys(filter: ['a.>', 'c.*'])->await();

        self::assertEqualsCanonicalizing(['a.1', 'c.1'], $keys);
        $configs = self::kvConsumerCreateConfigs($transport);
        self::assertCount(1, $configs);
        self::assertSame(['$KV.cfg.a.>', '$KV.cfg.c.*'], $configs[0]['filter_subjects'] ?? null);
        self::assertArrayNotHasKey('filter_subject', $configs[0]);
        self::assertSame(true, $configs[0]['headers_only'] ?? null);
        self::assertSame('last_per_subject', $configs[0]['deliver_policy'] ?? null);
    }

    /**
     * A server before 2.10 drops `filter_subjects` and creates a consumer without any filter. keys() with
     * two patterns must not list the whole bucket then: the #266 reply check finds the field missing
     * from the reply's config and the call fails with an UnsupportedFeatureException (#361).
     */
    public function testKeysWithSeveralPatternsFailsWhenTheReplyDropsFilterSubjects(): void
    {
        $consumerReply = '{"stream_name":"KV_cfg","name":"KEYS","num_pending":5,'
            . '"config":{"deliver_subject":"_INBOX.KV.KEYS.x","ack_policy":"none",'
            . '"deliver_policy":"last_per_subject","headers_only":true}}';

        [$client, $transport] = $this->connectForKeys($consumerReply, [$this->keysLiveTerminatorFrame('b.1')]);

        try {
            $client->jetStream()->keyValue('cfg')->keys(filter: ['a.>', 'c.*'])->await();
            self::fail('expected an UnsupportedFeatureException');
        } catch (UnsupportedFeatureException $e) {
            self::assertSame('filter_subjects', $e->feature);
        }

        self::assertStringNotContainsString('SUB _INBOX.KV.KEYS', implode('', $transport->writes));
    }

    /**
     * On nats-server 2.9, `keys()` with several patterns asks for `last_per_subject` with
     * `filter_subjects` set, and that server refuses the create itself (before #266's reply check runs)
     * with err_code 10094 "... optional filter subject is not set": it never learns the plural field
     * exists, so the refusal reads exactly like one with no filter at all. That refusal must become the
     * same `UnsupportedFeatureException` as a dropped-field reply, not the server's plain
     * `JetStreamException` (#371).
     */
    public function testKeysWithSeveralPatternsFailsWhenTheServerRefusesTheCreateOn29(): void
    {
        $err = '{"type":"io.nats.jetstream.api.v1.consumer_create_response","error":{"code":400,"err_code":10094,'
            . '"description":"consumer delivery policy is deliver last per subject, but optional filter subject is not set"}}';

        [$client, $transport] = $this->connectForKeys($err);

        try {
            $client->jetStream()->keyValue('cfg')->keys(filter: ['a.>', 'c.*'])->await();
            self::fail('expected an UnsupportedFeatureException');
        } catch (UnsupportedFeatureException $e) {
            self::assertSame('filter_subjects', $e->feature);
            self::assertSame('2.10', $e->requiredVersion);
            self::assertSame(400, $e->getCode());
            self::assertSame(10094, $e->getErrCode());
            self::assertStringContainsString(
                'consumer delivery policy is deliver last per subject, but optional filter subject is not set',
                $e->getMessage(),
            );
            $previous = $e->getPrevious();
            self::assertInstanceOf(JetStreamException::class, $previous);
            self::assertSame(JetStreamException::class, $previous::class);
        }

        self::assertStringNotContainsString('SUB _INBOX.KV.KEYS', implode('', $transport->writes));
    }

    /**
     * Same refusal as above, met by `watch()` with several patterns and a default `KeyWatchOptions()`
     * (which also replays with `last_per_subject`, #371).
     */
    public function testWatchWithSeveralPatternsFailsWhenTheServerRefusesTheCreateOn29(): void
    {
        $err = '{"type":"io.nats.jetstream.api.v1.consumer_create_response","error":{"code":400,"err_code":10094,'
            . '"description":"consumer delivery policy is deliver last per subject, but optional filter subject is not set"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.9.25","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($err), $err),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        try {
            $client->jetStream()->keyValue('cfg')->watch(
                static function (KeyValueEntry $entry): void {},
                ['a.>', 'c.*'],
                new KeyWatchOptions(),
            )->await();
            self::fail('expected an UnsupportedFeatureException');
        } catch (UnsupportedFeatureException $e) {
            self::assertSame('filter_subjects', $e->feature);
            self::assertSame(400, $e->getCode());
            self::assertSame(10094, $e->getErrCode());
            self::assertStringContainsString(
                'consumer delivery policy is deliver last per subject, but optional filter subject is not set',
                $e->getMessage(),
            );
            $previous = $e->getPrevious();
            self::assertInstanceOf(JetStreamException::class, $previous);
            self::assertSame(JetStreamException::class, $previous::class);
        }
    }

    /**
     * Patterns keys() and watch() refuse before anything is sent (#361): an empty list, and patterns with
     * an empty token, a `>` before the last token or a character outside the key set, each with the
     * message it gets.
     *
     * @return iterable<string, array{string|list<string>, string}>
     */
    public static function invalidKeyPatterns(): iterable
    {
        $badPattern = static fn(string $quoted): string => 'Invalid KV key pattern ' . $quoted
            . ': every "."-separated token must be "*", ">" (as the last token only) or a non-empty run of [-/_=a-zA-Z0-9]';

        yield 'an empty list' => [[], "Invalid KV key pattern list: it must not be empty (use '>' for every key)"];
        yield 'an empty pattern' => ['', $badPattern("''")];
        yield 'an empty token' => ['a..b', $badPattern("'a..b'")];
        yield 'a trailing dot' => ['a.', $badPattern("'a.'")];
        yield 'a > before the last token' => ['a.>.b', $badPattern("'a.>.b'")];
        yield 'a space' => ['a b', $badPattern("'a b'")];
        yield 'a list with one bad pattern' => [['a.>', 'c..d'], $badPattern("'c..d'")];
        yield 'a trailing newline' => ["a.>\n", $badPattern("'a.>\n'")];
    }

    /**
     * keys() refuses an invalid pattern, or an empty list, with a JetStreamException without an err_code
     * that names the bad pattern, and sends no CONSUMER.CREATE (#361). An empty list is not "every key":
     * a list built from data that came back empty would otherwise list the whole bucket.
     *
     * @param string|list<string> $filter
     */
    #[DataProvider('invalidKeyPatterns')]
    public function testKeysRefusesAnInvalidPatternBeforeSendingAnything(string|array $filter, string $message): void
    {
        $consumerReply = '{"stream_name":"KV_cfg","name":"KEYS","num_pending":0,'
            . '"config":{"deliver_subject":"_INBOX.KV.KEYS.x","ack_policy":"none",'
            . '"deliver_policy":"last_per_subject","headers_only":true}}';

        [$client, $transport] = $this->connectForKeys($consumerReply);

        try {
            $client->jetStream()->keyValue('cfg')->keys(filter: $filter)->await();
            self::fail('expected a JetStreamException');
        } catch (JetStreamException $e) {
            self::assertSame($message, $e->getMessage());
            self::assertNull($e->getErrCode());
        }

        self::assertStringNotContainsString('CONSUMER.CREATE', implode('', $transport->writes));
    }

    /**
     * watch() refuses the same patterns as keys(), the string form included, which used to be sent as it
     * was, and sends no CONSUMER.CREATE (#361).
     *
     * @param string|list<string> $pattern
     */
    #[DataProvider('invalidKeyPatterns')]
    public function testWatchRefusesAnInvalidPatternBeforeSendingAnything(string|array $pattern, string $message): void
    {
        $createReply = '{"stream_name":"KV_cfg","name":"KVWATCH","config":{"deliver_subject":"_INBOX.JS.ORD.x","ack_policy":"none"}}';
        [$client, $transport] = $this->connectForWatch([$createReply]);

        try {
            $client->jetStream()->keyValue('cfg')->watch(static function (KeyValueEntry $entry): void {}, $pattern)->await();
            self::fail('expected a JetStreamException');
        } catch (JetStreamException $e) {
            self::assertSame($message, $e->getMessage());
            self::assertNull($e->getErrCode());
        }

        self::assertStringNotContainsString('CONSUMER.CREATE', implode('', $transport->writes));
    }

    /**
     * Connects a client for the watch() and keys() tests of #361/#363, whose mux requests get $replies
     * in order.
     *
     * @param list<string> $replies JSON replies, one per request.
     * @return array{0: NatsClient, 1: FakeTransport}
     */
    private function connectForWatch(array $replies, bool $blockWhenEmpty = false): array
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ], blockWhenEmpty: $blockWhenEmpty);
        $frames = [];
        foreach ($replies as $reply) {
            $frames[] = sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($reply), $reply);
        }
        $this->muxServer($transport, $frames);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000, pingIntervalSeconds: 0), $transport));
        $client->connect()->await();

        return [$client, $transport];
    }

    /**
     * watch() with two key patterns follows both with ONE ordered consumer filtered on `filter_subjects`,
     * each under the bucket's prefix, with no `filter_subject` (#361).
     */
    public function testWatchSendsSeveralPatternsAsFilterSubjectsOfOneConsumer(): void
    {
        $createReply = '{"stream_name":"KV_cfg","name":"KVWATCH","config":{"deliver_subject":"_INBOX.JS.ORD.x",'
            . '"ack_policy":"none","filter_subjects":["$KV.cfg.a.>","$KV.cfg.c.*"]}}';
        [$client, $transport] = $this->connectForWatch([$createReply], blockWhenEmpty: true);

        $client->jetStream()->keyValue('cfg')->watch(static function (KeyValueEntry $entry): void {}, ['a.>', 'c.*'])->await();
        $client->disconnect()->await();

        $configs = self::kvConsumerCreateConfigs($transport);
        self::assertCount(1, $configs);
        self::assertSame(['$KV.cfg.a.>', '$KV.cfg.c.*'], $configs[0]['filter_subjects'] ?? null);
        self::assertArrayNotHasKey('filter_subject', $configs[0]);
        // The ordered watch's own settings are still there beside the filters.
        self::assertSame('new', $configs[0]['deliver_policy'] ?? null);
        self::assertSame(true, $configs[0]['flow_control'] ?? null);
    }

    /**
     * watch() with a list of one pattern sends it as the single `filter_subject`, as the string form does,
     * which NATS 2.9 takes, and no `filter_subjects` (#361).
     */
    public function testWatchSendsAListOfOnePatternAsTheSingleFilterSubject(): void
    {
        $createReply = '{"stream_name":"KV_cfg","name":"KVWATCH","config":{"deliver_subject":"_INBOX.JS.ORD.x",'
            . '"ack_policy":"none","filter_subject":"$KV.cfg.a.>"}}';
        [$client, $transport] = $this->connectForWatch([$createReply], blockWhenEmpty: true);

        $client->jetStream()->keyValue('cfg')->watch(static function (KeyValueEntry $entry): void {}, ['a.>'])->await();
        $client->disconnect()->await();

        $configs = self::kvConsumerCreateConfigs($transport);
        self::assertCount(1, $configs);
        self::assertSame('$KV.cfg.a.>', $configs[0]['filter_subject'] ?? null);
        self::assertArrayNotHasKey('filter_subjects', $configs[0]);
    }

    /**
     * A two-pattern watch whose consumer goes silent is recreated by the ordered-consumer watchdog with
     * both patterns: every CONSUMER.CREATE, the first and each replacement, carries both
     * `filter_subjects` and no `filter_subject` (#361, the watchdog of #113).
     */
    public function testATwoPatternWatchRecreatedByItsWatchdogKeepsBothFilters(): void
    {
        $filters = '"filter_subjects":["$KV.cfg.a.>","$KV.cfg.c.*"]';
        $createReply = '{"stream_name":"KV_cfg","name":"KVWATCH","config":{"deliver_subject":"_INBOX.JS.ORD.x","ack_policy":"none",' . $filters . '}}';
        $deleteReply = '{"success":true}';
        $recreateReply = '{"stream_name":"KV_cfg","name":"KVWATCH2","config":{"deliver_subject":"_INBOX.JS.ORD.y","ack_policy":"none",' . $filters . '}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ], blockWhenEmpty: true);
        $this->muxServer($transport, [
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
        $client->jetStream()->keyValue('cfg')->watch(
            static function (KeyValueEntry $entry): void {},
            ['a.>', 'c.*'],
            new KeyWatchOptions(idleHeartbeat: 30_000_000),
        )->await();

        $deadlineNs = hrtime(true) + 2_000_000_000;
        while (substr_count(implode('', $transport->writes), '$JS.API.CONSUMER.CREATE.KV_cfg') < 2 && hrtime(true) < $deadlineNs) {
            delay(0.01);
        }

        $client->disconnect()->await();

        self::assertStringContainsString('$JS.API.CONSUMER.DELETE.KV_cfg.KVWATCH', implode('', $transport->writes), 'the silent instance must be replaced');
        $configs = self::kvConsumerCreateConfigs($transport);
        self::assertGreaterThanOrEqual(2, count($configs), 'a replacement consumer must be created');
        foreach ($configs as $i => $config) {
            self::assertSame(['$KV.cfg.a.>', '$KV.cfg.c.*'], $config['filter_subjects'] ?? null, 'CONSUMER.CREATE #' . ($i + 1));
            self::assertArrayNotHasKey('filter_subject', $config, 'CONSUMER.CREATE #' . ($i + 1));
        }
        self::assertSame([], $errors, 'watchdog recreation is recovery, not an error');
    }

    /**
     * A two-pattern watch that misses a delivery is recreated from the last delivered revision + 1 with
     * both patterns: the replacement's `by_start_sequence` replay is filtered on both `filter_subjects`
     * (#361, the gap recovery of the ordered consumer).
     */
    public function testATwoPatternWatchRecreatedAfterAGapKeepsBothFilters(): void
    {
        $filters = '"filter_subjects":["$KV.cfg.a.>","$KV.cfg.c.*"]';
        $createReply = '{"stream_name":"KV_cfg","name":"KVWATCH","config":{"deliver_subject":"_INBOX.JS.ORD.x","ack_policy":"none",' . $filters . '}}';
        $deleteReply = '{"success":true}';
        $noLookup = '{"error":{"code":503,"description":"no lookup in this test"}}';
        $recreateReply = '{"stream_name":"KV_cfg","name":"KVWATCH2","config":{"deliver_subject":"_INBOX.JS.ORD.y","ack_policy":"none",' . $filters . '}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createReply), $createReply),
            sprintf("MSG _INBOX.b 1 %d\r\n%s\r\n", strlen($deleteReply), $deleteReply),
            // The STREAM.INFO a recreate asks first (#464): refused, so the consumer is made as without it.
            sprintf("MSG _INBOX.c 1 %d\r\n%s\r\n", strlen($noLookup), $noLookup),
            sprintf("MSG _INBOX.d 1 %d\r\n%s\r\n", strlen($recreateReply), $recreateReply),
        ], [
            '_INBOX.JS.ORD' => [
                // In order: consumer seq 1, stream seq (revision) 7.
                "MSG \$KV.cfg.a.1 2 \$JS.ACK.KV_cfg.KVWATCH.1.7.1.0.1 2\r\nv1\r\n",
                // Gap: consumer seq 3 where 2 was expected, so the consumer is recreated from revision 8.
                "MSG \$KV.cfg.c.1 2 \$JS.ACK.KV_cfg.KVWATCH.3.9.3.0.0 2\r\nv3\r\n",
            ],
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000, pingIntervalSeconds: 0), $transport));
        $client->connect()->await();

        $revisions = [];
        $client->jetStream()->keyValue('cfg')->watch(static function (KeyValueEntry $entry) use (&$revisions): void {
            $revisions[] = $entry->revision;
        }, ['a.>', 'c.*'])->await();

        for ($i = 0; $i < 8; $i++) {
            $client->processIncoming()->await();
        }

        self::assertSame([7], $revisions);
        $configs = self::kvConsumerCreateConfigs($transport);
        self::assertCount(2, $configs, 'exactly one recreate');
        self::assertSame('by_start_sequence', $configs[1]['deliver_policy'] ?? null);
        self::assertSame(8, $configs[1]['opt_start_seq'] ?? null);
        foreach ($configs as $i => $config) {
            self::assertSame(['$KV.cfg.a.>', '$KV.cfg.c.*'], $config['filter_subjects'] ?? null, 'CONSUMER.CREATE #' . ($i + 1));
            self::assertArrayNotHasKey('filter_subject', $config, 'CONSUMER.CREATE #' . ($i + 1));
        }
    }

    /**
     * listKeys(), the alias of keys(), passes both of its arguments on: the filter reaches the consumer
     * and the caller's progress timeout bounds the stalled replay (#361).
     */
    public function testListKeysPassesItsFilterAndTimeoutOn(): void
    {
        $consumerReply = '{"stream_name":"KV_cfg","name":"KEYS","num_pending":1,'
            . '"config":{"deliver_subject":"_INBOX.KV.KEYS.x","ack_policy":"none",'
            . '"deliver_policy":"last_per_subject","headers_only":true,"filter_subject":"$KV.cfg.c.*"}}';

        [$client, $transport] = $this->connectForKeys($consumerReply);

        try {
            $client->jetStream()->keyValue('cfg')->listKeys(0.05, filter: 'c.*')->await();
            self::fail('expected a stalled-replay JetStreamException');
        } catch (JetStreamException $e) {
            self::assertStringStartsWith('Key enumeration stalled', $e->getMessage());
            self::assertStringContainsString('0.050 s', $e->getMessage());
        }

        $configs = self::kvConsumerCreateConfigs($transport);
        self::assertCount(1, $configs);
        self::assertSame('$KV.cfg.c.*', $configs[0]['filter_subject'] ?? null);
        self::assertArrayNotHasKey('filter_subjects', $configs[0]);

        $client->disconnect()->await();
    }

    /**
     * Connects a client and creates a `dst` KV handle mirroring `src` across the domain HUB, as
     * {@see testCreateCrossDomainMirrorRoutesWritesAndReadsThroughOrigin} does, for the origin-prefix
     * tests of #363: the create reply is always `{"config":{"name":"KV_dst"}}`, and $consumerReply
     * answers the keys()/watch() CONSUMER.CREATE that follows, via {@see connectForWatch()}.
     *
     * @return array{0: KeyValueBucket, 1: FakeTransport, 2: NatsClient}
     */
    private function connectCrossDomainMirrorHandle(string $consumerReply, bool $blockWhenEmpty = false): array
    {
        $createReply = '{"config":{"name":"KV_dst"}}';
        [$client, $transport] = $this->connectForWatch([$createReply, $consumerReply], blockWhenEmpty: $blockWhenEmpty);

        $kv = $client->jetStream()->keyValue('dst');
        $kv->create(['mirror' => ['bucket' => 'src', 'domain' => 'HUB']])->await();

        return [$kv, $transport, $client];
    }

    /**
     * keys() on a handle that fronts a CROSS-DOMAIN mirror filters its consumer under the ORIGIN's
     * prefix, not this bucket's own: the mirrored records keep the origin's subjects (#363). The
     * consumer reports num_pending 0, so keys() short-circuits to [] without subscribing.
     */
    public function testKeysOnACrossDomainMirrorHandleFiltersUnderTheOriginPrefix(): void
    {
        $consumerReply = '{"stream_name":"KV_dst","name":"KEYS","num_pending":0,'
            . '"config":{"deliver_subject":"_INBOX.KV.KEYS.x","ack_policy":"none",'
            . '"deliver_policy":"last_per_subject","headers_only":true,"filter_subject":"$KV.src.a.>"}}';

        [$kv, $transport] = $this->connectCrossDomainMirrorHandle($consumerReply);

        self::assertSame([], $kv->keys(filter: 'a.>')->await());

        $configs = self::kvConsumerCreateConfigs($transport, 'KV_dst');
        self::assertCount(1, $configs);
        self::assertSame('$KV.src.a.>', $configs[0]['filter_subject'] ?? null);
        self::assertArrayNotHasKey('filter_subjects', $configs[0]);
        self::assertStringNotContainsString('$KV.dst.', json_encode($configs, JSON_THROW_ON_ERROR));
    }

    /**
     * keys() with two patterns on a CROSS-DOMAIN mirror handle filters ONE consumer under the ORIGIN's
     * prefix, as `filter_subjects` with no `filter_subject` (#363). The reply echoes `filter_subjects`,
     * as a 2.10+ server does, so the #266 reply check passes; num_pending 0 short-circuits keys() to [].
     */
    public function testKeysWithSeveralPatternsOnACrossDomainMirrorHandleFiltersUnderTheOriginPrefix(): void
    {
        $consumerReply = '{"stream_name":"KV_dst","name":"KEYS","num_pending":0,'
            . '"config":{"deliver_subject":"_INBOX.KV.KEYS.x","ack_policy":"none",'
            . '"deliver_policy":"last_per_subject","headers_only":true,'
            . '"filter_subjects":["$KV.src.a.>","$KV.src.c.*"]}}';

        [$kv, $transport] = $this->connectCrossDomainMirrorHandle($consumerReply);

        self::assertSame([], $kv->keys(filter: ['a.>', 'c.*'])->await());

        $configs = self::kvConsumerCreateConfigs($transport, 'KV_dst');
        self::assertCount(1, $configs);
        self::assertSame(['$KV.src.a.>', '$KV.src.c.*'], $configs[0]['filter_subjects'] ?? null);
        self::assertArrayNotHasKey('filter_subject', $configs[0]);
        self::assertStringNotContainsString('$KV.dst.', json_encode($configs, JSON_THROW_ON_ERROR));
    }

    /**
     * watch() with two patterns on a CROSS-DOMAIN mirror handle filters ONE ordered consumer under the
     * ORIGIN's prefix, as `filter_subjects` with no `filter_subject` (#363), as
     * {@see testWatchSendsSeveralPatternsAsFilterSubjectsOfOneConsumer} does for a plain bucket.
     */
    public function testWatchWithSeveralPatternsOnACrossDomainMirrorHandleFiltersUnderTheOriginPrefix(): void
    {
        $createReply = '{"stream_name":"KV_dst","name":"KVWATCH","config":{"deliver_subject":"_INBOX.JS.ORD.x",'
            . '"ack_policy":"none","filter_subjects":["$KV.src.a.>","$KV.src.c.*"]}}';

        [$kv, $transport, $client] = $this->connectCrossDomainMirrorHandle($createReply, blockWhenEmpty: true);

        $kv->watch(static function (KeyValueEntry $entry): void {}, ['a.>', 'c.*'])->await();
        $client->disconnect()->await();

        $configs = self::kvConsumerCreateConfigs($transport, 'KV_dst');
        self::assertCount(1, $configs);
        self::assertSame(['$KV.src.a.>', '$KV.src.c.*'], $configs[0]['filter_subjects'] ?? null);
        self::assertArrayNotHasKey('filter_subject', $configs[0]);
        self::assertStringNotContainsString('$KV.dst.', json_encode($configs, JSON_THROW_ON_ERROR));
    }

    /**
     * Verifies watch() options drive deliver policy + headers-only on the consumer config (#26).
     */
    public function testWatchOptionsConfigureConsumer(): void
    {
        $createReply = '{"stream_name":"KV_cfg","name":"KVWATCH","config":{"deliver_subject":"_INBOX.JS.PUSH.x","ack_policy":"none"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createReply), $createReply),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $client->jetStream()->keyValue('cfg')->watch(
            static function (KeyValueEntry $entry): void {},
            '>',
            new KeyWatchOptions(includeHistory: true, metaOnly: true, ignoreDeletes: true),
        )->await();

        $createRequest = implode('', $transport->writes);
        self::assertStringContainsString('"deliver_policy":"all"', $createRequest);
        self::assertStringContainsString('"headers_only":true', $createRequest);
    }

    /**
     * Verifies a resume-from-revision watch uses by_start_sequence with the given start (#26).
     */
    public function testWatchResumeFromRevisionUsesStartSequence(): void
    {
        $createReply = '{"stream_name":"KV_cfg","name":"KVWATCH","config":{"deliver_subject":"_INBOX.JS.PUSH.x","ack_policy":"none"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createReply), $createReply),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $client->jetStream()->keyValue('cfg')->watch(
            static function (KeyValueEntry $entry): void {},
            '>',
            new KeyWatchOptions(resumeFromRevision: 42),
        )->await();

        $createRequest = implode('', $transport->writes);
        self::assertStringContainsString('"deliver_policy":"by_start_sequence"', $createRequest);
        self::assertStringContainsString('"opt_start_seq":42', $createRequest);
    }

    /**
     * A silent/reaped KV watch consumer is RECREATED by the ordered-consumer watchdog instead of
     * hanging forever (#113) - and, having delivered nothing yet, the replacement re-applies the
     * watch's INITIAL deliver policy rather than replaying the whole stream via by_start_sequence
     * from sequence 1. Recovery, not failure: no error is surfaced. (Watches are built on the
     * ordered machinery for lossless gap handling; pre-ordered behavior merely surfaced a
     * "not active" error and left the watch dead.)
     */
    public function testWatchSilentConsumerIsRecreatedByWatchdog(): void
    {
        $createReply = '{"stream_name":"KV_cfg","name":"KVWATCH","config":{"deliver_subject":"_INBOX.JS.ORD.x","ack_policy":"none"}}';
        $deleteReply = '{"success":true}';
        $recreateReply = '{"stream_name":"KV_cfg","name":"KVWATCH2","config":{"deliver_subject":"_INBOX.JS.ORD.y","ack_policy":"none"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ], blockWhenEmpty: true);
        $this->muxServer($transport, [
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
        $client->jetStream()->keyValue('cfg')->watch(
            static function (KeyValueEntry $entry): void {},
            '>',
            new KeyWatchOptions(idleHeartbeat: 30_000_000),
        )->await();

        // The watch consumer must actually request the heartbeat, or the server would never emit the
        // status-100 frames the watchdog relies on.
        self::assertStringContainsString('"idle_heartbeat":30000000', implode('', $transport->writes));

        $deadlineNs = hrtime(true) + 2_000_000_000;
        while (substr_count(implode('', $transport->writes), '$JS.API.CONSUMER.CREATE.KV_cfg') < 2 && hrtime(true) < $deadlineNs) {
            delay(0.01);
        }

        $client->disconnect()->await();

        $writes = implode('', $transport->writes);
        self::assertStringContainsString('$JS.API.CONSUMER.DELETE.KV_cfg.KVWATCH', $writes, 'the silent instance must be replaced');
        self::assertGreaterThanOrEqual(2, substr_count($writes, '$JS.API.CONSUMER.CREATE.KV_cfg'), 'a replacement consumer must be created');
        // Nothing was delivered before the stall: the replacement must re-apply the INITIAL watch
        // policy, never a by_start_sequence replay from stream sequence 1.
        self::assertStringNotContainsString('by_start_sequence', $writes);
        self::assertSame([], $errors, 'watchdog recreation is recovery, not an error');
    }

    /**
     * Verifies a default KV watch (no options) still requests the default idle heartbeat so the
     * watchdog protects it too - the option-less form is the common case (#113).
     */
    public function testWatchRequestsDefaultIdleHeartbeat(): void
    {
        $createReply = '{"stream_name":"KV_cfg","name":"KVWATCH","config":{"deliver_subject":"_INBOX.JS.PUSH.x","ack_policy":"none"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ], blockWhenEmpty: true);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createReply), $createReply),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(pingIntervalSeconds: 0), $transport));
        $client->connect()->await();

        $client->jetStream()->keyValue('cfg')->watch(static function (KeyValueEntry $entry): void {})->await();

        self::assertStringContainsString(
            '"idle_heartbeat":' . KeyValueBucket::WATCH_IDLE_HEARTBEAT_NS,
            implode('', $transport->writes),
            'an option-less KV watch must request the default idle heartbeat so the watchdog arms',
        );

        $client->disconnect()->await();
    }

    /**
     * The headline lossless-watch guarantee: a KV watch that MISSES a delivery (consumer sequence
     * skips - a reconnect window, for one) must detect the gap and recreate its
     * consumer from the last delivered revision + 1 so the server REPLAYS the missed range, instead
     * of silently continuing with a permanent gap. Pre-fix the watch ran on a plain ack-none
     * ephemeral with no sequence tracking at all: ack-none deliveries are never redelivered on
     * their own, so every drop was invisible, unrecoverable loss.
     */
    public function testWatchDetectsDeliveryGapAndRecreatesFromLastRevision(): void
    {
        $createReply = '{"stream_name":"KV_cfg","name":"KVWATCH","config":{"deliver_subject":"_INBOX.JS.ORD.x","ack_policy":"none"}}';
        $deleteReply = '{"success":true}';
        $noLookup = '{"error":{"code":503,"description":"no lookup in this test"}}';
        $recreateReply = '{"stream_name":"KV_cfg","name":"KVWATCH2","config":{"deliver_subject":"_INBOX.JS.ORD.y","ack_policy":"none"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createReply), $createReply),
            sprintf("MSG _INBOX.b 1 %d\r\n%s\r\n", strlen($deleteReply), $deleteReply),
            // The STREAM.INFO a recreate asks first (#464): refused, so the consumer is made as without it.
            sprintf("MSG _INBOX.c 1 %d\r\n%s\r\n", strlen($noLookup), $noLookup),
            sprintf("MSG _INBOX.d 1 %d\r\n%s\r\n", strlen($recreateReply), $recreateReply),
        ], [
            // Delivered once the deliver-inbox SUB exists (muxServer's deliverOnSub is SUB-gated;
            // a raw write-containing hook would also match the CREATE payload's deliver_subject
            // and enqueue these before the subscription, dropping them on an unknown sid).
            '_INBOX.JS.ORD' => [
                // In-order: consumer seq 1, stream seq (revision) 7.
                "MSG \$KV.cfg.a 2 \$JS.ACK.KV_cfg.KVWATCH.1.7.1.0.1 2\r\nv1\r\n",
                // Gap: consumer seq jumps to 3 (expected 2) - a delivery was missed. This entry is
                // DISCARDED (never delivered out of order) and the consumer is recreated.
                "MSG \$KV.cfg.b 2 \$JS.ACK.KV_cfg.KVWATCH.3.9.3.0.0 2\r\nv3\r\n",
            ],
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000, pingIntervalSeconds: 0), $transport));
        $client->connect()->await();

        $revisions = [];
        $client->jetStream()->keyValue('cfg')->watch(static function (KeyValueEntry $entry) use (&$revisions): void {
            $revisions[] = $entry->revision;
        })->await();

        for ($i = 0; $i < 8; $i++) {
            $client->processIncoming()->await();
        }

        // Only the in-order entry reached the watcher; the out-of-order one was discarded.
        self::assertSame([7], $revisions);

        $written = implode('', $transport->writes);
        self::assertSame(1, substr_count($written, '$JS.API.CONSUMER.DELETE.KV_cfg.KVWATCH'), 'the gapped consumer must be replaced');
        self::assertSame(2, substr_count($written, '$JS.API.CONSUMER.CREATE.KV_cfg'), 'exactly one recreate');
        // Resume from the last delivered revision + 1 (7 + 1 = 8): the missed range is REPLAYED.
        self::assertStringContainsString('"deliver_policy":"by_start_sequence"', $written);
        self::assertStringContainsString('"opt_start_seq":8', $written);
    }

    /**
     * getAll() must survive a bucket without Direct Get (allow_direct disabled / legacy interop
     * bucket): the per-key lookup falls back to the leader STREAM.MSG.GET path like get() does,
     * instead of failing the whole enumeration with the 503 on a bucket whose single-key reads work.
     */
    public function testGetAllFallsBackToStreamMessageWhenDirectGetUnavailable(): void
    {
        $subjectsReply = '{"state":{"subjects":{"$KV.cfg.theme":1}}}';
        $envelope = sprintf(
            '{"message":{"subject":"$KV.cfg.theme","seq":9,"data":"%s"}}',
            base64_encode('blue'),
        );

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.10.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($subjectsReply), $subjectsReply),  // STREAM.INFO subjects page 1
            sprintf("MSG _INBOX.a2 1 %d\r\n%s\r\n", strlen('{"state":{"subjects":{}}}'), '{"state":{"subjects":{}}}'),  // page 2: empty -> pagination ends
            $this->kvDirectStatus(1, 503, 'No Responders'),                                  // Direct Get -> 503
            sprintf("MSG _INBOX.y 2 %d\r\n%s\r\n", strlen($envelope), $envelope),            // STREAM.MSG.GET fallback
        ]);
        ServerWithoutBatchedDirectGet::install($transport);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $all = $client->jetStream()->keyValue('cfg')->getAll()->await();

        self::assertSame(['theme' => 'blue'], $all, 'the enumeration must fall back per key, not fail on the 503');
        $writes = implode('||', $transport->writes);
        self::assertStringContainsString('PUB $JS.API.STREAM.MSG.GET.KV_cfg', $writes);
    }

    /**
     * An allow_direct-disabled bucket answers the batched multi_last with 503: a per-STREAM
     * property the connected server's version could never show. getAll() must fall through to the
     * per-subject fan-out (whose lookups fall back to the leader read) instead of failing the whole
     * enumeration.
     */
    public function testGetAllFallsBackWhenBatchedDirectGetAnswers503(): void
    {
        $subjectsReply = '{"state":{"subjects":{"$KV.cfg.theme":1}}}';
        $emptyPage = '{"state":{"subjects":{}}}';
        $batch503 = "NATS/1.0 503 No Responders Available For Request\r\n\r\n";
        $envelope = sprintf(
            '{"message":{"subject":"$KV.cfg.theme","seq":9,"data":"%s"}}',
            base64_encode('blue'),
        );

        $transport = new FakeTransport([
            // The BATCHED path is always taken first (#272).
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        // The batched request's replies arrive on the DGET inbox (sid 2: mux SUB=1, DGET SUB=2).
        $transport->enqueueOnWriteContaining = [
            'SUB _INBOX.JS.DGET' => [
                sprintf("HMSG _INBOX.JS.DGET.x 2 %d %d\r\n%s\r\n", strlen($batch503), strlen($batch503), $batch503),
            ],
        ];
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($subjectsReply), $subjectsReply),
            sprintf("MSG _INBOX.a2 1 %d\r\n%s\r\n", strlen($emptyPage), $emptyPage),
            $this->kvDirectStatus(1, 503, 'No Responders'),                          // per-key Direct Get -> 503
            sprintf("MSG _INBOX.y 2 %d\r\n%s\r\n", strlen($envelope), $envelope),    // STREAM.MSG.GET fallback
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $all = $client->jetStream()->keyValue('cfg')->getAll()->await();

        self::assertSame(['theme' => 'blue'], $all, 'the batched 503 must fall through to the fan-out + leader read');
    }

    /**
     * The reply decides, not the version (ADR-31, ADR-44, #272): the connected server reports 2.14.10, but the server
     * that holds the bucket answers the batched multi_last request with ONE message and no Nats-Num-Pending header,
     * as a server without batched Direct Get answers a batch request. getAll() takes the per-subject fan-out, whose
     * replies are the values, and does not read that lone message as the whole bucket.
     */
    public function testGetAllFallsBackToFanOutWhenTheBatchedReplyLacksNumPending(): void
    {
        $streamInfoPage1 = '{"config":{"name":"KV_cfg","subjects":["$KV.cfg.>"]},"state":{"messages":2,"bytes":64,"subjects":{"$KV.cfg.username":1,"$KV.cfg.email":1}}}';
        $streamInfoPage2 = '{"config":{"name":"KV_cfg"},"state":{"messages":2,"bytes":64,"subjects":{}}}';
        $usernameHdrs = "NATS/1.0\r\nNats-Stream: KV_cfg\r\nNats-Subject: \$KV.cfg.username\r\nNats-Sequence: 1\r\n\r\n";
        $usernameBody = 'alice';
        $emailHdrs = "NATS/1.0\r\nNats-Stream: KV_cfg\r\nNats-Subject: \$KV.cfg.email\r\nNats-Sequence: 2\r\n\r\n";
        $emailBody = 'a@example.com';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.14.10","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        // The batched request's reply on the DGET inbox (sid 2: mux SUB=1, DGET SUB=2): one message, no Nats-Num-Pending.
        $transport->enqueueOnWriteContaining = [
            'SUB _INBOX.JS.DGET' => [
                sprintf("HMSG _INBOX.JS.DGET.x 2 %d %d\r\n%s%s\r\n", strlen($usernameHdrs), strlen($usernameHdrs) + strlen($usernameBody), $usernameHdrs, $usernameBody),
            ],
        ];
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($streamInfoPage1), $streamInfoPage1),
            sprintf("MSG _INBOX.p 2 %d\r\n%s\r\n", strlen($streamInfoPage2), $streamInfoPage2),
            sprintf("HMSG _INBOX.b 3 %d %d\r\n%s%s\r\n", strlen($usernameHdrs), strlen($usernameHdrs) + strlen($usernameBody), $usernameHdrs, $usernameBody),
            sprintf("HMSG _INBOX.c 4 %d %d\r\n%s%s\r\n", strlen($emailHdrs), strlen($emailHdrs) + strlen($emailBody), $emailHdrs, $emailBody),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $all = $client->jetStream()->keyValue('cfg')->getAll()->await();

        self::assertSame(['username' => 'alice', 'email' => 'a@example.com'], $all);
        $writes = implode('||', $transport->writes);
        self::assertSame(1, substr_count($writes, 'multi_last'), 'the batched request is tried once');
        self::assertStringContainsString('"last_by_subj":"$KV.cfg.email"', $writes, 'the fan-out reads each key');
    }

    /**
     * Verifies get() returns null for missing keys.
     */
    public function testGetMissingReturnsNull(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            $this->kvDirectStatus(1, 404, 'Message Not Found'),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $entry = $client->jetStream()->keyValue('cfg')->get('missing')->await();

        self::assertNull($entry);
    }

    /**
     * Verifies invalid KV keys are rejected.
     */
    public function testInvalidKeyRejected(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Invalid KV key');

        $client->jetStream()->keyValue('cfg')->put('a b', 'x')->await();
    }

    /**
     * Verifies optimistic update sends expected revision header.
     */
    public function testUpdateWithExpectedRevision(): void
    {
        $updateAck = '{"stream":"KV_cfg","seq":3,"duplicate":false}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($updateAck), $updateAck),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $ack = $client->jetStream()->keyValue('cfg')->update('theme', 'green', 2)->await();

        self::assertSame(3, $ack->seq);
        self::assertStringStartsWith('HPUB $KV.cfg.theme _INBOX.', $transport->writes[3]);
        self::assertStringContainsString('Nats-Expected-Last-Subject-Sequence:2', $transport->writes[3]);
    }

    /**
     * Verifies purge sends KV-Operation PURGE and Nats-Rollup headers.
     */
    public function testPurge(): void
    {
        $purgeAck = '{"stream":"KV_cfg","seq":4,"duplicate":false}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($purgeAck), $purgeAck),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $ack = $client->jetStream()->keyValue('cfg')->purge('theme')->await();

        self::assertSame(4, $ack->seq);
        self::assertStringContainsString('KV-Operation:PURGE', $transport->writes[3]);
        self::assertStringContainsString('Nats-Rollup:sub', $transport->writes[3]);
    }

    /**
     * Verifies a per-key TTL on put emits Nats-TTL (issue #4).
     */
    public function testPutWithTtl(): void
    {
        $putAck = '{"stream":"KV_cfg","seq":5,"duplicate":false}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($putAck), $putAck),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $client->jetStream()->keyValue('cfg')->put('theme', 'green', ttl: 60)->await();

        self::assertStringStartsWith('HPUB $KV.cfg.theme _INBOX.', $transport->writes[3]);
        self::assertStringContainsString('Nats-TTL:60s', $transport->writes[3]);
    }

    /**
     * Verifies a tombstone TTL on delete emits Nats-TTL alongside the delete marker (issue #4).
     */
    public function testDeleteWithTombstoneTtl(): void
    {
        $delAck = '{"stream":"KV_cfg","seq":6,"duplicate":false}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($delAck), $delAck),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $client->jetStream()->keyValue('cfg')->delete('theme', tombstoneTtl: 120)->await();

        self::assertStringContainsString('KV-Operation:DEL', $transport->writes[3]);
        self::assertStringContainsString('Nats-TTL:120s', $transport->writes[3]);
    }

    /**
     * Verifies getStatus maps stream state counters.
     */
    public function testGetStatus(): void
    {
        $streamInfo = '{"config":{"name":"KV_cfg","subjects":["$KV.cfg.>"]},"state":{"messages":7,"bytes":128,"subjects":{"$KV.cfg.theme":3}}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($streamInfo), $streamInfo),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $status = $client->jetStream()->keyValue('cfg')->getStatus()->await();

        self::assertSame('cfg', $status['bucket']);
        self::assertSame('KV_cfg', $status['stream']);
        self::assertSame(7, $status['messages']);
        self::assertSame(128, $status['bytes']);
    }

    /**
     * Verifies getAll returns only the latest non-deleted values by key.
     */
    public function testGetAll(): void
    {
        // STREAM.INFO subjects map is paginated: page 1 lists both keys, an empty page 2 ends the loop.
        $streamInfoPage1 = '{"config":{"name":"KV_cfg","subjects":["$KV.cfg.>"]},"state":{"messages":4,"bytes":256,"subjects":{"$KV.cfg.username":2,"$KV.cfg.email":2}}}';
        $streamInfoPage2 = '{"config":{"name":"KV_cfg"},"state":{"messages":4,"bytes":256,"subjects":{}}}';
        // getAll() then reads each key concurrently via Direct Get: subjects enumerate as
        // [username, email] (sids 3, 4). Direct Get returns the raw value as the body with Nats-* headers.
        $usernameHdrs = "NATS/1.0\r\nNats-Stream: KV_cfg\r\nNats-Subject: \$KV.cfg.username\r\nNats-Sequence: 3\r\nKV-Operation: PURGE\r\n\r\n";
        $emailHdrs = "NATS/1.0\r\nNats-Stream: KV_cfg\r\nNats-Subject: \$KV.cfg.email\r\nNats-Sequence: 4\r\n\r\n";
        $emailBody = 'b@example.com';
        $uh = strlen($usernameHdrs);
        $eh = strlen($emailHdrs);
        $et = $eh + strlen($emailBody);

        // A server without batched Direct Get (2.10): it answers the batched multi_last request 408 Empty Request
        // (ServerWithoutBatchedDirectGet below), and getAll() takes the per-subject fan-out this test scripts (#272).
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.10.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        // All four replies are mux requests (two STREAM.INFO pages, then the per-key Direct Get fan-out,
        // written username-then-email in iteration order), echoed FIFO on each captured reply-to.
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($streamInfoPage1), $streamInfoPage1),   // STREAM.INFO page 1
            sprintf("MSG _INBOX.p 2 %d\r\n%s\r\n", strlen($streamInfoPage2), $streamInfoPage2),   // STREAM.INFO page 2 empty
            sprintf("HMSG _INBOX.b 3 %d %d\r\n%s\r\n", $uh, $uh, $usernameHdrs),                  // username -> PURGE (skipped)
            sprintf("HMSG _INBOX.c 4 %d %d\r\n%s%s\r\n", $eh, $et, $emailHdrs, $emailBody),       // email -> value
        ]);
        ServerWithoutBatchedDirectGet::install($transport);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $all = $client->jetStream()->keyValue('cfg')->getAll()->await();

        self::assertSame(['email' => 'b@example.com'], $all);
        self::assertStringContainsString('$JS.API.DIRECT.GET.KV_cfg', implode('', $transport->writes));
    }

    /**
     * Verifies get() treats a server delete-marker (Nats-Marker-Reason) as a PURGE tombstone with a
     * null value, instead of a live empty-string value (issue #5).
     */
    public function testGetTreatsMarkerAsTombstone(): void
    {
        $hdrs = "NATS/1.0\r\nNats-Stream: KV_cfg\r\nNats-Subject: \$KV.cfg.theme\r\nNats-Sequence: 9\r\nNats-Marker-Reason: MaxAge\r\n\r\n";
        $h = strlen($hdrs);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("HMSG _INBOX.x 1 %d %d\r\n%s\r\n", $h, $h, $hdrs),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $entry = $client->jetStream()->keyValue('cfg')->get('theme')->await();

        self::assertInstanceOf(KeyValueEntry::class, $entry);
        /** @var KeyValueEntry $entry */
        self::assertSame('PURGE', $entry->operation);
        self::assertNull($entry->value);
        self::assertSame(9, $entry->revision);
    }

    /**
     * Verifies getAll() omits a key whose latest record is a server delete-marker (issue #5).
     */
    public function testGetAllOmitsMarker(): void
    {
        $streamInfoPage1 = '{"config":{"name":"KV_cfg","subjects":["$KV.cfg.>"]},"state":{"messages":4,"bytes":256,"subjects":{"$KV.cfg.username":2,"$KV.cfg.email":2}}}';
        $streamInfoPage2 = '{"config":{"name":"KV_cfg"},"state":{"messages":4,"bytes":256,"subjects":{}}}';
        // username's latest record is a server delete-marker (aged out) -> must be omitted.
        $usernameHdrs = "NATS/1.0\r\nNats-Stream: KV_cfg\r\nNats-Subject: \$KV.cfg.username\r\nNats-Sequence: 3\r\nNats-Marker-Reason: MaxAge\r\n\r\n";
        $emailHdrs = "NATS/1.0\r\nNats-Stream: KV_cfg\r\nNats-Subject: \$KV.cfg.email\r\nNats-Sequence: 4\r\n\r\n";
        $emailBody = 'b@example.com';
        $uh = strlen($usernameHdrs);
        $eh = strlen($emailHdrs);
        $et = $eh + strlen($emailBody);

        // A server without batched Direct Get (2.10): it answers the batched multi_last request 408 Empty Request
        // (ServerWithoutBatchedDirectGet below), and getAll() takes the per-subject fan-out this test scripts (#272).
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.10.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($streamInfoPage1), $streamInfoPage1),
            sprintf("MSG _INBOX.p 2 %d\r\n%s\r\n", strlen($streamInfoPage2), $streamInfoPage2),
            sprintf("HMSG _INBOX.b 3 %d %d\r\n%s\r\n", $uh, $uh, $usernameHdrs),
            sprintf("HMSG _INBOX.c 4 %d %d\r\n%s%s\r\n", $eh, $et, $emailHdrs, $emailBody),
        ]);
        ServerWithoutBatchedDirectGet::install($transport);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $all = $client->jetStream()->keyValue('cfg')->getAll()->await();

        self::assertSame(['email' => 'b@example.com'], $all);
    }

    /**
     * Verifies watch() delivers a server delete-marker as a PURGE tombstone (null value), not a live
     * empty value (issue #5).
     */
    public function testWatchTreatsMarkerAsTombstone(): void
    {
        $createReply = '{"stream_name":"KV_cfg","name":"KVWATCH","config":{"deliver_subject":"_INBOX.JS.PUSH.x","ack_policy":"none"}}';
        $markerHdrs = "NATS/1.0\r\nNats-Marker-Reason: MaxAge\r\n\r\n";
        $mh = strlen($markerHdrs);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        // CONSUMER.CREATE is a mux request; the marker delivery lands on the push deliver subscription
        // (sid 2), enqueued once its SUB is written.
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createReply), $createReply),
        ], [
            '_INBOX.JS.ORD' => [
                sprintf("HMSG \$KV.cfg.theme 2 \$JS.ACK.KV_cfg.KVWATCH.1.7.1.0.0 %d %d\r\n%s\r\n", $mh, $mh, $markerHdrs),
            ],
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $seen = null;
        $client->jetStream()->keyValue('cfg')->watch(static function (KeyValueEntry $entry) use (&$seen): void {
            $seen = $entry;
        })->await();

        self::assertSame(1, $client->processIncoming()->await());
        self::assertInstanceOf(KeyValueEntry::class, $seen);
        /** @var KeyValueEntry $seen */
        self::assertSame('theme', $seen->key);
        self::assertSame('PURGE', $seen->operation);
        self::assertNull($seen->value);
    }

    /**
     * Verifies subject_delete_marker_ttl is forwarded into the KV stream config (issue #5 passthrough).
     */
    public function testCreateWithSubjectDeleteMarkerTtl(): void
    {
        $createPayload = '{"config":{"name":"KV_cfg","subjects":["$KV.cfg.>"],"allow_msg_ttl":true,"subject_delete_marker_ttl":3600000000000}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createPayload), $createPayload),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $client->jetStream()->keyValue('cfg')->create(['subject_delete_marker_ttl' => 3_600_000_000_000])->await();

        self::assertStringContainsString('"subject_delete_marker_ttl":3600000000000', $transport->writes[3]);
    }

    /** A STREAM.CREATE reply whose config confirms limit markers of 5 s. */
    private const MARKERS_CONFIRMED = '{"config":{"name":"KV_cfg","subjects":["$KV.cfg.>"],"allow_msg_ttl":true,"subject_delete_marker_ttl":5000000000}}';

    /** A STREAM.CREATE reply whose config carries no marker field. */
    private const NO_MARKER_FIELDS = '{"config":{"name":"KV_cfg","subjects":["$KV.cfg.>"]}}';

    /**
     * The configs of the STREAM.CREATE requests written, in write order, each decoded from its body (#381).
     * Asserting on the decoded config, not on a substring of the bytes, pins every field it carries.
     *
     * @return list<array<string,mixed>>
     */
    private static function streamCreateConfigs(FakeTransport $transport): array
    {
        $written = implode('', $transport->writes);
        preg_match_all('/PUB \$JS\.API\.STREAM\.CREATE\.\S+ \S+ (\d+)\r\n/', $written, $heads, PREG_OFFSET_CAPTURE | PREG_SET_ORDER);

        $configs = [];
        foreach ($heads as $head) {
            $payload = substr($written, $head[0][1] + strlen($head[0][0]), (int) $head[1][0]);
            $config = json_decode($payload, true, 16, JSON_THROW_ON_ERROR);
            self::assertIsArray($config);
            /** @var array<string,mixed> $config */
            $configs[] = $config;
        }

        return $configs;
    }

    /**
     * Runs `create($options)` on bucket `cfg` against a server that answers its STREAM.CREATE with $reply, and
     * returns the one STREAM.CREATE config written and what the call threw, if anything (#381).
     *
     * @param array<string,mixed> $options
     * @return array{config: array<string,mixed>, error: ?\Throwable}
     */
    private function createBucketWith(array $options, string $reply): array
    {
        $transport = $this->kvTransport([self::apiReply($reply)]);
        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $error = null;
        try {
            $client->jetStream()->keyValue('cfg')->create($options)->await();
        } catch (\Throwable $e) {
            $error = $e;
        }

        $configs = self::streamCreateConfigs($transport);
        self::assertCount(1, $configs);

        return ['config' => $configs[0], 'error' => $error];
    }

    /**
     * create() with `limit_marker_ttl` (ADR-8 LimitMarkerTTL, #381) asks for limit markers with the two stream
     * fields behind it, `allow_msg_ttl: true` and `subject_delete_marker_ttl` with the value as given, and never
     * sends the option itself: no server knows it, and 2.12+ refuses it as an unknown field.
     */
    public function testCreateWithLimitMarkerTtlSendsAllowMsgTtlAndTheMarkerTtlInsteadOfTheOption(): void
    {
        $result = $this->createBucketWith(['limit_marker_ttl' => 5_000_000_000], self::MARKERS_CONFIRMED);

        self::assertNull($result['error']);
        self::assertSame(true, $result['config']['allow_msg_ttl'] ?? null);
        self::assertSame(5_000_000_000, $result['config']['subject_delete_marker_ttl'] ?? null);
        self::assertArrayNotHasKey('limit_marker_ttl', $result['config']);
    }

    /** Guard: create() without `limit_marker_ttl` sends none of the marker fields (#381). */
    public function testCreateWithoutLimitMarkerTtlSendsNoMarkerFields(): void
    {
        $result = $this->createBucketWith([], self::NO_MARKER_FIELDS);

        self::assertNull($result['error']);
        self::assertArrayNotHasKey('allow_msg_ttl', $result['config']);
        self::assertArrayNotHasKey('subject_delete_marker_ttl', $result['config']);
        self::assertArrayNotHasKey('limit_marker_ttl', $result['config']);
    }

    /**
     * A `limit_marker_ttl` that asks for nothing.
     *
     * @return iterable<string, array{int|null}>
     */
    public static function limitMarkerTtlsThatAskForNothing(): iterable
    {
        yield 'zero' => [0];
        yield 'null' => [null];
    }

    /**
     * A `limit_marker_ttl` of 0 or null asks for no markers, and the key is still taken out of the request: a strict
     * 2.12+ server refuses the unknown field whatever its value (#381).
     */
    #[DataProvider('limitMarkerTtlsThatAskForNothing')]
    public function testCreateWithALimitMarkerTtlThatAsksForNothingSendsNoMarkerFields(?int $limitMarkerTtl): void
    {
        $result = $this->createBucketWith(['limit_marker_ttl' => $limitMarkerTtl], self::NO_MARKER_FIELDS);

        self::assertNull($result['error']);
        self::assertArrayNotHasKey('allow_msg_ttl', $result['config']);
        self::assertArrayNotHasKey('subject_delete_marker_ttl', $result['config']);
        self::assertArrayNotHasKey('limit_marker_ttl', $result['config']);
    }

    /**
     * The client does not judge the value (#381, as nats.go acts on any value but 0): a negative `limit_marker_ttl`
     * is sent as given with `allow_msg_ttl`, and the server's refusal (2.11+: 400, err_code 10052, "subject delete
     * marker TTL must not be negative") comes out as the server's plain JetStreamException.
     */
    public function testCreateWithANegativeLimitMarkerTtlSendsItAndPassesTheServersRefusalOn(): void
    {
        $result = $this->createBucketWith(
            ['limit_marker_ttl' => -1],
            '{"error":{"code":400,"err_code":10052,"description":"subject delete marker TTL must not be negative"}}',
        );

        self::assertSame(true, $result['config']['allow_msg_ttl'] ?? null);
        self::assertSame(-1, $result['config']['subject_delete_marker_ttl'] ?? null);
        self::assertArrayNotHasKey('limit_marker_ttl', $result['config']);

        $error = $result['error'];
        self::assertInstanceOf(JetStreamException::class, $error);
        self::assertSame(JetStreamException::class, $error::class);
        self::assertSame(10052, $error->getErrCode());
    }

    /**
     * Raw marker fields passed beside `limit_marker_ttl`, before or after it.
     *
     * @return iterable<string, array{array<string,mixed>}>
     */
    public static function rawMarkerFieldsBesideTheOption(): iterable
    {
        yield 'raw fields after the option' => [[
            'limit_marker_ttl' => 5_000_000_000,
            'allow_msg_ttl' => false,
            'subject_delete_marker_ttl' => 9_000_000_000,
        ]];
        yield 'raw fields before the option' => [[
            'allow_msg_ttl' => false,
            'subject_delete_marker_ttl' => 9_000_000_000,
            'limit_marker_ttl' => 5_000_000_000,
        ]];
    }

    /**
     * `limit_marker_ttl` wins over raw `allow_msg_ttl` and `subject_delete_marker_ttl` keys passed beside it, in
     * either order: the request carries `true` and the option's value (#381).
     *
     * @param array<string,mixed> $options
     */
    #[DataProvider('rawMarkerFieldsBesideTheOption')]
    public function testLimitMarkerTtlWinsOverRawMarkerFieldsInEitherOrder(array $options): void
    {
        $result = $this->createBucketWith($options, self::MARKERS_CONFIRMED);

        self::assertNull($result['error']);
        self::assertSame(true, $result['config']['allow_msg_ttl'] ?? null);
        self::assertSame(5_000_000_000, $result['config']['subject_delete_marker_ttl'] ?? null);
    }

    /**
     * Replies that do not confirm the markers `limit_marker_ttl` asked for, with the field the reply check names.
     *
     * @return iterable<string, array{string, string}>
     */
    public static function repliesThatDropAMarkerField(): iterable
    {
        // What a 2.10 server returns: it does not know either field and creates the bucket without them.
        yield 'both fields dropped' => [self::NO_MARKER_FIELDS, 'allow_msg_ttl'];
        yield 'only the marker TTL dropped' => [
            '{"config":{"name":"KV_cfg","subjects":["$KV.cfg.>"],"allow_msg_ttl":true}}',
            'subject_delete_marker_ttl',
        ];
    }

    /**
     * A server that drops a marker field (2.10 drops both) creates the bucket without markers: create() with
     * `limit_marker_ttl` then fails with an UnsupportedFeatureException for the first field the reply lacks, the
     * existing reply check of every stream create (#266, #381), instead of returning a bucket that leaves no markers.
     */
    #[DataProvider('repliesThatDropAMarkerField')]
    public function testCreateWithLimitMarkerTtlFailsWhenTheReplyDropsAMarkerField(string $reply, string $feature): void
    {
        $result = $this->createBucketWith(['limit_marker_ttl' => 5_000_000_000], $reply);

        $error = $result['error'];
        self::assertInstanceOf(UnsupportedFeatureException::class, $error);
        self::assertSame($feature, $error->feature);
    }

    /**
     * The status of the bucket behind $streamInfo, a STREAM.INFO reply (#381).
     *
     * @return array<string,mixed>
     */
    private function statusOf(string $streamInfo): array
    {
        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $this->kvTransport([self::apiReply($streamInfo)])));
        $client->connect()->await();

        return $client->jetStream()->keyValue('cfg')->getStatus()->await();
    }

    /**
     * getStatus() reports the bucket's `history`, `ttl` and `limit_marker_ttl` from the stream's config
     * (`max_msgs_per_subject`, `max_age`, `subject_delete_marker_ttl`), as nats.go's KeyValueStatus does (#381).
     */
    public function testGetStatusReportsHistoryTtlAndLimitMarkerTtlFromTheConfig(): void
    {
        $status = $this->statusOf('{"config":{"name":"KV_cfg","subjects":["$KV.cfg.>"],"max_msgs_per_subject":5,'
            . '"max_age":2000000000,"allow_msg_ttl":true,"subject_delete_marker_ttl":5000000000},'
            . '"state":{"messages":7,"bytes":128}}');

        self::assertSame(5, $status['history']);
        self::assertSame(2_000_000_000, $status['ttl']);
        self::assertSame(5_000_000_000, $status['limit_marker_ttl']);
        self::assertSame(7, $status['messages']);
    }

    /** getStatus() reports 0, not null, for each of the three config fields the stream's config lacks (#381). */
    public function testGetStatusReportsZeroForTheConfigFieldsItLacks(): void
    {
        $status = $this->statusOf('{"config":{"name":"KV_cfg","subjects":["$KV.cfg.>"]},"state":{"messages":0}}');

        self::assertSame(0, $status['history']);
        self::assertSame(0, $status['ttl']);
        self::assertSame(0, $status['limit_marker_ttl']);
    }

    /**
     * getStatus() returns `history`, `ttl` and `limit_marker_ttl` as ints whatever form the reply's JSON numbers
     * take: a config that carries them as `5.0`, `2.0e9` and `5.0e9` (which json_decode() turns into floats) still
     * gives 5, 2000000000 and 5000000000 (#381).
     */
    public function testGetStatusReturnsTheConfigFieldsAsInts(): void
    {
        $status = $this->statusOf('{"config":{"name":"KV_cfg","subjects":["$KV.cfg.>"],"max_msgs_per_subject":5.0,'
            . '"max_age":2.0e9,"allow_msg_ttl":true,"subject_delete_marker_ttl":5.0e9},"state":{"messages":0}}');

        self::assertSame(5, $status['history']);
        self::assertSame(2_000_000_000, $status['ttl']);
        self::assertSame(5_000_000_000, $status['limit_marker_ttl']);
    }

    // ─── Changing a bucket's config (#388) ─────────────────────────

    /** The limit marker request of #388's examples: history 5, markers of 5 s. */
    private const HISTORY_5_WITH_MARKERS = ['history' => 5, 'limit_marker_ttl' => 5_000_000_000];

    /** A STREAM.CREATE or STREAM.UPDATE reply for the mirror bucket `dst`. */
    private const MIRROR_DST_CONFIRMED = '{"config":{"name":"KV_dst"}}';

    /** A put ack from the origin bucket `src`. */
    private const PUT_ACK_FROM_SRC = '{"stream":"KV_src","seq":11}';

    /**
     * The STREAM.CREATE and STREAM.UPDATE requests written, in write order (#388): the API subject after
     * `$JS.API.STREAM.` (e.g. `UPDATE.KV_cfg`) and the config decoded from the body.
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
     * The subjects of the JetStream API requests written, in write order (#388).
     *
     * @return list<string>
     */
    private static function jetStreamApiRequestSubjects(FakeTransport $transport): array
    {
        preg_match_all('/^PUB (\$JS\.API\.\S+) /m', implode('', $transport->writes), $matches);

        return $matches[1];
    }

    /**
     * A connected handle of bucket $bucket whose requests are answered by $replies (JSON API replies) in order (#388).
     *
     * @param list<string> $replies
     * @return array{transport: FakeTransport, kv: KeyValueBucket}
     */
    private function bucketAnswering(array $replies, string $bucket = 'cfg'): array
    {
        $transport = $this->kvTransport(array_map(static fn(string $reply): string => self::apiReply($reply), $replies));
        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        return ['transport' => $transport, 'kv' => $client->jetStream()->keyValue($bucket)];
    }

    /**
     * $config with its keys sorted: create() and an update put `name` and `subjects` in different places, so two
     * configs with equal fields are compared without their key order, but still strictly on types (#388).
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
     * updateBucket() (ADR-8 UpdateKeyValue, #388) sends one STREAM.UPDATE whose config is the one create() sends for
     * the same options: the subjects, the KV defaults, `history` mapped to `max_msgs_per_subject`, and
     * `limit_marker_ttl` sent as `allow_msg_ttl` and `subject_delete_marker_ttl`, never as itself.
     */
    public function testUpdateBucketSendsTheConfigCreateSendsAsOneStreamUpdate(): void
    {
        $created = $this->bucketAnswering([self::MARKERS_CONFIRMED]);
        $created['kv']->create(self::HISTORY_5_WITH_MARKERS)->await();
        $updated = $this->bucketAnswering([self::MARKERS_CONFIRMED]);
        $updated['kv']->updateBucket(self::HISTORY_5_WITH_MARKERS)->await();

        $createRequests = self::streamChangeRequests($created['transport']);
        $updateRequests = self::streamChangeRequests($updated['transport']);
        self::assertSame(['CREATE.KV_cfg'], array_column($createRequests, 'subject'));
        self::assertSame(['UPDATE.KV_cfg'], array_column($updateRequests, 'subject'));
        self::assertSame(self::sortedByKey($createRequests[0]['config']), self::sortedByKey($updateRequests[0]['config']));

        $config = $updateRequests[0]['config'];
        self::assertSame('KV_cfg', $config['name'] ?? null);
        self::assertSame(['$KV.cfg.>'], $config['subjects'] ?? null);
        self::assertSame(5, $config['max_msgs_per_subject'] ?? null);
        self::assertSame(true, $config['deny_delete'] ?? null);
        self::assertSame(true, $config['allow_rollup_hdrs'] ?? null);
        self::assertSame('new', $config['discard'] ?? null);
        self::assertSame(true, $config['allow_direct'] ?? null);
        self::assertSame(true, $config['allow_msg_ttl'] ?? null);
        self::assertSame(5_000_000_000, $config['subject_delete_marker_ttl'] ?? null);
        self::assertArrayNotHasKey('limit_marker_ttl', $config);
        self::assertArrayNotHasKey('history', $config);
    }

    /**
     * createOrUpdateBucket() (ADR-8 CreateOrUpdateKeyValue, #388) sends create()'s config as STREAM.CREATE first and,
     * when the server answers err_code 10058 (the bucket exists with another config), the same config as
     * STREAM.UPDATE.
     */
    public function testCreateOrUpdateBucketSendsTheSameConfigAsStreamUpdateWhenTheBucketExists(): void
    {
        $bucket = $this->bucketAnswering([
            '{"error":{"code":400,"err_code":10058,"description":"stream name already in use with a different configuration"}}',
            self::MARKERS_CONFIRMED,
        ]);
        $bucket['kv']->createOrUpdateBucket(self::HISTORY_5_WITH_MARKERS)->await();

        $requests = self::streamChangeRequests($bucket['transport']);
        self::assertSame(['CREATE.KV_cfg', 'UPDATE.KV_cfg'], array_column($requests, 'subject'));
        self::assertSame(self::sortedByKey($requests[0]['config']), self::sortedByKey($requests[1]['config']));
        self::assertSame(['$KV.cfg.>'], $requests[1]['config']['subjects'] ?? null);
        self::assertSame(5, $requests[1]['config']['max_msgs_per_subject'] ?? null);
        self::assertSame(true, $requests[1]['config']['deny_delete'] ?? null);
    }

    // ─── `history` / `max_msgs_per_subject` range (#393) ─────────────────────────

    /** A STREAM.CREATE/UPDATE reply confirming max_msgs_per_subject 1, for tests that only check the request sent. */
    private const HISTORY_ONE_CONFIRMED = '{"config":{"name":"KV_cfg","subjects":["$KV.cfg.>"],"max_msgs_per_subject":1}}';

    /**
     * create(), updateBucket() and createOrUpdateBucket() each send `max_msgs_per_subject` 1, with no `history` key,
     * for `history` 0, `history` null and the raw `max_msgs_per_subject` key at 0 (#393): `bucketStreamConfig()`
     * maps all three to 1, ADR-8's "no value given" default, in exactly one request.
     *
     * @return iterable<string, array{string, array<string,mixed>}>
     */
    public static function historyZeroOrNullVariants(): iterable
    {
        foreach (['create', 'updateBucket', 'createOrUpdateBucket'] as $method) {
            yield "{$method}() with history 0" => [$method, ['history' => 0]];
            yield "{$method}() with history null" => [$method, ['history' => null]];
            yield "{$method}() with the raw key at 0" => [$method, ['max_msgs_per_subject' => 0]];
        }
    }

    /**
     * @param array<string,mixed> $options
     */
    #[DataProvider('historyZeroOrNullVariants')]
    public function testHistoryZeroOrNullSendsMaxMsgsPerSubjectOneInOneRequest(string $method, array $options): void
    {
        $bucket = $this->bucketAnswering([self::HISTORY_ONE_CONFIRMED]);
        $bucket['kv']->$method($options)->await();

        $requests = self::streamChangeRequests($bucket['transport']);
        self::assertCount(1, $requests);
        self::assertSame(1, $requests[0]['config']['max_msgs_per_subject'] ?? null);
        self::assertArrayNotHasKey('history', $requests[0]['config']);
    }

    /**
     * @return iterable<string, array{int}>
     */
    public static function historyAdr8Boundaries(): iterable
    {
        yield 'the low boundary (1)' => [1];
        yield 'the high boundary (64)' => [64];
    }

    /** create() sends `history` 1 and 64 unchanged: the ADR-8 boundaries (#393). */
    #[DataProvider('historyAdr8Boundaries')]
    public function testCreateSendsHistoryAtTheAdr8BoundariesUnchanged(int $history): void
    {
        $bucket = $this->bucketAnswering([self::HISTORY_ONE_CONFIRMED]);
        $bucket['kv']->create(['history' => $history])->await();

        $requests = self::streamChangeRequests($bucket['transport']);
        self::assertSame($history, $requests[0]['config']['max_msgs_per_subject'] ?? null);
    }

    /**
     * create(), updateBucket() and createOrUpdateBucket() refuse a `history` (or the raw `max_msgs_per_subject` key)
     * outside 1..64, and a non-int `history`, with a plain JetStreamException before sending anything (#393): a
     * negative value and one above 64 are refused rather than mapped like 0, and a string or a float - which the
     * server would otherwise refuse itself (`'5'`, err_code 10025 "invalid JSON") or silently accept (`5.0`, sent
     * as `5`) - are refused here instead. A bool is refused too, which a loose `$history == 0` check (in place of
     * the `=== 0`/`=== null` one above) would not catch: `false` would then be silently mapped to 1.
     *
     * @return iterable<string, array{string, array<string,mixed>, string}>
     */
    public static function invalidHistoryVariants(): iterable
    {
        $outOfRange = static fn(int $value): string => sprintf(
            'Invalid KV history %d: it must be an int from 1 to 64 (ADR-8); 0 or null means 1',
            $value,
        );
        $wrongType = static fn(string $type): string => sprintf(
            'Invalid KV history %s: it must be an int from 1 to 64 (ADR-8); 0 or null means 1',
            $type,
        );

        foreach (['create', 'updateBucket', 'createOrUpdateBucket'] as $method) {
            yield "{$method}() with history -1" => [$method, ['history' => -1], $outOfRange(-1)];
            yield "{$method}() with history 65" => [$method, ['history' => 65], $outOfRange(65)];
            yield "{$method}() with the raw key at -1" => [$method, ['max_msgs_per_subject' => -1], $outOfRange(-1)];
            yield "{$method}() with the raw key at 65" => [$method, ['max_msgs_per_subject' => 65], $outOfRange(65)];
            yield "{$method}() with history '5'" => [$method, ['history' => '5'], $wrongType('string')];
            yield "{$method}() with history 5.0" => [$method, ['history' => 5.0], $wrongType('float')];
            yield "{$method}() with history false" => [$method, ['history' => false], $wrongType('bool')];
        }
    }

    /**
     * @param array<string,mixed> $options
     */
    #[DataProvider('invalidHistoryVariants')]
    public function testInvalidHistoryIsRefusedBeforeSendingAnything(string $method, array $options, string $message): void
    {
        $bucket = $this->bucketAnswering([]);

        try {
            $bucket['kv']->$method($options)->await();
            self::fail('expected a JetStreamException');
        } catch (JetStreamException $e) {
            self::assertSame(JetStreamException::class, $e::class);
            self::assertSame($message, $e->getMessage());
        }

        self::assertSame([], self::jetStreamApiRequestSubjects($bucket['transport']));
    }

    // ─── create() of a bucket that differs only in its description (#394) ─────────────────────────

    /** The server's answer to a STREAM.CREATE of a bucket that exists with another config. */
    private const NAME_IN_USE = '{"error":{"code":400,"err_code":10058,"description":"stream name already in use with a different configuration"}}';

    /**
     * STREAM.INFO of `cfg` as an earlier release of this client made it, with history 5: its default description and
     * the other fields a real bucket reports.
     */
    private const CFG_WITH_THE_OLD_DESCRIPTION = '{"config":{"name":"KV_cfg","subjects":["$KV.cfg.>"],"description":"KV bucket cfg",'
        . '"retention":"limits","max_consumers":-1,"max_msgs":-1,"max_bytes":-1,"max_age":0,"max_msgs_per_subject":5,'
        . '"max_msg_size":-1,"storage":"file","num_replicas":1,"duplicate_window":120000000000,"deny_delete":true,'
        . '"discard":"new","allow_direct":true,"allow_rollup_hdrs":true},"state":{"messages":0}}';

    /** STREAM.INFO of `cfg` as nats.go makes it: no description, history 5. */
    private const CFG_WITHOUT_A_DESCRIPTION = '{"config":{"name":"KV_cfg","subjects":["$KV.cfg.>"],"retention":"limits",'
        . '"max_consumers":-1,"max_msgs":-1,"max_bytes":-1,"max_age":0,"max_msgs_per_subject":5,"storage":"file",'
        . '"num_replicas":1,"duplicate_window":120000000000,"deny_delete":true,"discard":"new","allow_direct":true},'
        . '"state":{"messages":0}}';

    /** The reply to the STREAM.CREATE sent once more with the bucket's description. */
    private const CFG_CREATED_WITH_ITS_DESCRIPTION = '{"config":{"name":"KV_cfg","subjects":["$KV.cfg.>"],'
        . '"description":"KV bucket cfg","max_msgs_per_subject":5},"state":{"messages":3}}';

    /**
     * create() without a description of a bucket whose description is the only difference (#394): after the server's
     * 10058, create() reads the bucket and sends the same STREAM.CREATE once more with the bucket's description and
     * nothing else changed, never a STREAM.UPDATE, and returns that second reply's StreamInfo. The first request
     * carries no description at all (nats.go parity: a new bucket gets none).
     */
    public function testCreateOfABucketThatDiffersOnlyInItsDescriptionSendsTheCreateOnceMoreWithThatDescription(): void
    {
        $bucket = $this->bucketAnswering([self::NAME_IN_USE, self::CFG_WITH_THE_OLD_DESCRIPTION, self::CFG_CREATED_WITH_ITS_DESCRIPTION]);
        $info = $bucket['kv']->create(['history' => 5])->await();

        self::assertSame(
            ['$JS.API.STREAM.CREATE.KV_cfg', '$JS.API.STREAM.INFO.KV_cfg', '$JS.API.STREAM.CREATE.KV_cfg'],
            self::jetStreamApiRequestSubjects($bucket['transport']),
        );
        $requests = self::streamChangeRequests($bucket['transport']);
        self::assertArrayNotHasKey('description', $requests[0]['config']);
        self::assertSame(
            self::sortedByKey(array_merge($requests[0]['config'], ['description' => 'KV bucket cfg'])),
            self::sortedByKey($requests[1]['config']),
        );
        self::assertSame(json_decode(self::CFG_CREATED_WITH_ITS_DESCRIPTION, true, 16, JSON_THROW_ON_ERROR), $info->raw);
    }

    /**
     * create() of a bucket that differs in more than its description (#394): the STREAM.CREATE sent once more with the
     * bucket's description is refused with 10058 as well, and that refusal is the call's answer, a plain
     * JetStreamException. Nothing else is sent.
     */
    public function testCreateOfABucketThatDiffersInMoreThanItsDescriptionThrowsTheSecondRefusal(): void
    {
        $bucket = $this->bucketAnswering([self::NAME_IN_USE, self::CFG_WITH_THE_OLD_DESCRIPTION, self::NAME_IN_USE]);

        try {
            $bucket['kv']->create()->await();
            self::fail('Expected a JetStreamException');
        } catch (JetStreamException $e) {
            self::assertSame(JetStreamException::class, $e::class);
            self::assertSame(10058, $e->getErrCode());
        }

        self::assertSame(
            ['$JS.API.STREAM.CREATE.KV_cfg', '$JS.API.STREAM.INFO.KV_cfg', '$JS.API.STREAM.CREATE.KV_cfg'],
            self::jetStreamApiRequestSubjects($bucket['transport']),
        );
    }

    /**
     * create() with a description of its own (#394): the caller asked for that description, so the server's 10058 is
     * the answer at once. The bucket is not read and no second create is sent.
     */
    public function testCreateWithADescriptionOfItsOwnThrowsTheRefusalWithoutALookup(): void
    {
        $bucket = $this->bucketAnswering([self::NAME_IN_USE, self::CFG_WITH_THE_OLD_DESCRIPTION, self::CFG_CREATED_WITH_ITS_DESCRIPTION]);

        try {
            $bucket['kv']->create(['description' => 'mine'])->await();
            self::fail('Expected a JetStreamException');
        } catch (JetStreamException $e) {
            self::assertSame(10058, $e->getErrCode());
        }

        self::assertSame(['$JS.API.STREAM.CREATE.KV_cfg'], self::jetStreamApiRequestSubjects($bucket['transport']));
    }

    /**
     * create() of a bucket that has no description (#394): its description cannot be what differs, so a second create
     * would get the same answer. The call throws the 10058 after the lookup and sends nothing else.
     */
    public function testCreateOfABucketWithoutADescriptionThrowsTheRefusalAfterTheLookup(): void
    {
        $bucket = $this->bucketAnswering([self::NAME_IN_USE, self::CFG_WITHOUT_A_DESCRIPTION, self::CFG_CREATED_WITH_ITS_DESCRIPTION]);

        try {
            $bucket['kv']->create()->await();
            self::fail('Expected a JetStreamException');
        } catch (JetStreamException $e) {
            self::assertSame(10058, $e->getErrCode());
        }

        self::assertSame(
            ['$JS.API.STREAM.CREATE.KV_cfg', '$JS.API.STREAM.INFO.KV_cfg'],
            self::jetStreamApiRequestSubjects($bucket['transport']),
        );
    }

    /**
     * create() whose lookup of the existing bucket is refused (#394; here 404/10059, the bucket deleted in between):
     * the call throws the create's 10058, not the lookup's error, and sends nothing else.
     */
    public function testCreateWhoseLookupIsRefusedThrowsTheFirstRefusal(): void
    {
        $bucket = $this->bucketAnswering([
            self::NAME_IN_USE,
            '{"error":{"code":404,"err_code":10059,"description":"stream not found"}}',
            self::CFG_CREATED_WITH_ITS_DESCRIPTION,
        ]);

        try {
            $bucket['kv']->create()->await();
            self::fail('Expected a JetStreamException');
        } catch (JetStreamException $e) {
            self::assertSame(10058, $e->getErrCode());
        }

        self::assertSame(
            ['$JS.API.STREAM.CREATE.KV_cfg', '$JS.API.STREAM.INFO.KV_cfg'],
            self::jetStreamApiRequestSubjects($bucket['transport']),
        );
    }

    /**
     * create() and updateBucket() without options send no `description` key (#394, nats.go parity: nats.go sends the
     * caller's description, empty by default, and leaves an empty one out). An update therefore clears the
     * description an earlier release of this client gave the bucket.
     */
    public function testCreateAndUpdateBucketWithoutADescriptionSendNone(): void
    {
        $created = $this->bucketAnswering([self::CFG_CREATED_WITH_ITS_DESCRIPTION]);
        $created['kv']->create()->await();
        $updated = $this->bucketAnswering([self::CFG_CREATED_WITH_ITS_DESCRIPTION]);
        $updated['kv']->updateBucket()->await();

        $createRequests = self::streamChangeRequests($created['transport']);
        $updateRequests = self::streamChangeRequests($updated['transport']);
        self::assertSame(['CREATE.KV_cfg'], array_column($createRequests, 'subject'));
        self::assertSame(['UPDATE.KV_cfg'], array_column($updateRequests, 'subject'));
        self::assertArrayNotHasKey('description', $createRequests[0]['config']);
        self::assertArrayNotHasKey('description', $updateRequests[0]['config']);
    }

    /**
     * create() of a mirror bucket accepted at the second STREAM.CREATE (#394): the handle's prefixes come from the
     * request that succeeded, so a put() afterwards writes through to the origin `src`, as after a create() accepted
     * at once. Both forms of the first create (no `subjects` key, then `"subjects":[]`, #401) are refused before the
     * lookup, so the accepted create is the third request.
     */
    public function testCreateOfAMirrorAcceptedAtTheSecondCreateWritesThroughToTheOrigin(): void
    {
        $bucket = $this->bucketAnswering([
            self::NAME_IN_USE,
            self::NAME_IN_USE,
            '{"config":{"name":"KV_dst","description":"KV bucket dst","mirror":{"name":"KV_src"}}}',
            self::MIRROR_DST_CONFIRMED,
            self::PUT_ACK_FROM_SRC,
        ], 'dst');

        $bucket['kv']->create(['mirror' => 'src'])->await();
        $bucket['kv']->put('theme', 'blue')->await();

        self::assertSame(
            [
                '$JS.API.STREAM.CREATE.KV_dst',
                '$JS.API.STREAM.CREATE.KV_dst',
                '$JS.API.STREAM.INFO.KV_dst',
                '$JS.API.STREAM.CREATE.KV_dst',
            ],
            self::jetStreamApiRequestSubjects($bucket['transport']),
        );
        $writes = implode('', $bucket['transport']->writes);
        self::assertStringContainsString('PUB $KV.src.theme ', $writes);
        self::assertStringNotContainsString('PUB $KV.dst.theme', $writes);
    }

    // ─── The duplicate window of a mirror or sourced bucket (#399) ─────────────────────────

    /** STREAM.INFO of `dst` as an earlier release of this client made it with `mirror` `src`: no description, no window. */
    private const EARLIER_MIRROR_DST = '{"config":{"name":"KV_dst","retention":"limits","max_consumers":-1,"max_msgs":-1,'
        . '"max_bytes":-1,"max_age":0,"max_msgs_per_subject":1,"max_msg_size":-1,"storage":"file","num_replicas":1,'
        . '"mirror":{"name":"KV_src"},"deny_delete":true,"discard":"new","allow_direct":true,"mirror_direct":true,'
        . '"allow_rollup_hdrs":true},"state":{"messages":0}}';

    /** The reply to the second STREAM.CREATE of `dst`, told apart from every other reply by its message count. */
    private const MIRROR_DST_CREATED_AT_THE_SECOND_CREATE = '{"config":{"name":"KV_dst","mirror":{"name":"KV_src"}},"state":{"messages":7}}';

    /**
     * STREAM.INFO of the mirror bucket `dst` with the given extra config fields.
     *
     * @param array<string,mixed> $fields
     */
    private static function mirrorDstInfo(array $fields): string
    {
        return json_encode(['config' => array_merge(['name' => 'KV_dst', 'mirror' => ['name' => 'KV_src']], $fields)], JSON_THROW_ON_ERROR);
    }

    /**
     * The `duplicate_window` create() sends (#399; null: no key): nats.go's for a mirror or sourced bucket, 2 minutes
     * or a shorter `ttl` (nats.go v1.56.0 `prepareKeyValueConfig()`); none for a plain bucket, whose default the
     * server fills in itself; a caller's own as given, 0 included.
     *
     * @return iterable<string, array{array<string,mixed>, int|null}>
     */
    public static function duplicateWindowsCreateSends(): iterable
    {
        yield 'a mirror' => [['mirror' => 'src'], 120_000_000_000];
        yield 'sources' => [['sources' => ['src']], 120_000_000_000];
        yield 'a mirror with ttl 60 s' => [['mirror' => 'src', 'ttl' => 60_000_000_000], 60_000_000_000];
        yield 'sources with ttl 60 s' => [['sources' => ['src'], 'ttl' => 60_000_000_000], 60_000_000_000];
        yield 'a mirror with ttl 5 min' => [['mirror' => 'src', 'ttl' => 300_000_000_000], 120_000_000_000];
        yield 'sources with ttl 5 min' => [['sources' => ['src'], 'ttl' => 300_000_000_000], 120_000_000_000];
        yield 'a mirror with ttl 0' => [['mirror' => 'src', 'ttl' => 0], 120_000_000_000];
        yield 'a mirror with a ttl that is not an int' => [['mirror' => 'src', 'ttl' => 6.0e10], 120_000_000_000];
        yield 'a plain bucket' => [[], null];
        yield 'a plain bucket with ttl 60 s' => [['ttl' => 60_000_000_000], null];
        yield 'an empty list of sources' => [['sources' => []], null];
        yield 'a mirror with its own 30 s' => [['mirror' => 'src', 'duplicate_window' => 30_000_000_000], 30_000_000_000];
        yield 'a plain bucket with its own 30 s' => [['duplicate_window' => 30_000_000_000], 30_000_000_000];
        yield 'a mirror with its own 0' => [['mirror' => 'src', 'duplicate_window' => 0], 0];
    }

    /**
     * @param array<string,mixed> $options
     */
    #[DataProvider('duplicateWindowsCreateSends')]
    public function testCreateSendsNatsGosDuplicateWindowForAMirrorOrSourcedBucketOnly(array $options, ?int $window): void
    {
        $bucket = $this->bucketAnswering([self::MIRROR_DST_CONFIRMED], 'dst');
        $bucket['kv']->create($options)->await();

        $requests = self::streamChangeRequests($bucket['transport']);
        self::assertSame(['CREATE.KV_dst'], array_column($requests, 'subject'));
        if ($window === null) {
            self::assertArrayNotHasKey('duplicate_window', $requests[0]['config']);
        } else {
            self::assertSame($window, $requests[0]['config']['duplicate_window'] ?? null);
        }
    }

    /**
     * Mirror and sourced options for the methods that share create()'s config (#399), with the number of
     * STREAM.CREATEs that createOrUpdateBucket() sends to an existing bucket before its STREAM.UPDATE: two for a mirror,
     * whose create goes out without `subjects` and once more with `"subjects":[]` (#401), one for a sourced bucket.
     *
     * @return iterable<string, array{array<string,mixed>, int, int}>
     */
    public static function mirrorAndSourcedOptions(): iterable
    {
        yield 'a mirror' => [['mirror' => 'src'], 120_000_000_000, 2];
        yield 'a mirror with ttl 60 s' => [['mirror' => 'src', 'ttl' => 60_000_000_000], 60_000_000_000, 2];
        yield 'sources with ttl 60 s' => [['sources' => ['src'], 'ttl' => 60_000_000_000], 60_000_000_000, 1];
    }

    /**
     * updateBucket() and createOrUpdateBucket() (its STREAM.CREATE refused with 10058, then its STREAM.UPDATE) send
     * the duplicate window create() sends (#399), so an update gives a mirror or sourced bucket an earlier release
     * made nats.go's window.
     *
     * @param array<string,mixed> $options
     */
    #[DataProvider('mirrorAndSourcedOptions')]
    public function testUpdateBucketAndCreateOrUpdateBucketSendTheDuplicateWindowCreateSends(array $options, int $window, int $creates): void
    {
        $created = $this->bucketAnswering([self::MIRROR_DST_CONFIRMED], 'dst');
        $created['kv']->create($options)->await();
        $updated = $this->bucketAnswering([self::MIRROR_DST_CONFIRMED], 'dst');
        $updated['kv']->updateBucket($options)->await();
        $createdOrUpdated = $this->bucketAnswering(
            array_merge(array_fill(0, $creates, self::NAME_IN_USE), [self::MIRROR_DST_CONFIRMED]),
            'dst',
        );
        $createdOrUpdated['kv']->createOrUpdateBucket($options)->await();

        $createRequests = self::streamChangeRequests($created['transport']);
        $updateRequests = self::streamChangeRequests($updated['transport']);
        $createOrUpdateRequests = self::streamChangeRequests($createdOrUpdated['transport']);
        self::assertSame(['UPDATE.KV_dst'], array_column($updateRequests, 'subject'));
        self::assertSame(
            array_merge(array_fill(0, $creates, 'CREATE.KV_dst'), ['UPDATE.KV_dst']),
            array_column($createOrUpdateRequests, 'subject'),
        );
        self::assertSame($window, $createRequests[0]['config']['duplicate_window'] ?? null);
        self::assertSame($window, $updateRequests[0]['config']['duplicate_window'] ?? null);
        foreach ($createOrUpdateRequests as $request) {
            self::assertSame($window, $request['config']['duplicate_window'] ?? null);
        }
    }

    /**
     * STREAM.INFO replies of a mirror bucket stored without a duplicate window (#399): the server leaves a zero window
     * out of its reply, and a reply that has it as 0 means the same.
     *
     * @return iterable<string, array{string}>
     */
    public static function mirrorBucketsWithoutAWindow(): iterable
    {
        yield 'no duplicate_window' => [self::EARLIER_MIRROR_DST];
        yield 'duplicate_window 0' => [self::mirrorDstInfo(['duplicate_window' => 0])];
    }

    /**
     * create() of a mirror bucket that an earlier release of this client made (#399): stored without a duplicate
     * window, it refuses the default window with 10058. create() reads the bucket and sends the same STREAM.CREATE
     * once more without the window and with nothing else changed, never a STREAM.UPDATE, and returns that second
     * reply's StreamInfo. The handle's prefixes come from the request that succeeded, so a put() writes through to the
     * origin. Each of the trait's creates goes out without `subjects` first (#401): the first one is refused in both
     * forms before the lookup, and the corrected one is accepted without the key.
     */
    #[DataProvider('mirrorBucketsWithoutAWindow')]
    public function testCreateOfAMirrorBucketWithoutADuplicateWindowSendsTheCreateOnceMoreWithoutIt(string $existing): void
    {
        $bucket = $this->bucketAnswering([
            self::NAME_IN_USE,
            self::NAME_IN_USE,
            $existing,
            self::MIRROR_DST_CREATED_AT_THE_SECOND_CREATE,
            self::PUT_ACK_FROM_SRC,
        ], 'dst');

        $info = $bucket['kv']->create(['mirror' => 'src'])->await();
        $bucket['kv']->put('theme', 'blue')->await();

        self::assertSame(
            [
                '$JS.API.STREAM.CREATE.KV_dst',
                '$JS.API.STREAM.CREATE.KV_dst',
                '$JS.API.STREAM.INFO.KV_dst',
                '$JS.API.STREAM.CREATE.KV_dst',
            ],
            self::jetStreamApiRequestSubjects($bucket['transport']),
        );
        $requests = self::streamChangeRequests($bucket['transport']);
        self::assertSame(120_000_000_000, $requests[0]['config']['duplicate_window'] ?? null);
        self::assertArrayNotHasKey('subjects', $requests[0]['config']);
        self::assertSame(self::sortedByKey($requests[0]['config'] + ['subjects' => []]), self::sortedByKey($requests[1]['config']));
        $withoutTheWindow = $requests[0]['config'];
        unset($withoutTheWindow['duplicate_window']);
        self::assertSame(self::sortedByKey($withoutTheWindow), self::sortedByKey($requests[2]['config']));
        self::assertSame(json_decode(self::MIRROR_DST_CREATED_AT_THE_SECOND_CREATE, true, 16, JSON_THROW_ON_ERROR), $info->raw);

        $writes = implode('', $bucket['transport']->writes);
        self::assertStringContainsString('PUB $KV.src.theme ', $writes);
        self::assertStringNotContainsString('PUB $KV.dst.theme', $writes);
    }

    /**
     * create() of a mirror bucket that a release before #394 made, with the description "KV bucket dst" and no
     * duplicate window (#399): both corrections go into the one second STREAM.CREATE, the description added and the
     * window left out. One correction per retry would be refused again. The first create is refused in both forms of
     * `subjects` before the lookup (#401).
     */
    public function testCreateOfAMirrorBucketWithADescriptionAndNoWindowSendsBothCorrectionsInOneCreate(): void
    {
        $bucket = $this->bucketAnswering([
            self::NAME_IN_USE,
            self::NAME_IN_USE,
            self::mirrorDstInfo(['description' => 'KV bucket dst']),
            self::MIRROR_DST_CREATED_AT_THE_SECOND_CREATE,
        ], 'dst');

        $bucket['kv']->create(['mirror' => 'src'])->await();

        self::assertSame(
            [
                '$JS.API.STREAM.CREATE.KV_dst',
                '$JS.API.STREAM.CREATE.KV_dst',
                '$JS.API.STREAM.INFO.KV_dst',
                '$JS.API.STREAM.CREATE.KV_dst',
            ],
            self::jetStreamApiRequestSubjects($bucket['transport']),
        );
        $requests = self::streamChangeRequests($bucket['transport']);
        $corrected = array_merge($requests[0]['config'], ['description' => 'KV bucket dst']);
        unset($corrected['duplicate_window']);
        self::assertSame(self::sortedByKey($corrected), self::sortedByKey($requests[2]['config']));
    }

    /**
     * create() with a `duplicate_window` of its own (#399): the caller asked for that window, so it is never left out.
     * The bucket has no window and no description, so no correction applies: the call throws the first create's
     * 10058 (refused in both forms of `subjects`, #401), a plain JetStreamException, after the lookup (the description
     * might have been the difference).
     */
    public function testCreateWithADuplicateWindowOfItsOwnNeverLeavesItOut(): void
    {
        $bucket = $this->bucketAnswering([self::NAME_IN_USE, self::NAME_IN_USE, self::EARLIER_MIRROR_DST, self::MIRROR_DST_CREATED_AT_THE_SECOND_CREATE], 'dst');

        try {
            $bucket['kv']->create(['mirror' => 'src', 'duplicate_window' => 30_000_000_000])->await();
            self::fail('Expected a JetStreamException');
        } catch (JetStreamException $e) {
            self::assertSame(JetStreamException::class, $e::class);
            self::assertSame(10058, $e->getErrCode());
        }

        self::assertSame(
            ['$JS.API.STREAM.CREATE.KV_dst', '$JS.API.STREAM.CREATE.KV_dst', '$JS.API.STREAM.INFO.KV_dst'],
            self::jetStreamApiRequestSubjects($bucket['transport']),
        );
    }

    /**
     * create() of a mirror bucket with another duplicate window, 30 s (#399): only a missing or zero window is left
     * out, so no correction applies and the call throws the first create's 10058 after the lookup.
     */
    public function testCreateOfAMirrorBucketWithAnotherDuplicateWindowThrowsTheRefusalAfterTheLookup(): void
    {
        $bucket = $this->bucketAnswering([
            self::NAME_IN_USE,
            self::NAME_IN_USE,
            self::mirrorDstInfo(['duplicate_window' => 30_000_000_000]),
            self::MIRROR_DST_CREATED_AT_THE_SECOND_CREATE,
        ], 'dst');

        try {
            $bucket['kv']->create(['mirror' => 'src'])->await();
            self::fail('Expected a JetStreamException');
        } catch (JetStreamException $e) {
            self::assertSame(10058, $e->getErrCode());
        }

        self::assertSame(
            ['$JS.API.STREAM.CREATE.KV_dst', '$JS.API.STREAM.CREATE.KV_dst', '$JS.API.STREAM.INFO.KV_dst'],
            self::jetStreamApiRequestSubjects($bucket['transport']),
        );
    }

    /**
     * create() of a mirror bucket with a description of its own, of a bucket without a window (#399): the default
     * window is still left out of the second STREAM.CREATE, which keeps the caller's description and takes none
     * from the bucket. The first create is refused in both forms of `subjects` before the lookup (#401).
     */
    public function testCreateWithADescriptionOfItsOwnStillLeavesTheDefaultWindowOut(): void
    {
        $bucket = $this->bucketAnswering([
            self::NAME_IN_USE,
            self::NAME_IN_USE,
            self::mirrorDstInfo(['description' => 'KV bucket dst']),
            self::MIRROR_DST_CREATED_AT_THE_SECOND_CREATE,
        ], 'dst');

        $bucket['kv']->create(['mirror' => 'src', 'description' => 'mine'])->await();

        $requests = self::streamChangeRequests($bucket['transport']);
        self::assertSame(['CREATE.KV_dst', 'CREATE.KV_dst', 'CREATE.KV_dst'], array_column($requests, 'subject'));
        self::assertSame(120_000_000_000, $requests[0]['config']['duplicate_window'] ?? null);
        self::assertSame('mine', $requests[2]['config']['description'] ?? null);
        self::assertArrayNotHasKey('duplicate_window', $requests[2]['config']);
    }

    /**
     * create() with a description and a duplicate window of its own (#399): neither correction may apply, so the
     * server's 10058 is the answer at once. The bucket is not read and no create is sent after the two forms of the
     * first one (#401).
     */
    public function testCreateWithADescriptionAndADuplicateWindowOfItsOwnThrowsTheRefusalWithoutALookup(): void
    {
        $bucket = $this->bucketAnswering([self::NAME_IN_USE, self::NAME_IN_USE, self::EARLIER_MIRROR_DST, self::MIRROR_DST_CREATED_AT_THE_SECOND_CREATE], 'dst');

        try {
            $bucket['kv']->create(['mirror' => 'src', 'description' => 'mine', 'duplicate_window' => 0])->await();
            self::fail('Expected a JetStreamException');
        } catch (JetStreamException $e) {
            self::assertSame(10058, $e->getErrCode());
        }

        self::assertSame(
            ['$JS.API.STREAM.CREATE.KV_dst', '$JS.API.STREAM.CREATE.KV_dst'],
            self::jetStreamApiRequestSubjects($bucket['transport']),
        );
    }

    /**
     * create() whose lookup answers without a `config` (#399): the reply says nothing about the bucket, so no
     * correction is based on it, and the call throws the first create's 10058 after the lookup.
     */
    public function testCreateWhoseLookupHasNoConfigThrowsTheFirstRefusal(): void
    {
        $bucket = $this->bucketAnswering([self::NAME_IN_USE, self::NAME_IN_USE, '{"state":{"messages":0}}', self::MIRROR_DST_CREATED_AT_THE_SECOND_CREATE], 'dst');

        try {
            $bucket['kv']->create(['mirror' => 'src'])->await();
            self::fail('Expected a JetStreamException');
        } catch (JetStreamException $e) {
            self::assertSame(10058, $e->getErrCode());
        }

        self::assertSame(
            ['$JS.API.STREAM.CREATE.KV_dst', '$JS.API.STREAM.CREATE.KV_dst', '$JS.API.STREAM.INFO.KV_dst'],
            self::jetStreamApiRequestSubjects($bucket['transport']),
        );
    }

    // ─── A mirror bucket's subjects on the wire (#401) ─────────────────────────

    /**
     * The form of each STREAM.CREATE and STREAM.UPDATE written (#401): its `subjects` (`none` without the key, else the
     * list as JSON), with `+window` when it carries a `duplicate_window`.
     *
     * @return list<string>
     */
    private static function subjectAndWindowForms(FakeTransport $transport): array
    {
        return array_map(
            static fn(array $request): string => (array_key_exists('subjects', $request['config'])
                ? json_encode($request['config']['subjects'], JSON_THROW_ON_ERROR)
                : 'none') . (array_key_exists('duplicate_window', $request['config']) ? '+window' : ''),
            self::streamChangeRequests($transport),
        );
    }

    /**
     * The existing mirror buckets create(['mirror' => 'src']) meets (#401), as the server answers for each: the
     * replies in order, the `$JS.API.` subjects sent, and the form of each STREAM.CREATE
     * ({@see subjectAndWindowForms()}).
     *
     * @return iterable<string, array{list<string>, list<string>, list<string>}>
     */
    public static function existingMirrorBuckets(): iterable
    {
        $create = '$JS.API.STREAM.CREATE.KV_dst';
        $info = '$JS.API.STREAM.INFO.KV_dst';

        yield 'after a restart or in a cluster: no list stored, no window' => [
            [self::NAME_IN_USE, self::NAME_IN_USE, self::mirrorDstInfo(['duplicate_window' => 0]), self::MIRROR_DST_CREATED_AT_THE_SECOND_CREATE],
            [$create, $create, $info, $create],
            ['none+window', '[]+window', 'none'],
        ];
        yield 'made by 2.51.3, no restart since: [] and the window stored' => [
            [self::NAME_IN_USE, self::MIRROR_DST_CREATED_AT_THE_SECOND_CREATE],
            [$create, $create],
            ['none+window', '[]+window'],
        ];
        yield 'made by 2.51.2 or earlier, no restart since: [] stored, no window' => [
            [
                self::NAME_IN_USE,
                self::NAME_IN_USE,
                self::mirrorDstInfo(['duplicate_window' => 0]),
                self::NAME_IN_USE,
                self::MIRROR_DST_CREATED_AT_THE_SECOND_CREATE,
            ],
            [$create, $create, $info, $create, $create],
            ['none+window', '[]+window', 'none', '[]'],
        ];
    }

    /**
     * create() of an existing mirror bucket (#401): every STREAM.CREATE goes out without `subjects` first and once
     * more with `"subjects":[]` on 10058, and the #399 correction runs on top: after a restart or in a cluster four
     * requests, for a bucket 2.51.3 made two, for one an earlier release made five. Each create differs from the
     * first only in `subjects` and the window, and the reply of the last one is the call's StreamInfo.
     *
     * @param list<string> $replies
     * @param list<string> $apiSubjects
     * @param list<string> $forms
     */
    #[DataProvider('existingMirrorBuckets')]
    public function testCreateOfAnExistingMirrorBucketTriesTheFormWithoutSubjectsFirst(array $replies, array $apiSubjects, array $forms): void
    {
        $bucket = $this->bucketAnswering($replies, 'dst');

        $info = $bucket['kv']->create(['mirror' => 'src'])->await();

        self::assertSame($apiSubjects, self::jetStreamApiRequestSubjects($bucket['transport']));
        self::assertSame($forms, self::subjectAndWindowForms($bucket['transport']));
        $requests = self::streamChangeRequests($bucket['transport']);
        $rest = static function (array $config): array {
            unset($config['subjects'], $config['duplicate_window']);
            ksort($config);

            return $config;
        };
        foreach ($requests as $request) {
            self::assertSame($rest($requests[0]['config']), $rest($request['config']));
        }
        self::assertSame(json_decode(self::MIRROR_DST_CREATED_AT_THE_SECOND_CREATE, true, 16, JSON_THROW_ON_ERROR), $info->raw);
    }

    /**
     * updateBucket() of a mirror bucket and createOrUpdateBucket()'s update leg send their STREAM.UPDATE without a
     * `subjects` key (#401), with no retry: an update with `"subjects":[]` would put the empty list back into the
     * server's memory, and the next create() would pay its second request until the server restarts.
     */
    public function testUpdatesOfAMirrorBucketSendNoSubjectsKey(): void
    {
        $updated = $this->bucketAnswering([self::MIRROR_DST_CONFIRMED], 'dst');
        $updated['kv']->updateBucket(['mirror' => 'src'])->await();
        $createdOrUpdated = $this->bucketAnswering([self::NAME_IN_USE, self::NAME_IN_USE, self::MIRROR_DST_CONFIRMED], 'dst');
        $createdOrUpdated['kv']->createOrUpdateBucket(['mirror' => 'src'])->await();

        self::assertSame(['$JS.API.STREAM.UPDATE.KV_dst'], self::jetStreamApiRequestSubjects($updated['transport']));
        self::assertSame(['none+window'], self::subjectAndWindowForms($updated['transport']));
        self::assertSame(
            ['$JS.API.STREAM.CREATE.KV_dst', '$JS.API.STREAM.CREATE.KV_dst', '$JS.API.STREAM.UPDATE.KV_dst'],
            self::jetStreamApiRequestSubjects($createdOrUpdated['transport']),
        );
        self::assertSame(['none+window', '[]+window', 'none+window'], self::subjectAndWindowForms($createdOrUpdated['transport']));
        $createOrUpdateRequests = self::streamChangeRequests($createdOrUpdated['transport']);
        self::assertSame(self::sortedByKey($createOrUpdateRequests[0]['config']), self::sortedByKey($createOrUpdateRequests[2]['config']));
        self::assertSame(
            self::sortedByKey(self::streamChangeRequests($updated['transport'])[0]['config']),
            self::sortedByKey($createOrUpdateRequests[2]['config']),
        );
    }

    /**
     * updateBucket() of a bucket that does not exist (#388): the server's 404/10059 comes out as its plain
     * JetStreamException, and the call sent nothing but the one STREAM.UPDATE, so nothing is created.
     */
    public function testUpdateBucketOfAMissingBucketPassesTheServers10059OnAndSendsNothingElse(): void
    {
        $bucket = $this->bucketAnswering(['{"error":{"code":404,"err_code":10059,"description":"stream not found"}}']);

        try {
            $bucket['kv']->updateBucket(['history' => 5])->await();
            self::fail('Expected a JetStreamException');
        } catch (JetStreamException $e) {
            self::assertSame(JetStreamException::class, $e::class);
            self::assertSame(10059, $e->getErrCode());
        }

        self::assertSame(['$JS.API.STREAM.UPDATE.KV_cfg'], self::jetStreamApiRequestSubjects($bucket['transport']));
    }

    /**
     * updateBucket() with `mirror` on a fresh handle (#388): the update carries the translated mirror and no subjects
     * of its own (no `subjects` key, #401), and once the server confirmed it, the handle's writes go through to the
     * origin, as after create().
     */
    public function testUpdateBucketWithAMirrorWritesThroughToTheOrigin(): void
    {
        $bucket = $this->bucketAnswering([self::MIRROR_DST_CONFIRMED, self::PUT_ACK_FROM_SRC], 'dst');
        $bucket['kv']->updateBucket(['mirror' => 'src', 'history' => 5])->await();
        $bucket['kv']->put('theme', 'blue')->await();

        $requests = self::streamChangeRequests($bucket['transport']);
        self::assertSame(['UPDATE.KV_dst'], array_column($requests, 'subject'));
        self::assertSame(['name' => 'KV_src'], $requests[0]['config']['mirror'] ?? null);
        self::assertArrayNotHasKey('subjects', $requests[0]['config']);
        self::assertSame(true, $requests[0]['config']['mirror_direct'] ?? null);

        $writes = implode('', $bucket['transport']->writes);
        self::assertStringContainsString('PUB $KV.src.theme ', $writes);
        self::assertStringNotContainsString('PUB $KV.dst.theme', $writes);
    }

    /**
     * Mirror changes the server refuses with err_code 10055: another origin (every release), and no mirror at all
     * (2.10 and 2.11; 2.12+ promotes the mirror instead).
     *
     * @return iterable<string, array{array<string,mixed>}>
     */
    public static function refusedMirrorChanges(): iterable
    {
        yield 'another origin' => [['mirror' => 'other', 'history' => 5]];
        yield 'no mirror' => [['history' => 5]];
    }

    /**
     * A refused update keeps the prefixes the server confirmed earlier (#388): after the 10055 refusal of an update
     * that would have moved them, the mirror handle still writes through to its origin, not to its own subjects or to
     * the other origin. A reset before the await would leave the handle writing into its own subjects.
     *
     * @param array<string,mixed> $options
     */
    #[DataProvider('refusedMirrorChanges')]
    public function testARefusedMirrorChangeKeepsTheMirrorPrefixes(array $options): void
    {
        $bucket = $this->bucketAnswering([
            self::MIRROR_DST_CONFIRMED,
            '{"error":{"code":400,"err_code":10055,"description":"stream mirror configuration can not be updated"}}',
            self::PUT_ACK_FROM_SRC,
        ], 'dst');
        $bucket['kv']->create(['mirror' => 'src'])->await();

        try {
            $bucket['kv']->updateBucket($options)->await();
            self::fail('Expected a JetStreamException');
        } catch (JetStreamException $e) {
            self::assertSame(10055, $e->getErrCode());
        }

        $bucket['kv']->put('theme', 'blue')->await();

        self::assertSame(['CREATE.KV_dst', 'UPDATE.KV_dst'], array_column(self::streamChangeRequests($bucket['transport']), 'subject'));
        $writes = implode('', $bucket['transport']->writes);
        self::assertStringContainsString('PUB $KV.src.theme ', $writes);
        self::assertStringNotContainsString('PUB $KV.dst.theme', $writes);
        self::assertStringNotContainsString('PUB $KV.other.theme', $writes);
    }

    /**
     * An update of a mirror bucket without `mirror` (#388) sends the bucket's own subjects and no mirror, which
     * nats-server 2.12+ takes as a promotion to a standalone bucket. Once the server confirmed it, the handle writes
     * to the bucket's own subjects, as after a create() without `mirror`.
     */
    public function testUpdateBucketWithoutTheMirrorPutsTheHandleOnTheBucketsOwnSubjects(): void
    {
        $bucket = $this->bucketAnswering([
            self::MIRROR_DST_CONFIRMED,
            '{"config":{"name":"KV_dst","subjects":["$KV.dst.>"]}}',
            '{"stream":"KV_dst","seq":3}',
        ], 'dst');
        $bucket['kv']->create(['mirror' => 'src'])->await();
        $bucket['kv']->updateBucket(['history' => 5])->await();
        $bucket['kv']->put('theme', 'blue')->await();

        $requests = self::streamChangeRequests($bucket['transport']);
        self::assertSame(['CREATE.KV_dst', 'UPDATE.KV_dst'], array_column($requests, 'subject'));
        self::assertSame(['$KV.dst.>'], $requests[1]['config']['subjects'] ?? null);
        self::assertArrayNotHasKey('mirror', $requests[1]['config']);

        $writes = implode('', $bucket['transport']->writes);
        self::assertStringContainsString('PUB $KV.dst.theme ', $writes);
        self::assertStringNotContainsString('PUB $KV.src.theme', $writes);
    }

    /**
     * createOrUpdateBucket() with `mirror` of an existing bucket (#388): after the 10058 refusal of the create, in both
     * forms of `subjects` (#401), and the successful update, the handle's writes go through to the origin.
     */
    public function testCreateOrUpdateBucketWithAMirrorWritesThroughToTheOrigin(): void
    {
        $bucket = $this->bucketAnswering([
            '{"error":{"code":400,"err_code":10058,"description":"stream name already in use with a different configuration"}}',
            '{"error":{"code":400,"err_code":10058,"description":"stream name already in use with a different configuration"}}',
            self::MIRROR_DST_CONFIRMED,
            self::PUT_ACK_FROM_SRC,
        ], 'dst');
        $bucket['kv']->createOrUpdateBucket(['mirror' => 'src', 'history' => 5])->await();
        $bucket['kv']->put('theme', 'blue')->await();

        self::assertSame(
            ['CREATE.KV_dst', 'CREATE.KV_dst', 'UPDATE.KV_dst'],
            array_column(self::streamChangeRequests($bucket['transport']), 'subject'),
        );
        $writes = implode('', $bucket['transport']->writes);
        self::assertStringContainsString('PUB $KV.src.theme ', $writes);
        self::assertStringNotContainsString('PUB $KV.dst.theme', $writes);
    }

    // ─── Key Validation ─────────────────────────────────────────────

    public function testPutAcceptsAdr8KeyCharset(): void
    {
        $putAck = '{"stream":"KV_cfg","seq":1,"duplicate":false}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($putAck), $putAck),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        // Full ADR-8 charset: dots, hyphens, underscores, equals, slashes, mixed case, digits.
        $ack = $client->jetStream()->keyValue('cfg')->put('config/v2=main.BAR-2_ok.yaml', 'data')->await();
        self::assertSame(1, $ack->seq);
    }

    /**
     * Verifies keys outside the ADR-8 charset ('@', '#', non-ASCII) are rejected (#132).
     */
    public function testPutRejectsKeyOutsideAdr8Charset(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();
        $kv = $client->jetStream()->keyValue('cfg');

        foreach (['user@host', 'tag#1', "caf\u{00E9}", 'a:b'] as $key) {
            try {
                $kv->put($key, 'x')->await();
                self::fail(sprintf('Key "%s" should have been rejected', $key));
            } catch (JetStreamException $e) {
                self::assertStringContainsString('Invalid KV key', $e->getMessage());
            }
        }

        // Nothing beyond CONNECT+PING may reach the wire for a rejected key.
        self::assertCount(2, $transport->writes);
    }

    /**
     * Verifies the reserved "_kv" key prefix is rejected (ADR-8, #132).
     */
    public function testPutRejectsReservedKvPrefixKey(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Invalid KV key: the "_kv" prefix is reserved');

        $client->jetStream()->keyValue('cfg')->put('_kv.x', 'x')->await();
    }

    public function testPutRejectsKeyWithWildcard(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Invalid KV key');
        $client->jetStream()->keyValue('cfg')->put('foo*bar', 'data')->await();
    }

    public function testPutRejectsKeyWithLeadingTrailingOrConsecutiveDots(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();
        $kv = $client->jetStream()->keyValue('cfg');

        // Leading/trailing/consecutive dots make an empty subject token; all must be rejected.
        // (Dots, colons and slashes elsewhere remain valid - see testPutAcceptsKeyWithDotsColonsSlashes.)
        foreach (['.theme', 'theme.', 'a..b'] as $key) {
            try {
                $kv->put($key, 'data')->await();
                self::fail("Expected rejection for malformed key: {$key}");
            } catch (JetStreamException $e) {
                self::assertStringContainsString('Invalid KV key', $e->getMessage());
            }
        }
    }

    public function testPutRejectsKeyWithTab(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Invalid KV key');
        $client->jetStream()->keyValue('cfg')->put("foo\tbar", 'data')->await();
    }

    // ─── KV Options Mapping ─────────────────────────────────────────

    public function testCreateWithSemanticOptions(): void
    {
        $createPayload = '{"config":{"name":"KV_cfg","subjects":["$KV.cfg.>"]}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createPayload), $createPayload),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $client->jetStream()->keyValue('cfg')->create([
            'history' => 5,
            'ttl' => 86400000000000,
            'max_value_size' => 1024,
            'storage' => 'memory',
            'num_replicas' => 3,
        ])->await();

        $written = $transport->writes[3];
        self::assertStringContainsString('"max_msgs_per_subject":5', $written);
        self::assertStringContainsString('"max_age":86400000000000', $written);
        self::assertStringContainsString('"max_msg_size":1024', $written);
        self::assertStringContainsString('"storage":"memory"', $written);
        self::assertStringContainsString('"num_replicas":3', $written);
    }

    /**
     * Verifies watch callback receives KV entries from subscription dispatch.
     */
    public function testWatchDispatchesEntries(): void
    {
        // watch() now runs over a JetStream push consumer: create the consumer (request sid 1), then
        // the update is delivered on the deliver inbox (sid 2) carrying its stream sequence in the
        // $JS.ACK reply, which becomes the entry revision.
        $createReply = '{"stream_name":"KV_cfg","name":"KVWATCH","config":{"deliver_subject":"_INBOX.JS.PUSH.x","ack_policy":"none"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createReply), $createReply),
        ], [
            '_INBOX.JS.ORD' => [
                "MSG \$KV.cfg.theme 2 \$JS.ACK.KV_cfg.KVWATCH.1.7.1.0.0 4\r\nblue\r\n",
            ],
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $seen = null;
        $sid = $client->jetStream()->keyValue('cfg')->watch(static function (KeyValueEntry $entry) use (&$seen): void {
            $seen = $entry;
        })->await();

        self::assertSame(2, $sid);
        self::assertSame(1, $client->processIncoming()->await());
        self::assertInstanceOf(KeyValueEntry::class, $seen);
        /** @var KeyValueEntry $seenEntry */
        $seenEntry = $seen;
        self::assertSame('theme', $seenEntry->key);
        self::assertSame('blue', $seenEntry->value);
        // The revision is now populated from the delivery's stream sequence (was always null before).
        self::assertSame(7, $seenEntry->revision);

        $createRequest = implode('', $transport->writes);
        self::assertStringContainsString('"deliver_policy":"new"', $createRequest);
        self::assertStringContainsString('"ack_policy":"none"', $createRequest);
        // The ephemeral watch consumer carries an inactive_threshold so the server reaps it after the
        // caller unsubscribes, rather than leaking server-side.
        self::assertStringContainsString('"inactive_threshold"', $createRequest);
    }

    /**
     * Verifies non-404 API errors are propagated by get().
     */
    public function testGetPropagatesNon404ApiErrors(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            $this->kvDirectStatus(1, 500, 'internal error'),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('internal error');

        $client->jetStream()->keyValue('cfg')->get('theme')->await();
    }

    public function testDeleteWrapsMalformedReplyAsJetStreamException(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            "MSG _INBOX.a 1 7\r\nnotjson\r\n", // a non-JSON ack
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        // A malformed ack must surface as the library's JetStreamException, not a raw \JsonException.
        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Malformed JetStream reply');

        $client->jetStream()->keyValue('cfg')->delete('theme')->await();
    }

    /**
     * Verifies DEL marker headers are mapped to tombstone entry values.
     */
    public function testGetMapsDeleteMarkerToNullValue(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            $this->kvDirectReply('$KV.cfg.theme', 'ignored', 3, 1, 'DEL'),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $entry = $client->jetStream()->keyValue('cfg')->get('theme')->await();

        self::assertNotNull($entry);
        self::assertSame('DEL', $entry->operation);
        self::assertNull($entry->value);
        self::assertSame(3, $entry->revision);
    }

    public function testBucketNameHelpers(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $kv = $client->jetStream()->keyValue('cfg');
        self::assertSame('KV_cfg', $kv->streamName());
        self::assertSame('$KV.cfg.', $kv->subjectPrefix());
    }

    public function testUpdateRejectsNonPositiveExpectedRevision(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Expected revision must be greater than zero');
        $client->jetStream()->keyValue('cfg')->update('theme', 'v', 0)->await();
    }

    public function testGetAllSkipsKeysThatReturnNotFound(): void
    {
        // A key whose Direct Get races a deletion/expiry returns 404; getAll must skip it, not fail.
        $streamInfoPage1 = '{"config":{"name":"KV_cfg","subjects":["$KV.cfg.>"]},"state":{"messages":2,"bytes":64,"subjects":{"$KV.cfg.gone":1,"$KV.cfg.theme":1}}}';
        $streamInfoPage2 = '{"config":{"name":"KV_cfg"},"state":{"messages":2,"bytes":64,"subjects":{}}}';
        $notFound = "NATS/1.0 404 Message Not Found\r\nStatus: 404\r\n\r\n";
        $themeHdrs = "NATS/1.0\r\nNats-Stream: KV_cfg\r\nNats-Subject: \$KV.cfg.theme\r\nNats-Sequence: 7\r\n\r\n";
        $themeBody = 'dark';
        $nf = strlen($notFound);
        $th = strlen($themeHdrs);
        $tt = $th + strlen($themeBody);

        // A server without batched Direct Get (2.10): it answers the batched multi_last request 408 Empty Request
        // (ServerWithoutBatchedDirectGet below), and getAll() takes the per-subject fan-out this test scripts (#272).
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.10.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($streamInfoPage1), $streamInfoPage1),   // STREAM.INFO page 1
            sprintf("MSG _INBOX.p 2 %d\r\n%s\r\n", strlen($streamInfoPage2), $streamInfoPage2),   // STREAM.INFO page 2 empty
            sprintf("HMSG _INBOX.b 3 %d %d\r\n%s\r\n", $nf, $nf, $notFound),                      // gone -> 404 (skipped)
            sprintf("HMSG _INBOX.c 4 %d %d\r\n%s%s\r\n", $th, $tt, $themeHdrs, $themeBody),       // theme -> value
        ]);
        ServerWithoutBatchedDirectGet::install($transport);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $all = $client->jetStream()->keyValue('cfg')->getAll()->await();

        self::assertSame(['theme' => 'dark'], $all);
    }

    public function testGetAllThrowsOnStreamInfoApiError(): void
    {
        // A STREAM.INFO API error must surface, not be swallowed into an empty result.
        $error = '{"error":{"code":404,"description":"stream not found"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($error), $error),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('stream not found');

        $client->jetStream()->keyValue('cfg')->getAll()->await();
    }

    public function testGetStatusFallsBackLastSequenceToMessagesWhenMissing(): void
    {
        $streamInfo = '{"config":{"name":"KV_cfg"},"state":{"messages":11,"bytes":128}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($streamInfo), $streamInfo),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $status = $client->jetStream()->keyValue('cfg')->getStatus()->await();

        self::assertSame(11, $status['messages']);
        self::assertSame(11, $status['last_sequence']);
    }

    public function testDeletePropagatesApiError(): void
    {
        $errorPayload = '{"error":{"code":500,"description":"delete failed"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($errorPayload), $errorPayload),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('delete failed');

        $client->jetStream()->keyValue('cfg')->delete('theme')->await();
    }

    // ─── kvSourceConfig: array source with 'bucket' key ──

    /**
     * Verifies that create() with a mirror given as an array with a 'bucket' key
     * translates it to 'name' => 'KV_<bucket>' and strips the 'bucket' key (#62).
     */
    public function testCreateWithMirrorArrayBucketKeyTranslatesName(): void
    {
        $reply = '{"config":{"name":"KV_dst"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($reply), $reply),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        // 'mirror' is an array with 'bucket' key - kvSourceConfig should replace
        // 'bucket' with 'name' = 'KV_src' and retain extra fields.
        $client->jetStream()->keyValue('dst')->create([
            'mirror' => ['bucket' => 'src', 'start_seq' => 5],
        ])->await();

        $create = $transport->writes[3];
        self::assertStringContainsString('"mirror":{"start_seq":5,"name":"KV_src"}', $create);
        // 'bucket' key must be absent from the translated config.
        self::assertStringNotContainsString('"bucket"', $create);
        // A mirrored bucket has no subjects of its own, and the create sends no `subjects` key (#401).
        self::assertStringNotContainsString('"subjects"', $create);
    }

    /**
     * Verifies that create() with sources given as arrays with a 'bucket' key
     * translates each entry to 'name' => 'KV_<bucket>' (#62).
     */
    public function testCreateWithSourcesArrayBucketKeyTranslatesNames(): void
    {
        $reply = '{"config":{"name":"KV_agg"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($reply), $reply),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $client->jetStream()->keyValue('agg')->create([
            'sources' => [
                ['bucket' => 'alpha', 'start_seq' => 1],
                ['bucket' => 'beta'],
            ],
        ])->await();

        $create = $transport->writes[3];
        self::assertStringContainsString('"name":"KV_alpha"', $create);
        self::assertStringContainsString('"name":"KV_beta"', $create);
        self::assertStringNotContainsString('"bucket"', $create);
    }

    // ─── purge() with TTL + expectedRevision ───────────────

    /**
     * Verifies purge() with both a tombstone TTL and an expected revision emits both headers.
     */
    public function testPurgeWithTombstoneTtlAndExpectedRevision(): void
    {
        $purgeAck = '{"stream":"KV_cfg","seq":7,"duplicate":false}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($purgeAck), $purgeAck),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $ack = $client->jetStream()->keyValue('cfg')->purge('theme', tombstoneTtl: 300, expectedRevision: 6)->await();

        self::assertSame(7, $ack->seq);
        self::assertStringContainsString('KV-Operation:PURGE', $transport->writes[3]);
        self::assertStringContainsString('Nats-TTL:300s', $transport->writes[3]);
        self::assertStringContainsString('Nats-Expected-Last-Subject-Sequence:6', $transport->writes[3]);
    }

    // ─── getRevision() guards ─────────────────────

    /**
     * Verifies getRevision() throws when revision is zero or negative.
     */
    public function testGetRevisionThrowsOnNonPositiveRevision(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Revision must be greater than zero');
        $client->jetStream()->keyValue('cfg')->getRevision('theme', 0)->await();
    }

    /**
     * Verifies getRevision() returns null when the server replies with a 404.
     */
    public function testGetRevisionReturnsNullOnNotFound(): void
    {
        // STREAM.MSG.GET returns a JSON 404 error reply when the sequence does not exist.
        $errorReply = '{"error":{"code":404,"description":"Message Not Found"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($errorReply), $errorReply),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $entry = $client->jetStream()->keyValue('cfg')->getRevision('theme', 99)->await();

        self::assertNull($entry);
    }

    /**
     * Verifies getRevision() re-throws non-404 errors from the server.
     */
    public function testGetRevisionPropagatesNon404Error(): void
    {
        $errorReply = '{"error":{"code":500,"description":"internal server error"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($errorReply), $errorReply),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('internal server error');
        $client->jetStream()->keyValue('cfg')->getRevision('theme', 5)->await();
    }

    // ─── getViaStreamMessage() branches ──

    /**
     * Verifies the STREAM.MSG.GET fallback returns null when the API returns a 404 error.
     */
    public function testGetFallbackReturnsNullOnStreamMessage404(): void
    {
        $errorReply = '{"error":{"code":404,"description":"Message Not Found"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            $this->kvDirectStatus(1, 503, 'No Responders'),                                     // Direct Get -> 503 fallback trigger
            sprintf("MSG _INBOX.y 2 %d\r\n%s\r\n", strlen($errorReply), $errorReply),           // STREAM.MSG.GET -> 404
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $entry = $client->jetStream()->keyValue('cfg')->get('theme')->await();

        self::assertNull($entry);
    }

    /**
     * Verifies the STREAM.MSG.GET fallback propagates a non-404 API error.
     */
    public function testGetFallbackPropagatesNon404StreamMessageError(): void
    {
        $errorReply = '{"error":{"code":503,"description":"service unavailable"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            $this->kvDirectStatus(1, 503, 'No Responders'),
            sprintf("MSG _INBOX.y 2 %d\r\n%s\r\n", strlen($errorReply), $errorReply),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('service unavailable');
        $client->jetStream()->keyValue('cfg')->get('theme')->await();
    }

    /**
     * get()'s STREAM.MSG.GET fallback fails when the bucket's stream does not exist (#303), instead of
     * reading the server's 404 "stream not found" (err_code 10059) as a missing key.
     */
    public function testGetFallbackFailsWhenTheBucketDoesNotExist(): void
    {
        $reply = '{"type":"io.nats.jetstream.api.v1.stream_msg_get_response","error":{"code":404,"err_code":10059,"description":"stream not found"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            $this->kvDirectStatus(1, 503, 'No Responders'),
            sprintf("MSG _INBOX.y 2 %d\r\n%s\r\n", strlen($reply), $reply),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        try {
            $client->jetStream()->keyValue('cfg')->get('theme')->await();
            self::fail('a bucket whose stream does not exist must fail');
        } catch (JetStreamException $e) {
            self::assertSame(404, $e->getCode(), $e->getMessage());
            self::assertSame(10059, $e->getErrCode(), $e->getMessage());
            self::assertSame('stream not found', $e->getMessage());
        }
    }

    /**
     * get()'s STREAM.MSG.GET fallback still returns null for the server's other 404, "no message
     * found" (err_code 10037), a real server's reply for a missing key.
     */
    public function testGetFallbackReturnsNullOnNoMessageFound(): void
    {
        $reply = '{"type":"io.nats.jetstream.api.v1.stream_msg_get_response","error":{"code":404,"err_code":10037,"description":"no message found"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            $this->kvDirectStatus(1, 503, 'No Responders'),
            sprintf("MSG _INBOX.y 2 %d\r\n%s\r\n", strlen($reply), $reply),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $entry = $client->jetStream()->keyValue('cfg')->get('theme')->await();

        self::assertNull($entry);
    }

    /**
     * getRevision() fails when the bucket's stream does not exist (#303), instead of reading the
     * server's 404 "stream not found" (err_code 10059) as a missing revision.
     */
    public function testGetRevisionFailsWhenTheBucketDoesNotExist(): void
    {
        $reply = '{"type":"io.nats.jetstream.api.v1.stream_msg_get_response","error":{"code":404,"err_code":10059,"description":"stream not found"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($reply), $reply),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        try {
            $client->jetStream()->keyValue('cfg')->getRevision('theme', 5)->await();
            self::fail('a bucket whose stream does not exist must fail');
        } catch (JetStreamException $e) {
            self::assertSame(404, $e->getCode(), $e->getMessage());
            self::assertSame(10059, $e->getErrCode(), $e->getMessage());
            self::assertSame('stream not found', $e->getMessage());
        }
    }

    /**
     * getRevision() still returns null for the server's other 404, "no message found" (err_code
     * 10037), a real server's reply for an empty sequence.
     */
    public function testGetRevisionReturnsNullOnNoMessageFound(): void
    {
        $reply = '{"type":"io.nats.jetstream.api.v1.stream_msg_get_response","error":{"code":404,"err_code":10037,"description":"no message found"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($reply), $reply),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $entry = $client->jetStream()->keyValue('cfg')->getRevision('theme', 99)->await();

        self::assertNull($entry);
    }

    /**
     * A STREAM.MSG.GET fallback nothing answers (status 503, no responders) fails with JetStreamException(503), as
     * every JetStream path reports no responders (#161). It used to let the connection's bare NatsException through.
     */
    public function testGetFallbackReportsNoRespondersAsAJetStreamException(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            $this->kvDirectStatus(1, 503, 'No Responders'),  // Direct Get -> 503 fallback trigger
            $this->kvDirectStatus(2, 503, 'No Responders'),  // STREAM.MSG.GET -> no responders
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionCode(503);
        $this->expectExceptionMessage('No JetStream responder for subject $JS.API.STREAM.MSG.GET.KV_cfg');
        $client->jetStream()->keyValue('cfg')->get('theme')->await();
    }

    /**
     * A STREAM.INFO page request of getAll() nothing answers fails with JetStreamException(503) (#161), not with the
     * connection's bare NatsException.
     */
    public function testGetAllReportsNoRespondersToItsStreamInfoAsAJetStreamException(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            $this->kvDirectStatus(1, 503, 'No Responders'),  // STREAM.INFO -> no responders
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionCode(503);
        $this->expectExceptionMessage('No JetStream responder for subject $JS.API.STREAM.INFO.KV_cfg');
        $client->jetStream()->keyValue('cfg')->getAll()->await();
    }

    /**
     * Verifies the STREAM.MSG.GET fallback returns null when the reply has no 'message' field.
     */
    public function testGetFallbackReturnsNullWhenMessageFieldMissing(): void
    {
        $emptyReply = '{}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            $this->kvDirectStatus(1, 503, 'No Responders'),
            sprintf("MSG _INBOX.y 2 %d\r\n%s\r\n", strlen($emptyReply), $emptyReply),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $entry = $client->jetStream()->keyValue('cfg')->get('theme')->await();

        self::assertNull($entry);
    }

    /**
     * Verifies the STREAM.MSG.GET fallback decodes base64-encoded headers from the 'hdrs' field.
     */
    public function testGetFallbackDecodesEncodedHeaders(): void
    {
        // Build a wire-format header block, then base64-encode it as the server would send in 'hdrs'.
        $rawHeaders = "NATS/1.0\r\nKV-Operation: DEL\r\n\r\n";
        $encodedHeaders = base64_encode($rawHeaders);
        $encodedData = base64_encode('');
        $envelope = sprintf(
            '{"message":{"subject":"$KV.cfg.theme","seq":11,"data":"%s","hdrs":"%s"}}',
            $encodedData,
            $encodedHeaders,
        );

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            $this->kvDirectStatus(1, 503, 'No Responders'),
            sprintf("MSG _INBOX.y 2 %d\r\n%s\r\n", strlen($envelope), $envelope),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $entry = $client->jetStream()->keyValue('cfg')->get('theme')->await();

        self::assertNotNull($entry);
        // A DEL header in the fallback path must be resolved to operation DEL with null value.
        self::assertSame('DEL', $entry->operation);
        self::assertNull($entry->value);
        self::assertSame(11, $entry->revision);
    }

    /**
     * Verifies the STREAM.MSG.GET fallback throws when message.data contains invalid base64.
     */
    public function testGetFallbackThrowsOnMalformedBase64Data(): void
    {
        // '!!!' is not valid base64 and base64_decode('!!!', true) returns false.
        $envelope = '{"message":{"subject":"$KV.cfg.theme","seq":5,"data":"!!!"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            $this->kvDirectStatus(1, 503, 'No Responders'),                                     // Direct Get -> 503 fallback trigger
            sprintf("MSG _INBOX.y 2 %d\r\n%s\r\n", strlen($envelope), $envelope),              // STREAM.MSG.GET -> malformed data
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Malformed KV payload for key theme');
        $client->jetStream()->keyValue('cfg')->get('theme')->await();
    }

    // ─── watch() callback: non-KV subject ────────────────────────

    /**
     * Verifies that watch() silently skips messages whose subject does not belong to the KV bucket
     * prefix, i.e. keyFromSubject() returns null for them.
     */
    public function testWatchIgnoresMessagesOnNonKvSubject(): void
    {
        $createReply = '{"stream_name":"KV_cfg","name":"KVWATCH","config":{"deliver_subject":"_INBOX.JS.PUSH.x","ack_policy":"none"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createReply), $createReply),
        ], [
            // A message on a completely different subject - keyFromSubject() will return null.
            '_INBOX.JS.ORD' => [
                "MSG some.other.subject 2 \$JS.ACK.KV_cfg.KVWATCH.1.1.1.0.0 4\r\ndata\r\n",
            ],
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $called = false;
        $client->jetStream()->keyValue('cfg')->watch(static function (KeyValueEntry $entry) use (&$called): void {
            $called = true;
        })->await();

        $client->processIncoming()->await();

        // The handler must NOT have been invoked because the subject doesn't match the bucket prefix.
        self::assertFalse($called);
    }

    // ─── createKey() non-wrong-seq error re-throw ─────────────────

    /**
     * Verifies createKey() re-throws errors that are not "wrong last sequence".
     */
    public function testCreateKeyRethrowsNonWrongLastSequenceError(): void
    {
        // Server returns a generic publish error (not the wrong-last-sequence code 10071).
        $errAck = '{"error":{"code":500,"err_code":10000,"description":"internal error"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($errAck), $errAck),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('internal error');
        $client->jetStream()->keyValue('cfg')->createKey('theme', 'blue')->await();
    }

    /**
     * Verifies createKey() succeeds when the key was previously deleted (tombstone entry)
     * by publishing against the tombstone's revision; tests the null-entry revision=0 branch
     * when the leader has no message after a wrong-last-sequence error.
     */
    public function testCreateKeySucceedsAfterKeyDeletedEntryIsNull(): void
    {
        // First attempt (expected seq 0) -> wrong-last-sequence.
        $errAck = '{"error":{"code":400,"err_code":10071,"description":"wrong last sequence: 3"}}';
        // The leader has no message of the key (fully gone / race condition).
        // Then the second put (seq 0 from null entry) succeeds.
        $putAck = '{"stream":"KV_cfg","seq":4,"duplicate":false}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($errAck), $errAck),   // first put -> wrong-last-seq
            self::apiReply(self::NO_MESSAGE),                   // the leader -> no message
            sprintf("MSG _INBOX.c 3 %d\r\n%s\r\n", strlen($putAck), $putAck),   // second put -> success
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $ack = $client->jetStream()->keyValue('cfg')->createKey('theme', 'blue')->await();

        self::assertSame(4, $ack->seq);
        // The second put must use expected-seq 0 (entry was null -> revision=0).
        $writes = implode('||', $transport->writes);
        // There should be two HPUB writes for 'theme' with expected seq 0.
        self::assertStringContainsString('Nats-Expected-Last-Subject-Sequence:0', $writes);
    }

    /**
     * Verifies createKey() succeeds after a tombstone (DEL) entry by publishing against
     * the tombstone revision.
     */
    public function testCreateKeySucceedsAfterTombstoneRevision(): void
    {
        // First attempt (expected seq 0) -> wrong-last-sequence.
        $errAck = '{"error":{"code":400,"err_code":10071,"description":"wrong last sequence: 5"}}';
        // The leader has a DEL tombstone at revision 5.
        $putAck2 = '{"stream":"KV_cfg","seq":6,"duplicate":false}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($errAck), $errAck),          // first put -> wrong-last-seq
            self::leaderReply(5, '', 'DEL'),                      // the leader -> DEL tombstone at seq 5
            sprintf("MSG _INBOX.c 3 %d\r\n%s\r\n", strlen($putAck2), $putAck2),         // second put -> success
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $ack = $client->jetStream()->keyValue('cfg')->createKey('theme', 'newval')->await();

        self::assertSame(6, $ack->seq);
        // The second put must use expected-seq 5 (the tombstone's revision). Over the shared mux inbox the
        // three request publishes are consecutive (writes[2] is the mux SUB): put1 HPUB [3], STREAM.MSG.GET [4],
        // put2 HPUB [5].
        self::assertStringContainsString('Nats-Expected-Last-Subject-Sequence:5', $transport->writes[5]);
    }

    // ─── mapKvOptions: description and max_bytes ─────────────

    /**
     * Verifies create() passes through 'description' and 'max_bytes' KV options to the stream config.
     */
    public function testCreateWithDescriptionAndMaxBytesOptions(): void
    {
        $createPayload = '{"config":{"name":"KV_cfg","subjects":["$KV.cfg.>"]}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createPayload), $createPayload),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $client->jetStream()->keyValue('cfg')->create([
            'description' => 'My KV bucket',
            'max_bytes' => 10485760,
        ])->await();

        $written = $transport->writes[3];
        self::assertStringContainsString('"description":"My KV bucket"', $written);
        self::assertStringContainsString('"max_bytes":10485760', $written);
    }

    // ─── assertValidKey: empty key and '>' wildcard ─────────────────────────

    /**
     * Verifies assertValidKey() throws on an empty key.
     */
    public function testPutRejectsEmptyKey(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Invalid KV key');
        $client->jetStream()->keyValue('cfg')->put('', 'value')->await();
    }

    /**
     * Verifies assertValidKey() throws on a key containing '>'.
     */
    public function testPutRejectsKeyWithGreaterThan(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Invalid KV key');
        $client->jetStream()->keyValue('cfg')->put('foo>bar', 'value')->await();
    }

    // ─── getAll(): empty subjects short-circuit ───────────────────

    /**
     * Verifies getAll() returns an empty array immediately when STREAM.INFO reports no subjects.
     */
    public function testGetAllReturnsEmptyWhenNoSubjects(): void
    {
        $streamInfoPage1 = '{"config":{"name":"KV_cfg","subjects":["$KV.cfg.>"]},"state":{"messages":0,"bytes":0,"subjects":{}}}';
        $streamInfoPage2 = '{"config":{"name":"KV_cfg"},"state":{"messages":0,"bytes":0,"subjects":{}}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($streamInfoPage1), $streamInfoPage1),
            sprintf("MSG _INBOX.p 2 %d\r\n%s\r\n", strlen($streamInfoPage2), $streamInfoPage2),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $all = $client->jetStream()->keyValue('cfg')->getAll()->await();

        self::assertSame([], $all);
    }

    /**
     * Verifies getAll() propagates non-404 errors from Direct Get.
     */
    public function testGetAllPropagatesNon404DirectGetError(): void
    {
        $streamInfoPage1 = '{"config":{"name":"KV_cfg","subjects":["$KV.cfg.>"]},"state":{"messages":1,"bytes":32,"subjects":{"$KV.cfg.theme":1}}}';
        $streamInfoPage2 = '{"config":{"name":"KV_cfg"},"state":{"messages":1,"bytes":32,"subjects":{}}}';
        // Direct Get returns a non-404 status code.
        $errHdrs = "NATS/1.0 500 Internal Error\r\nStatus: 500\r\n\r\n";
        $eh = strlen($errHdrs);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($streamInfoPage1), $streamInfoPage1),
            sprintf("MSG _INBOX.p 2 %d\r\n%s\r\n", strlen($streamInfoPage2), $streamInfoPage2),
            sprintf("HMSG _INBOX.b 3 %d %d\r\n%s\r\n", $eh, $eh, $errHdrs),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $client->jetStream()->keyValue('cfg')->getAll()->await();
    }

    // ─── putExpectingSubjectSeq() with TTL ────────────────────────

    /**
     * Verifies createKey() with a TTL passes Nats-TTL alongside the expected-sequence header.
     */
    public function testCreateKeyWithTtlPassesTtlHeader(): void
    {
        $putAck = '{"stream":"KV_cfg","seq":1,"duplicate":false}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($putAck), $putAck),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $ack = $client->jetStream()->keyValue('cfg')->createKey('session', 'tok', ttl: 3600)->await();

        self::assertSame(1, $ack->seq);
        // Both the CAS header and the TTL must appear in the published message.
        self::assertStringContainsString('Nats-Expected-Last-Subject-Sequence:0', $transport->writes[3]);
        self::assertStringContainsString('Nats-TTL:3600s', $transport->writes[3]);
    }

    // ─── getAll(): subjects with non-KV prefix are skipped ───────

    /**
     * Verifies getAll() skips subjects from STREAM.INFO that do not match the bucket's KV prefix,
     * i.e. keyFromSubject() returns null and the continue branch is taken.
     */
    public function testGetAllSkipsSubjectsWithNonKvPrefix(): void
    {
        // Include a subject that does NOT start with '$KV.cfg.' so keyFromSubject returns null.
        $streamInfoPage1 = '{"config":{"name":"KV_cfg","subjects":["$KV.cfg.>"]},"state":{"messages":1,"bytes":16,"subjects":{"other.subject.key":1,"$KV.cfg.theme":1}}}';
        $streamInfoPage2 = '{"config":{"name":"KV_cfg"},"state":{"messages":1,"bytes":16,"subjects":{}}}';
        $themeHdrs = "NATS/1.0\r\nNats-Stream: KV_cfg\r\nNats-Subject: \$KV.cfg.theme\r\nNats-Sequence: 3\r\n\r\n";
        $themeBody = 'dark';
        $th = strlen($themeHdrs);
        $tt = $th + strlen($themeBody);

        // A server without batched Direct Get (2.10): it answers the batched multi_last request 408 Empty Request
        // (ServerWithoutBatchedDirectGet below), and getAll() takes the per-subject fan-out this test scripts (#272).
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.10.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($streamInfoPage1), $streamInfoPage1),
            sprintf("MSG _INBOX.p 2 %d\r\n%s\r\n", strlen($streamInfoPage2), $streamInfoPage2),
            // Only theme gets a Direct Get request (the non-KV subject is skipped).
            sprintf("HMSG _INBOX.b 3 %d %d\r\n%s%s\r\n", $th, $tt, $themeHdrs, $themeBody),
        ]);
        ServerWithoutBatchedDirectGet::install($transport);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $all = $client->jetStream()->keyValue('cfg')->getAll()->await();

        // Only 'theme' should appear; the non-KV subject is silently skipped.
        self::assertSame(['theme' => 'dark'], $all);
    }

    // ─── getAll(): batched multi_last Direct Get on a 2.11+ server (#110) ───────

    /**
     * Verifies getAll() on a 2.11+ server issues exactly ONE batched multi_last Direct Get for all keys
     * (instead of one Direct Get per key), returns the identical key => value map, and filters DEL/PURGE
     * tombstones by header (#110). The single-request assertion FAILS on the pre-#110 per-subject
     * fan-out, which writes one Direct Get PUB per key.
     */
    public function testGetAllUsesSingleBatchedDirectGetOnModernServer(): void
    {
        // The subject map leads with a NON-key subject (the bare prefix, keyFromSubject -> '') BEFORE the
        // real keys: the candidate loop must SKIP it and keep collecting the keys that follow, not stop.
        $streamInfoPage1 = '{"config":{"name":"KV_cfg","subjects":["$KV.cfg.>"]},"state":{"messages":4,"subjects":'
            . '{"$KV.cfg.":1,"$KV.cfg.username":2,"$KV.cfg.email":2,"$KV.cfg.phone":2}}}';
        $streamInfoPage2 = '{"config":{"name":"KV_cfg"},"state":{"subjects":{}}}';
        // One batched reply stream on the batched Direct-Get inbox subscription (sid 2 - the mux inbox
        // is sid 1): a DEL tombstone (excluded), TWO live values, and the last frame carrying
        // Nats-Num-Pending: 0 to terminate the batch. Every frame of a batch carries Nats-Num-Pending, as
        // a 2.11+ server sends it (a first frame without it is a server without batched Direct Get, #272).
        $usernameHdrs = "NATS/1.0\r\nNats-Stream: KV_cfg\r\nNats-Subject: \$KV.cfg.username\r\nNats-Sequence: 3\r\nKV-Operation: DEL\r\nNats-Num-Pending: 2\r\n\r\n";
        $emailHdrs = "NATS/1.0\r\nNats-Stream: KV_cfg\r\nNats-Subject: \$KV.cfg.email\r\nNats-Sequence: 4\r\nNats-Num-Pending: 1\r\n\r\n";
        $phoneHdrs = "NATS/1.0\r\nNats-Stream: KV_cfg\r\nNats-Subject: \$KV.cfg.phone\r\nNats-Sequence: 5\r\nNats-Num-Pending: 0\r\n\r\n";
        $emailBody = 'e@example.com';
        $phoneBody = 'p@example.com';
        $uh = strlen($usernameHdrs);
        $eh = strlen($emailHdrs);
        $et = $eh + strlen($emailBody);
        $ph = strlen($phoneHdrs);
        $pt = $ph + strlen($phoneBody);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        // Two STREAM.INFO pages are mux requests; the single batched multi_last Direct Get uses its own
        // inbox subscription (sid 2), whose frames are emitted once that SUB is written.
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($streamInfoPage1), $streamInfoPage1),   // STREAM.INFO page 1
            sprintf("MSG _INBOX.p 2 %d\r\n%s\r\n", strlen($streamInfoPage2), $streamInfoPage2),   // STREAM.INFO page 2 empty
        ], [
            '_INBOX.JS.DGET' => [
                sprintf("HMSG \$KV.cfg.username 2 %d %d\r\n%s\r\n", $uh, $uh, $usernameHdrs),         // batched frame: username -> DEL (excluded)
                sprintf("HMSG \$KV.cfg.email 2 %d %d\r\n%s%s\r\n", $eh, $et, $emailHdrs, $emailBody), // batched frame: email -> value
                sprintf("HMSG \$KV.cfg.phone 2 %d %d\r\n%s%s\r\n", $ph, $pt, $phoneHdrs, $phoneBody), // batched frame: phone -> value (terminator)
            ],
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $all = $client->jetStream()->keyValue('cfg')->getAll()->await();

        // Identical returned data: BOTH live keys, tombstone excluded. Two live keys ensure the result is
        // not silently truncated to a single entry.
        self::assertSame(['email' => 'e@example.com', 'phone' => 'p@example.com'], $all);

        // The win: exactly ONE Direct Get request for all keys (the batched multi_last), carrying the
        // subject list - not one Direct Get PUB per key. The bare-prefix non-key subject is dropped.
        $directGetPubs = array_values(array_filter(
            $transport->writes,
            static fn(string $w): bool => str_starts_with($w, 'PUB $JS.API.DIRECT.GET.KV_cfg'),
        ));
        self::assertCount(1, $directGetPubs);
        self::assertStringContainsString('"multi_last":["$KV.cfg.username","$KV.cfg.email","$KV.cfg.phone"]', $directGetPubs[0]);
        self::assertStringContainsString('"batch":3', $directGetPubs[0]);
    }

    // ─── watch() updatesOnly deliver policy ───────────────────────

    /**
     * Verifies watch() with updatesOnly option uses deliver_policy=new (KeyWatchOptions::toConsumerConfig()).
     */
    public function testWatchUpdatesOnlyUsesNewDeliverPolicy(): void
    {
        $createReply = '{"stream_name":"KV_cfg","name":"KVWATCH","config":{"deliver_subject":"_INBOX.JS.PUSH.x","ack_policy":"none"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createReply), $createReply),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $client->jetStream()->keyValue('cfg')->watch(
            static function (KeyValueEntry $entry): void {},
            '>',
            new KeyWatchOptions(updatesOnly: true),
        )->await();

        $createRequest = implode('', $transport->writes);
        self::assertStringContainsString('"deliver_policy":"new"', $createRequest);
    }

    // ─── watch() default (no options) uses last_per_subject (not new) ────────

    /**
     * Verifies watch() with no options (null) uses deliver_policy=new (the pre-options default).
     * With KeyWatchOptions() (default instance) it uses last_per_subject.
     */
    public function testWatchWithDefaultOptionsUsesLastPerSubject(): void
    {
        $createReply = '{"stream_name":"KV_cfg","name":"KVWATCH","config":{"deliver_subject":"_INBOX.JS.PUSH.x","ack_policy":"none"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createReply), $createReply),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        // Passing a default KeyWatchOptions() (no fields set) triggers deliver_policy=last_per_subject.
        $client->jetStream()->keyValue('cfg')->watch(
            static function (KeyValueEntry $entry): void {},
            '>',
            new KeyWatchOptions(),
        )->await();

        $createRequest = implode('', $transport->writes);
        self::assertStringContainsString('"deliver_policy":"last_per_subject"', $createRequest);
    }

    /**
     * Verifies a watch() with an onCaughtUp callback does NOT throw out of the shared dispatch loop
     * when a delivery lacks a parseable $JS.ACK reply subject (no JetStream metadata). Before the fix
     * the caught-up check called the throwing messageMetadata(), which would tear down delivery for
     * every subscription on the connection (#90).
     */
    public function testWatchWithOnCaughtUpToleratesMessageWithoutMetadata(): void
    {
        // num_pending:1 reflects the single pending delivery below, so the end-of-initial-data signal is
        // driven by a delivery (not fired immediately at creation, which only happens when nothing is
        // pending - see testWatchFiresOnCaughtUpImmediatelyOnEmptyBucket).
        $createReply = '{"stream_name":"KV_cfg","name":"KVWATCH","num_pending":1,"config":{"deliver_subject":"_INBOX.JS.PUSH.x","ack_policy":"none"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createReply), $createReply),
        ], [
            // Delivered WITHOUT a $JS.ACK reply subject -> JsMessageMetadata::fromMessage() returns null.
            '_INBOX.JS.ORD' => [
                "MSG \$KV.cfg.theme 2 4\r\nblue\r\n",
            ],
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $seen = null;
        $caughtUp = false;
        $client->jetStream()->keyValue('cfg')->watch(
            static function (KeyValueEntry $entry) use (&$seen): void {
                $seen = $entry;
            },
            '>',
            new KeyWatchOptions(onCaughtUp: static function () use (&$caughtUp): void {
                $caughtUp = true;
            }),
        )->await();

        // The metadata-less delivery is dispatched without throwing; the entry still reaches the handler.
        self::assertSame(1, $client->processIncoming()->await());
        self::assertInstanceOf(KeyValueEntry::class, $seen);
        /** @var KeyValueEntry $seenEntry */
        $seenEntry = $seen;
        self::assertSame('theme', $seenEntry->key);
        self::assertSame('blue', $seenEntry->value);
        // Caught-up cannot be determined without metadata, so the signal does not (mis)fire.
        self::assertFalse($caughtUp);
    }

    /**
     * #99: on an empty / no-match bucket the consumer starts with num_pending=0, so no delivery ever
     * arrives to drive the in-handler caught-up check. The end-of-initial-data signal must instead fire
     * from the created consumer's num_pending, or a caller blocking on it hangs forever.
     */
    public function testWatchFiresOnCaughtUpImmediatelyOnEmptyBucket(): void
    {
        $createReply = '{"stream_name":"KV_cfg","name":"KVWATCH","num_pending":0,"config":{"deliver_subject":"_INBOX.JS.PUSH.x","ack_policy":"none","deliver_policy":"last_per_subject"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createReply), $createReply),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $caughtUp = false;
        // No deliveries are queued: the signal must fire purely from the consumer's num_pending=0.
        $client->jetStream()->keyValue('cfg')->watch(
            static function (KeyValueEntry $entry): void {},
            '>',
            new KeyWatchOptions(onCaughtUp: static function () use (&$caughtUp): void {
                $caughtUp = true;
            }),
        )->await();

        self::assertTrue($caughtUp, 'onCaughtUp must fire on an empty bucket without any delivery');
    }

    /**
     * #121: history() must NOT silently return a truncated prefix when its bounded wait elapses
     * before the replay is caught up (num_pending never reaches 0). A slow/stalled server that
     * yields only part of the history must surface as an error rather than a partial list that
     * looks complete. The bound is parameterised so the timeout path is exercised deterministically.
     * The message also quotes the one revision actually collected before the stall (#370/#372).
     */
    public function testHistoryThrowsWhenDeadlineFiresBeforeCaughtUp(): void
    {
        // num_pending=2 but only ONE revision is ever delivered (num_pending stays 1): the replay
        // never catches up and the bounded wait elapses.
        $createReply = '{"stream_name":"KV_cfg","name":"HIST","num_pending":2,"config":{"deliver_subject":"dlv","ack_policy":"none"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createReply), $createReply),
        ], [
            // One revision (num_pending token = 1, NOT 0) on the deliver subscription, then silence.
            '_INBOX.KV.HIST' => [
                "MSG dlv 2 \$JS.ACK.KV_cfg.HIST.1.5.1.0.1 2\r\nv1\r\n",
            ],
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('collected 1 revision(s)');
        // A short bound so the incomplete-history timeout is exercised quickly.
        $client->jetStream()->keyValue('cfg')->history('theme', 0.2)->await();
    }

    /**
     * #121: the history() bound is PROGRESS-based, not a whole-replay deadline. A healthy-but-slow
     * replay whose revisions keep arriving (each gap shorter than the bound) must complete WITHOUT
     * throwing even when the TOTAL replay time exceeds the bound - only a genuinely stalled server (no
     * progress for the whole interval) throws. Revisions are fed spaced apart at runtime: each resets
     * the stall clock, and the total elapsed (~2.25 s) exceeds the 2 s bound, so a whole-replay
     * deadline would have thrown here before the replay caught up. Each gap (0.15 s) leaves 1.85 s
     * of the bound, so a slow runner that blocks the event loop for up to 1.8 s between two
     * revisions does not stall the replay.
     */
    public function testHistoryDoesNotThrowWhileReplayKeepsMakingProgress(): void
    {
        $createReply = '{"stream_name":"KV_cfg","name":"HIST","num_pending":15,"config":{"deliver_subject":"dlv","ack_policy":"none"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createReply), $createReply),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        // Start the replay with a 2 s PROGRESS bound but do not await yet.
        $future = $client->jetStream()->keyValue('cfg')->history('theme', 2.0);

        // Feed fifteen revisions 0.15 s apart (each gap < 2 s bound); num_pending decrements to 0 on the
        // last so the replay catches up. Total elapsed ~2.25 s > 2 s bound.
        for ($i = 1; $i <= 15; $i++) {
            delay(0.15);
            $numPending = 15 - $i;
            $value = 'v' . $i;
            $transport->pushReadChunk(sprintf(
                "MSG dlv 2 \$JS.ACK.KV_cfg.HIST.%d.%d.%d.0.%d %d\r\n%s\r\n",
                $i,
                4 + $i,
                $i,
                $numPending,
                strlen($value),
                $value,
            ));
        }

        $entries = $future->await();

        // The replay completed with all fifteen revisions, in order, without a stall error.
        self::assertCount(15, $entries);
        self::assertSame(
            array_map(static fn(int $i): string => 'v' . $i, range(1, 15)),
            array_map(static fn(KeyValueEntry $e): ?string => $e->value, $entries),
        );
    }

    /**
     * The `bucket` alias is an explicit KV-bucket declaration, so it is translated to the backing
     * `KV_` stream name EVEN in the custom-subject_transforms pass-through branch (which otherwise
     * leaves the source verbatim for non-KV streams - nats.go has no such alias, so nothing else
     * may be touched: the caller's transforms pass through and no auto transform is attached).
     */
    public function testCreateSourceBucketAliasWithCustomTransformsStillKvPrefixesName(): void
    {
        $reply = '{"config":{"name":"KV_agg"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($reply), $reply),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $client->jetStream()->keyValue('agg')->create([
            'sources' => [[
                'bucket' => 'legacy',
                'subject_transforms' => [['src' => 'raw.>', 'dest' => '$KV.agg.>']],
            ]],
        ])->await();

        $create = $transport->writes[3];
        // The alias resolves to the backing stream name, the caller's transforms pass through verbatim.
        self::assertStringContainsString(
            '"sources":[{"subject_transforms":[{"src":"raw.>","dest":"$KV.agg.>"}],"name":"KV_legacy"}]',
            $create,
        );
        // No mandatory KV transform is auto-attached in the full-control branch, and the client-side
        // alias key never reaches the wire.
        self::assertStringNotContainsString('"src":"$KV.legacy.>"', $create);
        self::assertStringNotContainsString('"bucket":"legacy"', $create);
    }

    /**
     * A source whose name is ALREADY the backing `KV_` stream name must not be double-prefixed: the
     * bucket part is derived by stripping the prefix, so the mandatory ADR-57 transform re-subjects
     * from the ORIGIN bucket's `$KV.<src>.>` keyspace - not from a bogus `$KV.KV_<src>.>`.
     */
    public function testCreateSourceWithKvPrefixedNameIsNotDoublePrefixed(): void
    {
        $reply = '{"config":{"name":"KV_agg"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($reply), $reply),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $client->jetStream()->keyValue('agg')->create(['sources' => ['KV_events']])->await();

        $create = $transport->writes[3];
        self::assertStringContainsString(
            '"sources":[{"name":"KV_events","subject_transforms":[{"src":"$KV.events.>","dest":"$KV.agg.>"}]}]',
            $create,
        );
        self::assertStringNotContainsString('KV_KV_', $create, 'an already-prefixed source name must be used as-is');
    }

    /**
     * `domain` is a client-side shorthand FOR `external`, so an entry carrying both is ambiguous and
     * must be rejected locally (nats.go parity) - before anything is sent, so no half-built stream
     * create ever reaches the server.
     */
    public function testCreateRejectsMirrorWithBothDomainAndExternal(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, []);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        try {
            $client->jetStream()->keyValue('dst')->create([
                'mirror' => ['name' => 'src', 'domain' => 'HUB', 'external' => ['api' => '$JS.HUB.API']],
            ])->await();
            self::fail('a mirror with both domain and external must be rejected');
        } catch (JetStreamException $e) {
            self::assertSame('A KV mirror/source cannot set both domain and external', $e->getMessage());
        }

        // The rejection is client-side: no STREAM.CREATE request was published.
        self::assertStringNotContainsString('STREAM.CREATE', implode('', $transport->writes));
    }

    /**
     * A mirror entry with an EMPTY name resolves to no origin bucket, so the prefix re-resolution
     * must be a no-op: writes keep this handle's own `$KV.<bucket>.` prefix rather than forging a
     * broken `$KV..`-style origin prefix from the empty name.
     */
    public function testCreateMirrorWithEmptyNameLeavesPrefixesUnchanged(): void
    {
        $createReply = '{"config":{"name":"KV_dst"}}';
        $putAck = '{"stream":"KV_dst","seq":5}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createReply), $createReply),
            sprintf("MSG _INBOX.b 1 %d\r\n%s\r\n", strlen($putAck), $putAck),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $kv = $client->jetStream()->keyValue('dst');
        $kv->create(['mirror' => ['name' => '']])->await();
        $ack = $kv->put('theme', 'blue')->await();

        $writes = implode('', $transport->writes);
        // The write stays on this bucket's own prefix - no origin could be resolved.
        self::assertStringContainsString('PUB $KV.dst.theme ', $writes);
        self::assertStringNotContainsString('PUB $KV..theme', $writes);
        self::assertSame(5, $ack->seq);
    }

    /**
     * bind() sanity-checks the existing stream is KV-shaped before adopting it (nats.go ErrBadBucket
     * parity): a stream without `max_msgs_per_subject >= 1` is not a KV bucket, and attaching to it
     * would corrupt reads/writes - so bind() must fail loudly, naming the stream.
     */
    public function testBindRejectsStreamThatIsNotAKvBucket(): void
    {
        // STREAM.INFO of a plain (non-KV) stream: no max_msgs_per_subject in the config.
        $info = '{"config":{"name":"KV_cfg","mirror":{"name":"KV_src"}}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($info), $info),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        try {
            $client->jetStream()->keyValue('cfg')->bind()->await();
            self::fail('bind() must reject a stream that is not KV-shaped');
        } catch (JetStreamException $e) {
            self::assertSame('Stream "KV_cfg" is not a KV bucket (max_msgs_per_subject < 1)', $e->getMessage());
        }
    }

    /**
     * keys(): a delivery lacking a parseable $JS.ACK reply subject (a control / non-conformant
     * frame) must be SKIPPED - not thrown out of the shared dispatch loop (the #90 class) and not
     * enumerated as a key even when its subject looks like one. The frame uses a legitimate key
     * subject precisely so a mutant that collects it anyway is caught by the returned set.
     */
    public function testKeysToleratesDeliveryWithoutMetadataAndKeepsEnumerating(): void
    {
        $consumerReply = '{"stream_name":"KV_cfg","name":"KEYS","num_pending":2,'
            . '"config":{"deliver_subject":"_INBOX.KV.KEYS.x","ack_policy":"none",'
            . '"deliver_policy":"last_per_subject","headers_only":true}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($consumerReply), $consumerReply),
        ], [
            '_INBOX.KV.KEYS' => [
                // A metadata-less delivery (no $JS.ACK reply subject) on a real key subject.
                "MSG \$KV.cfg.ghost 2 2\r\nxx\r\n",
                // A well-formed delivery follows and completes the replay (num_pending token = 0).
                "MSG \$KV.cfg.real 2 \$JS.ACK.KV_cfg.KEYS.1.6.1.0.0 0\r\n\r\n",
            ],
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $keys = $client->jetStream()->keyValue('cfg')->keys()->await();

        // Only the well-formed delivery is enumerated; the metadata-less frame is skipped entirely.
        self::assertSame(['real'], $keys);
        self::assertStringContainsString("UNSUB 2\r\n", implode('', $transport->writes));
    }

    /**
     * #121 companion to testHistoryThrowsWhenDeadlineFiresBeforeCaughtUp: on a FULLY idle deliver
     * subscription (a live but silent socket, modelled by a blocking read) the bounded wait is
     * enforced by CANCELLING the in-flight socket read - the replay must surface the stall error
     * instead of hanging forever inside the read, and the cancelled read must not leak.
     */
    public function testHistoryStallsOnFullyIdleDeliverSubscriptionAndUnsubscribes(): void
    {
        // One revision pending, but the deliver subscription never receives anything at all.
        $createReply = '{"stream_name":"KV_cfg","name":"HIST","num_pending":1,"config":{"deliver_subject":"dlv","ack_policy":"none"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ], blockWhenEmpty: true);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createReply), $createReply),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000, pingIntervalSeconds: 0), $transport));
        $client->connect()->await();

        try {
            $client->jetStream()->keyValue('cfg')->history('theme', 0.05)->await();
            self::fail('a fully idle replay must surface the stall, not hang in the blocked read');
        } catch (JetStreamException $e) {
            self::assertStringStartsWith('Key history for "theme" stalled', $e->getMessage());
            self::assertStringContainsString('0.050 s', $e->getMessage());
            self::assertStringContainsString('collected 0 revision(s)', $e->getMessage());
        }

        // The deliver subscription (sid 2) is torn down on the throw path, and the blocked socket
        // read was actually cancelled (every started read resolved - nothing orphaned).
        self::assertStringContainsString("UNSUB 2\r\n", implode('', $transport->writes));
        self::assertGreaterThan(0, $transport->startedReads);
        self::assertSame($transport->startedReads, $transport->resolvedReads);

        // Closed here as well as at tearDown (#183), which joins the close and checks nothing is left running.
        $client->disconnect()->await();
    }

    /**
     * getAll() per-subject fan-out (a server without batched Direct Get): an error that is
     * neither 404 (missing key, skipped) nor 503 (Direct Get unavailable, leader fallback) must
     * propagate VERBATIM - code and description - and fail the enumeration.
     */
    public function testGetAllFanOutPropagatesNon404Non503DirectGetError(): void
    {
        $streamInfoPage1 = '{"config":{"name":"KV_cfg","subjects":["$KV.cfg.>"]},"state":{"messages":1,"bytes":32,"subjects":{"$KV.cfg.theme":1}}}';
        $streamInfoPage2 = '{"config":{"name":"KV_cfg"},"state":{"messages":1,"bytes":32,"subjects":{}}}';
        $errHdrs = "NATS/1.0 500 Internal Error\r\nStatus: 500\r\nDescription: kv direct get exploded\r\n\r\n";
        $eh = strlen($errHdrs);

        // A server without batched Direct Get (2.10): the batched multi_last request is answered 408 Empty Request
        // (ServerWithoutBatchedDirectGet below), so the per-subject fan-out runs (#272).
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.10.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($streamInfoPage1), $streamInfoPage1),
            sprintf("MSG _INBOX.p 2 %d\r\n%s\r\n", strlen($streamInfoPage2), $streamInfoPage2),
            sprintf("HMSG _INBOX.b 3 %d %d\r\n%s\r\n", $eh, $eh, $errHdrs),
        ]);
        ServerWithoutBatchedDirectGet::install($transport);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        try {
            $client->jetStream()->keyValue('cfg')->getAll()->await();
            self::fail('a non-404/503 Direct Get error must fail the enumeration');
        } catch (JetStreamException $e) {
            self::assertSame(500, $e->getCode());
            self::assertSame('kv direct get exploded', $e->getMessage());
        }

        $writes = implode('', $transport->writes);
        // The fan-out path was taken: a per-subject last_by_subj lookup, after the one batched multi_last request
        // the server answered as a server without batched Direct Get (#272).
        self::assertStringContainsString('"last_by_subj":"$KV.cfg.theme"', $writes);
        self::assertSame(1, substr_count($writes, '"multi_last"'));
    }

    /**
     * getAll() batched fast path: a batch REPLY frame whose stored subject is outside this bucket's
     * keyspace (a rogue/foreign record in the multi_last stream) must be dropped from the result,
     * not surfaced under a garbage key - mirroring the request-side candidate filtering.
     */
    public function testGetAllBatchedDropsReplyFramesOutsideBucketPrefix(): void
    {
        $streamInfoPage1 = '{"config":{"name":"KV_cfg","subjects":["$KV.cfg.>"]},"state":{"messages":1,"subjects":{"$KV.cfg.theme":1}}}';
        $streamInfoPage2 = '{"config":{"name":"KV_cfg"},"state":{"subjects":{}}}';
        // A frame on a FOREIGN subject precedes the real key's frame (which terminates the batch).
        $rogueHdrs = "NATS/1.0\r\nNats-Stream: KV_cfg\r\nNats-Subject: \$KV.other.rogue\r\nNats-Sequence: 7\r\nNats-Num-Pending: 1\r\n\r\n";
        $themeHdrs = "NATS/1.0\r\nNats-Stream: KV_cfg\r\nNats-Subject: \$KV.cfg.theme\r\nNats-Sequence: 8\r\nNats-Num-Pending: 0\r\n\r\n";
        $rogueBody = 'zzz';
        $themeBody = 'dark';
        $rh = strlen($rogueHdrs);
        $rt = $rh + strlen($rogueBody);
        $th = strlen($themeHdrs);
        $tt = $th + strlen($themeBody);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($streamInfoPage1), $streamInfoPage1),
            sprintf("MSG _INBOX.p 2 %d\r\n%s\r\n", strlen($streamInfoPage2), $streamInfoPage2),
        ], [
            '_INBOX.JS.DGET' => [
                sprintf("HMSG \$KV.other.rogue 2 %d %d\r\n%s%s\r\n", $rh, $rt, $rogueHdrs, $rogueBody),
                sprintf("HMSG \$KV.cfg.theme 2 %d %d\r\n%s%s\r\n", $th, $tt, $themeHdrs, $themeBody),
            ],
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $all = $client->jetStream()->keyValue('cfg')->getAll()->await();

        // Only the in-prefix record maps to a key; the rogue frame contributes nothing.
        self::assertSame(['theme' => 'dark'], $all);
        self::assertStringContainsString('"multi_last":["$KV.cfg.theme"]', implode('', $transport->writes));
    }

    /**
     * KeyWatchOptions rejects a non-positive idleHeartbeat at construction: a zero/negative interval
     * could never drive the missed-heartbeat watchdog and would otherwise be sent to the server as a
     * nonsense consumer config.
     */
    public function testWatchOptionsRejectNonPositiveIdleHeartbeat(): void
    {
        try {
            new KeyWatchOptions(idleHeartbeat: 0);
            self::fail('idleHeartbeat: 0 must be rejected');
        } catch (\InvalidArgumentException $e) {
            self::assertSame('idleHeartbeat must be a positive integer (nanoseconds)', $e->getMessage());
        }

        $this->expectException(\InvalidArgumentException::class);
        new KeyWatchOptions(idleHeartbeat: -1);
    }

    /**
     * A caller-provided `mirror_direct: false` must survive the mirror default (`??=` assigns only
     * when the caller left it unset): a bucket admin may deliberately keep origin DIRECT.GET traffic
     * off a mirror. Overwriting it with the default (plain `=`) would silently re-enable it.
     */
    public function testCreateMirrorRespectsExplicitMirrorDirectFalse(): void
    {
        $reply = '{"config":{"name":"KV_dst"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($reply), $reply),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $client->jetStream()->keyValue('dst')->create(['mirror' => 'src', 'mirror_direct' => false])->await();

        $create = $transport->writes[3];
        self::assertStringContainsString('"mirror_direct":false', $create, 'an explicit mirror_direct:false must not be overridden by the mirror default');
        self::assertStringNotContainsString('"mirror_direct":true', $create);
    }

    /**
     * The ADR-57 transform-skip rule is EXTERNAL-only: a same-domain (non-external) source of the
     * SAME bucket name still gets the mandatory transform. Only an external source whose bucket name
     * matches this bucket already has matching subjects (nats.go rule).
     */
    public function testCreateSameBucketSourceWithoutExternalStillGetsTransform(): void
    {
        $reply = '{"config":{"name":"KV_agg"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($reply), $reply),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $client->jetStream()->keyValue('agg')->create(['sources' => [['name' => 'KV_agg']]])->await();

        self::assertStringContainsString(
            '"sources":[{"name":"KV_agg","subject_transforms":[{"src":"$KV.agg.>","dest":"$KV.agg.>"}]}]',
            $transport->writes[3],
            'the transform is skipped ONLY for an external same-bucket source; a local one keeps it',
        );
    }

    /**
     * The two halves of the external-same-bucket skip rule, pinned on the wire in one create: an
     * EXTERNAL source of the SAME bucket name carries NO transform (its subjects already match),
     * while an external source of a DIFFERENT bucket keeps the mandatory transform.
     */
    public function testCreateExternalSourcesSkipTransformOnlyForSameBucketName(): void
    {
        $reply = '{"config":{"name":"KV_agg"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($reply), $reply),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $client->jetStream()->keyValue('agg')->create(['sources' => [
            ['name' => 'KV_agg', 'external' => ['api' => '$JS.HUB.API']],
            ['name' => 'KV_b1', 'external' => ['api' => '$JS.HUB.API']],
        ]])->await();

        self::assertStringContainsString(
            '"sources":[{"name":"KV_agg","external":{"api":"$JS.HUB.API"}},'
            . '{"name":"KV_b1","external":{"api":"$JS.HUB.API"},'
            . '"subject_transforms":[{"src":"$KV.b1.>","dest":"$KV.agg.>"}]}]',
            $transport->writes[3],
            'external same-bucket: no transform; external different-bucket: mandatory transform',
        );
    }

    /**
     * A numeric `bucket` source alias (JSON/user data is loosely typed) must be stringified BEFORE
     * the same-bucket comparison: on a bucket literally named "42", an external source aliasing
     * bucket 42 IS the same bucket, so the transform-skip rule applies. Without the cast the strict
     * int-vs-string comparison would silently attach a transform the rule forbids.
     */
    public function testCreateExternalSourceNumericBucketAliasComparesAsString(): void
    {
        $reply = '{"config":{"name":"KV_42"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($reply), $reply),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $client->jetStream()->keyValue('42')->create(['sources' => [
            ['bucket' => 42, 'external' => ['api' => '$JS.HUB.API']],
        ]])->await();

        self::assertStringContainsString(
            '"sources":[{"external":{"api":"$JS.HUB.API"},"name":"KV_42"}]',
            $transport->writes[3],
            'a numeric alias of THIS bucket is the same bucket: external same-bucket sources carry no transform',
        );
        self::assertStringNotContainsString('"subject_transforms"', $transport->writes[3]);
    }

    /**
     * A numeric source `name` (loosely typed input) is stringified before the KV_ prefix check, so
     * it resolves like the equivalent string name instead of crashing the prefix parse.
     */
    public function testCreateSourceNumericNameIsStringifiedBeforePrefixCheck(): void
    {
        $reply = '{"config":{"name":"KV_agg"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($reply), $reply),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $client->jetStream()->keyValue('agg')->create(['sources' => [['name' => 42]]])->await();

        self::assertStringContainsString(
            '"sources":[{"name":"KV_42","subject_transforms":[{"src":"$KV.42.>","dest":"$KV.agg.>"}]}]',
            $transport->writes[3],
            'a numeric source name must resolve exactly like its string form',
        );
    }

    /**
     * Sources with a `filter_subject` that would get the client's transform on a handle of bucket `app`, and the
     * source's stream.
     *
     * @return iterable<string, array{array<string,mixed>, string}>
     */
    public static function filteredSourcesThatGetTheClientsTransform(): iterable
    {
        $filter = ['filter_subject' => '$KV.cfg.web.>'];

        yield 'bucket' => [['bucket' => 'cfg'] + $filter, 'KV_cfg'];
        yield 'name without KV_' => [['name' => 'cfg'] + $filter, 'KV_cfg'];
        yield 'name with KV_' => [['name' => 'KV_cfg'] + $filter, 'KV_cfg'];
        yield 'an empty subject_transforms list' => [['bucket' => 'cfg', 'subject_transforms' => []] + $filter, 'KV_cfg'];
        yield 'another bucket of another domain' => [['bucket' => 'cfg', 'domain' => 'hub'] + $filter, 'KV_cfg'];
        yield 'its own bucket name without a domain' => [['bucket' => 'app', 'filter_subject' => '$KV.app.web.>'], 'KV_app'];
    }

    /**
     * The server takes subject transforms or one `filter_subject` for a source, never both (err_code 10144), and
     * nats-server 2.10 and 2.11 skip that check for a source in another domain and make a bucket that stays empty.
     * So each method that sends `sources` refuses such a source before any request (#441).
     *
     * @param array<string,mixed> $source
     */
    #[DataProvider('filteredSourcesThatGetTheClientsTransform')]
    public function testASourceThatGetsTheClientsTransformRefusesAFilterSubject(array $source, string $stream): void
    {
        $message = 'A KV source cannot set filter_subject (source ' . $stream . '): the client adds a subject transform'
            . ' to it, and the server takes one or the other. Use subject_transforms instead, with a dest that starts'
            . ' with "$KV.app."';

        foreach (['create', 'updateBucket', 'createOrUpdateBucket'] as $method) {
            $bucket = $this->bucketAnswering([], 'app');

            try {
                $bucket['kv']->$method(['sources' => [$source]])->await();
                self::fail($method . '() accepted a source with a filter_subject');
            } catch (JetStreamException $e) {
                self::assertSame($message, $e->getMessage(), $method . '()');
                self::assertNull($e->getErrCode(), $method . '()');
            }

            self::assertStringNotContainsString('$JS.API.', implode('', $bucket['transport']->writes), $method . '()');
        }
    }

    /**
     * Sources with a `filter_subject` that the client sends, on a handle of bucket `app`, and each one as sent.
     *
     * @return iterable<string, array{array<string,mixed>, array<string,mixed>}>
     */
    public static function filteredSourcesThatAreSent(): iterable
    {
        $clients = ['subject_transforms' => [['src' => '$KV.cfg.>', 'dest' => '$KV.app.>']]];
        $own = ['subject_transforms' => [['src' => '$KV.cfg.web.>', 'dest' => '$KV.app.web.>']]];
        $filter = ['filter_subject' => '$KV.cfg.web.>'];

        yield 'its own bucket name in another domain' => [
            ['bucket' => 'app', 'domain' => 'hub', 'filter_subject' => '$KV.app.web.>'],
            ['name' => 'KV_app', 'external' => ['api' => '$JS.hub.API'], 'filter_subject' => '$KV.app.web.>'],
        ];
        yield 'an empty filter_subject' => [
            ['bucket' => 'cfg', 'filter_subject' => ''],
            ['name' => 'KV_cfg', 'filter_subject' => ''] + $clients,
        ];
        yield 'a null filter_subject' => [
            ['bucket' => 'cfg', 'filter_subject' => null],
            ['name' => 'KV_cfg', 'filter_subject' => null] + $clients,
        ];
        yield "beside the caller's own transforms" => [
            ['bucket' => 'cfg'] + $filter + $own,
            ['name' => 'KV_cfg'] + $filter + $own,
        ];
    }

    /**
     * A `filter_subject` goes out as given where the client attaches no transform, for a source in another domain with
     * this bucket's own name and beside the caller's own transforms, and an empty or null one still gets the client's
     * transform (#441).
     *
     * @param array<string,mixed> $source
     * @param array<string,mixed> $sent
     */
    #[DataProvider('filteredSourcesThatAreSent')]
    public function testAFilterSubjectTheClientDoesNotRefuseIsSentAsGiven(array $source, array $sent): void
    {
        $bucket = $this->bucketAnswering(['{"config":{"name":"KV_app"}}'], 'app');
        $bucket['kv']->create(['sources' => [$source]])->await();

        $configs = self::streamCreateConfigs($bucket['transport']);
        self::assertCount(1, $configs);
        $sources = $configs[0]['sources'] ?? null;
        self::assertIsArray($sources);
        self::assertCount(1, $sources);
        self::assertIsArray($sources[0]);
        /** @var array<string,mixed> $written */
        $written = $sources[0];
        self::assertSame(self::sortedByKey($sent), self::sortedByKey($written));
    }

    /**
     * A numeric mirror `name` is stringified before the KV_ prefix check too (the mirror twin of the
     * source-name rule above).
     */
    public function testCreateMirrorNumericNameIsStringifiedBeforePrefixCheck(): void
    {
        $reply = '{"config":{"name":"KV_dst"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($reply), $reply),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $client->jetStream()->keyValue('dst')->create(['mirror' => ['name' => 42]])->await();

        self::assertStringContainsString('"mirror":{"name":"KV_42"}', $transport->writes[3]);
    }

    /**
     * bind() against a STREAM.INFO whose mirror name arrives as a JSON number (a malformed but
     * decodable reply) must still resolve the write-through prefix from its string form instead of
     * crashing the prefix parse - streams may legally carry numeric names.
     */
    public function testBindResolvesPrefixesFromNumericMirrorName(): void
    {
        $info = '{"config":{"name":"KV_dst","max_msgs_per_subject":1,"mirror":{"name":314}}}';
        $putAck = '{"stream":"KV_314","seq":1}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($info), $info),
            sprintf("MSG _INBOX.b 1 %d\r\n%s\r\n", strlen($putAck), $putAck),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $kv = $client->jetStream()->keyValue('dst')->bind()->await();
        $kv->put('theme', 'blue')->await();

        self::assertStringContainsString('PUB $KV.314.theme ', implode('', $transport->writes));
    }

    /**
     * An EMPTY external api string on a mirror is "no external at all": the handle keeps
     * same-domain semantics - writes go through to the origin's own subject (no api prefix glued
     * on), and reads ask the mirror's stream for the origin's subject, as for any mirror without a
     * transform to its own prefix (#435).
     */
    public function testCreateMirrorEmptyExternalApiTreatedAsSameDomain(): void
    {
        $createReply = '{"config":{"name":"KV_dst"}}';
        $putAck = '{"stream":"KV_src","seq":1}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createReply), $createReply),
            sprintf("MSG _INBOX.b 1 %d\r\n%s\r\n", strlen($putAck), $putAck),
            $this->kvDirectReply('$KV.src.theme', 'blue', 1, 1),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $kv = $client->jetStream()->keyValue('dst');
        $kv->create(['mirror' => ['name' => 'src', 'external' => ['api' => '']]])->await();
        $kv->put('theme', 'blue')->await();
        $kv->get('theme')->await();

        $writes = implode('', $transport->writes);
        self::assertStringContainsString('PUB $KV.src.theme ', $writes, 'writes go through to the origin WITHOUT an api prefix');
        self::assertStringContainsString('"last_by_subj":"$KV.src.theme"', $writes, 'reads use the origin\'s subject, where the mirror stores the record');
    }

    /**
     * A trailing dot on the external api is trimmed before the write prefix is assembled - without
     * the rtrim every write would target `<api>..$KV.<origin>.<key>`, an empty-token subject no
     * server routes.
     */
    public function testCreateMirrorExternalApiTrailingDotIsTrimmed(): void
    {
        $createReply = '{"config":{"name":"KV_dst"}}';
        $putAck = '{"stream":"KV_src","seq":1}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createReply), $createReply),
            sprintf("MSG _INBOX.b 1 %d\r\n%s\r\n", strlen($putAck), $putAck),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $kv = $client->jetStream()->keyValue('dst');
        $kv->create(['mirror' => ['name' => 'src', 'external' => ['api' => '$JS.HUB.API.']]])->await();
        $kv->put('theme', 'blue')->await();

        $writes = implode('', $transport->writes);
        self::assertStringContainsString('PUB $JS.HUB.API.$KV.src.theme ', $writes);
        self::assertStringNotContainsString('API..$KV', $writes, 'the trailing dot must be trimmed, not doubled into an empty token');
    }

    /**
     * The KV-shape gate boundary: max_msgs_per_subject EXACTLY 0 is rejected with the full
     * diagnostic, while EXACTLY 1 (the smallest KV-shaped value) binds fine.
     */
    public function testBindKvShapeGateBoundaryZeroRejectedOneAccepted(): void
    {
        $zeroInfo = '{"config":{"name":"KV_cfg","max_msgs_per_subject":0}}';
        $oneInfo = '{"config":{"name":"KV_cfg","max_msgs_per_subject":1}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($zeroInfo), $zeroInfo),
            sprintf("MSG _INBOX.b 1 %d\r\n%s\r\n", strlen($oneInfo), $oneInfo),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $kv = $client->jetStream()->keyValue('cfg');
        try {
            $kv->bind()->await();
            self::fail('max_msgs_per_subject 0 must be rejected as not KV-shaped');
        } catch (JetStreamException $e) {
            self::assertSame('Stream "KV_cfg" is not a KV bucket (max_msgs_per_subject < 1)', $e->getMessage());
        }

        self::assertSame($kv, $kv->bind()->await(), 'max_msgs_per_subject 1 is the smallest KV-shaped value and must bind');
    }

    /**
     * The leader STREAM.MSG.GET fallback tolerates loosely typed message fields: a numeric `data`
     * (its digits are a decodable base64 alphabet string) and numeric `hdrs` (decodes to bytes that
     * are not a NATS/1.0 block -> no headers) must produce the decoded value with the default PUT
     * operation instead of crashing the decode.
     */
    public function testGetFallbackToleratesNumericDataAndHdrsFields(): void
    {
        $envelope = '{"message":{"subject":"$KV.cfg.theme","seq":7,"data":1234,"hdrs":1010}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            $this->kvDirectStatus(1, 503, 'No Responders'),                          // Direct Get -> 503
            sprintf("MSG _INBOX.y 2 %d\r\n%s\r\n", strlen($envelope), $envelope),    // STREAM.MSG.GET fallback
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $entry = $client->jetStream()->keyValue('cfg')->get('theme')->await();

        self::assertNotNull($entry);
        self::assertSame(base64_decode('1234', true), $entry->value, 'numeric data must decode via its string form');
        self::assertSame('PUT', $entry->operation, 'non-header hdrs bytes decode to no headers -> default PUT');
        self::assertSame(7, $entry->revision);
    }

    /**
     * getAll() batched fast path: an error that is NOT 503 (stream-lacks-Direct-Get) must fail the
     * enumeration verbatim - falling through to the fan-out would retry against a server that just
     * reported a real failure and mask it.
     */
    public function testGetAllBatchedNonUnavailableErrorFailsEnumeration(): void
    {
        $subjectsReply = '{"state":{"subjects":{"$KV.cfg.theme":1}}}';
        $emptyPage = '{"state":{"subjects":{}}}';
        $errHdrs = "NATS/1.0 500 Internal Error\r\nStatus: 500\r\nDescription: direct get batch exploded\r\n\r\n";

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $transport->enqueueOnWriteContaining = [
            'SUB _INBOX.JS.DGET' => [
                sprintf("HMSG _INBOX.JS.DGET.x 2 %d %d\r\n%s\r\n", strlen($errHdrs), strlen($errHdrs), $errHdrs),
            ],
        ];
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($subjectsReply), $subjectsReply),
            sprintf("MSG _INBOX.b 1 %d\r\n%s\r\n", strlen($emptyPage), $emptyPage),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 300), $transport));
        $client->connect()->await();

        try {
            $client->jetStream()->keyValue('cfg')->getAll()->await();
            self::fail('a non-503 batched Direct Get error must fail getAll()');
        } catch (JetStreamException $e) {
            self::assertSame(500, $e->getCode());
            self::assertSame('direct get batch exploded', $e->getMessage());
        }

        // No fallback was attempted after the hard failure.
        self::assertStringNotContainsString('"last_by_subj"', implode('', $transport->writes));
    }

    /**
     * getAll() per-subject fan-out: when the per-key Direct Get answers 503 and the leader
     * STREAM.MSG.GET fallback reports 404 (no record), the key is simply OMITTED - a null fallback
     * entry must be handled null-safely, not dereferenced.
     */
    public function testGetAllFanOutLeaderFallback404OmitsKey(): void
    {
        $subjectsReply = '{"state":{"subjects":{"$KV.cfg.gone":1}}}';
        $emptyPage = '{"state":{"subjects":{}}}';
        $missing = '{"error":{"code":404,"description":"no message found"}}';

        $transport = new FakeTransport([
            // 2.10 server: no batched Direct Get, the fan-out runs directly.
            'INFO {"server_id":"S1","server_name":"n1","version":"2.10.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($subjectsReply), $subjectsReply),
            sprintf("MSG _INBOX.b 1 %d\r\n%s\r\n", strlen($emptyPage), $emptyPage),
            $this->kvDirectStatus(1, 503, 'No Responders'),                          // per-key Direct Get -> 503
            sprintf("MSG _INBOX.c 1 %d\r\n%s\r\n", strlen($missing), $missing),      // leader fallback -> 404
        ]);
        ServerWithoutBatchedDirectGet::install($transport);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        // The null fallback entry must be handled NULL-SAFELY: escalate any PHP warning (e.g.
        // "Attempt to read property on null" from a non-null-safe dereference) to a failure -
        // PHP 8 only warns on a null property read, so the result alone cannot pin the contract.
        set_error_handler(static function (int $errno, string $errstr): bool {
            throw new \ErrorException($errstr, 0, $errno);
        }, E_WARNING);
        try {
            $all = $client->jetStream()->keyValue('cfg')->getAll()->await();
        } finally {
            restore_error_handler();
        }

        self::assertSame([], $all, 'a key whose leader fallback 404s is omitted, not dereferenced');
    }

    /**
     * history() with revisions arriving only DURING the bounded wait loop (not during the
     * subscribe) still completes: the stall clock measures REAL elapsed nanoseconds against the
     * caller's bound, so a healthy replay that keeps arriving is never failed.
     */
    public function testHistoryCompletesWhenRevisionsArriveDuringTheWaitLoop(): void
    {
        $createReply = '{"stream_name":"KV_cfg","name":"HIST","num_pending":1,"config":{"deliver_subject":"dlv","ack_policy":"none"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createReply), $createReply),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        // The lone revision lands only after ~50 ms, well inside the replay's wait loop.
        EventLoop::delay(0.05, static function () use ($transport): void {
            $transport->pushReadChunk("MSG \$KV.cfg.theme 2 \$JS.ACK.KV_cfg.HIST.1.5.1.0.0 4\r\nblue\r\n");
        });

        $entries = $client->jetStream()->keyValue('cfg')->history('theme')->await();

        self::assertCount(1, $entries);
        self::assertSame('blue', $entries[0]->value);
        self::assertSame('PUT', $entries[0]->operation);
        self::assertSame(5, $entries[0]->revision);
    }

    /**
     * keys() twin of the mid-loop arrival test above: a headers-only record landing only during the
     * wait loop is still enumerated and the replay completes within the (real-time) progress bound.
     */
    public function testKeysCompleteWhenRecordsArriveDuringTheWaitLoop(): void
    {
        $consumerReply = '{"stream_name":"KV_cfg","name":"KEYS","num_pending":1,'
            . '"config":{"deliver_subject":"_INBOX.KV.KEYS.x","ack_policy":"none",'
            . '"deliver_policy":"last_per_subject","headers_only":true}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($consumerReply), $consumerReply),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        EventLoop::delay(0.05, static function () use ($transport): void {
            $transport->pushReadChunk("MSG \$KV.cfg.alpha 2 \$JS.ACK.KV_cfg.KEYS.1.6.1.0.0 0\r\n\r\n");
        });

        self::assertSame(['alpha'], $client->jetStream()->keyValue('cfg')->keys()->await());
        self::assertStringContainsString("UNSUB 2\r\n", implode('', $transport->writes));
    }

    /**
     * The other half of the failed-create rule (issues/3rd-round): prefixes the server DID confirm
     * (via an earlier successful mirror create) must SURVIVE a later failed create() - the reset is
     * atomic with the re-apply AFTER the successful await, so a rejected re-create cannot blind a
     * working mirror handle (reads at the wrong subjects, writes into a stream that ingests
     * nothing). Complements testFailedMirrorCreateLeavesHandleOnPlainBucketSubjects, which pins the
     * fresh-handle side. Both forms of the re-create (no `subjects` key, then `"subjects":[]`, #401)
     * are refused, and the lookup create() makes after the 10058 (#394) finds a bucket without a
     * description and with a duplicate window of its own (#399), so no correction applies and the
     * 10058 is the call's answer.
     */
    public function testFailedRecreateKeepsConfirmedMirrorPrefixes(): void
    {
        $createReply = '{"config":{"name":"KV_dst"}}';
        $createError = '{"error":{"code":400,"err_code":10058,"description":"stream name already in use with a different configuration"}}';
        $putAck = '{"stream":"KV_src","seq":3}';
        $noDescription = '{"config":{"name":"KV_dst","duplicate_window":120000000000}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxServer($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createReply), $createReply),    // create #1 -> confirmed
            sprintf("MSG _INBOX.b 1 %d\r\n%s\r\n", strlen($createError), $createError),    // create #2 -> rejected
            sprintf("MSG _INBOX.b 1 %d\r\n%s\r\n", strlen($createError), $createError),    // create #2 with [] -> rejected (#401)
            sprintf("MSG _INBOX.i 1 %d\r\n%s\r\n", strlen($noDescription), $noDescription), // STREAM.INFO: no description (#394)
            sprintf("MSG _INBOX.c 1 %d\r\n%s\r\n", strlen($putAck), $putAck),              // put ack
            $this->kvDirectReply('$KV.src.cache', 'warm', 3, 1),                           // Direct Get
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $kv = $client->jetStream()->keyValue('dst');

        // The mirror is confirmed server-side: the handle fronts it.
        $kv->create(['mirror' => ['bucket' => 'src', 'domain' => 'HUB']])->await();

        // A later ensure/reconcile re-create is rejected - the handle must keep the CONFIRMED routing.
        try {
            $kv->create(['mirror' => ['bucket' => 'src', 'domain' => 'HUB']])->await();
            self::fail('the rejected re-create must surface as an error');
        } catch (JetStreamException $e) {
            self::assertStringContainsString('already in use', $e->getMessage());
        }

        $kv->put('cache', 'warm')->await();
        $entry = $kv->get('cache')->await();

        self::assertNotNull($entry);
        self::assertSame('warm', $entry->value);

        $writes = implode('', $transport->writes);
        // Writes still cross domains through the external API prefix to the origin subject.
        self::assertStringContainsString('PUB $JS.HUB.API.$KV.src.cache ', $writes);
        self::assertStringNotContainsString('PUB $KV.dst.cache', $writes, 'a failed re-create must not strand writes on the plain bucket subject');
        // Reads still hit the LOCAL mirror stream under the ORIGIN's subject.
        self::assertStringContainsString('"last_by_subj":"$KV.src.cache"', $writes);
        self::assertStringNotContainsString('"last_by_subj":"$KV.dst.cache"', $writes);
    }

    // ─── createKey() reads from the leader, and by Direct Get when that is refused (#434) ─────

    private const NO_MESSAGE = '{"error":{"code":404,"err_code":10037,"description":"no message found"}}';

    private const WRONG_LAST_SEQUENCE_5 = '{"error":{"code":400,"err_code":10071,"description":"wrong last sequence: 5"}}';

    private const CREATED_AT_6 = '{"stream":"KV_cfg","seq":6,"duplicate":false}';

    /**
     * A handle of the bucket `cfg` whose requests are answered by their kind: "direct" (Direct Get), "leader"
     * (STREAM.MSG.GET) and "write", each from a queue of its own. The last answer of a queue stands for every later
     * request of that kind, and a null answer or a kind without a queue gets none. An answer is a frame for the reply
     * inbox, or an -ERR. $log gets the kind of each request, a write with the sequence it expects.
     *
     * @param array<string,list<string|null>> $answers
     * @param list<string> $log
     */
    private function bucketAnsweringByKind(array $answers, array &$log): KeyValueBucket
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $base = null;

        $transport->onWrite = static function (string $bytes) use (&$answers, &$log, &$base): array {
            $head = explode(' ', (string) strtok($bytes, "\r\n"));
            if ($head[0] === 'SUB' && str_ends_with($head[1] ?? '', '.*')) {
                $base = substr($head[1], 0, -1);

                return [];
            }

            $replyTo = $head[2] ?? '';
            if ($base === null || !str_starts_with($replyTo, $base)) {
                return [];
            }

            $kind = match ($head[1] ?? '') {
                '$JS.API.DIRECT.GET.KV_cfg' => 'direct',
                '$JS.API.STREAM.MSG.GET.KV_cfg' => 'leader',
                '$KV.cfg.theme' => 'write',
                default => self::fail('unexpected request: ' . ($head[1] ?? '')),
            };
            $log[] = $kind === 'write' && preg_match('/Nats-Expected-Last-Subject-Sequence:(\d+)/', $bytes, $expected) === 1
                ? 'write over ' . $expected[1]
                : $kind;

            $queue = $answers[$kind] ?? [null];
            $answer = $queue[0];
            if (count($queue) > 1) {
                array_shift($answers[$kind]);
            }

            if ($answer === null) {
                return [];
            }

            return [str_starts_with($answer, '-ERR') ? $answer : self::rewriteReplyFrame($answer, $replyTo, 1)];
        };

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 300), $transport));
        $client->connect()->await();

        return $client->jetStream()->keyValue('cfg');
    }

    /** The STREAM.MSG.GET reply for the key's record at $sequence: a value, or a marker of $operation. */
    private static function leaderReply(int $sequence, string $value, ?string $operation = null): string
    {
        $message = ['subject' => '$KV.cfg.theme', 'seq' => $sequence, 'data' => base64_encode($value)];
        if ($operation !== null) {
            $message['hdrs'] = base64_encode("NATS/1.0\r\nKV-Operation: {$operation}\r\n\r\n");
        }

        return self::apiReply(json_encode(['message' => $message], JSON_THROW_ON_ERROR));
    }

    public function testCreateKeyOverADeleteMarkerReadsItFromTheLeader(): void
    {
        $log = [];
        $kv = $this->bucketAnsweringByKind([
            'write' => [self::apiReply(self::WRONG_LAST_SEQUENCE_5), self::apiReply(self::CREATED_AT_6)],
            'leader' => [self::leaderReply(5, '', 'DEL')],
        ], $log);

        self::assertSame(6, $kv->createKey('theme', 'blue')->await()->seq);

        self::assertSame(['write over 0', 'leader', 'write over 5'], $log);
    }

    /**
     * A replica that is behind still has the marker of an earlier delete: the write expects the sequence of the marker
     * the leader has.
     */
    public function testCreateKeyExpectsTheLeadersMarkerWhileDirectGetHasAnOlderOne(): void
    {
        $log = [];
        $kv = $this->bucketAnsweringByKind([
            'write' => [self::apiReply(self::WRONG_LAST_SEQUENCE_5), self::apiReply(self::CREATED_AT_6)],
            'leader' => [self::leaderReply(5, '', 'DEL')],
            'direct' => [$this->kvDirectReply('$KV.cfg.theme', '', 3, 1, 'DEL')],
        ], $log);

        $kv->createKey('theme', 'blue')->await();

        self::assertSame(['write over 0', 'leader', 'write over 5'], $log);
    }

    /**
     * @return iterable<string, array{string, bool}> a refused read of the leader, and whether Direct Get finds a live
     *         value
     */
    public static function refusedLeaderReadsOfAKey(): iterable
    {
        $refusals = [
            '-ERR' => "-ERR 'Permissions Violation for Publish to \"\$JS.API.STREAM.MSG.GET.KV_cfg\"'\r\n",
            '503' => "HMSG _INBOX.x 1 16 16\r\nNATS/1.0 503\r\n\r\n\r\n",
        ];
        foreach ($refusals as $form => $refusal) {
            yield $form . ', a delete marker' => [$refusal, false];
            yield $form . ', a live value' => [$refusal, true];
        }
    }

    /**
     * A user who may not ask the leader creates a key as before: Direct Get answers, with either outcome.
     */
    #[DataProvider('refusedLeaderReadsOfAKey')]
    public function testCreateKeyReadsWithDirectGetWhenTheLeaderRefuses(string $refusal, bool $live): void
    {
        $log = [];
        $kv = $this->bucketAnsweringByKind([
            'write' => [self::apiReply(self::WRONG_LAST_SEQUENCE_5), self::apiReply(self::CREATED_AT_6)],
            'leader' => [$refusal],
            'direct' => [$live
                ? $this->kvDirectReply('$KV.cfg.theme', 'green', 5, 1)
                : $this->kvDirectReply('$KV.cfg.theme', '', 5, 1, 'DEL')],
        ], $log);

        try {
            $outcome = 'created at ' . $kv->createKey('theme', 'blue')->await()->seq;
        } catch (JetStreamException $e) {
            $outcome = $e->getMessage();
        }

        self::assertSame($live ? 'Key already exists: theme' : 'created at 6', $outcome);
        self::assertSame(['write over 0', 'leader', 'direct', ...($live ? [] : ['write over 5'])], $log);
    }

    /** @return iterable<string, array{string|null, class-string<\Throwable>}> a failed read that is no refusal */
    public static function otherFailuresOfALeaderReadOfAKey(): iterable
    {
        yield 'an API error' => ['{"error":{"code":500,"err_code":10000,"description":"internal error"}}', JetStreamException::class];
        yield 'no stream' => ['{"error":{"code":404,"err_code":10059,"description":"stream not found"}}', JetStreamException::class];
        yield 'no answer' => [null, TimeoutException::class];
    }

    /**
     * @param class-string<\Throwable> $exception
     */
    #[DataProvider('otherFailuresOfALeaderReadOfAKey')]
    public function testCreateKeyThrowsAnyOtherFailureOfTheLeaderReadWithoutADirectGet(?string $answer, string $exception): void
    {
        $log = [];
        $kv = $this->bucketAnsweringByKind([
            'write' => [self::apiReply(self::WRONG_LAST_SEQUENCE_5), self::apiReply(self::CREATED_AT_6)],
            'leader' => [$answer === null ? null : self::apiReply($answer)],
            'direct' => [$this->kvDirectReply('$KV.cfg.theme', '', 5, 1, 'DEL')],
        ], $log);

        try {
            $kv->createKey('theme', 'blue')->await();
            self::fail('Expected ' . $exception);
        } catch (JetStreamException|TimeoutException $e) {
            self::assertInstanceOf($exception, $e);
        }

        self::assertSame(['write over 0', 'leader'], $log);
    }
}
