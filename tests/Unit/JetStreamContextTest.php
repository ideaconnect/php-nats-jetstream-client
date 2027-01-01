<?php

declare(strict_types=1);

namespace IDCT\NATS\Tests\Unit;

use Amp\CancelledException;
use Amp\DeferredCancellation;
use Amp\Future;
use Amp\TimeoutCancellation;
use DateTimeImmutable;
use DateTimeZone;
use IDCT\NATS\Connection\Enum\ConnectionState;
use IDCT\NATS\Connection\Enum\SlowConsumerPolicy;
use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;
use IDCT\NATS\Core\NatsHeaders;
use IDCT\NATS\Core\NatsMessage;
use IDCT\NATS\Exception\JetStreamException;
use IDCT\NATS\Exception\NatsException;
use IDCT\NATS\Exception\TimeoutException;
use IDCT\NATS\Exception\UnsupportedFeatureException;
use IDCT\NATS\JetStream\Configuration\ConsumerConfiguration;
use IDCT\NATS\JetStream\Configuration\StreamConfiguration;
use IDCT\NATS\JetStream\Configuration\StreamSource;
use IDCT\NATS\JetStream\Consumers\PullConsumerIterator;
use IDCT\NATS\JetStream\HeartbeatWatchdogState;
use IDCT\NATS\JetStream\JetStreamContext;
use IDCT\NATS\JetStream\KeyValue\KeyValueBucket;
use IDCT\NATS\JetStream\Models\StreamInfo;
use IDCT\NATS\JetStream\Schedule;
use IDCT\NATS\Tests\Support\DispatchesByHand;
use IDCT\NATS\Tests\Support\FakeTransport;
use IDCT\NATS\Tests\Support\OrderedRecreateServer;
use IDCT\NATS\Tests\Support\OwnsTestResources;
use IDCT\NATS\Tests\Support\ReconnectingTransport;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Revolt\EventLoop;
use Revolt\EventLoop\CallbackType;

use function Amp\async;
use function Amp\delay;

final class JetStreamContextTest extends TestCase
{
    use DispatchesByHand;
    use OwnsTestResources;

    private const INFO_2_12 = 'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n";

    /** Idle heartbeat of the busy-handler tests (#454): the watchdog fires after two intervals of silence. */
    private const BUSY_HEARTBEAT_NS = 50_000_000;

    /** A handler call of six intervals: far past the miss threshold. */
    private const BUSY_HANDLER_S = 0.3;

    /**
     * Every client a test makes is registered as it is constructed (#183), and closed and checked here; what is left
     * of the test's own repeat timers then are the heartbeat watchdogs (#113) of its subscriptions, which would cancel
     * themselves only at their next tick, cancelled by the ids recorded since setUp(). The class used to cancel every
     * callback on the loop, before and after each test, which hid the clients it left Open.
     */
    protected function tearDown(): void
    {
        $this->releaseOwnedResourcesAndTheirWatchdogs();
    }

    /** The scope is made first, so that it knows the callbacks registered before the test (see countRepeatTimers()). */
    protected function setUp(): void
    {
        $this->resources();
    }

    /**
     * Counts the EventLoop repeat timers the test registered and that are still registered (the watchdog is one), by
     * the ids recorded since setUp(): what earlier tests left on the loop is not the test's. Used by the teardown-leak
     * regressions to probe watchdog arm/cancel without reaching into private state.
     */
    private function countRepeatTimers(): int
    {
        $count = 0;
        foreach ($this->resources()->callbacksRegisteredSince() as $id) {
            if (EventLoop::getType($id) === CallbackType::Repeat) {
                $count++;
            }
        }

        return $count;
    }

    private function jsOkResponse(string $json): string
    {
        return sprintf("MSG _INBOX.any 1 %d\r\n%s\r\n", strlen($json), $json);
    }

    /**
     * Post-#118 the request inbox is MUXED: request()/requestWithHeaders() no longer subscribe a fresh
     * inbox per call; instead ONE long-lived wildcard "<base>.*" (sid 1) serves every reply, and each
     * request publishes reply-to "<base>.<token>" and routes by that token. A pre-seeded
     * "MSG _INBOX.x <sid>" therefore no longer reaches the waiting request (its subject is not the
     * request's random "<base>.<token>", so dispatchMuxReply drops it and the request times out).
     *
     * This installs a dynamic responder that mirrors a real server: it learns the mux base from the
     * wildcard SUB, and for each request PUB/HPUB (a publish whose reply-to lives under that base)
     * pops the next reply frame and re-emits it on the CAPTURED reply-to with the mux sid (1). Frames
     * are delivered FIFO in the order requests are written, so a method that issues several requests
     * (e.g. create->update, create->info->delete) still gets its replies in sequence.
     *
     * Only request replies belong here; subscription deliveries (a push consumer's deliver subject,
     * a pull fetch inbox) are NOT mux replies - keep those pre-seeded, or enqueue them on their SUB via
     * FakeTransport::$enqueueOnWriteContaining so they arrive after the deliver subscription exists.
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
     * Extracts the mux reply-to (the 3rd token) from a written PUB/HPUB request frame, or '' when the
     * frame is not a request publish. Lets a dynamic onWrite responder echo a reply on the request's
     * actual reply-to (the mux "<base>.<token>") instead of a guessed inbox subject (#118).
     */
    private static function requestReplyTo(string $bytes): string
    {
        $head = strtok($bytes, "\r\n");
        if ($head === false || (!str_starts_with($head, 'PUB ') && !str_starts_with($head, 'HPUB '))) {
            return '';
        }

        return explode(' ', $head)[2] ?? '';
    }

    /**
     * Builds a mux reply frame (MSG on the given reply-to, mux sid 1) carrying $payload - the wire form
     * the server sends back on the shared request inbox (#118).
     */
    private static function muxMsg(string $replyTo, string $payload): string
    {
        return sprintf("MSG %s 1 %d\r\n%s\r\n", $replyTo, strlen($payload), $payload);
    }

    /** The reply that fails the STREAM.INFO a recreate asks first (#464), in a test that is not about it. */
    private static function noStreamLookup(string $replyTo): string
    {
        return self::muxMsg($replyTo, '{"error":{"code":503,"description":"no lookup in this test"}}');
    }

    /**
     * What a server sends when it drops the client in the middle of a request - a fatal -ERR - followed by
     * the INFO and PONG that answer the client's reconnect handshake. A fatal -ERR ends the connection
     * (#171), so the request fails with it only after the client has reconnected.
     *
     * @return list<string>
     */
    private static function serverDropsConnectionThenAcceptsReconnect(): array
    {
        return [
            "-ERR 'Stale Connection'\r\n",
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ];
    }

    /**
     * Installs a mux-aware server for ordered/push consumer recreate tests. Pre-#118 each request owned
     * a per-request SUB, so a CONSUMER.CREATE/DELETE reply routed by a fixed sid and the rotated deliver
     * inbox landed at a sid shifted by those per-request subs (2,4,7,...). Post-#118 all requests share
     * the mux inbox (no per-request SUB), so: (a) CREATE/DELETE replies must be echoed on the request's
     * captured reply-to, and (b) the rotated deliver sid collapses to the next free sid (2,3,4,...). This
     * responder removes both hazards by construction: request replies go on the captured reply-to, and
     * each deliver epoch's frames are emitted on the deliver SUB using the sid the server ACTUALLY
     * assigned (captured live), so tests never hard-code a sid. The STREAM.INFO a recreate asks first (#464)
     * gets a 503, after which the consumer is made as it would be without the question.
     *
     * @param list<callable(string):list<string>> $onCreate FIFO, one per CONSUMER.CREATE PUB; gets the reply-to.
     * @param list<callable(string):list<string>> $onDelete FIFO, one per CONSUMER.DELETE PUB; gets the reply-to.
     * @param list<callable(int):list<string>> $deliverEpochs FIFO, one per deliver SUB; gets the captured sid.
     */
    private function orderedConsumerServer(
        FakeTransport $transport,
        array $onCreate,
        array $onDelete = [],
        array $deliverEpochs = [],
    ): void {
        // The callback arrays are captured BY VALUE (so PHPStan keeps their callable return types); FIFO
        // consumption is tracked by the by-reference cursors below.
        $createIdx = 0;
        $deleteIdx = 0;
        $deliverIdx = 0;
        $transport->onWrite = static function (string $bytes) use (
            $onCreate,
            $onDelete,
            $deliverEpochs,
            &$createIdx,
            &$deleteIdx,
            &$deliverIdx,
        ): array {
            $head = strtok($bytes, "\r\n");
            if ($head === false) {
                return [];
            }

            if (str_starts_with($head, 'SUB ')) {
                $parts = explode(' ', $head);
                $subject = $parts[1] ?? '';
                // The mux wildcard SUB ends with ".*"; every other SUB here is a (rotated) deliver inbox.
                $epoch = $deliverEpochs[$deliverIdx] ?? null;
                if ($epoch !== null && !str_ends_with($subject, '.*')) {
                    $deliverIdx++;

                    return $epoch((int) ($parts[2] ?? 0));
                }

                return [];
            }

            $replyTo = self::requestReplyTo($bytes);
            if ($replyTo === '') {
                return [];
            }

            if (str_contains($bytes, '$JS.API.STREAM.INFO.')) {
                return [self::noStreamLookup($replyTo)];
            }

            $create = $onCreate[$createIdx] ?? null;
            if ($create !== null && str_contains($bytes, '$JS.API.CONSUMER.CREATE.')) {
                $createIdx++;

                return $create($replyTo);
            }

            $delete = $onDelete[$deleteIdx] ?? null;
            if ($delete !== null && str_contains($bytes, '$JS.API.CONSUMER.DELETE.')) {
                $deleteIdx++;

                return $delete($replyTo);
            }

            return [];
        };
    }

    /**
     * Verifies accountInfo() returns parsed account metrics.
     */
    public function testAccountInfo(): void
    {
        $accountPayload = '{"memory":11,"storage":22,"streams":3,"consumers":4}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.any 1 %d\r\n%s\r\n", strlen($accountPayload), $accountPayload),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $account = $client->jetStream()->accountInfo()->await();

        self::assertSame(11, $account->memory);
        self::assertSame(22, $account->storage);
        self::assertStringStartsWith('PUB $JS.API.INFO _INBOX.', $transport->writes[3]);
    }

    /**
     * Verifies addStream() builds the CREATE payload from a typed StreamConfiguration (#53).
     */
    public function testAddStreamFromBuilder(): void
    {
        $reply = '{"config":{"name":"ORDERS","subjects":["orders.*"]}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($reply), $reply),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $config = \IDCT\NATS\JetStream\Configuration\StreamConfiguration::create('ORDERS')
            ->subjects('orders.*', 'orders.archive')
            ->retention(\IDCT\NATS\JetStream\Enum\RetentionPolicy::WorkQueue)
            ->storage(\IDCT\NATS\JetStream\Enum\StorageBackend::Memory)
            ->maxBytes(4096)
            ->maxAge(60)
            ->replicas(3);

        $info = $client->jetStream()->addStream($config)->await();

        self::assertSame('ORDERS', $info->name);
        $create = $transport->writes[3];
        self::assertStringContainsString('$JS.API.STREAM.CREATE.ORDERS', $create);
        self::assertStringContainsString('"subjects":["orders.*","orders.archive"]', $create);
        self::assertStringContainsString('"retention":"workqueue"', $create);
        self::assertStringContainsString('"storage":"memory"', $create);
        self::assertStringContainsString('"max_bytes":4096', $create);
        self::assertStringContainsString('"max_age":60000000000', $create);
        self::assertStringContainsString('"num_replicas":3', $create);
    }

    /**
     * Verifies addConsumer() builds the CREATE payload from a typed ConsumerConfiguration (#54).
     */
    public function testAddConsumerFromBuilder(): void
    {
        $reply = '{"stream_name":"ORDERS","name":"worker","config":{"durable_name":"worker"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($reply), $reply),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $config = \IDCT\NATS\JetStream\Configuration\ConsumerConfiguration::create()
            ->durable('worker')
            ->ackPolicy(\IDCT\NATS\JetStream\Enum\AckPolicy::Explicit)
            ->maxDeliver(5)
            ->ackWait(1000)
            ->backoff([1000, 2000]);

        $info = $client->jetStream()->addConsumer('ORDERS', $config)->await();

        self::assertSame('worker', $info->name);
        $create = $transport->writes[3];
        self::assertStringContainsString('$JS.API.CONSUMER.CREATE.ORDERS.worker', $create);
        self::assertStringContainsString('"durable_name":"worker"', $create);
        self::assertStringContainsString('"ack_policy":"explicit"', $create);
        self::assertStringContainsString('"max_deliver":5', $create);
        self::assertStringContainsString('"ack_wait":1000000000', $create);
        self::assertStringContainsString('"backoff":[1000000000,2000000000]', $create);
    }

    /**
     * Verifies keyValueBucketNames() lists KV_-prefixed streams with the prefix stripped (#60).
     */
    public function testKeyValueBucketNames(): void
    {
        $reply = '{"streams":["KV_cfg","OBJ_assets","ORDERS","KV_sessions"],"total":4}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($reply), $reply),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        self::assertSame(['cfg', 'sessions'], $client->jetStream()->keyValueBucketNames()->await());
    }

    /**
     * Verifies objectStoreBucketNames() lists OBJ_-prefixed streams with the prefix stripped (#60).
     */
    public function testObjectStoreBucketNames(): void
    {
        $reply = '{"streams":["KV_cfg","OBJ_assets","ORDERS","OBJ_media"],"total":4}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($reply), $reply),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        self::assertSame(['assets', 'media'], $client->jetStream()->objectStoreBucketNames()->await());
    }

    /**
     * Verifies streamNames() returns names from STREAM.NAMES (#35).
     */
    public function testStreamNames(): void
    {
        $reply = '{"streams":["ORDERS","EVENTS"],"total":2,"offset":0,"limit":256}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($reply), $reply),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $names = $client->jetStream()->streamNames()->await();

        self::assertSame(['ORDERS', 'EVENTS'], $names);
        self::assertStringContainsString('$JS.API.STREAM.NAMES', $transport->writes[3]);
    }

    /**
     * Verifies consumerNames() returns names from CONSUMER.NAMES (#35).
     */
    public function testConsumerNames(): void
    {
        $reply = '{"consumers":["worker-1","worker-2"],"total":2}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($reply), $reply),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $names = $client->jetStream()->consumerNames('ORDERS')->await();

        self::assertSame(['worker-1', 'worker-2'], $names);
        self::assertStringContainsString('$JS.API.CONSUMER.NAMES.ORDERS', $transport->writes[3]);
    }

    /**
     * Verifies getLastMessageForSubject() uses last_by_subj and parses the stored message (#36).
     */
    public function testGetLastMessageForSubject(): void
    {
        $reply = '{"message":{"subject":"orders.new","seq":7,"data":"' . base64_encode('hello') . '"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($reply), $reply),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $message = $client->jetStream()->getLastMessageForSubject('ORDERS', 'orders.new')->await();

        self::assertSame('orders.new', $message->subject);
        self::assertSame('hello', $message->payload);
        self::assertStringContainsString('$JS.API.STREAM.MSG.GET.ORDERS', $transport->writes[3]);
        self::assertStringContainsString('"last_by_subj":"orders.new"', $transport->writes[3]);
    }

    /**
     * Verifies getLastMessageForSubject() rejects wildcard subjects (#36).
     */
    public function testGetLastMessageForSubjectRejectsWildcard(): void
    {
        $client = $this->own(new NatsClient(new NatsOptions()));
        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('non-wildcard');
        $client->jetStream()->getLastMessageForSubject('ORDERS', 'orders.*')->await();
    }

    /**
     * A STREAM.MSG.GET reply frame carrying one stored message.
     *
     * @param array<string,mixed> $message
     */
    private static function storedMessageReply(array $message): string
    {
        $json = json_encode(['type' => 'io.nats.jetstream.api.v1.stream_msg_get_response', 'message' => $message], JSON_THROW_ON_ERROR);

        return sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($json), $json);
    }

    /**
     * The subject and the decoded JSON body of the first request after the handshake and the mux SUB.
     *
     * @return array{string, array<string,mixed>}
     */
    private static function firstApiRequest(FakeTransport $transport): array
    {
        $lines = explode("\r\n", $transport->writes[3]);
        $head = explode(' ', $lines[0]);
        self::assertSame('PUB', $head[0]);

        /** @var array<string,mixed> $body */
        $body = json_decode($lines[1], true, flags: JSON_THROW_ON_ERROR);

        return [$head[1], $body];
    }

    /**
     * @return iterable<string, array{int|null, array<string,mixed>}>
     */
    public static function nextMessageForSubjectRequests(): iterable
    {
        yield 'no start sequence' => [null, ['next_by_subj' => 'orders.new']];
        yield 'start 0' => [0, ['next_by_subj' => 'orders.new']];
        yield 'start 1' => [1, ['next_by_subj' => 'orders.new', 'seq' => 1]];
        yield 'start 5' => [5, ['next_by_subj' => 'orders.new', 'seq' => 5]];
    }

    /**
     * Verifies getNextMessageForSubject() sends STREAM.MSG.GET with next_by_subj, and seq only for a
     * start sequence above 0; the whole body is compared, so a stray last_by_subj would fail it (#36, #15).
     *
     * @param array<string,mixed> $expectedBody
     */
    #[DataProvider('nextMessageForSubjectRequests')]
    public function testGetNextMessageForSubjectSendsNextBySubj(?int $startSequence, array $expectedBody): void
    {
        $transport = new FakeTransport([self::INFO_2_12, "PONG\r\n"]);
        $this->muxReplies($transport, [
            self::storedMessageReply(['subject' => 'orders.new', 'seq' => 5, 'time' => '2026-11-28T15:59:23.267085923Z', 'data' => base64_encode('x')]),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $js = $client->jetStream();
        if ($startSequence === null) {
            $js->getNextMessageForSubject('ORDERS', 'orders.new')->await();
        } else {
            $js->getNextMessageForSubject('ORDERS', 'orders.new', $startSequence)->await();
        }

        [$subject, $body] = self::firstApiRequest($transport);
        self::assertSame('$JS.API.STREAM.MSG.GET.ORDERS', $subject);
        self::assertSame($expectedBody, $body);
    }

    /**
     * Verifies getNextMessageForSubject() returns the stored subject, sequence, time, payload (a "0"
     * body kept) and header block (#15).
     */
    public function testGetNextMessageForSubjectParsesTheStoredMessage(): void
    {
        $headerBlock = "NATS/1.0\r\nX-Custom: present\r\n\r\n";

        $transport = new FakeTransport([self::INFO_2_12, "PONG\r\n"]);
        $this->muxReplies($transport, [
            self::storedMessageReply([
                'subject' => 'orders.new',
                'seq' => 7,
                'time' => '2026-11-28T15:59:23.267085923Z',
                'data' => base64_encode('0'),
                'hdrs' => base64_encode($headerBlock),
            ]),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $message = $client->jetStream()->getNextMessageForSubject('ORDERS', 'orders.new', 3)->await();

        self::assertSame('orders.new', $message->subject);
        self::assertSame(7, $message->sequence);
        self::assertSame('2026-11-28T15:59:23.267085923Z', $message->time);
        self::assertSame('0', $message->payload);
        self::assertSame($headerBlock, $message->rawHeaders);
        self::assertSame('present', NatsHeaders::fromWireBlock($message->rawHeaders)['X-Custom'] ?? null);
    }

    /**
     * Verifies getNextMessageForSubject() reads a sequence sent as a numeric string, and gives an empty
     * time and null headers when the reply carries neither (#15).
     */
    public function testGetNextMessageForSubjectToleratesAStringSequenceAndNoTimeOrHeaders(): void
    {
        $transport = new FakeTransport([self::INFO_2_12, "PONG\r\n"]);
        $this->muxReplies($transport, [
            self::storedMessageReply(['subject' => 'orders.new', 'seq' => '9', 'data' => base64_encode('plain')]),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $message = $client->jetStream()->getNextMessageForSubject('ORDERS', 'orders.new')->await();

        self::assertSame(9, $message->sequence);
        self::assertSame('', $message->time);
        self::assertSame('plain', $message->payload);
        self::assertNull($message->rawHeaders);
    }

    /**
     * @return iterable<string, array{string}>
     */
    public static function wildcardNextSubjects(): iterable
    {
        yield 'single-token wildcard' => ['orders.*'];
        yield 'full wildcard' => ['orders.>'];
    }

    /**
     * Verifies getNextMessageForSubject() sends a wildcard subject unchanged, unlike
     * getLastMessageForSubject(): the server matches next_by_subj as a filter (#15).
     */
    #[DataProvider('wildcardNextSubjects')]
    public function testGetNextMessageForSubjectSendsAWildcardSubjectUnchanged(string $subject): void
    {
        $transport = new FakeTransport([self::INFO_2_12, "PONG\r\n"]);
        $this->muxReplies($transport, [
            self::storedMessageReply(['subject' => 'orders.b', 'seq' => 2, 'time' => '2026-11-28T15:59:23.267085923Z', 'data' => base64_encode('b')]),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $message = $client->jetStream()->getNextMessageForSubject('ORDERS', $subject, 2)->await();

        self::assertSame('orders.b', $message->subject);
        self::assertSame(2, $message->sequence);
        self::assertSame(['next_by_subj' => $subject, 'seq' => 2], self::firstApiRequest($transport)[1]);
    }

    /**
     * Verifies getNextMessageForSubject() surfaces the server's "no message found" reply (nothing at or
     * after the start sequence) as a JetStreamException with code 404 and err_code 10037 (#15).
     */
    public function testGetNextMessageForSubjectSurfacesNoMessageFoundAs404(): void
    {
        $err = '{"type":"io.nats.jetstream.api.v1.stream_msg_get_response","error":{"code":404,"err_code":10037,"description":"no message found"}}';

        $transport = new FakeTransport([self::INFO_2_12, "PONG\r\n"]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($err), $err),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        try {
            $client->jetStream()->getNextMessageForSubject('ORDERS', 'orders.new', 6)->await();
            self::fail('Expected a JetStreamException');
        } catch (JetStreamException $e) {
            self::assertSame(404, $e->getCode());
            self::assertSame(10037, $e->getErrCode());
            self::assertSame('no message found', $e->getMessage());
        }
    }

    /**
     * Verifies getNextMessageForSubject() refuses an empty subject before sending: the server would
     * ignore it and answer with the message at the start sequence on any subject (#15).
     */
    public function testGetNextMessageForSubjectRefusesAnEmptySubject(): void
    {
        [$client, $transport] = $this->connectedForNameGuard();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('getNextMessageForSubject requires a non-empty subject');

        try {
            $client->jetStream()->getNextMessageForSubject('ORDERS', '', 3)->await();
        } finally {
            self::assertCount(2, $transport->writes);
        }
    }

    /**
     * Verifies getNextMessageForSubject() refuses a negative start sequence before sending (the server
     * would answer 400, "invalid JSON") (#15).
     */
    public function testGetNextMessageForSubjectRefusesANegativeStartSequence(): void
    {
        [$client, $transport] = $this->connectedForNameGuard();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('getNextMessageForSubject requires a start sequence of 0 or more, got -1');

        try {
            $client->jetStream()->getNextMessageForSubject('ORDERS', 'orders.new', -1)->await();
        } finally {
            self::assertCount(2, $transport->writes);
        }
    }

    /**
     * Verifies createOrUpdateStream() falls back to UPDATE when the stream already exists (#44).
     */
    public function testCreateOrUpdateStreamFallsBackToUpdate(): void
    {
        $createErr = '{"error":{"code":400,"err_code":10058,"description":"stream name already in use"}}';
        $updateOk = '{"config":{"name":"ORDERS","subjects":["orders.*","orders.archive"]}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        // Muxed replies, FIFO: CREATE -> already-in-use, then UPDATE -> ok (#118).
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createErr), $createErr),
            sprintf("MSG _INBOX.b 2 %d\r\n%s\r\n", strlen($updateOk), $updateOk),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $info = $client->jetStream()->createOrUpdateStream('ORDERS', ['orders.*', 'orders.archive'])->await();

        self::assertSame('ORDERS', $info->name);
        // writes: [0]=CONNECT [1]=PING [2]=mux SUB [3]=CREATE PUB [4]=UPDATE PUB (no per-request SUB/UNSUB).
        self::assertStringContainsString('$JS.API.STREAM.CREATE.ORDERS', $transport->writes[3]);
        self::assertStringContainsString('$JS.API.STREAM.UPDATE.ORDERS', $transport->writes[4]);
    }

    /**
     * Verifies a JetStream API error envelope's err_code is exposed via getErrCode() alongside the
     * HTTP-like code kept in getCode() (#154).
     */
    public function testApiErrorEnvelopeExposesErrCode(): void
    {
        $err = '{"error":{"code":404,"err_code":10059,"description":"stream not found"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($err), $err),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        try {
            $client->jetStream()->getStream('MISSING')->await();
            self::fail('Expected a JetStreamException');
        } catch (JetStreamException $e) {
            self::assertSame(404, $e->getCode());
            self::assertSame(10059, $e->getErrCode());
        }
    }

    /**
     * Verifies a publish-expectation error ack exposes err_code 10071 via getErrCode(), and that an
     * envelope without err_code yields null (old servers) (#154).
     */
    public function testPublishExpectationMismatchExposesErrCode(): void
    {
        $withErrCode = '{"error":{"code":400,"err_code":10071,"description":"wrong last sequence: 5"}}';
        $withoutErrCode = '{"error":{"code":400,"description":"wrong last sequence: 5"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($withErrCode), $withErrCode),
            sprintf("MSG _INBOX.b 2 %d\r\n%s\r\n", strlen($withoutErrCode), $withoutErrCode),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        try {
            $client->jetStream()->publish('orders.created', '{"id":1}', expectedLastSequence: 99)->await();
            self::fail('Expected a JetStreamException');
        } catch (JetStreamException $e) {
            self::assertSame(400, $e->getCode());
            self::assertSame(10071, $e->getErrCode());
        }

        try {
            $client->jetStream()->publish('orders.created', '{"id":1}', expectedLastSequence: 99)->await();
            self::fail('Expected a JetStreamException');
        } catch (JetStreamException $e) {
            self::assertSame(400, $e->getCode());
            self::assertNull($e->getErrCode());
        }
    }

    /**
     * Verifies createOrUpdateStream() discriminates "stream name already in use" by err_code 10058,
     * not by description wording: a reworded description still falls back to UPDATE (#154).
     */
    public function testCreateOrUpdateStreamFallsBackToUpdateByErrCode(): void
    {
        $createErr = '{"error":{"code":400,"err_code":10058,"description":"cannot add stream: that name is taken"}}';
        $updateOk = '{"config":{"name":"ORDERS","subjects":["orders.*"]}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createErr), $createErr),
            sprintf("MSG _INBOX.b 2 %d\r\n%s\r\n", strlen($updateOk), $updateOk),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $info = $client->jetStream()->createOrUpdateStream('ORDERS', ['orders.*'])->await();

        self::assertSame('ORDERS', $info->name);
        self::assertStringContainsString('$JS.API.STREAM.UPDATE.ORDERS', $transport->writes[4]);
    }

    /**
     * Verifies createOrUpdateStream() trusts a present err_code over a misleading description: an
     * error whose wording mentions "already in use" but whose err_code is not 10058 is re-thrown
     * instead of triggering the UPDATE fallback (#154).
     */
    public function testCreateOrUpdateStreamRethrowsWhenErrCodeIsNotStreamNameInUse(): void
    {
        $createErr = '{"error":{"code":400,"err_code":10065,"description":"subjects [orders.*] already in use by an existing stream"}}';
        $updateOk = '{"config":{"name":"ORDERS","subjects":["orders.*"]}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createErr), $createErr),
            // An UPDATE reply is queued so a wrong fallback would succeed silently instead of hanging.
            sprintf("MSG _INBOX.b 2 %d\r\n%s\r\n", strlen($updateOk), $updateOk),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('already in use by an existing stream');

        $client->jetStream()->createOrUpdateStream('ORDERS', ['orders.*'])->await();
    }

    /**
     * Verifies createOrUpdateStream() still falls back to UPDATE via the description substring when
     * the envelope carries no err_code (old servers) (#154).
     */
    public function testCreateOrUpdateStreamFallsBackToUpdateWithoutErrCode(): void
    {
        $createErr = '{"error":{"code":400,"description":"stream name already in use"}}';
        $updateOk = '{"config":{"name":"ORDERS","subjects":["orders.*"]}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createErr), $createErr),
            sprintf("MSG _INBOX.b 2 %d\r\n%s\r\n", strlen($updateOk), $updateOk),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $info = $client->jetStream()->createOrUpdateStream('ORDERS', ['orders.*'])->await();

        self::assertSame('ORDERS', $info->name);
        self::assertStringContainsString('$JS.API.STREAM.UPDATE.ORDERS', $transport->writes[4]);
    }

    /**
     * Verifies create/get/delete stream operations map expected payload fields.
     */
    public function testStreamCrud(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        // Muxed replies, FIFO: CREATE, INFO, DELETE (#118).
        $this->muxReplies($transport, [
            "MSG _INBOX.a 1 52\r\n{\"config\":{\"name\":\"ORDERS\",\"subjects\":[\"orders.*\"]}}\r\n",
            "MSG _INBOX.b 2 52\r\n{\"config\":{\"name\":\"ORDERS\",\"subjects\":[\"orders.*\"]}}\r\n",
            "MSG _INBOX.c 3 16\r\n{\"success\":true}\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $js = $client->jetStream();
        $created = $js->createStream('ORDERS', ['orders.*'])->await();
        $fetched = $js->getStream('ORDERS')->await();
        $deleted = $js->deleteStream('ORDERS')->await();

        self::assertSame('ORDERS', $created->name);
        self::assertSame(['orders.*'], $created->subjects);
        self::assertSame('ORDERS', $fetched->name);
        self::assertTrue($deleted);
        // writes: [0]=CONNECT [1]=PING [2]=mux SUB [3]=CREATE [4]=INFO [5]=DELETE (one mux SUB, no UNSUB).
        self::assertStringContainsString('$JS.API.STREAM.CREATE.ORDERS', $transport->writes[3]);
        self::assertStringContainsString('$JS.API.STREAM.INFO.ORDERS', $transport->writes[4]);
        self::assertStringContainsString('$JS.API.STREAM.DELETE.ORDERS', $transport->writes[5]);
    }

    /**
     * Verifies JetStream API error payloads are converted to JetStreamException.
     */
    public function testJetStreamApiErrorMapping(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            "MSG _INBOX.a 1 48\r\n{\"error\":{\"code\":404,\"description\":\"not found\"}}\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('not found');

        $client->jetStream()->getStream('MISSING')->await();
    }

    /**
     * Verifies the client returns the same JetStream context instance on repeated access.
     */
    public function testJetStreamContextIsCached(): void
    {
        $client = $this->own(new NatsClient(new NatsOptions(), new FakeTransport()));

        $a = $client->jetStream();
        $b = $client->jetStream();

        self::assertInstanceOf(JetStreamContext::class, $a);
        self::assertSame($a, $b);
    }

    /**
     * Verifies objectStore() constructs an equivalent bucket wrapper per call instead of memoizing:
     * the per-name cache had no eviction, so a long-lived context accumulated one wrapper per bucket
     * name touched, forever (#133). Fresh instances must stay behaviorally interchangeable (equal
     * state, same backing stream).
     */
    public function testObjectStoreConstructsEquivalentBucketPerCall(): void
    {
        $client = $this->own(new NatsClient(new NatsOptions(), new FakeTransport()));

        $a = $client->jetStream()->objectStore('assets');
        $b = $client->jetStream()->objectStore('assets');
        $c = $client->jetStream()->objectStore('other');

        // No memoization: each call builds a new wrapper (nothing is retained on the context)...
        self::assertNotSame($a, $b);
        // ...and the wrappers are all-readonly value objects, so repeated calls are interchangeable.
        self::assertEquals($a, $b);
        self::assertSame('OBJ_assets', $a->streamName());
        self::assertSame('OBJ_assets', $b->streamName());
        self::assertSame('OBJ_other', $c->streamName());
    }

    /**
     * Verifies keyValue() constructs an equivalent bucket wrapper per call instead of memoizing -
     * same no-eviction rationale as the object store accessor (#133).
     */
    public function testKeyValueConstructsEquivalentBucketPerCall(): void
    {
        $client = $this->own(new NatsClient(new NatsOptions(), new FakeTransport()));

        $a = $client->jetStream()->keyValue('profiles');
        $b = $client->jetStream()->keyValue('profiles');
        $c = $client->jetStream()->keyValue('sessions');

        self::assertInstanceOf(KeyValueBucket::class, $a);
        // No memoization: each call builds a new wrapper (nothing is retained on the context)...
        self::assertNotSame($a, $b);
        // ...and the wrappers are all-readonly value objects, so repeated calls are interchangeable.
        self::assertEquals($a, $b);
        self::assertSame('KV_profiles', $a->streamName());
        self::assertSame('KV_profiles', $b->streamName());
        self::assertSame('KV_sessions', $c->streamName());
    }

    /**
     * Verifies pullConsumer helper returns an iterator wrapper.
     */
    public function testPullConsumerReturnsIterator(): void
    {
        $client = $this->own(new NatsClient(new NatsOptions(), new FakeTransport()));

        $iterator = $client->jetStream()->pullConsumer('ORDERS', 'PROC');

        self::assertInstanceOf(PullConsumerIterator::class, $iterator);
    }

    /**
     * Verifies consumer create/get/delete operations map expected payload fields.
     */
    public function testConsumerCrud(): void
    {
        $createPayload = '{"stream_name":"ORDERS","name":"PROC","config":{"durable_name":"PROC"}}';
        $infoPayload = '{"stream_name":"ORDERS","name":"PROC","config":{"durable_name":"PROC"}}';
        $deletePayload = '{"success":true}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        // Muxed replies, FIFO: CREATE, INFO, DELETE (#118).
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createPayload), $createPayload),
            sprintf("MSG _INBOX.b 2 %d\r\n%s\r\n", strlen($infoPayload), $infoPayload),
            sprintf("MSG _INBOX.c 3 %d\r\n%s\r\n", strlen($deletePayload), $deletePayload),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $js = $client->jetStream();
        $created = $js->createConsumer('ORDERS', 'PROC', 'orders.*')->await();
        $fetched = $js->getConsumer('ORDERS', 'PROC')->await();
        $deleted = $js->deleteConsumer('ORDERS', 'PROC')->await();

        self::assertSame('ORDERS', $created->streamName);
        self::assertSame('PROC', $created->name);
        self::assertSame('PROC', $fetched->name);
        self::assertTrue($deleted);
        // writes: [0]=CONNECT [1]=PING [2]=mux SUB [3]=CREATE [4]=INFO [5]=DELETE (one mux SUB, no UNSUB).
        self::assertStringContainsString('$JS.API.CONSUMER.CREATE.ORDERS.PROC', $transport->writes[3]);
        self::assertStringContainsString('$JS.API.CONSUMER.INFO.ORDERS.PROC', $transport->writes[4]);
        self::assertStringContainsString('$JS.API.CONSUMER.DELETE.ORDERS.PROC', $transport->writes[5]);
    }

    /**
     * Verifies createConsumer sends filter_subjects (and omits the singular filter_subject) when an
     * array of filters is supplied via options (issue #10).
     */
    public function testCreateConsumerWithFilterSubjects(): void
    {
        $createPayload = '{"stream_name":"ORDERS","name":"PROC","config":{"durable_name":"PROC","filter_subjects":["orders.eu.>","orders.us.>"]}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createPayload), $createPayload),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $client->jetStream()->createConsumer('ORDERS', 'PROC', null, ['filter_subjects' => ['orders.eu.>', 'orders.us.>']])->await();

        self::assertStringContainsString('"filter_subjects":["orders.eu.>","orders.us.>"]', $transport->writes[3]);
        self::assertStringNotContainsString('"filter_subject"', $transport->writes[3]);
    }

    /**
     * On nats-server 2.9, a consumer create that sends `filter_subjects` with `deliver_policy:
     * last_per_subject` is refused by the server itself (err_code 10094, "... optional filter subject is
     * not set"), the same wording a filterless `last_per_subject` create gets, since that release never
     * reads the plural field at all. The refusal must become an `UnsupportedFeatureException` for
     * `filter_subjects`, not the server's plain `JetStreamException` (#371).
     */
    public function testCreateConsumerWithFilterSubjectsFailsWhenTheServerRefusesTheCreateOn29(): void
    {
        $err = '{"type":"io.nats.jetstream.api.v1.consumer_create_response","error":{"code":400,"err_code":10094,'
            . '"description":"consumer delivery policy is deliver last per subject, but optional filter subject is not set"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.9.25","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($err), $err),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        try {
            $client->jetStream()->createConsumer('ORDERS', 'PROC', null, [
                'filter_subjects' => ['orders.eu.>', 'orders.us.>'],
                'deliver_policy' => 'last_per_subject',
            ])->await();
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
    }

    /**
     * The same err_code 10094 on all five releases also refuses a plain `last_per_subject` create with no
     * filter at all, with the identical wording the 2.9 "dropped filter_subjects" refusal has. Without a
     * `filter_subjects` request there is nothing a 2.9 server could have dropped, so this must stay the
     * server's plain `JetStreamException` (#371).
     */
    public function testCreateConsumerWithLastPerSubjectAndNoFilterKeepsThePlainException(): void
    {
        $err = '{"type":"io.nats.jetstream.api.v1.consumer_create_response","error":{"code":400,"err_code":10094,'
            . '"description":"consumer delivery policy is deliver last per subject, but optional filter subject is not set"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.9.25","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($err), $err),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        try {
            $client->jetStream()->createConsumer('ORDERS', 'PROC', null, ['deliver_policy' => 'last_per_subject'])->await();
            self::fail('expected a JetStreamException');
        } catch (UnsupportedFeatureException $e) {
            self::fail('expected the plain JetStreamException, not UnsupportedFeatureException: ' . $e->getMessage());
        } catch (JetStreamException $e) {
            self::assertSame(JetStreamException::class, $e::class);
            self::assertSame(400, $e->getCode());
            self::assertSame(10094, $e->getErrCode());
        }
    }

    /**
     * err_code 10094 also refuses `filter_subjects` with `last_per_subject` when `opt_start_seq` is also
     * set, with its own wording ("... optional start sequence is also set"). That is not the "dropped
     * filter_subjects" refusal, so it must stay the plain `JetStreamException` (#371).
     */
    public function testCreateConsumerWithFilterSubjectsAndStartSequenceKeepsThePlainException(): void
    {
        $err = '{"type":"io.nats.jetstream.api.v1.consumer_create_response","error":{"code":400,"err_code":10094,'
            . '"description":"consumer delivery policy is deliver last per subject, but optional start sequence is also set"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.9.25","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($err), $err),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        try {
            $client->jetStream()->createConsumer('ORDERS', 'PROC', null, [
                'filter_subjects' => ['orders.eu.>'],
                'deliver_policy' => 'last_per_subject',
                'opt_start_seq' => 2,
            ])->await();
            self::fail('expected a JetStreamException');
        } catch (UnsupportedFeatureException $e) {
            self::fail('expected the plain JetStreamException, not UnsupportedFeatureException: ' . $e->getMessage());
        } catch (JetStreamException $e) {
            self::assertSame(JetStreamException::class, $e::class);
            self::assertSame(400, $e->getCode());
            self::assertSame(10094, $e->getErrCode());
        }
    }

    /**
     * err_code 10094 also refuses `filter_subjects` with `by_start_sequence` when `opt_start_seq` is
     * missing, with its own wording ("... optional start sequence is not set"). Not the "dropped
     * filter_subjects" refusal either, so it must stay the plain `JetStreamException` (#371).
     */
    public function testCreateConsumerWithFilterSubjectsAndByStartSequenceWithoutStartSeqKeepsThePlainException(): void
    {
        $err = '{"type":"io.nats.jetstream.api.v1.consumer_create_response","error":{"code":400,"err_code":10094,'
            . '"description":"consumer delivery policy is deliver by start sequence, but optional start sequence is not set"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.9.25","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($err), $err),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        try {
            $client->jetStream()->createConsumer('ORDERS', 'PROC', null, [
                'filter_subjects' => ['orders.eu.>'],
                'deliver_policy' => 'by_start_sequence',
            ])->await();
            self::fail('expected a JetStreamException');
        } catch (UnsupportedFeatureException $e) {
            self::fail('expected the plain JetStreamException, not UnsupportedFeatureException: ' . $e->getMessage());
        } catch (JetStreamException $e) {
            self::assertSame(JetStreamException::class, $e::class);
            self::assertSame(400, $e->getCode());
            self::assertSame(10094, $e->getErrCode());
        }
    }

    /**
     * Verifies combining a single filter subject with filter_subjects is rejected before dispatch.
     */
    public function testCreateConsumerRejectsBothFilterForms(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Use either a single filter subject or filter_subjects, not both');

        try {
            $client->jetStream()->createConsumer('ORDERS', 'PROC', 'orders.*', ['filter_subjects' => ['orders.eu.>']])->await();
        } finally {
            self::assertCount(2, $transport->writes);
        }
    }

    /**
     * Verifies a filter_subjects array containing an empty subject is rejected before dispatch.
     */
    public function testCreateConsumerRejectsEmptyFilterSubjectEntry(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('filter_subjects must contain only non-empty subject strings');

        try {
            $client->jetStream()->createConsumer('ORDERS', 'PROC', null, ['filter_subjects' => ['orders.eu.>', '']])->await();
        } finally {
            self::assertCount(2, $transport->writes);
        }
    }

    /**
     * Verifies the mutual-exclusion guard also fires when the singular filter_subject is smuggled in
     * via the options bag alongside filter_subjects (issue #10).
     */
    public function testCreateConsumerRejectsFilterSubjectInOptionsConflict(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Use either a single filter subject or filter_subjects, not both');

        try {
            $client->jetStream()->createConsumer('ORDERS', 'PROC', null, [
                'filter_subject' => 'orders.eu.>',
                'filter_subjects' => ['orders.us.>'],
            ])->await();
        } finally {
            self::assertCount(2, $transport->writes);
        }
    }

    /**
     * Verifies an empty filter subject is rejected uniformly on the ephemeral path too (issue #10).
     */
    public function testCreateEphemeralConsumerRejectsEmptyFilterSubject(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Consumer filter subject must not be empty');

        try {
            $client->jetStream()->createEphemeralConsumer('ORDERS', '')->await();
        } finally {
            self::assertCount(2, $transport->writes);
        }
    }

    /**
     * Verifies filter_subjects flows through the push-consumer create path too (issue #10).
     */
    public function testCreatePushConsumerWithFilterSubjects(): void
    {
        $createPayload = '{"stream_name":"ORDERS","name":"PROC","config":{"durable_name":"PROC","filter_subjects":["orders.eu.>","orders.us.>"]}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createPayload), $createPayload),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $client->jetStream()->createPushConsumer('ORDERS', 'PROC', '_INBOX.deliver', null, [
            'filter_subjects' => ['orders.eu.>', 'orders.us.>'],
        ])->await();

        self::assertStringContainsString('"filter_subjects":["orders.eu.>","orders.us.>"]', $transport->writes[3]);
        self::assertStringNotContainsString('"filter_subject"', $transport->writes[3]);
    }

    /**
     * Verifies createConsumer validates and forwards priority-group config (issue #7).
     */
    public function testCreateConsumerWithPriorityGroups(): void
    {
        $createPayload = '{"stream_name":"ORDERS","name":"PROC","config":{"durable_name":"PROC","priority_groups":["g1"],"priority_policy":"pinned_client","priority_timeout":120000000000}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createPayload), $createPayload),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $client->jetStream()->createConsumer('ORDERS', 'PROC', null, [
            'priority_groups' => ['g1'],
            'priority_policy' => 'pinned_client',
        ])->await();

        self::assertStringContainsString('"priority_groups":["g1"]', $transport->writes[3]);
        self::assertStringContainsString('"priority_policy":"pinned_client"', $transport->writes[3]);
    }

    /**
     * Verifies an invalid priority policy is rejected before dispatch.
     */
    public function testCreateConsumerRejectsInvalidPriorityPolicy(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('priority_policy must be one of');

        try {
            $client->jetStream()->createConsumer('ORDERS', 'PROC', null, ['priority_policy' => 'bogus'])->await();
        } finally {
            self::assertCount(2, $transport->writes);
        }
    }

    /**
     * Verifies the pull request carries the priority/group fields (issue #7).
     */
    public function testFetchBatchWithPullOptions(): void
    {
        $msg = '{"event":"x"}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
            sprintf("MSG _INBOX.JS.FETCH.a 1 %d\r\n%s\r\n", strlen($msg), $msg),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $client->jetStream()->fetchBatch('ORDERS', 'PROC', 1, 2500, [
            'group' => 'g1',
            'min_pending' => 5,
            'max_bytes' => 1048576,
            'no_wait' => true,
        ])->await();

        $written = $transport->writes[3];
        self::assertStringContainsString('"group":"g1"', $written);
        self::assertStringContainsString('"min_pending":5', $written);
        self::assertStringContainsString('"max_bytes":1048576', $written);
        self::assertStringContainsString('"no_wait":true', $written);
    }

    /**
     * Verifies an out-of-range pull priority is rejected before dispatch.
     */
    public function testFetchBatchRejectsInvalidPriority(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Pull priority must be an integer between 0 and 9');

        try {
            $client->jetStream()->fetchBatch('ORDERS', 'PROC', 1, 2500, ['priority' => 10])->await();
        } finally {
            self::assertCount(2, $transport->writes);
        }
    }

    /**
     * Verifies an unknown pull-request field is rejected before dispatch instead of being silently
     * dropped (#132).
     */
    public function testFetchBatchRejectsUnknownPullField(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Unknown pull request field "heartbeat"; supported fields: group, id, min_pending, min_ack_pending, priority, max_bytes, no_wait, idle_heartbeat');

        try {
            $client->jetStream()->fetchBatch('ORDERS', 'PROC', 1, 2500, ['heartbeat' => 1_000_000_000])->await();
        } finally {
            self::assertCount(2, $transport->writes);
        }
    }

    /**
     * Verifies the ADR-13 idle_heartbeat pull field reaches the wire in the pull request JSON (#132).
     */
    public function testFetchBatchSendsIdleHeartbeat(): void
    {
        $msg = '{"event":"x"}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
            sprintf("MSG _INBOX.JS.FETCH.a 1 %d\r\n%s\r\n", strlen($msg), $msg),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $client->jetStream()->fetchBatch('ORDERS', 'PROC', 1, 2500, [
            'idle_heartbeat' => 1_000_000_000,
        ])->await();

        self::assertStringContainsString('"idle_heartbeat":1000000000', $transport->writes[3]);
    }

    /**
     * Verifies ADR-13 client-side validation: an idle_heartbeat above 50% of expires is rejected
     * with a clear InvalidArgumentException before anything reaches the wire, instead of being
     * forwarded for the server to reject (or silently misbehave) (#153).
     */
    public function testFetchBatchRejectsIdleHeartbeatAboveHalfOfExpires(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(\InvalidArgumentException::class);
        $this->expectExceptionMessage('must not exceed 50% of expires');

        try {
            // 150ms heartbeat against a 200ms expiry: above the ADR-13 50% ceiling (100ms).
            $client->jetStream()->fetchBatch('ORDERS', 'PROC', 1, 200, ['idle_heartbeat' => 150_000_000])->await();
        } finally {
            self::assertCount(2, $transport->writes);
        }
    }

    /**
     * Verifies a non-positive (or non-integer) idle_heartbeat is rejected client-side before
     * dispatch (#153).
     */
    public function testFetchBatchRejectsNonPositiveIdleHeartbeat(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(\InvalidArgumentException::class);
        $this->expectExceptionMessage('idle_heartbeat must be a positive integer');

        try {
            $client->jetStream()->fetchBatch('ORDERS', 'PROC', 1, 2500, ['idle_heartbeat' => 0])->await();
        } finally {
            self::assertCount(2, $transport->writes);
        }
    }

    /**
     * The fetch reply inbox must be slow-consumer-exempt (#118/#120 twin): a burst of small pull
     * deliveries above the per-subscription pending cap (default 1024) was DropOldest-discarded
     * silently - the batch returned with its head missing while the server counted every message as
     * delivered (permanently lost on a max_deliver=1 consumer). All frames of the burst must reach the
     * caller. The burst comes in two reads, and the first is still queued when the second comes: only what
     * earlier reads left counts toward the cap (#490).
     */
    public function testFetchBatchSurvivesSingleChunkBurstAboveThePendingCap(): void
    {
        // 1300 deliveries, the first 1100 (> the 1024 default cap) in a read of their own.
        $reads = ['', ''];
        for ($i = 0; $i < 1300; $i++) {
            $payload = (string) $i;
            $reads[$i < 1100 ? 0 : 1] .= sprintf("MSG _INBOX.JS.FETCH.a 1 %d\r\n%s\r\n", strlen($payload), $payload);
        }

        $transport = new FakeTransport([self::INFO_2_12, "PONG\r\n"]);
        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();
        $transport->onWrite = self::queuesAtTheRequest($client, '$JS.API.CONSUMER.MSG.NEXT.ORDERS.PROC', $reads);

        $messages = $client->jetStream()->fetchBatch('ORDERS', 'PROC', 1300, 2500)->await();

        self::assertCount(1300, $messages, 'no delivery of the burst may be dropped by the slow-consumer bound');
        // Head intact and order preserved - DropOldest would have discarded exactly this head.
        self::assertSame('0', $messages[0]->payload);
        self::assertSame('1299', $messages[1299]->payload);
    }

    /**
     * Verifies the ADR-13 boundary: an idle_heartbeat of exactly 50% of expires is accepted and
     * reaches the wire (#153).
     */
    public function testFetchBatchAcceptsIdleHeartbeatAtExactlyHalfOfExpires(): void
    {
        $msg = '{"event":"x"}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
            sprintf("MSG _INBOX.JS.FETCH.a 1 %d\r\n%s\r\n", strlen($msg), $msg),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        // 1250ms heartbeat against a 2500ms expiry: exactly the 50% ceiling - allowed.
        $messages = $client->jetStream()->fetchBatch('ORDERS', 'PROC', 1, 2500, [
            'idle_heartbeat' => 1_250_000_000,
        ])->await();

        self::assertCount(1, $messages);
        self::assertStringContainsString('"idle_heartbeat":1250000000', $transport->writes[3]);
    }

    /**
     * Verifies missed pull idle heartbeats are detected: with idle_heartbeat requested and a
     * silent transport (no message, no status-100 heartbeat frame), fetchBatch() fails within
     * ~2 heartbeat intervals with a heartbeat-miss error instead of sitting out the full
     * expires+slack deadline (nats.go ErrNoHeartbeat semantics) (#153).
     */
    public function testFetchBatchFailsFastOnMissedIdleHeartbeats(): void
    {
        $transport = new FakeTransport(
            readQueue: [
                'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
                "PONG\r\n",
            ],
            blockWhenEmpty: true,
        );

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $startNs = hrtime(true);
        try {
            // 50ms heartbeat, 2000ms expiry: the server should heartbeat every 50ms, so silence
            // for 2 intervals (100ms) means it is gone.
            $client->jetStream()->fetchBatch('ORDERS', 'PROC', 1, 2000, ['idle_heartbeat' => 50_000_000])->await();
            self::fail('Expected a heartbeat-miss JetStreamException.');
        } catch (JetStreamException $e) {
            $elapsedNs = hrtime(true) - $startNs;
            self::assertStringContainsString('missed idle heartbeats', $e->getMessage());
            // ~2 heartbeat intervals (100ms), far below the expires+slack deadline (3000ms).
            self::assertLessThan(1_000_000_000, $elapsedNs, 'a heartbeat miss must fail fast, not wait out expires');
        }
    }

    /**
     * Verifies unpinConsumer issues the UNPIN request with the group (issue #7).
     */
    public function testUnpinConsumer(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen('{}'), '{}'),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $ok = $client->jetStream()->unpinConsumer('ORDERS', 'PROC', 'g1')->await();

        self::assertTrue($ok);
        self::assertStringContainsString('$JS.API.CONSUMER.UNPIN.ORDERS.PROC', $transport->writes[3]);
        self::assertStringContainsString('"group":"g1"', $transport->writes[3]);
    }

    /**
     * Verifies pinIdOf extracts the Nats-Pin-Id header (issue #7).
     */
    public function testPinIdOf(): void
    {
        $client = $this->own(new NatsClient(new NatsOptions(), new FakeTransport()));
        $js = $client->jetStream();

        $pinned = new NatsMessage(
            subject: 'orders.created',
            sid: 1,
            replyTo: null,
            payload: 'x',
            rawHeaders: "NATS/1.0\r\nNats-Pin-Id: pin-123\r\n\r\n",
        );
        $plain = new NatsMessage('orders.created', 1, null, 'x', null);

        self::assertSame('pin-123', $js->pinIdOf($pinned));
        self::assertNull($js->pinIdOf($plain));
    }

    /**
     * Verifies a batched Direct Get collects multiple replies and stops at the 204 EOB (issue #13).
     */
    public function testDirectGetBatchCollectsUntilEob(): void
    {
        $h1 = "NATS/1.0\r\nNats-Stream: ORDERS\r\nNats-Subject: orders.a\r\nNats-Sequence: 5\r\nNats-Num-Pending: 2\r\n\r\n";
        $b1 = 'aaa';
        $h2 = "NATS/1.0\r\nNats-Stream: ORDERS\r\nNats-Subject: orders.b\r\nNats-Sequence: 6\r\nNats-Num-Pending: 1\r\n\r\n";
        $b2 = 'bbb';
        $eob = "NATS/1.0 204 EOB\r\n\r\n";
        $h3 = "NATS/1.0\r\nNats-Stream: ORDERS\r\nNats-Subject: orders.c\r\nNats-Sequence: 7\r\n\r\n";
        $b3 = 'ccc';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
            sprintf("HMSG _INBOX.JS.DGET.x 1 %d %d\r\n%s%s\r\n", strlen($h1), strlen($h1) + strlen($b1), $h1, $b1),
            sprintf("HMSG _INBOX.JS.DGET.x 1 %d %d\r\n%s%s\r\n", strlen($h2), strlen($h2) + strlen($b2), $h2, $b2),
            sprintf("HMSG _INBOX.JS.DGET.x 1 %d %d\r\n%s\r\n", strlen($eob), strlen($eob), $eob),
            // A frame AFTER the EOB must NOT be consumed: if termination were broken the loop would
            // read this and return 3 messages.
            sprintf("HMSG _INBOX.JS.DGET.x 1 %d %d\r\n%s%s\r\n", strlen($h3), strlen($h3) + strlen($b3), $h3, $b3),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $messages = $client->jetStream()->directGetBatch('ORDERS', ['batch' => 10])->await();

        self::assertCount(2, $messages);
        self::assertSame('aaa', $messages[0]->payload);
        self::assertSame('orders.a', $messages[0]->subject);
        self::assertSame('bbb', $messages[1]->payload);
        self::assertSame('orders.b', $messages[1]->subject);
        self::assertStringContainsString('$JS.API.DIRECT.GET.ORDERS', $transport->writes[3]);
        self::assertStringContainsString('"batch":10', $transport->writes[3]);
    }

    /**
     * The Direct Get batch inbox must be slow-consumer-exempt (#118/#120 twin): a reply burst above
     * the per-subscription pending cap was DropOldest-discarded, and since Direct Get replies are never
     * redelivered while the 204 EOB still arrives, the call returned a TRUNCATED result presented as
     * complete. Every reply of the burst must be returned. The burst comes in two reads, and the first is
     * still queued when the second comes: only what earlier reads left counts toward the cap (#490).
     */
    public function testDirectGetBatchSurvivesSingleChunkBurstAboveThePendingCap(): void
    {
        $reads = ['', ''];
        for ($i = 0; $i < 1100; $i++) {
            $header = sprintf("NATS/1.0\r\nNats-Stream: ORDERS\r\nNats-Subject: orders.s%d\r\nNats-Sequence: %d\r\nNats-Num-Pending: %d\r\n\r\n", $i, $i + 1, 1100 - $i);
            $body = (string) $i;
            $reads[$i < 1050 ? 0 : 1] .= sprintf("HMSG _INBOX.JS.DGET.x 1 %d %d\r\n%s%s\r\n", strlen($header), strlen($header) + strlen($body), $header, $body);
        }
        $eob = "NATS/1.0 204 EOB\r\n\r\n";
        $reads[1] .= sprintf("HMSG _INBOX.JS.DGET.x 1 %d %d\r\n%s\r\n", strlen($eob), strlen($eob), $eob);

        $transport = new FakeTransport([self::INFO_2_12, "PONG\r\n"]);
        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();
        $transport->onWrite = self::queuesAtTheRequest($client, '$JS.API.DIRECT.GET.ORDERS', $reads);

        $messages = $client->jetStream()->directGetBatch('ORDERS', ['batch' => 1100])->await();

        self::assertCount(1100, $messages, 'a Direct Get burst must never be truncated by the slow-consumer bound');
        self::assertSame('0', $messages[0]->payload);
        self::assertSame('orders.s0', $messages[0]->subject);
        self::assertSame('1099', $messages[1099]->payload);
    }

    /**
     * ADR-31: a multi_last request whose subjects ALL have no stored message is answered with a
     * lone 404 status - "no matches", not an error. directGetLastForSubjects() must contribute
     * zero messages for such a chunk (and return [] when every chunk is empty) instead of throwing
     * away other chunks' results - previously the 404 aborted the whole call, making the KV/OS
     * batched enumerations throw spuriously when keys were purged between STREAM.INFO and the batch.
     */
    public function testDirectGetLastForSubjectsTreatsAllMiss404AsEmpty(): void
    {
        $status = "NATS/1.0 404 No Results\r\n\r\n";

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
            sprintf("HMSG _INBOX.JS.DGET.x 1 %d %d\r\n%s\r\n", strlen($status), strlen($status), $status),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $messages = $client->jetStream()->directGetLastForSubjects('ORDERS', ['orders.a', 'orders.b'])->await();

        self::assertSame([], $messages, 'an all-absent subject set yields an empty result, not a 404 exception');
    }

    /**
     * Verifies directGetLastForSubjects sends multi_last and terminates on Nats-Num-Pending: 0.
     */
    public function testDirectGetLastForSubjects(): void
    {
        $h1 = "NATS/1.0\r\nNats-Stream: ORDERS\r\nNats-Subject: orders.a\r\nNats-Sequence: 5\r\nNats-Num-Pending: 1\r\n\r\n";
        $b1 = 'aaa';
        $h2 = "NATS/1.0\r\nNats-Stream: ORDERS\r\nNats-Subject: orders.b\r\nNats-Sequence: 6\r\nNats-Num-Pending: 0\r\n\r\n";
        $b2 = 'bbb';
        // A frame after the Nats-Num-Pending:0 terminator must NOT be consumed.
        $h3 = "NATS/1.0\r\nNats-Stream: ORDERS\r\nNats-Subject: orders.c\r\nNats-Sequence: 7\r\n\r\n";
        $b3 = 'ccc';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
            sprintf("HMSG _INBOX.JS.DGET.x 1 %d %d\r\n%s%s\r\n", strlen($h1), strlen($h1) + strlen($b1), $h1, $b1),
            sprintf("HMSG _INBOX.JS.DGET.x 1 %d %d\r\n%s%s\r\n", strlen($h2), strlen($h2) + strlen($b2), $h2, $b2),
            sprintf("HMSG _INBOX.JS.DGET.x 1 %d %d\r\n%s%s\r\n", strlen($h3), strlen($h3) + strlen($b3), $h3, $b3),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $messages = $client->jetStream()->directGetLastForSubjects('ORDERS', ['orders.a', 'orders.b'])->await();

        self::assertCount(2, $messages);
        self::assertStringContainsString('"multi_last":["orders.a","orders.b"]', $transport->writes[3]);
        self::assertStringContainsString('"batch":2', $transport->writes[3]);
    }

    /**
     * How a server without batched Direct Get (2.10.29, seen live) answers each kind of batch request, and how a
     * 2.11+ server answers the same requests when it has nothing to send (#272).
     *
     * @return iterable<string,array{\Closure(JetStreamContext):Future<list<NatsMessage>>,string,string|null,int|null}>
     *         the call, the reply frame's header block and body, the feature the UnsupportedFeatureException names
     *         (null: a plain JetStreamException), and the exception code (null: no exception, an empty result)
     */
    public static function batchedDirectGetReplies(): iterable
    {
        $multiLast = static fn(JetStreamContext $js): Future => $js->directGetLastForSubjects('ORDERS', ['orders.a', 'orders.b']);
        $fromSeq = static fn(JetStreamContext $js): Future => $js->directGetBatch('ORDERS', ['batch' => 2, 'seq' => 1]);
        $batchOnly = static fn(JetStreamContext $js): Future => $js->directGetBatch('ORDERS', ['batch' => 2]);
        $single = "NATS/1.0\r\nNats-Stream: ORDERS\r\nNats-Subject: orders.a\r\nNats-Sequence: 1\r\n\r\n";

        // 2.10 does not read multi_last, finds the request empty.
        yield 'multi_last answered 408 Empty Request (2.10)' => [$multiLast, "NATS/1.0 408 Empty Request\r\n\r\n", 'direct_get_batch', 408];
        // 2.10 reads seq but not batch: one message, no Nats-Num-Pending.
        yield 'batch from a seq answered by one message without Nats-Num-Pending (2.10)' => [$fromSeq, $single, 'direct_get_batch', 0];
        yield 'multi_last answered by one message without Nats-Num-Pending' => [$multiLast, $single, 'direct_get_batch', 0];
        // A 2.11+ server's own answers: not a sign of a missing feature.
        yield 'batch without a start answered 408 Empty Request (2.11+)' => [$batchOnly, "NATS/1.0 408 Empty Request\r\n\r\n", null, 408];
        yield 'multi_last without any stored subject answered 404 No Results (2.11+)' => [$multiLast, "NATS/1.0 404 No Results\r\n\r\n", null, null];
    }

    /**
     * Verifies that a batched Direct Get learns from the reply, never from the INFO version, whether the server that
     * answers serves batched Direct Get (ADR-31, ADR-44, #272). The connected server reports 2.14.10 in every case:
     * a reply of a server without batched Direct Get ends the read at once with the UnsupportedFeatureException
     * `direct_get_batch` (KV getAll() and Object Store list() take their per-subject fan-out on it), a 2.11+ server's
     * 408 stays the plain JetStreamException with the server's description, and its 404 the empty result.
     *
     * @param \Closure(JetStreamContext):Future<list<NatsMessage>> $call
     */
    #[DataProvider('batchedDirectGetReplies')]
    public function testBatchedDirectGetLearnsFromTheReplyWhetherTheServerServesIt(\Closure $call, string $headers, ?string $feature, ?int $code): void
    {
        $body = str_starts_with($headers, "NATS/1.0\r\n") ? 'aaa' : '';
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.14.10","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
            sprintf("HMSG _INBOX.JS.DGET.x 1 %d %d\r\n%s%s\r\n", strlen($headers), strlen($headers) + strlen($body), $headers, $body),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $started = hrtime(true);
        try {
            $messages = $call($client->jetStream())->await();
            self::assertNull($code, 'the reply must fail the batch');
            self::assertSame([], $messages);
        } catch (JetStreamException $e) {
            self::assertSame($code, $e->getCode());
            if ($feature === null) {
                self::assertNotInstanceOf(UnsupportedFeatureException::class, $e);
            } else {
                self::assertInstanceOf(UnsupportedFeatureException::class, $e);
                self::assertSame($feature, $e->feature);
                self::assertSame('2.11', $e->requiredVersion);
                self::assertSame('2.14.10', $e->serverVersion);
                self::assertStringContainsString('the server answered the batch request for stream "ORDERS" with', $e->getMessage());
                self::assertStringContainsString('(connected server reports 2.14.10)', $e->getMessage());
            }
        }
        // The read ends on the reply, not on the stall interval (expires + 1 s).
        self::assertLessThan(900_000_000, hrtime(true) - $started, 'the reply ends the read at once');
    }

    /**
     * #110 regression: directGetLastForSubjects() must split an exact-subject list larger than the
     * server's per-request result cap into several batched requests, rather than sending one oversized
     * multi_last a NATS 2.11+ server rejects with "Too Many Results". With 1001 subjects it issues TWO
     * Direct Get requests (1000 + 1) and concatenates the replies in chunk order.
     *
     * Falsifies the pre-fix code, which sent all subjects in a single request (`batch: 1001`): that
     * produced exactly one DIRECT.GET PUB, so the two-request assertions below fail.
     */
    public function testDirectGetLastForSubjectsChunksAboveResultCap(): void
    {
        // 1001 exact subjects: one past the 1000-subject chunk cap, forcing a 1000 + 1 split.
        $subjects = [];
        for ($i = 0; $i <= 1000; $i++) {
            $subjects[] = 'orders.k' . $i;
        }

        // The server answers each chunk on its own inbox sid (monotonic: chunk 1 -> sid 1, chunk 2 ->
        // sid 2). Each reply is a single data message terminated by Nats-Num-Pending: 0.
        $h1 = "NATS/1.0\r\nNats-Stream: ORDERS\r\nNats-Subject: orders.k0\r\nNats-Sequence: 1\r\nNats-Num-Pending: 0\r\n\r\n";
        $b1 = 'v0';
        $h2 = "NATS/1.0\r\nNats-Stream: ORDERS\r\nNats-Subject: orders.k1000\r\nNats-Sequence: 2\r\nNats-Num-Pending: 0\r\n\r\n";
        $b2 = 'v1000';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
            sprintf("HMSG _INBOX.JS.DGET.x 1 %d %d\r\n%s%s\r\n", strlen($h1), strlen($h1) + strlen($b1), $h1, $b1),
            sprintf("HMSG _INBOX.JS.DGET.y 2 %d %d\r\n%s%s\r\n", strlen($h2), strlen($h2) + strlen($b2), $h2, $b2),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $messages = $client->jetStream()->directGetLastForSubjects('ORDERS', $subjects)->await();

        // Merged in chunk order: chunk 1's message first, chunk 2's second.
        self::assertCount(2, $messages);
        self::assertSame('orders.k0', $messages[0]->subject);
        self::assertSame('v0', $messages[0]->payload);
        self::assertSame('orders.k1000', $messages[1]->subject);
        self::assertSame('v1000', $messages[1]->payload);

        // Exactly two batched Direct Get requests were sent (not one oversized request).
        $directGets = array_values(array_filter(
            $transport->writes,
            static fn(string $frame): bool => str_contains($frame, '$JS.API.DIRECT.GET.ORDERS'),
        ));
        self::assertCount(2, $directGets);

        // First chunk carries 1000 subjects (batch 1000) up to orders.k999; the 1001st subject is held
        // back for the second chunk (batch 1) - the split boundary is the 1000-subject cap.
        self::assertStringContainsString('"batch":1000', $directGets[0]);
        self::assertStringContainsString('"orders.k0"', $directGets[0]);
        self::assertStringContainsString('"orders.k999"', $directGets[0]);
        self::assertStringNotContainsString('"orders.k1000"', $directGets[0]);

        self::assertStringContainsString('"batch":1', $directGets[1]);
        self::assertStringContainsString('"orders.k1000"', $directGets[1]);
    }

    /**
     * #110 regression: directGetLastForSubjects() must also keep each batched request within the
     * server's negotiated max_payload, so a bucket whose subject list would not fit one PUB is
     * enumerated across several requests. With a deliberately small max_payload the five-subject list
     * splits, every request stays within max_payload, and the union of requested subjects is exactly
     * the input (no subject lost or duplicated).
     *
     * Falsifies the pre-fix code, which packed all subjects into a single request regardless of
     * max_payload (one DIRECT.GET PUB): the > 1 request and per-request size assertions below fail.
     */
    public function testDirectGetLastForSubjectsChunksToRespectMaxPayload(): void
    {
        $maxPayload = 200;
        // Subjects long enough that only a couple fit one request under the small max_payload.
        $letters = 'abcde';
        $subjects = [];
        for ($i = 0; $i < 5; $i++) {
            $subjects[] = 'orders.' . $letters[$i] . str_repeat('x', 40);
        }

        // Each chunk replies with a single empty end-of-batch marker (204) on its own sid; the split is
        // what is under test, not the payloads. sids are monotonic across the sequential chunks.
        $reads = [
            sprintf('INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":%d,"headers":true}' . "\r\n", $maxPayload),
            "PONG\r\n",
        ];
        $eob = "NATS/1.0 204\r\n\r\n";
        for ($sid = 1; $sid <= 5; $sid++) {
            $reads[] = sprintf("HMSG _INBOX.JS.DGET.c%d %d %d %d\r\n%s\r\n", $sid, $sid, strlen($eob), strlen($eob), $eob);
        }

        $transport = new FakeTransport($reads);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();
        self::assertSame($maxPayload, $client->maxPayload());

        $messages = $client->jetStream()->directGetLastForSubjects('ORDERS', $subjects)->await();
        self::assertSame([], $messages);

        $directGets = array_values(array_filter(
            $transport->writes,
            static fn(string $frame): bool => str_contains($frame, '$JS.API.DIRECT.GET.ORDERS'),
        ));

        // The small max_payload forces more than one request, and no request's JSON payload (the part
        // max_payload bounds - not the PUB command/subject prefix) exceeds it. A single unchunked
        // request of all five subjects would exceed max_payload and be rejected by publish().
        self::assertGreaterThan(1, count($directGets));
        foreach ($directGets as $frame) {
            // PUB <subject> <reply> <len>\r\n<payload>\r\n - the payload follows the first CRLF.
            $payload = rtrim(explode("\r\n", $frame, 2)[1] ?? '', "\r\n");
            self::assertLessThanOrEqual($maxPayload, strlen($payload), 'a batched Direct Get payload exceeded max_payload');
        }

        // Every input subject appears in exactly one request - nothing lost or duplicated by the split.
        $seen = [];
        foreach ($subjects as $subject) {
            $hits = 0;
            foreach ($directGets as $frame) {
                if (str_contains($frame, '"' . $subject . '"')) {
                    $hits++;
                }
            }

            self::assertSame(1, $hits, sprintf('subject %s appeared in %d chunks', $subject, $hits));
            $seen[] = $subject;
        }

        self::assertCount(5, $seen);
    }

    /**
     * #110 regression: the per-chunk max_payload budget must count each subject's cost with the SAME
     * encoding the request is serialized with. json_encode escapes '/' to '\/' (and KV keys legally
     * contain '/'), so a slash-bearing subject encodes wider than strlen + 2 quotes. Estimating cost as
     * strlen + 3 under-counts every slash, packing too many subjects into a chunk whose real payload
     * then exceeds max_payload and is rejected by publish() - exactly the failure chunking prevents.
     *
     * Falsifies the strlen-based estimate: with these slash-heavy subjects and this small max_payload,
     * the under-count builds an oversized first chunk and publish() throws a ProtocolException before
     * any reply is read. The escaping-aware estimate keeps every chunk's real payload within budget.
     */
    public function testDirectGetLastForSubjectsChunkPayloadAccountsForJsonSlashEscaping(): void
    {
        $maxPayload = 400;
        // Slash-heavy subjects: strlen 27, but json_encode widens each of the 12 slashes by one byte.
        $subjects = [];
        for ($i = 0; $i < 20; $i++) {
            $subjects[] = 's' . $i . '.' . str_repeat('a/', 12) . 'z';
        }

        $reads = [
            sprintf('INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":%d,"headers":true}' . "\r\n", $maxPayload),
            "PONG\r\n",
        ];
        $eob = "NATS/1.0 204\r\n\r\n";
        // Over-seed EOB markers (one per possible chunk sid); unused frames are harmless.
        for ($sid = 1; $sid <= 20; $sid++) {
            $reads[] = sprintf("HMSG _INBOX.JS.DGET.c%d %d %d %d\r\n%s\r\n", $sid, $sid, strlen($eob), strlen($eob), $eob);
        }

        $transport = new FakeTransport($reads);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        // With the escaping-aware budget this completes; with strlen + 3 the oversized chunk's PUB throws.
        $messages = $client->jetStream()->directGetLastForSubjects('ORDERS', $subjects)->await();
        self::assertSame([], $messages);

        $directGets = array_values(array_filter(
            $transport->writes,
            static fn(string $frame): bool => str_contains($frame, '$JS.API.DIRECT.GET.ORDERS'),
        ));

        self::assertGreaterThan(1, count($directGets));
        foreach ($directGets as $frame) {
            $payload = rtrim(explode("\r\n", $frame, 2)[1] ?? '', "\r\n");
            self::assertLessThanOrEqual(
                $maxPayload,
                strlen($payload),
                'a batched Direct Get payload exceeded max_payload despite slash escaping',
            );
        }
    }

    /**
     * #110 regression: when the server does not advertise max_payload, maxPayload() returns 0 and the
     * chunker must fall back to the NATS default 1 MiB budget, NOT collapse onto 0. A modest ten-subject
     * list then fits ONE batched request.
     *
     * Falsifies the guard mutations on the fallback ternary (`$maxPayload > 0` -> `>= 0`, and the `&&`
     * -> `||`): either would select max_payload==0 as the budget (floored to a 1-byte budget), forcing
     * one request PER subject - ten DIRECT.GET PUBs instead of one.
     */
    public function testDirectGetLastForSubjectsUsesDefaultBudgetWhenServerAdvertisesNoMaxPayload(): void
    {
        $subjects = [];
        for ($i = 0; $i < 10; $i++) {
            $subjects[] = 'orders.k' . $i;
        }

        // INFO WITHOUT a max_payload field: ServerInfo::maxPayload defaults to 0 (maxPayload() -> 0).
        $reads = [
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"headers":true}' . "\r\n",
            "PONG\r\n",
        ];
        $eob = "NATS/1.0 204\r\n\r\n";
        // Over-seed one EOB per possible chunk sid: with the mutants each subject becomes its own chunk (10).
        for ($sid = 1; $sid <= 10; $sid++) {
            $reads[] = sprintf("HMSG _INBOX.JS.DGET.c%d %d %d %d\r\n%s\r\n", $sid, $sid, strlen($eob), strlen($eob), $eob);
        }

        $transport = new FakeTransport($reads);
        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();
        self::assertSame(0, $client->maxPayload());

        $messages = $client->jetStream()->directGetLastForSubjects('ORDERS', $subjects)->await();
        self::assertSame([], $messages);

        $directGets = array_values(array_filter(
            $transport->writes,
            static fn(string $frame): bool => str_contains($frame, '$JS.API.DIRECT.GET.ORDERS'),
        ));
        // Exactly ONE request: all ten subjects fit the 1 MiB fallback budget.
        self::assertCount(1, $directGets);
        self::assertStringContainsString('"batch":10', $directGets[0]);
    }

    /**
     * #110 regression: the per-chunk max_payload packing is byte-exact. Three 6-char slash-free subjects
     * each encode as `"o.aaaa"` (8 bytes) + 1 separator = 9 bytes. With max_payload 82 the budget is
     * 82 - 64 (envelope) = 18 = EXACTLY two subjects (2 * 9); the third overflows into a second chunk,
     * so the split is [2, 1].
     *
     * Falsifies two boundary mutations that would over-eagerly flush to [1, 1, 1] (three requests):
     * the fill comparison `> $payloadBudget` -> `>= $payloadBudget` (flushes AT the exact fit), and the
     * per-subject cost `+ 1` -> `+ 2` (inflates each subject so only one fits).
     */
    public function testDirectGetLastForSubjectsChunkBoundaryPacksToExactPayloadBudget(): void
    {
        $subjects = ['o.aaaa', 'o.bbbb', 'o.cccc'];

        $reads = [
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":82,"headers":true}' . "\r\n",
            "PONG\r\n",
        ];
        $eob = "NATS/1.0 204\r\n\r\n";
        for ($sid = 1; $sid <= 3; $sid++) {
            $reads[] = sprintf("HMSG _INBOX.JS.DGET.c%d %d %d %d\r\n%s\r\n", $sid, $sid, strlen($eob), strlen($eob), $eob);
        }

        $transport = new FakeTransport($reads);
        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $messages = $client->jetStream()->directGetLastForSubjects('ORDERS', $subjects)->await();
        self::assertSame([], $messages);

        $directGets = array_values(array_filter(
            $transport->writes,
            static fn(string $frame): bool => str_contains($frame, '$JS.API.DIRECT.GET.ORDERS'),
        ));
        self::assertCount(2, $directGets);
        self::assertStringContainsString('"multi_last":["o.aaaa","o.bbbb"]', $directGets[0]);
        self::assertStringContainsString('"batch":2', $directGets[0]);
        self::assertStringContainsString('"multi_last":["o.cccc"]', $directGets[1]);
        self::assertStringContainsString('"batch":1', $directGets[1]);
    }

    /**
     * #110 regression: one byte tighter, the packing must count every subject byte. With max_payload 81
     * the budget is 81 - 64 = 17 < 18, so even two 9-byte subjects no longer share a chunk - each subject
     * gets its own request, split [1, 1, 1].
     *
     * Falsifies the byte-accounting mutations that would let subjects share a chunk ([2, 1] or [1, 2]):
     * the initial `$currentBytes = 0` -> -1 (a phantom free byte in the first chunk), the flush-reset
     * `$currentBytes = 0` -> -1 (a phantom free byte in every later chunk), and the per-subject cost
     * `+ 1` -> `+ 0` / `- 1` (undercounting each subject).
     */
    public function testDirectGetLastForSubjectsChunkBoundaryCountsEverySubjectByte(): void
    {
        $subjects = ['o.aaaa', 'o.bbbb', 'o.cccc'];

        $reads = [
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":81,"headers":true}' . "\r\n",
            "PONG\r\n",
        ];
        $eob = "NATS/1.0 204\r\n\r\n";
        for ($sid = 1; $sid <= 3; $sid++) {
            $reads[] = sprintf("HMSG _INBOX.JS.DGET.c%d %d %d %d\r\n%s\r\n", $sid, $sid, strlen($eob), strlen($eob), $eob);
        }

        $transport = new FakeTransport($reads);
        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $messages = $client->jetStream()->directGetLastForSubjects('ORDERS', $subjects)->await();
        self::assertSame([], $messages);

        $directGets = array_values(array_filter(
            $transport->writes,
            static fn(string $frame): bool => str_contains($frame, '$JS.API.DIRECT.GET.ORDERS'),
        ));
        self::assertCount(3, $directGets);
        self::assertStringContainsString('"multi_last":["o.aaaa"]', $directGets[0]);
        self::assertStringContainsString('"multi_last":["o.bbbb"]', $directGets[1]);
        self::assertStringContainsString('"multi_last":["o.cccc"]', $directGets[2]);
        foreach ($directGets as $frame) {
            self::assertStringContainsString('"batch":1', $frame);
        }
    }

    /**
     * Verifies a batched Direct Get error status surfaces as a JetStreamException (issue #13).
     */
    public function testDirectGetBatchSurfacesError(): void
    {
        $err = "NATS/1.0 408 Request Timeout\r\n\r\n";

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
            sprintf("HMSG _INBOX.JS.DGET.x 1 %d %d\r\n%s\r\n", strlen($err), strlen($err), $err),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionCode(408);

        $client->jetStream()->directGetBatch('ORDERS', ['batch' => 10])->await();
    }

    /**
     * Verifies supportsBatchedDirectGet() still answers from the INFO version (NATS 2.11+) for callers that use
     * it, now that it is deprecated: KV getAll() / Object Store list() no longer call it (#110, #272). An
     * unknown/unparseable version answers false.
     */
    public function testSupportsBatchedDirectGetGatesOnServerVersion(): void
    {
        $cases = [
            '2.10.9' => false,            // pre-2.11: unsupported
            '2.11.0' => true,             // boundary: supported
            'v2.11.0' => true,            // leading 'v' consumed by v? - the MAJOR is match[1]==2, not
            // match[0]=="v2.11" ((int) of which is 0 -> would misread as < 2.11)
            '2.12.9' => true,
            '3.0.0' => true,
            '2.11.0-beta.1' => true,      // pre-release tag ignored, numeric prefix >= 2.11
            'dev-custom' => false,        // unparseable -> conservative fan-out fallback
            'x9.9' => false,              // leading non-digit: the ^ anchor forbids matching 9.9 mid-string,
            // so an unparseable prefix stays unsupported (fan-out fallback)
        ];

        foreach ($cases as $version => $expected) {
            $info = sprintf(
                'INFO {"server_id":"S1","server_name":"n1","version":"%s","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
                $version,
            );
            $client = $this->own(new NatsClient(new NatsOptions(), new FakeTransport([$info, "PONG\r\n"])));
            $client->connect()->await();

            self::assertSame($expected, $client->jetStream()->supportsBatchedDirectGet(), 'version ' . $version);
        }
    }

    /**
     * Verifies JetStream publish returns stream/sequence acknowledgment.
     */
    public function testPublishWithAck(): void
    {
        $ackPayload = '{"stream":"ORDERS","seq":42,"duplicate":false}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($ackPayload), $ackPayload),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $ack = $client->jetStream()->publish('orders.created', '{"id":1}')->await();

        self::assertSame('ORDERS', $ack->stream);
        self::assertSame(42, $ack->seq);
        self::assertFalse($ack->duplicate);
        self::assertStringStartsWith('PUB orders.created _INBOX.', $transport->writes[3]);
    }

    public function testPublishWrapsMalformedAckAsJetStreamException(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            "MSG _INBOX.a 1 7\r\nnotjson\r\n", // a non-JSON publish ack
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Malformed JetStream publish ack');
        $client->jetStream()->publish('orders.created', '{"id":1}')->await();
    }

    /**
     * Verifies JetStream publish maps API errors to JetStreamException.
     */
    public function testPublishMapsApiError(): void
    {
        $errorPayload = '{"error":{"code":500,"description":"publish failed"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($errorPayload), $errorPayload),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('publish failed');

        $client->jetStream()->publish('orders.created', '{"id":1}')->await();
    }

    /**
     * Verifies stream creation forwards additional stream configuration options.
     */
    public function testCreateStreamWithOptions(): void
    {
        $streamPayload = '{"config":{"name":"SCHED","subjects":["schedules.>","events.>"],"allow_msg_schedules":true}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($streamPayload), $streamPayload),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $client->jetStream()->createStream(
            'SCHED',
            ['schedules.>', 'events.>'],
            ['allow_msg_schedules' => true],
        )->await();

        self::assertStringContainsString('"allow_msg_schedules":true', $transport->writes[3]);
    }

    /**
     * Verifies a version-gated config field rejected by a strict server surfaces as a typed
     * UnsupportedFeatureException carrying the feature, required version, and the version the connected
     * server reports in INFO (for information only). The request goes out whatever that version (#272), and
     * the server's own rejection is what is mapped.
     */
    public function testUnsupportedFeatureRaisesTypedExceptionWithServerVersion(): void
    {
        $errorPayload = '{"error":{"code":400,"description":"invalid JSON: json: unknown field \"allow_atomic\""}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"custom-build","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($errorPayload), $errorPayload),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        try {
            $client->jetStream()->createStream('S', ['s.>'], ['allow_atomic' => true])->await();
            self::fail('Expected UnsupportedFeatureException');
        } catch (UnsupportedFeatureException $e) {
            self::assertSame('allow_atomic', $e->feature);
            self::assertSame('2.12', $e->requiredVersion);
            self::assertSame('custom-build', $e->serverVersion);
            self::assertSame(400, $e->getCode());
            // Still catchable as a JetStreamException (subclass).
            self::assertInstanceOf(JetStreamException::class, $e);
        }
    }

    /**
     * A JetStream context connected to a server advertising $version, whose API answers with $replies.
     *
     * @param list<string> $replies JSON reply payloads, one per JetStream API request.
     * @return array{JetStreamContext, FakeTransport}
     */
    private function jetStreamOnServer(string $version, array $replies = []): array
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"' . $version . '","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, array_map(
            static fn(string $payload): string => sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($payload), $payload),
            $replies,
        ));

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        return [$client->jetStream(), $transport];
    }

    /**
     * The JetStream API requests the transport has seen.
     *
     * @return list<string>
     */
    private static function jsApiWrites(FakeTransport $transport): array
    {
        return array_values(array_filter($transport->writes, static fn(string $write): bool => str_contains($write, '$JS.API.')));
    }

    /**
     * One case per call that sets a version-gated field or uses a feature that came after 2.10/2.11: the stream and
     * consumer calls with each gated config field, the scheduler features of 2.14, an atomic batch commit (2.12) and
     * a consumer reset (2.14), each with the replies of a JetStream API that serves it, as a newer meta leader or
     * stream host does, and the request line that must reach the server (#272).
     *
     * @return iterable<string,array{\Closure(JetStreamContext):\Amp\Future<mixed>,list<string>,string}>
     */
    public static function callsAnsweredByANewerJetStream(): iterable
    {
        yield 'createStream allow_msg_ttl + subject_delete_marker_ttl' => [static fn(JetStreamContext $js) => $js->createStream('OLD', ['old.>'], ['allow_msg_ttl' => true, 'subject_delete_marker_ttl' => 60_000_000_000]), ['{"config":{"name":"OLD","subjects":["old.>"],"allow_msg_ttl":true,"subject_delete_marker_ttl":60000000000}}'], 'PUB $JS.API.STREAM.CREATE.OLD '];
        yield 'createStream allow_msg_counter' => [static fn(JetStreamContext $js) => $js->createStream('OLD', ['old.>'], ['allow_msg_counter' => true, 'allow_direct' => true]), ['{"config":{"name":"OLD","subjects":["old.>"],"allow_msg_counter":true,"allow_direct":true}}'], 'PUB $JS.API.STREAM.CREATE.OLD '];
        yield 'createStream allow_msg_schedules' => [static fn(JetStreamContext $js) => $js->createStream('OLD', ['old.>'], ['allow_msg_schedules' => true]), ['{"config":{"name":"OLD","subjects":["old.>"],"allow_msg_schedules":true}}'], 'PUB $JS.API.STREAM.CREATE.OLD '];
        yield 'createStream allow_atomic' => [static fn(JetStreamContext $js) => $js->createStream('OLD', ['old.>'], ['allow_atomic' => true]), ['{"config":{"name":"OLD","subjects":["old.>"],"allow_atomic":true}}'], 'PUB $JS.API.STREAM.CREATE.OLD '];
        yield 'addStream allow_msg_ttl' => [static fn(JetStreamContext $js) => $js->addStream(StreamConfiguration::create('OLD')->subjects('old.>')->set('allow_msg_ttl', true)), ['{"config":{"name":"OLD","subjects":["old.>"],"allow_msg_ttl":true}}'], 'PUB $JS.API.STREAM.CREATE.OLD '];
        yield 'updateStream allow_msg_counter' => [static fn(JetStreamContext $js) => $js->updateStream('OLD', ['subjects' => ['old.>'], 'allow_msg_counter' => true]), ['{"config":{"name":"OLD","subjects":["old.>"],"allow_msg_counter":true}}'], 'PUB $JS.API.STREAM.UPDATE.OLD '];
        yield 'createOrUpdateStream allow_msg_schedules' => [static fn(JetStreamContext $js) => $js->createOrUpdateStream('OLD', ['old.>'], ['allow_msg_schedules' => true]), ['{"config":{"name":"OLD","subjects":["old.>"],"allow_msg_schedules":true}}'], 'PUB $JS.API.STREAM.CREATE.OLD '];
        yield 'createConsumer priority_groups + priority_policy' => [static fn(JetStreamContext $js) => $js->createConsumer('ORDERS', 'PROC', null, ['priority_groups' => ['g1'], 'priority_policy' => 'overflow']), ['{"stream_name":"ORDERS","name":"PROC","config":{"durable_name":"PROC","priority_groups":["g1"],"priority_policy":"overflow"}}'], 'PUB $JS.API.CONSUMER.'];
        yield 'createConsumer filter_subjects' => [static fn(JetStreamContext $js) => $js->createConsumer('ORDERS', 'PROC', null, ['filter_subjects' => ['orders.eu.>', 'orders.us.>']]), ['{"stream_name":"ORDERS","name":"PROC","config":{"durable_name":"PROC","filter_subjects":["orders.eu.>","orders.us.>"]}}'], 'PUB $JS.API.CONSUMER.'];
        yield 'addConsumer filter_subjects' => [static fn(JetStreamContext $js) => $js->addConsumer('ORDERS', ConsumerConfiguration::create()->durable('PROC')->filterSubjects(['orders.eu.>', 'orders.us.>'])), ['{"stream_name":"ORDERS","name":"PROC","config":{"durable_name":"PROC","filter_subjects":["orders.eu.>","orders.us.>"]}}'], 'PUB $JS.API.CONSUMER.'];
        yield 'createEphemeralConsumer priority_* with priority_timeout' => [static fn(JetStreamContext $js) => $js->createEphemeralConsumer('ORDERS', null, ['priority_groups' => ['g1'], 'priority_policy' => 'pinned_client', 'priority_timeout' => 30_000_000_000]), ['{"stream_name":"ORDERS","name":"eph1","config":{"priority_groups":["g1"],"priority_policy":"pinned_client","priority_timeout":30000000000}}'], 'PUB $JS.API.CONSUMER.'];
        yield 'createPushConsumer filter_subjects' => [static fn(JetStreamContext $js) => $js->createPushConsumer('ORDERS', 'PUSH', '_INBOX.deliver', null, ['filter_subjects' => ['orders.eu.>', 'orders.us.>']]), ['{"stream_name":"ORDERS","name":"PUSH","config":{"durable_name":"PUSH","deliver_subject":"_INBOX.deliver","filter_subjects":["orders.eu.>","orders.us.>"]}}'], 'PUB $JS.API.CONSUMER.'];
        yield 'createEphemeralPushConsumer filter_subjects' => [static fn(JetStreamContext $js) => $js->createEphemeralPushConsumer('ORDERS', '_INBOX.deliver', null, ['filter_subjects' => ['orders.eu.>', 'orders.us.>']]), ['{"stream_name":"ORDERS","name":"eph2","config":{"deliver_subject":"_INBOX.deliver","filter_subjects":["orders.eu.>","orders.us.>"]}}'], 'PUB $JS.API.CONSUMER.'];
        yield 'publishScheduled @every' => [static fn(JetStreamContext $js) => $js->publishScheduled('schedules.tick', 'events.tick', 'p', Schedule::every('5m')), ['{"stream":"SCHED","seq":1}'], 'HPUB schedules.tick '];
        yield 'publishScheduled cron with a time zone' => [static fn(JetStreamContext $js) => $js->publishScheduled('schedules.tick', 'events.tick', 'p', Schedule::cron('0 0 * * * *'), timeZone: 'Europe/Warsaw'), ['{"stream":"SCHED","seq":1}'], 'HPUB schedules.tick '];
        yield 'publishScheduled @at with a source' => [static fn(JetStreamContext $js) => $js->publishScheduled('schedules.tick', 'events.tick', 'p', '@at 2030-01-01T00:00:00Z', source: 'sensors.temperature'), ['{"stream":"SCHED","seq":1}'], 'HPUB schedules.tick '];
        yield 'publishScheduled @at with rollup' => [static fn(JetStreamContext $js) => $js->publishScheduled('schedules.tick', 'events.tick', 'p', '@at 2030-01-01T00:00:00Z', rollup: true), ['{"stream":"SCHED","seq":1}'], 'HPUB schedules.tick '];
        yield 'atomic batch commit' => [static fn(JetStreamContext $js) => $js->batch('b1')->add('atom.a', '1')->add('atom.b', '2')->commit(), ['', '{"stream":"ATOM","seq":2,"batch":"b1","count":2}'], 'HPUB atom.a '];
        yield 'resetConsumer to a sequence' => [static fn(JetStreamContext $js) => $js->resetConsumer('ORDERS', 'PROC', 42), ['{"type":"io.nats.jetstream.api.v1.consumer_reset_response","stream_name":"ORDERS","name":"PROC","config":{"durable_name":"PROC","deliver_policy":"all","ack_policy":"explicit"},"reset_seq":42}'], 'PUB $JS.API.CONSUMER.RESET.ORDERS.PROC '];
    }

    /**
     * Verifies no request depends on the server version INFO reports (ADR-44 revision 4, #272): with a connected
     * server whose INFO reports 2.10.29 or 2.11.17 while the JetStream API answers as a newer server (the meta
     * leader or the stream's host in a cluster under a rolling upgrade), every call is sent and succeeds, and the
     * bytes written are the same as when INFO reports 2.14.10. Up to 2.36.7 each of these calls but the four
     * filter_subjects ones was refused before anything was sent.
     *
     * @param \Closure(JetStreamContext):\Amp\Future<mixed> $call
     * @param list<string>                                  $replies
     */
    #[DataProvider('callsAnsweredByANewerJetStream')]
    public function testACallIsSentAndSucceedsWhateverServerVersionInfoReports(\Closure $call, array $replies, string $request): void
    {
        $sent = [];
        foreach (['2.10.29', '2.11.17', '2.14.10'] as $version) {
            [$js, $transport] = $this->jetStreamOnServer($version, $replies);

            self::assertNotNull($call($js)->await(), $version);

            $requests = array_values(array_filter($transport->writes, static fn(string $write): bool => str_starts_with($write, $request)));
            self::assertCount(1, $requests, sprintf('the request went out once on %s', $version));
            // Everything after the CONNECT + PING handshake, with the random inbox names left out.
            $sent[$version] = preg_replace('/_INBOX\.\S+/', '_INBOX.*', array_slice($transport->writes, 2));
        }

        self::assertSame($sent['2.14.10'], $sent['2.10.29'], 'the same bytes go out whatever version INFO reports');
        self::assertSame($sent['2.14.10'], $sent['2.11.17'], 'the same bytes go out whatever version INFO reports');
    }

    /**
     * Verifies that on a server whose version cannot be parsed, a stream create whose returned config
     * lacks a requested gated field fails with an UnsupportedFeatureException naming the field and saying
     * only what the reply shows: the stream exists without it, and may have existed before (#266).
     */
    public function testCreateStreamFailsWhenReplyDropsGatedFieldOnUnparseableVersion(): void
    {
        [$js, $transport] = $this->jetStreamOnServer('synadia-custom', [
            '{"config":{"name":"CNT","subjects":["cnt.>"],"allow_direct":true},"state":{"messages":0}}',
        ]);

        try {
            $js->createStream('CNT', ['cnt.>'], ['allow_msg_counter' => true, 'allow_direct' => true])->await();
            self::fail('Expected UnsupportedFeatureException');
        } catch (UnsupportedFeatureException $e) {
            self::assertSame('allow_msg_counter', $e->feature);
            self::assertSame('2.12', $e->requiredVersion);
            self::assertSame('synadia-custom', $e->serverVersion);
            self::assertSame(
                'The "allow_msg_counter" feature requires NATS server 2.12+, and the server (connected server reports synadia-custom) ignored the field: stream "CNT" exists without it (it may have existed before this request: inspect it before changing or deleting it)',
                $e->getMessage(),
            );
        }

        self::assertCount(1, self::jsApiWrites($transport));
    }

    /**
     * Verifies persist_mode (nats-server 2.12, #380): on a server that drops the field (2.10, 2.11),
     * createStream() with `persist_mode: async` throws UnsupportedFeatureException with the exact
     * message saying the stream exists without it, after exactly one API request.
     */
    public function testCreateStreamFailsWhenPersistModeIsDroppedOnAnOlderServer(): void
    {
        [$js, $transport] = $this->jetStreamOnServer('2.11.17', [
            '{"config":{"name":"PM","subjects":["pm.>"]},"state":{"messages":0}}',
        ]);

        try {
            $js->createStream('PM', ['pm.>'], ['persist_mode' => 'async'])->await();
            self::fail('Expected UnsupportedFeatureException');
        } catch (UnsupportedFeatureException $e) {
            self::assertSame('persist_mode', $e->feature);
            self::assertSame('2.12', $e->requiredVersion);
            self::assertSame('2.11.17', $e->serverVersion);
            self::assertStringContainsString('ignored the field: stream "PM" exists without it', $e->getMessage());
        }

        self::assertCount(1, self::jsApiWrites($transport));
    }

    /**
     * Verifies a createStream() that explicitly asks for `persist_mode: default` succeeds against a
     * 2.15.3 reply that, like every 2.12+ server, never echoes the default: `'default'` is not a
     * request for the feature, so the reply check lets it through (#380).
     */
    public function testCreateStreamWithDefaultPersistModeSucceedsWhenTheReplyOmitsIt(): void
    {
        [$js, $transport] = $this->jetStreamOnServer('2.15.3', [
            '{"config":{"name":"PM","subjects":["pm.>"]},"state":{"messages":0}}',
        ]);

        self::assertSame('PM', $js->createStream('PM', ['pm.>'], ['persist_mode' => 'default'])->await()->name);

        self::assertCount(1, self::jsApiWrites($transport));
    }

    /**
     * Verifies the reply check covers addStream() and updateStream() (#266).
     */
    public function testAddAndUpdateStreamFailWhenReplyDropsGatedField(): void
    {
        [$js] = $this->jetStreamOnServer('synadia-custom', [
            '{"config":{"name":"TTL","subjects":["ttl.>"]}}',
            '{"config":{"name":"TTL","subjects":["ttl.>"],"allow_msg_ttl":false}}',
        ]);

        try {
            $js->addStream(StreamConfiguration::create('TTL')->subjects('ttl.>')->set('allow_msg_ttl', true))->await();
            self::fail('Expected UnsupportedFeatureException');
        } catch (UnsupportedFeatureException $e) {
            self::assertSame('allow_msg_ttl', $e->feature);
            self::assertStringContainsString('ignored the field: stream "TTL" exists without it', $e->getMessage());
        }

        try {
            $js->updateStream('TTL', ['subjects' => ['ttl.>'], 'allow_msg_ttl' => true])->await();
            self::fail('Expected UnsupportedFeatureException');
        } catch (UnsupportedFeatureException $e) {
            self::assertSame('allow_msg_ttl', $e->feature);
            self::assertStringContainsString('ignored the field: stream "TTL" exists without it', $e->getMessage());
        }
    }

    /**
     * @return iterable<string,array{string,\Closure(JetStreamContext):\Amp\Future<mixed>,string,string}>
     */
    public static function gatedRequestsAnsweredWithoutAConfig(): iterable
    {
        yield 'createStream, no config' => ['{"state":{"messages":0}}', static fn(JetStreamContext $js) => $js->createStream('CNT', ['cnt.>'], ['allow_msg_counter' => true]), 'allow_msg_counter', 'stream "CNT"'];
        yield 'createStream, config null' => ['{"config":null,"state":{"messages":0}}', static fn(JetStreamContext $js) => $js->createStream('CNT', ['cnt.>'], ['allow_msg_counter' => true]), 'allow_msg_counter', 'stream "CNT"'];
        yield 'addStream, empty config' => ['{"config":{}}', static fn(JetStreamContext $js) => $js->addStream(StreamConfiguration::create('TTL')->subjects('ttl.>')->set('allow_msg_ttl', true)), 'allow_msg_ttl', 'stream "TTL"'];
        yield 'updateStream, no config' => ['{"state":{"messages":3}}', static fn(JetStreamContext $js) => $js->updateStream('TTL', ['subjects' => ['ttl.>'], 'subject_delete_marker_ttl' => -1]), 'subject_delete_marker_ttl', 'stream "TTL"'];
        yield 'createConsumer, no config' => ['{"stream_name":"ORDERS","name":"PROC"}', static fn(JetStreamContext $js) => $js->createConsumer('ORDERS', 'PROC', null, ['priority_groups' => ['g1'], 'priority_policy' => 'overflow']), 'priority_groups', 'consumer "PROC" on stream "ORDERS"'];
        yield 'createConsumer, no name and no config' => ['{"stream_name":"ORDERS"}', static fn(JetStreamContext $js) => $js->createConsumer('ORDERS', 'PROC', null, ['priority_groups' => ['g1'], 'priority_policy' => 'overflow']), 'priority_groups', 'consumer "PROC" on stream "ORDERS"'];
        yield 'createEphemeralConsumer, no name and config null' => ['{"stream_name":"ORDERS","config":null}', static fn(JetStreamContext $js) => $js->createEphemeralConsumer('ORDERS', null, ['filter_subjects' => ['orders.eu.>', 'orders.us.>']]), 'filter_subjects', 'the consumer on stream "ORDERS"'];
    }

    /**
     * Verifies a stream or consumer call that asks for a gated feature fails when the server's reply
     * carries no config (missing, null or empty): nothing confirms the feature, so the exception says
     * the request was sent and the state of the stream or consumer is unknown, after exactly one API
     * request (#266).
     *
     * @param \Closure(JetStreamContext):\Amp\Future<mixed> $call
     */
    #[DataProvider('gatedRequestsAnsweredWithoutAConfig')]
    public function testGatedRequestFailsWhenReplyCarriesNoConfig(string $reply, \Closure $call, string $feature, string $target): void
    {
        [$js, $transport] = $this->jetStreamOnServer('synadia-custom', [$reply]);

        try {
            $call($js)->await();
            self::fail('Expected UnsupportedFeatureException');
        } catch (UnsupportedFeatureException $e) {
            self::assertSame($feature, $e->feature);
            self::assertSame('synadia-custom', $e->serverVersion);
            self::assertStringContainsString(
                sprintf('carries no config to confirm it: the request was sent and the state of %s is unknown (inspect it before changing or deleting it)', $target),
                $e->getMessage(),
            );
        }

        self::assertCount(1, self::jsApiWrites($transport));
    }

    /**
     * Verifies a negative subject_delete_marker_ttl is a request for the feature, not "markers off": it is sent
     * whatever version INFO reports (here 2.10.29, #272), and an old responder that drops it fails the reply check,
     * as one behind an unparseable version does. Zero still asks for nothing (#266).
     */
    public function testNegativeMarkerTtlCannotSilentlyPassAnOldServer(): void
    {
        foreach (['2.10.29', 'synadia-custom'] as $version) {
            [$js, $transport] = $this->jetStreamOnServer($version, [
                '{"config":{"name":"NEG","subjects":["neg.>"]}}',
                '{"config":{"name":"ZERO","subjects":["zero.>"]}}',
            ]);

            try {
                $js->createStream('NEG', ['neg.>'], ['subject_delete_marker_ttl' => -1])->await();
                self::fail('Expected UnsupportedFeatureException on ' . $version);
            } catch (UnsupportedFeatureException $e) {
                self::assertSame('subject_delete_marker_ttl', $e->feature, $version);
                self::assertStringContainsString('ignored the field: stream "NEG" exists without it', $e->getMessage(), $version);
            }

            $info = $js->createStream('ZERO', ['zero.>'], ['subject_delete_marker_ttl' => 0])->await();
            self::assertSame('ZERO', $info->name, $version);
            self::assertCount(2, self::jsApiWrites($transport), $version);
        }
    }

    /**
     * Verifies a negative priority_timeout is not a request for the feature: 2.12.15 answers an overflow
     * consumer's -1 with a config that has no priority_timeout (it treats a negative value as unset),
     * and that create succeeds. Guard against reading every negative number as a request (#266).
     */
    public function testNegativePriorityTimeoutIsNotARequestForTheFeature(): void
    {
        [$js, $transport] = $this->jetStreamOnServer('2.12.15', [
            '{"stream_name":"ORDERS","name":"OVF","config":{"durable_name":"OVF","ack_policy":"explicit","priority_groups":["g1"],"priority_policy":"overflow"}}',
        ]);

        $consumer = $js->createConsumer('ORDERS', 'OVF', null, ['priority_groups' => ['g1'], 'priority_policy' => 'overflow', 'priority_timeout' => -1])->await();

        self::assertSame('OVF', $consumer->name);
        self::assertCount(1, self::jsApiWrites($transport));
    }

    /**
     * Verifies a request that asks for no gated feature still accepts a reply without a config, as
     * before #266: the reply check only judges requests for a feature.
     */
    public function testRequestForNoGatedFeatureAcceptsReplyWithoutConfig(): void
    {
        [$js] = $this->jetStreamOnServer('synadia-custom', [
            '{"state":{"messages":0}}',
            '{"stream_name":"PLAIN","name":"PROC"}',
        ]);

        $info = $js->createStream('PLAIN', ['plain.>'], ['allow_msg_ttl' => false, 'subject_delete_marker_ttl' => 0])->await();
        self::assertSame('', $info->name);

        $consumer = $js->createConsumer('PLAIN', 'PROC', null, ['max_deliver' => 3, 'priority_timeout' => 0])->await();
        self::assertSame('PROC', $consumer->name);
    }

    /**
     * Verifies createOrUpdateStream() does not fall back to an update when the create's reply shows the
     * server dropped a gated field: the failure is the feature's, not a name in use (#266).
     */
    public function testCreateOrUpdateStreamDoesNotRetryAsUpdateWhenReplyDropsGatedField(): void
    {
        [$js, $transport] = $this->jetStreamOnServer('synadia-custom', [
            '{"config":{"name":"SCHED","subjects":["sched.>"]}}',
            '{"config":{"name":"SCHED","subjects":["sched.>"],"allow_msg_schedules":true}}',
        ]);

        try {
            $js->createOrUpdateStream('SCHED', ['sched.>'], ['allow_msg_schedules' => true])->await();
            self::fail('Expected UnsupportedFeatureException');
        } catch (UnsupportedFeatureException $e) {
            self::assertSame('allow_msg_schedules', $e->feature);
        }

        $writes = self::jsApiWrites($transport);
        self::assertCount(1, $writes);
        self::assertStringContainsString('$JS.API.STREAM.CREATE.SCHED', $writes[0]);
    }

    /**
     * Verifies the reply check also runs on a server new enough by its version: a JetStream API
     * answered by an older server (a mixed-version cluster) still drops the field (#266).
     */
    public function testCreateStreamFailsWhenReplyDropsGatedFieldOnNewEnoughVersion(): void
    {
        [$js] = $this->jetStreamOnServer('2.12.1', [
            '{"config":{"name":"ATOM","subjects":["atom.>"]}}',
        ]);

        try {
            $js->createStream('ATOM', ['atom.>'], ['allow_atomic' => true])->await();
            self::fail('Expected UnsupportedFeatureException');
        } catch (UnsupportedFeatureException $e) {
            self::assertSame('allow_atomic', $e->feature);
            self::assertSame('2.12.1', $e->serverVersion);
            self::assertStringContainsString('(connected server reports 2.12.1)', $e->getMessage());
        }
    }

    /**
     * Verifies the consumer create paths fail when the returned config lacks a requested gated field,
     * naming the consumer from the reply and its stream (#266).
     */
    public function testCreateConsumerFailsWhenReplyDropsGatedField(): void
    {
        [$js] = $this->jetStreamOnServer('synadia-custom', [
            '{"stream_name":"ORDERS","name":"PROC","config":{"durable_name":"PROC","ack_policy":"explicit"}}',
            '{"stream_name":"ORDERS","name":"eph1","config":{"ack_policy":"explicit"}}',
        ]);

        try {
            $js->createConsumer('ORDERS', 'PROC', null, ['priority_groups' => ['g1'], 'priority_policy' => 'overflow'])->await();
            self::fail('Expected UnsupportedFeatureException');
        } catch (UnsupportedFeatureException $e) {
            self::assertSame('priority_groups', $e->feature);
            self::assertSame('2.11', $e->requiredVersion);
            self::assertSame(
                'The "priority_groups" feature requires NATS server 2.11+, and the server (connected server reports synadia-custom) ignored the field: consumer "PROC" on stream "ORDERS" exists without it (it may have existed before this request: inspect it before changing or deleting it)',
                $e->getMessage(),
            );
        }

        try {
            $js->createEphemeralConsumer('ORDERS', null, ['filter_subjects' => ['orders.eu.>', 'orders.us.>']])->await();
            self::fail('Expected UnsupportedFeatureException');
        } catch (UnsupportedFeatureException $e) {
            self::assertSame('filter_subjects', $e->feature);
            self::assertStringContainsString('ignored the field: consumer "eph1" on stream "ORDERS" exists without it', $e->getMessage());
        }
    }

    /**
     * Verifies createConsumer() fails for pause_until on a server that drops it from its reply (#360);
     * run on `main` first, it fails there too, since `pause_until` was not a version-gated field yet.
     */
    public function testCreateConsumerFailsWhenReplyDropsPauseUntil(): void
    {
        [$js, $transport] = $this->jetStreamOnServer('2.10.29', [
            '{"stream_name":"ORDERS","name":"PROC","config":{"durable_name":"PROC","ack_policy":"explicit"}}',
        ]);

        try {
            $js->createConsumer('ORDERS', 'PROC', null, ['pause_until' => '2030-01-01T00:00:00Z'])->await();
            self::fail('Expected UnsupportedFeatureException');
        } catch (UnsupportedFeatureException $e) {
            self::assertSame('pause_until', $e->feature);
            self::assertSame('2.11', $e->requiredVersion);
            self::assertSame(
                'The "pause_until" feature requires NATS server 2.11+, and the server (connected server reports 2.10.29) ignored the field: consumer "PROC" on stream "ORDERS" exists without it (it may have existed before this request: inspect it before changing or deleting it)',
                $e->getMessage(),
            );
        }

        self::assertCount(1, self::jsApiWrites($transport));
    }

    /**
     * Verifies createConsumer() with pause_until succeeds, returning the ConsumerInfo, when the reply
     * confirms the field (#360).
     */
    public function testCreateConsumerWithPauseUntilSucceedsWhenReplyConfirmsIt(): void
    {
        [$js, $transport] = $this->jetStreamOnServer('2.11.17', [
            '{"stream_name":"ORDERS","name":"PROC","config":{"durable_name":"PROC","ack_policy":"explicit","pause_until":"2030-01-01T00:00:00Z"},"paused":true}',
        ]);

        $info = $js->createConsumer('ORDERS', 'PROC', null, ['pause_until' => '2030-01-01T00:00:00Z'])->await();

        self::assertSame('PROC', $info->name);
        self::assertCount(1, self::jsApiWrites($transport));
    }

    /**
     * Verifies the reply check names the consumer the reply describes, not the one the request asked
     * for, when the two differ: the message reports what the reply shows (#266).
     */
    public function testConsumerReplyCheckNamesTheConsumerTheReplyDescribes(): void
    {
        [$js] = $this->jetStreamOnServer('synadia-custom', [
            '{"stream_name":"ORDERS","name":"PROC-AS-STORED","config":{"durable_name":"PROC-AS-STORED","ack_policy":"explicit"}}',
        ]);

        try {
            $js->createConsumer('ORDERS', 'PROC', null, ['priority_groups' => ['g1'], 'priority_policy' => 'overflow'])->await();
            self::fail('Expected UnsupportedFeatureException');
        } catch (UnsupportedFeatureException $e) {
            self::assertStringContainsString('consumer "PROC-AS-STORED" on stream "ORDERS" exists without it', $e->getMessage());
        }
    }

    /**
     * Verifies a server new enough for the requested fields, whose reply echoes them, creates the
     * stream and the consumer as before (#266).
     */
    public function testGatedFieldsOnNewEnoughServerThatEchoesThemSucceed(): void
    {
        [$js, $transport] = $this->jetStreamOnServer('2.11.17', [
            '{"config":{"name":"TTL","subjects":["ttl.>"],"allow_msg_ttl":true,"subject_delete_marker_ttl":60000000000},"state":{"messages":0}}',
            '{"stream_name":"TTL","name":"PROC","config":{"durable_name":"PROC","priority_groups":["g1"],"priority_policy":"overflow"}}',
        ]);

        $info = $js->createStream('TTL', ['ttl.>'], ['allow_msg_ttl' => true, 'subject_delete_marker_ttl' => 60_000_000_000])->await();
        self::assertSame('TTL', $info->name);

        $consumer = $js->createConsumer('TTL', 'PROC', null, ['priority_groups' => ['g1'], 'priority_policy' => 'overflow'])->await();
        self::assertSame('PROC', $consumer->name);

        self::assertCount(2, self::jsApiWrites($transport));
    }

    /**
     * Verifies gated fields set to their defaults (false, 0, 'none') are not a request for the feature:
     * an old server gets the request, and a reply without the fields is accepted (#266).
     */
    public function testGatedFieldsAtTheirDefaultsAreNotARequestForTheFeature(): void
    {
        [$js, $transport] = $this->jetStreamOnServer('2.10.29', [
            '{"config":{"name":"PLAIN","subjects":["plain.>"]},"state":{"messages":0}}',
        ]);

        $info = $js->createStream('PLAIN', ['plain.>'], [
            'allow_msg_ttl' => false,
            'subject_delete_marker_ttl' => 0,
            'allow_atomic' => false,
            'allow_msg_counter' => false,
            'allow_msg_schedules' => false,
        ])->await();

        self::assertSame('PLAIN', $info->name);
        self::assertCount(1, self::jsApiWrites($transport));
    }

    /**
     * Verifies scheduled publish sends scheduler headers through HPUB request.
     */
    public function testPublishScheduled(): void
    {
        $ackPayload = '{"stream":"SCHED","seq":7,"duplicate":false}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($ackPayload), $ackPayload),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $when = new DateTimeImmutable('2030-01-01 00:00:00', new DateTimeZone('UTC'));

        $ack = $client->jetStream()->publishScheduled(
            'schedules.orders.one',
            'events.orders',
            '{"event":"scheduled"}',
            Schedule::at($when),
            '5m',
        )->await();

        self::assertSame('SCHED', $ack->stream);
        self::assertSame(7, $ack->seq);
        self::assertStringStartsWith('HPUB schedules.orders.one _INBOX.', $transport->writes[3]);
        self::assertStringContainsString('Nats-Schedule:@at 2030-01-01T00:00:00Z', $transport->writes[3]);
        self::assertStringContainsString('Nats-Schedule-Target:events.orders', $transport->writes[3]);
        self::assertStringContainsString('Nats-Schedule-TTL:5m', $transport->writes[3]);
    }

    /**
     * Verifies malformed schedule expressions are rejected before request dispatch.
     */
    public function testPublishScheduledRejectsUnsupportedPattern(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Unsupported schedule expression');

        try {
            $client->jetStream()->publishScheduled(
                'schedules.orders.one',
                'events.orders',
                '{"event":"scheduled"}',
                'not-a-schedule',
            )->await();
        } finally {
            self::assertCount(2, $transport->writes);
        }
    }

    /**
     * Verifies a recurring "@every" schedule emits the scheduler headers, including the optional
     * source and rollup headers, on a server that has them (2.14+).
     */
    public function testPublishScheduledEveryWithSourceAndRollup(): void
    {
        $ackPayload = '{"stream":"SCHED","seq":9,"duplicate":false}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.14.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($ackPayload), $ackPayload),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $client->jetStream()->publishScheduled(
            'schedules.heartbeat',
            'events.heartbeat',
            '{"event":"tick"}',
            Schedule::every('1h'),
            source: 'cluster-a',
            rollup: true,
        )->await();

        self::assertStringContainsString('Nats-Schedule:@every 1h', $transport->writes[3]);
        self::assertStringContainsString('Nats-Schedule-Target:events.heartbeat', $transport->writes[3]);
        self::assertStringContainsString('Nats-Schedule-Source:cluster-a', $transport->writes[3]);
        self::assertStringContainsString('Nats-Schedule-Rollup:sub', $transport->writes[3]);
        self::assertStringNotContainsString('Nats-Schedule-Time-Zone', $transport->writes[3]);
    }

    /**
     * Verifies a cron schedule emits the cron expression plus the time-zone header (2.14+ server).
     */
    public function testPublishScheduledCronWithTimeZone(): void
    {
        $ackPayload = '{"stream":"SCHED","seq":10,"duplicate":false}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.14.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($ackPayload), $ackPayload),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $client->jetStream()->publishScheduled(
            'schedules.report',
            'events.report',
            '{"event":"daily"}',
            Schedule::cron('0 0 0 * * *'),
            timeZone: 'Europe/Warsaw',
        )->await();

        self::assertStringContainsString('Nats-Schedule:0 0 0 * * *', $transport->writes[3]);
        self::assertStringContainsString('Nats-Schedule-Time-Zone:Europe/Warsaw', $transport->writes[3]);
    }

    /**
     * Verifies a predefined alias schedule (ADR-51) reaches the wire and may carry a time zone (2.14+ server).
     */
    public function testPublishScheduledPredefinedAlias(): void
    {
        $ackPayload = '{"stream":"SCHED","seq":11,"duplicate":false}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.14.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($ackPayload), $ackPayload),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $client->jetStream()->publishScheduled(
            'schedules.report',
            'events.report',
            '{"event":"daily"}',
            Schedule::predefined('daily'),
            timeZone: 'Europe/Warsaw',
        )->await();

        self::assertStringContainsString('Nats-Schedule:@daily', $transport->writes[3]);
        self::assertStringContainsString('Nats-Schedule-Time-Zone:Europe/Warsaw', $transport->writes[3]);
    }

    /**
     * Verifies an @at schedule with a numeric RFC3339 offset (not just "Z") reaches the wire.
     */
    public function testPublishScheduledAtWithTimezoneOffset(): void
    {
        $ackPayload = '{"stream":"SCHED","seq":12,"duplicate":false}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($ackPayload), $ackPayload),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $client->jetStream()->publishScheduled(
            'schedules.orders.one',
            'events.orders',
            '{"event":"scheduled"}',
            '@at 2030-01-01T02:00:00+02:00',
        )->await();

        self::assertStringContainsString('Nats-Schedule:@at 2030-01-01T02:00:00+02:00', $transport->writes[3]);
    }

    /**
     * Verifies a time zone supplied with a non-cron schedule is rejected before dispatch.
     */
    public function testPublishScheduledRejectsTimeZoneForNonCron(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Nats-Schedule-Time-Zone is only valid for cron');

        try {
            $client->jetStream()->publishScheduled(
                'schedules.heartbeat',
                'events.heartbeat',
                '{"event":"tick"}',
                Schedule::every('1h'),
                timeZone: 'Europe/Warsaw',
            )->await();
        } finally {
            self::assertCount(2, $transport->writes);
        }
    }

    /**
     * Verifies publish with a de-duplication id emits the Nats-Msg-Id header (issue #11).
     */
    public function testPublishWithMsgId(): void
    {
        $ackPayload = '{"stream":"ORDERS","seq":43,"duplicate":true}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($ackPayload), $ackPayload),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $ack = $client->jetStream()->publish('orders.created', '{"id":1}', msgId: 'order-1')->await();

        self::assertTrue($ack->duplicate);
        self::assertStringStartsWith('HPUB orders.created _INBOX.', $transport->writes[3]);
        self::assertStringContainsString('Nats-Msg-Id:order-1', $transport->writes[3]);
    }

    /**
     * Verifies publish emits optimistic-concurrency expectation headers (#16).
     */
    public function testPublishWithExpectationHeaders(): void
    {
        $ackPayload = '{"stream":"ORDERS","seq":43,"duplicate":false}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($ackPayload), $ackPayload),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $client->jetStream()->publish(
            'orders.created',
            '{"id":1}',
            expectedStream: 'ORDERS',
            expectedLastSequence: 42,
            expectedLastSubjectSequence: 0,
            expectedLastMsgId: 'order-41',
        )->await();

        $hpub = $transport->writes[3];
        self::assertStringStartsWith('HPUB orders.created _INBOX.', $hpub);
        self::assertStringContainsString('Nats-Expected-Stream:ORDERS', $hpub);
        self::assertStringContainsString('Nats-Expected-Last-Sequence:42', $hpub);
        self::assertStringContainsString('Nats-Expected-Last-Subject-Sequence:0', $hpub);
        self::assertStringContainsString('Nats-Expected-Last-Msg-Id:order-41', $hpub);
    }

    /**
     * Verifies a precondition mismatch (error ack) surfaces as a JetStreamException and is NOT retried (#16).
     */
    public function testPublishExpectationMismatchThrows(): void
    {
        $errorAck = '{"error":{"code":400,"err_code":10071,"description":"wrong last sequence: 5"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($errorAck), $errorAck),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('wrong last sequence');
        $client->jetStream()->publish('orders.created', '{"id":1}', expectedLastSequence: 99)->await();
    }

    /**
     * Verifies a publish that hits a transient no-responders (503) is retried and then succeeds (#29).
     */
    public function testPublishRetriesOnNoResponders(): void
    {
        $status = "NATS/1.0 503\r\n\r\n";
        $ackPayload = '{"stream":"ORDERS","seq":50,"duplicate":false}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            // First publish request -> 503 no-responders on inbox sid 1.
            'HMSG _INBOX.a 1 ' . strlen($status) . ' ' . strlen($status) . "\r\n" . $status . "\r\n",
            // Retry publish request -> success ack on inbox sid 2.
            sprintf("MSG _INBOX.b 2 %d\r\n%s\r\n", strlen($ackPayload), $ackPayload),
        ]);

        // Tight retry wait so the test is fast.
        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();
        $js = new JetStreamContext($client, publishRetryAttempts: 3, publishRetryWaitMs: 1);

        $ack = $js->publish('orders.created', '{"id":1}')->await();

        self::assertSame(50, $ack->seq);
    }

    /**
     * Verifies ackSync sends +ACK as a request and resolves on the server confirmation (#18).
     */
    public function testAckSyncSendsAckAsRequestAndAwaitsConfirmation(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            // Empty confirmation reply on the double-ack inbox (sid 1).
            "MSG _INBOX.any 1 0\r\n\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $delivered = new NatsMessage('events.x', 9, '$JS.ACK.ORDERS.c1.1.5.5.0.0', 'body');
        $client->jetStream()->ackSync($delivered, 100)->await();

        // The +ACK travelled as a request: a SUB on a fresh inbox then a PUB carrying the reply inbox.
        self::assertStringStartsWith('SUB _INBOX.', $transport->writes[2]);
        self::assertStringStartsWith('PUB $JS.ACK.ORDERS.c1.1.5.5.0.0 _INBOX.', $transport->writes[3]);
        self::assertStringEndsWith("\r\n+ACK\r\n", $transport->writes[3]);
    }

    /**
     * Verifies deleteMessage issues a fast (no_erase) delete by default and a secure erase on request (#20).
     */
    public function testDeleteMessageFastAndSecure(): void
    {
        $ok = '{"success":true}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($ok), $ok),
            sprintf("MSG _INBOX.b 2 %d\r\n%s\r\n", strlen($ok), $ok),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();
        $js = $client->jetStream();

        self::assertTrue($js->deleteMessage('ORDERS', 7)->await());
        self::assertTrue($js->deleteMessage('ORDERS', 8, secureErase: true)->await());

        self::assertStringContainsString('$JS.API.STREAM.MSG.DELETE.ORDERS', $transport->writes[3]);
        self::assertStringContainsString('"no_erase":true', $transport->writes[3]);
        self::assertStringContainsString('"seq":7', $transport->writes[3]);
        // Secure erase omits no_erase so the server overwrites the data (second request's PUB).
        self::assertStringNotContainsString('no_erase', $transport->writes[4]);
        self::assertStringContainsString('"seq":8', $transport->writes[4]);
    }

    /**
     * Verifies messageMetadata parses the full $JS.ACK tuple, incl. domain form (#30).
     */
    public function testMessageMetadataParsesAckTuple(): void
    {
        $client = $this->own(new NatsClient(new NatsOptions()));
        $js = $client->jetStream();

        // 9-token form: $JS.ACK.<stream>.<consumer>.<delivered>.<sseq>.<cseq>.<ts>.<pending>
        $short = new NatsMessage('events.x', 1, '$JS.ACK.ORDERS.worker.3.42.40.1700000000000000000.7', 'body');
        $meta = $js->messageMetadata($short);
        self::assertSame('ORDERS', $meta->stream);
        self::assertSame('worker', $meta->consumer);
        self::assertSame(3, $meta->numDelivered);
        self::assertSame(42, $meta->streamSequence);
        self::assertSame(40, $meta->consumerSequence);
        self::assertSame(7, $meta->numPending);
        self::assertNull($meta->domain);
        self::assertSame(1700000000000000000, $meta->timestampNanos);

        // Domain-qualified (11-token) form.
        $domainMsg = new NatsMessage('events.x', 1, '$JS.ACK.hub.ACCT.ORDERS.worker.2.99.50.1700000000000000000.4', 'body');
        $dmeta = $js->messageMetadata($domainMsg);
        self::assertSame('hub', $dmeta->domain);
        self::assertSame('ORDERS', $dmeta->stream);
        self::assertSame(99, $dmeta->streamSequence);
        self::assertSame(4, $dmeta->numPending);
    }

    /**
     * Verifies messageMetadata rejects a non-JetStream message (#30).
     */
    public function testMessageMetadataThrowsForNonJetStreamMessage(): void
    {
        $client = $this->own(new NatsClient(new NatsOptions()));
        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('not a JetStream delivery');
        $client->jetStream()->messageMetadata(new NatsMessage('events.x', 1, '_INBOX.plain', 'body'));
    }

    /**
     * Verifies publish with an integer TTL emits Nats-TTL in seconds (issue #4).
     */
    public function testPublishWithTtlSeconds(): void
    {
        $ackPayload = '{"stream":"ORDERS","seq":44,"duplicate":false}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($ackPayload), $ackPayload),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $client->jetStream()->publish('orders.created', '{"id":1}', ttl: 30)->await();

        self::assertStringStartsWith('HPUB orders.created _INBOX.', $transport->writes[3]);
        self::assertStringContainsString('Nats-TTL:30s', $transport->writes[3]);
    }

    /**
     * Verifies the "never" TTL passes through unchanged.
     */
    public function testPublishWithTtlNever(): void
    {
        $ackPayload = '{"stream":"ORDERS","seq":45,"duplicate":false}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($ackPayload), $ackPayload),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $client->jetStream()->publish('orders.created', '{"id":1}', ttl: 'never')->await();

        self::assertStringContainsString('Nats-TTL:never', $transport->writes[3]);
    }

    /**
     * Verifies an invalid (sub-second / zero) TTL is rejected before dispatch.
     */
    public function testPublishRejectsZeroTtl(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Per-message TTL must be at least 1 second');

        try {
            $client->jetStream()->publish('orders.created', '{"id":1}', ttl: 0)->await();
        } finally {
            self::assertCount(2, $transport->writes);
        }
    }

    /**
     * Verifies an empty Nats-Msg-Id is rejected before dispatch.
     */
    public function testPublishRejectsEmptyMsgId(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Nats-Msg-Id must not be empty');

        try {
            $client->jetStream()->publish('orders.created', '{"id":1}', msgId: '')->await();
        } finally {
            self::assertCount(2, $transport->writes);
        }
    }

    /**
     * Verifies incrementCounter emits Nats-Incr and returns the new value (issue #9).
     */
    public function testIncrementCounter(): void
    {
        $ackPayload = '{"stream":"COUNTERS","seq":1,"val":"5"}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($ackPayload), $ackPayload),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $value = $client->jetStream()->incrementCounter('counters.visits', '+5')->await();

        self::assertSame('5', $value);
        self::assertStringStartsWith('HPUB counters.visits _INBOX.', $transport->writes[3]);
        self::assertStringContainsString('Nats-Incr:+5', $transport->writes[3]);
    }

    /**
     * Verifies a counter value beyond PHP_INT_MAX is preserved as an exact string.
     */
    public function testIncrementCounterPreservesBigValue(): void
    {
        // Unquoted JSON number beyond PHP_INT_MAX: only JSON_BIGINT_AS_STRING preserves it exactly,
        // so this payload makes that flag load-bearing (a quoted string would pass regardless).
        $ackPayload = '{"stream":"COUNTERS","seq":2,"val":99999999999999999999}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($ackPayload), $ackPayload),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $value = $client->jetStream()->incrementCounter('counters.visits', '+1')->await();

        self::assertSame('99999999999999999999', $value);
    }

    /**
     * Verifies a malformed counter delta is rejected before dispatch.
     */
    public function testIncrementCounterRejectsMalformedDelta(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Counter increment must be an integer string');

        try {
            $client->jetStream()->incrementCounter('counters.visits', '5x')->await();
        } finally {
            self::assertCount(2, $transport->writes);
        }
    }

    /**
     * Verifies counterValue reads the latest value via Direct Get (issue #9).
     */
    public function testCounterValue(): void
    {
        $hdrs = "NATS/1.0\r\nNats-Stream: COUNTERS\r\nNats-Subject: counters.visits\r\nNats-Sequence: 7\r\n\r\n";
        $body = '{"val":"42"}';
        $h = strlen($hdrs);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("HMSG _INBOX.a 1 %d %d\r\n%s%s\r\n", $h, $h + strlen($body), $hdrs, $body),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $value = $client->jetStream()->counterValue('COUNTERS', 'counters.visits')->await();

        self::assertSame('42', $value);
        self::assertStringStartsWith('PUB $JS.API.DIRECT.GET.COUNTERS _INBOX.', $transport->writes[3]);
    }

    /**
     * Verifies counterValue returns "0" for a counter with no stored message.
     */
    public function testCounterValueMissingReturnsZero(): void
    {
        $hdrs = "NATS/1.0 404 Message Not Found\r\n\r\n";
        $h = strlen($hdrs);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("HMSG _INBOX.a 1 %d %d\r\n%s\r\n", $h, $h, $hdrs),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $value = $client->jetStream()->counterValue('COUNTERS', 'counters.visits')->await();

        self::assertSame('0', $value);
    }

    /**
     * Verifies schedule publish omits TTL header when optional value is null.
     */
    public function testPublishScheduledOmitsTtlWhenNotProvided(): void
    {
        $ackPayload = '{"stream":"SCHED","seq":8,"duplicate":false}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($ackPayload), $ackPayload),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $when = new DateTimeImmutable('2030-01-01 00:00:00', new DateTimeZone('UTC'));

        $client->jetStream()->publishScheduled(
            'schedules.orders.one',
            'events.orders',
            '{"event":"scheduled"}',
            Schedule::at($when),
            null,
        )->await();

        self::assertStringNotContainsString('Nats-Schedule-TTL', $transport->writes[3]);
    }

    /**
     * Verifies schedule publish maps error payloads to JetStreamException.
     */
    public function testPublishScheduledMapsApiError(): void
    {
        $errorPayload = '{"error":{"code":503,"description":"scheduler down"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($errorPayload), $errorPayload),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $when = new DateTimeImmutable('2030-01-01 00:00:00', new DateTimeZone('UTC'));

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('scheduler down');

        $client->jetStream()->publishScheduled(
            'schedules.orders.one',
            'events.orders',
            '{"event":"scheduled"}',
            Schedule::at($when),
        )->await();
    }

    /**
     * Verifies pull consumer fetch uses MSG.NEXT endpoint and returns message payload.
     */
    public function testFetchNext(): void
    {
        $deliveryPayload = '{"event":"created"}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($deliveryPayload), $deliveryPayload),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $message = $client->jetStream()->fetchNext('ORDERS', 'PROC', 2500)->await();

        self::assertSame('{"event":"created"}', $message->payload);
        self::assertStringStartsWith('PUB $JS.API.CONSUMER.MSG.NEXT.ORDERS.PROC _INBOX.', $transport->writes[3]);
        self::assertStringContainsString('"expires":2500000000', $transport->writes[3]);
    }

    /**
     * Verifies pull fetch rejects invalid expiration values.
     */
    public function testFetchNextRejectsInvalidExpiresMs(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Pull fetch expiresMs must be greater than zero');

        $client->jetStream()->fetchNext('ORDERS', 'PROC', 0)->await();
    }

    /**
     * Verifies ACK helpers publish expected protocol tokens to reply subject.
     */
    public function testAckHelpersPublishProtocolTokens(): void
    {
        $deliveryPayload = '{"event":"created"}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 reply.ack %d\r\n%s\r\n", strlen($deliveryPayload), $deliveryPayload),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $message = $client->request('$JS.API.CONSUMER.MSG.NEXT.ORDERS.PROC', '{}')->await();

        $js = $client->jetStream();
        $js->ack($message)->await();
        $js->nak($message)->await();
        $js->nakWithDelay($message, 1500)->await();
        $js->term($message)->await();
        $js->inProgress($message)->await();

        $ackWrites = array_slice($transport->writes, -5);

        self::assertCount(5, $ackWrites);
        self::assertStringStartsWith('PUB reply.ack 4', $ackWrites[0]);
        self::assertStringStartsWith('PUB reply.ack 4', $ackWrites[1]);
        self::assertStringStartsWith('PUB reply.ack ', $ackWrites[2]);
        self::assertStringStartsWith('PUB reply.ack 5', $ackWrites[3]);
        self::assertStringStartsWith('PUB reply.ack 4', $ackWrites[4]);
        self::assertStringContainsString("\r\n+ACK\r\n", $ackWrites[0]);
        self::assertStringContainsString("\r\n-NAK\r\n", $ackWrites[1]);
        self::assertStringContainsString("\r\n-NAK {\"delay\":1500000000}\r\n", $ackWrites[2]);
        self::assertStringContainsString("\r\n+TERM\r\n", $ackWrites[3]);
        self::assertStringContainsString("\r\n+WPI\r\n", $ackWrites[4]);
    }

    /**
     * Verifies delayed NAK rejects invalid delay values.
     */
    public function testNakWithDelayRejectsInvalidDelay(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('JetStream delayed NAK requires delayMs greater than zero');

        $message = new \IDCT\NATS\Core\NatsMessage('orders.created', 1, 'reply.ack', '{"event":"created"}');
        $client->jetStream()->nakWithDelay($message, 0)->await();
    }

    /**
     * Verifies ACK helpers fail fast for messages without reply subject.
     */
    public function testAckRequiresReplySubject(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('JetStream ACK requires a reply subject on the delivered message');

        $message = new \IDCT\NATS\Core\NatsMessage('orders.created', 1, null, '{"event":"created"}');
        $client->jetStream()->ack($message)->await();
    }

    /**
     * Verifies push consumer creation sets deliver subject in consumer config.
     */
    public function testCreatePushConsumer(): void
    {
        $createPayload = '{"stream_name":"ORDERS","name":"PROC","config":{"durable_name":"PROC","deliver_subject":"deliver.proc"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createPayload), $createPayload),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $created = $client->jetStream()->createPushConsumer('ORDERS', 'PROC', 'deliver.proc', 'orders.*')->await();

        self::assertSame('PROC', $created->name);
        self::assertTrue($created->push);
        self::assertStringContainsString('$JS.API.CONSUMER.CREATE.ORDERS.PROC', $transport->writes[3]);
        self::assertStringContainsString('"ack_policy":"explicit"', $transport->writes[3]);
        self::assertStringContainsString('"deliver_subject":"deliver.proc"', $transport->writes[3]);
    }

    /**
     * Verifies explicit ephemeral push consumer creation omits durable_name in payload.
     */
    public function testCreateEphemeralPushConsumer(): void
    {
        $createPayload = '{"stream_name":"ORDERS","name":"EP1","config":{"deliver_subject":"deliver.ep"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createPayload), $createPayload),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $consumer = $client->jetStream()->createEphemeralPushConsumer('ORDERS', 'deliver.ep', 'orders.*')->await();

        self::assertSame('EP1', $consumer->name);
        self::assertStringContainsString('$JS.API.CONSUMER.CREATE.ORDERS', $transport->writes[3]);
        self::assertStringContainsString('"deliver_subject":"deliver.ep"', $transport->writes[3]);
        self::assertStringNotContainsString('"durable_name"', $transport->writes[3]);
    }

    private const PUSH_CONSUMER_CREATED = '{"stream_name":"ORDERS","name":"EP1","config":{"deliver_subject":"deliver.ep"}}';

    /** The refusal of a consumer above the stream's `consumer_limits.inactive_threshold`. */
    private const PUSH_THRESHOLD_ABOVE_THE_LIMIT = '{"error":{"code":400,"err_code":10153,'
        . '"description":"consumer inactive threshold exceeds system limit of 1m0s"}}';

    private const PUSH_CONSUMERS_LIMIT_REACHED = '{"error":{"code":400,"err_code":10026,'
        . '"description":"maximum consumers limit reached"}}';

    /**
     * The subject and the decoded JSON body of each JetStream API request, in write order.
     *
     * @return list<array{string, array<string,mixed>}>
     */
    private static function jsApiRequests(FakeTransport $transport): array
    {
        return array_map(static function (string $write): array {
            $lines = explode("\r\n", $write);

            /** @var array<string,mixed> $body */
            $body = json_decode($lines[1], true, flags: JSON_THROW_ON_ERROR);

            return [explode(' ', $lines[0])[1], $body];
        }, self::jsApiWrites($transport));
    }

    /**
     * A stream that limits `consumer_limits.inactive_threshold` below 5 minutes refuses the create with err_code
     * 10153 (#411): the same create is sent once more without the threshold, which the server then takes from the
     * stream's limit.
     */
    public function testAnEphemeralPushConsumerAboveTheStreamsLimitIsCreatedWithoutAThreshold(): void
    {
        [$js, $transport] = $this->jetStreamOnServer(
            '2.12.0',
            [self::PUSH_THRESHOLD_ABOVE_THE_LIMIT, self::PUSH_CONSUMER_CREATED],
        );

        $consumer = $js->createEphemeralPushConsumer(
            'ORDERS',
            'deliver.ep',
            'orders.*',
            ['deliver_policy' => 'new', 'headers_only' => true],
        )->await();

        self::assertSame('EP1', $consumer->name);
        $requests = self::jsApiRequests($transport);
        self::assertCount(2, $requests);
        [$subject, $body] = $requests[0];
        self::assertSame(300_000_000_000, $body['config']['inactive_threshold'] ?? null);
        unset($body['config']['inactive_threshold']);
        self::assertSame([$subject, $body], $requests[1]);
    }

    /** A threshold the caller named is not dropped, also when it equals the client's default (#411). */
    public function testARefusedThresholdOfTheCallerSendsOneCreate(): void
    {
        [$js, $transport] = $this->jetStreamOnServer(
            '2.12.0',
            [self::PUSH_THRESHOLD_ABOVE_THE_LIMIT, self::PUSH_CONSUMER_CREATED],
        );

        try {
            $js->createEphemeralPushConsumer('ORDERS', 'deliver.ep', null, ['inactive_threshold' => 300_000_000_000])->await();
            self::fail('Expected a JetStreamException');
        } catch (JetStreamException $e) {
            self::assertSame(10153, $e->getErrCode());
        }

        self::assertCount(1, self::jsApiWrites($transport));
    }

    /** Only err_code 10153 is answered with a second create (#411), not every refusal of code 400. */
    public function testAnEphemeralPushConsumerRefusedForAnotherReasonSendsOneCreate(): void
    {
        [$js, $transport] = $this->jetStreamOnServer(
            '2.12.0',
            [self::PUSH_CONSUMERS_LIMIT_REACHED, self::PUSH_CONSUMER_CREATED],
        );

        try {
            $js->createEphemeralPushConsumer('ORDERS', 'deliver.ep')->await();
            self::fail('Expected a JetStreamException');
        } catch (JetStreamException $e) {
            self::assertSame(10026, $e->getErrCode());
        }

        self::assertCount(1, self::jsApiWrites($transport));
    }

    /** The answer to the create without a threshold is the call's answer, also when it is a refusal (#411). */
    public function testARefusedCreateWithoutAThresholdReachesTheCaller(): void
    {
        [$js, $transport] = $this->jetStreamOnServer(
            '2.12.0',
            [self::PUSH_THRESHOLD_ABOVE_THE_LIMIT, self::PUSH_CONSUMERS_LIMIT_REACHED, self::PUSH_CONSUMER_CREATED],
        );

        try {
            $js->createEphemeralPushConsumer('ORDERS', 'deliver.ep')->await();
            self::fail('Expected a JetStreamException');
        } catch (JetStreamException $e) {
            self::assertSame(10026, $e->getErrCode());
        }

        self::assertCount(2, self::jsApiWrites($transport));
    }

    /**
     * A stream's `consumer_limits.max_ack_pending` becomes the value of a consumer that names none, and the server
     * refuses a push consumer without acks for having one (err_code 10082). Such a consumer asks for -1, also in the
     * create without a threshold.
     */
    public function testAnEphemeralPushConsumerWithoutAcksAsksForNoAckPendingLimitInBothCreates(): void
    {
        [$js, $transport] = $this->jetStreamOnServer(
            '2.12.0',
            [self::PUSH_THRESHOLD_ABOVE_THE_LIMIT, self::PUSH_CONSUMER_CREATED],
        );

        $js->createEphemeralPushConsumer('ORDERS', 'deliver.ep', null, ['ack_policy' => 'none'])->await();

        $requests = self::jsApiRequests($transport);
        self::assertCount(2, $requests);
        [$subject, $body] = $requests[0];
        self::assertSame(-1, $body['config']['max_ack_pending'] ?? null);
        self::assertSame(300_000_000_000, $body['config']['inactive_threshold'] ?? null);
        // Where the server keeps a caller's consumer is the caller's choice: the client asks for neither (#427).
        self::assertArrayNotHasKey('mem_storage', $body['config']);
        unset($body['config']['inactive_threshold']);
        self::assertSame([$subject, $body], $requests[1]);
    }

    /** A create with the caller's own threshold asks for no ack-pending limit too, when the consumer has no acks. */
    public function testAnEphemeralPushConsumerWithoutAcksAndWithTheCallersThresholdAsksForNoAckPendingLimit(): void
    {
        [$js, $transport] = $this->jetStreamOnServer('2.12.0', [self::PUSH_CONSUMER_CREATED]);

        $js->createEphemeralPushConsumer(
            'ORDERS',
            'deliver.ep',
            null,
            ['ack_policy' => 'none', 'inactive_threshold' => 30_000_000_000],
        )->await();

        $requests = self::jsApiRequests($transport);
        self::assertCount(1, $requests);
        self::assertSame(-1, $requests[0][1]['config']['max_ack_pending'] ?? null);
        self::assertSame(30_000_000_000, $requests[0][1]['config']['inactive_threshold'] ?? null);
    }

    /** @return iterable<string, array{int}> */
    public static function maxAckPendingValuesOfTheCaller(): iterable
    {
        yield '0' => [0];
        yield '5' => [5];
    }

    #[DataProvider('maxAckPendingValuesOfTheCaller')]
    public function testTheCallersMaxAckPendingOfAConsumerWithoutAcksIsSentAsItIs(int $maxAckPending): void
    {
        [$js, $transport] = $this->jetStreamOnServer('2.12.0', [self::PUSH_CONSUMER_CREATED]);

        $js->createEphemeralPushConsumer(
            'ORDERS',
            'deliver.ep',
            null,
            ['ack_policy' => 'none', 'max_ack_pending' => $maxAckPending],
        )->await();

        $requests = self::jsApiRequests($transport);
        self::assertCount(1, $requests);
        self::assertSame($maxAckPending, $requests[0][1]['config']['max_ack_pending'] ?? null);
    }

    /** @return iterable<string, array{array<string, string>}> */
    public static function ephemeralPushConsumerOptionsWithAcks(): iterable
    {
        yield 'no ack_policy' => [[]];
        yield 'explicit' => [['ack_policy' => 'explicit']];
        yield 'all' => [['ack_policy' => 'all']];
        yield 'flow_control' => [['ack_policy' => 'flow_control']];
    }

    /**
     * The server takes -1 from a consumer with acks too, which would then run without the stream's limit: such a
     * consumer names no `max_ack_pending`.
     *
     * @param array<string, string> $options
     */
    #[DataProvider('ephemeralPushConsumerOptionsWithAcks')]
    public function testAnEphemeralPushConsumerWithAcksNamesNoMaxAckPending(array $options): void
    {
        [$js, $transport] = $this->jetStreamOnServer('2.12.0', [self::PUSH_CONSUMER_CREATED]);

        $js->createEphemeralPushConsumer('ORDERS', 'deliver.ep', null, $options)->await();

        $requests = self::jsApiRequests($transport);
        self::assertCount(1, $requests);
        $config = $requests[0][1]['config'] ?? null;
        self::assertIsArray($config);
        self::assertArrayNotHasKey('max_ack_pending', $config);
    }

    /** Only ephemeral push consumers get the default: a durable push consumer and a pull consumer name no value. */
    public function testADurablePushOrPullConsumerWithoutAcksNamesNoMaxAckPending(): void
    {
        [$js, $transport] = $this->jetStreamOnServer(
            '2.12.0',
            [self::PUSH_CONSUMER_CREATED, self::PUSH_CONSUMER_CREATED],
        );

        $js->createPushConsumer('ORDERS', 'PROC', 'deliver.ep', null, ['ack_policy' => 'none'])->await();
        $js->createEphemeralConsumer('ORDERS', null, ['ack_policy' => 'none'])->await();

        $requests = self::jsApiRequests($transport);
        self::assertCount(2, $requests);
        foreach ($requests as [$subject, $body]) {
            $config = $body['config'] ?? null;
            self::assertIsArray($config, $subject);
            self::assertArrayNotHasKey('max_ack_pending', $config, $subject);
        }
    }

    /**
     * Verifies push subscription auto-responds to flow-control and forwards payload deliveries.
     */
    public function testSubscribePushConsumerHandlesFlowControl(): void
    {
        $createPayload = '{"stream_name":"ORDERS","name":"PROC","config":{"durable_name":"PROC","deliver_subject":"deliver.proc"}}';
        $flowHeaders = NatsHeaders::toWireBlock([
            'Status' => '100',
            'Description' => 'FlowControl Request',
        ]);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        // CREATE reply travels through the mux inbox (#118); the deliver-subject frames (sid 2, the sub
        // after the mux sid 1) must arrive only once the deliver subscription exists, so enqueue them on
        // its SUB rather than pre-seeding them (a pre-seeded frame would be drained+dropped by CREATE).
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createPayload), $createPayload),
        ]);
        $transport->enqueueOnWriteContaining['SUB deliver.proc '] = [
            sprintf(
                "HMSG deliver.proc 2 fc.reply %d %d\r\n%s\r\n",
                strlen($flowHeaders),
                strlen($flowHeaders),
                $flowHeaders,
            ),
            "MSG deliver.proc 2 5\r\nhello\r\n",
        ];

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $received = null;
        $client->jetStream()->subscribePushConsumer(
            'ORDERS',
            'PROC',
            static function (\IDCT\NATS\Core\NatsMessage $message) use (&$received): void {
                $received = $message;
            },
            'deliver.proc',
            'orders.*',
        )->await();

        $client->processIncoming()->await();
        $client->processIncoming()->await();

        self::assertStringContainsString("PUB fc.reply 0\r\n\r\n", implode('', $transport->writes));
        self::assertInstanceOf(\IDCT\NATS\Core\NatsMessage::class, $received);
        self::assertSame('hello', $received->payload);
    }

    /**
     * Verifies a stalled idle heartbeat is answered on the Nats-Consumer-Stalled subject (not the
     * empty message reply), so the server's flow-control stall is cleared instead of hanging.
     */
    public function testSubscribePushConsumerAnswersStalledHeartbeat(): void
    {
        $createPayload = '{"stream_name":"ORDERS","name":"PROC","config":{"durable_name":"PROC","deliver_subject":"deliver.proc"}}';
        // Status-100 heartbeat with NO message reply; the FC reply subject is in the header value.
        $stalledHeaders = NatsHeaders::toWireBlock([
            'Status' => '100',
            'Description' => 'Idle Heartbeat',
            'Nats-Consumer-Stalled' => 'stall.reply',
        ]);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        // CREATE reply via the mux inbox (#118); the deliver frame (sid 2) arrives after its SUB.
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createPayload), $createPayload),
        ]);
        $transport->enqueueOnWriteContaining['SUB deliver.proc '] = [
            sprintf(
                "HMSG deliver.proc 2 %d %d\r\n%s\r\n", // no reply subject
                strlen($stalledHeaders),
                strlen($stalledHeaders),
                $stalledHeaders,
            ),
        ];

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $handled = false;
        $client->jetStream()->subscribePushConsumer(
            'ORDERS',
            'PROC',
            static function () use (&$handled): void {
                $handled = true;
            },
            'deliver.proc',
            'orders.*',
        )->await();

        $client->processIncoming()->await();

        self::assertFalse($handled); // not a user payload delivery
        self::assertStringContainsString("PUB stall.reply 0\r\n\r\n", implode('', $transport->writes));
    }

    /**
     * Verifies heartbeat control messages are ignored and not forwarded to user handlers.
     */
    public function testSubscribePushConsumerIgnoresHeartbeat(): void
    {
        $createPayload = '{"stream_name":"ORDERS","name":"PROC","config":{"durable_name":"PROC","deliver_subject":"deliver.proc"}}';
        $heartbeatHeaders = NatsHeaders::toWireBlock([
            'Status' => '100',
            'Description' => 'Idle Heartbeat',
        ]);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        // CREATE reply via the mux inbox (#118); the deliver frame (sid 2) arrives after its SUB.
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createPayload), $createPayload),
        ]);
        $transport->enqueueOnWriteContaining['SUB deliver.proc '] = [
            sprintf(
                "HMSG deliver.proc 2 hb.reply %d %d\r\n%s\r\n",
                strlen($heartbeatHeaders),
                strlen($heartbeatHeaders),
                $heartbeatHeaders,
            ),
        ];

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $handled = false;
        $client->jetStream()->subscribePushConsumer(
            'ORDERS',
            'PROC',
            static function () use (&$handled): void {
                $handled = true;
            },
            'deliver.proc',
            'orders.*',
        )->await();

        $client->processIncoming()->await();

        self::assertFalse($handled);
        self::assertStringNotContainsString('PUB hb.reply 0', implode('', $transport->writes));
    }

    /**
     * Verifies ephemeral pull consumer creation uses stream-level create endpoint.
     */
    public function testCreateEphemeralConsumer(): void
    {
        $createPayload = '{"stream_name":"ORDERS","name":"E1","config":{"ack_policy":"explicit"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createPayload), $createPayload),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $consumer = $client->jetStream()->createEphemeralConsumer('ORDERS', 'orders.*')->await();

        self::assertSame('E1', $consumer->name);
        self::assertStringContainsString('$JS.API.CONSUMER.CREATE.ORDERS', $transport->writes[3]);
        self::assertStringNotContainsString('$JS.API.CONSUMER.CREATE.ORDERS.', $transport->writes[3]);
        self::assertStringContainsString('"ack_policy":"explicit"', $transport->writes[3]);
        self::assertStringContainsString('"filter_subject":"orders.*"', $transport->writes[3]);
        self::assertStringNotContainsString('"durable_name"', $transport->writes[3]);
    }

    /**
     * Verifies ephemeral push subscription helper creates consumer and receives payload.
     */
    public function testSubscribeEphemeralPushConsumer(): void
    {
        $createPayload = '{"stream_name":"ORDERS","name":"E_PUSH","config":{"deliver_subject":"deliver.ephemeral"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        // CREATE reply via the mux inbox (#118); the deliver frame (sid 2) arrives after its SUB.
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createPayload), $createPayload),
        ]);
        $transport->enqueueOnWriteContaining['SUB deliver.ephemeral '] = [
            "MSG deliver.ephemeral 2 5\r\nhello\r\n",
        ];

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $received = null;
        $client->jetStream()->subscribeEphemeralPushConsumer(
            'ORDERS',
            static function (\IDCT\NATS\Core\NatsMessage $message) use (&$received): void {
                $received = $message;
            },
            'deliver.ephemeral',
            'orders.*',
        )->await();

        $client->processIncoming()->await();

        self::assertInstanceOf(\IDCT\NATS\Core\NatsMessage::class, $received);
        self::assertSame('hello', $received->payload);
        self::assertStringContainsString('"deliver_subject":"deliver.ephemeral"', $transport->writes[3]);
        self::assertStringNotContainsString('"durable_name"', $transport->writes[3]);
    }

    // ─── Input Validation ─────────────────────────────────────────────

    public function testCreateStreamRejectsEmptySubjects(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Stream subjects must not be empty unless mirror or sources configuration is provided');
        $client->jetStream()->createStream('test', [])->await();
    }

    public function testCreateStreamAllowsSourcesWithoutSubjects(): void
    {
        // A pure aggregate stream ingests only from sources and legitimately has no subjects of its own;
        // createStream() must not reject empty subjects when a non-empty sources config is provided.
        $streamPayload = '{"config":{"name":"AGG","subjects":[],"sources":[{"name":"ORDERS"},{"name":"PAYMENTS"}]}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($streamPayload), $streamPayload),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $created = $client->jetStream()->createStream('AGG', [], [
            'sources' => [
                StreamSource::source('ORDERS')->toArray(),
                StreamSource::source('PAYMENTS')->toArray(),
            ],
        ])->await();

        self::assertSame('AGG', $created->name);
        self::assertSame([], $created->subjects);
        self::assertStringContainsString('"sources":[', $transport->writes[3]);
        // No `subjects` key at all, as nats.go sends it (#401): `[]` differs from no list once the server restarted.
        self::assertStringNotContainsString('"subjects"', $transport->writes[3]);
    }

    public function testCreateStreamAllowsMirrorWithoutSubjects(): void
    {
        $streamPayload = '{"config":{"name":"MIRROR","subjects":[],"mirror":{"name":"ORIGIN"}}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($streamPayload), $streamPayload),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $created = $client->jetStream()->createStream('MIRROR', [], [
            'mirror' => StreamSource::mirror('ORIGIN')->toArray(),
        ])->await();

        self::assertSame('MIRROR', $created->name);
        self::assertSame([], $created->subjects);
        self::assertStringContainsString('"mirror":{"name":"ORIGIN"}', $transport->writes[3]);
        // No `subjects` key at all, as nats.go sends it (#401): `[]` differs from no list once the server restarted.
        self::assertStringNotContainsString('"subjects"', $transport->writes[3]);
    }

    public function testCreateConsumerRejectsEmptyFilterSubject(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Consumer filter subject must not be empty');
        $client->jetStream()->createConsumer('ORDERS', 'c1', '')->await();
    }

    public function testRequestJsonWrapsJsonException(): void
    {
        $malformedPayload = 'NOT_JSON{';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.any 1 %d\r\n%s\r\n", strlen($malformedPayload), $malformedPayload),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Malformed JetStream API response');
        $client->jetStream()->accountInfo()->await();
    }

    /** @return iterable<string, array{string}> */
    public static function repliesThatAreJsonButNotAnObject(): iterable
    {
        yield 'a number' => ['123'];
        yield 'a string' => ['"ok"'];
        yield 'true' => ['true'];
        yield 'null' => ['null'];
    }

    /**
     * A JetStream API reply that is JSON but not an object fails with the JetStreamException of a malformed reply, as a
     * reply that is not JSON does. It went on as the array requestJson() returns, and failed with a TypeError.
     */
    #[DataProvider('repliesThatAreJsonButNotAnObject')]
    public function testRequestJsonRejectsAReplyThatIsJsonButNotAnObject(string $reply): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.any 1 %d\r\n%s\r\n", strlen($reply), $reply),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Malformed JetStream API response: not a JSON object');
        $client->jetStream()->getConsumer('ORDERS', 'worker')->await();
    }

    // ─── Phase 3: Feature Gaps ────────────────────────────────────────

    public function testUpdateStream(): void
    {
        $responsePayload = '{"config":{"name":"ORDERS","subjects":["orders.>","events.>"]}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($responsePayload), $responsePayload),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $updated = $client->jetStream()->updateStream('ORDERS', [
            'subjects' => ['orders.>', 'events.>'],
        ])->await();

        self::assertSame('ORDERS', $updated->name);
        self::assertSame(['orders.>', 'events.>'], $updated->subjects);
        self::assertStringContainsString('$JS.API.STREAM.UPDATE.ORDERS', $transport->writes[3]);
    }

    public function testCreateConsumerWithOptions(): void
    {
        $createPayload = '{"stream_name":"ORDERS","name":"PROC","config":{"durable_name":"PROC","max_deliver":5}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createPayload), $createPayload),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $consumer = $client->jetStream()->createConsumer('ORDERS', 'PROC', 'orders.*', [
            'ack_policy' => 'all',
            'max_deliver' => 5,
            'ack_wait' => 30_000_000_000,
            'max_ack_pending' => 100,
        ])->await();

        self::assertSame('PROC', $consumer->name);
        $written = $transport->writes[3];
        self::assertStringContainsString('"ack_policy":"all"', $written);
        self::assertStringContainsString('"max_deliver":5', $written);
        self::assertStringContainsString('"ack_wait":30000000000', $written);
        self::assertStringContainsString('"max_ack_pending":100', $written);
        self::assertStringContainsString('"filter_subject":"orders.*"', $written);
    }

    public function testCreateConsumerDefaultsAckPolicyToExplicit(): void
    {
        $createPayload = '{"stream_name":"ORDERS","name":"PROC","config":{"durable_name":"PROC","ack_policy":"explicit"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createPayload), $createPayload),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        // No ack_policy passed: the durable createConsumer() path must default it to explicit.
        $client->jetStream()->createConsumer('ORDERS', 'PROC', 'orders.created')->await();

        self::assertStringContainsString('"ack_policy":"explicit"', $transport->writes[3]);
    }

    public function testCreatePushConsumerAllowsAckPolicyOverride(): void
    {
        $createPayload = '{"stream_name":"ORDERS","name":"PROC","config":{"durable_name":"PROC","deliver_subject":"deliver.proc","ack_policy":"none"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createPayload), $createPayload),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $client->jetStream()->createPushConsumer('ORDERS', 'PROC', 'deliver.proc', 'orders.*', [
            'ack_policy' => 'none',
        ])->await();

        self::assertStringContainsString('"ack_policy":"none"', $transport->writes[3]);
    }

    public function testFetchBatch(): void
    {
        $msg1 = '{"event":"first"}';
        $msg2 = '{"event":"second"}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
            sprintf("MSG _INBOX.JS.FETCH.a 1 %d\r\n%s\r\n", strlen($msg1), $msg1),
            sprintf("MSG _INBOX.JS.FETCH.a 1 %d\r\n%s\r\n", strlen($msg2), $msg2),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $messages = $client->jetStream()->fetchBatch('ORDERS', 'PROC', 2, 2500)->await();

        self::assertCount(2, $messages);
        self::assertSame('{"event":"first"}', $messages[0]->payload);
        self::assertSame('{"event":"second"}', $messages[1]->payload);

        $written = $transport->writes[3];
        self::assertStringContainsString('"batch":2', $written);
        self::assertStringContainsString('"expires":2500000000', $written);
    }

    public function testFetchBatchRejectsInvalidBatch(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Pull fetch batch must be greater than zero');
        $client->jetStream()->fetchBatch('ORDERS', 'PROC', 0)->await();
    }

    public function testFetchBatchIgnoresTerminalStatusFrames(): void
    {
        $msg1 = '{"event":"first"}';
        $statusHeaders = "NATS/1.0 404 No Messages\r\nStatus: 404\r\nDescription: No Messages\r\n\r\n";
        $headerBytes = strlen($statusHeaders);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
            sprintf("MSG _INBOX.JS.FETCH.a 1 %d\r\n%s\r\n", strlen($msg1), $msg1),
            sprintf("HMSG _INBOX.JS.FETCH.a 1 %d %d\r\n%s\r\n", $headerBytes, $headerBytes, $statusHeaders),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $messages = $client->jetStream()->fetchBatch('ORDERS', 'PROC', 2, 2500)->await();

        self::assertCount(1, $messages);
        self::assertSame('{"event":"first"}', $messages[0]->payload);
    }

    /**
     * Verifies a mid-batch terminal status (after >=1 message) is surfaced to the optional
     * onTerminalStatus callback while the partial batch is still returned (#92).
     */
    public function testFetchBatchSurfacesMidBatchTerminalStatusToCallback(): void
    {
        $msg1 = '{"event":"first"}';
        // A non-routine mid-batch termination: the consumer was deleted (409).
        $statusHeaders = "NATS/1.0 409 Consumer Deleted\r\nStatus: 409\r\nDescription: Consumer Deleted\r\n\r\n";
        $headerBytes = strlen($statusHeaders);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
            sprintf("MSG _INBOX.JS.FETCH.a 1 %d\r\n%s\r\n", strlen($msg1), $msg1),
            sprintf("HMSG _INBOX.JS.FETCH.a 1 %d %d\r\n%s\r\n", $headerBytes, $headerBytes, $statusHeaders),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $observed = null;
        $messages = $client->jetStream()->fetchBatch(
            'ORDERS',
            'PROC',
            5,
            2500,
            [],
            static function (int $code, string $description) use (&$observed): void {
                $observed = ['code' => $code, 'description' => $description];
            },
        )->await();

        // The partial batch is still returned (nats.go parity)...
        self::assertCount(1, $messages);
        self::assertSame('{"event":"first"}', $messages[0]->payload);
        // ...and the mid-batch terminal status was surfaced to the callback.
        self::assertSame(['code' => 409, 'description' => 'Consumer Deleted'], $observed);
    }

    public function testFetchBatchIgnoresStatus100ControlFrames(): void
    {
        $msg1 = '{"event":"first"}';
        $controlHeaders = "NATS/1.0 100 Idle Heartbeat\r\nStatus: 100\r\nDescription: Idle Heartbeat\r\n\r\n";
        $headerBytes = strlen($controlHeaders);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
            sprintf("HMSG _INBOX.JS.FETCH.a 1 %d %d\r\n%s\r\n", $headerBytes, $headerBytes, $controlHeaders),
            sprintf("MSG _INBOX.JS.FETCH.a 1 %d\r\n%s\r\n", strlen($msg1), $msg1),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $messages = $client->jetStream()->fetchBatch('ORDERS', 'PROC', 1, 2500)->await();

        self::assertCount(1, $messages);
        self::assertSame('{"event":"first"}', $messages[0]->payload);
    }

    public function testFetchBatchThrowsWhenNoMessagesArrive(): void
    {
        $statusHeaders = "NATS/1.0 404 No Messages\r\nStatus: 404\r\nDescription: No Messages\r\n\r\n";
        $headerBytes = strlen($statusHeaders);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
            sprintf("HMSG _INBOX.JS.FETCH.a 1 %d %d\r\n%s\r\n", $headerBytes, $headerBytes, $statusHeaders),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('JetStream pull request ended with status 404: No Messages');

        $client->jetStream()->fetchBatch('ORDERS', 'PROC', 1, 2500)->await();
    }

    public function testFetchBatchThrowsTerminalStatusDescription(): void
    {
        $statusHeaders = "NATS/1.0 409 MaxAckPending Exceeded\r\nStatus: 409\r\nDescription: MaxAckPending Exceeded\r\n\r\n";
        $headerBytes = strlen($statusHeaders);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
            sprintf("HMSG _INBOX.JS.FETCH.a 1 %d %d\r\n%s\r\n", $headerBytes, $headerBytes, $statusHeaders),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        try {
            $client->jetStream()->fetchBatch('ORDERS', 'PROC', 1, 2500)->await();
            self::fail('Expected terminal pull status to raise JetStreamException.');
        } catch (JetStreamException $e) {
            self::assertSame(409, $e->getCode());
            self::assertStringContainsString('status 409: MaxAckPending Exceeded', $e->getMessage());
        }
    }

    // ─── Consumer Pause/Resume ──────────────────────────────────────────

    public function testPauseConsumerSendsCorrectPayload(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            $this->jsOkResponse('{"paused":true,"pause_until":"2026-12-01T00:00:00Z"}'),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $result = $client->jetStream()->pauseConsumer('ORDERS', 'PROC', '2026-12-01T00:00:00Z')->await();

        self::assertTrue($result['paused'] ?? false);

        $written = implode('', $transport->writes);
        self::assertStringContainsString('$JS.API.CONSUMER.PAUSE.ORDERS.PROC', $written);
        self::assertStringContainsString('"pause_until":"2026-12-01T00:00:00Z"', $written);
    }

    public function testResumeConsumerSendsEmptyBody(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            $this->jsOkResponse('{"paused":false}'),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $result = $client->jetStream()->resumeConsumer('ORDERS', 'PROC')->await();

        self::assertFalse($result['paused'] ?? true);

        $written = implode('', $transport->writes);
        self::assertStringContainsString('$JS.API.CONSUMER.PAUSE.ORDERS.PROC', $written);
    }

    // ─── Ordered Consumer ───────────────────────────────────────────────

    public function testSubscribeOrderedConsumerSendsCorrectConfig(): void
    {
        $consumerCreateResponse = json_encode([
            'stream_name' => 'ORDERS',
            'name' => 'ephemeral_ordered',
            'config' => [
                'ack_policy' => 'none',
                'flow_control' => true,
                'idle_heartbeat' => 5000000000,
                'mem_storage' => true,
                'max_deliver' => 1,
            ],
        ], JSON_THROW_ON_ERROR);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            $this->jsOkResponse($consumerCreateResponse),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $client->jetStream()->subscribeOrderedConsumer('ORDERS', function (NatsMessage $msg): void {})->await();

        $written = implode('', $transport->writes);
        self::assertStringContainsString('$JS.API.CONSUMER.CREATE.ORDERS', $written);
        self::assertStringContainsString('"flow_control":true', $written);
        self::assertStringContainsString('"idle_heartbeat":5000000000', $written);
        self::assertStringContainsString('"ack_policy":"none"', $written);
        self::assertStringContainsString('"mem_storage":true', $written);
        // ADR-17 / nats.go ordered.go parity: ordered consumers pin R1 (#132).
        self::assertStringContainsString('"num_replicas":1', $written);
    }

    // ─── Stream Purge / List / Consumer List / Direct Get ────────────────

    public function testPurgeStream(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            $this->jsOkResponse('{"purged":42}'),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $result = $client->jetStream()->purgeStream('ORDERS')->await();

        self::assertSame(42, $result['purged']);
        self::assertStringContainsString('$JS.API.STREAM.PURGE.ORDERS', implode('', $transport->writes));
    }

    public function testPurgeStreamWithSubjectFilter(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            $this->jsOkResponse('{"purged":10}'),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $result = $client->jetStream()->purgeStream('ORDERS', ['filter' => 'orders.old'])->await();

        self::assertSame(10, $result['purged']);
        self::assertStringContainsString('"filter":"orders.old"', implode('', $transport->writes));
    }

    public function testListStreams(): void
    {
        $listPayload = json_encode([
            'streams' => [
                ['config' => ['name' => 'ORDERS', 'subjects' => ['orders.>']]],
                ['config' => ['name' => 'EVENTS', 'subjects' => ['events.>']]],
            ],
        ], JSON_THROW_ON_ERROR);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            $this->jsOkResponse($listPayload),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $streams = $client->jetStream()->listStreams()->await();

        self::assertCount(2, $streams);
        self::assertSame('ORDERS', $streams[0]->name);
        self::assertSame('EVENTS', $streams[1]->name);
        self::assertStringContainsString('$JS.API.STREAM.LIST', implode('', $transport->writes));
    }

    public function testListStreamsWithSubjectFilter(): void
    {
        $listPayload = json_encode([
            'streams' => [
                ['config' => ['name' => 'ORDERS', 'subjects' => ['orders.>']]],
            ],
        ], JSON_THROW_ON_ERROR);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            $this->jsOkResponse($listPayload),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $streams = $client->jetStream()->listStreams(['subject' => 'orders.>'])->await();

        self::assertCount(1, $streams);
        self::assertSame('ORDERS', $streams[0]->name);
        self::assertStringContainsString('"subject":"orders.>"', implode('', $transport->writes));
    }

    public function testListConsumers(): void
    {
        $listPayload = json_encode([
            'consumers' => [
                ['stream_name' => 'ORDERS', 'name' => 'A', 'config' => ['durable_name' => 'A']],
                ['stream_name' => 'ORDERS', 'name' => 'B', 'config' => ['durable_name' => 'B', 'deliver_subject' => 'push']],
            ],
        ], JSON_THROW_ON_ERROR);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            $this->jsOkResponse($listPayload),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $consumers = $client->jetStream()->listConsumers('ORDERS')->await();

        self::assertCount(2, $consumers);
        self::assertSame('A', $consumers[0]->name);
        self::assertFalse($consumers[0]->push);
        self::assertSame('B', $consumers[1]->name);
        self::assertTrue($consumers[1]->push);
        self::assertStringContainsString('$JS.API.CONSUMER.LIST.ORDERS', implode('', $transport->writes));
    }

    public function testListStreamsPaginatesAcrossPages(): void
    {
        $page1 = json_encode([
            'total' => 3,
            'offset' => 0,
            'streams' => [
                ['config' => ['name' => 'S1', 'subjects' => ['a.>']]],
                ['config' => ['name' => 'S2', 'subjects' => ['b.>']]],
            ],
        ], JSON_THROW_ON_ERROR);
        $page2 = json_encode([
            'total' => 3,
            'offset' => 2,
            'streams' => [
                ['config' => ['name' => 'S3', 'subjects' => ['c.>']]],
            ],
        ], JSON_THROW_ON_ERROR);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen((string) $page1), (string) $page1),
            sprintf("MSG _INBOX.b 2 %d\r\n%s\r\n", strlen((string) $page2), (string) $page2),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $streams = $client->jetStream()->listStreams()->await();

        // All three streams are returned across two pages (server page size would otherwise truncate).
        self::assertSame(['S1', 'S2', 'S3'], array_map(static fn(StreamInfo $s): string => $s->name, $streams));

        $writes = implode('||', $transport->writes);
        self::assertStringContainsString('"offset":0', $writes);
        self::assertStringContainsString('"offset":2', $writes);
    }

    public function testGetStreamMessage(): void
    {
        $msgPayload = json_encode([
            'message' => [
                'subject' => 'orders.created',
                'data' => base64_encode('{"id":1}'),
            ],
        ], JSON_THROW_ON_ERROR);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            $this->jsOkResponse($msgPayload),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $message = $client->jetStream()->getStreamMessage('ORDERS', 1)->await();

        self::assertSame('orders.created', $message->subject);
        self::assertSame('{"id":1}', $message->payload);
        $written = implode('', $transport->writes);
        self::assertStringContainsString('$JS.API.STREAM.MSG.GET.ORDERS', $written);
        self::assertStringContainsString('"seq":1', $written);
    }

    public function testExtractStreamSequenceParsesReplySubject(): void
    {
        $client = $this->own(new NatsClient(new NatsOptions(), new FakeTransport()));
        $js = $client->jetStream();

        $method = new \ReflectionMethod($js, 'extractStreamSequence');

        $message = new NatsMessage('s', 1, '$JS.ACK.ORDERS.CONS.1.42.2.123.0', 'x');
        $parsed = $method->invoke($js, $message);

        self::assertSame(42, $parsed);
    }

    public function testExtractStreamSequenceParsesDomainQualifiedReplySubject(): void
    {
        $client = $this->own(new NatsClient(new NatsOptions(), new FakeTransport()));
        $js = $client->jetStream();

        $method = new \ReflectionMethod($js, 'extractStreamSequence');

        // Domain-qualified ACK subject (12 tokens): stream sequence sits at index 7.
        $message = new NatsMessage('s', 1, '$JS.ACK.hub.ACC123.ORDERS.CONS.1.42.2.123.0.rnd', 'x');
        $parsed = $method->invoke($js, $message);

        self::assertSame(42, $parsed);
    }

    /**
     * A 13-token ACK subject (a future server form with tokens beyond the known 12) still yields
     * the stream sequence at index 7 - offsets anchor from the front, extras are ignored, matching
     * nats.go's tolerant parser (#155).
     */
    public function testExtractStreamSequenceParses13TokenReplySubject(): void
    {
        $client = $this->own(new NatsClient(new NatsOptions(), new FakeTransport()));
        $js = $client->jetStream();

        $method = new \ReflectionMethod($js, 'extractStreamSequence');

        $message = new NatsMessage('s', 1, '$JS.ACK.hub.ACC123.ORDERS.CONS.1.42.2.123.0.rnd.extra', 'x');

        self::assertSame(42, $method->invoke($js, $message));
    }

    public function testKeyValueRejectsInvalidBucketName(): void
    {
        $client = $this->own(new NatsClient(new NatsOptions(), new FakeTransport()));

        $this->expectException(\IDCT\NATS\Exception\JetStreamException::class);
        $this->expectExceptionMessage('Invalid bucket name');
        // A dotted name would mis-scope $KV.<bucket>.> subjects.
        $client->jetStream()->keyValue('bad.bucket');
    }

    public function testObjectStoreRejectsInvalidBucketName(): void
    {
        $client = $this->own(new NatsClient(new NatsOptions(), new FakeTransport()));

        $this->expectException(\IDCT\NATS\Exception\JetStreamException::class);
        $this->expectExceptionMessage('Invalid bucket name');
        $client->jetStream()->objectStore('bad/bucket');
    }

    public function testExtractSequencesParseElevenTokenDomainReplySubject(): void
    {
        $client = $this->own(new NatsClient(new NatsOptions(), new FakeTransport()));
        $js = $client->jetStream();

        $streamMethod = new \ReflectionMethod($js, 'extractStreamSequence');

        // Domain-qualified ACK subject WITHOUT a trailing random token (11 tokens): stream sequence at
        // index 7. Previously fell through to null, silently disabling KV/ObjectStore revision on
        // JetStream-domain/leaf deployments. (Consumer-sequence parsing for every token form is now
        // covered by JsMessageMetadataTest, which the ordered consumer uses.)
        $message = new NatsMessage('s', 1, '$JS.ACK.hub.ACC123.ORDERS.CONS.1.42.7.123.0', 'x');

        self::assertSame(42, $streamMethod->invoke($js, $message));
    }

    public function testExtractStreamSequenceReturnsNullForInvalidReplySubject(): void
    {
        $client = $this->own(new NatsClient(new NatsOptions(), new FakeTransport()));
        $js = $client->jetStream();

        $method = new \ReflectionMethod($js, 'extractStreamSequence');

        $noReply = new NatsMessage('s', 1, null, 'x');
        $shortReply = new NatsMessage('s', 1, '$JS.ACK.short', 'x');
        $wrongPrefix = new NatsMessage('s', 1, '$JS.FC.ORDERS.token', 'x');
        $nonInt = new NatsMessage('s', 1, '$JS.ACK.ORDERS.CONS.1.NaN.2.123.0', 'x');

        self::assertNull($method->invoke($js, $noReply));
        self::assertNull($method->invoke($js, $shortReply));
        self::assertNull($method->invoke($js, $wrongPrefix));
        self::assertNull($method->invoke($js, $nonInt));
    }

    /**
     * A data message carrying user headers but NO status line (Status 0) is real payload and must be
     * delivered (returns false). A non-100 status frame (e.g. 404/409/503) is a JetStream control/error
     * frame, never user data, and must be intercepted so it is not forwarded to the handler (#121).
     */
    public function testHandlePushControlMessageInterceptsNon100StatusButNotDataMessages(): void
    {
        $client = $this->own(new NatsClient(new NatsOptions(), new FakeTransport()));
        $js = $client->jetStream();

        $method = new \ReflectionMethod($js, 'handlePushControlMessage');

        // A headered data message with no Status line -> delivered as data.
        $dataHeaders = NatsHeaders::toWireBlock(['My-Header' => 'value']);
        $dataMessage = new NatsMessage('deliver', 1, null, 'body', $dataHeaders);
        self::assertFalse($method->invoke($js, $dataMessage));

        // A non-100 status frame -> intercepted (withheld from the handler).
        $statusHeaders = NatsHeaders::toWireBlock([
            'Status' => '404',
            'Description' => 'No Messages',
        ]);
        $statusMessage = new NatsMessage('deliver', 1, null, '', $statusHeaders);
        self::assertTrue($method->invoke($js, $statusMessage));
    }

    public function testHandlePushControlMessageHeartbeatWithoutReplyReturnsTrue(): void
    {
        $client = $this->own(new NatsClient(new NatsOptions(), new FakeTransport()));
        $js = $client->jetStream();

        $method = new \ReflectionMethod($js, 'handlePushControlMessage');

        $headers = NatsHeaders::toWireBlock([
            'Status' => '100',
            'Description' => 'Idle Heartbeat',
        ]);
        $message = new NatsMessage('deliver', 1, null, '', $headers);

        self::assertTrue($method->invoke($js, $message));
    }

    public function testHandlePushControlMessageRepliesToJetStreamFlowControlSubject(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();
        $js = $client->jetStream();

        $method = new \ReflectionMethod($js, 'handlePushControlMessage');

        $headers = "NATS/1.0 100 Idle Heartbeat\r\nStatus: 100\r\nDescription: Idle Heartbeat\r\n\r\n";
        $message = new NatsMessage('deliver', 1, '$JS.FC.ORDERS.token', '', $headers);

        self::assertTrue($method->invoke($js, $message));
        self::assertStringContainsString('PUB $JS.FC.ORDERS.token 0' . "\r\n\r\n", implode('', $transport->writes));
    }

    /**
     * Verifies getStreamMessage() preserves a falsy body such as "0" instead of dropping it.
     */
    public function testGetStreamMessagePreservesZeroPayload(): void
    {
        $apiResponse = json_encode([
            'message' => ['subject' => 'events.zero', 'seq' => 1, 'data' => base64_encode('0')],
        ], JSON_THROW_ON_ERROR);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($apiResponse), $apiResponse),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $message = $client->jetStream()->getStreamMessage('EVENTS', 1)->await();

        self::assertSame('0', $message->payload);
        self::assertSame('events.zero', $message->subject);
        self::assertNull($message->rawHeaders);
    }

    /**
     * Verifies getStreamMessage() decodes the stored header block onto rawHeaders.
     */
    public function testGetStreamMessageDecodesHeaders(): void
    {
        $headerBlock = "NATS/1.0\r\nX-Custom: present\r\n\r\n";
        $apiResponse = json_encode([
            'message' => [
                'subject' => 'events.hdr',
                'seq' => 2,
                'data' => base64_encode('body'),
                'hdrs' => base64_encode($headerBlock),
            ],
        ], JSON_THROW_ON_ERROR);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($apiResponse), $apiResponse),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $message = $client->jetStream()->getStreamMessage('EVENTS', 2)->await();

        self::assertSame('body', $message->payload);
        self::assertSame($headerBlock, $message->rawHeaders);
        self::assertSame('present', NatsHeaders::fromWireBlock($message->rawHeaders)['X-Custom'] ?? null);
    }

    /**
     * Verifies getStreamMessage() leaves rawHeaders null when no header block is stored.
     */
    public function testGetStreamMessageWithoutHeadersReturnsNullRawHeaders(): void
    {
        $apiResponse = json_encode([
            'message' => ['subject' => 'events.plain', 'seq' => 3, 'data' => base64_encode('hello')],
        ], JSON_THROW_ON_ERROR);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($apiResponse), $apiResponse),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $message = $client->jetStream()->getStreamMessage('EVENTS', 3)->await();

        self::assertSame('hello', $message->payload);
        self::assertNull($message->rawHeaders);
    }

    public function testDirectGetStreamMessageReturnsRawBodyAndHeaders(): void
    {
        $headerBlock = "NATS/1.0\r\nNats-Stream: EVENTS\r\nNats-Subject: events.order\r\nNats-Sequence: 2\r\nNats-Time-Stamp: 2024-01-01T00:00:00.000000000Z\r\n\r\n";
        $body = '{"id":1}';
        $hdrLen = strlen($headerBlock);
        $totalLen = $hdrLen + strlen($body);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("HMSG _INBOX.any 1 %d %d\r\n%s%s\r\n", $hdrLen, $totalLen, $headerBlock, $body),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $message = $client->jetStream()->directGetStreamMessage('EVENTS', 2)->await();

        // The original subject travels in Nats-Subject; the body is the raw payload.
        self::assertSame('events.order', $message->subject);
        self::assertSame($body, $message->payload);
        self::assertSame('2', NatsHeaders::fromWireBlock($message->rawHeaders)['Nats-Sequence'] ?? null);

        $written = implode('', $transport->writes);
        self::assertStringContainsString('$JS.API.DIRECT.GET.EVENTS', $written);
        self::assertStringContainsString('"seq":2', $written);
    }

    public function testDirectGetLastMessageForSubjectRequestsLastBySubj(): void
    {
        $headerBlock = "NATS/1.0\r\nNats-Stream: EVENTS\r\nNats-Subject: events.order\r\nNats-Sequence: 7\r\n\r\n";
        $body = 'last';
        $hdrLen = strlen($headerBlock);
        $totalLen = $hdrLen + strlen($body);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("HMSG _INBOX.any 1 %d %d\r\n%s%s\r\n", $hdrLen, $totalLen, $headerBlock, $body),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $message = $client->jetStream()->directGetLastMessageForSubject('EVENTS', 'events.order')->await();

        self::assertSame('events.order', $message->subject);
        self::assertSame('last', $message->payload);

        $written = implode('', $transport->writes);
        self::assertStringContainsString('$JS.API.DIRECT.GET.EVENTS', $written);
        self::assertStringContainsString('"last_by_subj":"events.order"', $written);
    }

    public function testDirectGetStreamMessageThrowsOnNotFound(): void
    {
        $statusBlock = "NATS/1.0 404 Message Not Found\r\n\r\n";
        $len = strlen($statusBlock);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("HMSG _INBOX.any 1 %d %d\r\n%s\r\n", $len, $len, $statusBlock),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Message Not Found');
        $client->jetStream()->directGetStreamMessage('EVENTS', 999)->await();
    }

    public function testSubscribeOrderedConsumerRecreatesOnSequenceGap(): void
    {
        $createReply = static fn(string $name): string => json_encode([
            'stream_name' => 'EVENTS',
            'name' => $name,
            'config' => ['deliver_subject' => 'deliver.ord', 'ack_policy' => 'none'],
        ], JSON_THROW_ON_ERROR);
        $deleteReply = '{"success":true}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        // Mux inbox (#118): CREATE/DELETE replies echo on the request's captured reply-to; the deliver
        // frames use the sid the server actually assigned to the deliver SUB (no per-request SUB shift).
        $this->orderedConsumerServer(
            $transport,
            onCreate: [
                static fn(string $rt): array => [self::muxMsg($rt, $createReply('ORD1'))],
                static fn(string $rt): array => [self::muxMsg($rt, $createReply('ORD2'))],
            ],
            onDelete: [
                static fn(string $rt): array => [self::muxMsg($rt, $deleteReply)],
            ],
            deliverEpochs: [
                static fn(int $sid): array => [
                    // In-order delivery: consumer seq 1 / stream seq 1 -> next expected consumer seq 2.
                    "MSG deliver.ord $sid \$JS.ACK.EVENTS.ORD1.1.1.1.0.0 4\r\nmsg1\r\n",
                    // A missed push: consumer seq jumps to 3 (expected 2). The consumer is recreated from
                    // the stream sequence after the last in-order message (1+1=2) and THIS is DISCARDED.
                    "MSG deliver.ord $sid \$JS.ACK.EVENTS.ORD1.3.4.3.0.0 4\r\nbad3\r\n",
                ],
                // The rotated (second) epoch delivers nothing here: the server-side replay from
                // opt_start_seq is exercised against a real server in JetStreamIntegrationTest.
            ],
        );

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $received = [];
        $client->jetStream()->subscribeOrderedConsumer('EVENTS', static function (NatsMessage $message) use (&$received): void {
            $received[] = $message->payload;
        }, 'events.>')->await();

        for ($i = 0; $i < 6; $i++) {
            $client->processIncoming()->await();
        }

        // The out-of-order message that exposed the gap (seq 3) is DISCARDED, never delivered out of
        // order. (The in-order replay the server then produces from opt_start_seq is exercised
        // end-to-end against a real server in JetStreamIntegrationTest, since FakeTransport cannot
        // model server-side replay.)
        self::assertSame(['msg1'], $received);

        $written = implode('', $transport->writes);
        // Exactly one recreate: one DELETE of the original consumer ...
        self::assertSame(1, substr_count($written, '$JS.API.CONSUMER.DELETE.EVENTS.ORD1'));
        // ... and two CREATEs total (the initial consumer plus the single recreate) - no storm.
        self::assertSame(2, substr_count($written, '$JS.API.CONSUMER.CREATE.EVENTS'));
        // The recreate resumes from the expected (first missing) sequence, not the out-of-order one.
        self::assertStringContainsString('"opt_start_seq":2', $written);
    }

    /**
     * The server refuses opt_start_time beside by_start_sequence, so the recreate that resumes by sequence leaves the
     * start time of a by_start_time consumer out and keeps the caller's other fields (#421).
     */
    public function testOrderedConsumerStartedByStartTimeRecreatesBySequenceWithoutTheStartTime(): void
    {
        $createReply = static fn(string $name): string => json_encode([
            'stream_name' => 'EVENTS',
            'name' => $name,
            'config' => ['deliver_subject' => 'deliver.ord', 'ack_policy' => 'none'],
        ], JSON_THROW_ON_ERROR);
        $deleteReply = '{"success":true}';

        $transport = new FakeTransport([self::INFO_2_12, "PONG\r\n"]);
        $this->orderedConsumerServer(
            $transport,
            onCreate: [
                static fn(string $rt): array => [self::muxMsg($rt, $createReply('ORD1'))],
                static fn(string $rt): array => [self::muxMsg($rt, $createReply('ORD2'))],
            ],
            onDelete: [
                static fn(string $rt): array => [self::muxMsg($rt, $deleteReply)],
            ],
            deliverEpochs: [
                static fn(int $sid): array => [
                    // Stream sequence 7 is the first delivery, then a push is missed (consumer seq 3, expected 2).
                    "MSG deliver.ord $sid \$JS.ACK.EVENTS.ORD1.1.7.1.0.0 4\r\nmsg7\r\n",
                    "MSG deliver.ord $sid \$JS.ACK.EVENTS.ORD1.1.9.3.0.0 4\r\nbad9\r\n",
                ],
            ],
        );

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $client->jetStream()->subscribeOrderedConsumer('EVENTS', static function (NatsMessage $message): void {}, consumerOverrides: [
            'deliver_policy' => 'by_start_time',
            'opt_start_time' => '2026-01-02T03:04:05Z',
            'headers_only' => true,
        ])->await();

        for ($i = 0; $i < 6; $i++) {
            $client->processIncoming()->await();
        }

        $configs = self::createdConsumerConfigs($transport);
        self::assertCount(2, $configs);
        self::assertSame('by_start_time', $configs[0]['deliver_policy']);
        self::assertSame('2026-01-02T03:04:05Z', $configs[0]['opt_start_time']);
        self::assertSame('by_start_sequence', $configs[1]['deliver_policy']);
        self::assertSame(8, $configs[1]['opt_start_seq']);
        self::assertArrayNotHasKey('opt_start_time', $configs[1]);
        self::assertTrue($configs[1]['headers_only']);
    }

    /**
     * A recreate before the first delivery still starts at the caller's time, and the recreate after a later delivery
     * drops it: the start time is left out of one recreate, not taken from the initial options (#421).
     */
    public function testOrderedConsumerStartedByStartTimeKeepsTheStartTimeUntilTheFirstDelivery(): void
    {
        $createReply = static fn(string $name): string => json_encode([
            'stream_name' => 'EVENTS',
            'name' => $name,
            'config' => ['deliver_subject' => 'deliver.ord', 'ack_policy' => 'none'],
        ], JSON_THROW_ON_ERROR);
        $deleteReply = '{"success":true}';

        $transport = new FakeTransport([self::INFO_2_12, "PONG\r\n"]);
        $rotatedSid = 0;
        $this->orderedConsumerServer(
            $transport,
            onCreate: [
                static fn(string $rt): array => [self::muxMsg($rt, $createReply('ORD1'))],
                // ORD2 delivers on the rotated inbox after its create reply: stream sequence 7, then a missed push.
                static function (string $rt) use ($createReply, &$rotatedSid): array {
                    return [
                        self::muxMsg($rt, $createReply('ORD2')),
                        "MSG deliver.ord $rotatedSid \$JS.ACK.EVENTS.ORD2.1.7.1.0.0 4\r\nmsg7\r\n",
                        "MSG deliver.ord $rotatedSid \$JS.ACK.EVENTS.ORD2.1.9.3.0.0 4\r\nbad9\r\n",
                    ];
                },
                static fn(string $rt): array => [self::muxMsg($rt, $createReply('ORD3'))],
            ],
            onDelete: [
                static fn(string $rt): array => [self::muxMsg($rt, $deleteReply)],
                static fn(string $rt): array => [self::muxMsg($rt, $deleteReply)],
            ],
            deliverEpochs: [
                // The very first push is already missed (consumer seq 2, expected 1): nothing is delivered yet.
                static fn(int $sid): array => ["MSG deliver.ord $sid \$JS.ACK.EVENTS.ORD1.1.6.2.0.0 4\r\nbad6\r\n"],
                static function (int $sid) use (&$rotatedSid): array {
                    $rotatedSid = $sid;

                    return [];
                },
            ],
        );

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $client->jetStream()->subscribeOrderedConsumer('EVENTS', static function (NatsMessage $message): void {}, consumerOverrides: [
            'deliver_policy' => 'by_start_time',
            'opt_start_time' => '2026-01-02T03:04:05Z',
        ])->await();

        for ($i = 0; $i < 8; $i++) {
            $client->processIncoming()->await();
        }

        $configs = self::createdConsumerConfigs($transport);
        self::assertCount(3, $configs);
        self::assertSame('by_start_time', $configs[1]['deliver_policy']);
        self::assertSame('2026-01-02T03:04:05Z', $configs[1]['opt_start_time']);
        self::assertArrayNotHasKey('opt_start_seq', $configs[1]);
        self::assertSame('by_start_sequence', $configs[2]['deliver_policy']);
        self::assertSame(8, $configs[2]['opt_start_seq']);
        self::assertArrayNotHasKey('opt_start_time', $configs[2]);
    }

    /**
     * The config of each CONSUMER.CREATE the transport has seen, in write order.
     *
     * @return list<array<string,mixed>>
     */
    private static function createdConsumerConfigs(FakeTransport $transport): array
    {
        $configs = [];
        foreach (self::jsApiRequests($transport) as [$subject, $body]) {
            if (str_starts_with($subject, '$JS.API.CONSUMER.CREATE.')) {
                /** @var array<string,mixed> $config */
                $config = $body['config'];
                $configs[] = $config;
            }
        }

        return $configs;
    }

    /**
     * Recreates rotate the deliver sid, so the sid subscribeOrderedConsumer() returned goes stale
     * after the first rotation and a plain unsubscribe() then matches nothing - pre-fix the
     * consumer (and its watchdog) could never be stopped again. stopOrderedConsumer() resolves the
     * CURRENT sid through the shared state: after a gap-driven rotation from sid 2 to sid 3, a stop
     * by the ORIGINAL sid must unsubscribe sid 3 and delete the CURRENT server-side consumer.
     */
    public function testStopOrderedConsumerStopsAfterRecreateRotatedTheSid(): void
    {
        $createReply = static fn(string $name): string => json_encode([
            'stream_name' => 'EVENTS',
            'name' => $name,
            'config' => ['deliver_subject' => 'deliver.ord', 'ack_policy' => 'none'],
        ], JSON_THROW_ON_ERROR);
        $deleteReply = '{"success":true}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->orderedConsumerServer(
            $transport,
            onCreate: [
                static fn(string $rt): array => [self::muxMsg($rt, $createReply('ORD1'))],
                static fn(string $rt): array => [self::muxMsg($rt, $createReply('ORD2'))],
            ],
            onDelete: [
                static fn(string $rt): array => [self::muxMsg($rt, $deleteReply)],
                static fn(string $rt): array => [self::muxMsg($rt, $deleteReply)],
            ],
            deliverEpochs: [
                static fn(int $sid): array => [
                    "MSG deliver.ord $sid \$JS.ACK.EVENTS.ORD1.1.1.1.0.0 4\r\nmsg1\r\n",
                    // Gap (consumer seq 3, expected 2) -> recreate rotates the deliver sid.
                    "MSG deliver.ord $sid \$JS.ACK.EVENTS.ORD1.3.4.3.0.0 4\r\nbad3\r\n",
                ],
            ],
        );

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $sid = $client->jetStream()->subscribeOrderedConsumer('EVENTS', static function (NatsMessage $message): void {}, 'events.>')->await();
        self::assertSame(2, $sid);

        for ($i = 0; $i < 6; $i++) {
            $client->processIncoming()->await();
        }

        // The rotation happened: the initial inbox (sid 2) was unsubscribed by the recreate.
        $written = implode('', $transport->writes);
        self::assertStringContainsString("UNSUB 2\r\n", $written, 'precondition: the recreate must have rotated away from sid 2');
        self::assertSame(2, substr_count($written, '$JS.API.CONSUMER.CREATE.EVENTS'));

        // Stop by the ORIGINAL sid: must stop the CURRENT instance (sid 3), not no-op on the stale one.
        $client->jetStream()->stopOrderedConsumer($sid)->await();

        $written = implode('', $transport->writes);
        self::assertStringContainsString("UNSUB 3\r\n", $written, 'stop must unsubscribe the CURRENT rotated sid');
        self::assertSame(1, substr_count($written, '$JS.API.CONSUMER.DELETE.EVENTS.ORD2'), 'stop must delete the CURRENT server-side consumer');
    }

    /**
     * ADR-9: an idle heartbeat's Nats-Last-Consumer reveals deliveries that never reached this
     * client (interest gap / local drops). Heartbeats keep flowing, so the #113 total-silence
     * watchdog never fires - and with ack-none or max_deliver=1 nothing redelivers, making the
     * gap PERMANENT and previously invisible on every channel (the heartbeat frames were swallowed
     * before the user handler could inspect them). The mismatch must surface via the error
     * listener; a matching heartbeat must NOT false-positive. The signal is ONE-SHOT PER GAP
     * EPISODE: a second heartbeat reporting the same persistent gap must not spam a second report,
     * and a delivery that advances the local sequence re-arms it so a LATER gap episode is
     * reported again (2nd-round review: neither property was pinned before).
     */
    public function testPushConsumerHeartbeatSequenceMismatchIsSurfaced(): void
    {
        $createReply = '{"stream_name":"EVENTS","name":"EPH1","config":{"deliver_subject":"_INBOX.JS.PUSH.x","ack_policy":"none"}}';
        $hbOk = "NATS/1.0 100 Idle Heartbeat\r\nNats-Last-Consumer: 1\r\n\r\n";
        $hbGap = "NATS/1.0 100 Idle Heartbeat\r\nNats-Last-Consumer: 3\r\n\r\n";
        $hbGap2 = "NATS/1.0 100 Idle Heartbeat\r\nNats-Last-Consumer: 6\r\n\r\n";

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $transport->enqueueOnWriteContaining = [
            'SUB _INBOX.JS.PUSH' => [
                // Delivery with consumer seq 1, then a heartbeat agreeing (no gap), then a
                // heartbeat revealing the server delivered up to seq 3.
                "MSG events.a 2 \$JS.ACK.EVENTS.EPH1.1.5.1.0.0 2\r\nm1\r\n",
                sprintf("HMSG _INBOX.hb 2 %d %d\r\n%s\r\n", strlen($hbOk), strlen($hbOk), $hbOk),
                sprintf("HMSG _INBOX.hb 2 %d %d\r\n%s\r\n", strlen($hbGap), strlen($hbGap), $hbGap),
                // The SAME gap episode persists: this heartbeat must NOT produce a second report.
                sprintf("HMSG _INBOX.hb 2 %d %d\r\n%s\r\n", strlen($hbGap), strlen($hbGap), $hbGap),
                // A delivery advancing the local sequence (to 4) re-arms the one-shot ...
                "MSG events.a 2 \$JS.ACK.EVENTS.EPH1.2.9.4.0.0 2\r\nm2\r\n",
                // ... so a NEW gap episode (server at 6, client at 4) is reported again.
                sprintf("HMSG _INBOX.hb 2 %d %d\r\n%s\r\n", strlen($hbGap2), strlen($hbGap2), $hbGap2),
            ],
        ];
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createReply), $createReply),
        ]);

        $errors = [];
        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000, errorListener: static function (\Throwable $e) use (&$errors): void {
            $errors[] = $e;
        }), $transport));
        $client->connect()->await();

        $received = [];
        $client->jetStream()->subscribeEphemeralPushConsumer(
            'EVENTS',
            static function (NatsMessage $m) use (&$received): void {
                $received[] = $m->payload;
            },
            consumerOptions: ['idle_heartbeat' => 5_000_000_000],
        )->await();

        for ($i = 0; $i < 8; $i++) {
            $client->processIncoming()->await();
        }
        $client->disconnect()->await();

        self::assertSame(['m1', 'm2'], $received, 'heartbeats stay withheld from the user handler');
        $mismatches = array_values(array_filter(
            $errors,
            static fn(\Throwable $e): bool => str_contains($e->getMessage(), 'consumer sequence mismatch'),
        ));
        self::assertCount(2, $mismatches, 'exactly one report per gap episode: the repeated gap heartbeat must not spam, the post-delivery gap must re-report');
        self::assertStringContainsString('up to sequence 3 but only 1', $mismatches[0]->getMessage());
        self::assertStringContainsString('up to sequence 6 but only 4', $mismatches[1]->getMessage(), 'the delivery must re-arm the signal for the second episode');
    }

    /**
     * Re-attaching to a DURABLE with delivery history must NOT false-alarm: the first heartbeat of
     * a session reports the consumer's historical Nats-Last-Consumer, which reached a PREVIOUS
     * session - not lost traffic. The gap check arms only once a delivery fixes a session baseline
     * (nats.go checkForSequenceMismatch's empty-cmeta early return).
     */
    public function testPushConsumerHeartbeatMismatchNotSignaledBeforeFirstSessionDelivery(): void
    {
        $createReply = '{"stream_name":"EVENTS","name":"DUR1","config":{"deliver_subject":"_INBOX.JS.PUSH.x","ack_policy":"none"}}';
        $hbHistory = "NATS/1.0 100 Idle Heartbeat\r\nNats-Last-Consumer: 41\r\n\r\n";

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $transport->enqueueOnWriteContaining = [
            'SUB _INBOX.JS.PUSH' => [
                // The first frame of the session is a heartbeat carrying the durable's HISTORY.
                sprintf("HMSG _INBOX.hb 2 %d %d\r\n%s\r\n", strlen($hbHistory), strlen($hbHistory), $hbHistory),
            ],
        ];
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createReply), $createReply),
        ]);

        $errors = [];
        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000, errorListener: static function (\Throwable $e) use (&$errors): void {
            $errors[] = $e;
        }), $transport));
        $client->connect()->await();

        $client->jetStream()->subscribeEphemeralPushConsumer(
            'EVENTS',
            static function (NatsMessage $m): void {},
            consumerOptions: ['idle_heartbeat' => 5_000_000_000],
        )->await();

        for ($i = 0; $i < 3; $i++) {
            $client->processIncoming()->await();
        }
        $client->disconnect()->await();

        self::assertSame([], array_values(array_filter(
            $errors,
            static fn(\Throwable $e): bool => str_contains($e->getMessage(), 'consumer sequence mismatch'),
        )), 'a pre-first-delivery heartbeat reporting history must not false-alarm');
    }

    /**
     * ADR-9 replacement detection, heartbeat arm (2nd-round review): a heartbeat reporting
     * Nats-Last-Consumer BELOW the session's tracked max means the consumer was replaced
     * server-side (delete + recreate resets cseq to 1 - within one instance cseq only advances).
     * Pre-fix the strictly-greater check ignored the regression AND the stale high-water mark then
     * masked every real gap in the new instance until it passed the old maximum. The regression
     * must surface exactly once (the rebase ends the episode: a repeat of the same report is
     * silent), REBASE the tracker to the reported value, and re-arm the gap signal so a real gap
     * in the NEW instance fires against ITS numbering.
     */
    public function testPushConsumerHeartbeatRegressionSignalsReplacementAndRebasesTracker(): void
    {
        $createReply = '{"stream_name":"EVENTS","name":"EPH1","config":{"deliver_subject":"_INBOX.JS.PUSH.x","ack_policy":"none"}}';
        $hbBehind = "NATS/1.0 100 Idle Heartbeat\r\nNats-Last-Consumer: 1\r\n\r\n";
        $hbNewGap = "NATS/1.0 100 Idle Heartbeat\r\nNats-Last-Consumer: 3\r\n\r\n";

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $transport->enqueueOnWriteContaining = [
            'SUB _INBOX.JS.PUSH' => [
                // Delivery fixes the session baseline at cseq 2 ...
                "MSG events.a 2 \$JS.ACK.EVENTS.EPH1.1.6.2.0.0 2\r\nm1\r\n",
                // ... then a heartbeat REGRESSES to 1: the consumer was replaced - one report.
                sprintf("HMSG _INBOX.hb 2 %d %d\r\n%s\r\n", strlen($hbBehind), strlen($hbBehind), $hbBehind),
                // The same report again is silent: the tracker was rebased to 1 (1 == 1).
                sprintf("HMSG _INBOX.hb 2 %d %d\r\n%s\r\n", strlen($hbBehind), strlen($hbBehind), $hbBehind),
                // A REAL gap in the NEW instance (server at 3, client rebased to 1) fires again;
                // its "but only 1" (not "but only 2") pins that the tracker followed the new
                // instance rather than the stale session max.
                sprintf("HMSG _INBOX.hb 2 %d %d\r\n%s\r\n", strlen($hbNewGap), strlen($hbNewGap), $hbNewGap),
            ],
        ];
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createReply), $createReply),
        ]);

        $errors = [];
        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000, errorListener: static function (\Throwable $e) use (&$errors): void {
            $errors[] = $e;
        }), $transport));
        $client->connect()->await();

        $received = [];
        $client->jetStream()->subscribeEphemeralPushConsumer(
            'EVENTS',
            static function (NatsMessage $m) use (&$received): void {
                $received[] = $m->payload;
            },
            consumerOptions: ['idle_heartbeat' => 5_000_000_000],
        )->await();

        for ($i = 0; $i < 6; $i++) {
            $client->processIncoming()->await();
        }
        $client->disconnect()->await();

        self::assertSame(['m1'], $received);
        $mismatches = array_values(array_filter(
            $errors,
            static fn(\Throwable $e): bool => str_contains($e->getMessage(), 'consumer sequence mismatch'),
        ));
        self::assertCount(2, $mismatches, 'one replacement report (not two for the same regression) plus one gap report in the new instance');
        self::assertStringContainsString('last delivered sequence 1 below the 2 already seen', $mismatches[0]->getMessage());
        self::assertStringContainsString('appears to have been replaced', $mismatches[0]->getMessage());
        self::assertStringContainsString('up to sequence 3 but only 1', $mismatches[1]->getMessage(), 'the tracker must have been REBASED to the reported value, re-arming gap detection for the new instance');
    }

    /**
     * ADR-9 replacement detection, delivery arm (2nd-round review): a delivered consumerSequence
     * LOWER than the session's tracked max means a replaced instance (redeliveries always get
     * fresh cseqs, and the in-order transport makes heartbeat/delivery ordering exact) - the
     * tracker must rebase to it SILENTLY so gap detection follows the new instance. Pre-fix the
     * monotonic-max tracker ignored the regression and a subsequent heartbeat compared against
     * the stale high-water mark.
     */
    public function testPushConsumerDeliveryRegressionRebasesTrackerSilently(): void
    {
        $createReply = '{"stream_name":"EVENTS","name":"EPH1","config":{"deliver_subject":"_INBOX.JS.PUSH.x","ack_policy":"none"}}';
        $hbNewGap = "NATS/1.0 100 Idle Heartbeat\r\nNats-Last-Consumer: 2\r\n\r\n";

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $transport->enqueueOnWriteContaining = [
            'SUB _INBOX.JS.PUSH' => [
                // Session baseline at cseq 5 ...
                "MSG events.a 2 \$JS.ACK.EVENTS.EPH1.1.9.5.0.0 2\r\nm1\r\n",
                // ... then the REPLACED instance delivers its cseq 1: silent rebase (still a
                // delivery - it must reach the handler).
                "MSG events.a 2 \$JS.ACK.EVENTS.EPH1.1.10.1.0.0 2\r\nm2\r\n",
                // A heartbeat at 2: against the rebased tracker (1) this is a REAL gap in the new
                // instance and must fire; against the stale max (5) it would have been treated as
                // yet another regression (or pre-fix: silently masked).
                sprintf("HMSG _INBOX.hb 2 %d %d\r\n%s\r\n", strlen($hbNewGap), strlen($hbNewGap), $hbNewGap),
            ],
        ];
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createReply), $createReply),
        ]);

        $errors = [];
        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000, errorListener: static function (\Throwable $e) use (&$errors): void {
            $errors[] = $e;
        }), $transport));
        $client->connect()->await();

        $received = [];
        $client->jetStream()->subscribeEphemeralPushConsumer(
            'EVENTS',
            static function (NatsMessage $m) use (&$received): void {
                $received[] = $m->payload;
            },
            consumerOptions: ['idle_heartbeat' => 5_000_000_000],
        )->await();

        for ($i = 0; $i < 5; $i++) {
            $client->processIncoming()->await();
        }
        $client->disconnect()->await();

        self::assertSame(['m1', 'm2'], $received, 'the regressed delivery is still user data and must reach the handler');
        $mismatches = array_values(array_filter(
            $errors,
            static fn(\Throwable $e): bool => str_contains($e->getMessage(), 'consumer sequence mismatch'),
        ));
        self::assertCount(1, $mismatches, 'the delivery regression itself must be SILENT; only the new instance\'s real gap reports');
        self::assertStringContainsString('up to sequence 2 but only 1', $mismatches[0]->getMessage(), 'the gap must be measured against the REBASED tracker, not the stale max');
        self::assertStringNotContainsString('appears to have been replaced', $mismatches[0]->getMessage());
    }

    /**
     * A stop RACING an in-flight recreate must not resurrect the consumer: the recreate here is
     * suspended awaiting its CONSUMER.CREATE reply (attempt #1 gets no reply and times out) when
     * stopOrderedConsumer() runs. When a later create attempt then SUCCEEDS, the recreate must see
     * the stopped latch, tear the fresh instance down (unsubscribe its inbox, delete the consumer),
     * and never install it or re-arm the watchdog - otherwise a live consumer would keep delivering
     * AFTER a successful stop, with the stop handle already deregistered: permanently unstoppable.
     */
    public function testStopOrderedConsumerDuringInFlightRecreateDoesNotResurrect(): void
    {
        $createReply = static fn(string $name): string => json_encode([
            'stream_name' => 'EVENTS',
            'name' => $name,
            'config' => ['deliver_subject' => 'deliver.ord', 'ack_policy' => 'none'],
        ], JSON_THROW_ON_ERROR);
        $deleteReply = '{"success":true}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ], blockWhenEmpty: true);
        $this->orderedConsumerServer(
            $transport,
            onCreate: [
                static fn(string $rt): array => [self::muxMsg($rt, $createReply('ORD1'))],
                // Recreate attempt #1: NO reply - the recreate parks in this await while stop runs.
                static fn(string $rt): array => [],
                // Attempt #2 succeeds - but by then the consumer is stopped, so it must be torn down.
                static fn(string $rt): array => [self::muxMsg($rt, $createReply('ORD3'))],
            ],
            onDelete: [
                static fn(string $rt): array => [self::muxMsg($rt, $deleteReply)],
                static fn(string $rt): array => [self::muxMsg($rt, $deleteReply)],
                static fn(string $rt): array => [self::muxMsg($rt, $deleteReply)],
            ],
            deliverEpochs: [
                static fn(int $sid): array => [
                    "MSG deliver.ord $sid \$JS.ACK.EVENTS.ORD1.1.1.1.0.0 4\r\nmsg1\r\n",
                    // Gap -> recreate starts and parks awaiting attempt #1's (withheld) reply.
                    "MSG deliver.ord $sid \$JS.ACK.EVENTS.ORD1.3.4.3.0.0 4\r\nbad3\r\n",
                ],
            ],
        );

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 300, pingIntervalSeconds: 0), $transport));
        $client->connect()->await();

        $js = $client->jetStream();
        $sid = $js->subscribeOrderedConsumer('EVENTS', static function (NatsMessage $message): void {}, 'events.>')->await();

        // The whole gap->recreate saga runs INSIDE one dispatch (the recreate's awaits are part of
        // the delivering processIncoming call), so the stop cannot be issued from this fiber
        // mid-recreate - and a wall-clock timer could fire BEFORE the recreate even starts under
        // CI load (stopping the not-yet-recreating consumer and spinning the pump to its
        // deadline). Trigger it from the WIRE instead: attempt #1's CONSUMER.CREATE - the second
        // CREATE overall, and the FIRST this hook observes (the initial create predates it) -
        // proves the recreate is parked in that attempt's 300 ms await, so queue the stop the
        // moment that request is written: it lands on the next event-loop turn, squarely inside
        // the parked await, regardless of scheduler stalls.
        $stopDone = false;
        $createWrites = 0;
        $serverResponder = $transport->onWrite;
        $transport->onWrite = static function (string $bytes) use ($serverResponder, $js, $sid, &$stopDone, &$createWrites): array {
            if (str_contains($bytes, '$JS.API.CONSUMER.CREATE.EVENTS') && ++$createWrites === 1) {
                EventLoop::queue(static function () use ($js, $sid, &$stopDone): void {
                    $js->stopOrderedConsumer($sid)->await();
                    $stopDone = true;
                });
            }

            return $serverResponder !== null ? $serverResponder($bytes) : [];
        };

        // One pump delivers the gap frames and blocks through the recreate saga: attempt #1 parks
        // (reply withheld), the queued stop fires inside that await, attempt #1 times out,
        // attempt #2 succeeds - and must then observe the stop and tear itself down instead of
        // installing.
        $deadlineNs = hrtime(true) + 5_000_000_000;
        while (substr_count(implode('', $transport->writes), '$JS.API.CONSUMER.CREATE.EVENTS') < 3 && hrtime(true) < $deadlineNs) {
            try {
                $client->processIncoming(new \Amp\TimeoutCancellation(0.05))->await();
            } catch (\Amp\CancelledException) {
                // Idle slice; timers (the retry) and the queued stop advance regardless.
            }
        }
        self::assertTrue($stopDone, 'precondition: the wire-triggered stop must have completed');

        // The stop must have landed DURING the recreate: its UNSUB of the then-current inbox
        // (sid 2) precedes attempt #2's CREATE on the wire.
        $written = implode('', $transport->writes);
        $thirdCreate = strpos($written, '$JS.API.CONSUMER.CREATE.EVENTS', (int) strpos($written, '$JS.API.CONSUMER.CREATE.EVENTS', (int) strpos($written, '$JS.API.CONSUMER.CREATE.EVENTS') + 1) + 1);
        self::assertIsInt($thirdCreate);
        self::assertNotFalse(strpos($written, "UNSUB 2\r\n"));
        self::assertLessThan($thirdCreate, (int) strpos($written, "UNSUB 2\r\n"), 'precondition: the stop must land before attempt #2 - inside the in-flight recreate');

        // Grace window: a resurrected consumer would re-arm its watchdog / keep going here.
        delay(0.2);

        $client->disconnect()->await();

        $written = implode('', $transport->writes);
        // The successful attempt-#2 instance was torn down, not installed: its fresh inbox (sid 3,
        // subscribed by the recreate before the create) must be unsubscribed...
        self::assertStringContainsString("UNSUB 3\r\n", $written, 'the never-installed replacement inbox must be released');
        // ...and no further recreate ever ran (exactly 3 CREATEs: initial + the two attempts).
        self::assertSame(3, substr_count($written, '$JS.API.CONSUMER.CREATE.EVENTS'), 'a stopped consumer must never be recreated again');
        // Stop + recreate-delete + stopped-teardown delete all reached the server.
        self::assertGreaterThanOrEqual(2, substr_count($written, '$JS.API.CONSUMER.DELETE.EVENTS'), 'the stopped instances must be deleted');
    }

    /**
     * Sibling of {@see testStopOrderedConsumerDuringInFlightRecreateDoesNotResurrect} covering the
     * OTHER arm of the race (2nd-round review): the stop lands during an in-flight recreate whose
     * remaining attempts then ALL fail while the connection stays Open. Pre-fix the catch only
     * excluded stopped consumers from the (skipped-anyway) deferral, so execution fell through to
     * the terminal branch and emitted "Ordered consumer recreate failed" - paging on-call for a
     * consumer the operator just deliberately stopped. The catch must handle the stop FIRST:
     * release the never-adopted fresh inbox and return silently, mirroring the silent post-create
     * stopped teardown.
     */
    public function testStopRacingRecreateWhoseAttemptsExhaustEmitsNoTerminalError(): void
    {
        $createReply = static fn(string $name): string => json_encode([
            'stream_name' => 'EVENTS',
            'name' => $name,
            'config' => ['deliver_subject' => 'deliver.ord', 'ack_policy' => 'none'],
        ], JSON_THROW_ON_ERROR);
        $deleteReply = '{"success":true}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ], blockWhenEmpty: true);
        $this->orderedConsumerServer(
            $transport,
            onCreate: [
                static fn(string $rt): array => [self::muxMsg($rt, $createReply('ORD1'))],
                // Recreate attempts #1-#3: NO replies - every attempt times out while the
                // connection stays Open, exhausting the budget with the stop already latched.
                static fn(string $rt): array => [],
                static fn(string $rt): array => [],
                static fn(string $rt): array => [],
            ],
            onDelete: [
                // Episode delete of ORD1, the stop's delete of the adopted candidate, and the
                // best-effort orphan reap of all three attempt candidates.
                static fn(string $rt): array => [self::muxMsg($rt, $deleteReply)],
                static fn(string $rt): array => [self::muxMsg($rt, $deleteReply)],
                static fn(string $rt): array => [self::muxMsg($rt, $deleteReply)],
                static fn(string $rt): array => [self::muxMsg($rt, $deleteReply)],
                static fn(string $rt): array => [self::muxMsg($rt, $deleteReply)],
                static fn(string $rt): array => [self::muxMsg($rt, $deleteReply)],
            ],
            deliverEpochs: [
                static fn(int $sid): array => [
                    "MSG deliver.ord $sid \$JS.ACK.EVENTS.ORD1.1.1.1.0.0 4\r\nmsg1\r\n",
                    // Gap -> recreate starts and parks awaiting attempt #1's (withheld) reply.
                    "MSG deliver.ord $sid \$JS.ACK.EVENTS.ORD1.3.4.3.0.0 4\r\nbad3\r\n",
                ],
            ],
        );

        $errors = [];
        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 100, pingIntervalSeconds: 0, errorListener: static function (\Throwable $e) use (&$errors): void {
            $errors[] = $e;
        }), $transport));
        $client->connect()->await();

        $js = $client->jetStream();
        $sid = $js->subscribeOrderedConsumer('EVENTS', static function (NatsMessage $message): void {}, 'events.>')->await();

        // Observe the recreate settling through the shared watchdog state (recreateInFlight is
        // cleared in the recreate's finally on every path), reached via the orderedStops closure.
        $stops = (new \ReflectionProperty(JetStreamContext::class, 'orderedStops'))->getValue($js);
        self::assertIsArray($stops);
        self::assertInstanceOf(\Closure::class, $stops[$sid]);
        $watchdogState = (new \ReflectionFunction($stops[$sid]))->getStaticVariables()['state'] ?? null;
        self::assertInstanceOf(HeartbeatWatchdogState::class, $watchdogState);

        // Wire-triggered stop (same mechanism as the sibling test): attempt #1's CONSUMER.CREATE -
        // the first this hook observes, the initial create predates it - proves the recreate is
        // parked in that attempt's await; queue the stop there.
        $stopDone = false;
        $createWrites = 0;
        $serverResponder = $transport->onWrite;
        $transport->onWrite = static function (string $bytes) use ($serverResponder, $js, $sid, &$stopDone, &$createWrites): array {
            if (str_contains($bytes, '$JS.API.CONSUMER.CREATE.EVENTS') && ++$createWrites === 1) {
                EventLoop::queue(static function () use ($js, $sid, &$stopDone): void {
                    $js->stopOrderedConsumer($sid)->await();
                    $stopDone = true;
                });
            }

            return $serverResponder !== null ? $serverResponder($bytes) : [];
        };

        // Pump until the exhausted episode settles: the gap frames dispatch, attempt #1 parks, the
        // queued stop lands, attempts #1-#3 time out, and the catch must take the stopped branch.
        $deadlineNs = hrtime(true) + 5_000_000_000;
        while ((!$stopDone || $watchdogState->recreateInFlight || substr_count(implode('', $transport->writes), '$JS.API.CONSUMER.CREATE.EVENTS') < 4) && hrtime(true) < $deadlineNs) {
            try {
                $client->processIncoming(new \Amp\TimeoutCancellation(0.05))->await();
            } catch (\Amp\CancelledException) {
                // Idle slice; timers (the retries) and the queued stop advance regardless.
            }
        }
        self::assertTrue($stopDone, 'precondition: the wire-triggered stop must have completed');
        self::assertFalse($watchdogState->recreateInFlight, 'precondition: the exhausted recreate episode must settle');

        $client->disconnect()->await();

        self::assertSame([], $errors, 'a deliberately stopped consumer whose racing recreate then exhausts its attempts must NOT surface a terminal "recreate failed" error');

        $written = implode('', $transport->writes);
        // Teardown is clean: the stop released the then-current inbox (sid 2), the stopped branch
        // released the never-adopted fresh inbox (sid 3), and no further recreate ever ran.
        self::assertStringContainsString("UNSUB 2\r\n", $written, 'the stop must unsubscribe the pre-rotation inbox');
        self::assertStringContainsString("UNSUB 3\r\n", $written, 'the stopped branch must release the never-adopted fresh inbox');
        self::assertSame(4, substr_count($written, '$JS.API.CONSUMER.CREATE.EVENTS'), 'exactly the initial create plus the three exhausted attempts');
        $stopsAfter = (new \ReflectionProperty(JetStreamContext::class, 'orderedStops'))->getValue($js);
        self::assertIsArray($stopsAfter);
        self::assertArrayNotHasKey($sid, $stopsAfter, 'the stop must have deregistered the ordered-stop handle');
    }

    /**
     * The replayed messages from a recreated ordered consumer can arrive on the rotated deliver inbox
     * DURING the recreate CONSUMER.CREATE's own read-pump - before its reply is processed. The new
     * instance must therefore be adopted (name + expected-sequence reset) BEFORE the create await, not
     * after: otherwise those early replay frames are filtered out by the not-yet-adopted consumer name
     * and a later one trips a spurious gap, cascading into a recreate storm under load where only the
     * pre-gap message is ever delivered (#122 regression). Modeled deterministically by echoing the
     * client-chosen name and ordering the first replay frame ahead of the create reply.
     */
    public function testSubscribeOrderedConsumerDeliversReplayArrivingDuringRecreateCreate(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);

        // MSG <subject> <sid> <$JS.ACK reply-to> <len>\r\n<body>\r\n
        $dataFrame = static fn(int $sid, string $consumer, int $delivered, int $sseq, int $cseq, string $body): string => sprintf(
            "MSG deliver.ord %d %s %d\r\n%s\r\n",
            $sid,
            sprintf('$JS.ACK.EVENTS.%s.%d.%d.%d.0.0', $consumer, $delivered, $sseq, $cseq),
            strlen($body),
            $body,
        );
        $createReply = static fn(string $name): string => json_encode([
            'stream_name' => 'EVENTS',
            'name' => $name,
            'config' => ['deliver_subject' => 'deliver.ord', 'ack_policy' => 'none'],
        ], JSON_THROW_ON_ERROR);

        // Dynamic server that echoes the client-chosen consumer name (the real server honours
        // config.name). On the INITIAL create it also queues an in-order msg1 then a gap-exposing bad3;
        // on the RECREATE create it queues the first replayed frame (msg2) BEFORE the create reply, so
        // that frame is dispatched during the create's own read-pump - the race the fix must survive.
        $createSeen = 0;
        $transport->onWrite = static function (string $bytes) use (&$createSeen, $dataFrame, $createReply): array {
            $replyTo = self::requestReplyTo($bytes);
            if (str_contains($bytes, '$JS.API.CONSUMER.DELETE.')) {
                // Mux inbox (#118): the DELETE reply echoes on the request's captured reply-to.
                return [self::muxMsg($replyTo, '{"success":true}')];
            }
            if (str_contains($bytes, '$JS.API.STREAM.INFO.')) {
                return [self::noStreamLookup($replyTo)];
            }
            if (!str_contains($bytes, '$JS.API.CONSUMER.CREATE.')) {
                return [];
            }

            preg_match('/"name":"([^"]+)"/', $bytes, $m);
            $name = $m[1] ?? 'UNKNOWN';
            $reply = $createReply($name);
            $createSeen++;

            if ($createSeen === 1) {
                // Initial create reply on the mux inbox, then delivery on the deliver sid 2:
                // msg1 in order (cseq 1), then bad3 exposing a gap (cseq 3) which triggers the recreate.
                return [
                    self::muxMsg($replyTo, $reply),
                    $dataFrame(2, $name, 1, 1, 1, 'msg1'),
                    $dataFrame(2, $name, 3, 4, 3, 'bad3'),
                ];
            }

            // Recreate: msg2 (cseq 1, sseq 2) on the ROTATED deliver sid 3 (mux has no per-request subs,
            // so the second deliver SUB collapses from the old sid 4 to 3) BEFORE the create reply, so it
            // is delivered during the create pump - it must not be dropped or storm.
            return [
                $dataFrame(3, $name, 1, 2, 1, 'msg2'),
                self::muxMsg($replyTo, $reply),
            ];
        };

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $received = [];
        $client->jetStream()->subscribeOrderedConsumer('EVENTS', static function (NatsMessage $message) use (&$received): void {
            $received[] = $message->payload;
        }, 'events.>')->await();

        for ($i = 0; $i < 10; $i++) {
            $client->processIncoming()->await();
        }

        // msg1 delivered in order; the gap-exposer bad3 discarded; the replay msg2 that arrived DURING
        // the recreate create is delivered (not lost to a name-filter reject then gap storm).
        self::assertContains('msg1', $received);
        self::assertContains('msg2', $received);
        self::assertNotContains('bad3', $received);

        $written = implode('', $transport->writes);
        // Exactly one recreate - no storm.
        self::assertSame(1, substr_count($written, '$JS.API.CONSUMER.DELETE.EVENTS'));
        self::assertSame(2, substr_count($written, '$JS.API.CONSUMER.CREATE.EVENTS'));
    }

    /** @return iterable<string, array{SlowConsumerPolicy}> */
    public static function slowConsumerPolicies(): iterable
    {
        yield 'drop oldest' => [SlowConsumerPolicy::DropOldest];
        yield 'drop newest' => [SlowConsumerPolicy::DropNewest];
        yield 'error' => [SlowConsumerPolicy::Error];
    }

    /** A delivery of consumer $consumer on the deliver sid $sid, with its $JS.ACK reply subject. */
    private static function orderedDelivery(int $sid, string $consumer, int $streamSequence, int $consumerSequence, string $body): string
    {
        return sprintf(
            "MSG deliver.ord %d \$JS.ACK.EVENTS.%s.1.%d.%d.0.0 %d\r\n%s\r\n",
            $sid,
            $consumer,
            $streamSequence,
            $consumerSequence,
            strlen($body),
            $body,
        );
    }

    /**
     * An ordered consumer's inbox is exempt from the per-subscription pending bound (#446): a message dropped there
     * would be the next one in order, and the consumer would be made again for it, over and over. The first ten messages
     * are still queued when a read brings the other ten: only what earlier reads left counts toward the bound (#490).
     */
    #[DataProvider('slowConsumerPolicies')]
    public function testOrderedConsumerQueuesMoreThanThePendingBoundOnItsFirstInbox(SlowConsumerPolicy $policy): void
    {
        $transport = new FakeTransport([self::INFO_2_12, "PONG\r\n"]);
        $create = '{"stream_name":"EVENTS","name":"ORD1","config":{"deliver_subject":"deliver.ord","ack_policy":"none"}}';
        $this->orderedConsumerServer(
            $transport,
            onCreate: [static fn(string $replyTo): array => [self::muxMsg($replyTo, $create)]],
            deliverEpochs: [static fn(int $sid): array => [implode('', array_map(
                static fn(int $sequence): string => self::orderedDelivery($sid, 'ORD1', $sequence, $sequence, 'm-' . $sequence),
                range(11, 20),
            ))]],
        );

        $errors = [];
        $client = $this->own(new NatsClient(new NatsOptions(
            requestTimeoutMs: 1000,
            maxPendingMessagesPerSubscription: 2,
            slowConsumerPolicy: $policy,
            errorListener: static function (\Throwable $error) use (&$errors): void {
                $errors[] = $error->getMessage();
            },
        ), $transport));
        $client->connect()->await();

        $received = [];
        $client->jetStream()->subscribeOrderedConsumer('EVENTS', static function (NatsMessage $message) use (&$received): void {
            $received[] = $message->payload;
        })->await();

        self::queueByHand($client, implode('', array_map(
            static fn(int $sequence): string => self::orderedDelivery(2, 'ORD1', $sequence, $sequence, 'm-' . $sequence),
            range(1, 10),
        )));
        $client->processIncoming()->await();

        self::assertSame(array_map(static fn(int $sequence): string => 'm-' . $sequence, range(1, 20)), $received);
        self::assertSame([], $errors);
        self::assertSame(1, substr_count(implode('', $transport->writes), '$JS.API.CONSUMER.CREATE.EVENTS'));
    }

    /**
     * The inbox of a consumer made again is exempt too (#446), from its subscribe on: its replay can arrive before the
     * answer to its CONSUMER.CREATE, so an exemption made after that answer would come too late. The first three
     * messages of the replay are still queued when the read comes that brings the rest and the answer.
     */
    #[DataProvider('slowConsumerPolicies')]
    public function testOrderedConsumerQueuesMoreThanThePendingBoundOnTheInboxOfAConsumerMadeAgain(SlowConsumerPolicy $policy): void
    {
        $transport = new FakeTransport([self::INFO_2_12, "PONG\r\n"]);
        $createSeen = 0;
        $client = null;
        $transport->onWrite = static function (string $bytes) use (&$createSeen, &$client): array {
            $replyTo = self::requestReplyTo($bytes);
            if (str_contains($bytes, '$JS.API.CONSUMER.DELETE.')) {
                return [self::muxMsg($replyTo, '{"success":true}')];
            }
            if (str_contains($bytes, '$JS.API.STREAM.INFO.')) {
                return [self::noStreamLookup($replyTo)];
            }
            if (!str_contains($bytes, '$JS.API.CONSUMER.CREATE.')) {
                return [];
            }

            preg_match('/"name":"([^"]+)"/', $bytes, $match);
            $name = $match[1] ?? 'UNKNOWN';
            $reply = self::muxMsg($replyTo, sprintf('{"stream_name":"EVENTS","name":"%s","config":{"deliver_subject":"deliver.ord","ack_policy":"none"}}', $name));

            if (++$createSeen === 1) {
                // Deliver sid 2: m-1, then consumer sequence 3, a gap, so the consumer is made again.
                return [$reply, self::orderedDelivery(2, $name, 1, 1, 'm-1'), self::orderedDelivery(2, $name, 3, 3, 'gap')];
            }

            // The new consumer's replay on its inbox (sid 3) in two reads, the answer to its create behind it.
            $replay = ['', ''];
            for ($sequence = 2; $sequence <= 6; $sequence++) {
                $replay[$sequence <= 4 ? 0 : 1] .= self::orderedDelivery(3, $name, $sequence, $sequence - 1, 'm-' . $sequence);
            }
            self::assertInstanceOf(NatsClient::class, $client);
            self::queueByHand($client, $replay[0]);

            return [$replay[1] . $reply];
        };

        $errors = [];
        $client = $this->own(new NatsClient(new NatsOptions(
            requestTimeoutMs: 1000,
            maxPendingMessagesPerSubscription: 2,
            slowConsumerPolicy: $policy,
            errorListener: static function (\Throwable $error) use (&$errors): void {
                $errors[] = $error->getMessage();
            },
        ), $transport));
        $client->connect()->await();

        $received = [];
        $client->jetStream()->subscribeOrderedConsumer('EVENTS', static function (NatsMessage $message) use (&$received): void {
            $received[] = $message->payload;
        })->await();

        for ($i = 0; $i < 5; $i++) {
            $client->processIncoming()->await();
        }

        self::assertSame(['m-1', 'm-2', 'm-3', 'm-4', 'm-5', 'm-6'], $received);
        self::assertSame([], $errors);
        self::assertSame(2, substr_count(implode('', $transport->writes), '$JS.API.CONSUMER.CREATE.EVENTS'));
    }

    /**
     * For {@see FakeTransport::$onWrite}: once the request to $subject is written, two reads bring the burst for the
     * inbox of the call, and nothing hands the first one over before the second comes ({@see queueByHand()}).
     *
     * @param array{string, string} $reads
     * @return \Closure(string): list<string>
     */
    private static function queuesAtTheRequest(NatsClient $client, string $subject, array $reads): \Closure
    {
        return static function (string $bytes) use ($client, $subject, $reads): array {
            if (str_starts_with($bytes, 'PUB ' . $subject . ' ')) {
                self::queueByHand($client, ...$reads);
            }

            return [];
        };
    }

    /** @return iterable<string, array{bool}> */
    public static function callerOwnedPushSubscribes(): iterable
    {
        yield 'subscribePushConsumer' => [false];
        yield 'subscribeEphemeralPushConsumer' => [true];
    }

    /** A push consumer the caller owns keeps the per-subscription pending bound, unlike an ordered consumer (#446). */
    #[DataProvider('callerOwnedPushSubscribes')]
    public function testCallerOwnedPushConsumerKeepsThePendingBound(bool $ephemeral): void
    {
        $transport = new FakeTransport([self::INFO_2_12, "PONG\r\n"]);
        $create = '{"stream_name":"ORDERS","name":"PROC","config":{"deliver_subject":"deliver.proc"}}';
        $this->muxReplies($transport, [sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($create), $create)]);
        $transport->enqueueOnWriteContaining['SUB deliver.proc '] = [
            "MSG deliver.proc 2 3\r\nm-3\r\n",
        ];

        $errors = [];
        $client = $this->own(new NatsClient(new NatsOptions(
            requestTimeoutMs: 1000,
            maxPendingMessagesPerSubscription: 2,
            errorListener: static function (\Throwable $error) use (&$errors): void {
                $errors[] = $error->getMessage();
            },
        ), $transport));
        $client->connect()->await();

        $received = [];
        $handler = static function (NatsMessage $message) use (&$received): void {
            $received[] = $message->payload;
        };
        if ($ephemeral) {
            $client->jetStream()->subscribeEphemeralPushConsumer('ORDERS', $handler, 'deliver.proc')->await();
        } else {
            $client->jetStream()->subscribePushConsumer('ORDERS', 'PROC', $handler, 'deliver.proc')->await();
        }

        self::queueByHand($client, "MSG deliver.proc 2 3\r\nm-1\r\nMSG deliver.proc 2 3\r\nm-2\r\n");
        $client->processIncoming()->await();

        self::assertSame(['m-2', 'm-3'], $received);
        self::assertSame(['Slow consumer on sid 2: dropped oldest message'], $errors);
    }

    /**
     * A flow-control request is answered when the handler has reached it in the queue, not when it is read. With the
     * ordered consumer's inbox exempt from the pending bound (#446), this order is what bounds the memory: the server
     * sends no further than its window past the last request answered.
     */
    public function testOrderedConsumerAnswersAFlowControlRequestWhenItsHandlerReachesIt(): void
    {
        $transport = new FakeTransport([self::INFO_2_12, "PONG\r\n"]);
        $create = '{"stream_name":"EVENTS","name":"ORD1","config":{"deliver_subject":"deliver.ord","ack_policy":"none"}}';
        $flowHeaders = NatsHeaders::toWireBlock(['Status' => '100', 'Description' => 'FlowControl Request']);
        $this->orderedConsumerServer(
            $transport,
            onCreate: [static fn(string $replyTo): array => [self::muxMsg($replyTo, $create)]],
            deliverEpochs: [static fn(int $sid): array => [
                sprintf("HMSG deliver.ord %d \$JS.FC.EVENTS.ORD1.fc %d %d\r\n%s\r\n", $sid, strlen($flowHeaders), strlen($flowHeaders), $flowHeaders)
                . self::orderedDelivery($sid, 'ORD1', 3, 3, 'm-3'),
            ]],
        );

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000, maxPendingMessagesPerSubscription: 2), $transport));
        $client->connect()->await();

        $answeredByMessage = [];
        $client->jetStream()->subscribeOrderedConsumer('EVENTS', static function () use (&$answeredByMessage, $transport): void {
            delay(0.005);
            $answeredByMessage[] = substr_count(implode('', $transport->writes), 'PUB $JS.FC.EVENTS.ORD1.fc ');
        })->await();

        // Still queued when the next read brings the request and m-3: two, which is the bound.
        self::queueByHand($client, self::orderedDelivery(2, 'ORD1', 1, 1, 'm-1') . self::orderedDelivery(2, 'ORD1', 2, 2, 'm-2'));
        $client->processIncoming()->await();

        self::assertSame([0, 0, 1], $answeredByMessage);
    }

    /**
     * Verifies a stale delivery from a previous (deleted) consumer instance - arriving on the reused
     * deliver inbox after a recreate - is ignored by consumer-instance name, so it cannot be
     * mis-delivered or trigger a spurious recreate even when its consumer sequence matches (#86).
     */
    public function testSubscribeOrderedConsumerIgnoresStaleDeliveryFromPreviousConsumerInstance(): void
    {
        $createReply = json_encode([
            'stream_name' => 'EVENTS',
            'name' => 'ORD1',
            'config' => ['deliver_subject' => 'deliver.ord', 'ack_policy' => 'none'],
        ], JSON_THROW_ON_ERROR);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        // Mux inbox (#118): CREATE reply on the captured reply-to; deliveries on the actual deliver sid.
        $this->orderedConsumerServer(
            $transport,
            onCreate: [static fn(string $rt): array => [self::muxMsg($rt, (string) $createReply)]],
            deliverEpochs: [
                static fn(int $sid): array => [
                    // In-order delivery from the current consumer ORD1 (consumer seq 1 -> expected next 2).
                    "MSG deliver.ord $sid \$JS.ACK.EVENTS.ORD1.1.1.1.0.0 4\r\nmsg1\r\n",
                    // A STALE delivery from a DIFFERENT consumer instance (ORDX) whose consumer seq (2)
                    // would otherwise match the expected next sequence and be (wrongly) delivered.
                    "MSG deliver.ord $sid \$JS.ACK.EVENTS.ORDX.1.2.2.0.0 5\r\nstale\r\n",
                ],
            ],
        );

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $received = [];
        $client->jetStream()->subscribeOrderedConsumer('EVENTS', static function (NatsMessage $message) use (&$received): void {
            $received[] = $message->payload;
        }, 'events.>')->await();

        for ($i = 0; $i < 4; $i++) {
            $client->processIncoming()->await();
        }

        // Only the in-order ORD1 message is delivered; the stale ORDX delivery is ignored.
        self::assertSame(['msg1'], $received);

        $written = implode('', $transport->writes);
        // The stale delivery did not trigger a recreate (no delete, only the initial create).
        self::assertSame(0, substr_count($written, '$JS.API.CONSUMER.DELETE.EVENTS'));
        self::assertSame(1, substr_count($written, '$JS.API.CONSUMER.CREATE.EVENTS'));
    }

    /**
     * Verifies an idle heartbeat whose Nats-Last-Consumer is ahead of what was processed triggers a
     * proactive recreate from the last in-order point - detecting a missed TAIL of deliveries that no
     * further message would otherwise expose (#86).
     */
    public function testSubscribeOrderedConsumerRecreatesOnHeartbeatTailGap(): void
    {
        $createReply = static fn(string $name): string => json_encode([
            'stream_name' => 'EVENTS',
            'name' => $name,
            'config' => ['deliver_subject' => 'deliver.ord', 'ack_policy' => 'none'],
        ], JSON_THROW_ON_ERROR);
        $deleteReply = '{"success":true}';
        // Heartbeat reporting the server delivered up to consumer seq 3, while we only processed seq 1.
        $hbHeaders = NatsHeaders::toWireBlock([
            'Status' => '100',
            'Description' => 'Idle Heartbeat',
            'Nats-Last-Consumer' => '3',
        ]);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        // Mux inbox (#118): CREATE/DELETE replies on captured reply-tos; deliveries on the actual sid.
        $this->orderedConsumerServer(
            $transport,
            onCreate: [
                static fn(string $rt): array => [self::muxMsg($rt, $createReply('ORD1'))],
                static fn(string $rt): array => [self::muxMsg($rt, $createReply('ORD2'))],
            ],
            onDelete: [static fn(string $rt): array => [self::muxMsg($rt, $deleteReply)]],
            deliverEpochs: [
                static fn(int $sid): array => [
                    // In-order msg1 (consumer seq 1, stream seq 1) -> expected next 2, lastStreamSeq 1.
                    "MSG deliver.ord $sid \$JS.ACK.EVENTS.ORD1.1.1.1.0.0 4\r\nmsg1\r\n",
                    // Idle heartbeat: last delivered consumer seq 3 > processed (1) -> tail gap -> recreate.
                    sprintf("HMSG deliver.ord $sid %d %d\r\n%s\r\n", strlen($hbHeaders), strlen($hbHeaders), $hbHeaders),
                ],
                // Rotated epoch: no further delivery in this test.
            ],
        );

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $received = [];
        $client->jetStream()->subscribeOrderedConsumer('EVENTS', static function (NatsMessage $message) use (&$received): void {
            $received[] = $message->payload;
        }, 'events.>')->await();

        for ($i = 0; $i < 6; $i++) {
            $client->processIncoming()->await();
        }

        self::assertSame(['msg1'], $received);

        $written = implode('', $transport->writes);
        // Exactly one recreate from the last in-order point (stream seq 1 + 1 = 2).
        self::assertSame(1, substr_count($written, '$JS.API.CONSUMER.DELETE.EVENTS.ORD1'));
        self::assertSame(2, substr_count($written, '$JS.API.CONSUMER.CREATE.EVENTS'));
        self::assertStringContainsString('"opt_start_seq":2', $written);
    }

    /**
     * A terminally dead ordered consumer must reach the PSR-3 LOGGER, not only the (optional,
     * default-null) errorListener: an application configured with a logger but no listener
     * previously observed a consumer that just stopped delivering forever, with no log line and no
     * exception anywhere - blocked flow with zero signal.
     */
    public function testTerminalRecreateFailureReachesTheLogger(): void
    {
        $createReply = json_encode([
            'stream_name' => 'EVENTS',
            'name' => 'ORD1',
            'config' => ['deliver_subject' => 'deliver.ord', 'ack_policy' => 'none'],
        ], JSON_THROW_ON_ERROR);
        $deleteReply = '{"success":true}';
        $createError = '{"error":{"code":404,"description":"stream not found"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->orderedConsumerServer(
            $transport,
            onCreate: [
                static fn(string $rt): array => [self::muxMsg($rt, (string) $createReply)],
                static fn(string $rt): array => [self::muxMsg($rt, $createError)],
                static fn(string $rt): array => [self::muxMsg($rt, $createError)],
                static fn(string $rt): array => [self::muxMsg($rt, $createError)],
            ],
            onDelete: [static fn(string $rt): array => [self::muxMsg($rt, $deleteReply)]],
            deliverEpochs: [
                static fn(int $sid): array => [
                    "MSG deliver.ord $sid \$JS.ACK.EVENTS.ORD1.1.1.1.0.0 4\r\nmsg1\r\n",
                    "MSG deliver.ord $sid \$JS.ACK.EVENTS.ORD1.3.4.3.0.0 4\r\nbad3\r\n",
                ],
            ],
        );

        $logger = new class extends \Psr\Log\AbstractLogger {
            /** @var list<array{level:mixed,message:string}> */
            public array $records = [];

            public function log($level, \Stringable|string $message, array $context = []): void
            {
                $this->records[] = ['level' => $level, 'message' => (string) $message];
            }
        };

        // Logger configured, NO errorListener - the previously fully silent configuration.
        $client = $this->own(new NatsClient(new NatsOptions(logger: $logger), $transport));
        $client->connect()->await();

        $client->jetStream()->subscribeOrderedConsumer('EVENTS', static function (NatsMessage $message): void {}, 'events.>')->await();

        for ($i = 0; $i < 9; $i++) {
            $client->processIncoming()->await();
        }

        $recreateLogs = array_values(array_filter(
            $logger->records,
            static fn(array $r): bool => str_contains($r['message'], 'Ordered consumer recreate failed'),
        ));
        self::assertNotSame([], $recreateLogs, 'the terminal consumer death must produce a log line even with no errorListener');
        self::assertSame('error', (string) $recreateLogs[0]['level']);
    }

    public function testSubscribeOrderedConsumerContainsRecreateFailure(): void
    {
        $createReply = json_encode([
            'stream_name' => 'EVENTS',
            'name' => 'ORD1',
            'config' => ['deliver_subject' => 'deliver.ord', 'ack_policy' => 'none'],
        ], JSON_THROW_ON_ERROR);
        $deleteReply = '{"success":true}';
        $createError = '{"error":{"code":404,"description":"stream not found"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        // Mux inbox (#118): initial create OK, then EVERY recreate create attempt fails (3 retries) so
        // the recreate is terminally dead; replies echo on captured reply-tos, deliveries on the sid.
        $this->orderedConsumerServer(
            $transport,
            onCreate: [
                static fn(string $rt): array => [self::muxMsg($rt, (string) $createReply)],
                static fn(string $rt): array => [self::muxMsg($rt, $createError)],
                static fn(string $rt): array => [self::muxMsg($rt, $createError)],
                static fn(string $rt): array => [self::muxMsg($rt, $createError)],
            ],
            onDelete: [static fn(string $rt): array => [self::muxMsg($rt, $deleteReply)]],
            deliverEpochs: [
                static fn(int $sid): array => [
                    // In-order msg1 (consumer seq 1).
                    "MSG deliver.ord $sid \$JS.ACK.EVENTS.ORD1.1.1.1.0.0 4\r\nmsg1\r\n",
                    // Gap (consumer seq 3) triggers recovery.
                    "MSG deliver.ord $sid \$JS.ACK.EVENTS.ORD1.3.4.3.0.0 4\r\nbad3\r\n",
                ],
            ],
        );

        $errors = [];
        $options = new NatsOptions(errorListener: static function (\Throwable $error) use (&$errors): void {
            $errors[] = $error;
        });

        $client = $this->own(new NatsClient($options, $transport));
        $client->connect()->await();

        $received = [];
        $client->jetStream()->subscribeOrderedConsumer('EVENTS', static function (NatsMessage $message) use (&$received): void {
            $received[] = $message->payload;
        }, 'events.>')->await();

        // Pump all frames. A failed recreate must be CONTAINED - it must not throw out of the shared
        // subscription dispatch loop (which would abort delivery for every other subscription).
        for ($i = 0; $i < 9; $i++) {
            $client->processIncoming()->await();
        }

        // The in-order message was delivered; the out-of-order one was discarded; the recreate was
        // retried per attempt and the terminal failure surfaced via the error listener (#114) rather
        // than escaping the dispatch loop or staying silent.
        self::assertSame(['msg1'], $received);
        self::assertCount(1, $errors);
        self::assertInstanceOf(JetStreamException::class, $errors[0]);
        self::assertStringContainsString('after 3 attempts', $errors[0]->getMessage());
    }

    public function testSubscribeOrderedConsumerRecreateRetriesThroughTransientFailure(): void
    {
        $createReply = json_encode([
            'stream_name' => 'EVENTS',
            'name' => 'ORD1',
            'config' => ['deliver_subject' => 'deliver.ord', 'ack_policy' => 'none'],
        ], JSON_THROW_ON_ERROR);
        $recreateReply = json_encode([
            'stream_name' => 'EVENTS',
            'name' => 'ORD2',
            'config' => ['deliver_subject' => 'deliver.ord', 'ack_policy' => 'none'],
        ], JSON_THROW_ON_ERROR);
        $deleteReply = '{"success":true}';
        $createError = '{"error":{"code":10008,"description":"transient failure"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        // Mux inbox (#118): delete OK, first recreate create fails, the retry succeeds as ORD2. The
        // resumed delivery must arrive AFTER the successful create reply (the recreate adopts a fresh
        // client-chosen name before each create await and only re-adopts the response name once it
        // returns), so msg4 rides the successful create's reply on the rotated deliver sid (mux: no
        // per-request subs, so the single recreate's deliver SUB is sid 3, not 4).
        $this->orderedConsumerServer(
            $transport,
            onCreate: [
                static fn(string $rt): array => [self::muxMsg($rt, (string) $createReply)],
                static fn(string $rt): array => [self::muxMsg($rt, $createError)],
                static fn(string $rt): array => [
                    self::muxMsg($rt, (string) $recreateReply),
                    "MSG deliver.ord 3 \$JS.ACK.EVENTS.ORD2.1.4.1.0.0 4\r\nmsg4\r\n",
                ],
            ],
            onDelete: [static fn(string $rt): array => [self::muxMsg($rt, $deleteReply)]],
            deliverEpochs: [
                static fn(int $sid): array => [
                    "MSG deliver.ord $sid \$JS.ACK.EVENTS.ORD1.1.1.1.0.0 4\r\nmsg1\r\n",
                    // Gap exposes a missed push -> recovery.
                    "MSG deliver.ord $sid \$JS.ACK.EVENTS.ORD1.3.4.3.0.0 4\r\nbad3\r\n",
                ],
            ],
        );

        $errors = [];
        $options = new NatsOptions(errorListener: static function (\Throwable $error) use (&$errors): void {
            $errors[] = $error;
        });

        $client = $this->own(new NatsClient($options, $transport));
        $client->connect()->await();

        $received = [];
        $client->jetStream()->subscribeOrderedConsumer('EVENTS', static function (NatsMessage $message) use (&$received): void {
            $received[] = $message->payload;
        }, 'events.>')->await();

        for ($i = 0; $i < 9; $i++) {
            $client->processIncoming()->await();
        }

        // Recovery succeeded on the second attempt: the new instance's first in-order message is
        // delivered and nothing was reported to the error listener.
        self::assertSame(['msg1', 'msg4'], $received);
        self::assertSame([], $errors);
    }

    /**
     * Verifies a deleteConsumer TimeoutException during gap recovery is treated as best-effort
     * cleanup: control still reaches the create-retry loop, the consumer is recreated, and
     * delivery resumes (#151). TimeoutException extends NatsException, NOT JetStreamException,
     * so a delete-leg-only catch would bypass the #114 retry loop entirely.
     */
    public function testSubscribeOrderedConsumerRecreatesWhenDeleteConsumerTimesOut(): void
    {
        $createReply = json_encode([
            'stream_name' => 'EVENTS',
            'name' => 'ORD1',
            'config' => ['deliver_subject' => 'deliver.ord', 'ack_policy' => 'none'],
        ], JSON_THROW_ON_ERROR);
        $recreateReply = json_encode([
            'stream_name' => 'EVENTS',
            'name' => 'ORD2',
            'config' => ['deliver_subject' => 'deliver.ord', 'ack_policy' => 'none'],
        ], JSON_THROW_ON_ERROR);

        // Mux inbox (#118): the DELETE request gets NO reply (onDelete omitted), so its wait loop spins
        // on an empty queue until the 25 ms request deadline fires -> TimeoutException. The recreate
        // reply and the resumed delivery ride the recreate CREATE's own reply, so the delete's timeout
        // wait cannot drain them first. The single recreate's rotated deliver SUB is sid 3 under the mux
        // (no per-request subs), and msg4 must land after the successful create reply (re-adopt point).
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->orderedConsumerServer(
            $transport,
            onCreate: [
                static fn(string $rt): array => [self::muxMsg($rt, (string) $createReply)],
                static fn(string $rt): array => [
                    self::muxMsg($rt, (string) $recreateReply),
                    "MSG deliver.ord 3 \$JS.ACK.EVENTS.ORD2.1.4.1.0.0 4\r\nmsg4\r\n",
                ],
            ],
            deliverEpochs: [
                static fn(int $sid): array => [
                    "MSG deliver.ord $sid \$JS.ACK.EVENTS.ORD1.1.1.1.0.0 4\r\nmsg1\r\n",
                    // Gap (consumer seq 3) triggers recovery; the queue is empty from here on.
                    "MSG deliver.ord $sid \$JS.ACK.EVENTS.ORD1.3.4.3.0.0 4\r\nbad3\r\n",
                ],
            ],
        );

        $errors = [];
        $options = new NatsOptions(requestTimeoutMs: 25, errorListener: static function (\Throwable $error) use (&$errors): void {
            $errors[] = $error;
        });

        $client = $this->own(new NatsClient($options, $transport));
        $client->connect()->await();

        $received = [];
        $client->jetStream()->subscribeOrderedConsumer('EVENTS', static function (NatsMessage $message) use (&$received): void {
            $received[] = $message->payload;
        }, 'events.>')->await();

        for ($i = 0; $i < 6; $i++) {
            $client->processIncoming()->await();
        }

        // The timed-out delete fell through to the create-retry loop: the consumer was recreated
        // as ORD2, its first in-order message was delivered, and no terminal recreate failure was
        // reported (the create leg was never exhausted).
        self::assertSame(['msg1', 'msg4'], $received);
        self::assertSame([], $errors);

        $written = implode('', $transport->writes);
        self::assertSame(1, substr_count($written, '$JS.API.CONSUMER.DELETE.EVENTS.ORD1'));
        self::assertSame(2, substr_count($written, '$JS.API.CONSUMER.CREATE.EVENTS'));
    }

    /**
     * Verifies a deleteConsumer ConnectionException during gap recovery is treated as best-effort
     * cleanup: control still reaches the create-retry loop, the consumer is recreated, and
     * delivery resumes (#151). ConnectionException extends NatsException, NOT JetStreamException,
     * so a delete-leg-only catch would bypass the #114 retry loop entirely.
     */
    public function testSubscribeOrderedConsumerRecreatesWhenDeleteConsumerFailsWithConnectionError(): void
    {
        $createReply = json_encode([
            'stream_name' => 'EVENTS',
            'name' => 'ORD1',
            'config' => ['deliver_subject' => 'deliver.ord', 'ack_policy' => 'none'],
        ], JSON_THROW_ON_ERROR);
        $recreateReply = json_encode([
            'stream_name' => 'EVENTS',
            'name' => 'ORD2',
            'config' => ['deliver_subject' => 'deliver.ord', 'ack_policy' => 'none'],
        ], JSON_THROW_ON_ERROR);

        // Mux inbox (#118): the DELETE reply wait reads a fatal -ERR frame - the server drops the
        // connection - so deleteConsumer() fails with a ConnectionException once the client has reconnected
        // (#171); the create-retry loop still runs and succeeds as ORD2. Replies echo on captured reply-tos;
        // the single recreate's rotated deliver SUB is sid 3 (no per-request subs), and msg4 rides the
        // successful create reply (the re-adopt point).
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->orderedConsumerServer(
            $transport,
            onCreate: [
                static fn(string $rt): array => [self::muxMsg($rt, (string) $createReply)],
                static fn(string $rt): array => [
                    self::muxMsg($rt, (string) $recreateReply),
                    "MSG deliver.ord 3 \$JS.ACK.EVENTS.ORD2.1.4.1.0.0 4\r\nmsg4\r\n",
                ],
            ],
            onDelete: [static fn(string $rt): array => self::serverDropsConnectionThenAcceptsReconnect()],
            deliverEpochs: [
                static fn(int $sid): array => [
                    "MSG deliver.ord $sid \$JS.ACK.EVENTS.ORD1.1.1.1.0.0 4\r\nmsg1\r\n",
                    // Gap (consumer seq 3) triggers recovery.
                    "MSG deliver.ord $sid \$JS.ACK.EVENTS.ORD1.3.4.3.0.0 4\r\nbad3\r\n",
                ],
            ],
        );

        $errors = [];
        $options = new NatsOptions(errorListener: static function (\Throwable $error) use (&$errors): void {
            $errors[] = $error;
        });

        $client = $this->own(new NatsClient($options, $transport));
        $client->connect()->await();

        $received = [];
        $client->jetStream()->subscribeOrderedConsumer('EVENTS', static function (NatsMessage $message) use (&$received): void {
            $received[] = $message->payload;
        }, 'events.>')->await();

        for ($i = 0; $i < 8; $i++) {
            $client->processIncoming()->await();
        }

        // The failed delete fell through to the create-retry loop: the consumer was recreated as
        // ORD2, its first in-order message was delivered, and no terminal recreate failure was
        // reported (the create leg was never exhausted).
        self::assertSame(['msg1', 'msg4'], $received);
        self::assertSame([], $errors);

        $written = implode('', $transport->writes);
        self::assertSame(1, substr_count($written, '$JS.API.CONSUMER.DELETE.EVENTS.ORD1'));
        self::assertSame(2, substr_count($written, '$JS.API.CONSUMER.CREATE.EVENTS'));
    }

    public function testSubscribeOrderedConsumerDeliversFilteredMessagesWithoutSpuriousRecreate(): void
    {
        $createReply = json_encode([
            'stream_name' => 'EVENTS',
            'name' => 'ORD1',
            'config' => ['deliver_subject' => 'deliver.ord', 'ack_policy' => 'none'],
        ], JSON_THROW_ON_ERROR);

        // A filtered ordered consumer over a stream that also carries non-matching messages: the
        // matching deliveries have CONSECUTIVE consumer sequences (1,2,3) but NON-contiguous stream
        // sequences (2,4,6, because non-matching messages occupy 1,3,5). They must all be delivered
        // in order with NO recreate - detecting gaps by stream sequence would wrongly recreate here.
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        // Mux inbox (#118): CREATE reply on the captured reply-to; deliveries on the actual deliver sid.
        $this->orderedConsumerServer(
            $transport,
            onCreate: [static fn(string $rt): array => [self::muxMsg($rt, $createReply)]],
            deliverEpochs: [
                static fn(int $sid): array => [
                    "MSG deliver.ord $sid \$JS.ACK.EVENTS.ORD1.1.2.1.0.0 4\r\nmsg1\r\n", // cseq 1, sseq 2
                    "MSG deliver.ord $sid \$JS.ACK.EVENTS.ORD1.2.4.2.0.0 4\r\nmsg2\r\n", // cseq 2, sseq 4
                    "MSG deliver.ord $sid \$JS.ACK.EVENTS.ORD1.3.6.3.0.0 4\r\nmsg3\r\n", // cseq 3, sseq 6
                ],
            ],
        );

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $received = [];
        $client->jetStream()->subscribeOrderedConsumer('EVENTS', static function (NatsMessage $message) use (&$received): void {
            $received[] = $message->payload;
        }, 'events.>')->await();

        for ($i = 0; $i < 5; $i++) {
            $client->processIncoming()->await();
        }

        self::assertSame(['msg1', 'msg2', 'msg3'], $received);

        $written = implode('', $transport->writes);
        // No gap was detected, so the consumer is never deleted/recreated (one initial CREATE only).
        self::assertSame(0, substr_count($written, '$JS.API.CONSUMER.DELETE.EVENTS'));
        self::assertSame(1, substr_count($written, '$JS.API.CONSUMER.CREATE.EVENTS'));
    }

    // ─── New coverage additions ─────────────────────────────────────────

    /**
     * Verifies createOrUpdateStream re-throws a JetStreamException whose message is NOT "already in use"
     * (the guard only swallows the "already in use" variant).
     */
    public function testCreateOrUpdateStreamRethrowsNonAlreadyInUseError(): void
    {
        $createErr = '{"error":{"code":503,"description":"JetStream not enabled"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createErr), $createErr),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('JetStream not enabled');

        $client->jetStream()->createOrUpdateStream('ORDERS', ['orders.*'])->await();
    }

    /**
     * Verifies streamNames() handles a missing / null 'streams' key in the API response by
     * returning an empty list (the ternary else branch).
     */
    public function testStreamNamesWithNullStreamsKeyReturnsEmpty(): void
    {
        // The server returns a valid-but-empty response (no 'streams' key at all).
        $reply = '{"total":0,"offset":0}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($reply), $reply),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $names = $client->jetStream()->streamNames()->await();

        self::assertSame([], $names);
    }

    /**
     * Verifies directGet (via directGetLastMessageForSubject) throws when the reply carries no
     * Nats-Stream or Nats-Sequence header - the "unrecognized response" guard.
     */
    public function testDirectGetThrowsForUnrecognizedResponse(): void
    {
        // A response with Nats-* headers missing (no status, no Nats-Stream, no Nats-Sequence).
        $hdrs = "NATS/1.0\r\nX-Unrelated: yes\r\n\r\n";
        $body = 'some payload';
        $h = strlen($hdrs);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("HMSG _INBOX.a 1 %d %d\r\n%s%s\r\n", $h, $h + strlen($body), $hdrs, $body),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('JetStream direct get returned an unrecognized response');

        $client->jetStream()->directGetLastMessageForSubject('ORDERS', 'orders.1')->await();
    }

    /**
     * Verifies directGetLastForSubjects() returns an empty list immediately when the subjects
     * array is empty (early return).
     */
    public function testDirectGetLastForSubjectsWithEmptySubjectsReturnsEmpty(): void
    {
        $client = $this->own(new NatsClient(new NatsOptions(), new FakeTransport()));

        $messages = $client->jetStream()->directGetLastForSubjects('ORDERS', [])->await();

        self::assertSame([], $messages);
    }

    /**
     * Verifies directGetLastForSubjects() rejects a subject containing '*'.
     */
    public function testDirectGetLastForSubjectsRejectsWildcardSubjectWithStar(): void
    {
        $client = $this->own(new NatsClient(new NatsOptions(), new FakeTransport()));

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('directGetLastForSubjects expects exact subjects');

        $client->jetStream()->directGetLastForSubjects('ORDERS', ['orders.*'])->await();
    }

    /**
     * Verifies directGetLastForSubjects() rejects a subject containing '>'.
     */
    public function testDirectGetLastForSubjectsRejectsWildcardSubjectWithGreaterThan(): void
    {
        $client = $this->own(new NatsClient(new NatsOptions(), new FakeTransport()));

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('directGetLastForSubjects expects exact subjects');

        $client->jetStream()->directGetLastForSubjects('ORDERS', ['orders.>'])->await();
    }

    /**
     * Verifies directGetBatch() rejects a non-positive expiresMs.
     */
    public function testDirectGetBatchRejectsZeroExpiresMs(): void
    {
        $client = $this->own(new NatsClient(new NatsOptions(), new FakeTransport()));

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Direct Get batch expiresMs must be greater than zero');

        $client->jetStream()->directGetBatch('ORDERS', ['batch' => 1], 0)->await();
    }

    /**
     * Verifies addOrUpdateConsumer delegates to createConsumer and produces the same
     * wire payload.
     */
    public function testAddOrUpdateConsumerDelegatesToCreateConsumer(): void
    {
        $createPayload = '{"stream_name":"ORDERS","name":"PROC","config":{"durable_name":"PROC"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createPayload), $createPayload),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $info = $client->jetStream()->addOrUpdateConsumer('ORDERS', 'PROC', 'orders.*')->await();

        self::assertSame('PROC', $info->name);
        self::assertStringContainsString('$JS.API.CONSUMER.CREATE.ORDERS.PROC', $transport->writes[3]);
    }

    /**
     * Verifies consumerNames() handles a missing / null 'consumers' key in the API response by
     * returning an empty list (the ternary else branch).
     */
    public function testConsumerNamesWithMissingConsumersKeyReturnsEmpty(): void
    {
        $reply = '{"total":0,"offset":0}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($reply), $reply),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $names = $client->jetStream()->consumerNames('ORDERS')->await();

        self::assertSame([], $names);
    }

    /**
     * Verifies subscribeEphemeralPushConsumer silently absorbs a flow-control status 100 frame
     * and does not forward it to the user handler (early return for control message).
     */
    public function testSubscribeEphemeralPushConsumerIgnoresControlMessages(): void
    {
        $createPayload = '{"stream_name":"ORDERS","name":"E1","config":{"deliver_subject":"deliver.eph"}}';
        $fcHeaders = NatsHeaders::toWireBlock(['Status' => '100', 'Description' => 'FlowControl Request']);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        // CREATE reply via the mux inbox (#118); deliver frames (sid 2) arrive after their SUB.
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createPayload), $createPayload),
        ]);
        $transport->enqueueOnWriteContaining['SUB deliver.eph '] = [
            sprintf(
                "HMSG deliver.eph 2 fc.reply %d %d\r\n%s\r\n",
                strlen($fcHeaders),
                strlen($fcHeaders),
                $fcHeaders,
            ),
            "MSG deliver.eph 2 5\r\nhello\r\n",
        ];

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $received = [];
        $client->jetStream()->subscribeEphemeralPushConsumer(
            'ORDERS',
            static function (NatsMessage $message) use (&$received): void {
                $received[] = $message->payload;
            },
            'deliver.eph',
        )->await();

        $client->processIncoming()->await(); // flow control - must NOT appear in $received
        $client->processIncoming()->await(); // real message

        self::assertSame(['hello'], $received);
        // The FC reply was published.
        self::assertStringContainsString("PUB fc.reply 0\r\n\r\n", implode('', $transport->writes));
    }

    /**
     * Verifies subscribeOrderedConsumer silently absorbs a flow-control / heartbeat status 100
     * and does not forward it to the user handler (early return for control message).
     */
    public function testSubscribeOrderedConsumerIgnoresControlMessages(): void
    {
        $createPayload = json_encode([
            'stream_name' => 'EVENTS',
            'name' => 'ORD_HB',
            'config' => ['ack_policy' => 'none'],
        ], JSON_THROW_ON_ERROR);
        $hbHeaders = NatsHeaders::toWireBlock(['Status' => '100', 'Description' => 'Idle Heartbeat']);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        // CREATE reply via the mux inbox (#118); the ordered deliver inbox (_INBOX.JS.PUSH.*) is sid 2,
        // so its frame arrives after the deliver SUB.
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createPayload), $createPayload),
        ]);
        $transport->enqueueOnWriteContaining['SUB _INBOX.JS.ORD'] = [
            sprintf(
                "HMSG _INBOX.JS.ORD.x 2 %d %d\r\n%s\r\n",
                strlen($hbHeaders),
                strlen($hbHeaders),
                $hbHeaders,
            ),
        ];

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $received = [];
        $client->jetStream()->subscribeOrderedConsumer(
            'EVENTS',
            static function (NatsMessage $message) use (&$received): void {
                $received[] = $message->payload;
            },
        )->await();

        $client->processIncoming()->await();

        self::assertSame([], $received);
    }

    /**
     * Verifies subscribeOrderedConsumer delivers a message that has no $JS.ACK reply subject
     * (no ordering metadata) best-effort to the user handler (null seq path), and does so
     * SILENTLY - the unparseable-ack protocol error (#155) applies only to reply subjects that
     * claim the $JS.ACK form, not to plain or absent reply subjects.
     */
    public function testSubscribeOrderedConsumerDeliversMessageWithoutAckMetadata(): void
    {
        $createPayload = json_encode([
            'stream_name' => 'EVENTS',
            'name' => 'ORD_NO_ACK',
            'config' => ['ack_policy' => 'none'],
        ], JSON_THROW_ON_ERROR);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        // CREATE reply via the mux inbox (#118); deliver frames (sid 2) arrive after the deliver SUB.
        $this->muxReplies($transport, [
            // Ephemeral push consumer create response.
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createPayload), $createPayload),
        ]);
        $transport->enqueueOnWriteContaining['SUB _INBOX.JS.ORD'] = [
            // A delivery with no $JS.ACK reply subject - no ordering metadata.
            "MSG _INBOX.JS.ORD.x 2 5\r\nhello\r\n",
            // A delivery with a plain (non-$JS.ACK) reply subject - also no ordering metadata.
            "MSG _INBOX.JS.ORD.x 2 plain.reply 6\r\nhello2\r\n",
        ];

        $errors = [];
        $options = new NatsOptions(errorListener: static function (\Throwable $error) use (&$errors): void {
            $errors[] = $error;
        });

        $client = $this->own(new NatsClient($options, $transport));
        $client->connect()->await();

        $received = [];
        $client->jetStream()->subscribeOrderedConsumer(
            'EVENTS',
            static function (NatsMessage $message) use (&$received): void {
                $received[] = $message->payload;
            },
        )->await();

        $client->processIncoming()->await();
        $client->processIncoming()->await();

        // Best-effort delivery: the messages are forwarded despite having no ordering information,
        // and no error is emitted for reply subjects that never claimed the $JS.ACK form.
        self::assertSame(['hello', 'hello2'], $received);
        self::assertSame([], $errors);
    }

    /**
     * Verifies subscribeOrderedConsumer surfaces an unparseable $JS.ACK reply subject (an ack-form
     * claim the parser cannot read, so gap detection and the stale-consumer filter cannot run)
     * through the error listener while still delivering the message best-effort (#155). Silent
     * before the fix: the null-metadata branch bypassed every ordering check without a trace.
     */
    public function testSubscribeOrderedConsumerEmitsErrorForUnparseableAckSubject(): void
    {
        $createPayload = json_encode([
            'stream_name' => 'EVENTS',
            'name' => 'ORD_BAD_ACK',
            'config' => ['ack_policy' => 'none'],
        ], JSON_THROW_ON_ERROR);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        // CREATE reply via the mux inbox (#118); the deliver frame (sid 2) arrives after the deliver SUB.
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createPayload), $createPayload),
        ]);
        $transport->enqueueOnWriteContaining['SUB _INBOX.JS.ORD'] = [
            // 10 tokens: claims the $JS.ACK form but matches neither the 9-token v1 form nor the
            // >= 11-token v2 form, so it is unparseable even for the tolerant parser.
            "MSG _INBOX.JS.ORD.x 2 \$JS.ACK.EVENTS.ORD_BAD_ACK.1.1.1.0.0.X 4\r\nmsg1\r\n",
        ];

        $errors = [];
        $options = new NatsOptions(errorListener: static function (\Throwable $error) use (&$errors): void {
            $errors[] = $error;
        });

        $client = $this->own(new NatsClient($options, $transport));
        $client->connect()->await();

        $received = [];
        $client->jetStream()->subscribeOrderedConsumer(
            'EVENTS',
            static function (NatsMessage $message) use (&$received): void {
                $received[] = $message->payload;
            },
        )->await();

        $client->processIncoming()->await();

        // The message is still delivered best-effort (no recreate, no drop) ...
        self::assertSame(['msg1'], $received);
        // ... but the degradation is loud: ordering checks could not run for this delivery.
        self::assertCount(1, $errors);
        self::assertInstanceOf(JetStreamException::class, $errors[0]);
        self::assertStringContainsString('unparseable $JS.ACK reply subject', $errors[0]->getMessage());
        self::assertStringContainsString('EVENTS', $errors[0]->getMessage());
        // A parse failure must NOT trigger a recreate - only the initial CREATE goes on the wire.
        $written = implode('', $transport->writes);
        self::assertSame(0, substr_count($written, '$JS.API.CONSUMER.DELETE.EVENTS'));
        self::assertSame(1, substr_count($written, '$JS.API.CONSUMER.CREATE.EVENTS'));
    }

    /**
     * Verifies the unparseable-ack error is emitted ONCE per consumer instance, not once per
     * message - a stream of unparseable deliveries must not become an error storm (#155). All
     * messages are still delivered best-effort.
     */
    public function testSubscribeOrderedConsumerEmitsUnparseableAckErrorOncePerConsumer(): void
    {
        $createPayload = json_encode([
            'stream_name' => 'EVENTS',
            'name' => 'ORD_BAD_ACK',
            'config' => ['ack_policy' => 'none'],
        ], JSON_THROW_ON_ERROR);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        // CREATE reply via the mux inbox (#118); deliver frames (sid 2) arrive after the deliver SUB.
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createPayload), $createPayload),
        ]);
        $transport->enqueueOnWriteContaining['SUB _INBOX.JS.ORD'] = [
            // Two consecutive 10-token (unparseable) ack subjects on the same consumer instance.
            "MSG _INBOX.JS.ORD.x 2 \$JS.ACK.EVENTS.ORD_BAD_ACK.1.1.1.0.0.X 4\r\nmsg1\r\n",
            "MSG _INBOX.JS.ORD.x 2 \$JS.ACK.EVENTS.ORD_BAD_ACK.2.2.2.0.0.X 4\r\nmsg2\r\n",
        ];

        $errors = [];
        $options = new NatsOptions(errorListener: static function (\Throwable $error) use (&$errors): void {
            $errors[] = $error;
        });

        $client = $this->own(new NatsClient($options, $transport));
        $client->connect()->await();

        $received = [];
        $client->jetStream()->subscribeOrderedConsumer(
            'EVENTS',
            static function (NatsMessage $message) use (&$received): void {
                $received[] = $message->payload;
            },
        )->await();

        $client->processIncoming()->await();
        $client->processIncoming()->await();

        // Both messages delivered best-effort; the protocol error fired exactly once.
        self::assertSame(['msg1', 'msg2'], $received);
        self::assertCount(1, $errors);
    }

    /**
     * Verifies the once-per-consumer-instance latch of the unparseable-ack error re-arms on a
     * recreate: a new consumer epoch that again produces unparseable ack subjects emits a fresh
     * error, so long-lived subscriptions do not go permanently silent after the first one (#155).
     */
    public function testSubscribeOrderedConsumerUnparseableAckErrorRearmsAfterRecreate(): void
    {
        $createReply = static fn(string $name): string => json_encode([
            'stream_name' => 'EVENTS',
            'name' => $name,
            'config' => ['deliver_subject' => 'deliver.ord', 'ack_policy' => 'none'],
        ], JSON_THROW_ON_ERROR);
        $deleteReply = '{"success":true}';
        // Heartbeat reporting the server delivered up to consumer seq 3 while only seq 1 was
        // processed in order - triggers the tail-gap recreate (a new consumer epoch).
        $hbHeaders = NatsHeaders::toWireBlock([
            'Status' => '100',
            'Description' => 'Idle Heartbeat',
            'Nats-Last-Consumer' => '3',
        ]);

        // Mux inbox (#118): CREATE/DELETE replies on captured reply-tos. Both epochs' unparseable ack
        // frames are delivered best-effort (the null-metadata branch runs before the name filter).
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->orderedConsumerServer(
            $transport,
            onCreate: [
                static fn(string $rt): array => [self::muxMsg($rt, $createReply('ORD1'))],
                // The second epoch's unparseable frame, on its deliver sid 3, comes with its consumer: the latch is
                // re-armed, second error.
                static fn(string $rt): array => [
                    self::muxMsg($rt, $createReply('ORD2')),
                    "MSG deliver.ord 3 \$JS.ACK.EVENTS.ORD2.1.1.1.0.0.X 4\r\nbad2\r\n",
                ],
            ],
            onDelete: [static fn(string $rt): array => [self::muxMsg($rt, $deleteReply)]],
            deliverEpochs: [
                static fn(int $sid): array => [
                    // Unparseable (10-token) ack subject on the first epoch -> first error.
                    "MSG deliver.ord $sid \$JS.ACK.EVENTS.ORD1.1.1.1.0.0.X 4\r\nbad1\r\n",
                    // In-order delivery so the tail-gap heartbeat below has a processed baseline.
                    "MSG deliver.ord $sid \$JS.ACK.EVENTS.ORD1.1.1.1.0.0 4\r\nmsg1\r\n",
                    // Tail-gap heartbeat -> recreate (a new consumer epoch).
                    sprintf("HMSG deliver.ord $sid %d %d\r\n%s\r\n", strlen($hbHeaders), strlen($hbHeaders), $hbHeaders),
                ],
            ],
        );

        $errors = [];
        $options = new NatsOptions(errorListener: static function (\Throwable $error) use (&$errors): void {
            $errors[] = $error;
        });

        $client = $this->own(new NatsClient($options, $transport));
        $client->connect()->await();

        $received = [];
        $client->jetStream()->subscribeOrderedConsumer('EVENTS', static function (NatsMessage $message) use (&$received): void {
            $received[] = $message->payload;
        }, 'events.>')->await();

        for ($i = 0; $i < 8; $i++) {
            $client->processIncoming()->await();
        }

        // Best-effort deliveries from both epochs plus the one in-order message.
        self::assertSame(['bad1', 'msg1', 'bad2'], $received);
        // One unparseable-ack error per consumer epoch: first epoch and post-recreate epoch.
        self::assertCount(2, $errors);
        self::assertStringContainsString('unparseable $JS.ACK reply subject', $errors[0]->getMessage());
        self::assertStringContainsString('unparseable $JS.ACK reply subject', $errors[1]->getMessage());
    }

    /**
     * Verifies subscribeOrderedConsumer best-effort delivers when deleteConsumer throws a
     * JetStreamException during gap recovery (the inner catch block).
     */
    public function testSubscribeOrderedConsumerToleratesDeleteConsumerFailure(): void
    {
        $createReply = static fn(string $name): string => json_encode([
            'stream_name' => 'EVENTS',
            'name' => $name,
            'config' => ['deliver_subject' => '_INBOX.JS.ORD.test', 'ack_policy' => 'none'],
        ], JSON_THROW_ON_ERROR);

        // deleteConsumer returns an error payload, triggering JetStreamException inside the try block.
        $deleteError = '{"error":{"code":404,"description":"consumer not found"}}';
        $recreateReply = $createReply('ORD2');

        // Mux inbox (#118): CREATE replies and the DELETE error echo on captured reply-tos; deliveries
        // ride the deliver SUB on its actual sid. deleteConsumer's JetStreamException is caught and the
        // recreate still proceeds and succeeds.
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->orderedConsumerServer(
            $transport,
            onCreate: [
                static fn(string $rt): array => [self::muxMsg($rt, $createReply('ORD1'))],
                static fn(string $rt): array => [self::muxMsg($rt, $recreateReply)],
            ],
            onDelete: [static fn(string $rt): array => [self::muxMsg($rt, $deleteError)]],
            deliverEpochs: [
                static fn(int $sid): array => [
                    // In-order message (consumer seq 1 / stream seq 1).
                    "MSG _INBOX.JS.ORD.test $sid \$JS.ACK.EVENTS.ORD1.1.1.1.0.0 4\r\nmsg1\r\n",
                    // Out-of-order message (consumer seq jumps to 3, triggers recreation).
                    "MSG _INBOX.JS.ORD.test $sid \$JS.ACK.EVENTS.ORD1.3.4.3.0.0 4\r\nbad3\r\n",
                ],
            ],
        );

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $received = [];
        $client->jetStream()->subscribeOrderedConsumer('EVENTS', static function (NatsMessage $message) use (&$received): void {
            $received[] = $message->payload;
        })->await();

        for ($i = 0; $i < 6; $i++) {
            $client->processIncoming()->await();
        }

        // msg1 is delivered; bad3 (out-of-order) is discarded; delete failure is absorbed.
        self::assertSame(['msg1'], $received);

        $client->disconnect()->await();
    }

    // ─── Idle-heartbeat watchdog (#113) ──────────────────────────────────

    /**
     * Verifies the idle-heartbeat watchdog (#113): an ordered consumer that requested heartbeats but
     * whose transport goes totally silent (no data, no status-100 heartbeat, no flow-control) for more
     * than two heartbeat intervals is recreated - the missed-heartbeat monitor nats.go runs. It detects
     * a consumer the server reaped (inactive_threshold lapse, mem_storage R1 restart, interest gap) that
     * the sequence-gap logic can never observe because that only fires when a frame arrives. A second
     * CONSUMER.CREATE reaching the wire proves the watchdog re-established the consumer.
     */
    public function testSubscribeOrderedConsumerRecreatesOnMissedHeartbeats(): void
    {
        $createReply = static fn(string $name): string => json_encode([
            'stream_name' => 'EVENTS',
            'name' => $name,
            'config' => ['deliver_subject' => 'deliver.ord', 'ack_policy' => 'none'],
        ], JSON_THROW_ON_ERROR);
        $deleteReply = '{"success":true}';

        // blockWhenEmpty models a live-but-idle socket: reads suspend rather than return EOF, so the
        // only thing that can end the silence is the watchdog firing a recreate. The recreate's DELETE
        // (request inbox sid 3) and CREATE (request inbox sid 4) replies are held back until those
        // requests are actually written; only the recreate CREATE carries by_start_sequence.
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ], blockWhenEmpty: true);
        // Mux inbox (#118): the watchdog recreate's DELETE and CREATE replies echo on the request's
        // captured reply-to (no per-request sids); no delivery frames (the consumer stays silent).
        $this->orderedConsumerServer(
            $transport,
            onCreate: [
                static fn(string $rt): array => [self::muxMsg($rt, $createReply('ORD1'))],
                static fn(string $rt): array => [self::muxMsg($rt, $createReply('ORD2'))],
            ],
            onDelete: [static fn(string $rt): array => [self::muxMsg($rt, $deleteReply)]],
        );

        $errors = [];
        $options = new NatsOptions(pingIntervalSeconds: 0, errorListener: static function (\Throwable $e) use (&$errors): void {
            $errors[] = $e;
        });
        $client = $this->own(new NatsClient($options, $transport));
        $client->connect()->await();

        // 30 ms heartbeat -> the watchdog fires after ~60 ms of silence.
        $client->jetStream()->subscribeOrderedConsumer('EVENTS', static function (NatsMessage $message): void {}, null, 30_000_000)->await();

        $deadlineNs = hrtime(true) + 2_000_000_000;
        while (substr_count(implode('', $transport->writes), '$JS.API.CONSUMER.CREATE.EVENTS') < 2 && hrtime(true) < $deadlineNs) {
            delay(0.01);
        }

        $client->disconnect()->await();

        $written = implode('', $transport->writes);
        // Exactly one watchdog-driven recreate: one DELETE of the silent consumer and a second CREATE.
        self::assertSame(1, substr_count($written, '$JS.API.CONSUMER.DELETE.EVENTS.ORD1'), 'the reaped consumer must be deleted once');
        self::assertSame(2, substr_count($written, '$JS.API.CONSUMER.CREATE.EVENTS'), 'the watchdog must recreate the silent consumer exactly once');
        // Nothing was delivered before the silence, so recovery re-applies the INITIAL deliver
        // policy (here the server default, 'all' - semantically identical to the previous
        // by_start_sequence-from-1 restart). A by_start_sequence replay must only be used once a
        // delivery fixed a resume point: with a 'new'/'last_per_subject' initial policy (a KV/OS
        // watch), restarting from sequence 1 would wrongly replay the whole stream.
        self::assertStringNotContainsString('"by_start_sequence"', $written);
        self::assertStringNotContainsString('"opt_start_seq"', $written);
        self::assertSame([], $errors, 'a successful watchdog recreate must not surface an error');
    }

    /**
     * Verifies the watchdog does NOT fire while heartbeats keep arriving (#113): an ordered consumer
     * that receives an idle heartbeat every interval - a legitimately long-but-alive quiet period - is
     * never recreated. Every inbound frame (here, status-100 heartbeats) rearms the watchdog, so a
     * consumer that is quiet but alive is left untouched.
     */
    public function testSubscribeOrderedConsumerHeartbeatsPreventFalsePositiveRecreate(): void
    {
        $createReply = json_encode([
            'stream_name' => 'EVENTS',
            'name' => 'ORD1',
            'config' => ['deliver_subject' => 'deliver.ord', 'ack_policy' => 'none'],
        ], JSON_THROW_ON_ERROR);
        // A plain idle heartbeat with no Nats-Last-Consumer: proves liveness without reporting a tail gap.
        $hb = NatsHeaders::toWireBlock(['Status' => '100', 'Description' => 'Idle Heartbeat']);
        $hbFrame = sprintf("HMSG deliver.ord 2 %d %d\r\n%s\r\n", strlen($hb), strlen($hb), $hb);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen((string) $createReply), (string) $createReply),
        ]);

        $errors = [];
        $options = new NatsOptions(pingIntervalSeconds: 0, errorListener: static function (\Throwable $e) use (&$errors): void {
            $errors[] = $e;
        });
        $client = $this->own(new NatsClient($options, $transport));
        $client->connect()->await();

        // 500 ms heartbeat -> 1 s watchdog threshold.
        $client->jetStream()->subscribeOrderedConsumer('EVENTS', static function (NatsMessage $message): void {}, null, 500_000_000)->await();

        // Feed a heartbeat roughly every 10 ms for ~1.6 s, past the threshold and the watchdog tick after it.
        // Each frame rearms the watchdog with a ~100x margin on the feed gap, so even a pause of 0.8 s on a slow
        // CI leaves a gap shorter than the threshold and must not produce a false recreate.
        $deadlineNs = hrtime(true) + 1_600_000_000;
        while (hrtime(true) < $deadlineNs) {
            $transport->pushReadChunk($hbFrame);
            $client->processIncoming()->await();
            delay(0.01);
        }

        $client->disconnect()->await();

        $written = implode('', $transport->writes);
        self::assertSame(0, substr_count($written, '$JS.API.CONSUMER.DELETE.EVENTS'), 'live heartbeats must not trigger a recreate');
        self::assertSame(1, substr_count($written, '$JS.API.CONSUMER.CREATE.EVENTS'), 'only the initial consumer create must reach the wire');
        self::assertSame([], $errors, 'a heartbeating consumer must not surface a stall error');
    }

    /**
     * Verifies the watchdog surfaces a descriptive error for a caller-owned push consumer (#113): a
     * durable push consumer created with idle_heartbeat whose transport goes silent for more than two
     * intervals notifies the error listener (nats.go ErrConsumerNotActive). The library cannot recreate
     * a caller-owned consumer, so it surfaces the stall through the error listener instead - exactly
     * once per silence episode, no recreate on the wire.
     */
    public function testSubscribePushConsumerSurfacesErrorOnMissedHeartbeats(): void
    {
        $createReply = '{"stream_name":"EVENTS","name":"PROC","config":{"deliver_subject":"deliver.push"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ], blockWhenEmpty: true);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createReply), $createReply),
        ]);

        $errors = [];
        $options = new NatsOptions(pingIntervalSeconds: 0, errorListener: static function (\Throwable $e) use (&$errors): void {
            $errors[] = $e;
        });
        $client = $this->own(new NatsClient($options, $transport));
        $client->connect()->await();

        // 30 ms heartbeat -> the watchdog surfaces a stall after ~60 ms of silence.
        $client->jetStream()->subscribePushConsumer(
            'EVENTS',
            'PROC',
            static function (NatsMessage $message): void {},
            'deliver.push',
            null,
            ['idle_heartbeat' => 30_000_000],
        )->await();

        $deadlineNs = hrtime(true) + 2_000_000_000;
        while ($errors === [] && hrtime(true) < $deadlineNs) {
            delay(0.01);
        }

        $client->disconnect()->await();

        self::assertCount(1, $errors, 'a silent caller-owned push consumer must surface exactly one stall error');
        self::assertInstanceOf(JetStreamException::class, $errors[0]);
        // The not-active wording is the ErrConsumerNotActive-style operator signal (#113): pin the
        // FULL message - consumer, stream, cause, and the resubscribe/recreate remedy.
        self::assertSame(
            'Push consumer "PROC" on stream "EVENTS" is not active: no message or idle heartbeat for 2 x idle_heartbeat '
            . '(consumer reaped, deleted, or interest lost); the library cannot recreate a caller-owned consumer '
            . '- resubscribe or recreate it',
            $errors[0]->getMessage(),
        );
        // A caller-owned consumer is never deleted/recreated by the library.
        self::assertSame(0, substr_count(implode('', $transport->writes), '$JS.API.CONSUMER.DELETE'), 'the library must not recreate a caller-owned push consumer');
    }

    /**
     * Verifies the watchdog timer is cancelled when the subscription is torn down (#113): it must not
     * outlive the subscription it guards (mirrors the #126 ping-timer teardown, so no timer leaks and
     * roots an abandoned connection). Probed through the event loop's registered-timer set.
     */
    public function testSubscribeOrderedConsumerWatchdogTimerIsCancelledOnUnsubscribe(): void
    {
        $createReply = json_encode([
            'stream_name' => 'EVENTS',
            'name' => 'ORD1',
            'config' => ['deliver_subject' => 'deliver.ord', 'ack_policy' => 'none'],
        ], JSON_THROW_ON_ERROR);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ], blockWhenEmpty: true);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen((string) $createReply), (string) $createReply),
        ]);

        // pingIntervalSeconds: 0 disables the connection ping timer, so the only repeat timer the
        // subscription can add is the watchdog.
        $client = $this->own(new NatsClient(new NatsOptions(pingIntervalSeconds: 0), $transport));
        $client->connect()->await();

        $before = $this->countRepeatTimers();
        $sid = $client->jetStream()->subscribeOrderedConsumer('EVENTS', static function (NatsMessage $message): void {}, null, 30_000_000)->await();
        self::assertSame($before + 1, $this->countRepeatTimers(), 'subscribing an ordered consumer must arm exactly one heartbeat watchdog timer');

        $client->unsubscribe($sid)->await();

        // The next watchdog tick observes the dropped subscription and self-cancels; wait for it.
        $deadlineNs = hrtime(true) + 1_000_000_000;
        while ($this->countRepeatTimers() > $before && hrtime(true) < $deadlineNs) {
            delay(0.01);
        }
        self::assertSame($before, $this->countRepeatTimers(), 'the watchdog timer must be cancelled after unsubscribe (no leaked timer)');

        $client->disconnect()->await();
    }

    /**
     * Verifies the ordered-consumer recreate is serialized across the two fibers that can trigger it -
     * the message-dispatch handler (sequence-gap / tail-gap) and the watchdog timer (onMiss) - so a
     * concurrent trigger cannot drive a SECOND CONSUMER.CREATE and orphan an ephemeral consumer (#113).
     *
     * The dispatch handler is serialized against itself by NatsConnection's per-sid dispatch guard, but
     * the watchdog runs in its own timer fiber that the per-sid guard does not cover. Here the watchdog
     * fires the first recreate on a silent transport; the instant that recreate writes its DELETE.ORD1
     * (and parks on a never-answered delete reply) a gap-bearing delivery for the still-current ORD1 is
     * fed, which the dispatch handler turns into a second recreate. With an in-flight-recreate guard the
     * second trigger is a no-op, so ORD1 is deleted exactly once; without it ORD1 is deleted twice and a
     * second consumer is created and orphaned. Falsifiable: this fails (two DELETE.ORD1) against a build
     * with no in-flight guard.
     */
    public function testSubscribeOrderedConsumerWatchdogAndGapRecreateDoNotRunConcurrently(): void
    {
        $createReply = static fn(string $name): string => json_encode([
            'stream_name' => 'EVENTS',
            'name' => $name,
            'config' => ['deliver_subject' => 'deliver.ord', 'ack_policy' => 'none'],
        ], JSON_THROW_ON_ERROR);

        // A gap delivery for consumer ORD1: consumer seq 5 != expected 1 -> the dispatch handler calls
        // recreate(). Tokens: num_delivered=5, stream_seq=5, consumer_seq=5.
        $gapFrame = "MSG deliver.ord 2 \$JS.ACK.EVENTS.ORD1.5.5.5.0.0 4\r\ngap5\r\n";

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ], blockWhenEmpty: true);
        // Mux inbox (#118): the initial create reply echoes on its captured reply-to. The DELETE.ORD1's
        // reply is NEVER sent (onDelete emits only the gap frame, no reply), so the watchdog recreate
        // stays parked on its delete await - exactly the window in which the concurrent dispatch-driven
        // recreate must be suppressed. The gap frame rides that DELETE write on the still-current sid 2.
        $this->orderedConsumerServer(
            $transport,
            onCreate: [static fn(string $rt): array => [self::muxMsg($rt, $createReply('ORD1'))]],
            onDelete: [static fn(string $rt): array => [$gapFrame]],
        );

        $errors = [];
        // Short request timeout so the parked delete/create fall through quickly for clean teardown.
        $options = new NatsOptions(requestTimeoutMs: 200, pingIntervalSeconds: 0, errorListener: static function (\Throwable $e) use (&$errors): void {
            $errors[] = $e;
        });
        $client = $this->own(new NatsClient($options, $transport));
        $client->connect()->await();

        // 30 ms heartbeat -> the watchdog fires the first recreate after ~60 ms of silence.
        $client->jetStream()->subscribeOrderedConsumer('EVENTS', static function (NatsMessage $message): void {}, null, 30_000_000)->await();

        // Allow ample time for a bug's SECOND DELETE.ORD1 to appear before asserting it did not.
        $deadlineNs = hrtime(true) + 1_500_000_000;
        while (substr_count(implode('', $transport->writes), '$JS.API.CONSUMER.DELETE.EVENTS.ORD1') < 2 && hrtime(true) < $deadlineNs) {
            delay(0.02);
        }

        $written = implode('', $transport->writes);
        $client->disconnect()->await();

        self::assertSame(
            1,
            substr_count($written, '$JS.API.CONSUMER.DELETE.EVENTS.ORD1'),
            'a recreate already in flight must suppress the concurrent trigger (exactly one DELETE.ORD1, no orphaned consumer)',
        );
    }

    /**
     * Verifies a successful ordered recreate re-arms the watchdog for the NEW consumer (#113). The
     * watchdog sets its miss latch before invoking onMiss and only an inbound frame's touch() clears it,
     * so a recreate that succeeds but is then re-reaped before its first heartbeat would leave the latch
     * stuck and the watchdog wedged forever. Here the first (watchdog) recreate is answered so it
     * succeeds (ORD1 -> ORD2); ORD2 then also stays silent. A watchdog that clears the latch on a
     * successful recreate fires again and deletes ORD2 too; a wedged one never touches ORD2. Falsifiable:
     * this fails (no DELETE.ORD2) against a build that does not clear the latch on a successful recreate.
     */
    public function testSubscribeOrderedConsumerWatchdogRefiresAfterSuccessfulRecreate(): void
    {
        $createReply = static fn(string $name): string => json_encode([
            'stream_name' => 'EVENTS',
            'name' => $name,
            'config' => ['deliver_subject' => 'deliver.ord', 'ack_policy' => 'none'],
        ], JSON_THROW_ON_ERROR);
        $deleteReply = '{"success":true}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ], blockWhenEmpty: true);
        // Mux inbox (#118): answer the first (watchdog) recreate's DELETE.ORD1 and CREATE (as ORD2) on
        // their captured reply-tos so it SUCCEEDS, leaving ORD2 live. The second recreate's DELETE.ORD2
        // is intentionally never answered (onDelete has one entry) - its presence on the wire suffices.
        $this->orderedConsumerServer(
            $transport,
            onCreate: [
                static fn(string $rt): array => [self::muxMsg($rt, $createReply('ORD1'))],
                static fn(string $rt): array => [self::muxMsg($rt, $createReply('ORD2'))],
            ],
            onDelete: [static fn(string $rt): array => [self::muxMsg($rt, $deleteReply)]],
        );

        $errors = [];
        $options = new NatsOptions(requestTimeoutMs: 300, pingIntervalSeconds: 0, errorListener: static function (\Throwable $e) use (&$errors): void {
            $errors[] = $e;
        });
        $client = $this->own(new NatsClient($options, $transport));
        $client->connect()->await();

        // 30 ms heartbeat -> ~60 ms silence threshold.
        $client->jetStream()->subscribeOrderedConsumer('EVENTS', static function (NatsMessage $message): void {}, null, 30_000_000)->await();

        // Wait for the SECOND recreate (of the still-silent ORD2), which only happens if the successful
        // first recreate re-armed the watchdog.
        $deadlineNs = hrtime(true) + 2_000_000_000;
        while (substr_count(implode('', $transport->writes), '$JS.API.CONSUMER.DELETE.EVENTS.ORD2') < 1 && hrtime(true) < $deadlineNs) {
            delay(0.02);
        }

        $written = implode('', $transport->writes);
        $client->disconnect()->await();

        self::assertSame(1, substr_count($written, '$JS.API.CONSUMER.DELETE.EVENTS.ORD1'), 'the first watchdog recreate must delete ORD1 exactly once');
        self::assertGreaterThanOrEqual(
            1,
            substr_count($written, '$JS.API.CONSUMER.DELETE.EVENTS.ORD2'),
            'a successful recreate must re-arm the watchdog so a re-reaped consumer (ORD2) is recreated again',
        );
    }

    /**
     * Verifies the watchdog rebases its clock and neither fires nor cancels while the connection is
     * mid-reconnect (state Connecting), so it survives a transient reconnect (#113). No frame can arrive
     * during a reconnect and the consumer is not the culprit, so recreating or cancelling would be
     * wrong. Pins the ordering of armHeartbeatWatchdog's Closed / isSubscriptionActive / not-Open checks
     * against a future reorder. The connection is forced into Connecting via reflection (a real
     * reconnect cannot be driven deterministically in a unit test); the subscription stays registered,
     * so isSubscriptionActive remains true.
     */
    public function testSubscribeOrderedConsumerWatchdogSurvivesTransientReconnect(): void
    {
        $createReply = json_encode([
            'stream_name' => 'EVENTS',
            'name' => 'ORD1',
            'config' => ['deliver_subject' => 'deliver.ord', 'ack_policy' => 'none'],
        ], JSON_THROW_ON_ERROR);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ], blockWhenEmpty: true);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen((string) $createReply), (string) $createReply),
        ]);

        $errors = [];
        $options = new NatsOptions(pingIntervalSeconds: 0, errorListener: static function (\Throwable $e) use (&$errors): void {
            $errors[] = $e;
        });
        $client = $this->own(new NatsClient($options, $transport));
        $client->connect()->await();

        $before = $this->countRepeatTimers();
        $client->jetStream()->subscribeOrderedConsumer('EVENTS', static function (NatsMessage $message): void {}, null, 30_000_000)->await();
        self::assertSame($before + 1, $this->countRepeatTimers(), 'subscribing an ordered consumer must arm exactly one watchdog timer');

        // Force the connection into a mid-reconnect state; the subscription stays registered.
        $connection = (new \ReflectionProperty(NatsClient::class, 'connection'))->getValue($client);
        self::assertIsObject($connection);
        $stateProp = new \ReflectionProperty($connection::class, 'state');
        $stateProp->setValue($connection, ConnectionState::Connecting);

        // Let several 30 ms intervals elapse well past the 2-interval (60 ms) miss threshold.
        $deadlineNs = hrtime(true) + 300_000_000;
        while (hrtime(true) < $deadlineNs) {
            delay(0.02);
        }

        $written = implode('', $transport->writes);
        // Restore Open BEFORE asserting so a failed assertion cannot leave the connection un-teardownable.
        $stateProp->setValue($connection, ConnectionState::Open);

        self::assertSame(0, substr_count($written, '$JS.API.CONSUMER.DELETE.EVENTS'), 'the watchdog must not recreate during a reconnect');
        self::assertSame([], $errors, 'the watchdog must not surface a stall during a reconnect');
        self::assertSame($before + 1, $this->countRepeatTimers(), 'the watchdog timer must survive a transient reconnect (rebase, not cancel)');

        $client->disconnect()->await();
    }

    /**
     * Verifies the disconnect-collision deferral re-arms the watchdog (2nd-round review major): a
     * watchdog-triggered recreate that dies fail-fast while the connection is not Open takes the
     * deferral branch, which promises the watchdog "fires again once Open". The tick that fired
     * onMiss latched $state->notified, and only an inbound frame's touch() or a SUCCESSFUL recreate
     * clears it - but the reaped consumer can never send a frame again (that silence is WHY onMiss
     * fired) and the recreate's first step deleted it. Without the deferral's latch reset every
     * post-reconnect tick early-returns and the ordered consumer / KV / OS watch stalls permanently
     * with zero signal. A second CONSUMER.CREATE after the connection is Open again proves the
     * watchdog re-fired and re-established the consumer.
     *
     * Sequencing is wire-event-driven, not wall-clock: the connection leaves Open inside the
     * onDelete responder (guaranteed mid-recreate), and the deferral's completion is observed via
     * the shared watchdog state's recreateInFlight flag (cleared in the recreate's finally on
     * every path), reached through the orderedStops closure the subscription registers.
     */
    public function testWatchdogRecreateDeferredByReconnectRefiresOnceOpenAgain(): void
    {
        $createReply = static fn(string $name): string => json_encode([
            'stream_name' => 'EVENTS',
            'name' => $name,
            'config' => ['deliver_subject' => 'deliver.ord', 'ack_policy' => 'none'],
        ], JSON_THROW_ON_ERROR);
        $deleteReply = '{"success":true}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ], blockWhenEmpty: true);

        $errors = [];
        $options = new NatsOptions(pingIntervalSeconds: 0, requestTimeoutMs: 100, errorListener: static function (\Throwable $e) use (&$errors): void {
            $errors[] = $e;
        });
        $client = $this->own(new NatsClient($options, $transport));
        $client->connect()->await();

        $connection = (new \ReflectionProperty(NatsClient::class, 'connection'))->getValue($client);
        self::assertIsObject($connection);
        $stateProp = new \ReflectionProperty($connection::class, 'state');

        // Installed AFTER connect (INFO/PONG are pre-queued reads) so the responder closures can
        // capture the reflection handles by value - the first frame it must answer is the initial
        // CONSUMER.CREATE written by subscribeOrderedConsumer() below.
        $this->orderedConsumerServer(
            $transport,
            onCreate: [
                static fn(string $rt): array => [self::muxMsg($rt, $createReply('ORD1'))],
                static fn(string $rt): array => [self::muxMsg($rt, $createReply('ORD2'))],
            ],
            onDelete: [
                // The watchdog fired and its recreate wrote the DELETE: the connection leaves Open
                // HERE, deterministically inside the in-flight recreate. The delete's reply still
                // settles, then the recreate dies at the fresh-inbox subscribe fail-fast ("Connection
                // is not open") with $newSid never adopted, taking the deferral branch before the
                // create-attempt loop can run (the sibling test below covers the adopted-inbox arm).
                static function (string $rt) use ($connection, $stateProp, $deleteReply): array {
                    $stateProp->setValue($connection, ConnectionState::Connecting);

                    return [self::muxMsg($rt, $deleteReply)];
                },
                // The post-reconnect watchdog retry deletes the same never-replaced instance again.
                static fn(string $rt): array => [self::muxMsg($rt, $deleteReply)],
            ],
        );

        // 30 ms heartbeat -> the watchdog fires after ~60 ms of total silence.
        $js = $client->jetStream();
        $sid = $js->subscribeOrderedConsumer('EVENTS', static function (NatsMessage $message): void {}, null, 30_000_000)->await();

        $stops = (new \ReflectionProperty(JetStreamContext::class, 'orderedStops'))->getValue($js);
        self::assertIsArray($stops);
        self::assertArrayHasKey($sid, $stops);
        self::assertInstanceOf(\Closure::class, $stops[$sid]);
        $watchdogState = (new \ReflectionFunction($stops[$sid]))->getStaticVariables()['state'] ?? null;
        self::assertInstanceOf(HeartbeatWatchdogState::class, $watchdogState);

        // Phase 1: total silence -> the watchdog fires and the recreate's DELETE hits the wire (the
        // responder above then flips the connection out of Open mid-recreate).
        $deadlineNs = hrtime(true) + 2_000_000_000;
        while (substr_count(implode('', $transport->writes), '$JS.API.CONSUMER.DELETE.EVENTS.ORD1') < 1 && hrtime(true) < $deadlineNs) {
            delay(0.01);
        }
        self::assertSame(1, substr_count(implode('', $transport->writes), '$JS.API.CONSUMER.DELETE.EVENTS.ORD1'), 'the watchdog must fire a recreate for the silent consumer');

        // Phase 2: the recreate fail-fasts at the fresh-inbox subscribe and takes the deferral
        // branch; recreateInFlight is cleared in its finally on every path, so this observes the
        // deferral completing.
        $deadlineNs = hrtime(true) + 2_000_000_000;
        while ($watchdogState->recreateInFlight && hrtime(true) < $deadlineNs) {
            delay(0.01);
        }
        self::assertFalse($watchdogState->recreateInFlight, 'the deferred recreate must settle');
        $writtenDeferred = implode('', $transport->writes);
        self::assertSame(1, substr_count($writtenDeferred, '$JS.API.CONSUMER.CREATE.EVENTS'), 'no create can succeed while the connection is not Open');
        self::assertFalse($watchdogState->notified, 'the deferral must clear the miss latch so the watchdog can re-fire once Open');

        // Phase 3: Open again, silence continues -> two idle intervals later the watchdog must fire
        // the fresh-attempt retry the deferral promised.
        $stateProp->setValue($connection, ConnectionState::Open);

        $deadlineNs = hrtime(true) + 2_000_000_000;
        while (substr_count(implode('', $transport->writes), '$JS.API.CONSUMER.CREATE.EVENTS') < 2 && hrtime(true) < $deadlineNs) {
            delay(0.01);
        }
        $written = implode('', $transport->writes);

        $client->disconnect()->await();

        self::assertSame(2, substr_count($written, '$JS.API.CONSUMER.CREATE.EVENTS'), 'the watchdog must re-fire after reconnect and re-establish the deferred consumer');
        // Both episodes target ORD1 because the first one died BEFORE the attempt loop could adopt
        // a rotated candidate name (adopt-before-await) - the sibling test covers that rotation.
        self::assertSame(2, substr_count($written, '$JS.API.CONSUMER.DELETE.EVENTS.ORD1'), 'both recreate episodes delete the same never-replaced instance');
        self::assertSame([], $errors, 'a deferred-then-recovered recreate must stay silent');
    }

    /**
     * Sibling of {@see testWatchdogRecreateDeferredByReconnectRefiresOnceOpenAgain} covering the
     * OTHER deferral arm: here the connection leaves Open inside the recreate's first
     * CONSUMER.CREATE attempt - AFTER the fresh deliver inbox was subscribed and the candidate name
     * adopted (adopt-before-await). Attempt 1 times out, attempts 2-3 fail fast while not Open, and
     * the deferral must release the adopted-but-never-confirmed fresh inbox ($newSid !== null arm),
     * clear the miss latch, and let the post-reconnect watchdog re-fire. The deferral REWINDS the
     * adopted-but-never-created candidate to the pre-episode instance (2nd-round review: a
     * surviving old consumer's frames must pass the name filter after reconnect), so the second
     * episode deletes ORD1 AGAIN - not the rotated candidate, which the episode's orphan reap
     * already covers.
     */
    public function testWatchdogRecreateDeferredAfterAdoptedInboxRefiresOnceOpenAgain(): void
    {
        $createReply = static fn(string $name): string => json_encode([
            'stream_name' => 'EVENTS',
            'name' => $name,
            'config' => ['deliver_subject' => 'deliver.ord', 'ack_policy' => 'none'],
        ], JSON_THROW_ON_ERROR);
        $deleteReply = '{"success":true}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ], blockWhenEmpty: true);

        $errors = [];
        $options = new NatsOptions(pingIntervalSeconds: 0, requestTimeoutMs: 100, errorListener: static function (\Throwable $e) use (&$errors): void {
            $errors[] = $e;
        });
        $client = $this->own(new NatsClient($options, $transport));
        $client->connect()->await();

        $connection = (new \ReflectionProperty(NatsClient::class, 'connection'))->getValue($client);
        self::assertIsObject($connection);
        $stateProp = new \ReflectionProperty($connection::class, 'state');

        $this->orderedConsumerServer(
            $transport,
            onCreate: [
                static fn(string $rt): array => [self::muxMsg($rt, $createReply('ORD1'))],
                // Recreate attempt 1: the fresh inbox is already subscribed and the candidate name
                // adopted. The connection leaves Open HERE and the reply is withheld, so attempt 1
                // times out (100 ms) and attempts 2-3 fail fast -> the deferral runs its
                // $newSid !== null cleanup.
                static function (string $rt) use ($connection, $stateProp): array {
                    $stateProp->setValue($connection, ConnectionState::Connecting);

                    return [];
                },
                static fn(string $rt): array => [self::muxMsg($rt, $createReply('ORD2'))],
            ],
            onDelete: [
                static fn(string $rt): array => [self::muxMsg($rt, $deleteReply)],
                static fn(string $rt): array => [self::muxMsg($rt, $deleteReply)],
            ],
        );

        // 30 ms heartbeat -> the watchdog fires after ~60 ms of total silence.
        $js = $client->jetStream();
        $sid = $js->subscribeOrderedConsumer('EVENTS', static function (NatsMessage $message): void {}, null, 30_000_000)->await();

        $stops = (new \ReflectionProperty(JetStreamContext::class, 'orderedStops'))->getValue($js);
        self::assertIsArray($stops);
        self::assertArrayHasKey($sid, $stops);
        self::assertInstanceOf(\Closure::class, $stops[$sid]);
        $watchdogState = (new \ReflectionFunction($stops[$sid]))->getStaticVariables()['state'] ?? null;
        self::assertInstanceOf(HeartbeatWatchdogState::class, $watchdogState);

        // Phase 1: silence -> watchdog fires -> DELETE ORD1 -> fresh-inbox SUB -> CREATE attempt 1
        // (which flips the connection out of Open and never answers).
        $deadlineNs = hrtime(true) + 2_000_000_000;
        while (substr_count(implode('', $transport->writes), '$JS.API.CONSUMER.DELETE.EVENTS.ORD1') < 1 && hrtime(true) < $deadlineNs) {
            delay(0.01);
        }

        // Phase 2: attempt 1 times out, 2-3 fail fast, the deferral releases the adopted inbox and
        // settles (recreateInFlight cleared in the finally on every path).
        $deadlineNs = hrtime(true) + 2_000_000_000;
        while (($watchdogState->recreateInFlight || substr_count(implode('', $transport->writes), '$JS.API.CONSUMER.CREATE.EVENTS') < 2) && hrtime(true) < $deadlineNs) {
            delay(0.01);
        }
        self::assertFalse($watchdogState->recreateInFlight, 'the deferred recreate must settle');
        $writtenDeferred = implode('', $transport->writes);
        self::assertSame(2, substr_count($writtenDeferred, '$JS.API.CONSUMER.CREATE.EVENTS'), 'only the initial create and the timed-out attempt 1 can reach the wire');
        self::assertFalse($watchdogState->notified, 'the deferral must clear the miss latch so the watchdog can re-fire once Open');

        // Phase 3: Open again, silence continues -> the watchdog must fire a fresh episode, which
        // deletes ORD1 AGAIN: the deferral rewound the adopted-but-never-created candidate to the
        // pre-episode instance, so a survivor of episode 1's delete would be recognised - and is
        // what episode 2 replaces.
        $stateProp->setValue($connection, ConnectionState::Open);

        $deadlineNs = hrtime(true) + 2_000_000_000;
        while (substr_count(implode('', $transport->writes), '$JS.API.CONSUMER.CREATE.EVENTS') < 3 && hrtime(true) < $deadlineNs) {
            delay(0.01);
        }
        $written = implode('', $transport->writes);

        $client->disconnect()->await();

        self::assertSame(3, substr_count($written, '$JS.API.CONSUMER.CREATE.EVENTS'), 'the watchdog must re-fire after reconnect and re-establish the deferred consumer');
        self::assertSame(2, substr_count($written, '$JS.API.CONSUMER.DELETE.EVENTS.'), 'each episode must delete exactly one prior instance');
        self::assertSame(2, substr_count($written, '$JS.API.CONSUMER.DELETE.EVENTS.ORD1'), 'the deferral must rewind the adopted candidate so the second episode targets the pre-episode instance');
        self::assertSame([], $errors, 'a deferred-then-recovered recreate must stay silent');
    }

    /**
     * The baseline watch() documented a plain unsubscribe($sid) as the stop mechanism (and the
     * current docblock still sanctions it until the first recreate), but the connection knows
     * nothing of the orderedStops registry and the watchdog tick holds only WeakReferences -
     * pre-fix every such stop stranded one registry entry (rooting the stop closure, the watchdog
     * state, and the user handler) per watch FOREVER, and left the ephemeral to server-side
     * interest-loss reaping. The watchdog's self-cancel tick must invoke the state's onDefunct
     * hook: release the registry entry and best-effort delete the server-side consumer
     * (2nd-round review).
     */
    public function testPlainUnsubscribeReleasesOrderedStopRegistryAndDeletesConsumer(): void
    {
        $createReply = json_encode([
            'stream_name' => 'EVENTS',
            'name' => 'ORD1',
            'config' => ['deliver_subject' => 'deliver.ord', 'ack_policy' => 'none'],
        ], JSON_THROW_ON_ERROR);
        $deleteReply = '{"success":true}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ], blockWhenEmpty: true);
        $this->orderedConsumerServer(
            $transport,
            onCreate: [
                static fn(string $rt): array => [self::muxMsg($rt, (string) $createReply)],
            ],
            onDelete: [
                static fn(string $rt): array => [self::muxMsg($rt, $deleteReply)],
            ],
        );

        $client = $this->own(new NatsClient(new NatsOptions(pingIntervalSeconds: 0, requestTimeoutMs: 100), $transport));
        $client->connect()->await();

        $js = $client->jetStream();
        // 30 ms heartbeat -> the self-cancel tick notices the dead sid within ~30 ms.
        $sid = $js->subscribeOrderedConsumer('EVENTS', static function (NatsMessage $message): void {}, null, 30_000_000)->await();

        $stopsProp = new \ReflectionProperty(JetStreamContext::class, 'orderedStops');
        $stops = $stopsProp->getValue($js);
        self::assertIsArray($stops);
        self::assertArrayHasKey($sid, $stops, 'precondition: the ordered consumer must register its stop handle');

        // The documented legacy stop path: a plain unsubscribe of the (pre-recreate) deliver sid.
        $client->unsubscribe($sid)->await();

        // The next watchdog tick sees the inactive sid, self-cancels, and must run the cleanup.
        $deadlineNs = hrtime(true) + 2_000_000_000;
        while (hrtime(true) < $deadlineNs) {
            $stops = $stopsProp->getValue($js);
            if (is_array($stops) && !array_key_exists($sid, $stops)) {
                break;
            }
            delay(0.01);
        }
        $stops = $stopsProp->getValue($js);
        self::assertIsArray($stops);
        self::assertArrayNotHasKey($sid, $stops, 'the self-cancel tick must release the orderedStops entry for the plainly-unsubscribed watch');

        // The still-live entry proves nothing stopped the consumer proactively, so the cleanup
        // must also best-effort delete the server-side ephemeral (faster than inactive_threshold).
        $deadlineNs = hrtime(true) + 2_000_000_000;
        while (substr_count(implode('', $transport->writes), '$JS.API.CONSUMER.DELETE.EVENTS.ORD1') < 1 && hrtime(true) < $deadlineNs) {
            delay(0.01);
        }
        self::assertSame(1, substr_count(implode('', $transport->writes), '$JS.API.CONSUMER.DELETE.EVENTS.ORD1'), 'the cleanup must best-effort delete the current server-side consumer');

        $client->disconnect()->await();
    }

    /**
     * Negative arm of the onDefunct cleanup: only the CURRENT timer may run it. A rotated-out old
     * watchdog timer's sid is dead BY DESIGN (the recreate moved the consumer to a fresh sid), so
     * were it to fire the self-cancel branch it must NOT release the stop registry or delete the
     * consumer that lives on. Simulated by re-pointing the state's watchdogTimerId at a newer
     * timer (what a rotation's re-arm does) before the guarded sid goes inactive.
     */
    public function testRotatedOutWatchdogTimerDoesNotReleaseStopRegistryOrDeleteConsumer(): void
    {
        $createReply = json_encode([
            'stream_name' => 'EVENTS',
            'name' => 'ORD1',
            'config' => ['deliver_subject' => 'deliver.ord', 'ack_policy' => 'none'],
        ], JSON_THROW_ON_ERROR);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ], blockWhenEmpty: true);
        $this->orderedConsumerServer(
            $transport,
            onCreate: [
                static fn(string $rt): array => [self::muxMsg($rt, (string) $createReply)],
            ],
        );

        $client = $this->own(new NatsClient(new NatsOptions(pingIntervalSeconds: 0, requestTimeoutMs: 100), $transport));
        $client->connect()->await();

        $js = $client->jetStream();
        $sid = $js->subscribeOrderedConsumer('EVENTS', static function (NatsMessage $message): void {}, null, 30_000_000)->await();

        $stopsProp = new \ReflectionProperty(JetStreamContext::class, 'orderedStops');
        $stops = $stopsProp->getValue($js);
        self::assertIsArray($stops);
        self::assertInstanceOf(\Closure::class, $stops[$sid]);
        $watchdogState = (new \ReflectionFunction($stops[$sid]))->getStaticVariables()['state'] ?? null;
        self::assertInstanceOf(HeartbeatWatchdogState::class, $watchdogState);

        // Simulate a rotation having armed a NEWER timer: the shared state no longer points at
        // the still-armed initial timer, exactly the situation the tick's identity guard covers.
        $newerTimerId = EventLoop::repeat(3600.0, static function (): void {});
        $watchdogState->watchdogTimerId = $newerTimerId;

        $timersBefore = $this->countRepeatTimers();
        $client->unsubscribe($sid)->await();

        // The stale timer's next tick still self-cancels (its sid is gone) ...
        $deadlineNs = hrtime(true) + 2_000_000_000;
        while ($this->countRepeatTimers() > $timersBefore - 1 && hrtime(true) < $deadlineNs) {
            delay(0.01);
        }
        self::assertSame($timersBefore - 1, $this->countRepeatTimers(), 'the stale timer must still self-cancel');

        // ... but must NOT have run the cleanup: the registry entry and the (conceptually live,
        // new-sid) consumer belong to the current timer's watch.
        $stops = $stopsProp->getValue($js);
        self::assertIsArray($stops);
        self::assertArrayHasKey($sid, $stops, 'a rotated-out timer must not release the stop registry of a consumer living on a new sid');
        self::assertSame(0, substr_count(implode('', $transport->writes), '$JS.API.CONSUMER.DELETE.EVENTS'), 'a rotated-out timer must not delete the live consumer');

        EventLoop::cancel($newerTimerId);
        $client->disconnect()->await();
    }

    /**
     * The disconnect-collision deferral must REWIND the adopt-before-await dispatch state
     * (2nd-round review): the retry loop re-points consumerName/expectedConsumerSeq at each
     * never-created candidate before its create await, and pre-fix the deferral returned without
     * restoring them. If the episode's initial delete never took effect server-side (request
     * timeout under a degraded JS API), the OLD consumer survives - and its post-reconnect frames
     * then touch() the watchdog while being silently dropped by the name filter: delivery stalls
     * until the first idle heartbeat instead of resuming immediately. Post-fix the survivor's
     * next in-order frame passes the filter and delivers.
     */
    public function testDeferralRewindsAdoptionSoSurvivorFramesDeliverAfterReconnect(): void
    {
        $createReply = static fn(string $name): string => json_encode([
            'stream_name' => 'EVENTS',
            'name' => $name,
            'config' => ['deliver_subject' => 'deliver.ord', 'ack_policy' => 'none'],
        ], JSON_THROW_ON_ERROR);
        $deleteReply = '{"success":true}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ], blockWhenEmpty: true);

        $errors = [];
        $options = new NatsOptions(pingIntervalSeconds: 0, requestTimeoutMs: 100, errorListener: static function (\Throwable $e) use (&$errors): void {
            $errors[] = $e;
        });
        $client = $this->own(new NatsClient($options, $transport));
        $client->connect()->await();

        $connection = (new \ReflectionProperty(NatsClient::class, 'connection'))->getValue($client);
        self::assertIsObject($connection);
        $stateProp = new \ReflectionProperty($connection::class, 'state');

        $this->orderedConsumerServer(
            $transport,
            onCreate: [
                static fn(string $rt): array => [self::muxMsg($rt, $createReply('ORD1'))],
                // Recreate attempt #1: the fresh inbox is subscribed and the candidate adopted.
                // The connection leaves Open HERE and the reply is withheld, so attempt #1 times
                // out and attempts #2-#3 fail fast -> the deferral runs with the dispatch state
                // still pointing at the never-created candidate (pre-fix).
                static function (string $rt) use ($connection, $stateProp): array {
                    $stateProp->setValue($connection, ConnectionState::Connecting);

                    return [];
                },
            ],
            onDelete: [
                // The episode's initial delete of ORD1 is ANSWERED but - as far as the scenario
                // goes - never took effect server-side: ORD1 survives and resumes delivering.
                static fn(string $rt): array => [self::muxMsg($rt, $deleteReply)],
            ],
            deliverEpochs: [
                static fn(int $sid): array => [
                    "MSG deliver.ord $sid \$JS.ACK.EVENTS.ORD1.1.1.1.0.0 4\r\nmsg1\r\n",
                    // Gap (cseq 3, expected 2) -> recreate -> deferral.
                    "MSG deliver.ord $sid \$JS.ACK.EVENTS.ORD1.3.4.3.0.0 4\r\nbad3\r\n",
                ],
            ],
        );

        // An object (not a by-ref array) shared with the dispatch fiber, so the cross-fiber waits
        // below observe live values instead of a constant-folded snapshot.
        /** @var \ArrayObject<int, string> $received */
        $received = new \ArrayObject();
        $js = $client->jetStream();
        // A LONG idle heartbeat keeps the watchdog out of the test: only the gap drives recreates,
        // and recovery must NOT have to wait for a heartbeat - that delayed path is the pre-fix
        // behavior this test rules out.
        $sid = $js->subscribeOrderedConsumer('EVENTS', static function (NatsMessage $message) use ($received): void {
            $received->append($message->payload);
        }, 'events.>', 60_000_000_000)->await();

        $stops = (new \ReflectionProperty(JetStreamContext::class, 'orderedStops'))->getValue($js);
        self::assertIsArray($stops);
        self::assertInstanceOf(\Closure::class, $stops[$sid]);
        $watchdogState = (new \ReflectionFunction($stops[$sid]))->getStaticVariables()['state'] ?? null;
        self::assertInstanceOf(HeartbeatWatchdogState::class, $watchdogState);

        // Pump through the gap -> recreate -> deferral saga (attempt #1's CREATE is the 2nd on
        // the wire; recreateInFlight clears in the recreate's finally on every path).
        $deadlineNs = hrtime(true) + 5_000_000_000;
        while ((substr_count(implode('', $transport->writes), '$JS.API.CONSUMER.CREATE.EVENTS') < 2 || $watchdogState->recreateInFlight) && hrtime(true) < $deadlineNs) {
            try {
                $client->processIncoming(new \Amp\TimeoutCancellation(0.05))->await();
            } catch (\Amp\CancelledException|NatsException) {
                // Idle slice, or a fail-fast read while the connection is not Open; the saga's
                // timers advance regardless.
            }
        }
        self::assertFalse($watchdogState->recreateInFlight, 'precondition: the deferred episode must settle');
        self::assertSame(['msg1'], $received->getArrayCopy(), 'precondition: only the pre-gap message is delivered before the reconnect');

        // Reconnect completes, and the surviving OLD consumer resumes: its next in-order frame
        // (cseq 2) arrives on the OLD inbox - which the deferral keeps subscribed.
        $stateProp->setValue($connection, ConnectionState::Open);
        $transport->pushReadChunk("MSG deliver.ord $sid \$JS.ACK.EVENTS.ORD1.2.2.2.0.0 4\r\nmsg2\r\n");

        $deadlineNs = hrtime(true) + 2_000_000_000;
        while (count($received) < 2 && hrtime(true) < $deadlineNs) {
            try {
                $client->processIncoming(new \Amp\TimeoutCancellation(0.05))->await();
            } catch (\Amp\CancelledException) {
                // Idle slice.
            }
        }

        $client->disconnect()->await();

        self::assertSame(['msg1', 'msg2'], $received->getArrayCopy(), 'the deferral must rewind the adoption state so a surviving old consumer\'s frames pass the name filter and deliver immediately after reconnect');
        self::assertSame([], $errors, 'the deferred episode must stay silent');
    }

    /**
     * The deferral decision must be LATCHED, not sampled (2nd-round review): pre-fix the
     * state() !== Open condition was evaluated only AFTER reapOrphanedConsumers(), whose
     * per-candidate awaits yield event-loop turns - a reconnect completing in that window made
     * the check read Open and turned a genuine disconnect collision into a loud terminal
     * teardown. Here attempts #1-#2 observe the connection away from Open (latching the
     * observation), the reconnect completes BEFORE the reap - whose deletes then run against the
     * Open connection - and the deferral must still run: no terminal error, and the watchdog
     * re-fires a fresh episode that re-establishes the consumer.
     */
    public function testWatchdogRecreateDeferralLatchesNotOpenObservationAcrossReapAwaits(): void
    {
        $createReply = static fn(string $name): string => json_encode([
            'stream_name' => 'EVENTS',
            'name' => $name,
            'config' => ['deliver_subject' => 'deliver.ord', 'ack_policy' => 'none'],
        ], JSON_THROW_ON_ERROR);
        $deleteReply = '{"success":true}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ], blockWhenEmpty: true);

        $errors = [];
        $options = new NatsOptions(pingIntervalSeconds: 0, requestTimeoutMs: 100, errorListener: static function (\Throwable $e) use (&$errors): void {
            $errors[] = $e;
        });
        $client = $this->own(new NatsClient($options, $transport));
        $client->connect()->await();

        $connection = (new \ReflectionProperty(NatsClient::class, 'connection'))->getValue($client);
        self::assertIsObject($connection);
        $stateProp = new \ReflectionProperty($connection::class, 'state');

        // Episode 1's create attempts are withheld until the test flips answerCreates for the
        // post-deferral watchdog retry; the FIRST attempt also drops the connection out of Open.
        // An object holder (not by-ref scalars) so the responder observes the main fiber's writes.
        $serverMode = new class {
            public bool $answerCreates = false;
            public bool $flippedNotOpen = false;
        };
        $attemptResponder = static function (string $rt) use ($connection, $stateProp, $createReply, $serverMode): array {
            if ($serverMode->answerCreates) {
                return [self::muxMsg($rt, $createReply('ORD2'))];
            }

            if (!$serverMode->flippedNotOpen) {
                $serverMode->flippedNotOpen = true;
                $stateProp->setValue($connection, ConnectionState::Connecting);
            }

            return [];
        };

        $this->orderedConsumerServer(
            $transport,
            onCreate: [
                static fn(string $rt): array => [self::muxMsg($rt, $createReply('ORD1'))],
                $attemptResponder,
                $attemptResponder,
                $attemptResponder,
                $attemptResponder,
            ],
            onDelete: [
                static fn(string $rt): array => [self::muxMsg($rt, $deleteReply)],
                static fn(string $rt): array => [self::muxMsg($rt, $deleteReply)],
                static fn(string $rt): array => [self::muxMsg($rt, $deleteReply)],
                static fn(string $rt): array => [self::muxMsg($rt, $deleteReply)],
                static fn(string $rt): array => [self::muxMsg($rt, $deleteReply)],
                static fn(string $rt): array => [self::muxMsg($rt, $deleteReply)],
            ],
        );

        // 30 ms heartbeat -> the watchdog fires episode 1 after ~60 ms of total silence.
        $js = $client->jetStream();
        $sid = $js->subscribeOrderedConsumer('EVENTS', static function (NatsMessage $message): void {}, null, 30_000_000)->await();

        $stopsProp = new \ReflectionProperty(JetStreamContext::class, 'orderedStops');
        $stops = $stopsProp->getValue($js);
        self::assertIsArray($stops);
        self::assertInstanceOf(\Closure::class, $stops[$sid]);
        $watchdogState = (new \ReflectionFunction($stops[$sid]))->getStaticVariables()['state'] ?? null;
        self::assertInstanceOf(HeartbeatWatchdogState::class, $watchdogState);

        // State-flag-driven reconnect completion: the by-ref $consumerName visible through the
        // registered stop closure changes to a fresh candidate at each attempt's adoption. The
        // SECOND distinct candidate proves attempt #1 already failed (and latched its not-Open
        // observation), so flipping Open here lands before attempt #3 - whose failure then leaves
        // orphan candidates for a reap that runs against the RE-OPENED connection.
        $observed = [];
        EventLoop::repeat(0.001, static function (string $timerId) use ($stopsProp, $js, $sid, $connection, $stateProp, &$observed): void {
            $stops = $stopsProp->getValue($js);
            if (!is_array($stops) || !isset($stops[$sid]) || !$stops[$sid] instanceof \Closure) {
                EventLoop::cancel($timerId);

                return;
            }

            $name = (new \ReflectionFunction($stops[$sid]))->getStaticVariables()['consumerName'] ?? null;
            if (is_string($name) && $name !== 'ORD1') {
                $observed[$name] = true;
            }

            if (count($observed) >= 2) {
                EventLoop::cancel($timerId);
                $stateProp->setValue($connection, ConnectionState::Open);
            }
        });

        // Phase 1: silence -> watchdog fires episode 1 (its DELETE of ORD1 marks it running).
        $deadlineNs = hrtime(true) + 5_000_000_000;
        while (substr_count(implode('', $transport->writes), '$JS.API.CONSUMER.DELETE.EVENTS.ORD1') < 1 && hrtime(true) < $deadlineNs) {
            delay(0.01);
        }
        self::assertSame(1, substr_count(implode('', $transport->writes), '$JS.API.CONSUMER.DELETE.EVENTS.ORD1'), 'the watchdog must fire a recreate for the silent consumer');

        // Phase 2: wire-driven, not window-driven. The deferral clears the miss latch WITHOUT
        // rebasing the silence clock (the not-Open ticks did that), so once the connection is Open
        // again the watchdog can re-fire its fresh episode almost immediately - there is no
        // quiescent gap to sample "exactly one episode" in. The proof this episode DEFERRED rather
        // than went terminal is therefore: its three orphan candidates were reaped against the
        // re-opened connection, no error was emitted, and the watch is still registered. (The
        // latch-clearing itself is pinned by testWatchdogRecreateDeferredByReconnectRefiresOnceOpenAgain.)
        $deadlineNs = hrtime(true) + 5_000_000_000;
        while (substr_count(implode('', $transport->writes), '$JS.API.CONSUMER.DELETE.EVENTS.ord-') < 3 && hrtime(true) < $deadlineNs) {
            delay(0.01);
        }

        $writtenDeferred = implode('', $transport->writes);
        self::assertGreaterThanOrEqual(3, substr_count($writtenDeferred, '$JS.API.CONSUMER.DELETE.EVENTS.ord-'), 'the orphan reap must have run against the RE-OPENED connection (all three candidate deletes reach the wire)');
        self::assertSame([], $errors, 'the latched not-Open observation must defer the episode - no terminal "recreate failed" despite the check sampling an Open connection');
        $stops = $stopsProp->getValue($js);
        self::assertIsArray($stops);
        self::assertArrayHasKey($sid, $stops, 'the deferral must keep the watch alive (no teardown)');

        // Phase 3: answer the watchdog's fresh-episode create; it must re-establish the consumer.
        // The rotation of deliverSid to a fresh sid marks the replacement instance installed.
        $serverMode->answerCreates = true;

        $deadlineNs = hrtime(true) + 5_000_000_000;
        while ($watchdogState->deliverSid === $sid && hrtime(true) < $deadlineNs) {
            delay(0.01);
        }

        $written = implode('', $transport->writes);

        $client->disconnect()->await();

        self::assertNotNull($watchdogState->deliverSid, 'the retry episode must install the replacement instance');
        self::assertNotSame($sid, $watchdogState->deliverSid, 'the retry episode must rotate to a fresh deliver sid');
        // Every deferred episode targets ORD1 again because the deferral rewound the adoption to
        // it; at least the initial episode plus the succeeding retry must have done so (the exact
        // count depends on how many watchdog episodes elapsed before the creates were answered).
        self::assertGreaterThanOrEqual(2, substr_count($written, '$JS.API.CONSUMER.DELETE.EVENTS.ORD1'), 'the retry episode must target the rewound pre-episode instance');
        self::assertSame([], $errors, 'a deferred-then-recovered recreate must stay silent');
    }

    /**
     * Verifies unpinConsumer rejects an empty priority group name.
     */
    public function testUnpinConsumerRejectsEmptyGroup(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Priority group must not be empty');

        $client->jetStream()->unpinConsumer('ORDERS', 'PROC', '')->await();
    }

    /**
     * Verifies publish() with an expectation header immediately re-throws a precondition-mismatch
     * JetStreamException without retrying (non-503 code triggers immediate throw).
     *
     * This variant uses expectedLastSubjectSequence to produce the header path, so the publish
     * goes via requestWithHeaders (HPUB), not plain PUB.
     */
    public function testPublishWithLastSubjectSequenceHeaderMismatchThrowsImmediately(): void
    {
        $errorAck = '{"error":{"code":400,"err_code":10071,"description":"wrong last sequence"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($errorAck), $errorAck),
        ]);

        // Use retryAttempts=3 so that a retry would produce a second request (proving we don't retry).
        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();
        $js = new JetStreamContext($client, publishRetryAttempts: 3, publishRetryWaitMs: 1);

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('wrong last sequence');

        $js->publish('orders.created', 'body', expectedLastSubjectSequence: 0)->await();

        // If the exception propagates there was only one request (no retry).
        self::assertCount(4, $transport->writes); // CONNECT + PING + SUB + HPUB
    }

    /**
     * Verifies counterValue() re-throws a non-404 JetStreamException from the Direct Get
     * (the throw-if-not-404 branch).
     */
    public function testCounterValueRethrowsNon404Exception(): void
    {
        // A 403 status from directGet maps to a JetStreamException with code 403.
        $hdrs = "NATS/1.0 403 Forbidden\r\nDescription: access denied\r\n\r\n";
        $h = strlen($hdrs);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("HMSG _INBOX.a 1 %d %d\r\n%s\r\n", $h, $h, $hdrs),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionCode(403);

        $client->jetStream()->counterValue('COUNTERS', 'counters.visits')->await();
    }

    /**
     * Verifies parseCounterValue() wraps a JsonException in a JetStreamException
     * (malformed counter payload).
     */
    public function testIncrementCounterWithMalformedResponsePayload(): void
    {
        // The server returns a non-JSON body for the counter response.
        $badPayload = 'NOT_JSON{{{';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($badPayload), $badPayload),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Malformed counter response');

        $client->jetStream()->incrementCounter('counters.visits', '+1')->await();
    }

    /**
     * Verifies parseCounterValue() maps an embedded API error to a JetStreamException
     * (error key present in counter response).
     */
    public function testIncrementCounterWithApiErrorInResponse(): void
    {
        $errorPayload = '{"error":{"code":400,"description":"counter not enabled on stream"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($errorPayload), $errorPayload),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('counter not enabled on stream');

        $client->jetStream()->incrementCounter('counters.visits', '+1')->await();
    }

    /**
     * Verifies parseCounterValue() returns a string for an integer val field
     * (is_int($val) branch, returns string cast).
     */
    public function testIncrementCounterWithIntegerValField(): void
    {
        // The server may return an unquoted integer for the val field on some code paths.
        $payload = '{"stream":"COUNTERS","seq":3,"val":7}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($payload), $payload),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $value = $client->jetStream()->incrementCounter('counters.visits', '+1')->await();

        self::assertSame('7', $value);
    }

    /**
     * Verifies parseCounterValue() throws when neither int nor string val is present
     * (missing val field).
     */
    public function testIncrementCounterWithMissingValFieldThrows(): void
    {
        $payload = '{"stream":"COUNTERS","seq":4}'; // no "val" key

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($payload), $payload),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Counter response did not include a value');

        $client->jetStream()->incrementCounter('counters.visits', '+1')->await();
    }

    /**
     * Verifies fetchBatch() throws a 408 JetStreamException when no messages arrive and no
     * terminal status is received (pure timeout path, empty messages, no status).
     */
    public function testFetchBatchThrowsTimeoutWhenNoMessagesAndNoTerminalStatus(): void
    {
        $transport = new FakeTransport(
            readQueue: [
                'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
                "PONG\r\n",
            ],
            blockWhenEmpty: true,
        );

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('No messages received within timeout');
        $this->expectExceptionCode(408);

        // expiresMs=1 causes the TimeoutCancellation to fire almost immediately with no messages.
        $client->jetStream()->fetchBatch('ORDERS', 'PROC', 1, 1)->await();
    }

    /**
     * Verifies ackSync() throws JetStreamException when replyTo is an empty string.
     */
    public function testAckSyncThrowsForEmptyReplySubject(): void
    {
        $client = $this->own(new NatsClient(new NatsOptions(), new FakeTransport()));

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('JetStream ACK requires a reply subject on the delivered message');

        $message = new NatsMessage('events.x', 1, '', 'body');
        $client->jetStream()->ackSync($message)->await();
    }

    /**
     * Verifies applyFilterSubjects() (via createConsumer) throws when filter_subjects is not an
     * array (the non-array branch of the array_key_exists guard).
     */
    public function testCreateConsumerRejectsNonArrayFilterSubjects(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('filter_subjects must be a non-empty array of subjects');

        try {
            // Passing a string instead of an array for filter_subjects.
            $client->jetStream()->createConsumer('ORDERS', 'PROC', null, ['filter_subjects' => 'orders.>'])->await();
        } finally {
            self::assertCount(2, $transport->writes);
        }
    }

    /**
     * Verifies applyFilterSubjects() (via createConsumer) throws when filter_subjects is an empty
     * array (the $subjects === [] branch).
     */
    public function testCreateConsumerRejectsEmptyArrayFilterSubjects(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('filter_subjects must be a non-empty array of subjects');

        try {
            $client->jetStream()->createConsumer('ORDERS', 'PROC', null, ['filter_subjects' => []])->await();
        } finally {
            self::assertCount(2, $transport->writes);
        }
    }

    /**
     * Verifies buildPullRequest() (via fetchBatch) throws when the pull group name is invalid
     * (group validation failure).
     */
    public function testFetchBatchRejectsInvalidPullGroupName(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Pull group must be 1..16 characters of [A-Za-z0-9-_/=]');

        try {
            // A group name with spaces is invalid.
            $client->jetStream()->fetchBatch('ORDERS', 'PROC', 1, 2500, ['group' => 'invalid group!'])->await();
        } finally {
            self::assertCount(2, $transport->writes);
        }
    }

    /**
     * Verifies assertValidPriorityConfig() (via createConsumer) throws when priority_groups is
     * an empty array.
     */
    public function testCreateConsumerRejectsEmptyPriorityGroups(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('priority_groups must be a non-empty array of group names');

        try {
            $client->jetStream()->createConsumer('ORDERS', 'PROC', null, ['priority_groups' => []])->await();
        } finally {
            self::assertCount(2, $transport->writes);
        }
    }

    /**
     * Verifies assertValidPriorityConfig() (via createConsumer) throws when a priority group name
     * contains invalid characters.
     */
    public function testCreateConsumerRejectsInvalidPriorityGroupName(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('priority_groups names must be 1..16 characters of [A-Za-z0-9-_/=]');

        try {
            // A group name with spaces is invalid.
            $client->jetStream()->createConsumer('ORDERS', 'PROC', null, ['priority_groups' => ['invalid name!']])->await();
        } finally {
            self::assertCount(2, $transport->writes);
        }
    }

    /**
     * Verifies directGetBatch() surfaces the CancelledException (as a JetStreamException) when the
     * wait-cancellation fires while processIncoming is blocked on an idle socket (blockWhenEmpty
     * path) before the batch completes.
     *
     * The method must NOT silently return a (here empty) prefix as if the batch were complete: the
     * deadline firing before any end-of-batch marker is an incomplete-result error (#121).
     */
    public function testDirectGetBatchThrowsWhenDeadlineFiresBeforeCompletion(): void
    {
        $transport = new FakeTransport(
            readQueue: [
                'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
                "PONG\r\n",
            ],
            blockWhenEmpty: true,
        );

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        // expiresMs=1 makes the TimeoutCancellation fire after ~1001 ms; the blocking transport
        // keeps processIncoming suspended so the cancellation is the only way out. The batch never
        // completed, so it surfaces as a JetStreamException rather than a silent empty result.
        $this->expectException(JetStreamException::class);
        $client->jetStream()->directGetBatch('ORDERS', ['batch' => 10], 1)->await();
    }

    /**
     * Verifies jsRequest() re-throws a non-"No responders" NatsException unchanged
     * when the underlying client->request() fails with a TimeoutException.
     *
     * Triggered via incrementCounter(), which calls jsRequest() directly.
     */
    public function testJsRequestRethrowsNonNoRespondersNatsException(): void
    {
        // blockWhenEmpty keeps processIncoming() suspended so the request's TimeoutCancellation
        // (requestTimeoutMs=1 ms) fires during the read, producing a TimeoutException.  That
        // exception is a NatsException whose message does NOT contain "No responders", so
        // jsRequest() re-throws it unchanged.
        $transport = new FakeTransport(
            readQueue: [
                'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
                "PONG\r\n",
            ],
            blockWhenEmpty: true,
        );

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1), $transport));
        $client->connect()->await();

        $this->expectException(TimeoutException::class);
        $this->expectExceptionMessage('Request timed out');

        // incrementCounter calls jsRequest() directly (without publishWithRetry), so any
        // NatsException that isn't "No responders" surfaces.
        $client->jetStream()->incrementCounter('counters.hits', '+1')->await();
    }

    /**
     * Verifies publishWithRetry() re-throws a JetStreamException when all configured
     * retry attempts are exhausted on transient 503 "no-responder" failures.
     *
     * The publish() path goes: publish() -> publishWithRetry() -> jsRequest() -> client->request().
     * A 503 HMSG status makes requestInternal() throw NatsException("No responders..."), which
     * jsRequest() converts to JetStreamException(503).  publishWithRetry() retries up to
     * $publishRetryAttempts times; on the final attempt ($attempt >= $attempts) it re-throws.
     */
    public function testPublishWithRetryRethrowsWhenRetriesExhausted(): void
    {
        $status = "NATS/1.0 503\r\n\r\n";

        // Two 503 frames: attempt 1 gets the first 503 (retried), attempt 2 gets the second 503
        // (attempt >= attempts=2 -> the retries-exhausted re-throw fires).
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            'HMSG _INBOX.a 1 ' . strlen($status) . ' ' . strlen($status) . "\r\n" . $status . "\r\n",
            'HMSG _INBOX.b 2 ' . strlen($status) . ' ' . strlen($status) . "\r\n" . $status . "\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        // publishRetryAttempts=2, publishRetryWaitMs=1 (tight loop so the test is fast).
        $js = new JetStreamContext($client, publishRetryAttempts: 2, publishRetryWaitMs: 1);

        $this->expectException(JetStreamException::class);
        $this->expectExceptionCode(503);
        $this->expectExceptionMessage('No JetStream responder');

        $js->publish('orders.created', '{"id":1}')->await();
    }

    /**
     * Verifies createStream() rejects a dotted stream name before any $JS.API write reaches the
     * wire: a '.' in the name would corrupt the API subject and hit the wrong endpoint (#131).
     */
    public function testCreateStreamRejectsDottedStreamNameBeforeDispatch(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Invalid stream name "bad.name"');

        try {
            $client->jetStream()->createStream('bad.name', ['s.*'])->await();
        } finally {
            // Only CONNECT and PING were written - the invalid name never produced a $JS.API PUB.
            self::assertCount(2, $transport->writes);
        }
    }

    /**
     * Verifies createConsumer() rejects a dotted consumer name before dispatch: the server would
     * route CONSUMER.CREATE.S.a.b as the filtered-create form (consumer "a", filter "b") (#131).
     */
    public function testCreateConsumerRejectsDottedConsumerName(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Invalid consumer name "a.b"');

        try {
            $client->jetStream()->createConsumer('ORDERS', 'a.b')->await();
        } finally {
            self::assertCount(2, $transport->writes);
        }
    }

    /**
     * Verifies getConsumer() rejects a dotted consumer name before dispatch: CONSUMER.INFO.S.a.b
     * hits no API route and would surface a misleading 503 "subject is not bound to a stream" (#131).
     */
    public function testGetConsumerRejectsDottedConsumerName(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Invalid consumer name "a.b"');

        try {
            $client->jetStream()->getConsumer('ORDERS', 'a.b')->await();
        } finally {
            self::assertCount(2, $transport->writes);
        }
    }

    /**
     * Verifies deleteConsumer() rejects a dotted consumer name before dispatch (#131).
     */
    public function testDeleteConsumerRejectsDottedConsumerName(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Invalid consumer name "a.b"');

        try {
            $client->jetStream()->deleteConsumer('ORDERS', 'a.b')->await();
        } finally {
            self::assertCount(2, $transport->writes);
        }
    }

    /**
     * Verifies directGetStreamMessage() rejects a dotted stream name before dispatch: the server
     * could route DIRECT.GET.FOO.BAR as DIRECT.GET.<stream>.<last_by_subject> and silently return
     * data from a SIBLING stream (#131).
     */
    public function testDirectGetStreamMessageRejectsDottedStreamName(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Invalid stream name "FOO.BAR"');

        try {
            $client->jetStream()->directGetStreamMessage('FOO.BAR', 1)->await();
        } finally {
            self::assertCount(2, $transport->writes);
        }
    }

    /**
     * Verifies an empty stream name is rejected before dispatch (#131).
     */
    public function testCreateStreamRejectsEmptyStreamName(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('must be non-empty');

        try {
            $client->jetStream()->createStream('', ['s.*'])->await();
        } finally {
            self::assertCount(2, $transport->writes);
        }
    }

    /**
     * Verifies a wildcard '*' stream name is rejected before dispatch (#131).
     */
    public function testGetStreamRejectsWildcardStreamName(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Invalid stream name "*"');

        try {
            $client->jetStream()->getStream('*')->await();
        } finally {
            self::assertCount(2, $transport->writes);
        }
    }

    /**
     * Verifies a valid name (letters, digits, '-' and '_') passes validation and produces the
     * expected $JS.API subject on the wire (#131).
     */
    public function testCreateStreamAcceptsValidNameWithHyphenAndUnderscore(): void
    {
        $streamPayload = '{"config":{"name":"ORDERS-2_prod","subjects":["orders.*"]}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($streamPayload), $streamPayload),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $created = $client->jetStream()->createStream('ORDERS-2_prod', ['orders.*'])->await();

        self::assertSame('ORDERS-2_prod', $created->name);
        self::assertStringContainsString('$JS.API.STREAM.CREATE.ORDERS-2_prod', $transport->writes[3]);
    }

    /**
     * #122(1): a recreate whose FIRST CONSUMER.CREATE reply is lost (here a -ERR raised as a
     * ConnectionException, NOT a definitive JetStream API rejection) can leave the just-created
     * ephemeral alive server-side while the retry adopts a DIFFERENT consumer. The library now
     * chooses each recreate consumer name CLIENT-SIDE, so it can best-effort-delete that orphan by
     * name even though it never saw its create reply. Asserts a DELETE for the first (orphaned)
     * attempt name reaches the wire and the adopted name is NOT deleted.
     */
    public function testSubscribeOrderedConsumerReapsOrphanFromLostCreateReply(): void
    {
        $createReply = static fn(string $name): string => json_encode([
            'stream_name' => 'EVENTS',
            'name' => $name,
            'config' => ['deliver_subject' => 'deliver.ord', 'ack_policy' => 'none'],
        ], JSON_THROW_ON_ERROR);
        $deleteReply = '{"success":true}';

        // Mux inbox (#118): replies echo on captured reply-tos; deliver1 is sid 2. The recreate deletes
        // ORD1, create attempt 1's reply is "lost" (the server drops the connection with a -ERR, raised as
        // ConnectionException once the client has reconnected), attempt 2 succeeds as ORD2, then the
        // orphaned attempt-1 name is best-effort-reaped (a second DELETE).
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->orderedConsumerServer(
            $transport,
            onCreate: [
                static fn(string $rt): array => [self::muxMsg($rt, $createReply('ORD1'))],
                // Attempt 1: a -ERR (ConnectionException) - the reply is lost, the consumer may exist.
                static fn(string $rt): array => self::serverDropsConnectionThenAcceptsReconnect(),
                // Attempt 2 succeeds as ORD2 and is adopted.
                static fn(string $rt): array => [self::muxMsg($rt, $createReply('ORD2'))],
            ],
            // The current ORD1 delete, then the best-effort reap of the orphaned attempt-1 name.
            onDelete: [
                static fn(string $rt): array => [self::muxMsg($rt, $deleteReply)],
                static fn(string $rt): array => [self::muxMsg($rt, $deleteReply)],
            ],
            deliverEpochs: [
                static fn(int $sid): array => [
                    // In-order msg1 (consumer seq 1, stream seq 1) -> expected next 2, lastStreamSeq 1.
                    "MSG deliver.ord $sid \$JS.ACK.EVENTS.ORD1.1.1.1.0.0 4\r\nmsg1\r\n",
                    // Gap (consumer seq 3) triggers recovery.
                    "MSG deliver.ord $sid \$JS.ACK.EVENTS.ORD1.3.4.3.0.0 4\r\nbad3\r\n",
                ],
            ],
        );

        $errors = [];
        $options = new NatsOptions(errorListener: static function (\Throwable $error) use (&$errors): void {
            $errors[] = $error;
        });

        $client = $this->own(new NatsClient($options, $transport));
        $client->connect()->await();

        $received = [];
        $client->jetStream()->subscribeOrderedConsumer('EVENTS', static function (NatsMessage $message) use (&$received): void {
            $received[] = $message->payload;
        }, 'events.>')->await();

        for ($i = 0; $i < 8; $i++) {
            $client->processIncoming()->await();
        }

        // Only the in-order message was delivered; the gap message was discarded; recovery succeeded
        // on the retry so nothing was reported as terminally dead.
        self::assertSame(['msg1'], $received);
        self::assertSame([], $errors);

        $written = implode('', $transport->writes);
        // Both recreate attempts carry a client-chosen name in the create config, so a lost-reply
        // orphan is deletable by name.
        preg_match_all('/"name":"(ord-[0-9a-f]+)"/', $written, $all);
        $attempted = $all[1];
        self::assertCount(2, $attempted, 'exactly two recreate create attempts, each with a client-chosen name');
        [$orphanName, $adoptedName] = $attempted;
        // The orphan (first attempt, reply lost) is best-effort-deleted by its client-chosen name ...
        self::assertStringContainsString('$JS.API.CONSUMER.DELETE.EVENTS.' . $orphanName, $written);
        // ... while the adopted (successful) consumer is NOT reaped.
        self::assertStringNotContainsString('$JS.API.CONSUMER.DELETE.EVENTS.' . $adoptedName, $written);
    }

    /**
     * #122(2), falsifiable core: after a recreate ROTATES the deliver inbox, an orphan's PLAIN idle
     * heartbeat arriving on the OLD (now unsubscribed) inbox must NOT drive a further recreate. The
     * client dropped its interest on that inbox, so neither the orphan's data nor its plain heartbeats
     * reach the tail-gap check. Before rotation, that plain heartbeat (attributable to no consumer by
     * subject) drove a spurious recreate storm - the exact defect #122 targets.
     */
    public function testSubscribeOrderedConsumerIgnoresOrphanHeartbeatOnRotatedOldInbox(): void
    {
        $createReply = static fn(string $name): string => json_encode([
            'stream_name' => 'EVENTS',
            'name' => $name,
            'config' => ['deliver_subject' => 'deliver.ord', 'ack_policy' => 'none'],
        ], JSON_THROW_ON_ERROR);
        $deleteReply = '{"success":true}';
        // A PLAIN idle heartbeat (no FC reply subject, no Nats-Consumer-Stalled) reporting the server
        // delivered up to consumer seq 9 - far ahead of anything the current consumer processed.
        $orphanHb = NatsHeaders::toWireBlock([
            'Status' => '100',
            'Description' => 'Idle Heartbeat',
            'Nats-Last-Consumer' => '9',
        ]);

        // Mux inbox (#118): CREATE/DELETE replies echo on captured reply-tos; deliver1 is sid 2. The
        // orphan's PLAIN idle heartbeat must arrive on the OLD inbox AFTER the recreate unsubscribes it,
        // so it rides the successful recreate create's reply (which precedes the sid-2 UNSUB) - it must
        // then be dropped: no tail-gap check, no second recreate.
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->orderedConsumerServer(
            $transport,
            onCreate: [
                static fn(string $rt): array => [self::muxMsg($rt, $createReply('ORD1'))],
                static fn(string $rt): array => [
                    self::muxMsg($rt, $createReply('ORD2')),
                    sprintf("HMSG deliver.ord 2 %d %d\r\n%s\r\n", strlen($orphanHb), strlen($orphanHb), $orphanHb),
                ],
            ],
            onDelete: [static fn(string $rt): array => [self::muxMsg($rt, $deleteReply)]],
            deliverEpochs: [
                static fn(int $sid): array => [
                    // In-order msg1 (consumer seq 1, stream seq 1) on the ORIGINAL inbox (sid 2).
                    "MSG deliver.ord $sid \$JS.ACK.EVENTS.ORD1.1.1.1.0.0 4\r\nmsg1\r\n",
                    // Data gap (consumer seq 3) -> the ONE legitimate recreate.
                    "MSG deliver.ord $sid \$JS.ACK.EVENTS.ORD1.3.4.3.0.0 4\r\nbad3\r\n",
                ],
            ],
        );

        $errors = [];
        $options = new NatsOptions(requestTimeoutMs: 50, errorListener: static function (\Throwable $error) use (&$errors): void {
            $errors[] = $error;
        });

        $client = $this->own(new NatsClient($options, $transport));
        $client->connect()->await();

        $received = [];
        $client->jetStream()->subscribeOrderedConsumer('EVENTS', static function (NatsMessage $message) use (&$received): void {
            $received[] = $message->payload;
        }, 'events.>')->await();

        for ($i = 0; $i < 8; $i++) {
            $client->processIncoming()->await();
        }

        self::assertSame(['msg1'], $received);
        self::assertSame([], $errors);

        $written = implode('', $transport->writes);
        // Exactly ONE recreate (the data gap): the orphan plain heartbeat on the old inbox added no
        // second DELETE and no third CREATE - the storm #122 removes.
        self::assertSame(1, substr_count($written, '$JS.API.CONSUMER.DELETE.EVENTS'), 'the orphan heartbeat on the old inbox must not delete any consumer');
        self::assertSame(2, substr_count($written, '$JS.API.CONSUMER.CREATE.EVENTS'), 'the orphan heartbeat on the old inbox must not recreate the consumer');
    }

    /**
     * #122(2): a recreate ROTATES the deliver inbox - it subscribes a FRESH inbox (a new sid), points
     * the new CONSUMER.CREATE at that fresh deliver subject, and UNSUBSCRIBES the previous inbox. This
     * is what makes an orphan on the old inbox unreachable (and lets its inactive_threshold reap it).
     */
    public function testSubscribeOrderedConsumerRotatesDeliverInboxAndUnsubscribesOld(): void
    {
        $createReply = static fn(string $name): string => json_encode([
            'stream_name' => 'EVENTS',
            'name' => $name,
            'config' => ['deliver_subject' => 'deliver.ord', 'ack_policy' => 'none'],
        ], JSON_THROW_ON_ERROR);
        $deleteReply = '{"success":true}';

        // Mux inbox (#118): CREATE/DELETE replies echo on captured reply-tos; deliveries ride the
        // deliver SUB sid. deliver1 is sid 2 (mux is sid 1), so the rotation still UNSUBs sid 2.
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->orderedConsumerServer(
            $transport,
            onCreate: [
                static fn(string $rt): array => [self::muxMsg($rt, $createReply('ORD1'))],
                static fn(string $rt): array => [self::muxMsg($rt, $createReply('ORD2'))],
            ],
            onDelete: [static fn(string $rt): array => [self::muxMsg($rt, $deleteReply)]],
            deliverEpochs: [
                static fn(int $sid): array => [
                    "MSG deliver.ord $sid \$JS.ACK.EVENTS.ORD1.1.1.1.0.0 4\r\nmsg1\r\n",
                    // Data gap -> recreate.
                    "MSG deliver.ord $sid \$JS.ACK.EVENTS.ORD1.3.4.3.0.0 4\r\nbad3\r\n",
                ],
            ],
        );

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $client->jetStream()->subscribeOrderedConsumer('EVENTS', static function (NatsMessage $message): void {}, 'events.>')->await();

        for ($i = 0; $i < 6; $i++) {
            $client->processIncoming()->await();
        }

        $written = implode('', $transport->writes);
        // The original deliver subscription (sid 2) is unsubscribed on rotation.
        self::assertStringContainsString("UNSUB 2\r\n", $written);
        // Two DISTINCT deliver inboxes were subscribed (the initial + the rotated one).
        preg_match_all('/SUB (_INBOX\.JS\.ORD\.\S+) \d+\r\n/', $written, $subs);
        self::assertCount(2, $subs[1], 'a recreate must subscribe a fresh deliver inbox');
        self::assertNotSame($subs[1][0], $subs[1][1], 'the rotated deliver inbox must differ from the original');
        // The recreate CONSUMER.CREATE points at the ROTATED deliver subject, not the original.
        preg_match_all('/"deliver_subject":"(_INBOX\.JS\.ORD\.[^"]+)"/', $written, $delivers);
        self::assertCount(2, $delivers[1], 'both creates carry a rotated deliver_subject');
        self::assertNotSame($delivers[1][0], $delivers[1][1], 'the recreate must point CONSUMER.CREATE at the rotated deliver subject');
    }

    /**
     * #122(3): on a TERMINAL recreate failure (all attempts exhausted) the ordered subscription is
     * torn down (the deliver sid is unsubscribed) so "dead" is actually dead - the deliver inbox
     * stops receiving traffic - rather than lingering to receive filtered orphan/stale frames.
     */
    public function testSubscribeOrderedConsumerTearsDownSubscriptionOnTerminalRecreateFailure(): void
    {
        $createReply = json_encode([
            'stream_name' => 'EVENTS',
            'name' => 'ORD1',
            'config' => ['deliver_subject' => 'deliver.ord', 'ack_policy' => 'none'],
        ], JSON_THROW_ON_ERROR);
        $deleteReply = '{"success":true}';
        $createError = '{"error":{"code":404,"description":"stream not found"}}';

        // Mux inbox (#118): initial create OK, every recreate create fails (terminal). Replies echo on
        // captured reply-tos; deliver1 is sid 2. The late "tail" frame must arrive AFTER the terminal
        // teardown unsubscribes sid 2, so it rides the LAST failing create's reply (post-teardown drop).
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->orderedConsumerServer(
            $transport,
            onCreate: [
                static fn(string $rt): array => [self::muxMsg($rt, (string) $createReply)],
                static fn(string $rt): array => [self::muxMsg($rt, $createError)],
                static fn(string $rt): array => [self::muxMsg($rt, $createError)],
                static fn(string $rt): array => [
                    self::muxMsg($rt, $createError),
                    "MSG deliver.ord 2 \$JS.ACK.EVENTS.ORD1.2.2.2.0.0 4\r\ntail\r\n",
                ],
            ],
            onDelete: [static fn(string $rt): array => [self::muxMsg($rt, $deleteReply)]],
            deliverEpochs: [
                static fn(int $sid): array => [
                    "MSG deliver.ord $sid \$JS.ACK.EVENTS.ORD1.1.1.1.0.0 4\r\nmsg1\r\n",
                    // Gap triggers recovery.
                    "MSG deliver.ord $sid \$JS.ACK.EVENTS.ORD1.3.4.3.0.0 4\r\nbad3\r\n",
                ],
            ],
        );

        $errors = [];
        $options = new NatsOptions(errorListener: static function (\Throwable $error) use (&$errors): void {
            $errors[] = $error;
        });

        $client = $this->own(new NatsClient($options, $transport));
        $client->connect()->await();

        $received = [];
        $client->jetStream()->subscribeOrderedConsumer('EVENTS', static function (NatsMessage $message) use (&$received): void {
            $received[] = $message->payload;
        }, 'events.>')->await();

        for ($i = 0; $i < 10; $i++) {
            $client->processIncoming()->await();
        }

        // The terminal failure was surfaced, and the deliver subscription (sid 2) was unsubscribed.
        self::assertCount(1, $errors);
        self::assertStringContainsString('after 3 attempts', $errors[0]->getMessage());
        self::assertStringContainsString("UNSUB 2\r\n", implode('', $transport->writes));
        // The late frame arriving after teardown is not delivered to the handler.
        self::assertSame(['msg1'], $received);
    }

    /**
     * #121: a non-100 status control frame (409/408/503) on a push deliver subject is a JetStream
     * control/error frame, never user data. It must be intercepted and NOT forwarded to the user
     * handler as if it were a message payload.
     */
    public function testSubscribeEphemeralPushConsumerDropsNon100StatusFrames(): void
    {
        $createReply = '{"stream_name":"ORDERS","name":"EPH","config":{"deliver_subject":"deliver.eph","ack_policy":"none"}}';
        $status = static fn(string $code, string $desc): string => NatsHeaders::toWireBlock([
            'Status' => $code,
            'Description' => $desc,
        ]);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        // CREATE reply via the mux inbox (#118); the status frames (sid 2) arrive after the deliver SUB.
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createReply), $createReply),
        ]);
        $statusFrames = [];
        foreach ([['409', 'Consumer Deleted'], ['503', 'No Responders'], ['408', 'Request Timeout']] as [$code, $desc]) {
            $block = $status($code, $desc);
            $statusFrames[] = sprintf("HMSG deliver.eph 2 %d %d\r\n%s\r\n", strlen($block), strlen($block), $block);
        }
        $transport->enqueueOnWriteContaining['SUB deliver.eph '] = $statusFrames;

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $received = [];
        $client->jetStream()->subscribeEphemeralPushConsumer(
            'ORDERS',
            static function (NatsMessage $message) use (&$received): void {
                $received[] = $message->payload;
            },
            'deliver.eph',
        )->await();

        for ($i = 0; $i < 5; $i++) {
            $client->processIncoming()->await();
        }

        // None of the status control frames were delivered to the user handler as data.
        self::assertSame([], $received);
    }

    /**
     * #121: a CALLER-OWNED push consumer (subscribeEphemeralPushConsumer / subscribePushConsumer) that
     * receives a TERMINAL (4xx/5xx) status frame surfaces it through the error listener as a
     * descriptive JetStreamException instead of silently dropping it - the library cannot recreate a
     * consumer whose lifecycle it does not own, so the drop is made observable. A status-100 heartbeat
     * stays intercepted-and-silent (not surfaced).
     */
    public function testCallerOwnedPushConsumerSurfacesTerminalStatusViaErrorListener(): void
    {
        $createReply = '{"stream_name":"ORDERS","name":"EPH","config":{"deliver_subject":"deliver.eph","ack_policy":"none"}}';
        $hb = NatsHeaders::toWireBlock(['Status' => '100', 'Description' => 'Idle Heartbeat']);
        $terminal = NatsHeaders::toWireBlock(['Status' => '409', 'Description' => 'Consumer Deleted']);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        // CREATE reply via the mux inbox (#118); the status frames (sid 2) arrive after the deliver SUB.
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createReply), $createReply),
        ]);
        $transport->enqueueOnWriteContaining['SUB deliver.eph '] = [
            // A status-100 idle heartbeat: intercepted and NOT surfaced.
            sprintf("HMSG deliver.eph 2 %d %d\r\n%s\r\n", strlen($hb), strlen($hb), $hb),
            // A terminal 409 Consumer Deleted: intercepted AND surfaced via the error listener.
            sprintf("HMSG deliver.eph 2 %d %d\r\n%s\r\n", strlen($terminal), strlen($terminal), $terminal),
        ];

        $errors = [];
        $options = new NatsOptions(errorListener: static function (\Throwable $e) use (&$errors): void {
            $errors[] = $e;
        });
        $client = $this->own(new NatsClient($options, $transport));
        $client->connect()->await();

        $received = [];
        $client->jetStream()->subscribeEphemeralPushConsumer(
            'ORDERS',
            static function (NatsMessage $message) use (&$received): void {
                $received[] = $message->payload;
            },
            'deliver.eph',
        )->await();

        for ($i = 0; $i < 5; $i++) {
            $client->processIncoming()->await();
        }

        // Neither control frame reached the handler as data.
        self::assertSame([], $received);
        // Exactly the terminal 409 was surfaced; the status-100 heartbeat was not.
        self::assertCount(1, $errors);
        self::assertInstanceOf(JetStreamException::class, $errors[0]);
        self::assertSame(409, $errors[0]->getCode());
        self::assertStringContainsString('terminal status 409', $errors[0]->getMessage());
        self::assertStringContainsString('Consumer Deleted', $errors[0]->getMessage());
    }

    /**
     * #121 (mutation-hardening): the DURABLE caller-owned push path (subscribePushConsumer) must surface a
     * terminal status through the error listener exactly like the ephemeral path above. This pins the
     * still-uncovered corners of that path/helper: the durable subscribe callback surfacing at all
     * (surfaceCallerOwnedPushStatus reached with the REAL control headers, not [] - kills the durable
     * Coalesce/MethodCallRemoval), and the `status < 400` boundary at EXACTLY 400 (a 409 does not
     * distinguish `<` from `<=`). The ephemeral test above uses 409 on the ephemeral path, so neither is
     * exercised. (The Description's own trim() in surfaceCallerOwnedPushStatus is a no-op - NatsHeaders
     * already trims every parsed header value - so it is an equivalent mutant, not pinned here.)
     */
    public function testDurableCallerOwnedPushConsumerSurfacesStatus400(): void
    {
        $createReply = '{"stream_name":"ORDERS","name":"DUR","config":{"deliver_subject":"deliver.dur","ack_policy":"none"}}';
        // Status EXACTLY 400 - the `< 400` boundary that a 409 (used by the ephemeral test) cannot pin.
        $terminal = NatsHeaders::toWireBlock(['Status' => '400', 'Description' => 'Bad Request']);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createReply), $createReply),
        ]);
        $transport->enqueueOnWriteContaining['SUB deliver.dur '] = [
            sprintf("HMSG deliver.dur 2 %d %d\r\n%s\r\n", strlen($terminal), strlen($terminal), $terminal),
        ];

        $errors = [];
        $options = new NatsOptions(errorListener: static function (\Throwable $e) use (&$errors): void {
            $errors[] = $e;
        });
        $client = $this->own(new NatsClient($options, $transport));
        $client->connect()->await();

        $received = [];
        $client->jetStream()->subscribePushConsumer(
            'ORDERS',
            'DUR',
            static function (NatsMessage $message) use (&$received): void {
                $received[] = $message->payload;
            },
            'deliver.dur',
        )->await();

        for ($i = 0; $i < 5; $i++) {
            $client->processIncoming()->await();
        }

        // The status frame was intercepted (not delivered as data) and surfaced via the error listener.
        self::assertSame([], $received);
        self::assertCount(1, $errors);
        self::assertInstanceOf(JetStreamException::class, $errors[0]);
        self::assertSame(400, $errors[0]->getCode());
        // The terminal-status wording is the #121 operator signal for a caller-owned consumer: pin
        // the FULL message - consumer, stream, status + description, and the resubscribe remedy.
        self::assertSame(
            'Push consumer "DUR" on stream "ORDERS" received a terminal status 400 (Bad Request); delivery has stopped '
            . 'and the library cannot recreate a caller-owned consumer - resubscribe or recreate it',
            $errors[0]->getMessage(),
        );
    }

    /**
     * #121: a JetStream publish ack that carries neither an `error` nor a `stream` is invalid
     * (nats.go rejects an empty-stream ack). It must throw rather than be accepted as a bogus
     * PubAck('', 0) success.
     */
    public function testPublishRejectsAckWithoutStream(): void
    {
        // A JSON ack with no `error` and no `stream`.
        $ackPayload = '{"duplicate":false}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($ackPayload), $ackPayload),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('stream');

        $client->jetStream()->publish('orders.created', '{"id":1}')->await();
    }

    /**
     * #121: directGetBatch() must NOT silently return a truncated prefix when the deadline fires
     * before the batch completes (no 204 EOB and no Nats-Num-Pending: 0). It has an explicit
     * completion signal, so a timeout before completion is an error.
     */
    public function testDirectGetBatchThrowsOnTimeoutBeforeCompletion(): void
    {
        $h1 = "NATS/1.0\r\nNats-Stream: ORDERS\r\nNats-Subject: orders.a\r\nNats-Sequence: 5\r\nNats-Num-Pending: 3\r\n\r\n";
        $b1 = 'aaa';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
            // One data message, then NO end-of-batch marker (204 / Num-Pending:0) - the batch never
            // completes and the wait deadline fires.
            sprintf("HMSG _INBOX.JS.DGET.x 1 %d %d\r\n%s%s\r\n", strlen($h1), strlen($h1) + strlen($b1), $h1, $b1),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        try {
            // expiresMs=100 -> internal deadline ~1.1s; the incomplete batch surfaces as an error.
            $client->jetStream()->directGetBatch('ORDERS', ['batch' => 10], 100)->await();
            self::fail('an incomplete batch must surface as a stall error, not a truncated success');
        } catch (JetStreamException $e) {
            // The stall wording is the operator's #121 signal: pin the FULL message - stream name,
            // stall window in ms (expires + 1000ms slack), and how much arrived before the stall.
            self::assertSame(
                'Direct Get batch for stream "ORDERS" stalled: no progress for 1100 ms '
                . '(received 1 message(s), no end-of-batch marker)',
                $e->getMessage(),
            );
        }
    }

    /**
     * A connected client over a FakeTransport seeded only with INFO + PONG, so the two handshake
     * writes (CONNECT, PING) are the sole entries in $transport->writes until a request dispatches
     * one more frame. The name-validation regressions below assert count stays at 2, proving an
     * invalid stream/consumer name is rejected before any $JS.API PUB reaches the wire.
     *
     * @return array{NatsClient, FakeTransport}
     */
    private function connectedForNameGuard(): array
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        return [$client, $transport];
    }

    /**
     * Verifies updateStream() rejects a dotted stream name before dispatch: the '.' would corrupt
     * the $JS.API.STREAM.UPDATE subject and hit the wrong endpoint (#131).
     */
    public function testUpdateStreamRejectsDottedStreamName(): void
    {
        [$client, $transport] = $this->connectedForNameGuard();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Invalid stream name "bad.name"');

        try {
            $client->jetStream()->updateStream('bad.name', ['max_msgs' => 1])->await();
        } finally {
            self::assertCount(2, $transport->writes);
        }
    }

    /**
     * Verifies addStream() rejects a StreamConfiguration whose name is dotted before dispatch (#131).
     */
    public function testAddStreamRejectsDottedStreamName(): void
    {
        [$client, $transport] = $this->connectedForNameGuard();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Invalid stream name "bad.name"');

        try {
            $client->jetStream()->addStream(StreamConfiguration::create('bad.name')->subjects('s.*'))->await();
        } finally {
            self::assertCount(2, $transport->writes);
        }
    }

    /**
     * Verifies deleteStream() rejects a dotted stream name before dispatch (#131).
     */
    public function testDeleteStreamRejectsDottedStreamName(): void
    {
        [$client, $transport] = $this->connectedForNameGuard();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Invalid stream name "bad.name"');

        try {
            $client->jetStream()->deleteStream('bad.name')->await();
        } finally {
            self::assertCount(2, $transport->writes);
        }
    }

    /**
     * Verifies purgeStream() rejects a dotted stream name before dispatch (#131).
     */
    public function testPurgeStreamRejectsDottedStreamName(): void
    {
        [$client, $transport] = $this->connectedForNameGuard();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Invalid stream name "bad.name"');

        try {
            $client->jetStream()->purgeStream('bad.name')->await();
        } finally {
            self::assertCount(2, $transport->writes);
        }
    }

    /**
     * Verifies listConsumers() rejects a dotted stream name before dispatch (#131).
     */
    public function testListConsumersRejectsDottedStreamName(): void
    {
        [$client, $transport] = $this->connectedForNameGuard();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Invalid stream name "bad.name"');

        try {
            $client->jetStream()->listConsumers('bad.name')->await();
        } finally {
            self::assertCount(2, $transport->writes);
        }
    }

    /**
     * Verifies consumerNames() rejects a dotted stream name before dispatch (#131).
     */
    public function testConsumerNamesRejectsDottedStreamName(): void
    {
        [$client, $transport] = $this->connectedForNameGuard();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Invalid stream name "bad.name"');

        try {
            $client->jetStream()->consumerNames('bad.name')->await();
        } finally {
            self::assertCount(2, $transport->writes);
        }
    }

    /**
     * Verifies getStreamMessage() rejects a dotted stream name before dispatch (#131).
     */
    public function testGetStreamMessageRejectsDottedStreamName(): void
    {
        [$client, $transport] = $this->connectedForNameGuard();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Invalid stream name "bad.name"');

        try {
            $client->jetStream()->getStreamMessage('bad.name', 1)->await();
        } finally {
            self::assertCount(2, $transport->writes);
        }
    }

    /**
     * Verifies getLastMessageForSubject() rejects a dotted stream name before dispatch (#131).
     */
    public function testGetLastMessageForSubjectRejectsDottedStreamName(): void
    {
        [$client, $transport] = $this->connectedForNameGuard();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Invalid stream name "bad.name"');

        try {
            $client->jetStream()->getLastMessageForSubject('bad.name', 'orders.created')->await();
        } finally {
            self::assertCount(2, $transport->writes);
        }
    }

    /**
     * Verifies getNextMessageForSubject() rejects a dotted stream name before dispatch (#131, #15).
     */
    public function testGetNextMessageForSubjectRejectsDottedStreamName(): void
    {
        [$client, $transport] = $this->connectedForNameGuard();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Invalid stream name "bad.name"');

        try {
            $client->jetStream()->getNextMessageForSubject('bad.name', 'orders.created')->await();
        } finally {
            self::assertCount(2, $transport->writes);
        }
    }

    /**
     * Verifies deleteMessage() rejects a dotted stream name before dispatch (#131).
     */
    public function testDeleteMessageRejectsDottedStreamName(): void
    {
        [$client, $transport] = $this->connectedForNameGuard();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Invalid stream name "bad.name"');

        try {
            $client->jetStream()->deleteMessage('bad.name', 1)->await();
        } finally {
            self::assertCount(2, $transport->writes);
        }
    }

    /**
     * Verifies directGetLastMessageForSubject() rejects a dotted stream name before dispatch (#131).
     */
    public function testDirectGetLastMessageForSubjectRejectsDottedStreamName(): void
    {
        [$client, $transport] = $this->connectedForNameGuard();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Invalid stream name "bad.name"');

        try {
            $client->jetStream()->directGetLastMessageForSubject('bad.name', 'orders.created')->await();
        } finally {
            self::assertCount(2, $transport->writes);
        }
    }

    /**
     * Verifies directGetBatch() rejects a dotted stream name before dispatch (#131).
     */
    public function testDirectGetBatchRejectsDottedStreamName(): void
    {
        [$client, $transport] = $this->connectedForNameGuard();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Invalid stream name "bad.name"');

        try {
            $client->jetStream()->directGetBatch('bad.name', ['batch' => 1])->await();
        } finally {
            self::assertCount(2, $transport->writes);
        }
    }

    /**
     * Verifies createConsumer() rejects a dotted STREAM name before dispatch (the consumer-name
     * guard is covered separately); a '.' in the stream corrupts the CONSUMER.CREATE subject (#131).
     */
    public function testCreateConsumerRejectsDottedStreamName(): void
    {
        [$client, $transport] = $this->connectedForNameGuard();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Invalid stream name "bad.name"');

        try {
            $client->jetStream()->createConsumer('bad.name', 'durable')->await();
        } finally {
            self::assertCount(2, $transport->writes);
        }
    }

    /**
     * Verifies createEphemeralConsumer() rejects a dotted stream name before dispatch (#131).
     */
    public function testCreateEphemeralConsumerRejectsDottedStreamName(): void
    {
        [$client, $transport] = $this->connectedForNameGuard();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Invalid stream name "bad.name"');

        try {
            $client->jetStream()->createEphemeralConsumer('bad.name')->await();
        } finally {
            self::assertCount(2, $transport->writes);
        }
    }

    /**
     * Verifies getConsumer() rejects a dotted STREAM name before dispatch (its consumer-name guard
     * is covered by testGetConsumerRejectsDottedConsumerName); CONSUMER.INFO.bad.name misroutes (#131).
     */
    public function testGetConsumerRejectsDottedStreamName(): void
    {
        [$client, $transport] = $this->connectedForNameGuard();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Invalid stream name "bad.name"');

        try {
            $client->jetStream()->getConsumer('bad.name', 'durable')->await();
        } finally {
            self::assertCount(2, $transport->writes);
        }
    }

    /**
     * Verifies pullConsumer() rejects a dotted STREAM name synchronously, before building the
     * iterator - a '.' in the stream would misroute the consumer's pull requests (#131).
     */
    public function testPullConsumerRejectsDottedStreamName(): void
    {
        [$client, $transport] = $this->connectedForNameGuard();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Invalid stream name "bad.name"');

        try {
            $client->jetStream()->pullConsumer('bad.name', 'durable');
        } finally {
            self::assertCount(2, $transport->writes);
        }
    }

    /**
     * Verifies pullConsumer() rejects a dotted CONSUMER name synchronously (valid stream), guarding
     * the second name check independently of the stream guard (#131).
     */
    public function testPullConsumerRejectsDottedConsumerName(): void
    {
        [$client, $transport] = $this->connectedForNameGuard();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Invalid consumer name "a.b"');

        try {
            $client->jetStream()->pullConsumer('ORDERS', 'a.b');
        } finally {
            self::assertCount(2, $transport->writes);
        }
    }

    /**
     * Verifies addConsumer() rejects a dotted CONSUMER name (from the config) before dispatch, with
     * a valid stream so the stream guard passes and the consumer guard is exercised in isolation (#131).
     */
    public function testAddConsumerRejectsDottedConsumerName(): void
    {
        [$client, $transport] = $this->connectedForNameGuard();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Invalid consumer name "a.b"');

        try {
            $client->jetStream()->addConsumer('ORDERS', ConsumerConfiguration::create()->durable('a.b'))->await();
        } finally {
            self::assertCount(2, $transport->writes);
        }
    }

    /**
     * Verifies createPushConsumer() rejects a dotted CONSUMER name before dispatch (valid stream) (#131).
     */
    public function testCreatePushConsumerRejectsDottedConsumerName(): void
    {
        [$client, $transport] = $this->connectedForNameGuard();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Invalid consumer name "a.b"');

        try {
            $client->jetStream()->createPushConsumer('ORDERS', 'a.b', 'deliver.here')->await();
        } finally {
            self::assertCount(2, $transport->writes);
        }
    }

    /**
     * Verifies pauseConsumer() rejects a dotted CONSUMER name before dispatch (valid stream) (#131).
     */
    public function testPauseConsumerRejectsDottedConsumerName(): void
    {
        [$client, $transport] = $this->connectedForNameGuard();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Invalid consumer name "a.b"');

        try {
            $client->jetStream()->pauseConsumer('ORDERS', 'a.b', '2030-01-01T00:00:00Z')->await();
        } finally {
            self::assertCount(2, $transport->writes);
        }
    }

    /**
     * Verifies resumeConsumer() rejects a dotted CONSUMER name before dispatch (valid stream) (#131).
     */
    public function testResumeConsumerRejectsDottedConsumerName(): void
    {
        [$client, $transport] = $this->connectedForNameGuard();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Invalid consumer name "a.b"');

        try {
            $client->jetStream()->resumeConsumer('ORDERS', 'a.b')->await();
        } finally {
            self::assertCount(2, $transport->writes);
        }
    }

    /**
     * Verifies unpinConsumer() rejects a dotted CONSUMER name before dispatch (valid stream); the
     * consumer guard fires ahead of the empty-group check (#131).
     */
    public function testUnpinConsumerRejectsDottedConsumerName(): void
    {
        [$client, $transport] = $this->connectedForNameGuard();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Invalid consumer name "a.b"');

        try {
            $client->jetStream()->unpinConsumer('ORDERS', 'a.b', 'group1')->await();
        } finally {
            self::assertCount(2, $transport->writes);
        }
    }

    /**
     * Verifies fetchBatch() rejects a dotted CONSUMER name before dispatch (valid stream) (#131).
     */
    public function testFetchBatchRejectsDottedConsumerName(): void
    {
        [$client, $transport] = $this->connectedForNameGuard();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Invalid consumer name "a.b"');

        try {
            $client->jetStream()->fetchBatch('ORDERS', 'a.b', 1)->await();
        } finally {
            self::assertCount(2, $transport->writes);
        }
    }

    /**
     * directGet() maps ONLY the no-responders NatsException to the catchable "Direct Get is
     * unavailable" 503; every OTHER NatsException must pass through UNCHANGED. Here a silent
     * responder times the request out: the caller must see the raw TimeoutException (a transient
     * transport condition, retryable) - not a 503 that would misdirect it to the leader-path
     * fallback for a stream whose allow_direct is actually fine.
     */
    public function testDirectGetRethrowsNonNoRespondersNatsExceptionUnchanged(): void
    {
        $transport = new FakeTransport(
            readQueue: [
                'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
                "PONG\r\n",
            ],
            blockWhenEmpty: true,
        );

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 100, pingIntervalSeconds: 0), $transport));
        $client->connect()->await();

        try {
            $client->jetStream()->directGetLastMessageForSubject('ORDERS', 'orders.1')->await();
            self::fail('a silent Direct Get responder must time the request out');
        } catch (\Throwable $e) {
            self::assertInstanceOf(TimeoutException::class, $e, 'a non-no-responders NatsException must not be re-wrapped');
            self::assertStringContainsString('Request timed out', $e->getMessage());
        }
    }

    /**
     * chunkExactSubjectsForBatch() documented degenerate case: when max_payload is smaller than the
     * batched Direct Get request envelope, the payload budget clamps to its floor, every subject
     * occupies its own chunk, and the resulting oversized request is rejected LOUDLY by publish()'s
     * max_payload guard - a clear failure instead of a silent hang, an infinite split loop, or
     * dropped subjects. The reply inbox subscribed for the failed chunk must still be released.
     */
    public function testDirectGetLastForSubjectsFailsLoudlyWhenMaxPayloadIsBelowTheBatchEnvelope(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":16,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        try {
            $client->jetStream()->directGetLastForSubjects('ORDERS', ['orders.a', 'orders.b'])->await();
            self::fail('an unsendable single-subject chunk must be rejected by the max_payload guard');
        } catch (\IDCT\NATS\Exception\ProtocolException $e) {
            self::assertStringContainsString('exceeds server max_payload of 16', $e->getMessage());
        }

        // The failed chunk's reply inbox (the first SUB, sid 1 - no mux inbox exists because
        // Direct Get batches publish rather than request()) was released on the failure path.
        self::assertStringContainsString("UNSUB 1\r\n", implode('', $transport->writes));
    }

    /**
     * subscribeEphemeralPushConsumer()'s onConsumerCreated hook (#99): invoked with the CREATE
     * response's parsed ConsumerInfo BEFORE the deliver subscription is established, so a caller
     * can inspect num_pending and arm an end-of-initial-data signal for a consumer that starts
     * with nothing pending.
     */
    public function testSubscribeEphemeralPushConsumerInvokesOnConsumerCreatedBeforeSubscribing(): void
    {
        $createReply = '{"stream_name":"ORDERS","name":"E7","config":{"deliver_subject":"deliver.eph","ack_policy":"none"},"num_pending":0}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createReply), $createReply),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $hookName = '';
        $hookNumPending = null;
        $deliverSubsAtHook = -1;
        $sid = $client->jetStream()->subscribeEphemeralPushConsumer(
            'ORDERS',
            static function (NatsMessage $message): void {},
            deliverSubject: 'deliver.eph',
            onConsumerCreated: static function (\IDCT\NATS\JetStream\Models\ConsumerInfo $info) use ($transport, &$hookName, &$hookNumPending, &$deliverSubsAtHook): void {
                $hookName = $info->name;
                $hookNumPending = $info->raw['num_pending'] ?? null;
                $deliverSubsAtHook = count(array_filter(
                    $transport->writes,
                    static fn(string $w): bool => str_starts_with($w, 'SUB deliver.eph'),
                ));
            },
        )->await();

        self::assertSame('E7', $hookName, 'the hook must receive the created consumer');
        self::assertSame(0, $hookNumPending, 'num_pending must be inspectable from the create response');
        self::assertSame(0, $deliverSubsAtHook, 'the hook runs BEFORE the deliver subscription is established');
        // The subscription is then established normally.
        self::assertStringContainsString('SUB deliver.eph ' . $sid, implode('', $transport->writes));
    }

    /**
     * A THROWING onConsumerCreated hook on an ordered consumer must not abort the already-created
     * consumer's setup: the hook error is contained and surfaced through the error listener, and
     * the subscription still goes live and delivers.
     */
    public function testSubscribeOrderedConsumerContainsThrowingOnConsumerCreatedHook(): void
    {
        $createReply = '{"stream_name":"EVENTS","name":"ORD1","config":{"deliver_subject":"deliver.ord","ack_policy":"none"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createReply), $createReply),
        ]);
        // The deliver inbox is sid 2 (mux is sid 1); the delivery arrives once the SUB exists.
        $transport->enqueueOnWriteContaining['SUB _INBOX.JS.ORD'] = [
            "MSG _INBOX.JS.ORD.x 2 \$JS.ACK.EVENTS.ORD1.1.1.1.0.0 5\r\nhello\r\n",
        ];

        $errors = [];
        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000, errorListener: static function (\Throwable $e) use (&$errors): void {
            $errors[] = $e;
        }), $transport));
        $client->connect()->await();

        $received = [];
        $client->jetStream()->subscribeOrderedConsumer(
            'EVENTS',
            static function (NatsMessage $message) use (&$received): void {
                $received[] = $message->payload;
            },
            onConsumerCreated: static function (\IDCT\NATS\JetStream\Models\ConsumerInfo $info): void {
                throw new \RuntimeException('consumer-created hook boom');
            },
        )->await();

        $client->processIncoming()->await();

        self::assertSame(['hello'], $received, 'a throwing hook must not abort the consumer setup');
        $hookErrors = array_values(array_filter(
            $errors,
            static fn(\Throwable $e): bool => str_contains($e->getMessage(), 'consumer-created hook boom'),
        ));
        self::assertCount(1, $hookErrors, 'the hook error must be surfaced through the error listener');
    }

    /**
     * Re-entrancy guard of the recreate closure (#113): a SECOND gap trigger dispatched while a
     * recreate is already in flight (here: an out-of-order frame read during the recreate's own
     * CONSUMER.DELETE await) must no-op. The in-flight recreate already resumes from
     * lastStreamSeq+1, so a nested recreate would only orphan an ephemeral: exactly ONE
     * DELETE+CREATE pair may reach the wire for the whole episode, and the replay must still be
     * delivered.
     */
    public function testSubscribeOrderedConsumerCoalescesGapTriggerDuringInFlightRecreate(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);

        $dataFrame = static fn(int $sid, string $consumer, int $delivered, int $sseq, int $cseq, string $body): string => sprintf(
            "MSG deliver.ord %d %s %d\r\n%s\r\n",
            $sid,
            sprintf('$JS.ACK.EVENTS.%s.%d.%d.%d.0.0', $consumer, $delivered, $sseq, $cseq),
            strlen($body),
            $body,
        );
        $createReply = static fn(string $name): string => json_encode([
            'stream_name' => 'EVENTS',
            'name' => $name,
            'config' => ['deliver_subject' => 'deliver.ord', 'ack_policy' => 'none'],
        ], JSON_THROW_ON_ERROR);

        $createSeen = 0;
        $transport->onWrite = static function (string $bytes) use (&$createSeen, $dataFrame, $createReply): array {
            $replyTo = self::requestReplyTo($bytes);
            if (str_contains($bytes, '$JS.API.CONSUMER.DELETE.')) {
                // The second gap frame (bad4, still from ORD1 on the OLD inbox sid 2) rides AHEAD
                // of the DELETE reply, so it is dispatched during the in-flight recreate's own
                // delete await - the re-entrant $recreate() call this test pins as a no-op.
                return [
                    $dataFrame(2, 'ORD1', 4, 5, 4, 'bad4'),
                    self::muxMsg($replyTo, '{"success":true}'),
                ];
            }
            if (str_contains($bytes, '$JS.API.STREAM.INFO.')) {
                return [self::noStreamLookup($replyTo)];
            }
            if (!str_contains($bytes, '$JS.API.CONSUMER.CREATE.')) {
                return [];
            }

            preg_match('/"name":"([^"]+)"/', $bytes, $m);
            $name = $m[1] ?? 'ORD1';
            $createSeen++;

            if ($createSeen === 1) {
                // Initial create (server-assigned name ORD1), then msg1 in order and bad3 exposing
                // the FIRST gap (cseq 3) which starts the recreate.
                return [
                    self::muxMsg($replyTo, $createReply('ORD1')),
                    $dataFrame(2, 'ORD1', 1, 1, 1, 'msg1'),
                    $dataFrame(2, 'ORD1', 3, 4, 3, 'bad3'),
                ];
            }

            // The (single) recreate create: replay msg2 on the rotated inbox (sid 3).
            return [
                $dataFrame(3, $name, 1, 2, 1, 'msg2'),
                self::muxMsg($replyTo, $createReply($name)),
            ];
        };

        $errors = [];
        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000, errorListener: static function (\Throwable $e) use (&$errors): void {
            $errors[] = $e;
        }), $transport));
        $client->connect()->await();

        $received = [];
        $client->jetStream()->subscribeOrderedConsumer('EVENTS', static function (NatsMessage $message) use (&$received): void {
            $received[] = $message->payload;
        }, 'events.>')->await();

        for ($i = 0; $i < 10; $i++) {
            $client->processIncoming()->await();
        }

        self::assertSame(['msg1', 'msg2'], $received, 'both gap exposers are discarded, the replay is delivered');
        self::assertSame([], $errors);

        $written = implode('', $transport->writes);
        // The guard pin: the mid-recreate gap trigger must NOT start a nested episode - one DELETE,
        // two CREATEs total (a nested recreate would have written a second DELETE).
        self::assertSame(1, substr_count($written, '$JS.API.CONSUMER.DELETE.EVENTS'), 'a gap trigger during an in-flight recreate must not start a second recreate');
        self::assertSame(2, substr_count($written, '$JS.API.CONSUMER.CREATE.EVENTS'));
    }

    /**
     * The stopped-teardown arms of a stop-raced recreate are BEST-EFFORT: when the fresh (never
     * installed) inbox's UNSUB write fails AND the fresh instance's CONSUMER.DELETE is rejected by
     * the server, the teardown must still complete - local subscription state released, no
     * resurrection, no watchdog re-arm, no terminal error - because dropping local state is what
     * actually stops delivery. Extends the stop-during-recreate race with failing teardown I/O.
     */
    public function testStopDuringInFlightRecreateToleratesTeardownFailures(): void
    {
        $createReply = static fn(string $name): string => json_encode([
            'stream_name' => 'EVENTS',
            'name' => $name,
            'config' => ['deliver_subject' => 'deliver.ord', 'ack_policy' => 'none'],
        ], JSON_THROW_ON_ERROR);
        $deleteReply = '{"success":true}';
        $status409 = NatsHeaders::toWireBlock(['Status' => '409', 'Description' => 'Consumer Deleted']);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ], blockWhenEmpty: true);
        $this->orderedConsumerServer(
            $transport,
            onCreate: [
                static fn(string $rt): array => [self::muxMsg($rt, $createReply('ORD1'))],
                // Recreate attempt #1: NO reply - the recreate parks in this await while stop runs.
                static fn(string $rt): array => [],
                // Attempt #2 succeeds - but by then the consumer is stopped: teardown must run.
                static fn(string $rt): array => [
                    // A status control frame on the ROTATED inbox (sid 3), read during this create's
                    // own pump - i.e. AFTER the stop latched - re-triggers $recreate(): the stopped
                    // guard at its head must swallow it (no nested recreate episode may start on a
                    // stopped consumer; status frames bypass the consumer-name filter, so only that
                    // guard stands between the frame and a resurrection).
                    sprintf("HMSG deliver.ord 3 %d %d\r\n%s\r\n", strlen($status409), strlen($status409), $status409),
                    self::muxMsg($rt, $createReply('ORD3')),
                ],
            ],
            onDelete: [
                // The recreate's best-effort delete of ORD1, then the stop closure's delete.
                static fn(string $rt): array => [self::muxMsg($rt, $deleteReply)],
                static fn(string $rt): array => [self::muxMsg($rt, $deleteReply)],
                // The stopped-teardown's delete of the never-installed ORD3: server-rejected.
                static fn(string $rt): array => [self::muxMsg($rt, '{"error":{"code":404,"err_code":10014,"description":"consumer not found"}}')],
            ],
            deliverEpochs: [
                static fn(int $sid): array => [
                    "MSG deliver.ord $sid \$JS.ACK.EVENTS.ORD1.1.1.1.0.0 4\r\nmsg1\r\n",
                    // Gap -> recreate starts and parks awaiting attempt #1's (withheld) reply.
                    "MSG deliver.ord $sid \$JS.ACK.EVENTS.ORD1.3.4.3.0.0 4\r\nbad3\r\n",
                ],
            ],
        );
        // The teardown's UNSUB of the never-installed fresh inbox (sid 3) fails at the transport.
        $transport->throwOnWriteContaining = "UNSUB 3\r\n";

        $errors = [];
        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 300, pingIntervalSeconds: 0, errorListener: static function (\Throwable $e) use (&$errors): void {
            $errors[] = $e;
        }), $transport));
        $client->connect()->await();

        $js = $client->jetStream();
        $sid = $js->subscribeOrderedConsumer('EVENTS', static function (NatsMessage $message): void {}, 'events.>')->await();

        // Schedule the stop on the event loop so it lands inside attempt #1's parked 300ms await
        // (the gap->recreate saga runs inside one dispatch; see the sibling stop-race test).
        $stopDone = false;
        \Revolt\EventLoop::delay(0.05, static function () use ($js, $sid, &$stopDone): void {
            $js->stopOrderedConsumer($sid)->await();
            $stopDone = true;
        });

        $deadlineNs = hrtime(true) + 5_000_000_000;
        while (substr_count(implode('', $transport->writes), '$JS.API.CONSUMER.CREATE.EVENTS') < 3 && hrtime(true) < $deadlineNs) {
            try {
                $client->processIncoming(new \Amp\TimeoutCancellation(0.05))->await();
            } catch (\Amp\CancelledException) {
                // Idle slice; timers (the stop, the retry) advance regardless.
            }
        }
        self::assertTrue($stopDone, 'precondition: the scheduled stop must have completed');

        // Wait (bounded) for the stopped-teardown to attempt its CONSUMER.DELETE of ORD3 - the
        // proof that the failed UNSUB right before it was contained rather than aborting teardown.
        $deadlineNs = hrtime(true) + 3_000_000_000;
        while (!str_contains(implode('', $transport->writes), '$JS.API.CONSUMER.DELETE.EVENTS.ORD3') && hrtime(true) < $deadlineNs) {
            delay(0.02);
        }
        // Let the teardown consume the delete rejection and finish.
        delay(0.1);

        $written = implode('', $transport->writes);
        self::assertStringContainsString('$JS.API.CONSUMER.DELETE.EVENTS.ORD3', $written, 'the teardown must still delete the fresh instance after its UNSUB failed');
        // No resurrection: exactly the initial create + the two attempts, nothing after teardown.
        self::assertSame(3, substr_count($written, '$JS.API.CONSUMER.CREATE.EVENTS'), 'a stopped consumer must never be recreated again');
        // The fresh inbox's local state is released even though its UNSUB write failed.
        self::assertFalse($client->isSubscriptionActive(3), 'the never-installed replacement inbox must be released locally');
        self::assertStringNotContainsString("UNSUB 3\r\n", $written, 'precondition: the UNSUB write must have failed before reaching the wire');
        // The contained teardown failures are silent best-effort: no terminal recreate error.
        self::assertSame([], array_values(array_filter(
            $errors,
            static fn(\Throwable $e): bool => str_contains($e->getMessage(), 'recreate failed'),
        )), 'teardown failures on a stopped consumer must not surface as a terminal recreate error');
        // No watchdog was re-armed for the never-installed instance.
        self::assertSame(0, $this->countRepeatTimers(), 'a stopped consumer must not re-arm a heartbeat watchdog');

        $transport->throwOnWriteContaining = null;
        $client->disconnect()->await();
    }

    /**
     * A failed UNSUB of the OLD deliver inbox at the end of a SUCCESSFUL recreate is best-effort
     * (#122): it must not undo the recovery. The rotated consumer stays installed and keeps
     * delivering - both the replay read during the recreate and a later post-recreate delivery -
     * and no terminal error is surfaced.
     */
    public function testSubscribeOrderedConsumerRecoverySurvivesOldInboxUnsubscribeFailure(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);

        $dataFrame = static fn(int $sid, string $consumer, int $delivered, int $sseq, int $cseq, string $body): string => sprintf(
            "MSG deliver.ord %d %s %d\r\n%s\r\n",
            $sid,
            sprintf('$JS.ACK.EVENTS.%s.%d.%d.%d.0.0', $consumer, $delivered, $sseq, $cseq),
            strlen($body),
            $body,
        );
        $createReply = static fn(string $name): string => json_encode([
            'stream_name' => 'EVENTS',
            'name' => $name,
            'config' => ['deliver_subject' => 'deliver.ord', 'ack_policy' => 'none'],
        ], JSON_THROW_ON_ERROR);

        $createSeen = 0;
        $recreateName = '';
        $transport->onWrite = static function (string $bytes) use (&$createSeen, &$recreateName, $dataFrame, $createReply): array {
            $replyTo = self::requestReplyTo($bytes);
            if (str_contains($bytes, '$JS.API.CONSUMER.DELETE.')) {
                return [self::muxMsg($replyTo, '{"success":true}')];
            }
            if (str_contains($bytes, '$JS.API.STREAM.INFO.')) {
                return [self::noStreamLookup($replyTo)];
            }
            if (!str_contains($bytes, '$JS.API.CONSUMER.CREATE.')) {
                return [];
            }

            preg_match('/"name":"([^"]+)"/', $bytes, $m);
            $name = $m[1] ?? 'ORD1';
            $createSeen++;

            if ($createSeen === 1) {
                return [
                    self::muxMsg($replyTo, $createReply('ORD1')),
                    $dataFrame(2, 'ORD1', 1, 1, 1, 'msg1'),
                    // Gap (cseq 3) -> recreate.
                    $dataFrame(2, 'ORD1', 3, 4, 3, 'bad3'),
                ];
            }

            // The recreate create: replay msg2 on the rotated inbox (sid 3), echoing the
            // client-chosen name so post-recreate frames can be attributed to it.
            $recreateName = $name;

            return [
                $dataFrame(3, $name, 1, 2, 1, 'msg2'),
                self::muxMsg($replyTo, $createReply($name)),
            ];
        };
        // The rotation's UNSUB of the OLD inbox (sid 2) fails at the transport.
        $transport->throwOnWriteContaining = "UNSUB 2\r\n";

        $errors = [];
        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000, errorListener: static function (\Throwable $e) use (&$errors): void {
            $errors[] = $e;
        }), $transport));
        $client->connect()->await();

        $received = [];
        $client->jetStream()->subscribeOrderedConsumer('EVENTS', static function (NatsMessage $message) use (&$received): void {
            $received[] = $message->payload;
        }, 'events.>')->await();

        for ($i = 0; $i < 10; $i++) {
            $client->processIncoming()->await();
        }

        self::assertSame(['msg1', 'msg2'], $received, 'the recovery must complete despite the failed old-inbox UNSUB');
        self::assertNotSame('', $recreateName, 'precondition: the recreate create must have happened');

        // The rotated consumer is fully live AFTER the failed UNSUB: a later delivery on the new
        // inbox still reaches the handler (the failure occurred after adoption, before return).
        $transport->pushReadChunk($dataFrame(3, $recreateName, 2, 3, 2, 'msg3'));
        $client->processIncoming()->await();
        self::assertSame(['msg1', 'msg2', 'msg3'], $received, 'a failed old-inbox UNSUB must not undo the recovery');

        self::assertSame([], $errors, 'a best-effort UNSUB failure must not surface any error');
        $written = implode('', $transport->writes);
        self::assertSame(1, substr_count($written, '$JS.API.CONSUMER.DELETE.EVENTS'));
        self::assertSame(2, substr_count($written, '$JS.API.CONSUMER.CREATE.EVENTS'), 'no recreate storm after the contained UNSUB failure');
    }

    /**
     * The TERMINAL teardown's inbox unsubscribes are best-effort (#122): when BOTH the fresh and
     * the old inbox UNSUB writes fail at the transport, the teardown must still complete - terminal
     * error surfaced, local subscription state for both inboxes released (so late frames are
     * dropped), nothing escaping the dispatch loop.
     */
    public function testSubscribeOrderedConsumerTerminalTeardownSurvivesUnsubscribeFailures(): void
    {
        $createReply = json_encode([
            'stream_name' => 'EVENTS',
            'name' => 'ORD1',
            'config' => ['deliver_subject' => 'deliver.ord', 'ack_policy' => 'none'],
        ], JSON_THROW_ON_ERROR);
        $deleteReply = '{"success":true}';
        $createError = '{"error":{"code":404,"description":"stream not found"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->orderedConsumerServer(
            $transport,
            onCreate: [
                static fn(string $rt): array => [self::muxMsg($rt, (string) $createReply)],
                static fn(string $rt): array => [self::muxMsg($rt, $createError)],
                static fn(string $rt): array => [self::muxMsg($rt, $createError)],
                static fn(string $rt): array => [
                    self::muxMsg($rt, $createError),
                    // Late frame on the old inbox: read after the teardown, must be dropped.
                    "MSG deliver.ord 2 \$JS.ACK.EVENTS.ORD1.2.2.2.0.0 4\r\ntail\r\n",
                ],
            ],
            onDelete: [static fn(string $rt): array => [self::muxMsg($rt, $deleteReply)]],
            deliverEpochs: [
                static fn(int $sid): array => [
                    "MSG deliver.ord $sid \$JS.ACK.EVENTS.ORD1.1.1.1.0.0 4\r\nmsg1\r\n",
                    // Gap triggers recovery; every attempt fails -> terminal teardown.
                    "MSG deliver.ord $sid \$JS.ACK.EVENTS.ORD1.3.4.3.0.0 4\r\nbad3\r\n",
                ],
            ],
        );
        // Every teardown UNSUB (fresh inbox sid 3, old inbox sid 2) fails at the transport.
        $transport->throwOnWriteContaining = 'UNSUB ';

        $errors = [];
        $options = new NatsOptions(errorListener: static function (\Throwable $error) use (&$errors): void {
            $errors[] = $error;
        });

        $client = $this->own(new NatsClient($options, $transport));
        $client->connect()->await();

        $received = [];
        $client->jetStream()->subscribeOrderedConsumer('EVENTS', static function (NatsMessage $message) use (&$received): void {
            $received[] = $message->payload;
        }, 'events.>')->await();

        for ($i = 0; $i < 10; $i++) {
            $client->processIncoming()->await();
        }

        // The terminal failure is still surfaced despite both UNSUB writes failing...
        self::assertCount(1, $errors);
        self::assertStringContainsString('after 3 attempts', $errors[0]->getMessage());
        // ...and both inboxes' local state is released even though no UNSUB reached the wire,
        // which is precisely what makes the late tail frame undeliverable.
        self::assertFalse($client->isSubscriptionActive(2), 'the old deliver inbox must be released locally');
        self::assertFalse($client->isSubscriptionActive(3), 'the fresh (never-adopted) inbox must be released locally');
        self::assertStringNotContainsString('UNSUB', implode('', $transport->writes), 'precondition: every UNSUB write must have failed before the wire');
        self::assertSame(['msg1'], $received, 'the late frame arriving after the contained teardown is not delivered');
    }

    /**
     * #121 recreate arm: a non-100 STATUS control frame on the ordered deliver inbox (here a 409
     * "Consumer Deleted") means THIS consumer instance is terminal on the server. It is withheld
     * from the user handler and must trigger a recreate from the last in-order point - delivery
     * resumes with the replacement instead of waiting forever for pushes that cannot come.
     */
    public function testSubscribeOrderedConsumerRecreatesOnTerminalStatusControlFrame(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);

        $dataFrame = static fn(int $sid, string $consumer, int $delivered, int $sseq, int $cseq, string $body): string => sprintf(
            "MSG deliver.ord %d %s %d\r\n%s\r\n",
            $sid,
            sprintf('$JS.ACK.EVENTS.%s.%d.%d.%d.0.0', $consumer, $delivered, $sseq, $cseq),
            strlen($body),
            $body,
        );
        $createReply = static fn(string $name): string => json_encode([
            'stream_name' => 'EVENTS',
            'name' => $name,
            'config' => ['deliver_subject' => 'deliver.ord', 'ack_policy' => 'none'],
        ], JSON_THROW_ON_ERROR);
        $status409 = NatsHeaders::toWireBlock(['Status' => '409', 'Description' => 'Consumer Deleted']);

        $createSeen = 0;
        $transport->onWrite = static function (string $bytes) use (&$createSeen, $dataFrame, $createReply, $status409): array {
            $replyTo = self::requestReplyTo($bytes);
            if (str_contains($bytes, '$JS.API.CONSUMER.DELETE.')) {
                return [self::muxMsg($replyTo, '{"success":true}')];
            }
            if (str_contains($bytes, '$JS.API.STREAM.INFO.')) {
                return [self::noStreamLookup($replyTo)];
            }
            if (!str_contains($bytes, '$JS.API.CONSUMER.CREATE.')) {
                return [];
            }

            preg_match('/"name":"([^"]+)"/', $bytes, $m);
            $name = $m[1] ?? 'ORD1';
            $createSeen++;

            if ($createSeen === 1) {
                return [
                    self::muxMsg($replyTo, $createReply('ORD1')),
                    $dataFrame(2, 'ORD1', 1, 1, 1, 'msg1'),
                    // Terminal status control frame on the deliver inbox (sid 2): consumer gone.
                    sprintf("HMSG deliver.ord 2 %d %d\r\n%s\r\n", strlen($status409), strlen($status409), $status409),
                ];
            }

            // The recreate: delivery resumes on the rotated inbox (sid 3).
            return [
                $dataFrame(3, $name, 1, 2, 1, 'msg2'),
                self::muxMsg($replyTo, $createReply($name)),
            ];
        };

        $errors = [];
        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000, errorListener: static function (\Throwable $e) use (&$errors): void {
            $errors[] = $e;
        }), $transport));
        $client->connect()->await();

        $received = [];
        $client->jetStream()->subscribeOrderedConsumer('EVENTS', static function (NatsMessage $message) use (&$received): void {
            $received[] = $message->payload;
        }, 'events.>')->await();

        for ($i = 0; $i < 10; $i++) {
            $client->processIncoming()->await();
        }

        // The status frame never reached the handler; delivery resumed after the recreate.
        self::assertSame(['msg1', 'msg2'], $received);
        self::assertSame([], $errors);

        $written = implode('', $transport->writes);
        self::assertSame(1, substr_count($written, '$JS.API.CONSUMER.DELETE.EVENTS'), 'the 409 must trigger exactly one recreate');
        self::assertSame(2, substr_count($written, '$JS.API.CONSUMER.CREATE.EVENTS'));
        // The recreate resumed from the last in-order point (stream seq 1 -> opt_start_seq 2).
        self::assertStringContainsString('"opt_start_seq":2', $written);
    }

    /**
     * stopOrderedConsumer()'s teardown is BEST-EFFORT end to end: when the live inbox's UNSUB write
     * fails at the transport AND the server rejects the CONSUMER.DELETE, the stop future must still
     * resolve cleanly - watchdog cancelled, local subscription state dropped (which is what stops
     * delivery), no error surfaced.
     */
    public function testStopOrderedConsumerToleratesUnsubscribeAndDeleteFailures(): void
    {
        $createReply = '{"stream_name":"EVENTS","name":"ORD1","config":{"deliver_subject":"deliver.ord","ack_policy":"none"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->orderedConsumerServer(
            $transport,
            onCreate: [static fn(string $rt): array => [self::muxMsg($rt, $createReply)]],
            onDelete: [static fn(string $rt): array => [self::muxMsg($rt, '{"error":{"code":404,"err_code":10014,"description":"consumer not found"}}')]],
        );

        $errors = [];
        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000, pingIntervalSeconds: 0, errorListener: static function (\Throwable $e) use (&$errors): void {
            $errors[] = $e;
        }), $transport));
        $client->connect()->await();

        $js = $client->jetStream();
        $sid = $js->subscribeOrderedConsumer('EVENTS', static function (NatsMessage $message): void {}, 'events.>')->await();
        $timersBefore = $this->countRepeatTimers();
        self::assertGreaterThan(0, $timersBefore, 'precondition: the ordered consumer must have armed its watchdog');

        // The live inbox's UNSUB write fails; the delete is rejected by the server (above).
        $transport->throwOnWriteContaining = "UNSUB $sid\r\n";

        $js->stopOrderedConsumer($sid)->await();

        self::assertSame($timersBefore - 1, $this->countRepeatTimers(), 'the watchdog must be cancelled despite the teardown failures');
        self::assertFalse($client->isSubscriptionActive($sid), 'local subscription state must be dropped despite the failed UNSUB write');
        self::assertStringContainsString('$JS.API.CONSUMER.DELETE.EVENTS.ORD1', implode('', $transport->writes), 'the best-effort delete must still be attempted after the failed UNSUB');
        self::assertSame([], $errors, 'best-effort stop failures must stay silent');
    }

    /**
     * stopOrderedConsumer() drop-in compatibility: a sid with NO registered ordered consumer (a
     * plain subscription) falls back to a plain unsubscribe rather than failing or silently
     * no-opping.
     */
    public function testStopOrderedConsumerFallsBackToPlainUnsubscribeForUnregisteredSid(): void
    {
        [$client, $transport] = $this->connectedForNameGuard();

        $sid = $client->subscribe('plain.subject', static function (NatsMessage $message): void {})->await();

        $client->jetStream()->stopOrderedConsumer($sid)->await();

        self::assertStringContainsString("UNSUB $sid\r\n", implode('', $transport->writes), 'an unregistered sid must fall back to a plain UNSUB');
        self::assertFalse($client->isSubscriptionActive($sid));
    }

    /**
     * fetchBatch() heartbeat-miss with a PARTIAL batch (#153): after >=1 delivery, two silent
     * idle_heartbeat intervals return the messages already received - they are real - instead of
     * throwing (which would discard them) or sitting out the full expires+slack deadline. Only an
     * EMPTY fetch turns the miss into the heartbeat-miss exception.
     */
    public function testFetchBatchReturnsPartialBatchOnMissedIdleHeartbeats(): void
    {
        $transport = new FakeTransport(
            readQueue: [
                'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
                "PONG\r\n",
                // One delivery on the fetch inbox (sid 1), then total silence.
                "MSG _INBOX.JS.FETCH.a 1 2\r\nm1\r\n",
            ],
            blockWhenEmpty: true,
        );

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000, pingIntervalSeconds: 0), $transport));
        $client->connect()->await();

        $startNs = hrtime(true);
        // batch 2, 50ms heartbeat, 2000ms expiry: one message arrives, then the server dies.
        $messages = $client->jetStream()->fetchBatch('ORDERS', 'PROC', 2, 2000, ['idle_heartbeat' => 50_000_000])->await();
        $elapsedNs = hrtime(true) - $startNs;

        self::assertCount(1, $messages, 'the partial batch must be returned, not discarded by a throw');
        self::assertSame('m1', $messages[0]->payload);
        // The return happened at the miss deadline: after 2 silent intervals (>=100ms) but far
        // below the expires+slack deadline (3000ms).
        self::assertGreaterThanOrEqual(100_000_000, $elapsedNs, 'the partial return happens only after 2 silent heartbeat intervals');
        self::assertLessThan(1_500_000_000, $elapsedNs, 'a partial batch must fail fast on heartbeat miss, not wait out expires');
    }

    /**
     * surfaceCallerOwnedPushStatus() guard: a non-100, sub-400 status control frame (an unexpected
     * informational status leaking onto a push inbox) is withheld from the user handler like every
     * control frame, but it is NOT terminal - no error may be surfaced for it. Only 4xx/5xx report.
     */
    public function testCallerOwnedPushConsumerDoesNotSurfaceSub400StatusFrames(): void
    {
        $createReply = '{"stream_name":"ORDERS","name":"E1","config":{"deliver_subject":"deliver.eph","ack_policy":"none"}}';
        $status204 = NatsHeaders::toWireBlock(['Status' => '204', 'Description' => 'Not A Failure']);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createReply), $createReply),
        ]);
        $transport->enqueueOnWriteContaining['SUB deliver.eph '] = [
            sprintf("HMSG deliver.eph 2 %d %d\r\n%s\r\n", strlen($status204), strlen($status204), $status204),
            "MSG deliver.eph 2 5\r\nhello\r\n",
        ];

        $errors = [];
        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000, errorListener: static function (\Throwable $e) use (&$errors): void {
            $errors[] = $e;
        }), $transport));
        $client->connect()->await();

        $received = [];
        $client->jetStream()->subscribeEphemeralPushConsumer(
            'ORDERS',
            static function (NatsMessage $message) use (&$received): void {
                $received[] = $message->payload;
            },
            'deliver.eph',
        )->await();

        $client->processIncoming()->await(); // the 204 control frame
        $client->processIncoming()->await(); // the real message

        self::assertSame(['hello'], $received, 'a sub-400 status control frame must be withheld from the handler');
        self::assertSame([], $errors, 'a sub-400 status is not terminal and must not be surfaced as an error');
    }

    /**
     * emitClientError() containment (#150 twin): NatsConnection::emitError() logs BEFORE its
     * listener guard, so a THROWING user logger escapes it - JetStreamContext's wrapper must
     * swallow that throw so a logger blowing up on a surfaced push status cannot break the shared
     * dispatch loop: the next delivery still reaches the handler.
     */
    public function testThrowingLoggerOnSurfacedPushStatusDoesNotBreakDispatch(): void
    {
        $createReply = '{"stream_name":"ORDERS","name":"E1","config":{"deliver_subject":"deliver.eph","ack_policy":"none"}}';
        $status404 = NatsHeaders::toWireBlock(['Status' => '404', 'Description' => 'No Messages']);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createReply), $createReply),
        ]);
        $transport->enqueueOnWriteContaining['SUB deliver.eph '] = [
            // Terminal status -> surfaced through emitClientError -> the logger throws.
            sprintf("HMSG deliver.eph 2 %d %d\r\n%s\r\n", strlen($status404), strlen($status404), $status404),
            "MSG deliver.eph 2 5\r\nhello\r\n",
        ];

        // Throws on 'error'-level logs only (lifecycle logs at info level must pass so connect works).
        $logger = new class extends \Psr\Log\AbstractLogger {
            public int $errorLogAttempts = 0;

            public function log($level, \Stringable|string $message, array $context = []): void
            {
                if ((string) $level === 'error') {
                    $this->errorLogAttempts++;

                    throw new \RuntimeException('logger boom');
                }
            }
        };

        $errors = [];
        $client = $this->own(new NatsClient(new NatsOptions(
            requestTimeoutMs: 1000,
            errorListener: static function (\Throwable $error) use (&$errors): void {
                $errors[] = $error->getMessage();
            },
            logger: $logger,
        ), $transport));
        $client->connect()->await();

        $received = [];
        $client->jetStream()->subscribeEphemeralPushConsumer(
            'ORDERS',
            static function (NatsMessage $message) use (&$received): void {
                $received[] = $message->payload;
            },
            'deliver.eph',
        )->await();

        $client->processIncoming()->await(); // the surfaced 404 - the logger throws, contained
        $client->processIncoming()->await(); // dispatch must survive: the real message arrives

        self::assertGreaterThanOrEqual(1, $logger->errorLogAttempts, 'precondition: the throwing error-log path must actually have fired');
        self::assertSame(['hello'], $received, 'a throwing logger must never break the dispatch loop');
        // Nor does it keep the surfaced status from the error listener.
        self::assertCount($logger->errorLogAttempts, $errors, 'every error the logger threw on still reached the listener: ' . json_encode($errors));
    }

    /**
     * NatsClient::options() hands back the exact NatsOptions instance the client was constructed
     * with, so components wired off the client (services, contexts) observe the same runtime
     * configuration object rather than a copy.
     */
    public function testClientOptionsAccessorReturnsConstructedOptionsInstance(): void
    {
        $options = new NatsOptions(requestTimeoutMs: 1234);
        $client = $this->own(new NatsClient($options, new FakeTransport()));

        self::assertSame($options, $client->options());
    }

    /**
     * The invalid-name rejection wording is the operator's diagnosis: it must name the kind, echo
     * the offending name, and enumerate EVERY forbidden character class. Pin the complete message
     * once so no clause can be dropped from it (#131).
     */
    public function testInvalidNameRejectionCarriesTheCompleteForbiddenCharacterList(): void
    {
        [$client, $transport] = $this->connectedForNameGuard();

        try {
            $client->jetStream()->createOrUpdateStream('bad.name', ['orders.*'])->await();
            self::fail('a dotted stream name must be rejected before dispatch');
        } catch (JetStreamException $e) {
            self::assertSame(
                'Invalid stream name "bad.name": must be non-empty and must not contain spaces, tabs, '
                . "'.', '*', '>', '/' or '\\'",
                $e->getMessage(),
            );
        }

        self::assertCount(2, $transport->writes, 'createOrUpdateStream must validate the name before any write');
    }

    /**
     * Verifies addConsumer() rejects a dotted STREAM name before dispatch (#131).
     */
    public function testAddConsumerRejectsDottedStreamName(): void
    {
        [$client, $transport] = $this->connectedForNameGuard();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Invalid stream name "bad.name"');

        try {
            $client->jetStream()->addConsumer('bad.name', ConsumerConfiguration::create()->durable('worker'))->await();
        } finally {
            self::assertCount(2, $transport->writes);
        }
    }

    /**
     * Verifies addOrUpdateConsumer() rejects a dotted stream name before dispatch (#131).
     */
    public function testAddOrUpdateConsumerRejectsDottedStreamName(): void
    {
        [$client, $transport] = $this->connectedForNameGuard();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Invalid stream name "bad.name"');

        try {
            $client->jetStream()->addOrUpdateConsumer('bad.name', 'PROC')->await();
        } finally {
            self::assertCount(2, $transport->writes);
        }
    }

    /**
     * Verifies addOrUpdateConsumer() rejects a dotted consumer name before dispatch (#131).
     */
    public function testAddOrUpdateConsumerRejectsDottedConsumerName(): void
    {
        [$client, $transport] = $this->connectedForNameGuard();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Invalid consumer name "bad.consumer"');

        try {
            $client->jetStream()->addOrUpdateConsumer('ORDERS', 'bad.consumer')->await();
        } finally {
            self::assertCount(2, $transport->writes);
        }
    }

    /**
     * Verifies createPushConsumer() rejects a dotted STREAM name before dispatch (#131).
     */
    public function testCreatePushConsumerRejectsDottedStreamName(): void
    {
        [$client, $transport] = $this->connectedForNameGuard();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Invalid stream name "bad.name"');

        try {
            $client->jetStream()->createPushConsumer('bad.name', 'PROC', 'deliver.x')->await();
        } finally {
            self::assertCount(2, $transport->writes);
        }
    }

    /**
     * Verifies subscribePushConsumer() rejects a dotted stream name before dispatch (#131).
     */
    public function testSubscribePushConsumerRejectsDottedStreamName(): void
    {
        [$client, $transport] = $this->connectedForNameGuard();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Invalid stream name "bad.name"');

        try {
            $client->jetStream()->subscribePushConsumer('bad.name', 'PROC', static function (): void {})->await();
        } finally {
            self::assertCount(2, $transport->writes);
        }
    }

    /**
     * Verifies subscribePushConsumer() rejects a dotted consumer name before dispatch (#131).
     */
    public function testSubscribePushConsumerRejectsDottedConsumerName(): void
    {
        [$client, $transport] = $this->connectedForNameGuard();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Invalid consumer name "bad.consumer"');

        try {
            $client->jetStream()->subscribePushConsumer('ORDERS', 'bad.consumer', static function (): void {})->await();
        } finally {
            self::assertCount(2, $transport->writes);
        }
    }

    /**
     * Verifies subscribeEphemeralPushConsumer() rejects a dotted stream name before dispatch (#131).
     */
    public function testSubscribeEphemeralPushConsumerRejectsDottedStreamName(): void
    {
        [$client, $transport] = $this->connectedForNameGuard();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Invalid stream name "bad.name"');

        try {
            $client->jetStream()->subscribeEphemeralPushConsumer('bad.name', static function (): void {})->await();
        } finally {
            self::assertCount(2, $transport->writes);
        }
    }

    /**
     * Verifies counterValue() rejects a dotted stream name before dispatch (#131).
     */
    public function testCounterValueRejectsDottedStreamName(): void
    {
        [$client, $transport] = $this->connectedForNameGuard();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Invalid stream name "bad.name"');

        try {
            $client->jetStream()->counterValue('bad.name', 'counter.hits')->await();
        } finally {
            self::assertCount(2, $transport->writes);
        }
    }

    /**
     * Verifies fetchNext() rejects a dotted stream name before dispatch (#131).
     */
    public function testFetchNextRejectsDottedStreamName(): void
    {
        [$client, $transport] = $this->connectedForNameGuard();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Invalid stream name "bad.name"');

        try {
            $client->jetStream()->fetchNext('bad.name', 'PROC')->await();
        } finally {
            self::assertCount(2, $transport->writes);
        }
    }

    /**
     * Verifies fetchNext() rejects a dotted consumer name before dispatch (#131).
     */
    public function testFetchNextRejectsDottedConsumerName(): void
    {
        [$client, $transport] = $this->connectedForNameGuard();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Invalid consumer name "bad.consumer"');

        try {
            $client->jetStream()->fetchNext('ORDERS', 'bad.consumer')->await();
        } finally {
            self::assertCount(2, $transport->writes);
        }
    }

    /**
     * Verifies fetchBatch() rejects a dotted STREAM name before dispatch (#131).
     */
    public function testFetchBatchRejectsDottedStreamName(): void
    {
        [$client, $transport] = $this->connectedForNameGuard();

        $this->expectException(JetStreamException::class);
        $this->expectExceptionMessage('Invalid stream name "bad.name"');

        try {
            $client->jetStream()->fetchBatch('bad.name', 'PROC', 1)->await();
        } finally {
            self::assertCount(2, $transport->writes);
        }
    }

    /**
     * ADR-31 chunked multi_last: a chunk whose subjects are ALL absent answers with a lone 404 -
     * "no stored messages here", not an error. That chunk must contribute zero messages while the
     * OTHER chunks' results are kept: a 404 on chunk 1 of 2 must not throw away chunk 2 (#110).
     */
    public function testDirectGetLastForSubjectsKeepsLaterChunksWhenAnEarlierChunkIs404(): void
    {
        // max_payload 200 -> budget 136 after the 64-byte envelope. Three 60-char subjects encode
        // to 63 bytes each: chunk 1 = [s1, s2] (126 <= 136), chunk 2 = [s3].
        $s1 = str_repeat('a', 60);
        $s2 = str_repeat('b', 60);
        $s3 = str_repeat('c', 60);

        $status404 = "NATS/1.0 404 No Results\r\n\r\n";
        $h3 = "NATS/1.0\r\nNats-Stream: ORDERS\r\nNats-Subject: {$s3}\r\nNats-Sequence: 9\r\nNats-Num-Pending: 0\r\n\r\n";
        $b3 = 'v3';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":200,"headers":true}' . "\r\n",
            "PONG\r\n",
            // Chunk 1 (inbox sid 1): all-miss 404. Chunk 2 (inbox sid 2): one hit, Num-Pending 0.
            sprintf("HMSG _INBOX.JS.DGET.c1 1 %d %d\r\n%s\r\n", strlen($status404), strlen($status404), $status404),
            sprintf("HMSG _INBOX.JS.DGET.c2 2 %d %d\r\n%s%s\r\n", strlen($h3), strlen($h3) + strlen($b3), $h3, $b3),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $messages = $client->jetStream()->directGetLastForSubjects('ORDERS', [$s1, $s2, $s3])->await();

        $directGets = array_values(array_filter(
            $transport->writes,
            static fn(string $frame): bool => str_contains($frame, '$JS.API.DIRECT.GET.ORDERS'),
        ));
        self::assertCount(2, $directGets, 'precondition: the subject list must split into two chunks');

        // The 404 chunk contributed nothing; chunk 2's hit survived it.
        self::assertCount(1, $messages);
        self::assertSame($s3, $messages[0]->subject);
        self::assertSame('v3', $messages[0]->payload);
    }

    /**
     * The 1 MiB fallback payload budget is byte-exact at its UPPER edge: with no advertised
     * max_payload the budget is 1_048_576 - 64 = 1_048_512 bytes, and two subjects encoding to
     * exactly that total share ONE chunk. A budget even one byte smaller would spill the second
     * subject into its own request.
     */
    public function testDefaultBudgetPacksTwoSubjectsFillingItExactlyIntoOneChunk(): void
    {
        // entry bytes = strlen(json_encode($s)) + 1 = len + 3 for plain ASCII.
        // (1_048_499 + 3) + (7 + 3) = 1_048_512 = the exact fallback budget.
        $s1 = str_repeat('a', 1_048_499);
        $s2 = str_repeat('b', 7);

        $reads = [
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"headers":true}' . "\r\n",
            "PONG\r\n",
        ];
        $eob = "NATS/1.0 204\r\n\r\n";
        for ($sid = 1; $sid <= 2; $sid++) {
            $reads[] = sprintf("HMSG _INBOX.JS.DGET.c%d %d %d %d\r\n%s\r\n", $sid, $sid, strlen($eob), strlen($eob), $eob);
        }

        $transport = new FakeTransport($reads);
        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $messages = $client->jetStream()->directGetLastForSubjects('ORDERS', [$s1, $s2])->await();
        self::assertSame([], $messages);

        $directGets = array_values(array_filter(
            $transport->writes,
            static fn(string $frame): bool => str_contains($frame, '$JS.API.DIRECT.GET.ORDERS'),
        ));
        self::assertCount(1, $directGets, 'two subjects filling the fallback budget exactly must share one request');
        self::assertStringContainsString('"batch":2', $directGets[0]);
    }

    /**
     * The 1 MiB fallback payload budget is byte-exact at its LOWER edge too: two subjects encoding
     * to ONE byte more than the 1_048_512-byte budget must split into two requests. A budget even
     * one byte larger would wrongly pack them into a single over-budget request.
     */
    public function testDefaultBudgetSplitsTwoSubjectsOneByteOverItIntoTwoChunks(): void
    {
        // (1_048_500 + 3) + (7 + 3) = 1_048_513 = fallback budget + 1.
        $s1 = str_repeat('a', 1_048_500);
        $s2 = str_repeat('b', 7);

        $reads = [
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"headers":true}' . "\r\n",
            "PONG\r\n",
        ];
        $eob = "NATS/1.0 204\r\n\r\n";
        for ($sid = 1; $sid <= 3; $sid++) {
            $reads[] = sprintf("HMSG _INBOX.JS.DGET.c%d %d %d %d\r\n%s\r\n", $sid, $sid, strlen($eob), strlen($eob), $eob);
        }

        $transport = new FakeTransport($reads);
        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $messages = $client->jetStream()->directGetLastForSubjects('ORDERS', [$s1, $s2])->await();
        self::assertSame([], $messages);

        $directGets = array_values(array_filter(
            $transport->writes,
            static fn(string $frame): bool => str_contains($frame, '$JS.API.DIRECT.GET.ORDERS'),
        ));
        self::assertCount(2, $directGets, 'one byte over the fallback budget must split into two requests');
        self::assertStringContainsString('"batch":1', $directGets[0]);
        self::assertStringContainsString('"batch":1', $directGets[1]);
    }

    /**
     * unpinConsumer() coerces a truthy-but-non-boolean `success` strictly: an explicit 0 must come
     * back as boolean false (not surface a TypeError from the typed closure, not read as true).
     */
    public function testUnpinConsumerCoercesNumericSuccessToBool(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [$this->jsOkResponse('{"success":0}')]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        self::assertFalse($client->jetStream()->unpinConsumer('ORDERS', 'PROC', 'g1')->await());
    }

    /**
     * publishRetryWaitMs is sanitized before it becomes a delay: a (mis)configured NEGATIVE wait
     * must clamp to zero and retry immediately - not blow up the retry loop with an invalid
     * negative sleep. The retried publish still resolves to the ack.
     */
    public function testPublishRetryClampsNegativeRetryWaitToZero(): void
    {
        $status = "NATS/1.0 503\r\n\r\n";
        $ackPayload = '{"stream":"ORDERS","seq":50,"duplicate":false}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            'HMSG _INBOX.a 1 ' . strlen($status) . ' ' . strlen($status) . "\r\n" . $status . "\r\n",
            sprintf("MSG _INBOX.b 2 %d\r\n%s\r\n", strlen($ackPayload), $ackPayload),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();
        $js = new JetStreamContext($client, publishRetryAttempts: 2, publishRetryWaitMs: -5);

        $ack = $js->publish('orders.created', '{"id":1}')->await();

        self::assertSame(50, $ack->seq);
    }

    /**
     * The retry wait is a REAL pause: with publishRetryWaitMs=40 the retried publish may not
     * complete before ~40ms have passed - dropping the wait would hammer a recovering JetStream
     * API with an immediate retry.
     */
    public function testPublishRetryActuallyWaitsBetweenAttempts(): void
    {
        $status = "NATS/1.0 503\r\n\r\n";
        $ackPayload = '{"stream":"ORDERS","seq":51,"duplicate":false}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            'HMSG _INBOX.a 1 ' . strlen($status) . ' ' . strlen($status) . "\r\n" . $status . "\r\n",
            sprintf("MSG _INBOX.b 2 %d\r\n%s\r\n", strlen($ackPayload), $ackPayload),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();
        $js = new JetStreamContext($client, publishRetryAttempts: 2, publishRetryWaitMs: 40);

        $startNs = hrtime(true);
        $ack = $js->publish('orders.created', '{"id":1}')->await();
        $elapsedNs = hrtime(true) - $startNs;

        self::assertSame(51, $ack->seq);
        // Timers never fire early: the one retry must have paused >= ~40ms.
        self::assertGreaterThanOrEqual(35_000_000, $elapsedNs, 'the 503 retry must honour publishRetryWaitMs');
    }

    /**
     * The ADR-13 idle_heartbeat <= expires/2 gate is byte-exact on the EXPIRES side: a heartbeat
     * 400ns above half of a 1000ms expiry must be rejected with the precise ns figures - an
     * expires conversion inflated by even 1 ppm would wave it through.
     */
    public function testFetchBatchRejectsIdleHeartbeatJustAboveHalfOfExpires(): void
    {
        [$client, $transport] = $this->connectedForNameGuard();

        try {
            $client->jetStream()->fetchBatch('ORDERS', 'PROC', 1, 1000, ['idle_heartbeat' => 500_000_400])->await();
            self::fail('an idle_heartbeat just above expires/2 must be rejected');
        } catch (\InvalidArgumentException $e) {
            self::assertSame(
                'Pull idle_heartbeat (500000400 ns) must not exceed 50% of expires (1000000000 ns) per ADR-13',
                $e->getMessage(),
            );
        }

        self::assertCount(2, $transport->writes, 'the ADR-13 gate must fire before any wire traffic');
    }

    /**
     * The heartbeat-miss deadline is exactly TWO idle_heartbeat intervals - and the thrown message
     * reports that window in ms. With expires=2200ms (deadline 3200ms) and idle_heartbeat=1100ms,
     * the miss (2 x 1100 = 2200ms) fires BEFORE the deadline; a 3-interval miss (3300ms) would
     * instead ride past the deadline and degrade into the generic 408 timeout.
     */
    public function testFetchBatchHeartbeatMissWindowIsExactlyTwoIntervals(): void
    {
        $transport = new FakeTransport(
            readQueue: [
                'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
                "PONG\r\n",
            ],
            blockWhenEmpty: true,
        );

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000, pingIntervalSeconds: 0), $transport));
        $client->connect()->await();

        try {
            $client->jetStream()->fetchBatch('ORDERS', 'PROC', 1, 2200, ['idle_heartbeat' => 1_100_000_000])->await();
            self::fail('Expected a heartbeat-miss JetStreamException.');
        } catch (JetStreamException $e) {
            self::assertSame(
                'JetStream pull fetch missed idle heartbeats: no message or heartbeat received for 2200 ms (2 x idle_heartbeat)',
                $e->getMessage(),
            );
        }
    }

    /**
     * ADR-9 tracker hygiene: a delivery whose $JS.ACK consumer-sequence token (int)-casts to 0 (a
     * malformed token) must NOT rebase the delivered-sequence tracker. If it did, the next idle
     * heartbeat reporting the true last-delivered sequence would false-alarm a "sequence mismatch"
     * for deliveries this client actually processed.
     */
    public function testPushConsumerZeroConsumerSeqTokenDoesNotRebaseTracker(): void
    {
        $createReply = '{"stream_name":"ORDERS","name":"DUR","config":{"deliver_subject":"deliver.dur","ack_policy":"none"}}';
        $hb = NatsHeaders::toWireBlock([
            'Status' => '100',
            'Description' => 'Idle Heartbeat',
            'Nats-Last-Consumer' => '5',
        ]);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createReply), $createReply),
        ]);
        $transport->enqueueOnWriteContaining['SUB deliver.dur '] = [
            // Baseline delivery: consumer seq 5.
            "MSG deliver.dur 2 \$JS.ACK.ORDERS.DUR.5.5.5.0.0 2\r\nm5\r\n",
            // Malformed token delivery: consumer-seq token "0" - must not reset the tracker.
            "MSG deliver.dur 2 \$JS.ACK.ORDERS.DUR.6.6.0.0.0 2\r\nm0\r\n",
            // Heartbeat reporting last-delivered 5: EQUAL to the tracked max -> silence.
            sprintf("HMSG deliver.dur 2 %d %d\r\n%s\r\n", strlen($hb), strlen($hb), $hb),
        ];

        $errors = [];
        $options = new NatsOptions(errorListener: static function (\Throwable $e) use (&$errors): void {
            $errors[] = $e;
        });
        $client = $this->own(new NatsClient($options, $transport));
        $client->connect()->await();

        $received = [];
        $client->jetStream()->subscribePushConsumer(
            'ORDERS',
            'DUR',
            static function (NatsMessage $message) use (&$received): void {
                $received[] = $message->payload;
            },
            'deliver.dur',
        )->await();

        for ($i = 0; $i < 6; $i++) {
            $client->processIncoming()->await();
        }

        self::assertSame(['m5', 'm0'], $received);
        self::assertSame([], $errors, 'a zero consumer-seq token must not rebase the tracker into a false heartbeat gap alarm');
    }

    /**
     * Every inbound frame must feed the push watchdog (#113): a consumer receiving steady traffic
     * may NEVER be reported "not active", no matter how the frame timing aligns with the watchdog
     * ticks. Dropping the per-frame touch would false-alarm on any busy consumer.
     */
    public function testPushConsumerSteadyTrafficNeverTripsTheWatchdog(): void
    {
        $createReply = '{"stream_name":"ORDERS","name":"DUR","config":{"deliver_subject":"deliver.dur","ack_policy":"none"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createReply), $createReply),
        ]);

        $errors = [];
        $options = new NatsOptions(pingIntervalSeconds: 0, errorListener: static function (\Throwable $e) use (&$errors): void {
            $errors[] = $e;
        });
        $client = $this->own(new NatsClient($options, $transport));
        $client->connect()->await();

        $client->jetStream()->subscribePushConsumer(
            'ORDERS',
            'DUR',
            static function (NatsMessage $message): void {},
            'deliver.dur',
            null,
            ['idle_heartbeat' => 500_000_000],
        )->await();

        // Feed a frame every ~20ms for ~1.6s: far inside the 500ms heartbeat interval, so even a pause of 0.8 s
        // on a slow CI leaves a gap shorter than the watchdog's 1 s threshold (2 x 500ms), while the watchdog
        // gets three chances to tick.
        for ($i = 1; $i <= 80; $i++) {
            $transport->pushReadChunk("MSG deliver.dur 2 \$JS.ACK.ORDERS.DUR.$i.$i.$i.0.0 1\r\nx\r\n");
            $client->processIncoming()->await();
            delay(0.02);
        }

        $client->disconnect()->await();

        self::assertSame([], $errors, 'steady traffic must keep the watchdog quiet - each frame rearms it');
    }

    /**
     * A watchdog tick that discovers its guarded subscription GONE must stop at the teardown: it
     * cancels itself (and runs the defunct cleanup) but may NOT fall through into the miss check
     * and report a stall for a subscription the caller already unsubscribed - even when the tick
     * fires late, with more than two silent intervals on the clock.
     */
    public function testLateWatchdogTickAfterUnsubscribeDoesNotReportAStall(): void
    {
        $createReply = '{"stream_name":"ORDERS","name":"DUR","config":{"deliver_subject":"deliver.dur","ack_policy":"none"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createReply), $createReply),
        ]);

        $errors = [];
        $options = new NatsOptions(pingIntervalSeconds: 0, errorListener: static function (\Throwable $e) use (&$errors): void {
            $errors[] = $e;
        });
        $client = $this->own(new NatsClient($options, $transport));
        $client->connect()->await();

        $sid = $client->jetStream()->subscribePushConsumer(
            'ORDERS',
            'DUR',
            static function (NatsMessage $message): void {},
            'deliver.dur',
            null,
            ['idle_heartbeat' => 40_000_000],
        )->await();

        // Unsubscribe immediately, then BLOCK the event loop past 2 x idle_heartbeat (80ms): the
        // first watchdog tick runs late, already over the miss threshold, against a dead sid.
        $client->unsubscribe($sid)->await();
        usleep(120_000);
        delay(0.05); // let the overdue tick fire

        $client->disconnect()->await();

        self::assertSame([], $errors, 'a late tick on an unsubscribed sid must tear down silently, never report a stall');
    }

    /**
     * idle_heartbeat gating (#113): only a POSITIVE INTEGER arms the watchdog. A zero interval and
     * a numeric STRING must both be ignored - no repeat timer is registered and the subscription
     * still succeeds (a zero/aberrant option must never produce a hot timer or a type error).
     */
    public function testPushConsumerWatchdogArmsOnlyForPositiveIntegerIdleHeartbeat(): void
    {
        $createReply = static fn(string $name): string => sprintf(
            '{"stream_name":"ORDERS","name":"%s","config":{"deliver_subject":"deliver.%s","ack_policy":"none"}}',
            $name,
            strtolower($name),
        );

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createReply('D0')), $createReply('D0')),
            sprintf("MSG _INBOX.b 2 %d\r\n%s\r\n", strlen($createReply('D1')), $createReply('D1')),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(pingIntervalSeconds: 0, requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        // Zero: not a positive interval -> no watchdog.
        $sidZero = $client->jetStream()->subscribePushConsumer(
            'ORDERS',
            'D0',
            static function (): void {},
            'deliver.d0',
            null,
            ['idle_heartbeat' => 0],
        )->await();
        self::assertSame(0, $this->countRepeatTimers(), 'idle_heartbeat=0 must not arm a watchdog timer');

        // Numeric string: not an int -> no watchdog, and no type error from the extractor.
        $sidString = $client->jetStream()->subscribePushConsumer(
            'ORDERS',
            'D1',
            static function (): void {},
            'deliver.d1',
            null,
            ['idle_heartbeat' => '40000000'],
        )->await();
        self::assertSame(0, $this->countRepeatTimers(), 'a string idle_heartbeat must not arm a watchdog timer');

        self::assertGreaterThan(0, $sidZero);
        self::assertGreaterThan($sidZero, $sidString);
    }

    /**
     * The EPHEMERAL push subscription arms its heartbeat watchdog when idle_heartbeat is set: the
     * repeat timer must actually be registered (the #113 guard exists), built from the watchdog
     * state - not skipped, and not built without a state to feed it.
     */
    public function testSubscribeEphemeralPushConsumerArmsWatchdogForIdleHeartbeat(): void
    {
        $createReply = '{"stream_name":"ORDERS","name":"E1","config":{"deliver_subject":"deliver.eph","ack_policy":"none"}}';

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createReply), $createReply),
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(pingIntervalSeconds: 0, requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $sid = $client->jetStream()->subscribeEphemeralPushConsumer(
            'ORDERS',
            static function (): void {},
            'deliver.eph',
            null,
            ['idle_heartbeat' => 50_000_000],
        )->await();

        self::assertSame(1, $this->countRepeatTimers(), 'an idle_heartbeat ephemeral push subscription must arm exactly one watchdog timer');

        $client->unsubscribe($sid)->await();
        $client->disconnect()->await();
    }

    /**
     * A NON-100 status frame is never a flow-control request: even when it carries a $JS.FC reply
     * subject, the control interception must withhold it WITHOUT acking that reply - a 409 with a
     * reply subject must not be answered as if it were flow control.
     */
    public function testNon100StatusFrameWithFlowControlReplyIsNotAcked(): void
    {
        $createReply = '{"stream_name":"ORDERS","name":"DUR","config":{"deliver_subject":"deliver.dur","ack_policy":"none"}}';
        $terminal = "NATS/1.0 409 Consumer Deleted\r\n\r\n";

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $this->muxReplies($transport, [
            sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($createReply), $createReply),
        ]);
        $transport->enqueueOnWriteContaining['SUB deliver.dur '] = [
            // A terminal status frame that (aberrantly) carries a $JS.FC reply subject.
            sprintf("HMSG deliver.dur 2 \$JS.FC.ack9 %d %d\r\n%s\r\n", strlen($terminal), strlen($terminal), $terminal),
        ];

        $errors = [];
        $options = new NatsOptions(errorListener: static function (\Throwable $e) use (&$errors): void {
            $errors[] = $e;
        });
        $client = $this->own(new NatsClient($options, $transport));
        $client->connect()->await();

        $received = [];
        $client->jetStream()->subscribePushConsumer(
            'ORDERS',
            'DUR',
            static function (NatsMessage $message) use (&$received): void {
                $received[] = $message->payload;
            },
            'deliver.dur',
        )->await();

        for ($i = 0; $i < 5; $i++) {
            $client->processIncoming()->await();
        }

        self::assertSame([], $received, 'the status frame must be withheld from the handler');
        self::assertCount(1, $errors, 'the terminal status is surfaced for the caller-owned consumer');
        self::assertStringNotContainsString('PUB $JS.FC.', implode('', $transport->writes), 'a non-100 status frame must never be acked as flow control');
    }

    /**
     * A terminal status control frame triggers exactly ONE recreate - the handler returns right
     * after it. Falling through into the heartbeat tail-gap check (the frame here also carries a
     * Nats-Last-Consumer header) would immediately trigger a SECOND, spurious recreate of the
     * just-recreated consumer.
     */
    public function testOrderedConsumerTerminalStatusWithLastConsumerHeaderRecreatesExactlyOnce(): void
    {
        $createReply = static fn(string $name): string => (string) json_encode([
            'stream_name' => 'EVENTS',
            'name' => $name,
            'config' => ['deliver_subject' => 'deliver.ord', 'ack_policy' => 'none'],
        ], JSON_THROW_ON_ERROR);
        $deleteReply = '{"success":true}';
        $terminal = NatsHeaders::toWireBlock([
            'Status' => '409',
            'Description' => 'Consumer Deleted',
            'Nats-Last-Consumer' => '5',
        ]);

        $transport = new FakeTransport([self::INFO_2_12, "PONG\r\n"]);
        $this->orderedConsumerServer(
            $transport,
            onCreate: [
                static fn(string $rt): array => [self::muxMsg($rt, $createReply('ORD1'))],
                static fn(string $rt): array => [self::muxMsg($rt, $createReply('ORD2'))],
            ],
            onDelete: [
                static fn(string $rt): array => [self::muxMsg($rt, $deleteReply)],
            ],
            deliverEpochs: [
                static fn(int $sid): array => [
                    "MSG deliver.ord $sid \$JS.ACK.EVENTS.ORD1.1.1.1.0.0 4\r\nmsg1\r\n",
                    sprintf("HMSG deliver.ord $sid %d %d\r\n%s\r\n", strlen($terminal), strlen($terminal), $terminal),
                ],
            ],
        );

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $client->jetStream()->subscribeOrderedConsumer('EVENTS', static function (): void {}, 'events.>')->await();

        for ($i = 0; $i < 8; $i++) {
            $client->processIncoming()->await();
        }

        $written = implode('', $transport->writes);
        self::assertSame(2, substr_count($written, '$JS.API.CONSUMER.CREATE.EVENTS'), 'a terminal status frame must recreate exactly once');
        self::assertSame(1, substr_count($written, '$JS.API.CONSUMER.DELETE.EVENTS'), 'only the replaced instance is deleted - no second recreate cascade');
    }

    /**
     * The by_start_sequence resume cursor ignores a malformed stream-seq token (int)-cast to 0: a
     * later recreate must restart from the last GENUINE in-order stream sequence + 1, not from an
     * initial-policy re-application (loss on \'new\', full re-replay on \'all\').
     */
    public function testOrderedConsumerZeroStreamSeqTokenDoesNotResetResumeCursor(): void
    {
        $createReply = static fn(string $name): string => (string) json_encode([
            'stream_name' => 'EVENTS',
            'name' => $name,
            'config' => ['deliver_subject' => 'deliver.ord', 'ack_policy' => 'none'],
        ], JSON_THROW_ON_ERROR);
        $deleteReply = '{"success":true}';

        $transport = new FakeTransport([self::INFO_2_12, "PONG\r\n"]);
        $this->orderedConsumerServer(
            $transport,
            onCreate: [
                static fn(string $rt): array => [self::muxMsg($rt, $createReply('ORD1'))],
                static fn(string $rt): array => [self::muxMsg($rt, $createReply('ORD2'))],
            ],
            onDelete: [
                static fn(string $rt): array => [self::muxMsg($rt, $deleteReply)],
            ],
            deliverEpochs: [
                static fn(int $sid): array => [
                    // In-order msg at STREAM seq 7 -> the resume cursor.
                    "MSG deliver.ord $sid \$JS.ACK.EVENTS.ORD1.1.7.1.0.0 2\r\nm1\r\n",
                    // Malformed stream-seq token "0" (consumer seq 2, in order): cursor must stay 7.
                    "MSG deliver.ord $sid \$JS.ACK.EVENTS.ORD1.2.0.2.0.0 2\r\nm0\r\n",
                    // Consumer-seq gap (9, expected 3) -> recreate from stream seq 7 + 1 = 8.
                    "MSG deliver.ord $sid \$JS.ACK.EVENTS.ORD1.9.30.9.0.0 2\r\nm9\r\n",
                ],
            ],
        );

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        $received = [];
        $client->jetStream()->subscribeOrderedConsumer('EVENTS', static function (NatsMessage $m) use (&$received): void {
            $received[] = $m->payload;
        }, 'events.>')->await();

        for ($i = 0; $i < 8; $i++) {
            $client->processIncoming()->await();
        }

        self::assertSame(['m1', 'm0'], $received);
        $written = implode('', $transport->writes);
        self::assertStringContainsString('"deliver_policy":"by_start_sequence"', $written);
        self::assertStringContainsString('"opt_start_seq":8', $written, 'the resume cursor must survive a zero stream-seq token');
    }

    /**
     * A recreate trigger that fires while stopOrderedConsumer() is still mid-teardown (its UNSUB
     * write in flight, the subscription therefore still locally registered) must observe the stop
     * latch and do NOTHING: no delete of the already-stopped instance, no fresh inbox, no
     * CONSUMER.CREATE - a stopped consumer stays stopped.
     */
    public function testRecreateTriggeredDuringStopTeardownDoesNotRecreate(): void
    {
        $createReply = static fn(string $name): string => (string) json_encode([
            'stream_name' => 'EVENTS',
            'name' => $name,
            'config' => ['deliver_subject' => 'deliver.ord', 'ack_policy' => 'none'],
        ], JSON_THROW_ON_ERROR);
        $deleteReply = '{"success":true}';

        $transport = new FakeTransport([self::INFO_2_12, "PONG\r\n"]);
        $this->orderedConsumerServer(
            $transport,
            onCreate: [
                static fn(string $rt): array => [self::muxMsg($rt, $createReply('ORD1'))],
            ],
            onDelete: [
                static fn(string $rt): array => [self::muxMsg($rt, $deleteReply)],
                static fn(string $rt): array => [self::muxMsg($rt, $deleteReply)],
            ],
        );
        // Park the stop's UNSUB write: the stop latch is set, but the deliver subscription is
        // still registered while the write is in flight - the race window for a late recreate.
        $transport->wedgeOnWriteContaining = 'UNSUB';

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 300, pingIntervalSeconds: 0), $transport));
        $client->connect()->await();

        $js = $client->jetStream();
        $received = [];
        $sid = $js->subscribeOrderedConsumer('EVENTS', static function (NatsMessage $m) use (&$received): void {
            $received[] = $m->payload;
        }, 'events.>')->await();

        // Start the stop; it parks inside its wedged UNSUB write with the latch already set.
        $stopFuture = $js->stopOrderedConsumer($sid);
        delay(0.02);

        // A terminal status frame lands NOW - dispatched to the still-registered handler, it
        // triggers the recreate path mid-stop.
        $terminal = "NATS/1.0 409 Consumer Deleted\r\n\r\n";
        $transport->pushReadChunk(sprintf("HMSG deliver.ord %d %d %d\r\n%s\r\n", $sid, strlen($terminal), strlen($terminal), $terminal));
        $client->processIncoming()->await();
        delay(0.02);

        $written = implode('', $transport->writes);
        self::assertSame(1, substr_count($written, '$JS.API.CONSUMER.CREATE.EVENTS'), 'a recreate triggered mid-stop must not create a replacement');
        self::assertSame(1, substr_count($written, 'SUB _INBOX.JS.ORD'), 'a recreate triggered mid-stop must not subscribe a fresh inbox');

        // Unwedge (close fails the parked write out) and let the stop finish its best-effort tail.
        $client->disconnect()->await();
        $stopFuture->await();

        self::assertSame([], $received);
    }

    /**
     * 3rd-round pin (deferral-rewind-duplicate-deliveries): the deferral rewind is guarded by
     * "the episode delivered NOTHING". Here the adopted candidate's create succeeded server-side
     * with a lost reply and REPLAYED one message to the handler during the create's own read-pump,
     * advancing lastStreamSeq past the survivor's position. The deferral must KEEP the adopted
     * state (skip the rewind): the surviving old consumer's post-reconnect frame for a stream
     * sequence the handler already saw is name-filtered - NOT re-delivered as a duplicate. The
     * deferral still releases the never-installed fresh inbox, so no orphan traffic can reach the
     * dispatch (or re-trigger recreates) through it after the reconnect.
     */
    public function testDeferralKeepsAdoptionWhenCandidateDeliveredSoSurvivorReplayIsNotDuplicated(): void
    {
        $createReply = static fn(string $name): string => (string) json_encode([
            'stream_name' => 'EVENTS',
            'name' => $name,
            'config' => ['deliver_subject' => 'deliver.ord', 'ack_policy' => 'none'],
        ], JSON_THROW_ON_ERROR);
        $deleteReply = '{"success":true}';

        $transport = new FakeTransport([self::INFO_2_12, "PONG\r\n"], blockWhenEmpty: true);

        $errors = [];
        $options = new NatsOptions(pingIntervalSeconds: 0, requestTimeoutMs: 100, errorListener: static function (\Throwable $e) use (&$errors): void {
            $errors[] = $e;
        });
        $client = $this->own(new NatsClient($options, $transport));
        $client->connect()->await();

        $connection = (new \ReflectionProperty(NatsClient::class, 'connection'))->getValue($client);
        self::assertIsObject($connection);
        $stateProp = new \ReflectionProperty($connection::class, 'state');

        $this->orderedConsumerServer(
            $transport,
            onCreate: [
                static fn(string $rt): array => [self::muxMsg($rt, $createReply('ORD1'))],
                // Recreate attempts are orchestrated by the wrapper below (2nd/3rd CREATE writes).
            ],
            onDelete: [
                // The episode's initial delete of ORD1 is ANSWERED but - scenario-wise - never took
                // effect server-side: ORD1 survives and resumes delivering after the reconnect.
                static fn(string $rt): array => [self::muxMsg($rt, $deleteReply)],
            ],
            deliverEpochs: [
                static fn(int $sid): array => [
                    "MSG deliver.ord $sid \$JS.ACK.EVENTS.ORD1.1.1.1.0.0 4\r\nmsg1\r\n",
                    // Gap (cseq 3, expected 2) -> recreate episode starts.
                    "MSG deliver.ord $sid \$JS.ACK.EVENTS.ORD1.3.4.3.0.0 4\r\nbad3\r\n",
                ],
            ],
        );

        // Wrapper over the harness responder: capture the rotated fresh inbox (the 2nd non-mux
        // SUB), and script the recreate attempts: attempt #1's create (2nd CREATE write) gets NO
        // reply but its candidate consumer REPLAYS one message on the fresh inbox (create
        // succeeded server-side, reply lost); attempt #2's create (3rd CREATE write) coincides
        // with the connection leaving Open, so it times out with the not-Open observation latched
        // and attempt #3 fails fast -> the deferral runs with the candidate already delivered.
        $inner = $transport->onWrite;
        $freshSid = null;
        $createWrites = 0;
        $transport->onWrite = static function (string $bytes) use ($inner, $connection, $stateProp, &$freshSid, &$createWrites): array {
            $frames = $inner !== null ? $inner($bytes) : [];
            $head = strtok($bytes, "\r\n");
            if ($head === false) {
                return $frames;
            }

            if (str_starts_with($head, 'SUB ')) {
                $parts = explode(' ', $head);
                $subject = $parts[1] ?? '';
                if (!str_ends_with($subject, '.*') && str_starts_with($subject, '_INBOX.JS.ORD')) {
                    // Ordered deliver inboxes: initial then rotated; remember the LATEST (rotation).
                    $rotated = (int) ($parts[2] ?? 0);
                    if ($freshSid === null || $rotated > $freshSid) {
                        $freshSid = $rotated;
                    }
                }

                return $frames;
            }

            if (str_contains($bytes, '$JS.API.CONSUMER.CREATE.EVENTS')) {
                ++$createWrites;
                if ($createWrites === 2 && preg_match('/"name":"(ord-[0-9a-f]+)"/', $bytes, $m) === 1) {
                    // Candidate replay: cseq 1 against the freshly reset expectation, stream seq 2
                    // (the survivor's next message) - delivered during the create's own read-pump.
                    $frames[] = "MSG deliver.fresh {$freshSid} \$JS.ACK.EVENTS.{$m[1]}.1.2.1.0.0 11\r\nmsg2-replay\r\n";
                }
                if ($createWrites === 3) {
                    // Attempt #2 coincides with the disconnect: its await times out while the
                    // connection is away from Open, latching the deferral observation.
                    $stateProp->setValue($connection, ConnectionState::Connecting);
                }
            }

            return $frames;
        };

        /** @var \ArrayObject<int, string> $received */
        $received = new \ArrayObject();
        $js = $client->jetStream();
        // A LONG idle heartbeat keeps the watchdog out: only the gap drives this episode.
        $sid = $js->subscribeOrderedConsumer('EVENTS', static function (NatsMessage $message) use ($received): void {
            $received->append($message->payload);
        }, 'events.>', 60_000_000_000)->await();

        $stops = (new \ReflectionProperty(JetStreamContext::class, 'orderedStops'))->getValue($js);
        self::assertIsArray($stops);
        self::assertInstanceOf(\Closure::class, $stops[$sid]);
        $watchdogState = (new \ReflectionFunction($stops[$sid]))->getStaticVariables()['state'] ?? null;
        self::assertInstanceOf(HeartbeatWatchdogState::class, $watchdogState);

        // Pump through gap -> recreate -> candidate replay -> disconnect -> deferral.
        $deadlineNs = hrtime(true) + 5_000_000_000;
        while (($createWrites < 3 || $watchdogState->recreateInFlight) && hrtime(true) < $deadlineNs) {
            try {
                $client->processIncoming(new \Amp\TimeoutCancellation(0.05))->await();
            } catch (\Amp\CancelledException|NatsException) {
                // Idle slice, or a fail-fast read while the connection is not Open.
            }
        }
        self::assertFalse($watchdogState->recreateInFlight, 'precondition: the deferred episode must settle');
        self::assertSame(['msg1', 'msg2-replay'], $received->getArrayCopy(), 'precondition: the candidate must have replayed one message during the episode');
        self::assertIsInt($freshSid);

        // Reconnect completes; the surviving OLD consumer resumes with the very stream sequence
        // the candidate already replayed (sseq 2). The kept adoption name-filters it: NO duplicate.
        $stateProp->setValue($connection, ConnectionState::Open);
        $transport->pushReadChunk("MSG deliver.ord $sid \$JS.ACK.EVENTS.ORD1.2.2.2.0.0 4\r\nmsg2\r\n");

        // The deferral dropped the never-installed fresh inbox: a stray heartbeat on it reporting
        // a huge tail must be inert - no delivery, no recreate storm through a dead subscription.
        $strayHb = NatsHeaders::toWireBlock(['Status' => '100', 'Description' => 'Idle Heartbeat', 'Nats-Last-Consumer' => '99']);
        $transport->pushReadChunk(sprintf("HMSG deliver.fresh %d %d %d\r\n%s\r\n", $freshSid, strlen($strayHb), strlen($strayHb), $strayHb));

        $graceDeadlineNs = hrtime(true) + 400_000_000;
        while (hrtime(true) < $graceDeadlineNs) {
            try {
                $client->processIncoming(new \Amp\TimeoutCancellation(0.05))->await();
            } catch (\Amp\CancelledException) {
                // Idle slice.
            }
        }

        $client->disconnect()->await();

        self::assertSame(['msg1', 'msg2-replay'], $received->getArrayCopy(), 'the survivor\'s replayed stream sequence must be name-filtered, never re-delivered as a duplicate');
        self::assertSame(3, $createWrites, 'the dropped fresh inbox must not re-trigger recreates after reconnect');
        self::assertSame([], $errors, 'the deferred episode must stay silent');
    }

    /**
     * 3rd-round pin (ondefunct-race-resurrects-unstoppable-consumer): onDefunct latches
     * $state->stopped FIRST. A plain unsubscribe while a recreate is PARKED in its
     * CONSUMER.CREATE await lets the watchdog's defunct tick run mid-recreate; when the create
     * reply is then released, the resumed recreate must observe the latch and TEAR DOWN the fresh
     * instance (UNSUB its rotated inbox, best-effort delete the created consumer) instead of
     * installing it - a defunct consumer must never come back as an unstoppable zombie.
     */
    public function testDefunctTickDuringParkedRecreateCreatePreventsInstall(): void
    {
        $createReply = static fn(string $name): string => (string) json_encode([
            'stream_name' => 'EVENTS',
            'name' => $name,
            'config' => ['deliver_subject' => 'deliver.ord', 'ack_policy' => 'none'],
        ], JSON_THROW_ON_ERROR);
        $deleteReply = '{"success":true}';

        // NON-blocking transport: an idle read yields immediately, so the parked create's own
        // read-pump keeps the event loop turning - queued tasks, the watchdog timer, and the
        // delayed reply release below all run WHILE the dispatch fiber is parked in the create.
        $transport = new FakeTransport([self::INFO_2_12, "PONG\r\n"]);

        $parkedReplyTo = null;
        $this->orderedConsumerServer(
            $transport,
            onCreate: [
                static fn(string $rt): array => [self::muxMsg($rt, $createReply('ORD1'))],
                // The recreate's create: WITHHOLD the reply (park), remember where to send it later.
                static function (string $rt) use (&$parkedReplyTo): array {
                    $parkedReplyTo = $rt;

                    return [];
                },
            ],
            onDelete: [
                static fn(string $rt): array => [self::muxMsg($rt, $deleteReply)],
                static fn(string $rt): array => [self::muxMsg($rt, $deleteReply)],
                static fn(string $rt): array => [self::muxMsg($rt, $deleteReply)],
            ],
            deliverEpochs: [
                static fn(int $sid): array => [
                    "MSG deliver.ord $sid \$JS.ACK.EVENTS.ORD1.1.1.1.0.0 4\r\nmsg1\r\n",
                    // Gap (cseq 3, expected 2) -> the recreate starts and parks in its create await.
                    "MSG deliver.ord $sid \$JS.ACK.EVENTS.ORD1.3.4.3.0.0 4\r\nbad3\r\n",
                ],
            ],
        );

        // Long request timeout keeps the create parked for the whole orchestration; a short idle
        // heartbeat makes the watchdog tick (and its defunct discovery) prompt.
        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 2000, pingIntervalSeconds: 0), $transport));
        $client->connect()->await();

        $js = $client->jetStream();
        $received = [];
        $sid = $js->subscribeOrderedConsumer('EVENTS', static function (NatsMessage $m) use (&$received): void {
            $received[] = $m->payload;
        }, 'events.>', 50_000_000)->await();

        // Wire-driven orchestration (no wall-clock race, mirrors the stop-during-recreate test):
        // track the rotated fresh inbox sid, and the moment the recreate's CONSUMER.CREATE (the
        // 2nd overall) is written - i.e. the recreate is parked in that await - queue the plain
        // unsubscribe of the deliver sid and schedule the create reply's release for AFTER the
        // 50ms-interval watchdog tick has discovered the dead sid and run onDefunct.
        $inner = $transport->onWrite;
        $freshSid = null;
        $createWrites = 0;
        $transport->onWrite = static function (string $bytes) use ($inner, $client, $transport, $sid, $createReply, &$freshSid, &$createWrites, &$parkedReplyTo): array {
            $frames = $inner !== null ? $inner($bytes) : [];
            $head = strtok($bytes, "\r\n");
            if ($head === false) {
                return $frames;
            }

            if (str_starts_with($head, 'SUB _INBOX.JS.ORD')) {
                $parts = explode(' ', $head);
                $subSid = (int) ($parts[2] ?? 0);
                if ($freshSid === null || $subSid > $freshSid) {
                    $freshSid = $subSid;
                }

                return $frames;
            }

            // The initial CREATE predates this wrapper, so the FIRST create it observes is the
            // recreate's parked attempt (mirrors the stop-during-recreate test's counting).
            if (str_contains($bytes, '$JS.API.CONSUMER.CREATE.EVENTS') && ++$createWrites === 1) {
                EventLoop::queue(static function () use ($client, $sid): void {
                    $client->unsubscribe($sid)->await();
                });
                // Release the withheld reply well after the next watchdog tick (<= 100ms) has run
                // the defunct cleanup, and well before the 2s request timeout.
                EventLoop::delay(0.4, static function () use ($transport, $createReply, &$parkedReplyTo): void {
                    if (is_string($parkedReplyTo)) {
                        $transport->pushReadChunk(self::muxMsg($parkedReplyTo, $createReply('ORDX')));
                    }
                });
            }

            return $frames;
        };

        // One pump delivers msg1 + the gap and blocks through the whole saga: recreate parks in
        // the withheld create, the queued unsubscribe lands, the watchdog tick runs onDefunct
        // (latching the stop + best-effort delete), the delayed release resumes the create - and
        // the resumed recreate must tear the fresh instance down instead of installing it.
        $deadlineNs = hrtime(true) + 5_000_000_000;
        while (!str_contains(implode('', $transport->writes), '$JS.API.CONSUMER.DELETE.EVENTS.ORDX')   && hrtime(true) < $deadlineNs) {
            try {
                $client->processIncoming(new \Amp\TimeoutCancellation(0.1))->await();
            } catch (\Amp\CancelledException) {
                // Idle slice.
            }
            delay(0.01);
        }

        self::assertIsString($parkedReplyTo, 'precondition: the recreate must have parked in its create await');
        self::assertIsInt($freshSid);
        $defunctDeletes = array_values(array_filter(
            $transport->writes,
            static fn(string $w): bool => str_contains($w, '$JS.API.CONSUMER.DELETE.EVENTS.ord-'),
        ));
        self::assertNotSame([], $defunctDeletes, 'precondition: the defunct tick must have best-effort deleted the adopted candidate');

        $written = implode('', $transport->writes);
        // Teardown, not install: the fresh inbox is released and the just-created instance deleted.
        self::assertStringContainsString("UNSUB {$freshSid}\r\n", $written, 'the never-installed fresh inbox must be unsubscribed');
        self::assertStringContainsString('$JS.API.CONSUMER.DELETE.EVENTS.ORDX', $written, 'the created-but-not-installed instance must be best-effort deleted');
        self::assertSame(0, $this->countRepeatTimers(), 'no watchdog may be re-armed for a defunct consumer');

        // And nothing may deliver through the fresh inbox: a post-release frame on it is inert.
        $transport->pushReadChunk("MSG deliver.fresh {$freshSid} \$JS.ACK.EVENTS.ORDX.1.9.1.0.0 5\r\nnope!\r\n");
        $graceDeadlineNs = hrtime(true) + 200_000_000;
        while (hrtime(true) < $graceDeadlineNs) {
            try {
                $client->processIncoming(new \Amp\TimeoutCancellation(0.05))->await();
            } catch (\Amp\CancelledException) {
                // Idle slice.
            }
        }

        $client->disconnect()->await();

        self::assertSame(['msg1'], $received, 'a defunct consumer must never resurrect and deliver');
        self::assertSame(2, substr_count($written, '$JS.API.CONSUMER.CREATE.EVENTS'), 'no further recreate may run after the defunct stop');
    }

    // ─── A busy handler is not a silent consumer (#454) ──────────────────

    /** @return iterable<string, array{bool}> */
    public static function orderedDeliveryForms(): iterable
    {
        yield 'with ACK metadata' => [true];
        yield 'without ACK metadata' => [false];
    }

    /**
     * Frames behind a running handler wait unread, so their silence says nothing about the consumer: it must not be
     * made again while the call runs, and the next message waits for it (#454).
     */
    #[DataProvider('orderedDeliveryForms')]
    public function testABusyOrderedHandlerIsNotTakenForASilentConsumer(bool $withAckMetadata): void
    {
        $log = [];
        $errors = [];
        $transport = new FakeTransport([self::INFO_2_12, "PONG\r\n"], blockWhenEmpty: true);
        $this->replayingOrderedServer($transport, $log, 2);
        $client = $this->own(new NatsClient(new NatsOptions(pingIntervalSeconds: 0, errorListener: static function (\Throwable $e) use (&$errors): void {
            $errors[] = $e->getMessage();
        }), $transport));
        $client->connect()->await();
        $client->jetStream()->subscribeOrderedConsumer('EVENTS', static function (NatsMessage $message) use (&$log): void {
            $log[] = 'start ' . $message->payload;
            if ($message->payload === 'msg1') {
                delay(self::BUSY_HANDLER_S);
            }
            $log[] = 'end ' . $message->payload;
        }, null, self::BUSY_HEARTBEAT_NS)->await();

        $transport->pushReadChunk($withAckMetadata
            ? self::orderedDelivery(2, 'ORD1', 1, 1, 'msg1') . self::orderedDelivery(2, 'ORD1', 2, 2, 'msg2')
            : "MSG deliver.ord 2 4\r\nmsg1\r\nMSG deliver.ord 2 4\r\nmsg2\r\n");
        self::readUntilLogged($client, $log, 'end msg2');

        self::assertSame(['start msg1', 'end msg1', 'start msg2', 'end msg2'], $log);
        self::assertSame([], $errors);
        $client->disconnect()->await();
    }

    /** @return iterable<string, array{bool}> */
    public static function busyHandlerOutcomes(): iterable
    {
        yield 'the handler returns' => [false];
        yield 'the handler throws' => [true];
    }

    /** The silence is counted from the end of the call, so a consumer that died meanwhile is made again (#454). */
    #[DataProvider('busyHandlerOutcomes')]
    public function testAnOrderedConsumerThatDiesBehindABusyHandlerIsMadeAgainAfterIt(bool $handlerThrows): void
    {
        $log = [];
        $errors = [];
        $endOfFirstNs = 0;
        $startOfSecondNs = 0;
        $transport = new FakeTransport([self::INFO_2_12, "PONG\r\n"], blockWhenEmpty: true);
        $this->replayingOrderedServer($transport, $log, 2);
        $client = $this->own(new NatsClient(new NatsOptions(pingIntervalSeconds: 0, errorListener: static function (\Throwable $e) use (&$errors): void {
            $errors[] = $e->getMessage();
        }), $transport));
        $client->connect()->await();
        $client->jetStream()->subscribeOrderedConsumer('EVENTS', static function (NatsMessage $message) use (&$log, &$endOfFirstNs, &$startOfSecondNs, $handlerThrows): void {
            $log[] = 'start ' . $message->payload;
            if ($message->payload !== 'msg1') {
                $startOfSecondNs = hrtime(true);
                $log[] = 'end ' . $message->payload;

                return;
            }

            self::busyHandlerCall();
            $log[] = 'end ' . $message->payload;
            $endOfFirstNs = hrtime(true);
            if ($handlerThrows) {
                throw new \DomainException('the handler gave up');
            }
        }, null, self::BUSY_HEARTBEAT_NS)->await();

        $transport->pushReadChunk(self::orderedDelivery(2, 'ORD1', 1, 1, 'msg1'));
        self::readUntilLogged($client, $log, 'end msg2');

        self::assertSame(['start msg1', 'end msg1', 'DELETE', 'CREATE from 2', 'start msg2', 'end msg2'], $log);
        self::assertGreaterThanOrEqual(2 * self::BUSY_HEARTBEAT_NS, $startOfSecondNs - $endOfFirstNs, 'two whole intervals of silence after the call');
        self::assertSame([], $errors);
        $client->disconnect()->await();
    }

    /** @return iterable<string, array{bool, bool}> */
    public static function busyPushConsumers(): iterable
    {
        yield 'durable, alive' => [false, true];
        yield 'durable, silent' => [false, false];
        yield 'ephemeral, alive' => [true, true];
        yield 'ephemeral, silent' => [true, false];
    }

    /**
     * A consumer the caller owns is not reported as stalled because its handler is busy: the heartbeat of a live one
     * waits behind the call, and a silent one is reported once, two intervals after the call (#454).
     */
    #[DataProvider('busyPushConsumers')]
    public function testAPushConsumerIsNotReportedNotActiveWhileItsHandlerRuns(bool $ephemeral, bool $alive): void
    {
        $log = [];
        $endNs = 0;
        $reportNs = 0;
        $createReply = '{"stream_name":"EVENTS","name":"PROC","config":{"deliver_subject":"deliver.push"}}';
        $transport = new FakeTransport([self::INFO_2_12, "PONG\r\n"], blockWhenEmpty: true);
        $this->muxReplies($transport, [self::muxMsg('_INBOX.a', $createReply)]);
        $client = $this->own(new NatsClient(new NatsOptions(pingIntervalSeconds: 0, errorListener: static function (\Throwable $e) use (&$log, &$reportNs): void {
            $log[] = str_contains($e->getMessage(), 'is not active') ? 'not active' : $e->getMessage();
            $reportNs = hrtime(true);
        }), $transport));
        $client->connect()->await();

        $handler = static function (NatsMessage $message) use (&$log, &$endNs): void {
            $log[] = 'start ' . $message->payload;
            self::busyHandlerCall();
            $log[] = 'end ' . $message->payload;
            $endNs = hrtime(true);
        };
        $options = ['idle_heartbeat' => self::BUSY_HEARTBEAT_NS];
        $ephemeral
            ? $client->jetStream()->subscribeEphemeralPushConsumer('EVENTS', $handler, 'deliver.push', null, $options)->await()
            : $client->jetStream()->subscribePushConsumer('EVENTS', 'PROC', $handler, 'deliver.push', null, $options)->await();

        $heartbeat = NatsHeaders::toWireBlock(['Status' => '100', 'Description' => 'Idle Heartbeat', 'Nats-Last-Consumer' => '1']);
        $transport->pushReadChunk(
            "MSG deliver.push 2 \$JS.ACK.EVENTS.PROC.1.1.1.0.0 4\r\nmsg1\r\n"
            . ($alive ? sprintf("HMSG deliver.push 2 %d %d\r\n%s\r\n", strlen($heartbeat), strlen($heartbeat), $heartbeat) : ''),
        );
        self::readUntilLogged($client, $log, 'end msg1');

        if ($alive) {
            self::assertSame(['start msg1', 'end msg1'], $log);
        } else {
            self::readUntilLogged($client, $log, 'not active');
            // Four more intervals: one report per silence.
            delay(4 * self::BUSY_HEARTBEAT_NS / 1_000_000_000);
            self::assertSame(['start msg1', 'end msg1', 'not active'], $log);
            self::assertGreaterThanOrEqual(2 * self::BUSY_HEARTBEAT_NS, $reportNs - $endNs, 'two whole intervals of silence after the call');
        }

        $client->disconnect()->await();
    }

    /**
     * A server for one ordered consumer of the stream EVENTS. It names each consumer as it is asked to (ORD1 when the
     * request has no name) and, for a consumer made again, replays from the start sequence asked for to stream
     * sequence $lastStreamSequence behind its reply. Every CONSUMER.DELETE and every CREATE after the first lands in
     * $log.
     *
     * @param list<string> $log
     */
    private function replayingOrderedServer(FakeTransport $transport, array &$log, int $lastStreamSequence): void
    {
        $deliverSid = 0;
        $creates = 0;
        $transport->onWrite = static function (string $bytes) use (&$log, &$deliverSid, &$creates, $lastStreamSequence): array {
            $head = (string) strtok($bytes, "\r\n");
            if (str_starts_with($head, 'SUB ') && !str_contains($head, '.* ')) {
                $deliverSid = (int) explode(' ', $head)[2];
            }

            $replyTo = self::requestReplyTo($bytes);
            if (str_contains($head, '$JS.API.CONSUMER.DELETE.')) {
                $log[] = 'DELETE';

                return [self::muxMsg($replyTo, '{"success":true}')];
            }

            if (str_contains($bytes, '$JS.API.STREAM.INFO.')) {
                return [self::noStreamLookup($replyTo)];
            }
            if (!str_contains($head, '$JS.API.CONSUMER.CREATE.')) {
                return [];
            }

            $config = json_decode(substr($bytes, strlen($head) + 2, -2), true, 512, JSON_THROW_ON_ERROR)['config'];
            $name = (string) ($config['name'] ?? 'ORD1');
            $frames = [self::muxMsg($replyTo, json_encode(['stream_name' => 'EVENTS', 'name' => $name, 'config' => ['ack_policy' => 'none']], JSON_THROW_ON_ERROR))];

            if (++$creates > 1) {
                $from = (int) ($config['opt_start_seq'] ?? 1);
                $log[] = 'CREATE from ' . $from;
                for ($sequence = $from; $sequence <= $lastStreamSequence; $sequence++) {
                    $frames[] = self::orderedDelivery($deliverSid, $name, $sequence, $sequence - $from + 1, 'msg' . $sequence);
                }
            }

            // One read, as a server's replay often arrives with the reply that announces its consumer (#446).
            return [implode('', $frames)];
        };
    }

    /**
     * A busy handler call that blocks the loop for its last 60 ms, more than one interval. No watchdog tick runs then,
     * so a clock that a tick set during the call is clearly older than one set when the call ended.
     */
    private static function busyHandlerCall(): void
    {
        delay(self::BUSY_HANDLER_S - 0.06);
        usleep(60_000);
    }

    /**
     * Reads in slices until $log has $entry: a read already waiting on FakeTransport is not woken by a chunk pushed
     * after it began. Gives up after 3 s, so that the assertion on the log says what is missing.
     *
     * @param list<string> $log
     */
    private static function readUntilLogged(NatsClient $client, array &$log, string $entry): void
    {
        $deadlineNs = hrtime(true) + 3_000_000_000;
        while (!in_array($entry, $log, true) && hrtime(true) < $deadlineNs) {
            try {
                $client->processIncoming(new TimeoutCancellation(0.005))->await();
            } catch (CancelledException) {
                // An idle slice that was spent waiting for another fiber's read.
            } catch (\DomainException) {
                // Thrown by a handler under test: your own read rethrows it.
            }
        }
    }

    // ─── A consumer made again starts where the lost one stood (#462) ───

    /**
     * The caller's policy, `delivered.stream_seq` of the first CREATE reply, and the start point a consumer made
     * again before any delivery asks for.
     *
     * @return iterable<string, array{array<string, mixed>, int|null, array<string, mixed>}>
     */
    public static function recreatesBeforeTheFirstMessage(): iterable
    {
        yield 'new' => [['deliver_policy' => 'new'], 7, ['deliver_policy' => 'by_start_sequence', 'opt_start_seq' => 8]];
        yield 'new, empty stream' => [['deliver_policy' => 'new'], 0, ['deliver_policy' => 'by_start_sequence', 'opt_start_seq' => 1]];
        yield 'new, reply without delivered' => [['deliver_policy' => 'new'], null, ['deliver_policy' => 'new']];
        yield 'last' => [['deliver_policy' => 'last'], 7, ['deliver_policy' => 'last']];
        yield 'last_per_subject' => [['deliver_policy' => 'last_per_subject'], 7, ['deliver_policy' => 'last_per_subject']];
        yield 'all' => [['deliver_policy' => 'all'], 7, ['deliver_policy' => 'all']];
        $byTime = ['deliver_policy' => 'by_start_time', 'opt_start_time' => '2026-01-01T00:00:00Z'];
        yield 'by_start_time' => [$byTime, 7, $byTime];
        $bySequence = ['deliver_policy' => 'by_start_sequence', 'opt_start_seq' => 3];
        yield 'by_start_sequence' => [$bySequence, 7, $bySequence];
    }

    /**
     * A `new` consumer lost before its first message is made again behind where it began, since `new` would skip what
     * was published meanwhile. Every other policy is applied again as it is.
     *
     * @param array<string, mixed> $options
     * @param array<string, mixed> $startPoint
     */
    #[DataProvider('recreatesBeforeTheFirstMessage')]
    public function testAnOrderedConsumerLostBeforeItsFirstMessageIsMadeAgainWhereItBegan(array $options, ?int $delivered, array $startPoint): void
    {
        // A `new` consumer began behind $delivered, so the stream holds that much: a shorter one would be another.
        $server = new OrderedRecreateServer($options['deliver_policy'] === 'new' ? (int) $delivered : 0);
        $server->firstDelivered = $delivered;
        $client = $this->clientReadingInALoop($server);
        $client->jetStream()->subscribeOrderedConsumer('EVENTS', static function (NatsMessage $message): void {}, null, self::BUSY_HEARTBEAT_NS, $options)->await();

        self::waitUntil(static fn(): bool => count($server->creates) >= 3);

        $askedFor = static fn(array $config): array => array_intersect_key($config, ['deliver_policy' => true, 'opt_start_seq' => true, 'opt_start_time' => true]);
        self::assertEquals([$startPoint, $startPoint], array_map($askedFor, array_slice($server->creates, 1, 2)));
        $client->disconnect()->await();
    }

    /**
     * The caller's policy, whether the lost consumer had handed a first message over, and what the handler gets.
     *
     * @return iterable<string, array{array<string, mixed>, bool, list<string>}>
     */
    public static function oldMessagesInFrontOfTheDeleteReply(): iterable
    {
        $inOrder = static fn(int ...$sequences): array => array_merge(...array_map(
            static fn(int $sequence): array => ['start msg' . $sequence, 'end msg' . $sequence],
            $sequences,
        ));
        yield 'after a first message' => [['deliver_policy' => 'all'], true, $inOrder(1, 2, 3, 4)];
        yield 'as the first messages of a new consumer' => [['deliver_policy' => 'new'], false, $inOrder(2, 3, 4)];
    }

    /**
     * Messages of the consumer being replaced can still arrive while the recreate waits for the answer to its DELETE.
     * The new consumer starts behind them, and is made only once the handler has returned from them, so each message
     * is handed over once and one call ends before the next begins.
     *
     * @param array<string, mixed> $options
     * @param list<string> $expected
     */
    #[DataProvider('oldMessagesInFrontOfTheDeleteReply')]
    public function testMessagesOfTheReplacedConsumerAreHandedOverOnceAndOneAtATime(array $options, bool $afterAFirstMessage, array $expected): void
    {
        $server = new OrderedRecreateServer(4);
        $server->firstDelivered = $afterAFirstMessage ? 0 : 1;
        $server->inFrontOfTheDeleteReply = [2, 3];
        $client = $this->clientReadingInALoop($server);
        $log = [];
        $client->jetStream()->subscribeOrderedConsumer('EVENTS', static function (NatsMessage $message) use (&$log): void {
            $log[] = 'start ' . $message->payload;
            // msg3 is queued behind msg2 and starts as soon as msg2 returns, before the recreate goes on.
            delay(match ($message->payload) {
                'msg2' => self::BUSY_HANDLER_S,
                'msg3' => 0.05,
                default => 0.0,
            });
            $log[] = 'end ' . $message->payload;
        }, null, self::BUSY_HEARTBEAT_NS, $options)->await();
        if ($afterAFirstMessage) {
            $server->deliver(1);
        }

        self::waitUntil(static function () use (&$log): bool {
            return in_array('end msg4', $log, true);
        });

        self::assertSame($expected, $log);
        self::assertSame(4, $server->creates[1]['opt_start_seq'] ?? null, 'the new consumer starts behind what was handed over');
        $client->disconnect()->await();
    }

    /**
     * A handler that makes a request reads the socket itself, so a new consumer made while it runs could deliver into
     * that read, behind the very call that waits for the reply. The handler comes back.
     *
     * @param array<string, mixed> $options
     * @param list<string> $expected
     */
    #[DataProvider('oldMessagesInFrontOfTheDeleteReply')]
    public function testAHandlerThatMakesARequestWhileItsConsumerIsMadeAgainComesBack(array $options, bool $afterAFirstMessage, array $expected): void
    {
        $server = new OrderedRecreateServer(4);
        $server->firstDelivered = $afterAFirstMessage ? 0 : 1;
        $server->inFrontOfTheDeleteReply = [2, 3];
        $server->askSubject = 'svc.ask';
        $client = $this->clientReadingInALoop($server);
        $log = [];
        $client->jetStream()->subscribeOrderedConsumer('EVENTS', static function (NatsMessage $message) use ($client, &$log): void {
            $log[] = 'start ' . $message->payload;
            if ($message->payload === 'msg2') {
                delay(self::BUSY_HANDLER_S);
                $client->request('svc.ask', 'question')->await();
            }
            $log[] = 'end ' . $message->payload;
        }, null, self::BUSY_HEARTBEAT_NS, $options)->await();
        if ($afterAFirstMessage) {
            $server->deliver(1);
        }

        self::waitUntil(static function () use (&$log): bool {
            return in_array('end msg4', $log, true);
        });

        self::assertSame($expected, $log);
        self::assertSame(4, $server->creates[1]['opt_start_seq'] ?? null, 'the new consumer starts behind what was handed over');
        $client->disconnect()->await();
    }

    /** The end of a call wakes the recreate that waits for it, also when the handler throws. */
    public function testARecreateGoesOnAfterTheCallItWaitsForThrows(): void
    {
        $server = new OrderedRecreateServer(4);
        // One message only: a call behind the throwing one would wake the recreate as it returns.
        $server->inFrontOfTheDeleteReply = [2];
        $client = $this->clientReadingInALoop($server);
        $log = [];
        $client->jetStream()->subscribeOrderedConsumer('EVENTS', static function (NatsMessage $message) use (&$log): void {
            $log[] = 'start ' . $message->payload;
            if ($message->payload === 'msg2') {
                delay(self::BUSY_HANDLER_S);

                throw new \DomainException('the handler gave up');
            }
            $log[] = 'end ' . $message->payload;
        }, null, self::BUSY_HEARTBEAT_NS)->await();
        $server->deliver(1);

        self::waitUntil(static function () use (&$log): bool {
            return in_array('end msg4', $log, true);
        });

        self::assertSame(['start msg1', 'end msg1', 'start msg2', 'start msg3', 'end msg3', 'start msg4', 'end msg4'], $log);
        $client->disconnect()->await();
    }

    /**
     * An attempt whose CREATE reply is lost can have handed messages over, and can still be handing them over when
     * the next attempt is due. That attempt starts behind them.
     */
    public function testAReplayWhoseCreateReplyWasLostIsNotHandedOverAgain(): void
    {
        $server = new OrderedRecreateServer(3);
        $server->firstDelivered = 1;
        $server->lostReply = 2;
        // The handler outlasts the request of the lost attempt and the pause before the next one.
        $client = $this->clientReadingInALoop($server, requestTimeoutMs: 150);
        $log = [];
        $client->jetStream()->subscribeOrderedConsumer('EVENTS', static function (NatsMessage $message) use (&$log): void {
            $log[] = 'start ' . $message->payload;
            delay($message->payload === 'msg2' ? self::BUSY_HANDLER_S : 0.05);
            $log[] = 'end ' . $message->payload;
        }, null, self::BUSY_HEARTBEAT_NS, ['deliver_policy' => 'new'])->await();

        self::waitUntil(static function () use ($server, &$log): bool {
            return count($server->creates) >= 3 && in_array('end msg3', $log, true);
        });
        // What the third CREATE replays comes with its reply: give it the time to be handed over.
        delay(0.1);

        self::assertSame(['start msg2', 'end msg2', 'start msg3', 'end msg3'], $log);
        self::assertSame(4, $server->creates[2]['opt_start_seq'] ?? null, 'behind what the lost attempt handed over');
        $client->disconnect()->await();
    }

    /**
     * A stop that comes while the recreate waits for the handler ends the consumer: nothing is handed over after it,
     * and nothing is left subscribed or on the server.
     */
    public function testNothingIsHandedOverAfterAStopThatComesWhileARecreateWaitsForTheHandler(): void
    {
        $server = new OrderedRecreateServer(4);
        $server->inFrontOfTheDeleteReply = [2, 3];
        $client = $this->clientReadingInALoop($server);
        $js = $client->jetStream();
        $log = [];
        $sid = $js->subscribeOrderedConsumer('EVENTS', static function (NatsMessage $message) use (&$log): void {
            $log[] = 'start ' . $message->payload;
            delay($message->payload === 'msg2' ? self::BUSY_HANDLER_S : 0.0);
            $log[] = 'end ' . $message->payload;
        }, null, self::BUSY_HEARTBEAT_NS)->await();
        $server->deliver(1);
        $inboxes = static fn(): array => $server->transport->controlLinesStartingWith('SUB _INBOX.JS.ORD.');

        // The recreate has subscribed the new consumer's inbox, and msg2 is still being handled.
        self::waitUntil(static function () use ($inboxes, &$log): bool {
            return count($inboxes()) === 2 && in_array('start msg2', $log, true);
        });
        delay(0.05);
        self::assertNotContains('end msg2', $log, 'precondition: the stop comes during the call');
        $js->stopOrderedConsumer($sid)->await();
        self::waitUntil(static fn(): bool => count($server->creates) >= 2 && array_diff($server->consumers, $server->deleted) === []);
        delay(0.05);

        self::assertSame(['start msg1', 'end msg1', 'start msg2', 'end msg2'], $log);
        foreach ($inboxes() as $line) {
            $inboxSid = explode(' ', $line)[2];
            self::assertContains('UNSUB ' . $inboxSid, $server->transport->controlLines(), $line);
        }
        self::assertSame([], array_values(array_diff($server->consumers, $server->deleted)), 'no consumer is left on the server');
        self::assertCount(2, $server->creates);
        $client->disconnect()->await();
    }

    // ─── A stream made again under its name is not read by the old sequence (#464) ───

    /**
     * The caller's policy, how many of the stream's four messages the first consumer hands over, what becomes of the
     * stream, and the start point the consumer made again asks for.
     *
     * @return iterable<string, array{array<string, mixed>, int, \Closure(OrderedRecreateServer): void, array<string, mixed>}>
     */
    public static function streamsMetByAConsumerMadeAgain(): iterable
    {
        $endsEarlier = static function (OrderedRecreateServer $server): void {
            $server->lastSequence = 2;
        };
        $madeLater = static function (OrderedRecreateServer $server): void {
            $server->makeStreamAgain(10);
        };
        // Half a second after the first consumer. The server leaves trailing zeros out, so as text this sorts first.
        $madeInTheSameSecond = static function (OrderedRecreateServer $server): void {
            $server->makeStreamAgain(10);
            $server->streamCreated = '2026-01-01T00:00:10.5Z';
        };
        $unchanged = static function (OrderedRecreateServer $server): void {};
        $aMirrorWithBothSigns = static function (OrderedRecreateServer $server): void {
            $server->makeStreamAgain(2);
            $server->mirror = true;
        };
        // One nanosecond behind the fourth message, and the time the first consumer was created.
        $behindTheLast = ['deliver_policy' => 'by_start_time', 'opt_start_time' => '2026-01-01T00:01:44.000000006Z'];
        $sinceTheConsumer = ['deliver_policy' => 'by_start_time', 'opt_start_time' => OrderedRecreateServer::time(10)];
        $bySequence = static fn(int $sequence): array => ['deliver_policy' => 'by_start_sequence', 'opt_start_seq' => $sequence];
        $all = ['deliver_policy' => 'all'];
        $new = ['deliver_policy' => 'new'];
        $beyondTheEnd = $bySequence(100);

        yield 'ends below what was read, created the same' => [$all, 4, $endsEarlier, $behindTheLast];
        yield 'made later, ends past what was read' => [$all, 4, $madeLater, $behindTheLast];
        yield 'made later within the same second, which only a parsed time shows' => [$all, 4, $madeInTheSameSecond, $behindTheLast];
        yield 'new, nothing handed over, ends below where it began' => [$new, 0, $endsEarlier, $sinceTheConsumer];
        yield 'new, nothing handed over, made later' => [$new, 0, $madeLater, $sinceTheConsumer];
        yield "caller's start sequence, nothing handed over, made later" => [$beyondTheEnd, 0, $madeLater, $sinceTheConsumer];
        yield 'the same stream' => [$all, 4, $unchanged, $bySequence(5)];
        yield 'a mirror with both signs' => [$all, 4, $aMirrorWithBothSigns, $bySequence(5)];
        yield "caller's start sequence beyond the end of the same stream" => [$beyondTheEnd, 0, $unchanged, $beyondTheEnd];
    }

    /**
     * A stream that ends below what was read, or was made after the consumer, is another one: the consumer made again
     * starts by time, right behind the last message handed over, or since the lost consumer was created.
     *
     * @param array<string, mixed> $options
     * @param \Closure(OrderedRecreateServer): void $change
     * @param array<string, mixed> $startPoint
     */
    #[DataProvider('streamsMetByAConsumerMadeAgain')]
    public function testAConsumerMadeAgainStartsByTimeOnlyOnAStreamThatIsNotTheOneItRead(array $options, int $handedOver, \Closure $change, array $startPoint): void
    {
        $server = new OrderedRecreateServer(4);
        $server->firstDelivered = 4;
        $client = $this->clientReadingInALoop($server);
        $got = $this->payloadsOfAnOrderedConsumer($client, $options);
        $this->deliverFirst($server, $got, $handedOver);
        $change($server);

        self::waitUntil(static fn(): bool => count($server->creates) >= 2);

        self::assertEquals($startPoint, self::startPointOf($server->creates[1] ?? []));
        $client->disconnect()->await();
    }

    /** @return iterable<string, array{array<string, mixed>}> */
    public static function policiesThatDoNotStartBySequence(): iterable
    {
        yield 'all' => [['deliver_policy' => 'all']];
        yield 'last_per_subject' => [['deliver_policy' => 'last_per_subject']];
    }

    /**
     * A consumer that would not start by sequence asks nothing about the stream.
     *
     * @param array<string, mixed> $options
     */
    #[DataProvider('policiesThatDoNotStartBySequence')]
    public function testTheStreamIsNotLookedUpForAStartThatIsNotBySequence(array $options): void
    {
        $server = new OrderedRecreateServer(0);
        $client = $this->clientReadingInALoop($server);
        $this->payloadsOfAnOrderedConsumer($client, $options);

        self::waitUntil(static fn(): bool => count($server->creates) >= 3);

        self::assertGreaterThanOrEqual(3, count($server->creates));
        self::assertSame(0, $server->streamInfoRequests);
        $client->disconnect()->await();
    }

    /**
     * The reply to the lookup can be older than a message handed over while it was under way, so the stream's end is
     * compared with what had been read before the request.
     */
    public function testAMessageHandedOverDuringTheLookupDoesNotMakeItAnotherStream(): void
    {
        $server = new OrderedRecreateServer(1);
        $server->inFrontOfTheStreamInfoReply = [2];
        $client = $this->clientReadingInALoop($server);
        $got = $this->payloadsOfAnOrderedConsumer($client);
        $this->deliverFirst($server, $got, 1);

        self::waitUntil(static fn(): bool => count($server->creates) >= 2);

        self::assertSame(['msg1', 'msg2'], $got->getArrayCopy());
        self::assertEquals(['deliver_policy' => 'by_start_sequence', 'opt_start_seq' => 3], self::startPointOf($server->creates[1] ?? []));
        $client->disconnect()->await();
    }

    /** The time to start at is that of the last message handed over once the handler has returned. */
    public function testAStartByTimeIsBehindWhatWasHandedOverWhileTheRecreateWaitedForTheHandler(): void
    {
        $server = new OrderedRecreateServer(4);
        $server->inFrontOfTheStreamInfoReply = [2, 3];
        $client = $this->clientReadingInALoop($server);
        $got = $this->payloadsOfAnOrderedConsumer($client, [], static function (string $payload): void {
            delay($payload === 'msg2' ? self::BUSY_HANDLER_S : 0.0);
        });
        $this->deliverFirst($server, $got, 1);
        $server->makeStreamAgain(10);

        self::waitUntil(static fn(): bool => count($server->creates) >= 2);

        self::assertEquals(
            ['deliver_policy' => 'by_start_time', 'opt_start_time' => '2026-01-01T00:01:43.000000006Z'],
            self::startPointOf($server->creates[1] ?? []),
        );
        $client->disconnect()->await();
    }

    /** A node that does not answer is asked again at the next attempt, and the last attempt goes on without it. */
    public function testAnUnansweredLookupIsMadeAtEveryAttemptAndTheLastOneMakesTheConsumer(): void
    {
        $server = new OrderedRecreateServer(1);
        $server->streamInfoAnswers = [null, null, null];
        $client = $this->clientReadingInALoop($server, requestTimeoutMs: 150);
        $got = $this->payloadsOfAnOrderedConsumer($client);
        $silentSinceNs = hrtime(true);
        $this->deliverFirst($server, $got, 1);

        self::waitUntil(static fn(): bool => count($server->creates) >= 2);

        // Two silent intervals, three request timeouts and the pauses after the first two, as after a failed CREATE.
        self::assertGreaterThanOrEqual(0.68, (hrtime(true) - $silentSinceNs) / 1e9);
        self::assertSame(3, $server->streamInfoRequests);
        self::assertEquals(['deliver_policy' => 'by_start_sequence', 'opt_start_seq' => 2], self::startPointOf($server->creates[1] ?? []));
        $client->disconnect()->await();
    }

    public function testAStreamMadeAgainIsNoticedWhenALaterAttemptGetsTheAnswer(): void
    {
        $server = new OrderedRecreateServer(4);
        $server->streamInfoAnswers = [null];
        $client = $this->clientReadingInALoop($server, requestTimeoutMs: 150);
        $got = $this->payloadsOfAnOrderedConsumer($client);
        $this->deliverFirst($server, $got, 1);
        $server->makeStreamAgain(10);

        self::waitUntil(static fn(): bool => count($server->creates) >= 2);

        self::assertSame(2, $server->streamInfoRequests);
        self::assertEquals(
            ['deliver_policy' => 'by_start_time', 'opt_start_time' => '2026-01-01T00:01:41.000000006Z'],
            self::startPointOf($server->creates[1] ?? []),
        );
        $client->disconnect()->await();
    }

    /** A stream that is not there at one attempt can be there, made again, at the next. */
    public function testEveryAttemptLooksTheStreamUpAgain(): void
    {
        $server = new OrderedRecreateServer(4);
        $server->streamInfoAnswers = ['{"error":{"code":404,"err_code":10059,"description":"stream not found"}}'];
        $client = $this->clientReadingInALoop($server);
        $got = $this->payloadsOfAnOrderedConsumer($client);
        $this->deliverFirst($server, $got, 4);
        $server->makeStreamAgain(10);

        self::waitUntil(static fn(): bool => count($server->creates) >= 2);

        // No CREATE at the first attempt: it would have started by sequence on the stream made again since.
        self::assertSame(2, $server->streamInfoRequests);
        self::assertEquals(
            ['deliver_policy' => 'by_start_time', 'opt_start_time' => '2026-01-01T00:01:44.000000006Z'],
            self::startPointOf($server->creates[1] ?? []),
        );
        $client->disconnect()->await();
    }

    /** A stream that is not there at any attempt ends the consumer, as when the CREATE is answered so. */
    public function testAStreamNotFoundAtEveryAttemptEndsTheConsumerWithoutACreate(): void
    {
        $server = new OrderedRecreateServer(4);
        $server->streamInfoAnswers = array_fill(0, 3, '{"error":{"code":404,"err_code":10059,"description":"stream not found"}}');
        $errors = [];
        $client = $this->clientReadingInALoop($server, errorListener: static function (\Throwable $error) use (&$errors): void {
            $errors[] = $error->getMessage();
        });
        $got = $this->payloadsOfAnOrderedConsumer($client);
        $silentSinceNs = hrtime(true);
        $this->deliverFirst($server, $got, 1);

        self::waitUntil(static function () use (&$errors): bool {
            return $errors !== [];
        });

        // Two silent intervals and the pauses after the first two attempts.
        self::assertGreaterThanOrEqual(0.24, (hrtime(true) - $silentSinceNs) / 1e9);
        self::assertSame(3, $server->streamInfoRequests);
        self::assertCount(1, $server->creates);
        self::assertCount(1, $errors);
        self::assertStringEndsWith('after 3 attempts: stream not found', $errors[0]);
        $client->disconnect()->await();
    }

    /** With nothing handed over and no creation time of the lost consumer, there is no time to start at. */
    public function testAConsumerWithNoTimeToStartAtIsMadeAsBeforeOnAStreamMadeAgain(): void
    {
        $server = new OrderedRecreateServer(4);
        $server->firstDelivered = 4;
        $server->consumersWithoutCreated = true;
        $client = $this->clientReadingInALoop($server);
        $this->payloadsOfAnOrderedConsumer($client, ['deliver_policy' => 'new']);
        $server->lastSequence = 2;

        self::waitUntil(static fn(): bool => count($server->creates) >= 2);

        self::assertEquals(['deliver_policy' => 'by_start_sequence', 'opt_start_seq' => 5], self::startPointOf($server->creates[1] ?? []));
        $client->disconnect()->await();
    }

    /** A user who may not read the stream's info gets the consumer as before, and is refused once. */
    public function testALookupRefusedForLackOfPermissionIsNotMadeAgain(): void
    {
        $server = new OrderedRecreateServer(1);
        $server->refuseStreamInfo = true;
        $client = $this->clientReadingInALoop($server);
        $got = $this->payloadsOfAnOrderedConsumer($client);
        $this->deliverFirst($server, $got, 1);

        self::waitUntil(static fn(): bool => count($server->creates) >= 3);

        self::assertSame(1, $server->streamInfoRequests);
        $asBefore = ['deliver_policy' => 'by_start_sequence', 'opt_start_seq' => 2];
        self::assertEquals([$asBefore, $asBefore], array_map(self::startPointOf(...), array_slice($server->creates, 1, 2)));
        $client->disconnect()->await();
    }

    /**
     * The caller's policy, how many messages the first consumer hands over, and the time to start at.
     *
     * @return iterable<string, array{array<string, mixed>, int, string}>
     */
    public static function consumersLostAgainOnAStreamMadeAgain(): iterable
    {
        yield 'after messages of the old stream' => [['deliver_policy' => 'all'], 4, '2026-01-01T00:01:44.000000006Z'];
        yield 'new, nothing handed over' => [['deliver_policy' => 'new'], 0, OrderedRecreateServer::time(10)];
    }

    /**
     * Until the stream made again has handed something over, a consumer lost once more starts at the same time, also
     * when that stream has passed the old sequence meanwhile.
     *
     * @param array<string, mixed> $options
     */
    #[DataProvider('consumersLostAgainOnAStreamMadeAgain')]
    public function testTheStartTimeIsKeptUntilTheStreamMadeAgainHandsSomethingOver(array $options, int $handedOver, string $since): void
    {
        $server = new OrderedRecreateServer(4);
        $server->firstDelivered = 4;
        $client = $this->clientReadingInALoop($server);
        $got = $this->payloadsOfAnOrderedConsumer($client, $options);
        $this->deliverFirst($server, $got, $handedOver);
        $server->makeStreamAgain(0);
        self::waitUntil(static fn(): bool => count($server->creates) >= 2);
        $server->lastSequence = 10;

        self::waitUntil(static fn(): bool => count($server->creates) >= 3);

        $startPoint = ['deliver_policy' => 'by_start_time', 'opt_start_time' => $since];
        self::assertEquals([$startPoint, $startPoint], array_map(self::startPointOf(...), array_slice($server->creates, 1, 2)));
        $client->disconnect()->await();
    }

    /**
     * Once the stream made again has handed a message over, the consumer starts by sequence again, and the stream is
     * compared with the consumer made last, not with the first one.
     */
    public function testAStreamMadeAgainIsReadBySequenceOnceItHasHandedSomethingOver(): void
    {
        $server = new OrderedRecreateServer(4);
        $client = $this->clientReadingInALoop($server);
        $got = $this->payloadsOfAnOrderedConsumer($client);
        $this->deliverFirst($server, $got, 4);
        $server->makeStreamAgain(2);

        self::waitUntil(static fn(): bool => count($server->creates) >= 3);

        self::assertSame(['msg1', 'msg2', 'msg3', 'msg4', 'msg1', 'msg2'], $got->getArrayCopy());
        self::assertEquals(['deliver_policy' => 'by_start_sequence', 'opt_start_seq' => 3], self::startPointOf($server->creates[2] ?? []));
        $client->disconnect()->await();
    }

    /**
     * The connection drops while the stream is looked up, and the API answers again only after the episode's attempts:
     * the recreate is put off, as when the drop is met by the CREATE, and not given up.
     */
    public function testALookupThatMeetsALostConnectionPutsTheRecreateOff(): void
    {
        $server = new OrderedRecreateServer(2);
        $transport = $server->transport;
        $answer = $transport->responder;
        self::assertNotNull($answer);
        $dropped = false;
        $silent = false;
        $transport->responder = static function (string $subject, ?string $replyTo, string $payload) use ($answer, $transport, &$dropped, &$silent): array {
            if (!$dropped && $subject === '$JS.API.STREAM.INFO.EVENTS') {
                $dropped = true;
                $silent = true;
                $transport->refuseDials();
                $transport->dropConnection();
                EventLoop::delay(0.25, $transport->acceptDials(...));
                EventLoop::delay(0.9, static function () use (&$silent): void {
                    $silent = false;
                });
            }

            return $silent ? [] : $answer($subject, $replyTo, $payload);
        };
        $errors = [];
        $client = $this->clientReadingInALoop($server, requestTimeoutMs: 150, errorListener: static function (\Throwable $error) use (&$errors): void {
            $errors[] = $error->getMessage();
        });
        $got = $this->payloadsOfAnOrderedConsumer($client);
        $this->deliverFirst($server, $got, 1);

        self::waitUntil(static fn(): bool => count($got) >= 2);

        self::assertSame(['msg1', 'msg2'], $got->getArrayCopy());
        self::assertSame([], preg_grep('/recreate failed/', $errors));
        $client->disconnect()->await();
    }

    /**
     * A recreate that gave up for a lost connection keeps the old inbox, whose heartbeat can then be read inside the
     * handler's own call, by a request it makes. That recreate must not wait for the call it runs in.
     */
    public function testARecreateStartedByAReadInsideTheHandlerCallDoesNotWaitForIt(): void
    {
        $server = new OrderedRecreateServer(2);
        $transport = $server->transport;
        $answer = $transport->responder;
        self::assertNotNull($answer);
        $deleteLost = false;
        $dropped = false;
        $transport->responder = static function (string $subject, ?string $replyTo, string $payload) use ($answer, $server, $transport, &$deleteLost, &$dropped): array {
            // The first DELETE is lost, so the first consumer lives on and can still send a heartbeat.
            if (!$deleteLost && str_starts_with($subject, '$JS.API.CONSUMER.DELETE.')) {
                $deleteLost = true;

                return [];
            }

            if (!$dropped && $subject === '$JS.API.STREAM.INFO.EVENTS') {
                $dropped = true;
                $transport->refuseDials();
                $transport->dropConnection();
                EventLoop::delay(0.25, $transport->acceptDials(...));

                return [];
            }

            if ($subject === 'svc.ask') {
                $inbox = $server->creates[0]['deliver_subject'] ?? '';
                self::assertIsString($inbox);
                $heartbeat = ReconnectingTransport::hmsgFrame($inbox, (int) $transport->sidFor($inbox), "NATS/1.0 100 Idle Heartbeat\r\nNats-Last-Consumer: 9\r\n\r\n", '');

                return [$heartbeat . implode('', $transport->replyFrame((string) $replyTo, 'ok'))];
            }

            return $answer($subject, $replyTo, $payload);
        };
        // The second lookup gets no answer either, so the only CREATE of the episode is the last attempt's: its
        // replay arrives and its reply does not.
        $server->streamInfoAnswers = [null];
        $server->lostReply = 2;
        $client = $this->clientReadingInALoop($server, requestTimeoutMs: 150);
        $log = [];
        $client->jetStream()->subscribeOrderedConsumer('EVENTS', static function (NatsMessage $message) use ($client, $server, &$log): void {
            $log[] = 'start ' . $message->payload;
            if ($message->payload === 'msg2') {
                // The recreate gives up and unsubscribes the inbox it made.
                self::waitUntil(static fn(): bool => $server->transport->controlLinesStartingWith('UNSUB ') !== []);
                $server->lastSequence = 3;
                $client->request('svc.ask', 'question')->await();
            }
            $log[] = 'end ' . $message->payload;
        }, null, self::BUSY_HEARTBEAT_NS)->await();
        $server->deliver(1);

        self::waitUntil(static function () use (&$log): bool {
            return in_array('end msg3', $log, true);
        });

        self::assertSame(['start msg1', 'end msg1', 'start msg2', 'end msg2', 'start msg3', 'end msg3'], $log);
        $client->disconnect()->await();
    }

    /**
     * The payloads an ordered consumer of $client on stream "EVENTS" hands over, in order.
     *
     * @param array<string, mixed> $options
     * @param (\Closure(string): void)|null $then Run by the handler with each payload.
     * @return \ArrayObject<int, string>
     */
    private function payloadsOfAnOrderedConsumer(NatsClient $client, array $options = [], ?\Closure $then = null): \ArrayObject
    {
        /** @var \ArrayObject<int, string> $payloads */
        $payloads = new \ArrayObject();
        $client->jetStream()->subscribeOrderedConsumer('EVENTS', static function (NatsMessage $message) use ($payloads, $then): void {
            $payloads->append($message->payload);
            if ($then !== null) {
                $then($message->payload);
            }
        }, null, self::BUSY_HEARTBEAT_NS, $options)->await();

        return $payloads;
    }

    /**
     * Has the first consumer of $server deliver the messages 1 to $count, and waits until they are handed over.
     *
     * @param \ArrayObject<int, string> $got
     */
    private function deliverFirst(OrderedRecreateServer $server, \ArrayObject $got, int $count): void
    {
        for ($sequence = 1; $sequence <= $count; $sequence++) {
            $server->deliver($sequence);
        }

        self::waitUntil(static fn(): bool => count($got) >= $count);
    }

    /**
     * @param array<string, mixed> $config The config of a CONSUMER.CREATE.
     * @return array<string, mixed> The fields that say where the consumer starts.
     */
    private static function startPointOf(array $config): array
    {
        return array_intersect_key($config, ['deliver_policy' => true, 'opt_start_seq' => true, 'opt_start_time' => true]);
    }

    /** A client of $server that reads in a loop of its own, as an application's does. */
    private function clientReadingInALoop(OrderedRecreateServer $server, int $requestTimeoutMs = 1000, ?\Closure $errorListener = null): NatsClient
    {
        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: $requestTimeoutMs, pingIntervalSeconds: 0, errorListener: $errorListener), $server->transport));
        $client->connect()->await();

        $stop = new DeferredCancellation();
        $this->resources()->ownOperation(async(static function () use ($client, $stop): void {
            while (!$stop->isCancelled()) {
                try {
                    $client->processIncoming($stop->getCancellation())->await();
                } catch (\DomainException) {
                    // A handler under test gave up: the application's own read rethrows it.
                }
            }
        }), $stop->cancel(...), 'reading loop');

        return $client;
    }

    /**
     * Waits until $condition holds. Gives up after 3 s, so that the assertion behind it says what is missing.
     *
     * @param \Closure(): bool $condition
     */
    private static function waitUntil(\Closure $condition): void
    {
        $deadlineNs = hrtime(true) + 3_000_000_000;
        while (!$condition() && hrtime(true) < $deadlineNs) {
            delay(0.005);
        }
    }
}
