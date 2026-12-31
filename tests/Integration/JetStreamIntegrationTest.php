<?php

declare(strict_types=1);

namespace IDCT\NATS\Tests\Integration;

use Amp\CancelledException;
use Amp\DeferredFuture;
use Amp\Future;
use Amp\TimeoutCancellation;
use IDCT\NATS\Connection\Enum\ConnectionState;
use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;
use IDCT\NATS\Core\NatsHeaders;
use IDCT\NATS\Core\NatsMessage;
use IDCT\NATS\Exception\JetStreamException;
use IDCT\NATS\Exception\UnsupportedFeatureException;
use IDCT\NATS\JetStream\ApiErrCode;
use IDCT\NATS\JetStream\Configuration\StreamConfiguration;
use IDCT\NATS\JetStream\Enum\NoRespondersCause;
use IDCT\NATS\JetStream\JetStreamContext;
use IDCT\NATS\JetStream\KeyValue\KeyValueBucket;
use IDCT\NATS\JetStream\KeyValue\KeyValueEntry;
use IDCT\NATS\JetStream\KeyValue\KeyWatchOptions;
use IDCT\NATS\JetStream\ObjectStore\ObjectData;
use IDCT\NATS\JetStream\ObjectStore\ObjectStoreBucket;
use IDCT\NATS\JetStream\ObjectStore\ObjectStoreConfig;
use IDCT\NATS\JetStream\Schedule;
use IDCT\NATS\Tests\Support\DroppingTransport;
use IDCT\NATS\Tests\Support\FrameAtATimeTransport;
use IDCT\NATS\Tests\Support\GatedDialTransport;
use IDCT\NATS\Tests\Support\InterposingTransport;
use IDCT\NATS\Tests\Support\SeveringTransport;
use IDCT\NATS\Transport\AmpSocketTransport;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

use function Amp\async;
use function Amp\delay;

final class JetStreamIntegrationTest extends TestCase
{
    use IntegrationTestBootstrap;

    /**
     * Verifies account info and basic stream lifecycle operations against live JetStream.
     */
    public function testJetStreamAccountAndStreamLifecycle(): void
    {
        $this->requireIntegrationEnabled();

        $stream = 'IT_' . strtoupper(bin2hex(random_bytes(3)));
        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $js = $client->jetStream();
        $account = $js->accountInfo()->await();
        $created = $js->createStream($stream, ['it.' . strtolower($stream) . '.>'])->await();
        $fetched = $js->getStream($stream)->await();
        $deleted = $js->deleteStream($stream)->await();

        self::assertGreaterThanOrEqual(0, $account->streams);
        self::assertSame($stream, $created->name);
        self::assertSame($stream, $fetched->name);
        self::assertTrue($deleted);

        $client->disconnect()->await();
    }

    /**
     * Verifies consumer lifecycle and publish acknowledgment against live JetStream.
     */
    public function testJetStreamConsumerAndPublishAck(): void
    {
        $this->requireIntegrationEnabled();

        $stream = 'IT_' . strtoupper(bin2hex(random_bytes(3)));
        $subject = 'it.' . strtolower($stream) . '.events';
        $consumer = 'C_' . strtoupper(bin2hex(random_bytes(2)));

        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $js = $client->jetStream();
        $js->createStream($stream, [$subject])->await();

        $created = $js->createConsumer($stream, $consumer, $subject)->await();
        $fetched = $js->getConsumer($stream, $consumer)->await();
        $ack = $js->publish($subject, '{"event":"created"}')->await();
        $deletedConsumer = $js->deleteConsumer($stream, $consumer)->await();
        $deletedStream = $js->deleteStream($stream)->await();

        self::assertSame($stream, $created->streamName);
        self::assertSame($consumer, $fetched->name);
        self::assertSame($stream, $ack->stream);
        self::assertGreaterThanOrEqual(1, $ack->seq);
        self::assertTrue($deletedConsumer);
        self::assertTrue($deletedStream);

        $client->disconnect()->await();
    }

    /**
     * diagnoseNoResponders() on a live server that stays (ideaconnect/symfony-nats-messenger#106): a pull from a consumer
     * that does not exist ends with 503, and the question answers why - ConsumerNotFound, StreamNotFound for a stream that
     * does not exist, ConsumerFound once the consumer is there - with the real server's err_codes and consumer info. A
     * server that is going away is the unit tests' (DiagnoseNoRespondersTest), as these fixtures are shared.
     */
    public function testJetStreamDiagnoseNoRespondersOnAServerThatStays(): void
    {
        $this->requireIntegrationEnabled();

        $stream = 'IT_' . strtoupper(bin2hex(random_bytes(3)));
        $subject = 'it.' . strtolower($stream) . '.events';
        $consumer = 'C_' . strtoupper(bin2hex(random_bytes(2)));

        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();
        $js = $client->jetStream();
        $js->createStream($stream, [$subject])->await();

        try {
            try {
                $js->fetchBatch($stream, $consumer, 1, 500)->await();
                self::fail('expected the pull from a consumer that does not exist to fail');
            } catch (JetStreamException $pull) {
                self::assertSame(503, $pull->getCode(), $pull->getMessage());
            }

            self::assertSame(NoRespondersCause::ConsumerNotFound, $js->diagnoseNoResponders($stream, $consumer)->await());
            self::assertSame(NoRespondersCause::StreamNotFound, $js->diagnoseNoResponders($stream . '_GONE', $consumer)->await());

            $js->createConsumer($stream, $consumer, $subject)->await();
            self::assertSame(NoRespondersCause::ConsumerFound, $js->diagnoseNoResponders($stream, $consumer)->await());
        } finally {
            $js->deleteStream($stream)->await();
            $client->disconnect()->await();
        }
    }

    /**
     * Verifies consumer list API returns durable consumers created for a stream.
     */
    public function testJetStreamListConsumers(): void
    {
        $this->requireIntegrationEnabled();

        $stream = 'IT_' . strtoupper(bin2hex(random_bytes(3)));
        $subject = 'it.' . strtolower($stream) . '.consumers';
        $consumerA = 'C_' . strtoupper(bin2hex(random_bytes(2)));
        $consumerB = 'C_' . strtoupper(bin2hex(random_bytes(2)));

        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $js = $client->jetStream();
        $js->createStream($stream, [$subject])->await();
        $js->createConsumer($stream, $consumerA, $subject)->await();
        $js->createConsumer($stream, $consumerB, $subject)->await();

        $consumers = $js->listConsumers($stream)->await();
        $names = array_map(static fn($consumer): string => $consumer->name, $consumers);

        self::assertContains($consumerA, $names);
        self::assertContains($consumerB, $names);

        $js->deleteConsumer($stream, $consumerA)->await();
        $js->deleteConsumer($stream, $consumerB)->await();
        $js->deleteStream($stream)->await();
        $client->disconnect()->await();
    }

    /**
     * Verifies stream update persists modified subject configuration.
     */
    public function testJetStreamUpdateStreamConfiguration(): void
    {
        $this->requireIntegrationEnabled();

        $stream = 'IT_' . strtoupper(bin2hex(random_bytes(3)));
        $subjectA = 'it.' . strtolower($stream) . '.a';
        $subjectB = 'it.' . strtolower($stream) . '.b';

        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $js = $client->jetStream();
        $js->createStream($stream, [$subjectA])->await();
        $updated = $js->updateStream($stream, ['subjects' => [$subjectA, $subjectB]])->await();
        $fetched = $js->getStream($stream)->await();

        self::assertSame($stream, $updated->name);
        self::assertContains($subjectA, $updated->subjects);
        self::assertContains($subjectB, $updated->subjects);
        self::assertContains($subjectA, $fetched->subjects);
        self::assertContains($subjectB, $fetched->subjects);

        $js->deleteStream($stream)->await();
        $client->disconnect()->await();
    }

    /**
     * Verifies the read-modify-write flow the README documents (the "JetStream Stream Update and
     * Consumer Info" section): a config read with getStream() is sent back as it is, with one field
     * changed, through updateStream(). The server
     * always returns `consumer_limits` as `{}`, which json_decode() turns into a PHP `[]`; sending that
     * back unchanged used to fail with err_code 10025 (#387). Needs no version gate: it passed on
     * nats-server 2.10 through 2.15 with the fix and failed on all of them without it, so it runs in both
     * `composer test:e2e` integration stages.
     */
    public function testJetStreamUpdateStreamWithAReadBackConfiguration(): void
    {
        $this->requireIntegrationEnabled();

        $stream = 'IT_' . strtoupper(bin2hex(random_bytes(3)));
        $subject = 'it.' . strtolower($stream);

        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $js = $client->jetStream();
        $js->createStream($stream, [$subject])->await();

        $fetched = $js->getStream($stream)->await();
        /** @var array<string,mixed> $config */
        $config = is_array($fetched->raw['config'] ?? null) ? $fetched->raw['config'] : [];
        self::assertSame([], $config['consumer_limits'] ?? null);

        $config['max_msgs'] = 100;
        $updated = $js->updateStream($stream, $config)->await();
        $refetched = $js->getStream($stream)->await();

        self::assertSame(100, (int) ($updated->raw['config']['max_msgs'] ?? -1));
        self::assertSame(100, (int) ($refetched->raw['config']['max_msgs'] ?? -1));

        $js->deleteStream($stream)->await();
        $client->disconnect()->await();
    }

    /**
     * Verifies a subject-filtered purge removes only the matching subject's messages and leaves the
     * other subject's messages intact (a real filtered purge, not a whole-stream purge).
     */
    public function testJetStreamPurgeStreamByFilter(): void
    {
        $this->requireIntegrationEnabled();

        $stream = 'IT_' . strtoupper(bin2hex(random_bytes(3)));
        $prefix = 'it.' . strtolower($stream);
        $purgeSubject = $prefix . '.purge';
        $keepSubject = $prefix . '.keep';

        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $js = $client->jetStream();
        $js->createStream($stream, [$purgeSubject, $keepSubject])->await();

        // Two messages on the subject we will purge, one on the subject we will keep.
        $js->publish($purgeSubject, '{"event":"one"}')->await();
        $js->publish($purgeSubject, '{"event":"two"}')->await();
        $js->publish($keepSubject, '{"event":"keep"}')->await();

        $stateBefore = $js->getStream($stream)->await()->raw['state'] ?? [];
        self::assertSame(3, (int) ($stateBefore['messages'] ?? -1));

        // Filtered purge: only the matching subject's messages are removed.
        $purge = $js->purgeStream($stream, ['filter' => $purgeSubject])->await();
        self::assertSame(2, $purge['purged']);

        // Total count drops to exactly the kept subject's single message.
        $stateAfter = $js->getStream($stream)->await()->raw['state'] ?? [];
        self::assertSame(1, (int) ($stateAfter['messages'] ?? -1));

        // The kept subject's message is still retrievable.
        $kept = $js->getLastMessageForSubject($stream, $keepSubject)->await();
        self::assertSame($keepSubject, $kept->subject);
        self::assertSame('{"event":"keep"}', $kept->payload);

        // The purged subject has no remaining messages: the leader reports a 404.
        try {
            $js->getLastMessageForSubject($stream, $purgeSubject)->await();
            self::fail('Expected purged subject to have no remaining messages.');
        } catch (JetStreamException $e) {
            self::assertGreaterThanOrEqual(400, $e->getCode());
        }

        $js->deleteStream($stream)->await();
        $client->disconnect()->await();
    }

    /**
     * Verifies direct stream message get returns payload by sequence.
     */
    public function testJetStreamGetStreamMessage(): void
    {
        $this->requireIntegrationEnabled();

        $stream = 'IT_' . strtoupper(bin2hex(random_bytes(3)));
        $subject = 'it.' . strtolower($stream) . '.direct';

        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $js = $client->jetStream();
        $js->createStream($stream, [$subject])->await();
        $ack = $js->publish($subject, '{"event":"direct-get"}')->await();

        $message = $js->getStreamMessage($stream, $ack->seq)->await();

        self::assertSame($subject, $message->subject);
        self::assertSame('{"event":"direct-get"}', $message->payload);

        $js->deleteStream($stream)->await();
        $client->disconnect()->await();
    }

    /**
     * Verifies getStreamMessage preserves a falsy "0" body and any stored headers.
     */
    public function testJetStreamGetStreamMessagePreservesZeroAndHeaders(): void
    {
        $this->requireIntegrationEnabled();

        $stream = 'IT_' . strtoupper(bin2hex(random_bytes(3)));
        $subject = 'it.' . strtolower($stream) . '.zh';

        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $js = $client->jetStream();
        $js->createStream($stream, [$subject])->await();

        // Same connection, so these publishes are processed before the getStreamMessage request
        // below; no manual pump needed (getStreamMessage uses its own request/reply).
        $zeroAck = $js->publish($subject, '0')->await();
        $client->publishWithHeaders($subject, 'body', ['X-Custom' => 'present'])->await();

        $zero = $js->getStreamMessage($stream, $zeroAck->seq)->await();
        self::assertSame('0', $zero->payload);

        $withHeaders = $js->getStreamMessage($stream, $zeroAck->seq + 1)->await();
        self::assertNotNull($withHeaders->rawHeaders);
        self::assertSame('present', NatsHeaders::fromWireBlock($withHeaders->rawHeaders)['X-Custom'] ?? null);

        $js->deleteStream($stream)->await();
        $client->disconnect()->await();
    }

    /**
     * Verifies the Direct Get API ($JS.API.DIRECT.GET) on an allow_direct stream: fetch by sequence,
     * fetch last-by-subject, and a missing-sequence error.
     */
    public function testJetStreamDirectGetStreamMessage(): void
    {
        $this->requireIntegrationEnabled();

        $stream = 'IT_' . strtoupper(bin2hex(random_bytes(3)));
        $subject = 'it.' . strtolower($stream) . '.dg';

        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $js = $client->jetStream();
        $js->createStream($stream, [$subject], ['allow_direct' => true])->await();
        $ack = $js->publish($subject, '{"event":"direct"}')->await();

        // Direct Get by sequence returns the raw body and carries the original subject.
        $bySeq = $js->directGetStreamMessage($stream, $ack->seq)->await();
        self::assertSame($subject, $bySeq->subject);
        self::assertSame('{"event":"direct"}', $bySeq->payload);

        // Direct Get last-by-subject returns the most recent message on the subject.
        $js->publish($subject, 'newest')->await();
        $last = $js->directGetLastMessageForSubject($stream, $subject)->await();
        self::assertSame('newest', $last->payload);

        // A missing sequence is reported as a JetStreamException, not an empty message.
        try {
            $js->directGetStreamMessage($stream, 99_999)->await();
            self::fail('Expected JetStreamException for a missing sequence');
        } catch (JetStreamException $e) {
            self::assertGreaterThanOrEqual(400, $e->getCode());
        }

        $js->deleteStream($stream)->await();
        $client->disconnect()->await();
    }

    /**
     * Verifies that many request()/reply round-trips issued concurrently on one connection all
     * resolve independently and quickly - the contract KV getAll() / ObjectStore list() rely on when
     * they fan out Direct Get lookups. Guards against a regression in the self-pumping read machinery.
     */
    public function testConcurrentRequestsAllResolve(): void
    {
        $this->requireIntegrationEnabled();

        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $futures = [];
        for ($i = 0; $i < 12; $i++) {
            $futures[] = async(static fn(): NatsMessage => $client->request('$JS.API.INFO', '')->await());
        }

        /** @var list<NatsMessage> $results */
        $results = Future\await($futures, new TimeoutCancellation(5.0));

        self::assertCount(12, $results);
        foreach ($results as $reply) {
            self::assertNotSame('', $reply->payload);
        }

        $client->disconnect()->await();
    }

    /**
     * Verifies a pipelined multi-chunk upload round-trips intact: a tiny chunk size forces many
     * chunks across more than one in-flight window, and an exact-bytes + digest match on download
     * proves the pipelined publishes preserved stream order.
     */
    public function testJetStreamObjectStorePipelinedMultiChunkRoundTrip(): void
    {
        $this->requireIntegrationEnabled();

        $bucket = 'mc' . strtolower(bin2hex(random_bytes(2)));

        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        // 64-byte chunks over a ~2 KiB payload => ~32 chunks => more than one pipeline window.
        $store = new ObjectStoreBucket($client, $client->jetStream(), $bucket, 64);
        $store->create()->await();

        $payload = bin2hex(random_bytes(1024)); // 2048 bytes

        $info = $store->put('blob.bin', $payload)->await();
        self::assertGreaterThan(16, $info->chunks);

        $data = $store->get('blob.bin')->await();
        self::assertNotNull($data);
        // get() verifies the SHA-256 digest internally; an exact-bytes match additionally proves the
        // pipelined chunks were stored and reassembled in order.
        self::assertSame($payload, $data->data);

        $store->deleteBucket()->await();
        $client->disconnect()->await();
    }

    /**
     * Verifies put() and putStream() at the largest upload window (#328) round-trip intact: 64-byte
     * chunks over more than two full windows of MAX_UPLOAD_WINDOW, each object read back byte for byte
     * (get() also checks the digest), so the stored chunks kept their order across window boundaries.
     */
    public function testJetStreamObjectStoreUploadsAtTheMaximumWindowRoundTrip(): void
    {
        $this->requireIntegrationEnabled();

        $bucket = 'uw' . strtolower(bin2hex(random_bytes(2)));

        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $store = new ObjectStoreBucket($client, $client->jetStream(), $bucket, 64, ObjectStoreBucket::MAX_UPLOAD_WINDOW);
        $store->create()->await();

        // 8400 bytes in 64-byte chunks => 132 chunks, more than two windows of 64.
        $payload = bin2hex(random_bytes(4200));

        $info = $store->put('put.bin', $payload)->await();
        self::assertGreaterThan(2 * ObjectStoreBucket::MAX_UPLOAD_WINDOW, $info->chunks);
        $data = $store->get('put.bin')->await();
        self::assertNotNull($data);
        self::assertSame($payload, $data->data);

        // Unaligned producer blocks, so putStream() re-chunks across window boundaries too.
        $blocks = str_split($payload, 1000);
        $i = 0;
        $streamed = $store->putStream('stream.bin', static function () use (&$i, $blocks): ?string {
            return $blocks[$i++] ?? null;
        })->await();
        self::assertGreaterThan(2 * ObjectStoreBucket::MAX_UPLOAD_WINDOW, $streamed->chunks);
        $streamedData = $store->get('stream.bin')->await();
        self::assertNotNull($streamedData);
        self::assertSame($payload, $streamedData->data);

        $store->deleteBucket()->await();
        $client->disconnect()->await();
    }

    /**
     * Verifies putStream() uploads from a producer callback (memory-bounded), re-chunking blocks of
     * varying size, and round-trips intact (exact bytes + internal digest verification on download).
     */
    public function testJetStreamObjectStorePutStreamRoundTrip(): void
    {
        $this->requireIntegrationEnabled();

        $bucket = 'ps' . strtolower(bin2hex(random_bytes(2)));

        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $store = new ObjectStoreBucket($client, $client->jetStream(), $bucket, 64);
        $store->create()->await();

        // Blocks of varying size (none aligned to the 64-byte chunk size) exercise re-chunking.
        $blocks = [bin2hex(random_bytes(150)), bin2hex(random_bytes(200)), bin2hex(random_bytes(174))];
        $expected = implode('', $blocks);
        $index = 0;

        $info = $store->putStream('stream.bin', static function () use (&$index, $blocks): ?string {
            return $blocks[$index++] ?? null;
        })->await();

        self::assertSame(strlen($expected), $info->size);
        self::assertGreaterThan(1, $info->chunks);

        $data = $store->get('stream.bin')->await();
        self::assertNotNull($data);
        self::assertSame($expected, $data->data);

        $store->deleteBucket()->await();
        $client->disconnect()->await();
    }

    /**
     * Verifies stream list API includes newly created streams.
     */
    public function testJetStreamListStreams(): void
    {
        $this->requireIntegrationEnabled();

        $streamA = 'IT_' . strtoupper(bin2hex(random_bytes(3)));
        $streamB = 'IT_' . strtoupper(bin2hex(random_bytes(3)));
        $subjectA = 'it.' . strtolower($streamA) . '.list';
        $subjectB = 'it.' . strtolower($streamB) . '.list';

        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $js = $client->jetStream();
        $js->createStream($streamA, [$subjectA])->await();
        $js->createStream($streamB, [$subjectB])->await();

        $streams = $js->listStreams()->await();
        $names = array_map(static fn($stream): string => $stream->name, $streams);

        self::assertContains($streamA, $names);
        self::assertContains($streamB, $names);

        $js->deleteStream($streamA)->await();
        $js->deleteStream($streamB)->await();
        $client->disconnect()->await();
    }

    /**
     * Verifies scheduled publish delivers a delayed message to the configured target subject.
     */
    public function testJetStreamScheduledPublish(): void
    {
        $this->requireIntegrationEnabled();

        $stream = 'IT_' . strtoupper(bin2hex(random_bytes(3)));
        $scheduleSubject = 'schedules.' . strtolower($stream) . '.one';
        $targetSubject = 'events.' . strtolower($stream) . '.scheduled';
        $consumer = 'C_' . strtoupper(bin2hex(random_bytes(2)));

        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $js = $client->jetStream();
        $js->createStream(
            $stream,
            [$scheduleSubject, $targetSubject],
            ['allow_msg_schedules' => true],
        )->await();

        $ack = $js->publishScheduled(
            $scheduleSubject,
            $targetSubject,
            '{"event":"scheduled"}',
            '@at ' . gmdate('Y-m-d\TH:i:s\Z', time() + 2),
            null,
        )->await();

        $observedMessages = 0;
        $delivered = false;
        $deadline = $this->monotonic() + 6.0;
        while (!$delivered && $this->monotonic() < $deadline) {
            $state = $js->getStream($stream)->await()->raw['state'] ?? [];
            $observedMessages = max(0, (int) ($state['messages'] ?? 0));
            $delivered = $observedMessages >= 1;

            if ($delivered) {
                continue;
            }

            delay(0.25);
        }

        self::assertSame($stream, $ack->stream);
        self::assertGreaterThanOrEqual(1, $observedMessages);

        $js->deleteStream($stream)->await();
        $client->disconnect()->await();
    }

    /**
     * Verifies scheduled publish with a per-message TTL works when the stream enables both
     * allow_msg_schedules and allow_msg_ttl (the exact combination shown in the README example).
     */
    public function testJetStreamScheduledPublishWithPerMessageTtl(): void
    {
        $this->requireIntegrationEnabled();

        $stream = 'IT_' . strtoupper(bin2hex(random_bytes(3)));
        $scheduleSubject = 'schedules.' . strtolower($stream) . '.ttl';
        $targetSubject = 'events.' . strtolower($stream) . '.ttl';

        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $js = $client->jetStream();
        $js->createStream(
            $stream,
            [$scheduleSubject, $targetSubject],
            ['allow_msg_schedules' => true, 'allow_msg_ttl' => true],
        )->await();

        $ack = $js->publishScheduled(
            $scheduleSubject,
            $targetSubject,
            '{"event":"scheduled-ttl"}',
            '@at ' . gmdate('Y-m-d\TH:i:s\Z', time() + 2),
            '5m',
        )->await();

        self::assertSame($stream, $ack->stream);
        self::assertGreaterThanOrEqual(1, $ack->seq);

        $js->deleteStream($stream)->await();
        $client->disconnect()->await();
    }

    /**
     * Verifies unsupported schedule expressions are rejected before publish.
     */
    public function testJetStreamScheduledPublishRejectsUnsupportedPatterns(): void
    {
        $this->requireIntegrationEnabled();

        $stream = 'IT_' . strtoupper(bin2hex(random_bytes(3)));
        $scheduleSubject = 'schedules.' . strtolower($stream) . '.invalid';
        $targetSubject = 'events.' . strtolower($stream) . '.invalid';

        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $js = $client->jetStream();
        $js->createStream(
            $stream,
            [$scheduleSubject, $targetSubject],
            ['allow_msg_schedules' => true],
        )->await();

        try {
            $js->publishScheduled(
                $scheduleSubject,
                $targetSubject,
                '{"event":"bad-schedule"}',
                'not-a-schedule',
                null,
            )->await();
            self::fail('Expected unsupported schedule expression to be rejected.');
        } catch (JetStreamException $e) {
            // @at / @every / cron / predefined aliases are accepted; a malformed expression is rejected
            // client-side before any round-trip.
            self::assertStringContainsString('Unsupported schedule expression', $e->getMessage());
        }

        $js->deleteStream($stream)->await();
        $client->disconnect()->await();
    }

    /**
     * Verifies that publishScheduled() sends every schedule whatever the server's version, and that the server's
     * answer decides (ADR-44, #272). The JetStream API level ($JS.API.INFO `api.level`, read through accountInfo())
     * says what to expect: a level-3 server (2.12, the default `nats` fixture) rejects "@every" and cron schedules
     * with a 400 "message schedules pattern is invalid" and stores an "@at" schedule while ignoring
     * Nats-Schedule-Source and Nats-Schedule-Rollup; a level-4+ server (2.14+) accepts and stores all four. Each
     * stored schedule is read back from its own schedule subject (a whole-stream count would also take in a message a
     * schedule fired into the target subject meanwhile). Up to 2.36.7 the client refused all four calls on a 2.12 INFO
     * version (#267).
     */
    public function testJetStreamScheduledPublishNeeds214ForRecurringSchedulesAndNewHeaders(): void
    {
        $this->requireIntegrationEnabled();

        $stream = 'IT_' . strtoupper(bin2hex(random_bytes(3)));
        $prefix = 'schedules.' . strtolower($stream) . '.';
        $targetSubject = 'events.' . strtolower($stream) . '.scheduled';
        // A 2.14 server wants the source inside the stream and apart from the target and the schedule subject.
        $readingSubject = 'sensors.' . strtolower($stream) . '.reading';

        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $js = $client->jetStream();
        $js->createStream(
            $stream,
            [$prefix . '*', $targetSubject, $readingSubject],
            ['allow_msg_schedules' => true],
        )->await();

        $apiLevel = $js->accountInfo()->await()->apiLevel;
        self::assertNotNull($apiLevel, 'a server with message schedules (2.12+) reports its JetStream API level');
        $recurringRejected = $apiLevel < 4;
        $later = Schedule::atTimestamp(time() + 3600);
        // Each call's schedule subject and payload: each stored schedule is looked up on its own subject, since a
        // schedule may fire into the target subject while the test runs (the cron one at 03:00 Warsaw time).
        $calls = [
            'schedule_every' => [$prefix . 'every', '{"event":"tick"}', static fn(string $subject, string $payload): Future => $js->publishScheduled($subject, $targetSubject, $payload, Schedule::every('1h'))],
            'schedule_cron' => [$prefix . 'cron', '{"event":"report"}', static fn(string $subject, string $payload): Future => $js->publishScheduled(
                $subject,
                $targetSubject,
                $payload,
                Schedule::cron('0 0 3 * * *'),
                timeZone: 'Europe/Warsaw',
            )],
            'schedule_source' => [$prefix . 'source', '{"event":"sampled"}', static fn(string $subject, string $payload): Future => $js->publishScheduled(
                $subject,
                $targetSubject,
                $payload,
                $later,
                source: $readingSubject,
            )],
            'schedule_rollup' => [$prefix . 'rollup', '{"event":"latest"}', static fn(string $subject, string $payload): Future => $js->publishScheduled($subject, $targetSubject, $payload, $later, rollup: true)],
        ];

        $stored = [];
        foreach ($calls as $feature => [$subject, $payload, $call]) {
            $recurring = $feature === 'schedule_every' || $feature === 'schedule_cron';
            try {
                $ack = $call($subject, $payload)->await();
                self::assertFalse($recurring && $recurringRejected, sprintf('%s must be rejected by a level-%d server', $feature, $apiLevel));
                self::assertSame($stream, $ack->stream);
                $stored[$feature] = [$subject, $payload];
            } catch (JetStreamException $e) {
                self::assertNotInstanceOf(UnsupportedFeatureException::class, $e, 'the client decides nothing before the request');
                self::assertTrue($recurring && $recurringRejected, sprintf('%s must be stored by a level-%d server: %s', $feature, $apiLevel, $e->getMessage()));
                self::assertSame(400, $e->getCode());
                self::assertStringContainsString('message schedules pattern is invalid', $e->getMessage());
            }
        }

        self::assertCount($recurringRejected ? 2 : 4, $stored);
        foreach ($stored as $feature => [$subject, $payload]) {
            self::assertSame($payload, $js->getLastMessageForSubject($stream, $subject)->await()->payload, sprintf('%s is stored on %s', $feature, $subject));
        }

        $js->deleteStream($stream)->await();
        $client->disconnect()->await();
    }

    /**
     * Verifies pull consumer fetch-next and explicit ACK workflow against live JetStream.
     */
    public function testJetStreamPullFetchAndAck(): void
    {
        $this->requireIntegrationEnabled();

        $stream = 'IT_' . strtoupper(bin2hex(random_bytes(3)));
        $subject = 'it.' . strtolower($stream) . '.pull';
        $consumer = 'C_' . strtoupper(bin2hex(random_bytes(2)));

        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $js = $client->jetStream();
        $js->createStream($stream, [$subject])->await();
        $js->createConsumer($stream, $consumer, $subject)->await();

        $published = $js->publish($subject, '{"event":"pull"}')->await();
        self::assertSame($stream, $published->stream);

        $message = $js->fetchNext($stream, $consumer, 4000)->await();
        self::assertSame('{"event":"pull"}', $message->payload);
        self::assertNotNull($message->replyTo);

        $js->ack($message)->await();

        $js->deleteConsumer($stream, $consumer)->await();
        $js->deleteStream($stream)->await();
        $client->disconnect()->await();
    }

    /**
     * Verifies delayed NAK triggers redelivery for pull consumers.
     */
    public function testJetStreamPullNakWithDelayRedelivery(): void
    {
        $this->requireIntegrationEnabled();

        $stream = 'IT_' . strtoupper(bin2hex(random_bytes(3)));
        $subject = 'it.' . strtolower($stream) . '.pull.nak';
        $consumer = 'C_' . strtoupper(bin2hex(random_bytes(2)));

        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $js = $client->jetStream();
        $js->createStream($stream, [$subject])->await();
        $js->createConsumer($stream, $consumer, $subject)->await();

        $js->publish($subject, '{"event":"redeliver"}')->await();

        $first = $js->fetchNext($stream, $consumer, 4000)->await();
        self::assertSame('{"event":"redeliver"}', $first->payload);

        $js->nakWithDelay($first, 1200)->await();

        // The redelivery is due ~1.2s after the NAK. Poll for it, tolerating transient pull timeouts
        // (408): a single fixed wait + one fetch is flaky because server-side redelivery timing can
        // jitter past one pull window (#70). The overall deadline still fails fast if the message is
        // genuinely never redelivered.
        $second = null;
        $deadline = $this->monotonic() + 15.0;
        while ($second === null && $this->monotonic() < $deadline) {
            try {
                $second = $js->fetchNext($stream, $consumer, 2000)->await();
            } catch (JetStreamException $e) {
                if (!str_contains($e->getMessage(), '408')) {
                    throw $e;
                }
                // 408 Request Timeout: the redelivery has not arrived yet - pull again.
            }
        }

        self::assertNotNull($second, 'NAK-with-delay message must be redelivered');
        self::assertSame('{"event":"redeliver"}', $second->payload);

        $js->ack($second)->await();

        $js->deleteConsumer($stream, $consumer)->await();
        $js->deleteStream($stream)->await();
        $client->disconnect()->await();
    }

    /**
     * Verifies a WPI (inProgress) brings no immediate redelivery and leaves the message to be redelivered later,
     * and that a TERM stops redelivery. The WPI probe runs well inside the 3 s ack_wait, when a message that got no
     * WPI would not be redelivered yet either, so it only rules out an immediate redelivery: it would still pass
     * if the WPI did nothing. JetStreamContextTest::testAckHelpersPublishProtocolTokens pins the +WPI token.
     */
    public function testJetStreamTermAndInProgressTokens(): void
    {
        $this->requireIntegrationEnabled();

        $stream = 'IT_' . strtoupper(bin2hex(random_bytes(3)));
        $subject = 'it.' . strtolower($stream) . '.pull.termwpi';
        $consumer = 'C_' . strtoupper(bin2hex(random_bytes(2)));

        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $js = $client->jetStream();
        $js->createStream($stream, [$subject])->await();
        // ack_wait 3s (not 1s): the WPI is sent ~0.6s after delivery and the no-redelivery probe
        // takes up to ~0.5s more - under an xdebug-instrumented run the pre-WPI steps can eat a
        // 1s window entirely, letting ack_wait expire and the server legitimately redeliver
        // before the WPI lands (#70 family). 3s keeps every step well inside the window while the
        // redelivery poll below still sees the post-WPI redelivery within its deadline.
        $js->createConsumer($stream, $consumer, $subject, [
            'ack_wait' => 3_000_000_000,
            'max_deliver' => 3,
        ])->await();

        // A WPI must not bring an immediate redelivery. Run inside ack_wait, the probe cannot tell whether the WPI
        // pushed the redelivery back.
        $js->publish($subject, '{"event":"wpi"}')->await();
        $first = $js->fetchNext($stream, $consumer, 4_000)->await();
        self::assertSame('{"event":"wpi"}', $first->payload);

        delay(0.6);
        $js->inProgress($first)->await();

        try {
            $js->fetchBatch($stream, $consumer, 1, 500)->await();
            self::fail('Expected no immediate redelivery after WPI heartbeat.');
        } catch (JetStreamException $e) {
            self::assertMatchesRegularExpression('/status (404|408)|No messages received within timeout/i', $e->getMessage());
        }

        // Generous deadline: redelivery is due ~ack_wait (3s) after the WPI, but the poll must tolerate
        // server-timer jitter and a slow (xdebug-instrumented) run without flaking (#70 family).
        $redelivered = null;
        $deadline = $this->monotonic() + 12.0;
        while ($redelivered === null && $this->monotonic() < $deadline) {
            try {
                $redelivered = $js->fetchNext($stream, $consumer, 800)->await();
            } catch (JetStreamException $e) {
                if (!preg_match('/status (404|408)|No messages received within timeout/i', $e->getMessage())) {
                    throw $e;
                }
            }
        }

        self::assertNotNull($redelivered);
        self::assertSame('{"event":"wpi"}', $redelivered->payload);
        $js->ack($redelivered)->await();

        // TERM should stop further redeliveries for a message. The probe runs once ack_wait (3 s) is over,
        // when a message that was not acknowledged at all would have been redelivered: before it, the probe
        // could only tell a TERM from a NAK.
        $js->publish($subject, '{"event":"term"}')->await();
        $toTerm = $js->fetchNext($stream, $consumer, 4_000)->await();
        self::assertSame('{"event":"term"}', $toTerm->payload);
        $js->term($toTerm)->await();

        delay(3.5);
        try {
            $js->fetchBatch($stream, $consumer, 1, 700)->await();
            self::fail('Expected TERM-ed message to stop redelivery.');
        } catch (JetStreamException $e) {
            self::assertMatchesRegularExpression('/status (404|408)|No messages received within timeout/i', $e->getMessage());
        }

        $js->deleteConsumer($stream, $consumer)->await();
        $js->deleteStream($stream)->await();
        $client->disconnect()->await();
    }

    /**
     * Verifies pull-consumer iterator batching processes messages across chained pulls.
     */
    public function testJetStreamPullIteratorBatching(): void
    {
        $this->requireIntegrationEnabled();

        $stream = 'IT_' . strtoupper(bin2hex(random_bytes(3)));
        $subject = 'it.' . strtolower($stream) . '.pull.iterator';
        $consumer = 'C_' . strtoupper(bin2hex(random_bytes(2)));

        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $js = $client->jetStream();
        $js->createStream($stream, [$subject])->await();
        $js->createConsumer($stream, $consumer, $subject)->await();

        for ($i = 1; $i <= 5; $i++) {
            $js->publish($subject, json_encode(['n' => $i], JSON_THROW_ON_ERROR))->await();
        }

        $seen = [];
        $total = $js->pullConsumer($stream, $consumer)
            ->setBatching(2)
            ->setExpiresMs(700)
            ->setIterations(4)
            ->handle(static function (NatsMessage $message, $context) use (&$seen): void {
                $seen[] = $message->payload;
                if ($message->replyTo !== null && $message->replyTo !== '') {
                    $context->ack($message)->await();
                }
            })->await();

        sort($seen);
        self::assertSame(5, $total);
        self::assertSame([
            '{"n":1}',
            '{"n":2}',
            '{"n":3}',
            '{"n":4}',
            '{"n":5}',
        ], $seen);

        $js->deleteConsumer($stream, $consumer)->await();
        $js->deleteStream($stream)->await();
        $client->disconnect()->await();
    }

    /**
     * Verifies an infinite consume loop with setMaxBytes() survives an oversized pending head
     * message: the server answers the pull with a 409 "Message Size Exceeds MaxBytes" completion
     * status, and the loop must keep (paced) pulling instead of stopping permanently, delivering
     * a fitting message once the oversized one is removed (#153).
     */
    public function testJetStreamInfiniteConsumeWithMaxBytesSurvivesOversizedPendingMessage(): void
    {
        $this->requireIntegrationEnabled();

        $stream = 'IT_' . strtoupper(bin2hex(random_bytes(3)));
        $subject = 'it.' . strtolower($stream) . '.pull.maxbytes';
        $consumer = 'C_' . strtoupper(bin2hex(random_bytes(2)));

        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $js = $client->jetStream();
        $js->createStream($stream, [$subject])->await();
        $js->createConsumer($stream, $consumer, $subject)->await();

        // The head message exceeds the pull max_bytes cap by an order of magnitude.
        $oversizedAck = $js->publish($subject, str_repeat('x', 4096))->await();

        // Contract check: a direct capped fetch against the oversized head surfaces the 409
        // completion status (this is the status the iterator must keep polling through).
        try {
            $js->fetchBatch($stream, $consumer, 1, 500, ['max_bytes' => 512])->await();
            self::fail('Expected a 409 MaxBytes status for an oversized pending head message.');
        } catch (JetStreamException $e) {
            self::assertSame(409, $e->getCode());
            self::assertStringContainsStringIgnoringCase('maxbytes', $e->getMessage());
        }

        $iter = $js->pullConsumer($stream, $consumer)
            ->setBatching(1)
            ->setExpiresMs(500)
            ->setMaxBytes(512)
            ->setIterations(null); // infinite

        $received = [];
        $future = $iter->handle(static function (NatsMessage $message, $context) use (&$received, $iter): void {
            $received[] = $message->payload;
            if ($message->replyTo !== null && $message->replyTo !== '') {
                $context->ack($message)->await();
            }
            $iter->stop();
        });

        // Let the loop face the 409 window at least once, then clear the oversized head and
        // publish a message that fits: a loop that (wrongly) stopped on the 409 never delivers it.
        delay(0.25);
        $js->deleteMessage($stream, $oversizedAck->seq)->await();
        $js->publish($subject, '{"n":"fits"}')->await();

        try {
            $total = $future->await(new TimeoutCancellation(10));
        } catch (CancelledException) {
            $iter->stop();
            self::fail('Infinite consume loop did not deliver the follow-up message after the MaxBytes 409 window.');
        }

        self::assertSame(1, $total);
        self::assertSame(['{"n":"fits"}'], $received);

        $js->deleteConsumer($stream, $consumer)->await();
        $js->deleteStream($stream)->await();
        $client->disconnect()->await();
    }

    /** @return iterable<string, array{string}> */
    public static function pinnedRunEndings(): iterable
    {
        yield 'stop' => ['stop'];
        yield 'another subscription\'s handler fails the run' => ['handler failure'];
    }

    /**
     * A pinned_client group's pin survives a run that ends before its first pull retires (#208). Run 1 pulls a batch of
     * 10 with two messages stored, so its first pull holds both and stays open; the server pins the group and the
     * worker reads the messages (the consumer reports them pending ack, and a flush's PONG behind them proves the
     * client routed them). The run then ends: by stop(), which leaves them undelivered, or by another subscription's
     * handler failing with handlerErrorsFailOperations, which hands them to the handler first (acked there). A third
     * message is stored and run 2 starts on the same iterator: its pull carries the pin, so the server serves it at
     * once under that pin, the consumer still pinned to it. Up to 2.25.8 the restart pulled without the pin and the
     * server held the pull until the pin's priority_timeout (here 30 s, two minutes by default) had passed.
     */
    #[DataProvider('pinnedRunEndings')]
    public function testJetStreamPinnedGroupKeepsItsPinWhenARunEndsBeforeItsFirstPullRetires(string $ending): void
    {
        $this->requireIntegrationEnabled();

        $stream = 'IT_' . strtoupper(bin2hex(random_bytes(3)));
        $subject = 'it.' . strtolower($stream) . '.pull.pinned';
        $other = 'it.' . strtolower($stream) . '.other';
        $consumer = 'C_' . strtoupper(bin2hex(random_bytes(2)));

        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()], handlerErrorsFailOperations: true));
        $client->connect()->await();
        $publisher = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $publisher->connect()->await();
        $js = $client->jetStream();
        $iterator = null;

        try {
            $js->createStream($stream, [$subject])->await();
            $js->createConsumer($stream, $consumer, $subject, [
                'ack_policy' => 'explicit',
                'priority_policy' => 'pinned_client',
                'priority_groups' => ['g'],
                'priority_timeout' => 30_000_000_000,
            ])->await();
            $client->subscribe($other, static function (): void {
                throw new \RuntimeException('the other subscription\'s handler failed');
            })->await();
            $js->publish($subject, 'm-1')->await();
            $js->publish($subject, 'm-2')->await();

            $iterator = $js->pullConsumer($stream, $consumer)->setGroup('g')->setBatching(10)->setDepth(2)->setExpiresMs(30_000);
            $handled = [];
            $run1 = $iterator->handle(static function (NatsMessage $message, JetStreamContext $context) use (&$handled): void {
                $handled[] = $message->payload;
                $context->ack($message)->await();
            });

            $deadline = $this->monotonic() + 5.0;
            do {
                $info = $js->getConsumer($stream, $consumer)->await()->raw;
                $pin = $info['priority_groups'][0]['pinned_client_id'] ?? null;
                if (is_string($pin) && $pin !== '' && ($info['num_ack_pending'] ?? 0) === 2) {
                    break;
                }
                self::assertLessThan($deadline, $this->monotonic(), 'the server pinned the group and sent run 1 both messages');
                delay(0.02);
            } while (true);
            // Its PONG comes behind the two messages: once it is read, the worker has routed them.
            $client->flush()->await(new TimeoutCancellation(5));
            self::assertFalse($run1->isComplete(), 'run 1\'s first pull is still open');

            if ($ending === 'stop') {
                $iterator->stop();
                self::assertSame(0, $run1->await(new TimeoutCancellation(5)));
                self::assertSame([], $handled, 'stop() leaves the batch undelivered');
            } else {
                $publisher->publish($other, 'x')->await();
                $publisher->flush()->await(new TimeoutCancellation(5));
                try {
                    $run1->await(new TimeoutCancellation(5));
                    self::fail('run 1 ends with the other handler\'s failure');
                } catch (\RuntimeException $failure) {
                    self::assertSame('the other subscription\'s handler failed', $failure->getMessage());
                }
                self::assertSame(['m-1', 'm-2'], $handled, 'the failing run handed its batch over first');
            }

            $js->publish($subject, 'm-3')->await();
            $iterator->setBatching(1)->setIterations(1);
            $received = [];
            $run2 = $iterator->handle(static function (NatsMessage $message, JetStreamContext $context) use (&$received): void {
                $received[] = [$message->payload, $context->pinIdOf($message)];
                $context->ack($message)->await();
            });
            // Bounded well inside the pin's 30 s priority_timeout: a pull without the pin waits that out.
            try {
                self::assertSame(1, $run2->await(new TimeoutCancellation(10)));
            } catch (CancelledException) {
                self::fail('run 2 was not served within 10 s: its pull did not carry the pin, and the server holds it until the pin\'s priority_timeout');
            }
            self::assertSame([['m-3', $pin]], $received, 'the restart is served at once, under the original pin');
            $after = $js->getConsumer($stream, $consumer)->await()->raw;
            self::assertSame($pin, $after['priority_groups'][0]['pinned_client_id'] ?? null, 'the group is still pinned to the original pin');
        } finally {
            $iterator?->stop();
            try {
                $js->deleteConsumer($stream, $consumer)->await();
                $js->deleteStream($stream)->await();
            } finally {
                $publisher->disconnect()->await();
                $client->disconnect()->await();
            }
        }
    }

    /**
     * Verifies durable push helper delivers live payloads to subscribed handlers.
     */
    public function testJetStreamPushConsumerHelperDelivery(): void
    {
        $this->requireIntegrationEnabled();

        $stream = 'IT_' . strtoupper(bin2hex(random_bytes(3)));
        $subject = 'it.' . strtolower($stream) . '.push';
        $consumer = 'C_' . strtoupper(bin2hex(random_bytes(2)));

        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $js = $client->jetStream();
        $js->createStream($stream, [$subject])->await();

        $received = null;
        $sid = $js->subscribePushConsumer(
            $stream,
            $consumer,
            static function (NatsMessage $message) use (&$received, $js): void {
                $received = $message;
                $js->ack($message)->await();
            },
            null,
            $subject,
        )->await();

        $js->publish($subject, '{"event":"push"}')->await();

        $cancellation = new TimeoutCancellation(4.0);
        try {
            while ($received === null) {
                $client->processIncoming($cancellation)->await();
            }
        } catch (CancelledException) {
        }

        self::assertInstanceOf(NatsMessage::class, $received);
        self::assertSame('{"event":"push"}', $received->payload);

        $client->unsubscribe($sid)->await();
        $js->deleteConsumer($stream, $consumer)->await();
        $js->deleteStream($stream)->await();
        $client->disconnect()->await();
    }

    /**
     * #150 - a REAL JetStream push consumer whose handler calls the JetStream ack path (`ack()`,
     * which publishes `+ACK` to the message reply subject) while the connection is Draining. The
     * server pushes a message that stays buffered on the subscriber's socket (no pump before drain),
     * so drain()'s own flush-phase read delivers it during Draining; the handler's ack must reach the
     * wire even though the connection is no longer Open, the subscriber must end Closed, and the ack
     * must be recorded server-side (num_ack_pending and num_pending both drain to 0), confirming the
     * delivered message was durably acknowledged rather than left for redelivery.
     */
    public function testDrainDeliversJetStreamPushConsumerAckToTheServer(): void
    {
        $this->requireIntegrationEnabled();

        $stream = 'IT_' . strtoupper(bin2hex(random_bytes(3)));
        $subject = 'it.' . strtolower($stream) . '.drainack';
        $consumer = 'C_' . strtoupper(bin2hex(random_bytes(2)));

        // Admin connection creates the stream/consumer and later verifies the ack server-side.
        $admin = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $admin->connect()->await();
        $adminJs = $admin->jetStream();
        $adminJs->createStream($stream, [$subject])->await();

        // Subscriber runs the push consumer; disable heartbeats so no background self-read consumes
        // the pushed message before drain()'s flush-phase read does.
        $subscriber = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()], pingIntervalSeconds: 0));
        $subscriber->connect()->await();
        $js = $subscriber->jetStream();

        $handled = false;
        $ackError = null;
        $ackState = null;
        $js->subscribePushConsumer(
            $stream,
            $consumer,
            static function (NatsMessage $message) use (&$handled, &$ackError, &$ackState, $js, $subscriber): void {
                $handled = true;
                $ackState = $subscriber->state();
                try {
                    // The real JetStream ack path; it must reach the wire while state is Draining.
                    $js->ack($message)->await();
                } catch (\Throwable $e) {
                    $ackError = $e;
                }
            },
            null,
            $subject,
        )->await();
        // Register the consumer interest server-side before publishing.
        $subscriber->flush()->await();

        // Publish one message, then do NOT pump: the server's push MSG stays buffered on the socket
        // until drain()'s flush-phase read consumes and delivers it during Draining. The drain starts once
        // the server has pushed it, which it then counts as waiting for an ack, rather than after a fixed
        // pause: a server slower than that pause would push it after the drain's UNSUB, to no one.
        $adminJs->publish($subject, '{"event":"drain-ack"}')->await();
        $deadline = $this->monotonic() + 5.0;
        $ackPending = (int) ($adminJs->getConsumer($stream, $consumer)->await()->raw['num_ack_pending'] ?? 0);
        while ($ackPending < 1 && $this->monotonic() < $deadline) {
            delay(0.05);
            $ackPending = (int) ($adminJs->getConsumer($stream, $consumer)->await()->raw['num_ack_pending'] ?? 0);
        }
        self::assertGreaterThanOrEqual(1, $ackPending, 'the server must push the message, and count it as waiting for an ack, before the drain starts');

        $subscriber->drain()->await();

        self::assertTrue($handled, 'the push message must be delivered to the handler during drain');
        self::assertSame(ConnectionState::Draining, $ackState, 'the ack must run while the connection is Draining');
        self::assertNull($ackError, 'the JetStream ack must not throw while the connection is Draining');
        self::assertSame(ConnectionState::Closed, $subscriber->state());

        // Server-side: the delivered message must be acknowledged (nothing left to ack, nothing left
        // pending), proving the ack sent during drain was durably recorded rather than lost.
        $deadline = $this->monotonic() + 5.0;
        $info = $adminJs->getConsumer($stream, $consumer)->await();
        while (
            ((int) ($info->raw['num_ack_pending'] ?? -1) !== 0 || (int) ($info->raw['num_pending'] ?? -1) !== 0)
            && $this->monotonic() < $deadline
        ) {
            delay(0.1);
            $info = $adminJs->getConsumer($stream, $consumer)->await();
        }
        self::assertSame(0, (int) ($info->raw['num_ack_pending'] ?? -1), 'the ack sent during drain must be recorded server-side');
        self::assertSame(0, (int) ($info->raw['num_pending'] ?? -1), 'the delivered message must not be left pending for redelivery');

        $adminJs->deleteConsumer($stream, $consumer)->await();
        $adminJs->deleteStream($stream)->await();
        $admin->disconnect()->await();
    }

    /**
     * Verifies durable push helper works with an explicit deliver subject.
     */
    public function testJetStreamPushConsumerWithExplicitDeliverSubject(): void
    {
        $this->requireIntegrationEnabled();

        $stream = 'IT_' . strtoupper(bin2hex(random_bytes(3)));
        $subject = 'it.' . strtolower($stream) . '.push.explicit';
        $deliver = 'deliver.' . strtolower($stream) . '.events';
        $consumer = 'C_' . strtoupper(bin2hex(random_bytes(2)));

        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $js = $client->jetStream();
        $js->createStream($stream, [$subject])->await();

        $received = null;
        $sid = $js->subscribePushConsumer(
            $stream,
            $consumer,
            static function (NatsMessage $message) use (&$received, $js): void {
                $received = $message;
                $js->ack($message)->await();
            },
            $deliver,
            $subject,
        )->await();

        $js->publish($subject, '{"event":"push-explicit"}')->await();

        $cancellation = new TimeoutCancellation(4.0);
        try {
            while ($received === null) {
                $client->processIncoming($cancellation)->await();
            }
        } catch (CancelledException) {
        }

        self::assertInstanceOf(NatsMessage::class, $received);
        self::assertSame('{"event":"push-explicit"}', $received->payload);

        $client->unsubscribe($sid)->await();
        $js->deleteConsumer($stream, $consumer)->await();
        $js->deleteStream($stream)->await();
        $client->disconnect()->await();
    }

    /**
     * Verifies ephemeral push helper delivers payloads and supports explicit ACK handling.
     */
    public function testJetStreamEphemeralPushConsumerDelivery(): void
    {
        $this->requireIntegrationEnabled();

        $stream = 'IT_' . strtoupper(bin2hex(random_bytes(3)));
        $subject = 'it.' . strtolower($stream) . '.push.ephemeral';

        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $js = $client->jetStream();
        $js->createStream($stream, [$subject])->await();

        $received = null;
        $sid = $js->subscribeEphemeralPushConsumer(
            $stream,
            static function (NatsMessage $message) use (&$received, $js): void {
                $received = $message;
                if ($message->replyTo !== null && $message->replyTo !== '') {
                    $js->ack($message)->await();
                }
            },
            null,
            $subject,
        )->await();

        $js->publish($subject, '{"event":"ephemeral-push"}')->await();

        $cancellation = new TimeoutCancellation(4.0);
        try {
            while ($received === null) {
                $client->processIncoming($cancellation)->await();
            }
        } catch (CancelledException) {
        }

        self::assertInstanceOf(NatsMessage::class, $received);
        self::assertSame('{"event":"ephemeral-push"}', $received->payload);

        $client->unsubscribe($sid)->await();
        $js->deleteStream($stream)->await();
        $client->disconnect()->await();
    }

    /**
     * Verifies ordered consumer delivery still works when the first matching message is not stream sequence 1.
     */
    public function testJetStreamOrderedConsumerWithFilteredSubjectAfterPriorMessages(): void
    {
        $this->requireIntegrationEnabled();

        $stream = 'IT_' . strtoupper(bin2hex(random_bytes(3)));
        $subjectPrefix = 'it.' . strtolower($stream);
        $nonMatchingSubject = $subjectPrefix . '.other';
        $matchingSubject = $subjectPrefix . '.match';

        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $js = $client->jetStream();
        $js->createStream($stream, [$subjectPrefix . '.>'])->await();

        // Advance the stream sequence with a non-matching subject first.
        $js->publish($nonMatchingSubject, '{"event":"other"}')->await();

        $received = [];
        $sid = $js->subscribeOrderedConsumer(
            $stream,
            static function (NatsMessage $message) use (&$received): void {
                $received[] = $message->payload;
            },
            $matchingSubject,
        )->await();

        // Publish several matching messages interleaved with non-matching ones, so the matching
        // messages have CONSECUTIVE consumer sequences but NON-contiguous stream sequences. They must
        // all arrive in order with no duplicates and without a recreate storm (the P0 regression
        // guard: stream-sequence-based gap detection would spuriously recreate on every message).
        $expected = [];
        for ($i = 1; $i <= 5; $i++) {
            $payload = sprintf('{"event":"ordered-%d"}', $i);
            $expected[] = $payload;
            $js->publish($matchingSubject, $payload)->await();
            $js->publish($nonMatchingSubject, '{"event":"other"}')->await();
        }

        $cancellation = new TimeoutCancellation(8.0);
        try {
            while (count($received) < count($expected)) {
                $client->processIncoming($cancellation)->await();
            }
        } catch (CancelledException) {
        }

        // In order, complete, and de-duplicated.
        self::assertSame($expected, $received);
        self::assertSame($received, array_values(array_unique($received)));

        $client->unsubscribe($sid)->await();
        $js->deleteStream($stream)->await();
        $client->disconnect()->await();
    }

    /**
     * Verifies an ordered consumer started AFTER messages already exist replays the full backlog of
     * matching messages in order and de-duplicated, over a stream whose matching messages have
     * non-contiguous stream sequences (interleaved with non-matching subjects). This exercises the
     * same in-order replay path the gap-recovery recreate uses (by-sequence replay over a filtered
     * consumer), validated end-to-end against a live server (#87). A genuine mid-stream delivery gap
     * cannot be forced from the client against a healthy server, so the recreate trigger itself is
     * covered by the unit tests in JetStreamContextTest.
     */
    public function testJetStreamOrderedConsumerReplaysPreExistingBacklogInOrder(): void
    {
        $this->requireIntegrationEnabled();

        $stream = 'IT_' . strtoupper(bin2hex(random_bytes(3)));
        $subjectPrefix = 'it.' . strtolower($stream);
        $matchingSubject = $subjectPrefix . '.match';
        $nonMatchingSubject = $subjectPrefix . '.other';

        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $js = $client->jetStream();
        $js->createStream($stream, [$subjectPrefix . '.>'])->await();

        // Publish a backlog BEFORE the ordered consumer exists: matching messages interleaved with
        // non-matching ones, so the matching set has non-contiguous stream sequences.
        $expected = [];
        for ($i = 1; $i <= 8; $i++) {
            $js->publish($nonMatchingSubject, '{"event":"other"}')->await();
            $payload = sprintf('{"event":"backlog-%d"}', $i);
            $expected[] = $payload;
            $js->publish($matchingSubject, $payload)->await();
        }

        $received = [];
        $sid = $js->subscribeOrderedConsumer(
            $stream,
            static function (NatsMessage $message) use (&$received): void {
                $received[] = $message->payload;
            },
            $matchingSubject,
        )->await();

        $cancellation = new TimeoutCancellation(10.0);
        try {
            while (count($received) < count($expected)) {
                $client->processIncoming($cancellation)->await();
            }
        } catch (CancelledException) {
        }

        // The whole backlog replayed in order, complete, with no duplicates.
        self::assertSame($expected, $received);
        self::assertSame($received, array_values(array_unique($received)));

        $client->unsubscribe($sid)->await();
        $js->deleteStream($stream)->await();
        $client->disconnect()->await();
    }

    /**
     * Forces a GENUINE ordered-consumer sequence gap on a live server by dropping one inbound delivery
     * frame at the transport layer, then asserts the automatic recreate + server-side by-sequence
     * replay restores complete, in-order, de-duplicated delivery. This validates the recreate path
     * end-to-end (which FakeTransport cannot model and a healthy server will not produce on its own),
     * and the stale-delivery fence (old-consumer frames still in flight after the recreate carry the
     * old consumer name and must be ignored) (#86/#87).
     */
    public function testJetStreamOrderedConsumerRecoversFromDroppedDeliveryInOrder(): void
    {
        $this->requireIntegrationEnabled();

        $stream = 'IT_' . strtoupper(bin2hex(random_bytes(3)));
        $subject = 'it.' . strtolower($stream) . '.evt';

        // Drop exactly the SECOND JetStream data delivery, creating a consumer-sequence gap the client
        // must detect and recover from. A data delivery is identified type-agnostically (MSG or HMSG)
        // by its $JS.ACK reply subject (which carries the sequence metadata); idle heartbeats and
        // flow-control frames have no $JS.ACK reply, so they are never dropped. (The delivered frame's
        // subject is the original message subject, not the deliver inbox, so we key off the reply.)
        $ordDeliveries = 0;
        $dropped = 0;
        $shouldDrop = static function (string $frame) use (&$ordDeliveries, &$dropped): bool {
            if (!str_contains($frame, '$JS.ACK.')) {
                return false;
            }

            $ordDeliveries++;
            if ($ordDeliveries === 2 && $dropped === 0) {
                $dropped++;

                return true;
            }

            return false;
        };

        $options = new NatsOptions(servers: [$this->integrationServerUrl()]);
        $client = new NatsClient($options, new DroppingTransport(new AmpSocketTransport($options), $shouldDrop));
        $client->connect()->await();

        $js = $client->jetStream();
        $js->createStream($stream, [$subject])->await();

        $received = [];
        $sid = $js->subscribeOrderedConsumer(
            $stream,
            static function (NatsMessage $message) use (&$received): void {
                $received[] = $message->payload;
            },
            $subject,
        )->await();

        $expected = [];
        for ($i = 1; $i <= 5; $i++) {
            $payload = sprintf('{"event":"ord-%d"}', $i);
            $expected[] = $payload;
            $js->publish($subject, $payload)->await();
        }

        $cancellation = new TimeoutCancellation(15.0);
        try {
            while (count($received) < count($expected)) {
                $client->processIncoming($cancellation)->await();
            }
        } catch (CancelledException) {
        }

        // Exactly one delivery was dropped on the wire, yet every message arrives once and in order:
        // the client detected the gap, recreated the consumer, and the server replayed the remainder.
        self::assertSame(1, $dropped, 'the test must have dropped exactly one ordered delivery');
        self::assertSame($expected, $received);
        self::assertSame($received, array_values(array_unique($received)));

        $client->unsubscribe($sid)->await();
        $js->deleteStream($stream)->await();
        $client->disconnect()->await();
    }

    /**
     * A watch() over more messages than the pending bound, with a handler that makes a request, gets through with the
     * consumer it started with (#446). The read that brings the reply brings the replay in too; a message dropped
     * there made the consumer again, over and over, so the watch never caught up.
     */
    public function testJetStreamKeyValueWatchReplaysPastThePendingBoundWhileItsHandlerMakesRequests(): void
    {
        $this->requireIntegrationEnabled();

        $bucket = 'it_' . bin2hex(random_bytes(3));

        // Drops nothing: it only collects the consumer named by each delivery's $JS.ACK reply subject, the token after
        // the stream name in both subject forms.
        $consumers = [];
        $recordConsumer = static function (string $frame) use (&$consumers, $bucket): bool {
            if (preg_match('/^H?MSG \S+ \S+ \$JS\.ACK\.(?:\S+\.)?KV_' . $bucket . '\.([^.\s]+)\./', $frame, $match) === 1) {
                $consumers[$match[1]] = true;
            }

            return false;
        };

        $errors = [];
        $options = new NatsOptions(
            servers: [$this->integrationServerUrl()],
            errorListener: static function (\Throwable $error) use (&$errors): void {
                $errors[] = $error->getMessage();
            },
        );
        $client = new NatsClient($options, new DroppingTransport(new AmpSocketTransport($options), $recordConsumer));
        $client->connect()->await();

        $kv = $client->jetStream()->keyValue($bucket);
        $kv->create(['storage' => 'memory'])->await();

        $expected = [];
        for ($i = 0; $i < 1500; $i++) {
            $expected[] = 'k.' . $i;
            $kv->put('k.' . $i, 'x')->await();
        }

        $received = [];
        $caughtUp = false;
        $sid = $kv->watch(
            static function (KeyValueEntry $entry) use ($kv, &$received): void {
                $kv->get($entry->key)->await();
                $received[] = $entry->key;
            },
            '>',
            new KeyWatchOptions(onCaughtUp: static function () use (&$caughtUp): void {
                $caughtUp = true;
            }),
        )->await();

        $cancellation = new TimeoutCancellation(10.0);
        try {
            while (!$caughtUp) {
                $client->processIncoming($cancellation)->await();
            }
        } catch (CancelledException) {
        }

        self::assertSame($expected, $received);
        self::assertTrue($caughtUp);
        self::assertSame([], $errors);
        self::assertCount(1, $consumers);

        $client->jetStream()->stopOrderedConsumer($sid)->await();
        $kv->deleteBucket()->await();
        $client->disconnect()->await();
    }

    /**
     * Verifies the idle-heartbeat watchdog (#113) recreates an ordered consumer whose server-side
     * consumer disappeared. Deleting the consumer out-of-band stands in for an inactive_threshold reap
     * or a mem_storage R1 restart: the deliver inbox is left with no producer and no heartbeat, and the
     * sequence-gap logic can never observe this because no frame arrives. The watchdog must notice the
     * silence and recreate, so a message published afterwards is still delivered in order. On a client
     * without the watchdog the second message never arrives and this test times out.
     */
    public function testJetStreamOrderedConsumerWatchdogRecreatesReapedConsumer(): void
    {
        $this->requireIntegrationEnabled();

        $stream = 'IT_' . strtoupper(bin2hex(random_bytes(3)));
        $subject = 'it.' . strtolower($stream) . '.evt';

        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $js = $client->jetStream();
        $js->createStream($stream, [$subject])->await();

        $received = [];
        // 200 ms heartbeat -> the watchdog recreates after ~400 ms of silence.
        $sid = $js->subscribeOrderedConsumer(
            $stream,
            static function (NatsMessage $message) use (&$received): void {
                $received[] = $message->payload;
            },
            $subject,
            200_000_000,
        )->await();

        // Deliver a first message so the consumer has a known in-order position (its ephemeral name is
        // then the only consumer on the fresh stream).
        $js->publish($subject, '{"event":"before"}')->await();
        $cancellation = new TimeoutCancellation(15.0);
        try {
            while ($received === []) {
                $client->processIncoming($cancellation)->await();
            }
        } catch (CancelledException) {
        }
        // assertContains (not assertSame) so $received keeps a dynamic count for the second wait loop.
        self::assertContains('{"event":"before"}', $received);

        // Delete the ordered consumer server-side, standing in for a reap.
        $names = $js->consumerNames($stream)->await();
        self::assertCount(1, $names, 'the ordered consumer must be the only consumer on the stream');
        $js->deleteConsumer($stream, $names[0])->await();

        // Publish while the deliver inbox is dead, then pump the read loop so the watchdog recreate's
        // request/reply can complete; a new consumer must appear and deliver this message in order.
        $js->publish($subject, '{"event":"after"}')->await();
        $cancellation = new TimeoutCancellation(15.0);
        try {
            while (count($received) < 2) {
                $client->processIncoming($cancellation)->await();
            }
        } catch (CancelledException) {
        }

        self::assertSame(['{"event":"before"}', '{"event":"after"}'], $received, 'the watchdog must recreate the reaped consumer and resume in-order delivery');

        $client->unsubscribe($sid)->await();
        $js->deleteStream($stream)->await();
        $client->disconnect()->await();
    }

    /**
     * After a delivery a recreate resumes from by_start_sequence, which the server refuses beside opt_start_time, so
     * an ordered consumer started by_start_time must leave the time out there (#421). The whole list is compared: a
     * recreate that starts from the time again delivers the first three messages a second time.
     */
    public function testJetStreamOrderedConsumerStartedByStartTimeSurvivesADeletedConsumer(): void
    {
        $this->requireIntegrationEnabled();

        $stream = 'IT_' . strtoupper(bin2hex(random_bytes(3)));
        $subject = 'it.' . strtolower($stream) . '.evt';

        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $js = $client->jetStream();
        $js->createStream($stream, [$subject])->await();

        foreach (['m1', 'm2', 'm3'] as $payload) {
            $js->publish($subject, $payload)->await();
        }

        $received = [];
        $sid = $js->subscribeOrderedConsumer(
            $stream,
            static function (NatsMessage $message) use (&$received): void {
                $received[] = $message->payload;
            },
            $subject,
            200_000_000,
            ['deliver_policy' => 'by_start_time', 'opt_start_time' => gmdate('Y-m-d\TH:i:s\Z', time() - 60)],
        )->await();

        $cancellation = new TimeoutCancellation(15.0);
        try {
            while (count($received) < 3) {
                $client->processIncoming($cancellation)->await();
            }
        } catch (CancelledException) {
        }
        // assertContains (not assertSame) so $received keeps a dynamic count for the second wait loop.
        self::assertContains('m3', $received);

        // Delete the ordered consumer server-side, standing in for a reap.
        $names = $js->consumerNames($stream)->await();
        self::assertCount(1, $names, 'the ordered consumer must be the only consumer on the stream');
        $js->deleteConsumer($stream, $names[0])->await();

        foreach (['m4', 'm5', 'm6'] as $payload) {
            $js->publish($subject, $payload)->await();
        }
        $cancellation = new TimeoutCancellation(15.0);
        try {
            while (count($received) < 6) {
                $client->processIncoming($cancellation)->await();
            }
        } catch (CancelledException) {
        }

        self::assertSame(['m1', 'm2', 'm3', 'm4', 'm5', 'm6'], $received, 'the recreated consumer must resume after the last delivery');

        $js->stopOrderedConsumer($sid)->await();
        $js->deleteStream($stream)->await();
        $client->disconnect()->await();
    }

    /**
     * An updates-only watch whose consumer is lost before its first update: the consumer made again starts where the
     * lost one began, so the updates published meanwhile arrive, in order, and the value from before the watch does
     * not (#462).
     */
    public function testJetStreamKeyValueUpdatesOnlyWatchKeepsTheUpdatesPublishedAfterItsConsumerWasLostUnused(): void
    {
        $this->requireIntegrationEnabled();

        $bucket = 'lost' . strtolower(bin2hex(random_bytes(3)));
        $client = new NatsClient(new NatsOptions(
            servers: [$this->integrationServerUrl()],
        ));
        $client->connect()->await();

        $js = $client->jetStream();
        $kv = $js->keyValue($bucket);
        $kv->create()->await();
        $kv->put('before', 'v0')->await();

        $seen = [];
        $sid = $kv->watch(
            static function (KeyValueEntry $entry) use (&$seen): void {
                $seen[] = $entry->value;
            },
            '>',
            new KeyWatchOptions(updatesOnly: true, idleHeartbeat: 150_000_000),
        )->await();

        // No read has run since the watch started, so its consumer has handed nothing over when it goes.
        $names = $js->consumerNames($kv->streamName())->await();
        self::assertCount(1, $names, 'the watch consumer must be the only consumer on the KV stream');
        $js->deleteConsumer($kv->streamName(), $names[0])->await();

        foreach (['v1', 'v2', 'v3'] as $value) {
            $kv->put($value, $value)->await();
        }

        $cancellation = new TimeoutCancellation(10.0);
        try {
            while (count($seen) < 3) {
                $client->processIncoming($cancellation)->await();
            }
        } catch (CancelledException) {
        }

        self::assertSame(['v1', 'v2', 'v3'], $seen);

        $js->stopOrderedConsumer($sid)->await();
        $kv->deleteBucket()->await();
        $client->disconnect()->await();
    }

    /**
     * The revisions of the old bucket, and those written to the one made again.
     *
     * @return iterable<string, array{int, int}>
     */
    public static function bucketsMadeAgain(): iterable
    {
        yield 'the old bucket larger than the new one' => [20, 8];
        yield 'the old bucket smaller than the new one' => [2, 8];
    }

    /**
     * A bucket deleted and made again under its name counts its revisions from 1. A watch hands over everything written
     * to the new one, also what was written before its consumer was made again, also when the old bucket was longer
     * than the new one is (#464).
     */
    #[DataProvider('bucketsMadeAgain')]
    public function testJetStreamKeyValueWatchHandsOverEverythingWrittenToABucketMadeAgain(int $revisionsBefore, int $writtenAfter): void
    {
        $this->requireIntegrationEnabled();

        $bucket = 'again' . strtolower(bin2hex(random_bytes(3)));
        $client = new NatsClient(new NatsOptions(
            servers: [$this->integrationServerUrl()],
        ));
        $client->connect()->await();

        $js = $client->jetStream();
        $kv = $js->keyValue($bucket);
        $kv->create()->await();
        for ($revision = 1; $revision < $revisionsBefore; $revision++) {
            $kv->put('key', 'old' . $revision)->await();
        }

        $seen = [];
        $sid = $kv->watch(
            static function (KeyValueEntry $entry) use (&$seen): void {
                $seen[] = [$entry->value, $entry->revision];
            },
            '>',
            new KeyWatchOptions(updatesOnly: true, idleHeartbeat: 150_000_000),
        )->await();
        $readUntil = static function (int $count) use ($client, &$seen): void {
            $cancellation = new TimeoutCancellation(15.0);
            try {
                while (count($seen) < $count) {
                    $client->processIncoming($cancellation)->await();
                }
            } catch (CancelledException) {
            }
        };
        $kv->put('key', 'watched')->await();
        $readUntil(1);

        $js->deleteStream($kv->streamName())->await();
        $kv->create()->await();
        $expected = [['watched', $revisionsBefore]];
        for ($revision = 1; $revision <= $writtenAfter; $revision++) {
            $kv->put('new' . $revision, 'new' . $revision)->await();
            $expected[] = ['new' . $revision, $revision];
        }
        $readUntil(count($expected));

        self::assertSame($expected, $seen);

        $js->stopOrderedConsumer($sid)->await();
        $kv->deleteBucket()->await();
        $client->disconnect()->await();
    }

    /**
     * Verifies the idle-heartbeat watchdog (#113) surfaces a "not active" error when a KV watch's
     * server-side consumer disappears. The default KV watch previously requested no idle heartbeat, so
     * total silence was indistinguishable from an idle stream and a reaped watch consumer hung forever;
     * the watch now requests a heartbeat, arming the push watchdog. Deleting the watch consumer
     * out-of-band stands in for an inactive_threshold reap - the deliver inbox is left with no producer
     * and no heartbeat - and the watchdog must notice the silence and notify the error listener.
     */
    public function testJetStreamKeyValueWatchWatchdogRecreatesReapedConsumerAndRecovers(): void
    {
        $this->requireIntegrationEnabled();

        $bucket = 'wd' . strtolower(bin2hex(random_bytes(3)));
        $client = new NatsClient(new NatsOptions(
            servers: [$this->integrationServerUrl()],
        ));
        $client->connect()->await();

        $js = $client->jetStream();
        $kv = $js->keyValue($bucket);
        $kv->create()->await();

        $seen = [];
        // 150 ms heartbeat -> the watchdog reacts after ~300 ms of silence.
        $sid = $kv->watch(
            static function (KeyValueEntry $entry) use (&$seen): void {
                $seen[$entry->key] = $entry->value;
            },
            '>',
            new KeyWatchOptions(idleHeartbeat: 150_000_000),
        )->await();

        // Reap the watch consumer server-side: the deliver inbox now has no producer and no
        // heartbeat. The ordered-consumer watchdog must RECREATE it (lossless-watch contract),
        // not merely surface an error and leave the watch dead.
        $names = $js->consumerNames($kv->streamName())->await();
        self::assertCount(1, $names, 'the watch consumer must be the only consumer on the KV stream');
        $js->deleteConsumer($kv->streamName(), $names[0])->await();

        // Wait until the watchdog's replacement consumer exists server-side.
        $deadline = $this->monotonic() + 10.0;
        $replacement = [];
        while ($replacement === [] && $this->monotonic() < $deadline) {
            delay(0.05);
            $replacement = $js->consumerNames($kv->streamName())->await();
        }
        self::assertNotSame([], $replacement, 'the watchdog must recreate the reaped watch consumer');

        // The recovered watch must observe writes made AFTER the reap: end-to-end proof the
        // replacement consumer delivers to the same handler.
        $kv->put('recovered', 'yes')->await();
        $deadline = $this->monotonic() + 10.0;
        while (!isset($seen['recovered']) && $this->monotonic() < $deadline) {
            $client->processIncoming()->await();
            delay(0.02);
        }

        self::assertSame('yes', $seen['recovered'] ?? null, 'the recreated watch must deliver post-reap updates');

        $js->stopOrderedConsumer($sid)->await();
        $kv->deleteBucket()->await();
        $client->disconnect()->await();
    }

    /**
     * Verifies ephemeral pull consumer can fetch and ACK a live message.
     */
    public function testJetStreamEphemeralPullConsumerFetchAndAck(): void
    {
        $this->requireIntegrationEnabled();

        $stream = 'IT_' . strtoupper(bin2hex(random_bytes(3)));
        $subject = 'it.' . strtolower($stream) . '.ephemeral.pull';

        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $js = $client->jetStream();
        $js->createStream($stream, [$subject])->await();

        $consumer = $js->createEphemeralConsumer($stream, $subject)->await();
        self::assertSame($stream, $consumer->streamName);
        self::assertNotSame('', $consumer->name);

        $js->publish($subject, '{"event":"ephemeral"}')->await();
        $message = $js->fetchNext($stream, $consumer->name, 4000)->await();
        self::assertSame('{"event":"ephemeral"}', $message->payload);

        $js->ack($message)->await();
        $js->deleteConsumer($stream, $consumer->name)->await();
        $js->deleteStream($stream)->await();
        $client->disconnect()->await();
    }

    /**
     * Verifies KV bucket lifecycle with put/get/delete and watch delivery.
     */
    public function testJetStreamKeyValueLifecycle(): void
    {
        $this->requireIntegrationEnabled();

        $bucket = 'cfg' . strtolower(bin2hex(random_bytes(2)));
        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $kv = $client->jetStream()->keyValue($bucket);
        $kv->create()->await();

        $watched = null;
        $sid = $kv->watch(static function ($entry) use (&$watched): void {
            $watched = $entry;
        }, 'theme')->await();

        $kv->put('theme', 'dark')->await();

        $cancellation = new TimeoutCancellation(4.0);
        try {
            while ($watched === null) {
                $client->processIncoming($cancellation)->await();
            }
        } catch (CancelledException) {
        }

        self::assertNotNull($watched);
        self::assertSame('theme', $watched->key);
        self::assertSame('dark', $watched->value);

        $entry = $kv->get('theme')->await();
        self::assertNotNull($entry);
        self::assertSame('dark', $entry->value);

        $kv->delete('theme')->await();
        $deleted = $kv->get('theme')->await();
        self::assertNotNull($deleted);
        self::assertNull($deleted->value);
        self::assertSame('DEL', $deleted->operation);

        $client->unsubscribe($sid)->await();
        $kv->deleteBucket()->await();
        $client->disconnect()->await();
    }

    /**
     * Verifies KV update/purge/getAll/getStatus parity operations against live JetStream.
     */
    public function testJetStreamKeyValueAdvancedParityOperations(): void
    {
        $this->requireIntegrationEnabled();

        $bucket = 'adv' . strtolower(bin2hex(random_bytes(2)));
        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $kv = $client->jetStream()->keyValue($bucket);
        $kv->create()->await();

        $kv->put('username', 'alice')->await();
        $entry = $kv->get('username')->await();
        self::assertNotNull($entry);

        $updated = $kv->update('username', 'bob', $entry->revision ?? 0)->await();
        self::assertGreaterThanOrEqual(2, $updated->seq);

        $kv->put('email', 'a@example.com')->await();
        $allBeforePurge = $kv->getAll()->await();
        self::assertSame('bob', $allBeforePurge['username'] ?? null);
        self::assertSame('a@example.com', $allBeforePurge['email'] ?? null);

        $kv->purge('username')->await();
        $allAfterPurge = $kv->getAll()->await();
        self::assertArrayNotHasKey('username', $allAfterPurge);
        self::assertSame('a@example.com', $allAfterPurge['email'] ?? null);

        $status = $kv->getStatus()->await();
        self::assertSame($bucket, $status['bucket']);
        self::assertSame('KV_' . $bucket, $status['stream']);
        self::assertGreaterThanOrEqual(1, (int) $status['messages']);

        $kv->deleteBucket()->await();
        $client->disconnect()->await();
    }

    /**
     * Behavior-preservation guard for #110: keys()/listKeys() must return exactly the non-deleted key
     * names - the same set as array_keys(getAll()) - with a DEL tombstone AND a PURGE tombstone present,
     * and getAll() must return the correct values. This is protocol-agnostic (it asserts the observable
     * result, not the wire mechanism), so it passes on both the old per-key Direct Get path and the new
     * headers-only enumeration + batched getAll path.
     */
    public function testJetStreamKeyValueKeysExcludeTombstonesAndMatchGetAll(): void
    {
        $this->requireIntegrationEnabled();

        $bucket = 'enum' . strtolower(bin2hex(random_bytes(2)));
        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $kv = $client->jetStream()->keyValue($bucket);
        $kv->create()->await();

        // Larger-than-trivial values so a values-downloading keys() would move real bytes.
        $value = str_repeat('v', 4096);
        foreach (['alpha', 'beta', 'gamma', 'delta', 'epsilon'] as $key) {
            $kv->put($key, $value)->await();
        }
        $kv->delete('beta')->await();   // DEL tombstone
        $kv->purge('gamma')->await();   // PURGE tombstone

        $expected = ['alpha', 'delta', 'epsilon'];

        $keys = $kv->keys()->await();
        sort($keys);
        self::assertSame($expected, $keys, 'keys() must exclude DEL and PURGE tombstones');

        $listKeys = $kv->listKeys()->await();
        sort($listKeys);
        self::assertSame($expected, $listKeys, 'listKeys() alias must match keys()');

        $all = $kv->getAll()->await();
        $allKeys = array_keys($all);
        sort($allKeys);
        self::assertSame($expected, $allKeys, 'keys() must equal array_keys(getAll())');
        self::assertSame($value, $all['alpha'] ?? null, 'getAll() must return the stored value');
        self::assertArrayNotHasKey('beta', $all);
        self::assertArrayNotHasKey('gamma', $all);

        $kv->deleteBucket()->await();
        $client->disconnect()->await();
    }

    /**
     * keys() and history() must not leave their ephemeral consumer behind (#367): after several calls on
     * one bucket, CONSUMER.NAMES reports none left. The delete is a bare publish with no reply, so a read
     * right after the calls can still see the consumer for a short while - nats-server answers
     * CONSUMER.NAMES/STREAM.INFO off a different internal queue than the delete, so a read can overtake
     * it. Poll briefly instead of asserting at once.
     */
    public function testJetStreamKeyValueKeysAndHistoryDeleteTheirReplayConsumer(): void
    {
        $this->requireIntegrationEnabled();

        $bucket = 'nocon' . strtolower(bin2hex(random_bytes(2)));
        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $kv = $client->jetStream()->keyValue($bucket);
        $kv->create(['history' => 5])->await();

        $kv->put('a', 'one')->await();
        $kv->put('a', 'two')->await();
        $kv->put('b', 'one')->await();

        $kv->keys()->await();
        $kv->keys()->await();
        $kv->keys(filter: 'a')->await();
        $kv->history('a')->await();
        $kv->history('b')->await();
        $kv->history('nokey')->await();

        $names = [];
        $deadline = microtime(true) + 2.0;
        do {
            $names = $client->jetStream()->consumerNames($kv->streamName())->await();
            if ($names === []) {
                break;
            }
            delay(0.05);
        } while (microtime(true) < $deadline);

        self::assertSame([], $names, 'no ephemeral replay consumer must be left on the stream');

        $kv->deleteBucket()->await();
        $client->disconnect()->await();
    }

    /**
     * @return iterable<string, array{string, \Closure(KeyValueBucket): Future<mixed>}> The prefix of the read's
     *     deliver inbox, and the read.
     */
    public static function keyValueReadsThroughAReplayConsumer(): iterable
    {
        yield 'keys()' => ['_INBOX.KV.KEYS.', static fn(KeyValueBucket $kv): Future => $kv->keys()];
        yield 'history()' => ['_INBOX.KV.HIST.', static fn(KeyValueBucket $kv): Future => $kv->history('a')];
    }

    /**
     * The replay consumer of keys() and history() lives in the server's memory, on a bucket with file storage too
     * (#427). A second client reads it from the server while the read is held before the SUB of its deliver inbox:
     * the consumer exists by then.
     *
     * @param \Closure(KeyValueBucket): Future<mixed> $read
     */
    #[DataProvider('keyValueReadsThroughAReplayConsumer')]
    public function testJetStreamKeyValueReadKeepsItsReplayConsumerInMemory(string $inbox, \Closure $read): void
    {
        $this->requireIntegrationEnabled();

        $bucket = 'memcon' . strtolower(bin2hex(random_bytes(2)));
        $other = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $other->connect()->await();
        $js = $other->jetStream();
        $kv = $js->keyValue($bucket);
        $kv->create(['storage' => 'file'])->await();
        $kv->put('a', 'one')->await();
        $stream = $kv->streamName();
        self::assertSame('file', $js->getStream($stream)->await()->raw['config']['storage'] ?? null);

        $inMemory = [];
        $options = new NatsOptions(servers: [$this->integrationServerUrl()]);
        $client = new NatsClient($options, new InterposingTransport(
            new AmpSocketTransport($options),
            'SUB ' . $inbox,
            static function () use ($js, $stream, &$inMemory): void {
                foreach ($js->consumerNames($stream)->await() as $name) {
                    $inMemory[] = $js->getConsumer($stream, $name)->await()->raw['config']['mem_storage'] ?? false;
                }
            },
        ));
        $client->connect()->await();

        self::assertNotSame([], $read($client->jetStream()->keyValue($bucket))->await());
        self::assertSame([true], $inMemory, 'the one replay consumer on the stream is kept in memory');

        $kv->deleteBucket()->await();
        $client->disconnect()->await();
        $other->disconnect()->await();
    }

    /**
     * @return iterable<string, array{string, list<string>, string, \Closure(KeyValueBucket): Future<mixed>}> The
     *     prefix of the read's deliver inbox, the keys of the three records written first, the key of the fourth,
     *     and the read.
     */
    public static function keyValueReplaysThatMissRecords(): iterable
    {
        yield 'keys()' => ['_INBOX.KV.KEYS.', ['a', 'b', 'c'], 'd', static fn(KeyValueBucket $kv): Future => $kv->keys()];
        yield 'history()' => ['_INBOX.KV.HIST.', ['a', 'a', 'a'], 'a', static fn(KeyValueBucket $kv): Future => $kv->history('a')];
    }

    /**
     * A replay that misses records fails the read (#430), here with no lost connection and no restart. Before the
     * read's deliver SUB goes out, a second client subscribes to the consumer's deliver subject, takes the three
     * records, unsubscribes and writes a fourth. The first delivery the read gets is then number 4, with nothing
     * pending.
     *
     * @param list<string> $keys
     * @param \Closure(KeyValueBucket): Future<mixed> $read
     */
    #[DataProvider('keyValueReplaysThatMissRecords')]
    public function testJetStreamKeyValueReadFailsWhenItsReplayMissesRecords(string $inbox, array $keys, string $fourth, \Closure $read): void
    {
        $this->requireIntegrationEnabled();

        $bucket = 'gapcon' . strtolower(bin2hex(random_bytes(2)));
        $other = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $other->connect()->await();
        $js = $other->jetStream();
        $kv = $js->keyValue($bucket);
        $kv->create(['history' => 5])->await();
        foreach ($keys as $key) {
            $kv->put($key, 'one')->await();
        }
        $stream = $kv->streamName();

        $taken = 0;
        $options = new NatsOptions(servers: [$this->integrationServerUrl()]);
        $client = new NatsClient($options, new InterposingTransport(
            new AmpSocketTransport($options),
            'SUB ' . $inbox,
            static function () use ($other, $js, $kv, $stream, $fourth, &$taken): void {
                [$name] = $js->consumerNames($stream)->await();
                $deliver = (string) ($js->getConsumer($stream, $name)->await()->raw['config']['deliver_subject'] ?? '');
                $sid = $other->subscribe($deliver, static function () use (&$taken): void {
                    ++$taken;
                })->await();
                $cancellation = new TimeoutCancellation(5.0);
                while ($taken < 3) {
                    $other->processIncoming($cancellation)->await();
                }
                $other->unsubscribe($sid)->await();
                $other->flush()->await();
                $kv->put($fourth, 'two')->await();
            },
        ));
        $client->connect()->await();

        try {
            $read($client->jetStream()->keyValue($bucket))->await();
            self::fail('expected the replay to be reported as interrupted');
        } catch (JetStreamException $e) {
            self::assertStringContainsString('interrupted', $e->getMessage());
        }
        self::assertSame(3, $taken, 'the second client must have taken the three records');

        $kv->deleteBucket()->await();
        $client->disconnect()->await();
        $other->disconnect()->await();
    }

    /**
     * @return iterable<string, array{\Closure(KeyValueBucket): Future<mixed>, list<string>}> The write made while
     *     keys() runs, and the keys it must list.
     */
    public static function writesDuringAKeyListing(): iterable
    {
        yield 'a key is written again' => [static fn(KeyValueBucket $kv): Future => $kv->put('a', 'two'), ['a', 'b', 'c']];
        yield 'a key is deleted' => [static fn(KeyValueBucket $kv): Future => $kv->delete('a'), ['b', 'c']];
    }

    /**
     * keys() lists each live key once (#430). A second client writes `a` again, or deletes it, after the replay
     * consumer of a, b and c exists and before the deliver SUB goes out, so the replay delivers `a` twice: with
     * history 5 the first revision is still there.
     *
     * @param \Closure(KeyValueBucket): Future<mixed> $write
     * @param list<string> $expected
     */
    #[DataProvider('writesDuringAKeyListing')]
    public function testJetStreamKeyValueKeysListsEachLiveKeyOnceDuringAWrite(\Closure $write, array $expected): void
    {
        $this->requireIntegrationEnabled();

        $bucket = 'oncecon' . strtolower(bin2hex(random_bytes(2)));
        $other = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $other->connect()->await();
        $kv = $other->jetStream()->keyValue($bucket);
        $kv->create(['history' => 5])->await();
        foreach (['a', 'b', 'c'] as $key) {
            $kv->put($key, 'one')->await();
        }

        $options = new NatsOptions(servers: [$this->integrationServerUrl()]);
        $client = new NatsClient($options, new InterposingTransport(
            new AmpSocketTransport($options),
            'SUB _INBOX.KV.KEYS.',
            static function () use ($write, $kv): void {
                $write($kv)->await();
            },
        ));
        $client->connect()->await();

        $listed = $client->jetStream()->keyValue($bucket)->keys()->await();
        sort($listed);
        self::assertSame($expected, $listed);

        $kv->deleteBucket()->await();
        $client->disconnect()->await();
        $other->disconnect()->await();
    }

    /**
     * purgeDeletes() (#368) against a live server. With the default threshold every marker is young, so each
     * deleted key keeps its marker and loses only the revisions under it; with -1 every marker goes, with what
     * is under it, and the stream holds only the live key's record. keys() is the same before and after both
     * calls, each return value is the drop in the stream's message count, and no replay consumer is left (the
     * 2 s CONSUMER.NAMES poll of testJetStreamKeyValueKeysAndHistoryDeleteTheirReplayConsumer).
     */
    public function testJetStreamKeyValuePurgeDeletesRemovesMarkersAndKeepsYoungOnes(): void
    {
        $this->requireIntegrationEnabled();

        $bucket = 'pdel' . strtolower(bin2hex(random_bytes(2)));
        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $kv = $client->jetStream()->keyValue($bucket);
        $kv->create(['history' => 5])->await();

        foreach (['live', 'twice', 'gone', 'purged'] as $key) {
            $kv->put($key, 'one')->await();
        }
        $kv->put('twice', 'two')->await();
        $kv->delete('gone')->await();     // [PUT, DEL]
        $kv->purge('purged')->await();    // the rollup leaves [PURGE]
        $kv->delete('twice')->await();    // deleted last: [PUT, PUT, DEL]

        $messages = static fn(): int => (int) $kv->getStatus()->await()['messages'];
        $operations = static fn(string $key): array => array_map(
            static fn(KeyValueEntry $entry): string => $entry->operation,
            $kv->history($key)->await(),
        );

        self::assertSame(7, $messages());
        self::assertSame(['live'], $kv->keys()->await());

        // Default threshold (30 minutes): every marker was written just now, so each keeps itself.
        $before = $messages();
        $purged = $kv->purgeDeletes()->await();
        self::assertSame($before - $messages(), $purged, 'the return value must be the drop in the message count');
        self::assertSame(3, $purged);
        self::assertSame(['DEL'], $operations('twice'), 'the key deleted last must keep only its marker');
        self::assertSame(['DEL'], $operations('gone'));
        self::assertSame(['PURGE'], $operations('purged'));
        self::assertSame(['live'], $kv->keys()->await());

        // A negative threshold: every marker goes.
        $before = $messages();
        $purged = $kv->purgeDeletes(-1)->await();
        self::assertSame($before - $messages(), $purged, 'the return value must be the drop in the message count');
        self::assertSame(3, $purged);
        self::assertSame(1, $messages(), 'only the live key\'s record must be left');
        self::assertSame(['PUT'], $operations('live'));
        foreach (['twice', 'gone', 'purged'] as $key) {
            self::assertSame([], $operations($key), $key . ' must have no record left');
        }
        self::assertSame(['live'], $kv->keys()->await());

        $names = [];
        $deadline = microtime(true) + 2.0;
        do {
            $names = $client->jetStream()->consumerNames($kv->streamName())->await();
            if ($names === []) {
                break;
            }
            delay(0.05);
        } while (microtime(true) < $deadline);

        self::assertSame([], $names, 'no ephemeral replay consumer must be left on the stream');

        $kv->deleteBucket()->await();
        $client->disconnect()->await();
    }

    /**
     * A young DEL marker at stream sequence 1 has nothing under it: purgeDeletes() with the default
     * threshold sends no STREAM.PURGE for it and leaves the marker, until a negative threshold treats it
     * as old (#368/#379).
     */
    public function testJetStreamKeyValuePurgeDeletesSkipsAYoungMarkerAtSequenceOne(): void
    {
        $this->requireIntegrationEnabled();

        $bucket = 'pdel1' . strtolower(bin2hex(random_bytes(2)));
        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $kv = $client->jetStream()->keyValue($bucket);
        $kv->create(['history' => 5])->await();

        $kv->delete('first')->await();   // stream sequence 1: [DEL]
        $kv->put('live', 'one')->await();

        $operations = static fn(string $key): array => array_map(
            static fn(KeyValueEntry $entry): string => $entry->operation,
            $kv->history($key)->await(),
        );

        self::assertSame(0, $kv->purgeDeletes()->await());
        self::assertSame(['DEL'], $operations('first'));

        self::assertSame(1, $kv->purgeDeletes(-1)->await());
        self::assertSame([], $operations('first'));
        self::assertSame(['PUT'], $operations('live'));

        $kv->deleteBucket()->await();
        $client->disconnect()->await();
    }

    /**
     * keys() and listKeys() with a key pattern or a list of them (#361) list only the matching live keys:
     * one pattern rides the consumer's `filter_subject`, two ride `filter_subjects`, and the deleted
     * `a.3` stays out. The patterns share no key, so every server release gives the same answer. Two
     * patterns where one covers the other are refused by the server with err_code 10138 ("consumer
     * subject filters cannot overlap").
     */
    public function testJetStreamKeyValueKeysWithKeyPatterns(): void
    {
        $this->requireIntegrationEnabled();

        $bucket = 'kfilt' . strtolower(bin2hex(random_bytes(2)));
        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $kv = $client->jetStream()->keyValue($bucket);
        $kv->create()->await();

        foreach (['a.1', 'a.2', 'a.3', 'b.1', 'c.1'] as $key) {
            $kv->put($key, 'v-' . $key)->await();
        }
        $kv->delete('a.3')->await();

        $one = $kv->keys(filter: 'a.>')->await();
        sort($one);
        self::assertSame(['a.1', 'a.2'], $one);

        $two = $kv->keys(filter: ['a.>', 'c.*'])->await();
        sort($two);
        self::assertSame(['a.1', 'a.2', 'c.1'], $two);

        $alias = $kv->listKeys(filter: ['a.>', 'c.*'])->await();
        sort($alias);
        self::assertSame(['a.1', 'a.2', 'c.1'], $alias, 'listKeys() must pass the filter on');

        self::assertSame([], $kv->keys(filter: 'd.>')->await(), 'a pattern that matches nothing lists nothing');

        try {
            $kv->keys(filter: ['a.>', 'a.1'])->await();
            self::fail('expected the server to refuse overlapping filters');
        } catch (JetStreamException $e) {
            self::assertSame(10138, $e->getErrCode(), $e->getMessage());
        }

        $kv->deleteBucket()->await();
        $client->disconnect()->await();
    }

    /**
     * A watch of two key patterns (#361) follows both with one ordered consumer on `filter_subjects`: of
     * the puts to `a.1`, `b.1` and `c.1` it delivers those of `a.1` and `c.1`, in that order, and none of
     * `b.1`, which was written between them.
     */
    public function testJetStreamKeyValueWatchOfTwoKeyPatterns(): void
    {
        $this->requireIntegrationEnabled();

        $bucket = 'wfilt' . strtolower(bin2hex(random_bytes(2)));
        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $js = $client->jetStream();
        $kv = $js->keyValue($bucket);
        $kv->create()->await();

        /** @var list<string> $seen */
        $seen = [];
        $sid = $kv->watch(static function (KeyValueEntry $entry) use (&$seen): void {
            $seen[] = $entry->key . '=' . $entry->value;
        }, ['a.>', 'c.*'])->await();

        $kv->put('a.1', 'one')->await();
        $kv->put('b.1', 'other')->await();
        $kv->put('c.1', 'three')->await();

        $cancellation = new TimeoutCancellation(4.0);
        try {
            while (count($seen) < 2) {
                $client->processIncoming($cancellation)->await();
            }
        } catch (CancelledException) {
        }

        // One consumer delivers in stream order, so b.1's update would have come before c.1's.
        self::assertSame(['a.1=one', 'c.1=three'], $seen);

        $js->stopOrderedConsumer($sid)->await();
        $kv->deleteBucket()->await();
        $client->disconnect()->await();
    }

    /**
     * Behavior-preservation guard for #110: Object Store list() must return the identical objects and
     * honour the deleted filter with a deleted object present - excluded by default, included with
     * includeDeleted: true. Protocol-agnostic, so it passes on both the per-subject fan-out and the
     * batched multi_last Direct Get path.
     */
    public function testJetStreamObjectStoreListPreservedAcrossDeletedFilter(): void
    {
        $this->requireIntegrationEnabled();

        $bucket = 'oslist' . strtolower(bin2hex(random_bytes(2)));
        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $store = $client->jetStream()->objectStore($bucket);
        $store->create()->await();

        foreach (['one.bin', 'two.bin', 'three.bin'] as $name) {
            $store->put($name, str_repeat('o', 4096))->await();
        }
        $store->delete('two.bin')->await();

        $active = array_map(static fn($o): string => $o->name, $store->list()->await());
        sort($active);
        self::assertSame(['one.bin', 'three.bin'], $active, 'list() must exclude the deleted object');

        $all = array_map(static fn($o): string => $o->name, $store->list(includeDeleted: true)->await());
        sort($all);
        self::assertSame(['one.bin', 'three.bin', 'two.bin'], $all, 'list(includeDeleted) must include the deleted object');

        $store->deleteBucket()->await();
        $client->disconnect()->await();
    }

    /**
     * Verifies Object Store bucket lifecycle with put/get/info/delete operations.
     */
    public function testJetStreamObjectStoreLifecycle(): void
    {
        $this->requireIntegrationEnabled();

        $bucket = 'obj' . strtolower(bin2hex(random_bytes(3)));
        $objectName = 'large-' . bin2hex(random_bytes(2)) . '.txt';
        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $store = $client->jetStream()->objectStore($bucket);
        $store->create()->await();

        $stored = $store->put('logo.txt', 'hello-object', ['content-type' => 'text/plain'])->await();
        self::assertSame('logo.txt', $stored->name);
        self::assertFalse($stored->deleted);

        $info = $store->info('logo.txt')->await();
        self::assertNotNull($info);
        self::assertSame('logo.txt', $info->name);
        self::assertSame('text/plain', $info->metadata['content-type'] ?? null);

        $objectData = $store->get('logo.txt')->await();
        self::assertNotNull($objectData);
        self::assertSame('hello-object', $objectData->data);

        $listed = $store->list()->await();
        self::assertCount(1, $listed);
        self::assertSame('logo.txt', $listed[0]->name);
        self::assertFalse($listed[0]->deleted);

        $deleted = $store->delete('logo.txt')->await();
        self::assertTrue($deleted->deleted);

        // A deleted object reads as null (like a missing one); the tombstone stays visible via info().
        $afterDelete = $store->get('logo.txt')->await();
        self::assertNull($afterDelete);

        $afterInfo = $store->info('logo.txt')->await();
        self::assertNotNull($afterInfo);
        self::assertTrue($afterInfo->deleted);

        $store->deleteBucket()->await();
        $client->disconnect()->await();
    }

    /**
     * A Key-Value bucket whose stream does not exist (deleted under the handle, or never created) fails get() and
     * getRevision() with the server's 404 "stream not found" (err_code 10059) instead of reading as a missing key
     * (#303), with Direct Get on and off, as its other reads already did. A missing key and a missing revision of a
     * live bucket still read as null.
     */
    public function testJetStreamKeyValueReadsOfABucketThatDoesNotExistFail(): void
    {
        $this->requireIntegrationEnabled();

        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();
        $js = $client->jetStream();

        foreach ([[], ['allow_direct' => false]] as $options) {
            $bucket = 'gone' . strtolower(bin2hex(random_bytes(3)));
            $kv = $js->keyValue($bucket);
            $kv->create($options)->await();
            $kv->put('k', 'v')->await();
            self::assertNull($kv->get('missing')->await());
            self::assertNull($kv->getRevision('k', 99)->await());

            $kv->deleteBucket()->await();

            $this->assertStreamNotFound(static fn() => $kv->get('k')->await());
            $this->assertStreamNotFound(static fn() => $kv->getRevision('k', 1)->await());
            $this->assertStreamNotFound(static fn() => $js->keyValue($bucket)->get('k')->await());
            // Already so before #303; asserted here because the README says every read fails.
            $this->assertStreamNotFound(static fn() => $js->keyValue($bucket)->bind()->await());
            $this->assertStreamNotFound(static fn() => $kv->getAll()->await());
            $this->assertStreamNotFound(static fn() => $kv->keys()->await());
            $this->assertStreamNotFound(static fn() => $kv->history('k')->await());
            $this->assertStreamNotFound(static fn() => $kv->watch(static function (): void {})->await());
            $this->assertStreamNotFound(static fn() => $kv->getStatus()->await());
        }

        $client->disconnect()->await();
    }

    /**
     * An Object Store whose stream does not exist fails info(), get(), getToCallback(), updateMeta() and addLink()
     * with the server's 404 "stream not found" (err_code 10059) instead of reading as a missing object (#303), with
     * Direct Get on and off, as list(), watch() and getStatus() already did. A missing object of a live store still
     * reads as null.
     */
    public function testJetStreamObjectStoreReadsOfAStoreThatDoesNotExistFail(): void
    {
        $this->requireIntegrationEnabled();

        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();
        $js = $client->jetStream();

        foreach ([[], ['allow_direct' => false]] as $options) {
            $bucket = 'gone' . strtolower(bin2hex(random_bytes(3)));
            $store = $js->objectStore($bucket);
            $store->create($options)->await();
            $store->put('o', 'data')->await();
            self::assertNull($store->info('missing')->await());
            self::assertNull($store->get('missing')->await());

            $store->deleteBucket()->await();

            $this->assertStreamNotFound(static fn() => $store->info('o')->await());
            $this->assertStreamNotFound(static fn() => $store->get('o')->await());
            $this->assertStreamNotFound(static fn() => $store->getToCallback('o', static function (string $chunk): void {})->await());
            $this->assertStreamNotFound(static fn() => $store->updateMeta('o', 'o2')->await());
            $this->assertStreamNotFound(static fn() => $store->addLink('l', 'o')->await());
            $this->assertStreamNotFound(static fn() => $js->objectStore($bucket)->info('o')->await());
            // Already so before #303; asserted here because the README says every read fails.
            $this->assertStreamNotFound(static fn() => $store->list()->await());
            $this->assertStreamNotFound(static fn() => $store->watch(static function (): void {})->await());
            $this->assertStreamNotFound(static fn() => $store->getStatus()->await());
        }

        $client->disconnect()->await();
    }

    /**
     * @param callable(): mixed $call
     */
    private function assertStreamNotFound(callable $call): void
    {
        try {
            $call();
            self::fail('a call on a bucket whose stream does not exist must fail');
        } catch (JetStreamException $e) {
            self::assertSame(404, $e->getCode(), $e->getMessage());
            self::assertSame(ApiErrCode::STREAM_NOT_FOUND, $e->getErrCode(), $e->getMessage());
        }
    }

    /**
     * Verifies a 0-byte object stores zero chunks and reads back promptly (no chunk-pull hang).
     */
    public function testJetStreamObjectStoreEmptyObjectRoundTrip(): void
    {
        $this->requireIntegrationEnabled();

        $bucket = 'eo' . strtolower(bin2hex(random_bytes(2)));

        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $store = $client->jetStream()->objectStore($bucket);
        $store->create()->await();

        $info = $store->put('empty.bin', '')->await();
        self::assertSame(0, $info->size);
        self::assertSame(0, $info->chunks);

        // The outer 5s bound fails the test if get() blocks pulling a chunk that will never arrive.
        $data = Future\await([async(static fn(): ?ObjectData => $store->get('empty.bin')->await())], new TimeoutCancellation(5.0))[0];
        self::assertNotNull($data);
        self::assertSame('', $data->data);

        $store->deleteBucket()->await();
        $client->disconnect()->await();
    }

    /**
     * delete() and an overwrite with an empty object purge the previous revision's chunks (#325). Their lookup of the
     * previous revision used to reach the server after the new meta, read the new record (the tombstone, whose NUID
     * is empty, or the empty object's meta) and purge nothing. An overwrite with data is the control.
     */
    public function testJetStreamObjectStoreDeleteAndEmptyOverwritePurgeThePreviousChunks(): void
    {
        $this->requireIntegrationEnabled();

        $bucket = 'op' . strtolower(bin2hex(random_bytes(3)));
        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $store = new ObjectStoreBucket($client, $client->jetStream(), $bucket, 4096);
        $store->create()->await();

        $writes = [
            'delete()' => static fn(): mixed => $store->delete('o')->await(),
            'put() of an empty object' => static fn(): mixed => $store->put('o', '')->await(),
            'put() of 4 chunks' => static fn(): mixed => $store->put('o', random_bytes(4 * 4096))->await(),
        ];
        foreach ($writes as $what => $write) {
            $previous = $store->put('o', random_bytes(4 * 4096))->await();
            self::assertSame(4, $this->storedChunks($client, $bucket, $previous->nuid), $what . ': the previous revision is stored in 4 chunks');

            $write();

            self::assertSame(0, $this->storedChunks($client, $bucket, $previous->nuid), $what . ' purges the previous revision\'s chunks');
        }

        $store->deleteBucket()->await();
        $client->disconnect()->await();
    }

    /** How many messages the Object Store's stream holds on the chunk subject of $nuid (STREAM.INFO with a subjects_filter). */
    private function storedChunks(NatsClient $client, string $bucket, string $nuid): int
    {
        $subject = '$O.' . $bucket . '.C.' . $nuid;
        $reply = $client->request('$JS.API.STREAM.INFO.OBJ_' . $bucket, json_encode(['subjects_filter' => $subject], JSON_THROW_ON_ERROR))->await();
        /** @var array{state?: array{subjects?: array<string,int>}} $info */
        $info = json_decode($reply->payload, true, 512, JSON_THROW_ON_ERROR);

        return $info['state']['subjects'][$subject] ?? 0;
    }

    /**
     * Verifies Object Store watch() delivers live updates over a JetStream push consumer and exposes
     * each update's stream sequence as the ObjectInfo revision.
     */
    public function testJetStreamObjectStoreWatchDeliversUpdatesWithRevision(): void
    {
        $this->requireIntegrationEnabled();

        $bucket = 'ow' . strtolower(bin2hex(random_bytes(2)));

        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $store = $client->jetStream()->objectStore($bucket);
        $store->create()->await();

        $seen = null;
        $sid = $store->watch(static function (\IDCT\NATS\JetStream\ObjectStore\ObjectInfo $info) use (&$seen): void {
            $seen = $info;
        })->await();

        $store->put('logo.txt', 'hello-object')->await();

        $cancellation = new TimeoutCancellation(5.0);
        try {
            while ($seen === null) {
                $client->processIncoming($cancellation)->await();
            }
        } catch (CancelledException) {
        }

        self::assertNotNull($seen);
        self::assertSame('logo.txt', $seen->name);
        self::assertNotNull($seen->revision);
        self::assertGreaterThan(0, $seen->revision);

        $client->unsubscribe($sid)->await();
        $store->deleteBucket()->await();
        $client->disconnect()->await();
    }

    public function testJetStreamObjectStoreWatchReplaysExistingObjectsWithSnapshotOption(): void
    {
        $this->requireIntegrationEnabled();

        $bucket = 'os' . strtolower(bin2hex(random_bytes(2)));

        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $store = $client->jetStream()->objectStore($bucket);
        $store->create()->await();

        // Two objects exist BEFORE the watch starts. With the snapshot option the watcher must replay
        // the current metadata of both (#98); the null-options default would deliver neither.
        $store->put('alpha.txt', 'a-payload')->await();
        $store->put('beta.txt', 'b-payload')->await();

        /** @var array<string,int> $seen */
        $seen = [];
        $sid = $store->watch(
            static function (\IDCT\NATS\JetStream\ObjectStore\ObjectInfo $info) use (&$seen): void {
                $seen[$info->name] = ($seen[$info->name] ?? 0) + 1;
            },
            options: new \IDCT\NATS\JetStream\ObjectStore\ObjectStoreWatchOptions(),
        )->await();

        $cancellation = new TimeoutCancellation(5.0);
        try {
            while (count($seen) < 2) {
                $client->processIncoming($cancellation)->await();
            }
        } catch (CancelledException) {
        }

        self::assertArrayHasKey('alpha.txt', $seen, 'pre-existing object alpha.txt was not replayed');
        self::assertArrayHasKey('beta.txt', $seen, 'pre-existing object beta.txt was not replayed');

        $client->unsubscribe($sid)->await();
        $store->deleteBucket()->await();
        $client->disconnect()->await();
    }

    /**
     * updateBucket() changes an existing bucket's config (#390): a bucket holding one object gets a TTL of an hour,
     * 1 MiB, `s2` and a description of its own. The stream's config then has the four values and the bucket's chunk
     * and meta subjects, the object reads back, and a put() of the same name and one of a new name are stored and read
     * back. An update without the subjects would leave every put() without a responder, and one without the Object
     * Store defaults would refuse the put() of the same name (no rollup); the server accepts both. Runs in both
     * integration stages (2.12 and 2.14).
     */
    public function testJetStreamObjectStoreUpdateBucketChangesTheConfigAndTheBucketStaysWritable(): void
    {
        $this->requireIntegrationEnabled();

        $bucket = 'osupd' . strtolower(bin2hex(random_bytes(3)));
        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();
        $js = $client->jetStream();
        $store = $js->objectStore($bucket);
        $store->create()->await();

        try {
            $store->put('logo.txt', 'v1')->await();

            $store->updateBucket(new ObjectStoreConfig(ttlSeconds: 3600, maxBytes: 1048576, compression: 's2', description: 'updated assets'))->await();

            $config = $js->getStream('OBJ_' . $bucket)->await()->raw['config'] ?? null;
            self::assertIsArray($config);
            self::assertSame(3_600_000_000_000, $config['max_age'] ?? null);
            self::assertSame(1048576, $config['max_bytes'] ?? null);
            self::assertSame('s2', $config['compression'] ?? null);
            self::assertSame('updated assets', $config['description'] ?? null);
            self::assertSame(['$O.' . $bucket . '.C.>', '$O.' . $bucket . '.M.>'], $config['subjects'] ?? null);
            $before = $store->get('logo.txt')->await();
            self::assertSame('v1', $before?->data);

            $store->put('logo.txt', 'v2')->await();
            $store->put('new.txt', 'fresh')->await();
            $overwritten = $store->get('logo.txt')->await();
            $added = $store->get('new.txt')->await();
            self::assertSame('v2', $overwritten?->data);
            self::assertSame('fresh', $added?->data);
        } finally {
            $store->deleteBucket()->await();
            $client->disconnect()->await();
        }
    }

    /**
     * updateBucket() with another `storage` (#390): the server refuses it with err_code 10052, and the stream's
     * config is the same as before, the TTL that came with the refused update included. Runs in both integration
     * stages (2.12 and 2.14).
     */
    public function testJetStreamObjectStoreUpdateBucketWithAnotherStorageIsRefused(): void
    {
        $this->requireIntegrationEnabled();

        $bucket = 'osupd' . strtolower(bin2hex(random_bytes(3)));
        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();
        $js = $client->jetStream();
        $store = $js->objectStore($bucket);
        $store->create(new ObjectStoreConfig(ttlSeconds: 60))->await();

        try {
            $before = $js->getStream('OBJ_' . $bucket)->await()->raw['config'] ?? null;
            self::assertIsArray($before);
            self::assertSame('file', $before['storage'] ?? null);

            try {
                $store->updateBucket(new ObjectStoreConfig(ttlSeconds: 120, storage: 'memory'))->await();
                self::fail('the server must refuse another storage');
            } catch (JetStreamException $e) {
                self::assertSame(10052, $e->getErrCode(), $e->getMessage());
            }

            self::assertSame($before, $js->getStream('OBJ_' . $bucket)->await()->raw['config'] ?? null);
        } finally {
            $store->deleteBucket()->await();
            $client->disconnect()->await();
        }
    }

    /**
     * updateBucket() of a sealed bucket (#390): the server refuses every update with err_code 10052, whether the
     * update leaves `sealed` out (it would unseal the bucket) or carries `sealed: true` (it would allow deletes
     * again). The bucket stays sealed, keeps its TTL, and its object reads back. Runs in both integration stages
     * (2.12 and 2.14).
     */
    public function testJetStreamObjectStoreUpdateBucketOfASealedBucketIsRefused(): void
    {
        $this->requireIntegrationEnabled();

        $bucket = 'osupd' . strtolower(bin2hex(random_bytes(3)));
        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();
        $js = $client->jetStream();
        $store = $js->objectStore($bucket);
        $store->create()->await();

        try {
            $store->put('logo.txt', 'v1')->await();
            self::assertTrue($store->seal()->await());

            foreach ([new ObjectStoreConfig(ttlSeconds: 3600), ['sealed' => true, 'max_age' => 3_600_000_000_000]] as $options) {
                try {
                    $store->updateBucket($options)->await();
                    self::fail('the server must refuse an update of a sealed bucket');
                } catch (JetStreamException $e) {
                    self::assertSame(10052, $e->getErrCode(), $e->getMessage());
                }

                $config = $js->getStream('OBJ_' . $bucket)->await()->raw['config'] ?? null;
                self::assertIsArray($config);
                self::assertTrue($config['sealed'] ?? false);
                self::assertSame(0, $config['max_age'] ?? 0);
            }

            self::assertSame('v1', $store->get('logo.txt')->await()?->data);
        } finally {
            $store->deleteBucket()->await();
            $client->disconnect()->await();
        }
    }

    /**
     * The stream config nats.go v1.56.0's `CreateKeyValue(KeyValueConfig{Bucket: ...})` sends for a bucket without
     * other options (`prepareKeyValueConfig()`): no description (#394).
     */
    private const NATS_GO_KEY_VALUE_CONFIG = [
        'max_msgs_per_subject' => 1, 'max_bytes' => -1, 'max_age' => 0, 'max_msg_size' => -1, 'storage' => 'file',
        'num_replicas' => 1, 'allow_rollup_hdrs' => true, 'deny_delete' => true, 'duplicate_window' => 120_000_000_000,
        'max_msgs' => -1, 'max_consumers' => -1, 'allow_direct' => true, 'discard' => 'new', 'compression' => 'none',
    ];

    /**
     * The stream config nats.go v1.56.0's `CreateObjectStore(ObjectStoreConfig{Bucket: ...})` sends for a bucket without
     * other options (`prepareObjectStoreConfig()`): no description (#394).
     */
    private const NATS_GO_OBJECT_STORE_CONFIG = [
        'max_age' => 0, 'max_bytes' => -1, 'storage' => 'file', 'num_replicas' => 1, 'discard' => 'new',
        'allow_rollup_hdrs' => true, 'allow_direct' => true, 'compression' => 'none',
    ];

    /**
     * The stream config KeyValueBucket::create() sent before #394 for a bucket without options: the description
     * "KV bucket <name>" and the KV defaults.
     *
     * @return array<string,mixed>
     */
    private static function earlierReleasesKeyValueConfig(string $bucket): array
    {
        return [
            'description' => 'KV bucket ' . $bucket, 'max_msgs_per_subject' => 1, 'allow_direct' => true,
            'allow_rollup_hdrs' => true, 'deny_delete' => true, 'discard' => 'new',
        ];
    }

    /**
     * The stream config ObjectStoreBucket::create() sent before #394 for a bucket without options: the description
     * "Object Store bucket <name>" and the Object Store defaults.
     *
     * @return array<string,mixed>
     */
    private static function earlierReleasesObjectStoreConfig(string $bucket): array
    {
        return [
            'description' => 'Object Store bucket ' . $bucket, 'allow_direct' => true, 'allow_rollup_hdrs' => true,
            'discard' => 'new',
        ];
    }

    /**
     * The config of `$stream` as the server reports it (STREAM.INFO).
     *
     * @return array<string,mixed>
     */
    private static function streamConfigOf(JetStreamContext $js, string $stream): array
    {
        $config = $js->getStream($stream)->await()->raw['config'] ?? null;
        self::assertIsArray($config);

        /** @var array<string,mixed> $config */
        return $config;
    }

    /**
     * create() of a KV bucket that nats.go made with the same settings (#394): made through createStream() with the
     * stream config nats.go sends, which has no description. create() succeeds, the config is unchanged, and put()
     * and get() work. Before #394 the default description made it fail with 10058. Runs in both integration stages
     * (2.12 and 2.14).
     */
    public function testJetStreamKeyValueCreateAcceptsABucketNatsGoMade(): void
    {
        $this->requireIntegrationEnabled();

        $bucket = 'kvgo' . strtolower(bin2hex(random_bytes(3)));
        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();
        $js = $client->jetStream();
        $js->createStream('KV_' . $bucket, ['$KV.' . $bucket . '.>'], self::NATS_GO_KEY_VALUE_CONFIG)->await();

        try {
            $before = self::streamConfigOf($js, 'KV_' . $bucket);
            self::assertArrayNotHasKey('description', $before);

            $kv = $js->keyValue($bucket);
            $kv->create()->await();

            self::assertSame($before, self::streamConfigOf($js, 'KV_' . $bucket));
            $kv->put('k', 'v')->await();
            self::assertSame('v', $kv->get('k')->await()?->value);
        } finally {
            $js->deleteStream('KV_' . $bucket)->await();
            $client->disconnect()->await();
        }
    }

    /**
     * create() of a KV bucket that an earlier release of this client made (#394), with the description "KV bucket
     * <name>" that it gave every bucket: create() succeeds at its second STREAM.CREATE, and the bucket keeps its
     * description and the rest of its config. Runs in both integration stages (2.12 and 2.14).
     */
    public function testJetStreamKeyValueCreateAcceptsABucketAnEarlierReleaseMadeAndKeepsItsDescription(): void
    {
        $this->requireIntegrationEnabled();

        $bucket = 'kvold' . strtolower(bin2hex(random_bytes(3)));
        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();
        $js = $client->jetStream();
        $js->createStream('KV_' . $bucket, ['$KV.' . $bucket . '.>'], self::earlierReleasesKeyValueConfig($bucket))->await();

        try {
            $before = self::streamConfigOf($js, 'KV_' . $bucket);

            $js->keyValue($bucket)->create()->await();

            $after = self::streamConfigOf($js, 'KV_' . $bucket);
            self::assertSame('KV bucket ' . $bucket, $after['description'] ?? null);
            self::assertSame($before, $after);
        } finally {
            $js->deleteStream('KV_' . $bucket)->await();
            $client->disconnect()->await();
        }
    }

    /**
     * The reverse (#394): a KV bucket that create() made has no description, so nats.go's create of it, the stream
     * config nats.go sends through createStream(), succeeds. Before #394 it failed with 10058. Runs in both
     * integration stages (2.12 and 2.14).
     */
    public function testJetStreamKeyValueNatsGosCreateAcceptsABucketCreateMade(): void
    {
        $this->requireIntegrationEnabled();

        $bucket = 'kvrev' . strtolower(bin2hex(random_bytes(3)));
        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();
        $js = $client->jetStream();
        $kv = $js->keyValue($bucket);
        $kv->create()->await();

        try {
            self::assertArrayNotHasKey('description', self::streamConfigOf($js, 'KV_' . $bucket));

            $info = $js->createStream('KV_' . $bucket, ['$KV.' . $bucket . '.>'], self::NATS_GO_KEY_VALUE_CONFIG)->await();

            self::assertSame('KV_' . $bucket, $info->name);
        } finally {
            $kv->deleteBucket()->await();
            $client->disconnect()->await();
        }
    }

    /**
     * create() of a KV bucket that an earlier release of this client made with `history` 5 (#394): the bucket differs
     * in more than its description, so the second STREAM.CREATE is refused with 10058 too, and the bucket keeps
     * `history` 5 and its description. A STREAM.UPDATE in place of the second create would turn its history to 1.
     * Runs in both integration stages (2.12 and 2.14).
     */
    public function testJetStreamKeyValueCreateOfABucketAnEarlierReleaseMadeWithAnotherHistoryIsRefused(): void
    {
        $this->requireIntegrationEnabled();

        $bucket = 'kvhist' . strtolower(bin2hex(random_bytes(3)));
        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();
        $js = $client->jetStream();
        $js->createStream(
            'KV_' . $bucket,
            ['$KV.' . $bucket . '.>'],
            array_merge(self::earlierReleasesKeyValueConfig($bucket), ['max_msgs_per_subject' => 5]),
        )->await();

        try {
            $before = self::streamConfigOf($js, 'KV_' . $bucket);

            try {
                $js->keyValue($bucket)->create()->await();
                self::fail('the server must refuse a bucket with another history');
            } catch (JetStreamException $e) {
                self::assertSame(10058, $e->getErrCode(), $e->getMessage());
            }

            $after = self::streamConfigOf($js, 'KV_' . $bucket);
            self::assertSame(5, $after['max_msgs_per_subject'] ?? null);
            self::assertSame($before, $after);
        } finally {
            $js->deleteStream('KV_' . $bucket)->await();
            $client->disconnect()->await();
        }
    }

    /**
     * The stream config nats.go v1.56.0's `CreateKeyValue(KeyValueConfig{Bucket: ..., Mirror: ...})` sends for a mirror
     * of `$origin` (#399): its defaults with the 2-minute duplicate window, the mirror and `mirror_direct`, and no
     * subjects.
     *
     * @return array<string,mixed>
     */
    private static function natsGoMirrorKeyValueConfig(string $origin): array
    {
        return self::NATS_GO_KEY_VALUE_CONFIG + ['mirror' => ['name' => 'KV_' . $origin], 'mirror_direct' => true];
    }

    /**
     * The stream config nats.go v1.56.0's `CreateKeyValue(KeyValueConfig{Bucket: $bucket, Sources: ...})` sends for a
     * bucket sourced from `$origin` (#399): its defaults with the 2-minute duplicate window and the source with the
     * KV subject transform. Its subjects are the bucket's own.
     *
     * @return array<string,mixed>
     */
    private static function natsGoSourcedKeyValueConfig(string $origin, string $bucket): array
    {
        return self::NATS_GO_KEY_VALUE_CONFIG + ['sources' => [[
            'name' => 'KV_' . $origin,
            'subject_transforms' => [['src' => '$KV.' . $origin . '.>', 'dest' => '$KV.' . $bucket . '.>']],
        ]]];
    }

    /**
     * The stream config an earlier release's `create(['mirror' => $origin])` sent (#399): the KV defaults with the
     * mirror and `mirror_direct`, no description and no duplicate window, so the server stores none.
     *
     * @return array<string,mixed>
     */
    private static function earlierReleasesMirrorKeyValueConfig(string $origin): array
    {
        return [
            'max_msgs_per_subject' => 1, 'allow_direct' => true, 'allow_rollup_hdrs' => true, 'deny_delete' => true,
            'discard' => 'new', 'mirror' => ['name' => 'KV_' . $origin], 'mirror_direct' => true,
        ];
    }

    /**
     * create() of a mirror bucket that nats.go made with the same settings (#399): made through createStream() with
     * the stream config nats.go sends, which has a duplicate window of 2 minutes that the server stores as given, and
     * no `subjects` key, as nats.go sends it (createStream() sent `[]` before #401, so this test made this client's own
     * form then). create(['mirror' => origin]) succeeds, and the config is unchanged. Before #399 create() sent no
     * window and was refused with 10058 on every release. Runs in both integration stages (2.12 and 2.14).
     */
    public function testJetStreamKeyValueCreateAcceptsAMirrorBucketNatsGoMade(): void
    {
        $this->requireIntegrationEnabled();

        $suffix = strtolower(bin2hex(random_bytes(3)));
        $origin = 'kvmo' . $suffix;
        $bucket = 'kvmgo' . $suffix;
        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();
        $js = $client->jetStream();
        $js->keyValue($origin)->create()->await();

        try {
            $js->createStream('KV_' . $bucket, [], self::natsGoMirrorKeyValueConfig($origin))->await();
            $before = self::streamConfigOf($js, 'KV_' . $bucket);
            self::assertSame(120_000_000_000, $before['duplicate_window'] ?? null);

            $js->keyValue($bucket)->create(['mirror' => $origin])->await();

            self::assertSame($before, self::streamConfigOf($js, 'KV_' . $bucket));
        } finally {
            self::deleteStreamsIfTheyExist($js, ['KV_' . $bucket, 'KV_' . $origin]);
            $client->disconnect()->await();
        }
    }

    /**
     * create() of a sourced bucket that nats.go made with the same settings (#399): made through createStream() with
     * the stream config nats.go sends, which has a duplicate window of 2 minutes. create(['sources' => [origin]])
     * succeeds, and the config is unchanged. Before #399 create() sent no window: 2.10 to 2.12 filled in the same
     * 2 minutes, and 2.14 and later, which do not for a stream with sources, refused it with 10058. Runs in both
     * integration stages (2.12 and 2.14); only the 2.14 stage showed the failure.
     */
    public function testJetStreamKeyValueCreateAcceptsASourcedBucketNatsGoMade(): void
    {
        $this->requireIntegrationEnabled();

        $suffix = strtolower(bin2hex(random_bytes(3)));
        $origin = 'kvso' . $suffix;
        $bucket = 'kvsgo' . $suffix;
        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();
        $js = $client->jetStream();
        $js->keyValue($origin)->create()->await();

        try {
            $js->createStream('KV_' . $bucket, ['$KV.' . $bucket . '.>'], self::natsGoSourcedKeyValueConfig($origin, $bucket))->await();
            $before = self::streamConfigOf($js, 'KV_' . $bucket);
            self::assertSame(120_000_000_000, $before['duplicate_window'] ?? null);

            $js->keyValue($bucket)->create(['sources' => [$origin]])->await();

            self::assertSame($before, self::streamConfigOf($js, 'KV_' . $bucket));
        } finally {
            self::deleteStreamsIfTheyExist($js, ['KV_' . $bucket, 'KV_' . $origin]);
            $client->disconnect()->await();
        }
    }

    /**
     * The reverse (#399): a mirror bucket and a sourced bucket that create() made have nats.go's duplicate window, so
     * nats.go's create of each, the stream config nats.go sends through createStream(), succeeds (for the mirror
     * without a `subjects` key since #401, as nats.go sends it). Before #399 the mirror one was refused with 10058 on
     * every release, the sourced one on 2.14 and later. Runs in both integration stages (2.12 and 2.14).
     */
    public function testJetStreamKeyValueNatsGosCreateAcceptsAMirrorAndASourcedBucketCreateMade(): void
    {
        $this->requireIntegrationEnabled();

        $suffix = strtolower(bin2hex(random_bytes(3)));
        $origin = 'kvro' . $suffix;
        $mirror = 'kvrm' . $suffix;
        $sourced = 'kvrs' . $suffix;
        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();
        $js = $client->jetStream();
        $js->keyValue($origin)->create()->await();

        try {
            $js->keyValue($mirror)->create(['mirror' => $origin])->await();
            $js->keyValue($sourced)->create(['sources' => [$origin]])->await();

            $mirrorInfo = $js->createStream('KV_' . $mirror, [], self::natsGoMirrorKeyValueConfig($origin))->await();
            $sourcedInfo = $js->createStream(
                'KV_' . $sourced,
                ['$KV.' . $sourced . '.>'],
                self::natsGoSourcedKeyValueConfig($origin, $sourced),
            )->await();

            self::assertSame('KV_' . $mirror, $mirrorInfo->name);
            self::assertSame('KV_' . $sourced, $sourcedInfo->name);
        } finally {
            self::deleteStreamsIfTheyExist($js, ['KV_' . $mirror, 'KV_' . $sourced, 'KV_' . $origin]);
            $client->disconnect()->await();
        }
    }

    /**
     * create() of a mirror bucket that an earlier release of this client made (#399), with the config its
     * `create(['mirror' => origin])` sent: no description, no duplicate window, and `"subjects":[]` (sent raw, since
     * createStream() leaves an empty list out, #401), so the server stores no window. create(['mirror' => origin])
     * succeeds at the trait's second STREAM.CREATE, which leaves the default window out, in its second form of
     * `subjects`, and the config is unchanged: still no window. A STREAM.UPDATE in place of the second create would
     * give the bucket one. Runs in both integration stages (2.12 and 2.14).
     */
    public function testJetStreamKeyValueCreateAcceptsAMirrorBucketAnEarlierReleaseMadeAndLeavesItWithoutAWindow(): void
    {
        $this->requireIntegrationEnabled();

        $suffix = strtolower(bin2hex(random_bytes(3)));
        $origin = 'kvmeo' . $suffix;
        $bucket = 'kvme' . $suffix;
        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();
        $js = $client->jetStream();
        $js->keyValue($origin)->create()->await();

        try {
            self::rawStreamCreate($client, 'KV_' . $bucket, self::earlierReleasesMirrorKeyValueConfig($origin) + ['subjects' => []]);
            $before = self::streamConfigOf($js, 'KV_' . $bucket);
            self::assertSame(0, $before['duplicate_window'] ?? 0);

            $js->keyValue($bucket)->create(['mirror' => $origin])->await();

            self::assertSame($before, self::streamConfigOf($js, 'KV_' . $bucket));
        } finally {
            self::deleteStreamsIfTheyExist($js, ['KV_' . $bucket, 'KV_' . $origin]);
            $client->disconnect()->await();
        }
    }

    /**
     * create() of a mirror bucket that a release before #394 made (#399): the description "KV bucket <name>", no
     * duplicate window, and `"subjects":[]` (sent raw, #401). create(['mirror' => origin]) succeeds at the trait's
     * second STREAM.CREATE, which carries both corrections, and the config is unchanged: the description kept, still
     * no window. One correction per retry would be refused again. Runs in both integration stages (2.12 and 2.14).
     */
    public function testJetStreamKeyValueCreateAcceptsAMirrorBucketAReleaseBefore394MadeAndKeepsItsConfig(): void
    {
        $this->requireIntegrationEnabled();

        $suffix = strtolower(bin2hex(random_bytes(3)));
        $origin = 'kvmpo' . $suffix;
        $bucket = 'kvmp' . $suffix;
        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();
        $js = $client->jetStream();
        $js->keyValue($origin)->create()->await();

        try {
            self::rawStreamCreate(
                $client,
                'KV_' . $bucket,
                array_merge(self::earlierReleasesKeyValueConfig($bucket), self::earlierReleasesMirrorKeyValueConfig($origin), ['subjects' => []]),
            );
            $before = self::streamConfigOf($js, 'KV_' . $bucket);
            self::assertSame('KV bucket ' . $bucket, $before['description'] ?? null);
            self::assertSame(0, $before['duplicate_window'] ?? 0);

            $js->keyValue($bucket)->create(['mirror' => $origin])->await();

            self::assertSame($before, self::streamConfigOf($js, 'KV_' . $bucket));
        } finally {
            self::deleteStreamsIfTheyExist($js, ['KV_' . $bucket, 'KV_' . $origin]);
            $client->disconnect()->await();
        }
    }

    /**
     * create() of a mirror bucket that 2.51.3 made (#401): its config with nats.go's duplicate window and
     * `"subjects":[]` (sent raw). On a server that has not restarted since, the server holds the empty list, so the
     * create without the key is refused with 10058, and the same create with `"subjects":[]` succeeds; the config is
     * unchanged. The only live test of that second request. Runs in both integration stages (2.12 and 2.14).
     */
    public function testJetStreamKeyValueCreateAcceptsAMirrorBucketMadeWithAnEmptySubjectsList(): void
    {
        $this->requireIntegrationEnabled();

        $suffix = strtolower(bin2hex(random_bytes(3)));
        $origin = 'kvm3o' . $suffix;
        $bucket = 'kvm3' . $suffix;
        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();
        $js = $client->jetStream();
        $js->keyValue($origin)->create()->await();

        try {
            self::rawStreamCreate(
                $client,
                'KV_' . $bucket,
                self::earlierReleasesMirrorKeyValueConfig($origin) + ['duplicate_window' => 120_000_000_000, 'subjects' => []],
            );
            $before = self::streamConfigOf($js, 'KV_' . $bucket);
            self::assertSame(120_000_000_000, $before['duplicate_window'] ?? null);

            $js->keyValue($bucket)->create(['mirror' => $origin])->await();

            self::assertSame($before, self::streamConfigOf($js, 'KV_' . $bucket));
        } finally {
            self::deleteStreamsIfTheyExist($js, ['KV_' . $bucket, 'KV_' . $origin]);
            $client->disconnect()->await();
        }
    }

    /**
     * createStream() and addStream() of a plain mirror stream, and createStream() of a stream that only sources, each
     * made by a raw STREAM.CREATE without a `subjects` key, as nats.go and the `nats` CLI make them (#401): each create
     * succeeds, and the configs are unchanged. Before #401 they sent `"subjects":[]` and were refused with 10058.
     * Runs in both integration stages (2.12 and 2.14).
     */
    public function testJetStreamCreateOfAStreamWithoutSubjectsAcceptsOneMadeWithoutTheKey(): void
    {
        $this->requireIntegrationEnabled();

        $suffix = strtoupper(bin2hex(random_bytes(3)));
        $origin = 'NSORIG' . $suffix;
        $mirror = 'NSMIR' . $suffix;
        $aggregate = 'NSAGG' . $suffix;
        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();
        $js = $client->jetStream();
        $js->createStream($origin, ['nsorig.' . strtolower($suffix) . '.>'])->await();

        try {
            self::rawStreamCreate($client, $mirror, ['mirror' => ['name' => $origin]]);
            self::rawStreamCreate($client, $aggregate, ['sources' => [['name' => $origin]]]);
            $mirrorBefore = self::streamConfigOf($js, $mirror);
            $aggregateBefore = self::streamConfigOf($js, $aggregate);

            $js->createStream($mirror, [], ['mirror' => ['name' => $origin]])->await();
            $js->addStream(StreamConfiguration::create($mirror)->set('mirror', ['name' => $origin]))->await();
            $js->createStream($aggregate, [], ['sources' => [['name' => $origin]]])->await();

            self::assertSame($mirrorBefore, self::streamConfigOf($js, $mirror));
            self::assertSame($aggregateBefore, self::streamConfigOf($js, $aggregate));
        } finally {
            self::deleteStreamsIfTheyExist($js, [$mirror, $aggregate, $origin]);
            $client->disconnect()->await();
        }
    }

    /**
     * Sends a raw STREAM.CREATE of `$stream` with `$config` exactly as given (#401), and fails the test on an error
     * reply: createStream() leaves an empty `subjects` list out, so the form earlier releases sent needs a request of
     * its own.
     *
     * @param array<string,mixed> $config
     */
    private static function rawStreamCreate(NatsClient $client, string $stream, array $config): void
    {
        $reply = $client->request(
            '$JS.API.STREAM.CREATE.' . $stream,
            json_encode(['name' => $stream] + $config, JSON_THROW_ON_ERROR),
        )->await();
        $answer = json_decode($reply->payload, true, 512, JSON_THROW_ON_ERROR);

        self::assertIsArray($answer);
        self::assertArrayNotHasKey('error', $answer, $reply->payload);
    }

    /**
     * Deletes each of `$streams` in order, leaving out one that does not exist (10059), so that a test that failed
     * before it made all of them still cleans up the rest.
     *
     * @param list<string> $streams
     */
    private static function deleteStreamsIfTheyExist(JetStreamContext $js, array $streams): void
    {
        foreach ($streams as $stream) {
            try {
                $js->deleteStream($stream)->await();
            } catch (JetStreamException $e) {
                if ($e->getErrCode() !== ApiErrCode::STREAM_NOT_FOUND) {
                    throw $e;
                }
            }
        }
    }

    /**
     * create() of an Object Store bucket that nats.go made with the same settings (#394): made through createStream()
     * with the stream config nats.go sends, which has no description. create() succeeds, the config is unchanged, and
     * put() and get() work. Before #394 the default description made it fail with 10058. Runs in both integration
     * stages (2.12 and 2.14).
     */
    public function testJetStreamObjectStoreCreateAcceptsABucketNatsGoMade(): void
    {
        $this->requireIntegrationEnabled();

        $bucket = 'osgo' . strtolower(bin2hex(random_bytes(3)));
        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();
        $js = $client->jetStream();
        $js->createStream('OBJ_' . $bucket, ['$O.' . $bucket . '.C.>', '$O.' . $bucket . '.M.>'], self::NATS_GO_OBJECT_STORE_CONFIG)->await();

        try {
            $before = self::streamConfigOf($js, 'OBJ_' . $bucket);
            self::assertArrayNotHasKey('description', $before);

            $store = $js->objectStore($bucket);
            $store->create()->await();

            self::assertSame($before, self::streamConfigOf($js, 'OBJ_' . $bucket));
            $store->put('logo.txt', 'data')->await();
            self::assertSame('data', $store->get('logo.txt')->await()?->data);
        } finally {
            $js->deleteStream('OBJ_' . $bucket)->await();
            $client->disconnect()->await();
        }
    }

    /**
     * create() of an Object Store bucket that an earlier release of this client made (#394), with the description
     * "Object Store bucket <name>" that it gave every bucket: create() succeeds at its second STREAM.CREATE, as a raw
     * array and as a typed config, and the bucket keeps its description and the rest of its config. Runs in both
     * integration stages (2.12 and 2.14).
     */
    public function testJetStreamObjectStoreCreateAcceptsABucketAnEarlierReleaseMadeAndKeepsItsDescription(): void
    {
        $this->requireIntegrationEnabled();

        $bucket = 'osold' . strtolower(bin2hex(random_bytes(3)));
        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();
        $js = $client->jetStream();
        $js->createStream('OBJ_' . $bucket, ['$O.' . $bucket . '.C.>', '$O.' . $bucket . '.M.>'], self::earlierReleasesObjectStoreConfig($bucket))->await();

        try {
            $before = self::streamConfigOf($js, 'OBJ_' . $bucket);

            $js->objectStore($bucket)->create()->await();
            $js->objectStore($bucket)->create(new ObjectStoreConfig())->await();

            $after = self::streamConfigOf($js, 'OBJ_' . $bucket);
            self::assertSame('Object Store bucket ' . $bucket, $after['description'] ?? null);
            self::assertSame($before, $after);
        } finally {
            $js->deleteStream('OBJ_' . $bucket)->await();
            $client->disconnect()->await();
        }
    }

    /**
     * The reverse (#394): an Object Store bucket that create() made has no description, so nats.go's create of it,
     * the stream config nats.go sends through createStream(), succeeds. Before #394 it failed with 10058. Runs in
     * both integration stages (2.12 and 2.14).
     */
    public function testJetStreamObjectStoreNatsGosCreateAcceptsABucketCreateMade(): void
    {
        $this->requireIntegrationEnabled();

        $bucket = 'osrev' . strtolower(bin2hex(random_bytes(3)));
        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();
        $js = $client->jetStream();
        $store = $js->objectStore($bucket);
        $store->create()->await();

        try {
            self::assertArrayNotHasKey('description', self::streamConfigOf($js, 'OBJ_' . $bucket));

            $info = $js->createStream('OBJ_' . $bucket, ['$O.' . $bucket . '.C.>', '$O.' . $bucket . '.M.>'], self::NATS_GO_OBJECT_STORE_CONFIG)->await();

            self::assertSame('OBJ_' . $bucket, $info->name);
        } finally {
            $store->deleteBucket()->await();
            $client->disconnect()->await();
        }
    }

    /**
     * create() of an Object Store bucket that an earlier release of this client made with `max_bytes` 1 MiB (#394):
     * the bucket differs in more than its description, so the second STREAM.CREATE is refused with 10058 too, and the
     * bucket keeps its size limit and its description. A STREAM.UPDATE in place of the second create would remove
     * the limit. Runs in both integration stages (2.12 and 2.14).
     */
    public function testJetStreamObjectStoreCreateOfABucketAnEarlierReleaseMadeWithAnotherSizeLimitIsRefused(): void
    {
        $this->requireIntegrationEnabled();

        $bucket = 'ossize' . strtolower(bin2hex(random_bytes(3)));
        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();
        $js = $client->jetStream();
        $js->createStream(
            'OBJ_' . $bucket,
            ['$O.' . $bucket . '.C.>', '$O.' . $bucket . '.M.>'],
            array_merge(self::earlierReleasesObjectStoreConfig($bucket), ['max_bytes' => 1_048_576]),
        )->await();

        try {
            $before = self::streamConfigOf($js, 'OBJ_' . $bucket);

            try {
                $js->objectStore($bucket)->create()->await();
                self::fail('the server must refuse a bucket with another size limit');
            } catch (JetStreamException $e) {
                self::assertSame(10058, $e->getErrCode(), $e->getMessage());
            }

            $after = self::streamConfigOf($js, 'OBJ_' . $bucket);
            self::assertSame(1_048_576, $after['max_bytes'] ?? null);
            self::assertSame($before, $after);
        } finally {
            $js->deleteStream('OBJ_' . $bucket)->await();
            $client->disconnect()->await();
        }
    }

    /**
     * Verifies stream retention/storage/discard policy options persist after create.
     */
    public function testJetStreamStreamPoliciesPersist(): void
    {
        $this->requireIntegrationEnabled();

        $stream = 'IT_' . strtoupper(bin2hex(random_bytes(3)));
        $subject = 'it.' . strtolower($stream) . '.policy';

        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $js = $client->jetStream();
        $js->createStream($stream, [$subject], [
            'retention' => 'limits',
            'storage' => 'memory',
            'discard' => 'old',
            'max_msgs' => 5,
            'max_bytes' => 1024 * 64,
        ])->await();

        $fetched = $js->getStream($stream)->await();
        /** @var array<string,mixed> $config */
        $config = is_array($fetched->raw['config'] ?? null) ? $fetched->raw['config'] : [];

        self::assertSame('limits', $config['retention'] ?? null);
        self::assertSame('memory', $config['storage'] ?? null);
        self::assertSame('old', $config['discard'] ?? null);
        self::assertSame(5, (int) ($config['max_msgs'] ?? -1));
        self::assertSame(1024 * 64, (int) ($config['max_bytes'] ?? -1));

        $js->deleteStream($stream)->await();
        $client->disconnect()->await();
    }

    /**
     * Verifies consumer pause blocks delivery until resume is applied.
     */
    public function testJetStreamPauseAndResumeConsumer(): void
    {
        $this->requireIntegrationEnabled();

        $stream = 'IT_' . strtoupper(bin2hex(random_bytes(3)));
        $subject = 'it.' . strtolower($stream) . '.pause';
        $consumer = 'C_' . strtoupper(bin2hex(random_bytes(2)));

        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $js = $client->jetStream();
        $js->createStream($stream, [$subject])->await();
        $js->createConsumer($stream, $consumer, $subject)->await();

        $js->publish($subject, '{"event":"paused"}')->await();

        $pauseResult = $js->pauseConsumer($stream, $consumer, gmdate('Y-m-d\TH:i:s\Z', time() + 30))->await();
        self::assertTrue((bool) ($pauseResult['paused'] ?? false));

        try {
            $js->fetchBatch($stream, $consumer, 1, 500)->await();
            self::fail('Expected paused consumer to suppress pull delivery.');
        } catch (JetStreamException $e) {
            self::assertMatchesRegularExpression('/status (404|408)|No messages received within timeout/i', $e->getMessage());
        }

        $resumeResult = $js->resumeConsumer($stream, $consumer)->await();
        self::assertFalse((bool) ($resumeResult['paused'] ?? true));

        $message = $js->fetchNext($stream, $consumer, 2_000)->await();
        self::assertSame('{"event":"paused"}', $message->payload);
        $js->ack($message)->await();

        $js->deleteConsumer($stream, $consumer)->await();
        $js->deleteStream($stream)->await();
        $client->disconnect()->await();
    }

    /**
     * Verifies createConsumer() with pause_until (NATS 2.11+, #360): creating a new consumer paused
     * comes back with a reply that confirms the field, and a pull gets nothing, and creating an already-existing,
     * unpaused consumer again with pause_until throws UnsupportedFeatureException, since a create-or-
     * update never changes a consumer's pause - the consumer is left as it was, without a pause.
     */
    public function testJetStreamCreateConsumerWithPauseUntil(): void
    {
        $this->requireIntegrationEnabled();

        $stream = 'IT_' . strtoupper(bin2hex(random_bytes(3)));
        $subject = 'it.' . strtolower($stream) . '.pauseoncreate';
        $pausedConsumer = 'C_' . strtoupper(bin2hex(random_bytes(2)));
        $plainConsumer = 'C_' . strtoupper(bin2hex(random_bytes(2)));

        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $js = $client->jetStream();
        $js->createStream($stream, [$subject])->await();
        $js->publish($subject, '{"event":"paused-on-create"}')->await();

        $until = gmdate('Y-m-d\TH:i:s\Z', time() + 3600);

        // (a) A consumer created paused confirms pause_until and suppresses pull delivery.
        $info = $js->createConsumer($stream, $pausedConsumer, $subject, ['pause_until' => $until])->await();
        self::assertTrue((bool) ($info->raw['paused'] ?? false));
        self::assertSame($until, $info->raw['config']['pause_until'] ?? null);

        try {
            $js->fetchBatch($stream, $pausedConsumer, 1, 500)->await();
            self::fail('Expected paused consumer to suppress pull delivery.');
        } catch (JetStreamException $e) {
            self::assertMatchesRegularExpression('/status (404|408)|No messages received within timeout/i', $e->getMessage());
        }

        // (b) An existing, unpaused consumer created again with pause_until is left as it was: a
        // create-or-update never changes a consumer's pause.
        $js->createConsumer($stream, $plainConsumer, $subject)->await();

        try {
            $js->createConsumer($stream, $plainConsumer, $subject, ['pause_until' => $until])->await();
            self::fail('Expected UnsupportedFeatureException for pause_until.');
        } catch (UnsupportedFeatureException $e) {
            self::assertSame('pause_until', $e->feature);
        }

        $unchanged = $js->getConsumer($stream, $plainConsumer)->await();
        self::assertArrayNotHasKey('pause_until', $unchanged->raw['config'] ?? []);
        self::assertNotTrue($unchanged->raw['paused'] ?? false);

        $js->deleteConsumer($stream, $pausedConsumer)->await();
        $js->deleteConsumer($stream, $plainConsumer)->await();
        $js->deleteStream($stream)->await();
        $client->disconnect()->await();
    }

    /**
     * Verifies KV history and TTL options persist and TTL expiration removes key visibility.
     */
    public function testJetStreamKeyValueHistoryAndTtlBehavior(): void
    {
        $this->requireIntegrationEnabled();

        $bucket = 'ttl' . strtolower(bin2hex(random_bytes(2)));
        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $kv = $client->jetStream()->keyValue($bucket);
        $kv->create([
            'history' => 3,
            'ttl' => 1_000_000_000,
        ])->await();

        $kv->put('session', 'v1')->await();
        $kv->put('session', 'v2')->await();

        $beforeExpiry = $kv->get('session')->await();
        self::assertNotNull($beforeExpiry);
        self::assertSame('v2', $beforeExpiry->value);

        $stream = $client->jetStream()->getStream('KV_' . $bucket)->await();
        /** @var array<string,mixed> $config */
        $config = is_array($stream->raw['config'] ?? null) ? $stream->raw['config'] : [];
        self::assertSame(3, (int) ($config['max_msgs_per_subject'] ?? -1));
        self::assertSame(1_000_000_000, (int) ($config['max_age'] ?? -1));

        $expired = null;
        $deadline = $this->monotonic() + 12.0;
        while ($this->monotonic() < $deadline) {
            $expired = $kv->get('session')->await();
            if ($expired === null) {
                break;
            }

            delay(0.1);
        }

        self::assertNull($expired, 'Expected KV entry to expire within the extended observation window.');

        $kv->deleteBucket()->await();
        $client->disconnect()->await();
    }

    /**
     * A bucket created with `ttl` and `limit_marker_ttl` (#381) reports both in getStatus(), and a watch sees a key
     * removed by its own TTL and a key removed by the bucket's TTL as PURGE entries, in that order. While the marker
     * lives, get() of the expired key returns it: a PURGE entry with a null value. Runs in both integration stages
     * (2.12 and 2.14).
     */
    public function testJetStreamKeyValueLimitMarkersReportExpiredKeysAsPurges(): void
    {
        $this->requireIntegrationEnabled();

        $bucket = 'lmt' . strtolower(bin2hex(random_bytes(2)));
        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $js = $client->jetStream();
        $kv = $js->keyValue($bucket);
        $kv->create([
            'ttl' => 3_000_000_000,
            'limit_marker_ttl' => 5_000_000_000,
        ])->await();

        $status = $kv->getStatus()->await();
        self::assertSame(3_000_000_000, $status['ttl']);
        self::assertSame(5_000_000_000, $status['limit_marker_ttl']);

        /** @var list<string> $seen */
        $seen = [];
        $purges = 0;
        $sid = $kv->watch(static function (KeyValueEntry $entry) use (&$seen, &$purges): void {
            $seen[] = $entry->operation . ' ' . $entry->key;
            if ($entry->operation === 'PURGE') {
                $purges++;
            }
        }, '>')->await();

        $kv->put('short', 'one', 1)->await();  // removed by a per-key TTL
        $kv->put('long', 'two')->await();      // removed by the bucket's TTL

        $cancellation = new TimeoutCancellation(10.0);
        try {
            while ($purges < 2) {
                $client->processIncoming($cancellation)->await();
            }
        } catch (CancelledException) {
        }

        self::assertSame(['PUT short', 'PUT long', 'PURGE short', 'PURGE long'], $seen);

        $marker = $kv->get('long')->await();
        self::assertNotNull($marker);
        self::assertSame('PURGE', $marker->operation);
        self::assertNull($marker->value);

        $js->stopOrderedConsumer($sid)->await();
        $kv->deleteBucket()->await();
        $client->disconnect()->await();
    }

    /**
     * updateBucket() changes an existing bucket's config (#388): a bucket created with `history` 1, holding one key
     * written twice, gets `history` 5 and limit markers of 5 s. getStatus() reports both, and the key's next two
     * values are kept beside the one it had, so history() gives all three. Runs in both integration stages (2.12 and
     * 2.14).
     */
    public function testJetStreamKeyValueUpdateBucketRaisesTheHistoryAndTurnsOnLimitMarkers(): void
    {
        $this->requireIntegrationEnabled();

        $bucket = 'upd' . strtolower(bin2hex(random_bytes(2)));
        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $kv = $client->jetStream()->keyValue($bucket);
        $kv->create(['history' => 1])->await();
        $kv->put('k', 'v1')->await();
        $kv->put('k', 'v2')->await();

        $kv->updateBucket(['history' => 5, 'limit_marker_ttl' => 5_000_000_000])->await();

        $status = $kv->getStatus()->await();
        self::assertSame(5, $status['history']);
        self::assertSame(5_000_000_000, $status['limit_marker_ttl']);

        $kv->put('k', 'v3')->await();
        $kv->put('k', 'v4')->await();

        $values = array_map(static fn(KeyValueEntry $entry): ?string => $entry->value, $kv->history('k')->await());
        self::assertSame(['v2', 'v3', 'v4'], $values);

        $kv->deleteBucket()->await();
        $client->disconnect()->await();
    }

    /**
     * An update of a mirror bucket without `mirror` (#388) promotes the mirror to a standalone bucket on nats-server
     * 2.12 and later, as the README says: afterwards its config has no `mirror` and the bucket's own subjects, and
     * the handle's writes land in the bucket itself. Runs in both integration stages (2.12 and 2.14).
     */
    public function testJetStreamKeyValueUpdateBucketWithoutTheMirrorPromotesTheMirror(): void
    {
        $this->requireIntegrationEnabled();

        $suffix = strtolower(bin2hex(random_bytes(2)));
        $originBucket = 'org' . $suffix;
        $mirrorBucket = 'mir' . $suffix;
        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $js = $client->jetStream();
        $origin = $js->keyValue($originBucket);
        $origin->create()->await();
        $mirror = $js->keyValue($mirrorBucket);
        $mirror->create(['mirror' => $originBucket])->await();
        self::assertSame('KV_' . $originBucket, $js->getStream('KV_' . $mirrorBucket)->await()->raw['config']['mirror']['name'] ?? null);

        $mirror->updateBucket(['history' => 5])->await();

        $config = $js->getStream('KV_' . $mirrorBucket)->await()->raw['config'] ?? [];
        self::assertIsArray($config);
        self::assertArrayNotHasKey('mirror', $config);
        self::assertSame(['$KV.' . $mirrorBucket . '.>'], $config['subjects'] ?? null);

        $ack = $mirror->put('k', 'own')->await();
        self::assertSame('KV_' . $mirrorBucket, $ack->stream);
        self::assertSame('own', $mirror->get('k')->await()?->value);

        $mirror->deleteBucket()->await();
        $origin->deleteBucket()->await();
        $client->disconnect()->await();
    }

    /**
     * @return iterable<string, array{bool}>
     */
    public static function mirrorsWithAndWithoutATransformToTheOwnPrefix(): iterable
    {
        yield 'no transform' => [false];
        yield 'a transform to its own prefix' => [true];
    }

    /**
     * Every read through a mirror's handle finds the record, on the handle that made the mirror and on one after
     * bind(), and createKey() of a deleted key works (#435). A mirror keeps its records under the origin's subjects,
     * unless a subject transform puts them under its own prefix, so both mirrors are read. The mirror follows its
     * origin in the background: the test waits for its stream's last sequence, not for an answer of a handle under
     * test. Runs in both integration stages (2.12 and 2.14).
     */
    #[DataProvider('mirrorsWithAndWithoutATransformToTheOwnPrefix')]
    public function testJetStreamKeyValueMirrorHandlesReadWhatTheMirrorStores(bool $transformToOwnPrefix): void
    {
        $this->requireIntegrationEnabled();

        $suffix = strtolower(bin2hex(random_bytes(2)));
        $originBucket = 'mro' . $suffix;
        $mirrorBucket = 'mrm' . $suffix;
        $mirrorStream = 'KV_' . $mirrorBucket;
        $mirror = ['bucket' => $originBucket];
        if ($transformToOwnPrefix) {
            $mirror['subject_transforms'] = [['src' => '$KV.' . $originBucket . '.>', 'dest' => '$KV.' . $mirrorBucket . '.>']];
        }

        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();
        $js = $client->jetStream();
        $waitForTheMirror = fn(int $sequence) => $this->waitFor(
            static fn(): bool => (int) ($js->getStream($mirrorStream)->await()->raw['state']['last_seq'] ?? 0) >= $sequence,
            'the mirror to hold sequence ' . $sequence,
        );

        try {
            $js->keyValue($originBucket)->create()->await();
            $made = $js->keyValue($mirrorBucket);
            $made->create(['mirror' => $mirror])->await();
            $bound = $js->keyValue($mirrorBucket)->bind()->await();

            $revision = $bound->put('theme', 'dark')->await()->seq;
            $waitForTheMirror($revision);

            foreach (['create()' => $made, 'bind()' => $bound] as $madeBy => $kv) {
                $message = 'a handle after ' . $madeBy;
                self::assertSame('dark', $kv->get('theme')->await()?->value, $message);
                self::assertSame('dark', $kv->getRevision('theme', $revision)->await()?->value, $message);
                self::assertSame(['theme' => 'dark'], $kv->getAll()->await(), $message);
                self::assertSame(['theme'], $kv->keys()->await(), $message);
                $history = array_map(static fn(KeyValueEntry $entry): ?string => $entry->value, $kv->history('theme')->await());
                self::assertSame(['dark'], $history, $message);

                /** @var list<string> $replayed */
                $replayed = [];
                $sid = $kv->watch(static function (KeyValueEntry $entry) use (&$replayed): void {
                    $replayed[] = $entry->key . '=' . $entry->value;
                }, '>', new KeyWatchOptions())->await();
                $cancellation = new TimeoutCancellation(4.0);
                try {
                    while (count($replayed) < 1) {
                        $client->processIncoming($cancellation)->await();
                    }
                } catch (CancelledException) {
                }
                self::assertSame(['theme=dark'], $replayed, $message);
                $js->stopOrderedConsumer($sid)->await();
            }

            $bound->put('gone', 'old')->await();
            $waitForTheMirror($bound->delete('gone')->await()->seq);
            $waitForTheMirror($bound->createKey('gone', 'new')->await()->seq);
            self::assertSame('new', $bound->get('gone')->await()?->value);
        } finally {
            self::deleteStreamsIfTheyExist($js, [$mirrorStream, 'KV_' . $originBucket]);
            $client->disconnect()->await();
        }
    }

    /**
     * The README's copy of some of the keys (#441): one source with two transforms of its own, one with `>` and one
     * whose `*` becomes `{{wildcard(1)}}`. The copy holds exactly the keys they pick, under their names, and the
     * bucket's handle reads them. The last key put is one that is picked, and a source is copied in the origin's order,
     * so the copy has seen every other key once it holds the third record. Runs in both integration stages
     * (2.12 and 2.14).
     */
    public function testJetStreamKeyValueSourceTransformsCopyTheKeysTheyPick(): void
    {
        $this->requireIntegrationEnabled();

        $suffix = strtolower(bin2hex(random_bytes(3)));
        $origin = 'kvto' . $suffix;
        $copy = 'kvtc' . $suffix;
        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();
        $js = $client->jetStream();

        try {
            $from = $js->keyValue($origin);
            $from->create()->await();
            foreach (['app.name', 'flags.beta.users', 'web.theme', 'web.font.size', 'flags.beta'] as $key) {
                $from->put($key, 'value of ' . $key)->await();
            }

            $kv = $js->keyValue($copy);
            $kv->create(['sources' => [[
                'bucket' => $origin,
                'subject_transforms' => [
                    ['src' => '$KV.' . $origin . '.web.>', 'dest' => '$KV.' . $copy . '.web.>'],
                    ['src' => '$KV.' . $origin . '.flags.*', 'dest' => '$KV.' . $copy . '.flags.{{wildcard(1)}}'],
                ],
            ]]])->await();
            $this->waitFor(
                static fn(): bool => (int) ($js->getStream('KV_' . $copy)->await()->raw['state']['messages'] ?? 0) >= 3,
                'the copy to hold the three records its transforms pick',
            );

            $entries = $kv->getAll()->await();
            ksort($entries);
            self::assertSame(
                [
                    'flags.beta' => 'value of flags.beta',
                    'web.font.size' => 'value of web.font.size',
                    'web.theme' => 'value of web.theme',
                ],
                $entries,
            );
        } finally {
            self::deleteStreamsIfTheyExist($js, ['KV_' . $copy, 'KV_' . $origin]);
            $client->disconnect()->await();
        }
    }

    /**
     * Verifies multiple KV watchers observe the same updates concurrently.
     */
    public function testJetStreamKeyValueConcurrentWatchers(): void
    {
        $this->requireIntegrationEnabled();

        $bucket = 'cw' . strtolower(bin2hex(random_bytes(2)));
        $key = 'session';

        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $kv = $client->jetStream()->keyValue($bucket);
        $kv->create()->await();

        $watcherA = [];
        $watcherB = [];

        $sidA = $kv->watch(static function ($entry) use (&$watcherA): void {
            $watcherA[] = $entry;
        }, $key)->await();

        $sidB = $kv->watch(static function ($entry) use (&$watcherB): void {
            $watcherB[] = $entry;
        }, $key)->await();

        $kv->put($key, 'v1')->await();
        $kv->put($key, 'v2')->await();

        $cancellation = new TimeoutCancellation(5.0);
        try {
            while ((count($watcherA) < 2 || count($watcherB) < 2)) {
                $client->processIncoming($cancellation)->await();
            }
        } catch (CancelledException) {
        }

        self::assertGreaterThanOrEqual(2, count($watcherA));
        self::assertGreaterThanOrEqual(2, count($watcherB));
        self::assertSame('v1', $watcherA[0]->value ?? null);
        self::assertSame('v2', $watcherA[1]->value ?? null);
        self::assertSame('v1', $watcherB[0]->value ?? null);
        self::assertSame('v2', $watcherB[1]->value ?? null);

        $client->unsubscribe($sidA)->await();
        $client->unsubscribe($sidB)->await();
        $kv->deleteBucket()->await();
        $client->disconnect()->await();
    }

    /**
     * Verifies object store retrieval correctly reconstructs multi-chunk payloads.
     */
    public function testJetStreamObjectStoreLargeObjectChunks(): void
    {
        $this->requireIntegrationEnabled();

        $bucket = 'obj' . strtolower(bin2hex(random_bytes(3)));
        $objectName = 'large-' . bin2hex(random_bytes(2)) . '.txt';
        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $store = $client->jetStream()->objectStore($bucket);
        $store->create()->await();

        $payload = str_repeat('chunked-data-', 25_000);
        self::assertGreaterThan(131072, strlen($payload));

        $stored = $store->put($objectName, $payload, ['content-type' => 'text/plain'])->await();
        self::assertGreaterThan(1, $stored->chunks);

        // put() awaited the metadata and every chunk publish ack on this connection, so the object
        // is durable and immediately readable - no propagation polling needed.
        self::assertNotNull($store->info($objectName)->await());

        $retrieved = $store->get($objectName)->await();

        self::assertNotNull($retrieved);
        self::assertSame($payload, $retrieved->data);
        self::assertSame($stored->digest, $retrieved->info->digest);

        $store->deleteBucket()->await();
        $client->disconnect()->await();
    }

    /**
     * Verifies an object spanning more chunks than a single download batch (>64) is reassembled
     * correctly, exercising the multi-window pull loop and per-window accounting.
     */
    public function testJetStreamObjectStoreDownloadCrossesBatchWindow(): void
    {
        $this->requireIntegrationEnabled();

        $bucket = 'obj' . strtolower(bin2hex(random_bytes(3)));
        $objectName = 'multiwin-' . bin2hex(random_bytes(2)) . '.bin';
        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $store = $client->jetStream()->objectStore($bucket);
        $store->create()->await();

        // Default chunk size is 128 KiB; ~9 MiB yields ~72 chunks, crossing the 64-chunk window.
        $payload = random_bytes(9 * 1024 * 1024);
        $stored = $store->put($objectName, $payload)->await();
        self::assertGreaterThan(64, $stored->chunks);

        // put() awaited every chunk's publish ack on this connection, so the object is durable
        // and immediately readable - no propagation polling needed.
        $retrieved = $store->get($objectName)->await();

        self::assertNotNull($retrieved);
        self::assertSame($payload, $retrieved->data);
        self::assertSame($stored->digest, $retrieved->info->digest);

        $store->deleteBucket()->await();
        $client->disconnect()->await();
    }

    /**
     * A callback that needs longer than the server's default inactive_threshold of 5 s for one batch still gets the
     * whole object: the download consumer is kept between two pulls (#403).
     */
    public function testJetStreamObjectStoreDownloadSurvivesACallbackSlowerThanFiveSeconds(): void
    {
        $this->requireIntegrationEnabled();

        $bucket = 'obj' . strtolower(bin2hex(random_bytes(3)));
        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $store = new ObjectStoreBucket($client, $client->jetStream(), $bucket, 64);
        $store->create()->await();

        // 100 chunks of 64 bytes: a second batch is pulled after the slow callback of the first.
        $payload = random_bytes(100 * 64);
        $stored = $store->put('slow.bin', $payload)->await();
        self::assertSame(100, $stored->chunks);

        $chunks = [];
        $info = $store->getToCallback('slow.bin', static function (string $chunk) use (&$chunks): void {
            // Once, in the first batch. The server adds up to 1 s to its default, so 7 s is past it for certain.
            if ($chunks === []) {
                delay(7.0);
            }

            $chunks[] = $chunk;
        })->await();

        self::assertSame(str_split($payload, 64), $chunks);
        self::assertNotNull($info);
        self::assertSame('slow.bin', $info->name);
        self::assertSame(100, $info->chunks);
        self::assertSame($stored->nuid, $info->nuid);
        self::assertSame($stored->digest, $info->digest);

        $store->deleteBucket()->await();
        $client->disconnect()->await();
    }

    /**
     * A bucket whose stream caps a consumer's inactive_threshold below the 5 minutes a download asks for is still
     * read by get() and getToCallback(), with the stream's limit on the consumer (#403).
     */
    public function testJetStreamObjectStoreDownloadFromABucketWithALowerConsumerLimit(): void
    {
        $this->requireIntegrationEnabled();

        $bucket = 'obj' . strtolower(bin2hex(random_bytes(3)));
        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $store = new ObjectStoreBucket($client, $client->jetStream(), $bucket, 64);
        $created = $store->create(['consumer_limits' => ['inactive_threshold' => 60_000_000_000]])->await();
        self::assertSame(['inactive_threshold' => 60_000_000_000], $created->raw['config']['consumer_limits'] ?? null);

        $payload = random_bytes(3 * 64);
        $stored = $store->put('limited.bin', $payload)->await();
        self::assertSame(3, $stored->chunks);

        $retrieved = $store->get('limited.bin')->await();
        self::assertNotNull($retrieved);
        self::assertSame($payload, $retrieved->data);

        $received = '';
        $info = $store->getToCallback('limited.bin', static function (string $chunk) use (&$received): void {
            $received .= $chunk;
        })->await();

        self::assertSame($payload, $received);
        self::assertNotNull($info);
        self::assertSame($stored->digest, $info->digest);

        $store->deleteBucket()->await();
        $client->disconnect()->await();
    }

    /**
     * A KV bucket whose stream caps a consumer's inactive_threshold below the 5 minutes the client asks for by default
     * still serves keys(), history() and watch() (#411).
     */
    public function testJetStreamKeyValueReadsOfABucketWithALowerConsumerLimit(): void
    {
        $this->requireIntegrationEnabled();

        $bucket = 'lim' . strtolower(bin2hex(random_bytes(3)));
        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $js = $client->jetStream();
        $kv = $js->keyValue($bucket);
        $created = $kv->create(['history' => 5, 'consumer_limits' => ['inactive_threshold' => 60_000_000_000]])->await();
        self::assertSame(['inactive_threshold' => 60_000_000_000], $created->raw['config']['consumer_limits'] ?? null);

        $kv->put('a', 'one')->await();
        $kv->put('a', 'two')->await();

        self::assertSame(['a'], $kv->keys()->await());
        self::assertSame(
            ['one', 'two'],
            array_map(static fn(KeyValueEntry $entry): ?string => $entry->value, $kv->history('a')->await()),
        );

        /** @var list<string> $seen */
        $seen = [];
        $sid = $kv->watch(static function (KeyValueEntry $entry) use (&$seen): void {
            $seen[] = $entry->key . '=' . $entry->value;
        })->await();

        $kv->put('b', 'later')->await();

        $cancellation = new TimeoutCancellation(5.0);
        try {
            while ($seen === []) {
                $client->processIncoming($cancellation)->await();
            }
        } catch (CancelledException) {
        }

        self::assertSame(['b=later'], $seen);

        $js->stopOrderedConsumer($sid)->await();
        $kv->deleteBucket()->await();
        $client->disconnect()->await();
    }

    /**
     * An Object Store watch() on a bucket whose stream caps a consumer's inactive_threshold below 5 minutes delivers
     * updates, and its consumer has the stream's limit (#411).
     */
    public function testJetStreamObjectStoreWatchOfABucketWithALowerConsumerLimit(): void
    {
        $this->requireIntegrationEnabled();

        $bucket = 'obj' . strtolower(bin2hex(random_bytes(3)));
        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $js = $client->jetStream();
        $store = $js->objectStore($bucket);
        $created = $store->create(['consumer_limits' => ['inactive_threshold' => 60_000_000_000]])->await();
        self::assertSame(['inactive_threshold' => 60_000_000_000], $created->raw['config']['consumer_limits'] ?? null);

        $seen = null;
        $sid = $store->watch(static function (\IDCT\NATS\JetStream\ObjectStore\ObjectInfo $info) use (&$seen): void {
            $seen = $info;
        })->await();

        $names = $js->consumerNames('OBJ_' . $bucket)->await();
        self::assertCount(1, $names);
        $config = $js->getConsumer('OBJ_' . $bucket, $names[0])->await()->raw['config'] ?? null;
        self::assertIsArray($config);
        self::assertSame(60_000_000_000, $config['inactive_threshold'] ?? null);

        $store->put('logo.txt', 'hello-object')->await();

        $cancellation = new TimeoutCancellation(5.0);
        try {
            while ($seen === null) {
                $client->processIncoming($cancellation)->await();
            }
        } catch (CancelledException) {
        }

        self::assertNotNull($seen);
        self::assertSame('logo.txt', $seen->name);

        $js->stopOrderedConsumer($sid)->await();
        $store->deleteBucket()->await();
        $client->disconnect()->await();
    }

    /** @return iterable<string, array{array<string, int>}> */
    public static function consumerLimitsOfOneMessagePendingAck(): iterable
    {
        yield 'max_ack_pending 1' => [['max_ack_pending' => 1]];
        yield 'max_ack_pending 1 and inactive_threshold 60 s' => [
            ['max_ack_pending' => 1, 'inactive_threshold' => 60_000_000_000],
        ];
    }

    /**
     * A KV bucket whose stream sets `consumer_limits.max_ack_pending` still serves keys(), history() and watch()
     * (#423). The limit is 1 and each call reads several messages.
     *
     * @param array<string, int> $limits
     */
    #[DataProvider('consumerLimitsOfOneMessagePendingAck')]
    public function testJetStreamKeyValueReadsOfABucketThatLimitsPendingAcks(array $limits): void
    {
        $this->requireIntegrationEnabled();

        $bucket = 'ack' . strtolower(bin2hex(random_bytes(3)));
        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $js = $client->jetStream();
        $kv = $js->keyValue($bucket);
        $created = $kv->create(['history' => 5, 'consumer_limits' => $limits])->await();
        self::assertEquals($limits, $created->raw['config']['consumer_limits'] ?? null);

        $kv->put('a', 'one')->await();
        $kv->put('a', 'two')->await();
        $kv->put('b', 'three')->await();

        self::assertSame(['a', 'b'], $kv->keys()->await());
        self::assertSame(
            ['one', 'two'],
            array_map(static fn(KeyValueEntry $entry): ?string => $entry->value, $kv->history('a')->await()),
        );

        /** @var list<string> $seen */
        $seen = [];
        $sid = $kv->watch(static function (KeyValueEntry $entry) use (&$seen): void {
            $seen[] = $entry->key . '=' . $entry->value;
        })->await();

        $kv->put('c', 'later')->await();
        $kv->put('d', 'latest')->await();

        $cancellation = new TimeoutCancellation(5.0);
        try {
            while (count($seen) < 2) {
                $client->processIncoming($cancellation)->await();
            }
        } catch (CancelledException) {
        }

        self::assertSame(['c=later', 'd=latest'], $seen);

        $js->stopOrderedConsumer($sid)->await();
        $kv->deleteBucket()->await();
        $client->disconnect()->await();
    }

    /**
     * An Object Store watch() on a bucket whose stream sets `consumer_limits.max_ack_pending` delivers updates (#423).
     *
     * @param array<string, int> $limits
     */
    #[DataProvider('consumerLimitsOfOneMessagePendingAck')]
    public function testJetStreamObjectStoreWatchOfABucketThatLimitsPendingAcks(array $limits): void
    {
        $this->requireIntegrationEnabled();

        $bucket = 'obj' . strtolower(bin2hex(random_bytes(3)));
        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $js = $client->jetStream();
        $store = $js->objectStore($bucket);
        $created = $store->create(['consumer_limits' => $limits])->await();
        self::assertEquals($limits, $created->raw['config']['consumer_limits'] ?? null);

        $seen = null;
        $sid = $store->watch(static function (\IDCT\NATS\JetStream\ObjectStore\ObjectInfo $info) use (&$seen): void {
            $seen = $info;
        })->await();

        $store->put('logo.txt', 'hello-object')->await();

        $cancellation = new TimeoutCancellation(5.0);
        try {
            while ($seen === null) {
                $client->processIncoming($cancellation)->await();
            }
        } catch (CancelledException) {
        }

        self::assertNotNull($seen);
        self::assertSame('logo.txt', $seen->name);

        $js->stopOrderedConsumer($sid)->await();
        $store->deleteBucket()->await();
        $client->disconnect()->await();
    }

    /**
     * On a stream that sets `consumer_limits.max_ack_pending` to 1, an ordered consumer delivers all of three
     * messages, and an ephemeral push consumer with acks keeps the stream's limit (#423).
     *
     * @param array<string, int> $limits
     */
    #[DataProvider('consumerLimitsOfOneMessagePendingAck')]
    public function testJetStreamOrderedConsumerOnAStreamThatLimitsPendingAcks(array $limits): void
    {
        $this->requireIntegrationEnabled();

        $suffix = strtolower(bin2hex(random_bytes(3)));
        $stream = 'ACKLIMIT_' . strtoupper($suffix);
        $subject = 'acklimit.' . $suffix;
        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $js = $client->jetStream();
        $created = $js->createStream($stream, [$subject], ['consumer_limits' => $limits])->await();
        self::assertEquals($limits, $created->raw['config']['consumer_limits'] ?? null);

        foreach (['one', 'two', 'three'] as $payload) {
            $js->publish($subject, $payload)->await();
        }

        /** @var list<string> $seen */
        $seen = [];
        $sid = $js->subscribeOrderedConsumer($stream, static function (NatsMessage $message) use (&$seen): void {
            $seen[] = $message->payload;
        })->await();

        $cancellation = new TimeoutCancellation(5.0);
        try {
            while (count($seen) < 3) {
                $client->processIncoming($cancellation)->await();
            }
        } catch (CancelledException) {
        }

        self::assertSame(['one', 'two', 'three'], $seen);

        $withAcks = $js->createEphemeralPushConsumer($stream, '_INBOX.acklimit.' . $suffix)->await();
        self::assertSame(1, $withAcks->raw['config']['max_ack_pending'] ?? null);

        $js->stopOrderedConsumer($sid)->await();
        $js->deleteStream($stream)->await();
        $client->disconnect()->await();
    }

    /**
     * Verifies object retrieval fails with digest mismatch when metadata digest is corrupted.
     */
    public function testJetStreamObjectStoreDigestMismatch(): void
    {
        $this->requireIntegrationEnabled();

        $bucket = 'obj' . strtolower(bin2hex(random_bytes(3)));
        $objectName = 'digest-' . bin2hex(random_bytes(2)) . '.txt';
        $payload = 'integrity-payload-' . bin2hex(random_bytes(12));

        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $js = $client->jetStream();
        $store = $js->objectStore($bucket);
        $store->create()->await();

        $stored = $store->put($objectName, $payload, ['content-type' => 'text/plain'])->await();
        $info = $store->info($objectName)->await();
        self::assertNotNull($info);

        $corruptedDigest = 'SHA-256=' . strtr(base64_encode(hash('sha256', 'different-bytes', true)), '+/', '-_');
        self::assertNotSame($stored->digest, $corruptedDigest);

        $tampered = [
            'name' => $info->name,
            'bucket' => $info->bucket,
            'nuid' => $info->nuid,
            'size' => $info->size,
            'chunks' => $info->chunks,
            'digest' => $corruptedDigest,
            'mtime' => gmdate('Y-m-d\TH:i:s\Z'),
            'deleted' => false,
            'metadata' => $info->metadata,
        ];

        // Meta subjects are keyed by base64url(name); a newer publish on that subject rolls up.
        $encodedName = strtr(base64_encode($objectName), '+/', '-_');
        $js->publish($store->metaPrefix() . $encodedName, json_encode($tampered, JSON_THROW_ON_ERROR))->await();

        try {
            $store->get($objectName)->await();
            self::fail('Expected object digest mismatch after metadata tampering.');
        } catch (JetStreamException $e) {
            self::assertStringContainsString('Object digest mismatch', $e->getMessage());
        }

        $store->deleteBucket()->await();
        $client->disconnect()->await();
    }

    /**
     * Verifies push consumer handles heartbeat/flow-control control frames and still delivers payloads.
     */
    public function testJetStreamPushFlowControlAndHeartbeat(): void
    {
        $this->requireIntegrationEnabled();

        $stream = 'IT_' . strtoupper(bin2hex(random_bytes(3)));
        $subject = 'it.' . strtolower($stream) . '.push.hb';
        $consumer = 'C_' . strtoupper(bin2hex(random_bytes(2)));

        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $js = $client->jetStream();
        $js->createStream($stream, [$subject])->await();

        $receivedPayloads = [];
        $sid = $js->subscribePushConsumer(
            $stream,
            $consumer,
            static function (NatsMessage $message) use (&$receivedPayloads, $js): void {
                $receivedPayloads[] = $message->payload;
                if ($message->replyTo !== null && $message->replyTo !== '') {
                    $js->ack($message)->await();
                }
            },
            null,
            $subject,
            [
                'flow_control' => true,
                'idle_heartbeat' => 1_000_000_000,
            ],
        )->await();

        // Observe the flow-control / heartbeat window: read frames until the bounded cancellation
        // fires. No user payloads should appear, but at least one control frame should.
        $framesProcessed = 0;
        $observeCancel = new TimeoutCancellation(2.5);
        try {
            while (!$observeCancel->isRequested()) {
                $framesProcessed += $client->processIncoming($observeCancel)->await();
            }
        } catch (CancelledException) {
        }

        // Heartbeat/control traffic may surface as empty payloads but should not surface user data.
        $nonEmptyPayloads = array_values(array_filter($receivedPayloads, static fn(string $payload): bool => $payload !== ''));
        self::assertCount(0, $nonEmptyPayloads);
        self::assertGreaterThanOrEqual(1, $framesProcessed);

        $js->publish($subject, '{"event":"push-hb"}')->await();

        $deliveryCancel = new TimeoutCancellation(4.0);
        try {
            while ($receivedPayloads === []) {
                $client->processIncoming($deliveryCancel)->await();
            }
        } catch (CancelledException) {
        }

        self::assertSame(['{"event":"push-hb"}'], $receivedPayloads);

        $client->unsubscribe($sid)->await();
        $js->deleteConsumer($stream, $consumer)->await();
        $js->deleteStream($stream)->await();
        $client->disconnect()->await();
    }

    /**
     * Verifies fetchBatch returns available messages and handles terminal status frames.
     */
    public function testJetStreamFetchBatchHandlesStatusFrames(): void
    {
        $this->requireIntegrationEnabled();

        $stream = 'IT_' . strtoupper(bin2hex(random_bytes(3)));
        $subject = 'it.' . strtolower($stream) . '.batch';
        $consumer = 'C_' . strtoupper(bin2hex(random_bytes(2)));

        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $js = $client->jetStream();
        $js->createStream($stream, [$subject])->await();
        $js->createConsumer($stream, $consumer, $subject)->await();

        $js->publish($subject, '{"n":1}')->await();
        $js->publish($subject, '{"n":2}')->await();

        $batch = $js->fetchBatch($stream, $consumer, 3, 700)->await();

        $payloads = array_map(static fn(NatsMessage $message): string => $message->payload, $batch);
        self::assertContains('{"n":1}', $payloads);
        self::assertContains('{"n":2}', $payloads);
        self::assertGreaterThanOrEqual(2, count($batch));

        foreach ($batch as $message) {
            if ($message->replyTo !== null && $message->replyTo !== '') {
                $js->ack($message)->await();
            }
        }

        $js->purgeStream($stream)->await();

        try {
            $js->fetchBatch($stream, $consumer, 1, 400)->await();
            self::fail('Expected fetchBatch timeout on empty stream.');
        } catch (JetStreamException $e) {
            self::assertMatchesRegularExpression('/status (404|408)|No messages received within timeout/i', $e->getMessage());
        }

        $js->deleteConsumer($stream, $consumer)->await();
        $js->deleteStream($stream)->await();
        $client->disconnect()->await();
    }

    /**
     * Verifies atomic batch publish (ADR-50, issue #8) commits all messages and parses the batch ack
     * against a live 2.12 server. The stream config field is `allow_atomic`.
     */
    public function testJetStreamAtomicBatchPublish(): void
    {
        $this->requireIntegrationEnabled();

        $stream = 'IT_' . strtoupper(bin2hex(random_bytes(3)));
        $subject = 'it.' . strtolower($stream) . '.batch';

        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $js = $client->jetStream();
        $js->createStream($stream, [$subject], ['allow_atomic' => true])->await();

        $ack = $js->batch()
            ->add($subject, 'a')
            ->add($subject, 'b')
            ->add($subject, 'c')
            ->commit()
            ->await();

        self::assertSame(3, $ack->batchCount);
        self::assertNotNull($ack->batchId);

        $info = $js->getStream($stream)->await();
        /** @var array<string,mixed> $state */
        $state = is_array($info->raw['state'] ?? null) ? $info->raw['state'] : [];
        self::assertSame(3, (int) ($state['messages'] ?? 0));

        $js->deleteStream($stream)->await();
        $client->disconnect()->await();
    }

    /**
     * Verifies batched / multi Direct Get (ADR-31, issue #13) returns multiple messages in a single
     * request against a live server.
     */
    public function testJetStreamBatchedDirectGet(): void
    {
        $this->requireIntegrationEnabled();

        $stream = 'IT_' . strtoupper(bin2hex(random_bytes(3)));
        $prefix = 'it.' . strtolower($stream);

        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        $js = $client->jetStream();
        $js->createStream($stream, [$prefix . '.>'], ['allow_direct' => true])->await();

        foreach (['a', 'b', 'c'] as $k) {
            $js->publish($prefix . '.' . $k, 'val-' . $k)->await();
        }

        // multi_last: the latest message per subject, in one request.
        $latest = $js->directGetLastForSubjects($stream, [$prefix . '.a', $prefix . '.b', $prefix . '.c'])->await();
        self::assertCount(3, $latest);

        // batched get over a sequence range.
        $all = $js->directGetBatch($stream, ['seq' => 1, 'batch' => 10])->await();
        self::assertCount(3, $all);
        $payloads = array_map(static fn(NatsMessage $m): string => $m->payload, $all);
        sort($payloads);
        self::assertSame(['val-a', 'val-b', 'val-c'], $payloads);

        $js->deleteStream($stream)->await();
        $client->disconnect()->await();
    }

    /**
     * A JetStream publish issued while the client is reconnecting - its socket died and the server
     * refused new connections for a while - waits for the reconnect and returns the stream's PubAck,
     * instead of failing with "Connection is not open" (waitForReconnect).
     */
    public function testJetStreamPublishDuringReconnectWaitsForTheAckAgainstALiveServer(): void
    {
        $this->requireIntegrationEnabled();

        $stream = 'ITWAITPUB' . strtoupper(bin2hex(random_bytes(3)));
        $subject = 'it.' . strtolower($stream) . '.orders';
        $admin = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $admin->connect()->await();
        $admin->jetStream()->createStream($stream, [$subject])->await();
        [$client, $transport] = $this->connectRecoverableClient();

        try {
            $this->takeServerDownFor($client, $transport);
            $this->bringServerBackAfter($transport, 0.3);

            $ack = $client->jetStream()->publish($subject, 'order-1')->await();

            self::assertSame($stream, $ack->stream);
            self::assertSame(1, $ack->seq);
            self::assertSame(1, $client->statistics()->reconnects);
        } finally {
            $client->disconnect()->await();
            $admin->jetStream()->deleteStream($stream)->await();
            $admin->disconnect()->await();
        }
    }

    /**
     * A pull fetch issued while the client is reconnecting waits for the reconnect, then fetches the
     * stored message through the new connection.
     */
    public function testJetStreamFetchDuringReconnectWaitsForItAgainstALiveServer(): void
    {
        $this->requireIntegrationEnabled();

        $stream = 'ITWAITFETCH' . strtoupper(bin2hex(random_bytes(3)));
        $subject = 'it.' . strtolower($stream) . '.orders';
        $consumer = 'worker';
        $admin = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $admin->connect()->await();
        $js = $admin->jetStream();
        $js->createStream($stream, [$subject])->await();
        $js->createConsumer($stream, $consumer, $subject)->await();
        $js->publish($subject, 'order-1')->await();
        [$client, $transport] = $this->connectRecoverableClient();

        try {
            $this->takeServerDownFor($client, $transport);
            $this->bringServerBackAfter($transport, 0.3);

            $messages = $client->jetStream()->fetchBatch($stream, $consumer, 1, 3_000)->await();

            self::assertCount(1, $messages);
            self::assertSame('order-1', $messages[0]->payload);
            self::assertSame(1, $client->statistics()->reconnects);
        } finally {
            $client->disconnect()->await();
            $js->deleteStream($stream)->await();
            $admin->disconnect()->await();
        }
    }

    /**
     * A plain ack() whose own write meets the dead socket - no heartbeat noticed it first - resolves while the server
     * still refuses connections, and reaches the server once it is back (#244): the reconnect flushes it, and the
     * consumer then has nothing waiting for an ack. The server can answer a flush before it has recorded the ack, so
     * the test asks again for up to 5 s (#475). The ack used to run the reconnect inline and resolve only once the
     * server was back: through the Symfony Messenger transport, 103 s at the default policy.
     * A plain ack() is not a confirmation: ackSync() is the one that waits for the server to record it.
     */
    public function testAPlainAckWhoseWriteMeetsTheDeadSocketReachesTheRestoredServer(): void
    {
        $this->requireIntegrationEnabled();

        $stream = 'ITACKOUT' . strtoupper(bin2hex(random_bytes(3)));
        $subject = 'it.' . strtolower($stream) . '.orders';
        $consumer = 'worker';
        $admin = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $admin->connect()->await();
        $adminJs = $admin->jetStream();
        $adminJs->createStream($stream, [$subject])->await();
        $adminJs->createConsumer($stream, $consumer, $subject)->await();
        $adminJs->publish($subject, 'order-1')->await();
        // No heartbeat: the ack's own write is the first to meet the dead socket.
        $options = new NatsOptions(
            servers: [$this->integrationServerUrl()],
            reconnectEnabled: true,
            maxReconnectAttempts: 200,
            reconnectDelayMs: 10,
            reconnectMaxDelayMs: 50,
            reconnectJitterMs: 0,
            pingIntervalSeconds: 0,
        );
        $transport = new GatedDialTransport(new SeveringTransport(new AmpSocketTransport($options)));
        $client = new NatsClient($options, $transport);
        $client->connect()->await();

        try {
            $messages = $client->jetStream()->fetchBatch($stream, $consumer, 1, 3_000)->await();
            self::assertCount(1, $messages);
            $transport->refuseDials();
            $transport->sever();

            $client->jetStream()->ack($messages[0])->await(new TimeoutCancellation(2));
            self::assertSame(ConnectionState::Connecting, $client->state(), 'the ack resolved while the server was down');
            $transport->acceptDials();
            $client->flush()->await(new TimeoutCancellation(5));

            self::assertSame(1, $client->statistics()->reconnects);
            // The server records an ack after it has read it, which can be after it answered the flush (#475).
            $this->waitFor(
                static fn(): bool => ($adminJs->getConsumer($stream, $consumer)->await()->raw['num_ack_pending'] ?? null) === 0,
                'the server to record the ack',
            );
            $info = $adminJs->getConsumer($stream, $consumer)->await();
            self::assertSame(0, (int) ($info->raw['num_redelivered'] ?? -1));
        } finally {
            $client->disconnect()->await();
            $adminJs->deleteStream($stream)->await();
            $admin->disconnect()->await();
        }
    }

    public function testJetStreamFetchDuringALongerOutageEndsWithItsOwnEmptyResult(): void
    {
        $this->requireIntegrationEnabled();
        [$client, $transport] = $this->connectRecoverableClient();

        try {
            $this->takeServerDownFor($client, $transport);
            try {
                $client->jetStream()->fetchBatch('UNSENT', 'UNSENT', 1, 100)->await(new TimeoutCancellation(2));
                self::fail('expected the fetch deadline to end before reconnect becomes available');
            } catch (JetStreamException $error) {
                self::assertSame(408, $error->getCode());
                self::assertSame('No messages received within timeout', $error->getMessage());
                self::assertSame(ConnectionState::Connecting, $client->state());
            }
        } finally {
            $client->disconnect()->await();
        }
    }

    /**
     * An infinite pull consumer run hands its handler what a request the server kept across a reconnect brings
     * (#187). The worker's run (batch 1, depth 1, a 10 s expiry, a consumer with ack_policy none) waits on its pull
     * when its socket is severed, the server staying up: the server keeps that request, and once the reconnect has
     * subscribed the run's inbox again it holds two of the run's requests, the old one and the pull the run issued
     * on the new connection, where the run counts one. m-1 then goes to the old request, and the run's pull takes it;
     * the handler holds m-1 until the worker has received m-2, which the server gives the run's own request, so that
     * no pull of the run is open when m-2 arrives. The handler gets both, in order, and the consumer counts both as
     * delivered, nothing pending. The run used to drop m-2 as a straggler: delivered and, without acks, done for the
     * consumer, but never handled.
     */
    public function testAPullConsumerHandlesWhatARequestTheServerKeptAcrossAReconnectBrings(): void
    {
        $this->requireIntegrationEnabled();

        $stream = 'ITKEPT' . strtoupper(bin2hex(random_bytes(3)));
        $subject = 'it.' . strtolower($stream) . '.orders';
        $admin = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $admin->connect()->await();
        $js = $admin->jetStream();
        $js->createStream($stream, [$subject])->await();
        $js->createConsumer($stream, 'worker', $subject, ['ack_policy' => 'none'])->await();
        [$client, $transport] = $this->connectRecoverableClient();
        /** @var DeferredFuture<null> $gate */
        $gate = new DeferredFuture();
        /** @var \ArrayObject<int, string> $handled */
        $handled = new \ArrayObject();
        $iterator = $client->jetStream()->pullConsumer($stream, 'worker')->setBatching(1)->setDepth(1)->setExpiresMs(10_000);
        $run = $iterator->handle(static function (NatsMessage $message) use ($handled, $gate): void {
            $handled[] = $message->payload;
            if ($message->payload === 'm-1') {
                $gate->getFuture()->await();
            }
        });

        try {
            $this->waitForWaitingPulls($admin, $stream, 1);
            $transport->sever();
            $this->waitFor(static fn(): bool => $client->statistics()->reconnects === 1, 'the reconnect');
            // The request the run issued before the reconnect, and the one it issued after it.
            $this->waitForWaitingPulls($admin, $stream, 2);

            $received = $client->statistics()->inMsgs;
            $js->publish($subject, 'm-1')->await();
            $this->waitFor(static fn(): bool => $handled->count() === 1, 'the handler holding m-1');
            $js->publish($subject, 'm-2')->await();
            // The worker reads m-2 while its handler holds m-1: none of the run's pulls is open.
            $this->waitFor(static function () use ($client, $received): bool {
                $client->processIncoming(new TimeoutCancellation(0.1))->await();

                return $client->statistics()->inMsgs >= $received + 2;
            }, 'the worker receiving m-2');
            $gate->complete();
            $this->waitFor(static fn(): bool => $handled->count() === 2, 'the handler getting m-2');
            $iterator->stop();
            $processed = $run->await(new TimeoutCancellation(5));
            $info = $js->getConsumer($stream, 'worker')->await()->raw;

            self::assertSame(['m-1', 'm-2'], $handled->getArrayCopy());
            self::assertSame(2, $processed);
            self::assertSame(1, $client->statistics()->reconnects);
            self::assertIsArray($info['delivered'] ?? null);
            self::assertSame(2, $info['delivered']['consumer_seq'] ?? null);
            self::assertSame(0, $info['num_pending'] ?? null);
        } finally {
            if (!$gate->isComplete()) {
                $gate->complete();
            }
            $iterator->stop();
            $client->disconnect()->await();
            $run->ignore();
            $js->deleteStream($stream)->await();
            $admin->disconnect()->await();
        }
    }

    /**
     * A supervisor's restart of a pull consumer, stop() and handle() again in one tick without awaiting the first run
     * (#189): the first run, its pull waiting on the server for a stream still empty, ends on its stop with nothing
     * handled, the server dropping its request with the interest in its inbox, and from then on only the second run's
     * handler gets what is published, acking each message: the durable consumer delivers m-1 to m-4 once, all to the
     * second run, and holds nothing pending or waiting for an ack. The second handle() used to clear the stop before
     * the first run saw it: the first run went on next to the second, on the same consumer, the two handlers splitting
     * the stream between them (m-1 and m-3 to the first, m-2 and m-4 to the second), and the first run's pull still
     * waited on the server after a final stop().
     */
    public function testAPullConsumerRestartedWithStopAndHandleInOneTickHandsWhatFollowsToTheNewHandler(): void
    {
        $this->requireIntegrationEnabled();

        $stream = 'ITRESTART' . strtoupper(bin2hex(random_bytes(3)));
        $subject = 'it.' . strtolower($stream) . '.orders';
        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();
        $js = $client->jetStream();
        $js->createStream($stream, [$subject])->await();
        $js->createConsumer($stream, 'worker', $subject, ['ack_policy' => 'explicit'])->await();
        /** @var \ArrayObject<int, string> $handled */
        $handled = new \ArrayObject();
        $handler = static fn(string $run): \Closure => static function (NatsMessage $message, JetStreamContext $context) use ($handled, $run): void {
            $handled[] = $run . ': ' . $message->payload;
            $context->ack($message)->await();
        };
        $iterator = $js->pullConsumer($stream, 'worker')->setBatching(1)->setDepth(1)->setExpiresMs(30_000);
        $first = $iterator->handle($handler('first run'));
        $second = null;

        try {
            $this->waitForWaitingPulls($client, $stream, 1);
            $iterator->stop();
            $second = $iterator->handle($handler('second run'));
            try {
                $firstProcessed = $first->await(new TimeoutCancellation(5));
            } catch (CancelledException) {
                self::fail('the first run did not end at its stop: the second handle() cleared the stop before the first run saw it');
            }
            // The second run's request; the first run's left with the interest in its inbox.
            $this->waitForWaitingPulls($client, $stream, 1);

            for ($i = 1; $i <= 4; ++$i) {
                $js->publish($subject, 'm-' . $i)->await();
            }
            $this->waitFor(static fn(): bool => $handled->count() === 4, 'four messages handled');
            $iterator->stop();
            $secondProcessed = $second->await(new TimeoutCancellation(5));
            $this->waitFor(
                static fn(): bool => ($js->getConsumer($stream, 'worker')->await()->raw['num_ack_pending'] ?? null) === 0,
                'the acks to reach the server',
            );
            $info = $js->getConsumer($stream, 'worker')->await()->raw;

            self::assertSame(0, $firstProcessed);
            self::assertSame(['second run: m-1', 'second run: m-2', 'second run: m-3', 'second run: m-4'], $handled->getArrayCopy());
            self::assertSame(4, $secondProcessed);
            self::assertIsArray($info['delivered'] ?? null);
            self::assertSame(4, $info['delivered']['consumer_seq'] ?? null, 'each message delivered once');
            self::assertSame(0, $info['num_pending'] ?? null);
        } finally {
            $iterator->stop();
            $first->ignore();
            $second?->ignore();
            $js->deleteStream($stream)->await();
            $client->disconnect()->await();
        }
    }

    /** @return iterable<string, array{array<string, mixed>, bool}> */
    public static function consumersThatLoseWhatAFailedRunDrops(): iterable
    {
        yield 'ack_policy none' => [['ack_policy' => 'none'], false];
        yield 'explicit acks, max_deliver 1' => [['ack_policy' => 'explicit', 'max_deliver' => 1], true];
    }

    /**
     * A pull consumer run that fails closes its inbox to new deliveries before it hands what its pull holds to its
     * handler (#212), so that what is published during the hand-over stays in the stream for the next pull. The worker
     * runs with handlerErrorsFailOperations and a subscription whose handler throws; its run (batch 3, depth 1, a 30 s
     * expiry) holds m-1 and m-2, its pull waiting for a third, when a message on that subscription ends the run. On m-1
     * the handler has m-3 published and gives the server 300 ms to deliver it, acking each message where the consumer
     * takes acks. The handler gets m-1 and m-2, handle() throws the subscription handler's exception, the consumer counts
     * two delivered and one pending, and the next independent pull gets m-3. The server used to deliver m-3 to the
     * failed run's pull, whose inbox was released only after the hand-over: delivered, so lost under ack_policy none or
     * max_deliver 1, and never handled.
     *
     * @param array<string, mixed> $consumerConfig
     */
    #[DataProvider('consumersThatLoseWhatAFailedRunDrops')]
    public function testAFailedPullConsumerRunLeavesWhatIsPublishedDuringItsHandOverForTheNextPull(array $consumerConfig, bool $acks): void
    {
        $this->requireIntegrationEnabled();

        $stream = 'ITFAILED' . strtoupper(bin2hex(random_bytes(3)));
        $subject = 'it.' . strtolower($stream) . '.orders';
        $boom = 'it.' . strtolower($stream) . '.boom';
        $admin = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $admin->connect()->await();
        $js = $admin->jetStream();
        $js->createStream($stream, [$subject])->await();
        $js->createConsumer($stream, 'worker', $subject, $consumerConfig)->await();
        $js->publish($subject, 'm-1')->await();
        $js->publish($subject, 'm-2')->await();

        $worker = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()], handlerErrorsFailOperations: true));
        $worker->connect()->await();
        $worker->subscribe($boom, static function (): void {
            throw new \RuntimeException('the other subscription\'s handler failed');
        })->await();
        $worker->flush()->await();
        /** @var \ArrayObject<int, string> $handled */
        $handled = new \ArrayObject();
        $run = $worker->jetStream()->pullConsumer($stream, 'worker')->setBatching(3)->setDepth(1)->setExpiresMs(30_000)
            ->handle(static function (NatsMessage $message, JetStreamContext $context) use ($handled, $js, $subject, $acks): void {
                $handled[] = $message->payload;
                if ($message->payload === 'm-1') {
                    $js->publish($subject, 'm-3')->await();
                    // Time for the server to deliver m-3 to a pull whose inbox still had interest.
                    delay(0.3);
                }
                if ($acks) {
                    $context->ack($message)->await();
                }
            });

        try {
            // The run's pull holds m-1 and m-2 and waits for a third message.
            $this->waitFor(static function () use ($js, $stream): bool {
                $info = $js->getConsumer($stream, 'worker')->await()->raw;

                return ($info['delivered']['consumer_seq'] ?? 0) === 2 && ($info['num_waiting'] ?? 0) === 1;
            }, 'the run\'s pull holding m-1 and m-2');
            delay(0.1);
            $admin->publish($boom, 'x')->await();

            try {
                $run->await(new TimeoutCancellation(10));
                self::fail('the run did not fail');
            } catch (\RuntimeException $failure) {
                self::assertSame('the other subscription\'s handler failed', $failure->getMessage());
            }
            $info = $js->getConsumer($stream, 'worker')->await()->raw;

            self::assertSame(['m-1', 'm-2'], $handled->getArrayCopy());
            self::assertIsArray($info['delivered'] ?? null);
            self::assertSame(2, $info['delivered']['consumer_seq'] ?? null, 'm-3 was not delivered to the failed run');
            self::assertSame(1, $info['num_pending'] ?? null, 'm-3 stayed in the stream');
            $next = $js->fetchNext($stream, 'worker', 4000)->await();
            self::assertSame('m-3', $next->payload, 'the next independent pull got m-3');
        } finally {
            $run->ignore();
            $worker->disconnect()->await();
            $js->deleteStream($stream)->await();
            $admin->disconnect()->await();
        }
    }

    /**
     * An infinite pull consumer run that ends on its head pull's terminal status hands over what a later pull received
     * after it (#211). The worker reads one protocol frame at a time (tests/Support/FrameAtATimeTransport.php), a
     * deliberate read boundary between the status and what follows it. The run (batch 1, depth 2, a 30 s expiry) gets
     * m-1 with its first pull while its second waits; on m-1 the handler has the consumer deleted, the waiting pull's
     * "409 Consumer Deleted" then queued on the worker's socket, unread, recreated under the same name (deliver_policy
     * new, the same ack settings) and m-2 published. When the handler returns the run refills, the recreated consumer
     * serves m-2 to the refill, and the engine reads the 409 in a read of its own. The handler gets m-1 and m-2, onError
     * the 409 once, and handle() returns 2. m-2 used to be read after the run's UNSUB and dropped: delivered, so lost
     * under ack_policy none or max_deliver 1, and never handled. The transport holds the 409 back until m-2 has arrived
     * behind it, so that the run cannot close its inbox before the server has answered the refill (#416).
     *
     * @param array<string, mixed> $consumerConfig
     */
    #[DataProvider('consumersThatLoseWhatAFailedRunDrops')]
    public function testAPullConsumerRunEndedByATerminalStatusHandsOverWhatALaterPullReceivedAfterIt(array $consumerConfig, bool $acks): void
    {
        $this->requireIntegrationEnabled();

        $stream = 'ITTERMINAL' . strtoupper(bin2hex(random_bytes(3)));
        $subject = 'it.' . strtolower($stream) . '.orders';
        $admin = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $admin->connect()->await();
        $js = $admin->jetStream();
        $js->createStream($stream, [$subject])->await();
        $js->createConsumer($stream, 'worker', $subject, $consumerConfig)->await();
        $js->publish($subject, 'm-1')->await();

        $options = new NatsOptions(servers: [$this->integrationServerUrl()]);
        $worker = new NatsClient($options, new FrameAtATimeTransport(new AmpSocketTransport($options), '409 Consumer Deleted'));
        $worker->connect()->await();
        /** @var \ArrayObject<int, string> $handled */
        $handled = new \ArrayObject();
        /** @var \ArrayObject<int, string> $reported */
        $reported = new \ArrayObject();
        $run = $worker->jetStream()->pullConsumer($stream, 'worker')->setBatching(1)->setDepth(2)->setExpiresMs(30_000)
            ->setOnError(static function (\Throwable $status) use ($reported): void {
                $reported[] = $status->getMessage();
            })
            ->handle(function (NatsMessage $message, JetStreamContext $context) use ($handled, $js, $admin, $stream, $subject, $consumerConfig, $acks): void {
                $handled[] = $message->payload;
                if ($acks) {
                    $context->ack($message)->await();
                }
                if ($message->payload === 'm-1') {
                    // The run's second pull is waiting: deleting the consumer answers it with a 409, left unread.
                    $this->waitForWaitingPulls($admin, $stream, 1);
                    $js->deleteConsumer($stream, 'worker')->await();
                    $js->createConsumer($stream, 'worker', $subject, ['deliver_policy' => 'new'] + $consumerConfig)->await();
                    $js->publish($subject, 'm-2')->await();
                }
            });

        try {
            $processed = $run->await(new TimeoutCancellation(10));

            self::assertSame(['m-1', 'm-2'], $handled->getArrayCopy());
            self::assertSame(['JetStream pull request ended with status 409: Consumer Deleted'], $reported->getArrayCopy());
            self::assertSame(2, $processed);
        } finally {
            $run->ignore();
            $worker->disconnect()->await();
            $js->deleteStream($stream)->await();
            $admin->disconnect()->await();
        }
    }

    /** Waits until the pull consumer "worker" of $stream holds $count waiting pull requests, as its info reports. */
    private function waitForWaitingPulls(NatsClient $admin, string $stream, int $count): void
    {
        $this->waitFor(
            static fn(): bool => ($admin->jetStream()->getConsumer($stream, 'worker')->await()->raw['num_waiting'] ?? 0) === $count,
            sprintf('%d waiting pull request(s)', $count),
        );
    }

    /** Waits until $condition holds, failing after five seconds (monotonic) with what it waited for. */
    private function waitFor(\Closure $condition, string $what): void
    {
        $deadline = $this->monotonic() + 5.0;
        while (!$condition()) {
            if ($this->monotonic() > $deadline) {
                self::fail('Waited 5 s for ' . $what);
            }

            delay(0.01);
        }
    }
}
