<?php

declare(strict_types=1);

namespace IDCT\NATS\Tests\Integration;

use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;
use IDCT\NATS\Exception\FastBatchException;
use IDCT\NATS\Exception\JetStreamException;
use IDCT\NATS\Exception\UnsupportedFeatureException;
use IDCT\NATS\JetStream\JetStreamContext;
use IDCT\NATS\JetStream\ObjectStore\ObjectInfo;
use IDCT\NATS\JetStream\ObjectStore\ObjectStoreBucket;
use IDCT\NATS\JetStream\ObjectStore\ObjectStoreConfig;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * Fast-ingest batch publish (ADR-50, #12) and the Object Store fast-ingest uploads built on it (#327) against a live
 * server: nats-server 2.14+ (the `nats-214` fixture, in the
 * second stage of `composer test:e2e`), and the 2.12 fixture for what an older server does. Which tests run is
 * decided by the API level `$JS.API.INFO` reports (4 from 2.14 on), not by the INFO version.
 */
final class FastIngestIntegrationTest extends TestCase
{
    use IntegrationTestBootstrap;

    /** The JetStream API level of nats-server 2.14, the first with fast ingest. */
    private const FAST_INGEST_API_LEVEL = 4;

    private ?NatsClient $client = null;

    /** @var list<string> */
    private array $streams = [];

    protected function tearDown(): void
    {
        if ($this->client !== null) {
            $js = $this->client->jetStream();
            foreach ($this->streams as $stream) {
                try {
                    $js->deleteStream($stream)->await();
                } catch (JetStreamException) {
                    // Already gone.
                }
            }

            $this->client->disconnect()->await();
            $this->client = null;
        }
    }

    public function testAThousandAddsAndACommitAreStoredInOrder(): void
    {
        $js = $this->fastIngestServer();
        [$stream, $subject] = $this->stream($js, allowBatched: true);

        $fast = $js->fastPublisher();
        for ($i = 1; $i <= 1000; ++$i) {
            self::assertSame($i, $fast->add($subject, 'm-' . $i)->await()->batchSequence);
        }
        $pubAck = $fast->commit($subject, 'm-1001')->await();

        self::assertSame($stream, $pubAck->stream);
        self::assertSame(1001, $pubAck->seq);
        self::assertSame(1001, $pubAck->batchCount);
        self::assertSame($fast->batchId(), $pubAck->batchId);
        self::assertTrue($fast->isClosed());
        self::assertSame(1001, $this->storedMessages($js, $stream));
        self::assertSame('m-1', $js->getStreamMessage($stream, 1)->await()->payload);
        self::assertSame('m-1001', $js->getStreamMessage($stream, 1001)->await()->payload);
    }

    public function testCloseEndsTheBatchWithoutStoringAnotherMessage(): void
    {
        $js = $this->fastIngestServer();
        [$stream, $subject] = $this->stream($js, allowBatched: true);

        $fast = $js->fastPublisher(flow: 10);
        for ($i = 1; $i <= 5; ++$i) {
            $fast->add($subject, 'm-' . $i)->await();
        }
        $pubAck = $fast->close()->await();

        self::assertSame(5, $pubAck->batchCount);
        self::assertSame(5, $pubAck->seq);
        self::assertSame(5, $this->storedMessages($js, $stream));
    }

    /**
     * #326, case M: settle() on an open batch of three ends it with an EOB commit and returns the PubAck count 3 with
     * no failure; a second settle() returns the same, and the stream holds 3 messages.
     */
    public function testSettleEndsAnOpenBatchAndASecondSettleReturnsTheSame(): void
    {
        $js = $this->fastIngestServer();
        [$stream, $subject] = $this->stream($js, allowBatched: true);

        $fast = $js->fastPublisher(flow: 10);
        for ($i = 1; $i <= 3; ++$i) {
            $fast->add($subject, 'm-' . $i)->await();
        }

        $end = $fast->settle()->await();
        self::assertSame(3, $end->pubAck?->batchCount);
        self::assertSame($fast->batchId(), $end->pubAck->batchId);
        self::assertNull($end->failure);
        self::assertTrue($fast->isClosed());

        $again = $fast->settle()->await();
        self::assertSame(3, $again->pubAck?->batchCount);
        self::assertNull($again->failure);
        self::assertSame(3, $this->storedMessages($js, $stream));
    }

    public function testAStreamWithoutAllowBatchedRefusesTheBatch(): void
    {
        $js = $this->fastIngestServer();
        [$stream, $subject] = $this->stream($js, allowBatched: false);

        $fast = $js->fastPublisher();
        try {
            $fast->add($subject, 'm-1')->await();
            self::fail('expected the server to refuse the batch');
        } catch (JetStreamException $e) {
            self::assertSame(10205, $e->getErrCode());
        }

        self::assertTrue($fast->isClosed());
        self::assertSame(0, $this->storedMessages($js, $stream));
    }

    /**
     * Case K: in gap mode `ok` a message refused by its own check (Nats-Expected-Last-Sequence) reaches onError, the
     * batch goes on, and the commit counts its batch sequence (4) while 3 messages were stored.
     */
    public function testARefusedMessageInOkModeIsANoticeAndTheBatchGoesOn(): void
    {
        $js = $this->fastIngestServer();
        [$stream, $subject] = $this->stream($js, allowBatched: true);

        $notices = [];
        $fast = $js->fastPublisher(flow: 10, continueOnGap: true, onError: static function (FastBatchException $notice) use (&$notices): void {
            $notices[] = $notice;
        });
        $fast->add($subject, 'm-1')->await();
        $fast->add($subject, 'm-2', ['Nats-Expected-Last-Sequence' => '999999'])->await();
        $fast->add($subject, 'm-3')->await();
        $pubAck = $fast->commit($subject, 'm-4')->await();

        self::assertSame(4, $pubAck->batchCount);
        self::assertCount(1, $notices);
        self::assertSame(10071, $notices[0]->getErrCode());
        self::assertSame(2, $notices[0]->batchSequence);
        self::assertSame(3, $this->storedMessages($js, $stream));
    }

    /**
     * Case J: in gap mode `fail` the same refused message ends the batch at the message before it.
     */
    public function testARefusedMessageInFailModeEndsTheBatch(): void
    {
        $js = $this->fastIngestServer();
        [$stream, $subject] = $this->stream($js, allowBatched: true);

        $fast = $js->fastPublisher(flow: 10);
        $fast->add($subject, 'm-1')->await();
        $fast->add($subject, 'm-2', ['Nats-Expected-Last-Sequence' => '999999'])->await();

        try {
            $fast->commit($subject, 'm-3')->await();
            self::fail('expected the batch to have ended');
        } catch (FastBatchException $e) {
            self::assertSame(1, $e->pubAck?->batchCount);
            $refused = $e->getPrevious();
            self::assertInstanceOf(JetStreamException::class, $refused);
            self::assertSame(10071, $refused->getErrCode());
        }

        self::assertSame(1, $this->storedMessages($js, $stream));
    }

    /**
     * #330, case K: in gap mode `ok`, a message over the stream's `max_msg_size` (the fourth of seven, 300 bytes) is
     * answered with an error PubAck that leaves the batch open: onError gets the 10054 at 4 and the server's gap
     * notice at 5, the commit returns count 7, and the stream holds 6 messages.
     */
    public function testAMessageOverMaxMsgSizeInOkModeIsANoticeAndTheBatchCommits(): void
    {
        $js = $this->fastIngestServer();
        [$stream, $subject] = $this->stream($js, allowBatched: true, options: ['max_msg_size' => 200]);

        $notices = [];
        $fast = $js->fastPublisher(continueOnGap: true, onError: static function (FastBatchException $notice) use (&$notices): void {
            $notices[] = $notice;
        });
        for ($i = 1; $i <= 6; ++$i) {
            $fast->add($subject, $i === 4 ? str_repeat('x', 300) : 'm-' . $i)->await();
        }
        $pubAck = $fast->commit($subject, 'm-7')->await();

        self::assertSame(7, $pubAck->batchCount);
        self::assertCount(2, $notices);
        self::assertSame(10054, $notices[0]->getErrCode());
        self::assertSame(4, $notices[0]->batchSequence);
        self::assertNull($notices[1]->getErrCode());
        self::assertSame(5, $notices[1]->batchSequence);
        self::assertSame(6, $this->storedMessages($js, $stream));
    }

    /**
     * #330, case J: in gap mode `fail` the same message ends the batch at the message before it: the commit throws a
     * FastBatchException with count 3 and the 10054 as its previous, and the stream holds 3 messages. #326: settle()
     * then returns that PubAck with the same exception.
     */
    public function testAMessageOverMaxMsgSizeInFailModeEndsTheBatchWithThePubAck(): void
    {
        $js = $this->fastIngestServer();
        [$stream, $subject] = $this->stream($js, allowBatched: true, options: ['max_msg_size' => 200]);

        $fast = $js->fastPublisher();
        for ($i = 1; $i <= 6; ++$i) {
            $fast->add($subject, $i === 4 ? str_repeat('x', 300) : 'm-' . $i)->await();
        }

        $thrown = null;
        try {
            $fast->commit($subject, 'm-7')->await();
            self::fail('expected the batch to have ended');
        } catch (FastBatchException $e) {
            self::assertSame(3, $e->pubAck?->batchCount);
            $refused = $e->getPrevious();
            self::assertInstanceOf(FastBatchException::class, $refused);
            self::assertSame(10054, $refused->getErrCode());
            self::assertSame(4, $refused->batchSequence);
            $thrown = $e;
        }

        self::assertTrue($fast->isClosed());
        self::assertInstanceOf(FastBatchException::class, $thrown);

        // #326: settle() after that failure returns the same PubAck and exception, from what the publisher knows.
        $end = $fast->settle()->await();
        self::assertSame(3, $end->pubAck?->batchCount);
        self::assertInstanceOf(FastBatchException::class, $end->failure);
        self::assertSame($thrown->getMessage(), $end->failure->getMessage());
        $refused = $end->failure->getPrevious();
        self::assertInstanceOf(FastBatchException::class, $refused);
        self::assertSame(10054, $refused->getErrCode());
        self::assertSame(3, $this->storedMessages($js, $stream));
    }

    /**
     * A server that predates fast ingest (the 2.12 fixture) stores the first message as a plain publish: the first
     * add() fails as unsupported, and the stream holds that one message. The second e2e stage leaves it out.
     */
    public function testAServerBefore214StoresTheFirstMessageAsAPlainPublish(): void
    {
        $js = $this->client()->jetStream();
        $apiLevel = $js->accountInfo()->await()->apiLevel;
        if ($apiLevel !== null && $apiLevel >= self::FAST_INGEST_API_LEVEL) {
            self::markTestSkipped(sprintf('Needs a server older than 2.14; the server reports API level %d.', $apiLevel));
        }

        [$stream, $subject] = $this->stream($js, allowBatched: false);

        $fast = $js->fastPublisher();
        try {
            $fast->add($subject, 'm-1')->await();
            self::fail('expected UnsupportedFeatureException');
        } catch (UnsupportedFeatureException $e) {
            self::assertSame('allow_batched', $e->feature);
            self::assertSame('2.14', $e->requiredVersion);
            self::assertStringContainsString(sprintf('plain publish (stream "%s", seq 1)', $stream), $e->getMessage());
        }

        self::assertTrue($fast->isClosed());
        self::assertSame(1, $this->storedMessages($js, $stream));

        // A stream that asks for allow_batched is refused on such a server, as every version-gated field is (#266). A
        // default 2.10 or a non-strict 2.11 server has created it without the field by then: tearDown() deletes it
        // whatever the create does.
        $this->streams[] = $stream . 'B';
        try {
            $js->createStream($stream . 'B', ['it.' . strtolower($stream) . '.batched'], ['allow_batched' => true])->await();
            self::fail('expected UnsupportedFeatureException for allow_batched');
        } catch (UnsupportedFeatureException $e) {
            self::assertSame('allow_batched', $e->feature);
            self::assertSame('2.14', $e->requiredVersion);
        }
    }

    /** @return iterable<string, array{string, string}> */
    public static function fastUploads(): iterable
    {
        yield 'putFast(), 0 chunks' => ['putFast', ''];
        yield 'putFast(), 1 chunk' => ['putFast', 'abc'];
        yield 'putFast(), 8 chunks' => ['putFast', str_repeat('0123456789', 3)];
        yield 'putStreamFast(), 0 chunks' => ['putStreamFast', ''];
        yield 'putStreamFast(), 1 chunk' => ['putStreamFast', 'abcd'];
        yield 'putStreamFast(), 8 chunks' => ['putStreamFast', str_repeat('0123456789', 3)];
    }

    /**
     * #327: a fast upload into a bucket created with `ObjectStoreConfig(allowBatched: true)` (chunk size 4) stores
     * the object's chunks and its meta, and get() reads it back.
     */
    #[DataProvider('fastUploads')]
    public function testAFastUploadIsReadBack(string $method, string $data): void
    {
        $js = $this->fastIngestServer();
        $bucket = $this->bucket($js, allowBatched: true);

        $stored = $this->uploadFast($bucket, $method, 'logo.txt', $data);

        $chunks = intdiv(strlen($data) + 3, 4);
        self::assertSame($chunks, $stored->chunks);
        self::assertSame($data, $bucket->get('logo.txt')->await()?->data);
        self::assertSame($chunks + 1, $this->storedMessages($js, $bucket->streamName()), 'the chunks and the meta');
    }

    /**
     * #327: a fast overwrite of a 3-chunk object with a 5-chunk one leaves only the new chunks and the new meta.
     */
    public function testAFastOverwriteLeavesOnlyTheNewChunks(): void
    {
        $js = $this->fastIngestServer();
        $bucket = $this->bucket($js, allowBatched: true);

        $bucket->putFast('logo.txt', 'abcdefghij')->await();
        self::assertSame(4, $this->storedMessages($js, $bucket->streamName()));

        $bucket->putFast('logo.txt', str_repeat('xyz', 6))->await();

        self::assertSame(str_repeat('xyz', 6), $bucket->get('logo.txt')->await()?->data);
        self::assertSame(6, $this->storedMessages($js, $bucket->streamName()), 'the 5 new chunks and the meta');
    }

    /**
     * #327: a putStreamFast() whose producer throws after three blocks leaves the bucket as it was: the batch is
     * settled and its chunks are purged, and the object stored before still reads back.
     */
    public function testAStreamedFastUploadWhoseProducerThrowsLeavesNothing(): void
    {
        $js = $this->fastIngestServer();
        $bucket = $this->bucket($js, allowBatched: true);
        $bucket->putFast('kept.txt', 'abcdefghij')->await();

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

        self::assertSame(4, $this->storedMessages($js, $bucket->streamName()), 'only kept.txt: 3 chunks and its meta');
        self::assertNull($bucket->info('logo.txt')->await());
        self::assertSame('abcdefghij', $bucket->get('kept.txt')->await()?->data);
    }

    /**
     * #327: a bucket created without the flag refuses the batch with 10205; the upload names the bucket, and nothing
     * is stored.
     */
    public function testAFastUploadToABucketWithoutTheFlagIsRefusedAndStoresNothing(): void
    {
        $js = $this->fastIngestServer();
        $bucket = $this->bucket($js, allowBatched: false);

        try {
            $bucket->putFast('logo.txt', 'abcdefghij')->await();
            self::fail('expected the server to refuse the batch');
        } catch (JetStreamException $e) {
            self::assertSame(10205, $e->getErrCode());
            self::assertSame(400, $e->getCode());
            self::assertStringContainsString(sprintf('Object Store bucket "%s"', substr($bucket->streamName(), 4)), $e->getMessage());
        }

        self::assertSame(0, $this->storedMessages($js, $bucket->streamName()));
    }

    /**
     * #327: enableFastIngest() sets `allow_batched` on a bucket created without it, after which a fast upload reads
     * back.
     */
    public function testEnableFastIngestOnAnExistingBucketAllowsAFastUpload(): void
    {
        $js = $this->fastIngestServer();
        $bucket = $this->bucket($js, allowBatched: false);

        $stream = $bucket->enableFastIngest()->await();

        $config = $stream->raw['config'] ?? null;
        self::assertIsArray($config);
        self::assertTrue($config['allow_batched'] ?? false);
        $bucket->putFast('logo.txt', 'abcdefghij')->await();
        self::assertSame('abcdefghij', $bucket->get('logo.txt')->await()?->data);
    }

    /**
     * #390: updateBucket() takes the whole config, `allow_batched` included. An update without it turns fast ingest off
     * on a bucket created with it, so a fast upload is then refused with 10205; an update with `allowBatched: true`
     * turns it back on, and a fast upload reads back.
     */
    public function testUpdateBucketWithoutAllowBatchedTurnsFastIngestOffAndWithItBackOn(): void
    {
        $js = $this->fastIngestServer();
        $bucket = $this->bucket($js, allowBatched: true);

        $bucket->updateBucket(new ObjectStoreConfig(ttlSeconds: 60))->await();

        $config = $js->getStream($bucket->streamName())->await()->raw['config'] ?? null;
        self::assertIsArray($config);
        self::assertFalse($config['allow_batched'] ?? false);
        self::assertSame(60_000_000_000, $config['max_age'] ?? null);
        try {
            $bucket->putFast('logo.txt', 'abcdefghij')->await();
            self::fail('expected the server to refuse the batch');
        } catch (JetStreamException $e) {
            self::assertSame(10205, $e->getErrCode(), $e->getMessage());
        }

        $bucket->updateBucket(new ObjectStoreConfig(ttlSeconds: 60, allowBatched: true))->await();

        $config = $js->getStream($bucket->streamName())->await()->raw['config'] ?? null;
        self::assertIsArray($config);
        self::assertTrue($config['allow_batched'] ?? false);
        $bucket->putFast('logo.txt', 'abcdefghij')->await();
        self::assertSame('abcdefghij', $bucket->get('logo.txt')->await()?->data);
    }

    /**
     * #327, on a server older than 2.14 (the 2.12 fixture): a fast upload throws UnsupportedFeatureException and its
     * first chunk, which the server stored as a plain publish, is purged; enableFastIngest() throws
     * UnsupportedFeatureException and leaves the stream without `allow_batched`. The second e2e stage leaves it out.
     */
    public function testAFastUploadOnAServerBefore214LeavesNoChunkAndEnableFastIngestIsRefused(): void
    {
        $js = $this->client()->jetStream();
        $apiLevel = $js->accountInfo()->await()->apiLevel;
        if ($apiLevel !== null && $apiLevel >= self::FAST_INGEST_API_LEVEL) {
            self::markTestSkipped(sprintf('Needs a server older than 2.14; the server reports API level %d.', $apiLevel));
        }

        $bucket = $this->bucket($js, allowBatched: false);

        try {
            $bucket->putFast('logo.txt', 'abcdefghij')->await();
            self::fail('expected UnsupportedFeatureException');
        } catch (UnsupportedFeatureException $e) {
            self::assertSame('allow_batched', $e->feature);
        }

        self::assertSame(0, $this->storedMessages($js, $bucket->streamName()), 'the chunk stored as a plain publish is purged');

        try {
            $bucket->enableFastIngest()->await();
            self::fail('expected UnsupportedFeatureException for allow_batched');
        } catch (UnsupportedFeatureException $e) {
            self::assertSame('allow_batched', $e->feature);
        }

        $config = $js->getStream($bucket->streamName())->await()->raw['config'] ?? [];
        self::assertIsArray($config);
        self::assertArrayNotHasKey('allow_batched', $config);
    }

    /**
     * An Object Store bucket of its own with 4-byte chunks, created with or without `allow_batched`; its stream is
     * registered for tearDown() before the create.
     */
    private function bucket(JetStreamContext $js, bool $allowBatched): ObjectStoreBucket
    {
        $bucket = new ObjectStoreBucket($this->client(), $js, 'itfi' . bin2hex(random_bytes(3)), 4);
        $this->streams[] = $bucket->streamName();
        $bucket->create(new ObjectStoreConfig(allowBatched: $allowBatched))->await();

        return $bucket;
    }

    private function uploadFast(ObjectStoreBucket $bucket, string $method, string $name, string $data): ObjectInfo
    {
        if ($method === 'putFast') {
            return $bucket->putFast($name, $data)->await();
        }

        $blocks = $data === '' ? [] : str_split($data, 3);

        return $bucket->putStreamFast($name, static function () use (&$blocks): ?string {
            return array_shift($blocks);
        })->await();
    }

    private function client(): NatsClient
    {
        $this->requireIntegrationEnabled();

        if ($this->client === null) {
            $this->client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()], requestTimeoutMs: 5_000));
            $this->client->connect()->await();
        }

        return $this->client;
    }

    /**
     * The JetStream context of a connected client, the test skipped unless the server is 2.14+: decided by the API
     * level `$JS.API.INFO` reports (ADR-44), not by the INFO version.
     */
    private function fastIngestServer(): JetStreamContext
    {
        $js = $this->client()->jetStream();
        $apiLevel = $js->accountInfo()->await()->apiLevel;
        if ($apiLevel === null || $apiLevel < self::FAST_INGEST_API_LEVEL) {
            self::markTestSkipped(sprintf(
                'Fast-ingest batch publish needs NATS server 2.14+ (API level %d); the server reports %s.',
                self::FAST_INGEST_API_LEVEL,
                $apiLevel === null ? 'no API level' : 'API level ' . $apiLevel,
            ));
        }

        return $js;
    }

    /**
     * A new stream on one subject, with or without `allow_batched`, and any more stream config in $options;
     * tearDown() deletes it.
     *
     * @param array<string,mixed> $options
     * @return array{string, string}
     */
    private function stream(JetStreamContext $js, bool $allowBatched, array $options = []): array
    {
        $stream = 'ITFI' . strtoupper(bin2hex(random_bytes(3)));
        $subject = 'it.' . strtolower($stream) . '.events';
        $js->createStream($stream, [$subject], ($allowBatched ? ['allow_batched' => true] : []) + $options)->await();
        $this->streams[] = $stream;

        return [$stream, $subject];
    }

    private function storedMessages(JetStreamContext $js, string $stream): int
    {
        $state = $js->getStream($stream)->await()->raw['state'] ?? null;

        return is_array($state) ? (int) ($state['messages'] ?? 0) : 0;
    }
}
