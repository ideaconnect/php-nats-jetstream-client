<?php

declare(strict_types=1);

namespace IDCT\NATS\JetStream\ObjectStore;

use Amp\Future;
use IDCT\NATS\Core\NatsClient;
use IDCT\NATS\Core\NatsHeaders;
use IDCT\NATS\Core\NatsMessage;
use IDCT\NATS\Exception\ConnectionException;
use IDCT\NATS\Exception\FastBatchException;
use IDCT\NATS\Exception\JetStreamException;
use IDCT\NATS\Exception\NatsException;
use IDCT\NATS\Exception\PermissionViolationException;
use IDCT\NATS\Exception\TimeoutException;
use IDCT\NATS\Exception\UnsupportedFeatureException;
use IDCT\NATS\JetStream\ApiErrCode;
use IDCT\NATS\JetStream\CreatesBucketStreams;
use IDCT\NATS\JetStream\DecodesApiErrors;
use IDCT\NATS\JetStream\FastPublisher;
use IDCT\NATS\JetStream\JetStreamApi;
use IDCT\NATS\JetStream\JetStreamContext;
use IDCT\NATS\JetStream\JetStreamRequest;
use IDCT\NATS\JetStream\Models\JsMessageMetadata;
use IDCT\NATS\JetStream\Models\PubAck;
use IDCT\NATS\JetStream\Models\StreamInfo;

use function Amp\async;
use function Amp\delay;

/**
 * Implements NATS JetStream Object Store bucket operations using the official on-wire layout
 * (meta subjects keyed by base64url(name), chunks under a per-object NUID subject, SHA-256 digest
 * in base64url, and rollup meta), so buckets interoperate with the `nats` CLI and other clients.
 */
final class ObjectStoreBucket
{
    use CreatesBucketStreams;
    use DecodesApiErrors;

    private const DEFAULT_CHUNK_SIZE = 131072; // 128 KiB

    /** Per-batch pull expiry in milliseconds for chunk downloads. */
    private const DOWNLOAD_BATCH_EXPIRES_MS = 10000;

    /**
     * The download consumer's `inactive_threshold` in nanoseconds (5 minutes): how long the server keeps it between
     * two pulls, while a batch is on the wire and the chunk callback handles it. The server's default, 5 s, ends a
     * download to a slow receiver with a 503 (#403).
     */
    private const DOWNLOAD_INACTIVE_THRESHOLD_NS = 300_000_000_000;

    /**
     * The server's err_code (JSConsumerInactiveThresholdExcess) for a consumer whose `inactive_threshold` is above the
     * stream's `consumer_limits.inactive_threshold`.
     *
     * @see https://github.com/nats-io/nats-server/blob/v2.15.4/server/errors.json#L1512-L1521
     */
    private const ERR_CODE_INACTIVE_THRESHOLD_EXCESS = 10153;

    /**
     * Default upload window: the number of chunk publishes put() and putStream() keep in flight at
     * once. Bounds outstanding PubAcks/memory while letting their round-trips overlap instead of
     * running strictly serially. Set per handle with the constructor's `$uploadWindow`.
     */
    public const DEFAULT_UPLOAD_WINDOW = 16;

    /** Largest accepted upload window (the constructor's `$uploadWindow`). */
    public const MAX_UPLOAD_WINDOW = 64;

    /** Max link hops followed when resolving an object link, to bound link cycles (#59). */
    private const MAX_LINK_HOPS = 8;

    /**
     * How many times one call writes a meta record that the server refuses with a wrong last sequence: an upload,
     * delete(), a link call and updateMeta(). A refusal with err_code 10071 means that another write of the name got
     * through, so a call can need as many attempts as there are writers at once (#422). err_code 10164 means that such
     * a write is still on its way to the replicas: see {@see META_WRITE_RETRY_DELAY_S}.
     */
    private const META_WRITE_ATTEMPTS = 10;

    /**
     * Base pause after a meta write refused with err_code 10164, in seconds, multiplied by the number of the attempt.
     * Until the other write is stored, the leader answers with the old record and refuses every write that expects a
     * revision, so attempts without a pause are used up before it is there (#422).
     */
    private const META_WRITE_RETRY_DELAY_S = 0.02;

    /**
     * How many times a download sends a pull that meets no responder (503) before the 503 reaches the caller. On a
     * cluster, the server of a consumer made a moment ago answers the create and announces the pull subject over two
     * route connections, so the client's server can pass the answer on before it knows who serves the pull (#436). The
     * count starts again after a pull that was served.
     */
    private const DOWNLOAD_PULL_ATTEMPTS = 10;

    /**
     * Base pause after a pull refused with 503, in seconds, multiplied by the number of the attempt: 1.35 s of pauses in
     * all. A lost packet between two servers holds the announcement back until TCP sends it again, and a route that was
     * cut was measured to be back after about 1.02 s (#436).
     */
    private const DOWNLOAD_PULL_RETRY_DELAY_S = 0.03;

    /**
     * Default idle-heartbeat (ns) requested by {@see watch()} so the missed-heartbeat watchdog arms
     * (#113 parity with {@see \IDCT\NATS\JetStream\KeyValue\KeyValueBucket::WATCH_IDLE_HEARTBEAT_NS}):
     * a silent or reaped watch consumer then surfaces a "not active" error instead of hanging forever,
     * indistinguishable from an idle bucket. Override via {@see ObjectStoreWatchOptions::$idleHeartbeat}.
     */
    public const WATCH_IDLE_HEARTBEAT_NS = 5_000_000_000;

    /**
     * Creates an Object Store bucket context bound to a client and bucket name.
     *
     * @param NatsClient $client Connected client used for chunk publish and metadata retrieval operations.
     * @param JetStreamContext $jetStream JetStream context used to manage backing object-store streams.
     * @param string $bucket Object Store bucket name used to build stream and metadata/chunk subject prefixes.
     * @param int $chunkSize Chunk size in bytes used when splitting object payloads before publishing chunk messages.
     * @param int $uploadWindow Number of chunk publishes put() and putStream() keep in flight: up to that many
     *                          chunks are published, then all their acknowledgements are awaited before the next
     *                          ones are published. 1 to {@see MAX_UPLOAD_WINDOW} (64), default
     *                          {@see DEFAULT_UPLOAD_WINDOW} (16); any other value is refused with a
     *                          JetStreamException. A deeper window pays at longer round trips. Memory: each chunk
     *                          in flight costs about 4.5 x chunkSize of PHP memory; with the default 128 KiB chunk
     *                          that measured about 9 MiB at 16 and 36 MiB at 64. For put() this comes on top of the
     *                          object itself, which put() holds whole.
     */
    public function __construct(
        private readonly NatsClient $client,
        private readonly JetStreamContext $jetStream,
        private readonly string $bucket,
        private readonly int $chunkSize = self::DEFAULT_CHUNK_SIZE,
        private readonly int $uploadWindow = self::DEFAULT_UPLOAD_WINDOW,
    ) {
        // A non-positive chunk size would make put()/putStream() loop forever (no chunk is ever full).
        if ($this->chunkSize <= 0) {
            throw new JetStreamException('Object Store chunk size must be a positive number of bytes');
        }

        if ($this->uploadWindow < 1 || $this->uploadWindow > self::MAX_UPLOAD_WINDOW) {
            throw new JetStreamException(sprintf(
                'Object Store upload window must be between 1 and %d chunks, got %d',
                self::MAX_UPLOAD_WINDOW,
                $this->uploadWindow,
            ));
        }
    }

    /**
     * Creates the underlying Object Store stream for this bucket (STREAM.CREATE). Accepts either a raw stream-config
     * array or a typed {@see ObjectStoreConfig} (#39: TTL / MaxBytes / Storage / Replicas / Placement /
     * compression). It never changes an existing bucket: one that exists with another config is refused with err_code
     * 10058 ("stream name already in use with a different configuration") and stays as it is. To change an existing
     * bucket's config, use {@see updateBucket()} or {@see createOrUpdateBucket()}, which build their config from the
     * same options.
     *
     * The config is the options over the Object Store defaults (`allow_direct`, `allow_rollup_hdrs` and
     * `discard: new`), which `$options` may override, with the bucket's chunk and meta subjects.
     *
     * A new bucket gets no description unless `$options` gives one, as in nats.go, so that nats.go's
     * `CreateObjectStore` accepts a bucket this client made. An existing bucket that differs only in its description is
     * accepted when `$options` has no description (no `description` key in an array, a null `description` in an
     * {@see ObjectStoreConfig}) (#394), whether another client or an earlier release of this one (which gave every
     * bucket the description "Object Store bucket <name>") made it: on err_code 10058, create() reads the bucket
     * (STREAM.INFO) and, when it has a description, sends the same STREAM.CREATE once more with that description and
     * nothing else changed. The server judges every other field again, so a bucket with another config is still
     * refused with 10058 and stays as it is. A description in `$options` must match the bucket's.
     *
     * @param array<string,mixed>|ObjectStoreConfig $options
     * @return Future<StreamInfo>
     */
    public function create(array|ObjectStoreConfig $options = []): Future
    {
        return $this->changeBucket(
            $options,
            fn(array $subjects, array $config): Future => $this->createBucketStream(
                $this->jetStream,
                $this->streamName(),
                $subjects,
                $config,
            ),
        );
    }

    /**
     * Changes the config of this existing bucket (nats.go `UpdateObjectStore()`, #390): builds the stream config from
     * `$options` exactly as {@see create()} does (the Object Store defaults and the bucket's chunk and meta subjects)
     * and sends it as STREAM.UPDATE. A bucket that does not exist is refused with err_code 10059 ("stream not
     * found"), and nothing is created.
     *
     * `$options` is the bucket's whole config, not a patch, as in nats.go: an option left out goes back to create()'s
     * default (no TTL, no size limit, no compression, no description, and no raw option such as `metadata`), so pass
     * every option the bucket should keep. A description left out clears the bucket's, the description "Object Store
     * bucket <name>" that an earlier release of this client gave every bucket included (#394). The server judges what
     * may change, and its refusal is its JetStreamException with its err_code; the bucket stays as it was. For example
     * another `storage` is refused with err_code 10052, and so is an update of a memory bucket that leaves `storage` out
     * (the default is file storage). A sealed bucket refuses every update with err_code 10052 and stays sealed.
     *
     * Fast ingest: on nats-server 2.14 and later, an update without `allowBatched: true` (or the option
     * `allow_batched`) turns fast-ingest batches off on a bucket that has them, and {@see putFast()} and
     * {@see putStreamFast()} are then refused with err_code 10205. Pass the flag in every update of such a bucket.
     *
     * @param array<string,mixed>|ObjectStoreConfig $options
     * @return Future<StreamInfo>
     */
    public function updateBucket(array|ObjectStoreConfig $options = []): Future
    {
        return $this->changeBucket(
            $options,
            fn(array $subjects, array $config): Future => $this->jetStream->updateStream(
                $this->streamName(),
                array_merge($config, ['subjects' => $subjects]),
            ),
        );
    }

    /**
     * Creates this bucket, or changes its config when it exists (nats.go `CreateOrUpdateObjectStore()`, #390): sends
     * the config {@see create()} builds from `$options` as STREAM.CREATE and, when the server answers err_code 10058
     * (the bucket exists with another config), the same config as STREAM.UPDATE
     * ({@see JetStreamContext::createOrUpdateStream()}). `$options` is the bucket's whole config, and an existing
     * bucket is changed by the rules of {@see updateBucket()}.
     *
     * @param array<string,mixed>|ObjectStoreConfig $options
     * @return Future<StreamInfo>
     */
    public function createOrUpdateBucket(array|ObjectStoreConfig $options = []): Future
    {
        return $this->changeBucket(
            $options,
            fn(array $subjects, array $config): Future => $this->jetStream->createOrUpdateStream(
                $this->streamName(),
                $subjects,
                $config,
            ),
        );
    }

    /**
     * Builds the bucket's stream config from `$options` and sends it with `$send`: a typed {@see ObjectStoreConfig}
     * resolved to its stream fields, over the Object Store defaults, and the bucket's chunk and meta subjects. Shared
     * by {@see create()}, {@see updateBucket()} and {@see createOrUpdateBucket()}, so that the three never send
     * different configs for the same options.
     *
     * @param array<string,mixed>|ObjectStoreConfig $options
     * @param \Closure(list<string>, array<string,mixed>): Future<StreamInfo> $send Sends the subjects and the rest of
     *        the config.
     * @return Future<StreamInfo>
     */
    private function changeBucket(array|ObjectStoreConfig $options, \Closure $send): Future
    {
        $resolved = $options instanceof ObjectStoreConfig ? $options->toStreamConfig() : $options;

        return async(function () use ($resolved, $send): StreamInfo {
            $defaults = [
                'allow_direct' => true,
                'allow_rollup_hdrs' => true,
                'discard' => 'new',
            ];

            return $send(
                [$this->chunkPrefix() . '>', $this->metaPrefix() . '>'],
                array_merge($defaults, $resolved),
            )->await();
        });
    }

    /**
     * Seals the bucket: makes it permanently read-only (no further writes/deletes). Irreversible.
     * Mirrors nats.go / nats.java `ObjectStore.Seal` (#38).
     *
     * @return Future<bool>
     */
    public function seal(): Future
    {
        return async(function (): bool {
            $info = $this->jetStream->getStream($this->streamName())->await();
            /** @var array<string,mixed> $config */
            $config = is_array($info->raw['config'] ?? null) ? $info->raw['config'] : [];

            // Empty JSON objects in the fetched config (e.g. consumer_limits {}) decode to PHP [] and
            // would re-encode as a JSON array the server rejects. Drop empty-array fields - the server
            // re-applies their defaults - while preserving scalar/non-empty config (max_bytes, etc.).
            $config = array_filter($config, static fn($value): bool => $value !== []);
            $config['sealed'] = true;

            $this->jetStream->updateStream($this->streamName(), $config)->await();

            return true;
        });
    }

    /**
     * Allows fast-ingest batches (`allow_batched`, NATS 2.14+) on an existing bucket, which {@see putFast()} and
     * {@see putStreamFast()} need: a read-modify-write of the stream config, as {@see seal()} does. For a new bucket,
     * create() takes the flag ({@see ObjectStoreConfig::$allowBatched}, or the option `allow_batched`); on an existing
     * one the server refuses create() with a different config (err_code 10058). The other way for an existing bucket is
     * {@see updateBucket()} with `allowBatched: true`, which sends the bucket's whole config.
     *
     * A server before 2.14 does not know the field: this throws an {@see UnsupportedFeatureException} and the stream
     * is left as it was.
     *
     * @return Future<StreamInfo>
     */
    public function enableFastIngest(): Future
    {
        return async(function (): StreamInfo {
            $info = $this->jetStream->getStream($this->streamName())->await();
            /** @var array<string,mixed> $config */
            $config = is_array($info->raw['config'] ?? null) ? $info->raw['config'] : [];

            // The same filter of empty values as seal(): an empty JSON object decodes to [] and would go back as a
            // JSON array the server rejects.
            $config = array_filter($config, static fn($value): bool => $value !== []);
            $config['allow_batched'] = true;

            return $this->jetStream->updateStream($this->streamName(), $config)->await();
        });
    }

    /**
     * Creates a link object pointing at another object (by name) in this or another bucket. Mirrors
     * nats.go / nats.java `ObjectStore.AddLink` (#48). The link stores no content; get() and
     * getToCallback() follow it to the target (#59). It has a NUID of its own, without which nats.go
     * refuses to read or delete it (#406).
     *
     * The name of a live object is refused, also one that is stored while this call runs (#424).
     *
     * The target is read from the leader of its bucket (`STREAM.MSG.GET`), so that no link is made to an object that
     * was just deleted or renamed away, and one that was just stored is found (#434). A user who may not publish to
     * that subject, or whose account does not import it, reads it with Direct Get, as {@see info()} does.
     *
     * @return Future<ObjectInfo>
     */
    public function addLink(string $name, string $targetName, ?string $targetBucket = null): Future
    {
        return async(function () use ($name, $targetName, $targetBucket): ObjectInfo {
            $this->assertValidName($name);

            // nats.go AddLink guards: overwriting a LIVE object with a link would make its content
            // unreachable in one call while orphaning its chunks (no purge runs on this path), and
            // a link to a deleted target or to another link dangles by construction.
            $revision = $this->assertNameFreeForLink($name);

            $targetSource = ($targetBucket === null || $targetBucket === $this->bucket)
                ? $this
                : $this->jetStream->objectStore($targetBucket);
            $target = $targetSource->readAtLeader($targetName);
            if ($target === null || $target->deleted) {
                throw new JetStreamException(sprintf(
                    'Cannot link to "%s": the target object does not exist or is deleted',
                    $targetName,
                ));
            }
            if ($target->isLink()) {
                throw new JetStreamException(sprintf(
                    'Cannot link to "%s": the target is itself a link (links to links are not allowed)',
                    $targetName,
                ));
            }

            $info = $this->linkMeta($name, ['bucket' => $targetBucket ?? $this->bucket, 'name' => $targetName]);
            $this->publishLinkMeta($name, $info, $revision);

            return ObjectInfo::fromArray($this->bucket, $info);
        });
    }

    /**
     * Rejects creating a link under the name of a LIVE object: the rollup meta publish would silently
     * replace its metadata, stranding its chunks forever. The name is free with no record at all, with
     * an existing link (re-pointing an alias: a link stores no chunks, nothing is orphaned) and with a
     * deleted record (#406): ADR-20 allows that, and nats.java and nats.js do it. nats.go's AddLink
     * still refuses the name of a deleted object. The lookup does NOT swallow errors: a transient
     * lookup failure read as "name free" would let the publish overwrite a live object anyway - the
     * exact loss this guard exists to prevent - so only a 404 for the record (not for the stream)
     * means free.
     *
     * @return int the sequence of the last message of the name, 0 when there is none, which the link's write expects
     *         (#424)
     */
    private function assertNameFreeForLink(string $name): int
    {
        // fetchInfo(swallowErrors: false) maps a 404 for the record to null and PROPAGATES everything
        // else (a transient 503 must fail the addLink, not read as "name free").
        $existing = $this->fetchInfo($name, false, $revision);

        if ($existing !== null && !$existing->deleted && !$existing->isLink()) {
            throw new JetStreamException(sprintf(
                'Cannot create link "%s": an object record with that name already exists',
                $name,
            ));
        }

        // Never null here: this lookup does not swallow errors.
        return (int) $revision;
    }

    /**
     * Creates a link object pointing at a whole bucket. Mirrors nats.go / nats.java
     * `ObjectStore.AddBucketLink` (#48). The name of a live object is refused, also one that is stored while this call
     * runs (#424).
     *
     * @return Future<ObjectInfo>
     */
    public function addBucketLink(string $name, string $targetBucket): Future
    {
        return async(function () use ($name, $targetBucket): ObjectInfo {
            $this->assertValidName($name);
            $revision = $this->assertNameFreeForLink($name);

            $info = $this->linkMeta($name, ['bucket' => $targetBucket]);
            $this->publishLinkMeta($name, $info, $revision);

            return ObjectInfo::fromArray($this->bucket, $info);
        });
    }

    /**
     * Builds a link meta record (no content; carries options.link).
     *
     * @param array{bucket:string,name?:string} $link
     * @return array<string,mixed>
     */
    private function linkMeta(string $name, array $link): array
    {
        return [
            'name' => $name,
            'bucket' => $this->bucket,
            // Its own, never the target's: delete() and put() purge the chunks of the NUID in the record.
            'nuid' => $this->nuid(),
            'size' => 0,
            'chunks' => 0,
            'digest' => '',
            'mtime' => gmdate('Y-m-d\TH:i:s\Z'),
            'deleted' => false,
            'options' => ['link' => $link],
            'metadata' => [],
        ];
    }

    /**
     * Builds a live (non-deleted) object meta record with this bucket's chunk-size option and a fresh
     * mtime, for an upload. The caller supplies the fields that vary per operation; put(), putFast() and the two
     * streaming uploads differ only in where those come from. Add 'description' to the returned record afterwards
     * when present.
     *
     * @param array<string,mixed> $metadata
     * @return array<string,mixed>
     */
    private function objectMeta(string $name, string $nuid, int $size, int $chunks, string $digest, array $metadata): array
    {
        return [
            'name' => $name,
            'bucket' => $this->bucket,
            'nuid' => $nuid,
            'size' => $size,
            'chunks' => $chunks,
            'digest' => $digest,
            'mtime' => gmdate('Y-m-d\TH:i:s\Z'),
            'deleted' => false,
            'options' => ['max_chunk_size' => $this->chunkSize],
            'metadata' => $metadata,
        ];
    }

    /**
     * Builds a deleted-object tombstone meta record (empty content, deleted=true) - published by both
     * delete() and rename()'s old-name tombstone, which were byte-identical hand-built copies.
     * It never carries options.link, also for a link: releases up to 2.51.7 follow a link before they
     * look at `deleted`, so they would go on reading the target (#406).
     *
     * @return array<string,mixed>
     */
    private function tombstoneMeta(string $name): array
    {
        return [
            'name' => $name,
            'bucket' => $this->bucket,
            'nuid' => '',
            'size' => 0,
            'chunks' => 0,
            'digest' => '',
            'mtime' => gmdate('Y-m-d\TH:i:s\Z'),
            'deleted' => true,
            'options' => ['max_chunk_size' => $this->chunkSize],
            'metadata' => [],
        ];
    }

    /**
     * Deletes the underlying Object Store stream.
     *
     * @return Future<bool>
     */
    public function deleteBucket(): Future
    {
        return $this->jetStream->deleteStream($this->streamName());
    }

    /**
     * Stores an object payload and publishes metadata, purging any previous revision's chunks.
     *
     * The last writer of a name wins, also when others write it while the upload runs: the meta is written over the
     * revision the upload read, and when the server refuses that, over the newer one, and the chunks of the record it
     * replaced are purged (#424). A record that another client renamed in between keeps its chunks. On a replicated
     * bucket the pauses between those writes can add up to 0.9 s. Chunks of a replaced record can be left behind when
     * a lookup of the name failed, or when nine writes were refused: the tenth expects no revision and purges nothing.
     *
     * @param array<string,string> $metadata
     * @param string|null $description Optional human-readable object description (#58).
     * @return Future<ObjectInfo>
     */
    public function put(string $name, string $data, array $metadata = [], ?string $description = null): Future
    {
        return async(function () use ($name, $data, $metadata, $description): ObjectInfo {
            $this->assertValidName($name);

            // Run the previous-revision lookup concurrently with the upload below: it is only needed
            // to purge the old chunks afterwards, so awaiting it here would add a serial round-trip.
            $previousFuture = $this->lookupExisting($name);

            $nuid = $this->nuid();
            $chunkSubject = $this->chunkSubjectForNuid($nuid);
            $totalSize = strlen($data);
            $chunks = 0;
            /** @var list<Future<\IDCT\NATS\JetStream\Models\PubAck>> $pending */
            $pending = [];

            try {
                /** @var list<int> $ackSequences */
                $ackSequences = [];

                if ($totalSize === 0) {
                    // An empty object stores no chunks (matches the official Object Store layout, where a
                    // 0-byte object has chunks=0). Previously it published one empty chunk and set chunks=1.
                    $chunks = 0;
                } elseif ($totalSize <= $this->chunkSize) {
                    $this->jetStream->publish($chunkSubject, $data)->await();
                    $chunks = 1;
                } else {
                    // Pipeline chunk publishes in bounded in-flight windows instead of one full PubAck
                    // round-trip per chunk. The PUB frames are written to the single connection in chunk
                    // order, but publish() RETRIES a 503 after a delay (ADR-21) - so a retried chunk can
                    // land AFTER later chunks that were accepted first. The acked stream sequences are
                    // therefore verified below: reassembly is in stream order, and a permuted upload
                    // would produce a corrupted object that put() reports as success.
                    $offset = 0;
                    while ($offset < $totalSize) {
                        $chunk = substr($data, $offset, $this->chunkSize);
                        $pending[] = $this->jetStream->publish($chunkSubject, $chunk);
                        $offset += strlen($chunk);
                        $chunks++;

                        if (count($pending) >= $this->uploadWindow) {
                            $this->collectAckSequences($pending, $ackSequences);
                            $pending = [];
                        }
                    }

                    if ($pending !== []) {
                        $this->collectAckSequences($pending, $ackSequences);
                        $pending = [];
                    }

                    $this->assertUploadOrderPreserved($ackSequences, $name);
                }

                // The lookup must have read the stream before the new meta is written: a lookup that
                // reaches the server after the meta reads the new revision, and the previous
                // revision's chunks are never purged (#325).
                $lookup = $previousFuture->await();

                $info = $this->objectMeta($name, $nuid, $totalSize, $chunks, $this->digestOf($data), $metadata);
                if ($description !== null && $description !== '') {
                    $info['description'] = $description;
                }
            } catch (\Throwable $uploadError) {
                $this->abandonPartialUpload($nuid, $pending);

                throw $uploadError;
            }

            $previous = $this->publishMetaOrAbandon($name, $info, $nuid, $lookup);

            // Best-effort cleanup of the previous revision's chunks (rollup keeps only the latest
            // meta, but chunk subjects are NUID-specific and must be purged explicitly).
            if ($previous !== null && $previous->nuid !== '' && $previous->nuid !== $nuid) {
                $this->purgeChunks($previous->nuid);
            }

            return ObjectInfo::fromArray($this->bucket, $info);
        });
    }

    /**
     * Stores an object by pulling its bytes from a producer callback, so the whole payload need not
     * be held in memory at once (the streaming counterpart to getToCallback()). The producer returns
     * successive data blocks of any size and null when the object is complete; the bytes are
     * re-chunked to chunkSize, published in bounded in-flight windows, and the SHA-256 digest is
     * computed incrementally. The window is the handle's upload window (the constructor's
     * `$uploadWindow`, default 16): up to that many chunks are published, then all their
     * acknowledgements are awaited before the next ones are published. Memory: each chunk in flight
     * costs about 4.5 x chunkSize of PHP memory; with the default 128 KiB chunk that measured about
     * 9 MiB at window 16 and 36 MiB at window 64.
     *
     * Others who write the name while the upload runs are handled as in {@see put()}: the last writer wins (#424).
     *
     * @param callable(): ?string $producer Returns the next data block, or null at end of stream.
     * @param array<string,string> $metadata
     * @return Future<ObjectInfo>
     */
    public function putStream(string $name, callable $producer, array $metadata = []): Future
    {
        return async(function () use ($name, $producer, $metadata): ObjectInfo {
            $this->assertValidName($name);

            // Run the previous-revision lookup concurrently with the upload (only needed for purge).
            $previousFuture = $this->lookupExisting($name);

            $nuid = $this->nuid();
            $chunkSubject = $this->chunkSubjectForNuid($nuid);
            $hashContext = hash_init('sha256');
            $totalSize = 0;
            $chunks = 0;
            $buffer = '';
            /** @var list<Future<\IDCT\NATS\JetStream\Models\PubAck>> $pending */
            $pending = [];

            try {
                /** @var list<int> $ackSequences */
                $ackSequences = [];

                $publishChunk = function (string $chunk) use (&$pending, &$chunks, &$ackSequences, $chunkSubject): void {
                    $pending[] = $this->jetStream->publish($chunkSubject, $chunk);
                    ++$chunks;

                    if (count($pending) >= $this->uploadWindow) {
                        $this->collectAckSequences($pending, $ackSequences);
                        $pending = [];
                    }
                };

                while (true) {
                    $block = $producer();
                    if ($block === null) {
                        break;
                    }

                    if ($block === '') {
                        continue;
                    }

                    hash_update($hashContext, $block);
                    $totalSize += strlen($block);
                    $buffer .= $block;

                    // Emit whole chunks by advancing an offset, then drop the consumed prefix ONCE per
                    // producer block. Recopying the shrinking tail per chunk (substr after each publish)
                    // would be O(n^2) for a block much larger than chunkSize.
                    if (strlen($buffer) >= $this->chunkSize) {
                        $offset = 0;
                        while (strlen($buffer) - $offset >= $this->chunkSize) {
                            $publishChunk(substr($buffer, $offset, $this->chunkSize));
                            $offset += $this->chunkSize;
                        }

                        $buffer = substr($buffer, $offset);
                    }
                }

                if ($buffer !== '') {
                    $publishChunk($buffer);
                }

                if ($pending !== []) {
                    $this->collectAckSequences($pending, $ackSequences);
                    $pending = [];
                }

                // The 503-retry inside publish() can permute pipelined chunk order (see put()).
                $this->assertUploadOrderPreserved($ackSequences, $name);

                // Read before the meta is written, as in put() (#325).
                $lookup = $previousFuture->await();

                $info = $this->objectMeta($name, $nuid, $totalSize, $chunks, $this->finalizeDigest($hashContext), $metadata);
            } catch (\Throwable $uploadError) {
                $this->abandonPartialUpload($nuid, $pending);

                throw $uploadError;
            }

            $previous = $this->publishMetaOrAbandon($name, $info, $nuid, $lookup);

            if ($previous !== null && $previous->nuid !== '' && $previous->nuid !== $nuid) {
                $this->purgeChunks($previous->nuid);
            }

            return ObjectInfo::fromArray($this->bucket, $info);
        });
    }

    /**
     * Stores an object as put() does, but uploads its chunks as one fast-ingest batch (ADR-50, NATS server 2.14+):
     * every chunk but the last is added to the batch and the last one commits it, so the chunks are not acknowledged
     * one by one. The batch's flow control sets the pace, so the handle's upload window does not apply. It pays for
     * large objects, more so at longer round trips; a small object takes one round trip longer than put().
     *
     * The bucket must allow fast-ingest batches: create it with {@see ObjectStoreConfig::$allowBatched} (or the option
     * `allow_batched`), or call {@see enableFastIngest()} on an existing one. Gap mode is always `fail`: the first
     * lost or refused chunk ends the batch, and the upload fails. An empty object sends no batch, only the meta.
     * Notices that do not end the batch (a control reply that is not JSON, one of an unknown type) go to the client's
     * error listener. The three settings take the names, defaults and ranges of
     * {@see JetStreamContext::fastPublisher()}; one out of range fails the upload with a JetStreamException before
     * anything is sent.
     *
     * A failed upload ends the batch with {@see FastPublisher::settle()}, then purges the chunks stored under the new
     * NUID, and throws the upload's own error:
     * - a bucket without `allow_batched`: a JetStreamException (code 400, err_code 10205) that names the bucket and
     *   the ways to set the flag, with the server's error as its previous; nothing was stored;
     * - a server before 2.14: an {@see UnsupportedFeatureException}; the server stored the first chunk as a plain
     *   publish, and the purge removes it;
     * - a server that does not answer: the commit's wait and settle()'s each take up to the ack timeout, so the
     *   upload throws after up to twice the ack timeout. When the purge cannot reach the server either, the chunks
     *   it stored stay, with no meta naming them.
     *
     * The meta step is put()'s: the last writer of the name wins (#424), a meta whose outcome is unknown (a
     * TimeoutException, a ConnectionException) purges nothing and is rethrown, and any other failure purges the new
     * chunks.
     *
     * @param array<string,string> $metadata
     * @param string|null $description Optional human-readable object description (#58).
     * @param int $flow Ask the server for at most one flow ack every this many messages (1..65535).
     * @param int $maxOutstandingAcks Flow acks that may be outstanding before add() waits (1..3; ADR-50 allows no more).
     * @param int|null $ackTimeoutMs How long one call waits for the server in all; null = the request timeout.
     * @return Future<ObjectInfo>
     */
    public function putFast(
        string $name,
        string $data,
        array $metadata = [],
        ?string $description = null,
        int $flow = FastPublisher::DEFAULT_FLOW,
        int $maxOutstandingAcks = FastPublisher::DEFAULT_MAX_OUTSTANDING_ACKS,
        ?int $ackTimeoutMs = null,
    ): Future {
        return async(function () use ($name, $data, $metadata, $description, $flow, $maxOutstandingAcks, $ackTimeoutMs): ObjectInfo {
            $this->assertValidName($name);

            // Constructed first: its constructor checks the settings' ranges, so a bad one sends nothing.
            $fast = $this->fastUploadPublisher($flow, $maxOutstandingAcks, $ackTimeoutMs);

            // Run the previous-revision lookup concurrently with the upload, as put() does.
            $previousFuture = $this->lookupExisting($name);

            $nuid = $this->nuid();
            $chunkSubject = $this->chunkSubjectForNuid($nuid);
            $totalSize = strlen($data);
            $chunks = 0;

            try {
                $offset = 0;
                while ($offset < $totalSize) {
                    // substr(), not str_split(): one chunk at a time, never a second copy of the object.
                    $chunk = substr($data, $offset, $this->chunkSize);
                    $offset += strlen($chunk);
                    ++$chunks;

                    if ($offset < $totalSize) {
                        $fast->add($chunkSubject, $chunk)->await();
                    } else {
                        // No count check here: commit() returns a PubAck only when its count is the commit's batch
                        // sequence, $chunks, and throws otherwise (FastPublisher::sendCommit()).
                        $fast->commit($chunkSubject, $chunk)->await();
                    }
                }

                // Read before the meta is written, as in put() (#325).
                $lookup = $previousFuture->await();

                $info = $this->objectMeta($name, $nuid, $totalSize, $chunks, $this->digestOf($data), $metadata);
                if ($description !== null && $description !== '') {
                    $info['description'] = $description;
                }
            } catch (\Throwable $uploadError) {
                $this->abandonFastUpload($fast, $nuid);

                throw $this->fastUploadError($uploadError);
            }

            $previous = $this->publishMetaOrAbandon($name, $info, $nuid, $lookup);

            if ($previous !== null && $previous->nuid !== '' && $previous->nuid !== $nuid) {
                $this->purgeChunks($previous->nuid);
            }

            return ObjectInfo::fromArray($this->bucket, $info);
        });
    }

    /**
     * Stores an object from a producer callback as putStream() does, but uploads its chunks as one fast-ingest batch
     * (ADR-50, NATS server 2.14+), as {@see putFast()} does: the bucket needs `allow_batched`, gap mode is always
     * `fail`, the handle's upload window does not apply, and a failed upload is settled and purged the same way. One
     * chunk is held back, so that the last chunk commits the batch: the upload holds the producer's block plus about
     * one chunk, not a window of chunks in flight. A producer that returns only empty blocks sends no batch.
     *
     * The server abandons a batch that has had no message for its batch timeout (10 s by default): a producer that
     * takes longer than that for one block fails the upload with err_code 10208. A producer that throws ends the batch
     * and its chunks are purged; its exception is what the upload throws. The last writer of the name wins, as in
     * {@see put()} (#424).
     *
     * @param callable(): ?string $producer Returns the next data block, or null at end of stream.
     * @param array<string,string> $metadata
     * @param int $flow Ask the server for at most one flow ack every this many messages (1..65535).
     * @param int $maxOutstandingAcks Flow acks that may be outstanding before add() waits (1..3; ADR-50 allows no more).
     * @param int|null $ackTimeoutMs How long one call waits for the server in all; null = the request timeout.
     * @return Future<ObjectInfo>
     */
    public function putStreamFast(
        string $name,
        callable $producer,
        array $metadata = [],
        int $flow = FastPublisher::DEFAULT_FLOW,
        int $maxOutstandingAcks = FastPublisher::DEFAULT_MAX_OUTSTANDING_ACKS,
        ?int $ackTimeoutMs = null,
    ): Future {
        return async(function () use ($name, $producer, $metadata, $flow, $maxOutstandingAcks, $ackTimeoutMs): ObjectInfo {
            $this->assertValidName($name);
            $fast = $this->fastUploadPublisher($flow, $maxOutstandingAcks, $ackTimeoutMs);

            $previousFuture = $this->lookupExisting($name);

            $nuid = $this->nuid();
            $chunkSubject = $this->chunkSubjectForNuid($nuid);
            $hashContext = hash_init('sha256');
            $totalSize = 0;
            $chunks = 0;
            $buffer = '';
            $held = null;

            try {
                // Each chunk is held until the next one exists, so that the last one is the commit.
                $sendChunk = static function (string $chunk) use (&$held, &$chunks, $fast, $chunkSubject): void {
                    if ($held !== null) {
                        $fast->add($chunkSubject, $held)->await();
                    }

                    $held = $chunk;
                    ++$chunks;
                };

                while (true) {
                    $block = $producer();
                    if ($block === null) {
                        break;
                    }

                    if ($block === '') {
                        continue;
                    }

                    hash_update($hashContext, $block);
                    $totalSize += strlen($block);
                    $buffer .= $block;

                    // Whole chunks by an offset, then drop the consumed prefix once per block, as putStream() does.
                    if (strlen($buffer) >= $this->chunkSize) {
                        $offset = 0;
                        while (strlen($buffer) - $offset >= $this->chunkSize) {
                            $sendChunk(substr($buffer, $offset, $this->chunkSize));
                            $offset += $this->chunkSize;
                        }

                        $buffer = substr($buffer, $offset);
                    }
                }

                if ($buffer !== '') {
                    $sendChunk($buffer);
                }

                if ($held !== null) {
                    // commit() checks the count, as in putFast().
                    $fast->commit($chunkSubject, $held)->await();
                }

                $lookup = $previousFuture->await();

                $info = $this->objectMeta($name, $nuid, $totalSize, $chunks, $this->finalizeDigest($hashContext), $metadata);
            } catch (\Throwable $uploadError) {
                $this->abandonFastUpload($fast, $nuid);

                throw $this->fastUploadError($uploadError);
            }

            $previous = $this->publishMetaOrAbandon($name, $info, $nuid, $lookup);

            if ($previous !== null && $previous->nuid !== '' && $previous->nuid !== $nuid) {
                $this->purgeChunks($previous->nuid);
            }

            return ObjectInfo::fromArray($this->bucket, $info);
        });
    }

    /**
     * Retrieves object metadata and payload.
     *
     * The record is read as in {@see info()}, so on a replicated bucket a get() right after a put() can return null,
     * and right after an overwrite or a delete() it can fail with "Incomplete object download": it found the older
     * record, whose chunks are purged already (#429).
     *
     * @return Future<ObjectData|null>
     */
    public function get(string $name): Future
    {
        return $this->getInternal($name, 0);
    }

    /**
     * Reads an object, transparently following an object link to its target (in this or another
     * bucket), bounded against link cycles. Mirrors nats.go / nats.java link-aware `Get` (#59).
     *
     * @return Future<ObjectData|null>
     */
    private function getInternal(string $name, int $depth): Future
    {
        return async(function () use ($name, $depth): ?ObjectData {
            if ($depth > self::MAX_LINK_HOPS) {
                throw new JetStreamException('Too many Object Store link hops resolving "' . $name . '"');
            }

            $info = $this->info($name)->await();
            if ($info === null || $info->deleted) {
                // A deleted (tombstoned) object has no content; reading it returns null, consistent
                // with a missing object and with the official client's not-found semantics. The
                // tombstone metadata remains observable via info(). Asked before isLink(): nats.go's
                // marker of a deleted link keeps options.link (#406).
                return null;
            }

            if ($info->isLink()) {
                $target = $this->linkTargetBucket($info, $name);

                return $target->getInternal((string) ($info->link['name'] ?? ''), $depth + 1)->await();
            }

            $assembled = '';
            $actualDigest = $this->streamChunks($info, static function (string $chunk) use (&$assembled): void {
                $assembled .= $chunk;
            });

            $this->verifyDigest($info, $actualDigest);

            return new ObjectData($info, $assembled);
        });
    }

    /**
     * Resolves the bucket holding a link's target object, rejecting bucket links (which have no object
     * content to read).
     */
    private function linkTargetBucket(ObjectInfo $info, string $name): self
    {
        if (!isset($info->link['name']) || $info->link['name'] === '') {
            throw new JetStreamException('Cannot get() the bucket link "' . $name . '": it points to a bucket, not an object');
        }

        $targetBucket = $info->link['bucket'] ?? $this->bucket;

        return $targetBucket === $this->bucket ? $this : $this->jetStream->objectStore($targetBucket);
    }

    /**
     * Streams object payload to a callback chunk-by-chunk without buffering the whole object.
     *
     * The callback is invoked once per stored chunk as it is downloaded, so large objects do not
     * have to be held in memory. The content digest is computed incrementally and verified after
     * the final chunk.
     *
     * The chunks are pulled in batches of at most 64, sized to the link, and the callback has 5 minutes for each
     * batch, counted from the request for it, so the transfer counts too. A lower `consumer_limits.inactive_threshold`
     * on the bucket's stream is the limit instead. After that the download fails with code 503.
     *
     * @param callable(string):void $chunkHandler
     * @return Future<ObjectInfo|null>
     */
    public function getToCallback(string $name, callable $chunkHandler): Future
    {
        return $this->getToCallbackInternal($name, $chunkHandler, 0);
    }

    /**
     * Streaming counterpart to {@see getInternal()}: follows object links to the target, bounded
     * against cycles, then streams the target's chunks to the callback (#59).
     *
     * @param callable(string):void $chunkHandler
     * @return Future<ObjectInfo|null>
     */
    private function getToCallbackInternal(string $name, callable $chunkHandler, int $depth): Future
    {
        return async(function () use ($name, $chunkHandler, $depth): ?ObjectInfo {
            if ($depth > self::MAX_LINK_HOPS) {
                throw new JetStreamException('Too many Object Store link hops resolving "' . $name . '"');
            }

            $info = $this->info($name)->await();
            if ($info === null || $info->deleted) {
                // A deleted (tombstoned) object has no content to stream; return null (the callback is
                // not invoked), consistent with get() and a missing object. info() still reveals the
                // tombstone. Asked before isLink(), as in getInternal().
                return null;
            }

            if ($info->isLink()) {
                $target = $this->linkTargetBucket($info, $name);

                return $target->getToCallbackInternal((string) ($info->link['name'] ?? ''), $chunkHandler, $depth + 1)->await();
            }

            $actualDigest = $this->streamChunks($info, $chunkHandler);
            $this->verifyDigest($info, $actualDigest);

            return $info;
        });
    }

    /**
     * Downloads an object's chunks via a transient ephemeral consumer, forwarding each chunk to the
     * callback and computing the SHA-256 content digest incrementally. Returns the computed digest
     * string ("SHA-256=...") so callers can verify integrity without re-buffering the payload.
     *
     * Chunks are pulled in batches rather than one pull request per chunk, so large objects download in far fewer
     * round-trips. {@see DownloadBatchSize} sizes each batch by the speed of the one before it and caps it, so peak
     * memory stays bounded (the whole object is never held in memory). JetStream delivers chunks of a single filtered
     * consumer in stream order, preserving in-order assembly.
     *
     * @param callable(string):void $onChunk
     */
    private function streamChunks(ObjectInfo $info, callable $onChunk): string
    {
        $expected = $info->chunks;
        $hashContext = hash_init('sha256');

        // An empty object stores no chunks: there is nothing to pull and the digest is over zero
        // bytes. Pulling anyway would block until the batch expiry (no chunk ever arrives), so
        // short-circuit to the empty-content digest (in the same SHA-256=base64url format as below).
        if ($expected <= 0) {
            return $this->finalizeDigest($hashContext);
        }

        // Fast path for a single-chunk object (the common case for small objects): the lone chunk is
        // the only message on its NUID subject, so fetch it with one Direct Get instead of creating,
        // pulling from, and deleting a transient ephemeral consumer (4 round-trips -> 1).
        if ($expected === 1) {
            try {
                $message = $this->jetStream
                    ->directGetLastMessageForSubject($this->streamName(), $this->chunkSubjectForNuid($info->nuid))
                    ->await();

                hash_update($hashContext, $message->payload);
                $onChunk($message->payload);

                return $this->finalizeDigest($hashContext);
            } catch (JetStreamException $e) {
                if ($e->getCode() === 404) {
                    throw new JetStreamException('Incomplete object download: expected 1 chunks, received 0');
                }

                if ($e->getCode() !== 503) {
                    throw $e;
                }

                // Direct Get unavailable (allow_direct disabled / legacy stream): fall through to the
                // ephemeral-consumer path below. The await threw before hashing, so the digest is clean.
            }
        }

        $remaining = $expected;
        $received = 0;
        $lastSequence = 0;

        $consumerName = null;
        try {
            // A read-only download uses ack_policy=none: there is nothing to ack, and an explicit
            // policy risks ack_wait redelivery on a slow link re-hashing a chunk into a digest mismatch.
            $subject = $this->chunkSubjectForNuid($info->nuid);
            $options = ['deliver_policy' => 'all', 'ack_policy' => 'none'];

            try {
                $consumer = $this->jetStream->createEphemeralConsumer(
                    $this->streamName(),
                    $subject,
                    $options + ['inactive_threshold' => self::DOWNLOAD_INACTIVE_THRESHOLD_NS],
                )->await();
            } catch (JetStreamException $refused) {
                if ($refused->getErrCode() !== self::ERR_CODE_INACTIVE_THRESHOLD_EXCESS) {
                    throw $refused;
                }

                // The stream's limit is lower than ours: a consumer that names no threshold gets the limit.
                $consumer = $this->jetStream->createEphemeralConsumer($this->streamName(), $subject, $options)->await();
            }

            $consumerName = $consumer->name;
            $pullSize = DownloadBatchSize::first($info->size, $expected);
            $refusedPulls = 0;

            while ($remaining > 0) {
                $batch = min($pullSize, $remaining);
                $askedAt = hrtime(true);

                try {
                    $messages = $this->jetStream->fetchBatch(
                        $this->streamName(),
                        $consumerName,
                        $batch,
                        self::DOWNLOAD_BATCH_EXPIRES_MS,
                    )->await();
                } catch (JetStreamException $e) {
                    if ($e->getCode() === 408) {
                        // No further chunks available; the completeness check below catches a shortfall.
                        break;
                    }

                    // No responder for the pull: nothing was delivered, so the same pull can be sent again (#436).
                    if ($e->getCode() !== 503 || ++$refusedPulls >= self::DOWNLOAD_PULL_ATTEMPTS) {
                        throw $e;
                    }

                    delay(self::DOWNLOAD_PULL_RETRY_DELAY_S * $refusedPulls);

                    continue;
                }

                $refusedPulls = 0;

                // Taken before the chunks are handed over: how long the callback takes says nothing about the link.
                $pullSize = DownloadBatchSize::next($batch, (int) (hrtime(true) - $askedAt));

                foreach ($messages as $message) {
                    // A consumer whose server was killed can start again from an older position and send chunks a
                    // second time (#436): a chunk that is not past the last one is skipped.
                    $sequence = JsMessageMetadata::fromMessage($message)?->streamSequence;
                    if ($sequence !== null) {
                        if ($sequence <= $lastSequence) {
                            continue;
                        }

                        $lastSequence = $sequence;
                    }

                    hash_update($hashContext, $message->payload);
                    $onChunk($message->payload);
                    ++$received;
                }

                // Pull again for what has not arrived. A short batch does not end the download: the server can end a
                // pull early and lose nothing (409 Leadership Change), and the next pull brings the rest. Chunks still
                // on the wire when the pull's window ends are lost, though: the consumer does not send them again, and
                // the completeness check below reports them. The empty case surfaces as a 408 above and breaks the
                // loop.
                $remaining = $expected - $received;
            }
        } finally {
            if ($consumerName !== null && $consumerName !== '') {
                try {
                    $this->jetStream->deleteConsumer($this->streamName(), $consumerName)->await();
                } catch (\Throwable) {
                    // Best-effort ephemeral consumer cleanup: a lost reply or a closed connection (#367)
                    // must not turn a download that already received every chunk into a failure.
                }
            }
        }

        // Digest-independent completeness gate: a truncated download must fail even when the
        // metadata carries no digest to verify against (e.g. an object written by another client).
        // ($expected is > 0 here; the empty-object case returned early above.)
        if ($received < $expected) {
            throw new JetStreamException(sprintf(
                'Incomplete object download: expected %d chunks, received %d',
                $expected,
                $received,
            ));
        }

        return $this->finalizeDigest($hashContext);
    }

    /**
     * Verifies a downloaded object's computed digest against the digest recorded in its metadata.
     */
    private function verifyDigest(ObjectInfo $info, string $actualDigest): void
    {
        if ($info->digest === '') {
            return;
        }

        // Compare the decoded digest BYTES, not the encoded strings: the metadata digest may use
        // unpadded base64url (some non-Go clients) while we compute padded, so a plain string compare
        // would spuriously reject a byte-identical object. hash_equals is constant-time.
        $expected = $this->decodeDigest($info->digest);
        $actual = $this->decodeDigest($actualDigest);

        if ($expected === null || $actual === null || !hash_equals($expected, $actual)) {
            throw new JetStreamException(
                'Object digest mismatch: expected ' . $info->digest . ', got ' . $actualDigest,
            );
        }
    }

    /**
     * Decodes a "SHA-256=<base64url>" digest to its raw bytes, tolerating missing base64url padding.
     * Returns null when the value is not a recognizable SHA-256 digest.
     */
    private function decodeDigest(string $digest): ?string
    {
        $prefix = 'SHA-256=';
        if (!str_starts_with($digest, $prefix)) {
            return null;
        }

        $encoded = strtr(substr($digest, strlen($prefix)), '-_', '+/');
        $remainder = strlen($encoded) % 4;
        if ($remainder > 0) {
            $encoded .= str_repeat('=', 4 - $remainder);
        }

        $raw = base64_decode($encoded, true);

        return $raw === false ? null : $raw;
    }

    /**
     * Retrieves object metadata only.
     *
     * Returns null when the object has no record. A store whose stream does not exist (never created,
     * or deleted since this handle was made) fails with a {@see JetStreamException} with code 404 and
     * err_code {@see ApiErrCode::STREAM_NOT_FOUND} (#303).
     *
     * Any replica may answer (Direct Get), and it can be a moment behind the leader: on a replicated bucket, info()
     * right after an acknowledged put() or delete() can return null or the record from before it (#429).
     *
     * @return Future<ObjectInfo|null>
     */
    public function info(string $name): Future
    {
        return async(fn(): ?ObjectInfo => $this->readInfo($name));
    }

    /**
     * The read behind {@see info()}. When it returns an {@see ObjectInfo}, $record holds the decoded meta record that
     * object was made from, with the fields an ObjectInfo does not carry, for updateMeta() to publish back (#404).
     * $revision is the sequence of the last message on the name's meta subject, also when that message is no object
     * record and the method returns null, and null when there is no message (#422).
     *
     * @param array<string,mixed>|null $record
     * @param-out array<string,mixed>|null $record
     * @param-out int|null $revision
     */
    private function readInfo(string $name, ?array &$record = null, ?int &$revision = null): ?ObjectInfo
    {
        $this->assertValidName($name);
        $revision = null;

        // Read the latest meta record via the Direct Get API (served by any replica, not just the
        // leader), consistent with list(). The Direct Get body is the raw meta JSON; 404 = absent.
        try {
            $message = $this->jetStream
                ->directGetLastMessageForSubject($this->streamName(), $this->metaSubject($name))
                ->await();
        } catch (JetStreamException $e) {
            if ($e->getCode() === 404) {
                return null;
            }

            if ($e->getCode() === 503) {
                // Direct Get unavailable (allow_direct disabled / legacy stream); fall back to the
                // leader STREAM.MSG.GET path so reads still work on interop buckets.
                return $this->fetchInfoBySubject($this->metaSubject($name), $record, $revision);
            }

            throw $e;
        }

        return $this->decodeDirectGetMeta($message, $record, $revision);
    }

    /**
     * Best-effort metadata lookup for the put()/delete() chunk-purge cleanup (or null when absent).
     * With $swallowErrors, ANY NatsException - a JetStream error, a timeout, a lost connection, a
     * permission refusal - is a failed lookup and returns null too, so that it never fails the write
     * it serves (#325). $revision tells that from a name without a record (#424): it is the sequence of
     * the last message on the name's meta subject, also when that message is no object record, 0 when
     * there is none, and null when the lookup failed. Kept on the leader STREAM.MSG.GET path (not Direct Get) and
     * synchronous within the calling coroutine so a concurrently-launched lookup issues its request
     * at the same nesting depth as the upload's publishes, keeping the request/SID order deterministic.
     *
     * @param-out int|null $revision
     */
    private function fetchInfo(string $name, bool $swallowErrors, ?int &$revision = null): ?ObjectInfo
    {
        $this->assertValidName($name);

        try {
            $info = $this->fetchInfoBySubject($this->metaSubject($name), revision: $revision);
        } catch (NatsException $e) {
            if ($swallowErrors) {
                return null;
            }

            throw $e;
        }

        $revision ??= 0;

        return $info;
    }

    /**
     * Leader STREAM.MSG.GET read of the latest meta record under an exact meta SUBJECT, with the
     * same metadata/seq hydration as {@see fetchInfo()} (which delegates here); a 404 maps to null
     * unless it says the stream does not exist (err_code 10059, #303), and every other error
     * propagates. list()'s per-subject 503 fallback must query the
     * subject the stream enumeration reported VERBATIM: decoding its token to a name and letting
     * the padded re-encode rebuild the subject is lossy for non-canonical (unpadded base64url)
     * tokens written by other clients - the rebuilt subject 404s and the record silently vanishes
     * from the listing, while the Direct Get paths (which never rebuild the subject) return it.
     *
     * @param array<string,mixed>|null $record the decoded meta record, when an ObjectInfo is returned
     * @param-out array<string,mixed>|null $record
     * @param-out int|null $revision the sequence of the message, also when it is no object record (#422)
     */
    private function fetchInfoBySubject(string $subject, ?array &$record = null, ?int &$revision = null): ?ObjectInfo
    {
        $revision = null;

        try {
            $response = $this->requestStreamMessage($subject);
        } catch (JetStreamException $e) {
            if ($e->getCode() === 404 && $e->getErrCode() !== ApiErrCode::STREAM_NOT_FOUND) {
                return null;
            }

            throw $e;
        }

        /** @var array<string,mixed>|null $message */
        $message = is_array($response['message'] ?? null) ? $response['message'] : null;
        if ($message === null) {
            return null;
        }

        $revision = isset($message['seq']) ? (int) $message['seq'] : null;

        $metadata = $this->decodeMetadataFromApiMessage($message);
        if ($metadata === null) {
            return null;
        }
        $record = $metadata;

        $serverTime = is_string($message['time'] ?? null) ? $message['time'] : null;

        return $this->storedObjectInfo($metadata, $revision, $serverTime);
    }

    /**
     * Marks an object as deleted by writing a metadata tombstone and purging its chunks.
     *
     * A write of the name that comes while the call runs is handled as in {@see put()} (#424): the tombstone is written
     * over the newer record, whose chunks are purged, and a record that another client renamed in between keeps its
     * chunks. On a replicated bucket the pauses can add up to 0.9 s. Chunks can be left behind when a lookup of the name
     * failed or nine writes were refused.
     *
     * @return Future<ObjectInfo>
     */
    public function delete(string $name): Future
    {
        return async(function () use ($name): ObjectInfo {
            $this->assertValidName($name);

            // The lookup is awaited before the tombstone: one that reaches the server after the tombstone
            // reads the tombstone, whose nuid is empty, and the deleted object's chunks would never be
            // purged (#325). nats.go's Delete reads first too.
            $previousFuture = $this->lookupExisting($name);

            $info = $this->tombstoneMeta($name);

            $previous = $this->publishMetaOverPrevious($name, $info, $previousFuture->await());

            if ($previous !== null && $previous->nuid !== '') {
                $this->purgeChunks($previous->nuid);
            }

            return ObjectInfo::fromArray($this->bucket, $info);
        });
    }

    /**
     * Updates an object's metadata (rename and/or replace its metadata bag) WITHOUT re-uploading its
     * bytes - the stored chunks are referenced by NUID, which is preserved. Mirrors nats.go
     * `ObjectStore.UpdateMeta` / nats.java `ObjectStore.updateMeta` (#28).
     *
     * Works on objects, links and bucket links. The stored meta record is published back with a new `name`,
     * `mtime` and, when given, `metadata`; everything else in it is kept, such as a link, the description, the
     * headers and the chunk size (#404).
     *
     * On rename the new meta is written under the new name and the old name is tombstoned (its chunks
     * are NOT purged - they now belong to the renamed object). Renaming onto an existing live object is
     * rejected.
     *
     * The call does not write over a meta record it has not read (#422): each write expects the sequence of the last
     * message of the name (`Nats-Expected-Last-Subject-Sequence`), 0 for a name without one. The names are read from
     * the leader (`STREAM.MSG.GET`), since a replica that answers a Direct Get can be a moment behind (#434). A user who
     * may not publish to that subject, or whose account does not import it, reads them with Direct Get, as
     * {@see info()} does. When the server refuses the write of the changed record with err_code 10071, or 10164 on a
     * replicated bucket, the call reads again (a rename reads both names) and makes the same change to the newer
     * record: a re-tag keeps a put() that came in between, an object deleted in between fails with code 404, and a
     * rename onto a name that was taken in between is refused. After 10 refused writes the server's error is thrown.
     * After err_code 10164 the call pauses before it reads again, longer after each refused write, so on a replicated
     * bucket it can wait up to 0.9 s.
     *
     * A rename writes the new name first and then the tombstone of the old name. When the server refuses the
     * tombstone, with err_code 10071 or 10164 because the old name changed while the call ran, the new record is taken
     * back, the old name keeps its newer record, the server's error is thrown and the call can be repeated. The new
     * record is taken back in the same way when the user may not publish the tombstone, and the
     * PermissionViolationException is thrown. A tombstone without an answer (a TimeoutException or a
     * ConnectionException) may have been stored, so the new record stays. Between the two writes of a rename both names
     * share the chunks, so when two other calls change both names in that time, such as a delete() of the new name and
     * then a re-tag of the old one, the object can still be lost.
     *
     * @param string|null               $newName  New object name, or null to keep the current name.
     * @param array<string,string>|null $metadata Replacement metadata bag, or null to keep the current one.
     * @return Future<ObjectInfo>
     */
    public function updateMeta(string $name, ?string $newName = null, ?array $metadata = null): Future
    {
        return async(function () use ($name, $newName, $metadata): ObjectInfo {
            $this->assertValidName($name);

            $isRename = $newName !== null && $newName !== $name;
            $targetName = $newName ?? $name;

            for ($attempt = 1;; ++$attempt) {
                $existing = $this->readAtLeader($name, $record, $revision);
                if ($existing === null || $existing->deleted) {
                    throw new JetStreamException('Object not found: ' . $name, 404);
                }

                $expectedRevision = $revision;
                if ($isRename) {
                    $this->assertValidName($newName);
                    $clash = $this->readAtLeader($newName, revision: $targetRevision);
                    if ($clash !== null && !$clash->deleted) {
                        throw new JetStreamException('Cannot rename to an existing object: ' . $newName);
                    }

                    // A free name can hold a message all the same, such as a tombstone or a delete marker.
                    $expectedRevision = $targetRevision ?? 0;
                }

                // Changed, not rebuilt: a new record would lose what this method does not set, such as a link (#404).
                $record['name'] = $targetName;
                $record['mtime'] = gmdate('Y-m-d\TH:i:s\Z');
                if ($metadata !== null) {
                    $record['metadata'] = $metadata;
                }

                try {
                    $written = $this->publishMeta($targetName, $record, $expectedRevision);

                    break;
                } catch (JetStreamException $e) {
                    if (!$this->waitToWriteAgain($e, $attempt)) {
                        throw $e;
                    }
                }
            }

            if ($isRename) {
                $this->tombstoneRenamed($name, $revision, $targetName, $written);
            }

            return ObjectInfo::fromArray($this->bucket, $record);
        });
    }

    /**
     * The read of updateMeta() and of addLink()'s target: {@see fetchInfoBySubject()}, the leader's answer (#434).
     * When that request is refused - a permission violation, or a 503 such as that of a subject the account does not
     * import - it is {@see readInfo()}'s answer, and any other failure is thrown. A meta record without a name is no
     * object here either, as for a Direct Get; $revision is its sequence.
     *
     * @param array<string,mixed>|null $record
     * @param-out array<string,mixed>|null $record
     * @param-out int|null $revision
     */
    private function readAtLeader(string $name, ?array &$record = null, ?int &$revision = null): ?ObjectInfo
    {
        $this->assertValidName($name);

        try {
            $info = $this->fetchInfoBySubject($this->metaSubject($name), $record, $revision);
        } catch (PermissionViolationException|JetStreamException $refused) {
            if ($refused instanceof JetStreamException && $refused->getCode() !== 503) {
                throw $refused;
            }

            return $this->readInfo($name, $record, $revision);
        }

        // Not a rule of fetchInfoBySubject(): uploads and delete() use it to find the chunks of any record to purge.
        return $info?->name === '' ? null : $info;
    }

    /**
     * The second write of a rename: the tombstone of the old name, expecting the revision of the record that was
     * renamed. The chunks stay (same NUID, now owned by the renamed object), so this must NOT purge them like delete()
     * does. A JetStreamException or a PermissionViolationException says that the tombstone was not stored (#422): the
     * new record is then taken back with a tombstone that expects the sequence its own write got, so that a later write
     * of the new name stays, and never with delete(), which purges the chunks. Any other failure leaves the outcome
     * unknown: it goes through as it is, with the new record in place.
     */
    private function tombstoneRenamed(string $name, ?int $revision, string $newName, int $newRevision): void
    {
        try {
            $this->publishMeta($name, $this->tombstoneMeta($name), $revision);
        } catch (JetStreamException|PermissionViolationException $refused) {
            try {
                $this->publishMeta($newName, $this->tombstoneMeta($newName), $newRevision);
            } catch (\Throwable) {
                // Best-effort cleanup on an already-failing path; the tombstone's error must surface.
            }

            throw $refused;
        }
    }

    /**
     * Watches metadata subjects and emits object metadata updates.
     *
     * With `$options = null` only updates published after the watch starts are delivered
     * (deliver_policy=new), preserving the original behavior. Pass an {@see ObjectStoreWatchOptions}
     * instance to opt into the reference ObjectStore.Watch semantics - replay the current metadata of
     * every existing object first, then follow (last_per_subject), or full history / explicit
     * updates-only (#98).
     *
     * @param callable(ObjectInfo):void $handler
     * @param bool $exactName When true, $pattern is ALWAYS treated as an exact object name and
     *        base64url-encoded into the meta filter - the escape hatch for names that themselves
     *        contain "*" or ">" (legal per {@see assertValidName()}, stored as safe encoded
     *        tokens), which the default wildcard guard would otherwise reject.
     * @return Future<int> The watch handle sid. The watch rides an ordered consumer whose automatic
     *         recreates rotate the internal sid, so stop it with
     *         {@see \IDCT\NATS\JetStream\JetStreamContext::stopOrderedConsumer()} - a plain
     *         `unsubscribe($sid)` only works until the first recreate.
     */
    public function watch(callable $handler, string $pattern = '>', ?ObjectStoreWatchOptions $options = null, bool $exactName = false): Future
    {
        return async(function () use ($handler, $pattern, $options, $exactName): int {
            // Meta subjects carry base64url-ENCODED object names (ADR-20), so a raw subject
            // wildcard like "logs-*" can never match an encoded token - it would subscribe
            // successfully and silently observe nothing. Only ">" (all objects) or an EXACT object
            // name (encoded here) is meaningful. With $exactName the pattern is a NAME by
            // declaration - encode unconditionally, so names containing "*"/">" stay watchable.
            if ($exactName) {
                $pattern = $this->encodeName($pattern);
            } elseif ($pattern !== '>') {
                if (str_contains($pattern, '*') || str_contains($pattern, '>')) {
                    throw new JetStreamException(
                        'Object Store watch patterns cannot use subject wildcards: meta subjects encode '
                        . 'object names (base64url), so a wildcard never matches. Use ">" for all objects '
                        . 'or an exact object name (pass exactName: true for a name that itself contains '
                        . '"*" or ">"), and filter client-side for anything else.',
                    );
                }

                $pattern = $this->encodeName($pattern);
            }

            $filter = $this->metaPrefix() . $pattern;

            // Deliver via an ORDERED JetStream push consumer (KV-watch parity): each update carries
            // its stream sequence (the ObjectInfo revision), and the ordered machinery provides
            // consumer-sequence gap detection with recreate-from-lastStreamSeq+1 (once a delivery
            // has fixed a resume point, a reconnect window is REPLAYED instead of becoming a
            // silent permanent gap; a recreate BEFORE the first delivery starts an updates-only watch
            // where it began and applies any other initial policy again), flow control, and
            // watchdog-driven recreation of a silent/reaped consumer (#113).
            // Default (no options) keeps live-updates-only semantics (deliver_policy=new); supplying
            // options selects the reference snapshot-then-follow default (last_per_subject), full
            // history (all), or explicit updates-only (new). Stop a watch with
            // stopOrderedConsumer($sid): recreates rotate the internal sid, so a plain
            // unsubscribe() only works until the first recreate.
            $consumerOptions = $options?->toConsumerConfig()
                ?? ['deliver_policy' => 'new', 'ack_policy' => 'none'];
            $consumerOptions['idle_heartbeat'] ??= self::WATCH_IDLE_HEARTBEAT_NS;
            $idleHeartbeat = $consumerOptions['idle_heartbeat'];
            unset($consumerOptions['idle_heartbeat']);

            return $this->jetStream->subscribeOrderedConsumer(
                $this->streamName(),
                function (NatsMessage $message) use ($handler): void {
                    $headers = NatsHeaders::fromWireBlock($message->rawHeaders);
                    if (($headers['Nats-Marker-Reason'] ?? '') !== '') {
                        // Server-written subject delete-marker (the object's meta aged out / was
                        // purged, ADR-43); not a real metadata update, so do not emit it.
                        return;
                    }

                    $metadata = json_decode($message->payload, true);
                    if (!is_array($metadata)) {
                        // Tolerate a malformed meta delivery instead of throwing out of the dispatch
                        // loop, which would abort delivery of buffered frames for other subscriptions.
                        return;
                    }

                    // Null-tolerant parse, so a delivery without an ack subject cannot throw out of the dispatch loop.
                    $delivery = JsMessageMetadata::fromMessage($message);
                    $serverTime = $delivery !== null && $delivery->timestampNanos !== 0
                        ? $delivery->timestamp()->format('Y-m-d\TH:i:s\Z')
                        : null;

                    /** @var array<string,mixed> $metadata */
                    $handler($this->storedObjectInfo($metadata, $this->jetStream->streamSequenceOf($message), $serverTime));
                },
                filterSubject: $filter,
                idleHeartbeatNs: is_int($idleHeartbeat) ? $idleHeartbeat : null,
                consumerOverrides: $consumerOptions,
            )->await();
        });
    }

    /**
     * Lists latest metadata records for objects in this bucket. Right after a write a record can be the one from before
     * it, as with {@see info()}.
     *
     * Enumerates only the meta subjects (via a subjects filter) and reads the latest record per
     * subject, so cost is O(objects) rather than O(all stream messages).
     *
     * @return Future<list<ObjectInfo>>
     */
    public function list(bool $includeDeleted = false): Future
    {
        return async(function () use ($includeDeleted): array {
            $subjects = $this->metaSubjects();
            if ($subjects === []) {
                return [];
            }

            // Fast path (#110): one batched multi_last Direct Get (ADR-31) returns the latest meta record
            // of every object in a single request/reply, instead of one Direct Get round-trip per object.
            // It is always tried (#272): the reply, not the connected server's version, shows whether the
            // server that answers serves batched Direct Get (ADR-44). The returned objects and
            // deleted-filtering of both paths are identical.
            $infos = null;
            try {
                /** @var list<?ObjectInfo> $infos */
                $infos = $this->listBatched($subjects);
            } catch (UnsupportedFeatureException) {
                // The reply shows the server does not serve batched Direct Get (before 2.11). Fall through to
                // the per-subject fan-out, which every server with Direct Get answers.
            } catch (JetStreamException $e) {
                if ($e->getCode() !== 503) {
                    throw $e;
                }
                // The STREAM lacks Direct Get - allow_direct disabled / legacy interop bucket. Fall through
                // to the per-subject fan-out, whose lookups fall back to the leader STREAM.MSG.GET.
            }

            if ($infos === null) {
                // Read the latest meta record per object CONCURRENTLY via the Direct Get API (served by
                // any replica; the round-trips overlap) instead of N+1 serial leader reads.
                $lookups = [];
                foreach ($subjects as $subject) {
                    $lookups[] = async(function () use ($subject): ?ObjectInfo {
                        try {
                            $message = $this->jetStream->directGetLastMessageForSubject($this->streamName(), $subject)->await();
                        } catch (JetStreamException $e) {
                            if ($e->getCode() === 404) {
                                return null;
                            }

                            if ($e->getCode() === 503) {
                                // Direct Get unavailable (allow_direct disabled / legacy stream):
                                // fall back to the leader read like info() does, instead of failing
                                // the whole enumeration on a bucket whose single-object reads work.
                                // Queried by the ENUMERATED subject itself - a name round-trip
                                // re-encodes with padding and silently drops records stored under
                                // non-canonical (unpadded) tokens (see fetchInfoBySubject()).
                                return $this->fetchInfoBySubject($subject);
                            }

                            throw $e;
                        }

                        return $this->decodeDirectGetMeta($message);
                    });
                }

                /** @var list<?ObjectInfo> $infos */
                $infos = Future\await($lookups);
            }

            $result = [];
            foreach ($infos as $info) {
                if ($info === null) {
                    continue;
                }

                if (!$includeDeleted && $info->deleted) {
                    continue;
                }

                $result[] = $info;
            }

            return $result;
        });
    }

    /**
     * list() fast path: fetch the latest meta record of every object with ONE batched multi_last
     * Direct Get (ADR-31) instead of a per-subject fan-out. Produces the identical `list<ObjectInfo>`
     * before the caller's deleted-filtering: each reply body is the raw meta JSON (as with a single
     * Direct Get), the revision is read off the Nats-Sequence header, a nameless/malformed record is
     * dropped, and objects with no stored record are simply absent from the batch reply (mirroring the
     * fan-out's 404-skip). Tried first by list(), which takes the fan-out when this throws the
     * {@see UnsupportedFeatureException} of a server without batched Direct Get.
     *
     * @param list<string> $subjects
     * @return list<ObjectInfo>
     */
    private function listBatched(array $subjects): array
    {
        $messages = $this->jetStream->directGetLastForSubjects($this->streamName(), $subjects)->await();

        $infos = [];
        foreach ($messages as $message) {
            $info = $this->decodeDirectGetMeta($message);
            if ($info !== null) {
                $infos[] = $info;
            }
        }

        return $infos;
    }

    /**
     * Returns object bucket status derived from stream state.
     *
     * @return Future<array<string,mixed>>
     */
    public function getStatus(): Future
    {
        return async(function (): array {
            $stream = $this->jetStream->getStream($this->streamName())->await();
            /** @var array<string,mixed> $state */
            $state = is_array($stream->raw['state'] ?? null) ? $stream->raw['state'] : [];

            return [
                'bucket' => $this->bucket,
                'stream' => $this->streamName(),
                'messages' => (int) ($state['messages'] ?? 0),
                'last_sequence' => (int) ($state['last_seq'] ?? 0),
                'bytes' => (int) ($state['bytes'] ?? 0),
                'subjects' => is_array($state['subjects'] ?? null) ? $state['subjects'] : [],
            ];
        });
    }

    /**
     * Returns Object Store stream name.
     */
    public function streamName(): string
    {
        return 'OBJ_' . $this->bucket;
    }

    /**
     * Returns chunk subject prefix.
     */
    public function chunkPrefix(): string
    {
        return '$O.' . $this->bucket . '.C.';
    }

    /**
     * Returns metadata subject prefix.
     */
    public function metaPrefix(): string
    {
        return '$O.' . $this->bucket . '.M.';
    }

    /**
     * Resolves the metadata subject for an object name (official base64url-of-name encoding).
     */
    private function metaSubject(string $name): string
    {
        return $this->metaPrefix() . $this->encodeName($name);
    }

    /**
     * Resolves the chunk subject for a given object NUID.
     */
    private function chunkSubjectForNuid(string $nuid): string
    {
        return $this->chunkPrefix() . $nuid;
    }

    /**
     * Looks up the existing object's metadata for an upload or a delete, which start it before their own writes and
     * await it before they write the new meta record: a lookup that reaches the server after the new meta reads the
     * new record, and the previous revision's chunks are never purged (#325). Best-effort: a NatsException is a failed
     * lookup, so that a lost or refused lookup never fails the write.
     *
     * The answer is the record and the sequence that the write over it expects (#424): a record with its sequence; no
     * record, with the sequence of the last message of the name, or 0 without one; and two nulls for a failed lookup.
     *
     * @return Future<array{ObjectInfo|null, int|null}>
     */
    private function lookupExisting(string $name): Future
    {
        return async(function () use ($name): array {
            $previous = $this->fetchInfo($name, true, $revision);

            return [$previous, $revision];
        });
    }

    /**
     * Publishes an object metadata record with a rollup header so only the latest record per object
     * is retained, then validates the publish acknowledgement.
     *
     * @param array<string,mixed> $info
     * @param int|null $expectedRevision When given, the server stores the record only when this is the sequence of the
     *                                   last message on the name's meta subject, 0 for a subject without one (#422).
     * @return int The stream sequence of the stored record.
     */
    private function publishMeta(string $name, array $info, ?int $expectedRevision = null): int
    {
        // The official Object Store meta schema declares `metadata`, `headers` and `options` as maps or objects
        // with `omitempty`. PHP's json_encode() of a list array - even a non-empty one keyed 0, 1, 2, ... - always
        // emits a JSON list (`"metadata":[]`, `"metadata":["x"]`), which the Go client cannot unmarshal into
        // them ("object-store meta information invalid"). Omit an empty one so the record stays interoperable
        // with the `nats` CLI / nats.go (#109), and cast any other list to a JSON object so keys 0, 1, ...
        // survive the round trip too (#299, and #404 for a record read back). A non-list array (any other key,
        // including one starting with a NUL byte) already serializes as a JSON object and is left alone: casting
        // it to a stdClass would silently drop a NUL-leading name instead, since json_encode() skips such object
        // properties as private or protected.
        foreach (['metadata', 'headers', 'options'] as $field) {
            if (($info[$field] ?? null) === []) {
                unset($info[$field]);
            } elseif (is_array($info[$field] ?? null) && array_is_list($info[$field])) {
                $info[$field] = (object) $info[$field];
            }
        }

        $headers = ['Nats-Rollup' => 'sub'];
        if ($expectedRevision !== null) {
            $headers['Nats-Expected-Last-Subject-Sequence'] = (string) $expectedRevision;
        }

        // Normalize a no-responders failure to JetStreamException(503) like jsRequest(), so a
        // JetStream-disabled server / unbound subject is catchable as JetStreamException (#161).
        $message = JetStreamRequest::withHeaders(
            $this->client,
            $this->metaSubject($name),
            json_encode($info, JSON_THROW_ON_ERROR),
            $headers,
        );

        /** @var array<string,mixed> $data */
        $data = json_decode($message->payload, true, 512, JSON_THROW_ON_ERROR);

        $this->throwIfApiError($data, 'JetStream publish error');

        return PubAck::fromArray($data)->seq;
    }

    /**
     * Publishes the meta record of a fresh upload whose chunks are stored under $nuid. A failure that
     * says the meta was not stored - the server's error answer, a no-responders 503, a permission
     * refusal, a meta that cannot be encoded - purges those chunks, since no meta names them.
     * A TimeoutException or a ConnectionException says nothing about the meta: the server may have
     * stored it, and a purge would leave a meta that names chunks which no longer exist (#325). That
     * failure purges nothing and is rethrown as it is: the outcome is unknown, and chunks that no
     * meta names may be left behind.
     *
     * The writes are {@see publishMetaOverPrevious()}'s, all of them inside this method's try: a refused write that is
     * tried again purges nothing.
     *
     * @param array<string,mixed> $info
     * @param array{ObjectInfo|null, int|null} $lookup the answer of {@see lookupExisting()}
     * @return ObjectInfo|null the record the meta replaced, as {@see publishMetaOverPrevious()} returns it
     */
    private function publishMetaOrAbandon(string $name, array $info, string $nuid, array $lookup): ?ObjectInfo
    {
        try {
            return $this->publishMetaOverPrevious($name, $info, $lookup);
        } catch (TimeoutException|ConnectionException $unknownOutcome) {
            throw $unknownOutcome;
        } catch (\Throwable $metaError) {
            $this->abandonPartialUpload($nuid, []);

            throw $metaError;
        }
    }

    /**
     * Writes the meta record of an upload or a delete() over what its lookup read (#424): the write expects that
     * sequence. When the server refuses it because the name was written meanwhile, the call looks the name up again, at
     * the leader, and writes again, {@see META_WRITE_ATTEMPTS} writes in all. The last one expects no revision, and so
     * does a write after a failed lookup: the call does not start to fail because others write the same name.
     *
     * @param array<string,mixed> $info
     * @param array{ObjectInfo|null, int|null} $lookup the answer of {@see lookupExisting()}
     * @return ObjectInfo|null the record that the accepted write replaced, whose chunks the caller purges. Null when it
     *         replaced none, and after a write without an expected revision, since what that replaced is not known.
     */
    private function publishMetaOverPrevious(string $name, array $info, array $lookup): ?ObjectInfo
    {
        for ($attempt = 1;; ++$attempt) {
            // Without a revision there is no record either, so nothing is purged after such a write.
            [$previous, $revision] = $lookup;

            try {
                $this->publishMeta($name, $info, $revision);

                return $previous;
            } catch (JetStreamException $refused) {
                if (!$this->waitToWriteAgain($refused, $attempt)) {
                    throw $refused;
                }
            }

            // The last write expects no revision, so there is nothing to look up for it.
            $lookup = $attempt + 1 < self::META_WRITE_ATTEMPTS ? $this->lookupExisting($name)->await() : [null, null];
        }
    }

    /**
     * Writes the meta record of a link over the sequence that {@see assertNameFreeForLink()} read (#424). When the
     * server refuses the write because the name was written meanwhile, that check runs again: a name taken by an object
     * is refused, and a name that is still free gets another write. After {@see META_WRITE_ATTEMPTS} refused writes the
     * server's error is thrown. A link is never written without an expected revision.
     *
     * @param array<string,mixed> $info
     */
    private function publishLinkMeta(string $name, array $info, int $revision): void
    {
        for ($attempt = 1;; ++$attempt) {
            try {
                $this->publishMeta($name, $info, $revision);

                return;
            } catch (JetStreamException $refused) {
                if (!$this->waitToWriteAgain($refused, $attempt)) {
                    throw $refused;
                }
            }

            $revision = $this->assertNameFreeForLink($name);
        }
    }

    /**
     * The rule for a refused meta write, shared by every call that writes over a revision it read: whether it is
     * written again, after the pause that the refusal asks for. Only a wrong last sequence is tried again, and only
     * while the call has writes left. After err_code 10071 the newer record can be read at once; after 10164 it is not
     * stored yet, so the call pauses, longer after each refused write (#422).
     *
     * @param int $attempt the number of the refused write, from 1
     */
    private function waitToWriteAgain(JetStreamException $refusal, int $attempt): bool
    {
        $wrongLastSequence = in_array($refusal->getErrCode(), [
            ApiErrCode::STREAM_WRONG_LAST_SEQUENCE,
            ApiErrCode::STREAM_WRONG_LAST_SEQUENCE_CONSTANT,
        ], true);
        if (!$wrongLastSequence || $attempt === self::META_WRITE_ATTEMPTS) {
            return false;
        }

        if ($refusal->getErrCode() === ApiErrCode::STREAM_WRONG_LAST_SEQUENCE_CONSTANT) {
            delay(self::META_WRITE_RETRY_DELAY_S * $attempt);
        }

        return true;
    }

    /**
     * Awaits a pipeline window's publish futures IN INPUT (chunk) ORDER and appends their acked
     * stream sequences. Sequential awaits are essential, not stylistic: Amp's `Future\await()`
     * returns results in COMPLETION order ("the order the futures resolved, not the order given" -
     * amphp/amp Future/functions.php), and in the exact failure the order check targets, the
     * 503-retried chunk completes LAST with the HIGHEST sequence - so a completion-ordered
     * collection is monotonic by construction and the check never fires. Awaiting in input order
     * costs no concurrency (every future is already in flight) and makes position i hold chunk i's
     * sequence.
     *
     * @param list<Future<\IDCT\NATS\JetStream\Models\PubAck>> $pending
     * @param list<int> $ackSequences Appended to, in chunk order.
     */
    private function collectAckSequences(array $pending, array &$ackSequences): void
    {
        foreach ($pending as $future) {
            $ackSequences[] = $future->await()->seq;
        }
    }

    /**
     * Verifies the acked stream sequences of a pipelined upload are strictly increasing in chunk
     * order. publish() retries a 503 (ADR-21) after a delay, so with up to the upload window
     * (DEFAULT_UPLOAD_WINDOW unless the handle sets one) of publishes in flight a retried chunk K
     * can be STORED after chunks K+1... that were accepted
     * first - every ack still succeeds, but get() reassembles in stream order, so the object would
     * be permanently corrupted while put()/putStream() reported success (the digest check would
     * only catch it at read time, when the data is already unrecoverable). A violation aborts the
     * upload; the caller purges the partial NUID and surfaces the error so the writer can retry.
     * A sequence the server did not report (<= 0) skips only ITS OWN pairs rather than
     * false-positive - later verifiable pairs are still checked against the last reported
     * sequence, so one seq-less ack cannot disable the guard for the rest of the upload.
     *
     * @param list<int> $ackSequences Acked stream sequences in chunk-publish order.
     */
    private function assertUploadOrderPreserved(array $ackSequences, string $name): void
    {
        $previous = null;
        foreach ($ackSequences as $sequence) {
            if ($sequence <= 0) {
                // The server did not report a sequence for this chunk (defensive): this pair
                // cannot be verified; $previous stays so the next reported one still is.
                continue;
            }

            if ($previous !== null && $sequence <= $previous) {
                throw new JetStreamException(sprintf(
                    'Object upload for "%s" was reordered on the wire (ack sequence %d after %d): a '
                    . 'retried chunk publish landed out of order, which would corrupt the stored object. '
                    . 'The partial upload is purged - retry the upload.',
                    $name,
                    $sequence,
                    $previous,
                ));
            }

            $previous = $sequence;
        }
    }

    /**
     * Abandons a failed/aborted upload: silences still-pending chunk publish futures (their late
     * errors have no awaiter) and best-effort purges every chunk already stored under the fresh
     * NUID. Without the purge, chunks of an upload that never published its meta record were
     * orphaned FOREVER - no meta references the NUID, so no later put()/delete() would ever purge
     * them (nats.go purgePartial parity).
     *
     * @param list<Future<\IDCT\NATS\JetStream\Models\PubAck>> $pending
     */
    private function abandonPartialUpload(string $nuid, array $pending): void
    {
        // Drain the still-in-flight publishes BEFORE purging: a sibling chunk sitting in
        // publish()'s 503-retry delay would otherwise re-publish AFTER the purge and re-orphan
        // its chunk under the meta-less NUID - the exact leak this cleanup exists to prevent.
        // Outcomes are irrelevant here (the upload is already failing); only quiescence matters.
        foreach ($pending as $future) {
            try {
                $future->await();
            } catch (\Throwable) {
                // The original upload error (already captured by the caller) is what surfaces.
            }
        }

        try {
            $this->purgeChunks($nuid);
        } catch (\Throwable) {
            // Best-effort cleanup on an already-failing path; the original error must surface.
        }
    }

    /**
     * The publisher of a fast-ingest upload: gap mode `fail`, and the notices that do not end the batch handed to the
     * client's error listener (without an onError, FastPublisher drops them).
     *
     * @throws JetStreamException When a setting is out of range (nothing is sent).
     */
    private function fastUploadPublisher(int $flow, int $maxOutstandingAcks, ?int $ackTimeoutMs): FastPublisher
    {
        return new FastPublisher(
            $this->client,
            $flow,
            $maxOutstandingAcks,
            false,
            $ackTimeoutMs,
            function (FastBatchException $notice): void {
                $this->client->emitError($notice);
            },
        );
    }

    /**
     * Abandons a failed fast-ingest upload: ends its batch with settle(), then purges the chunks stored under the new
     * NUID once, whatever settle() returned or threw. When settle() returns, the server has handled every chunk the
     * publisher sent, so the purge does not race a chunk still on its way. When settle() throws (the server did not
     * answer), the purge goes out all the same. An end the publisher knows already (the commit's error, a 10205, the
     * plain PubAck of a server before 2.14) and a batch that never sent anything cost settle() no message.
     */
    private function abandonFastUpload(FastPublisher $fast, string $nuid): void
    {
        try {
            $fast->settle()->await();
        } catch (\Throwable) {
            // No answer: purge anyway. The upload's own error is what surfaces, never settle()'s.
        }

        $this->abandonPartialUpload($nuid, []);
    }

    /**
     * The error a failed fast-ingest upload throws: the upload's own, except a batch the bucket does not allow
     * (err_code 10205), which is rethrown naming the bucket and the ways to allow it, with the same code and err_code
     * and the server's error as its previous.
     */
    private function fastUploadError(\Throwable $uploadError): \Throwable
    {
        if (!$uploadError instanceof JetStreamException || $uploadError->getErrCode() !== ApiErrCode::BATCH_PUBLISH_DISABLED) {
            return $uploadError;
        }

        return new JetStreamException(
            sprintf(
                'Object Store bucket "%s" does not allow fast-ingest uploads (%s): create the bucket with'
                . ' new ObjectStoreConfig(allowBatched: true) (or the option allow_batched), or call enableFastIngest()'
                . ' on the existing bucket',
                $this->bucket,
                $uploadError->getMessage(),
            ),
            $uploadError->getCode(),
            $uploadError,
            ApiErrCode::BATCH_PUBLISH_DISABLED,
        );
    }

    /**
     * Best-effort purge of all chunk messages for a given object NUID.
     */
    private function purgeChunks(string $nuid): void
    {
        try {
            $this->jetStream->purgeStream(
                $this->streamName(),
                ['filter' => $this->chunkSubjectForNuid($nuid)],
            )->await();
        } catch (NatsException) {
            // Best-effort cleanup; never fail the surrounding operation on purge errors. A timed-out
            // or lost purge of the previous revision must not report a stored write as failed (#325).
        }
    }

    /**
     * Enumerates the meta subjects currently present in the bucket using a subjects filter.
     *
     * @return list<string>
     */
    private function metaSubjects(): array
    {
        $apiSubject = $this->jetStream->apiSubject(JetStreamApi::STREAM_INFO_PREFIX) . $this->streamName();

        // The STREAM.INFO subjects map is capped by the server, so a bucket with many objects must be
        // enumerated across pages (offset) - otherwise list() would silently truncate. The
        // no-new-subjects guard terminates safely even against a server that ignores `offset` (it
        // then returns the whole first page and the second page adds nothing).
        $collected = [];
        $offset = 0;

        do {
            $payload = json_encode([
                'subjects_filter' => $this->metaPrefix() . '>',
                'offset' => $offset,
            ], JSON_THROW_ON_ERROR);
            $message = JetStreamRequest::plain($this->client, $apiSubject, $payload);

            /** @var array<string,mixed> $data */
            $data = json_decode($message->payload, true, 512, JSON_THROW_ON_ERROR);

            $this->throwIfApiError($data);

            /** @var array<string,mixed> $state */
            $state = is_array($data['state'] ?? null) ? $data['state'] : [];
            /** @var array<string,int> $subjects */
            $subjects = is_array($state['subjects'] ?? null) ? $state['subjects'] : [];

            $page = array_map('strval', array_keys($subjects));
            $newCount = 0;
            foreach ($page as $subject) {
                if (!isset($collected[$subject])) {
                    $collected[$subject] = true;
                    ++$newCount;
                }
            }

            $offset += count($page);
        } while ($page !== [] && $newCount > 0);

        return array_keys($collected);
    }

    /**
     * @return array<string,mixed>
     */
    private function requestStreamMessage(string $subject): array
    {
        $apiSubject = $this->jetStream->apiSubject(JetStreamApi::STREAM_MSG_GET_PREFIX) . $this->streamName();
        $payload = json_encode(['last_by_subj' => $subject], JSON_THROW_ON_ERROR);
        $message = JetStreamRequest::plain($this->client, $apiSubject, $payload);

        /** @var array<string,mixed> $data */
        $data = json_decode($message->payload, true, 512, JSON_THROW_ON_ERROR);

        /** @var array<string,mixed>|null $error */
        $error = is_array($data['error'] ?? null) ? $data['error'] : null;
        if ($error !== null) {
            $description = (string) ($error['description'] ?? 'JetStream API error');
            $code = (int) ($error['code'] ?? 0);
            throw new JetStreamException($description, $code, null, ApiErrCode::fromEnvelope($error));
        }

        return $data;
    }

    /**
     * Decodes a Direct Get meta reply (raw meta JSON body; revision in the Nats-Sequence header) into an
     * {@see ObjectInfo}, or null when the record is absent/unusable. Unifies the guards that had drifted
     * between info() and list(): a server-written ADR-43 subject delete-marker (Nats-Marker-Reason set),
     * a non-JSON body, and a nameless/malformed record all map to null.
     *
     * @param array<string,mixed>|null $record the decoded meta record, when an ObjectInfo is returned
     * @param-out array<string,mixed>|null $record
     * @param-out int|null $revision the sequence of the message, also when it is no object record (#422)
     */
    private function decodeDirectGetMeta(NatsMessage $message, ?array &$record = null, ?int &$revision = null): ?ObjectInfo
    {
        $headers = NatsHeaders::fromWireBlock($message->rawHeaders);
        $revision = isset($headers['Nats-Sequence']) ? (int) $headers['Nats-Sequence'] : null;

        if (($headers['Nats-Marker-Reason'] ?? '') !== '') {
            // Server-written subject delete-marker (ADR-43): the object's meta aged out / was purged.
            return null;
        }

        /** @var array<string,mixed>|null $metadata */
        $metadata = json_decode($message->payload, true);
        if (!is_array($metadata)) {
            return null;
        }
        $record = $metadata;

        $info = $this->storedObjectInfo($metadata, $revision, $headers['Nats-Time-Stamp'] ?? null);

        return $info->name === '' ? null : $info;
    }

    /**
     * Builds the {@see ObjectInfo} of a meta record read back from the stream. ADR-20 takes the modification time from
     * the server's time of the stored message, not from the record: nats.go writes Go's zero time into `mtime`. The
     * record's `mtime` stands only when the message has no time.
     *
     * @param array<string,mixed> $record
     * @param string|null $serverTime the message's time as the server writes it: RFC 3339 in UTC, the fraction left out
     *        when it is zero
     */
    private function storedObjectInfo(array $record, ?int $revision, ?string $serverTime): ObjectInfo
    {
        // Matched as text: DateTimeImmutable reads '' and 'now' as the current time, and throws on text it cannot
        // read, which would end a whole list(). The fraction is cut, not rounded.
        if (preg_match('/\A(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.\d+)?Z\z/', $serverTime ?? '', $time) === 1) {
            $record['mtime'] = $time[1] . 'Z';
        }

        return ObjectInfo::fromArray($this->bucket, $record, $revision);
    }

    /**
     * @param array<string,mixed> $message
     * @return array<string,mixed>|null
     */
    private function decodeMetadataFromApiMessage(array $message): ?array
    {
        $encodedData = (string) ($message['data'] ?? '');
        if ($encodedData === '') {
            return null;
        }

        $decoded = base64_decode($encodedData, true);
        if ($decoded === false || $decoded === '') {
            return null;
        }

        /** @var array<string,mixed>|null $metadata */
        $metadata = json_decode($decoded, true);

        return is_array($metadata) ? $metadata : null;
    }

    /**
     * Computes the official Object Store content digest ("SHA-256=" + base64url) for a buffer.
     */
    private function digestOf(string $data): string
    {
        return $this->formatDigest(hash('sha256', $data, true));
    }

    /**
     * Finalizes a streaming SHA-256 {@see \HashContext} into the official Object Store content digest
     * ("SHA-256=" + base64url) - the terminal step for chunked uploads/downloads.
     */
    private function finalizeDigest(\HashContext $hashContext): string
    {
        return $this->formatDigest(hash_final($hashContext, true));
    }

    /**
     * Formats a raw 32-byte SHA-256 digest as the official Object Store "SHA-256=<base64url>" string.
     */
    private function formatDigest(string $rawDigest): string
    {
        return 'SHA-256=' . $this->base64Url($rawDigest);
    }

    /**
     * Encodes an object name into its meta-subject token using URL-safe base64 (official layout).
     */
    private function encodeName(string $name): string
    {
        return $this->base64Url($name);
    }

    /**
     * URL-safe base64 encoding (with padding), matching the official Object Store encoding.
     */
    private function base64Url(string $bytes): string
    {
        return strtr(base64_encode($bytes), '+/', '-_');
    }

    /**
     * Generates a unique object NUID used as the chunk subject token and stored in metadata.
     */
    private function nuid(): string
    {
        return bin2hex(random_bytes(11));
    }

    /**
     * Validates object names. Names are base64url-encoded into the meta subject, so any non-empty
     * name is acceptable (the encoding keeps the wire subject valid).
     */
    private function assertValidName(string $name): void
    {
        if ($name === '') {
            throw new JetStreamException('Invalid object name');
        }
    }
}
