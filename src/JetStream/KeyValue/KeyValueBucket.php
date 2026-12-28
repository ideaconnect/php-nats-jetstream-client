<?php

declare(strict_types=1);

namespace IDCT\NATS\JetStream\KeyValue;

use Amp\CancelledException;
use Amp\Future;
use Amp\TimeoutCancellation;
use IDCT\NATS\Core\Inbox;
use IDCT\NATS\Core\NatsClient;
use IDCT\NATS\Core\NatsHeaders;
use IDCT\NATS\Core\NatsMessage;
use IDCT\NATS\Exception\JetStreamException;
use IDCT\NATS\Exception\PermissionViolationException;
use IDCT\NATS\Exception\UnsupportedFeatureException;
use IDCT\NATS\JetStream\ApiErrCode;
use IDCT\NATS\JetStream\CreatesBucketStreams;
use IDCT\NATS\JetStream\DecodesApiErrors;
use IDCT\NATS\JetStream\JetStreamApi;
use IDCT\NATS\JetStream\JetStreamContext;
use IDCT\NATS\JetStream\JetStreamRequest;
use IDCT\NATS\JetStream\MessageTtl;
use IDCT\NATS\JetStream\Models\ConsumerInfo;
use IDCT\NATS\JetStream\Models\JsMessageMetadata;
use IDCT\NATS\JetStream\Models\PubAck;
use IDCT\NATS\JetStream\Models\StreamInfo;

use function Amp\async;
use function Amp\delay;

/**
 * Implements NATS JetStream Key-Value bucket operations.
 */
final class KeyValueBucket
{
    use CreatesBucketStreams;
    use DecodesApiErrors;

    /**
     * Default idle_heartbeat (ns) the KV watch consumer requests so the missed-heartbeat watchdog (#113)
     * can notice a silent/reaped watch. nats.go KV watchers receive heartbeats via an ordered consumer;
     * the default watch config here otherwise requested none, leaving total silence indistinguishable
     * from an idle stream. Heartbeats are status-100 control frames, filtered before delivery, so this
     * does not change what a watcher observes. Overridable via KeyWatchOptions::$idleHeartbeat.
     */
    public const WATCH_IDLE_HEARTBEAT_NS = 5_000_000_000;

    /**
     * Default bound (seconds) for a single history() replay. A replay that does not catch up within
     * the bound surfaces as an incomplete-result error rather than a silently truncated prefix (#121).
     * Overridable per call via the timeout argument.
     */
    private const HISTORY_TIMEOUT_S = 5.0;

    /**
     * The duplicate window (ns) nats.go's `CreateKeyValue` sends for a bucket whose TTL is not shorter (#399): 2
     * minutes, the server's own default for a plain stream. A mirror or sourced bucket gets it from
     * {@see bucketStreamConfig()}.
     */
    private const DEFAULT_DUPLICATE_WINDOW_NS = 120_000_000_000;

    /**
     * READ-side subject prefix override, set when this handle fronts a mirror that keeps the origin's
     * `$KV.<origin>.` subjects, in the same domain or another: reads against the local mirror stream
     * must use that prefix. Null = own `$KV.<bucket>.` prefix, also for a mirror whose subject
     * transform puts the records under it.
     * Resolved by create(), updateBucket() or createOrUpdateBucket() (from their own config) or
     * {@see bind()} (from STREAM.INFO).
     */
    private ?string $readPrefix = null;

    /**
     * WRITE-side subject prefix override, set for ANY mirror (nats.go putPre parity): a mirror
     * stream ingests no subjects of its own, so put/delete/purge publish through to the origin -
     * `$KV.<origin>.` same-domain, `<external api>.$KV.<origin>.` cross-domain. Null = writes use
     * the read prefix.
     */
    private ?string $writePrefix = null;

    /**
     * Whether {@see $writePrefix} already names the JetStream API the writes go through: an EXTERNAL
     * (cross-domain) mirror's `<external api>.$KV.<origin>.`. The context's own API prefix is then not
     * put in front of it (nats.go mapStreamToKVS turns useJSPfx off for such a mirror).
     */
    private bool $writePrefixIsExternal = false;

    /**
     * Creates a KV bucket context bound to a client and bucket name.
     *
     * @param NatsClient $client Connected client used for publish/subscribe operations behind KV APIs.
     * @param JetStreamContext $jetStream JetStream context used for stream management and API request routing.
     * @param string $bucket Logical bucket name. It is mapped to KV stream and subject prefixes (`KV_<bucket>`, `$KV.<bucket>.>`).
     */
    public function __construct(
        private readonly NatsClient $client,
        private readonly JetStreamContext $jetStream,
        private readonly string $bucket,
    ) {}

    /**
     * Creates the underlying KV stream for this bucket (STREAM.CREATE). It never changes an existing bucket: one that
     * exists with another config is refused with err_code 10058 ("stream name already in use with a different
     * configuration") and stays as it is. To change an existing bucket's config, use {@see updateBucket()} or
     * {@see createOrUpdateBucket()}, which build their config from the same options.
     *
     * ADR-8 / nats.go CreateKeyValue parity: `deny_delete` protects revision history from
     * STREAM.MSG.DELETE (KV delete/purge use DEL markers and Nats-Rollup, never MSG.DELETE) and
     * `discard: new` makes a full bucket reject writes instead of silently evicting old keys.
     * `discard: new` on a max_msgs_per_subject stream expects NATS server 2.7.2+ (nats.go gates it
     * on that version). Both remain user-overridable via `$options`.
     *
     * Besides the stream config fields, `$options` takes the KV names `history` (`max_msgs_per_subject`), `ttl`
     * (`max_age`, nanoseconds), `max_value_size`, `storage`, `num_replicas`, `description` and `max_bytes`, and
     * `limit_marker_ttl` (ADR-8 LimitMarkerTTL, nanoseconds, #381): any value but null and 0 sends
     * `allow_msg_ttl: true` and `subject_delete_marker_ttl` with that value, never the option itself, so that a key
     * removed by `ttl` or by its own TTL leaves a marker that `watch()` and `get()` report as a `PURGE`. It wins
     * over raw `allow_msg_ttl` / `subject_delete_marker_ttl` keys beside it. The server judges the value; one
     * that drops the fields (before 2.11) fails the call with an UnsupportedFeatureException, and the bucket exists
     * without markers.
     *
     * `history` (and the raw `max_msgs_per_subject` key, checked the same way) must be an int from 1 to 64
     * (ADR-8); `0` or `null` means `1`. Anything else - a negative int, one above 64, or a non-int such as a
     * string, a float or a bool - is refused with a `JetStreamException` before any request is sent.
     *
     * A new bucket gets no description unless `$options` gives one, as in nats.go, so that nats.go's `CreateKeyValue`
     * and `nats kv add` accept a bucket this client made. An existing bucket that differs only in its description is
     * accepted when `$options` has no `description` (#394), whether another client or an earlier release of this one
     * (which gave every bucket the description "KV bucket <name>") made it: on err_code 10058, create() reads the
     * bucket (STREAM.INFO) and, when it has a description, sends the same STREAM.CREATE once more with that
     * description and nothing else changed. The server judges every other field again, so a bucket with another config
     * is still refused with 10058 and stays as it is. A `description` in `$options` must match the bucket's.
     *
     * A mirror or sourced bucket gets nats.go's duplicate window unless `$options` gives a `duplicate_window` (#399):
     * 2 minutes, or the `ttl` when that is shorter. nats.go's `CreateKeyValue` and `nats kv add` send it for every
     * bucket, and the server does not fill it in for a mirror (any release) or, since nats-server 2.14, for a stream
     * with sources, so without it such a bucket would differ from the one nats.go makes. It also matches a sourced
     * bucket that an earlier release made on nats-server 2.10 to 2.12, where the server filled in 2 minutes, after an
     * upgrade to 2.14 or later. A plain bucket gets no window from the client: the server stores the same 2 minutes,
     * and a server whose `duplicate_window` limit is below 2 minutes still creates it. On such a server, create(),
     * updateBucket() and createOrUpdateBucket() of a mirror or sourced bucket, existing ones included, are refused
     * with err_code 10052 when `$options` gives no `duplicate_window` and no `ttl` within the limit, as nats.go's
     * create is: the server checks the limit before it compares configs, so no fallback runs. Pass the bucket's own
     * window: 0 sends what earlier releases sent (the server reads it as no window), except for a sourced bucket an
     * earlier release made on 2.10 to 2.12 that 2.14 or later runs now, which needs the window in its stream config.
     *
     * The same fallback accepts a mirror or sourced bucket stored without a window, as an earlier release of this
     * client made them (a mirror on any server, a sourced bucket on 2.14 and later): when `$options` has no
     * `duplicate_window` and the bucket's is missing or 0, the second STREAM.CREATE leaves the window out, together
     * with the description correction above when that applies too. It is one retry with every correction that
     * applies, never a second one, and no STREAM.UPDATE. A bucket with another window is still refused with 10058.
     *
     * A mirror bucket has no subjects of its own, and each of its STREAM.CREATEs goes out without the `subjects` key,
     * as nats.go and `nats kv add` send it, and on 10058 once more with `"subjects":[]` and nothing else changed (#401,
     * {@see JetStreamContext::createStream()}). The server stores a mirror without the list, so after a restart and in
     * a cluster it no longer matches `[]`; the second form matches a mirror bucket an earlier release made, on a server
     * that has not restarted since. The fallback above runs once both forms are refused. On a server that has not
     * restarted since the bucket was made, create() of an existing mirror bucket sends one request when this release
     * made it, two when 2.51.3 made it, and five when 2.51.2 or earlier made it (both forms, the lookup, then both
     * forms without the window); after a restart, and in a cluster, it sends four (both forms, the lookup, then the
     * create without the key and without the window, which the server drops from a mirror there).
     *
     * @param array<string,mixed> $options
     * @return Future<StreamInfo>
     */
    public function create(array $options = []): Future
    {
        return $this->changeBucket(
            $options,
            fn(array $subjects, array $config): Future => $this->createBucketStream(
                $this->jetStream,
                $this->streamName(),
                $subjects,
                $config,
                !array_key_exists('duplicate_window', $options),
            ),
        );
    }

    /**
     * Changes the config of this existing bucket (ADR-8 UpdateKeyValue, nats.go `UpdateKeyValue()`, #388): builds the
     * stream config from `$options` exactly as {@see create()} does (the KV defaults, the KV option names,
     * `limit_marker_ttl`, `mirror` and `sources`, and the duplicate window of a mirror or sourced bucket, #399) and sends
     * it as STREAM.UPDATE. A bucket that does not exist is refused with err_code 10059 ("stream not found"), and nothing
     * is created.
     *
     * `$options` is the bucket's whole config, not a patch, as in nats.go: an option left out goes back to create()'s
     * default (`history` back to 1, no `ttl`, no markers, no description), so pass every option the bucket should keep.
     * A `description` left out clears the bucket's, the description "KV bucket <name>" that an earlier release of this
     * client gave every bucket included, as nats.go's `UpdateKeyValue` does (#394). The server judges what may change,
     * and its refusal is its JetStreamException with its err_code; the bucket stays as it was.
     * For example another `storage` and `deny_delete: false` are refused with err_code 10052, and a mirror of another
     * origin with 10055.
     *
     * Limit markers: on nats-server 2.11 and later, an update that leaves `limit_marker_ttl` out of a bucket that has
     * markers asks to turn message TTLs off, and is refused with err_code 10052 ("message TTL status can not be
     * disabled"). To turn the markers off and keep per-key TTLs, pass `'allow_msg_ttl' => true` without
     * `limit_marker_ttl`; the server never turns message TTLs off again. A 2.10 server applies the update without the
     * marker fields (the other changes take effect), and the call then fails with an UnsupportedFeatureException for
     * `allow_msg_ttl`.
     *
     * A mirror bucket: pass its `mirror` again. On nats-server 2.12 and later, an update of a mirror bucket without
     * `mirror` turns it into a standalone bucket with its own subjects that no longer follows its origin, and that
     * cannot be undone. The records the mirror had copied under the origin's subjects stay there, so after such an
     * update the handle does not find them, although the stream still holds them. 2.10 and 2.11 refuse the update
     * without `mirror` with err_code 10055. Nothing guards against it, as in nats.go.
     *
     * After a successful update, the handle's read and write prefixes follow the new config, as after create(): with
     * `mirror` the writes go through to the origin, without it the handle uses the bucket's own subjects. A refused
     * update leaves them as they were.
     *
     * @param array<string,mixed> $options
     * @return Future<StreamInfo>
     */
    public function updateBucket(array $options = []): Future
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
     * Creates this bucket, or changes its config when it exists (ADR-8 CreateOrUpdateKeyValue, nats.go
     * `CreateOrUpdateKeyValue()`, #388): sends the config {@see create()} builds from `$options` as STREAM.CREATE and,
     * when the server answers err_code 10058 (the bucket exists with another config), the same config as STREAM.UPDATE
     * ({@see JetStreamContext::createOrUpdateStream()}; nats.go tries the update first). `$options` is the bucket's
     * whole config, and an existing bucket is changed by the rules of {@see updateBucket()}, the mirror promotion
     * included. The handle's prefixes follow the confirmed config, as after create().
     *
     * @param array<string,mixed> $options
     * @return Future<StreamInfo>
     */
    public function createOrUpdateBucket(array $options = []): Future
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
     * Sends the bucket's stream config, built from `$options` by {@see bucketStreamConfig()}, with `$send`, then points
     * the handle's prefixes at the config the server confirmed. Shared by {@see create()}, {@see updateBucket()} and
     * {@see createOrUpdateBucket()}, so that the three never send different configs for the same options.
     *
     * @param array<string,mixed> $options
     * @param \Closure(list<string>, array<string,mixed>): Future<StreamInfo> $send Sends the subjects and the rest of
     *        the config.
     * @return Future<StreamInfo>
     */
    private function changeBucket(array $options, \Closure $send): Future
    {
        return async(function () use ($options, $send): StreamInfo {
            [$subjects, $config, $mirror] = $this->bucketStreamConfig($options);

            $info = $send($subjects, $config)->await();

            // A handle must never carry mirror prefixes from a configuration the server did not
            // confirm - and, symmetrically, a FAILED create() or update must never disturb prefixes
            // the server DID confirm earlier (via a prior create(), update or bind()): a working mirror
            // handle whose re-create or update fails would otherwise go silently blind (reads at the
            // wrong subjects, writes into a stream that ingests nothing). So the reset happens only
            // HERE, after the await proved the new configuration, atomically with the re-apply -
            // no suspension point separates them, mirroring bind()'s reset placement
            // (nats.go builds the KV handle only from a successful create - mapStreamToKVS parity).
            // An update without `mirror` that promoted a mirror (nats-server 2.12+) leaves the
            // handle on the bucket's own subjects, which the promoted stream now has.
            $this->readPrefix = null;
            $this->writePrefix = null;
            $this->writePrefixIsExternal = false;
            if ($mirror !== null) {
                // The mirror is CONFIRMED server-side: this handle now fronts it - writes go
                // through to the ORIGIN bucket's subjects (the mirror stream ingests nothing
                // itself), reads go where the mirror keeps its records. bind() applies the same
                // resolution for attached handles.
                $this->applyMirrorPrefixes($mirror);
            }

            return $info;
        });
    }

    /**
     * Builds the KV stream config for `$options`: the KV defaults, the KV option names mapped by
     * {@see mapKvOptions()}, and `mirror` / `sources` translated to their backing streams.
     *
     * @param array<string,mixed> $options
     * @return array{0: list<string>, 1: array<string,mixed>, 2: array<string,mixed>|null} The subjects, the rest of
     *         the config, and the translated mirror (null without one).
     */
    private function bucketStreamConfig(array $options): array
    {
        $defaults = [
            'max_msgs_per_subject' => 1,
            'allow_direct' => true,
            'allow_rollup_hdrs' => true,
            'deny_delete' => true,
            'discard' => 'new',
        ];

        $mapped = $this->mapKvOptions($options);

        // Mirror/source KV buckets reference other buckets by name; translate them to the backing
        // `KV_`-prefixed stream names (#62). A mirrored bucket defines no subjects of its own and
        // gets mirror_direct; a sourced bucket keeps its own subjects and each source gets the
        // ADR-57 subject transform re-subjecting copied records into THIS bucket's prefix -
        // without it, sourced entries sit in the stream under the origin subject where every
        // read/watch path (filtered on this bucket's prefix) is blind to them (nats.go parity).
        $subjects = ['$KV.' . $this->bucket . '.>'];
        $mirror = null;
        if (isset($mapped['mirror'])) {
            $mirror = $this->kvMirrorConfig($mapped['mirror']);
            $mapped['mirror'] = $mirror;
            // nats.go CreateKeyValue parity: mirrors answer origin DIRECT.GET traffic.
            $mapped['mirror_direct'] ??= true;
            $subjects = [];
        }
        if (isset($mapped['sources']) && is_array($mapped['sources'])) {
            $mapped['sources'] = array_values(array_map(
                fn(string|array $source): array => $this->kvSourceConfig($source),
                $mapped['sources'],
            ));
        }

        $config = array_merge($defaults, $mapped);

        // nats.go CreateKeyValue parity (#399): nats.go sends a duplicate window of 2 minutes, or the bucket's TTL when
        // that is shorter, for every bucket. The server fills in the same default for a plain stream, but not for a
        // mirror (any release) and, since nats-server 2.14, not for a stream with sources either: there the window is
        // sent, so that such a bucket is stored as nats.go makes it. A plain bucket gets no key, so that a server whose
        // duplicate window limit is below 2 minutes still creates it. A caller's own `duplicate_window`, 0 included, is
        // sent as given.
        $sourced = isset($config['sources']) && is_array($config['sources']) && $config['sources'] !== [];
        if (($mirror !== null || $sourced) && !array_key_exists('duplicate_window', $options)) {
            $maxAge = $config['max_age'] ?? null;
            $config['duplicate_window'] = is_int($maxAge) && $maxAge > 0 && $maxAge < self::DEFAULT_DUPLICATE_WINDOW_NS
                ? $maxAge
                : self::DEFAULT_DUPLICATE_WINDOW_NS;
        }

        // ADR-8: a bucket's history per key is 1 to 64, and 1 when the user gives none. `history`
        // and the raw `max_msgs_per_subject` key both land here (mapKvOptions() renames the former),
        // so this one check covers both names for create(), updateBucket() and createOrUpdateBucket().
        // nats.go and async-nats map 0 to 1 the same way and refuse anything above 64 before sending
        // any stream request; unlike async-nats, a negative value is refused here rather than mapped to 1,
        // since -1 means "unlimited" in a stream config and a caller may ask for it on purpose.
        $history = $config['max_msgs_per_subject'];
        if ($history === null || $history === 0) {
            $config['max_msgs_per_subject'] = 1;
        } elseif (!is_int($history) || $history < 1 || $history > 64) {
            throw new JetStreamException(sprintf(
                'Invalid KV history %s: it must be an int from 1 to 64 (ADR-8); 0 or null means 1',
                is_int($history) ? $history : get_debug_type($history),
            ));
        }

        return [$subjects, $config, $mirror];
    }

    /**
     * Normalizes a KV SOURCE entry per nats.go/ADR-57: the referenced bucket becomes the backing
     * `KV_`-prefixed stream name, a `domain` is converted to the external API prefix, and - unless
     * the caller supplied its own `subject_transforms` (full-control pass-through: the name is then
     * used as-is, allowing non-KV streams) - the mandatory KV transform is attached so sourced
     * records are re-subjected into THIS bucket's prefix:
     * `{src: "$KV.<srcBucket>.>", dest: "$KV.<thisBucket>.>"}`. The transform is skipped only for an
     * external source of the SAME bucket name, whose subjects already match (nats.go rule). A `filter_subject`
     * on a source that would get the transform is refused with a `JetStreamException`: the server takes one or
     * the other.
     *
     * Name resolution: the `bucket` alias explicitly declares a KV BUCKET (nats.go has no such
     * alias), so its value is `KV_`-prefixed UNCONDITIONALLY - a bucket legitimately named `KV_x`
     * maps to its backing stream `KV_KV_x`, never to bucket x's stream. A bare-string entry and the
     * `name` key follow nats.go's ambiguous stream-name semantics instead: a value already starting
     * with `KV_` is taken as the backing stream name itself (idempotent, no double prefix).
     *
     * @param string|array<string,mixed> $source
     * @return array<string,mixed>
     */
    private function kvSourceConfig(string|array $source): array
    {
        if (is_string($source)) {
            $source = ['name' => $source];
        }

        $bucketAlias = null;
        if (isset($source['bucket'])) {
            $bucketAlias = (string) $source['bucket'];
            $source['name'] = 'KV_' . $bucketAlias;
            unset($source['bucket']);
        }

        $source = $this->convertKvDomain($source);

        // Caller-supplied transforms pass through verbatim - full control of the source (e.g. a
        // non-KV stream); the name is NOT KV_-prefixed in this branch (nats.go jetstream parity).
        // The `bucket` alias was already translated to its backing stream name above.
        if (isset($source['subject_transforms']) && $source['subject_transforms'] !== []) {
            return $source;
        }

        if ($bucketAlias !== null) {
            $sourceBucket = $bucketAlias;
        } else {
            $name = (string) ($source['name'] ?? '');
            if (str_starts_with($name, 'KV_')) {
                $sourceBucket = substr($name, 3);
            } else {
                $sourceBucket = $name;
                $source['name'] = 'KV_' . $name;
            }
        }

        if (!isset($source['external']) || $sourceBucket !== $this->bucket) {
            // The server takes subject transforms or a filter for a source, never both. 2.10 and 2.11 do not check
            // that for a source in another domain and create a bucket that stays empty, so refuse it here (#441).
            if (($source['filter_subject'] ?? '') !== '') {
                throw new JetStreamException(sprintf(
                    'A KV source cannot set filter_subject (source KV_%s): the client adds a subject transform to it, '
                    . 'and the server takes one or the other. Use subject_transforms instead, with a dest that starts '
                    . 'with "$KV.%s."',
                    $sourceBucket,
                    $this->bucket,
                ));
            }

            $source['subject_transforms'] = [[
                'src' => '$KV.' . $sourceBucket . '.>',
                'dest' => '$KV.' . $this->bucket . '.>',
            ]];
        }

        return $source;
    }

    /**
     * Normalizes a KV MIRROR entry: resolves the origin's backing `KV_`-prefixed stream name and
     * converts a `domain` to the external API prefix. Unlike sources, a mirror gets NO subject
     * transforms - mirrored records keep the ORIGIN's subjects, which is why the runtime prefixes
     * are re-resolved via {@see applyMirrorPrefixes()} (nats.go parity).
     *
     * Name resolution matches {@see kvSourceConfig()}: the `bucket` alias declares a KV BUCKET and
     * is prefixed unconditionally (bucket `KV_x` mirrors stream `KV_KV_x`), while a bare string and
     * the `name` key keep nats.go's stream-name semantics (a `KV_`-prefixed value is already the
     * backing stream name).
     *
     * @param string|array<string,mixed> $mirror
     * @return array<string,mixed>
     */
    private function kvMirrorConfig(string|array $mirror): array
    {
        if (is_string($mirror)) {
            $mirror = ['name' => $mirror];
        }

        if (isset($mirror['bucket'])) {
            $mirror['name'] = 'KV_' . (string) $mirror['bucket'];
            unset($mirror['bucket']);
        } else {
            $name = (string) ($mirror['name'] ?? '');
            if (!str_starts_with($name, 'KV_')) {
                $mirror['name'] = 'KV_' . $name;
            }
        }

        return $this->convertKvDomain($mirror);
    }

    /**
     * Converts a mirror/source `domain` shorthand to the external JetStream API prefix
     * (`external: {api: "$JS.<domain>.API"}`), rejecting entries that set both (nats.go parity).
     *
     * @param array<string,mixed> $entry
     * @return array<string,mixed>
     */
    private function convertKvDomain(array $entry): array
    {
        $domain = $entry['domain'] ?? null;
        if (!is_string($domain) || $domain === '') {
            return $entry;
        }

        if (isset($entry['external'])) {
            throw new JetStreamException('A KV mirror/source cannot set both domain and external');
        }

        unset($entry['domain']);
        $entry['external'] = ['api' => '$JS.' . $domain . '.API'];

        return $entry;
    }

    /**
     * Resolves the read/write subject prefixes for a mirror bucket from its mirror config. The mirror
     * stream ingests no subjects of its own, so
     *   - writes (put/create/update/delete/purge) always go through to the origin - via
     *     `<external api>.$KV.<origin>.` cross-domain, or `$KV.<origin>.` same-domain (the origin
     *     stream, not the mirror, stores them; the mirror replicates them back), as nats.go's
     *     mapStreamToKVS does;
     *   - reads ask the local mirror stream for the subjects it stores the records under: the
     *     ORIGIN's `$KV.<origin>.`, in the same domain or another, unless the `dest` of a subject
     *     transform puts them under this bucket's own `$KV.<bucket>.`. This differs from nats.go,
     *     which takes the origin's prefix for an external mirror only, whatever its transforms (#435).
     *
     * @param array<string,mixed> $mirror
     */
    private function applyMirrorPrefixes(array $mirror): void
    {
        $origin = (string) ($mirror['name'] ?? '');
        if (str_starts_with($origin, 'KV_')) {
            $origin = substr($origin, 3);
        }

        if ($origin === '') {
            return;
        }

        $externalApi = null;
        if (isset($mirror['external']) && is_array($mirror['external'])) {
            $api = $mirror['external']['api'] ?? null;
            if (is_string($api) && $api !== '') {
                $externalApi = $api;
            }
        }

        if ($externalApi !== null) {
            $this->writePrefix = rtrim($externalApi, '.') . '.$KV.' . $origin . '.';
            $this->writePrefixIsExternal = true;
        } else {
            $this->writePrefix = '$KV.' . $origin . '.';
        }

        $this->readPrefix = '$KV.' . $origin . '.';
        foreach ((array) ($mirror['subject_transforms'] ?? []) as $transform) {
            if (is_array($transform) && str_starts_with((string) ($transform['dest'] ?? ''), '$KV.' . $this->bucket . '.')) {
                $this->readPrefix = null;
            }
        }
    }

    /**
     * Binds this handle to the EXISTING bucket's server-side configuration: fetches STREAM.INFO,
     * sanity-checks the stream is KV-shaped (nats.go ErrBadBucket parity), and resolves the mirror
     * read/write prefixes when the stream is a mirror. Required for a handle ATTACHED to a mirror
     * bucket created elsewhere - without it, writes would target this bucket's own prefix, which no
     * stream ingests (503), and reads would miss the records the mirror keeps under the origin's subjects.
     * create(), updateBucket() and createOrUpdateBucket() apply the same resolution from their own config, so
     * their handles need no bind().
     *
     * @return Future<self>
     */
    public function bind(): Future
    {
        return async(function (): self {
            $info = $this->jetStream->getStream($this->streamName())->await();

            /** @var array<string,mixed> $config */
            $config = is_array($info->raw['config'] ?? null) ? $info->raw['config'] : [];

            if ((int) ($config['max_msgs_per_subject'] ?? 0) < 1) {
                throw new JetStreamException(sprintf(
                    'Stream "%s" is not a KV bucket (max_msgs_per_subject < 1)',
                    $this->streamName(),
                ));
            }

            // Re-resolve from the CONFIRMED server config: clear first so a handle previously
            // fronting a mirror (created or bound earlier) drops its stale prefixes when the
            // stream it re-binds to is no longer a mirror.
            $this->readPrefix = null;
            $this->writePrefix = null;
            $this->writePrefixIsExternal = false;
            if (isset($config['mirror']) && is_array($config['mirror'])) {
                $this->applyMirrorPrefixes($config['mirror']);
            }

            return $this;
        });
    }

    /**
     * Deletes the underlying KV stream.
     *
     * @return Future<bool>
     */
    public function deleteBucket(): Future
    {
        return $this->jetStream->deleteStream($this->streamName());
    }

    /**
     * Puts a value for the provided key, optionally with a per-key TTL after which the entry expires
     * (`Nats-TTL`; requires the bucket/stream to be created with `allow_msg_ttl`, which `limit_marker_ttl` sets). The
     * TTL accepts an integer number of seconds, a Go duration string, or "never".
     *
     * @param int|string|null $ttl Optional per-key TTL.
     * @return Future<PubAck>
     */
    public function put(string $key, string $value, int|string|null $ttl = null): Future
    {
        return async(function () use ($key, $value, $ttl): PubAck {
            $this->assertValidKey($key);

            return $this->jetStream->publish($this->writeSubjectForKey($key), $value, ttl: $ttl)->await();
        });
    }

    /**
     * Updates a key only when expected last revision matches.
     *
     * A revision conflict throws a {@see JetStreamException} with code 400 and err_code 10071
     * ({@see ApiErrCode::STREAM_WRONG_LAST_SEQUENCE}) on every bucket. On a replicated bucket the server may refuse it
     * with err_code 10164 ({@see ApiErrCode::STREAM_WRONG_LAST_SEQUENCE_CONSTANT}) instead: that error is in
     * `getPrevious()`.
     *
     * @return Future<PubAck>
     */
    public function update(string $key, string $value, int $expectedRevision): Future
    {
        return async(function () use ($key, $value, $expectedRevision): PubAck {
            $this->assertValidKey($key);
            if ($expectedRevision <= 0) {
                throw new JetStreamException('Expected revision must be greater than zero');
            }

            return $this->publishWithHeadersAck(
                $this->writeSubjectForKey($key),
                $value,
                ['Nats-Expected-Last-Subject-Sequence' => (string) $expectedRevision],
            )->await();
        });
    }

    /**
     * Marks a key as deleted, optionally with a tombstone TTL after which the delete marker itself
     * ages out (`Nats-TTL`; requires `allow_msg_ttl` on the bucket/stream, which `limit_marker_ttl` sets).
     *
     * @param int|string|null $tombstoneTtl Optional TTL for the delete marker.
     * @param int|null $expectedRevision Optional compare-and-delete: only delete when this is the key's
     *                                   current revision (else the server rejects with a JetStreamException,
     *                                   400 / err_code 10071 on every bucket; on a replicated bucket the
     *                                   server's err_code 10164 is in `getPrevious()`).
     * @return Future<PubAck>
     */
    public function delete(string $key, int|string|null $tombstoneTtl = null, ?int $expectedRevision = null): Future
    {
        return async(function () use ($key, $tombstoneTtl, $expectedRevision): PubAck {
            $this->assertValidKey($key);

            $headers = ['KV-Operation' => 'DEL'];
            if ($tombstoneTtl !== null) {
                $headers['Nats-TTL'] = MessageTtl::format($tombstoneTtl);
            }
            if ($expectedRevision !== null) {
                $headers['Nats-Expected-Last-Subject-Sequence'] = (string) $expectedRevision;
            }

            return $this->publishWithHeadersAck($this->writeSubjectForKey($key), '', $headers)->await();
        });
    }

    /**
     * Purges key history and writes a purge marker, optionally with a tombstone TTL after which the
     * purge marker itself ages out (`Nats-TTL`; requires `allow_msg_ttl` on the bucket/stream, which
     * `limit_marker_ttl` sets).
     *
     * @param int|string|null $tombstoneTtl Optional TTL for the purge marker.
     * @param int|null $expectedRevision Optional compare-and-purge: only purge when this is the key's
     *                                   current revision (else the server rejects with a JetStreamException,
     *                                   400 / err_code 10071 on every bucket; on a replicated bucket the
     *                                   server's err_code 10164 is in `getPrevious()`).
     * @return Future<PubAck>
     */
    public function purge(string $key, int|string|null $tombstoneTtl = null, ?int $expectedRevision = null): Future
    {
        return async(function () use ($key, $tombstoneTtl, $expectedRevision): PubAck {
            $this->assertValidKey($key);

            $headers = ['KV-Operation' => 'PURGE', 'Nats-Rollup' => 'sub'];
            if ($tombstoneTtl !== null) {
                $headers['Nats-TTL'] = MessageTtl::format($tombstoneTtl);
            }
            if ($expectedRevision !== null) {
                $headers['Nats-Expected-Last-Subject-Sequence'] = (string) $expectedRevision;
            }

            return $this->publishWithHeadersAck($this->writeSubjectForKey($key), '', $headers)->await();
        });
    }

    /**
     * Loads the latest entry for a key.
     *
     * Returns null only when the key has no record at all (never written, or its history was purged
     * out). When the latest record is a delete/purge marker the entry is still returned, with
     * operation `DEL`/`PURGE` and a null value - inspect `$entry->operation` to tell a live value from
     * a tombstone. (`getAll()`, by contrast, omits deleted keys entirely.)
     *
     * Any replica may answer (Direct Get), and it can be a moment behind the leader: on a replicated bucket, or one
     * that has a mirror, a get() right after an acknowledged write can return null or the entry from before it.
     * {@see getRevision()} with the write's sequence asks the leader (#429).
     *
     * A bucket whose stream does not exist (never created, or deleted since this handle was made) is
     * not a missing key: the read fails with a {@see JetStreamException} with code 404 and err_code
     * {@see ApiErrCode::STREAM_NOT_FOUND} (#303).
     *
     * @return Future<KeyValueEntry|null>
     */
    public function get(string $key): Future
    {
        return async(function () use ($key): ?KeyValueEntry {
            $this->assertValidKey($key);

            // Read the latest record via the Direct Get API (served by any replica, not just the
            // leader), consistent with getAll(). Direct Get returns the stored value as the message
            // body with Nats-* (and KV-Operation) headers; a 404 means the key does not exist.
            try {
                $message = $this->jetStream
                    ->directGetLastMessageForSubject($this->streamName(), $this->subjectForKey($key))
                    ->await();
            } catch (JetStreamException $e) {
                if ($e->getCode() === 404) {
                    return null;
                }

                if ($e->getCode() === 503) {
                    // Direct Get unavailable (allow_direct disabled / legacy stream); fall back to the
                    // leader STREAM.MSG.GET path so reads still work on interop buckets.
                    return $this->getViaStreamMessage($key);
                }

                throw $e;
            }

            $headers = NatsHeaders::fromWireBlock($message->rawHeaders);
            $operation = $this->operationFromHeaders($headers);
            $revision = isset($headers['Nats-Sequence']) ? (int) $headers['Nats-Sequence'] : null;

            return $this->buildEntry($key, $message->payload, $operation, $revision);
        });
    }

    /**
     * Loads a specific historical revision (stream sequence) of a key. Returns null when no message
     * exists at that sequence, or when the message at that sequence belongs to a different key.
     * Mirrors nats.go / nats.java `KeyValue.GetRevision` (#33). A bucket whose stream does not exist
     * fails as {@see get()} does.
     *
     * @return Future<KeyValueEntry|null>
     */
    public function getRevision(string $key, int $revision): Future
    {
        return async(function () use ($key, $revision): ?KeyValueEntry {
            $this->assertValidKey($key);
            if ($revision <= 0) {
                throw new JetStreamException('Revision must be greater than zero');
            }

            try {
                $message = $this->jetStream->getStreamMessage($this->streamName(), $revision)->await();
            } catch (JetStreamException $e) {
                if ($e->getCode() === 404 && $e->getErrCode() !== ApiErrCode::STREAM_NOT_FOUND) {
                    return null;
                }

                throw $e;
            }

            // A sequence is global to the stream: ensure it actually stores this key's subject.
            if ($message->subject !== $this->subjectForKey($key)) {
                return null;
            }

            $headers = NatsHeaders::fromWireBlock($message->rawHeaders);

            return $this->buildEntry($key, $message->payload, $this->operationFromHeaders($headers), $revision);
        });
    }

    /**
     * Resolves the KV operation for a record. A server-written subject delete-marker
     * (`Nats-Marker-Reason`: MaxAge/Remove/Purge, ADR-43) carries no `KV-Operation`; it is treated as
     * a PURGE tombstone so a reader/watcher sees a deletion rather than a live empty value.
     *
     * @param array<int|string,string> $headers A map from {@see NatsHeaders::fromWireBlock()}.
     */
    private function operationFromHeaders(array $headers): string
    {
        if (($headers['Nats-Marker-Reason'] ?? '') !== '') {
            return 'PURGE';
        }

        return strtoupper((string) ($headers['KV-Operation'] ?? 'PUT'));
    }

    private function buildEntry(string $key, string $value, string $operation, ?int $revision): KeyValueEntry
    {
        return new KeyValueEntry(
            bucket: $this->bucket,
            key: $key,
            value: $operation === 'DEL' || $operation === 'PURGE' ? null : $value,
            operation: $operation,
            revision: $revision,
        );
    }

    /**
     * createKey()'s read of a key: {@see getViaStreamMessage()}, the leader's answer (#434). When that request is
     * refused - a permission violation, or a 503 such as that of a subject the account does not import - it is
     * {@see get()}'s answer, and any other failure is thrown.
     */
    private function readAtLeader(string $key): ?KeyValueEntry
    {
        try {
            return $this->getViaStreamMessage($key);
        } catch (PermissionViolationException|JetStreamException $refused) {
            if ($refused instanceof JetStreamException && $refused->getCode() !== 503) {
                throw $refused;
            }

            return $this->get($key)->await();
        }
    }

    /**
     * Leader STREAM.MSG.GET read of a key's latest record: createKey()'s read, and get()'s fallback when
     * Direct Get is unavailable (allow_direct disabled or a server without Direct Get support). Returns
     * null when the key does not exist; the 404 of a stream that does not exist (err_code 10059) is thrown.
     */
    private function getViaStreamMessage(string $key): ?KeyValueEntry
    {
        $subject = $this->jetStream->apiSubject(JetStreamApi::STREAM_MSG_GET_PREFIX) . $this->streamName();
        $payload = json_encode(['last_by_subj' => $this->subjectForKey($key)], JSON_THROW_ON_ERROR);
        $data = $this->decodeReply(JetStreamRequest::plain($this->client, $subject, $payload)->payload);

        $error = is_array($data['error'] ?? null) ? $data['error'] : null;
        if ($error !== null && (int) ($error['code'] ?? 0) === 404 && ApiErrCode::fromEnvelope($error) !== ApiErrCode::STREAM_NOT_FOUND) {
            return null;
        }
        $this->throwIfApiError($data);

        /** @var array<string,mixed>|null $message */
        $message = is_array($data['message'] ?? null) ? $data['message'] : null;
        if ($message === null) {
            return null;
        }

        $encoded = (string) ($message['data'] ?? '');
        $value = $encoded === '' ? '' : base64_decode($encoded, true);
        if ($value === false) {
            throw new JetStreamException('Malformed KV payload for key ' . $key);
        }

        $headers = [];
        $encodedHeaders = (string) ($message['hdrs'] ?? '');
        if ($encodedHeaders !== '') {
            $rawHeaders = base64_decode($encodedHeaders, true);
            if ($rawHeaders !== false) {
                $headers = NatsHeaders::fromWireBlock($rawHeaders);
            }
        }

        $operation = $this->operationFromHeaders($headers);
        $revision = isset($message['seq']) ? (int) $message['seq'] : null;

        return $this->buildEntry($key, $value, $operation, $revision);
    }

    /**
     * Watches keys using wildcard pattern and forwards entries to a callback.
     *
     * With `$options = null` only updates published after the watch starts are delivered
     * (deliver_policy=new); pass a {@see KeyWatchOptions} instance (even with no flags) to replay the
     * current value of every matching key first (last_per_subject), or to select history / meta-only /
     * resume-from-revision / ignore-deletes and an end-of-initial-data signal.
     *
     * `$pattern` is one key pattern or a non-empty list of them (ADR-8 revision 6, nats.go
     * `WatchFiltered()`), all followed by one ordered consumer, so their updates arrive in stream
     * order. One pattern is sent as the consumer's `filter_subject`; several as `filter_subjects`,
     * which needs NATS 2.10+ (an older server's reply fails the call with an
     * {@see \IDCT\NATS\Exception\UnsupportedFeatureException}). Each pattern is checked before anything
     * is sent ({@see assertValidKeyPattern()}). Patterns that overlap are left to the server: it refuses
     * some with err_code 10138.
     *
     * @param callable(KeyValueEntry):void $handler
     * @param string|list<string> $pattern
     * @return Future<int> The watch handle sid. The watch rides an ordered consumer whose automatic
     *         recreates rotate the internal sid, so stop it with
     *         {@see JetStreamContext::stopOrderedConsumer()} - a plain `unsubscribe($sid)` only
     *         works until the first recreate.
     */
    public function watch(callable $handler, string|array $pattern = '>', ?KeyWatchOptions $options = null): Future
    {
        return async(function () use ($handler, $pattern, $options): int {
            [$filter, $filterOptions] = $this->consumerFilterFor($pattern);

            // Default (no options) preserves the original live-updates-only behavior (deliver_policy=new,
            // ack-free). Options select history/last-per-subject replay, meta-only, resume-from-revision,
            // delete suppression, and an end-of-initial-data signal.
            $consumerOptions = $options?->toConsumerConfig()
                ?? ['deliver_policy' => 'new', 'ack_policy' => 'none'];
            // Pin the idle-heartbeat interval this watch requests (KeyWatchOptions::$idleHeartbeat may
            // override it; subscribeOrderedConsumer would otherwise apply its own default). The interval
            // drives the ordered consumer's missed-heartbeat watchdog (#113): after two intervals with
            // no inbound frame at all (data, heartbeat or flow control) the consumer counts as silent or
            // reaped, so the watch is RECREATED and resumes just after the last delivered revision
            // instead of staying quiet forever. An error reaches the client only if every recreate
            // attempt fails. Heartbeats are status-100 control frames, filtered before delivery.
            $consumerOptions['idle_heartbeat'] ??= self::WATCH_IDLE_HEARTBEAT_NS;
            $ignoreDeletes = $options !== null && $options->ignoreDeletes;
            $onCaughtUp = $options?->onCaughtUp;
            $caughtUpFired = false;

            // Deliver via an ORDERED JetStream push consumer (not a plain ephemeral): each update
            // carries its stream sequence - i.e. the KV revision - and the ordered machinery adds
            // what a lossless watch requires (nats.go KeyWatcher parity): consumer-sequence gap
            // detection with recreate-from-lastStreamSeq+1 (once a delivery has fixed a resume
            // point, a slow-consumer drop or reconnect window is REPLAYED instead of becoming a
            // silent permanent gap - ack-none deliveries are never redelivered on their own; a
            // recreate BEFORE the first delivery re-applies the initial policy, matching nats.go's
            // no-cursor reset), flow control, and watchdog-driven recreation of a silent/reaped
            // consumer. Stop a watch with stopOrderedConsumer($sid): recreates rotate the internal
            // sid, so a plain unsubscribe() only works until the first recreate.
            $idleHeartbeat = $consumerOptions['idle_heartbeat'];
            unset($consumerOptions['idle_heartbeat']);

            return $this->jetStream->subscribeOrderedConsumer(
                $this->streamName(),
                function (NatsMessage $message) use ($handler, $ignoreDeletes, $onCaughtUp, &$caughtUpFired): void {
                    $key = $this->keyFromSubject($message->subject);
                    if ($key === null) {
                        return;
                    }

                    // The common KV put carries no headers, so this parse is a free early return. For
                    // headered deliveries (DEL/PURGE tombstones, TTL puts) it re-parses the block the
                    // push dispatch already parsed for its control-frame check: threading that parse
                    // through would change the public callable(NatsMessage):void handler contract of
                    // subscribeOrderedConsumer, so the rare double parse stays (#139). The two
                    // reply-subject parses below also stay separate: streamSequenceOf() yields null
                    // for a malformed $JS.ACK sequence token where JsMessageMetadata (int)-casts it,
                    // and the metadata parse only runs until the caught-up signal has fired.
                    $headers = NatsHeaders::fromWireBlock($message->rawHeaders);
                    $operation = $this->operationFromHeaders($headers);
                    $isDelete = $operation === 'DEL' || $operation === 'PURGE';

                    if (!($ignoreDeletes && $isDelete)) {
                        $handler(new KeyValueEntry(
                            bucket: $this->bucket,
                            key: $key,
                            value: $isDelete ? null : $message->payload,
                            operation: $operation,
                            revision: $this->jetStream->streamSequenceOf($message),
                        ));
                    }

                    // End-of-initial-data signal: fire once when the replay has caught up to the
                    // current end of the stream (this delivery reports no further pending messages).
                    if ($onCaughtUp !== null && !$caughtUpFired) {
                        // Use the null-tolerant metadata parse: a non-conformant delivery without a
                        // parseable $JS.ACK subject must NOT throw out of the shared dispatch loop and
                        // tear down every subscription on the connection (#90) - skip the check instead.
                        $metadata = JsMessageMetadata::fromMessage($message);
                        if ($metadata !== null && $metadata->numPending === 0) {
                            $caughtUpFired = true;
                            $onCaughtUp();
                        }
                    }
                },
                filterSubject: $filter,
                idleHeartbeatNs: is_int($idleHeartbeat) ? $idleHeartbeat : null,
                // Several patterns ride in the overrides as filter_subjects: the ordered consumer keeps
                // its overrides in every recreate, after a gap and after a watchdog stall alike.
                consumerOverrides: $consumerOptions + $filterOptions,
                onConsumerCreated: static function (ConsumerInfo $consumer) use ($onCaughtUp, &$caughtUpFired): void {
                    // End-of-initial-data on an empty / no-match bucket: the consumer starts with nothing
                    // pending, so no delivery will ever arrive to drive the in-handler caught-up check -
                    // fire the signal now instead of leaving a blocked caller hanging (#99).
                    if ($onCaughtUp !== null && !$caughtUpFired && (int) ($consumer->raw['num_pending'] ?? 0) === 0) {
                        $caughtUpFired = true;
                        $onCaughtUp();
                    }
                },
            )->await();
        });
    }

    /**
     * Creates a key only when it does not already exist (exclusive create), mirroring nats.go /
     * nats.java `KeyValue.Create`. A key counts as absent when it was never written or its latest
     * record is a delete/purge tombstone; otherwise a {@see JetStreamException} ("key exists") is
     * thrown. Named `createKey` to avoid colliding with the bucket-level {@see create()}.
     *
     * The "key exists" error is `Key already exists: KEY`, code 400, err_code 10071
     * ({@see ApiErrCode::STREAM_WRONG_LAST_SEQUENCE}) on every bucket, also when another writer
     * wins the race against a tombstone between the re-read and the second attempt. On a replicated
     * bucket the server may refuse a lost race with err_code 10164
     * ({@see ApiErrCode::STREAM_WRONG_LAST_SEQUENCE_CONSTANT}): it is taken as the same conflict, and
     * when it refused the second attempt it is in the `getPrevious()` chain.
     *
     * The re-read asks the leader (`STREAM.MSG.GET`), so a key that was just deleted or purged can be created again at
     * once: a replica that answers a Direct Get can be a moment behind (#434). A user who may not publish to that
     * subject, or whose account does not import it, is answered by {@see get()}.
     *
     * @param int|string|null $ttl Optional per-key TTL (`Nats-TTL`; requires `allow_msg_ttl`, which
     *                             `limit_marker_ttl` sets).
     * @return Future<PubAck>
     */
    public function createKey(string $key, string $value, int|string|null $ttl = null): Future
    {
        return async(function () use ($key, $value, $ttl): PubAck {
            $this->assertValidKey($key);

            // First attempt: exclusive create - succeeds only when the subject has no prior message.
            try {
                return $this->putExpectingSubjectSeq($key, $value, 0, $ttl)->await();
            } catch (JetStreamException $e) {
                if (!$this->isWrongLastSequenceError($e)) {
                    throw $e;
                }
            }

            // The subject already has history. That is allowed only if the latest record is a
            // delete/purge tombstone: recreate the key against that tombstone's revision.
            $entry = $this->readAtLeader($key);
            if ($entry !== null && $entry->operation !== 'DEL' && $entry->operation !== 'PURGE') {
                throw self::keyExistsException($key, null);
            }

            $revision = $entry !== null ? ($entry->revision ?? 0) : 0;

            try {
                return $this->putExpectingSubjectSeq($key, $value, $revision, $ttl)->await();
            } catch (JetStreamException $e) {
                if (!$this->isWrongLastSequenceError($e)) {
                    throw $e;
                }

                // Another writer got in between the re-read and this attempt (#347).
                throw self::keyExistsException($key, $e);
            }
        });
    }

    /**
     * Default no-progress bound (seconds) for the keys() headers-only enumeration replay, mirroring
     * history()'s stall guard: a replay that makes NO progress for the whole interval surfaces as an
     * incomplete-result error rather than a silently truncated key list (#110/#121).
     */
    private const KEYS_TIMEOUT_S = 5.0;

    /**
     * Returns the names of all keys currently present in the bucket (deleted/purged keys excluded),
     * mirroring nats.go / nats.java `KeyValue.Keys()`. Use {@see getAll()} when the values are needed.
     *
     * Enumerates names WITHOUT downloading any value bytes: a `last_per_subject` + `headers_only`
     * ephemeral push consumer replays the latest record of every key carrying only its headers
     * (`KV-Operation`/`Nats-Sequence`), so tombstones are filtered by the `KV-Operation` header alone
     * and no value body crosses the wire (nats.go's `Keys()` uses the same headers-only watcher). The
     * previous `array_keys(getAll())` transferred every value just to discard it (#110). The returned
     * set of names is identical to `array_keys(getAll())`; the order is unspecified, as it was before.
     *
     * A key written while the call runs is replayed again and is listed once; a key whose delete or
     * purge marker reaches the replay is left out. A replay that misses a record or gets one twice - the
     * connection was lost and the server went on, or the replay started again after a restart - fails the
     * call with a {@see JetStreamException} "Key enumeration interrupted": nothing is returned, and the
     * call can be repeated (#430).
     *
     * `$filter` narrows the listing to the keys matching one key pattern or any of a non-empty list
     * of them (ADR-8 revision 6, nats.go `ListKeysFiltered()`): `keys(filter: 'user.>')` replays only
     * those keys' latest records. One pattern is sent as the consumer's `filter_subject`; several as
     * `filter_subjects`, which needs NATS 2.10+ (an older server's reply fails the call with an
     * {@see \IDCT\NATS\Exception\UnsupportedFeatureException}). Each pattern is checked before anything
     * is sent ({@see assertValidKeyPattern()}). Patterns that overlap are left to the server: it refuses
     * some with err_code 10138.
     *
     * @param float|null $progressTimeoutSeconds No-progress bound in seconds (null uses the default).
     * @param string|list<string> $filter A key pattern, or a non-empty list of them; `>` is every key.
     * @return Future<list<string>>
     */
    public function keys(?float $progressTimeoutSeconds = null, string|array $filter = '>'): Future
    {
        $progressTimeoutSeconds ??= self::KEYS_TIMEOUT_S;

        return async(function () use ($progressTimeoutSeconds, $filter): array {
            // The names are array keys, so a key written during the replay, delivered again, is listed once.
            /** @var array<array-key, true> $keys */
            $keys = [];
            $this->replayLatestRecords(
                $filter,
                $progressTimeoutSeconds,
                static function (string $key, string $operation) use (&$keys): void {
                    // Exclude DEL/PURGE tombstones (and server delete-markers) - the same records getAll()
                    // omits - using only the headers; the value body is never fetched. One that follows a live
                    // record of the key, written during the replay, takes the name out again.
                    if ($operation === 'DEL' || $operation === 'PURGE') {
                        unset($keys[$key]);
                    } else {
                        $keys[$key] = true;
                    }
                },
            );

            // PHP makes an array key such as "123" an int.
            return array_map(strval(...), array_keys($keys));
        });
    }

    /**
     * Default age (seconds) below which {@see purgeDeletes()} keeps a delete or purge marker: 30 minutes,
     * nats.go's `DeleteMarkersOlderThan` default.
     */
    private const PURGE_DELETES_OLDER_THAN_S = 1800;

    /**
     * Removes the delete and purge markers that {@see delete()} and {@see purge()} leave behind, with
     * the revisions under them (nats.go / nats.java `KeyValue.PurgeDeletes()`, #368). A marker without
     * a TTL otherwise stays in the bucket's stream until `max_age` removes it, and keeps counting against
     * `max_msgs`, `max_bytes` and the subject count.
     *
     * The call replays the latest record of every key, as {@see keys()} does (headers only), and sends
     * one `STREAM.PURGE` per key whose latest record is a marker - `DEL`, `PURGE`, or a server-written
     * `Nats-Marker-Reason` marker:
     *   - a marker older than `$olderThanSeconds`: `{"filter": <key subject>, "seq": <marker's sequence + 1>}`,
     *     which removes the marker and every earlier record of the key;
     *   - a younger one: `{"filter": <key subject>, "seq": <marker's sequence>}`, which removes the
     *     revisions under the marker and keeps the marker itself, so that a watcher still sees a delete
     *     that just happened; a young marker at stream sequence 1 has nothing under it, so no request is
     *     sent for it at all (nats-server 2.10 and 2.11 would otherwise remove the marker and every later
     *     record of the key for `seq: 1`).
     * Records written after the replay read the bucket are never removed: a new value put on a key
     * between the replay and its purge survives (nats.go purges an old marker with the filter alone,
     * which removes such a value too, and a young one with `keep: 1`, which keeps only the newest
     * record of the key at purge time, #379).
     *
     * A marker's age is the client's wall clock minus the server's store timestamp, as nats.go measures
     * it, so clock skew between the two shifts it.
     *
     * The replay ends - unsubscribed, and its consumer deleted - before the first purge. One that is
     * interrupted or stalls, as in {@see keys()}, throws before any purge is sent, and the call can be
     * repeated (#430). The purges go one at a time, in replay order. A purge the server refuses throws
     * its {@see JetStreamException}: the purges before it stay done, the rest are not sent, and the count
     * of what was removed so far is not returned.
     *
     * A handle that fronts a mirror (made by {@see create()}, {@see updateBucket()} or
     * {@see createOrUpdateBucket()} with `mirror`, or by {@see bind()} to a mirror) is refused with a
     * {@see JetStreamException} before anything is sent: through it the call would clean only the
     * mirror's copies, since a purge of the origin does not reach a mirror. Call it on the origin
     * bucket. A handle attached to a mirror without {@see bind()} is not known to be one.
     *
     * @param int|null $olderThanSeconds Markers younger than this keep themselves (their earlier
     *                                   revisions still go). Null is 1800 (30 minutes); 0 or a negative
     *                                   number removes every marker, whatever its age.
     * @param float|null $progressTimeoutSeconds No-progress bound of the replay, as in {@see keys()}
     *                                           (null uses the default).
     * @return Future<int> The number of records removed: the sum of the server's `purged` counts.
     */
    public function purgeDeletes(?int $olderThanSeconds = null, ?float $progressTimeoutSeconds = null): Future
    {
        $olderThanSeconds ??= self::PURGE_DELETES_OLDER_THAN_S;
        $progressTimeoutSeconds ??= self::KEYS_TIMEOUT_S;

        return async(function () use ($olderThanSeconds, $progressTimeoutSeconds): int {
            // writePrefix is set for every mirror the server confirmed (create(), an update or bind()), and only then.
            if ($this->writePrefix !== null) {
                throw new JetStreamException(sprintf(
                    'purgeDeletes() refused: KV bucket "%s" is a mirror, and a purge of the origin does not reach it; '
                        . 'call purgeDeletes() on the origin bucket',
                    $this->bucket,
                ));
            }

            // Only the markers are kept, not a record for every live key.
            /** @var list<array{key: string, sequence: int, timestampNanos: int}> $markers */
            $markers = [];
            $this->replayLatestRecords(
                '>',
                $progressTimeoutSeconds,
                static function (string $key, string $operation, int $sequence, int $timestampNanos) use (&$markers): void {
                    if ($operation === 'DEL' || $operation === 'PURGE') {
                        $markers[] = ['key' => $key, 'sequence' => $sequence, 'timestampNanos' => $timestampNanos];
                    }
                },
            );

            // The age of a marker is the client's WALL clock minus the server's store timestamp, as nats.go
            // measures it (time.Since(entry.Created())): the server stamps records with its own wall clock, and
            // hrtime() has no fixed origin to compare that with. #88's monotonic rule is for timeouts and waits,
            // which this is not.
            $now = (float) (new \DateTimeImmutable())->format('U.u');
            $purged = 0;
            foreach ($markers as $marker) {
                // Never `keep` (it counts from the newest record at purge time, not from the marker the
                // replay saw, so it also removes a value written between the replay and the purge, #379);
                // never the filter alone (it removes what was written after the replay too). The 2.10/2.11
                // trap is only `seq: 1` (it removes every record of the subject): a young marker there has
                // nothing under it anyway, so it skips its purge instead of sending one.
                $request = ['filter' => $this->subjectForKey($marker['key'])];
                if ($olderThanSeconds > 0 && $now - $marker['timestampNanos'] / 1e9 < $olderThanSeconds) {
                    if ($marker['sequence'] === 1) {
                        continue;
                    }
                    $request['seq'] = $marker['sequence'];
                } else {
                    $request['seq'] = $marker['sequence'] + 1;
                }

                $purged += $this->jetStream->purgeStream($this->streamName(), $request)->await()['purged'];
            }

            return $purged;
        });
    }

    /**
     * The headers-only `last_per_subject` replay behind {@see keys()} and {@see purgeDeletes()}: an
     * ephemeral push consumer replays the latest record of every key matching `$filter`, carrying only
     * its headers. Each record is handed to `$onRecord` as it arrives, in replay order (stream-sequence
     * order), and nothing is kept here, so a caller holds only what it needs: `keys()` the live key
     * names, `purgeDeletes()` the markers (a list of every record took about 4.5 times `keys()`' memory,
     * #370). Records outside the bucket's prefix, and deliveries without a parseable `$JS.ACK` reply
     * subject, are left out.
     *
     * `$onRecord` runs inside the connection's dispatch loop, from the deliver subscription's handler:
     * it must not throw, or it tears down every subscription on the connection (the #90 class).
     *
     * The replay is bounded by a progress timeout: the stall clock resets on every replayed record with
     * readable metadata, delete and purge markers included, so a bucket that holds mostly markers is not
     * taken for a stalled one (#368). The deliver subscription is unsubscribed and the consumer deleted
     * on every way out ({@see deleteReplayConsumer()}, #367), before this method returns or throws.
     *
     * The consumer sequence of the deliveries goes up by one from 1. Another number means that records
     * are missing or repeated (#430): the replay then ends with a {@see JetStreamException} "Key
     * enumeration interrupted", and what `$onRecord` was given is not a complete listing.
     *
     * @param string|list<string> $filter A key pattern, or a non-empty list of them; `>` is every key.
     * @param \Closure(string, string, int, int): void $onRecord Called with the key, its operation as
     *                                                          {@see operationFromHeaders()} reads it, the
     *                                                          record's stream sequence and its store
     *                                                          timestamp in nanoseconds.
     */
    private function replayLatestRecords(string|array $filter, float $progressTimeoutSeconds, \Closure $onRecord): void
    {
        [$filterSubject, $filterOptions] = $this->consumerFilterFor($filter);
        $deliver = Inbox::generate($this->client->options()->inboxPrefix . '.KV.KEYS');
        $consumer = $this->jetStream->createEphemeralPushConsumer(
            $this->streamName(),
            $deliver,
            $filterSubject,
            // last_per_subject replays the latest record per key; headers_only strips the value
            // body so only the KV-Operation/Nats-Sequence headers return (the metaOnly watch path).
            // The consumer lives for this replay only, so the server keeps it in memory, as nats.go
            // does, also for a bucket with file storage (#427).
            ['deliver_policy' => 'last_per_subject', 'ack_policy' => 'none', 'headers_only' => true, 'mem_storage' => true] + $filterOptions,
        )->await();

        try {
            $pending = (int) ($consumer->raw['num_pending'] ?? 0);
            if ($pending === 0) {
                return;
            }

            $replayed = 0;
            $caughtUp = false;
            $interrupted = false;
            $sid = $this->client->subscribe($deliver, function (NatsMessage $message) use ($onRecord, &$replayed, &$caughtUp, &$interrupted): void {
                // Null-tolerant metadata parse: a non-conformant / control delivery without a parseable
                // $JS.ACK reply subject must NOT throw out of the shared dispatch loop and tear down every
                // subscription on the connection (the #90 class, as in history()). Skip such a frame.
                $meta = JsMessageMetadata::fromMessage($message);
                if ($meta === null) {
                    return;
                }

                ++$replayed;
                // The consumer sequence counts the deliveries from 1: another number means that records are
                // missing or repeated (#430). Noted, not thrown: this runs in the dispatch loop.
                if ($meta->consumerSequence !== $replayed) {
                    $interrupted = true;
                }

                $key = $this->keyFromSubject($message->subject);
                if ($key !== null && $key !== '') {
                    $onRecord(
                        $key,
                        $this->operationFromHeaders(NatsHeaders::fromWireBlock($message->rawHeaders)),
                        $meta->streamSequence,
                        $meta->timestampNanos,
                    );
                }

                if ($meta->numPending === 0) {
                    $caughtUp = true;
                }
            })->await();
            // Exempt from the pending bound, like the fetch and Direct Get inboxes (#118/#120 twin): one read
            // chunk can carry more records than the bound, and a record dropped here left the listing short -
            // returned as if complete under DropOldest - or failed it under Error. The replay is bounded by
            // num_pending, and each read's records are delivered before the next read.
            $this->client->markSubscriptionUnbounded($sid);

            // Progress-based bound identical to history(): reset the stall clock on each replayed record,
            // so a healthy-but-slow large bucket that keeps making progress is never failed - only a
            // server that makes NO progress for the whole interval throws (#121). Every record counts,
            // markers included: counting live keys only failed a bucket of markers that arrive slowly (#368).
            $progressIntervalNs = (int) ($progressTimeoutSeconds * 1_000_000_000);
            $lastActivityNs = hrtime(true);
            $seen = $replayed;
            try {
                while (!$caughtUp && !$interrupted) {
                    $nowNs = hrtime(true);
                    if ($nowNs - $lastActivityNs >= $progressIntervalNs) {
                        throw new JetStreamException(sprintf(
                            'Key enumeration stalled: no progress for %.3f s (collected %d key(s), '
                                . 'replay not caught up)',
                            $progressTimeoutSeconds,
                            $replayed,
                        ));
                    }

                    $waitCancellation = new TimeoutCancellation(($progressIntervalNs - ($nowNs - $lastActivityNs)) / 1e9);
                    try {
                        $read = $this->client->readIncomingForOperation($waitCancellation, $sid)->await();
                        if (!$read->consumedBytes) {
                            // Only a genuinely idle read yields 1 ms; a read that consumed bytes but
                            // completed no key-record frame yet (a chunked replay) loops immediately,
                            // draining the already-buffered rest with no idle sleep (#119).
                            delay(0.001, cancellation: $waitCancellation);
                        }
                    } catch (CancelledException) {
                        // This wait segment ended; loop around to re-evaluate the stall deadline.
                    }

                    if ($replayed > $seen) {
                        $seen = $replayed;
                        $lastActivityNs = hrtime(true);
                    }
                }
            } finally {
                $this->client->unsubscribe($sid)->await();
            }

            // Checked after the loop: the read that ends the replay can be the one that shows it.
            if ($interrupted) {
                throw new JetStreamException(
                    'Key enumeration interrupted: records are missing or repeated in the replay; the call can be repeated',
                );
            }
        } finally {
            $this->deleteReplayConsumer($consumer->name);
        }
    }

    /**
     * Alias of {@see keys()} (nats.java naming), with the same parameters, result and errors.
     *
     * @param float|null $progressTimeoutSeconds No-progress bound in seconds (null uses the default).
     * @param string|list<string> $filter A key pattern, or a non-empty list of them; `>` is every key.
     * @return Future<list<string>>
     */
    public function listKeys(?float $progressTimeoutSeconds = null, string|array $filter = '>'): Future
    {
        return $this->keys($progressTimeoutSeconds, $filter);
    }

    /**
     * Returns the full ordered history of a key - every stored revision (puts and delete/purge
     * tombstones), oldest first. Requires the bucket to retain history (created with a `history` > 1);
     * a history-1 bucket yields only the latest record. Mirrors nats.go / nats.java `KeyValue.History`
     * (#41).
     *
     * The replay is bounded by a PROGRESS timeout, $progressTimeoutSeconds (default
     * {@see self::HISTORY_TIMEOUT_S}): the bound resets on every replayed revision, so a healthy-but-
     * slow large history that keeps making progress never fails - only a server that makes NO progress
     * for the whole interval throws a JetStreamException rather than returning a truncated prefix, so a
     * genuinely stalled server surfaces as an error instead of a silent partial result (#121).
     *
     * A replay that misses a revision or gets one twice - the connection was lost and the server went on,
     * or the replay started again after a restart - fails the call with a JetStreamException "Key history
     * for "KEY" interrupted": nothing is returned, and the call can be repeated (#430).
     *
     * @param float|null $progressTimeoutSeconds No-progress bound in seconds (null uses the default).
     * @return Future<list<KeyValueEntry>>
     */
    public function history(string $key, ?float $progressTimeoutSeconds = null): Future
    {
        $progressTimeoutSeconds ??= self::HISTORY_TIMEOUT_S;

        return async(function () use ($key, $progressTimeoutSeconds): array {
            $this->assertValidKey($key);

            $deliver = Inbox::generate($this->client->options()->inboxPrefix . '.KV.HIST');
            $consumer = $this->jetStream->createEphemeralPushConsumer(
                $this->streamName(),
                $deliver,
                $this->subjectForKey($key),
                // In the server's memory, like the replay consumer of keys() (#427).
                ['deliver_policy' => 'all', 'ack_policy' => 'none', 'mem_storage' => true],
            )->await();

            try {
                $pending = (int) ($consumer->raw['num_pending'] ?? 0);
                if ($pending === 0) {
                    return [];
                }

                /** @var list<KeyValueEntry> $entries */
                $entries = [];
                $caughtUp = false;
                $interrupted = false;
                $sid = $this->client->subscribe($deliver, function (NatsMessage $message) use (&$entries, &$caughtUp, &$interrupted, $key): void {
                    // Use the null-tolerant metadata parse: a non-conformant / control delivery without a
                    // parseable $JS.ACK reply subject must NOT throw out of the shared dispatch loop and tear
                    // down every subscription on the connection (the #90 class, here for history() - #96).
                    // Skip such a frame instead of recording it as a bogus history entry.
                    $meta = JsMessageMetadata::fromMessage($message);
                    if ($meta === null) {
                        return;
                    }

                    $headers = NatsHeaders::fromWireBlock($message->rawHeaders);
                    $entries[] = $this->buildEntry($key, $message->payload, $this->operationFromHeaders($headers), $meta->streamSequence);
                    // The consumer sequence counts the deliveries from 1: another number means that revisions
                    // are missing or repeated (#430). Noted, not thrown: this runs in the dispatch loop.
                    if ($meta->consumerSequence !== count($entries)) {
                        $interrupted = true;
                    }

                    if ($meta->numPending === 0) {
                        $caughtUp = true;
                    }
                })->await();
                // Exempt from the pending bound, as in keys(): a history larger than the bound in one read chunk
                // would otherwise come back short, or fail.
                $this->client->markSubscriptionUnbounded($sid);

                // Progress-based bound: reset the stall clock on each replayed revision, so a healthy-but-
                // slow large history that keeps making progress is never failed - only a server that makes
                // NO progress for the whole interval throws (mirrors #153's missed-heartbeat approach).
                $progressIntervalNs = (int) ($progressTimeoutSeconds * 1_000_000_000);
                $lastActivityNs = hrtime(true);
                $seen = count($entries);
                try {
                    while (!$caughtUp && !$interrupted) {
                        $nowNs = hrtime(true);
                        if ($nowNs - $lastActivityNs >= $progressIntervalNs) {
                            // No revision arrived for the whole progress interval (num_pending never reached
                            // 0). Returning the collected prefix would silently truncate the history as if
                            // complete; a stalled server surfaces as an incomplete-result error (#121).
                            throw new JetStreamException(sprintf(
                                'Key history for "%s" stalled: no progress for %.3f s (collected %d '
                                    . 'revision(s), replay not caught up)',
                                $key,
                                $progressTimeoutSeconds,
                                count($entries),
                            ));
                        }

                        $waitCancellation = new TimeoutCancellation(($progressIntervalNs - ($nowNs - $lastActivityNs)) / 1e9);
                        try {
                            $read = $this->client->readIncomingForOperation($waitCancellation, $sid)->await();
                            if (!$read->consumedBytes) {
                                // Only a genuinely idle read yields 1 ms; a read that consumed bytes but
                                // completed no revision frame yet (a chunked history payload) loops
                                // immediately, draining the already-buffered rest with no idle sleep (#119).
                                delay(0.001, cancellation: $waitCancellation);
                            }
                        } catch (CancelledException) {
                            // This wait segment ended; loop around to re-evaluate the stall deadline.
                        }

                        if (count($entries) > $seen) {
                            // A revision landed: progress. Rebase the stall clock from now.
                            $seen = count($entries);
                            $lastActivityNs = hrtime(true);
                        }
                    }
                } finally {
                    $this->client->unsubscribe($sid)->await();
                }

                // Checked after the loop: the read that ends the replay can be the one that shows it.
                if ($interrupted) {
                    throw new JetStreamException(sprintf(
                        'Key history for "%s" interrupted: records are missing or repeated in the replay; '
                            . 'the call can be repeated',
                        $key,
                    ));
                }

                return $entries;
            } finally {
                $this->deleteReplayConsumer($consumer->name);
            }
        });
    }

    /**
     * Returns latest values for all keys currently present in bucket. Right after a write a value can be the one from
     * before it, as with {@see get()}.
     *
     * @return Future<array<string,string>>
     */
    public function getAll(): Future
    {
        return async(function (): array {
            // Request stream info with subjects filter to get per-subject counts.
            $streamInfo = $this->requestStreamInfoWithSubjects();

            /** @var array<string,int> $subjects */
            $subjects = $streamInfo['subjects'];
            if ($subjects === []) {
                return [];
            }

            // Fast path (#110): one batched multi_last Direct Get (ADR-31) returns the latest record of
            // every key in a single request/reply, instead of one Direct Get round-trip per key. It is always
            // tried (#272): the reply, not the connected server's version, shows whether the server that
            // answers serves batched Direct Get (ADR-44). The returned data, tombstone filtering, and
            // 404/missing handling of both paths are identical.
            try {
                return $this->getAllBatched(array_keys($subjects));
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

            // Look up the latest record per key CONCURRENTLY via the Direct Get API (last_by_subj).
            // Direct Get is served by any replica (not just the leader) and the round-trips overlap,
            // turning O(keys) serial reads into roughly one round-trip of wall-clock.
            $lookups = [];
            foreach (array_keys($subjects) as $subject) {
                $key = $this->keyFromSubject((string) $subject);
                if ($key === null || $key === '') {
                    continue;
                }

                $lookups[$key] = async(function () use ($key): ?string {
                    try {
                        $message = $this->jetStream
                            ->directGetLastMessageForSubject($this->streamName(), $this->subjectForKey($key))
                            ->await();
                    } catch (JetStreamException $e) {
                        if ($e->getCode() === 404) {
                            return null;
                        }

                        if ($e->getCode() === 503) {
                            // Direct Get unavailable (allow_direct disabled / legacy stream): fall
                            // back to the leader read like get() does, instead of failing the whole
                            // enumeration on a bucket whose single-key reads work. getAll() omits
                            // tombstones, so a DEL/PURGE entry (null value) maps to null here.
                            $entry = $this->getViaStreamMessage($key);

                            return $entry?->value;
                        }

                        throw $e;
                    }

                    $headers = NatsHeaders::fromWireBlock($message->rawHeaders);
                    $operation = $this->operationFromHeaders($headers);
                    if ($operation === 'DEL' || $operation === 'PURGE') {
                        return null;
                    }

                    return $message->payload;
                });
            }

            /** @var array<string,?string> $results */
            $results = Future\await($lookups);

            $latest = [];
            foreach ($results as $key => $value) {
                if ($value !== null) {
                    $latest[$key] = $value;
                }
            }

            return $latest;
        });
    }

    /**
     * getAll() fast path: fetch the latest record of every key with ONE batched multi_last Direct Get
     * (ADR-31) instead of a per-subject fan-out. Produces the identical `key => value` map: the same
     * candidate subjects are considered (non-key subjects skipped), DEL/PURGE tombstones are filtered
     * by the KV-Operation header, and subjects with no stored record are simply absent from the batch
     * reply (mirroring the fan-out's 404-skip). Tried first by getAll(), which takes the fan-out when this
     * throws the {@see \IDCT\NATS\Exception\UnsupportedFeatureException} of a server without batched Direct Get.
     *
     * @param list<int|string> $subjectNames STREAM.INFO subject-map keys (`$KV.<bucket>.<key>`).
     * @return array<string,string>
     */
    private function getAllBatched(array $subjectNames): array
    {
        $subjects = [];
        foreach ($subjectNames as $subjectName) {
            $key = $this->keyFromSubject((string) $subjectName);
            if ($key === null || $key === '') {
                continue;
            }

            $subjects[] = $this->subjectForKey($key);
        }

        if ($subjects === []) {
            return [];
        }

        $messages = $this->jetStream->directGetLastForSubjects($this->streamName(), $subjects)->await();

        $latest = [];
        foreach ($messages as $message) {
            $key = $this->keyFromSubject($message->subject);
            if ($key === null || $key === '') {
                continue;
            }

            $headers = NatsHeaders::fromWireBlock($message->rawHeaders);
            $operation = $this->operationFromHeaders($headers);
            if ($operation === 'DEL' || $operation === 'PURGE') {
                continue;
            }

            $latest[$key] = $message->payload;
        }

        return $latest;
    }

    /**
     * Returns bucket status derived from the stream's state and config: `bucket`, `stream`, `messages`,
     * `last_sequence`, `bytes` and `subjects` from the state, and `history` (`max_msgs_per_subject`), `ttl`
     * (`max_age`, nanoseconds) and `limit_marker_ttl` (`subject_delete_marker_ttl`, nanoseconds) from the config,
     * each 0 when the config lacks it (#381; nats.go KeyValueStatus History(), TTL() and LimitMarkerTTL()).
     *
     * @return Future<array<string,mixed>>
     */
    public function getStatus(): Future
    {
        return async(function (): array {
            $stream = $this->jetStream->getStream($this->streamName())->await();
            /** @var array<string,mixed> $state */
            $state = is_array($stream->raw['state'] ?? null) ? $stream->raw['state'] : [];
            /** @var array<string,mixed> $config */
            $config = is_array($stream->raw['config'] ?? null) ? $stream->raw['config'] : [];

            return [
                'bucket' => $this->bucket,
                'stream' => $this->streamName(),
                'messages' => (int) ($state['messages'] ?? 0),
                'last_sequence' => (int) ($state['last_seq'] ?? ($state['messages'] ?? 0)),
                'bytes' => (int) ($state['bytes'] ?? 0),
                'subjects' => is_array($state['subjects'] ?? null) ? $state['subjects'] : [],
                'history' => (int) ($config['max_msgs_per_subject'] ?? 0),
                'ttl' => (int) ($config['max_age'] ?? 0),
                'limit_marker_ttl' => (int) ($config['subject_delete_marker_ttl'] ?? 0),
            ];
        });
    }

    /**
     * Returns KV stream name for this bucket.
     */
    public function streamName(): string
    {
        return 'KV_' . $this->bucket;
    }

    /**
     * Best-effort cleanup of an ephemeral replay consumer created by {@see keys()}, {@see purgeDeletes()}
     * or {@see history()} (#367): a bare PUB with no reply subject, never a request. nats-server deletes
     * a consumer on a no-reply `CONSUMER.DELETE` the same way it does on one sent with a reply - it only
     * answers when there is one - so waiting for an answer would add a round trip to every call and, against the
     * scripted servers in the unit tests, a wait for a reply that never comes. Any failure (an invalid
     * subject, a closed connection, a lost write) is swallowed: it must never turn a successful
     * `keys()`/`history()` call into an error, and the server's own `inactive_threshold` is the
     * fallback when the delete is lost. {@see replayLatestRecords()} calls it for `keys()` and
     * `purgeDeletes()` (#368).
     */
    private function deleteReplayConsumer(string $consumerName): void
    {
        try {
            $this->client->publish(
                $this->jetStream->apiSubject(JetStreamApi::CONSUMER_DELETE_PREFIX) . $this->streamName() . '.' . $consumerName,
                '',
            )->await();
        } catch (\Throwable) {
            // Best-effort ephemeral consumer cleanup; inactive_threshold reaps it after 5 minutes, or after the
            // stream's consumer_limits.inactive_threshold when that is lower.
        }
    }

    /**
     * Returns the READ-side KV subject prefix for this bucket: its own `$KV.<bucket>.` normally, or
     * the origin's prefix when this handle fronts a mirror that keeps the origin's subjects, in the
     * same domain or another. A mirror with a subject transform into its own prefix is read under its
     * own (see {@see applyMirrorPrefixes()}).
     */
    public function subjectPrefix(): string
    {
        return $this->readPrefix ?? '$KV.' . $this->bucket . '.';
    }

    /**
     * Resolves a full READ subject for a key (gets, history/watch filters, purge-delete filters).
     */
    private function subjectForKey(string $key): string
    {
        return $this->subjectPrefix() . $key;
    }

    /**
     * Resolves a full WRITE subject for a key (put/create/update/delete/purge publishes). Identical
     * to the read subject except on a mirror bucket, where writes go through to the ORIGIN
     * (nats.go putPre parity) - the mirror stream itself ingests no subjects - and on a context made
     * for a JetStream domain or API prefix, where the write goes through that API as well:
     * `$JS.hub.API.$KV.<bucket>.<key>` (nats.go useJSPfx parity, #273). nats-server maps
     * `$JS.<domain>.API.$KV.>` back to `$KV.>` in the domain's account, and an account importing
     * another account's KV imports its `$KV.>` under the same prefix (nats.go's convention). A plain
     * `$KV.` publish from a leaf node does not reach the hub's stream (no responders, seen with 2.12
     * and 2.15 hubs), while a plain publish to a stream's own subjects does. The stored subject stays
     * `$KV.<bucket>.<key>`, so reads are not prefixed.
     */
    private function writeSubjectForKey(string $key): string
    {
        $prefix = $this->writePrefix ?? $this->subjectPrefix();
        $apiPrefix = $this->jetStream->apiPrefix();
        if (!$this->writePrefixIsExternal && $apiPrefix !== JetStreamApi::DEFAULT_PREFIX) {
            $prefix = $apiPrefix . $prefix;
        }

        return $prefix . $key;
    }

    /**
     * Requests stream info with subjects filter to get per-subject counts.
     *
     * @return array{subjects: array<string,int>}
     */
    private function requestStreamInfoWithSubjects(): array
    {
        $subject = $this->jetStream->apiSubject(JetStreamApi::STREAM_INFO_PREFIX) . $this->streamName();

        // The STREAM.INFO subjects map is server-capped, so a bucket with many keys must be enumerated
        // across pages (offset) or getAll() would silently truncate. The no-new-subjects guard also
        // terminates safely against a server that ignores `offset`.
        $collected = [];
        $offset = 0;

        do {
            $payload = json_encode([
                'subjects_filter' => $this->subjectPrefix() . '>',
                'offset' => $offset,
            ], JSON_THROW_ON_ERROR);
            $data = $this->decodeReply(JetStreamRequest::plain($this->client, $subject, $payload)->payload);

            $this->throwIfApiError($data);

            /** @var array<string,mixed> $state */
            $state = is_array($data['state'] ?? null) ? $data['state'] : [];

            /** @var array<string,int> $subjects */
            $subjects = is_array($state['subjects'] ?? null) ? $state['subjects'] : [];

            $newCount = 0;
            foreach ($subjects as $name => $count) {
                $name = (string) $name;
                if (!isset($collected[$name])) {
                    $collected[$name] = (int) $count;
                    ++$newCount;
                }
            }

            $offset += count($subjects);
        } while ($subjects !== [] && $newCount > 0);

        return ['subjects' => $collected];
    }

    /**
     * Decodes a JetStream JSON reply, mapping a malformed (non-JSON) body to a JetStreamException
     * instead of leaking a raw \JsonException to the caller (consistent with the other API calls).
     *
     * @return array<string,mixed>
     */
    private function decodeReply(string $payload): array
    {
        try {
            /** @var array<string,mixed> $data */
            $data = json_decode($payload, true, 512, JSON_THROW_ON_ERROR);
        } catch (\JsonException $e) {
            throw new JetStreamException('Malformed JetStream reply: ' . $e->getMessage(), 0, $e);
        }

        return $data;
    }


    /**
     * Parses a key from a KV subject.
     */
    private function keyFromSubject(string $subject): ?string
    {
        $prefix = $this->subjectPrefix();
        if (!str_starts_with($subject, $prefix)) {
            return null;
        }

        return substr($subject, strlen($prefix));
    }

    /**
     * Publishes a value asserting the subject's expected last sequence (optimistic concurrency), with
     * an optional per-key TTL. Used by {@see createKey()} (expected seq 0 / tombstone revision).
     *
     * @param int|string|null $ttl
     * @return Future<PubAck>
     */
    private function putExpectingSubjectSeq(string $key, string $value, int $expectedSeq, int|string|null $ttl): Future
    {
        $headers = ['Nats-Expected-Last-Subject-Sequence' => (string) $expectedSeq];
        if ($ttl !== null) {
            $headers['Nats-TTL'] = MessageTtl::format($ttl);
        }

        return $this->publishWithHeadersAck($this->writeSubjectForKey($key), $value, $headers);
    }

    /**
     * Whether a JetStream error is the server's "wrong last sequence" rejection (err_code 10071),
     * which an exclusive create uses to detect that the key already has a record. Falls back to
     * description wording only when the envelope carried no err_code (an old server) - the server's
     * getCode() is the HTTP-like 400, never 10071, and wording changes between versions (#154).
     * A replicated bucket's err_code 10164 arrives here as 10071 already: {@see publishWithHeadersAck()}
     * throws it again so (#347).
     */
    private function isWrongLastSequenceError(JetStreamException $e): bool
    {
        if ($e->getErrCode() !== null) {
            return $e->getErrCode() === ApiErrCode::STREAM_WRONG_LAST_SEQUENCE;
        }

        return stripos($e->getMessage(), 'wrong last sequence') !== false;
    }

    /**
     * The "key exists" error of {@see createKey()}: shaped like the server's own rejection (code 400 /
     * err_code 10071, nats.go ErrKeyExists) so getCode() keeps a single taxonomy (#154).
     */
    private static function keyExistsException(string $key, ?JetStreamException $previous): JetStreamException
    {
        return new JetStreamException(
            'Key already exists: ' . $key,
            400,
            $previous,
            ApiErrCode::STREAM_WRONG_LAST_SEQUENCE,
        );
    }

    /**
     * Publishes with headers and returns the ack. A write with `Nats-Expected-Last-Subject-Sequence` that loses
     * a race on a replicated bucket can be refused with err_code 10164 instead of 10071 (nats-server 2.11+): that
     * error is thrown again as 10071, with the same message and code and the server's error as the previous, so
     * that a revision conflict has one err_code on every bucket (#347). Every other error passes as it came.
     *
     * @param array<string,string> $headers
     * @return Future<PubAck>
     */
    private function publishWithHeadersAck(string $subject, string $payload, array $headers): Future
    {
        return async(function () use ($subject, $payload, $headers): PubAck {
            // Normalize a no-responders failure to JetStreamException(503) like jsRequest(), so a
            // JetStream-disabled server / unbound subject is catchable as JetStreamException (#161).
            $message = JetStreamRequest::withHeaders($this->client, $subject, $payload, $headers);

            $data = $this->decodeReply($message->payload);

            try {
                $this->throwIfApiError($data, 'JetStream publish error');
            } catch (JetStreamException $e) {
                if ($e->getErrCode() !== ApiErrCode::STREAM_WRONG_LAST_SEQUENCE_CONSTANT) {
                    throw $e;
                }

                throw new JetStreamException(
                    $e->getMessage(),
                    $e->getCode(),
                    $e,
                    ApiErrCode::STREAM_WRONG_LAST_SEQUENCE,
                );
            }

            return PubAck::fromArray($data);
        });
    }

    /**
     * Maps semantic KV options to underlying stream configuration fields.
     *
     * @param array<string,mixed> $options
     * @return array<string,mixed>
     */
    private function mapKvOptions(array $options): array
    {
        // ADR-8's LimitMarkerTTL (nats.go KeyValueConfig.LimitMarkerTTL, #381) is not a stream config field: it is
        // never sent, whatever its value, since a strict 2.12+ server refuses an unknown field. Any value but null and
        // 0 asks for limit markers. Set after the loop, so it wins over raw allow_msg_ttl/subject_delete_marker_ttl
        // keys passed beside it. The value is not checked here: the server refuses a negative one, one below 1 s and
        // a mirror with err_code 10052 and creates nothing.
        $limitMarkerTtl = $options['limit_marker_ttl'] ?? null;
        unset($options['limit_marker_ttl']);

        $mapped = [];

        foreach ($options as $key => $value) {
            $mapped[match ($key) {
                'history' => 'max_msgs_per_subject',
                'ttl' => 'max_age',
                'max_value_size' => 'max_msg_size',
                'storage' => 'storage',
                'num_replicas' => 'num_replicas',
                'description' => 'description',
                'max_bytes' => 'max_bytes',
                default => $key,
            }] = $value;
        }

        if ($limitMarkerTtl !== null && $limitMarkerTtl !== 0) {
            $mapped['allow_msg_ttl'] = true;
            $mapped['subject_delete_marker_ttl'] = $limitMarkerTtl;
        }

        return $mapped;
    }

    /**
     * Ensures key name follows the ADR-8 KV key constraints. Keys outside the ADR-8 charset are
     * unreadable via nats.go/nats.java/the `nats` CLI (their clients reject them with ErrInvalidKey),
     * so admitting them here would strand entries only this client can access (#132).
     */
    private function assertValidKey(string $key): void
    {
        if (preg_match('/\A[-\/_=.a-zA-Z0-9]+\z/', $key) !== 1) {
            throw new JetStreamException('Invalid KV key: keys must be non-empty and contain only [-/_=.a-zA-Z0-9] (ADR-8)');
        }

        // Leading, trailing, or consecutive dots produce empty subject tokens, i.e. a malformed
        // $KV.<bucket>.<key> subject. Reject them up front with a clear KV error.
        if (str_starts_with($key, '.') || str_ends_with($key, '.') || str_contains($key, '..')) {
            throw new JetStreamException('Invalid KV key: leading, trailing, or consecutive dots are not allowed');
        }

        // ADR-8 reserves the "_kv" prefix for internal use.
        if (str_starts_with($key, '_kv')) {
            throw new JetStreamException('Invalid KV key: the "_kv" prefix is reserved (ADR-8)');
        }
    }

    /**
     * Resolves the key pattern(s) of {@see keys()} and {@see watch()} to their consumer filter (#361):
     * one pattern as the single `filter_subject` argument, as before (NATS 2.9), several as
     * `filter_subjects` in the consumer options (NATS 2.10+). Each pattern is checked and put under
     * {@see subjectPrefix()}, so a handle that fronts a mirror filters on the origin's subjects. An
     * empty list is refused: taken as "every key" (as nats.go's `WatchFiltered()` does), a list built
     * from data that came back empty would list or watch the whole bucket.
     *
     * @param string|list<string> $patterns
     * @return array{0: string|null, 1: array<string,list<string>>} The `filter_subject` argument and the
     *         options to add to the consumer config.
     */
    private function consumerFilterFor(string|array $patterns): array
    {
        if ($patterns === []) {
            throw new JetStreamException('Invalid KV key pattern list: it must not be empty (use \'>\' for every key)');
        }

        $subjects = [];
        foreach ((array) $patterns as $pattern) {
            self::assertValidKeyPattern($pattern);
            $subjects[] = $this->subjectPrefix() . $pattern;
        }

        if (count($subjects) === 1) {
            return [$subjects[0], []];
        }

        return [null, ['filter_subjects' => $subjects]];
    }

    /**
     * Checks a key pattern of {@see keys()} or {@see watch()} (#361). Split on `.`, every token is `*`,
     * `>` as the last token only, or a non-empty run of the key characters of {@see assertValidKey()}.
     * nats.go refuses invalid patterns in `Watch()` as well (`searchKeyValid()`); the server refuses an
     * empty token or a `>` before the end with err_code 10052, but only once the request is sent.
     */
    private static function assertValidKeyPattern(string $pattern): void
    {
        if (preg_match('/\A(?:(?:\*|[-\/_=a-zA-Z0-9]+)\.)*(?:\*|>|[-\/_=a-zA-Z0-9]+)\z/', $pattern) !== 1) {
            throw new JetStreamException(sprintf(
                'Invalid KV key pattern %s: every "."-separated token must be "*", ">" (as the last token only) '
                    . 'or a non-empty run of [-/_=a-zA-Z0-9]',
                var_export($pattern, true),
            ));
        }
    }
}
