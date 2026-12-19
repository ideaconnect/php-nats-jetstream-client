<?php

declare(strict_types=1);

namespace IDCT\NATS\JetStream;

use Amp\Future;
use IDCT\NATS\Exception\JetStreamException;
use IDCT\NATS\JetStream\Models\StreamInfo;

use function Amp\async;

/**
 * The STREAM.CREATE of KeyValueBucket::create() and ObjectStoreBucket::create(), shared so that both accept an existing
 * bucket by the same rule (#394).
 */
trait CreatesBucketStreams
{
    /**
     * Sends `$config` as STREAM.CREATE of `$stream`. An existing bucket that differs only in its description is
     * accepted: when `$config` carries no `description` (the caller gave none) and the server answers err_code 10058
     * ("stream name already in use with a different configuration"), the bucket is read (STREAM.INFO), and when it has
     * a description, the same STREAM.CREATE is sent once more with that description and nothing else changed. The
     * server then judges every other field again, so a bucket with another config is still refused with 10058, and
     * nothing is changed: no STREAM.UPDATE is ever sent, and no other field is taken from the bucket.
     *
     * A bucket without a description, a lookup that fails with a JetStreamException, and a `$config` with a
     * `description` of its own end with the first 10058. A second create would get the same answer in the first case;
     * in the last, the caller asked for that description. Any other refusal of the first create passes on as it is.
     *
     * @param list<string> $subjects
     * @param array<string,mixed> $config The rest of the stream config.
     * @return Future<StreamInfo>
     */
    private function createBucketStream(JetStreamContext $jetStream, string $stream, array $subjects, array $config): Future
    {
        return async(function () use ($jetStream, $stream, $subjects, $config): StreamInfo {
            try {
                return $jetStream->createStream($stream, $subjects, $config)->await();
            } catch (JetStreamException $refused) {
                if ($refused->getErrCode() !== ApiErrCode::STREAM_NAME_IN_USE || array_key_exists('description', $config)) {
                    throw $refused;
                }

                try {
                    $existing = $jetStream->getStream($stream)->await()->raw['config'] ?? null;
                } catch (JetStreamException) {
                    throw $refused;
                }

                $description = is_array($existing) ? ($existing['description'] ?? null) : null;
                if (!is_string($description) || $description === '') {
                    throw $refused;
                }

                return $jetStream->createStream(
                    $stream,
                    $subjects,
                    array_merge($config, ['description' => $description]),
                )->await();
            }
        });
    }
}
