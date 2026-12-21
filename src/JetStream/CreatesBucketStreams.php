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
     * Sends `$config` as STREAM.CREATE of `$stream`. An existing bucket that differs only in its description, or only
     * in a default duplicate window it lacks, is accepted: when the server answers err_code 10058 ("stream name
     * already in use with a different configuration") and a correction may apply, the bucket is read (STREAM.INFO),
     * and the same STREAM.CREATE is sent once more with every correction that applies and nothing else changed:
     *
     * - the description (#394): when `$config` carries no `description` (the caller gave none) and the bucket has a
     *   non-empty one, it is added;
     * - the duplicate window (#399): when `$duplicateWindowIsDefault` says that the `duplicate_window` in `$config` is
     *   the default (the caller gave none) and the bucket's is missing or 0, it is left out.
     *
     * The server then judges every other field again, so a bucket with another config is still refused with 10058,
     * and nothing is changed: no STREAM.UPDATE is ever sent, no field but the description is taken from the bucket,
     * and there is never a second retry.
     *
     * The first 10058 is the answer when no correction may apply (a `$config` with a `description` of its own and no
     * default window; the bucket is not read then), when the lookup fails with a JetStreamException, and when no
     * correction applies to the bucket (no description to add, and a window of its own). A second create would get
     * the same answer in the last case; in the first, the caller asked for that description. Any other refusal of the
     * first create passes on as it is.
     *
     * Each create goes through {@see JetStreamContext::createStream()}, so a bucket without subjects of its own (a
     * mirror) is sent without the `subjects` key and, on 10058, once more with `"subjects":[]` (#401). The lookup
     * happens only after both forms of the first create were refused, and the corrected create tries both forms
     * again: a mirror bucket's create() sends up to five requests (two creates, the lookup, two creates), while this
     * trait's own retry stays one.
     *
     * @param list<string> $subjects
     * @param array<string,mixed> $config The rest of the stream config.
     * @param bool $duplicateWindowIsDefault Whether a `duplicate_window` in `$config` is the default rather than the
     *        caller's: only then may it be left out of the second create.
     * @return Future<StreamInfo>
     */
    private function createBucketStream(
        JetStreamContext $jetStream,
        string $stream,
        array $subjects,
        array $config,
        bool $duplicateWindowIsDefault = false,
    ): Future {
        return async(function () use ($jetStream, $stream, $subjects, $config, $duplicateWindowIsDefault): StreamInfo {
            try {
                return $jetStream->createStream($stream, $subjects, $config)->await();
            } catch (JetStreamException $refused) {
                if ($refused->getErrCode() !== ApiErrCode::STREAM_NAME_IN_USE) {
                    throw $refused;
                }

                $mayAddDescription = !array_key_exists('description', $config);
                $mayLeaveOutWindow = $duplicateWindowIsDefault && array_key_exists('duplicate_window', $config);
                if (!$mayAddDescription && !$mayLeaveOutWindow) {
                    throw $refused;
                }

                try {
                    $existing = $jetStream->getStream($stream)->await()->raw['config'] ?? null;
                } catch (JetStreamException) {
                    throw $refused;
                }

                if (!is_array($existing)) {
                    throw $refused;
                }

                $retry = $config;
                $corrected = false;

                $description = $existing['description'] ?? null;
                if ($mayAddDescription && is_string($description) && $description !== '') {
                    $retry['description'] = $description;
                    $corrected = true;
                }

                $window = $existing['duplicate_window'] ?? null;
                if ($mayLeaveOutWindow && ($window === null || $window === 0)) {
                    unset($retry['duplicate_window']);
                    $corrected = true;
                }

                if (!$corrected) {
                    throw $refused;
                }

                return $jetStream->createStream($stream, $subjects, $retry)->await();
            }
        });
    }
}
