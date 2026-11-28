<?php

declare(strict_types=1);

namespace IDCT\NATS\Tests\Unit;

use IDCT\NATS\JetStream\Enum\RetentionPolicy;
use IDCT\NATS\JetStream\Models\StreamInfo;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * The readers of {@see StreamInfo}. Each case asks an object from `fromArray()` and one built by hand with the same
 * `raw` only, and both must answer alike.
 */
final class StreamInfoTest extends TestCase
{
    /**
     * The `$JS.API.STREAM.INFO` reply of a single nats-server 2.14.10 for an interest stream holding three messages
     * (2.12.15 answers the same fields). A single server sends `cluster` with its `leader` only, without a `name`.
     *
     * @return array<string,mixed>
     */
    private static function serverReply(): array
    {
        return [
            'type' => 'io.nats.jetstream.api.v1.stream_info_response',
            'total' => 0,
            'offset' => 0,
            'limit' => 0,
            'config' => [
                'name' => 'ORDERS',
                'subjects' => ['orders.>'],
                'retention' => 'interest',
                'max_consumers' => -1,
                'max_msgs' => -1,
                'max_bytes' => -1,
                'max_age' => 0,
                'max_msgs_per_subject' => -1,
                'max_msg_size' => -1,
                'discard' => 'old',
                'storage' => 'file',
                'num_replicas' => 1,
                'duplicate_window' => 120_000_000_000,
                'compression' => 'none',
                'allow_direct' => false,
                'mirror_direct' => false,
                'sealed' => false,
                'deny_delete' => false,
                'deny_purge' => false,
                'allow_rollup_hdrs' => false,
                'consumer_limits' => [],
                'allow_msg_ttl' => false,
                'metadata' => ['_nats.level' => '4', '_nats.req.level' => '0', '_nats.ver' => '2.14.10'],
            ],
            'created' => '2026-11-28T19:14:59.647010766Z',
            'state' => [
                'messages' => 3,
                'bytes' => 171,
                'first_seq' => 1,
                'first_ts' => '2026-11-28T19:14:59.649731192Z',
                'last_seq' => 3,
                'last_ts' => '2026-11-28T19:14:59.650692484Z',
                'num_subjects' => 3,
                'consumer_count' => 1,
            ],
            'cluster' => ['leader' => 'NCYHFJLQI2O7J25AZJSOK6FHQ2XMMZ6HL5LWT5ENMLV2BFA24P5POBQS'],
            'ts' => '2026-11-28T19:14:59.651207869Z',
        ];
    }

    /**
     * The same payload hydrated by `fromArray()` and passed to the constructor as `raw` only.
     *
     * @param array<string,mixed> $raw
     * @return array<string, StreamInfo>
     */
    private static function bothForms(array $raw): array
    {
        return [
            'fromArray()' => StreamInfo::fromArray($raw),
            'raw only' => new StreamInfo(name: 'ORDERS', subjects: ['orders.>'], raw: $raw),
        ];
    }

    /**
     * @param array<string,mixed> $config
     * @return array<string,mixed>
     */
    private static function withConfig(array $config): array
    {
        return ['config' => ['name' => 'ORDERS', 'subjects' => ['orders.>']] + $config];
    }

    public function testTheReadersOfAServerReply(): void
    {
        foreach (self::bothForms(self::serverReply()) as $form => $info) {
            self::assertSame(RetentionPolicy::Interest, $info->retention(), $form);
            self::assertSame(1, $info->replicas(), $form);
            self::assertNull($info->clusterName(), $form);
            self::assertSame(3, $info->messages(), $form);
        }
    }

    /** @return iterable<string, array{array<string,mixed>, ?RetentionPolicy}> */
    public static function retentionRows(): iterable
    {
        yield 'missing: the server default' => [[], RetentionPolicy::Limits];
        yield 'limits' => [['retention' => 'limits'], RetentionPolicy::Limits];
        yield 'interest' => [['retention' => 'interest'], RetentionPolicy::Interest];
        yield 'workqueue' => [['retention' => 'workqueue'], RetentionPolicy::WorkQueue];
        yield 'a policy this client does not know' => [['retention' => 'future'], null];
        yield 'null' => [['retention' => null], null];
        yield 'not a string' => [['retention' => 1], null];
    }

    /** @param array<string,mixed> $config */
    #[DataProvider('retentionRows')]
    public function testRetentionIsTheEnumCaseOfItsStringAndLimitsWhenMissing(array $config, ?RetentionPolicy $expected): void
    {
        foreach (self::bothForms(self::withConfig($config)) as $form => $info) {
            self::assertSame($expected, $info->retention(), $form);
        }
    }

    /** @return iterable<string, array{array<string,mixed>, int}> */
    public static function replicaRows(): iterable
    {
        yield 'missing' => [[], 1];
        yield 'zero' => [['num_replicas' => 0], 1];
        yield 'negative' => [['num_replicas' => -1], 1];
        yield 'one' => [['num_replicas' => 1], 1];
        yield 'three' => [['num_replicas' => 3], 3];
        yield 'a numeric string' => [['num_replicas' => '3'], 1];
    }

    /** @param array<string,mixed> $config */
    #[DataProvider('replicaRows')]
    public function testReplicasIsAPositiveIntOrOne(array $config, int $expected): void
    {
        foreach (self::bothForms(self::withConfig($config)) as $form => $info) {
            self::assertSame($expected, $info->replicas(), $form);
        }
    }

    /** @return iterable<string, array{array<string,mixed>, ?string}> */
    public static function clusterRows(): iterable
    {
        yield 'missing' => [[], null];
        yield 'a leader without a name' => [['cluster' => ['leader' => 'n1']], null];
        yield 'a name' => [['cluster' => ['name' => 'east', 'leader' => 'n1']], 'east'];
        yield 'an empty name' => [['cluster' => ['name' => '']], null];
        yield 'a name that is not a string' => [['cluster' => ['name' => 5]], null];
        yield 'a cluster that is not an array' => [['cluster' => 'east'], null];
    }

    /** @param array<string,mixed> $fields */
    #[DataProvider('clusterRows')]
    public function testClusterNameIsANonEmptyStringOrNull(array $fields, ?string $expected): void
    {
        foreach (self::bothForms(self::withConfig([]) + $fields) as $form => $info) {
            self::assertSame($expected, $info->clusterName(), $form);
        }
    }

    /** @return iterable<string, array{array<string,mixed>, int}> */
    public static function messageRows(): iterable
    {
        yield 'an int' => [['state' => ['messages' => 3]], 3];
        yield 'a numeric string' => [['state' => ['messages' => '5']], 0];
        yield 'missing from the state' => [['state' => ['bytes' => 10]], 0];
        yield 'no state' => [[], 0];
        yield 'a state that is not an array' => [['state' => 3], 0];
    }

    /** @param array<string,mixed> $fields */
    #[DataProvider('messageRows')]
    public function testMessagesIsAnIntOrZero(array $fields, int $expected): void
    {
        foreach (self::bothForms(self::withConfig([]) + $fields) as $form => $info) {
            self::assertSame($expected, $info->messages(), $form);
        }
    }

    public function testAConfigThatIsNotAnArrayLeavesEveryReaderAtItsDefault(): void
    {
        foreach (['a string' => 'retention=interest', 'null' => null, 'an int' => 3] as $case => $config) {
            foreach (self::bothForms(['config' => $config]) as $form => $info) {
                $what = $case . ', ' . $form;
                self::assertSame(RetentionPolicy::Limits, $info->retention(), $what);
                self::assertSame(1, $info->replicas(), $what);
                self::assertNull($info->clusterName(), $what);
                self::assertSame(0, $info->messages(), $what);
            }
        }
    }
}
