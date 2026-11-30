<?php

declare(strict_types=1);

namespace IDCT\NATS\Tests\Unit;

use IDCT\NATS\JetStream\Enum\AckPolicy;
use IDCT\NATS\JetStream\Enum\DeliverPolicy;
use IDCT\NATS\JetStream\Enum\ReplayPolicy;
use IDCT\NATS\JetStream\Models\ConsumerInfo;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * The readers of {@see ConsumerInfo}. Each case asks an object from `fromArray()` and one built by hand with the same
 * `raw` only, and both must answer alike.
 */
final class ConsumerInfoTest extends TestCase
{
    /**
     * The `$JS.API.CONSUMER.INFO` reply of nats-server 2.14.10 for a pull consumer with explicit acks, `max_deliver`
     * 5 and two filters, three messages pending (2.12.15 answers the same fields).
     *
     * @return array<string,mixed>
     */
    private static function serverReply(): array
    {
        return [
            'type' => 'io.nats.jetstream.api.v1.consumer_info_response',
            'stream_name' => 'ORDERS',
            'name' => 'READER',
            'created' => '2026-11-28T19:14:59.648486851Z',
            'config' => [
                'durable_name' => 'READER',
                'name' => 'READER',
                'deliver_policy' => 'all',
                'ack_policy' => 'explicit',
                'ack_wait' => 30_000_000_000,
                'max_deliver' => 5,
                'filter_subjects' => ['orders.created.*', 'orders.audit.>'],
                'replay_policy' => 'instant',
                'max_waiting' => 512,
                'max_ack_pending' => 1000,
                'num_replicas' => 0,
                'metadata' => ['_nats.level' => '4', '_nats.req.level' => '0', '_nats.ver' => '2.14.10'],
            ],
            'delivered' => ['consumer_seq' => 0, 'stream_seq' => 0],
            'ack_floor' => ['consumer_seq' => 0, 'stream_seq' => 0],
            'num_ack_pending' => 0,
            'num_redelivered' => 0,
            'num_waiting' => 0,
            'num_pending' => 3,
            'ts' => '2026-11-28T19:14:59.651514841Z',
        ];
    }

    /**
     * The same payload hydrated by `fromArray()` and passed to the constructor as `raw` only.
     *
     * @param array<string,mixed> $raw
     * @return array<string, ConsumerInfo>
     */
    private static function bothForms(array $raw): array
    {
        return [
            'fromArray()' => ConsumerInfo::fromArray($raw),
            'raw only' => new ConsumerInfo(streamName: 'ORDERS', name: 'READER', push: false, raw: $raw),
        ];
    }

    /**
     * @param array<string,mixed> $config
     * @return array<string,mixed>
     */
    private static function withConfig(array $config): array
    {
        return ['stream_name' => 'ORDERS', 'name' => 'READER', 'config' => $config];
    }

    public function testTheReadersOfAServerReply(): void
    {
        foreach (self::bothForms(self::serverReply()) as $form => $info) {
            self::assertSame(5, $info->maxDeliver(), $form);
            self::assertSame(['orders.created.*', 'orders.audit.>'], $info->filterSubjects(), $form);
            self::assertSame(AckPolicy::Explicit, $info->ackPolicy(), $form);
            self::assertSame(DeliverPolicy::All, $info->deliverPolicy(), $form);
            self::assertSame(ReplayPolicy::Instant, $info->replayPolicy(), $form);
            self::assertNull($info->description(), $form);
            self::assertSame(3, $info->numPending(), $form);
            self::assertSame(0, $info->numAckPending(), $form);
        }
    }

    /** @return iterable<string, array{array<string,mixed>, ?int}> */
    public static function maxDeliverRows(): iterable
    {
        yield 'no limit, as the server reports it' => [['max_deliver' => -1], null];
        yield 'zero' => [['max_deliver' => 0], null];
        yield 'one' => [['max_deliver' => 1], 1];
        yield 'five' => [['max_deliver' => 5], 5];
        yield 'missing' => [[], null];
        yield 'a numeric string' => [['max_deliver' => '5'], null];
        yield 'a float' => [['max_deliver' => 5.0], null];
    }

    /** @param array<string,mixed> $config */
    #[DataProvider('maxDeliverRows')]
    public function testMaxDeliverIsAPositiveIntOrNull(array $config, ?int $expected): void
    {
        foreach (self::bothForms(self::withConfig($config)) as $form => $info) {
            self::assertSame($expected, $info->maxDeliver(), $form);
        }
    }

    /** @return iterable<string, array{array<string,mixed>, list<string>}> */
    public static function filterRows(): iterable
    {
        yield 'filter_subject alone' => [['filter_subject' => 'orders.*'], ['orders.*']];
        yield 'filter_subjects alone' => [['filter_subjects' => ['orders.*', 'audit.>']], ['orders.*', 'audit.>']];
        yield 'both: filter_subject first, then filter_subjects in their order' => [
            ['filter_subjects' => ['b.>', 'a.*'], 'filter_subject' => 'z.one'],
            ['z.one', 'b.>', 'a.*'],
        ];
        yield 'an empty string in each is left out' => [
            ['filter_subject' => '', 'filter_subjects' => ['a.*', '', 'b.>']],
            ['a.*', 'b.>'],
        ];
        yield 'neither' => [[], []];
        yield 'non-strings are left out' => [
            ['filter_subject' => 7, 'filter_subjects' => [null, 'a.*', 3, ['x'], true, 'b.>']],
            ['a.*', 'b.>'],
        ];
        yield 'filter_subjects that is not an array' => [['filter_subject' => 'a.*', 'filter_subjects' => 'b.>'], ['a.*']];
        yield 'filter_subjects with keys of its own' => [['filter_subjects' => ['k' => 'a.*', 'm' => 'b.>']], ['a.*', 'b.>']];
    }

    /**
     * @param array<string,mixed> $config
     * @param list<string> $expected
     */
    #[DataProvider('filterRows')]
    public function testFilterSubjectsListsTheNonEmptyFilters(array $config, array $expected): void
    {
        foreach (self::bothForms(self::withConfig($config)) as $form => $info) {
            self::assertSame($expected, $info->filterSubjects(), $form);
        }
    }

    /** @return iterable<string, array{string, mixed, AckPolicy|DeliverPolicy|ReplayPolicy|null}> */
    public static function policyRows(): iterable
    {
        yield 'ack_policy explicit' => ['ack_policy', 'explicit', AckPolicy::Explicit];
        yield 'ack_policy none' => ['ack_policy', 'none', AckPolicy::None];
        yield 'ack_policy flow_control' => ['ack_policy', 'flow_control', AckPolicy::FlowControl];
        yield 'ack_policy unknown' => ['ack_policy', 'future', null];
        yield 'ack_policy not a string' => ['ack_policy', 1, null];
        yield 'deliver_policy all' => ['deliver_policy', 'all', DeliverPolicy::All];
        yield 'deliver_policy last_per_subject' => ['deliver_policy', 'last_per_subject', DeliverPolicy::LastPerSubject];
        yield 'deliver_policy unknown' => ['deliver_policy', 'future', null];
        yield 'deliver_policy not a string' => ['deliver_policy', ['all'], null];
        yield 'replay_policy instant' => ['replay_policy', 'instant', ReplayPolicy::Instant];
        yield 'replay_policy original' => ['replay_policy', 'original', ReplayPolicy::Original];
        yield 'replay_policy unknown' => ['replay_policy', 'future', null];
        yield 'replay_policy not a string' => ['replay_policy', false, null];
    }

    #[DataProvider('policyRows')]
    public function testAPolicyIsTheEnumCaseOfItsString(string $field, mixed $value, AckPolicy|DeliverPolicy|ReplayPolicy|null $expected): void
    {
        foreach (self::bothForms(self::withConfig([$field => $value])) as $form => $info) {
            $policies = ['ack_policy' => $info->ackPolicy(), 'deliver_policy' => $info->deliverPolicy(), 'replay_policy' => $info->replayPolicy()];
            foreach ($policies as $name => $policy) {
                self::assertSame($name === $field ? $expected : null, $policy, $form . ': ' . $name);
            }
        }
    }

    /** @return iterable<string, array{array<string,mixed>, ?string}> */
    public static function descriptionRows(): iterable
    {
        yield 'a description' => [['description' => 'reads the orders'], 'reads the orders'];
        yield 'an empty string' => [['description' => ''], null];
        yield 'missing' => [[], null];
        yield 'not a string' => [['description' => 42], null];
    }

    /** @param array<string,mixed> $config */
    #[DataProvider('descriptionRows')]
    public function testDescriptionIsANonEmptyStringOrNull(array $config, ?string $expected): void
    {
        foreach (self::bothForms(self::withConfig($config)) as $form => $info) {
            self::assertSame($expected, $info->description(), $form);
        }
    }

    /** @return iterable<string, array{mixed, int}> */
    public static function counterRows(): iterable
    {
        yield 'an int' => [7, 7];
        yield 'zero' => [0, 0];
        yield 'a numeric string' => ['5', 0];
        yield 'a float' => [5.0, 0];
    }

    #[DataProvider('counterRows')]
    public function testTheCountersAreIntsOrZero(mixed $value, int $expected): void
    {
        $pending = self::withConfig([]) + ['num_pending' => $value, 'num_ack_pending' => 0];
        $ackPending = self::withConfig([]) + ['num_pending' => 0, 'num_ack_pending' => $value];
        foreach (self::bothForms($pending) as $form => $info) {
            self::assertSame($expected, $info->numPending(), $form);
            self::assertSame(0, $info->numAckPending(), $form);
        }

        foreach (self::bothForms($ackPending) as $form => $info) {
            self::assertSame(0, $info->numPending(), $form);
            self::assertSame($expected, $info->numAckPending(), $form);
        }
    }

    public function testMissingCountersAreZero(): void
    {
        foreach (self::bothForms(self::withConfig([])) as $form => $info) {
            self::assertSame(0, $info->numPending(), $form);
            self::assertSame(0, $info->numAckPending(), $form);
        }
    }

    public function testAConfigThatIsNotAnArrayLeavesEveryReaderAtItsDefault(): void
    {
        foreach (['a string' => 'max_deliver=5', 'null' => null, 'an int' => 5] as $case => $config) {
            foreach (self::bothForms(['stream_name' => 'ORDERS', 'name' => 'READER', 'config' => $config]) as $form => $info) {
                $what = $case . ', ' . $form;
                self::assertNull($info->maxDeliver(), $what);
                self::assertSame([], $info->filterSubjects(), $what);
                self::assertNull($info->ackPolicy(), $what);
                self::assertNull($info->deliverPolicy(), $what);
                self::assertNull($info->replayPolicy(), $what);
                self::assertNull($info->description(), $what);
                self::assertSame(0, $info->numPending(), $what);
                self::assertSame(0, $info->numAckPending(), $what);
            }
        }
    }
}
