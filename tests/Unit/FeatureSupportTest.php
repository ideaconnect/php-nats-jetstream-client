<?php

declare(strict_types=1);

namespace IDCT\NATS\Tests\Unit;

use IDCT\NATS\Exception\JetStreamException;
use IDCT\NATS\Exception\UnsupportedFeatureException;
use IDCT\NATS\JetStream\FeatureSupport;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

final class FeatureSupportTest extends TestCase
{
    /**
     * Verifies the version registry returns the documented minimum versions (and null for unknowns).
     */
    public function testRequiredVersion(): void
    {
        self::assertSame('2.10', FeatureSupport::requiredVersion('filter_subjects'));
        self::assertSame('2.11', FeatureSupport::requiredVersion('allow_msg_ttl'));
        self::assertSame('2.11', FeatureSupport::requiredVersion('pause_until'));
        self::assertSame('2.12', FeatureSupport::requiredVersion('allow_atomic'));
        self::assertSame('2.14', FeatureSupport::requiredVersion('allow_batched'));
        self::assertNull(FeatureSupport::requiredVersion('not_a_real_field'));
    }

    /**
     * Verifies persist_mode (nats-server 2.12) requires 2.12, and that `requestedFields()` asks for it
     * for `'async'` and `'Async'` (a 2.12+ server refuses them, an older one drops them), while
     * `'default'` (its own default string, since a 2.12+ server never echoes it), `''` and `null` ask
     * for nothing, like any other gated field at its default (#380).
     */
    public function testRequiredVersionAndRequestedFieldsForPersistMode(): void
    {
        self::assertSame('2.12', FeatureSupport::requiredVersion('persist_mode'));

        self::assertSame(['persist_mode'], FeatureSupport::requestedFields(['persist_mode' => 'async']));
        self::assertSame(['persist_mode'], FeatureSupport::requestedFields(['persist_mode' => 'Async']));
        self::assertSame([], FeatureSupport::requestedFields(['persist_mode' => 'default']));
        self::assertSame([], FeatureSupport::requestedFields(['persist_mode' => '']));
        self::assertSame([], FeatureSupport::requestedFields(['persist_mode' => null]));
    }

    /**
     * Verifies `'default'` asks for nothing only for persist_mode: for every other gated field with a
     * string value, `'default'` is just another non-empty, non-"none" string, and asks for the feature
     * (#380).
     */
    public function testDefaultStringIsOnlyTheNonRequestOfPersistMode(): void
    {
        self::assertSame(['pause_until'], FeatureSupport::requestedFields(['pause_until' => 'default']));
        self::assertSame(['priority_policy'], FeatureSupport::requestedFields(['priority_policy' => 'default']));
    }

    /**
     * Verifies an "unknown field" error for a version-gated feature maps to a typed exception that
     * carries the feature, required version, server version, and is catchable as a JetStreamException.
     */
    public function testUnsupportedFromApiErrorMapsKnownField(): void
    {
        $e = FeatureSupport::unsupportedFromApiError(
            'invalid JSON: json: unknown field "allow_atomic"',
            400,
            '2.10.5',
        );

        self::assertInstanceOf(UnsupportedFeatureException::class, $e);
        self::assertInstanceOf(JetStreamException::class, $e);
        self::assertSame('allow_atomic', $e->feature);
        self::assertSame('2.12', $e->requiredVersion);
        self::assertSame('2.10.5', $e->serverVersion);
        self::assertSame(400, $e->getCode());
        self::assertStringContainsString('requires NATS server 2.12+', $e->getMessage());
        self::assertStringContainsString('2.10.5', $e->getMessage());
    }

    /**
     * Verifies an unknown field that is not in the registry is left as an ordinary error (null).
     */
    public function testUnsupportedFromApiErrorIgnoresUnregisteredField(): void
    {
        self::assertNull(FeatureSupport::unsupportedFromApiError('unknown field "totally_made_up"', 400, '2.12.0'));
    }

    /**
     * Verifies a non-"unknown field" error is not treated as a feature gap.
     */
    public function testUnsupportedFromApiErrorIgnoresOtherErrors(): void
    {
        self::assertNull(FeatureSupport::unsupportedFromApiError('stream not found', 404, '2.12.0'));
    }

    /**
     * Verifies an unknown server version renders as "unknown" in the message.
     */
    public function testUnsupportedFromApiErrorWithUnknownServerVersion(): void
    {
        $e = FeatureSupport::unsupportedFromApiError('unknown field "allow_msg_ttl"', 400, null);

        self::assertInstanceOf(UnsupportedFeatureException::class, $e);
        self::assertNull($e->serverVersion);
        self::assertStringContainsString('reports unknown', $e->getMessage());
    }

    /**
     * Verifies a strict server's refusal of persist_mode (the measured 2.11.17 wording, err_code 10025)
     * maps to an UnsupportedFeatureException naming persist_mode and its 2.12 minimum, and keeps the
     * code and err_code (#380).
     */
    public function testUnsupportedFromApiErrorMapsPersistMode(): void
    {
        $e = FeatureSupport::unsupportedFromApiError(
            'invalid JSON: json: unknown field "persist_mode"',
            400,
            '2.11.17',
            10025,
        );

        self::assertInstanceOf(UnsupportedFeatureException::class, $e);
        self::assertSame('persist_mode', $e->feature);
        self::assertSame('2.12', $e->requiredVersion);
        self::assertSame('2.11.17', $e->serverVersion);
        self::assertSame(400, $e->getCode());
        self::assertSame(10025, $e->getErrCode());
    }

    /**
     * Verifies the 2.9 consumer-create refusal ("filter subject is not set") maps to an
     * UnsupportedFeatureException for filter_subjects, carrying the connected server's version in the
     * message and the server's exception as previous (#371).
     */
    public function testUnsupportedFromConsumerCreateRefusalMapsTheDroppedFilterRefusal(): void
    {
        $previous = new JetStreamException(
            'consumer delivery policy is deliver last per subject, but optional filter subject is not set',
            400,
            errCode: 10094,
        );

        $e = FeatureSupport::unsupportedFromConsumerCreateRefusal(
            $previous,
            ['filter_subjects' => ['a.>', 'c.*'], 'deliver_policy' => 'last_per_subject'],
            '2.9.25',
        );

        self::assertInstanceOf(UnsupportedFeatureException::class, $e);
        self::assertSame('filter_subjects', $e->feature);
        self::assertSame('2.10', $e->requiredVersion);
        self::assertSame('2.9.25', $e->serverVersion);
        self::assertSame(400, $e->getCode());
        self::assertSame(10094, $e->getErrCode());
        self::assertSame($previous, $e->getPrevious());
        self::assertSame(
            'The "filter_subjects" feature requires NATS server 2.10+, and the server (connected server '
                . 'reports 2.9.25) dropped the field: nothing was set up. (consumer delivery policy is '
                . 'deliver last per subject, but optional filter subject is not set)',
            $e->getMessage(),
        );
    }

    /**
     * Verifies an unknown connected server version renders as "unknown" in the message, like
     * unsupportedFromApiError() does (#371).
     */
    public function testUnsupportedFromConsumerCreateRefusalWithUnknownServerVersion(): void
    {
        $previous = new JetStreamException(
            'consumer delivery policy is deliver last per subject, but optional filter subject is not set',
            400,
            errCode: 10094,
        );

        $e = FeatureSupport::unsupportedFromConsumerCreateRefusal(
            $previous,
            ['filter_subjects' => ['a.>'], 'deliver_policy' => 'last_per_subject'],
            null,
        );

        self::assertInstanceOf(UnsupportedFeatureException::class, $e);
        self::assertNull($e->serverVersion);
        self::assertStringContainsString('reports unknown', $e->getMessage());
    }

    /**
     * Verifies the three refusals that use the same err_code 10094 but are not a dropped field (no filter
     * at all; opt_start_seq already set, or missing for by_start_sequence) are left as null, so the caller
     * re-throws the server's own exception unchanged (#371).
     */
    public function testUnsupportedFromConsumerCreateRefusalIgnoresOtherDeliveryPolicyRefusals(): void
    {
        $config = ['filter_subjects' => ['a.>'], 'deliver_policy' => 'last_per_subject'];

        self::assertNull(FeatureSupport::unsupportedFromConsumerCreateRefusal(
            new JetStreamException('consumer delivery policy is deliver last per subject, but optional filter subject is not set', 400, errCode: 10094),
            ['deliver_policy' => 'last_per_subject'],
            '2.9.25',
        ));
        self::assertNull(FeatureSupport::unsupportedFromConsumerCreateRefusal(
            new JetStreamException('consumer delivery policy is deliver last per subject, but optional start sequence is also set', 400, errCode: 10094),
            $config,
            '2.9.25',
        ));
        self::assertNull(FeatureSupport::unsupportedFromConsumerCreateRefusal(
            new JetStreamException('consumer delivery policy is deliver by start sequence, but optional start sequence is not set', 400, errCode: 10094),
            $config,
            '2.9.25',
        ));
        self::assertNull(FeatureSupport::unsupportedFromConsumerCreateRefusal(
            new JetStreamException('consumer delivery policy is deliver last per subject, but optional filter subject is not set', 400, errCode: 10058),
            $config,
            '2.9.25',
        ));
    }

    /**
     * Verifies the scheduler features that came after the first scheduler release report 2.14 (#267).
     */
    public function testRequiredVersionOfTheScheduleFeatures(): void
    {
        self::assertSame('2.12', FeatureSupport::requiredVersion('allow_msg_schedules'));

        foreach (['schedule_every', 'schedule_cron', 'schedule_source', 'schedule_time_zone', 'schedule_rollup'] as $feature) {
            self::assertSame('2.14', FeatureSupport::requiredVersion($feature), $feature);
        }
    }

    /**
     * @return iterable<string, array{string|null, string, bool}>
     */
    public static function serverVersions(): iterable
    {
        yield 'older minor' => ['2.12.15', '2.14', true];
        yield 'one minor below' => ['2.13.9', '2.14', true];
        yield 'same minor' => ['2.14.0', '2.14', false];
        yield 'same minor, later patch' => ['2.14.10', '2.14', false];
        yield 'same minor, pre-release' => ['2.14.0-beta.1', '2.14', false];
        yield 'newer minor' => ['2.15.3', '2.14', false];
        yield 'older major, higher minor' => ['1.99.0', '2.14', true];
        yield 'newer major, lower minor' => ['3.0.0', '2.14', false];
        yield 'v prefix, older' => ['v2.12.0', '2.14', true];
        yield 'v prefix, same' => ['v2.14.0', '2.14', false];
        yield 'major only, older' => ['2', '2.1', true];
        yield 'major only, same' => ['2', '2.0', false];
        yield 'requirement without minor' => ['1.9.0', '2', true];
        yield 'not starting with a number' => ['release-2.12.0', '2.14', false];
        yield 'custom build' => ['custom-build', '2.14', false];
        yield 'empty' => ['', '2.14', false];
        yield 'none' => [null, '2.14', false];
    }

    /**
     * Verifies the version comparison reads the numeric major.minor prefix, ignores pre-release tags and never
     * calls an unparseable or missing version older.
     */
    #[DataProvider('serverVersions')]
    public function testServerIsOlderThan(?string $serverVersion, string $required, bool $older): void
    {
        self::assertSame($older, FeatureSupport::serverIsOlderThan($serverVersion, $required));
    }

    /**
     * Verifies a requirement without a numeric prefix is a programming error, not a silent "not older".
     */
    public function testServerIsOlderThanRejectsAnUnparseableRequirement(): void
    {
        $this->expectException(\InvalidArgumentException::class);
        $this->expectExceptionMessage('Required version "latest" has no numeric major.minor prefix');

        FeatureSupport::serverIsOlderThan('2.12.0', 'latest');
    }

    /**
     * Verifies only config fields are read from a config: the schedule_* keys of REQUIREMENTS are
     * scheduler features of publishScheduled(), not config fields, so a config carrying them asks for
     * nothing, the reply check lets it through, and a strict server's "unknown field" rejection of one
     * is not mapped to a 2.14 requirement. Every config field of REQUIREMENTS is still read (#266).
     */
    public function testScheduleFeaturesAreNotConfigFields(): void
    {
        $scheduleKeys = [
            'schedule_every' => true,
            'schedule_cron' => '0 0 * * * *',
            'schedule_source' => 'orders.latest',
            'schedule_time_zone' => 'Europe/Warsaw',
            'schedule_rollup' => 'sub',
        ];

        self::assertSame([], FeatureSupport::requestedFields($scheduleKeys));
        self::assertSame(['allow_msg_schedules'], FeatureSupport::requestedFields($scheduleKeys + ['allow_msg_schedules' => true]));
        self::assertSame(
            ['filter_subjects', 'allow_msg_ttl', 'subject_delete_marker_ttl', 'priority_groups', 'priority_policy', 'priority_timeout', 'pause_until', 'allow_msg_schedules', 'allow_atomic', 'allow_msg_counter', 'persist_mode', 'allow_batched'],
            FeatureSupport::requestedFields(array_fill_keys(array_keys(FeatureSupport::REQUIREMENTS), true)),
        );

        FeatureSupport::assertHonored($scheduleKeys, null, '2.10.29', 'stream "S"');
        self::assertNull(FeatureSupport::unsupportedFromApiError('invalid JSON: json: unknown field "schedule_every"', 400, '2.12.0'));

        // The registry still answers for them.
        self::assertSame('2.14', FeatureSupport::requiredVersion('schedule_every'));
        self::assertSame('2.14', FeatureSupport::REQUIREMENTS['schedule_rollup']);
        $this->addToAssertionCount(1);
    }

    /**
     * Verifies the JetStream API features are in the registry, so every feature name an UnsupportedFeatureException
     * of the library carries has its version there (`direct_get_batch` 2.11, #272; `consumer_pause` 2.11, #360;
     * `consumer_reset` 2.14, #274), and that none of them is a config field: a config carrying them asks for
     * nothing, and a strict server's "unknown field" rejection of one is not mapped.
     */
    public function testApiFeaturesAreInTheRegistryButAreNotConfigFields(): void
    {
        self::assertSame('2.11', FeatureSupport::requiredVersion('direct_get_batch'));
        self::assertSame('2.11', FeatureSupport::requiredVersion('consumer_pause'));
        self::assertSame('2.14', FeatureSupport::requiredVersion('consumer_reset'));

        self::assertSame([], FeatureSupport::requestedFields(['direct_get_batch' => true, 'consumer_pause' => true, 'consumer_reset' => true]));
        self::assertNull(FeatureSupport::unsupportedFromApiError('invalid JSON: json: unknown field "direct_get_batch"', 400, '2.12.0'));
        self::assertNull(FeatureSupport::unsupportedFromApiError('invalid JSON: json: unknown field "consumer_pause"', 400, '2.12.0'));
        self::assertNull(FeatureSupport::unsupportedFromApiError('invalid JSON: json: unknown field "consumer_reset"', 400, '2.12.0'));
    }

    /**
     * Verifies the INFO-version pre-flight of the stream and consumer calls is gone (ADR-44, #272): FeatureSupport
     * keeps the reply check and the strict-server mapping, and nothing that compares a config with a server version.
     */
    public function testThereIsNoVersionPreflightAnyMore(): void
    {
        $methods = array_map(
            static fn(\ReflectionMethod $method): string => $method->getName(),
            (new \ReflectionClass(FeatureSupport::class))->getMethods(),
        );

        self::assertNotContains('assertSupportedBy', $methods);
        self::assertContains('assertHonored', $methods);
        self::assertContains('unsupportedFromApiError', $methods);
    }

    /**
     * Verifies serverIsOlderThan() is deprecated, naming ADR-44 and the next major release as its removal (#272).
     */
    public function testServerIsOlderThanIsDeprecatedByAdr44(): void
    {
        $doc = (string) (new \ReflectionMethod(FeatureSupport::class, 'serverIsOlderThan'))->getDocComment();

        self::assertMatchesRegularExpression('/@deprecated ADR-44 /', $doc);
        self::assertStringContainsString('removed in the', $doc);
        self::assertStringContainsString('next major release', $doc);
    }

    /**
     * Verifies a gated field set to its default asks for nothing, and every other value asks for its
     * feature, listed in REQUIREMENTS order (#266).
     */
    public function testRequestedFieldsSkipDefaultValues(): void
    {
        self::assertSame([], FeatureSupport::requestedFields([
            'filter_subjects' => null,
            'allow_msg_ttl' => false,
            'subject_delete_marker_ttl' => 0,
            'priority_groups' => [],
            'priority_policy' => 'none',
            'priority_timeout' => -1,
            'allow_msg_schedules' => '',
            'allow_atomic' => 0.0,
            'max_msgs' => 10,
        ]));

        self::assertSame(
            ['filter_subjects', 'allow_msg_ttl', 'subject_delete_marker_ttl', 'priority_groups', 'priority_policy', 'priority_timeout', 'allow_atomic', 'allow_msg_counter'],
            FeatureSupport::requestedFields([
                'allow_msg_counter' => true,
                'priority_timeout' => 1,
                'allow_atomic' => 0.5,
                'priority_policy' => 'overflow',
                'priority_groups' => ['g1'],
                'subject_delete_marker_ttl' => 60_000_000_000,
                'allow_msg_ttl' => true,
                'filter_subjects' => ['a.>', 'b.>'],
                'allow_msg_schedules' => false,
            ]),
        );
    }

    /**
     * Verifies a negative subject_delete_marker_ttl asks for its feature: it is an invalid value, not
     * "markers off", and a server without the field would drop it without a word; 0 still asks for
     * nothing. A negative priority_timeout asks for nothing, like 0: 2.12.15 and 2.15.1 treat it as
     * unset (#266).
     */
    public function testNegativeMarkerTtlAsksForItsFeature(): void
    {
        self::assertSame(['subject_delete_marker_ttl'], FeatureSupport::requestedFields(['subject_delete_marker_ttl' => -1]));
        self::assertSame(['subject_delete_marker_ttl'], FeatureSupport::requestedFields(['subject_delete_marker_ttl' => -0.5]));
        self::assertSame([], FeatureSupport::requestedFields(['subject_delete_marker_ttl' => 0, 'priority_timeout' => -1]));
    }

    /**
     * Verifies the reply check names the first requested field the returned config lacks or carries
     * at its default, says only what the reply shows (the target exists without the field, and may
     * have existed before the request), and reports the server's version (#266).
     */
    public function testAssertHonoredRefusesConfigThatLacksRequestedField(): void
    {
        try {
            FeatureSupport::assertHonored(
                ['allow_msg_ttl' => true, 'allow_msg_counter' => true],
                ['name' => 'C', 'allow_msg_ttl' => true],
                'synadia-custom',
                'stream "C"',
            );
            self::fail('Expected UnsupportedFeatureException');
        } catch (UnsupportedFeatureException $e) {
            self::assertSame('allow_msg_counter', $e->feature);
            self::assertSame('2.12', $e->requiredVersion);
            self::assertSame('synadia-custom', $e->serverVersion);
            self::assertSame(0, $e->getCode());
            self::assertSame(
                'The "allow_msg_counter" feature requires NATS server 2.12+, and the server (connected server reports synadia-custom) ignored the field: stream "C" exists without it (it may have existed before this request: inspect it before changing or deleting it)',
                $e->getMessage(),
            );
        }

        try {
            // 2.11 encodes allow_msg_ttl without omitempty: a dropped request comes back as false.
            FeatureSupport::assertHonored(['allow_msg_ttl' => true], ['name' => 'T', 'allow_msg_ttl' => false], null, 'stream "T"');
            self::fail('Expected UnsupportedFeatureException');
        } catch (UnsupportedFeatureException $e) {
            self::assertSame('allow_msg_ttl', $e->feature);
            self::assertNull($e->serverVersion);
            self::assertStringContainsString('(connected server reports unknown)', $e->getMessage());
            self::assertStringContainsString('stream "T" exists without it', $e->getMessage());
        }

        try {
            FeatureSupport::assertHonored(['priority_groups' => ['g1']], ['durable_name' => 'P'], '', 'consumer "P" on stream "S"');
            self::fail('Expected UnsupportedFeatureException');
        } catch (UnsupportedFeatureException $e) {
            self::assertSame('priority_groups', $e->feature);
            self::assertStringContainsString('(connected server reports unknown)', $e->getMessage());
            self::assertStringContainsString('consumer "P" on stream "S" exists without it', $e->getMessage());
        }
    }

    /**
     * Verifies a negative subject_delete_marker_ttl cannot pass an old responder that dropped it: the
     * reply check refuses a config without it, as for any other request for the feature (#266).
     */
    public function testAssertHonoredRefusesDroppedNegativeMarkerTtl(): void
    {
        try {
            FeatureSupport::assertHonored(['subject_delete_marker_ttl' => -1], ['name' => 'M'], 'synadia-custom', 'stream "M"');
            self::fail('Expected UnsupportedFeatureException');
        } catch (UnsupportedFeatureException $e) {
            self::assertSame('subject_delete_marker_ttl', $e->feature);
            self::assertSame('2.11', $e->requiredVersion);
            self::assertStringContainsString('stream "M" exists without it', $e->getMessage());
        }
    }

    /**
     * @return iterable<string,array{mixed}>
     */
    public static function repliesWithoutAConfig(): iterable
    {
        // The call sites pass `$response['config'] ?? null`, so a missing config arrives as null.
        yield 'missing or null' => [null];
        yield 'empty object' => [[]];
        yield 'a list' => [[true]];
        yield 'a string' => ['allow_msg_counter'];
        yield 'a number' => [1];
    }

    /**
     * Verifies a reply without a config object fails a request for a gated feature: nothing confirms
     * the feature, so the check says the request was sent and the target's state is unknown, instead
     * of treating less evidence as success (#266).
     */
    #[DataProvider('repliesWithoutAConfig')]
    public function testAssertHonoredRefusesReplyWithoutConfig(mixed $returned): void
    {
        try {
            FeatureSupport::assertHonored(['allow_msg_ttl' => false, 'allow_msg_counter' => true], $returned, 'synadia-custom', 'stream "C"');
            self::fail('Expected UnsupportedFeatureException');
        } catch (UnsupportedFeatureException $e) {
            self::assertSame('allow_msg_counter', $e->feature);
            self::assertSame('2.12', $e->requiredVersion);
            self::assertSame('synadia-custom', $e->serverVersion);
            self::assertSame(0, $e->getCode());
            self::assertSame(
                'The "allow_msg_counter" feature requires NATS server 2.12+, and the server\'s reply (connected server reports synadia-custom) carries no config to confirm it: the request was sent and the state of stream "C" is unknown (inspect it before changing or deleting it)',
                $e->getMessage(),
            );
        }

        try {
            FeatureSupport::assertHonored(['priority_groups' => ['g1']], $returned, null, 'the consumer on stream "S"');
            self::fail('Expected UnsupportedFeatureException');
        } catch (UnsupportedFeatureException $e) {
            self::assertSame('priority_groups', $e->feature);
            self::assertStringContainsString('(connected server reports unknown)', $e->getMessage());
            self::assertStringContainsString('the state of the consumer on stream "S" is unknown', $e->getMessage());
        }
    }

    /**
     * Verifies the reply check passes a config that echoes every requested field, and leaves a request
     * that asks for no gated feature alone, whatever the reply carries: among them a negative
     * priority_timeout, which 2.12.15 drops from an overflow consumer's config (#266).
     */
    public function testAssertHonoredPassesEchoedFieldsAndRequestsForNothing(): void
    {
        FeatureSupport::assertHonored(
            ['allow_msg_ttl' => true, 'subject_delete_marker_ttl' => 60_000_000_000, 'filter_subjects' => ['a.>', 'b.>']],
            ['filter_subjects' => ['a.>', 'b.>'], 'allow_msg_ttl' => true, 'subject_delete_marker_ttl' => 60_000_000_000],
            '2.12.0',
            'stream "S"',
        );
        FeatureSupport::assertHonored(
            ['priority_groups' => ['g1'], 'priority_policy' => 'overflow', 'priority_timeout' => -1],
            ['durable_name' => 'P', 'priority_groups' => ['g1'], 'priority_policy' => 'overflow'],
            '2.12.15',
            'consumer "P" on stream "S"',
        );
        FeatureSupport::assertHonored(['allow_msg_ttl' => false, 'max_msgs' => 5], [], '2.10.29', 'stream "S"');
        FeatureSupport::assertHonored(['subject_delete_marker_ttl' => 0, 'max_msgs' => 5], ['name' => 'S'], '2.10.29', 'stream "S"');
        FeatureSupport::assertHonored(['max_msgs' => 5], null, 'synadia-custom', 'stream "S"');

        $this->addToAssertionCount(5);
    }

    /**
     * Verifies pause_until asks for its feature for a future time, a past time and Go's zero time alike:
     * the client does not read the clock, and `asksForFeature()` treats any non-empty, non-"none" string
     * as a request. null and '' ask for nothing, like any other gated field at its default (#360).
     */
    public function testRequestedFieldsForPauseUntil(): void
    {
        foreach (['2030-01-01T00:00:00Z', '2020-01-01T00:00:00Z', '0001-01-01T00:00:00Z'] as $pauseUntil) {
            self::assertSame(
                ['pause_until'],
                FeatureSupport::requestedFields(['pause_until' => $pauseUntil, 'max_deliver' => 3]),
                $pauseUntil,
            );
        }

        self::assertSame([], FeatureSupport::requestedFields(['pause_until' => null, 'max_deliver' => 3]));
        self::assertSame([], FeatureSupport::requestedFields(['pause_until' => '', 'max_deliver' => 3]));
    }

    /**
     * Verifies the reply check refuses a consumer create whose reply drops pause_until, naming the field,
     * the required version and the create-or-update target, and passes a reply that echoes the value even
     * for a past time, since the server returns whatever it stored for that field (#360).
     */
    public function testAssertHonoredForPauseUntil(): void
    {
        try {
            FeatureSupport::assertHonored(
                ['pause_until' => '2030-01-01T00:00:00Z'],
                ['durable_name' => 'PROC'],
                '2.10.29',
                'consumer "PROC" on stream "ORDERS"',
            );
            self::fail('Expected UnsupportedFeatureException');
        } catch (UnsupportedFeatureException $e) {
            self::assertSame('pause_until', $e->feature);
            self::assertSame('2.11', $e->requiredVersion);
            self::assertSame(
                'The "pause_until" feature requires NATS server 2.11+, and the server (connected server reports 2.10.29) ignored the field: consumer "PROC" on stream "ORDERS" exists without it (it may have existed before this request: inspect it before changing or deleting it)',
                $e->getMessage(),
            );
        }

        FeatureSupport::assertHonored(
            ['pause_until' => '2020-01-01T00:00:00Z'],
            ['durable_name' => 'PROC', 'pause_until' => '2020-01-01T00:00:00Z'],
            '2.15.3',
            'consumer "PROC" on stream "ORDERS"',
        );
        $this->addToAssertionCount(1);
    }

    /**
     * Verifies the reply check for persist_mode: a request for `'async'` throws when the returned
     * config lacks the field, and also when it carries `'default'` (a server that still rejects or
     * drops async would echo the default, not the request), and passes when the config echoes
     * `'async'`. A request for `'default'` passes against a config without the field, since a 2.12+
     * server never echoes its own default (#380).
     */
    public function testAssertHonoredForPersistMode(): void
    {
        try {
            FeatureSupport::assertHonored(
                ['persist_mode' => 'async'],
                ['name' => 'PM'],
                '2.11.17',
                'stream "PM"',
            );
            self::fail('Expected UnsupportedFeatureException');
        } catch (UnsupportedFeatureException $e) {
            self::assertSame('persist_mode', $e->feature);
            self::assertSame('2.12', $e->requiredVersion);
        }

        try {
            FeatureSupport::assertHonored(
                ['persist_mode' => 'async'],
                ['name' => 'PM', 'persist_mode' => 'default'],
                '2.12.15',
                'stream "PM"',
            );
            self::fail('Expected UnsupportedFeatureException');
        } catch (UnsupportedFeatureException $e) {
            self::assertSame('persist_mode', $e->feature);
        }

        FeatureSupport::assertHonored(
            ['persist_mode' => 'async'],
            ['name' => 'PM', 'persist_mode' => 'async'],
            '2.12.15',
            'stream "PM"',
        );
        FeatureSupport::assertHonored(
            ['persist_mode' => 'default'],
            ['name' => 'PM'],
            '2.12.15',
            'stream "PM"',
        );
        $this->addToAssertionCount(2);
    }
}
