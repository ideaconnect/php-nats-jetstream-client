<?php

declare(strict_types=1);

namespace IDCT\NATS\Tests\Unit;

use Amp\Cancellation;
use Amp\CancelledException;
use Amp\DeferredCancellation;
use Amp\Future;
use Amp\TimeoutCancellation;
use IDCT\NATS\Connection\Enum\ConnectionState;
use IDCT\NATS\Connection\NatsConnection;
use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;
use IDCT\NATS\Core\NatsMessage;
use IDCT\NATS\Exception\ConnectionException;
use IDCT\NATS\Exception\ProtocolException;
use IDCT\NATS\Services\BasicJsonSchemaValidator;
use IDCT\NATS\Services\Service;
use IDCT\NATS\Services\ServiceEndpoint;
use IDCT\NATS\Services\ServiceEndpointHandlerInterface;
use IDCT\NATS\Services\ServiceGroup;
use IDCT\NATS\Tests\Support\CompletionHoldingTransport;
use IDCT\NATS\Tests\Support\FakeTransport;
use IDCT\NATS\Tests\Support\OwnsTestResources;
use IDCT\NATS\Tests\Support\ReconnectingTransport;
use IDCT\NATS\Tests\Support\RefusedSubjectEndpoint;
use IDCT\NATS\Transport\TransportInterface;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Revolt\EventLoop;

use function Amp\async;
use function Amp\delay;

final class ServiceTestObjectHandler implements ServiceEndpointHandlerInterface
{
    public function handle(NatsMessage $message): string
    {
        return 'obj:' . $message->payload;
    }
}

final class ServiceTestClassHandler implements ServiceEndpointHandlerInterface
{
    public function handle(NatsMessage $message): string
    {
        return 'class:' . $message->payload;
    }
}

final class ServiceTestInvalidClassHandler {}

final class ServiceTestCtorArgHandler implements ServiceEndpointHandlerInterface
{
    public function __construct(private readonly string $required) {}

    public function handle(NatsMessage $message): string
    {
        return $this->required . ':' . $message->payload;
    }
}

/**
 * A cancellation that passes everything on to the one it wraps and, once given a hook, runs it right after the
 * next subscribe(): it tells a test when the code it hands this cancellation to starts waiting on it.
 */
final class ServiceTestSubscribeHookCancellation implements Cancellation
{
    private ?\Closure $onNextSubscribe = null;

    public function __construct(private readonly Cancellation $inner) {}

    public function onNextSubscribe(\Closure $hook): void
    {
        $this->onNextSubscribe = $hook;
    }

    public function subscribe(\Closure $callback): string
    {
        $id = $this->inner->subscribe($callback);
        $hook = $this->onNextSubscribe;
        $this->onNextSubscribe = null;
        if ($hook !== null) {
            $hook();
        }

        return $id;
    }

    public function unsubscribe(string $id): void
    {
        $this->inner->unsubscribe($id);
    }

    public function isRequested(): bool
    {
        return $this->inner->isRequested();
    }

    public function throwIfRequested(): void
    {
        $this->inner->throwIfRequested();
    }
}

final class ServiceTest extends TestCase
{
    use OwnsTestResources;

    protected function tearDown(): void
    {
        // Every client a test makes is registered as it is constructed (#183), so that a failed test leaves no serving
        // loop behind either: stopping a service unsubscribes its endpoints, and its client still has to be closed.
        $this->releaseOwnedResources();
    }

    /** @return list<string> */
    private function infoAndPong(): array
    {
        return [
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ];
    }

    /**
     * Answers the flush of the drain that ends a run() (#447), as every server does: the PING written after its UNSUBs,
     * and not the handshake's, whose PONG the read queue holds.
     */
    private static function answerTheDrainsPing(FakeTransport $transport): void
    {
        $unsubscribed = false;
        $transport->onWrite = static function (string $bytes) use (&$unsubscribed): array {
            $unsubscribed = $unsubscribed || str_contains($bytes, 'UNSUB ');

            return $unsubscribed && $bytes === "PING\r\n" ? ["PONG\r\n"] : [];
        };
    }

    /**
     * Verifies the done handler fires once when the service stops, and re-arms on restart (#57).
     */
    public function testDoneHandlerFiresOnceOnStop(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $doneCount = 0;
        $service = $client->service('echo', '1.0.0')
            ->addEndpoint('echo', 'svc.echo', static fn(NatsMessage $message): string => $message->payload)
            ->onDone(static function () use (&$doneCount): void {
                $doneCount++;
            });

        $service->start()->await();
        $service->stop()->await();
        $service->stop()->await(); // second stop must not re-fire

        self::assertSame(1, $doneCount);

        // Restart re-arms the handler.
        $service->start()->await();
        $service->stop()->await();
        self::assertSame(2, $doneCount);
    }

    /**
     * Verifies a per-endpoint stats supplier merges custom data into STATS (#50).
     */
    public function testEndpointStatsHandlerMergesCustomData(): void
    {
        $client = $this->own(new NatsClient(new NatsOptions(), new FakeTransport()));

        $service = $client->service('metrics', '1.0.0')->addEndpoint(
            'work',
            'svc.work',
            static fn(NatsMessage $message): string => $message->payload,
            'q',
            null,
            [],
            static fn(\IDCT\NATS\Services\ServiceEndpoint $e): array => ['queue_depth' => 7, 'name' => $e->name],
        );

        $endpoint = $service->statsSnapshot()['endpoints'][0] ?? [];
        self::assertSame(['queue_depth' => 7, 'name' => 'work'], $endpoint['data'] ?? null);
    }

    /**
     * Verifies a grouped endpoint forwards metadata and the stats supplier (#40).
     */
    public function testGroupedEndpointForwardsMetadataAndStatsHandler(): void
    {
        $client = $this->own(new NatsClient(new NatsOptions(), new FakeTransport()));

        $service = $client->service('grp', '1.0.0');
        $service->addGroup('v1')->addEndpoint(
            'work',
            'work',
            static fn(NatsMessage $message): string => $message->payload,
            'q',
            null,
            ['team' => 'core'],
            static fn(\IDCT\NATS\Services\ServiceEndpoint $e): array => ['ok' => true],
        );

        $endpoint = $service->statsSnapshot()['endpoints'][0] ?? [];
        self::assertSame('v1.work', $endpoint['subject'] ?? null);
        self::assertSame(['ok' => true], $endpoint['data'] ?? null);
    }

    /**
     * Verifies drain() unsubscribes endpoints and flushes, leaving the service stoppable/restartable (#51).
     */
    public function testDrainUnsubscribesAndFlushes(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
            "PONG\r\n", // answers the drain flush
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $service = $client->service('echo', '1.0.0')
            ->addEndpoint('echo', 'svc.echo', static fn(NatsMessage $message): string => $message->payload);
        $service->start()->await();

        $service->drain()->await();

        $writes = implode('', $transport->writes);
        // Endpoints/discovery were unsubscribed and a PING was sent to flush the UNSUBs.
        self::assertStringContainsString('UNSUB ', $writes);
        self::assertStringContainsString("PING\r\n", $writes);
    }

    /**
     * Verifies service start registers discovery and endpoint subscriptions.
     */
    public function testStartRegistersSubscriptions(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $service = $client->service('echo', '1.0.0')->addEndpoint(
            'echo',
            'svc.echo',
            static fn(NatsMessage $message): string => $message->payload,
            'q.echo',
        );

        $service->start()->await();

        $writes = implode('', $transport->writes);
        self::assertStringContainsString('SUB $SRV.PING 1' . "\r\n", $writes);
        self::assertStringContainsString('SUB $SRV.INFO.echo', $writes);
        self::assertStringContainsString('SUB $SRV.STATS.echo', $writes);
        self::assertStringContainsString('SUB svc.echo q.echo', $writes);
    }

    /**
     * Verifies ping/info/stats discovery replies are published.
     */
    public function testInfoIncludesEndpointMetadata(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
            "MSG \$SRV.INFO.echo 5 _INBOX.info 0\r\n\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $service = $client->service('echo', '1.0.0', 'Echo service')
            ->addEndpoint('echo', 'svc.echo', static fn(NatsMessage $message): string => $message->payload, metadata: ['team' => 'core']);
        $service->start()->await();

        $client->processIncoming()->await();

        // The INFO response advertises the per-endpoint metadata (NATS micro spec).
        self::assertStringContainsString('"metadata":{"team":"core"}', implode('', $transport->writes));
    }

    /**
     * @return iterable<string, array{string}>
     */
    public static function endpointNamesThatAreNotTokens(): iterable
    {
        yield 'space and exclamation mark' => ['my endpoint!'];
        yield 'space' => ['my endpoint'];
        yield 'dot' => ['my.endpoint'];
        yield 'empty' => [''];
    }

    /**
     * ADR-32 requires endpoint names to satisfy the same token rules as service names; nats.go
     * micro rejects invalid names at registration, and an accepted invalid name was advertised
     * verbatim to conformant tooling via $SRV.INFO/$SRV.STATS.
     */
    #[DataProvider('endpointNamesThatAreNotTokens')]
    public function testAddEndpointRejectsNonTokenName(string $name): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $this->expectException(\InvalidArgumentException::class);
        $this->expectExceptionMessage('ADR-32');
        $client->service('echo', '1.0.0')
            ->addEndpoint($name, 'svc.echo', static fn(NatsMessage $m): string => $m->payload);
    }

    /**
     * Empty `metadata` maps must serialize as JSON objects (`{}`) in every $SRV discovery response,
     * never as arrays (`[]`): ADR-32 types metadata as map[string]string, and Go-based consumers
     * (nats micro ls, nats.go micro) hard-fail unmarshalling `[]` into a map — rejecting the whole
     * discovery response, so a metadata-less service (the default) was invisible to standard
     * tooling. Covers the service-level metadata (PING/STATS) and the per-endpoint metadata (INFO).
     */
    public function testDiscoveryEncodesEmptyMetadataAsObject(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
            // sid 2 = $SRV.PING (endpoint SUB is sid 1), sid 5 = $SRV.INFO, sid 8 = $SRV.STATS.
            "MSG \$SRV.PING 2 _INBOX.ping 0\r\n\r\n",
            "MSG \$SRV.INFO 5 _INBOX.info 0\r\n\r\n",
            "MSG \$SRV.STATS 8 _INBOX.stats 0\r\n\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        // No service metadata, no endpoint metadata: the empty-map default is exactly the broken case.
        $service = $client->service('echo', '1.0.0')
            ->addEndpoint('echo', 'svc.echo', static fn(NatsMessage $message): string => $message->payload);
        $service->start()->await();

        $client->processIncoming()->await();
        $client->processIncoming()->await();
        $client->processIncoming()->await();

        $writes = implode('', $transport->writes);
        self::assertStringNotContainsString('"metadata":[]', $writes, 'ADR-32 metadata is a map; [] breaks Go unmarshalling');
        // Service-level metadata in the PING reply and per-endpoint metadata in the INFO reply.
        self::assertStringContainsString('"type":"io.nats.micro.v1.ping_response"', $writes);
        self::assertStringContainsString('"type":"io.nats.micro.v1.info_response"', $writes);
        self::assertStringContainsString('"type":"io.nats.micro.v1.stats_response"', $writes);
        self::assertGreaterThanOrEqual(
            3,
            substr_count($writes, '"metadata":{}'),
            'PING (service), INFO (service + endpoint), and STATS replies must all carry object-typed empty metadata',
        );
    }

    /**
     * #299: a metadata map keyed 0, 1, ... must serialize as a JSON object too, not just an empty one:
     * json_encode() of ['0' => 'x'] emits a JSON list ("metadata":["x"]) the same way [] does, and Go-based
     * tooling rejects the whole discovery response the same way.
     */
    public function testDiscoveryEncodesMetadataKeyedZeroOneAsObject(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
            "MSG \$SRV.PING 2 _INBOX.ping 0\r\n\r\n",
            "MSG \$SRV.INFO 5 _INBOX.info 0\r\n\r\n",
            "MSG \$SRV.STATS 8 _INBOX.stats 0\r\n\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $this->startEchoServiceWithMetadata($client, ['0' => 'x']);

        $client->processIncoming()->await();
        $client->processIncoming()->await();
        $client->processIncoming()->await();

        $writes = implode('', $transport->writes);
        self::assertStringNotContainsString('"metadata":["x"]', $writes, 'ADR-32 metadata is a map; ["x"] breaks Go unmarshalling');
        self::assertGreaterThanOrEqual(
            3,
            substr_count($writes, '"metadata":{"0":"x"}'),
            'PING (service), INFO (service + endpoint), and STATS replies must all carry the metadata as an object',
        );
    }

    /**
     * #299 (review on #301, finding 1): a metadata name starting with a NUL byte is never a list key, so it must
     * reach the wire as `json_encode()` already writes it, with the NUL byte escaped as `\u0000`. Casting the
     * array to a `stdClass` instead would silently drop that name, because `json_encode()` skips a NUL-leading
     * object property as private or protected.
     */
    public function testDiscoveryEncodesMetadataWithNulLeadingKeyAsObject(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
            "MSG \$SRV.PING 2 _INBOX.ping 0\r\n\r\n",
            "MSG \$SRV.INFO 5 _INBOX.info 0\r\n\r\n",
            "MSG \$SRV.STATS 8 _INBOX.stats 0\r\n\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $this->startEchoServiceWithMetadata($client, ['a' => 'b', "\0k" => 'v']);

        $client->processIncoming()->await();
        $client->processIncoming()->await();
        $client->processIncoming()->await();

        $writes = implode('', $transport->writes);
        self::assertStringNotContainsString('"metadata":{"a":"b"}', $writes, 'the NUL-leading name must not be dropped');
        self::assertGreaterThanOrEqual(
            3,
            substr_count($writes, '"metadata":{"a":"b","\u0000k":"v"}'),
            'PING (service), INFO (service + endpoint), and STATS replies must all carry the full metadata',
        );
    }

    /**
     * Starts the echo service with the same metadata value at service and endpoint level, routed through a
     * `mixed` parameter: the literal `['0' => 'x']` is `array<int,string>` to PHPStan (PHP stores the key '0' as
     * int 0, #299's whole point), while service()'s and addEndpoint()'s own docblocks say `array<string,string>`
     * - exactly the caller-side mismatch the bug describes. This keeps that mismatch out of the test above,
     * without touching either method's own type.
     */
    private function startEchoServiceWithMetadata(NatsClient $client, mixed $metadata): void
    {
        $client->service('echo', '1.0.0', null, $metadata)
            ->addEndpoint('echo', 'svc.echo', static fn(NatsMessage $message): string => $message->payload, metadata: $metadata)
            ->start()->await();
    }

    /**
     * Extracts and JSON-decodes the body of the first PUB to the given reply subject. Used to tell
     * apart a published `null` from a published `""`, which `assertStringContainsString()` cannot
     * (#349): `decodePublishedBody()` in `tests/Unit/Mutation/Service_3MutationTest.php` is the model.
     *
     * @param list<string> $writes
     * @return array<string,mixed>
     */
    private function decodePublishedBody(array $writes, string $replySubject): array
    {
        $joined = implode('', $writes);
        $needle = 'PUB ' . $replySubject . ' ';
        $start = strpos($joined, $needle);
        self::assertNotFalse($start, "No PUB to {$replySubject} was written.");

        // PUB <subject> <len>\r\n<body>\r\n - skip past the header line to the body.
        $headerEnd = strpos($joined, "\r\n", $start);
        self::assertNotFalse($headerEnd);
        $bodyStart = $headerEnd + 2;
        $bodyEnd = strpos($joined, "\r\n", $bodyStart);
        self::assertNotFalse($bodyEnd);
        $body = substr($joined, $bodyStart, $bodyEnd - $bodyStart);

        /** @var array<string,mixed> $decoded */
        $decoded = json_decode($body, true, 512, JSON_THROW_ON_ERROR);

        return $decoded;
    }

    /**
     * Starts an "echo" service with no description and four endpoints covering every queue-group
     * shape: the default queue group, an explicit `null`, an explicit `''`, and a named group. The
     * "default-qg" handler always throws "boom", so a test that requests it can pin the resulting
     * `last_error`; it is never invoked by a test that only reads discovery replies.
     */
    private function startFourQueueGroupService(NatsClient $client): Service
    {
        return $client->service('echo', '1.0.0')
            ->addEndpoint('default-qg', 'svc.default-qg', static function (): string {
                throw new \RuntimeException('boom');
            })
            ->addEndpoint('null-qg', 'svc.null-qg', static fn(NatsMessage $message): string => $message->payload, queueGroup: null)
            ->addEndpoint('empty-qg', 'svc.empty-qg', static fn(NatsMessage $message): string => $message->payload, queueGroup: '')
            ->addEndpoint('named-qg', 'svc.named-qg', static fn(NatsMessage $message): string => $message->payload, queueGroup: 'qg');
    }

    /**
     * #349: ADR-32 types INFO's top-level `description` and each endpoint's `queue_group` as
     * strings, and async-nats 0.53.0 refuses a JSON `null` there. A service without a description,
     * and every queue-group shape (default, explicit `null`, explicit `''`, named), must send `""`
     * on the wire where the PHP value is `null` - never omit or add a key.
     */
    public function testInfoSendsEmptyStringForNullDescriptionAndQueueGroup(): void
    {
        $transport = new FakeTransport([
            ...$this->infoAndPong(),
            // sid 5 = $SRV.INFO.<name>.
            "MSG \$SRV.INFO.echo 5 _INBOX.info 0\r\n\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $service = $this->startFourQueueGroupService($client);
        $service->start()->await();

        $client->processIncoming()->await();

        $info = $this->decodePublishedBody($transport->writes, '_INBOX.info');

        self::assertSame('', $info['description'] ?? null);
        // Comparing whole entries (not just queue_group) is what catches an extra last_error key.
        self::assertSame([
            ['name' => 'default-qg', 'subject' => 'svc.default-qg', 'queue_group' => 'q', 'metadata' => []],
            ['name' => 'null-qg', 'subject' => 'svc.null-qg', 'queue_group' => '', 'metadata' => []],
            ['name' => 'empty-qg', 'subject' => 'svc.empty-qg', 'queue_group' => '', 'metadata' => []],
            ['name' => 'named-qg', 'subject' => 'svc.named-qg', 'queue_group' => 'qg', 'metadata' => []],
        ], $info['endpoints'] ?? null);
    }

    /**
     * #349: STATS has the same queue_group contract as INFO, plus `last_error`, which must be `""`
     * for an endpoint that has not failed, the failing handler's message once it has, and `""`
     * again for every endpoint after reset() - never `null` on the wire.
     */
    public function testStatsSendsEmptyStringForNullQueueGroupAndLastError(): void
    {
        $transport = new FakeTransport($this->infoAndPong());

        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $service = $this->startFourQueueGroupService($client);
        $service->start()->await();

        // sid 8 = $SRV.STATS.<name>, requested before any request is made.
        $transport->pushReadChunk("MSG \$SRV.STATS.echo 8 _INBOX.stats1 0\r\n\r\n");
        $client->processIncoming()->await();
        $stats1 = $this->decodePublishedBody($transport->writes, '_INBOX.stats1');

        self::assertSame(['q', '', '', 'qg'], array_column($stats1['endpoints'], 'queue_group'));
        self::assertSame(['', '', '', ''], array_column($stats1['endpoints'], 'last_error'));

        // sid 13 = the "default-qg" endpoint (endpoints start at 13, in the order they were added);
        // its handler always throws "boom".
        $transport->pushReadChunk("MSG svc.default-qg 13 _INBOX.req 5\r\nhello\r\n");
        $client->processIncoming()->await();

        $transport->pushReadChunk("MSG \$SRV.STATS.echo 8 _INBOX.stats2 0\r\n\r\n");
        $client->processIncoming()->await();
        $stats2 = $this->decodePublishedBody($transport->writes, '_INBOX.stats2');

        self::assertSame(['boom', '', '', ''], array_column($stats2['endpoints'], 'last_error'));

        $service->reset();

        $transport->pushReadChunk("MSG \$SRV.STATS.echo 8 _INBOX.stats3 0\r\n\r\n");
        $client->processIncoming()->await();
        $stats3 = $this->decodePublishedBody($transport->writes, '_INBOX.stats3');

        self::assertSame(['', '', '', ''], array_column($stats3['endpoints'], 'last_error'));
        self::assertSame(['q', '', '', 'qg'], array_column($stats3['endpoints'], 'queue_group'));
    }

    /**
     * #349: the string "0" is falsy to `?:` and `empty()`, which must not be mistaken for the
     * substitution's `=== null` check - a service and endpoint using "0" as a real value must pass
     * it through unchanged on every discovery reply.
     */
    public function testDiscoveryKeepsTheStringZeroUnchanged(): void
    {
        $transport = new FakeTransport([
            ...$this->infoAndPong(),
            // sid 5 = $SRV.INFO.<name>.
            "MSG \$SRV.INFO.echo 5 _INBOX.info 0\r\n\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $service = $client->service('echo', '1.0.0', '0')
            ->addEndpoint('echo', 'svc.echo', static function (): string {
                throw new \RuntimeException('0');
            }, queueGroup: '0');
        $service->start()->await();

        $client->processIncoming()->await();
        $info = $this->decodePublishedBody($transport->writes, '_INBOX.info');

        self::assertSame('0', $info['description'] ?? null);
        self::assertSame('0', $info['endpoints'][0]['queue_group'] ?? null);

        // sid 13 = the "echo" endpoint; its handler always throws "0".
        $transport->pushReadChunk("MSG svc.echo 13 _INBOX.req 5\r\nhello\r\n");
        $client->processIncoming()->await();

        // sid 8 = $SRV.STATS.<name>.
        $transport->pushReadChunk("MSG \$SRV.STATS.echo 8 _INBOX.stats 0\r\n\r\n");
        $client->processIncoming()->await();
        $stats = $this->decodePublishedBody($transport->writes, '_INBOX.stats');

        self::assertSame('0', $stats['endpoints'][0]['queue_group'] ?? null);
        self::assertSame('0', $stats['endpoints'][0]['last_error'] ?? null);
    }

    /**
     * #349: the null-to-empty-string substitution is scoped to description/queue_group/last_error
     * only. A declared schema or custom stats data that happens to contain a null must reach the
     * wire unchanged, and the PING/SCHEMA replies - which carry none of the three fields - must not
     * gain a stray key (the `??=` wrong shape would add "description" to PING and "last_error" to
     * every INFO entry).
     */
    public function testDiscoveryLeavesOtherNullsAndOtherRepliesAlone(): void
    {
        $schema = ['type' => ['string', 'null'], 'default' => null];

        $transport = new FakeTransport([
            ...$this->infoAndPong(),
            // sids 2/5/8/11 = $SRV.PING/$SRV.INFO/$SRV.STATS/$SRV.SCHEMA.<name>.
            "MSG \$SRV.PING.echo 2 _INBOX.ping 0\r\n\r\n",
            "MSG \$SRV.INFO.echo 5 _INBOX.info 0\r\n\r\n",
            "MSG \$SRV.STATS.echo 8 _INBOX.stats 0\r\n\r\n",
            "MSG \$SRV.SCHEMA.echo 11 _INBOX.schema 0\r\n\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $service = $client->service('echo', '1.0.0')
            ->addEndpoint(
                'echo',
                'svc.echo',
                static fn(NatsMessage $message): string => $message->payload,
                schema: $schema,
                statsHandler: static fn(): array => ['note' => null],
            );
        $service->start()->await();

        $client->processIncoming()->await();
        $client->processIncoming()->await();
        $client->processIncoming()->await();
        $client->processIncoming()->await();

        $ping = $this->decodePublishedBody($transport->writes, '_INBOX.ping');
        self::assertSame(['type', 'name', 'id', 'version', 'metadata'], array_keys($ping));

        $info = $this->decodePublishedBody($transport->writes, '_INBOX.info');
        self::assertSame($schema, $info['endpoints'][0]['schema'] ?? null);

        $stats = $this->decodePublishedBody($transport->writes, '_INBOX.stats');
        self::assertSame(['note' => null], $stats['endpoints'][0]['data'] ?? null);

        $schemaResponse = $this->decodePublishedBody($transport->writes, '_INBOX.schema');
        self::assertSame(['name', 'subject', 'schema'], array_keys($schemaResponse['endpoints'][0]));
    }

    /**
     * #349: statsSnapshot() is a public, documented PHP API (unlike the $SRV.STATS wire reply) and
     * keeps returning `null` for "no queue group" and "no error yet" - testResetClearsStats() and
     * HandlerFailureDuringOperationTest stay green because of this.
     */
    public function testStatsSnapshotKeepsNullForNoQueueGroupAndNoError(): void
    {
        $transport = new FakeTransport($this->infoAndPong());

        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $service = $this->startFourQueueGroupService($client);
        $service->start()->await();

        $endpoints = $service->statsSnapshot()['endpoints'];
        self::assertSame(['q', null, null, 'qg'], array_column($endpoints, 'queue_group'));
        self::assertSame([null, null, null, null], array_column($endpoints, 'last_error'));
    }

    public function testInfoIncludesEndpointSchema(): void
    {
        // #101: ADR-32 stabilizes only PING/INFO/STATS, so a spec-conformant consumer reads schema from
        // the standard $SRV.INFO response. A declared endpoint schema must appear in the info_response.
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
            "MSG \$SRV.INFO.echo 5 _INBOX.info 0\r\n\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $schema = ['type' => 'object', 'properties' => ['msg' => ['type' => 'string']]];
        $service = $client->service('echo', '1.0.0', 'Echo service')
            ->addEndpoint('echo', 'svc.echo', static fn(NatsMessage $message): string => $message->payload, schema: $schema);
        $service->start()->await();

        $client->processIncoming()->await();

        $writes = implode('', $transport->writes);
        self::assertStringContainsString('io.nats.micro.v1.info_response', $writes);
        self::assertStringContainsString('"schema":{"type":"object"', $writes);
    }

    public function testInfoOmitsSchemaWhenEndpointHasNone(): void
    {
        // An endpoint without a declared schema must not emit a schema key in the INFO response.
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
            "MSG \$SRV.INFO.echo 5 _INBOX.info 0\r\n\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $service = $client->service('echo', '1.0.0', 'Echo service')
            ->addEndpoint('echo', 'svc.echo', static fn(NatsMessage $message): string => $message->payload);
        $service->start()->await();

        $client->processIncoming()->await();

        $writes = implode('', $transport->writes);
        self::assertStringContainsString('io.nats.micro.v1.info_response', $writes);
        self::assertStringNotContainsString('"schema"', $writes);
    }

    public function testDiscoveryReplies(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
            "MSG \$SRV.PING 1 _INBOX.ping 0\r\n\r\n",
            "MSG \$SRV.INFO.echo 5 _INBOX.info 0\r\n\r\n",
            "MSG \$SRV.STATS.echo 8 _INBOX.stats 0\r\n\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $service = $client->service('echo', '1.0.0', 'Echo service')
            ->addEndpoint('echo', 'svc.echo', static fn(NatsMessage $message): string => $message->payload);
        $service->start()->await();

        $client->processIncoming()->await();
        $client->processIncoming()->await();
        $client->processIncoming()->await();

        $writes = implode('', $transport->writes);
        self::assertStringContainsString('PUB _INBOX.ping', $writes);
        self::assertStringContainsString('io.nats.micro.v1.ping_response', $writes);
        self::assertStringContainsString('PUB _INBOX.info', $writes);
        self::assertStringContainsString('io.nats.micro.v1.info_response', $writes);
        self::assertStringContainsString('PUB _INBOX.stats', $writes);
        self::assertStringContainsString('io.nats.micro.v1.stats_response', $writes);
    }

    /**
     * Verifies endpoint request is processed and response is published to reply subject.
     */
    public function testEndpointHandlesRequests(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
            "MSG svc.echo 13 _INBOX.req 5\r\nhello\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $service = $client->service('echo', '1.0.0')
            ->addEndpoint('echo', 'svc.echo', static fn(NatsMessage $message): array => ['echo' => $message->payload]);
        $service->start()->await();

        $client->processIncoming()->await();

        $writes = implode('', $transport->writes);
        self::assertStringContainsString('PUB _INBOX.req', $writes);
        self::assertStringContainsString('{"echo":"hello"}', $writes);
    }

    public function testEndpointResponseEncodeFailureDoesNotTearDownDispatch(): void
    {
        // #97: a handler returning a value json_encode cannot encode (binary / non-UTF-8) must not let the
        // JsonException escape the shared dispatch loop and abort delivery for every subscription. The bad
        // request gets a controlled 500; a subsequent request to another endpoint is still served.
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
            // Endpoint 'bad' (sid 13) returns an un-encodable array; endpoint 'good' (sid 14) returns 'ok'.
            "MSG svc.bad 13 _INBOX.bad 5\r\nhello\r\n",
            "MSG svc.good 14 _INBOX.good 5\r\nhello\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $service = $client->service('svc', '1.0.0')
            ->addEndpoint('bad', 'svc.bad', static fn(NatsMessage $message): array => ['data' => "\xff\xfe\xfa"])
            ->addEndpoint('good', 'svc.good', static fn(NatsMessage $message): string => 'ok');
        $service->start()->await();

        // Neither delivery may throw out of the dispatch loop.
        $client->processIncoming()->await();
        $client->processIncoming()->await();

        $writes = implode('', $transport->writes);
        // The bad request received a controlled service error (500) rather than crashing the loop.
        self::assertStringContainsString('_INBOX.bad', $writes);
        self::assertStringContainsString('Nats-Service-Error', $writes);
        // The good endpoint was still served after the bad one's encode failure (dispatch survived).
        self::assertStringContainsString('PUB _INBOX.good', $writes);
        self::assertStringContainsString("ok\r\n", $writes);
    }

    /**
     * Verifies stop unsubscribes all registered service subscriptions.
     */
    public function testStopUnsubscribesAll(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $service = $client->service('echo', '1.0.0')
            ->addEndpoint('echo', 'svc.echo', static fn(NatsMessage $message): string => $message->payload);
        $service->start()->await();
        $service->stop()->await();

        $writes = implode('', $transport->writes);
        self::assertStringContainsString("UNSUB 1\r\n", $writes);
        self::assertStringContainsString("UNSUB 13\r\n", $writes);
    }

    /**
     * Connects a client on the transport and starts the service "svc" with one endpoint, svc.early: the discovery
     * subscriptions take the sids 1-12, svc.early 13, so the first endpoint added after start() gets 14 (#348).
     *
     * @return array{NatsClient, Service}
     */
    private function startServiceWithAnEarlyEndpoint(FakeTransport $transport): array
    {
        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $service = $client->service('svc', '1.0.0')
            ->addEndpoint('early', 'svc.early', static fn(NatsMessage $message): string => 'early:' . $message->payload);
        $service->start()->await();

        return [$client, $service];
    }

    /**
     * The sids of the SUBs written so far for the subject that no UNSUB has released (#348).
     *
     * @return list<string>
     */
    private static function sidsStillSubscribedFor(FakeTransport $transport, string $subject): array
    {
        $writes = implode('', $transport->writes);
        preg_match_all('/(?<!UN)SUB ' . preg_quote($subject, '/') . ' (?:\S+ )?(\d+)\r\n/', $writes, $subscribed);
        preg_match_all('/UNSUB (\d+)\r\n/', $writes, $released);

        return array_values(array_diff($subscribed[1], $released[1]));
    }

    /**
     * An endpoint added to a started service is subscribed before addEndpoint() returns, once, with its queue group,
     * without subscribing the earlier endpoint again; a request to it gets the handler's reply, and INFO lists it
     * (#348). It used to be listed by INFO and STATS while nothing subscribed it.
     */
    public function testAddEndpointOnAStartedServiceSubscribesItBeforeReturning(): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        [$client, $service] = $this->startServiceWithAnEarlyEndpoint($transport);
        // The request and the INFO request arrive only once the late SUB is on the wire, as a server sends them.
        $transport->enqueueOnWriteContaining["SUB svc.late q 14\r\n"] = [
            "MSG svc.late 14 _INBOX.req 5\r\nhello\r\n",
            "MSG \$SRV.INFO.svc 5 _INBOX.info 0\r\n\r\n",
        ];

        $service->addEndpoint('late', 'svc.late', static fn(NatsMessage $message): string => 'late:' . $message->payload);

        $writes = implode('', $transport->writes);
        self::assertSame(1, substr_count($writes, 'SUB svc.late '));
        self::assertStringContainsString("SUB svc.late q 14\r\n", $writes);
        self::assertSame(1, substr_count($writes, 'SUB svc.early '));

        $client->processIncoming()->await();
        $client->processIncoming()->await();

        $writes = implode('', $transport->writes);
        self::assertStringContainsString("PUB _INBOX.req 10\r\nlate:hello\r\n", $writes);
        self::assertStringContainsString('PUB _INBOX.info ', $writes);
        self::assertStringContainsString('"subject":"svc.late"', $writes);
    }

    /**
     * On a started service, addEndpoint() with a subject the client cannot subscribe (whitespace) throws an
     * \InvalidArgumentException at the call, before its SUB, twice in a row (not "already registered" the
     * second time): INFO and STATS list only the earlier endpoint, and the same subject fails the same way
     * again instead of being subscribed (#359). It used to throw the connection's ProtocolException from the
     * SUB itself.
     */
    public function testAddEndpointWhoseSubjectIsInvalidOnAStartedServiceThrowsAndLeavesNothingBehind(): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        [$client, $service] = $this->startServiceWithAnEarlyEndpoint($transport);

        $this->assertLateAddFailsTwiceAndLeavesNothingBehind($service, 'svc.bad subject', \InvalidArgumentException::class, 'Subject must not contain whitespace');
        self::assertStringNotContainsString('SUB svc.bad', implode('', $transport->writes));

        $transport->pushReadChunk("MSG \$SRV.INFO.svc 5 _INBOX.info 0\r\n\r\n");
        $client->processIncoming()->await();
        $writes = implode('', $transport->writes);
        self::assertStringContainsString('PUB _INBOX.info ', $writes);
        self::assertStringContainsString('"subject":"svc.early"', $writes);
        self::assertStringNotContainsString('svc.bad', $writes);
    }

    /**
     * A late subscribe on a client closed after start() makes addEndpoint() throw "Connection is not open" and leaves
     * nothing behind, twice in a row (#348).
     */
    public function testAddEndpointOnAStartedServiceWhoseClientIsClosedThrowsAndLeavesNothingBehind(): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        [$client, $service] = $this->startServiceWithAnEarlyEndpoint($transport);
        $client->disconnect()->await();

        $this->assertLateAddFailsTwiceAndLeavesNothingBehind($service, 'svc.late', ConnectionException::class, 'Connection is not open');
        self::assertStringNotContainsString('SUB svc.late', implode('', $transport->writes));
    }

    /**
     * @param class-string<\Throwable> $expectedClass
     */
    private function assertLateAddFailsTwiceAndLeavesNothingBehind(Service $service, string $subject, string $expectedClass, string $expectedMessage): void
    {
        for ($attempt = 1; $attempt <= 2; $attempt++) {
            $thrown = null;
            try {
                $service->addEndpoint('late', $subject, static fn(NatsMessage $message): string => 'late:' . $message->payload);
            } catch (\Throwable $e) {
                $thrown = $e;
            }

            self::assertInstanceOf($expectedClass, $thrown, 'attempt ' . $attempt);
            self::assertStringContainsString($expectedMessage, $thrown->getMessage(), 'attempt ' . $attempt);
            self::assertSame(
                ['svc.early'],
                array_column($service->statsSnapshot()['endpoints'], 'subject'),
                'attempt ' . $attempt,
            );
        }
    }

    /**
     * @return iterable<string, array{\Closure(Service): void, string}>
     */
    public static function lateEndpointRegistrations(): iterable
    {
        yield 'Service::addEndpoint()' => [
            static function (Service $service): void {
                $service->addEndpoint('late', 'svc.late', static fn(NatsMessage $message): string => 'late:' . $message->payload);
            },
            'svc.late',
        ];

        yield 'ServiceGroup::addEndpoint()' => [
            static function (Service $service): void {
                $service->addGroup('g')->addEndpoint('late', 'late', static fn(NatsMessage $message): string => 'late:' . $message->payload);
            },
            'g.late',
        ];
    }

    /**
     * stop() releases an endpoint added after start(), and the next start() subscribes it exactly once, with the
     * other endpoints; also for an endpoint added through a group (#348).
     *
     * @param \Closure(Service): void $addLate
     */
    #[DataProvider('lateEndpointRegistrations')]
    public function testStopReleasesALateEndpointAndTheNextStartSubscribesItOnce(\Closure $addLate, string $subject): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        [, $service] = $this->startServiceWithAnEarlyEndpoint($transport);

        $addLate($service);
        self::assertStringContainsString("SUB {$subject} q 14\r\n", implode('', $transport->writes));

        $service->stop()->await();
        self::assertStringContainsString("UNSUB 14\r\n", implode('', $transport->writes));
        self::assertSame([], self::sidsStillSubscribedFor($transport, $subject));

        $service->start()->await();

        // Discovery takes the sids 15-26 again, svc.early 27, the late endpoint 28.
        $writes = implode('', $transport->writes);
        self::assertSame(2, substr_count($writes, "SUB {$subject} "));
        self::assertStringContainsString("SUB {$subject} q 28\r\n", $writes);
        self::assertSame(2, substr_count($writes, 'SUB svc.early '));
        self::assertSame(['28'], self::sidsStillSubscribedFor($transport, $subject));
    }

    /**
     * The late SUB uses the queue group stored on the endpoint, never addEndpoint()'s raw argument: null and '' both
     * subscribe without one, a name subscribes with it (#348).
     */
    public function testAddEndpointOnAStartedServiceSubscribesWithTheStoredQueueGroup(): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        [, $service] = $this->startServiceWithAnEarlyEndpoint($transport);
        $handler = static fn(NatsMessage $message): string => $message->payload;

        $service->addEndpoint('n', 'svc.n', $handler, null);
        $service->addEndpoint('e', 'svc.e', $handler, '');
        $service->addEndpoint('c', 'svc.c', $handler, 'custom');

        $writes = implode('', $transport->writes);
        self::assertStringContainsString("SUB svc.n 14\r\n", $writes);
        self::assertStringContainsString("SUB svc.e 15\r\n", $writes);
        self::assertStringContainsString("SUB svc.c custom 16\r\n", $writes);
    }

    /**
     * An endpoint added after start() is subscribed at once with the queue group it resolves to: the service's, a
     * group's, the one a nested group inherits from its group, and none under a group created with `null` (#350).
     */
    public function testAddEndpointOnAStartedServiceSubscribesWithTheResolvedQueueGroup(): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();
        $handler = static fn(NatsMessage $message): string => $message->payload;

        $service = $client->service('svc', '1.0.0', queueGroup: 'svcq')
            ->addEndpoint('early', 'svc.early', $handler);
        $group = $service->addGroup('grp', 'grpq');
        $nested = $group->addGroup('nested');
        $none = $service->addGroup('none', null);
        $service->start()->await();

        // Discovery takes the sids 1-12, svc.early 13; each late endpoint's SUB is written before addEndpoint() returns.
        $service->addEndpoint('late', 'svc.late', $handler);
        self::assertStringContainsString("SUB svc.late svcq 14\r\n", implode('', $transport->writes));
        $group->addEndpoint('late-grouped', 'late', $handler);
        self::assertStringContainsString("SUB grp.late grpq 15\r\n", implode('', $transport->writes));
        $nested->addEndpoint('late-nested', 'late', $handler);
        self::assertStringContainsString("SUB grp.nested.late grpq 16\r\n", implode('', $transport->writes));
        $none->addEndpoint('late-none', 'late', $handler);
        self::assertStringContainsString("SUB none.late 17\r\n", implode('', $transport->writes));

        self::assertSame(
            ['svc.early' => 'svcq', 'svc.late' => 'svcq', 'grp.late' => 'grpq', 'grp.nested.late' => 'grpq', 'none.late' => null],
            self::endpointQueueGroupsOnTheWire($transport),
        );
    }

    /**
     * An endpoint added while start() is subscribing the endpoints stored before it is subscribed by that start(),
     * once, and released by stop() (#348). start() used to go over a copy of the endpoints taken before its first SUB,
     * while addEndpoint() only stored it, so it was never subscribed.
     */
    public function testEndpointAddedWhileStartIsSubscribingIsSubscribedByThatStart(): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $service = $client->service('svc', '1.0.0')
            ->addEndpoint('early', 'svc.early', static fn(NatsMessage $message): string => 'early:' . $message->payload);
        $transport->onWrite = static function (string $bytes) use ($service): array {
            if (str_contains($bytes, 'SUB svc.early ')) {
                $service->addEndpoint('late', 'svc.late', static fn(NatsMessage $message): string => 'late:' . $message->payload);
            }

            return [];
        };

        $service->start()->await();

        $writes = implode('', $transport->writes);
        self::assertSame(1, substr_count($writes, 'SUB svc.late '));
        self::assertStringContainsString("SUB svc.late q 14\r\n", $writes);

        $service->stop()->await();
        self::assertSame([], self::sidsStillSubscribedFor($transport, 'svc.late'));
    }

    /**
     * @return iterable<string, array{\Closure(Service): Future<void>}>
     */
    public static function waysToStopAService(): iterable
    {
        yield 'stop()' => [static fn(Service $service): Future => $service->stop()];
        yield 'drain()' => [static fn(Service $service): Future => $service->drain()];
    }

    /**
     * A late subscribe that stop() or drain() overtakes (begun before them, its SUB still being written) is released
     * by addEndpoint() itself, so nothing stays subscribed while the service is stopped, and the next start()
     * subscribes the endpoint once (#348). Its sid would otherwise land in the list after the stop has read and
     * cleared it.
     *
     * @param \Closure(Service): Future<void> $stop
     */
    #[DataProvider('waysToStopAService')]
    public function testLateSubscribeThatAStopOvertakesIsReleased(\Closure $stop): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        [, $service] = $this->startServiceWithAnEarlyEndpoint($transport);
        // Answers drain()'s flush; stop() sends no PING.
        $transport->enqueueOnWriteContaining["PING\r\n"] = ["PONG\r\n"];

        $adding = async(static function () use ($service): void {
            $service->addEndpoint('late', 'svc.late', static fn(NatsMessage $message): string => 'late:' . $message->payload);
        });
        $stop($service)->await();
        $adding->await();

        $writes = implode('', $transport->writes);
        self::assertSame(1, substr_count($writes, 'SUB svc.late '), 'the late SUB was on its way when the stop began');
        self::assertSame([], self::sidsStillSubscribedFor($transport, 'svc.late'));
        self::assertSame([], self::sidsStillSubscribedFor($transport, 'svc.early'));

        $service->start()->await();
        self::assertSame(2, substr_count(implode('', $transport->writes), 'SUB svc.late '));
        self::assertCount(1, self::sidsStillSubscribedFor($transport, 'svc.late'));
    }

    /**
     * An endpoint added while stop() or drain() is releasing the subscriptions is only stored: nothing stays
     * subscribed while the service is stopped, and the next start() subscribes it once (#348).
     *
     * @param \Closure(Service): Future<void> $stop
     */
    #[DataProvider('waysToStopAService')]
    public function testEndpointAddedWhileAStopReleasesTheSubscriptionsIsOnlyStored(\Closure $stop): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        [, $service] = $this->startServiceWithAnEarlyEndpoint($transport);
        $transport->enqueueOnWriteContaining["PING\r\n"] = ["PONG\r\n"];

        $adding = null;
        $transport->onWrite = static function (string $bytes) use ($service, &$adding): array {
            if (str_contains($bytes, "UNSUB 13\r\n")) {
                $adding = async(static function () use ($service): void {
                    $service->addEndpoint('late', 'svc.late', static fn(NatsMessage $message): string => 'late:' . $message->payload);
                });
            }

            return [];
        };

        $stop($service)->await();
        self::assertInstanceOf(Future::class, $adding);
        $adding->await();

        self::assertSame([], self::sidsStillSubscribedFor($transport, 'svc.late'));

        $service->start()->await();
        self::assertCount(1, self::sidsStillSubscribedFor($transport, 'svc.late'));
        self::assertSame(
            ['svc.early', 'svc.late'],
            array_column($service->statsSnapshot()['endpoints'], 'subject'),
        );
    }

    /**
     * @return iterable<string, array{bool}>
     */
    public static function beforeAndAfterStart(): iterable
    {
        yield 'before start()' => [false];
        yield 'after start()' => [true];
    }

    /**
     * An unsupported handler (an object that is neither callable nor a handler) makes addEndpoint() throw before
     * anything is stored: STATS lists only the earlier endpoint and no SUB is written for its subject (#348). The
     * endpoint used to be stored before the handler was resolved, so it stayed listed, its subject taken, and start()
     * subscribed it.
     */
    #[DataProvider('beforeAndAfterStart')]
    public function testAddEndpointWithAnUnsupportedHandlerStoresNothing(bool $startFirst): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $service = $client->service('svc', '1.0.0')
            ->addEndpoint('early', 'svc.early', static fn(NatsMessage $message): string => 'early:' . $message->payload);
        if ($startFirst) {
            $service->start()->await();
        }

        $thrown = null;
        try {
            $service->addEndpoint('bad', 'svc.bad', new ServiceTestInvalidClassHandler());
        } catch (\InvalidArgumentException $e) {
            $thrown = $e;
        }

        if (!$startFirst) {
            $service->start()->await();
        }

        self::assertInstanceOf(\InvalidArgumentException::class, $thrown);
        self::assertStringContainsString('Unsupported service endpoint handler', $thrown->getMessage());
        self::assertSame(['svc.early'], array_column($service->statsSnapshot()['endpoints'], 'subject'));
        self::assertStringNotContainsString('SUB svc.bad', implode('', $transport->writes));
    }

    /**
     * The four calls that take a queue group on an existing service, each given one with whitespace.
     *
     * @return array<string, \Closure(Service): mixed>
     */
    private static function callsGivingAQueueGroupWithWhitespace(): array
    {
        $handler = static fn(NatsMessage $message): string => $message->payload;

        return [
            'Service::addEndpoint()' => static fn(Service $service): Service => $service->addEndpoint('bad', 'svc.bad', $handler, 'bad q'),
            'ServiceGroup::addEndpoint()' => static fn(Service $service): ServiceGroup => $service->addGroup('grp')->addEndpoint('bad', 'bad', $handler, "bad\tq"),
            'Service::addGroup()' => static fn(Service $service): ServiceGroup => $service->addGroup('grp', "bad\nq"),
            'ServiceGroup::addGroup()' => static fn(Service $service): ServiceGroup => $service->addGroup('grp')->addGroup('nested', "bad\rq"),
        ];
    }

    /**
     * @return iterable<string, array{\Closure(Service): mixed, bool}>
     */
    public static function queueGroupsWithWhitespaceBeforeAndAfterStart(): iterable
    {
        foreach (self::callsGivingAQueueGroupWithWhitespace() as $call => $giveIt) {
            foreach (self::beforeAndAfterStart() as $when => [$startFirst]) {
                yield "{$call} {$when}" => [$giveIt, $startFirst];
            }
        }
    }

    /**
     * A queue group with whitespace (not an ADR-6 `queue-name`) makes the call that gives it throw an
     * \InvalidArgumentException, before and after start(), before anything is stored: STATS lists only the earlier
     * endpoint, and no SUB is written for it, also by a start() after the call (#350). It used to fail at the SUB with a
     * ProtocolException: at start(), or, since 2.44.2, at addEndpoint() on a started service.
     *
     * @param \Closure(Service): mixed $giveIt
     */
    #[DataProvider('queueGroupsWithWhitespaceBeforeAndAfterStart')]
    public function testQueueGroupWithWhitespaceThrowsAtTheCallAndStoresNothing(\Closure $giveIt, bool $startFirst): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $service = $client->service('svc', '1.0.0')
            ->addEndpoint('early', 'svc.early', static fn(NatsMessage $message): string => 'early:' . $message->payload);
        if ($startFirst) {
            $service->start()->await();
        }

        $thrown = null;
        try {
            $giveIt($service);
        } catch (\Throwable $e) {
            $thrown = $e;
        }

        if (!$startFirst) {
            $service->start()->await();
        }

        self::assertInstanceOf(\InvalidArgumentException::class, $thrown);
        self::assertStringContainsString('queue group must not contain whitespace', $thrown->getMessage());
        self::assertSame(['svc.early'], array_column($service->statsSnapshot()['endpoints'], 'subject'));
        self::assertSame(['svc.early' => 'q'], self::endpointQueueGroupsOnTheWire($transport));
    }

    /**
     * The calls that can be given an endpoint subject or a group name the client could never subscribe, each with
     * the subject or name the connection sees (joined and trimmed for a group) and the reason it gives (#359).
     *
     * @return array<string, array{\Closure(Service): mixed, string, string}>
     */
    private static function callsGivingAnInvalidSubjectOrGroupName(): array
    {
        $handler = static fn(NatsMessage $message): string => $message->payload;

        return [
            'Service::addEndpoint() empty token' => [
                static fn(Service $service): Service => $service->addEndpoint('bad', 'svc..x', $handler),
                'svc..x',
                'Subject must not contain empty tokens',
            ],
            'Service::addEndpoint() whitespace' => [
                static fn(Service $service): Service => $service->addEndpoint('bad', 'svc.bad subject', $handler),
                'svc.bad subject',
                'Subject must not contain whitespace',
            ],
            'Service::addEndpoint() misplaced >' => [
                static fn(Service $service): Service => $service->addEndpoint('bad', 'svc.>.x', $handler),
                'svc.>.x',
                'Wildcard ">" must be the last token',
            ],
            'Service::addEndpoint() trailing dot' => [
                static fn(Service $service): Service => $service->addEndpoint('bad', 'svc.', $handler),
                'svc.',
                'Subject must not contain empty tokens',
            ],
            'Service::addEndpoint() partial wildcard' => [
                static fn(Service $service): Service => $service->addEndpoint('bad', 'svc.a*', $handler),
                'svc.a*',
                'Wildcards must occupy an entire token',
            ],
            'ServiceGroup::addEndpoint()' => [
                static fn(Service $service): ServiceGroup => $service->addGroup('grp')->addEndpoint('bad', 'x y', $handler),
                'grp.x y',
                'Subject must not contain whitespace',
            ],
            'Service::addGroup()' => [
                static fn(Service $service): ServiceGroup => $service->addGroup('my group'),
                'my group',
                'Subject must not contain whitespace',
            ],
            'ServiceGroup::addGroup()' => [
                static fn(Service $service): ServiceGroup => $service->addGroup('grp')->addGroup('a..b'),
                'grp.a..b',
                'Subject must not contain empty tokens',
            ],
        ];
    }

    /**
     * @return iterable<string, array{\Closure(Service): mixed, string, string, bool}>
     */
    public static function invalidSubjectsAndGroupNamesBeforeAndAfterStart(): iterable
    {
        foreach (self::callsGivingAnInvalidSubjectOrGroupName() as $call => [$giveIt, $invalid, $reason]) {
            foreach (self::beforeAndAfterStart() as $when => [$startFirst]) {
                yield "{$call} {$when}" => [$giveIt, $invalid, $reason, $startFirst];
            }
        }
    }

    /**
     * An endpoint subject or a group name the client could never subscribe (whitespace, an empty token, a `>` not
     * last, or a `*`/`>` not occupying a whole token) makes the call that gives it throw an
     * \InvalidArgumentException naming it and the connection's reason, before and after start(), before anything
     * is stored: STATS lists only the earlier endpoint, and the only endpoint SUB on the wire is its subject, also
     * by a start() made after the call (#359). It used to be accepted and fail only at start() (or a late
     * subscribe), with the connection's ProtocolException.
     *
     * @param \Closure(Service): mixed $giveIt
     */
    #[DataProvider('invalidSubjectsAndGroupNamesBeforeAndAfterStart')]
    public function testInvalidSubjectOrGroupNameThrowsAtTheCallAndStoresNothing(\Closure $giveIt, string $invalid, string $reason, bool $startFirst): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $service = $client->service('svc', '1.0.0')
            ->addEndpoint('early', 'svc.early', static fn(NatsMessage $message): string => 'early:' . $message->payload);
        if ($startFirst) {
            $service->start()->await();
        }

        $thrown = null;
        try {
            $giveIt($service);
        } catch (\Throwable $e) {
            $thrown = $e;
        }

        if (!$startFirst) {
            $service->start()->await();
        }

        self::assertInstanceOf(\InvalidArgumentException::class, $thrown);
        self::assertStringContainsString($invalid, $thrown->getMessage());
        self::assertStringContainsString($reason, $thrown->getMessage());
        self::assertSame(['svc.early'], array_column($service->statsSnapshot()['endpoints'], 'subject'));
        self::assertSame(['svc.early' => 'q'], self::endpointQueueGroupsOnTheWire($transport));
    }

    /**
     * The calls that add an endpoint on a wildcard subject, or under a group whose name needs trimming or is a
     * single token: all still accepted and subscribed (#359's check must not refuse them).
     *
     * @return array<string, array{\Closure(Service): void, string}>
     */
    private static function callsAddingAWildcardOrDottedSubject(): array
    {
        return [
            'Service::addEndpoint() svc.*' => [
                static function (Service $service): void {
                    $service->addEndpoint('star', 'svc.*', static fn(NatsMessage $m): string => $m->payload);
                },
                'svc.*',
            ],
            'Service::addEndpoint() svc.>' => [
                static function (Service $service): void {
                    $service->addEndpoint('tail', 'svc.>', static fn(NatsMessage $m): string => $m->payload);
                },
                'svc.>',
            ],
            "ServiceGroup::addEndpoint() under addGroup('grp')" => [
                static function (Service $service): void {
                    $service->addGroup('grp')->addEndpoint('star', '*', static fn(NatsMessage $m): string => $m->payload);
                },
                'grp.*',
            ],
            "ServiceGroup::addEndpoint() under addGroup('.dots.')" => [
                static function (Service $service): void {
                    $service->addGroup('.dots.')->addEndpoint('echo', 'echo', static fn(NatsMessage $m): string => $m->payload);
                },
                'dots.echo',
            ],
            "ServiceGroup::addEndpoint() under addGroup('grp.*')" => [
                static function (Service $service): void {
                    $service->addGroup('grp.*')->addEndpoint('echo', 'echo', static fn(NatsMessage $m): string => $m->payload);
                },
                'grp.*.echo',
            ],
        ];
    }

    /**
     * @return iterable<string, array{\Closure(Service): void, string, bool}>
     */
    public static function wildcardAndDottedSubjectsBeforeAndAfterStart(): iterable
    {
        foreach (self::callsAddingAWildcardOrDottedSubject() as $call => [$addIt, $subject]) {
            foreach (self::beforeAndAfterStart() as $when => [$startFirst]) {
                yield "{$call} {$when}" => [$addIt, $subject, $startFirst];
            }
        }
    }

    /**
     * A wildcard endpoint subject (`svc.*`, `svc.>`), a group's own name holding a wildcard token (`grp.*`), and a
     * group whose name needs trimming (`.dots.`) or is a single token (`grp`) are still accepted and subscribed,
     * before and after start() (#359): a check that refused wildcards, or that checked a group's name before it
     * is trimmed, would turn these red instead of the tests above.
     *
     * @param \Closure(Service): void $addIt
     */
    #[DataProvider('wildcardAndDottedSubjectsBeforeAndAfterStart')]
    public function testWildcardAndDottedSubjectsAreStillAcceptedAndSubscribed(\Closure $addIt, string $subject, bool $startFirst): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $service = $client->service('svc', '1.0.0');
        if ($startFirst) {
            $service->start()->await();
        }

        $addIt($service);

        if (!$startFirst) {
            $service->start()->await();
        }

        self::assertSame([$subject], array_column($service->statsSnapshot()['endpoints'], 'subject'));
        self::assertStringContainsString("SUB {$subject} q ", implode('', $transport->writes));
    }

    /**
     * An endpoint on a subject of digits only ("123", a valid subject) is subscribed and answers a request (#348).
     * PHP stores such an array key as an int, and start() passed it to subscribe(string) and failed with a TypeError.
     */
    public function testEndpointOnASubjectOfDigitsOnlyIsSubscribedAndAnswers(): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();
        $transport->enqueueOnWriteContaining["SUB 123 q 13\r\n"] = ["MSG 123 13 _INBOX.req 5\r\nhello\r\n"];

        $service = $client->service('svc', '1.0.0')
            ->addEndpoint('digits', '123', static fn(NatsMessage $message): string => 'digits:' . $message->payload);
        $service->start()->await();
        $client->processIncoming()->await();

        $writes = implode('', $transport->writes);
        self::assertStringContainsString("SUB 123 q 13\r\n", $writes);
        self::assertStringContainsString("PUB _INBOX.req 12\r\ndigits:hello\r\n", $writes);
    }

    /**
     * A start() called while stop() or drain() is still releasing the subscriptions returns at once, so nothing is
     * left subscribed once the next stop() is done (#348 review). With $started cleared before the stop's first
     * await, such a start() subscribed everything, the stop's finally then forgot those sids, and no later stop()
     * released them.
     *
     * @param \Closure(Service): Future<void> $stop
     */
    #[DataProvider('waysToStopAService')]
    public function testStartDuringAStopLeavesNothingSubscribedAfterTheNextStop(\Closure $stop): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        [, $service] = $this->startServiceWithAnEarlyEndpoint($transport);
        $transport->enqueueOnWriteContaining["PING\r\n"] = ["PONG\r\n"];

        $stopping = $stop($service);
        $service->start()->await();
        $stopping->await();
        $service->stop()->await();

        self::assertSame([], self::sidsStillSubscribedFor($transport, 'svc.early'));
    }

    /**
     * The same with a stop() whose last UNSUB (svc.early's sid 13) completes only after the start() called meanwhile
     * has ended: nothing is left subscribed once the next stop() is done (#348 review).
     */
    public function testStartDuringAStopWhoseLastUnsubIsHeldLeavesNothingSubscribedAfterTheNextStop(): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        $holding = new CompletionHoldingTransport($transport);
        $client = $this->own(new NatsClient(new NatsOptions(), $holding));
        $client->connect()->await();
        $service = $client->service('svc', '1.0.0')
            ->addEndpoint('early', 'svc.early', static fn(NatsMessage $message): string => 'early:' . $message->payload);
        $service->start()->await();
        $holding->holdCompletionOfNextWriteContaining("UNSUB 13\r\n", 0.3);

        $stopping = $service->stop();
        $service->start()->await();
        $stopping->await();
        $service->stop()->await();

        self::assertSame([], self::sidsStillSubscribedFor($transport, 'svc.early'));
    }

    /**
     * One late subscribe overtaken by a drain() and a stop() together releases its own sid: nothing stays subscribed
     * after both, nor after the next start() and stop() (#348 review). Two stops that each moved the run generation
     * back and forth would leave it at the value the add read, and the sid would be kept past both stops.
     */
    public function testLateSubscribeOvertakenByADrainAndAStopIsReleased(): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        [, $service] = $this->startServiceWithAnEarlyEndpoint($transport);
        $transport->enqueueOnWriteContaining["PING\r\n"] = ["PONG\r\n"];

        $adding = async(static function () use ($service): void {
            $service->addEndpoint('late', 'svc.late', static fn(NatsMessage $message): string => 'late:' . $message->payload);
        });
        $draining = $service->drain();
        $stopping = $service->stop();
        $draining->await();
        $stopping->await();
        $adding->await();
        $leftAfterTheStops = self::sidsStillSubscribedFor($transport, 'svc.late');

        $service->start()->await();
        $service->stop()->await();
        $leftAfterARestart = self::sidsStillSubscribedFor($transport, 'svc.late');

        self::assertSame([], $leftAfterTheStops);
        self::assertSame([], $leftAfterARestart);
    }

    /**
     * A done handler that starts the service again and awaits it restarts it after stop() or drain(), as before
     * #348: the stop no longer counts as running when it calls the handler, so that start() subscribes everything,
     * and the next stop() releases it (#348 review).
     *
     * @param \Closure(Service): Future<void> $stop
     */
    #[DataProvider('waysToStopAService')]
    public function testDoneHandlerThatAwaitsStartRestartsTheService(\Closure $stop): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        [, $service] = $this->startServiceWithAnEarlyEndpoint($transport);
        $transport->enqueueOnWriteContaining["PING\r\n"] = ["PONG\r\n"];
        $calls = 0;
        $service->onDone(static function (Service $service) use (&$calls): void {
            if ($calls++ === 0) {
                $service->start()->await();
            }
        });

        $stop($service)->await();
        // Discovery takes the sids 14-25 again, svc.early 26.
        self::assertSame(['26'], self::sidsStillSubscribedFor($transport, 'svc.early'));

        $service->stop()->await();
        self::assertSame([], self::sidsStillSubscribedFor($transport, 'svc.early'));
        self::assertSame(2, $calls);
    }

    /**
     * Connects a client on the transport and returns the service "svc" with one endpoint, svc.early, not started: the
     * first start() gives discovery the sids 1-12 and svc.early 13 (#355).
     */
    private function serviceWithAnEarlyEndpoint(TransportInterface $transport): Service
    {
        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        return $client->service('svc', '1.0.0')
            ->addEndpoint('early', 'svc.early', static fn(NatsMessage $message): string => 'early:' . $message->payload);
    }

    private static function isStarted(Service $service): bool
    {
        return (new \ReflectionProperty($service, 'started'))->getValue($service) === true;
    }

    /**
     * Two start() calls made before either has ended subscribe everything once, and stop() then leaves nothing
     * subscribed (#355). Each used to subscribe discovery and svc.early on its own, and stop() released only the sids
     * of the start() that ended last.
     */
    public function testTwoStartsBeforeEitherHasEndedSubscribeEverythingOnce(): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        $service = $this->serviceWithAnEarlyEndpoint($transport);

        $first = $service->start();
        $second = $service->start();
        $first->await();
        $second->await();

        $writes = implode('', $transport->writes);
        self::assertSame(1, substr_count($writes, 'SUB $SRV.PING '));
        self::assertSame(1, substr_count($writes, 'SUB svc.early '));

        $service->stop()->await();
        self::assertSame([], self::sidsStillSubscribedFor($transport, '$SRV.PING'));
        self::assertSame([], self::sidsStillSubscribedFor($transport, 'svc.early'));
    }

    /**
     * A start() awaited on its own while an earlier start() that nobody awaits yet is still subscribing returns with
     * the service started and svc.early subscribed once, as sid 13; stop() then leaves nothing subscribed (#355).
     */
    public function testAStartAwaitedWhileAnEarlierStartSubscribesReturnsWithTheServiceStarted(): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        $service = $this->serviceWithAnEarlyEndpoint($transport);

        $notAwaited = $service->start();
        $service->start()->await();

        self::assertTrue(self::isStarted($service));
        self::assertSame(['13'], self::sidsStillSubscribedFor($transport, 'svc.early'));

        $service->stop()->await();
        self::assertSame([], self::sidsStillSubscribedFor($transport, '$SRV.PING'));
        self::assertSame([], self::sidsStillSubscribedFor($transport, 'svc.early'));
        $notAwaited->await();
    }

    /**
     * @return iterable<string, array{\Closure(Service): Future<void>}>
     */
    public static function waysToEndARun(): iterable
    {
        yield 'its timeout' => [static fn(Service $service): Future => $service->run(0.05)];
        yield 'a cancellation requested before it began' => [
            static function (Service $service): Future {
                $cancelled = new DeferredCancellation();
                $cancelled->cancel();

                return $service->run(null, $cancelled->getCancellation());
            },
        ];
    }

    /**
     * run() called after a start() that nobody awaited subscribes svc.early once, and nothing is left subscribed once
     * it has ended, on its timeout or on a cancellation requested before it began; the service is then not started
     * (#355). run()'s own start() used to subscribe everything a second time, and its stop() released one set only.
     *
     * @param \Closure(Service): Future<void> $run
     */
    #[DataProvider('waysToEndARun')]
    public function testRunAfterAStartNobodyAwaitedLeavesNothingSubscribed(\Closure $run): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        self::answerTheDrainsPing($transport);
        $service = $this->serviceWithAnEarlyEndpoint($transport);

        $notAwaited = $service->start();
        $run($service)->await();

        self::assertSame(1, substr_count(implode('', $transport->writes), 'SUB svc.early '));
        self::assertSame([], self::sidsStillSubscribedFor($transport, '$SRV.PING'));
        self::assertSame([], self::sidsStillSubscribedFor($transport, 'svc.early'));
        self::assertFalse(self::isStarted($service));
        $notAwaited->await();
    }

    /**
     * stop() or drain() called while a start() is still subscribing waits for that start(), then releases everything:
     * once both have ended, nothing of svc.early or discovery is subscribed, the service is not started, and the done
     * handler has run once. A later start() subscribes svc.early once, and the next stop() releases it (#355). The
     * stop used to end first, with nothing to release yet, and the start() then left the service started.
     *
     * @param \Closure(Service): Future<void> $stop
     */
    #[DataProvider('waysToStopAService')]
    public function testAStopCalledWhileAStartSubscribesWaitsForItAndReleasesEverything(\Closure $stop): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        $service = $this->serviceWithAnEarlyEndpoint($transport);
        // Answers drain()'s flush; stop() sends no PING.
        $transport->enqueueOnWriteContaining["PING\r\n"] = ["PONG\r\n"];
        $doneCalls = 0;
        $service->onDone(static function () use (&$doneCalls): void {
            $doneCalls++;
        });

        $starting = $service->start();
        $stopping = $stop($service);
        $starting->await();
        $stopping->await();

        self::assertSame([], self::sidsStillSubscribedFor($transport, '$SRV.PING'));
        self::assertSame([], self::sidsStillSubscribedFor($transport, 'svc.early'));
        self::assertFalse(self::isStarted($service));
        self::assertSame(1, $doneCalls);

        $service->start()->await();
        self::assertSame(2, substr_count(implode('', $transport->writes), 'SUB svc.early '));
        self::assertCount(1, self::sidsStillSubscribedFor($transport, 'svc.early'));

        $service->stop()->await();
        self::assertSame([], self::sidsStillSubscribedFor($transport, 'svc.early'));
    }

    /**
     * A drain() called while a start() is still subscribing flushes the UNSUBs of what that start() subscribed: its
     * PING is written after the last of them, svc.early's `UNSUB 13` (#355).
     */
    public function testADrainCalledWhileAStartSubscribesFlushesTheUnsubsOfThatStart(): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        $service = $this->serviceWithAnEarlyEndpoint($transport);
        $transport->enqueueOnWriteContaining["PING\r\n"] = ["PONG\r\n"];
        // The handshake's own PING was written before.
        $writtenBefore = count($transport->writes);

        $starting = $service->start();
        $draining = $service->drain();
        $starting->await();
        $draining->await();

        $written = array_slice($transport->writes, $writtenBefore);
        $lastUnsub = array_key_last(array_filter($written, static fn(string $bytes): bool => str_contains($bytes, "UNSUB 13\r\n")));
        $flush = array_search("PING\r\n", $written, true);
        self::assertIsInt($lastUnsub, 'drain() released svc.early');
        self::assertIsInt($flush, 'drain() flushed');
        self::assertGreaterThan($lastUnsub, $flush);
    }

    /**
     * A start() awaited after a stop() or drain() that overlapped an earlier start() has ended, before that earlier
     * start() is awaited, starts the service: svc.early is subscribed once, and the next stop() leaves nothing (#355).
     * The stop used to end before the earlier start() did, and both starts subscribed everything.
     *
     * @param \Closure(Service): Future<void> $stop
     */
    #[DataProvider('waysToStopAService')]
    public function testAStartAfterAStopThatOverlappedAStartStartsTheServiceOnce(\Closure $stop): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        $service = $this->serviceWithAnEarlyEndpoint($transport);
        $transport->enqueueOnWriteContaining["PING\r\n"] = ["PONG\r\n"];

        $starting = $service->start();
        $stopping = $stop($service);
        $stopping->await();
        $service->start()->await();
        $starting->await();

        self::assertTrue(self::isStarted($service));
        self::assertCount(1, self::sidsStillSubscribedFor($transport, 'svc.early'));

        $service->stop()->await();
        self::assertSame([], self::sidsStillSubscribedFor($transport, '$SRV.PING'));
        self::assertSame([], self::sidsStillSubscribedFor($transport, 'svc.early'));
    }

    /**
     * An endpoint added right after a start() that a stop() or drain() overlapped has ended, before that stop has,
     * is only stored: nothing of it or of svc.early is left once the stop has ended. The next start() subscribes it
     * once, and stop() releases it (#355). Without the stop's wait that start() left the service started, so the
     * endpoint was subscribed at once.
     *
     * @param \Closure(Service): Future<void> $stop
     */
    #[DataProvider('waysToStopAService')]
    public function testAnEndpointAddedAfterAStartThatAStopOverlappedIsOnlyStored(\Closure $stop): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        $service = $this->serviceWithAnEarlyEndpoint($transport);
        $transport->enqueueOnWriteContaining["PING\r\n"] = ["PONG\r\n"];

        $starting = $service->start();
        $stopping = $stop($service);
        $starting->await();
        $service->addEndpoint('late', 'svc.late', static fn(NatsMessage $message): string => 'late:' . $message->payload);
        self::assertStringNotContainsString('SUB svc.late ', implode('', $transport->writes));
        $stopping->await();

        self::assertSame([], self::sidsStillSubscribedFor($transport, 'svc.late'));
        self::assertSame([], self::sidsStillSubscribedFor($transport, 'svc.early'));

        $service->start()->await();
        self::assertSame(1, substr_count(implode('', $transport->writes), 'SUB svc.late '));
        self::assertCount(1, self::sidsStillSubscribedFor($transport, 'svc.late'));

        $service->stop()->await();
        self::assertSame([], self::sidsStillSubscribedFor($transport, 'svc.late'));
    }

    /**
     * A start() that fails (an endpoint on a subject the client refuses), with a second start() called before it has
     * ended: both throw that failure and nothing is left subscribed; once the cause is gone, a later start() starts
     * the service once (#355). A start() that kept the failed start's Future would throw again.
     */
    public function testAStartCalledWhileAStartFailsThrowsItsFailureAndALaterStartStartsOnce(): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        $service = $this->serviceWithAnEarlyEndpoint($transport);
        // addEndpoint() itself now refuses this subject (#359): store it as the old addEndpoint() did, so the
        // SUB written by start() is still what fails here.
        RefusedSubjectEndpoint::storeOn($service, 'bad', 'bad subject');

        $first = $service->start();
        $second = $service->start();
        foreach (['first' => $first, 'second' => $second] as $which => $starting) {
            try {
                $starting->await();
                self::fail("the {$which} start() did not throw");
            } catch (ProtocolException $e) {
                self::assertStringContainsString('Subject must not contain whitespace', $e->getMessage(), $which);
            }
        }

        self::assertSame([], self::sidsStillSubscribedFor($transport, '$SRV.PING'));
        self::assertSame([], self::sidsStillSubscribedFor($transport, 'svc.early'));
        self::assertFalse(self::isStarted($service));

        // The cause goes: the endpoint on the refused subject is removed (the Service has no call for that).
        foreach (['endpoints', 'handlers'] as $property) {
            $reflection = new \ReflectionProperty($service, $property);
            $stored = $reflection->getValue($service);
            self::assertIsArray($stored);
            unset($stored['bad subject']);
            $reflection->setValue($service, $stored);
        }

        $service->start()->await();
        self::assertTrue(self::isStarted($service));
        self::assertCount(1, self::sidsStillSubscribedFor($transport, '$SRV.PING'));
        self::assertCount(1, self::sidsStillSubscribedFor($transport, 'svc.early'));

        $service->stop()->await();
        self::assertSame([], self::sidsStillSubscribedFor($transport, 'svc.early'));
    }

    /**
     * A stop() or drain() called while a start() that fails is still subscribing ends without that failure, which is
     * the start()'s caller's: nothing is left subscribed, the service is not started and the done handler has run
     * once (#355). A guard: the stop waits for the start() and must not take its failure over.
     *
     * @param \Closure(Service): Future<void> $stop
     */
    #[DataProvider('waysToStopAService')]
    public function testAStopCalledWhileAStartFailsLeavesTheFailureToTheStartsCaller(\Closure $stop): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        $service = $this->serviceWithAnEarlyEndpoint($transport);
        // addEndpoint() itself now refuses this subject (#359): store it as the old addEndpoint() did, so the
        // SUB written by start() is still what fails here.
        RefusedSubjectEndpoint::storeOn($service, 'bad', 'bad subject');
        $transport->enqueueOnWriteContaining["PING\r\n"] = ["PONG\r\n"];
        $doneCalls = 0;
        $service->onDone(static function () use (&$doneCalls): void {
            $doneCalls++;
        });
        $writtenBefore = count($transport->writes);

        $starting = $service->start();
        $stopping = $stop($service);
        $stopping->await();

        try {
            $starting->await();
            self::fail('start() did not throw');
        } catch (ProtocolException $e) {
            self::assertStringContainsString('Subject must not contain whitespace', $e->getMessage());
        }

        self::assertSame([], self::sidsStillSubscribedFor($transport, '$SRV.PING'));
        self::assertSame([], self::sidsStillSubscribedFor($transport, 'svc.early'));
        self::assertFalse(self::isStarted($service));
        self::assertSame(1, $doneCalls);
        // Nothing was left to release, so a drain() did not flush either.
        self::assertNotContains("PING\r\n", array_slice($transport->writes, $writtenBefore));
    }

    /**
     * A done handler that starts the service again, called by a stop() or drain() that overlapped a start(): the
     * restart subscribes svc.early once, and the next stop() leaves nothing subscribed (#355). The overlapped start()
     * and the restart used to subscribe everything side by side, and the next stop() released one set only.
     *
     * @param \Closure(Service): Future<void> $stop
     */
    #[DataProvider('waysToStopAService')]
    public function testADoneHandlerThatRestartsAfterAStopThatOverlappedAStartSubscribesOnce(\Closure $stop): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        $service = $this->serviceWithAnEarlyEndpoint($transport);
        $transport->enqueueOnWriteContaining["PING\r\n"] = ["PONG\r\n"];
        $calls = 0;
        $service->onDone(static function (Service $service) use (&$calls): void {
            if ($calls++ === 0) {
                $service->start()->await();
            }
        });

        $starting = $service->start();
        $stopping = $stop($service);
        $starting->await();
        $stopping->await();

        self::assertTrue(self::isStarted($service));
        self::assertCount(1, self::sidsStillSubscribedFor($transport, 'svc.early'));

        $service->stop()->await();
        self::assertSame([], self::sidsStillSubscribedFor($transport, '$SRV.PING'));
        self::assertSame([], self::sidsStillSubscribedFor($transport, 'svc.early'));
        self::assertSame(2, $calls);
    }

    /**
     * A drain() and a stop() together, the drain's flush held 0.3 s: a start() called after the stop() has ended,
     * while the drain still flushes, returns at once, and nothing is left subscribed after the drain, nor after the
     * next start() and stop() (#355). A guard that the running stops are counted: with a flag, the stop() that ended
     * first cleared it, that start() subscribed everything, and the drain then forgot those sids (sid 26).
     */
    public function testAStartAfterAStopWhileADrainStillFlushesSubscribesNothing(): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        $holding = new CompletionHoldingTransport($transport);
        $service = $this->serviceWithAnEarlyEndpoint($holding);
        $service->start()->await();
        $transport->enqueueOnWriteContaining["PING\r\n"] = ["PONG\r\n"];
        $holding->holdCompletionOfNextWriteContaining("PING\r\n", 0.3);

        $draining = $service->drain();
        $stopping = $service->stop();
        $stopping->await();
        $service->start()->await();
        self::assertFalse($draining->isComplete(), 'the drain still flushes');
        $draining->await();
        $leftAfterTheDrain = self::sidsStillSubscribedFor($transport, 'svc.early');

        $service->start()->await();
        $service->stop()->await();
        $leftAfterARestart = self::sidsStillSubscribedFor($transport, 'svc.early');

        self::assertSame([], $leftAfterTheDrain);
        self::assertSame([], $leftAfterARestart);
    }

    /**
     * On a service never started, a stop() or drain() called and not awaited, then start() awaited, then the stop:
     * the start() returns without throwing and subscribes nothing, the service is not started, and the done handler
     * has run once. A start() after the stop has ended starts the service with svc.early subscribed once (#355). The
     * stop used to end before the start() ran, with nothing to release, and that start() then started the service.
     *
     * @param \Closure(Service): Future<void> $stop
     */
    #[DataProvider('waysToStopAService')]
    public function testAStartCalledBeforeAStopOfAServiceNeverStartedHasEndedSubscribesNothing(\Closure $stop): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        $service = $this->serviceWithAnEarlyEndpoint($transport);
        // Answers a flush should one be written: neither stop here has anything to release, so neither writes a PING.
        $transport->enqueueOnWriteContaining["PING\r\n"] = ["PONG\r\n"];
        $doneCalls = 0;
        $service->onDone(static function () use (&$doneCalls): void {
            $doneCalls++;
        });

        $stopping = $stop($service);
        $service->start()->await();
        $stopping->await();

        self::assertFalse(self::isStarted($service));
        self::assertStringNotContainsString('SUB svc.early ', implode('', $transport->writes));
        self::assertSame(1, $doneCalls);

        $service->start()->await();
        self::assertTrue(self::isStarted($service));
        self::assertSame(['13'], self::sidsStillSubscribedFor($transport, 'svc.early'));

        $service->stop()->await();
        self::assertSame([], self::sidsStillSubscribedFor($transport, 'svc.early'));
    }

    /**
     * Verifies grouped hierarchy API prefixes endpoint subjects correctly.
     */
    public function testGroupedEndpointHierarchy(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
            "MSG svc.v1.echo 13 _INBOX.req 5\r\nhello\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $service = $client->service('echo', '1.0.0');
        $service->addGroup('svc')->addGroup('v1')->addEndpoint(
            'echo-v1',
            'echo',
            static fn(NatsMessage $message): string => 'v1:' . $message->payload,
        );

        $service->start()->await();
        $client->processIncoming()->await();

        $writes = implode('', $transport->writes);
        self::assertStringContainsString('SUB svc.v1.echo q 13' . "\r\n", $writes);
        self::assertStringContainsString('PUB _INBOX.req', $writes);
        self::assertStringContainsString('v1:hello', $writes);

        $stats = $service->statsSnapshot();
        self::assertSame('svc.v1.echo', $stats['endpoints'][0]['subject'] ?? null);
    }

    /**
     * Verifies grouping trims empty dot segments when prefixes/subjects are blank.
     */
    public function testGroupJoinHandlesEmptySegments(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $service = $client->service('echo', '1.0.0');
        $service->addGroup('')->addEndpoint('root', 'echo', static fn(NatsMessage $message): string => $message->payload);
        $service->addGroup('svc')->addEndpoint('svc-root', '', static fn(NatsMessage $message): string => $message->payload);

        $subjects = array_map(
            static fn(array $endpoint): string => (string) ($endpoint['subject'] ?? ''),
            $service->statsSnapshot()['endpoints'] ?? [],
        );

        self::assertContains('echo', $subjects);
        self::assertContains('svc', $subjects);
    }

    /**
     * Verifies SCHEMA discovery subscriptions and responses include endpoint schemas.
     */
    public function testSchemaDiscoveryResponse(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
            "MSG \$SRV.SCHEMA.echo 11 _INBOX.schema 0\r\n\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $schema = ['type' => 'object', 'properties' => ['msg' => ['type' => 'string']]];

        $service = $client->service('echo', '1.0.0')
            ->addEndpoint('echo', 'svc.echo', static fn(NatsMessage $message): string => $message->payload, schema: $schema);
        $service->start()->await();

        $client->processIncoming()->await();

        $writes = implode('', $transport->writes);
        self::assertStringContainsString('SUB $SRV.SCHEMA 10' . "\r\n", $writes);
        self::assertStringContainsString('PUB _INBOX.schema', $writes);
        self::assertStringContainsString('io.nats.micro.v1.schema_response', $writes);
        self::assertStringContainsString('"schema":', $writes);
    }

    /**
     * Verifies stats include parity-oriented endpoint metrics and stable started timestamp.
     */
    public function testStatsIncludeDetailedMetrics(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
            "MSG svc.echo 13 _INBOX.req1 5\r\nhello\r\n",
            "MSG svc.echo 13 _INBOX.req2 4\r\nboom\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $service = $client->service('echo', '1.0.0')
            ->addEndpoint('echo', 'svc.echo', static function (NatsMessage $message): string {
                if ($message->payload === 'boom') {
                    throw new \RuntimeException('handler failed');
                }

                return $message->payload;
            });
        $service->start()->await();

        $client->processIncoming()->await();
        $client->processIncoming()->await();

        $stats = $service->statsSnapshot();
        $endpoint = $stats['endpoints'][0] ?? [];

        self::assertSame(2, $endpoint['num_requests'] ?? null);
        self::assertSame(1, $endpoint['num_errors'] ?? null);
        self::assertSame('handler failed', $endpoint['last_error'] ?? null);
        self::assertGreaterThanOrEqual(0, $endpoint['processing_time'] ?? -1);
        self::assertGreaterThanOrEqual(0, $endpoint['average_processing_time'] ?? -1);

        $statsAgain = $service->statsSnapshot();
        self::assertSame($stats['started'] ?? null, $statsAgain['started'] ?? null);
    }

    /**
     * Verifies the stats 'started' timestamp is UTC regardless of the process default timezone, so
     * its hardcoded Z suffix is truthful (ADR-32, #132).
     */
    public function testStartedTimestampIsUtcRegardlessOfDefaultTimezone(): void
    {
        $previousTimezone = date_default_timezone_get();
        // A zone with a large offset: a local-time timestamp stamped with Z would be hours off UTC.
        date_default_timezone_set('Pacific/Kiritimati');

        try {
            $client = $this->own(new NatsClient(new NatsOptions(), new FakeTransport()));
            $service = $client->service('echo', '1.0.0');

            $started = $service->statsSnapshot()['started'] ?? null;
            self::assertIsString($started);
            self::assertMatchesRegularExpression('/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{6}Z$/', $started);

            $parsed = \DateTimeImmutable::createFromFormat(
                'Y-m-d\TH:i:s.u\Z',
                $started,
                new \DateTimeZone('UTC'),
            );
            self::assertInstanceOf(\DateTimeImmutable::class, $parsed);
            // Parsed as UTC, the value must be "now"; a local Kiritimati (+14) time would be ~14h off.
            self::assertLessThan(60, abs($parsed->getTimestamp() - time()));
        } finally {
            date_default_timezone_set($previousTimezone);
        }
    }

    public function testHandlerCanRespondWithCustomServiceError(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
            "MSG svc.echo 13 _INBOX.req 4\r\nboom\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $service = $client->service('echo', '1.0.0')
            ->addEndpoint('echo', 'svc.echo', static function (NatsMessage $message): string {
                throw new \IDCT\NATS\Services\ServiceError(429, 'Rate limited', '{"retry_after":5}');
            });
        $service->start()->await();

        $client->processIncoming()->await();

        $writes = implode('', $transport->writes);
        // The handler's chosen code/description appear in the micro-spec error headers (not 500/generic).
        self::assertStringContainsString('Nats-Service-Error:Rate limited', $writes);
        self::assertStringContainsString('Nats-Service-Error-Code:429', $writes);
        // The custom body is delivered verbatim.
        self::assertStringContainsString('{"retry_after":5}', $writes);
        self::assertStringNotContainsString('Internal server error', $writes);

        // The error is counted and recorded with the handler's description.
        $endpoint = $service->statsSnapshot()['endpoints'][0] ?? [];
        self::assertSame(1, $endpoint['num_errors'] ?? null);
        self::assertSame('Rate limited', $endpoint['last_error'] ?? null);
    }

    public function testHandlerErrorResponseDoesNotLeakExceptionMessage(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
            "MSG svc.echo 13 _INBOX.req 4\r\nboom\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $service = $client->service('echo', '1.0.0')
            ->addEndpoint('echo', 'svc.echo', static function (NatsMessage $message): string {
                throw new \RuntimeException('secret-dsn user:pass@db-host');
            });
        $service->start()->await();

        $client->processIncoming()->await();

        // The error reply sent to the (untrusted) requester must NOT contain the raw exception text.
        $writes = implode('', $transport->writes);
        self::assertStringContainsString('Internal server error', $writes);
        self::assertStringNotContainsString('secret-dsn', $writes);

        // Micro-spec error headers are present so a generic client can detect the failure.
        self::assertStringContainsString('HPUB _INBOX.req ', $writes);
        self::assertStringContainsString('Nats-Service-Error:Internal server error', $writes);
        self::assertStringContainsString('Nats-Service-Error-Code:500', $writes);

        // The real detail is still available to the operator server-side (lastError / STATS).
        $endpoint = $service->statsSnapshot()['endpoints'][0] ?? [];
        self::assertSame('secret-dsn user:pass@db-host', $endpoint['last_error'] ?? null);
    }

    public function testStatsOmitsNonSpecAliasKeys(): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $service = $client->service('echo', '1.0.0')
            ->addEndpoint('echo', 'svc.echo', static fn(NatsMessage $message): string => 'ok');

        $endpoint = $service->statsSnapshot()['endpoints'][0] ?? [];

        // Spec field names are present; the non-spec aliases are gone.
        self::assertArrayHasKey('num_requests', $endpoint);
        self::assertArrayHasKey('num_errors', $endpoint);
        self::assertArrayNotHasKey('requests', $endpoint);
        self::assertArrayNotHasKey('errors', $endpoint);
    }

    /**
     * @return iterable<string, array{string}>
     */
    public static function serviceNamesThatAreNotTokens(): iterable
    {
        // A dot would break $SRV.PING.<name> subject construction / over-subscribe.
        yield 'dot' => ['bad.name'];
        yield 'space' => ['my service'];
        yield 'empty' => [''];
    }

    #[DataProvider('serviceNamesThatAreNotTokens')]
    public function testServiceRejectsInvalidName(string $name): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $this->expectException(\InvalidArgumentException::class);
        $this->expectExceptionMessage('Service name');
        $client->service($name, '1.0.0');
    }

    public function testServiceRejectsNonSemverVersion(): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $this->expectException(\InvalidArgumentException::class);
        $this->expectExceptionMessage('semantic version');
        $client->service('calc', 'v1');
    }

    /**
     * @return iterable<string, array{string}>
     */
    public static function semanticVersions(): iterable
    {
        yield 'version core' => ['1.2.3'];
        yield 'pre-release' => ['1.2.3-rc.1'];
        yield 'build' => ['1.2.3+build.5'];
        yield 'pre-release and build' => ['1.2.3-rc.1+build.5'];
        yield 'dotted build after a pre-release' => ['1.0.0-beta+exp.sha.5114f85'];
        yield 'leading zero in a build identifier' => ['1.0.0-alpha+001'];
        yield 'hyphens inside identifiers' => ['1.0.0-x-y-z.4+21AF26D3---117B344092BD'];
        yield 'major version zero' => ['0.1.0'];
        yield 'numbers of two digits' => ['10.20.30'];
        yield 'zero as a pre-release identifier' => ['1.2.3-rc.0'];
        yield 'upper case in a pre-release identifier' => ['1.2.3-RC1'];
        yield 'every kind of identifier' => ['1.2.3-0.10.0aB-1.-+0.B-1.001'];
    }

    /**
     * A SemVer 2.0.0 version is accepted and reported as given (ADR-32, #448).
     */
    #[DataProvider('semanticVersions')]
    public function testServiceAcceptsASemanticVersion(string $version): void
    {
        $client = $this->own(new NatsClient(new NatsOptions(), new FakeTransport()));

        self::assertSame($version, $client->service('calc', $version)->statsSnapshot()['version']);
    }

    /**
     * @return iterable<string, array{string}>
     */
    public static function versionsThatAreNotSemantic(): iterable
    {
        yield 'trailing newline' => ["1.2.3\n"];
        yield 'empty pre-release identifiers' => ['1.2.3-..'];
        yield 'leading zero in the version core' => ['01.2.3'];
        yield 'leading zero in a numeric pre-release identifier' => ['1.2.3-01'];
        yield 'calendar version with leading zeros' => ['2026.01.05'];
        yield 'leading zero in the second number' => ['24.04.1'];
        yield 'leading zero in the third number' => ['1.2.03'];
        yield 'empty build identifier' => ['1.2.3+a..b'];
        yield 'no third number' => ['1.2'];
        yield 'a fourth number' => ['1.2.3.4'];
        yield 'a v prefix' => ['v1.2.3'];
        yield 'no dot after the first number' => ['1x2.3'];
        yield 'no dot after the second number' => ['1.2x3'];
        yield 'leading zero in a later pre-release identifier' => ['1.2.3-rc.01'];
        yield 'underscore in a pre-release identifier' => ['1.2.3-rc_1'];
        yield 'underscore in a build identifier' => ['1.2.3+a_1'];
    }

    #[DataProvider('versionsThatAreNotSemantic')]
    public function testServiceRejectsAVersionThatIsNotSemantic(string $version): void
    {
        $client = $this->own(new NatsClient(new NatsOptions(), new FakeTransport()));

        $this->expectException(\InvalidArgumentException::class);
        $this->expectExceptionMessage('Service version must be a semantic version, e.g. "1.2.3"');
        $client->service('calc', $version);
    }

    public function testServiceRejectsANameWithATrailingNewline(): void
    {
        $client = $this->own(new NatsClient(new NatsOptions(), new FakeTransport()));

        $this->expectException(\InvalidArgumentException::class);
        $this->expectExceptionMessage('Service name must be non-empty and match ^[A-Za-z0-9_-]+$');
        $client->service("orders\n", '1.0.0');
    }

    public function testAddEndpointRejectsANameWithATrailingNewline(): void
    {
        $client = $this->own(new NatsClient(new NatsOptions(), new FakeTransport()));
        $service = $client->service('orders', '1.0.0');

        $this->expectException(\InvalidArgumentException::class);
        $this->expectExceptionMessage('Service endpoint name must be non-empty and match ^[A-Za-z0-9_-]+$ (ADR-32)');
        $service->addEndpoint("list\n", 'orders.list', static fn(NatsMessage $message): string => 'ok');
    }

    /**
     * Upper and lower case letters, digits, `_` and `-` are allowed in a service name and an endpoint name (ADR-32).
     */
    public function testServiceAndEndpointNamesWithEveryKindOfAllowedCharacterAreAccepted(): void
    {
        $client = $this->own(new NatsClient(new NatsOptions(), new FakeTransport()));
        $service = $client->service('Order_Svc-2', '1.0.0')
            ->addEndpoint('List_v2-B', 'orders.list', static fn(NatsMessage $message): string => 'ok');

        $stats = $service->statsSnapshot();

        self::assertSame('Order_Svc-2', $stats['name']);
        self::assertSame(['List_v2-B'], array_column($stats['endpoints'], 'name'));
    }

    public function testValidationRejectionEmitsRequestEnd(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
            "MSG svc.v 13 _INBOX.r 2\r\nhi\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $events = [];
        $service = $client->service('val', '1.0.0')
            ->addObserver(static function (string $event, ServiceEndpoint $endpoint, NatsMessage $message, array $context) use (&$events): void {
                $events[] = $event;
            })
            ->withRequestValidator(static fn(NatsMessage $message, array $schema): string => 'bad input')
            ->addEndpoint('v', 'svc.v', static fn(NatsMessage $message): string => 'ok', schema: ['type' => 'object']);
        $service->start()->await();

        $client->processIncoming()->await();

        // A schema-rejected request must still emit the terminal request_end (so observer spans/gauges
        // opened on request_start are not leaked).
        self::assertSame(['request_start', 'request_error', 'request_end'], $events);
    }

    public function testStartRollsBackAndClearsStateOnPartialFailure(): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        // The second endpoint's subject is invalid (whitespace): it is stored the way addEndpoint() used to
        // store it (#359: addEndpoint() itself now refuses it before anything is stored), so the subscribe at
        // start() fails after discovery + the first endpoint already subscribed.
        $service = $client->service('echo', '1.0.0')
            ->addEndpoint('good', 'svc.good', static fn(NatsMessage $message): string => 'ok');
        RefusedSubjectEndpoint::storeOn($service, 'bad', 'bad subject');

        try {
            $service->start()->await();
            self::fail('Expected start() to throw on the invalid subject');
        } catch (\Throwable) {
            // expected
        }

        // A partial failure must leave no lingering SIDs and must NOT mark the service started, so a
        // retried start() is not silently a no-op.
        self::assertSame([], (new \ReflectionProperty($service, 'subscriptionSids'))->getValue($service));
        self::assertFalse((new \ReflectionProperty($service, 'started'))->getValue($service));
    }

    /**
     * Verifies reset clears accumulated endpoint statistics.
     */
    public function testResetClearsStats(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
            "MSG svc.echo 13 _INBOX.req1 5\r\nhello\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $service = $client->service('echo', '1.0.0')
            ->addEndpoint('echo', 'svc.echo', static fn(NatsMessage $message): string => $message->payload);
        $service->start()->await();

        $client->processIncoming()->await();
        $service->reset();

        $stats = $service->statsSnapshot();
        $endpoint = $stats['endpoints'][0] ?? [];

        self::assertSame(0, $endpoint['num_requests'] ?? null);
        self::assertSame(0, $endpoint['num_errors'] ?? null);
        self::assertNull($endpoint['last_error'] ?? null);
        self::assertSame(0, $endpoint['processing_time'] ?? null);
        self::assertSame(0, $endpoint['average_processing_time'] ?? null);
    }

    /**
     * Verifies endpoint schema validator can reject requests with a structured error response.
     */
    public function testRequestValidatorCanRejectRequests(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
            "MSG svc.echo 13 _INBOX.req1 5\r\nhello\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $handled = false;
        $service = $client->service('echo', '1.0.0')
            ->withRequestValidator(static fn(NatsMessage $message, array $schema): ?string => $schema === [] ? null : 'payload does not match schema')
            ->addEndpoint('echo', 'svc.echo', static function (NatsMessage $message) use (&$handled): string {
                $handled = true;

                return $message->payload;
            }, schema: ['type' => 'object']);
        $service->start()->await();

        $client->processIncoming()->await();

        self::assertFalse($handled);

        $writes = implode('', $transport->writes);
        self::assertStringContainsString('"code":"VALIDATION_ERROR"', $writes);
        self::assertStringContainsString('"payload does not match schema"', $writes);
        self::assertStringContainsString('"type":"io.nats.micro.v1.error"', $writes);

        $stats = $service->statsSnapshot();
        $endpoint = $stats['endpoints'][0] ?? [];
        self::assertSame(1, $endpoint['num_requests'] ?? null);
        self::assertSame(1, $endpoint['num_errors'] ?? null);
    }

    /**
     * A request validator that throws is answered like a handler that throws: the endpoint counts the error and
     * keeps the exception's text as its last error, its observers see request_error (HANDLER_ERROR) and
     * request_end, and the requester gets a HANDLER_ERROR 500 reply without that text. The exception used to
     * escape the endpoint into the read that delivered the request: no reply, no error counted, and the read
     * failed with it.
     */
    public function testRequestValidatorThatThrowsIsAnsweredLikeAHandlerThatThrows(): void
    {
        $transport = new FakeTransport([...$this->infoAndPong(), "MSG svc.v 13 _INBOX.req 2\r\n{}\r\n"]);
        $client = $this->own(new NatsClient(new NatsOptions(pingIntervalSeconds: 0), $transport));
        $client->connect()->await();

        $events = [];
        $handled = false;
        $service = $client->service('val', '1.0.0')
            ->withRequestValidator(static function (): ?string {
                throw new \RuntimeException('validator broke');
            })
            ->addObserver(static function (string $event, ServiceEndpoint $endpoint, NatsMessage $message, array $context) use (&$events): void {
                $events[] = $event === 'request_error' ? $event . ':' . $context['code'] : $event;
            })
            ->addEndpoint('v', 'svc.v', static function () use (&$handled): string {
                $handled = true;

                return 'ok';
            }, schema: ['type' => 'object']);
        $service->start()->await();

        $client->processIncoming()->await();

        self::assertFalse($handled, 'the handler did not run');
        self::assertSame(['request_start', 'request_error:HANDLER_ERROR', 'request_end'], $events);
        $endpoint = $service->statsSnapshot()['endpoints'][0] ?? [];
        self::assertSame(1, $endpoint['num_requests'] ?? null);
        self::assertSame(1, $endpoint['num_errors'] ?? null);
        self::assertSame('validator broke', $endpoint['last_error'] ?? null);
        $writes = implode('', $transport->writes);
        self::assertStringContainsString('HPUB _INBOX.req ', $writes);
        self::assertStringContainsString('Nats-Service-Error-Code:500', $writes);
        self::assertStringContainsString('"code":"HANDLER_ERROR"', $writes);
        self::assertStringNotContainsString('validator broke', $writes, 'the exception text stays server-side');
    }

    /**
     * A request validator that throws a ServiceError gets the reply it chose, as a handler that throws one does.
     */
    public function testRequestValidatorThatThrowsAServiceErrorGetsTheReplyItChose(): void
    {
        $transport = new FakeTransport([...$this->infoAndPong(), "MSG svc.v 13 _INBOX.req 2\r\n{}\r\n"]);
        $client = $this->own(new NatsClient(new NatsOptions(pingIntervalSeconds: 0), $transport));
        $client->connect()->await();

        $service = $client->service('val', '1.0.0')
            ->withRequestValidator(static function (): ?string {
                throw new \IDCT\NATS\Services\ServiceError(503, 'schema registry unavailable');
            })
            ->addEndpoint('v', 'svc.v', static fn(NatsMessage $message): string => 'ok', schema: ['type' => 'object']);
        $service->start()->await();

        $client->processIncoming()->await();

        $writes = implode('', $transport->writes);
        self::assertStringContainsString('Nats-Service-Error-Code:503', $writes);
        self::assertStringContainsString('Nats-Service-Error:schema registry unavailable', $writes);
        $endpoint = $service->statsSnapshot()['endpoints'][0] ?? [];
        self::assertSame(1, $endpoint['num_errors'] ?? null);
        self::assertSame('schema registry unavailable', $endpoint['last_error'] ?? null);
    }

    /**
     * Verifies observers receive request lifecycle events and correlation metadata.
     */
    public function testObserversReceiveLifecycleEvents(): void
    {
        $headerPayload = "NATS/1.0\r\nX-Request-Id:req-42\r\n\r\n";
        $bodyPayload = 'hello';
        $merged = $headerPayload . $bodyPayload;
        $headerBytes = strlen($headerPayload);
        $totalBytes = strlen($merged);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
            "HMSG svc.echo 13 _INBOX.req {$headerBytes} {$totalBytes}\r\n{$merged}\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $events = [];
        $service = $client->service('echo', '1.0.0')
            ->addObserver(static function (string $event, $endpoint, NatsMessage $message, array $context) use (&$events): void {
                $events[] = [
                    'event' => $event,
                    'correlation_id' => $context['correlation_id'] ?? null,
                    'subject' => $message->subject,
                ];
            })
            ->addEndpoint('echo', 'svc.echo', static fn(NatsMessage $message): string => $message->payload);
        $service->start()->await();

        $client->processIncoming()->await();

        self::assertSame('request_start', $events[0]['event'] ?? null);
        self::assertSame('request_end', $events[1]['event'] ?? null);
        self::assertSame('req-42', $events[0]['correlation_id'] ?? null);
        self::assertSame('svc.echo', $events[0]['subject']);
    }

    /**
     * Verifies a successful request that carries headers on a service with NO observers still
     * replies correctly. Since #140 this path skips building the observer context entirely (no
     * header parse); there is no counting seam to assert the skip directly (NatsHeaders is a
     * static utility and NatsMessage is final), so this pins the observable behavior: headers
     * present, zero observers, correct success reply.
     */
    public function testSuccessfulRequestWithHeadersAndNoObserversRepliesCorrectly(): void
    {
        $headerPayload = "NATS/1.0\r\nX-Request-Id:req-77\r\n\r\n";
        $bodyPayload = 'ping';
        $merged = $headerPayload . $bodyPayload;
        $headerBytes = strlen($headerPayload);
        $totalBytes = strlen($merged);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
            "HMSG svc.echo 13 _INBOX.req {$headerBytes} {$totalBytes}\r\n{$merged}\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $service = $client->service('echo', '1.0.0')
            ->addEndpoint('echo', 'svc.echo', static fn(NatsMessage $message): string => 'pong:' . $message->payload);
        $service->start()->await();

        $client->processIncoming()->await();

        $writes = implode('', $transport->writes);
        self::assertStringContainsString('PUB _INBOX.req', $writes);
        self::assertStringContainsString('pong:ping', $writes);

        $stats = $service->statsSnapshot();
        $endpoint = $stats['endpoints'][0] ?? [];
        self::assertSame(1, $endpoint['num_requests'] ?? null);
        self::assertSame(0, $endpoint['num_errors'] ?? null);
    }

    /**
     * Verifies built-in schema validator adapter is applied through convenience API.
     */
    public function testWithSchemaValidatorUsesAdapter(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
            "MSG svc.echo 13 _INBOX.req1 16\r\n{\"id\":\"invalid\"}\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $service = $client->service('echo', '1.0.0')
            ->withSchemaValidator(new BasicJsonSchemaValidator())
            ->addEndpoint('echo', 'svc.echo', static fn(NatsMessage $message): string => $message->payload, schema: [
                'type' => 'object',
                'required' => ['id'],
                'properties' => [
                    'id' => ['type' => 'integer'],
                ],
            ]);
        $service->start()->await();

        $client->processIncoming()->await();

        $writes = implode('', $transport->writes);
        self::assertStringContainsString('"code":"VALIDATION_ERROR"', $writes);
        self::assertStringContainsString('$.id must be integer, got string', $writes);
        self::assertStringContainsString('"type":"io.nats.micro.v1.error"', $writes);
    }

    /**
     * A requester-controlled non-UTF-8 X-Request-Id plus a schema-failing payload used to make the
     * validation-error reply throw JsonException from INSIDE the (then unguarded) reply publish -
     * escaping the subscription callback into the shared dispatch loop and aborting delivery for
     * every subscription on the connection (#97's exact failure mode, remotely triggerable). The
     * rejection reply must go out (without the poisoned correlation id) and nothing may escape.
     */
    public function testValidationReplyToleratesNonUtf8CorrelationHeader(): void
    {
        $headerPayload = "NATS/1.0\r\nX-Request-Id:\xC3\x28\xFF\r\n\r\n";
        $bodyPayload = '{"id":"invalid"}';
        $merged = $headerPayload . $bodyPayload;
        $headerBytes = strlen($headerPayload);
        $totalBytes = strlen($merged);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
            "HMSG svc.echo 13 _INBOX.req {$headerBytes} {$totalBytes}\r\n{$merged}\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $service = $client->service('echo', '1.0.0')
            ->withSchemaValidator(new BasicJsonSchemaValidator())
            ->addEndpoint('echo', 'svc.echo', static fn(NatsMessage $message): string => $message->payload, schema: [
                'type' => 'object',
                'properties' => ['id' => ['type' => 'integer']],
            ]);
        $service->start()->await();

        // Pre-fix: this threw JsonException (malformed UTF-8) out of the dispatch loop.
        $client->processIncoming()->await();

        $writes = implode('', $transport->writes);
        self::assertStringContainsString('"code":"VALIDATION_ERROR"', $writes, 'the rejection reply must still be published');
        self::assertStringNotContainsString('correlation_id', $writes, 'the poisoned correlation id must be omitted, not encoded');
    }

    /**
     * A handler throwing ServiceError with a CR/LF-crafted CODE used to blow up the header build
     * inside publishResponse (InvalidArgumentException) and escape the dispatch loop - the injection
     * itself was blocked, but by throwing, not sanely. The code is now collapsed to one line like
     * the description, the reply goes out, and nothing escapes.
     */
    public function testServiceErrorCrLfCodeIsSanitizedAndReplyStillSent(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
            "MSG svc.echo 13 _INBOX.req 5\r\nhello\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $service = $client->service('echo', '1.0.0')
            ->addEndpoint('echo', 'svc.echo', static function (): string {
                throw new \IDCT\NATS\Services\ServiceError("400\r\nX-Injected: 1", 'bad request');
            });
        $service->start()->await();

        // Pre-fix: InvalidArgumentException from the header build escaped the dispatch loop.
        $client->processIncoming()->await();

        $writes = implode('', $transport->writes);
        self::assertStringContainsString('Nats-Service-Error-Code:400 X-Injected: 1', $writes, 'the code must be collapsed to one line');
        self::assertStringNotContainsString("400\r\nX-Injected", $writes, 'no header injection');
    }

    /**
     * A connection-level reply-publish failure (the connection closed between request delivery and
     * the reply) used to escape the subscription callback into the shared dispatch loop as a
     * spurious connection error. It must be recorded on the endpoint and swallowed. With a
     * SUCCESSFUL handler the reply write is the sole fault of the request, so it IS the one counted
     * error, with a request_error event carrying the publish failure.
     */
    public function testReplyPublishConnectionFailureIsRecordedNotEscaping(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
            "MSG svc.echo 13 _INBOX.req 5\r\nhello\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(reconnectEnabled: false), $transport));
        $client->connect()->await();

        $events = [];
        $service = $client->service('echo', '1.0.0')
            ->addObserver(static function (string $event, ServiceEndpoint $endpoint, NatsMessage $message, array $context) use (&$events): void {
                $events[] = ['event' => $event, 'context' => $context];
            })
            ->addEndpoint('echo', 'svc.echo', static function () use ($client): string {
                // The connection dies while the handler runs; the reply publish then fails at the
                // connection level (not JsonException) - the previously unguarded escape path.
                $client->disconnect()->await();

                return 'reply';
            });
        $service->start()->await();

        // Pre-fix: the ConnectionException from the reply publish escaped the dispatch loop.
        $client->processIncoming()->await();

        $stats = $service->statsSnapshot()['endpoints'][0] ?? [];
        self::assertSame(1, $stats['num_requests'] ?? null);
        self::assertSame(1, $stats['num_errors'] ?? null, 'the reply failure must be recorded on the endpoint');
        self::assertIsString($stats['last_error'] ?? null);
        self::assertStringContainsString('not open', (string) $stats['last_error']);

        // The reply write happens after the terminal request_end (the handler already completed), so
        // this path's single request_error trails it, carrying the publish failure itself.
        self::assertSame(['request_start', 'request_end', 'request_error'], array_column($events, 'event'));
        $errorContext = $events[2]['context'];
        self::assertSame('HANDLER_ERROR', $errorContext['code'] ?? null);
        self::assertIsString($errorContext['error'] ?? null);
        self::assertStringContainsString('not open', (string) $errorContext['error']);
    }

    /**
     * A request whose handler already errored (ServiceError -> errors++, request_error) and whose
     * error-reply publish THEN fails must still count exactly ONE error: the reply-failure catch
     * double-counted it, making $SRV.STATS num_errors exceed num_requests (>100% error rate), and
     * emitted a second request_error - after the terminal request_end, with the hardcoded
     * HANDLER_ERROR code contradicting the handler's own. Only lastError may record the publish
     * failure (issues/2nd-round/service-reply-failure-double-counts-errors.md).
     */
    public function testHandlerErrorWithFailedErrorReplyCountsSingleError(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
            "MSG svc.echo 13 _INBOX.req 5\r\nhello\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(reconnectEnabled: false), $transport));
        $client->connect()->await();

        $events = [];
        $service = $client->service('echo', '1.0.0')
            ->addObserver(static function (string $event, ServiceEndpoint $endpoint, NatsMessage $message, array $context) use (&$events): void {
                $events[] = ['event' => $event, 'context' => $context];
            })
            ->addEndpoint('echo', 'svc.echo', static function () use ($client): string {
                // The connection dies while the handler runs AND the handler fails: the error-reply
                // publish (HPUB with the micro error headers) then fails at the connection level.
                $client->disconnect()->await();

                throw new \IDCT\NATS\Services\ServiceError('418', 'teapot');
            });
        $service->start()->await();

        $client->processIncoming()->await();

        $stats = $service->statsSnapshot()['endpoints'][0] ?? [];
        // One request, ONE error: the invariant num_errors <= num_requests must hold.
        self::assertSame(1, $stats['num_requests'] ?? null);
        self::assertSame(1, $stats['num_errors'] ?? null, 'a handler error whose reply write also fails is a single error');
        // lastError still records the (later) publish failure, replacing the handler description.
        self::assertIsString($stats['last_error'] ?? null);
        self::assertStringContainsString('not open', (string) $stats['last_error']);

        // Exactly one request_error - the handler's own, with its chosen code, before the terminal
        // request_end. No late second event with a contradictory HANDLER_ERROR code follows.
        self::assertSame(['request_start', 'request_error', 'request_end'], array_column($events, 'event'));
        $errorContext = $events[1]['context'];
        self::assertSame('418', $errorContext['code'] ?? null);
        self::assertSame('teapot', $errorContext['error'] ?? null);
    }

    /**
     * Verifies error responses carry correlation id when request headers provide one.
     */
    public function testErrorEnvelopeIncludesCorrelationIdFromHeaders(): void
    {
        $headerPayload = "NATS/1.0\r\nX-Request-Id:req-123\r\n\r\n";
        $bodyPayload = 'hello';
        $merged = $headerPayload . $bodyPayload;
        $headerBytes = strlen($headerPayload);
        $totalBytes = strlen($merged);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
            "HMSG svc.echo 13 _INBOX.req {$headerBytes} {$totalBytes}\r\n{$merged}\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $service = $client->service('echo', '1.0.0')
            ->addEndpoint('echo', 'svc.echo', static function (): string {
                throw new \RuntimeException('boom');
            });
        $service->start()->await();

        $client->processIncoming()->await();

        $writes = implode('', $transport->writes);
        self::assertStringContainsString('"code":"HANDLER_ERROR"', $writes);
        self::assertStringContainsString('"correlation_id":"req-123"', $writes);
    }

    /** @return iterable<string, array{bool}> */
    public static function requestsWithAnIntegerHeaderName(): iterable
    {
        yield 'with an observer, the handler answering' => [true];
        yield 'without an observer, the handler throwing' => [false];
    }

    /**
     * A request header whose name is a decimal integer ("1: x"), which any requester can send, no longer
     * breaks the endpoint: the request is answered, and its correlation id still comes from the other
     * headers. PHP keeps such a name as an int key, which building the observer context lowercased under
     * strict types: a TypeError thrown out of the endpoint into the read that delivered the request, and no
     * reply. That context is built for observers and for error replies, so an observer, or a handler that
     * threw, was enough.
     */
    #[DataProvider('requestsWithAnIntegerHeaderName')]
    public function testRequestWithAnIntegerHeaderNameIsStillAnswered(bool $observer): void
    {
        $headers = "NATS/1.0\r\n1: x\r\nX-Request-Id:req-1\r\n\r\n";
        $payload = 'hello';
        $headerBytes = strlen($headers);
        $totalBytes = $headerBytes + strlen($payload);
        $transport = new FakeTransport([
            ...$this->infoAndPong(),
            "HMSG svc.echo 13 _INBOX.req {$headerBytes} {$totalBytes}\r\n{$headers}{$payload}\r\n",
        ]);
        $client = $this->own(new NatsClient(new NatsOptions(pingIntervalSeconds: 0), $transport));
        $client->connect()->await();

        $seen = [];
        $service = $client->service('echo', '1.0.0')
            ->addEndpoint('echo', 'svc.echo', static function (NatsMessage $message) use ($observer): string {
                if (!$observer) {
                    throw new \RuntimeException('handler failed');
                }

                return 'echo:' . $message->payload;
            });
        if ($observer) {
            $service->addObserver(static function (string $event, ServiceEndpoint $endpoint, NatsMessage $message, array $context) use (&$seen): void {
                $seen[] = [$event, $context['correlation_id'] ?? null];
            });
        }
        $service->start()->await();

        $client->processIncoming()->await();

        $writes = implode('', $transport->writes);
        if ($observer) {
            self::assertStringContainsString('echo:hello', $writes);
            self::assertSame([['request_start', 'req-1'], ['request_end', 'req-1']], $seen);
        } else {
            self::assertStringContainsString('"code":"HANDLER_ERROR"', $writes);
            self::assertStringContainsString('"correlation_id":"req-1"', $writes);
        }
    }

    /**
     * Verifies object handler adapters implementing ServiceEndpointHandlerInterface are supported.
     */
    public function testEndpointAcceptsObjectHandlerAdapter(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
            "MSG svc.echo 13 _INBOX.req 5\r\nhello\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $service = $client->service('echo', '1.0.0')
            ->addEndpoint('echo', 'svc.echo', new ServiceTestObjectHandler());
        $service->start()->await();

        $client->processIncoming()->await();

        $writes = implode('', $transport->writes);
        self::assertStringContainsString('obj:hello', $writes);
    }

    /**
     * Verifies class-string handler adapters are instantiated and executed.
     */
    public function testEndpointAcceptsClassStringHandlerAdapter(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
            "MSG svc.echo 13 _INBOX.req 5\r\nhello\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $service = $client->service('echo', '1.0.0')
            ->addEndpoint('echo', 'svc.echo', ServiceTestClassHandler::class);
        $service->start()->await();

        $client->processIncoming()->await();

        $writes = implode('', $transport->writes);
        self::assertStringContainsString('class:hello', $writes);
    }

    /**
     * Verifies invalid class-string handlers are rejected with a clear exception.
     */
    public function testEndpointRejectsInvalidObjectHandlerAdapter(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $this->expectException(\InvalidArgumentException::class);
        $this->expectExceptionMessage('Unsupported service endpoint handler');

        $client->service('echo', '1.0.0')
            ->addEndpoint('echo', 'svc.echo', new ServiceTestInvalidClassHandler());
    }

    /**
     * Verifies run helper processes incoming requests and auto-stops on timeout.
     */
    public function testRunProcessesAndStopsOnTimeout(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
            "MSG svc.echo 13 _INBOX.req 5\r\nhello\r\n",
        ]);
        self::answerTheDrainsPing($transport);

        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $service = $client->service('echo', '1.0.0')
            ->addEndpoint('echo', 'svc.echo', static fn(NatsMessage $message): string => 'run:' . $message->payload);

        $service->run(0.03)->await();

        $writes = implode('', $transport->writes);
        self::assertStringContainsString('PUB _INBOX.req', $writes);
        self::assertStringContainsString('run:hello', $writes);
        self::assertStringContainsString("UNSUB 1\r\n", $writes);
    }

    /**
     * Verifies run helper can be cancelled externally and still unsubscribes service SIDs.
     */
    public function testRunSupportsExternalCancellation(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);
        self::answerTheDrainsPing($transport);

        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $service = $client->service('echo', '1.0.0')
            ->addEndpoint('echo', 'svc.echo', static fn(NatsMessage $message): string => $message->payload);

        $cancellation = new DeferredCancellation();
        $runner = async(static function () use ($service, $cancellation): void {
            $service->run(cancellation: $cancellation->getCancellation())->await();
        });

        delay(0.01);
        $cancellation->cancel();
        $runner->await();

        $writes = implode('', $transport->writes);
        self::assertStringContainsString("UNSUB 1\r\n", $writes);
        self::assertStringContainsString("UNSUB 13\r\n", $writes);
    }

    /**
     * Verifies endpoints default to the NATS micro spec queue group "q" so instances load-balance.
     */
    public function testEndpointDefaultsToSpecQueueGroup(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $service = $client->service('echo', '1.0.0')
            ->addEndpoint('echo', 'svc.echo', static fn(NatsMessage $message): string => $message->payload);
        $service->start()->await();

        $writes = implode('', $transport->writes);
        self::assertStringContainsString('SUB svc.echo q 13' . "\r\n", $writes);
        // Discovery subscriptions must stay non-queued so every instance answers discovery.
        self::assertStringContainsString('SUB $SRV.PING 1' . "\r\n", $writes);
    }

    /**
     * Verifies an empty-string queue group opts out (plain subscription, fan-out to all instances).
     */
    public function testEndpointEmptyStringQueueGroupOptsOut(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $service = $client->service('echo', '1.0.0')
            ->addEndpoint('echo', 'svc.echo', static fn(NatsMessage $message): string => $message->payload, '');
        $service->start()->await();

        $writes = implode('', $transport->writes);
        self::assertStringContainsString('SUB svc.echo 13' . "\r\n", $writes);
        self::assertStringNotContainsString('SUB svc.echo q', $writes);
    }

    /**
     * Verifies a null queue group also opts out of the default queue group.
     */
    public function testEndpointNullQueueGroupOptsOut(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $service = $client->service('echo', '1.0.0')
            ->addEndpoint('echo', 'svc.echo', static fn(NatsMessage $message): string => $message->payload, null);
        $service->start()->await();

        $writes = implode('', $transport->writes);
        self::assertStringContainsString('SUB svc.echo 13' . "\r\n", $writes);
        self::assertStringNotContainsString('SUB svc.echo q', $writes);
    }

    /**
     * Connects a client on a FakeTransport that answers the handshake (#350).
     */
    private function connectedClientOn(FakeTransport $transport): NatsClient
    {
        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        return $client;
    }

    /**
     * The queue group of every endpoint SUB written so far, by subject: `null` for a plain SUB (#350). The discovery
     * subscriptions ($SRV.*) are left out; a subject subscribed twice keeps its last SUB.
     *
     * @return array<string, ?string>
     */
    private static function endpointQueueGroupsOnTheWire(FakeTransport $transport): array
    {
        preg_match_all('/(?<!UN)SUB (\S+) (?:(\S+) )?\d+\r\n/', implode('', $transport->writes), $subscribes, PREG_SET_ORDER);

        $queueGroups = [];
        foreach ($subscribes as $subscribe) {
            if (str_starts_with($subscribe[1], '$SRV.')) {
                continue;
            }

            $queueGroup = $subscribe[2] ?? '';
            $queueGroups[$subscribe[1]] = $queueGroup === '' ? null : $queueGroup;
        }

        return $queueGroups;
    }

    /**
     * @return iterable<string, array{?string}>
     */
    public static function noQueueGroupValues(): iterable
    {
        yield 'null' => [null];
        yield "''" => [''];
    }

    /**
     * A queue group given to the service reaches every endpoint that sets none: the service's own, a group's and a
     * nested group's (ADR-32, #350).
     */
    public function testServiceQueueGroupReachesEveryEndpointBelowIt(): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        $client = $this->connectedClientOn($transport);
        $handler = static fn(NatsMessage $message): string => $message->payload;

        $service = $client->service('svc', '1.0.0', queueGroup: 'svcq');
        $service->addEndpoint('root', 'svc.root', $handler);
        $group = $service->addGroup('grp');
        $group->addEndpoint('grouped', 'ep', $handler);
        $group->addGroup('nested')->addEndpoint('nested', 'ep', $handler);
        $service->start()->await();

        self::assertSame(
            ['svc.root' => 'svcq', 'grp.ep' => 'svcq', 'grp.nested.ep' => 'svcq'],
            self::endpointQueueGroupsOnTheWire($transport),
        );
    }

    /**
     * A group's queue group overrides the service's for the endpoints below it. A nested group that sets none takes
     * its group's, also two levels down; a nested group that sets one uses its own. The service's own endpoints keep
     * the service's (ADR-32, #350).
     */
    public function testGroupQueueGroupOverridesTheServiceAndPassesToNestedGroups(): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        $client = $this->connectedClientOn($transport);
        $handler = static fn(NatsMessage $message): string => $message->payload;

        $service = $client->service('svc', '1.0.0', queueGroup: 'svcq');
        $service->addEndpoint('root', 'svc.root', $handler);
        $group = $service->addGroup('grp', 'grpq');
        $group->addEndpoint('grouped', 'ep', $handler);
        $inheriting = $group->addGroup('inherits');
        $inheriting->addEndpoint('inherits', 'ep', $handler);
        $inheriting->addGroup('deeper')->addEndpoint('deeper', 'ep', $handler);
        $group->addGroup('own', 'ownq')->addEndpoint('own', 'ep', $handler);
        $service->start()->await();

        self::assertSame(
            [
                'svc.root' => 'svcq',
                'grp.ep' => 'grpq',
                'grp.inherits.ep' => 'grpq',
                'grp.inherits.deeper.ep' => 'grpq',
                'grp.own.ep' => 'ownq',
            ],
            self::endpointQueueGroupsOnTheWire($transport),
        );
    }

    /**
     * An endpoint's own queue group overrides its group's and the service's: on the service, in a group that sets
     * none, in a named group and in a nested group (ADR-32, #350).
     */
    public function testEndpointQueueGroupOverridesItsGroupAndTheService(): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        $client = $this->connectedClientOn($transport);
        $handler = static fn(NatsMessage $message): string => $message->payload;

        $service = $client->service('svc', '1.0.0', queueGroup: 'svcq');
        $service->addEndpoint('root', 'svc.root', $handler, 'epq1');
        $service->addGroup('plain')->addEndpoint('plain', 'ep', $handler, 'epq2');
        $group = $service->addGroup('grp', 'grpq');
        $group->addEndpoint('grouped', 'ep', $handler, 'epq3');
        $group->addGroup('nested')->addEndpoint('nested', 'ep', $handler, 'epq4');
        $service->start()->await();

        self::assertSame(
            ['svc.root' => 'epq1', 'plain.ep' => 'epq2', 'grp.ep' => 'epq3', 'grp.nested.ep' => 'epq4'],
            self::endpointQueueGroupsOnTheWire($transport),
        );
    }

    /**
     * No queue group on the service (`null` or `''`): the endpoints below it that set none get a plain SUB, on the
     * service, in a group and in a nested group, while an endpoint or a group with a name of its own keeps it, also
     * for a group nested in that group (ADR-32, #350).
     */
    #[DataProvider('noQueueGroupValues')]
    public function testNoQueueGroupOnTheServicePassesDownToEndpointsThatSetNone(?string $none): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        $client = $this->connectedClientOn($transport);
        $handler = static fn(NatsMessage $message): string => $message->payload;

        $service = $client->service('svc', '1.0.0', queueGroup: $none);
        $service->addEndpoint('root', 'svc.root', $handler);
        $service->addEndpoint('named', 'svc.named', $handler, 'epq');
        $group = $service->addGroup('grp');
        $group->addEndpoint('grouped', 'ep', $handler);
        $group->addGroup('nested')->addEndpoint('nested', 'ep', $handler);
        $named = $service->addGroup('named', 'grpq');
        $named->addEndpoint('named-grouped', 'ep', $handler);
        $named->addGroup('nested')->addEndpoint('named-nested', 'ep', $handler);
        $service->start()->await();

        self::assertSame(
            [
                'svc.root' => null,
                'svc.named' => 'epq',
                'grp.ep' => null,
                'grp.nested.ep' => null,
                'named.ep' => 'grpq',
                'named.nested.ep' => 'grpq',
            ],
            self::endpointQueueGroupsOnTheWire($transport),
        );
    }

    /**
     * No queue group on a group (`null` or `''`): its endpoints and a nested group's (two levels down too) that set
     * none get a plain SUB, an endpoint with a name of its own keeps it, and the service's endpoints and another
     * group's keep the service's (ADR-32, #350).
     */
    #[DataProvider('noQueueGroupValues')]
    public function testNoQueueGroupOnAGroupPassesDownToItsEndpointsAndNestedGroups(?string $none): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        $client = $this->connectedClientOn($transport);
        $handler = static fn(NatsMessage $message): string => $message->payload;

        $service = $client->service('svc', '1.0.0', queueGroup: 'svcq');
        $service->addEndpoint('root', 'svc.root', $handler);
        $group = $service->addGroup('grp', $none);
        $group->addEndpoint('grouped', 'ep', $handler);
        $group->addEndpoint('named', 'named', $handler, 'epq');
        $nested = $group->addGroup('nested');
        $nested->addEndpoint('nested', 'ep', $handler);
        $nested->addGroup('deeper')->addEndpoint('deeper', 'ep', $handler);
        $service->addGroup('other')->addEndpoint('other', 'ep', $handler);
        $service->start()->await();

        self::assertSame(
            [
                'svc.root' => 'svcq',
                'grp.ep' => null,
                'grp.named' => 'epq',
                'grp.nested.ep' => null,
                'grp.nested.deeper.ep' => null,
                'other.ep' => 'svcq',
            ],
            self::endpointQueueGroupsOnTheWire($transport),
        );
    }

    /**
     * `null` or `''` on an endpoint means no queue group under a named service and under a named group, also in a
     * nested group: it is a setting, never "not set" (#350).
     */
    #[DataProvider('noQueueGroupValues')]
    public function testNoQueueGroupOnAnEndpointOverridesANamedServiceAndGroup(?string $none): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        $client = $this->connectedClientOn($transport);
        $handler = static fn(NatsMessage $message): string => $message->payload;

        $service = $client->service('svc', '1.0.0', queueGroup: 'svcq');
        $service->addEndpoint('root', 'svc.root', $handler, $none);
        $group = $service->addGroup('grp', 'grpq');
        $group->addEndpoint('grouped', 'ep', $handler, $none);
        $group->addGroup('nested')->addEndpoint('nested', 'ep', $handler, $none);
        $service->start()->await();

        self::assertSame(
            ['svc.root' => null, 'grp.ep' => null, 'grp.nested.ep' => null],
            self::endpointQueueGroupsOnTheWire($transport),
        );
    }

    /**
     * An explicit `'q'` is a queue group like any other, not "not set": on an endpoint of a named service, on an
     * endpoint in a named group, and on a group under a named service, it gives `q` (#350).
     */
    public function testExplicitDefaultQueueGroupIsNotTakenForNotSet(): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        $client = $this->connectedClientOn($transport);
        $handler = static fn(NatsMessage $message): string => $message->payload;

        $service = $client->service('svc', '1.0.0', queueGroup: 'svcq');
        $service->addEndpoint('root', 'svc.root', $handler, Service::DEFAULT_QUEUE_GROUP);
        $service->addGroup('grp', 'grpq')->addEndpoint('grouped', 'ep', $handler, 'q');
        $qGroup = $service->addGroup('qgrp', 'q');
        $qGroup->addEndpoint('q-grouped', 'ep', $handler);
        $qGroup->addGroup('nested')->addEndpoint('q-nested', 'ep', $handler);
        $service->start()->await();

        self::assertSame(
            ['svc.root' => 'q', 'grp.ep' => 'q', 'qgrp.ep' => 'q', 'qgrp.nested.ep' => 'q'],
            self::endpointQueueGroupsOnTheWire($transport),
        );
    }

    /**
     * With no queue group set anywhere every endpoint still gets `q`: on the service, in a group and in a nested
     * group (#350).
     */
    public function testNothingSetAnywhereGivesTheDefaultQueueGroup(): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        $client = $this->connectedClientOn($transport);
        $handler = static fn(NatsMessage $message): string => $message->payload;

        $service = $client->service('svc', '1.0.0');
        $service->addEndpoint('root', 'svc.root', $handler);
        $group = $service->addGroup('grp');
        $group->addEndpoint('grouped', 'ep', $handler);
        $group->addGroup('nested')->addEndpoint('nested', 'ep', $handler);
        $service->start()->await();

        self::assertSame(
            ['svc.root' => 'q', 'grp.ep' => 'q', 'grp.nested.ep' => 'q'],
            self::endpointQueueGroupsOnTheWire($transport),
        );
    }

    /**
     * {@see Service::INHERIT_QUEUE_GROUP} given to the service means the default `q`: the service has no parent to
     * take one from (#350).
     */
    public function testInheritQueueGroupOnTheServiceGivesTheDefaultQueueGroup(): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        $client = $this->connectedClientOn($transport);
        $handler = static fn(NatsMessage $message): string => $message->payload;

        $service = $client->service('svc', '1.0.0', queueGroup: Service::INHERIT_QUEUE_GROUP);
        $service->addEndpoint('root', 'svc.root', $handler);
        $service->addGroup('grp')->addEndpoint('grouped', 'ep', $handler);
        $service->start()->await();

        self::assertSame(['svc.root' => 'q', 'grp.ep' => 'q'], self::endpointQueueGroupsOnTheWire($transport));
        self::assertSame(['q', 'q'], array_column($service->statsSnapshot()['endpoints'], 'queue_group'));
    }

    /**
     * The "not set" constant contains whitespace, so no queue name can be mistaken for it (ADR-6 `queue-name`): a NUL
     * byte, for one, is a valid queue name (#350).
     */
    public function testInheritQueueGroupCanNeverBeAQueueName(): void
    {
        self::assertMatchesRegularExpression('/\s/', Service::INHERIT_QUEUE_GROUP);
        self::assertNotSame(Service::DEFAULT_QUEUE_GROUP, Service::INHERIT_QUEUE_GROUP);
    }

    /**
     * A queue group with whitespace given to the service throws \InvalidArgumentException at `service()` (and at
     * `new Service()`), where it used to fail at start()'s SUB with a ProtocolException (#350).
     */
    public function testServiceWithAQueueGroupThatHasWhitespaceThrowsAtTheCall(): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        $client = $this->connectedClientOn($transport);

        foreach (['svc q', "svc\tq", "svc\nq", ' '] as $queueGroup) {
            try {
                $client->service('svc', '1.0.0', queueGroup: $queueGroup);
                self::fail('service() accepted the queue group ' . json_encode($queueGroup));
            } catch (\InvalidArgumentException $e) {
                self::assertStringContainsString('queue group must not contain whitespace', $e->getMessage());
            }
        }

        $this->expectException(\InvalidArgumentException::class);
        $this->expectExceptionMessage('queue group must not contain whitespace');
        new Service($client, 'svc', '1.0.0', queueGroup: "svc\rq");
    }

    /**
     * INFO and STATS report the queue group each endpoint resolved to: the name, or `""` where it resolved to none;
     * statsSnapshot() the same names and `null` for none (ADR-32, #349, #350). The service is created with no queue
     * group, a group with `grpq` has a nested group, and a group created with `''` holds an endpoint with its own
     * `epq` and one that sets none.
     */
    public function testInfoAndStatsReportTheResolvedQueueGroups(): void
    {
        $transport = new FakeTransport([
            ...$this->infoAndPong(),
            // sid 5 = $SRV.INFO.<name>.
            "MSG \$SRV.INFO.echo 5 _INBOX.info 0\r\n\r\n",
        ]);
        $client = $this->connectedClientOn($transport);
        $handler = static fn(NatsMessage $message): string => $message->payload;

        $service = $client->service('echo', '1.0.0', queueGroup: null);
        $service->addEndpoint('root', 'svc.root', $handler);
        $group = $service->addGroup('grp', 'grpq');
        $group->addEndpoint('grouped', 'ep', $handler);
        $group->addGroup('nested')->addEndpoint('nested', 'ep', $handler);
        $none = $service->addGroup('none', '');
        $none->addEndpoint('own', 'own', $handler, 'epq');
        $none->addEndpoint('plain', 'plain', $handler);
        $service->start()->await();
        $client->processIncoming()->await();

        self::assertSame(
            ['svc.root' => null, 'grp.ep' => 'grpq', 'grp.nested.ep' => 'grpq', 'none.own' => 'epq', 'none.plain' => null],
            self::endpointQueueGroupsOnTheWire($transport),
        );

        $info = $this->decodePublishedBody($transport->writes, '_INBOX.info');
        self::assertIsArray($info['endpoints'] ?? null);
        self::assertSame(
            ['svc.root', 'grp.ep', 'grp.nested.ep', 'none.own', 'none.plain'],
            array_column($info['endpoints'], 'subject'),
        );
        self::assertSame(['', 'grpq', 'grpq', 'epq', ''], array_column($info['endpoints'], 'queue_group'));

        // sid 8 = $SRV.STATS.<name>.
        $transport->pushReadChunk("MSG \$SRV.STATS.echo 8 _INBOX.stats 0\r\n\r\n");
        $client->processIncoming()->await();
        $stats = $this->decodePublishedBody($transport->writes, '_INBOX.stats');
        self::assertIsArray($stats['endpoints'] ?? null);
        self::assertSame(['', 'grpq', 'grpq', 'epq', ''], array_column($stats['endpoints'], 'queue_group'));

        self::assertSame(
            [null, 'grpq', 'grpq', 'epq', null],
            array_column($service->statsSnapshot()['endpoints'], 'queue_group'),
        );
    }

    public function testRunPassesCancellationIntoSocketRead(): void
    {
        // blockWhenEmpty models a live idle socket: the run loop's read suspends until cancelled.
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ], blockWhenEmpty: true);
        self::answerTheDrainsPing($transport);

        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $client->service('echo', '1.0.0')
            ->addEndpoint('echo', 'svc.echo', static fn(NatsMessage $message): string => $message->payload)
            ->run(0.03)->await();

        // The idle read was given a cancellation and was actually torn down (not orphaned): every
        // started read resolved. On the unfixed code the read got a null cancellation and never
        // resolved, so startedReads > resolvedReads and lastReadHadCancellation would be false.
        self::assertTrue($transport->lastReadHadCancellation);
        self::assertGreaterThan(0, $transport->startedReads);
        self::assertSame($transport->startedReads, $transport->resolvedReads);
    }

    public function testRunLeavesConnectionReusableAfterTimeout(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ], blockWhenEmpty: true);
        self::answerTheDrainsPing($transport);

        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $client->service('echo', '1.0.0')
            ->addEndpoint('echo', 'svc.echo', static fn(NatsMessage $message): string => $message->payload)
            ->run(0.03)->await();

        // The shared connection must not be left with a read in progress (which would short-circuit
        // every subsequent read). On the unfixed code the orphaned read leaves this true forever.
        $connectionProp = new \ReflectionProperty(NatsClient::class, 'connection');
        $connection = $connectionProp->getValue($client);
        self::assertInstanceOf(NatsConnection::class, $connection);
        $readInProgress = new \ReflectionProperty(NatsConnection::class, 'readInProgress');
        self::assertFalse($readInProgress->getValue($connection));
    }

    public function testAddEndpointRejectsDuplicateSubject(): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $service = $client->service('echo', '1.0.0')
            ->addEndpoint('a', 'svc.echo', static fn(NatsMessage $m): string => 'a');

        $this->expectException(\InvalidArgumentException::class);
        $service->addEndpoint('b', 'svc.echo', static fn(NatsMessage $m): string => 'b');
    }

    public function testAddEndpointRejectsEmptyName(): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $service = $client->service('echo', '1.0.0');

        $this->expectException(\InvalidArgumentException::class);
        $this->expectExceptionMessage('name must be non-empty and match');
        $service->addEndpoint('   ', 'svc.echo', static fn(NatsMessage $m): string => 'x');
    }

    public function testAddEndpointRejectsEmptySubject(): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $service = $client->service('echo', '1.0.0');

        $this->expectException(\InvalidArgumentException::class);
        $this->expectExceptionMessage('subject must not be empty');
        $service->addEndpoint('echo', '', static fn(NatsMessage $m): string => 'x');
    }

    public function testClassHandlerWithRequiredConstructorArgIsRejected(): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $service = $client->service('echo', '1.0.0');

        // A class-string handler with a required constructor argument cannot be auto-instantiated;
        // it must fail with a clear framework error, not a raw ArgumentCountError.
        $this->expectException(\InvalidArgumentException::class);
        $this->expectExceptionMessage('could not be instantiated');
        $service->addEndpoint('echo', 'svc.echo', ServiceTestCtorArgHandler::class);
    }

    public function testStopToleratesClosedConnection(): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $service = $client->service('echo', '1.0.0')
            ->addEndpoint('echo', 'svc.echo', static fn(NatsMessage $m): string => $m->payload);
        $service->start()->await();

        // The connection is gone before stop(): unsubscribe() releases local state without throwing
        // on a closed connection (#116), and stop() clears its own per-SID tracking regardless.
        $client->disconnect()->await();

        // stop() must not abort; it unsubscribes per-SID (best-effort) and clears state.
        $service->stop()->await();

        $sids = new \ReflectionProperty($service, 'subscriptionSids');
        self::assertSame([], $sids->getValue($service));
    }

    public function testRunStopsWhenConnectionIsUnrecoverable(): void
    {
        $transport = new FakeTransport([
            ...$this->infoAndPong(),
            FakeTransport::EOF, // peer close -> recover -> reconnect disabled -> Closed
        ]);
        $client = $this->own(new NatsClient(new NatsOptions(reconnectEnabled: false, pingIntervalSeconds: 0), $transport));
        $client->connect()->await();

        $service = $client->service('echo', '1.0.0')
            ->addEndpoint('echo', 'svc.echo', static fn(NatsMessage $m): string => $m->payload);

        // run() with no timeout must still return once the connection is unrecoverable, instead of
        // busy-spinning forever. The outer bound fails the test if it spins.
        $result = \Amp\Future\await([async(static function () use ($service): void {
            $service->run()->await();
        })], new TimeoutCancellation(2.0));

        self::assertSame([null], $result);
    }

    public function testDiscoveryHandlerSwallowsEncodeFailure(): void
    {
        $transport = new FakeTransport([
            ...$this->infoAndPong(),
            // $SRV.INFO.calc is the 5th discovery subscription (sid 5); request it with a reply inbox.
            "MSG \$SRV.INFO.calc 5 _INBOX.r 0\r\n\r\n",
        ]);
        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        // An invalid-UTF-8 description makes the INFO discovery payload fail to JSON-encode.
        $client->service('calc', '1.0.0', "bad\xB1description")
            ->addEndpoint('add', 'calc.add', static fn(NatsMessage $m): string => 'ok')
            ->start()->await();

        // The encode failure must be swallowed inside the discovery handler, not escape the dispatch
        // loop (which would abort delivery for other subscriptions). processIncoming completes.
        $frames = $client->processIncoming()->await();
        self::assertSame(1, $frames);
    }

    /**
     * Verifies that calling start() on an already-started service is a no-op (the idempotency guard at the top of start()).
     */
    public function testStartIsIdempotentWhenAlreadyStarted(): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $service = $client->service('echo', '1.0.0')
            ->addEndpoint('echo', 'svc.echo', static fn(NatsMessage $m): string => $m->payload);

        $service->start()->await();
        $writesAfterFirst = $transport->writes;

        // Second start() must be a no-op: no additional SUB frames.
        $service->start()->await();
        $writesAfterSecond = $transport->writes;

        self::assertSame($writesAfterFirst, $writesAfterSecond);
    }

    /**
     * Verifies that a ServiceError with no body AND a correlation_id header emits the correlation_id
     * in the error payload.
     */
    public function testServiceErrorWithNullBodyIncludesCorrelationIdFromHeader(): void
    {
        $headerPayload = "NATS/1.0\r\nX-Request-Id:corr-99\r\n\r\n";
        $bodyPayload = 'go';
        $merged = $headerPayload . $bodyPayload;
        $headerBytes = strlen($headerPayload);
        $totalBytes = strlen($merged);

        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
            "HMSG svc.echo 13 _INBOX.req {$headerBytes} {$totalBytes}\r\n{$merged}\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        // ServiceError with null body: the runtime builds the errorPayload and must include correlation_id.
        $service = $client->service('echo', '1.0.0')
            ->addEndpoint('echo', 'svc.echo', static function (NatsMessage $m): never {
                throw new \IDCT\NATS\Services\ServiceError('422', 'Unprocessable');
            });
        $service->start()->await();

        $client->processIncoming()->await();

        $writes = implode('', $transport->writes);
        self::assertStringContainsString('"correlation_id":"corr-99"', $writes);
        self::assertStringContainsString('"code":"422"', $writes);
        self::assertStringContainsString('Nats-Service-Error-Code:422', $writes);
    }

    /**
     * Verifies that a handler returning null causes no reply to be published.
     */
    public function testHandlerReturningNullSendsNoReply(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
            "MSG svc.fire 13 _INBOX.req 5\r\nhello\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $handled = false;
        $service = $client->service('fire', '1.0.0')
            ->addEndpoint('fire', 'svc.fire', static function (NatsMessage $m) use (&$handled): null {
                $handled = true;

                return null;
            });
        $service->start()->await();

        $writesBefore = $transport->writes;
        $client->processIncoming()->await();

        $newWrites = array_slice($transport->writes, count($writesBefore));
        // Handler ran, but no PUB should follow (null response).
        self::assertTrue($handled);
        foreach ($newWrites as $w) {
            self::assertStringNotContainsString('PUB _INBOX.req', $w);
        }

        // Request counter incremented even for null-response handlers.
        $stats = $service->statsSnapshot();
        self::assertSame(1, $stats['endpoints'][0]['num_requests'] ?? null);
    }

    /**
     * Verifies that drain() fires the done handler once (via markDone() called from drain()).
     */
    public function testDrainFiresDoneHandler(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
            "PONG\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $fired = 0;
        $service = $client->service('echo', '1.0.0')
            ->addEndpoint('echo', 'svc.echo', static fn(NatsMessage $m): string => $m->payload)
            ->onDone(static function () use (&$fired): void {
                $fired++;
            });

        $service->start()->await();
        $service->drain()->await();

        self::assertSame(1, $fired);
    }

    /**
     * Verifies that the done handler exception is swallowed (handler called inside try/catch).
     */
    public function testDoneHandlerExceptionIsSwallowed(): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $service = $client->service('echo', '1.0.0')
            ->addEndpoint('echo', 'svc.echo', static fn(NatsMessage $m): string => $m->payload)
            ->onDone(static function (): never {
                throw new \RuntimeException('done-handler-boom');
            });

        $service->start()->await();

        // stop() must complete without rethrowing the done-handler exception.
        $service->stop()->await();

        // Reaching here means the exception was swallowed (started state was cleared).
        $started = (new \ReflectionProperty($service, 'started'))->getValue($service);
        self::assertFalse($started);
    }

    /**
     * Verifies a discovery message with no replyTo is silently ignored.
     */
    public function testDiscoveryMessageWithoutReplyToIsIgnored(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
            // PING discovery message with no reply inbox (0-byte body, no reply subject).
            "MSG \$SRV.PING 1 0\r\n\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $service = $client->service('echo', '1.0.0')
            ->addEndpoint('echo', 'svc.echo', static fn(NatsMessage $m): string => $m->payload);
        $service->start()->await();

        $writesBefore = $transport->writes;
        $frames = $client->processIncoming()->await();

        // Frame was processed (one MSG delivered) but no PUB was emitted.
        self::assertSame(1, $frames);
        $newWrites = array_slice($transport->writes, count($writesBefore));
        foreach ($newWrites as $w) {
            self::assertStringNotContainsString('PUB $SRV', $w);
        }
    }

    /**
     * Verifies endpoint requests with no replyTo are processed but produce no PUB.
     */
    public function testEndpointRequestWithNoReplyToSendsNoResponse(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
            // No reply subject (fire-and-forget publish to the endpoint).
            "MSG svc.work 13 5\r\nhello\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $handled = false;
        $service = $client->service('work', '1.0.0')
            ->addEndpoint('work', 'svc.work', static function (NatsMessage $m) use (&$handled): string {
                $handled = true;

                return 'done';
            });
        $service->start()->await();

        $writesBefore = $transport->writes;
        $client->processIncoming()->await();

        self::assertTrue($handled);
        $newWrites = array_slice($transport->writes, count($writesBefore));
        foreach ($newWrites as $w) {
            self::assertStringNotContainsString('PUB', $w);
        }
    }

    /**
     * Verifies observer that throws does not interrupt request handling.
     */
    public function testObserverExceptionIsSwallowed(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
            "MSG svc.echo 13 _INBOX.req 5\r\nhello\r\n",
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $service = $client->service('echo', '1.0.0')
            ->addObserver(static function (string $event): never {
                throw new \RuntimeException('observer-boom');
            })
            ->addEndpoint('echo', 'svc.echo', static fn(NatsMessage $m): string => 'ok');
        $service->start()->await();

        // processIncoming must complete even though the observer throws.
        $client->processIncoming()->await();

        $writes = implode('', $transport->writes);
        // The handler still ran and replied.
        self::assertStringContainsString('PUB _INBOX.req', $writes);
        self::assertStringContainsString('ok', $writes);
    }

    /**
     * Verifies buildRunCancellation throws for a non-positive timeout.
     */
    public function testRunRejectsNonPositiveTimeout(): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $service = $client->service('echo', '1.0.0')
            ->addEndpoint('echo', 'svc.echo', static fn(NatsMessage $m): string => $m->payload);

        $this->expectException(\InvalidArgumentException::class);
        $this->expectExceptionMessage('timeout must be greater than zero');
        $service->run(0.0)->await();
    }

    /**
     * Verifies run() with only a positive timeout (no external cancellation) uses a TimeoutCancellation.
     */
    public function testRunWithOnlyTimeoutUsesTimeoutCancellation(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
        ], blockWhenEmpty: true);
        self::answerTheDrainsPing($transport);

        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $service = $client->service('echo', '1.0.0')
            ->addEndpoint('echo', 'svc.echo', static fn(NatsMessage $m): string => $m->payload);

        // run() with only a timeout and no external cancellation must return (TimeoutCancellation path).
        $service->run(0.02)->await();

        // After run() exits the service must be stopped.
        $writes = implode('', $transport->writes);
        self::assertStringContainsString('UNSUB ', $writes);
    }

    /**
     * Verifies stats supplier that throws does not break the stats response (the catch around the stats supplier).
     */
    public function testStatsHandlerExceptionIsSwallowed(): void
    {
        $client = $this->own(new NatsClient(new NatsOptions(), new FakeTransport()));

        $service = $client->service('svc', '1.0.0')->addEndpoint(
            'work',
            'svc.work',
            static fn(NatsMessage $m): string => 'ok',
            'q',
            null,
            [],
            static fn(\IDCT\NATS\Services\ServiceEndpoint $e): array => throw new \RuntimeException('stats-boom'),
        );

        $snapshot = $service->statsSnapshot();
        $endpoint = $snapshot['endpoints'][0] ?? [];

        // The stats entry must be present but without a 'data' key (supplier threw).
        self::assertArrayHasKey('num_requests', $endpoint);
        self::assertArrayNotHasKey('data', $endpoint);
    }

    /**
     * Verifies the run loop breaks immediately when the cancellation is already requested on entry.
     */
    public function testRunBreaksImmediatelyWhenCancellationAlreadyRequested(): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        self::answerTheDrainsPing($transport);
        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $service = $client->service('echo', '1.0.0')
            ->addEndpoint('echo', 'svc.echo', static fn(NatsMessage $m): string => $m->payload);

        $deferred = new \Amp\DeferredCancellation();
        $deferred->cancel();
        $cancellation = $deferred->getCancellation();

        // The cancellation is already triggered; run() should exit promptly without hanging.
        $service->run(null, $cancellation)->await();

        $writes = implode('', $transport->writes);
        // Service stopped: UNSUB frames must appear.
        self::assertStringContainsString('UNSUB ', $writes);
    }

    /**
     * A start() that fails on a bad endpoint subject rolls back the sids it subscribed even when every UNSUB write
     * fails: the connection swallows the failed write and releases the sid locally (NatsConnection::unsubscribe(),
     * since 2.10.0), so the rollback goes on to the end and the failure start() throws is the subscribe's (#355). The
     * Service has no catch of its own around unsubscribe(): it never throws there.
     */
    public function testStartRollbackCompletesWhenTheConnectionSwallowsAFailedUnsubWrite(): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        // Add a valid endpoint so discovery subscriptions and one endpoint get registered.
        $service = $client->service('echo', '1.0.0')
            ->addEndpoint('good', 'svc.good', static fn(NatsMessage $m): string => 'ok');
        // The bad subject is stored the way addEndpoint() used to store it (#359: addEndpoint() itself now
        // refuses it before anything is stored).
        RefusedSubjectEndpoint::storeOn($service, 'bad', 'bad subject');

        // Every UNSUB write of the rollback fails; the connection swallows each failure.
        $transport->throwOnWriteContaining = 'UNSUB';

        try {
            $service->start()->await();
            self::fail('Expected start() to throw');
        } catch (\Throwable) {
            // expected: the bad-subject subscribe throws, after the rollback.
        }

        // Service must remain not-started and SIDs must be cleared (rollback complete despite the failed writes).
        self::assertSame([], (new \ReflectionProperty($service, 'subscriptionSids'))->getValue($service));
        self::assertFalse((new \ReflectionProperty($service, 'started'))->getValue($service));
    }

    /**
     * A drain() whose UNSUB write fails completes and clears its state: the connection reports the failed write and
     * releases the sids locally (NatsConnection::drainSubscriptions(), #447). The Service has no catch of its own for
     * it: drainSubscriptions() does not throw there.
     */
    public function testDrainCompletesWhenTheConnectionSwallowsAFailedUnsubWrite(): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $service = $client->service('echo', '1.0.0')
            ->addEndpoint('echo', 'svc.echo', static fn(NatsMessage $m): string => $m->payload);
        $service->start()->await();

        // The UNSUB write of the drain fails; the connection does not throw the failure.
        $transport->throwOnWriteContaining = 'UNSUB';

        // drain() must complete without throwing.
        $service->drain()->await();

        // State must still be cleared via the finally block.
        self::assertSame([], (new \ReflectionProperty($service, 'subscriptionSids'))->getValue($service));
        self::assertFalse((new \ReflectionProperty($service, 'started'))->getValue($service));
    }

    /**
     * Verifies drain() completes and clears its state when the connection is already gone: there is nothing to
     * unsubscribe or flush.
     */
    public function testDrainToleratesFlushFailureOnClosedConnection(): void
    {
        $transport = new FakeTransport([
            'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n",
            "PONG\r\n",
            // No second PONG: a drain() that flushed all the same would wait for it.
        ]);

        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $service = $client->service('echo', '1.0.0')
            ->addEndpoint('echo', 'svc.echo', static fn(NatsMessage $m): string => $m->payload);
        $service->start()->await();

        // Close the connection: the disconnect() has removed every subscription.
        $client->disconnect()->await();

        // drain() must complete without throwing; state must be cleared.
        $service->drain()->await();

        self::assertFalse((new \ReflectionProperty($service, 'started'))->getValue($service));
        self::assertSame([], (new \ReflectionProperty($service, 'subscriptionSids'))->getValue($service));
    }

    /**
     * Verifies buildRunCancellation returns a CompositeCancellation when both a timeout and an
     * external cancellation are supplied.
     */
    public function testRunWithBothTimeoutAndExternalCancellationUsesCompositeCancellation(): void
    {
        $transport = new FakeTransport($this->infoAndPong(), blockWhenEmpty: true);
        self::answerTheDrainsPing($transport);
        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $service = $client->service('echo', '1.0.0')
            ->addEndpoint('echo', 'svc.echo', static fn(NatsMessage $m): string => $m->payload);

        // Provide BOTH a timeout and an external DeferredCancellation - this exercises the
        // CompositeCancellation branch. The external cancel fires first.
        $deferred = new \Amp\DeferredCancellation();
        $runner = \Amp\async(static function () use ($service, $deferred): void {
            $service->run(10.0, $deferred->getCancellation())->await();
        });

        \Amp\delay(0.01);
        $deferred->cancel();
        $runner->await();

        // Service must have been stopped after the composite cancellation fired.
        $writes = implode('', $transport->writes);
        self::assertStringContainsString('UNSUB ', $writes);
    }

    /**
     * The VALIDATION_ERROR reply path is remotely reachable with hostile traffic, so a failing
     * error-reply publish must be contained inside the dispatch callback (#97 class): the rejection
     * stands unreplied, the endpoint records the validation error, and the terminal request_end
     * observer event still fires - the shared dispatch loop never sees the publish failure.
     */
    public function testValidationErrorReplyPublishFailureIsContained(): void
    {
        $transport = new FakeTransport([
            ...$this->infoAndPong(),
            "MSG svc.v 13 _INBOX.reply9 2\r\nhi\r\n",
        ]);
        // Every write of the error reply (an HPUB to the request's reply-to) fails at the transport.
        $transport->throwOnWriteContaining = '_INBOX.reply9';

        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $handled = false;
        $events = [];
        $service = $client->service('val', '1.0.0')
            ->addObserver(static function (string $event, ServiceEndpoint $endpoint, NatsMessage $message, array $context) use (&$events): void {
                $events[] = $event;
            })
            ->withRequestValidator(static fn(NatsMessage $message, array $schema): string => 'bad input')
            ->addEndpoint('v', 'svc.v', static function (NatsMessage $message) use (&$handled): string {
                $handled = true;

                return 'ok';
            }, schema: ['type' => 'object']);
        $service->start()->await();

        // The publish failure must not escape the dispatch loop: the frame completes processing.
        self::assertSame(1, $client->processIncoming()->await());

        self::assertFalse($handled, 'a schema-rejected request must never reach the handler');
        // request_end still fires after the failed reply, so observer spans/gauges are not leaked.
        self::assertSame(['request_start', 'request_error', 'request_end'], $events);

        $stats = $service->statsSnapshot()['endpoints'][0] ?? [];
        self::assertSame(1, $stats['num_errors'] ?? null);
        self::assertSame('bad input', $stats['last_error'] ?? null);

        // The reply never reached the wire (the write threw before recording the bytes).
        self::assertStringNotContainsString('VALIDATION_ERROR', implode('', $transport->writes));
    }

    /**
     * A stop() whose every UNSUB write fails still clears all state, fires the done handler, and leaves the service
     * restartable: the connection swallows the failed write and releases the sid locally
     * (NatsConnection::unsubscribe(), since 2.10.0), so the stop goes on to the next sid (#355). The Service has no
     * catch of its own around unsubscribe(): it never throws there.
     */
    public function testStopCompletesWhenTheConnectionSwallowsAFailedUnsubWriteAndFiresDone(): void
    {
        $transport = new FakeTransport($this->infoAndPong());
        $client = $this->own(new NatsClient(new NatsOptions(), $transport));
        $client->connect()->await();

        $doneCount = 0;
        $service = $client->service('echo', '1.0.0')
            ->addEndpoint('echo', 'svc.echo', static fn(NatsMessage $m): string => $m->payload)
            ->onDone(static function () use (&$doneCount): void {
                $doneCount++;
            });
        $service->start()->await();

        // Every UNSUB write of the stop fails; the connection swallows each failure.
        $transport->throwOnWriteContaining = 'UNSUB';

        $service->stop()->await();

        self::assertSame(1, $doneCount, 'the done handler must fire despite the failed UNSUB writes');
        self::assertSame([], (new \ReflectionProperty($service, 'subscriptionSids'))->getValue($service));
        self::assertFalse((new \ReflectionProperty($service, 'started'))->getValue($service));

        // State was cleared cleanly: a subsequent start() re-subscribes without tripping the guard.
        $transport->throwOnWriteContaining = null;
        $service->start()->await();
        self::assertTrue((new \ReflectionProperty($service, 'started'))->getValue($service));
    }

    /**
     * run(): a handler of another subscription on the shared connection that throws while the loop reads is
     * reported to the error listener, and the loop reads on with the connection still open. The loop used to
     * catch the handler's exception, swallow it without a trace and back off.
     */
    public function testRunReportsASubscriptionHandlerThatThrowsAndReadsOn(): void
    {
        $errors = [];
        $transport = new FakeTransport([
            ...$this->infoAndPong(),
            // One frame for the poisoned subscription (sid 1, subscribed before the service).
            "MSG px.poison 1 4\r\nboom\r\n",
        ], blockWhenEmpty: true);
        self::answerTheDrainsPing($transport);
        $client = $this->clientRecordingErrors($transport, $errors);

        $thrown = 0;
        $client->subscribe('px.poison', static function () use (&$thrown): void {
            $thrown++;

            throw new \RuntimeException('poison handler');
        })->await();

        $service = $client->service('echo', '1.0.0')
            ->addEndpoint('echo', 'svc.echo', static fn(NatsMessage $m): string => $m->payload);

        $deferred = new DeferredCancellation();
        $runner = async(static function () use ($service, $deferred): void {
            $service->run(cancellation: $deferred->getCancellation())->await();
        });

        // The loop read on once its next read, of the idle socket, starts.
        $this->waitFor(static fn(): bool => $transport->startedReads >= 1);

        self::assertSame(1, $thrown, 'the poisoned handler must have thrown inside the run loop');
        self::assertSame(['poison handler'], $errors);

        $deferred->cancel();
        $runner->await();

        self::assertSame(ConnectionState::Open, $client->state());
        self::assertStringContainsString('UNSUB ', implode('', $transport->writes));
    }

    /**
     * run(): a request read in the same chunk as a message whose handler throws is answered by that read. It
     * used to stay queued until the server sent something else - up to the heartbeat interval - and was lost
     * when the service stopped first, since stop() discards what is queued for its endpoints.
     */
    public function testRunAnswersARequestReadBehindAMessageWhoseHandlerThrows(): void
    {
        $errors = [];
        $transport = new FakeTransport([
            ...$this->infoAndPong(),
            // The poisoned subscription is sid 1, so the endpoint is sid 14, after the twelve discovery sids.
            "MSG px.poison 1 4\r\nboom\r\nMSG svc.echo 14 _INBOX.req 5\r\nhello\r\n",
        ], blockWhenEmpty: true);
        self::answerTheDrainsPing($transport);
        $client = $this->clientRecordingErrors($transport, $errors);
        $client->subscribe('px.poison', static function (): void {
            throw new \RuntimeException('poison handler');
        })->await();

        $client->service('echo', '1.0.0')
            ->addEndpoint('echo', 'svc.echo', static fn(NatsMessage $m): string => 'run:' . $m->payload)
            ->run(0.1)->await();

        self::assertStringContainsString('run:hello', implode('', $transport->writes));
        self::assertSame(['poison handler'], $errors);
    }

    /**
     * run(): the messages of the failing subscription read behind the one whose handler threw are delivered by
     * the same read.
     */
    public function testRunDeliversTheRestOfTheFailingSubscriptionsMessages(): void
    {
        $errors = [];
        $transport = new FakeTransport([
            ...$this->infoAndPong(),
            "MSG px.mixed 1 4\r\nboom\r\nMSG px.mixed 1 2\r\nok\r\n",
        ], blockWhenEmpty: true);
        self::answerTheDrainsPing($transport);
        $client = $this->clientRecordingErrors($transport, $errors);
        $seen = [];
        $client->subscribe('px.mixed', static function (NatsMessage $m) use (&$seen): void {
            $seen[] = $m->payload;
            if ($m->payload === 'boom') {
                throw new \RuntimeException('mixed handler');
            }
        })->await();

        $client->service('echo', '1.0.0')
            ->addEndpoint('echo', 'svc.echo', static fn(NatsMessage $m): string => $m->payload)
            ->run(0.1)->await();

        self::assertSame(['boom', 'ok'], $seen);
        self::assertSame(['mixed handler'], $errors);
    }

    /**
     * run(): an -ERR the server keeps the connection open for and a throwing handler read together are both
     * reported, and the request behind them is still answered. Which is reported first is not pinned: the
     * handler's failure is reported as the read delivers, the -ERR once it has delivered everything, though the
     * -ERR came first on the wire.
     */
    public function testRunReportsAnErrAndAHandlerFailureReadTogetherAndAnswersTheRequest(): void
    {
        $errors = [];
        $transport = new FakeTransport([
            ...$this->infoAndPong(),
            "-ERR 'maximum subscriptions exceeded'\r\nMSG px.poison 1 4\r\nboom\r\nMSG svc.echo 14 _INBOX.req 5\r\nhello\r\n",
        ], blockWhenEmpty: true);
        self::answerTheDrainsPing($transport);
        $client = $this->clientRecordingErrors($transport, $errors);
        $client->subscribe('px.poison', static function (): void {
            throw new \RuntimeException('poison handler');
        })->await();

        $client->service('echo', '1.0.0')
            ->addEndpoint('echo', 'svc.echo', static fn(NatsMessage $m): string => 'run:' . $m->payload)
            ->run(0.1)->await();

        self::assertEqualsCanonicalizing(['poison handler', "Server sent error frame: 'maximum subscriptions exceeded'"], $errors);
        self::assertStringContainsString('run:hello', implode('', $transport->writes));
    }

    /**
     * run(): a handler that throws a CancelledException while the loop reads - its own bounded wait ran out,
     * say - is reported like any other handler failure, and the service serves on. The loop used to take it
     * for its own cancellation and stop: every endpoint was unsubscribed, nothing was reported, and the request
     * that came next went unanswered.
     */
    public function testRunReportsAHandlerThatThrowsACancelledExceptionAndServesOn(): void
    {
        $errors = [];
        $transport = new FakeTransport([
            ...$this->infoAndPong(),
            "MSG px.slow 1 1\r\nx\r\n",
            "MSG svc.echo 14 _INBOX.req 5\r\nhello\r\n",
        ], blockWhenEmpty: true);
        self::answerTheDrainsPing($transport);
        $client = $this->own(new NatsClient(new NatsOptions(
            pingIntervalSeconds: 0,
            errorListener: static function (\Throwable $error) use (&$errors): void {
                $errors[] = $error::class . ': ' . $error->getMessage();
            },
        ), $transport));
        $client->connect()->await();
        $client->subscribe('px.slow', static function (): void {
            // A wait of the handler's own that runs out.
            delay(1.0, cancellation: new TimeoutCancellation(0.001));
        })->await();

        $client->service('echo', '1.0.0')
            ->addEndpoint('echo', 'svc.echo', static fn(NatsMessage $m): string => 'run:' . $m->payload)
            ->run(0.2)->await();

        self::assertSame([CancelledException::class . ': The operation was cancelled'], $errors);
        self::assertStringContainsString('run:hello', implode('', $transport->writes), 'the service served on');
    }

    /**
     * run(): one read brings a message whose handler throws, a request and then a line that does not parse.
     * The handler's failure is reported, the request is answered by that read, the corrupt stream is reported
     * and recovered from by a reconnect, and the loop serves on. The read used to throw the handler's failure
     * once it had reconnected, for the loop to swallow.
     */
    public function testRunReportsAHandlerThatThrowsAheadOfALineThatDoesNotParseAndServesOn(): void
    {
        $errors = [];
        $transport = new FakeTransport([
            ...$this->infoAndPong(),
            "MSG px.poison 1 4\r\nboom\r\nMSG svc.echo 14 _INBOX.req 5\r\nhello\r\nBOGUS\r\n",
            ...$this->infoAndPong(), // the reconnect after the corrupt stream
        ], blockWhenEmpty: true);
        self::answerTheDrainsPing($transport);
        $client = $this->clientRecordingErrors($transport, $errors);
        $client->subscribe('px.poison', static function (): void {
            throw new \RuntimeException('poison handler');
        })->await();

        $client->service('echo', '1.0.0')
            ->addEndpoint('echo', 'svc.echo', static fn(NatsMessage $m): string => 'run:' . $m->payload)
            ->run(0.2)->await();

        self::assertSame(['poison handler', 'Unsupported control frame: BOGUS'], $errors);
        self::assertStringContainsString('run:hello', implode('', $transport->writes));
        self::assertCount(2, $transport->connectCalls, 'the corrupt stream was recovered from');
        self::assertSame(ConnectionState::Open, $client->state());
    }

    /**
     * run(): an -ERR the server keeps the connection open for, such as its answer to a SUB beyond the
     * maximum subscriptions, is reported to the error listener, and the loop serves on. The loop's catch
     * would only swallow it, and nothing said why an endpoint got no requests.
     */
    public function testRunReportsAnErrTheServerKeepsTheConnectionOpenForAndServesOn(): void
    {
        $errors = [];
        $transport = new FakeTransport([
            ...$this->infoAndPong(),
            "-ERR 'maximum subscriptions exceeded'\r\n",
            "MSG svc.echo 13 _INBOX.req 5\r\nhello\r\n",
        ]);
        self::answerTheDrainsPing($transport);
        $client = $this->own(new NatsClient(new NatsOptions(
            pingIntervalSeconds: 0,
            errorListener: static function (\Throwable $error) use (&$errors): void {
                $errors[] = $error->getMessage();
            },
        ), $transport));
        $client->connect()->await();

        $service = $client->service('echo', '1.0.0')
            ->addEndpoint('echo', 'svc.echo', static fn(NatsMessage $message): string => 'run:' . $message->payload);

        $service->run(0.1)->await();

        self::assertContains("Server sent error frame: 'maximum subscriptions exceeded'", $errors);
        self::assertSame(ConnectionState::Open, $client->state());
        self::assertStringContainsString('run:hello', implode('', $transport->writes), 'the loop serves the request after the -ERR');
    }

    /**
     * run(): a subscription whose handler throws on every message no longer slows the loop down. A request
     * queued behind 25 failing messages, each in a chunk of its own, is answered within a 100 ms run; the loop
     * used to back off 20 ms after each failure, so it reached the fifth.
     */
    public function testRunDoesNotBackOffAfterAHandlerFails(): void
    {
        $errors = [];
        $transport = new FakeTransport([
            ...$this->infoAndPong(),
            ...array_fill(0, 25, "MSG px.poison 1 4\r\nboom\r\n"),
            "MSG svc.echo 14 _INBOX.req 5\r\nhello\r\n",
        ], blockWhenEmpty: true);
        self::answerTheDrainsPing($transport);
        $client = $this->clientRecordingErrors($transport, $errors);
        $thrown = 0;
        $client->subscribe('px.poison', static function () use (&$thrown): void {
            $thrown++;

            throw new \RuntimeException('poison handler');
        })->await();

        $client->service('echo', '1.0.0')
            ->addEndpoint('echo', 'svc.echo', static fn(NatsMessage $m): string => 'run:' . $m->payload)
            ->run(0.1)->await();

        self::assertSame(25, $thrown);
        self::assertCount(25, $errors);
        self::assertStringContainsString('run:hello', implode('', $transport->writes));
    }

    /**
     * run(): cancelling while the loop backs off from a connection-level failure ends the backoff at once and
     * stops the service. The server drops the client as stale while the loop reads; the reconnect that starts
     * holds its dial, and the loop, which may not wait for it (waitForReconnect off), fails each read and backs
     * off for 20 ms. Each pass subscribes to the loop's cancellation to wait for its read, and within the same
     * event-loop tick the read fails and the backoff starts, so a cancel sent in the next tick after that
     * subscribe lands in a backoff with nearly all of its 20 ms ahead. A timer due 10 ms after the subscribe must
     * not have fired by the time run() returns: a backoff that ignored the cancellation would let it fire first.
     * Which of the two comes first, unlike an elapsed time, does not depend on how late the runner fires its
     * timers.
     */
    public function testRunCancellationDuringReconnectBackoffStopsService(): void
    {
        $transport = new ReconnectingTransport();
        $client = $this->own(new NatsClient(new NatsOptions(connectTimeoutMs: 500, pingIntervalSeconds: 0, waitForReconnect: false), $transport));
        $client->connect()->await();

        $service = $client->service('echo', '1.0.0')
            ->addEndpoint('echo', 'svc.echo', static fn(NatsMessage $m): string => $m->payload);
        $deferred = new DeferredCancellation();
        $cancellation = new ServiceTestSubscribeHookCancellation($deferred->getCancellation());
        $runner = async(static function () use ($service, $cancellation): void {
            $service->run(cancellation: $cancellation)->await();
        });

        $this->waitFor(static fn(): bool => $transport->sidFor('svc.echo') !== null);
        $transport->holdNextDial();
        $transport->pushFrame("-ERR 'Stale Connection'\r\n");
        $this->waitFor(static fn(): bool => $client->state() === ConnectionState::Connecting);
        delay(0.1);

        $halfwayTimerFired = false;
        $cancellation->onNextSubscribe(static function () use ($deferred, &$halfwayTimerFired): void {
            EventLoop::defer(static function () use ($deferred): void {
                $deferred->cancel();
            });
            EventLoop::delay(0.01, static function () use (&$halfwayTimerFired): void {
                $halfwayTimerFired = true;
            });
        });
        $runner->await(new TimeoutCancellation(5.0));

        self::assertFalse($halfwayTimerFired, 'the cancellation must end the 20 ms backoff at once, before a timer due 10 ms into it');
        self::assertSame([], (new \ReflectionProperty($service, 'subscriptionSids'))->getValue($service));
        self::assertFalse((new \ReflectionProperty($service, 'started'))->getValue($service));

        $transport->releaseDial();
        $this->waitFor(static fn(): bool => $client->state() === ConnectionState::Open);
    }

    /** @return iterable<string, array{bool}> */
    public static function reconnectModes(): iterable
    {
        yield 'reconnect off' => [false];
        yield 'reconnect on' => [true];
    }

    /**
     * run(): one read brings a message whose handler throws, a request, and a fatal -ERR. The handler's failure
     * is reported and the request answered before the connection ends - on the connection the server is
     * closing, as any message read ahead of a fatal -ERR is delivered - and the connection then closes
     * (reconnect off) or reconnects. The request used to stay queued behind the failure: with reconnect off it
     * was discarded with the connection, and with reconnect on it was answered on the new connection.
     */
    #[DataProvider('reconnectModes')]
    public function testRunAnswersARequestReadAheadOfAFatalErrBehindAThrowingHandlerBeforeTheConnectionEnds(bool $reconnect): void
    {
        $errors = [];
        $transport = new ReconnectingTransport();
        $client = $this->clientRecordingErrors($transport, $errors, reconnect: $reconnect);
        $client->subscribe('px.poison', static function (): void {
            throw new \RuntimeException('poison handler');
        })->await();
        $service = $client->service('echo', '1.0.0')
            ->addEndpoint('echo', 'svc.echo', static fn(NatsMessage $m): string => 'run:' . $m->payload);
        $stop = new DeferredCancellation();
        $runner = async(static fn() => $service->run(cancellation: $stop->getCancellation())->await());
        $this->waitFor(static fn(): bool => $transport->sidFor('svc.echo') !== null);
        delay(0.02);

        $transport->pushFrame(
            ReconnectingTransport::msgFrame('px.poison', (int) $transport->sidFor('px.poison'), 'boom')
            . ReconnectingTransport::msgFrame('svc.echo', (int) $transport->sidFor('svc.echo'), 'hello', '_INBOX.req')
            . "-ERR 'Stale Connection'\r\n",
        );
        if ($reconnect) {
            $this->waitFor(static fn(): bool => $transport->epoch() === 1 && $client->state() === ConnectionState::Open);
        } else {
            $this->waitFor(static fn(): bool => $client->state() === ConnectionState::Closed);
        }

        self::assertSame([0], self::epochsOfWritesContaining($transport, 'run:hello'), 'answered before the connection ended');
        self::assertSame(['poison handler'], $errors);
        $stop->cancel();
        $runner->await();
    }

    /**
     * A service's request that another fiber's read brings - a request() that waited for its reply - behind a message
     * whose handler throws is answered without waiting for the server to send more, while the service's run() loop
     * waits for that read. With handlerErrorsFailOperations that read fails the request() with the handler's exception,
     * but delivers the service's request first (#177), so the endpoint answers before the request() fails, and nothing
     * is reported. The request used to wait for the server's next bytes, up to the heartbeat interval, and was lost
     * when the service stopped first. (By default the request()'s read reports the failure and delivers the rest as
     * well: see HandlerFailureDuringOperationTest.)
     */
    public function testARequestAnotherFibersReadBringsBehindAThrowingHandlerIsAnsweredBeforeThatReadFails(): void
    {
        $errors = [];
        $transport = new ReconnectingTransport();
        $client = $this->clientRecordingErrors($transport, $errors, reconnect: false, handlerFailuresFailOperations: true);
        $client->subscribe('px.poison', static function (): void {
            throw new \RuntimeException('poison handler');
        })->await();
        // A request that owns the socket read while it waits for a reply that never comes.
        $request = async(static fn() => $client->request('backend.op', 'q', 2_000)->await());
        $this->waitFor(static fn(): bool => $transport->controlLinesStartingWith('PUB backend.op') !== []);
        $service = $client->service('echo', '1.0.0')
            ->addEndpoint('echo', 'svc.echo', static fn(NatsMessage $m): string => 'run:' . $m->payload);
        $stop = new DeferredCancellation();
        $runner = async(static fn() => $service->run(cancellation: $stop->getCancellation())->await());
        $this->waitFor(static fn(): bool => $transport->sidFor('svc.echo') !== null);
        delay(0.02);

        $transport->pushFrame(
            ReconnectingTransport::msgFrame('px.poison', (int) $transport->sidFor('px.poison'), 'boom')
            . ReconnectingTransport::msgFrame('svc.echo', (int) $transport->sidFor('svc.echo'), 'hello', '_INBOX.req'),
        );

        $this->waitFor(static fn(): bool => self::epochsOfWritesContaining($transport, 'run:hello') !== []);
        try {
            $request->await();
            self::fail('expected the request to fail with the other subscription\'s exception');
        } catch (\RuntimeException $e) {
            self::assertSame('poison handler', $e->getMessage());
        }
        self::assertSame([0], self::epochsOfWritesContaining($transport, 'run:hello'), 'answered once');
        self::assertSame([], $errors, 'thrown to the request, not reported');
        $stop->cancel();
        $runner->await();
    }

    /**
     * run(): a request that the replay after a reconnect brought behind a message whose handler throws is answered
     * on the new connection without waiting for the server to send more: the delivery after the reconnect reports
     * the failure and delivers the rest (#173). That delivery used to stop at the failure and leave the request to
     * the loop's next read, and before that to the server's next bytes.
     */
    public function testRunAnswersARequestTheReplayAfterAReconnectBroughtBehindAThrowingHandler(): void
    {
        $errors = [];
        $transport = new ReconnectingTransport();
        $client = $this->clientRecordingErrors($transport, $errors);
        $client->subscribe('px.poison', static function (): void {
            throw new \RuntimeException('poison handler');
        })->await();
        $service = $client->service('echo', '1.0.0')
            ->addEndpoint('echo', 'svc.echo', static fn(NatsMessage $m): string => 'run:' . $m->payload);
        $stop = new DeferredCancellation();
        $runner = async(static fn() => $service->run(cancellation: $stop->getCancellation())->await());
        $this->waitFor(static fn(): bool => $transport->sidFor('svc.echo') !== null);
        $poisonSid = (int) $transport->sidFor('px.poison');
        $echoSid = (int) $transport->sidFor('svc.echo');
        delay(0.02);
        // The new connection answers the replayed subscriptions with both messages, which the replay reads.
        $transport->afterWrite = static function (string $bytes) use ($transport, $poisonSid, $echoSid): void {
            if ($transport->epoch() === 1 && str_contains($bytes, 'SUB svc.echo')) {
                $transport->afterWrite = null;
                $transport->pushFrame(
                    ReconnectingTransport::msgFrame('px.poison', $poisonSid, 'boom')
                    . ReconnectingTransport::msgFrame('svc.echo', $echoSid, 'hello', '_INBOX.req'),
                );
            }
        };

        $transport->dropConnection();

        $this->waitFor(static fn(): bool => self::epochsOfWritesContaining($transport, 'run:hello') !== []);
        self::assertSame([1], self::epochsOfWritesContaining($transport, 'run:hello'));
        self::assertSame(['Socket closed by peer (EOF)', 'poison handler'], $errors);
        $stop->cancel();
        $runner->await();
    }

    /**
     * drain(): a handler of another subscription that throws while the flush after the UNSUBs reads is reported,
     * and the flush reads on to its PONG, which confirms the server has processed the UNSUBs. The flush used to
     * end with that handler's exception, before its PONG, and drain() swallowed it.
     */
    public function testDrainReportsAHandlerThatThrowsDuringItsFlushAndReadsOnToItsPong(): void
    {
        $errors = [];
        $transport = new FakeTransport($this->infoAndPong(), blockWhenEmpty: true);
        $client = $this->clientRecordingErrors($transport, $errors);
        $client->subscribe('px.poison', static function (): void {
            throw new \RuntimeException('poison handler');
        })->await();
        $service = $client->service('echo', '1.0.0')
            ->addEndpoint('echo', 'svc.echo', static fn(NatsMessage $m): string => $m->payload);
        $service->start()->await();
        // The server answers the flush's PING with a message for the poisoned subscription, then the PONG.
        $transport->enqueueOnWriteContaining["PING\r\n"] = ["MSG px.poison 1 4\r\nboom\r\n", "PONG\r\n"];

        $service->drain()->await();

        self::assertSame(['poison handler'], $errors);
        self::assertSame([], (new \ReflectionProperty($transport, 'readQueue'))->getValue($transport), 'the flush read its PONG');
    }

    /**
     * run(): an application that passes its shutdown token both to run() and to a wait inside a subscription
     * handler, and shuts down while that handler waits. run() stops, and the handler's CancelledException is
     * reported, once, like any handler failure the loop's read meets. Before, the loop had stopped waiting for
     * that read by then, and the exception went nowhere.
     */
    public function testRunStoppedWhileAHandlerAwaitsTheSameCancellationReportsThatHandlersCancelledException(): void
    {
        $errors = [];
        $transport = new FakeTransport([...$this->infoAndPong(), "MSG px.work 1 1\r\nx\r\n"], blockWhenEmpty: true);
        self::answerTheDrainsPing($transport);
        $client = $this->own(new NatsClient(new NatsOptions(
            pingIntervalSeconds: 0,
            errorListener: static function (\Throwable $error) use (&$errors): void {
                $errors[] = $error::class . ': ' . $error->getMessage();
            },
        ), $transport));
        $client->connect()->await();
        $shutdown = new DeferredCancellation();
        $waiting = false;
        $client->subscribe('px.work', static function () use ($shutdown, &$waiting): void {
            $waiting = true;
            delay(5.0, cancellation: $shutdown->getCancellation());
        })->await();
        $service = $client->service('echo', '1.0.0')
            ->addEndpoint('echo', 'svc.echo', static fn(NatsMessage $m): string => $m->payload);
        $runner = async(static fn() => $service->run(cancellation: $shutdown->getCancellation())->await());
        $this->waitFor(static function () use (&$waiting): bool {
            return $waiting;
        });

        $shutdown->cancel();
        $runner->await();
        $this->waitFor(static function () use (&$errors): bool {
            return $errors !== [];
        });

        self::assertSame([CancelledException::class . ': The operation was cancelled'], $errors);
    }

    /**
     * A class-string endpoint handler that does NOT implement ServiceEndpointHandlerInterface is
     * rejected at registration with an exception naming both the class and the required interface -
     * not silently wrapped into a handler that fails at request time. The declared parameter type
     * (class-string<ServiceEndpointHandlerInterface>) already forbids this statically, so the
     * runtime guard defends untyped callers; it is reached via reflection rather than by violating
     * the public signature in-repo (the suite's established internals pattern).
     */
    public function testEndpointRejectsClassStringNotImplementingHandlerInterface(): void
    {
        $client = $this->own(new NatsClient(new NatsOptions(), new FakeTransport()));
        $service = $client->service('echo', '1.0.0');

        try {
            (new \ReflectionMethod($service, 'resolveHandler'))
                ->invoke($service, ServiceTestInvalidClassHandler::class);
            self::fail('a class-string handler not implementing the interface must be rejected');
        } catch (\InvalidArgumentException $e) {
            self::assertSame(sprintf(
                'Service endpoint class handler %s must implement %s.',
                ServiceTestInvalidClassHandler::class,
                ServiceEndpointHandlerInterface::class,
            ), $e->getMessage());
        }
    }

    /**
     * A connected client whose error listener collects the message of everything the connection reports.
     *
     * @param list<string> $errors
     */
    private function clientRecordingErrors(
        TransportInterface $transport,
        array &$errors,
        bool $reconnect = true,
        bool $handlerFailuresFailOperations = false,
    ): NatsClient {
        $client = $this->own(new NatsClient(new NatsOptions(
            connectTimeoutMs: 500,
            reconnectEnabled: $reconnect,
            reconnectDelayMs: 1,
            reconnectJitterMs: 0,
            pingIntervalSeconds: 0,
            errorListener: static function (\Throwable $error) use (&$errors): void {
                $errors[] = $error->getMessage();
            },
            handlerErrorsFailOperations: $handlerFailuresFailOperations,
        ), $transport));
        $client->connect()->await();

        return $client;
    }

    /**
     * @param \Closure(): bool $condition
     */
    private function waitFor(\Closure $condition): void
    {
        $deadlineNs = hrtime(true) + 2_000_000_000;
        while (!$condition() && hrtime(true) < $deadlineNs) {
            delay(0.005);
        }

        self::assertTrue($condition(), 'the condition was not met in time');
    }

    /**
     * The epochs of the writes a live session of $transport accepted that contain $needle, in order.
     *
     * @return list<int>
     */
    private static function epochsOfWritesContaining(ReconnectingTransport $transport, string $needle): array
    {
        $epochs = [];
        foreach ($transport->writes as $write) {
            if (str_contains($write['bytes'], $needle)) {
                $epochs[] = $write['epoch'];
            }
        }

        return $epochs;
    }
}
