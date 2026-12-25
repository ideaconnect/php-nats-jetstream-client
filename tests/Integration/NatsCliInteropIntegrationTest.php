<?php

declare(strict_types=1);

namespace IDCT\NATS\Tests\Integration;

use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;
use IDCT\NATS\Exception\JetStreamException;
use IDCT\NATS\JetStream\ApiErrCode;
use PHPUnit\Framework\TestCase;

/**
 * Empirically verifies cross-client interoperability with the official `nats` CLI (nats.go under the
 * hood): KeyValue and Object Store buckets written by this client are readable by the CLI and vice
 * versa. The Object Store meta check is also the live regression for #109 (empty metadata previously
 * serialized as a JSON array, which the official client rejects as "object-store meta information
 * invalid").
 *
 * The `nats` command is resolved from `$NATS_CLI`, then a host `nats` binary, then a `natsio/nats-box`
 * Docker image (run with host networking). The whole class is skipped when none is available.
 */
final class NatsCliInteropIntegrationTest extends TestCase
{
    use IntegrationTestBootstrap;

    /** @var list<string>|null */
    private ?array $cliPrefix = null;

    protected function setUp(): void
    {
        $this->requireIntegrationEnabled();

        $prefix = $this->resolveNatsCliPrefix();
        if ($prefix === null) {
            self::markTestSkipped('No `nats` CLI available (set $NATS_CLI, install `nats`, or provide Docker for nats-box).');
        }

        $this->cliPrefix = $prefix;
    }

    public function testKeyValueWrittenByThisClientIsReadableByNatsCli(): void
    {
        $bucket = 'iopkv' . bin2hex(random_bytes(3));
        $client = $this->connect();

        try {
            $kv = $client->jetStream()->keyValue($bucket);
            $kv->create()->await();
            $kv->put('greeting', 'hello-from-php')->await();

            $result = $this->runNats(['kv', 'get', $bucket, 'greeting', '--raw']);
            self::assertSame(0, $result['code'], 'nats kv get failed: ' . $result['err']);
            self::assertSame('hello-from-php', trim($result['out']));
        } finally {
            $this->runNats(['kv', 'del', '--force', $bucket]);
            $client->disconnect()->await();
        }
    }

    public function testKeyValueWrittenByNatsCliIsReadableByThisClient(): void
    {
        $bucket = 'ioqkv' . bin2hex(random_bytes(3));

        $add = $this->runNats(['kv', 'add', $bucket, '--history=5']);
        self::assertSame(0, $add['code'], 'nats kv add failed: ' . $add['err']);

        $client = $this->connect();

        try {
            $put = $this->runNats(['kv', 'put', $bucket, 'fromcli', 'hello-from-cli']);
            self::assertSame(0, $put['code'], 'nats kv put failed: ' . $put['err']);

            $entry = $client->jetStream()->keyValue($bucket)->get('fromcli')->await();
            self::assertNotNull($entry);
            self::assertSame('hello-from-cli', $entry->value);
        } finally {
            $this->runNats(['kv', 'del', '--force', $bucket]);
            $client->disconnect()->await();
        }
    }

    public function testObjectStoreMetaWrittenByThisClientIsReadableByNatsCli(): void
    {
        // #109: an object stored with default (empty) metadata must be readable by the official client.
        // Before the fix `nats object info` returned "object-store meta information invalid".
        $bucket = 'iopobj' . bin2hex(random_bytes(3));
        $client = $this->connect();

        try {
            $store = $client->jetStream()->objectStore($bucket);
            $store->create()->await();
            $store->put('doc.txt', 'object-from-php')->await(); // no metadata -> the #109 case

            $info = $this->runNats(['object', 'info', $bucket, 'doc.txt']);
            self::assertSame(0, $info['code'], 'nats object info failed (meta not interoperable): ' . $info['err']);
            self::assertStringContainsString('doc.txt', $info['out']);
            self::assertStringNotContainsStringIgnoringCase('invalid', $info['err']);
        } finally {
            $this->runNats(['object', 'rm', '--force', $bucket]);
            $client->disconnect()->await();
        }
    }

    /**
     * A rename by this client keeps what the CLI stored (#404): the description and the headers. The header named
     * "0" is deliberate: its map decodes to a PHP list, and the CLI refuses a record that sends it back as one.
     */
    public function testObjectStoreRenameKeepsTheDescriptionAndHeadersNatsCliStored(): void
    {
        $bucket = 'iorobj' . bin2hex(random_bytes(3));

        $add = $this->runNats(['object', 'add', $bucket]);
        self::assertSame(0, $add['code'], 'nats object add failed: ' . $add['err']);

        $client = $this->connect();

        try {
            $put = $this->runNats(
                ['object', 'put', $bucket, '--name', 'doc.txt', '--description', 'From the CLI', '-H', '0:zero'],
                'object-from-cli',
            );
            self::assertSame(0, $put['code'], 'nats object put failed: ' . $put['err']);

            $client->jetStream()->objectStore($bucket)->updateMeta('doc.txt', 'renamed.txt')->await();

            $info = $this->runNats(['object', 'info', $bucket, 'renamed.txt']);
            self::assertSame(0, $info['code'], 'nats object info failed: ' . $info['err']);
            self::assertStringContainsString('From the CLI', $info['out']);
            self::assertStringContainsString('0: zero', $info['out']);
        } finally {
            $this->runNats(['object', 'rm', '--force', $bucket]);
            $client->disconnect()->await();
        }
    }

    /**
     * The CLI reads and deletes links this client made (#406): nats.go refuses a record without a NUID. What it
     * deleted reads as null here, also a bucket link. `get` and `del` only: natscli 0.5.2 panics on `object info`
     * of any link.
     */
    public function testNatsCliReadsAndDeletesLinksThisClientMade(): void
    {
        $suffix = bin2hex(random_bytes(3));
        $bucket = 'iolobj' . $suffix;
        $other = 'ioloth' . $suffix;
        $client = $this->connect();

        try {
            $store = $client->jetStream()->objectStore($bucket);
            $store->create()->await();
            $client->jetStream()->objectStore($other)->create()->await();
            $store->put('real.bin', 'linked-from-php')->await();
            $store->addLink('shortcut', 'real.bin')->await();
            $store->addBucketLink('mirror', $other)->await();

            $get = $this->runNats(['object', 'get', $bucket, 'shortcut', '--output', '/dev/stdout', '--force', '--no-progress']);
            self::assertSame(0, $get['code'], 'nats object get of the link failed: ' . $get['err'] . $get['out']);
            self::assertStringContainsString('linked-from-php', $get['out']);

            foreach (['shortcut', 'mirror'] as $link) {
                $del = $this->runNats(['object', 'del', $bucket, $link, '--force']);
                self::assertSame(0, $del['code'], 'nats object del ' . $link . ' failed: ' . $del['err'] . $del['out']);

                self::assertNull($store->get($link)->await(), $link);
                $chunks = [];
                $info = $store->getToCallback($link, static function (string $chunk) use (&$chunks): void {
                    $chunks[] = $chunk;
                })->await();
                self::assertNull($info, $link);
                self::assertSame([], $chunks, $link);
                self::assertSame('linked-from-php', $store->get('real.bin')->await()?->data, 'after del ' . $link);
            }
        } finally {
            $this->deleteStreams($client, ['OBJ_' . $bucket, 'OBJ_' . $other]);
            $client->disconnect()->await();
        }
    }

    public function testObjectStoreWrittenByNatsCliIsReadableByThisClient(): void
    {
        $bucket = 'ioqobj' . bin2hex(random_bytes(3));

        $add = $this->runNats(['object', 'add', $bucket]);
        self::assertSame(0, $add['code'], 'nats object add failed: ' . $add['err']);

        $put = $this->runNats(['object', 'put', $bucket, '--name', 'doc.txt'], 'object-from-cli');
        self::assertSame(0, $put['code'], 'nats object put failed: ' . $put['err']);

        $client = $this->connect();

        try {
            $object = $client->jetStream()->objectStore($bucket)->get('doc.txt')->await();
            self::assertNotNull($object);
            self::assertSame('object-from-cli', $object->data);
        } finally {
            $this->runNats(['object', 'rm', '--force', $bucket]);
            $client->disconnect()->await();
        }
    }

    /**
     * The modification time of an object the CLI stored (#405): nats.go writes Go's zero time into the record and
     * takes the time from the server's message (ADR-20), and so does this client.
     */
    public function testModificationTimeOfAnObjectNatsCliStoredIsReadByThisClient(): void
    {
        $bucket = 'iotobj' . bin2hex(random_bytes(3));

        $add = $this->runNats(['object', 'add', $bucket]);
        self::assertSame(0, $add['code'], 'nats object add failed: ' . $add['err']);

        $client = $this->connect();

        try {
            $put = $this->runNats(['object', 'put', $bucket, '--name', 'doc.txt'], 'object-from-cli');
            self::assertSame(0, $put['code'], 'nats object put failed: ' . $put['err']);

            $store = $client->jetStream()->objectStore($bucket);
            $info = $store->info('doc.txt')->await();
            self::assertNotNull($info);
            $listed = $store->list()->await();
            self::assertCount(1, $listed);

            foreach (['info()' => $info->modified, 'list()' => $listed[0]->modified] as $read => $modified) {
                self::assertMatchesRegularExpression('/\A\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z\z/', $modified, $read);
                self::assertEqualsWithDelta(time(), strtotime($modified), 60, $read);
            }
        } finally {
            $this->runNats(['object', 'rm', '--force', $bucket]);
            $client->disconnect()->await();
        }
    }

    /**
     * create() of a mirror bucket that `nats kv add --mirror` made (#401): natscli sends no `subjects` key for a
     * mirror, and create() now sends none either, so the bucket is accepted as it is. Before #401 create() sent
     * `"subjects":[]` and was refused with err_code 10058 on every server release.
     */
    public function testCreateAcceptsAMirrorBucketNatsCliMade(): void
    {
        $suffix = bin2hex(random_bytes(3));
        $origin = 'iomo' . $suffix;
        $mirror = 'iomc' . $suffix;
        $client = $this->connect();
        $js = $client->jetStream();

        try {
            $js->keyValue($origin)->create()->await();
            $add = $this->runNats(['kv', 'add', $mirror, '--mirror', $origin]);
            self::assertSame(0, $add['code'], 'nats kv add --mirror failed: ' . $add['err']);

            $info = $js->keyValue($mirror)->create(['mirror' => $origin])->await();

            self::assertSame('KV_' . $mirror, $info->name);
        } finally {
            $this->deleteStreams($client, ['KV_' . $mirror, 'KV_' . $origin]);
            $client->disconnect()->await();
        }
    }

    /**
     * The reverse (#401): `nats kv add --mirror` of a mirror bucket that create() made exits 0, since both send the
     * mirror without a `subjects` key (on a server that has not restarted since; after a restart natscli refuses its
     * own mirror buckets too, for their duplicate window). Before #401 natscli refused it: "bucket name already in use".
     */
    public function testNatsCliAcceptsAMirrorBucketCreateMade(): void
    {
        $suffix = bin2hex(random_bytes(3));
        $origin = 'iorm' . $suffix;
        $mirror = 'iorc' . $suffix;
        $client = $this->connect();
        $js = $client->jetStream();

        try {
            $js->keyValue($origin)->create()->await();
            $js->keyValue($mirror)->create(['mirror' => $origin])->await();

            $add = $this->runNats(['kv', 'add', $mirror, '--mirror', $origin]);

            self::assertSame(0, $add['code'], 'nats kv add --mirror of the bucket create() made failed: ' . $add['err'] . $add['out']);
        } finally {
            $this->deleteStreams($client, ['KV_' . $mirror, 'KV_' . $origin]);
            $client->disconnect()->await();
        }
    }

    private function connect(): NatsClient
    {
        $client = new NatsClient(new NatsOptions(servers: [$this->integrationServerUrl()]));
        $client->connect()->await();

        return $client;
    }

    /**
     * Deletes each of `$streams` in order, leaving out one that does not exist (10059), so that a test that failed
     * before it made all of them still cleans up the rest.
     *
     * @param list<string> $streams
     */
    private function deleteStreams(NatsClient $client, array $streams): void
    {
        foreach ($streams as $stream) {
            try {
                $client->jetStream()->deleteStream($stream)->await();
            } catch (JetStreamException $e) {
                if ($e->getErrCode() !== ApiErrCode::STREAM_NOT_FOUND) {
                    throw $e;
                }
            }
        }
    }

    /**
     * @param list<string> $args
     * @return array{code: int, out: string, err: string}
     */
    private function runNats(array $args, ?string $stdin = null): array
    {
        $command = array_merge($this->cliPrefix ?? [], ['-s', $this->integrationServerUrl()], $args);

        $descriptors = [0 => ['pipe', 'r'], 1 => ['pipe', 'w'], 2 => ['pipe', 'w']];
        $pipes = [];
        $process = proc_open($command, $descriptors, $pipes);
        if (!is_resource($process)) {
            self::fail('Failed to launch nats CLI: ' . implode(' ', $command));
        }

        if ($stdin !== null) {
            fwrite($pipes[0], $stdin);
        }
        fclose($pipes[0]);

        $out = stream_get_contents($pipes[1]);
        $err = stream_get_contents($pipes[2]);
        fclose($pipes[1]);
        fclose($pipes[2]);

        $code = proc_close($process);

        return [
            'code' => $code,
            'out' => $out === false ? '' : $out,
            'err' => $err === false ? '' : $err,
        ];
    }

    /**
     * @return list<string>|null
     */
    private function resolveNatsCliPrefix(): ?array
    {
        $configured = getenv('NATS_CLI');
        if (is_string($configured) && trim($configured) !== '') {
            $parts = preg_split('/\s+/', trim($configured));

            return $parts === false ? null : $parts;
        }

        if ($this->commandExists('nats')) {
            return ['nats'];
        }

        if ($this->commandExists('docker')) {
            return ['docker', 'run', '--rm', '-i', '--network', 'host', 'natsio/nats-box:latest', 'nats'];
        }

        return null;
    }

    private function commandExists(string $binary): bool
    {
        $output = [];
        $code = 0;
        exec('command -v ' . escapeshellarg($binary) . ' 2>/dev/null', $output, $code);

        return $code === 0;
    }
}
