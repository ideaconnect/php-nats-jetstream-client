<?php

declare(strict_types=1);

namespace IDCT\NATS\Tests\Unit;

use Amp\Future;
use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;
use IDCT\NATS\Exception\JetStreamException;
use IDCT\NATS\JetStream\Configuration\StreamConfiguration;
use IDCT\NATS\JetStream\JetStreamContext;
use IDCT\NATS\JetStream\Models\StreamInfo;
use IDCT\NATS\Tests\Support\FakeTransport;
use IDCT\NATS\Tests\Support\OwnsTestResources;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * #401: a STREAM.CREATE of a stream without subjects of its own (a mirror, a stream that only sources) goes out without
 * the `subjects` key, as nats.go sends it, and on err_code 10058 once more with `"subjects":[]` and nothing else
 * changed. The server compares a CREATE of an existing stream with the stream's config as a whole, and an empty list
 * is not the same as none there: a stream made with `[]` keeps it only until the server restarts (its store writes the
 * config without the key), and in a cluster it never has it. A STREAM.UPDATE leaves an empty list out, with no retry.
 *
 * Each test asserts on the decoded body of each request and on the exact list of `$JS.API.` subjects: a
 * contains-check of `"subjects"` would pass with the key in either form.
 */
final class StreamCreateWithoutSubjectsTest extends TestCase
{
    use OwnsTestResources;

    private const INFO_2_12 = 'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true}' . "\r\n";

    private const NAME_IN_USE = '{"error":{"code":400,"err_code":10058,"description":"stream name already in use with a different configuration"}}';

    /** A second 10058, told apart from the first by its description. */
    private const NAME_IN_USE_AGAIN = '{"error":{"code":400,"err_code":10058,"description":"stream name already in use (the second create)"}}';

    /** A stream create reply, told apart from every other reply by its message count. */
    private const CREATED = '{"config":{"name":"M","mirror":{"name":"O"}},"state":{"messages":7}}';

    protected function tearDown(): void
    {
        $this->releaseOwnedResources();
    }

    /**
     * A JetStream context whose API requests are answered by $replies (JSON API replies) in order.
     *
     * @param list<string> $replies
     * @return array{JetStreamContext, FakeTransport}
     */
    private function contextAnswering(array $replies): array
    {
        $transport = new FakeTransport([self::INFO_2_12, "PONG\r\n"]);
        $this->muxReplies($transport, array_map(
            static fn(string $reply): string => sprintf("MSG _INBOX.a 1 %d\r\n%s\r\n", strlen($reply), $reply),
            $replies,
        ));

        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 1000), $transport));
        $client->connect()->await();

        return [$client->jetStream(), $transport];
    }

    /**
     * Installs a dynamic mux responder (copy of {@see JetStreamContextTest::muxReplies()}): it learns the mux base
     * from the wildcard SUB, and for each request PUB/HPUB under that base pops the next reply frame and re-emits
     * it on the captured reply-to with the mux sid (1).
     *
     * @param list<string> $frames Pre-built MSG/HMSG reply frames; only their subject+sid are rewritten.
     */
    private function muxReplies(FakeTransport $transport, array $frames): void
    {
        $queue = $frames;
        $base = null;

        $transport->onWrite = static function (string $bytes) use (&$queue, &$base): array {
            $head = strtok($bytes, "\r\n");
            if ($head === false) {
                return [];
            }

            if (str_starts_with($head, 'SUB ')) {
                $subject = explode(' ', $head)[1] ?? '';
                if (str_starts_with($subject, '_INBOX.') && str_ends_with($subject, '.*')) {
                    $base = substr($subject, 0, -1);
                }

                return [];
            }

            if ($base === null || (!str_starts_with($head, 'PUB ') && !str_starts_with($head, 'HPUB '))) {
                return [];
            }

            $replyTo = explode(' ', $head)[2] ?? '';
            if (!str_starts_with($replyTo, $base) || $queue === []) {
                return [];
            }

            return [self::rewriteReplyFrame(array_shift($queue), $replyTo)];
        };
    }

    /**
     * Rewrites a pre-built MSG/HMSG reply frame's subject and sid to the request's captured mux reply-to and the
     * mux sid (1), preserving the payload/header bytes verbatim.
     */
    private static function rewriteReplyFrame(string $frame, string $replyTo): string
    {
        $pos = strpos($frame, "\r\n");
        self::assertNotFalse($pos, 'reply frame must have a head line');

        $tokens = explode(' ', substr($frame, 0, $pos));
        $tokens[1] = $replyTo;
        $tokens[2] = '1';

        return implode(' ', $tokens) . substr($frame, $pos);
    }

    /**
     * The subjects of the JetStream API requests written, in write order.
     *
     * @return list<string>
     */
    private static function apiSubjects(FakeTransport $transport): array
    {
        preg_match_all('/^PUB (\$JS\.API\.\S+) /m', implode('', $transport->writes), $matches);

        return $matches[1];
    }

    /**
     * The decoded bodies of the JetStream API requests written, in write order.
     *
     * @return list<array<string,mixed>>
     */
    private static function apiBodies(FakeTransport $transport): array
    {
        $written = implode('', $transport->writes);
        preg_match_all('/PUB \$JS\.API\.\S+ \S+ (\d+)\r\n/', $written, $heads, PREG_OFFSET_CAPTURE | PREG_SET_ORDER);

        $bodies = [];
        foreach ($heads as $head) {
            $payload = substr($written, $head[0][1] + strlen($head[0][0]), (int) $head[1][0]);
            $body = json_decode($payload, true, 16, JSON_THROW_ON_ERROR);
            self::assertIsArray($body);
            /** @var array<string,mixed> $body */
            $bodies[] = $body;
        }

        return $bodies;
    }

    /**
     * $config with its keys sorted, so that two configs are compared without their key order but still strictly.
     *
     * @param array<string,mixed> $config
     * @return array<string,mixed>
     */
    private static function sortedByKey(array $config): array
    {
        ksort($config);

        return $config;
    }

    /**
     * The calls that send a STREAM.CREATE of a stream without subjects, each as a closure taking the JetStream
     * context, with the stream's name.
     *
     * @return iterable<string, array{\Closure(JetStreamContext): Future<StreamInfo>, string}>
     */
    public static function createsWithoutSubjects(): iterable
    {
        yield 'createStream() of a mirror' => [
            static fn(JetStreamContext $js): Future => $js->createStream('M', [], ['mirror' => ['name' => 'O']]),
            'M',
        ];
        yield 'addStream() of a mirror' => [
            static fn(JetStreamContext $js): Future => $js->addStream(StreamConfiguration::create('M')->set('mirror', ['name' => 'O'])),
            'M',
        ];
        yield 'createStream() of a stream that only sources' => [
            static fn(JetStreamContext $js): Future => $js->createStream('AGG', [], ['sources' => [['name' => 'O']]]),
            'AGG',
        ];
    }

    /**
     * U1: a create of a stream without subjects that the server accepts is one STREAM.CREATE, and its body has no
     * `subjects` key.
     *
     * @param \Closure(JetStreamContext): Future<StreamInfo> $create
     */
    #[DataProvider('createsWithoutSubjects')]
    public function testACreateWithoutSubjectsSendsOneCreateWithoutTheKey(\Closure $create, string $stream): void
    {
        [$js, $transport] = $this->contextAnswering([self::CREATED]);

        $create($js)->await();

        self::assertSame(['$JS.API.STREAM.CREATE.' . $stream], self::apiSubjects($transport));
        $bodies = self::apiBodies($transport);
        self::assertArrayNotHasKey('subjects', $bodies[0]);
        self::assertSame($stream, $bodies[0]['name'] ?? null);
    }

    /**
     * U2: a create of a stream without subjects that the server refuses with 10058 is sent once more with
     * `"subjects":[]` and nothing else changed, and the second reply is the result. No STREAM.INFO, no STREAM.UPDATE.
     *
     * @param \Closure(JetStreamContext): Future<StreamInfo> $create
     */
    #[DataProvider('createsWithoutSubjects')]
    public function testACreateWithoutSubjectsRefusedWith10058IsSentOnceMoreWithAnEmptyList(\Closure $create, string $stream): void
    {
        [$js, $transport] = $this->contextAnswering([self::NAME_IN_USE, self::CREATED]);

        $info = $create($js)->await();

        self::assertSame(
            ['$JS.API.STREAM.CREATE.' . $stream, '$JS.API.STREAM.CREATE.' . $stream],
            self::apiSubjects($transport),
        );
        $bodies = self::apiBodies($transport);
        self::assertArrayNotHasKey('subjects', $bodies[0]);
        self::assertSame(self::sortedByKey($bodies[0] + ['subjects' => []]), self::sortedByKey($bodies[1]));
        self::assertSame(json_decode(self::CREATED, true, 16, JSON_THROW_ON_ERROR), $info->raw);
    }

    /**
     * U3: when the second create is refused with 10058 too, its refusal is the answer, after exactly two requests.
     */
    public function testASecond10058IsThrownAfterTwoRequests(): void
    {
        [$js, $transport] = $this->contextAnswering([self::NAME_IN_USE, self::NAME_IN_USE_AGAIN, self::CREATED]);

        try {
            $js->createStream('M', [], ['mirror' => ['name' => 'O']])->await();
            self::fail('Expected a JetStreamException');
        } catch (JetStreamException $e) {
            self::assertSame(JetStreamException::class, $e::class);
            self::assertSame(10058, $e->getErrCode());
            self::assertSame('stream name already in use (the second create)', $e->getMessage());
        }

        self::assertSame(['$JS.API.STREAM.CREATE.M', '$JS.API.STREAM.CREATE.M'], self::apiSubjects($transport));
    }

    /**
     * U4: any refusal of the first create but 10058 is the answer as it is, after one request: the second form is sent
     * only when the stream exists.
     */
    public function testAnotherRefusalOfTheFirstCreateIsThrownAfterOneRequest(): void
    {
        [$js, $transport] = $this->contextAnswering([
            '{"error":{"code":500,"err_code":10052,"description":"subject delete markers forbidden on mirrors"}}',
            self::CREATED,
        ]);

        try {
            $js->createStream('M', [], ['mirror' => ['name' => 'O']])->await();
            self::fail('Expected a JetStreamException');
        } catch (JetStreamException $e) {
            self::assertSame(10052, $e->getErrCode());
        }

        self::assertSame(['$JS.API.STREAM.CREATE.M'], self::apiSubjects($transport));
    }

    /**
     * U5: a create with subjects of its own is one request, whatever the answer: its 10058 is thrown as it is.
     */
    public function testACreateWithSubjectsRefusedWith10058IsOneRequest(): void
    {
        [$js, $transport] = $this->contextAnswering([self::NAME_IN_USE, self::CREATED]);

        try {
            $js->createStream('S', ['s.>'], [])->await();
            self::fail('Expected a JetStreamException');
        } catch (JetStreamException $e) {
            self::assertSame(10058, $e->getErrCode());
        }

        self::assertSame(['$JS.API.STREAM.CREATE.S'], self::apiSubjects($transport));
        self::assertSame(['s.>'], self::apiBodies($transport)[0]['subjects'] ?? null);
    }

    /**
     * Only an empty list takes the two forms: a `subjects` that is not a list (null, set through the builder's escape
     * hatch) is sent as given in one request, and its 10058 is thrown as it is.
     */
    public function testACreateWhoseSubjectsIsNotAnEmptyListIsOneRequestAsGiven(): void
    {
        [$js, $transport] = $this->contextAnswering([self::NAME_IN_USE, self::CREATED]);

        try {
            $js->addStream(StreamConfiguration::create('S')->set('subjects', null))->await();
            self::fail('Expected a JetStreamException');
        } catch (JetStreamException $e) {
            self::assertSame(10058, $e->getErrCode());
        }

        self::assertSame(['$JS.API.STREAM.CREATE.S'], self::apiSubjects($transport));
        $body = self::apiBodies($transport)[0];
        self::assertArrayHasKey('subjects', $body);
        self::assertNull($body['subjects']);
    }

    /**
     * U7: updateStream() leaves an empty `subjects` list out, with no retry.
     */
    public function testUpdateStreamLeavesAnEmptySubjectsListOut(): void
    {
        [$js, $transport] = $this->contextAnswering([self::CREATED]);

        $js->updateStream('M', ['subjects' => [], 'mirror' => ['name' => 'O']])->await();

        self::assertSame(['$JS.API.STREAM.UPDATE.M'], self::apiSubjects($transport));
        self::assertSame(['mirror' => ['name' => 'O'], 'name' => 'M'], self::sortedByKey(self::apiBodies($transport)[0]));
    }

    /**
     * U7: createOrUpdateStream() of an existing mirror stream: both forms of the create are refused with 10058, and the
     * update leg leaves the empty list out.
     */
    public function testCreateOrUpdateStreamsUpdateLegLeavesAnEmptySubjectsListOut(): void
    {
        [$js, $transport] = $this->contextAnswering([self::NAME_IN_USE, self::NAME_IN_USE, self::CREATED]);

        $js->createOrUpdateStream('M', [], ['mirror' => ['name' => 'O']])->await();

        self::assertSame(
            ['$JS.API.STREAM.CREATE.M', '$JS.API.STREAM.CREATE.M', '$JS.API.STREAM.UPDATE.M'],
            self::apiSubjects($transport),
        );
        $bodies = self::apiBodies($transport);
        self::assertArrayNotHasKey('subjects', $bodies[0]);
        self::assertSame([], $bodies[1]['subjects'] ?? null);
        self::assertSame(self::sortedByKey($bodies[0]), self::sortedByKey($bodies[2]));
    }

    /**
     * An update with subjects of its own keeps them.
     */
    public function testUpdateStreamKeepsSubjectsOfItsOwn(): void
    {
        [$js, $transport] = $this->contextAnswering([self::CREATED]);

        $js->updateStream('S', ['subjects' => ['s.>']])->await();

        self::assertSame(['name' => 'S', 'subjects' => ['s.>']], self::sortedByKey(self::apiBodies($transport)[0]));
    }
}
