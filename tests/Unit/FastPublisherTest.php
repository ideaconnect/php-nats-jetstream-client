<?php

declare(strict_types=1);

namespace IDCT\NATS\Tests\Unit;

use IDCT\NATS\Connection\Enum\ConnectionState;
use IDCT\NATS\Connection\Enum\SlowConsumerPolicy;
use IDCT\NATS\Connection\NatsConnection;
use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;
use IDCT\NATS\Exception\ConnectionException;
use IDCT\NATS\Exception\FastBatchException;
use IDCT\NATS\Exception\JetStreamException;
use IDCT\NATS\Exception\ProtocolException;
use IDCT\NATS\Exception\SlowConsumerException;
use IDCT\NATS\Exception\SubscriptionLimitException;
use IDCT\NATS\Exception\TimeoutException;
use IDCT\NATS\Exception\UnsupportedFeatureException;
use IDCT\NATS\JetStream\FastPublisher;
use IDCT\NATS\Tests\Support\DispatchesByHand;
use IDCT\NATS\Tests\Support\FakeTransport;
use IDCT\NATS\Tests\Support\OwnsTestResources;
use IDCT\NATS\Tests\Support\ReconnectingTransport;
use IDCT\NATS\Tests\Support\ScriptedFastIngestServer;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Revolt\EventLoop;

use function Amp\async;
use function Amp\delay;

/**
 * The fast-ingest batch publisher (ADR-50, #12) against a scripted server. The server replies are the ones
 * nats-server 2.14.10 and 2.15.3 sent for the same message sequences, word for word (the batch ids aside).
 */
final class FastPublisherTest extends TestCase
{
    use DispatchesByHand;
    use OwnsTestResources;

    private const INFO_2_14 = 'INFO {"server_id":"S1","server_name":"n1","version":"2.14.10","jetstream":true,"max_payload":1048576,"headers":true,"proto":1}';

    /** The server's answer to a message over the stream's max_msg_size: an error PubAck, a reply without `type`. */
    private const MESSAGE_TOO_BIG = '{"error":{"code":400,"err_code":10054,"description":"message size exceeds maximum allowed"},"stream":"FI","seq":0}';

    /** The server's answer to a message of a batch it does not know (abandoned or dropped). */
    private const UNKNOWN_BATCH = '{"error":{"code":400,"err_code":10208,"description":"batch publish ID unknown"},"stream":"FI","seq":0}';

    /** Reconnect at once (three attempts), for the tests whose connection the server ends with a fatal -ERR. */
    private const RECONNECTING = ['reconnectEnabled' => true, 'maxReconnectAttempts' => 3, 'reconnectDelayMs' => 1, 'reconnectMaxDelayMs' => 1, 'reconnectJitterMs' => 0];

    /** A fatal -ERR, then the new connection's handshake, read as the reconnect it starts reads them. */
    private const STALE_AND_RECONNECT = ["-ERR 'Stale Connection'\r\n", self::INFO_2_14 . "\r\n", "PONG\r\n"];

    /** A fatal -ERR: nats-server closes the connection behind it. */
    private const STALE = "-ERR 'Stale Connection'";

    /** A nonfatal -ERR: nats-server keeps the connection open behind it. */
    private const REPLY_PERMISSION_VIOLATION = "-ERR 'Permissions Violation for Publish with Reply of \"fi.reply\"'";

    protected function tearDown(): void
    {
        $this->releaseOwnedResources();
    }

    /**
     * A connected client on a FakeTransport, with the scripted fast-ingest server attached after the handshake.
     *
     * @param \Closure(array{subject:string,reply:string,flow:int,gap:string,seq:int,op:int,headers:string,payload:string}): list<string> $respond
     * @param array<string,mixed> $options More NatsOptions arguments, by name.
     * @param bool $blockWhenEmpty Whether a read with nothing to read waits like a socket (until its cancellation)
     *        instead of returning at once, so that the length of each wait segment counts.
     * @return array{NatsClient, ScriptedFastIngestServer, FakeTransport}
     */
    private function connect(
        \Closure $respond,
        string $info = self::INFO_2_14,
        string $inboxPrefix = '_INBOX',
        ?\Closure $errorListener = null,
        array $options = [],
        bool $blockWhenEmpty = false,
    ): array {
        $transport = new FakeTransport([$info . "\r\n", "PONG\r\n"], $blockWhenEmpty);
        $client = $this->own(new NatsClient(new NatsOptions(...[
            'inboxPrefix' => $inboxPrefix,
            'requestTimeoutMs' => 2_000,
            'pingIntervalSeconds' => 0,
            'errorListener' => $errorListener,
            ...$options,
        ]), $transport));
        $client->connect()->await();

        return [$client, new ScriptedFastIngestServer($transport, $respond), $transport];
    }

    /**
     * A connected client on a ReconnectingTransport, for a stall that meets an outage: refused dials, a dropped
     * connection, a reconnect. Each session answers the fast-ingest messages it accepts with what $respond returns for
     * their operation and batch sequence: a JSON body, sent on the message's reply subject and the sid of that
     * session's `<inbox>.>` SUB, or a raw `-ERR` line.
     *
     * @param \Closure(int, int, ReconnectingTransport): list<string> $respond
     * @param array<string,mixed> $options More NatsOptions arguments, by name.
     * @return array{NatsClient, ReconnectingTransport}
     */
    private function connectReconnecting(\Closure $respond, array $options = []): array
    {
        $transport = new ReconnectingTransport();
        $transport->responder = static function (string $subject, ?string $replyTo) use ($transport, $respond): array {
            if ($replyTo === null || !str_ends_with($replyTo, '.$FI')) {
                return [];
            }

            $tokens = explode('.', $replyTo);
            $count = count($tokens);
            $frames = [];
            foreach ($respond((int) $tokens[$count - 2], (int) $tokens[$count - 3], $transport) as $reply) {
                $frames[] = str_starts_with($reply, '-ERR ')
                    ? $reply . "\r\n"
                    : ReconnectingTransport::msgFrame($replyTo, self::controlInboxSid($transport), $reply);
            }

            return $frames;
        };
        $client = $this->own(new NatsClient(new NatsOptions(...[
            'requestTimeoutMs' => 2_000,
            'pingIntervalSeconds' => 0,
            'reconnectEnabled' => true,
            'maxReconnectAttempts' => 1_000,
            'reconnectDelayMs' => 5,
            'reconnectMaxDelayMs' => 20,
            'reconnectJitterMs' => 0,
            ...$options,
        ]), $transport));
        $client->connect()->await();

        return [$client, $transport];
    }

    /**
     * The sid of the control inbox's SUB (`<inbox>.>`) on the live session: ReconnectingTransport::sidFor() matches
     * only exact and `.*` subjects.
     */
    private static function controlInboxSid(ReconnectingTransport $transport): int
    {
        $sid = 0;
        foreach ($transport->controlLinesStartingWith('SUB ', $transport->epoch()) as $line) {
            $parts = explode(' ', $line);
            if (str_ends_with($parts[1], '.>')) {
                $sid = (int) $parts[count($parts) - 1];
            }
        }

        return $sid;
    }

    /**
     * The `<seq>.<op>` pairs of the fast-ingest messages the transport's sessions accepted, in order (`n.4` is a ping).
     *
     * @return list<string>
     */
    private static function fastIngestMessages(ReconnectingTransport $transport): array
    {
        $written = [];
        foreach ($transport->controlLinesStartingWith('PUB ') as $line) {
            $parts = explode(' ', $line);
            if (count($parts) === 4 && str_ends_with($parts[2], '.$FI')) {
                $tokens = explode('.', $parts[2]);
                $count = count($tokens);
                $written[] = $tokens[$count - 3] . '.' . $tokens[$count - 2];
            }
        }

        return $written;
    }

    /**
     * The replies at flow 1 when nothing goes wrong: the first message starts the batch, a ping at batch sequence 2 is
     * answered with the ack for 2, and the commit at 3 with its PubAck.
     *
     * @return list<string>
     */
    private static function ackPingsAndCommit(int $op, string $batchId): array
    {
        return match ($op) {
            0 => [self::ack(0, 1)],
            2 => [self::pubAck(3, $batchId, 3)],
            4 => [self::ack(2, 1)],
            default => [],
        };
    }

    /** Refuses dials now and accepts them again after $seconds, from a timer the test owns. */
    private function refuseDialsFor(ReconnectingTransport $transport, float $seconds): void
    {
        $transport->refuseDials();
        $this->resources()->ownCallback(EventLoop::delay($seconds, static function () use ($transport): void {
            $transport->acceptDials();
        }), 'accept dials');
    }

    /**
     * The sids of the subscriptions the client's connection holds.
     *
     * @return list<int>
     */
    private static function subscriptionsOf(NatsClient $client): array
    {
        $connection = (new \ReflectionProperty(NatsClient::class, 'connection'))->getValue($client);
        self::assertInstanceOf(NatsConnection::class, $connection);
        $subscriptions = (new \ReflectionProperty(NatsConnection::class, 'subscriptions'))->getValue($connection);
        self::assertIsArray($subscriptions);

        return array_keys($subscriptions);
    }

    private static function ack(int $seq, int $msgs): string
    {
        return sprintf('{"type":"ack","seq":%d,"msgs":%d}', $seq, $msgs);
    }

    private static function pubAck(int $streamSeq, string $batchId, int $count): string
    {
        return sprintf('{"stream":"FI","seq":%d,"batch":"%s","count":%d}', $streamSeq, $batchId, $count);
    }

    /** Waits for a future-less fiber to get as far as it can (the scripted reads are non-blocking). */
    private static function settle(): void
    {
        delay(0.05);
    }

    /**
     * U1 (case A): a batch of 26 at flow 10. Every reply subject is `<inbox>.10.fail.<seq>.<op>.$FI`, start 0, appends
     * 1, commit 2; one SUB on `<inbox>.>` (an inbox of the batch's own, whose last token is the batch id), its UNSUB
     * after the commit, and the commit's PubAck with the batch id and count.
     */
    public function testABatchOf26AtFlow10UsesItsOwnInboxAndTheReplySubjectsOfTheProtocol(): void
    {
        $batchId = null;
        [$client, $server] = $this->connect(static function (array $m) use (&$batchId): array {
            return match (true) {
                $m['op'] === 0 => [self::ack(0, 10)],
                $m['op'] === 1 && $m['seq'] % 10 === 0 => [self::ack($m['seq'], 10)],
                $m['op'] === 2 => [self::pubAck(26, (string) $batchId, 26)],
                default => [],
            };
        });

        $fast = $client->jetStream()->fastPublisher(flow: 10);
        $batchId = $fast->batchId();
        self::assertMatchesRegularExpression('/^[0-9a-f]{24}$/', $batchId);

        for ($i = 1; $i <= 25; ++$i) {
            $ack = $fast->add('fi.events', 'm-' . $i)->await();
            self::assertSame($i, $ack->batchSequence);
        }

        $pubAck = $fast->commit('fi.events', 'm-26')->await();

        self::assertSame('FI', $pubAck->stream);
        self::assertSame(26, $pubAck->seq);
        self::assertSame($batchId, $pubAck->batchId);
        self::assertSame(26, $pubAck->batchCount);
        self::assertTrue($fast->isClosed());

        $inbox = '_INBOX.' . $batchId;
        self::assertSame(1, $server->subscribes, 'one subscription of its own per batch');
        self::assertSame($inbox . '.>', $server->subscription);
        self::assertSame([(string) $server->sid], $server->unsubscribes, 'the inbox is released once the batch is committed');

        $expected = [$inbox . '.10.fail.1.0.$FI'];
        for ($i = 2; $i <= 25; ++$i) {
            $expected[] = $inbox . '.10.fail.' . $i . '.1.$FI';
        }
        $expected[] = $inbox . '.10.fail.26.2.$FI';
        self::assertSame($expected, array_column($server->messages, 'reply'));
        self::assertSame('m-26', $server->messages[25]['payload']);
        self::assertSame('', $server->messages[0]['headers'], 'nothing travels in headers');
    }

    /**
     * U2: after message 1 nothing is written before the server's first reply (ADR-50: the client MUST wait for it).
     */
    public function testNothingAfterTheFirstMessageIsWrittenBeforeTheFirstAck(): void
    {
        [$client, $server] = $this->connect(static fn(array $m): array => []);
        $fast = $client->jetStream()->fastPublisher(flow: 10);

        $first = $fast->add('fi.events', 'm-1');
        self::settle();
        self::assertSame(['1.0'], $server->sequenceAndOperations());
        self::assertFalse($first->isComplete(), 'the first add() waits for the first reply');

        $server->reply($server->replySubject(1, 0), self::ack(0, 10));
        $ack = $first->await();
        self::assertSame(1, $ack->batchSequence);
        self::assertSame(0, $ack->ackSequence);

        $fast->add('fi.events', 'm-2')->await();
        self::assertSame(['1.0', '2.1'], $server->sequenceAndOperations());
    }

    /**
     * U3: flow 1 with 1 outstanding ack stalls message 2 until the ack for 2 arrives.
     */
    public function testFlowOneWithOneOutstandingAckStallsMessageTwo(): void
    {
        [$client, $server] = $this->connect(static fn(array $m): array => $m['op'] === 0 ? [self::ack(0, 1)] : []);
        $fast = $client->jetStream()->fastPublisher(flow: 1, maxOutstandingAcks: 1);
        $fast->add('fi.events', 'm-1')->await();

        $second = $fast->add('fi.events', 'm-2');
        self::settle();
        self::assertSame(['1.0', '2.1'], $server->sequenceAndOperations(), 'message 2 is sent, then waits');
        self::assertFalse($second->isComplete());

        $server->reply($server->replySubject(1, 0), self::ack(1, 1));
        self::settle();
        self::assertFalse($second->isComplete(), 'the ack for 1 does not cover message 2');

        $server->reply($server->replySubject(2, 1), self::ack(2, 1));
        self::assertSame(2, $second->await()->ackSequence);
    }

    /**
     * U3: flow 100 with 2 outstanding: messages 2 to 199 return without a read (the ack for 100, already on the
     * wire after message 100, is not seen), and message 200 waits for it.
     */
    public function testFlow100WithTwoOutstandingReturnsUpTo199WithoutAReadAndWaitsAt200(): void
    {
        [$client, $server] = $this->connect(static fn(array $m): array => match (true) {
            $m['op'] === 0 => [self::ack(0, 100)],
            $m['seq'] === 100 => [self::ack(100, 100)],
            default => [],
        });
        $fast = $client->jetStream()->fastPublisher();

        for ($i = 1; $i <= 199; ++$i) {
            self::assertSame(0, $fast->add('fi.events', 'm')->await()->ackSequence, 'message ' . $i . ' read nothing');
        }

        $ack = $fast->add('fi.events', 'm')->await();
        self::assertSame(200, $ack->batchSequence);
        self::assertSame(100, $ack->ackSequence, 'message 200 waited for the ack for 100');
    }

    /**
     * U3: message 200 of a flow-100 batch with 2 outstanding acks does not return until the ack for 100 arrives
     * (`<=`, not `<`: Orbit's WaitForAckOnExactBoundary).
     */
    public function testMessage200WaitsUntilTheAckFor100Arrives(): void
    {
        [$client, $server] = $this->connect(static fn(array $m): array => $m['op'] === 0 ? [self::ack(0, 100)] : []);
        $fast = $client->jetStream()->fastPublisher(flow: 100, maxOutstandingAcks: 2);

        for ($i = 1; $i <= 199; ++$i) {
            $fast->add('fi.events', 'm')->await();
        }

        $message200 = $fast->add('fi.events', 'm');
        self::settle();
        self::assertFalse($message200->isComplete(), 'message 200 is at the boundary: it waits');
        self::assertCount(200, $server->messages);

        $server->reply($server->replySubject(100, 1), self::ack(100, 100));
        self::assertSame(100, $message200->await()->ackSequence);
    }

    /**
     * U4 (case H): an ack that lowers `msgs` to 1 makes the next message wait, while every reply subject keeps the
     * flow asked for (`.10.fail.`).
     */
    public function testAnAckThatLowersTheFlowMakesTheNextMessageWaitAndTheReplySubjectKeepsTheAskedFlow(): void
    {
        [$client, $server] = $this->connect(static fn(array $m): array => $m['op'] === 0 ? [self::ack(0, 1)] : []);
        $fast = $client->jetStream()->fastPublisher(flow: 10, maxOutstandingAcks: 2);
        $fast->add('fi.events', 'm-1')->await();

        $second = $fast->add('fi.events', 'm-2');
        self::settle();
        self::assertFalse($second->isComplete(), 'with msgs 1 and 2 outstanding, message 2 waits');

        $server->reply($server->replySubject(1, 0), self::ack(1, 2));
        self::assertSame(1, $second->await()->ackSequence);

        $fast->add('fi.events', 'm-3')->await();
        foreach ($server->messages as $message) {
            self::assertStringContainsString('.10.fail.', $message['reply']);
            self::assertSame(10, $message['flow']);
        }
    }

    /**
     * U5: flow 10 with 2 outstanding and the ack for 20 lost: message 30 waits until the ack for 30 arrives, and
     * that ack alone releases it (an ack covers every earlier one).
     */
    public function testALaterAckCoversALostOne(): void
    {
        [$client, $server] = $this->connect(static fn(array $m): array => match (true) {
            $m['op'] === 0 => [self::ack(0, 10)],
            $m['seq'] === 10 => [self::ack(10, 10)],
            default => [],
        });
        $fast = $client->jetStream()->fastPublisher(flow: 10, maxOutstandingAcks: 2);

        for ($i = 1; $i <= 29; ++$i) {
            $fast->add('fi.events', 'm')->await();
        }

        $message30 = $fast->add('fi.events', 'm');
        self::settle();
        self::assertFalse($message30->isComplete());

        $server->reply($server->replySubject(30, 1), self::ack(30, 10));
        self::assertSame(30, $message30->await()->ackSequence);
    }

    /**
     * U6: with the acks held back, a ping at the highest batch sequence goes out after a third of the ack timeout;
     * its answer releases the stall, and the next message carries the sequence after it (a ping does not advance it).
     * A read with nothing to read waits as on a socket, so the ping goes out only when the wait segment ends.
     */
    public function testAStalledMessagePingsAtTheHighestSequenceWhichThePingDoesNotAdvance(): void
    {
        [$client, $server] = $this->connect(static fn(array $m): array => match ($m['op']) {
            0 => [self::ack(0, 1)],
            4 => [self::ack($m['seq'], 1)],
            1 => $m['seq'] === 3 ? [self::ack(3, 1)] : [],
            default => [],
        }, blockWhenEmpty: true);
        $fast = $client->jetStream()->fastPublisher(flow: 1, maxOutstandingAcks: 1, ackTimeoutMs: 600);
        $fast->add('fi.events', 'm-1')->await();

        $startNs = hrtime(true);
        self::assertSame(2, $fast->add('fi.events', 'm-2')->await()->ackSequence);
        $elapsed = (hrtime(true) - $startNs) / 1e9;
        self::assertGreaterThanOrEqual(0.19, $elapsed, 'the ping goes out after a third of the ack timeout');

        $fast->add('fi.events', 'm-3')->await();

        self::assertSame(['1.0', '2.1', '2.4', '3.1'], $server->sequenceAndOperations());
        self::assertSame('fi.events', $server->messages[2]['subject']);
        self::assertSame('', $server->messages[2]['payload']);
    }

    /**
     * U6: with no ack at all, the stalled add() pings at a third and two thirds of the ack timeout, at the same
     * sequence, and gives up after the ack timeout in all: a TimeoutException with the ack sequence, the publisher
     * closed and its inbox released; a later add() sends nothing. Reads wait as on a socket.
     */
    public function testAStallTimesOutAfterTheAckTimeoutInAll(): void
    {
        [$client, $server] = $this->connect(static fn(array $m): array => $m['op'] === 0 ? [self::ack(0, 1)] : [], blockWhenEmpty: true);
        $fast = $client->jetStream()->fastPublisher(flow: 1, maxOutstandingAcks: 1, ackTimeoutMs: 300);
        $fast->add('fi.events', 'm-1')->await();

        $startNs = hrtime(true);
        try {
            $fast->add('fi.events', 'm-2')->await();
            self::fail('expected a TimeoutException');
        } catch (TimeoutException $e) {
            self::assertStringContainsString('message 2 waited 300 ms for a flow ack; ack sequence 0', $e->getMessage());
        }
        $elapsed = (hrtime(true) - $startNs) / 1e9;
        self::assertGreaterThanOrEqual(0.29, $elapsed);
        self::assertLessThan(1.5, $elapsed);

        self::assertSame(['1.0', '2.1', '2.4', '2.4'], $server->sequenceAndOperations());
        self::assertTrue($fast->isClosed());
        self::assertSame([(string) $server->sid], $server->unsubscribes);

        try {
            $fast->add('fi.events', 'm-3')->await();
            self::fail('expected the closed publisher to refuse');
        } catch (JetStreamException $e) {
            self::assertStringContainsString('is closed', $e->getMessage());
            self::assertInstanceOf(TimeoutException::class, $e->getPrevious());
        }
        self::assertCount(4, $server->messages);
    }

    /**
     * @return iterable<string, array{string, class-string<JetStreamException>, int, int|null, string}>
     */
    public static function firstReplyFailures(): iterable
    {
        yield '10205 batch publish is disabled' => [
            '{"error":{"code":400,"err_code":10205,"description":"batch publish is disabled"},"stream":"NB","seq":0}',
            JetStreamException::class, 400, 10205, 'batch publish is disabled',
        ];
        yield '10206 invalid pattern' => [
            '{"error":{"code":400,"err_code":10206,"description":"batch publish pattern is invalid"},"stream":"FI","seq":0}',
            JetStreamException::class, 400, 10206, 'batch publish pattern is invalid',
        ];
        yield '10207 invalid id' => [
            '{"error":{"code":400,"err_code":10207,"description":"batch publish ID is invalid"},"stream":"FI","seq":0}',
            JetStreamException::class, 400, 10207, 'batch publish ID is invalid',
        ];
        yield '10211 too many inflight' => [
            '{"error":{"code":429,"err_code":10211,"description":"batch publish too many inflight"},"stream":"FI","seq":0}',
            JetStreamException::class, 429, 10211, 'batch publish too many inflight',
        ];
        yield '503 no responders' => [
            'STATUS 503',
            JetStreamException::class, 503, null, 'No JetStream responder for subject fi.events',
        ];
        yield 'another status' => [
            'STATUS 500',
            JetStreamException::class, 500, null, 'the server answered a message to fi.events with status 500',
        ];
        yield 'a plain PubAck from a server that predates fast ingest' => [
            '{"stream":"NB","seq":1}',
            UnsupportedFeatureException::class, 0, null, 'stored the message as a plain publish (stream "NB", seq 1)',
        ];
    }

    /**
     * U7: each way the server refuses to start the batch fails the first add(): nothing more is sent, the inbox is
     * released, and a later add() sends nothing either.
     *
     * @param class-string<JetStreamException> $class
     */
    #[DataProvider('firstReplyFailures')]
    public function testAFirstReplyThatDoesNotStartTheBatchFailsTheFirstAdd(string $reply, string $class, int $code, ?int $errCode, string $message): void
    {
        [$client, $server] = $this->connect(static fn(array $m): array => $m['op'] === 0 ? [$reply] : []);
        $fast = $client->jetStream()->fastPublisher(flow: 10);

        try {
            $fast->add('fi.events', 'm-1')->await();
            self::fail('expected the first add() to fail');
        } catch (JetStreamException $e) {
            self::assertSame($class, $e::class);
            self::assertSame($code, $e->getCode());
            self::assertSame($errCode, $e->getErrCode());
            self::assertStringContainsString($message, $e->getMessage());
            if ($e instanceof UnsupportedFeatureException) {
                self::assertSame('allow_batched', $e->feature);
                self::assertSame('2.14', $e->requiredVersion);
                self::assertSame('2.14.10', $e->serverVersion);
            }
        }

        self::assertTrue($fast->isClosed());
        self::assertSame([(string) $server->sid], $server->unsubscribes);

        $this->expectException(JetStreamException::class);
        try {
            $fast->add('fi.events', 'm-2')->await();
        } finally {
            self::assertSame(['1.0'], $server->sequenceAndOperations());
        }
    }

    /**
     * U8 (case D): in gap mode `fail`, a gap notice and the PubAck that ends the batch at 3 come back on message 5.
     * The add() whose stall reads them throws a FastBatchException with that PubAck (the gap notice its previous),
     * and every later call throws with the same count, sending nothing.
     */
    public function testAGapInFailModeEndsTheBatchWithItsPubAck(): void
    {
        $batchId = '';
        [$client, $server] = $this->connect(static function (array $m) use (&$batchId): array {
            return match ($m['seq']) {
                1 => [self::ack(0, 2)],
                2 => [self::ack(2, 2)],
                5 => ['{"type":"gap","last_seq":4,"seq":5}', self::pubAck(34, $batchId, 3)],
                default => [],
            };
        });
        $fast = $client->jetStream()->fastPublisher(flow: 2, maxOutstandingAcks: 2);
        $batchId = $fast->batchId();

        for ($i = 1; $i <= 5; ++$i) {
            $fast->add('fi.events', 'm-' . $i)->await();
        }

        try {
            $fast->add('fi.events', 'm-6')->await();
            self::fail('expected the batch to have ended');
        } catch (FastBatchException $e) {
            self::assertSame(3, $e->pubAck?->batchCount);
            self::assertSame(34, $e->pubAck->seq);
            $gap = $e->getPrevious();
            self::assertInstanceOf(FastBatchException::class, $gap);
            self::assertSame(5, $gap->batchSequence);
            self::assertStringContainsString('messages 4 to 4 were lost', $gap->getMessage());
        }

        self::assertTrue($fast->isClosed());
        self::assertSame([(string) $server->sid], $server->unsubscribes);
        $written = count($server->messages);

        foreach ([fn() => $fast->add('fi.events', 'm-7')->await(), fn() => $fast->commit('fi.events', 'm-7')->await(), fn() => $fast->close()->await()] as $call) {
            try {
                $call();
                self::fail('expected the ended batch to refuse');
            } catch (FastBatchException $e) {
                self::assertSame(3, $e->pubAck?->batchCount);
            }
        }
        self::assertCount($written, $server->messages, 'nothing is sent after the batch ended');
    }

    /**
     * U8 (case J): in gap mode `fail`, a refused message (an `err` notice, 10071) ends the batch with the PubAck at
     * the message before it; the next add() throws with that count and sends nothing.
     */
    public function testARefusedMessageInFailModeEndsTheBatch(): void
    {
        $batchId = '';
        [$client, $server] = $this->connect(static function (array $m) use (&$batchId): array {
            return match ($m['seq']) {
                1 => [self::ack(0, 1)],
                2 => [
                    '{"type":"err","seq":2,"error":{"code":400,"err_code":10071,"description":"wrong last sequence: 45"}}',
                    self::pubAck(45, $batchId, 1),
                ],
                default => [],
            };
        });
        $fast = $client->jetStream()->fastPublisher(flow: 1, maxOutstandingAcks: 1);
        $batchId = $fast->batchId();
        $fast->add('fi.events', 'm-1')->await();

        try {
            $fast->add('fi.events', 'm-2', ['Nats-Expected-Last-Sequence' => '999999'])->await();
            self::fail('expected the batch to have ended');
        } catch (FastBatchException $e) {
            self::assertSame(1, $e->pubAck?->batchCount);
            $refused = $e->getPrevious();
            self::assertInstanceOf(FastBatchException::class, $refused);
            self::assertSame(10071, $refused->getErrCode());
            self::assertSame(400, $refused->getCode());
            self::assertSame(2, $refused->batchSequence);
        }

        self::assertStringContainsString('Nats-Expected-Last-Sequence:999999', $server->messages[1]['headers']);

        try {
            $fast->add('fi.events', 'm-3')->await();
            self::fail('expected the ended batch to refuse');
        } catch (FastBatchException $e) {
            self::assertSame(1, $e->pubAck?->batchCount);
        }
        self::assertSame(['1.0', '2.1'], $server->sequenceAndOperations());
    }

    /**
     * U9 (case E): in gap mode `ok` a gap notice reaches onError and the batch goes on; the gap notice does not move
     * the ack sequence (the ack for 4 after it does), and the commit returns count 7.
     */
    public function testAGapInOkModeReachesOnErrorAndTheBatchGoesOn(): void
    {
        $batchId = '';
        [$client, $server] = $this->connect(static function (array $m) use (&$batchId): array {
            return match ($m['seq']) {
                1 => [self::ack(0, 2)],
                2 => [self::ack(2, 2)],
                5 => ['{"type":"gap","last_seq":4,"seq":5}', self::ack(4, 2)],
                7 => [self::pubAck(40, $batchId, 7)],
                default => [],
            };
        });
        $notices = [];
        $fast = $client->jetStream()->fastPublisher(flow: 2, maxOutstandingAcks: 2, continueOnGap: true, onError: static function (FastBatchException $notice) use (&$notices): void {
            $notices[] = $notice;
        });
        $batchId = $fast->batchId();

        for ($i = 1; $i <= 5; ++$i) {
            $fast->add('fi.events', 'm-' . $i)->await();
        }
        $sixth = $fast->add('fi.events', 'm-6')->await();
        self::assertSame(4, $sixth->ackSequence, 'a gap notice never moves the ack sequence');

        self::assertCount(1, $notices);
        self::assertSame(5, $notices[0]->batchSequence);
        self::assertNull($notices[0]->pubAck);

        $pubAck = $fast->commit('fi.events', 'm-7')->await();
        self::assertSame(7, $pubAck->batchCount);
        self::assertSame('ok', $server->messages[0]['gap']);
    }

    /**
     * U9 (case K): in gap mode `ok` a refused message reaches onError, and the commit returns count 4 although 3
     * messages were stored: `batchCount` is the commit's batch sequence.
     */
    public function testARefusedMessageInOkModeReachesOnErrorAndTheCommitCountsTheSequence(): void
    {
        $batchId = '';
        [$client] = $this->connect(static function (array $m) use (&$batchId): array {
            return match ($m['seq']) {
                1 => [self::ack(0, 10)],
                2 => ['{"type":"err","seq":2,"error":{"code":400,"err_code":10071,"description":"wrong last sequence: 46"}}'],
                4 => [self::pubAck(48, $batchId, 4)],
                default => [],
            };
        });
        $notices = [];
        $fast = $client->jetStream()->fastPublisher(flow: 10, continueOnGap: true, onError: static function (FastBatchException $notice) use (&$notices): void {
            $notices[] = $notice;
        });
        $batchId = $fast->batchId();

        $fast->add('fi.events', 'm-1')->await();
        $fast->add('fi.events', 'm-2', ['Nats-Expected-Last-Sequence' => '999999'])->await();
        $fast->add('fi.events', 'm-3')->await();
        $pubAck = $fast->commit('fi.events', 'm-4')->await();

        self::assertSame(4, $pubAck->batchCount);
        self::assertSame(48, $pubAck->seq);
        self::assertCount(1, $notices);
        self::assertSame(10071, $notices[0]->getErrCode());
        self::assertSame(2, $notices[0]->batchSequence);
        self::assertStringContainsString('wrong last sequence: 46', $notices[0]->getMessage());
    }

    /**
     * T1 (#330, case K): in gap mode `ok`, an error PubAck (a reply without `type`) answering an appended message, the
     * 10054 of a message over the stream's max_msg_size, is a refused message: onError gets it with the batch sequence
     * of its reply subject (the body's `seq` is 0), then the gap notice the server sends for the next message, and the
     * commit at 7 returns count 7.
     */
    public function testAnErrorPubAckAnsweringAnAppendedMessageInOkModeIsARefusedMessageAndTheBatchCommits(): void
    {
        $batchId = '';
        [$client, $server] = $this->connect(static function (array $m) use (&$batchId): array {
            return match ($m['seq']) {
                1 => [self::ack(0, 10)],
                4 => [self::MESSAGE_TOO_BIG],
                5 => ['{"type":"gap","last_seq":4,"seq":5}'],
                7 => [self::pubAck(6, $batchId, 7)],
                default => [],
            };
        });
        $notices = [];
        $fast = $client->jetStream()->fastPublisher(flow: 10, continueOnGap: true, onError: static function (FastBatchException $notice) use (&$notices): void {
            $notices[] = $notice;
        });
        $batchId = $fast->batchId();

        for ($i = 1; $i <= 6; ++$i) {
            $fast->add('fi.events', 'm-' . $i)->await();
        }
        $pubAck = $fast->commit('fi.events', 'm-7')->await();

        self::assertSame(7, $pubAck->batchCount);
        self::assertTrue($fast->isClosed());
        self::assertSame(['1.0', '2.1', '3.1', '4.1', '5.1', '6.1', '7.2'], $server->sequenceAndOperations());
        self::assertCount(2, $notices);
        self::assertSame(10054, $notices[0]->getErrCode());
        self::assertSame(400, $notices[0]->getCode());
        self::assertSame(4, $notices[0]->batchSequence);
        self::assertNull($notices[0]->pubAck);
        self::assertStringContainsString('message 4 was refused: message size exceeds maximum allowed', $notices[0]->getMessage());
        self::assertSame(5, $notices[1]->batchSequence);
        self::assertNull($notices[1]->getErrCode());
    }

    /**
     * T2 (#330, case J): in gap mode `fail`, the same error PubAck for message 4, read while the commit at 5 waits,
     * ends the batch: the commit throws a FastBatchException with the PubAck count 3 that the server sent after the
     * gap at 5, and the refusal (err_code 10054, batch sequence 4) as its previous.
     */
    public function testAnErrorPubAckAnsweringAnAppendedMessageInFailModeEndsTheBatchWithThePubAckAtTheCommit(): void
    {
        $batchId = '';
        [$client, $server] = $this->connect(static function (array $m) use (&$batchId): array {
            return match ($m['seq']) {
                1 => [self::ack(0, 10)],
                4 => [self::MESSAGE_TOO_BIG],
                5 => ['{"type":"gap","last_seq":4,"seq":5}', self::pubAck(3, $batchId, 3)],
                default => [],
            };
        });
        $fast = $client->jetStream()->fastPublisher(flow: 10);
        $batchId = $fast->batchId();

        for ($i = 1; $i <= 4; ++$i) {
            $fast->add('fi.events', 'm-' . $i)->await();
        }

        try {
            $fast->commit('fi.events', 'm-5')->await();
            self::fail('expected the batch to have ended');
        } catch (FastBatchException $e) {
            self::assertSame(3, $e->pubAck?->batchCount);
            $refused = $e->getPrevious();
            self::assertInstanceOf(FastBatchException::class, $refused);
            self::assertSame(10054, $refused->getErrCode());
            self::assertSame(400, $refused->getCode());
            self::assertSame(4, $refused->batchSequence);
        }

        self::assertTrue($fast->isClosed());
        self::assertSame(['1.0', '2.1', '3.1', '4.1', '5.2'], $server->sequenceAndOperations());
    }

    /**
     * T3 (#330, case L): in gap mode `fail`, an error PubAck read in a stall (flow 1, 1 outstanding ack) ends the
     * batch, and the stall waits for its PubAck: nothing follows the refused message, so the PubAck count 1 comes with
     * the gap notice that answers the first ping, `2.4`. The add() throws with count 1 and the 10054 as its previous.
     */
    public function testAnErrorPubAckReadInAStallInFailModeWaitsForThePubAckItsPingBrings(): void
    {
        $batchId = '';
        [$client, $server] = $this->connect(static function (array $m) use (&$batchId): array {
            return match (true) {
                $m['op'] === 0 => [self::ack(0, 1)],
                $m['op'] === 4 => ['{"type":"gap","last_seq":2,"seq":3}', self::pubAck(1, $batchId, 1)],
                $m['seq'] === 2 => [self::MESSAGE_TOO_BIG],
                default => [],
            };
        }, blockWhenEmpty: true);
        $fast = $client->jetStream()->fastPublisher(flow: 1, maxOutstandingAcks: 1, ackTimeoutMs: 600);
        $batchId = $fast->batchId();
        $fast->add('fi.events', 'm-1')->await();

        try {
            $fast->add('fi.events', 'm-2')->await();
            self::fail('expected the batch to have ended');
        } catch (FastBatchException $e) {
            self::assertSame(1, $e->pubAck?->batchCount);
            $refused = $e->getPrevious();
            self::assertInstanceOf(FastBatchException::class, $refused);
            self::assertSame(10054, $refused->getErrCode());
            self::assertSame(2, $refused->batchSequence);
        }

        self::assertTrue($fast->isClosed());
        self::assertSame(['1.0', '2.1', '2.4'], $server->sequenceAndOperations());
    }

    /**
     * @return iterable<string, array{string, int, int}>
     */
    public static function errorsThatDropTheBatch(): iterable
    {
        yield '10208 batch publish ID unknown' => [self::UNKNOWN_BATCH, 400, 10208];
        yield '10185 JetStream minimum api level required' => [
            '{"error":{"code":412,"err_code":10185,"description":"JetStream minimum api level required"},"stream":"FI","seq":0}',
            412,
            10185,
        ];
    }

    /**
     * T4 (#330, case R): an error PubAck whose err_code says the server has dropped the batch ends it even in gap mode
     * `ok`, answering an appended message: the commit (which the server answers with 10208) throws a
     * JetStreamException with that err_code, the publisher is closed, and onError gets nothing.
     */
    #[DataProvider('errorsThatDropTheBatch')]
    public function testAnErrorThatDropsTheBatchEndsItInOkMode(string $reply, int $code, int $errCode): void
    {
        [$client, $server] = $this->connect(static fn(array $m): array => match ($m['seq']) {
            1 => [self::ack(0, 10)],
            2 => [$reply],
            3 => [self::UNKNOWN_BATCH],
            default => [],
        });
        $notices = [];
        $fast = $client->jetStream()->fastPublisher(flow: 10, continueOnGap: true, onError: static function (FastBatchException $notice) use (&$notices): void {
            $notices[] = $notice;
        });
        $fast->add('fi.events', 'm-1')->await();
        $fast->add('fi.events', 'm-2')->await();

        try {
            $fast->commit('fi.events', 'm-3')->await();
            self::fail('expected the commit to fail');
        } catch (JetStreamException $e) {
            self::assertSame(JetStreamException::class, $e::class);
            self::assertSame($errCode, $e->getErrCode());
            self::assertSame($code, $e->getCode());
        }

        self::assertTrue($fast->isClosed());
        self::assertSame([], $notices);
        self::assertSame(['1.0', '2.1', '3.2'], $server->sequenceAndOperations());
    }

    /**
     * @return iterable<string, array{bool}>
     */
    public static function gapModes(): iterable
    {
        yield 'gap mode fail' => [false];
        yield 'gap mode ok' => [true];
    }

    /**
     * T5 (#330, case O): an error PubAck answering the commit's own message ends the commit at once in both gap modes:
     * it throws err_code 10054, and nothing follows the commit, no ping either.
     */
    #[DataProvider('gapModes')]
    public function testAnErrorPubAckAnsweringTheCommitEndsItAtOnce(bool $continueOnGap): void
    {
        [$client, $server] = $this->connect(static fn(array $m): array => match ($m['op']) {
            0 => [self::ack(0, 10)],
            2 => [self::MESSAGE_TOO_BIG],
            default => [],
        }, blockWhenEmpty: true);
        $fast = $client->jetStream()->fastPublisher(flow: 10, continueOnGap: $continueOnGap, ackTimeoutMs: 600);
        $fast->add('fi.events', 'm-1')->await();

        try {
            $fast->commit('fi.events', 'm-2')->await();
            self::fail('expected the commit to fail');
        } catch (JetStreamException $e) {
            self::assertSame(JetStreamException::class, $e::class);
            self::assertSame(10054, $e->getErrCode());
            self::assertSame(400, $e->getCode());
        }

        self::assertTrue($fast->isClosed());
        self::assertSame(['1.0', '2.2'], $server->sequenceAndOperations());
    }

    /**
     * T6 (#330): in gap mode `ok`, an error PubAck answering a ping (10109, a sealed stream) still ends the stalled
     * add(): it throws err_code 10109, and the publisher is closed.
     */
    public function testAnErrorPubAckAnsweringAPingEndsTheStalledAddInOkMode(): void
    {
        [$client, $server] = $this->connect(static fn(array $m): array => match ($m['op']) {
            0 => [self::ack(0, 1)],
            4 => ['{"error":{"code":400,"err_code":10109,"description":"invalid operation on sealed stream"},"stream":"FI","seq":0}'],
            default => [],
        }, blockWhenEmpty: true);
        $notices = [];
        $fast = $client->jetStream()->fastPublisher(flow: 1, maxOutstandingAcks: 1, continueOnGap: true, ackTimeoutMs: 600, onError: static function (FastBatchException $notice) use (&$notices): void {
            $notices[] = $notice;
        });
        $fast->add('fi.events', 'm-1')->await();

        try {
            $fast->add('fi.events', 'm-2')->await();
            self::fail('expected the add() to fail');
        } catch (JetStreamException $e) {
            self::assertSame(JetStreamException::class, $e::class);
            self::assertSame(10109, $e->getErrCode());
        }

        self::assertTrue($fast->isClosed());
        self::assertSame([], $notices);
        self::assertSame(['1.0', '2.1', '2.4'], $server->sequenceAndOperations());
    }

    /**
     * T7 (#330, case N): in gap mode `ok`, an error PubAck read in a stall is a notice and the stall goes on: the ping
     * `2.4` gets a gap notice and the ack for 2, add() returns ackSequence 2, and the commit at 3 returns count 3.
     * onError gets the 10054, then the gap notice, which has no err_code.
     */
    public function testAnErrorPubAckReadInAStallInOkModeLetsTheStallGoOnToItsAck(): void
    {
        $batchId = '';
        [$client, $server] = $this->connect(static function (array $m) use (&$batchId): array {
            return match (true) {
                $m['op'] === 0 => [self::ack(0, 1)],
                $m['op'] === 4 => ['{"type":"gap","last_seq":2,"seq":3}', self::ack(2, 1)],
                $m['op'] === 2 => [self::pubAck(2, $batchId, 3)],
                $m['seq'] === 2 => [self::MESSAGE_TOO_BIG],
                default => [],
            };
        }, blockWhenEmpty: true);
        $notices = [];
        $fast = $client->jetStream()->fastPublisher(flow: 1, maxOutstandingAcks: 1, continueOnGap: true, ackTimeoutMs: 600, onError: static function (FastBatchException $notice) use (&$notices): void {
            $notices[] = $notice;
        });
        $batchId = $fast->batchId();
        $fast->add('fi.events', 'm-1')->await();

        self::assertSame(2, $fast->add('fi.events', 'm-2')->await()->ackSequence);
        self::assertSame(3, $fast->commit('fi.events', 'm-3')->await()->batchCount);

        self::assertSame(['1.0', '2.1', '2.4', '3.2'], $server->sequenceAndOperations());
        self::assertCount(2, $notices);
        self::assertSame(10054, $notices[0]->getErrCode());
        self::assertSame(2, $notices[0]->batchSequence);
        self::assertNull($notices[1]->getErrCode());
        self::assertSame(3, $notices[1]->batchSequence);
    }

    /**
     * What onError throws does not mask the call's result: it goes to the client's error listener.
     */
    public function testWhatOnErrorThrowsGoesToTheErrorListener(): void
    {
        $batchId = '';
        $reported = [];
        [$client] = $this->connect(static function (array $m) use (&$batchId): array {
            return match ($m['seq']) {
                1 => [self::ack(0, 10)],
                2 => ['{"type":"gap","last_seq":1,"seq":2}'],
                3 => [self::pubAck(3, $batchId, 3)],
                default => [],
            };
        }, errorListener: static function (\Throwable $e) use (&$reported): void {
            $reported[] = $e->getMessage();
        });
        $fast = $client->jetStream()->fastPublisher(continueOnGap: true, onError: static function (): void {
            throw new \RuntimeException('handler failed');
        });
        $batchId = $fast->batchId();

        $fast->add('fi.events', 'm-1')->await();
        $fast->add('fi.events', 'm-2')->await();
        self::assertSame(3, $fast->commit('fi.events', 'm-3')->await()->batchCount);
        self::assertContains('handler failed', $reported);
    }

    /**
     * A status reply to an appended message (no stream captures its subject) is a lost message: a notice, the batch
     * going on.
     */
    public function testANoRespondersStatusOnAnAppendedMessageIsANotice(): void
    {
        $batchId = '';
        [$client] = $this->connect(static function (array $m) use (&$batchId): array {
            return match ($m['seq']) {
                1 => [self::ack(0, 10)],
                2 => ['STATUS 503'],
                3 => [self::pubAck(2, $batchId, 3)],
                default => [],
            };
        });
        $notices = [];
        $fast = $client->jetStream()->fastPublisher(continueOnGap: true, onError: static function (FastBatchException $notice) use (&$notices): void {
            $notices[] = $notice;
        });
        $batchId = $fast->batchId();

        $fast->add('fi.events', 'm-1')->await();
        $fast->add('elsewhere', 'm-2')->await();
        self::assertSame(3, $fast->commit('fi.events', 'm-3')->await()->batchCount);

        self::assertCount(1, $notices);
        self::assertSame(503, $notices[0]->getCode());
        self::assertSame(2, $notices[0]->batchSequence);
    }

    /**
     * U10 (case B): close() writes an empty message with operation 3 to the subject of the batch's first message,
     * and returns the PubAck, count 5 after five adds (an EOB commit stores no message).
     */
    public function testCloseSendsAnEobCommitToTheBatchSubject(): void
    {
        $batchId = '';
        [$client, $server] = $this->connect(static function (array $m) use (&$batchId): array {
            return match ($m['op']) {
                0 => [self::ack(0, 100)],
                3 => [self::pubAck(31, $batchId, 5)],
                default => [],
            };
        });
        $fast = $client->jetStream()->fastPublisher();
        $batchId = $fast->batchId();

        $fast->add('fi.first', 'm-1')->await();
        for ($i = 2; $i <= 5; ++$i) {
            $fast->add('fi.other', 'm-' . $i)->await();
        }
        $pubAck = $fast->close()->await();

        self::assertSame(5, $pubAck->batchCount);
        self::assertSame($batchId, $pubAck->batchId);
        $eob = $server->messages[5];
        self::assertSame('fi.first', $eob['subject']);
        self::assertSame('', $eob['payload']);
        self::assertSame(3, $eob['op']);
        self::assertSame(6, $eob['seq']);
        self::assertStringEndsWith('.100.fail.6.3.$FI', $eob['reply']);
        self::assertTrue($fast->isClosed());
        self::assertSame([(string) $server->sid], $server->unsubscribes);
    }

    /**
     * Case M: a commit with no add() before it is a batch of one, operation 2 at sequence 1.
     */
    public function testACommitWithoutAnAddIsABatchOfOne(): void
    {
        $batchId = '';
        [$client, $server] = $this->connect(static function (array $m) use (&$batchId): array {
            return [self::pubAck(49, $batchId, 1)];
        });
        $fast = $client->jetStream()->fastPublisher();
        $batchId = $fast->batchId();

        self::assertSame(1, $fast->commit('fi.events', 'only')->await()->batchCount);
        self::assertSame(['1.2'], $server->sequenceAndOperations());
        self::assertSame(1, $server->subscribes);
        self::assertSame([(string) $server->sid], $server->unsubscribes);
    }

    /**
     * A commit answered with a plain PubAck (a server that predates fast ingest stored it as a plain publish) fails
     * as unsupported.
     */
    public function testACommitAnsweredWithAPlainPubAckIsUnsupported(): void
    {
        [$client] = $this->connect(static fn(array $m): array => ['{"stream":"NB","seq":1}']);
        $fast = $client->jetStream()->fastPublisher();

        $this->expectException(UnsupportedFeatureException::class);
        $this->expectExceptionMessage('stored the message as a plain publish (stream "NB", seq 1)');
        $fast->commit('fi.events', 'only')->await();
    }

    /**
     * U11 (case Q): an abandoned batch's 10208 surfaces at the next read: a stall here.
     */
    public function testAnUnknownBatchSurfacesAtTheNextStall(): void
    {
        [$client, $server] = $this->connect(static fn(array $m): array => match ($m['seq']) {
            1 => [self::ack(0, 1)],
            2 => ['{"error":{"code":400,"err_code":10208,"description":"batch publish ID unknown"},"stream":"FI","seq":0}'],
            default => [],
        });
        $fast = $client->jetStream()->fastPublisher(flow: 1, maxOutstandingAcks: 1);
        $fast->add('fi.events', 'm-1')->await();

        try {
            $fast->add('fi.events', 'm-2')->await();
            self::fail('expected the 10208 to surface');
        } catch (JetStreamException $e) {
            self::assertSame(10208, $e->getErrCode());
            self::assertSame(400, $e->getCode());
            self::assertSame('batch publish ID unknown', $e->getMessage());
        }
        self::assertTrue($fast->isClosed());
        self::assertSame([(string) $server->sid], $server->unsubscribes);
    }

    /**
     * U11 (case Q): the same at the commit.
     */
    public function testAnUnknownBatchSurfacesAtTheCommit(): void
    {
        [$client] = $this->connect(static fn(array $m): array => match ($m['seq']) {
            1 => [self::ack(0, 10)],
            3 => ['{"error":{"code":400,"err_code":10208,"description":"batch publish ID unknown"},"stream":"FI","seq":0}'],
            default => [],
        });
        $fast = $client->jetStream()->fastPublisher(flow: 10);
        $fast->add('fi.events', 'm-1')->await();
        $fast->add('fi.events', 'm-2')->await();

        try {
            $fast->commit('fi.events', 'm-3')->await();
            self::fail('expected the 10208 to surface');
        } catch (JetStreamException $e) {
            self::assertSame(10208, $e->getErrCode());
        }
        self::assertTrue($fast->isClosed());
    }

    /**
     * U12: the INFO version is never read: INFO says 2.10.29, the server answers as 2.14.10, and the batch is sent and
     * commits (ADR-44: the JetStream API may be answered by another release than the connected server's).
     */
    public function testTheInfoVersionIsNeverChecked(): void
    {
        $batchId = '';
        [$client, $server] = $this->connect(
            static function (array $m) use (&$batchId): array {
                return $m['op'] === 0 ? [self::ack(0, 10)] : ($m['op'] === 2 ? [self::pubAck(2, $batchId, 2)] : []);
            },
            'INFO {"server_id":"S1","server_name":"n1","version":"2.10.29","jetstream":true,"max_payload":1048576,"headers":true,"proto":1}',
        );
        $fast = $client->jetStream()->fastPublisher(flow: 10);
        $batchId = $fast->batchId();

        $fast->add('fi.events', 'm-1')->await();
        self::assertSame(2, $fast->commit('fi.events', 'm-2')->await()->batchCount);
        self::assertSame(['1.0', '2.2'], $server->sequenceAndOperations());
    }

    /**
     * @return iterable<string, array{array<string,mixed>, string}>
     */
    public static function invalidSettings(): iterable
    {
        yield 'flow 0' => [['flow' => 0], 'flow must be between 1 and 65535, 0 given'];
        yield 'flow 65536' => [['flow' => 65536], 'flow must be between 1 and 65535, 65536 given'];
        yield 'maxOutstandingAcks 0' => [['maxOutstandingAcks' => 0], 'maxOutstandingAcks must be between 1 and 3, 0 given'];
        yield 'maxOutstandingAcks 4' => [['maxOutstandingAcks' => 4], 'maxOutstandingAcks must be between 1 and 3, 4 given'];
        yield 'ackTimeoutMs 0' => [['ackTimeoutMs' => 0], 'ackTimeoutMs must be greater than zero, 0 given'];
        yield 'ackTimeoutMs -1' => [['ackTimeoutMs' => -1], 'ackTimeoutMs must be greater than zero, -1 given'];
    }

    /**
     * U13: a setting out of range is refused before anything is written.
     *
     * @param array<string,mixed> $settings
     */
    #[DataProvider('invalidSettings')]
    public function testASettingOutOfRangeIsRefused(array $settings, string $message): void
    {
        [$client, $server, $transport] = $this->connect(static fn(array $m): array => []);
        $writes = count($transport->writes);

        try {
            $client->jetStream()->fastPublisher(...$settings);
            self::fail('expected the setting to be refused');
        } catch (JetStreamException $e) {
            self::assertStringContainsString($message, $e->getMessage());
        }
        self::assertCount($writes, $transport->writes);
        self::assertNull($server->subscription);
    }

    /**
     * The edges of each range are accepted.
     */
    public function testTheEdgesOfEachRangeAreAccepted(): void
    {
        [$client] = $this->connect(static fn(array $m): array => []);
        $js = $client->jetStream();

        foreach ([['flow' => 1], ['flow' => 65535], ['maxOutstandingAcks' => 1], ['maxOutstandingAcks' => 3], ['ackTimeoutMs' => 1]] as $settings) {
            self::assertFalse($js->fastPublisher(...$settings)->isClosed());
        }
    }

    /**
     * @return iterable<string, array{string}>
     */
    public static function atomicBatchHeaders(): iterable
    {
        yield 'Nats-Batch-Id' => ['Nats-Batch-Id'];
        yield 'Nats-Batch-Sequence' => ['Nats-Batch-Sequence'];
        yield 'nats-batch-commit (any case)' => ['nats-batch-commit'];
    }

    /**
     * U13: a message carrying an atomic batch header is refused, by add() and by commit(), before anything is
     * written: fast ingest must not be combined with an atomic batch. Neither refusal leaves the publisher busy: an
     * add() afterwards starts the batch.
     */
    #[DataProvider('atomicBatchHeaders')]
    public function testAnAtomicBatchHeaderIsRefused(string $header): void
    {
        [$client, $server] = $this->connect(static fn(array $m): array => $m['op'] === 0 ? [self::ack(0, 100)] : []);
        $fast = $client->jetStream()->fastPublisher();

        foreach ([fn() => $fast->add('fi.events', 'm', [$header => '1'])->await(), fn() => $fast->commit('fi.events', 'm', [$header => '1'])->await()] as $call) {
            try {
                $call();
                self::fail('expected the header to be refused');
            } catch (JetStreamException $e) {
                self::assertStringContainsString('must not carry the atomic batch header ' . $header, $e->getMessage());
            }
        }
        self::assertSame([], $server->messages);
        self::assertNull($server->subscription);
        self::assertFalse($fast->isClosed());

        self::assertSame(1, $fast->add('fi.events', 'm')->await()->batchSequence);
        self::assertSame(['1.0'], $server->sequenceAndOperations());
    }

    /**
     * U13: close() before any add() is refused, with nothing written, and leaves the publisher usable: the add() and
     * the commit after it make a batch of two.
     */
    public function testCloseBeforeAnyAddIsRefused(): void
    {
        $batchId = '';
        [$client, $server] = $this->connect(static function (array $m) use (&$batchId): array {
            return match ($m['op']) {
                0 => [self::ack(0, 100)],
                2 => [self::pubAck(2, $batchId, 2)],
                default => [],
            };
        });
        $fast = $client->jetStream()->fastPublisher();
        $batchId = $fast->batchId();

        try {
            $fast->close()->await();
            self::fail('expected close() to be refused');
        } catch (JetStreamException $e) {
            self::assertStringContainsString('nothing to close', $e->getMessage());
        }
        self::assertSame([], $server->messages);
        self::assertNull($server->subscription);

        $fast->add('fi.events', 'm-1')->await();
        self::assertSame(2, $fast->commit('fi.events', 'm-2')->await()->batchCount);
        self::assertSame(['1.0', '2.2'], $server->sequenceAndOperations());
    }

    /**
     * U14: a commit with no reply fails after the ack timeout, having pinged at the commit's sequence. Reads wait as
     * on a socket.
     */
    public function testACommitWithNoReplyFailsAfterTheAckTimeout(): void
    {
        [$client, $server] = $this->connect(static fn(array $m): array => $m['op'] === 0 ? [self::ack(0, 10)] : [], blockWhenEmpty: true);
        $fast = $client->jetStream()->fastPublisher(flow: 10, ackTimeoutMs: 300);
        $fast->add('fi.events', 'm-1')->await();

        $startNs = hrtime(true);
        try {
            $fast->commit('fi.events', 'm-2')->await();
            self::fail('expected a TimeoutException');
        } catch (TimeoutException $e) {
            self::assertStringContainsString('no PubAck for the commit at batch sequence 2 within 300 ms', $e->getMessage());
        }
        self::assertGreaterThanOrEqual(0.29, (hrtime(true) - $startNs) / 1e9);

        self::assertSame(['1.0', '2.2', '2.4', '2.4'], $server->sequenceAndOperations());
        self::assertTrue($fast->isClosed());
        self::assertSame([(string) $server->sid], $server->unsubscribes);
    }

    /**
     * No reply to the first message fails the first add() after the ack timeout, without a ping.
     */
    public function testNoReplyToTheFirstMessageFailsAfterTheAckTimeout(): void
    {
        [$client, $server] = $this->connect(static fn(array $m): array => []);
        $fast = $client->jetStream()->fastPublisher(ackTimeoutMs: 200);

        try {
            $fast->add('fi.events', 'm-1')->await();
            self::fail('expected a TimeoutException');
        } catch (TimeoutException $e) {
            self::assertStringContainsString('no reply to its first message within 200 ms', $e->getMessage());
        }
        self::assertSame(['1.0'], $server->sequenceAndOperations());
        self::assertTrue($fast->isClosed());
    }

    /**
     * U15: with `inboxPrefix: 'acc'` the SUB and every reply subject start with `acc.`.
     */
    public function testTheInboxFollowsTheInboxPrefix(): void
    {
        $batchId = '';
        [$client, $server] = $this->connect(static function (array $m) use (&$batchId): array {
            return $m['op'] === 0 ? [self::ack(0, 10)] : ($m['op'] === 2 ? [self::pubAck(2, $batchId, 2)] : []);
        }, inboxPrefix: 'acc');
        $fast = $client->jetStream()->fastPublisher(flow: 10);
        $batchId = $fast->batchId();

        $fast->add('fi.events', 'm-1')->await();
        $fast->commit('fi.events', 'm-2')->await();

        self::assertSame('acc.' . $batchId . '.>', $server->subscription);
        foreach ($server->messages as $message) {
            self::assertStringStartsWith('acc.' . $batchId . '.10.fail.', $message['reply']);
        }
    }

    /**
     * A second call while one is still running fails without sending anything: one fiber per publisher.
     */
    public function testAConcurrentCallIsRefused(): void
    {
        [$client, $server] = $this->connect(static fn(array $m): array => []);
        $fast = $client->jetStream()->fastPublisher(ackTimeoutMs: 500);

        $first = $fast->add('fi.events', 'm-1');
        $second = async(static fn() => $fast->add('fi.events', 'm-2')->await());
        try {
            $second->await();
            self::fail('expected the concurrent add() to be refused');
        } catch (JetStreamException $e) {
            self::assertStringContainsString('not safe for concurrent use', $e->getMessage());
        }
        self::settle();
        self::assertSame(['1.0'], $server->sequenceAndOperations());

        $server->reply($server->replySubject(1, 0), self::ack(0, 10));
        self::assertSame(1, $first->await()->batchSequence);
    }

    /**
     * A control inbox the server rejects fails the first add() at once, the limit with a SubscriptionLimitException
     * and a permissions violation with a ConnectionException quoting it; the publisher is closed.
     *
     * @return iterable<string, array{string, class-string<\Throwable>, string}>
     */
    public static function inboxRejections(): iterable
    {
        yield 'the subscription limit' => [
            'maximum subscriptions exceeded',
            SubscriptionLimitException::class,
            'because the connection is at its subscription limit',
        ];
        yield 'a permissions violation' => [
            'Permissions Violation for Subscription to "{subject}"',
            ConnectionException::class,
            'Permissions Violation for Subscription to',
        ];
    }

    /**
     * @param class-string<\Throwable> $class
     */
    #[DataProvider('inboxRejections')]
    public function testARejectedControlInboxFailsTheFirstAddAtOnce(string $serverError, string $class, string $message): void
    {
        [$client, $server] = $this->connect(static fn(array $m): array => []);
        $server->rejectSubscriptionWith = $serverError;
        $fast = $client->jetStream()->fastPublisher(ackTimeoutMs: 1_500);

        $startNs = hrtime(true);
        try {
            $fast->add('fi.events', 'm-1')->await();
            self::fail('expected the rejected inbox to fail the add()');
        } catch (\Throwable $e) {
            self::assertSame($class, $e::class, $e->getMessage());
            self::assertStringContainsString('Fast batch publish failed', $e->getMessage());
            self::assertStringContainsString($message, $e->getMessage());
        }
        self::assertLessThan(1.0, (hrtime(true) - $startNs) / 1e9, 'it does not wait for the ack timeout');
        self::assertTrue($fast->isClosed());
    }

    /**
     * Control replies the client cannot read (not JSON, or a type it does not know) are notices: the batch goes on.
     * Without an onError the notices are dropped.
     */
    public function testUnreadableControlRepliesAreNotices(): void
    {
        $batchId = '';
        $respond = static function (array $m) use (&$batchId): array {
            return match ($m['seq']) {
                1 => [self::ack(0, 10)],
                2 => ['not json', '{"type":"later","seq":2}'],
                3 => [self::pubAck(3, $batchId, 3)],
                default => [],
            };
        };

        [$client] = $this->connect($respond);
        $notices = [];
        $fast = $client->jetStream()->fastPublisher(onError: static function (FastBatchException $notice) use (&$notices): void {
            $notices[] = $notice->getMessage();
        });
        $batchId = $fast->batchId();
        $fast->add('fi.events', 'm-1')->await();
        $fast->add('fi.events', 'm-2')->await();
        self::assertSame(3, $fast->commit('fi.events', 'm-3')->await()->batchCount);
        self::assertCount(2, $notices);
        self::assertStringContainsString('malformed control reply: not json', $notices[0]);
        self::assertStringContainsString('control reply of unknown type: {"type":"later","seq":2}', $notices[1]);

        $silent = $client->jetStream()->fastPublisher();
        $batchId = $silent->batchId();
        $silent->add('fi.events', 'm-1')->await();
        $silent->add('fi.events', 'm-2')->await();
        self::assertSame(3, $silent->commit('fi.events', 'm-3')->await()->batchCount);
    }

    /**
     * What the server sends after the reply that ended the batch (the 10208 answers to messages sent before the end
     * was read) changes nothing: the batch ended with its PubAck.
     */
    public function testRepliesAfterTheEndAreIgnored(): void
    {
        [$client, $server] = $this->connect(static fn(array $m): array => $m['seq'] === 1 ? [self::ack(0, 1)] : []);
        $fast = $client->jetStream()->fastPublisher(flow: 1, maxOutstandingAcks: 1);
        $fast->add('fi.events', 'm-1')->await();

        $second = $fast->add('fi.events', 'm-2');
        self::settle();
        $server->replyInOneChunk($server->replySubject(2, 1), [
            '{"type":"gap","last_seq":2,"seq":3}',
            self::pubAck(7, $fast->batchId(), 1),
            '{"error":{"code":400,"err_code":10208,"description":"batch publish ID unknown"},"stream":"FI","seq":0}',
        ]);

        try {
            $second->await();
            self::fail('expected the batch to have ended');
        } catch (FastBatchException $e) {
            self::assertSame(1, $e->pubAck?->batchCount);
            self::assertNull($e->getErrCode());
        }
    }

    /**
     * An end that another fiber's read delivered while no call ran fails the next call before it sends anything.
     */
    public function testAnEndReadByAnotherFiberFailsTheNextCallBeforeItSends(): void
    {
        [$client, $server] = $this->connect(static fn(array $m): array => $m['op'] === 0 ? [self::ack(0, 10)] : []);
        $fast = $client->jetStream()->fastPublisher(flow: 10);
        $fast->add('fi.events', 'm-1')->await();

        $server->reply($server->replySubject(1, 0), '{"error":{"code":400,"err_code":10208,"description":"batch publish ID unknown"},"stream":"FI","seq":0}');
        $client->processIncoming()->await();

        try {
            $fast->add('fi.events', 'm-2')->await();
            self::fail('expected the ended batch to refuse');
        } catch (JetStreamException $e) {
            self::assertSame(10208, $e->getErrCode());
        }
        self::assertSame(['1.0'], $server->sequenceAndOperations());
        self::assertTrue($fast->isClosed());
    }

    /**
     * The defaults are Orbit's: flow 100 and 2 outstanding acks; the ack timeout defaults to the request timeout.
     */
    public function testTheDefaults(): void
    {
        self::assertSame(100, FastPublisher::DEFAULT_FLOW);
        self::assertSame(2, FastPublisher::DEFAULT_MAX_OUTSTANDING_ACKS);
        self::assertSame(65535, FastPublisher::MAX_FLOW);
        self::assertSame(3, FastPublisher::MAX_OUTSTANDING_ACKS);

        [$client, $server] = $this->connect(static fn(array $m): array => []);
        $fast = $client->jetStream()->fastPublisher();
        $startNs = hrtime(true);
        try {
            $fast->add('fi.events', 'm-1')->await();
            self::fail('expected a TimeoutException');
        } catch (TimeoutException $e) {
            self::assertStringContainsString('within 2000 ms', $e->getMessage());
        }
        self::assertGreaterThanOrEqual(1.99, (hrtime(true) - $startNs) / 1e9);
        self::assertSame(100, $server->messages[0]['flow']);
        self::assertSame('fail', $server->messages[0]['gap']);
    }

    /**
     * A commit(), a close() and a settle() made while an add() still waits for the first reply fail without sending
     * anything, as a second add() does; the add() then completes, and the commit after it goes out.
     */
    public function testACommitACloseOrASettleWhileAnAddRunsIsRefused(): void
    {
        $batchId = '';
        [$client, $server] = $this->connect(static function (array $m) use (&$batchId): array {
            return $m['op'] === 2 ? [self::pubAck(2, $batchId, 2)] : [];
        });
        $fast = $client->jetStream()->fastPublisher(ackTimeoutMs: 1_000);
        $batchId = $fast->batchId();

        $first = $fast->add('fi.events', 'm-1');
        $calls = [
            'commit()' => static fn() => $fast->commit('fi.events', 'm-2')->await(),
            'close()' => static fn() => $fast->close()->await(),
            'settle()' => static fn() => $fast->settle()->await(),
        ];
        foreach ($calls as $what => $call) {
            try {
                async($call)->await();
                self::fail('expected the concurrent ' . $what . ' to be refused');
            } catch (JetStreamException $e) {
                self::assertStringContainsString('another add(), commit(), close() or settle() is still running', $e->getMessage(), $what);
            }
        }
        self::settle();
        self::assertSame(['1.0'], $server->sequenceAndOperations());

        $server->reply($server->replySubject(1, 0), self::ack(0, 10));
        self::assertSame(1, $first->await()->batchSequence);
        self::assertSame(2, $fast->commit('fi.events', 'm-2')->await()->batchCount);
        self::assertSame(['1.0', '2.2'], $server->sequenceAndOperations());
    }

    /**
     * @return iterable<string, array{bool, string, class-string<\Throwable>, string}>
     */
    public static function unsendableMessages(): iterable
    {
        yield 'a payload over max_payload, refused before it is written' => [
            false, str_repeat('x', 1_048_577), ProtocolException::class, 'Payload size 1048577 exceeds server max_payload of 1048576',
        ];
        yield 'a write that fails, the connection lost (reconnect off)' => [
            true, 'm', ConnectionException::class, 'Reconnect is disabled',
        ];
    }

    /**
     * A first message that cannot be sent fails the first add() with the send's error and closes the publisher: its
     * inbox is released (with an UNSUB while the connection is open), and a later add() fails with "is closed: its
     * first message could not be sent", that error as its previous, without writing anything.
     *
     * @param class-string<\Throwable> $class
     */
    #[DataProvider('unsendableMessages')]
    public function testAFirstMessageThatCannotBeSentClosesThePublisher(bool $writeFails, string $payload, string $class, string $message): void
    {
        [$client, $server, $transport] = $this->connect(static fn(array $m): array => [self::ack(0, 10)], options: ['reconnectEnabled' => false]);
        if ($writeFails) {
            $transport->throwOnWriteContaining = '.1.0.$FI';
        }
        $fast = $client->jetStream()->fastPublisher(flow: 10);

        $failure = null;
        try {
            $fast->add('fi.events', $payload)->await();
            self::fail('expected the first add() to fail');
        } catch (\Throwable $e) {
            self::assertSame($class, $e::class, $e->getMessage());
            self::assertStringContainsString($message, $e->getMessage());
            $failure = $e;
        }

        self::assertTrue($fast->isClosed());
        self::assertSame([], $server->messages, 'the first message was not sent');
        self::assertNotNull($server->sid);
        self::assertNotContains($server->sid, self::subscriptionsOf($client), 'the inbox is released');
        self::assertSame($writeFails ? [] : [(string) $server->sid], $server->unsubscribes, 'an UNSUB goes out on an open connection only');

        $writes = count($transport->writes);
        try {
            $fast->add('fi.events', 'm-2')->await();
            self::fail('expected the closed publisher to refuse');
        } catch (JetStreamException $e) {
            self::assertStringContainsString('is closed: its first message could not be sent', $e->getMessage());
            self::assertSame($failure, $e->getPrevious());
        }
        self::assertCount($writes, $transport->writes, 'a later add() writes nothing');
    }

    /**
     * A commit that cannot be sent fails with the send's error and closes the publisher: its inbox is released, and
     * add(), commit() and close() then fail with "is closed: its commit could not be sent" without writing anything.
     *
     * @param class-string<\Throwable> $class
     */
    #[DataProvider('unsendableMessages')]
    public function testACommitThatCannotBeSentClosesThePublisher(bool $writeFails, string $payload, string $class, string $message): void
    {
        [$client, $server, $transport] = $this->connect(static fn(array $m): array => $m['op'] === 0 ? [self::ack(0, 10)] : [], options: ['reconnectEnabled' => false]);
        $fast = $client->jetStream()->fastPublisher(flow: 10);
        $fast->add('fi.events', 'm-1')->await();
        if ($writeFails) {
            $transport->throwOnWriteContaining = '.2.2.$FI';
        }

        try {
            $fast->commit('fi.events', $payload)->await();
            self::fail('expected the commit to fail');
        } catch (\Throwable $e) {
            self::assertSame($class, $e::class, $e->getMessage());
            self::assertStringContainsString($message, $e->getMessage());
        }

        self::assertTrue($fast->isClosed());
        self::assertSame(['1.0'], $server->sequenceAndOperations(), 'the commit was not sent');
        self::assertNotContains($server->sid, self::subscriptionsOf($client), 'the inbox is released');
        self::assertSame($writeFails ? [] : [(string) $server->sid], $server->unsubscribes);

        $writes = count($transport->writes);
        foreach ([fn() => $fast->add('fi.events', 'm-3')->await(), fn() => $fast->commit('fi.events', 'm-3')->await(), fn() => $fast->close()->await()] as $call) {
            try {
                $call();
                self::fail('expected the closed publisher to refuse');
            } catch (JetStreamException $e) {
                self::assertStringContainsString('is closed: its commit could not be sent', $e->getMessage());
            }
        }
        self::assertCount($writes, $transport->writes, 'nothing is written after the failed commit');
    }

    /**
     * An appended message the client refuses to send (over max_payload) fails its add() and uses no batch sequence:
     * the publisher stays open, the next message goes out at the sequence the refused one would have had, so the
     * server sees no gap, and the commit counts the messages sent.
     */
    public function testAnAppendedMessageThatCannotBeSentUsesNoBatchSequence(): void
    {
        $batchId = '';
        [$client, $server] = $this->connect(static function (array $m) use (&$batchId): array {
            return match ($m['op']) {
                0 => [self::ack(0, 10)],
                2 => [self::pubAck(3, $batchId, 3)],
                default => [],
            };
        });
        $fast = $client->jetStream()->fastPublisher(flow: 10);
        $batchId = $fast->batchId();
        $fast->add('fi.events', 'm-1')->await();

        try {
            $fast->add('fi.events', str_repeat('x', 1_048_577))->await();
            self::fail('expected the oversized message to be refused');
        } catch (ProtocolException $e) {
            self::assertStringContainsString('exceeds server max_payload', $e->getMessage());
        }
        self::assertFalse($fast->isClosed());

        self::assertSame(2, $fast->add('fi.events', 'm-2')->await()->batchSequence);
        self::assertSame(3, $fast->commit('fi.events', 'm-3')->await()->batchCount);
        self::assertSame(['1.0', '2.1', '3.2'], $server->sequenceAndOperations());
    }

    /**
     * A control inbox that cannot be subscribed for another reason than a rejection (here: the client is not
     * connected yet) fails add() and commit() with the subscribe's ConnectionException, nothing written, and leaves
     * the publisher open: once the client is connected, an add() subscribes the inbox and starts the batch.
     */
    public function testAControlInboxThatCannotBeSubscribedLeavesThePublisherOpen(): void
    {
        $transport = new FakeTransport([self::INFO_2_14 . "\r\n", "PONG\r\n"]);
        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 2_000, pingIntervalSeconds: 0), $transport));
        $fast = $client->jetStream()->fastPublisher(flow: 10);
        $batchId = $fast->batchId();

        foreach (['add()' => fn() => $fast->add('fi.events', 'm-1')->await(), 'commit()' => fn() => $fast->commit('fi.events', 'm-1')->await()] as $what => $call) {
            try {
                $call();
                self::fail('expected ' . $what . ' to fail');
            } catch (ConnectionException $e) {
                self::assertSame(ConnectionException::class, $e::class, $what);
                self::assertSame('Connection is not open', $e->getMessage(), $what);
            }
        }
        self::assertFalse($fast->isClosed());
        self::assertSame([], $transport->writes);

        $client->connect()->await();
        $server = new ScriptedFastIngestServer($transport, static function (array $m) use ($batchId): array {
            return match ($m['op']) {
                0 => [self::ack(0, 10)],
                2 => [self::pubAck(2, $batchId, 2)],
                default => [],
            };
        });
        self::assertSame(1, $fast->add('fi.events', 'm-1')->await()->batchSequence);
        self::assertSame(2, $fast->commit('fi.events', 'm-2')->await()->batchCount);
        self::assertSame(['1.0', '2.2'], $server->sequenceAndOperations());
        self::assertSame(1, $server->subscribes);
    }

    /**
     * A read that fails in a stall because the server ends the connection with a fatal -ERR does not end the stalled
     * add(): the client reconnects at once, the control inbox is subscribed again on the new connection, and the ping
     * after the reconnect gets the ack the old connection lost. The add() returns with ackSequence 2, the publisher
     * open, and the commit counts 3.
     */
    public function testAFatalErrInAStallWaitsOnAcrossTheReconnectForTheAck(): void
    {
        $batchId = '';
        [$client, $server, $transport] = $this->connect(static function (array $m) use (&$batchId): array {
            return match ($m['op']) {
                0 => [self::ack(0, 1)],
                2 => [self::pubAck(3, $batchId, 3)],
                4 => [self::ack(2, 1)],
                default => [],
            };
        }, options: self::RECONNECTING);
        $fast = $client->jetStream()->fastPublisher(flow: 1, maxOutstandingAcks: 1, ackTimeoutMs: 600);
        $batchId = $fast->batchId();
        $fast->add('fi.events', 'm-1')->await();
        $transport->enqueueOnWriteContaining['.2.1.$FI'] = self::STALE_AND_RECONNECT;

        $second = $fast->add('fi.events', 'm-2')->await();

        self::assertSame(2, $second->batchSequence);
        self::assertSame(2, $second->ackSequence);
        self::assertFalse($fast->isClosed());
        self::assertSame(2, $server->subscribes, 'the reconnect subscribed the control inbox again');
        self::assertSame([], $server->unsubscribes);
        self::assertSame(3, $fast->commit('fi.events', 'm-3')->await()->batchCount);
        self::assertSame(['1.0', '2.1', '2.4', '3.2'], $server->sequenceAndOperations());
    }

    /**
     * A fatal -ERR in a stall whose reconnect outlasts one wait (dials refused for 0.3 s; a wait is a third of the
     * 600 ms ack timeout) but not the ack timeout: the add() waits on, and returns with ackSequence 2 once a ping
     * after the reconnect has its ack. The publisher stays open, and the commit counts 3.
     */
    public function testAFatalErrInAStallWaitsOnWhileTheReconnectOutlastsOneWait(): void
    {
        $batchId = '';
        [$client, $transport] = $this->connectReconnecting(function (int $op, int $seq, ReconnectingTransport $transport) use (&$batchId): array {
            if ($op === 1 && $seq === 2) {
                $this->refuseDialsFor($transport, 0.3);

                return [self::STALE];
            }

            return self::ackPingsAndCommit($op, $batchId);
        });
        $fast = $client->jetStream()->fastPublisher(flow: 1, maxOutstandingAcks: 1, ackTimeoutMs: 600);
        $batchId = $fast->batchId();
        $fast->add('fi.events', 'm-1')->await();

        $start = hrtime(true);
        $second = $fast->add('fi.events', 'm-2')->await();
        $elapsed = (hrtime(true) - $start) / 1e9;

        self::assertSame(2, $second->ackSequence);
        self::assertGreaterThan(0.25, $elapsed, 'the add() waited for the reconnect');
        self::assertSame(1, $transport->epoch(), 'one reconnect');
        self::assertFalse($fast->isClosed());
        self::assertSame(3, $fast->commit('fi.events', 'm-3')->await()->batchCount);
        $written = self::fastIngestMessages($transport);
        self::assertSame(['1.0', '2.1'], array_slice($written, 0, 2));
        self::assertContains('2.4', $written);
        self::assertSame('3.2', $written[count($written) - 1]);
    }

    /**
     * With `waitForReconnect: false`, a read fails at once while the client reconnects. A fatal -ERR in a stall then
     * still does not end the add(): it sits out each wait instead of reading again at once, which lets the reconnect
     * run, and returns with ackSequence 2 once the ping after the reconnect has its ack. The commit counts 3.
     */
    public function testWithWaitForReconnectOffAFatalErrInAStallWaitsOnUntilTheClientHasReconnected(): void
    {
        $batchId = '';
        [$client, $transport] = $this->connectReconnecting(static function (int $op, int $seq) use (&$batchId): array {
            return $op === 1 && $seq === 2 ? [self::STALE] : self::ackPingsAndCommit($op, $batchId);
        }, ['waitForReconnect' => false]);
        $fast = $client->jetStream()->fastPublisher(flow: 1, maxOutstandingAcks: 1, ackTimeoutMs: 600);
        $batchId = $fast->batchId();
        $fast->add('fi.events', 'm-1')->await();

        $second = $fast->add('fi.events', 'm-2')->await();

        self::assertSame(2, $second->ackSequence);
        self::assertSame(1, $transport->epoch(), 'one reconnect');
        self::assertFalse($fast->isClosed());
        self::assertSame(3, $fast->commit('fi.events', 'm-3')->await()->batchCount);
    }

    /**
     * A fatal -ERR in a stall whose reconnect gives up (two attempts, every dial refused): the add() fails with the
     * server's error once the client is closed for good, and the publisher is closed. add(), commit() and close()
     * then fail with "is closed: its connection closed while it waited for the server", that error as their previous,
     * writing nothing.
     */
    public function testAReconnectThatGivesUpInAStallClosesThePublisher(): void
    {
        [$client, $transport] = $this->connectReconnecting(static function (int $op, int $seq, ReconnectingTransport $transport): array {
            if ($op === 1 && $seq === 2) {
                $transport->refuseDials();

                return [self::STALE];
            }

            return $op === 0 ? [self::ack(0, 1)] : [];
        }, ['maxReconnectAttempts' => 2]);
        $fast = $client->jetStream()->fastPublisher(flow: 1, maxOutstandingAcks: 1, ackTimeoutMs: 600);
        $fast->add('fi.events', 'm-1')->await();

        $failure = null;
        try {
            $fast->add('fi.events', 'm-2')->await();
            self::fail('expected the add() to fail');
        } catch (ConnectionException $e) {
            self::assertSame("Server sent error frame: 'Stale Connection'", $e->getMessage());
            $failure = $e;
        }

        self::assertSame(ConnectionState::Closed, $client->state());
        self::assertTrue($fast->isClosed());
        $written = self::fastIngestMessages($transport);
        self::assertSame(['1.0', '2.1'], $written);
        foreach ([fn() => $fast->add('fi.events', 'm-3')->await(), fn() => $fast->commit('fi.events', 'm-3')->await(), fn() => $fast->close()->await()] as $call) {
            try {
                $call();
                self::fail('expected the closed publisher to refuse');
            } catch (JetStreamException $e) {
                self::assertStringContainsString('is closed: its connection closed while it waited for the server', $e->getMessage());
                self::assertSame($failure, $e->getPrevious());
            }
        }
        self::assertSame($written, self::fastIngestMessages($transport));
    }

    /**
     * With `waitForReconnect: false`, a fatal -ERR in a stall whose reconnect gives up (two attempts, every dial
     * refused) while the add() sits out the wait segment: the ping at the end of the segment cannot be sent and is
     * skipped, and the read after it finds the client closed for good, which closes the publisher with that read's
     * error.
     */
    public function testAClientClosedForGoodWhileAStallSitsOutItsWaitClosesThePublisher(): void
    {
        [$client, $transport] = $this->connectReconnecting(static function (int $op, int $seq, ReconnectingTransport $transport): array {
            if ($op === 1 && $seq === 2) {
                $transport->refuseDials();

                return [self::STALE];
            }

            return $op === 0 ? [self::ack(0, 1)] : [];
        }, ['waitForReconnect' => false, 'maxReconnectAttempts' => 2]);
        $fast = $client->jetStream()->fastPublisher(flow: 1, maxOutstandingAcks: 1, ackTimeoutMs: 600);
        $fast->add('fi.events', 'm-1')->await();

        $failure = null;
        try {
            $fast->add('fi.events', 'm-2')->await();
            self::fail('expected the add() to fail');
        } catch (ConnectionException $e) {
            $failure = $e;
        }

        self::assertSame(ConnectionState::Closed, $client->state());
        self::assertTrue($fast->isClosed());
        self::assertSame(['1.0', '2.1'], self::fastIngestMessages($transport), 'the ping was never written');
        try {
            $fast->add('fi.events', 'm-3')->await();
            self::fail('expected the closed publisher to refuse');
        } catch (JetStreamException $e) {
            self::assertStringContainsString('is closed: its connection closed while it waited for the server', $e->getMessage());
            self::assertSame($failure, $e->getPrevious());
        }
    }

    /**
     * With `slowConsumerPolicy: Error` and `slowConsumerErrorsFailOperations: true`, another subscription's overflow
     * read in a stall (the second of two reads for a queue of one that nobody polls) fails the stalled add() on the same
     * open connection, as before #322: the SlowConsumerException
     * is thrown and the batch stays open with the call's message in it, so the commit counts 3.
     */
    public function testAnOverflowThatTheOptionsMakeFailOperationsFailsAStalledAddWithItsMessageInTheBatch(): void
    {
        $batchId = '';
        [$client, $server, $transport] = $this->connect(static function (array $m) use (&$batchId): array {
            return match ($m['op']) {
                0 => [self::ack(0, 1)],
                2 => [self::pubAck(3, $batchId, 3)],
                default => [],
            };
        }, options: [
            'maxPendingMessagesPerSubscription' => 1,
            'slowConsumerPolicy' => SlowConsumerPolicy::Error,
            'slowConsumerErrorsFailOperations' => true,
        ]);
        $queue = $client->subscribeQueue('backlog')->await();
        $fast = $client->jetStream()->fastPublisher(flow: 1, maxOutstandingAcks: 1, ackTimeoutMs: 600);
        $batchId = $fast->batchId();
        $fast->add('fi.events', 'm-1')->await();
        $transport->enqueueOnWriteContaining['.2.1.$FI'] = [
            sprintf("MSG backlog %d 2\r\nb1\r\n", $queue->sid),
            sprintf("MSG backlog %d 2\r\nb2\r\n", $queue->sid),
        ];

        try {
            $fast->add('fi.events', 'm-2')->await();
            self::fail('expected the overflow to fail the add()');
        } catch (SlowConsumerException $e) {
            self::assertSame($queue->sid, $e->sid);
        }

        self::assertFalse($fast->isClosed());
        self::assertSame(3, $fast->commit('fi.events', 'm-3')->await()->batchCount);
        self::assertSame(['1.0', '2.1', '3.2'], $server->sequenceAndOperations());
    }

    /**
     * A nonfatal -ERR (a permissions violation for the reply subject, which the server sends keeping the connection
     * open) read in a stall goes to the error listener and does not end the add(): it returns with ackSequence 2 once
     * the ping has its ack, with no reconnect, and the commit counts 3.
     */
    public function testANonfatalErrInAStallGoesToTheErrorListenerAndTheStallGoesOn(): void
    {
        $batchId = '';
        $reported = [];
        [$client, $transport] = $this->connectReconnecting(static function (int $op, int $seq) use (&$batchId): array {
            return $op === 1 && $seq === 2 ? [self::REPLY_PERMISSION_VIOLATION] : self::ackPingsAndCommit($op, $batchId);
        }, ['errorListener' => static function (\Throwable $e) use (&$reported): void {
            $reported[] = $e->getMessage();
        }]);
        $fast = $client->jetStream()->fastPublisher(flow: 1, maxOutstandingAcks: 1, ackTimeoutMs: 600);
        $batchId = $fast->batchId();
        $fast->add('fi.events', 'm-1')->await();

        $second = $fast->add('fi.events', 'm-2')->await();

        self::assertSame(2, $second->ackSequence);
        self::assertSame(["Server sent error frame: 'Permissions Violation for Publish with Reply of \"fi.reply\"'"], $reported);
        self::assertSame(0, $transport->epoch(), 'no reconnect');
        self::assertFalse($fast->isClosed());
        self::assertSame(3, $fast->commit('fi.events', 'm-3')->await()->batchCount);
        self::assertSame(['1.0', '2.1', '2.4', '3.2'], self::fastIngestMessages($transport));
    }

    /**
     * Without a reconnect buffer (`reconnectBufferSize: 0`), a connection dropped in a stall, with dials refused for
     * 0.3 s: the ping at 0.2 s cannot be sent while the client reconnects and is skipped, the next one goes out on the
     * new connection and has its ack, and the add() returns with ackSequence 2. The commit counts 3.
     */
    public function testWithoutAReconnectBufferAStallSkipsThePingItCannotSendAndWaitsOn(): void
    {
        $batchId = '';
        [$client, $transport] = $this->connectReconnecting(function (int $op, int $seq, ReconnectingTransport $transport) use (&$batchId): array {
            if ($op === 1 && $seq === 2) {
                $this->refuseDialsFor($transport, 0.3);
                EventLoop::defer(static function () use ($transport): void {
                    $transport->dropConnection();
                });

                return [];
            }

            return self::ackPingsAndCommit($op, $batchId);
        }, ['reconnectBufferSize' => 0]);
        $fast = $client->jetStream()->fastPublisher(flow: 1, maxOutstandingAcks: 1, ackTimeoutMs: 600);
        $batchId = $fast->batchId();
        $fast->add('fi.events', 'm-1')->await();

        $second = $fast->add('fi.events', 'm-2')->await();

        self::assertSame(2, $second->ackSequence);
        self::assertSame(1, $transport->epoch(), 'one reconnect');
        self::assertFalse($fast->isClosed());
        self::assertSame(3, $fast->commit('fi.events', 'm-3')->await()->batchCount);
        self::assertSame(['1.0', '2.1', '2.4', '3.2'], self::fastIngestMessages($transport), 'the skipped ping was never written');
    }

    /**
     * A fatal -ERR in a stall whose reconnect outlasts the ack timeout (every dial refused): the add() ends at the ack
     * timeout with a TimeoutException, and the publisher is closed; the next add() fails with "is closed: it timed out
     * waiting for the server". In 2.39.0 the add() threw the -ERR after one wait and left the batch open.
     */
    public function testAReconnectThatOutlastsTheAckTimeoutEndsTheStalledAddWithATimeout(): void
    {
        [$client, $transport] = $this->connectReconnecting(static function (int $op, int $seq, ReconnectingTransport $transport): array {
            if ($op === 1 && $seq === 2) {
                $transport->refuseDials();

                return [self::STALE];
            }

            return $op === 0 ? [self::ack(0, 1)] : [];
        });
        $fast = $client->jetStream()->fastPublisher(flow: 1, maxOutstandingAcks: 1, ackTimeoutMs: 600);
        $fast->add('fi.events', 'm-1')->await();

        $start = hrtime(true);
        try {
            $fast->add('fi.events', 'm-2')->await();
            self::fail('expected the add() to time out');
        } catch (TimeoutException $e) {
            self::assertStringContainsString('message 2 waited 600 ms for a flow ack; ack sequence 0', $e->getMessage());
        }
        $elapsed = (hrtime(true) - $start) / 1e9;

        self::assertGreaterThanOrEqual(0.59, $elapsed);
        self::assertLessThan(1.5, $elapsed);
        self::assertSame(ConnectionState::Connecting, $client->state(), 'still reconnecting');
        self::assertTrue($fast->isClosed());
        try {
            $fast->add('fi.events', 'm-3')->await();
            self::fail('expected the closed publisher to refuse');
        } catch (JetStreamException $e) {
            self::assertStringContainsString('is closed: it timed out waiting for the server', $e->getMessage());
            self::assertInstanceOf(TimeoutException::class, $e->getPrevious());
        }
    }

    /**
     * A commit whose ping cannot be sent (`reconnectBufferSize: 0`, the connection dropped while the commit waits for
     * its PubAck, dials refused) fails with that error and closes the publisher, as a failed read there does: the
     * PubAck may have been lost with the connection. A later close() fails with "is closed: a ping could not be sent
     * while it waited for the server", that error as its previous, writing nothing.
     */
    public function testACommitWhosePingCannotBeSentClosesThePublisher(): void
    {
        [$client, $transport] = $this->connectReconnecting(static function (int $op, int $seq, ReconnectingTransport $transport): array {
            if ($op === 2) {
                $transport->refuseDials();
                EventLoop::defer(static function () use ($transport): void {
                    $transport->dropConnection();
                });

                return [];
            }

            return $op === 0 ? [self::ack(0, 10)] : [];
        }, ['reconnectBufferSize' => 0]);
        $fast = $client->jetStream()->fastPublisher(flow: 10, ackTimeoutMs: 600);
        $fast->add('fi.events', 'm-1')->await();

        $failure = null;
        try {
            $fast->commit('fi.events', 'm-2')->await();
            self::fail('expected the commit to fail');
        } catch (ConnectionException $e) {
            self::assertSame('Connection is not open', $e->getMessage());
            $failure = $e;
        }

        self::assertTrue($fast->isClosed());
        try {
            $fast->close()->await();
            self::fail('expected the closed publisher to refuse');
        } catch (JetStreamException $e) {
            self::assertStringContainsString('is closed: a ping could not be sent while it waited for the server', $e->getMessage());
            self::assertSame($failure, $e->getPrevious());
        }
        self::assertSame(['1.0', '2.2'], self::fastIngestMessages($transport));
    }

    /**
     * @return iterable<string, array{bool}>
     */
    public static function startOrCommit(): iterable
    {
        yield 'the first add()' => [false];
        yield 'the commit' => [true];
    }

    /**
     * A read that fails while the first add() waits for the server's first reply, or the commit for its PubAck (a
     * fatal -ERR, and the client reconnects), fails that call with the server's error and closes the publisher: the
     * reply may have been lost with the connection, so nothing more is sent. The inbox is released on the new
     * connection, and every later call fails with "is closed: a read failed while it waited for the server", that
     * error as its previous, without writing.
     */
    #[DataProvider('startOrCommit')]
    public function testAReadThatFailsWhileTheStartOrTheCommitWaitsClosesThePublisher(bool $commit): void
    {
        [$client, $server, $transport] = $this->connect(
            static fn(array $m): array => $commit && $m['op'] === 0 ? [self::ack(0, 10)] : [],
            options: self::RECONNECTING,
        );
        $fast = $client->jetStream()->fastPublisher(flow: 10, ackTimeoutMs: 1_000);
        if ($commit) {
            $fast->add('fi.events', 'm-1')->await();
        }
        $transport->enqueueOnWriteContaining[$commit ? '.2.2.$FI' : '.1.0.$FI'] = self::STALE_AND_RECONNECT;

        $failure = null;
        try {
            $commit ? $fast->commit('fi.events', 'm-2')->await() : $fast->add('fi.events', 'm-1')->await();
            self::fail('expected the read to fail the call');
        } catch (ConnectionException $e) {
            self::assertSame("Server sent error frame: 'Stale Connection'", $e->getMessage());
            $failure = $e;
        }

        self::assertTrue($fast->isClosed());
        self::assertSame(2, $server->subscribes);
        self::assertSame([(string) $server->sid], $server->unsubscribes, 'the inbox is released on the new connection');
        $written = $server->sequenceAndOperations();
        self::assertSame($commit ? ['1.0', '2.2'] : ['1.0'], $written);

        foreach ([fn() => $fast->add('fi.events', 'm-3')->await(), fn() => $fast->commit('fi.events', 'm-3')->await(), fn() => $fast->close()->await()] as $call) {
            try {
                $call();
                self::fail('expected the closed publisher to refuse');
            } catch (JetStreamException $e) {
                self::assertStringContainsString('is closed: a read failed while it waited for the server', $e->getMessage());
                self::assertSame($failure, $e->getPrevious());
            }
        }
        self::assertSame($written, $server->sequenceAndOperations(), 'nothing is sent after the failed read');
    }

    /**
     * Gap mode `fail`: a gap notice for message 2 comes without its PubAck, and while the add() waits for the PubAck,
     * the server ends the connection with a fatal -ERR at the ping (the client reconnects). The wait goes on across
     * the reconnect, reading on at once on the new connection: the same add() reads the PubAck the server sent after
     * the ping and throws the FastBatchException with count 1 and the gap notice as its previous, well before the end
     * of that wait segment, and the publisher is closed.
     */
    public function testAReadThatFailsWhileAnEndingBatchWaitsForItsPubAckWaitsOnAcrossTheReconnect(): void
    {
        $batchId = '';
        [$client, $server, $transport] = $this->connect(static function (array $m) use (&$batchId): array {
            return match (true) {
                $m['op'] === 0 => [self::ack(0, 1)],
                $m['op'] === 4 => [self::pubAck(1, $batchId, 1)],
                $m['seq'] === 2 => ['{"type":"gap","last_seq":2,"seq":3}'],
                default => [],
            };
        }, options: self::RECONNECTING);
        $fast = $client->jetStream()->fastPublisher(flow: 1, maxOutstandingAcks: 1, ackTimeoutMs: 1_500);
        $batchId = $fast->batchId();
        $fast->add('fi.events', 'm-1')->await();
        $transport->enqueueOnWriteContaining['.2.4.$FI'] = self::STALE_AND_RECONNECT;

        $start = hrtime(true);
        try {
            $fast->add('fi.events', 'm-2')->await();
            self::fail('expected the batch to have ended');
        } catch (FastBatchException $e) {
            self::assertSame(1, $e->pubAck?->batchCount);
            self::assertInstanceOf(FastBatchException::class, $e->getPrevious());
            self::assertSame(3, $e->getPrevious()->batchSequence);
        }
        $elapsed = (hrtime(true) - $start) / 1e9;

        // The ping goes out at 0.5 s; sitting out the segment after the reconnect would end the add() at 1 s.
        self::assertLessThan(0.9, $elapsed, 'the PubAck is read on the new connection at once');
        self::assertTrue($fast->isClosed());
        self::assertSame(['1.0', '2.1', '2.4'], $server->sequenceAndOperations());
    }

    /**
     * In gap mode `fail`, the notices queued before the batch ends reach onError from the call that throws the end:
     * a 503 for message 2 (a subject no stream captures) is read with the gap notice for 3 and the PubAck count 1
     * while the commit waits; the commit throws the FastBatchException (count 1, the gap notice as its previous), and
     * onError has the 503 by then.
     */
    public function testTheNoticesQueuedWhenTheBatchEndsReachOnError(): void
    {
        $batchId = '';
        [$client] = $this->connect(static function (array $m) use (&$batchId): array {
            return match ($m['seq']) {
                1 => [self::ack(0, 10)],
                2 => ['STATUS 503'],
                3 => ['{"type":"gap","last_seq":2,"seq":3}', self::pubAck(5, $batchId, 1)],
                default => [],
            };
        });
        $notices = [];
        $fast = $client->jetStream()->fastPublisher(flow: 10, onError: static function (FastBatchException $notice) use (&$notices): void {
            $notices[] = $notice;
        });
        $batchId = $fast->batchId();

        $fast->add('fi.events', 'm-1')->await();
        $fast->add('elsewhere', 'm-2')->await();
        $fast->add('fi.events', 'm-3')->await();
        self::assertCount(0, $notices, 'nothing was read yet');

        try {
            $fast->commit('fi.events', 'm-4')->await();
            self::fail('expected the batch to have ended');
        } catch (FastBatchException $e) {
            self::assertSame(1, $e->pubAck?->batchCount);
            self::assertInstanceOf(FastBatchException::class, $e->getPrevious());
            self::assertSame(3, $e->getPrevious()->batchSequence);
            self::assertCount(1, $notices, 'the 503 reached onError before the commit threw');
        }
        self::assertSame(503, $notices[0]->getCode());
        self::assertSame(2, $notices[0]->batchSequence);
    }

    /**
     * A 503 answering the commit (a commit to a subject no stream captures) ends the batch with the no-responders
     * JetStreamException naming the commit's subject, not the first message's; the publisher is closed and its
     * inbox released.
     */
    public function testANoRespondersStatusAnsweringTheCommitNamesTheCommitsSubject(): void
    {
        [$client, $server] = $this->connect(static fn(array $m): array => match ($m['op']) {
            0 => [self::ack(0, 10)],
            2 => ['STATUS 503'],
            default => [],
        });
        $fast = $client->jetStream()->fastPublisher(flow: 10);
        $fast->add('fi.events', 'm-1')->await();

        try {
            $fast->commit('elsewhere', 'm-2')->await();
            self::fail('expected the commit to fail');
        } catch (JetStreamException $e) {
            self::assertSame(JetStreamException::class, $e::class);
            self::assertSame(503, $e->getCode());
            self::assertStringContainsString('No JetStream responder for subject elsewhere', $e->getMessage());
            self::assertStringNotContainsString('fi.events', $e->getMessage());
            self::assertSame('No responders for subject elsewhere', $e->getPrevious()?->getMessage());
        }
        self::assertTrue($fast->isClosed());
        self::assertSame([(string) $server->sid], $server->unsubscribes);
    }

    /**
     * The control inbox is exempt from the slow-consumer bound: with a pending bound of one message per subscription,
     * a gap notice still queued when the next read brings the PubAck reaches the publisher as well, and the batch ends
     * with the PubAck and the gap notice as its previous.
     */
    public function testTheControlInboxIsExemptFromTheSlowConsumerBound(): void
    {
        [$client, $server] = $this->connect(
            static fn(array $m): array => $m['op'] === 0 ? [self::ack(0, 1)] : [],
            options: ['maxPendingMessagesPerSubscription' => 1],
        );
        $fast = $client->jetStream()->fastPublisher(flow: 1, maxOutstandingAcks: 1);
        $fast->add('fi.events', 'm-1')->await();

        $second = $fast->add('fi.events', 'm-2');
        self::settle();
        self::queueByHand(
            $client,
            $server->frame($server->replySubject(2, 1), '{"type":"gap","last_seq":2,"seq":3}'),
            $server->frame($server->replySubject(2, 1), self::pubAck(7, $fast->batchId(), 1)),
        );

        try {
            $second->await();
            self::fail('expected the batch to have ended');
        } catch (FastBatchException $e) {
            self::assertSame(1, $e->pubAck?->batchCount);
            self::assertInstanceOf(FastBatchException::class, $e->getPrevious(), 'the gap notice was not dropped');
            self::assertSame(3, $e->getPrevious()->batchSequence);
        }
    }

    /**
     * The ack sequence is the highest one read: an ack with a lower sequence read after a newer one (a ping's answer
     * crossing a flow ack) does not lower it.
     */
    public function testAnAckWithALowerSequenceDoesNotLowerTheAckSequence(): void
    {
        [$client, $server] = $this->connect(static fn(array $m): array => $m['op'] === 0 ? [self::ack(0, 10)] : []);
        $fast = $client->jetStream()->fastPublisher(flow: 10, maxOutstandingAcks: 1);
        for ($i = 1; $i <= 9; ++$i) {
            $fast->add('fi.events', 'm-' . $i)->await();
        }

        $tenth = $fast->add('fi.events', 'm-10');
        self::settle();
        self::assertFalse($tenth->isComplete(), 'message 10 waits for the ack for 10');
        $server->replyInOneChunk($server->replySubject(10, 1), [self::ack(10, 10), self::ack(5, 10)]);

        self::assertSame(10, $tenth->await()->ackSequence);
    }

    /**
     * A batch whose add() of message 2 timed out in its stall (flow 1, 1 outstanding ack): message 1 to `fi.first` and
     * started, message 2 to `fi.other` never acked, the publisher closed and its inbox released. Every message but the
     * first is answered with what $respond returns; reads do not wait like a socket, so that a reply pushed while
     * settle() waits is read at once.
     *
     * @param \Closure(array{subject:string,reply:string,flow:int,gap:string,seq:int,op:int,headers:string,payload:string}): list<string> $respond
     * @param string $batchId Set to the batch id, for $respond's PubAcks.
     * @param (\Closure(FastBatchException): void)|null $onError
     * @param array<string,mixed> $options More NatsOptions arguments, by name.
     * @return array{NatsClient, ScriptedFastIngestServer, FakeTransport, FastPublisher}
     */
    private function timedOutStall(\Closure $respond, string &$batchId, int $ackTimeoutMs = 300, bool $continueOnGap = false, ?\Closure $onError = null, array $options = []): array
    {
        [$client, $server, $transport] = $this->connect(static fn(array $m): array => $m['op'] === 0 ? [self::ack(0, 1)] : $respond($m), options: $options);
        $fast = $client->jetStream()->fastPublisher(flow: 1, maxOutstandingAcks: 1, continueOnGap: $continueOnGap, ackTimeoutMs: $ackTimeoutMs, onError: $onError);
        $batchId = $fast->batchId();
        $fast->add('fi.first', 'm-1')->await();

        try {
            $fast->add('fi.other', 'm-2')->await();
            self::fail('expected the stall to time out');
        } catch (TimeoutException $e) {
            self::assertStringContainsString('message 2 waited', $e->getMessage());
        }
        self::assertTrue($fast->isClosed());
        self::assertSame([(string) $server->sid], $server->unsubscribes, 'the timeout released the inbox');

        return [$client, $server, $transport, $fast];
    }

    /**
     * The `<seq>.<op>` pairs written, without the pings (`n.4`), whose number depends on the timing of the stall.
     *
     * @return list<string>
     */
    private static function withoutPings(ScriptedFastIngestServer $server): array
    {
        return array_values(array_filter($server->sequenceAndOperations(), static fn(string $written): bool => !str_ends_with($written, '.4')));
    }

    /**
     * T1 (#326, case B): settle() after a stall that timed out subscribes the control inbox again with a new sid,
     * sends the EOB commit `3.3` to the first message's subject with an empty payload, and returns the PubAck count 2
     * with no failure; both sids get an UNSUB, and the publisher is closed.
     */
    public function testSettleAfterAStallThatTimedOutSendsAnEobOnANewSubscriptionAndReturnsThePubAck(): void
    {
        $batchId = '';
        [, $server, , $fast] = $this->timedOutStall(static function (array $m) use (&$batchId): array {
            return $m['op'] === 3 ? [self::pubAck(2, $batchId, 2)] : [];
        }, $batchId);
        $firstSid = $server->sid;

        $end = $fast->settle()->await();

        self::assertFalse($end->nothingSent());
        self::assertSame(2, $end->pubAck?->batchCount);
        self::assertSame($batchId, $end->pubAck->batchId);
        self::assertNull($end->failure);

        self::assertSame(['1.0', '2.1', '3.3'], self::withoutPings($server));
        $eob = $server->messages[count($server->messages) - 1];
        self::assertSame('fi.first', $eob['subject']);
        self::assertSame('', $eob['payload']);
        self::assertSame(3, $eob['op']);
        self::assertSame(2, $server->subscribes);
        self::assertNotSame($firstSid, $server->sid, 'the second SUB has a new sid');
        self::assertSame([(string) $firstSid, (string) $server->sid], $server->unsubscribes, 'both sids are released');
        self::assertTrue($fast->isClosed());

        $written = count($server->messages);
        foreach ([fn() => $fast->add('fi.first', 'm-4')->await(), fn() => $fast->commit('fi.first', 'm-4')->await(), fn() => $fast->close()->await()] as $call) {
            try {
                $call();
                self::fail('expected the settled publisher to refuse');
            } catch (JetStreamException $e) {
                self::assertStringContainsString('is closed: it was committed', $e->getMessage());
            }
        }
        self::assertCount($written, $server->messages, 'nothing is sent after settle()');
    }

    /**
     * T2 (#326, case D): settle() on a fresh publisher says that nothing was sent, writes nothing at all (no SUB
     * either), and closes the publisher.
     */
    public function testSettleOfAFreshPublisherSaysNothingWasSentAndWritesNothing(): void
    {
        [$client, $server, $transport] = $this->connect(static fn(array $m): array => []);
        $fast = $client->jetStream()->fastPublisher();
        $writes = count($transport->writes);

        $end = $fast->settle()->await();

        self::assertTrue($end->nothingSent());
        self::assertNull($end->pubAck);
        self::assertNull($end->failure);
        self::assertCount($writes, $transport->writes, 'nothing is written');
        self::assertNull($server->subscription);
        self::assertTrue($fast->isClosed());
    }

    /**
     * T3 (#326, case C): settle() after a first add() that timed out sends the EOB commit at 2 (the server sees `1.0`
     * and `2.3`), and returns the PubAck count 1 with no failure.
     */
    public function testSettleAfterAStartThatTimedOutSendsTheEobAt2(): void
    {
        $batchId = '';
        [$client, $server] = $this->connect(static function (array $m) use (&$batchId): array {
            return $m['op'] === 3 ? [self::pubAck(1, $batchId, 1)] : [];
        });
        $fast = $client->jetStream()->fastPublisher(ackTimeoutMs: 200);
        $batchId = $fast->batchId();
        try {
            $fast->add('fi.events', 'm-1')->await();
            self::fail('expected the start to time out');
        } catch (TimeoutException) {
            // The publisher is closed, without the server's word.
        }

        $end = $fast->settle()->await();

        self::assertSame(['1.0', '2.3'], $server->sequenceAndOperations());
        self::assertSame(1, $end->pubAck?->batchCount);
        self::assertNull($end->failure);
    }

    /**
     * T4 (#326, case E): settle() after a commit returns the commit's PubAck with no failure and writes nothing; a
     * second settle() returns the same.
     */
    public function testSettleOfACommittedBatchReturnsTheCommitsPubAckAndWritesNothing(): void
    {
        $batchId = '';
        [$client, , $transport] = $this->connect(static function (array $m) use (&$batchId): array {
            return match ($m['op']) {
                0 => [self::ack(0, 10)],
                2 => [self::pubAck(12, $batchId, 2)],
                default => [],
            };
        });
        $fast = $client->jetStream()->fastPublisher(flow: 10);
        $batchId = $fast->batchId();
        $fast->add('fi.events', 'm-1')->await();
        $fast->commit('fi.events', 'm-2')->await();
        $writes = count($transport->writes);

        foreach ([$fast->settle()->await(), $fast->settle()->await()] as $end) {
            self::assertFalse($end->nothingSent());
            self::assertSame(2, $end->pubAck?->batchCount);
            self::assertSame(12, $end->pubAck->seq);
            self::assertNull($end->failure);
        }
        self::assertCount($writes, $transport->writes, 'nothing is written');
    }

    /**
     * T5 (#326): settle() after a commit answered with 10208 returns that error as the failure (a JetStreamException
     * with err_code 10208), no PubAck, and writes nothing.
     */
    public function testSettleAfterACommitAnsweredWith10208ReturnsTheErrorAndWritesNothing(): void
    {
        [$client, , $transport] = $this->connect(static fn(array $m): array => match ($m['op']) {
            0 => [self::ack(0, 10)],
            2 => [self::UNKNOWN_BATCH],
            default => [],
        });
        $fast = $client->jetStream()->fastPublisher(flow: 10);
        $fast->add('fi.events', 'm-1')->await();
        try {
            $fast->commit('fi.events', 'm-2')->await();
            self::fail('expected the commit to fail');
        } catch (JetStreamException $e) {
            self::assertSame(10208, $e->getErrCode());
        }
        $writes = count($transport->writes);

        $end = $fast->settle()->await();

        self::assertFalse($end->nothingSent());
        self::assertNull($end->pubAck);
        self::assertInstanceOf(JetStreamException::class, $end->failure);
        self::assertSame(JetStreamException::class, $end->failure::class);
        self::assertSame(10208, $end->failure->getErrCode());
        self::assertSame(400, $end->failure->getCode());
        self::assertCount($writes, $transport->writes, 'nothing is written');
    }

    /**
     * T6 and T10 (#326): an EOB commit that gets no answer fails settle() with a TimeoutException after the ack
     * timeout, and its inbox is released; settle() may be called again, and then sends a new EOB commit at the next
     * batch sequence, `4.3`, and returns the PubAck that answers it.
     */
    public function testSettleWithoutAnAnswerTimesOutAndASecondSettleSendsTheNextEob(): void
    {
        $batchId = '';
        [$client, $server, , $fast] = $this->timedOutStall(static fn(array $m): array => [], $batchId);
        $written = count($server->messages);

        try {
            $fast->settle()->await();
            self::fail('expected a TimeoutException');
        } catch (TimeoutException $e) {
            self::assertStringContainsString('no reply to the EOB commit at batch sequence 3 within 300 ms', $e->getMessage());
        }
        self::assertSame(['3.3'], array_slice($server->sequenceAndOperations(), $written), 'the EOB commit, and no ping');
        self::assertSame(2, $server->subscribes);
        self::assertSame((string) $server->sid, $server->unsubscribes[1] ?? null, 'the inbox is released');
        self::assertNotContains($server->sid, self::subscriptionsOf($client));

        $server->respondWith(static fn(array $m): array => $m['op'] === 3 ? [self::pubAck(2, $batchId, 3)] : []);
        $end = $fast->settle()->await();

        self::assertSame(['1.0', '2.1', '3.3', '4.3'], self::withoutPings($server));
        self::assertSame(3, $end->pubAck?->batchCount);
        self::assertNull($end->failure);
        self::assertSame(3, $server->subscribes);
    }

    /**
     * T7 (#326): a flow ack answers the EOB commit first and the PubAck follows 50 ms later: the flow ack does not end
     * the wait, and settle() returns the PubAck.
     */
    public function testAFlowAckDoesNotEndTheWaitOfSettle(): void
    {
        $batchId = '';
        [, $server, , $fast] = $this->timedOutStall(static fn(array $m): array => $m['op'] === 3 ? [self::ack(2, 1)] : [], $batchId, 600);

        $settling = $fast->settle();
        self::settle();
        self::assertFalse($settling->isComplete(), 'the flow ack does not end the wait');
        $server->reply($server->replySubject(3, 3), self::pubAck(2, $batchId, 2));
        $end = $settling->await();

        self::assertSame(['1.0', '2.1', '3.3'], self::withoutPings($server));
        self::assertSame(2, $end->pubAck?->batchCount);
        self::assertNull($end->failure);
    }

    /**
     * T8 (#326, case I): settle() on a disconnected client fails with the subscribe's ConnectionException and writes
     * nothing.
     */
    public function testSettleOnADisconnectedClientFailsWithTheSubscribesErrorAndWritesNothing(): void
    {
        $batchId = '';
        [$client, , $transport, $fast] = $this->timedOutStall(static fn(array $m): array => [], $batchId);
        $client->disconnect()->await();
        $writes = count($transport->writes);

        try {
            $fast->settle()->await();
            self::fail('expected a ConnectionException');
        } catch (ConnectionException $e) {
            self::assertSame(ConnectionException::class, $e::class);
            self::assertSame('Connection is not open', $e->getMessage());
        }
        self::assertCount($writes, $transport->writes, 'nothing is written');
    }

    /**
     * (#326) A read that fails while settle() waits (the server ends the connection with a fatal -ERR at the EOB
     * commit `3.3`, and the client reconnects) fails settle() with the read's error, as the commit's wait does, and
     * the inbox is released on the new connection. A second settle() then sends `4.3` on the new connection and
     * returns the PubAck that answers it.
     */
    public function testAReadThatFailsWhileSettleWaitsFailsItWithTheReadsError(): void
    {
        $batchId = '';
        [, $server, $transport, $fast] = $this->timedOutStall(static fn(array $m): array => [], $batchId, options: self::RECONNECTING);
        $transport->enqueueOnWriteContaining['.3.3.$FI'] = self::STALE_AND_RECONNECT;

        try {
            $fast->settle()->await();
            self::fail('expected the read to fail settle()');
        } catch (ConnectionException $e) {
            self::assertSame("Server sent error frame: 'Stale Connection'", $e->getMessage());
        }
        self::assertSame(3, $server->subscribes, 'the SUB of settle(), and the one the reconnect replayed');
        self::assertSame((string) $server->sid, $server->unsubscribes[1] ?? null, 'the inbox is released on the new connection');

        $server->respondWith(static fn(array $m): array => $m['op'] === 3 ? [self::pubAck(2, $batchId, 3)] : []);
        $end = $fast->settle()->await();

        self::assertSame(['1.0', '2.1', '3.3', '4.3'], self::withoutPings($server));
        self::assertSame(3, $end->pubAck?->batchCount);
        self::assertNull($end->failure);
    }

    /**
     * T9 (#326): the EOB commit is answered with a gap, and the PubAck count 1 follows 50 ms later: the gap does not
     * end the wait, and settle() returns the PubAck with a FastBatchException carrying it, the gap as its previous.
     */
    public function testAGapAnsweringTheEobOfSettleWaitsForItsPubAck(): void
    {
        $batchId = '';
        [, $server, , $fast] = $this->timedOutStall(static fn(array $m): array => $m['op'] === 3 ? ['{"type":"gap","last_seq":2,"seq":3}'] : [], $batchId, 600);

        $settling = $fast->settle();
        self::settle();
        self::assertFalse($settling->isComplete(), 'the gap does not end the wait');
        $server->reply($server->replySubject(3, 3), self::pubAck(1, $batchId, 1));
        $end = $settling->await();

        self::assertSame(['1.0', '2.1', '3.3'], self::withoutPings($server));
        self::assertFalse($end->nothingSent());
        self::assertSame(1, $end->pubAck?->batchCount);
        self::assertInstanceOf(FastBatchException::class, $end->failure);
        self::assertSame(1, $end->failure->pubAck?->batchCount);
        $gap = $end->failure->getPrevious();
        self::assertInstanceOf(FastBatchException::class, $gap);
        self::assertSame(3, $gap->batchSequence);

        try {
            $fast->add('fi.first', 'm-4')->await();
            self::fail('expected the settled publisher to refuse');
        } catch (FastBatchException $e) {
            self::assertStringContainsString('is closed: the server ended it', $e->getMessage());
            self::assertSame(1, $e->pubAck?->batchCount);
        }
    }

    /**
     * T11 (#326): a first add() or a lone commit() that failed at the control inbox's subscribe (the client not
     * connected yet) sent nothing: settle() says so and writes nothing at all.
     */
    #[DataProvider('startOrCommit')]
    public function testSettleAfterTheSubscribeOfTheFirstCallFailedSaysNothingWasSent(bool $commit): void
    {
        $transport = new FakeTransport([self::INFO_2_14 . "\r\n", "PONG\r\n"]);
        $client = $this->own(new NatsClient(new NatsOptions(requestTimeoutMs: 2_000, pingIntervalSeconds: 0), $transport));
        $fast = $client->jetStream()->fastPublisher(flow: 10);
        try {
            $commit ? $fast->commit('fi.events', 'm-1')->await() : $fast->add('fi.events', 'm-1')->await();
            self::fail('expected the subscribe to fail');
        } catch (ConnectionException $e) {
            self::assertSame('Connection is not open', $e->getMessage());
        }

        $end = $fast->settle()->await();

        self::assertTrue($end->nothingSent());
        self::assertSame([], $transport->writes);
    }

    /**
     * T12 (#326): a first message over max_payload was never written, at batch sequence 1: settle() sends the EOB
     * commit at 2, the only message the server sees, and returns the 10208 that answers it as the failure.
     */
    public function testSettleAfterAFirstMessageThatWasNeverSentSendsTheEobAt2(): void
    {
        [$client, $server] = $this->connect(static fn(array $m): array => $m['op'] === 3 ? [self::UNKNOWN_BATCH] : []);
        $fast = $client->jetStream()->fastPublisher(flow: 10);
        try {
            $fast->add('fi.events', str_repeat('x', 1_048_577))->await();
            self::fail('expected the first message to be refused');
        } catch (ProtocolException) {
            // Not written; the publisher is closed at batch sequence 1.
        }

        $end = $fast->settle()->await();

        self::assertSame(['2.3'], $server->sequenceAndOperations());
        self::assertSame('fi.events', $server->messages[0]['subject']);
        self::assertNull($end->pubAck);
        self::assertSame(10208, $end->failure?->getErrCode());
    }

    /**
     * T13 (#326): a commit answered with a gap and the PubAck count 1 throws; settle() then returns that PubAck and
     * the same FastBatchException, and writes nothing.
     */
    public function testSettleAfterACommitEndedByAGapReturnsThePubAckAndTheExceptionAndWritesNothing(): void
    {
        $batchId = '';
        [$client, $server, $transport] = $this->connect(static function (array $m) use (&$batchId): array {
            return match ($m['op']) {
                0 => [self::ack(0, 10)],
                2 => ['{"type":"gap","last_seq":2,"seq":3}', self::pubAck(1, $batchId, 1)],
                default => [],
            };
        });
        $fast = $client->jetStream()->fastPublisher(flow: 10);
        $batchId = $fast->batchId();
        $fast->add('fi.events', 'm-1')->await();
        $fast->add('fi.events', 'm-2')->await();
        $thrown = null;
        try {
            $fast->commit('fi.events', 'm-3')->await();
            self::fail('expected the batch to have ended');
        } catch (FastBatchException $e) {
            $thrown = $e;
        }
        $writes = count($transport->writes);

        $end = $fast->settle()->await();

        self::assertSame(1, $end->pubAck?->batchCount);
        self::assertInstanceOf(FastBatchException::class, $end->failure);
        self::assertSame($thrown->getMessage(), $end->failure->getMessage());
        self::assertSame(1, $end->failure->pubAck?->batchCount);
        self::assertInstanceOf(FastBatchException::class, $end->failure->getPrevious());
        self::assertSame(3, $end->failure->getPrevious()->batchSequence);
        self::assertCount($writes, $transport->writes, 'nothing is written');
        self::assertSame(['1.0', '2.1', '3.2'], $server->sequenceAndOperations());
    }

    /**
     * T14 (#326): settle() after a stall that timed out, while three replies arrive 50 ms apart: an error PubAck
     * (10054) on message 2's reply subject, a gap on the EOB commit's, and the PubAck count 1 on the EOB commit's.
     * Neither the refusal nor the gap ends the wait: settle() returns the PubAck with a FastBatchException whose
     * previous is the refusal (err_code 10054, batch sequence 2).
     */
    public function testARefusalAndAGapReadWhileSettleWaitsDoNotEndItsWait(): void
    {
        $batchId = '';
        [, $server, , $fast] = $this->timedOutStall(static fn(array $m): array => [], $batchId, 600);

        $settling = $fast->settle();
        self::settle();
        $server->reply($server->replySubject(2, 1), self::MESSAGE_TOO_BIG);
        self::settle();
        $server->reply($server->replySubject(3, 3), '{"type":"gap","last_seq":2,"seq":3}');
        self::settle();
        self::assertFalse($settling->isComplete(), 'neither the refusal nor the gap ends the wait');
        $server->reply($server->replySubject(3, 3), self::pubAck(1, $batchId, 1));
        $end = $settling->await();

        self::assertSame(['1.0', '2.1', '3.3'], self::withoutPings($server));
        self::assertFalse($end->nothingSent());
        self::assertSame(1, $end->pubAck?->batchCount);
        self::assertInstanceOf(FastBatchException::class, $end->failure);
        $refused = $end->failure->getPrevious();
        self::assertInstanceOf(FastBatchException::class, $refused);
        self::assertSame(10054, $refused->getErrCode());
        self::assertSame(2, $refused->batchSequence);
    }

    /**
     * (#326, case M) settle() on an open batch where nothing failed ends it as close() does, on the subscription it
     * has: the EOB commit `4.3` after three adds, no second SUB, the PubAck count 3 with no failure, the inbox released
     * and the publisher closed. A second settle() returns the same and writes nothing.
     */
    public function testSettleOfAnOpenBatchEndsItWithAnEobOnItsOwnSubscription(): void
    {
        $batchId = '';
        [$client, $server, $transport] = $this->connect(static function (array $m) use (&$batchId): array {
            return match ($m['op']) {
                0 => [self::ack(0, 10)],
                3 => [self::pubAck(3, $batchId, 3)],
                default => [],
            };
        });
        $fast = $client->jetStream()->fastPublisher(flow: 10);
        $batchId = $fast->batchId();
        for ($i = 1; $i <= 3; ++$i) {
            $fast->add('fi.events', 'm-' . $i)->await();
        }

        $end = $fast->settle()->await();

        self::assertSame(3, $end->pubAck?->batchCount);
        self::assertNull($end->failure);
        self::assertSame(['1.0', '2.1', '3.1', '4.3'], $server->sequenceAndOperations());
        self::assertSame(1, $server->subscribes);
        self::assertSame([(string) $server->sid], $server->unsubscribes);
        self::assertTrue($fast->isClosed());

        $writes = count($transport->writes);
        self::assertSame(3, $fast->settle()->await()->pubAck?->batchCount);
        self::assertCount($writes, $transport->writes);
    }

    /**
     * (#326) The answer to an earlier EOB commit comes late, while a second settle() waits for its own: the PubAck
     * count 2 on `3.3` counts every message sent for the EOB commit it answers, so it ends the second settle() with no
     * failure.
     */
    public function testALateAnswerToAnEarlierEobCommitCountsForTheEobItAnswers(): void
    {
        $batchId = '';
        [, $server, , $fast] = $this->timedOutStall(static fn(array $m): array => [], $batchId);
        try {
            $fast->settle()->await();
            self::fail('expected a TimeoutException');
        } catch (TimeoutException) {
            // The first EOB commit, 3.3, got no answer in time.
        }

        $settling = $fast->settle();
        self::settle();
        $server->reply($server->replySubject(3, 3), self::pubAck(2, $batchId, 2));
        $end = $settling->await();

        self::assertSame(['1.0', '2.1', '3.3', '4.3'], self::withoutPings($server));
        self::assertSame(2, $end->pubAck?->batchCount);
        self::assertNull($end->failure);
    }

    /**
     * (#326) A first add() answered with a plain PubAck (a server before 2.14 stored it as a plain publish): settle()
     * returns that PubAck with the UnsupportedFeatureException, and writes nothing.
     */
    public function testSettleAfterAPlainPubAckReturnsItWithTheUnsupportedFeatureException(): void
    {
        [$client, , $transport] = $this->connect(static fn(array $m): array => ['{"stream":"NB","seq":1}']);
        $fast = $client->jetStream()->fastPublisher();
        try {
            $fast->add('fi.events', 'm-1')->await();
            self::fail('expected the first add() to fail');
        } catch (UnsupportedFeatureException) {
            // The server stored the message as a plain publish.
        }
        $writes = count($transport->writes);

        $end = $fast->settle()->await();

        self::assertSame(1, $end->pubAck?->seq);
        self::assertNull($end->pubAck->batchCount);
        self::assertInstanceOf(UnsupportedFeatureException::class, $end->failure);
        self::assertCount($writes, $transport->writes);
    }

    /**
     * (#326) In gap mode `ok`, a gap read while settle() waits goes to onError, and the PubAck count 2 that follows it
     * on the EOB commit `3.3` ends settle() with no failure.
     */
    public function testSettleHandsTheNoticesItReadToOnError(): void
    {
        $batchId = '';
        $notices = [];
        [, , , $fast] = $this->timedOutStall(
            static function (array $m) use (&$batchId): array {
                return $m['op'] === 3 ? ['{"type":"gap","last_seq":2,"seq":3}', self::pubAck(2, $batchId, 2)] : [];
            },
            $batchId,
            continueOnGap: true,
            onError: static function (FastBatchException $notice) use (&$notices): void {
                $notices[] = $notice;
            },
        );

        $end = $fast->settle()->await();

        self::assertSame(2, $end->pubAck?->batchCount);
        self::assertNull($end->failure);
        self::assertCount(1, $notices);
        self::assertSame(3, $notices[0]->batchSequence);
    }

    /**
     * (#326) An EOB commit of settle() that cannot be sent, on an open batch after one add(): settle() fails with the
     * send's error and closes the publisher; only `1.0` was sent, its inbox is released, and add(), commit() and
     * close() then fail with "is closed: its EOB commit could not be sent", that error as their previous, without
     * writing anything.
     */
    public function testAnEobCommitOfSettleThatCannotBeSentClosesThePublisher(): void
    {
        [$client, $server, $transport] = $this->connect(static fn(array $m): array => $m['op'] === 0 ? [self::ack(0, 10)] : [], options: ['reconnectEnabled' => false]);
        $fast = $client->jetStream()->fastPublisher(flow: 10);
        $fast->add('fi.events', 'm-1')->await();
        $transport->throwOnWriteContaining = '.2.3.$FI';

        $failure = null;
        try {
            $fast->settle()->await();
            self::fail('expected settle() to fail');
        } catch (ConnectionException $e) {
            self::assertStringContainsString('Reconnect is disabled', $e->getMessage());
            $failure = $e;
        }

        self::assertTrue($fast->isClosed());
        self::assertSame(['1.0'], $server->sequenceAndOperations(), 'the EOB commit was not sent');
        self::assertSame(1, $server->subscribes, 'settle() uses the subscription the batch has');
        self::assertNotContains($server->sid, self::subscriptionsOf($client), 'the inbox is released');

        $writes = count($transport->writes);
        foreach ([fn() => $fast->add('fi.events', 'm-2')->await(), fn() => $fast->commit('fi.events', 'm-2')->await(), fn() => $fast->close()->await()] as $call) {
            try {
                $call();
                self::fail('expected the closed publisher to refuse');
            } catch (JetStreamException $e) {
                self::assertStringContainsString('is closed: its EOB commit could not be sent', $e->getMessage());
                self::assertSame($failure, $e->getPrevious());
            }
        }
        self::assertCount($writes, $transport->writes, 'nothing is written after the failed EOB commit');
    }

    /**
     * @return iterable<string, array{?string, class-string<\Throwable>|null, string}>
     */
    public static function inboxRejectionsAtSettle(): iterable
    {
        yield 'the limit gone: the PubAck' => [null, null, ''];
        yield 'still at the subscription limit: the rejection' => [
            'maximum subscriptions exceeded',
            SubscriptionLimitException::class,
            'because the connection is at its subscription limit',
        ];
        yield 'a permissions violation now: the new rejection' => [
            'Permissions Violation for Subscription to "{subject}"',
            ConnectionException::class,
            'Permissions Violation for Subscription to',
        ];
    }

    /**
     * (#326) The server rejected the control inbox of the first add() for the subscription limit, which closed the
     * publisher with `1.0` sent. settle() subscribes the inbox again, sends the EOB commit `2.3`, and what the new
     * subscription gets decides, not the earlier rejection: accepted, settle() returns the PubAck count 1 that
     * answers `2.3` with no failure; rejected again, it throws that rejection within 1 s (ack timeout 1.5 s), a
     * permissions violation where the first was the limit. Either way the inbox is released.
     *
     * @param class-string<\Throwable>|null $class
     */
    #[DataProvider('inboxRejectionsAtSettle')]
    public function testSettleAfterARejectedControlInboxAnswersWithWhatItsNewSubscriptionGets(?string $rejection, ?string $class, string $message): void
    {
        [$client, $server] = $this->connect(static fn(array $m): array => []);
        $server->rejectSubscriptionWith = 'maximum subscriptions exceeded';
        $fast = $client->jetStream()->fastPublisher(ackTimeoutMs: 1_500);
        $batchId = $fast->batchId();
        try {
            $fast->add('fi.events', 'm-1')->await();
            self::fail('expected the rejected inbox to fail the add()');
        } catch (SubscriptionLimitException) {
            // The publisher is closed, with `1.0` sent.
        }

        $server->rejectSubscriptionWith = $rejection;
        $server->respondWith(static fn(array $m): array => $rejection === null && $m['op'] === 3 ? [self::pubAck(1, $batchId, 1)] : []);

        $startNs = hrtime(true);
        if ($class === null) {
            $end = $fast->settle()->await();
            self::assertSame(1, $end->pubAck?->batchCount);
            self::assertNull($end->failure);
        } else {
            try {
                $fast->settle()->await();
                self::fail('expected the rejected inbox to fail settle()');
            } catch (\Throwable $e) {
                self::assertSame($class, $e::class, $e->getMessage());
                self::assertStringContainsString('Fast batch publish failed', $e->getMessage());
                self::assertStringContainsString($message, $e->getMessage());
            }
            self::assertLessThan(1.0, (hrtime(true) - $startNs) / 1e9, 'it does not wait for the ack timeout');
        }

        self::assertSame(['1.0', '2.3'], $server->sequenceAndOperations());
        self::assertSame(2, $server->subscribes);
        self::assertNotContains($server->sid, self::subscriptionsOf($client), 'the inbox is released');
        self::assertTrue($fast->isClosed());
    }
}
