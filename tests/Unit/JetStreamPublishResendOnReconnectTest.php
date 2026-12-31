<?php

declare(strict_types=1);

namespace IDCT\NATS\Tests\Unit;

use Amp\ByteStream\StreamException;
use Amp\DeferredCancellation;
use Amp\Future;
use Amp\TimeoutCancellation;
use IDCT\NATS\Connection\Enum\ConnectionState;
use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;
use IDCT\NATS\Exception\ConnectionException;
use IDCT\NATS\Exception\JetStreamException;
use IDCT\NATS\Exception\ProtocolException;
use IDCT\NATS\Exception\TimeoutException;
use IDCT\NATS\JetStream\Models\PubAck;
use IDCT\NATS\Tests\Support\LifecycleRecorder;
use IDCT\NATS\Tests\Support\ReconnectingTransport;
use IDCT\NATS\Tests\Support\ReconnectScenarios;
use IDCT\NATS\Tests\Support\ThrowingLogger;
use IDCT\NATS\Tests\Support\WatchedTransport;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Psr\Log\AbstractLogger;
use Revolt\EventLoop;

use function Amp\async;
use function Amp\delay;

/**
 * A JetStream publish() with a `$msgId` whose connection is lost after its frame went out and before its PubAck came
 * (#249). With reconnect on, the reconnect replays the reply inbox, but nothing sent the request again: when the server
 * that took the frame was the stream's leader and went down with the connection, the publish waited out the rest of
 * its request timeout on the new connection and threw a TimeoutException, though the frame could safely go out again
 * there, its Nats-Msg-Id making a second copy harmless. Under `NatsOptions::$resendJetStreamPublishOnReconnect` the
 * frame now goes out once more on the new connection, within the publish's own timeout, and whichever reply comes
 * first resolves the publish. A `409 duplicate message id is in process` (err_code 10158) answering that second frame
 * leaves the publish waiting for the first frame's ack.
 *
 * Over the scripted server in tests/Support/ReconnectingTransport.php: each session is a server, and a session that
 * answers nothing to the publish stands for the stream leader that went down with the connection. The connection is
 * dropped right after the publish's frame was written to it (see {@see dropAfterThePublishOn()}). The time bounds sit
 * far from both the expected and the old behaviour: the old one waits for the whole request timeout.
 */
final class JetStreamPublishResendOnReconnectTest extends TestCase
{
    use ReconnectScenarios;

    private const SUBJECT = 'orders.created';

    private const PAYLOAD = '{"order":"secret-payload-1"}';

    private const MSG_ID = 'order-1';

    private const IN_PROCESS = '{"error":{"code":409,"err_code":10158,"description":"duplicate message id is in process"}}';

    private const PONG_FAILED = 'Connection lost: the socket did not take the PONG';

    protected function tearDown(): void
    {
        $this->closeOpenedConnections();
    }

    /** @return iterable<string, array{bool}> */
    public static function acksOnTheNewConnection(): iterable
    {
        yield 'the first copy was lost: stored now' => [false];
        yield 'the first copy was stored: a duplicate' => [true];
    }

    /**
     * The connection drops right after the publish's HPUB was written to it, and the server that took it answers
     * nothing: the same HPUB - the same subject, payload, Nats-Msg-Id and reply subject - goes out on the new session,
     * whose ack resolves the publish well before its 5 s timeout, whether that server stores the message now or
     * answers that it has it already. The second write is logged with the subject and both connections' generations,
     * never the payload. The publish used to throw its TimeoutException after the whole 5 s.
     */
    #[DataProvider('acksOnTheNewConnection')]
    public function testAPublishWhoseConnectionDropsAfterItsFrameWentOutSendsItAgainOnTheNewConnection(bool $duplicate): void
    {
        $transport = new ReconnectingTransport();
        $logger = new class extends AbstractLogger {
            /** @var list<array{string, string, array<mixed>}> */
            public array $records = [];

            /** @param array<mixed> $context */
            public function log($level, string|\Stringable $message, array $context = []): void
            {
                $this->records[] = [is_string($level) ? $level : '', (string) $message, $context];
            }
        };
        $client = $this->client($transport, requestTimeoutMs: 5_000, logger: $logger);
        $transport->responder = self::stream($transport, [1 => self::ack(7, $duplicate)]);
        self::dropAfterThePublishOn($transport, 0);

        $start = hrtime(true);
        $ack = $client->jetStream()->publish(self::SUBJECT, self::PAYLOAD, msgId: self::MSG_ID)->await();
        $elapsed = $this->secondsSince($start);

        self::assertSame(7, $ack->seq);
        self::assertSame($duplicate, $ack->duplicate);
        self::assertLessThan(2.0, $elapsed, sprintf('the publish took %.3f s, with a 5 s timeout', $elapsed));
        self::assertSame([1, 1], self::publishesPerSession($transport, 2));
        [$first, $second] = self::publishFrames($transport);
        self::assertSame($first, $second, 'the same frame went out again: subject, headers, payload and reply subject');
        self::assertStringContainsString('Nats-Msg-Id:' . self::MSG_ID, $second);

        $resent = array_values(array_filter($logger->records, static fn(array $record): bool => $record[1] === 'NATS request sent again on the new connection'));
        self::assertCount(1, $resent);
        self::assertSame('info', $resent[0][0]);
        self::assertSame(['subject' => self::SUBJECT, 'generation' => 2, 'previousGeneration' => 1], $resent[0][2]);
        self::assertStringNotContainsString('secret-payload', serialize($logger->records), 'no log record carries the payload');
    }

    /** @return iterable<string, array{?string, bool, array<string,string>}> */
    public static function publishesThatAreNotSentAgain(): iterable
    {
        yield 'no msgId, option on' => [null, true, []];
        yield 'other headers but no msgId, option on' => [null, true, ['X-Trace' => 't-1']];
        yield 'a msgId, option off (the default)' => [self::MSG_ID, false, []];
    }

    /**
     * A publish without a `$msgId` (with headers of its own or none), or with one while the option is off: nothing is
     * written again, and the publish times out at its 1 s deadline as it always did, the connection open again on the
     * second session meanwhile.
     *
     * @param array<string,string> $headers
     */
    #[DataProvider('publishesThatAreNotSentAgain')]
    public function testAPublishThatMayNotGoOutTwiceTimesOutAsBefore(?string $msgId, bool $option, array $headers): void
    {
        $transport = new ReconnectingTransport();
        $client = $this->client($transport, resend: $option, requestTimeoutMs: 1_000);
        $transport->responder = self::stream($transport, [1 => self::ack(7)]);
        self::dropAfterThePublishOn($transport, 0);

        $start = hrtime(true);
        $error = self::failure($client->jetStream()->publish(self::SUBJECT, self::PAYLOAD, $headers, msgId: $msgId));
        $elapsed = $this->secondsSince($start);

        self::assertInstanceOf(TimeoutException::class, $error);
        self::assertSame('Request timed out for subject ' . self::SUBJECT, $error->getMessage());
        self::assertGreaterThan(0.8, $elapsed, sprintf('the publish ended after %.3f s, before its 1 s deadline', $elapsed));
        self::assertSame(ConnectionState::Open, $client->state(), 'the reconnect was over long before the deadline');
        self::assertSame([1, 0], self::publishesPerSession($transport, 2));
    }

    /** @return iterable<string, array{\Closure(NatsClient): Future<mixed>, string}> */
    public static function headeredRequestsThatAreNotPublishes(): iterable
    {
        yield 'a counter increment' => [
            static fn(NatsClient $client): Future => $client->jetStream()->incrementCounter(self::SUBJECT, '+1'),
            '{"val":"1"}',
        ];
        yield 'a scheduled publish' => [
            // An @at schedule: the fixture server advertises 2.12, which refuses the recurring ones before any write (#267).
            static fn(NatsClient $client): Future => $client->jetStream()->publishScheduled(self::SUBJECT, 'orders.later', self::PAYLOAD, '@at 2030-01-01T00:00:00Z'),
            self::ack(7),
        ];
    }

    /**
     * The other JetStream requests that carry headers - a counter increment, which a second copy would count twice, and
     * a scheduled publish - are never written again with the option on: one frame on the first session, none on the
     * second (which would answer it), and the request times out at its 1 s deadline as before.
     *
     * @param \Closure(NatsClient): Future<mixed> $request
     */
    #[DataProvider('headeredRequestsThatAreNotPublishes')]
    public function testOtherHeaderedJetStreamRequestsAreNeverSentAgain(\Closure $request, string $answerOnTheNewConnection): void
    {
        $transport = new ReconnectingTransport();
        $client = $this->client($transport, requestTimeoutMs: 1_000);
        $transport->responder = self::stream($transport, [1 => $answerOnTheNewConnection]);
        self::dropAfterThePublishOn($transport, 0);

        $start = hrtime(true);
        $error = self::failure($request($client));
        $elapsed = $this->secondsSince($start);

        self::assertInstanceOf(TimeoutException::class, $error);
        self::assertGreaterThan(0.8, $elapsed, sprintf('the request ended after %.3f s, before its 1 s deadline', $elapsed));
        self::assertSame([1, 0], self::publishesPerSession($transport, 2));
    }

    /**
     * The publish that may go out twice checks its subject first, as every request does: one with an empty token fails
     * with the ProtocolException before the request sets anything up - no reply inbox subscribed, no frame written.
     */
    public function testAPublishThatMayGoOutTwiceRefusesAnInvalidSubjectBeforeWritingAnything(): void
    {
        $transport = new ReconnectingTransport();
        $client = $this->client($transport, requestTimeoutMs: 1_000);
        $transport->responder = self::stream($transport, [0 => self::ack(7)]);

        $error = self::failure($client->jetStream()->publish('orders..created', self::PAYLOAD, msgId: self::MSG_ID));

        self::assertInstanceOf(ProtocolException::class, $error);
        self::assertSame('Subject must not contain empty tokens', $error->getMessage());
        $written = array_filter($transport->writes, static fn(array $write): bool => preg_match('/^(H?PUB|SUB) /', $write['bytes']) === 1);
        self::assertSame([], $written, 'no SUB for the reply inbox and no PUB/HPUB went out');
    }

    /**
     * With waiting for a reconnect disabled the publish fails at once with "Connection is not open", as every request
     * whose read notices a lost connection does then, and its frame never goes out on the new connection.
     */
    public function testWithWaitingForAReconnectDisabledThePublishFailsAtOnceAsBefore(): void
    {
        $transport = new ReconnectingTransport();
        $client = $this->client($transport, waitForReconnect: false, requestTimeoutMs: 5_000);
        $transport->responder = self::stream($transport, [1 => self::ack(7)]);
        self::dropAfterThePublishOn($transport, 0);

        $start = hrtime(true);
        $error = self::failure($client->jetStream()->publish(self::SUBJECT, self::PAYLOAD, msgId: self::MSG_ID));
        $elapsed = $this->secondsSince($start);

        self::assertInstanceOf(ConnectionException::class, $error);
        self::assertSame('Connection is not open', $error->getMessage());
        self::assertLessThan(2.0, $elapsed);
        $this->waitUntilOpen($client);
        delay(0.05);
        self::assertSame([1, 0], self::publishesPerSession($transport, 2));
    }

    /**
     * No reconnect, only a slow server: its ack after 0.5 s resolves the publish, and nothing is written again. A second
     * write after a plain wait misfired in ideaconnect/symfony-nats-messenger#95: only a replaced connection triggers it.
     */
    public function testASlowAckWithoutAReconnectIsWaitedForWithNoSecondWrite(): void
    {
        $transport = new ReconnectingTransport();
        $client = $this->client($transport, requestTimeoutMs: 3_000);
        $transport->responder = self::stream($transport, [0 => self::ack(3)]);
        $transport->responseDelay = 0.5;

        $start = hrtime(true);
        $ack = $client->jetStream()->publish(self::SUBJECT, self::PAYLOAD, msgId: self::MSG_ID)->await();

        self::assertSame(3, $ack->seq);
        self::assertGreaterThan(0.4, $this->secondsSince($start));
        self::assertSame([1], self::publishesPerSession($transport, 1));
    }

    /**
     * The new server answers the second frame with `409 duplicate message id is in process` - the old server outlived
     * the connection, and its stream leader is still storing the first frame - and the first frame's ack comes 0.3 s
     * later, to the same reply subject: the publish returns that ack. The 409 is not a refusal and does not end it.
     */
    public function testADuplicateInProcessAnswerToTheSecondFrameLeavesThePublishWaitingForTheFirstFramesAck(): void
    {
        $transport = new ReconnectingTransport();
        $client = $this->client($transport, requestTimeoutMs: 5_000);
        $transport->responder = static function (string $subject, ?string $replyTo) use ($transport): array {
            if ($subject !== self::SUBJECT || $replyTo === null || $transport->epoch() !== 1) {
                return [];
            }

            EventLoop::delay(0.3, static function () use ($transport, $replyTo): void {
                foreach ($transport->replyFrame($replyTo, self::ack(11)) as $frame) {
                    $transport->pushFrame($frame);
                }
            });

            return $transport->replyFrame($replyTo, self::IN_PROCESS);
        };
        self::dropAfterThePublishOn($transport, 0);

        $start = hrtime(true);
        $ack = $client->jetStream()->publish(self::SUBJECT, self::PAYLOAD, msgId: self::MSG_ID)->await();
        $elapsed = $this->secondsSince($start);

        self::assertSame(11, $ack->seq);
        self::assertGreaterThan(0.25, $elapsed, 'the publish waited past the 409 for the first frame\'s ack');
        self::assertLessThan(2.0, $elapsed);
        self::assertSame([1, 1], self::publishesPerSession($transport, 2));
    }

    /**
     * The same 409 with no ack after it: the publish ends with its TimeoutException at its 1.5 s deadline, the outcome
     * unknown, not with the 409 as a JetStreamException.
     */
    public function testADuplicateInProcessAnswerWithNoAckAfterItEndsWithTheTimeout(): void
    {
        $transport = new ReconnectingTransport();
        $client = $this->client($transport, requestTimeoutMs: 1_500);
        $transport->responder = self::stream($transport, [1 => self::IN_PROCESS]);
        self::dropAfterThePublishOn($transport, 0);

        $start = hrtime(true);
        $error = self::failure($client->jetStream()->publish(self::SUBJECT, self::PAYLOAD, msgId: self::MSG_ID));
        $elapsed = $this->secondsSince($start);

        self::assertInstanceOf(TimeoutException::class, $error);
        self::assertSame('Request timed out for subject ' . self::SUBJECT, $error->getMessage());
        self::assertGreaterThan(1.3, $elapsed);
        self::assertLessThan(2.3, $elapsed);
        self::assertSame([1, 1], self::publishesPerSession($transport, 2));
    }

    /**
     * A 409 10158 answering a publish whose frame went out once still ends it with that JetStreamException, as before:
     * only the answer to a frame written again is waited past.
     */
    public function testADuplicateInProcessAnswerToAFrameWrittenOnceStillEndsThePublish(): void
    {
        $transport = new ReconnectingTransport();
        $client = $this->client($transport, requestTimeoutMs: 3_000);
        $transport->responder = self::stream($transport, [0 => self::IN_PROCESS]);

        $error = self::failure($client->jetStream()->publish(self::SUBJECT, self::PAYLOAD, msgId: self::MSG_ID));

        self::assertInstanceOf(JetStreamException::class, $error);
        self::assertSame(409, $error->getCode());
        self::assertSame(10158, $error->getErrCode());
        self::assertSame('duplicate message id is in process', $error->getMessage());
    }

    /**
     * Any other answer to the second frame ends the publish as it would have ended it the first time: an API error is
     * the publish's JetStreamException.
     */
    public function testAnotherErrorAnsweringTheSecondFrameEndsThePublish(): void
    {
        $transport = new ReconnectingTransport();
        $client = $this->client($transport, requestTimeoutMs: 5_000);
        $transport->responder = self::stream($transport, [1 => '{"error":{"code":400,"err_code":10071,"description":"wrong last sequence: 6"}}']);
        self::dropAfterThePublishOn($transport, 0);

        $start = hrtime(true);
        $error = self::failure($client->jetStream()->publish(self::SUBJECT, self::PAYLOAD, msgId: self::MSG_ID));

        self::assertInstanceOf(JetStreamException::class, $error);
        self::assertSame(10071, $error->getErrCode());
        self::assertLessThan(2.0, $this->secondsSince($start));
        self::assertSame([1, 1], self::publishesPerSession($transport, 2));
    }

    /**
     * One budget: the reconnect takes 1 s (dials refused), the frame goes out again once it is over, and nothing answers
     * it. The publish still ends at its 1.5 s deadline: the second write draws on the same timeout and never extends it.
     */
    public function testTheSecondWriteDrawsOnThePublishsOwnTimeout(): void
    {
        $transport = new ReconnectingTransport();
        $client = $this->client($transport, requestTimeoutMs: 1_500);
        $transport->responder = self::stream($transport, []);
        $transport->afterWrite = static function (string $bytes) use ($transport): void {
            if ($transport->epoch() === 0 && self::isPublish($bytes)) {
                $transport->refuseDials();
                $transport->dropConnection();
                EventLoop::delay(1.0, static fn() => $transport->acceptDials());
            }
        };

        $start = hrtime(true);
        $error = self::failure($client->jetStream()->publish(self::SUBJECT, self::PAYLOAD, msgId: self::MSG_ID));
        $elapsed = $this->secondsSince($start);

        self::assertInstanceOf(TimeoutException::class, $error);
        self::assertGreaterThan(1.3, $elapsed);
        self::assertLessThan(2.0, $elapsed, sprintf('the publish ended after %.3f s, with a 1.5 s timeout', $elapsed));
        self::assertSame([1, 1], self::publishesPerSession($transport, 2), 'the frame went out again once the reconnect was over');
    }

    /**
     * The connection drops again right after the second write: the third session gets no third copy, and the publish
     * ends at its 1.5 s deadline.
     */
    public function testASecondReconnectAfterTheSecondWriteWritesNothingMore(): void
    {
        $transport = new ReconnectingTransport();
        $client = $this->client($transport, requestTimeoutMs: 1_500);
        $transport->responder = self::stream($transport, [2 => self::ack(9)]);
        $transport->afterWrite = static function (string $bytes) use ($transport): void {
            if ($transport->epoch() <= 1 && self::isPublish($bytes)) {
                $transport->dropConnection();
            }
        };

        $error = self::failure($client->jetStream()->publish(self::SUBJECT, self::PAYLOAD, msgId: self::MSG_ID));

        self::assertInstanceOf(TimeoutException::class, $error);
        self::assertSame(2, $transport->epoch(), 'the connection was replaced twice');
        self::assertSame([1, 1, 0], self::publishesPerSession($transport, 3));
    }

    /**
     * The publish waits behind the application's own read loop, which holds the read slot as the connection drops
     * (dials refused for 0.2 s): the loop's read fails and frees the slot, the publish waits for the reconnect, and its
     * frame goes out again as soon as the new connection is open. Its ack resolves the publish well before its 5 s
     * timeout. Issue #249 asked whether a publish parked there needs a wake-up of its own: it does not.
     */
    public function testAPublishWaitingBehindTheApplicationsReadSendsItsFrameAgainOnceTheReconnectIsOver(): void
    {
        $transport = new ReconnectingTransport();
        $watched = new WatchedTransport($transport);
        $client = $this->client($watched, requestTimeoutMs: 5_000);
        $transport->responder = self::stream($transport, [0 => null, 1 => self::ack(5)]);
        // Sets the reply inbox up before the application's read starts, so that the publish writes no SUB of its own.
        $client->jetStream()->publish('orders.warm', 'x')->await();
        $stop = new DeferredCancellation();
        $loop = async(static function () use ($client, $stop): void {
            while (!$stop->isCancelled()) {
                try {
                    $client->processIncoming($stop->getCancellation())->await();
                } catch (\Throwable) {
                    return;
                }
            }
        });
        $loop->ignore();
        $this->waitUntil(static fn(): bool => $watched->readsUnderWay === 1);

        $start = hrtime(true);
        $publish = $client->jetStream()->publish(self::SUBJECT, self::PAYLOAD, msgId: self::MSG_ID);
        $this->waitUntil(static fn(): bool => self::publishesPerSession($transport, 1) === [1]);
        // The publish now waits behind the application's read, which is the one on the socket.
        delay(0.05);
        self::assertSame(1, $watched->readsUnderWay);
        $transport->refuseDials();
        $transport->dropConnection();
        $this->acceptDialsAfter($transport, 0.2);
        $ack = $publish->await();
        $elapsed = $this->secondsSince($start);
        $stop->cancel();
        $loop->await();

        self::assertSame(5, $ack->seq);
        self::assertGreaterThan(0.15, $elapsed, 'the frame went out again only once the reconnect was over');
        self::assertLessThan(2.0, $elapsed, sprintf('the publish took %.3f s, with a 5 s timeout', $elapsed));
        self::assertSame([1, 1], self::publishesPerSession($transport, 2));
    }

    /**
     * The second write finds the new socket dead too, and so does its retry after that socket's own reconnect (#215):
     * the failure is logged as a warning naming the subject, and it does not end the publish, which waits on and ends
     * at its 1.5 s deadline with its TimeoutException, as it would have without the second write.
     */
    public function testASecondWriteThatFailsIsLoggedAndLeavesThePublishToItsDeadline(): void
    {
        $transport = new ReconnectingTransport();
        $logger = new class extends AbstractLogger {
            /** @var list<array{string, string, array<mixed>}> */
            public array $records = [];

            /** @param array<mixed> $context */
            public function log($level, string|\Stringable $message, array $context = []): void
            {
                $this->records[] = [is_string($level) ? $level : '', (string) $message, $context];
            }
        };
        $client = $this->client($transport, requestTimeoutMs: 1_500, logger: $logger);
        $transport->responder = self::stream($transport, []);
        /** @var array<int, true> $armed */
        $armed = [];
        $transport->afterWrite = static function (string $bytes) use ($transport, &$armed): void {
            $epoch = $transport->epoch();
            if ($epoch === 0 && self::isPublish($bytes)) {
                $transport->dropConnection();

                return;
            }

            // The first write of the second and the third session (the handshake) arms the failure of the publish's
            // frame on that session.
            if (($epoch === 1 || $epoch === 2) && !isset($armed[$epoch])) {
                $armed[$epoch] = true;
                $transport->failNextWriteContaining('HPUB ' . self::SUBJECT . ' ');
            }
        };

        $start = hrtime(true);
        $error = self::failure($client->jetStream()->publish(self::SUBJECT, self::PAYLOAD, msgId: self::MSG_ID));
        $elapsed = $this->secondsSince($start);

        self::assertInstanceOf(TimeoutException::class, $error);
        self::assertSame('Request timed out for subject ' . self::SUBJECT, $error->getMessage());
        self::assertGreaterThan(1.3, $elapsed);
        self::assertLessThan(2.3, $elapsed);
        $failed = array_values(array_filter($logger->records, static fn(array $record): bool => $record[1] === 'NATS request could not be sent again on the new connection'));
        self::assertCount(1, $failed);
        self::assertSame('warning', $failed[0][0]);
        self::assertSame(self::SUBJECT, $failed[0][2]['subject'] ?? null);
        self::assertSame(1, $failed[0][2]['previousGeneration'] ?? null);
        self::assertInstanceOf(\Throwable::class, $failed[0][2]['exception'] ?? null);
        self::assertSame([], array_filter($logger->records, static fn(array $record): bool => $record[1] === 'NATS request sent again on the new connection'));
    }

    /** A logger that throws while it logs the second write changes nothing: the publish returns the new session's ack. */
    public function testALoggerThatThrowsOnTheSecondWritesRecordDoesNotChangeTheOutcome(): void
    {
        $transport = new ReconnectingTransport();
        $client = $this->client($transport, requestTimeoutMs: 5_000, logger: new ThrowingLogger('sent again'));
        $transport->responder = self::stream($transport, [1 => self::ack(8)]);
        self::dropAfterThePublishOn($transport, 0);

        $ack = $client->jetStream()->publish(self::SUBJECT, self::PAYLOAD, msgId: self::MSG_ID)->await();

        self::assertSame(8, $ack->seq);
        self::assertSame([1, 1], self::publishesPerSession($transport, 2));
    }

    /**
     * Both copies are answered and the two acks come in one read - the first frame's, then the second frame's as a
     * duplicate: the first resolves the publish, and the second, delivered to the same reply subject in the same batch,
     * is ignored. The connection carries on: the next publish on it gets its own ack.
     */
    public function testTheFirstOfTwoAcksInOneReadResolvesThePublishAndTheSecondIsIgnored(): void
    {
        $transport = new ReconnectingTransport();
        $client = $this->client($transport, requestTimeoutMs: 5_000);
        $transport->responder = static function (string $subject, ?string $replyTo) use ($transport): array {
            if ($replyTo === null) {
                return [];
            }

            if ($subject !== self::SUBJECT) {
                return $transport->replyFrame($replyTo, self::ack(12));
            }

            if ($transport->epoch() !== 1) {
                return [];
            }

            // One chunk carrying both acks.
            return [implode('', [...$transport->replyFrame($replyTo, self::ack(7)), ...$transport->replyFrame($replyTo, self::ack(7, true))])];
        };
        self::dropAfterThePublishOn($transport, 0);

        $ack = $client->jetStream()->publish(self::SUBJECT, self::PAYLOAD, msgId: self::MSG_ID)->await();
        $next = $client->jetStream()->publish('orders.next', 'x')->await();

        self::assertSame(7, $ack->seq);
        self::assertFalse($ack->duplicate, 'the first of the two acks resolved the publish');
        self::assertSame(12, $next->seq);
        self::assertSame([1, 1], self::publishesPerSession($transport, 2));
    }

    /**
     * #249 gave publishFrameWithin() a result, the generation its frame went out on. A batch request whose payload says
     * that replies have settled it already ({@see NatsClient::publishWithin()}, a null payload) still writes nothing and
     * returns.
     */
    public function testABatchRequestWithNothingLeftToSendWritesNothing(): void
    {
        $transport = new ReconnectingTransport();
        $client = $this->client($transport);
        $sid = $client->subscribe('_INBOX.batch', static function (): void {})->await();
        $before = count($transport->writes);

        $client->publishWithin('orders.batch', static fn(): ?string => null, '_INBOX.batch', $sid, new TimeoutCancellation(1.0), static function (): void {})->await();

        $batchWrites = array_filter(array_slice($transport->writes, $before), static fn(array $write): bool => str_contains($write['bytes'], 'orders.batch'));
        self::assertSame([], $batchWrites);
    }

    /**
     * The read of a publish brings the server's PING, and the socket takes no PONG (#470): the connection is lost as
     * much as at a read's EOF, so the frame goes out again on the new connection and the publish returns its ack. The
     * failure, which nothing throws then, is reported once. The publish used to fail with Amp's StreamException.
     */
    public function testAPublishWhosePongFailsGoesOutAgainOnTheNewConnection(): void
    {
        $transport = new ReconnectingTransport();
        $recorder = new LifecycleRecorder();
        $client = $this->client($transport, requestTimeoutMs: 5_000, errorListener: $recorder->errorListener());
        $transport->responder = self::pingingStream($transport, [0 => new StreamException('Broken pipe')]);

        $ack = $client->jetStream()->publish(self::SUBJECT, self::PAYLOAD, msgId: self::MSG_ID)->await();

        self::assertSame(7, $ack->seq);
        self::assertSame([1, 1], self::publishesPerSession($transport, 2));
        self::assertSame([self::PONG_FAILED], $recorder->errorsContaining(self::PONG_FAILED), 'reported once');
    }

    /** @return iterable<string, array{?string, bool, bool, bool}> */
    public static function publishesThatFailAtOnceAtAFailedPong(): iterable
    {
        // msgId, the option, waitForReconnect, reconnect.
        yield 'the option off (the default)' => [self::MSG_ID, false, true, true];
        yield 'no msgId' => [null, true, true, true];
        yield 'waiting for a reconnect disabled' => [self::MSG_ID, true, false, true];
        yield 'reconnect off' => [self::MSG_ID, true, true, false];
    }

    /**
     * A publish that may not go out again, or has no reconnect to go out on, fails at once with the failed PONG's
     * ConnectionException, its frame written once: waiting for an ack to a frame the lost server took would only use up
     * the timeout.
     */
    #[DataProvider('publishesThatFailAtOnceAtAFailedPong')]
    public function testAPublishThatCannotGoOutAgainFailsAtOnceAtAFailedPong(?string $msgId, bool $option, bool $waitForReconnect, bool $reconnect): void
    {
        $transport = new ReconnectingTransport();
        $client = $this->client($transport, resend: $option, waitForReconnect: $waitForReconnect, requestTimeoutMs: 5_000, reconnect: $reconnect);
        $socketError = new StreamException('Broken pipe');
        $transport->responder = self::pingingStream($transport, [0 => $socketError]);

        $start = hrtime(true);
        $error = self::failure($client->jetStream()->publish(self::SUBJECT, self::PAYLOAD, msgId: $msgId));
        $elapsed = $this->secondsSince($start);

        self::assertPongFailure($socketError, $error);
        self::assertLessThan(2.0, $elapsed, sprintf('the publish took %.3f s, with a 5 s timeout', $elapsed));
        if ($reconnect) {
            $this->waitUntilOpen($client);
            delay(0.05);
        }
        self::assertSame([1, 0], self::publishesPerSession($transport, 2));
    }

    /**
     * The second connection's PONG fails too: the frame has gone out twice by then, so the publish fails at once with
     * that second failure, and the third connection gets no frame.
     */
    public function testAPublishWhosePongFailsAgainOnTheNewConnectionFails(): void
    {
        $transport = new ReconnectingTransport();
        $client = $this->client($transport, requestTimeoutMs: 5_000);
        $second = new StreamException('Broken pipe again');
        $transport->responder = self::pingingStream($transport, [0 => new StreamException('Broken pipe'), 1 => $second]);

        $start = hrtime(true);
        $error = self::failure($client->jetStream()->publish(self::SUBJECT, self::PAYLOAD, msgId: self::MSG_ID));
        $elapsed = $this->secondsSince($start);

        self::assertPongFailure($second, $error);
        self::assertLessThan(2.0, $elapsed);
        $this->waitUntilOpen($client);
        delay(0.05);
        self::assertSame([1, 1, 0], self::publishesPerSession($transport, 3));
    }

    /**
     * A fatal -ERR is not a failed PONG: it can be the server's answer to the frame itself - 'Maximum Payload
     * Violation', say, after which a second copy would end the new connection too - so the publish fails with the
     * server's error, its frame written once.
     */
    public function testAFatalErrDoesNotSendThePublishAgain(): void
    {
        $transport = new ReconnectingTransport();
        $client = $this->client($transport, requestTimeoutMs: 5_000);
        $transport->responder = static fn(string $subject, ?string $replyTo): array => $transport->epoch() === 0
            ? ["-ERR 'Stale Connection'\r\n"]
            : $transport->replyFrame((string) $replyTo, self::ack(7));

        $error = self::failure($client->jetStream()->publish(self::SUBJECT, self::PAYLOAD, msgId: self::MSG_ID));

        self::assertInstanceOf(ConnectionException::class, $error);
        self::assertSame("Server sent error frame: 'Stale Connection'", $error->getMessage());
        $this->waitUntilOpen($client);
        delay(0.05);
        self::assertSame([1, 0], self::publishesPerSession($transport, 2));
    }

    /**
     * The reconnect the failed PONG starts gives up (two attempts, the dials refused): the publish fails with the
     * PONG's ConnectionException, not with a bare "Connection is not open" for the close that followed.
     */
    public function testAPublishWhoseReconnectGivesUpFailsWithTheFailedPong(): void
    {
        $transport = new ReconnectingTransport();
        $client = $this->client($transport, requestTimeoutMs: 5_000, maxReconnectAttempts: 2);
        $socketError = new StreamException('Broken pipe');
        $transport->responder = static function () use ($transport, $socketError): array {
            $transport->refuseDials();
            $transport->failNextWriteContaining('PONG', $socketError);

            return ["PING\r\n"];
        };

        $error = self::failure($client->jetStream()->publish(self::SUBJECT, self::PAYLOAD, msgId: self::MSG_ID));

        self::assertPongFailure($socketError, $error);
        self::assertSame(ConnectionState::Closed, $client->state());
        self::assertSame([1], self::publishesPerSession($transport, 1));
    }

    /**
     * The reconnect the failed PONG starts outlasts the publish's 500 ms budget: the publish, which would have gone out
     * again, ends with its TimeoutException, as one whose read met the socket's EOF does.
     */
    public function testAPublishWhoseReconnectOutlastsItsTimeoutTimesOut(): void
    {
        $transport = new ReconnectingTransport();
        $client = $this->client($transport, requestTimeoutMs: 500);
        $transport->responder = static function () use ($transport): array {
            $transport->holdNextDial();
            $transport->failNextWriteContaining('PONG', new StreamException('Broken pipe'));

            return ["PING\r\n"];
        };

        $error = self::failure($client->jetStream()->publish(self::SUBJECT, self::PAYLOAD, msgId: self::MSG_ID));

        self::assertInstanceOf(TimeoutException::class, $error);
        self::assertSame([1], self::publishesPerSession($transport, 1));
        $transport->releaseDial();
        $this->waitUntilOpen($client);
    }

    /** @return iterable<string, array{bool, bool}> */
    public static function repliesInTheReadOfThePing(): iterable
    {
        yield 'the PING first, reconnect on' => [true, true];
        yield 'the PING first, reconnect off' => [true, false];
        yield 'the reply first, reconnect on' => [false, true];
        yield 'the reply first, reconnect off' => [false, false];
    }

    /**
     * The reply comes in the same read as the PING whose PONG fails: any request returns it, and the failure is
     * reported once. The request used to throw with its reply in hand.
     */
    #[DataProvider('repliesInTheReadOfThePing')]
    public function testARequestReturnsTheReplyThatCameWithThePingWhosePongFailed(bool $pingFirst, bool $reconnect): void
    {
        $transport = new ReconnectingTransport();
        $recorder = new LifecycleRecorder();
        $client = $this->client($transport, reconnect: $reconnect, errorListener: $recorder->errorListener());
        $transport->failNextWriteContaining('PONG', new StreamException('Broken pipe'));
        $transport->responder = static function (string $subject, ?string $replyTo) use ($transport, $pingFirst): array {
            $reply = implode('', $transport->replyFrame((string) $replyTo, 're: one'));

            return [$pingFirst ? "PING\r\n" . $reply : $reply . "PING\r\n"];
        };

        $reply = $client->request('svc', 'one')->await();

        self::assertSame('re: one', $reply->payload);
        self::assertSame([self::PONG_FAILED], $recorder->errorsContaining(self::PONG_FAILED), 'reported once');
        self::assertSame($reconnect ? ConnectionState::Open : ConnectionState::Closed, $client->state());
    }

    /** @return iterable<string, array{bool}> */
    public static function publishesDuringADrain(): iterable
    {
        yield 'no reply' => [false];
        yield 'the ack in the read of the PING' => [true];
    }

    /**
     * A handler publishes while drain() delivers, and the publish's read meets a PING whose PONG fails. No connection
     * comes behind a drain's, so a publish with no ack fails at once, not at its deadline; one whose ack came in that
     * read returns it.
     */
    #[DataProvider('publishesDuringADrain')]
    public function testAPublishDuringADrainWhosePongFailsDoesNotWaitForAReconnect(bool $acked): void
    {
        $transport = new ReconnectingTransport();
        $client = $this->client($transport, requestTimeoutMs: 5_000);
        $socketError = new StreamException('Broken pipe');
        $transport->responder = static function (string $subject, ?string $replyTo) use ($transport, $socketError, $acked): array {
            $transport->failNextWriteContaining('PONG', $socketError);
            $ack = $acked ? implode('', $transport->replyFrame((string) $replyTo, self::ack(7))) : '';

            return [$ack . "PING\r\n"];
        };
        /** @var \ArrayObject<int, int|\Throwable> $outcomes */
        $outcomes = new \ArrayObject();
        $sid = $client->subscribe('jobs', static function () use ($client, $outcomes): void {
            try {
                $outcomes[] = $client->jetStream()->publish(self::SUBJECT, self::PAYLOAD, msgId: self::MSG_ID)->await()->seq;
            } catch (\Throwable $error) {
                $outcomes[] = $error;
            }
        })->await();
        // Read by the drain's flush, whose delivery runs the handler.
        $transport->pushFrame(ReconnectingTransport::msgFrame('jobs', $sid, 'job-1'));

        $start = hrtime(true);
        $client->drain()->await();
        $elapsed = $this->secondsSince($start);

        self::assertCount(1, $outcomes);
        if ($acked) {
            self::assertSame(7, $outcomes[0]);
        } else {
            $error = $outcomes[0];
            self::assertInstanceOf(\Throwable::class, $error);
            self::assertPongFailure($socketError, $error);
        }
        self::assertLessThan(2.0, $elapsed, sprintf('the drain took %.3f s, with a 5 s budget', $elapsed));
        self::assertSame(ConnectionState::Closed, $client->state());
    }

    private function client(
        ReconnectingTransport|WatchedTransport $transport,
        bool $resend = true,
        bool $waitForReconnect = true,
        int $requestTimeoutMs = 3_000,
        ?AbstractLogger $logger = null,
        bool $reconnect = true,
        ?\Closure $errorListener = null,
        int $maxReconnectAttempts = 1_000,
    ): NatsClient {
        $client = new NatsClient(new NatsOptions(
            connectTimeoutMs: 500,
            requestTimeoutMs: $requestTimeoutMs,
            reconnectEnabled: $reconnect,
            maxReconnectAttempts: $maxReconnectAttempts,
            reconnectDelayMs: 5,
            reconnectMaxDelayMs: 20,
            reconnectJitterMs: 0,
            pingIntervalSeconds: 0,
            logger: $logger,
            errorListener: $errorListener,
            waitForReconnect: $waitForReconnect,
            resendJetStreamPublishOnReconnect: $resend,
        ), $transport);
        $this->opened[] = $this->own($client);
        $client->connect()->await();

        return $client;
    }

    /**
     * A stream that answers a publish to {@see SUBJECT} on session N with $answers[N] (no answer when absent or null),
     * and any other publish with an ack.
     *
     * @param array<int, ?string> $answers
     * @return \Closure(string, ?string, string): list<string>
     */
    private static function stream(ReconnectingTransport $transport, array $answers): \Closure
    {
        return static function (string $subject, ?string $replyTo) use ($transport, $answers): array {
            if ($replyTo === null) {
                return [];
            }

            if ($subject !== self::SUBJECT) {
                return $transport->replyFrame($replyTo, self::ack(1));
            }

            $answer = $answers[$transport->epoch()] ?? null;

            return $answer === null ? [] : $transport->replyFrame($replyTo, $answer);
        };
    }

    /**
     * A server that answers a publish on session N with a PING whose PONG the socket will not take, the write throwing
     * $socketErrors[N], and on a session not listed with an ack.
     *
     * @param array<int, \Throwable> $socketErrors
     * @return \Closure(string, ?string, string): list<string>
     */
    private static function pingingStream(ReconnectingTransport $transport, array $socketErrors): \Closure
    {
        return static function (string $subject, ?string $replyTo) use ($transport, $socketErrors): array {
            $socketError = $socketErrors[$transport->epoch()] ?? null;
            if ($socketError === null) {
                return $transport->replyFrame((string) $replyTo, self::ack(7));
            }

            $transport->failNextWriteContaining('PONG', $socketError);

            return ["PING\r\n"];
        };
    }

    private static function assertPongFailure(\Throwable $socketError, ?\Throwable $error): void
    {
        self::assertInstanceOf(ConnectionException::class, $error, $error === null ? 'no failure' : $error::class . ': ' . $error->getMessage());
        self::assertSame(self::PONG_FAILED, $error->getMessage());
        self::assertSame($socketError, $error->getPrevious());
    }

    /** Drops the connection right after the publish's frame was written on session $epoch, before any answer. */
    private static function dropAfterThePublishOn(ReconnectingTransport $transport, int $epoch): void
    {
        $transport->afterWrite = static function (string $bytes) use ($transport, $epoch): void {
            if ($transport->epoch() === $epoch && self::isPublish($bytes)) {
                $transport->dropConnection();
            }
        };
    }

    private static function isPublish(string $bytes): bool
    {
        return str_starts_with($bytes, 'HPUB ' . self::SUBJECT . ' ') || str_starts_with($bytes, 'PUB ' . self::SUBJECT . ' ');
    }

    /**
     * How many frames of the publish each of the first $sessions sessions got.
     *
     * @return list<int>
     */
    private static function publishesPerSession(ReconnectingTransport $transport, int $sessions): array
    {
        $counts = array_fill(0, $sessions, 0);
        foreach ($transport->writes as $write) {
            if ($write['epoch'] < $sessions && self::isPublish($write['bytes'])) {
                $counts[$write['epoch']]++;
            }
        }

        return array_values($counts);
    }

    /** @return list<string> The publish's frames, in the order they went out. */
    private static function publishFrames(ReconnectingTransport $transport): array
    {
        $frames = [];
        foreach ($transport->writes as $write) {
            if (self::isPublish($write['bytes'])) {
                $frames[] = $write['bytes'];
            }
        }

        return $frames;
    }

    private static function ack(int $seq, bool $duplicate = false): string
    {
        return (string) json_encode(['stream' => 'ORDERS', 'seq' => $seq, 'duplicate' => $duplicate]);
    }

    /** @param Future<PubAck> $publish */
    private static function failure(Future $publish): ?\Throwable
    {
        try {
            $publish->await();
        } catch (\Throwable $error) {
            return $error;
        }

        return null;
    }
}
