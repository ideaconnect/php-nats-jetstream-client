<?php

declare(strict_types=1);

namespace IDCT\NATS\Tests\Unit;

use Amp\CancelledException;
use Amp\DeferredFuture;
use Amp\Future;
use Amp\TimeoutCancellation;
use IDCT\NATS\Connection\Enum\ConnectionState;
use IDCT\NATS\Connection\NatsConnection;
use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;
use IDCT\NATS\Core\NatsMessage;
use IDCT\NATS\Exception\JetStreamException;
use IDCT\NATS\Exception\PermissionViolationException;
use IDCT\NATS\JetStream\Consumers\PullConsumerIterator;
use IDCT\NATS\Tests\Support\OwnsTestResources;
use IDCT\NATS\Tests\Support\ReconnectingTransport;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

use function Amp\delay;

/**
 * A pull consumer run whose pulls the server refuses for lack of permission ends at once (#260). nats-server answers
 * a pull to "$JS.API.CONSUMER.MSG.NEXT.<stream>.<consumer>" by a user who may not publish there with
 * "-ERR 'Permissions Violation for Publish to "<subject>"'" and keeps the connection open: the pull reaches no
 * consumer, so no message and no status ever come for it. The engine read that -ERR with reportServerErrors and went on
 * pulling: a finite run ended at its pull's expiry as if the stream were empty, handle() returning 0, and an infinite
 * one sent a refused pull per depth slot every expiry plus a second, for ever, with nothing delivered and onError never
 * called; only the error listener heard of it. The connection now watches the run's pull subject from before its first
 * pull to its end ({@see NatsConnection::watchPublishRefusal()}), and the refusal goes into the run's latch, which a
 * rejection of its inbox goes into (#206), so that it ends the run at the same checks: the handler gets what the pulls
 * hold (#197), no pull goes out after it, onError is not called, and handle() throws a
 * {@see PermissionViolationException} naming the subject. Unlike a fetch that holds a message, a run is refused also
 * when it has received messages: its next pull goes to the same subject from the same connection.
 *
 * Over the scripted server in tests/Support/ReconnectingTransport.php, which answers each pull the client writes and
 * records whether the error listener had heard a refusal by then. The pulls expire after 30 s, so a pull's deadline
 * (31 s) is far from both outcomes, and the order of events decides: each run is to have ended within the 5 s the test
 * waits for it. Each test fails on the code before the fix unless it is declared a guard, which passes on both.
 */
final class PullConsumerRefusedPullTest extends TestCase
{
    use OwnsTestResources;

    private const PULL = '$JS.API.CONSUMER.MSG.NEXT.S.C';
    private const OTHER_PULL = '$JS.API.CONSUMER.MSG.NEXT.S.D';
    private const ACK_SUBJECT = '$JS.ACK.S.C.1.1.1.0.0';

    /** @var list<DeferredFuture<null>> Gates a handler waits on, opened in tearDown for a test that failed early. */
    private array $gates = [];

    protected function tearDown(): void
    {
        foreach ($this->gates as $gate) {
            if (!$gate->isComplete()) {
                $gate->complete();
            }
        }
        $this->gates = [];
        $this->releaseOwnedResources();
    }

    /** @return iterable<string, array{?int, int}> */
    public static function runs(): iterable
    {
        yield 'a finite run of one iteration' => [1, 1];
        yield 'a finite run of three iterations, depth 2 (pulled one at a time)' => [3, 2];
        yield 'an infinite run, depth 1' => [null, 1];
        yield 'an infinite run, depth 2' => [null, 2];
    }

    /**
     * The issue's shape: every pull of the run is refused. handle() fails within 2 s, with the pull's 31 s deadline
     * far away, with a PermissionViolationException that names the pull subject and carries the server's text; the
     * handler got nothing and onError was not called; the run wrote one pull per depth slot (a finite run pulls one at a
     * time), all before the first refusal was heard, and none after it; the error listener heard each -ERR; the
     * connection stays open, the run's inbox is released once and no watch is left. A finite run used to return 0 at
     * its pull's deadline, and an infinite one to pull for ever.
     */
    #[DataProvider('runs')]
    public function testARunWhosePullsTheServerRefusesFailsAtOnce(?int $iterations, int $depth): void
    {
        [$server, $client, $heard] = $this->client();
        $pulls = $this->pullServer($server, $heard, static fn(string $subject, string $replyTo, int $sid, int $pull): array => [self::refusal($subject)]);
        $onError = self::log();
        $handled = self::log();
        $iterator = $client->jetStream()->pullConsumer('S', 'C')->setBatching(1)->setDepth($depth)->setExpiresMs(30_000)
            ->setOnError(static function (JetStreamException $error) use ($onError): void {
                $onError[] = $error->getMessage();
            });
        if ($iterations !== null) {
            $iterator->setIterations($iterations);
        }

        $start = hrtime(true);
        [$processed, $error] = $this->settle($iterator->handle(static function (NatsMessage $message) use ($handled): void {
            $handled[] = $message->payload;
        }), $iterator);
        $elapsed = (hrtime(true) - $start) / 1e9;

        self::assertNull($processed, sprintf('handle() returned %s', var_export($processed, true)));
        self::assertInstanceOf(PermissionViolationException::class, $error, sprintf('handle() threw %s', self::describe($error)));
        self::assertSame(self::PULL, $error->getSubject());
        self::assertSame(
            'The server refused the pull to "' . self::PULL . '": Permissions Violation for Publish to "' . self::PULL
            . '". No message was delivered for it. Grant this connection\'s user permission to publish to "' . self::PULL . '".',
            $error->getMessage(),
        );
        self::assertLessThan(2.0, $elapsed, sprintf('handle() failed after %.3f s, with the pull deadline 31 s away', $elapsed));
        self::assertSame([], $handled->getArrayCopy());
        self::assertSame([], $onError->getArrayCopy(), 'onError is not called for the refusal');
        $pullsWritten = $iterations === null ? $depth : 1;
        self::assertSame(array_fill(0, $pullsWritten, false), self::afterRefusal($pulls), 'one pull per depth slot (one at a time in a finite run), none after the refusal was heard');
        self::assertSame($pullsWritten, $heard->count, 'the error listener heard each -ERR');
        self::assertSame(ConnectionState::Open, $client->state(), 'a refused run leaves the connection open');
        self::assertSame(['UNSUB ' . self::sidOf($pulls)], $server->controlLinesStartingWith('UNSUB '), 'the run released its inbox once');
        self::assertNoWatchLeft($client);
    }

    /** @return iterable<string, array{string}> */
    public static function deliveriesBeforeTheRefusal(): iterable
    {
        yield 'held by a pull still open: the -ERR answers a plain publish to the pull subject' => ['held'];
        yield 'delivered by an earlier pull, the next one refused' => ['delivered'];
    }

    /**
     * What the run received before the refusal reaches the handler first, and the run is refused all the same: m-1 is
     * held by a pull still open (batch 2), and the -ERR answers another fiber's plain publish() to the pull subject, or
     * m-1 is delivered by the first pull (batch 1) and the second pull is refused. The handler gets m-1, handle() then
     * throws the refusal, and no pull goes out after it. Unlike a fetch that holds a message, which goes on past an
     * -ERR for its subject, the run's next pull goes to the same subject from the same connection and would be refused
     * too. The run used to go on pulling: the held message reached the handler only at the pull's deadline, and the
     * delivered one was followed by a refused pull every expiry plus a second.
     */
    #[DataProvider('deliveriesBeforeTheRefusal')]
    public function testTheHandlerGetsWhatTheRunReceivedBeforeTheRefusal(string $case): void
    {
        [$server, $client, $heard] = $this->client();
        $pulls = $this->pullServer($server, $heard, static fn(string $subject, string $replyTo, int $sid, int $pull): array => match (true) {
            $pull === 1 => [self::messages($sid, 'm-1')],
            default => [self::refusal($subject)],
        });
        // Another fiber's plain publish to the pull subject: refused.
        $server->responder = self::refusingPlainPublishes($server->responder);
        $onError = self::log();
        $handled = self::log();
        $iterator = $client->jetStream()->pullConsumer('S', 'C')->setBatching($case === 'held' ? 2 : 1)->setDepth(1)->setExpiresMs(30_000)
            ->setOnError(static function (JetStreamException $error) use ($onError): void {
                $onError[] = $error->getMessage();
            });
        $run = $iterator->handle(static function (NatsMessage $message) use ($handled): void {
            $handled[] = $message->payload;
        });
        if ($case === 'held') {
            $this->waitUntil(static fn(): bool => count($pulls->pulls) === 1);
            $client->publish(self::PULL, 'not a pull')->await();
        }

        [, $error] = $this->settle($run, $iterator);

        self::assertInstanceOf(PermissionViolationException::class, $error, sprintf('handle() threw %s', self::describe($error)));
        self::assertSame(self::PULL, $error->getSubject());
        self::assertSame(['m-1'], $handled->getArrayCopy(), 'the handler got what the run received first');
        self::assertSame([], $onError->getArrayCopy());
        self::assertSame($case === 'held' ? [false] : [false, false], self::afterRefusal($pulls), 'no pull after the refusal');
        self::assertSame(1, $heard->count);
        self::assertSame(ConnectionState::Open, $client->state());
        self::assertNoWatchLeft($client);
    }

    /** @return iterable<string, array{?int}> */
    public static function runsThatWouldPullAgain(): iterable
    {
        yield 'an infinite run' => [null];
        yield 'a run of two iterations' => [2];
    }

    /**
     * Batch 1, depth 1, the first pull answered with m-1, and the refusal read by another fiber while the handler
     * waits on m-1 (the test's own processIncoming(), as an application's loop would): once the handler returns,
     * handle() throws the refusal with no pull written after it. The run used to write its next pull and wait for its
     * deadline, 31 s later.
     */
    #[DataProvider('runsThatWouldPullAgain')]
    public function testARefusalAnotherFiberReadsWhileTheHandlerWaitsEndsTheRunWithoutAnotherPull(?int $iterations): void
    {
        [$server, $client, $heard] = $this->client();
        $pulls = $this->pullServer($server, $heard, static fn(string $subject, string $replyTo, int $sid, int $pull): array => $pull === 1 ? [self::messages($sid, 'm-1')] : []);
        $handled = self::log();
        $gate = $this->gate();
        $onError = self::log();
        $iterator = $client->jetStream()->pullConsumer('S', 'C')->setBatching(1)->setDepth(1)->setExpiresMs(30_000)
            ->setOnError(static function (JetStreamException $error) use ($onError): void {
                $onError[] = $error->getMessage();
            });
        if ($iterations !== null) {
            $iterator->setIterations($iterations);
        }
        $run = $iterator->handle(static function (NatsMessage $message) use ($handled, $gate): void {
            $handled[] = $message->payload;
            $gate->getFuture()->await();
        });
        $this->waitUntil(static fn(): bool => $handled->getArrayCopy() === ['m-1']);
        $this->bringTheRefusal($client, $server, $heard);

        $gate->complete();
        [$processed, $error] = $this->settle($run, $iterator);

        self::assertNull($processed, sprintf('handle() returned %s', var_export($processed, true)));
        self::assertInstanceOf(PermissionViolationException::class, $error, sprintf('handle() threw %s', self::describe($error)));
        self::assertSame(self::PULL, $error->getSubject());
        self::assertSame([], $onError->getArrayCopy());
        self::assertSame([false], self::afterRefusal($pulls), 'no pull after the refusal');
        self::assertNoWatchLeft($client);
    }

    /**
     * A refusal read while the issue phase awaits a pull's write ends the generation there: batch 1, depth 3, the
     * second pull's write held up, like a socket under backpressure, while another fiber reads the -ERR. The held
     * write, which the transport had taken, completes, but the guard of the next pull's publication refuses the third
     * pull, and handle() throws the refusal once the write is released, with m-1, which the first pull brought, handed
     * over first. The run used to write the third pull too and read on for the deadlines; a guard that let the refusal
     * through wrote it as well.
     */
    public function testARefusalReadWhileAPullsWriteIsHeldUpIssuesNoFurtherPull(): void
    {
        [$server, $client, $heard] = $this->client();
        $this->resources()->onRelease($server->releaseStalledWrites(...), 'held pull write');
        $pulls = $this->pullServer($server, $heard, static fn(string $subject, string $replyTo, int $sid, int $pull): array => $pull === 1 ? [self::messages($sid, 'm-1')] : []);
        $server->afterWrite = static function (string $bytes) use ($server, $pulls): void {
            if (str_starts_with($bytes, 'PUB ' . self::PULL . ' ') && count($pulls->pulls) === 1) {
                $server->stallNextWriteContaining('PUB ' . self::PULL . ' ', 30.0);
            }
        };
        $handled = self::log();
        $iterator = $client->jetStream()->pullConsumer('S', 'C')->setBatching(1)->setDepth(3)->setExpiresMs(30_000);
        $run = $iterator->handle(static function (NatsMessage $message) use ($handled): void {
            $handled[] = $message->payload;
        });
        $this->waitUntil(static fn(): bool => $server->writesStalled() === 1);
        $this->bringTheRefusal($client, $server, $heard);

        $server->releaseStalledWrites();
        [, $error] = $this->settle($run, $iterator);

        self::assertInstanceOf(PermissionViolationException::class, $error, sprintf('handle() threw %s', self::describe($error)));
        self::assertSame(self::PULL, $error->getSubject());
        self::assertSame(['m-1'], $handled->getArrayCopy());
        self::assertSame([false, true], self::afterRefusal($pulls), 'the held write completed; no third pull');
        self::assertNoWatchLeft($client);
    }

    /**
     * Guard: a stop() made before the refusal is read keeps its precedence, as over a rejection of the inbox (#206).
     * The handler stops the run on m-1 and then reads the refusal: handle() returns 1, throws nothing, and no second
     * pull goes out.
     */
    public function testAStopMadeBeforeTheRefusalIsReadKeepsItsResult(): void
    {
        [$server, $client, $heard] = $this->client();
        $pulls = $this->pullServer($server, $heard, static fn(string $subject, string $replyTo, int $sid, int $pull): array => $pull === 1 ? [self::messages($sid, 'm-1')] : []);
        $iterator = $client->jetStream()->pullConsumer('S', 'C')->setBatching(1)->setDepth(1)->setExpiresMs(30_000);
        $run = $iterator->handle(function (NatsMessage $message) use ($iterator, $client, $server, $heard): void {
            $iterator->stop();
            $this->bringTheRefusal($client, $server, $heard);
        });

        [$processed, $error] = $this->settle($run, $iterator);

        self::assertNull($error, sprintf('handle() threw %s', self::describe($error)));
        self::assertSame(1, $processed);
        self::assertSame([false], self::afterRefusal($pulls));
        self::assertNoWatchLeft($client);
    }

    /**
     * Guard: a handler that throws once the refusal is recorded still ends the run with its own exception, as after a
     * rejection of the inbox (#206).
     */
    public function testAHandlerThatThrowsAfterTheRefusalStillEndsTheRunWithItsOwnException(): void
    {
        [$server, $client, $heard] = $this->client();
        $this->pullServer($server, $heard, static fn(string $subject, string $replyTo, int $sid, int $pull): array => $pull === 1 ? [self::messages($sid, 'm-1')] : []);
        $iterator = $client->jetStream()->pullConsumer('S', 'C')->setBatching(1)->setDepth(1)->setExpiresMs(30_000);
        $run = $iterator->handle(function (NatsMessage $message) use ($client, $server, $heard): void {
            $this->bringTheRefusal($client, $server, $heard);

            throw new \RuntimeException('the handler failed');
        });

        [, $error] = $this->settle($run, $iterator);

        self::assertInstanceOf(\RuntimeException::class, $error, sprintf('handle() threw %s', self::describe($error)));
        self::assertSame('the handler failed', $error->getMessage());
        self::assertNoWatchLeft($client);
    }

    /** @return iterable<string, array{?string, ?string, string}> */
    public static function prefixedContexts(): iterable
    {
        yield "jetStream(domain: 'hub')" => ['hub', null, '$JS.hub.API.CONSUMER.MSG.NEXT.S.C'];
        yield "jetStream(apiPrefix: 'acc.js')" => [null, 'acc.js', 'acc.js.CONSUMER.MSG.NEXT.S.C'];
    }

    /**
     * A run made through a context with a JetStream domain or an API prefix pulls on the prefixed subject, and the
     * watch takes that subject: refused there, handle() fails at once with the refusal, whose getSubject() is the
     * subject the run pulled on, prefix included.
     */
    #[DataProvider('prefixedContexts')]
    public function testARunThroughAPrefixedContextIsRefusedOnTheSubjectItPullsOn(?string $domain, ?string $apiPrefix, string $subject): void
    {
        [$server, $client, $heard] = $this->client();
        $pulls = $this->pullServer($server, $heard, static fn(string $pulled, string $replyTo, int $sid, int $pull): array => [self::refusal($pulled)], $subject);
        $iterator = $client->jetStream(domain: $domain, apiPrefix: $apiPrefix)->pullConsumer('S', 'C')->setBatching(1)->setDepth(1)
            ->setExpiresMs(30_000)->setIterations(1);

        [, $error] = $this->settle($iterator->handle(static function (NatsMessage $message): void {}), $iterator);

        self::assertCount(1, $pulls->pulls, 'the run pulled on the prefixed subject');
        self::assertInstanceOf(PermissionViolationException::class, $error, sprintf('handle() threw %s', self::describe($error)));
        self::assertSame($subject, $error->getSubject());
        self::assertNoWatchLeft($client);
    }

    /**
     * Of two runs in flight, on consumers C and D, the one whose pulls are refused fails at once, and the other gets
     * the message that comes after the -ERR and returns its count: the refusal is matched by subject. The refused run
     * used to return 0 at its pull's deadline.
     */
    public function testOnlyTheRunWhosePullsAreRefusedFails(): void
    {
        [$server, $client, $heard] = $this->client();
        /** @var list<string> $held */
        $held = [];
        $server->responder = static function (string $subject, ?string $replyTo) use ($server, &$held): array {
            $sid = $replyTo === null ? null : $server->sidFor($replyTo);
            if ($sid === null) {
                return [];
            }
            if ($subject === self::PULL) {
                // C's message is held back until D's pull is written, and then comes after its -ERR.
                $held = [self::messages($sid, 'm-1')];

                return [];
            }
            if ($subject === self::OTHER_PULL) {
                $frames = [self::refusal(self::OTHER_PULL), ...$held];
                $held = [];

                return $frames;
            }

            return [];
        };
        $js = $client->jetStream();
        $handled = self::log();
        $served = $js->pullConsumer('S', 'C')->setBatching(1)->setDepth(1)->setExpiresMs(30_000)->setIterations(1);
        $refused = $js->pullConsumer('S', 'D')->setBatching(1)->setDepth(1)->setExpiresMs(30_000)->setIterations(1);

        $servedRun = $served->handle(static function (NatsMessage $message) use ($handled): void {
            $handled[] = $message->payload;
        });
        $this->waitUntil(static fn(): bool => $server->controlLinesStartingWith('PUB ' . self::PULL . ' ') !== []);
        $refusedRun = $refused->handle(static function (NatsMessage $message): void {});

        [, $error] = $this->settle($refusedRun, $refused);
        [$processed, $servedError] = $this->settle($servedRun, $served);

        self::assertInstanceOf(PermissionViolationException::class, $error, sprintf('the refused run threw %s', self::describe($error)));
        self::assertSame(self::OTHER_PULL, $error->getSubject());
        self::assertNull($servedError, sprintf('the other run threw %s', self::describe($servedError)));
        self::assertSame(1, $processed);
        self::assertSame(['m-1'], $handled->getArrayCopy());
        self::assertSame(1, $heard->count);
        self::assertNoWatchLeft($client);
    }

    /**
     * A connected client over the scripted server, with no heartbeat and no reconnect, so that only the engine and the
     * test read; the error listener counts the publish refusals the connection reports.
     *
     * @return array{ReconnectingTransport, NatsClient, object{count: int}}
     */
    private function client(): array
    {
        $server = new ReconnectingTransport();
        $heard = new class {
            public int $count = 0;
        };
        $client = $this->own(new NatsClient(new NatsOptions(
            connectTimeoutMs: 500,
            requestTimeoutMs: 2_000,
            reconnectEnabled: false,
            errorListener: static function (\Throwable $error) use ($heard): void {
                if (str_contains($error->getMessage(), 'Permissions Violation for Publish to')) {
                    $heard->count++;
                }
            },
        ), $server));
        $client->connect()->await();

        return [$server, $client, $heard];
    }

    /**
     * The scripted server's side of the pull consumer: every pull to $subject is recorded, with the sid of the run
     * inbox its reply subject belongs to and whether the error listener had heard a refusal when the server received
     * it, and answered by $onPull, given the subject, the reply subject, that sid and the pull's number (1 for the
     * first).
     *
     * @param object{count: int} $heard
     * @param \Closure(string, string, int, int): list<string> $onPull
     * @return object{pulls: list<array{sid: int, afterRefusal: bool}>}
     */
    private function pullServer(ReconnectingTransport $server, object $heard, \Closure $onPull, string $subject = self::PULL): object
    {
        $record = new class {
            /** @var list<array{sid: int, afterRefusal: bool}> Each pull, in order. */
            public array $pulls = [];
        };
        $server->responder = static function (string $published, ?string $replyTo) use ($server, $heard, $onPull, $record, $subject): array {
            if ($replyTo === null || $published !== $subject) {
                return [];
            }

            $sid = $server->sidFor($replyTo);
            if ($sid === null) {
                return [];
            }

            $record->pulls[] = ['sid' => $sid, 'afterRefusal' => $heard->count > 0];

            return $onPull($published, $replyTo, $sid, count($record->pulls));
        };

        return $record;
    }

    /**
     * $responder, and a refusal for a publish to the pull subject without a reply subject: another fiber's plain
     * publish there.
     *
     * @param (\Closure(string, ?string, string): list<string>)|null $responder
     * @return \Closure(string, ?string, string): list<string>
     */
    private static function refusingPlainPublishes(?\Closure $responder): \Closure
    {
        return static function (string $subject, ?string $replyTo, string $body) use ($responder): array {
            if ($replyTo === null && $subject === self::PULL) {
                return [self::refusal(self::PULL)];
            }

            return $responder === null ? [] : $responder($subject, $replyTo, $body);
        };
    }

    /**
     * The server refuses a publish to the pull subject - as on a configuration reload that withdraws the permission -
     * and the caller's own reads meet the -ERR, until the error listener has heard it: the reads of whichever fiber
     * calls this, the handler's included.
     *
     * @param object{count: int} $heard
     */
    private function bringTheRefusal(NatsClient $client, ReconnectingTransport $server, object $heard): void
    {
        $server->pushFrame(self::refusal(self::PULL));
        $budget = new TimeoutCancellation(2);
        while ($heard->count === 0) {
            $client->processIncoming($budget)->await();
        }
    }

    /**
     * For each pull, whether the error listener had heard a refusal when the server received it.
     *
     * @param object{pulls: list<array{sid: int, afterRefusal: bool}>} $pulls
     * @return list<bool>
     */
    private static function afterRefusal(object $pulls): array
    {
        return array_map(static fn(array $pull): bool => $pull['afterRefusal'], $pulls->pulls);
    }

    /**
     * The sid of the first pull's run inbox.
     *
     * @param object{pulls: list<array{sid: int, afterRefusal: bool}>} $pulls
     */
    private static function sidOf(object $pulls): int
    {
        self::assertNotSame([], $pulls->pulls, 'the server received no pull');

        return $pulls->pulls[0]['sid'];
    }

    /**
     * What $run returned and what it threw. It is to end within 5 s; one still going then is stopped, ignored, and the
     * test failed, so that no run outlives the test.
     *
     * @param Future<int> $run
     * @return array{?int, ?\Throwable}
     */
    private function settle(Future $run, PullConsumerIterator $iterator): array
    {
        try {
            return [$run->await(new TimeoutCancellation(5)), null];
        } catch (CancelledException) {
            $run->ignore();
            $iterator->stop();
            self::fail('handle() was still waiting 5 s later, with the pull\'s deadline 31 s away');
        } catch (\Throwable $error) {
            return [null, $error];
        }
    }

    /** @param \Closure(): bool $condition */
    private function waitUntil(\Closure $condition, float $seconds = 2.0): void
    {
        $deadline = hrtime(true) + (int) ($seconds * 1e9);
        while (!$condition()) {
            if (hrtime(true) > $deadline) {
                self::fail('condition not reached within ' . $seconds . ' s');
            }

            delay(0.001);
        }
    }

    /** @return DeferredFuture<null> A gate a handler waits on, opened in tearDown at the latest. */
    private function gate(): DeferredFuture
    {
        /** @var DeferredFuture<null> $gate */
        $gate = new DeferredFuture();
        $this->gates[] = $gate;

        return $gate;
    }

    /** @return \ArrayObject<int, string> */
    private static function log(): \ArrayObject
    {
        /** @var \ArrayObject<int, string> $log */
        $log = new \ArrayObject();

        return $log;
    }

    /** One chunk of messages on a run's inbox, each as a real server delivers a pull's message. */
    private static function messages(int $sid, string ...$payloads): string
    {
        $chunk = '';
        foreach ($payloads as $payload) {
            $chunk .= ReconnectingTransport::msgFrame('evt.s', $sid, $payload, self::ACK_SUBJECT);
        }

        return $chunk;
    }

    private static function refusal(string $subject): string
    {
        return "-ERR 'Permissions Violation for Publish to \"" . $subject . "\"'\r\n";
    }

    private static function describe(?\Throwable $error): string
    {
        return $error === null ? 'nothing' : $error::class . ': ' . $error->getMessage();
    }

    /** No watch, with its refusal or refusal callback, nor a listing by its subject is left once every run has ended. */
    private static function assertNoWatchLeft(NatsClient $client): void
    {
        $connection = (new \ReflectionProperty(NatsClient::class, 'connection'))->getValue($client);
        self::assertInstanceOf(NatsConnection::class, $connection);
        foreach (['publishRefusalWatches', 'publishRefusalWatchesBySubject'] as $property) {
            $state = (new \ReflectionProperty(NatsConnection::class, $property))->getValue($connection);
            self::assertSame([], $state, $property . ' is empty once every run has ended');
        }
    }
}
