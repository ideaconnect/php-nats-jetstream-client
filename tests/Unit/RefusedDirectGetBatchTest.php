<?php

declare(strict_types=1);

namespace IDCT\NATS\Tests\Unit;

use Amp\CancelledException;
use Amp\DeferredCancellation;
use Amp\DeferredFuture;
use Amp\Future;
use Amp\TimeoutCancellation;
use IDCT\NATS\Connection\Enum\ConnectionEvent;
use IDCT\NATS\Connection\Enum\ConnectionState;
use IDCT\NATS\Connection\NatsConnection;
use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;
use IDCT\NATS\Core\NatsMessage;
use IDCT\NATS\Exception\JetStreamException;
use IDCT\NATS\Exception\PermissionViolationException;
use IDCT\NATS\Exception\TimeoutException;
use IDCT\NATS\Tests\Support\CompletionHoldingTransport;
use IDCT\NATS\Tests\Support\HeldUpDelivery;
use IDCT\NATS\Tests\Support\OwnsTestResources;
use IDCT\NATS\Tests\Support\ReconnectingTransport;
use IDCT\NATS\Tests\Support\WatchedTransport;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

use function Amp\async;
use function Amp\delay;

/**
 * A batched Direct Get whose request the server refuses for lack of permission fails at once (#260). nats-server
 * answers a PUB to "$JS.API.DIRECT.GET.<stream>" by a user who may not publish there with
 * "-ERR 'Permissions Violation for Publish to "<subject>"'" and keeps the connection open: the request reaches no
 * stream, so no reply ever comes for it. directGetBatch() publishes with an inbox of its own, not through request(), so
 * 2.30.0's refusal of requests did not reach it: it waited out its no-progress interval, its expiry plus a second, and
 * threw the JetStreamException of a stalled batch, and KV getAll() and Object Store list(), which read through it on
 * every server since 2.37.0 (#272), did the same after 6 s, where get() and info() of the same user failed at once.
 * The connection now watches the request's subject while the call runs ({@see NatsConnection::watchPublishRefusal()},
 * as for a pull since #264), and the call fails with a {@see PermissionViolationException} naming the subject, which
 * is not a JetStreamException, so neither fallback of getAll() and list() takes it: they catch the
 * UnsupportedFeatureException of a server without batched Direct Get and a 503. A call that has received a reply is
 * not refused: the reply shows that its own publish got through, so the -ERR answered another publish, and the call
 * goes on to its end-of-batch marker (as #258 rules for requestMany()).
 *
 * Over `tests/Support/ReconnectingTransport.php`, seen through `tests/Support/WatchedTransport.php` and
 * `tests/Support/CompletionHoldingTransport.php`, with an application read loop as the other reader where a test needs
 * one: the responder answers each PUB the client writes. Each call has a 3 s expiry, so a 4 s no-progress interval,
 * unless a test says otherwise. Each regression test fails on the code before the fix, the call ending only at that
 * interval with the stall; a guard passes on both. The tests that hold a write's completion, or a delivery in an
 * earlier subscription's handler (`tests/Support/HeldUpDelivery.php`), assert the call's result while the hold is still
 * in place, so the order of events decides, not time. A refusal read by another fiber's read is covered in
 * MuxInboxDropWakeupTest.
 */
final class RefusedDirectGetBatchTest extends TestCase
{
    use OwnsTestResources;

    private const STREAM = 'ORDERS';
    private const DIRECT_GET = '$JS.API.DIRECT.GET.ORDERS';
    private const OTHER_DIRECT_GET = '$JS.API.DIRECT.GET.OTHER';
    /** The scripted server's INFO, naming a cluster member the client has not heard of: a DiscoveredServers event. */
    private const INFO_WITH_A_NEW_MEMBER = 'INFO {"server_id":"S1","server_name":"n1","version":"2.12.0","jetstream":true,"max_payload":1048576,"headers":true,"connect_urls":["127.0.0.1:14299"]}' . "\r\n";

    protected function tearDown(): void
    {
        $this->releaseOwnedResources();
    }

    /**
     * The issue's shape: the call fails within 0.5 s of its 4 s interval with the server's refusal, which names the
     * subject and the permission needed, and leaves the connection open, its inbox unsubscribed and no watch behind.
     * It used to fail at the end of the interval with the JetStreamException "Direct Get batch for stream "ORDERS"
     * stalled: no progress for 4000 ms".
     */
    public function testADirectGetBatchWhoseRequestTheServerRefusesFailsAtOnce(): void
    {
        $refusalsHeard = 0;
        [$server, , , $client] = $this->connectOverTheScriptedServer(errorListener: self::refusalCounter($refusalsHeard));
        $server->responder = static fn(string $subject, ?string $replyTo): array => $subject === self::DIRECT_GET ? [self::refusal(self::DIRECT_GET)] : [];

        $start = hrtime(true);
        [, $failure] = self::settle($client->jetStream()->directGetBatch(self::STREAM, ['batch' => 2, 'seq' => 1], 3_000));
        $elapsed = (hrtime(true) - $start) / 1e9;

        self::assertInstanceOf(PermissionViolationException::class, $failure, sprintf('the call ended after %.3f s with %s', $elapsed, self::describe($failure)));
        self::assertSame(self::DIRECT_GET, $failure->getSubject());
        self::assertSame(
            'The server refused the Direct Get batch request to "' . self::DIRECT_GET . '": Permissions Violation for Publish to "'
            . self::DIRECT_GET . '". No message was delivered for it. Grant this connection\'s user permission to publish to "'
            . self::DIRECT_GET . '".',
            $failure->getMessage(),
            'the message carries the server\'s text, without its quotes, and names the permission needed',
        );
        self::assertLessThan(0.5, $elapsed, sprintf('the call failed after %.3f s, with a 4 s interval', $elapsed));
        self::assertSame(1, $refusalsHeard, 'the error listener heard the -ERR');
        self::assertSame(ConnectionState::Open, $client->state(), 'a refused call leaves the connection open');
        self::assertCount(1, $server->controlLinesStartingWith('PUB ' . self::DIRECT_GET . ' _INBOX.'), 'the call published its request once');
        self::assertContains('UNSUB ' . self::callSid($server), $server->controlLinesStartingWith('UNSUB '), 'the call unsubscribed its inbox');
        self::assertNoWatchLeft($client);
    }

    /** @return iterable<string, array{?string, ?string, string}> */
    public static function prefixedContexts(): iterable
    {
        yield "jetStream(domain: 'hub')" => ['hub', null, '$JS.hub.API.DIRECT.GET.ORDERS'];
        yield "jetStream(apiPrefix: 'acc.js')" => [null, 'acc.js', 'acc.js.DIRECT.GET.ORDERS'];
    }

    /**
     * A call made through a context with a JetStream domain or an API prefix publishes to the prefixed subject, and
     * the watch takes that subject: refused there, the call fails at once with the refusal, whose getSubject() is the
     * subject it published to, prefix included.
     */
    #[DataProvider('prefixedContexts')]
    public function testADirectGetBatchThroughAPrefixedContextIsRefusedOnTheSubjectItPublishedTo(?string $domain, ?string $apiPrefix, string $subject): void
    {
        [$server, , , $client] = $this->connectOverTheScriptedServer();
        $server->responder = static fn(string $published, ?string $replyTo): array => $published === $subject ? [self::refusal($subject)] : [];

        $start = hrtime(true);
        [, $failure] = self::settle($client->jetStream(domain: $domain, apiPrefix: $apiPrefix)->directGetBatch(self::STREAM, ['batch' => 2, 'seq' => 1], 3_000));
        $elapsed = (hrtime(true) - $start) / 1e9;

        self::assertCount(1, $server->controlLinesStartingWith('PUB ' . $subject . ' '), 'the request went out on the prefixed subject');
        self::assertInstanceOf(PermissionViolationException::class, $failure, sprintf('the call ended after %.3f s with %s', $elapsed, self::describe($failure)));
        self::assertSame($subject, $failure->getSubject());
        self::assertLessThan(0.5, $elapsed, sprintf('the call failed after %.3f s, with a 4 s interval', $elapsed));
        self::assertSame(ConnectionState::Open, $client->state());
        self::assertNoWatchLeft($client);
    }

    /**
     * Of two calls in flight, the one to the refused subject fails at once, and the other, to another stream, gets its
     * batch, which the server sends after the -ERR. A call made afterwards gets its batch too: nothing was latched, and
     * the connection stayed open. Also a guard of the match by subject: a variant that refused every watch on any
     * refusal fails the other call too.
     */
    public function testOnlyTheDirectGetBatchToTheRefusedSubjectFails(): void
    {
        [$server, , , $client] = $this->connectOverTheScriptedServer();
        /** @var list<string> $held */
        $held = [];
        $server->responder = static function (string $subject, ?string $replyTo) use ($server, &$held): array {
            if ($replyTo === null) {
                return [];
            }
            if ($subject === self::OTHER_DIRECT_GET) {
                $batch = self::batchFrames($replyTo, (int) $server->sidFor($replyTo), ['other']);
                if ($held === [] && $server->controlLinesStartingWith('PUB ' . self::DIRECT_GET . ' ') === []) {
                    // Held back until the refused call is written, to come after its -ERR.
                    $held = [$batch];

                    return [];
                }

                return [$batch];
            }
            if ($subject === self::DIRECT_GET) {
                $frames = [self::refusal(self::DIRECT_GET), ...$held];
                $held = [];

                return $frames;
            }

            return [];
        };
        $js = $client->jetStream();

        $start = hrtime(true);
        $other = $js->directGetBatch('OTHER', ['batch' => 1, 'seq' => 1], 3_000);
        $other->ignore();
        $this->waitUntil(static fn(): bool => $server->controlLinesStartingWith('PUB ' . self::OTHER_DIRECT_GET . ' ') !== []);
        $refused = $js->directGetBatch(self::STREAM, ['batch' => 1, 'seq' => 1], 3_000);
        $refused->ignore();

        [, $failure] = self::settle($refused);
        self::assertInstanceOf(PermissionViolationException::class, $failure, self::describe($failure));
        self::assertSame(['other'], self::payloads($other->await(new TimeoutCancellation(5))));
        self::assertLessThan(0.5, (hrtime(true) - $start) / 1e9, 'both ended well before their 4 s interval');
        self::assertSame(['other'], self::payloads($js->directGetBatch('OTHER', ['batch' => 1, 'seq' => 1], 3_000)->await(new TimeoutCancellation(5))));
        self::assertNoWatchLeft($client);
    }

    /** @return iterable<string, array{string}> */
    public static function refusalsAroundTheFirstReply(): iterable
    {
        yield "the -ERR behind r-1: another fiber's plain publish to the Direct Get subject, refused" => ['behind'];
        yield 'the -ERR ahead of r-1, in one chunk' => ['ahead'];
    }

    /**
     * A call that has received a reply is not refused by an -ERR for its subject: the reply shows that its own publish
     * got through, and the call publishes once, so the -ERR answered another publish to the subject (as #258 rules for
     * requestMany(), and #264 for a pull that holds a message). A batch of 2 gets r-1 and an -ERR refusing its subject,
     * and r-2 with the end-of-batch marker is sent only once the error listener has heard the -ERR: the call returns
     * both, throws nothing and leaves no watch, well within its 4 s interval, and the connection stays open. The -ERR
     * answers another fiber's plain publish() to the subject, behind r-1, or comes ahead of r-1 in one chunk. A guard:
     * the code before the fix did not look at the -ERR at all, and it keeps a fix from ending a batch that is under way.
     */
    #[DataProvider('refusalsAroundTheFirstReply')]
    public function testADirectGetBatchThatHasAReplyGoesOnPastARefusalOfItsSubjectToItsEndMarker(string $order): void
    {
        /** @var ?\Closure(): void $sendTheRest */
        $sendTheRest = null;
        $refusalsHeard = 0;
        [$server, , , $client] = $this->connectOverTheScriptedServer(
            errorListener: static function (\Throwable $error) use (&$sendTheRest, &$refusalsHeard): void {
                if (!str_contains($error->getMessage(), 'Permissions Violation for Publish to')) {
                    return;
                }

                $refusalsHeard++;
                if ($refusalsHeard === 1 && $sendTheRest !== null) {
                    $sendTheRest();
                }
            },
        );
        $server->responder = static function (string $subject, ?string $replyTo) use ($server, $order): array {
            if ($subject !== self::DIRECT_GET) {
                return [];
            }
            if ($replyTo === null) {
                // Another fiber's plain publish to the Direct Get subject: refused.
                return [self::refusal(self::DIRECT_GET)];
            }

            $first = self::reply($replyTo, (int) $server->sidFor($replyTo), 1, 'r-1', 1);

            return [$order === 'ahead' ? self::refusal(self::DIRECT_GET) . $first : $first];
        };
        $sendTheRest = static function () use ($server): void {
            $replyTo = self::replySubjectOfTheCall($server);
            $sid = (int) $server->sidFor($replyTo);
            $server->pushFrame(self::reply($replyTo, $sid, 2, 'r-2', 0) . self::endOfBatch($replyTo, $sid));
        };

        $start = hrtime(true);
        $call = $client->jetStream()->directGetBatch(self::STREAM, ['batch' => 2, 'seq' => 1], 3_000);
        $call->ignore();
        if ($order === 'behind') {
            $this->waitUntil(static fn(): bool => $server->controlLinesStartingWith('PUB ' . self::DIRECT_GET . ' ') !== []);
            $client->publish(self::DIRECT_GET, 'not a Direct Get')->await();
        }
        [$messages, $failure] = self::settle($call);
        $elapsed = (hrtime(true) - $start) / 1e9;

        self::assertNull($failure, sprintf('the call ended after %.3f s with %s', $elapsed, self::describe($failure)));
        self::assertSame(['r-1', 'r-2'], self::payloads($messages), 'the call went on past the -ERR to its end-of-batch marker');
        self::assertSame(1, $refusalsHeard, 'the error listener heard the -ERR');
        self::assertLessThan(0.5, $elapsed, sprintf('the call returned after %.3f s, with a 4 s interval', $elapsed));
        self::assertSame(ConnectionState::Open, $client->state(), 'a refusal of another publish leaves the connection open');
        self::assertCount(1, $server->controlLinesStartingWith('PUB ' . self::DIRECT_GET . ' _INBOX.'), 'the call published its request once');
        self::assertNoWatchLeft($client);
    }

    /**
     * A call nothing refuses or answers still stalls at the end of its no-progress interval: the watch changes
     * nothing for it. A guard, which keeps the stall from turning into the refusal; on the code before the fix only
     * the check of the watch state fails, since it does not exist there.
     */
    public function testAnUnansweredDirectGetBatchStillStalls(): void
    {
        [$server, , , $client] = $this->connectOverTheScriptedServer();
        $server->responder = static fn(string $subject, ?string $replyTo): array => [];

        [, $failure] = self::settle($client->jetStream()->directGetBatch(self::STREAM, ['batch' => 2, 'seq' => 1], 200));

        self::assertInstanceOf(JetStreamException::class, $failure, self::describe($failure));
        self::assertStringContainsString('Direct Get batch for stream "ORDERS" stalled: no progress for 1200 ms', $failure->getMessage());
        self::assertNoWatchLeft($client);
    }

    /**
     * The call's PUB has reached the server, which refused it, but the call's writer is not resumed yet: the PUB's
     * completion is held. The application's read loop, the only reader, brings the -ERR. The call, suspended in its
     * publish, fails with the refusal while the PUB's completion is still held, within 0.5 s of its 4 s interval, and
     * leaves the connection open, its inbox unsubscribed and no watch behind. The refusal cancels the call's wait for
     * its publish, as it cancels a pull fetch's (review of #264): a variant without that waits until the interval runs
     * out and stalls.
     */
    public function testADirectGetBatchSuspendedInItsPublishFailsAtOnceWhenAnotherFibersReadBringsTheRefusal(): void
    {
        [$server, $watched, $holding, $client] = $this->connectOverTheScriptedServer();
        $server->responder = static fn(string $subject, ?string $replyTo): array => $subject === self::DIRECT_GET ? [self::refusal(self::DIRECT_GET)] : [];
        [$stop, $loop] = $this->startReadLoop($client);
        $this->awaitRead($watched);

        try {
            $holding->holdCompletionOfNextWriteContaining('PUB ' . self::DIRECT_GET . ' ', 5.0);
            $start = hrtime(true);
            [, $failure] = self::settle($client->jetStream()->directGetBatch(self::STREAM, ['batch' => 2, 'seq' => 1], 3_000));
            $elapsed = (hrtime(true) - $start) / 1e9;

            // Before the PUB's writer is let go.
            self::assertSame(1, $holding->completionsHeld(), "the PUB's completion was still held when the call ended");
            self::assertInstanceOf(PermissionViolationException::class, $failure, sprintf('the call ended after %.3f s with %s', $elapsed, self::describe($failure)));
            self::assertSame(self::DIRECT_GET, $failure->getSubject());
            self::assertLessThan(0.5, $elapsed, sprintf('the call failed after %.3f s, with a 4 s interval', $elapsed));
            self::assertSame(ConnectionState::Open, $client->state(), 'a refused call leaves the connection open');
            self::assertContains('UNSUB ' . self::callSid($server), $server->controlLinesStartingWith('UNSUB '), 'the call unsubscribed its inbox');
            self::assertNoWatchLeft($client);
        } finally {
            $holding->releaseHeldCompletions();
            $stop->cancel();
            $loop->await();
        }
    }

    /** @return iterable<string, array{string}> */
    public static function theEndOfBatchMarkerAndTheRefusalOrders(): iterable
    {
        yield 'the end-of-batch marker ahead of the refusal' => ['marker-then-refusal'];
        yield 'the refusal ahead of the end-of-batch marker' => ['refusal-then-marker'];
    }

    /**
     * Guard: a mutant of the publish-wait check in `JetStreamContext::directGetBatch()` (review of #310),
     * `if ($done && !($this->client->publishRefusalOf($sid) === null))`, passes the whole unit suite. The call's own
     * PUB write reaches the server, but its completion is held, so the wait for it is still pending when the
     * application's read loop takes one chunk carrying a reply, the end-of-batch marker and a refusal of the
     * subject, in either order. The reply shows that the call's own publish got through, so the refusal answers
     * another publish and the batch is not refused: the call returns `['r-1']` and throws nothing, with the PUB's
     * completion still held and no watch left. The fixed check reads this from inside the publish wait's
     * TimeoutException handler once `$done` is already true, so `!$done` is false and it does not throw there; the
     * mutant negates both sides instead and reads "`$done` and a refusal is recorded", which is true here too, so it
     * throws the stall. A guard: it passes on 2.38.0's code as well (before #310), since no test today stages this
     * chunk.
     */
    #[DataProvider('theEndOfBatchMarkerAndTheRefusalOrders')]
    public function testADirectGetBatchThatEndsWithAReplyWhileItsOwnPublishIsStillPendingIsNotRefusedByTheSameChunk(string $order): void
    {
        [$server, $watched, $holding, $client] = $this->connectOverTheScriptedServer();
        $server->responder = static function (string $subject, ?string $replyTo) use ($server, $order): array {
            if ($subject !== self::DIRECT_GET || $replyTo === null) {
                return [];
            }
            $sid = (int) $server->sidFor($replyTo);
            $reply = self::reply($replyTo, $sid, 1, 'r-1', 1);
            $end = self::endOfBatch($replyTo, $sid);
            $refusal = self::refusal(self::DIRECT_GET);

            return [$order === 'marker-then-refusal' ? $reply . $end . $refusal : $refusal . $reply . $end];
        };
        [$stop, $loop] = $this->startReadLoop($client);
        $this->awaitRead($watched);

        try {
            $holding->holdCompletionOfNextWriteContaining('PUB ' . self::DIRECT_GET . ' ', 5.0);
            [$messages, $failure] = self::settle($client->jetStream()->directGetBatch(self::STREAM, ['batch' => 2, 'seq' => 1], 3_000));

            self::assertNull($failure, self::describe($failure));
            self::assertSame(['r-1'], self::payloads($messages), 'the call went on to its end-of-batch marker');
            self::assertSame(1, $holding->completionsHeld(), "the PUB's completion was still held when the call returned");
            self::assertNoWatchLeft($client);
        } finally {
            $holding->releaseHeldCompletions();
            $stop->cancel();
            $loop->await();
        }
    }

    /**
     * Guard: the same mutant of the publish-wait check in `JetStreamContext::directGetBatch()` also passes with
     * nothing answering the call at all. The PUB's completion is held past the 200 ms `expiresMs` (a 1.2 s
     * no-progress interval), so the
     * publish wait's own TimeoutException - not a refusal, not an end-of-batch marker - ends the wait, and the fixed
     * check (`$done` false, no refusal recorded) throws the stall there, with that TimeoutException as its previous.
     * The mutant's condition is false at that point too, so it falls through to the loop below instead, which throws
     * the same stall message at once, from the loop's budget check, which passes no previous: the call still
     * fails, so only the `getPrevious()` assertion tells the two apart (as `testAnUnansweredDirectGetBatchStillStalls`
     * does not stage this). A guard: it passes on 2.38.0's code as well (before #310).
     */
    public function testADirectGetBatchThatStallsWhileItsOwnPublishIsStillPendingCarriesThePublishWaitsTimeout(): void
    {
        [$server, $watched, $holding, $client] = $this->connectOverTheScriptedServer();
        $server->responder = static fn(string $subject, ?string $replyTo): array => [];
        [$stop, $loop] = $this->startReadLoop($client);
        $this->awaitRead($watched);

        try {
            $holding->holdCompletionOfNextWriteContaining('PUB ' . self::DIRECT_GET . ' ', 5.0);
            [, $failure] = self::settle($client->jetStream()->directGetBatch(self::STREAM, ['batch' => 2, 'seq' => 1], 200));

            self::assertInstanceOf(JetStreamException::class, $failure, self::describe($failure));
            self::assertStringContainsString('Direct Get batch for stream "ORDERS" stalled: no progress for 1200 ms', $failure->getMessage());
            self::assertInstanceOf(TimeoutException::class, $failure->getPrevious(), 'the publish wait\'s own timeout is the stall\'s previous');
            self::assertSame(1, $holding->completionsHeld(), "the PUB's completion was still held when the call failed");
            self::assertNoWatchLeft($client);
        } finally {
            $holding->releaseHeldCompletions();
            $stop->cancel();
            $loop->await();
        }
    }

    /**
     * The call meets the refusal in its own read, and the UNSUB it then writes for its inbox reaches the server, but
     * the UNSUB's completion is held. The call fails with the refusal within 0.5 s of its 4 s interval, with the inbox
     * released locally, and the UNSUB then goes out in the background, its completion still held: once the refusal is
     * known the call no longer waits for that completion, as a refused pull fetch does not (review of #264).
     */
    public function testARefusedDirectGetBatchDoesNotWaitForItsUnsubToComplete(): void
    {
        [$server, , $holding, $client] = $this->connectOverTheScriptedServer();
        $server->responder = static fn(string $subject, ?string $replyTo): array => $subject === self::DIRECT_GET ? [self::refusal(self::DIRECT_GET)] : [];

        try {
            $holding->holdCompletionOfNextWriteContaining('UNSUB ', 5.0);
            $start = hrtime(true);
            [, $failure] = self::settle($client->jetStream()->directGetBatch(self::STREAM, ['batch' => 2, 'seq' => 1], 3_000));
            $elapsed = (hrtime(true) - $start) / 1e9;

            // Before the UNSUB's writer is let go: the call did not wait for it.
            self::assertInstanceOf(PermissionViolationException::class, $failure, sprintf('the call ended after %.3f s with %s', $elapsed, self::describe($failure)));
            self::assertLessThan(0.5, $elapsed, sprintf('the call failed after %.3f s, with a 4 s interval', $elapsed));
            $sid = self::callSid($server);
            $subscriptions = (new \ReflectionProperty(NatsConnection::class, 'subscriptionMeta'))->getValue(self::connectionOf($client));
            self::assertIsArray($subscriptions);
            self::assertArrayNotHasKey($sid, $subscriptions, 'the inbox was released locally');
            self::assertNoWatchLeft($client);
            // The UNSUB goes out in the background, and its completion is still held.
            $this->waitUntil(static fn(): bool => in_array('UNSUB ' . $sid, $server->controlLinesStartingWith('UNSUB '), true) && $holding->completionsHeld() === 1);
        } finally {
            $holding->releaseHeldCompletions();
        }
    }

    /** @return iterable<string, array{list<string>, array{?list<string>, ?int}}> */
    public static function framesQueuedAheadOfTheRefusal(): iterable
    {
        yield 'a reply and the end-of-batch marker' => [['reply', 'end'], [['r-1'], null]];
        yield 'the end-of-batch marker alone' => [['end'], [[], null]];
        yield 'a 404 No Results' => [['404'], [null, 404]];
    }

    /**
     * The application's read takes one chunk with a message for an earlier subscription, frames for the call's inbox
     * and the -ERR refusing the request. Its delivery is held up in the earlier subscription's handler (the gate), so
     * the call's frames wait in its queue, behind the handler, when the -ERR has woken the call's read, parked on the
     * socket. The call delivers what is queued for its inbox before it settles the refusal, and the usual rules then
     * decide, while the gate is still held: a reply and the end marker return the reply, the end marker alone returns
     * an empty batch, and a 404 is thrown as the JetStreamException(404) it is. A variant that settled the refusal
     * without that delivery threw the PermissionViolationException and lost them; the code before the fix ended only
     * once the gate was let go.
     *
     * The chunk opens with an INFO that names a new cluster member, and the application's DiscoveredServers listener
     * holds its dispatch there until the call's read has taken the socket, as in RefusedPullTest.
     *
     * @param list<string> $queued
     * @param array{?list<string>, ?int} $expected The payloads returned, or the code thrown.
     */
    #[DataProvider('framesQueuedAheadOfTheRefusal')]
    public function testWhatIsQueuedForTheDirectGetBatchAheadOfTheRefusalIsDeliveredBeforeItIsSettled(array $queued, array $expected): void
    {
        /** @var DeferredFuture<null> $letTheDispatchGo */
        $letTheDispatchGo = new DeferredFuture();
        $dispatchHeld = false;
        $this->resources()->onRelease(static function () use ($letTheDispatchGo): void {
            if (!$letTheDispatchGo->isComplete()) {
                $letTheDispatchGo->complete();
            }
        }, 'held DiscoveredServers listener');
        [$server, $watched, , $client] = $this->connectOverTheScriptedServer(
            connectionListener: static function (ConnectionEvent $event) use ($letTheDispatchGo, &$dispatchHeld): void {
                if ($event !== ConnectionEvent::DiscoveredServers) {
                    return;
                }

                $dispatchHeld = true;
                $letTheDispatchGo->getFuture()->await(new TimeoutCancellation(5));
            },
        );
        // Nothing answers the request: what comes for it comes in the chunk below.
        $server->responder = static fn(string $subject, ?string $replyTo): array => [];
        $gate = new HeldUpDelivery(5.0);
        $this->resources()->onRelease(static function () use ($gate): void {
            $gate->end('the test resource scope');
        }, 'held handler');
        // Subscribed ahead of the call's inbox, so its sid is the lower one: the inbox's delivery waits behind its handler.
        $slowSid = $client->subscribe('slow', $gate->handler())->await();
        [$stop, $loop] = $this->startReadLoop($client);
        $this->awaitRead($watched);

        try {
            $call = $client->jetStream()->directGetBatch(self::STREAM, ['batch' => 2, 'seq' => 1], 3_000);
            $call->ignore();
            $this->waitUntil(static fn(): bool => $server->controlLinesStartingWith('PUB ' . self::DIRECT_GET . ' ') !== []);
            $replyTo = self::replySubjectOfTheCall($server);
            $inboxSid = (int) $server->sidFor($replyTo);
            self::assertGreaterThan($slowSid, $inboxSid);

            $frames = ReconnectingTransport::msgFrame('slow', $slowSid, 's') . self::framesForTheCall($queued, $replyTo, $inboxSid);

            // The application's read takes the chunk, and its dispatch is held in the DiscoveredServers listener of the
            // INFO ahead of the frames until the call's read has taken the socket. Then the dispatch goes on, meets the
            // -ERR, and the delivery stops in the gate's handler.
            $reading = self::nextRead($watched);
            $server->pushFrame(self::INFO_WITH_A_NEW_MEMBER . $frames . self::refusal(self::DIRECT_GET));
            $this->waitUntil(static function () use ($reading, &$dispatchHeld): bool {
                return $reading->isComplete() && $dispatchHeld;
            });
            $watched->onRead = null;
            $letTheDispatchGo->complete();
            $gate->began->getFuture()->await(new TimeoutCancellation(2));

            [$messages, $failure] = self::settle($call);

            // Before the gate is released.
            self::assertTrue($gate->held, "the delivery was still held up in the earlier subscription's handler when the call ended");
            [$payloads, $code] = $expected;
            if ($code !== null) {
                self::assertInstanceOf(JetStreamException::class, $failure, self::describe($failure));
                self::assertSame($code, $failure->getCode());
            } else {
                self::assertNull($failure, self::describe($failure));
                self::assertSame($payloads, self::payloads($messages));
            }
            self::assertNoWatchLeft($client);
        } finally {
            $gate->end('the test');
            if (!$letTheDispatchGo->isComplete()) {
                $letTheDispatchGo->complete();
            }
            $stop->cancel();
            $loop->await();
        }
    }

    /** @return iterable<string, array{string}> */
    public static function bucketReads(): iterable
    {
        yield 'KeyValueBucket::getAll()' => ['kv'];
        yield 'ObjectStoreBucket::list()' => ['os'];
    }

    /**
     * KV getAll() and Object Store list() read the bucket's latest records with one batched Direct Get (#110), which
     * they send to every server since 2.37.0 (#272). For a user denied Direct Get they fail at once with the refusal,
     * which names the bucket stream's Direct Get subject, and take no fallback: the request went out once, and no
     * per-subject Direct Get nor a leader read followed (their fallbacks take only an UnsupportedFeatureException and
     * a JetStreamException with code 503). They used to wait 6 s for the stall, where get() and info() of the same user
     * failed at once (since 2.30.0). The scripted server is 2.12.0 and answers the bucket's STREAM.INFO with one
     * subject.
     */
    #[DataProvider('bucketReads')]
    public function testABucketReadOfAUserDeniedDirectGetFailsAtOnceWithTheRefusal(string $bucket): void
    {
        [$server, , , $client] = $this->connectOverTheScriptedServer();
        $stream = $bucket === 'kv' ? 'KV_B' : 'OBJ_B';
        $directGet = '$JS.API.DIRECT.GET.' . $stream;
        $subject = $bucket === 'kv' ? '$KV.B.a' : '$O.B.M.' . rtrim(strtr(base64_encode('o1'), '+/', '-_'), '=');
        $server->responder = static function (string $published, ?string $replyTo) use ($server, $stream, $directGet, $subject): array {
            if ($published === $directGet) {
                return [self::refusal($directGet)];
            }
            if ($published === '$JS.API.STREAM.INFO.' . $stream && $replyTo !== null) {
                return $server->replyFrame($replyTo, json_encode([
                    'config' => ['name' => $stream, 'allow_direct' => true],
                    'state' => ['messages' => 1, 'subjects' => [$subject => 1]],
                ], JSON_THROW_ON_ERROR));
            }

            return [];
        };
        $js = $client->jetStream();

        $start = hrtime(true);
        $read = $bucket === 'kv' ? $js->keyValue('B')->getAll() : $js->objectStore('B')->list();
        [, $failure] = self::settle($read, 8);
        $elapsed = (hrtime(true) - $start) / 1e9;

        self::assertInstanceOf(PermissionViolationException::class, $failure, sprintf('the read ended after %.3f s with %s', $elapsed, self::describe($failure)));
        self::assertSame($directGet, $failure->getSubject());
        self::assertLessThan(2.5, $elapsed, sprintf('the read failed after %.3f s, with a 6 s interval', $elapsed));
        self::assertCount(1, $server->controlLinesStartingWith('PUB $JS.API.DIRECT.GET.'), 'one batched Direct Get, and no per-subject fallback');
        self::assertSame([], $server->controlLinesStartingWith('PUB $JS.API.STREAM.MSG.GET.'), 'no leader read');
        self::assertSame(ConnectionState::Open, $client->state());
        self::assertNoWatchLeft($client);
    }

    /**
     * A client over the scripted server, seen through a WatchedTransport, which tells when a read takes the socket,
     * and a CompletionHoldingTransport, which holds a writer after its bytes reached the server. No heartbeat, and no
     * reconnect: nothing writes or reads but the test's operations. The holds are let go when the test ends, whatever
     * ended it.
     *
     * @param (\Closure(ConnectionEvent, ?\Throwable): void)|null $connectionListener
     * @param (\Closure(\Throwable): void)|null $errorListener
     * @return array{ReconnectingTransport, WatchedTransport, CompletionHoldingTransport, NatsClient}
     */
    private function connectOverTheScriptedServer(?\Closure $connectionListener = null, ?\Closure $errorListener = null): array
    {
        $server = new ReconnectingTransport();
        $watched = new WatchedTransport($server);
        $holding = new CompletionHoldingTransport($watched);
        $this->resources()->onRelease($holding->releaseHeldCompletions(...), 'held write completions');
        $client = $this->own(new NatsClient(new NatsOptions(
            connectTimeoutMs: 500,
            requestTimeoutMs: 5_000,
            reconnectEnabled: false,
            connectionListener: $connectionListener,
            errorListener: $errorListener,
        ), $holding));
        $client->connect()->await();

        return [$server, $watched, $holding, $client];
    }

    /**
     * An error listener that counts the publish refusals the connection reports.
     *
     * @return \Closure(\Throwable): void
     */
    private static function refusalCounter(int &$heard): \Closure
    {
        return static function (\Throwable $error) use (&$heard): void {
            if (str_contains($error->getMessage(), 'Permissions Violation for Publish to')) {
                $heard++;
            }
        };
    }

    /**
     * An application loop that keeps a read on the socket, as a consumer's does, and reads on past whatever a read
     * throws. Stop it with the cancellation, then await the future. Owned by the test, so that a test that fails before
     * it stops the loop still leaves nothing reading.
     *
     * @return array{DeferredCancellation, Future<void>}
     */
    private function startReadLoop(NatsClient $client): array
    {
        $stop = new DeferredCancellation();
        $loop = async(static function () use ($client, $stop): void {
            while (!$stop->isCancelled()) {
                try {
                    $client->processIncoming($stop->getCancellation())->await();
                } catch (CancelledException) {
                    return;
                } catch (\Throwable) {
                    delay(0.001);
                }
            }
        });

        return [$stop, $this->resources()->ownOperation($loop, $stop->cancel(...), 'application read loop')];
    }

    /** Waits until a read takes the socket of $watched. */
    private function awaitRead(WatchedTransport $watched): void
    {
        self::nextRead($watched)->getFuture()->await(new TimeoutCancellation(2));
        $watched->onRead = null;
    }

    /**
     * Completed when the next read takes the socket of $watched.
     *
     * @return DeferredFuture<null>
     */
    private static function nextRead(WatchedTransport $watched): DeferredFuture
    {
        /** @var DeferredFuture<null> $reading */
        $reading = new DeferredFuture();
        $watched->onRead = static function () use ($reading): void {
            if (!$reading->isComplete()) {
                $reading->complete();
            }
        };

        return $reading;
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

    /**
     * Awaits $call, within $seconds, past its 4 s interval: its messages and what it threw.
     *
     * @param Future<list<NatsMessage>>|Future<array<array-key, mixed>> $call
     * @return array{list<NatsMessage>, ?\Throwable}
     */
    private static function settle(Future $call, float $seconds = 5): array
    {
        try {
            $result = $call->await(new TimeoutCancellation($seconds));

            return [array_values(array_filter($result, static fn(mixed $item): bool => $item instanceof NatsMessage)), null];
        } catch (\Throwable $e) {
            return [[], $e];
        }
    }

    /** The reply subject the call's request went out with. */
    private static function replySubjectOfTheCall(ReconnectingTransport $server): string
    {
        $line = $server->controlLinesStartingWith('PUB ' . self::DIRECT_GET . ' ')[0];
        if (preg_match('/^PUB \S+ (\S+) \d+$/', $line, $parts) !== 1) {
            self::fail('not a request with a reply subject: ' . $line);
        }

        return $parts[1];
    }

    /** The sid of the call's inbox, from its SUB. */
    private static function callSid(ReconnectingTransport $server): int
    {
        $subs = $server->controlLinesStartingWith('SUB _INBOX.JS.DGET.');
        self::assertCount(1, $subs);
        $parts = explode(' ', $subs[0]);

        return (int) $parts[count($parts) - 1];
    }

    private static function connectionOf(NatsClient $client): NatsConnection
    {
        $connection = (new \ReflectionProperty(NatsClient::class, 'connection'))->getValue($client);
        self::assertInstanceOf(NatsConnection::class, $connection);

        return $connection;
    }

    /**
     * The frames $queued names for the call's inbox, in order: a reply 'r-1' with one more pending, the end-of-batch
     * marker, a 404 No Results.
     *
     * @param list<string> $queued
     */
    private static function framesForTheCall(array $queued, string $replyTo, int $inboxSid): string
    {
        $frames = '';
        foreach ($queued as $kind) {
            $frames .= match ($kind) {
                'reply' => self::reply($replyTo, $inboxSid, 1, 'r-1', 1),
                'end' => self::endOfBatch($replyTo, $inboxSid),
                default => ReconnectingTransport::hmsgFrame($replyTo, $inboxSid, "NATS/1.0 404 No Results\r\n\r\n", ''),
            };
        }

        return $frames;
    }

    /**
     * A whole batch for the call's inbox: a reply per payload, the last with no more pending, and the end marker.
     *
     * @param list<string> $payloads
     */
    private static function batchFrames(string $replyTo, int $sid, array $payloads): string
    {
        $frames = '';
        foreach ($payloads as $index => $payload) {
            $frames .= self::reply($replyTo, $sid, $index + 1, $payload, count($payloads) - $index - 1);
        }

        return $frames . self::endOfBatch($replyTo, $sid);
    }

    /** A Direct Get batch reply, as nats-server sends one: the stored message with its headers, on the call's inbox. */
    private static function reply(string $replyTo, int $sid, int $sequence, string $payload, int $pending): string
    {
        $headers = "NATS/1.0\r\nNats-Stream: ORDERS\r\nNats-Subject: orders." . $sequence . "\r\nNats-Sequence: " . $sequence
            . "\r\nNats-Num-Pending: " . $pending . "\r\n\r\n";

        return ReconnectingTransport::hmsgFrame($replyTo, $sid, $headers, $payload);
    }

    /** The end-of-batch marker: a 204 with no payload. */
    private static function endOfBatch(string $replyTo, int $sid): string
    {
        return ReconnectingTransport::hmsgFrame($replyTo, $sid, "NATS/1.0 204 EOB\r\nNats-Num-Pending: 0\r\n\r\n", '');
    }

    private static function refusal(string $subject): string
    {
        return "-ERR 'Permissions Violation for Publish to \"" . $subject . "\"'\r\n";
    }

    private static function describe(?\Throwable $error): string
    {
        return $error === null ? 'no failure' : $error::class . ': ' . $error->getMessage();
    }

    /**
     * @param list<NatsMessage> $messages
     * @return list<string>
     */
    private static function payloads(array $messages): array
    {
        return array_map(static fn(NatsMessage $message): string => $message->payload, $messages);
    }

    /** No watch, with its refusal or refusal callback, nor a listing by its subject is left once every call has ended. */
    private static function assertNoWatchLeft(NatsClient $client): void
    {
        $connection = self::connectionOf($client);
        foreach (['publishRefusalWatches', 'publishRefusalWatchesBySubject'] as $property) {
            $state = (new \ReflectionProperty(NatsConnection::class, $property))->getValue($connection);
            self::assertSame([], $state, $property . ' is empty once every call has ended');
        }
    }
}
