<?php

declare(strict_types=1);

namespace IDCT\NATS\Tests\Unit;

use Amp\CancelledException;
use Amp\DeferredCancellation;
use Amp\DeferredFuture;
use Amp\Future;
use Amp\TimeoutCancellation;
use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;
use IDCT\NATS\Core\NatsMessage;
use IDCT\NATS\Services\Service;
use IDCT\NATS\Tests\Support\HeldUpDelivery;
use IDCT\NATS\Tests\Support\OwnsTestResources;
use IDCT\NATS\Tests\Support\ReconnectingTransport;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Revolt\EventLoop;

use function Amp\async;
use function Amp\delay;

/**
 * How a service ends while requests wait in the client (#447), over the scripted server in {@see ReconnectingTransport}:
 * drain(), and run() when its timeout or cancellation ends it, answer every request the client has already received
 * before they return, within one request timeout. Both used to unsubscribe the endpoints and so discard what was queued
 * behind a running handler: its senders got no reply and timed out. A handler may await the drain() of a service, also
 * while the client's own drain() runs that handler (#453).
 *
 * A handler is held up with {@see HeldUpDelivery} rather than for a time, so that what must happen while it runs has
 * happened when it returns. Each request's reply subject is `_INBOX.<name>`, and {@see answered()} lists the names of the
 * answered ones in the order of their replies.
 */
final class ServiceDrainTest extends TestCase
{
    use OwnsTestResources;

    /** @var list<string> What the client reported to its error listener. */
    private array $errors = [];

    /** @var list<string>|null The requests answered when the done handler ran ({@see recordTheAnswersAtDone()}). */
    private ?array $answeredAtDone = null;

    protected function tearDown(): void
    {
        $this->releaseOwnedResources();
    }

    /** @return iterable<string, array{string}> */
    public static function waysToEndAService(): iterable
    {
        yield 'drain()' => ['drain'];
        yield "run()'s cancellation" => ['cancellation'];
        yield "run()'s timeout" => ['timeout'];
    }

    /**
     * Four requests are waiting, the first one's handler running, when the service ends: nothing ends before that
     * handler has returned, and all four are answered when the call returns, and already when the done handler runs, so
     * a done handler can close what the endpoint handlers use. Three of them used to be discarded.
     */
    #[DataProvider('waysToEndAService')]
    public function testTheRequestsQueuedBehindARunningHandlerAreAnsweredBeforeTheServiceEnds(string $end): void
    {
        $transport = new ReconnectingTransport();
        $client = $this->client($transport);
        $hold = $this->hold();
        $answeredAtDone = null;
        $service = $this->serviceHolding($client, $hold)->onDone(static function () use (&$answeredAtDone, $transport): void {
            $answeredAtDone = self::answered($transport);
        });
        // The requests come as soon as the endpoint is subscribed, so that a run() reads them well before its timeout.
        $transport->afterWrite = static function (string $bytes) use ($transport): void {
            if (str_starts_with($bytes, 'SUB svc.work ')) {
                $transport->afterWrite = null;
                self::request($transport, 'svc.work', 'a', 'b', 'c', 'd');
            }
        };

        $stop = new DeferredCancellation();
        if ($end === 'drain') {
            $this->startReadLoop($client);
            $service->start()->await();
            $hold->began->getFuture()->await(new TimeoutCancellation(2));
            $ending = $service->drain();
        } else {
            $ending = $service->run($end === 'timeout' ? 0.1 : null, $stop->getCancellation());
            $hold->began->getFuture()->await(new TimeoutCancellation(2));
            if ($end === 'cancellation') {
                $stop->cancel();
            }
        }

        $this->waitFor(static fn(): bool => $transport->sidFor('svc.work') === null, 'the endpoint is unsubscribed');
        delay(0.03);
        self::assertFalse($ending->isComplete(), 'the service has not ended while the first handler runs');
        self::assertNull($answeredAtDone, 'nor has the done handler run');

        $hold->end('the test');
        $ending->await(new TimeoutCancellation(2));

        self::assertSame(['a', 'b', 'c', 'd'], self::answered($transport));
        self::assertSame(['a', 'b', 'c', 'd'], $answeredAtDone);
        self::assertSame([], $this->errors);
    }

    /**
     * An endpoint handler that awaits the drain() of its own service does not wait for itself: the drain returns well
     * before the request timeout, and the requests queued behind that handler are answered once it has returned.
     */
    public function testAHandlerThatAwaitsTheDrainOfItsOwnServiceDoesNotWaitForItself(): void
    {
        $transport = new ReconnectingTransport();
        $client = $this->client($transport);
        $service = $client->service('svc', '1.0.0');
        $took = null;
        $service->addEndpoint('work', 'svc.work', static function () use ($service, &$took): string {
            if ($took === null) {
                $start = hrtime(true);
                $service->drain()->await();
                $took = (hrtime(true) - $start) / 1e9;
            }

            return 'ok';
        });
        $service->start()->await();
        $this->startReadLoop($client);

        self::request($transport, 'svc.work', 'a', 'b', 'c');

        $this->waitFor(static fn(): bool => self::answered($transport) === ['a', 'b', 'c'], 'all three are answered');
        self::assertLessThan(1.5, $took, 'the drain did not wait out its limit of 3 s');
        self::assertNull($transport->sidFor('svc.work'));
        self::assertSame([], $this->errors);
    }

    /**
     * A drain() awaited from another subscription's handler, a message that tells the instance to stop, waits for the
     * service's queue, also when the same read, and so the same fiber, has just served a request of the service: only an
     * endpoint handler that is still running makes the call one of its own.
     */
    public function testADrainAwaitedInTheFiberOfAFinishedHandlerStillWaitsForTheQueue(): void
    {
        $transport = new ReconnectingTransport();
        $client = $this->client($transport);
        $hold = $this->hold();
        $service = $this->serviceHolding($client, $hold)->addEndpoint('quick', 'svc.quick', static fn(): string => 'ok');
        $service->start()->await();
        $drain = new class {
            /** @var list<string>|null */
            public ?array $answeredAtItsEnd = null;
        };
        $client->subscribe('app.stop', static function () use ($service, $transport, $drain): void {
            $service->drain()->await();
            $drain->answeredAtItsEnd = self::answered($transport);
        })->await();
        // The first loop's read is held up in the handler of svc.work, so the second one reads what comes next.
        $this->startReadLoop($client);
        $this->startReadLoop($client);
        self::request($transport, 'svc.work', 'a', 'b');
        $hold->began->getFuture()->await(new TimeoutCancellation(2));

        $transport->pushFrame(
            ReconnectingTransport::msgFrame('svc.quick', (int) $transport->sidFor('svc.quick'), 'x', '_INBOX.quick')
            . ReconnectingTransport::msgFrame('app.stop', (int) $transport->sidFor('app.stop'), 'now'),
        );
        $this->waitFor(static fn(): bool => $transport->sidFor('svc.work') === null, 'the drain has unsubscribed');
        delay(0.03);
        self::assertNull($drain->answeredAtItsEnd, 'the drain still waits');

        $hold->end('the test');
        $this->waitFor(static fn(): bool => $drain->answeredAtItsEnd !== null, 'the drain has ended');
        self::assertSame(['quick', 'a', 'b'], $drain->answeredAtItsEnd);
    }

    /** A request the server sends after it has read the UNSUBs and before it answers the PING behind them is answered too. */
    public function testARequestSentBetweenTheUnsubscribeAndThePongIsAnswered(): void
    {
        $transport = new ReconnectingTransport();
        $client = $this->client($transport);
        $service = $client->service('svc', '1.0.0')->addEndpoint('work', 'svc.work', static fn(): string => 'ok');
        $service->start()->await();
        $sid = (int) $transport->sidFor('svc.work');
        $transport->afterWrite = static function (string $bytes) use ($transport, $sid): void {
            if (str_contains($bytes, "UNSUB {$sid}\r\n")) {
                $transport->afterWrite = null;
                $transport->pushFrame(ReconnectingTransport::msgFrame('svc.work', $sid, 'x', '_INBOX.late'));
            }
        };

        $service->drain()->await();

        self::assertSame(['late'], self::answered($transport));
    }

    /** @return iterable<string, array{bool}> */
    public static function whoDelivers(): iterable
    {
        yield 'another fiber delivers' => [true];
        yield 'the drain delivers' => [false];
    }

    /**
     * One limit, the request timeout, covers the whole drain(): with a handler that takes longer it returns at the
     * limit, whether the requests were read before it, by the application's loop, or by its own flush. The delivery goes
     * on with the rest once the handler has returned.
     */
    #[DataProvider('whoDelivers')]
    public function testDrainReturnsAtTheRequestTimeoutAndTheRestIsAnsweredAfterwards(bool $anotherFiber): void
    {
        $transport = new ReconnectingTransport();
        $client = $this->client($transport, requestTimeoutMs: 300);
        $hold = $this->hold();
        $service = $this->serviceHolding($client, $hold);
        $service->start()->await();
        if ($anotherFiber) {
            $this->startReadLoop($client);
        }
        self::request($transport, 'svc.work', 'a', 'b', 'c');
        if ($anotherFiber) {
            $hold->began->getFuture()->await(new TimeoutCancellation(2));
        }

        $start = hrtime(true);
        $service->drain()->await();
        $took = (hrtime(true) - $start) / 1e9;

        self::assertTrue($hold->held, 'the handler was still running');
        self::assertSame([], self::answered($transport));
        self::assertGreaterThan(0.25, $took);
        self::assertLessThan(2.0, $took);

        $hold->end('the test');
        $this->waitFor(static fn(): bool => self::answered($transport) === ['a', 'b', 'c'], 'the rest is answered');
        $this->waitFor(static fn(): bool => !$client->isSubscriptionActive(13), 'the subscription is removed after the last one');
        self::assertSame([], $this->errors);
    }

    /**
     * The limit also comes when the handler waits for something that keeps no watcher in the event loop - here a Future
     * that nothing completes, in an application something only a message on the connection would complete - and nothing
     * else keeps the loop running. On a timer the loop does not wait for, as a TimeoutCancellation's, the loop ended
     * under the drain, and drain() threw "Event loop terminated without resuming the current suspension".
     */
    public function testTheLimitComesWhenTheHandlerWaitsForSomethingTheEventLoopDoesNotWatch(): void
    {
        $transport = new ReconnectingTransport();
        $client = $this->client($transport, requestTimeoutMs: 100);
        /** @var DeferredFuture<null> $gate */
        $gate = new DeferredFuture();
        $this->resources()->onRelease(static function () use ($gate): void {
            if (!$gate->isComplete()) {
                $gate->complete();
            }
        }, 'the handler');
        $began = false;
        $service = $client->service('svc', '1.0.0')->addEndpoint('work', 'svc.work', static function () use ($gate, &$began): string {
            $began = true;
            $gate->getFuture()->await();

            return 'ok';
        });
        $service->start()->await();
        self::request($transport, 'svc.work', 'a');

        $service->drain()->await();

        self::assertTrue($began);
        self::assertSame([], self::answered($transport));
        $gate->complete();
        $this->waitFor(static fn(): bool => self::answered($transport) === ['a'], 'the request is answered');
    }

    /**
     * A drain() that ends before its limit takes the limit's timer with it. The event loop waits for that timer, so one
     * left behind would keep a worker that has nothing else to do alive for the rest of the request timeout.
     */
    public function testADrainThatEndsEarlyLeavesNoTimerInTheEventLoop(): void
    {
        $transport = new ReconnectingTransport();
        $client = $this->client($transport);
        $service = $client->service('svc', '1.0.0')->addEndpoint('work', 'svc.work', static fn(): string => 'ok');
        $service->start()->await();
        $before = EventLoop::getIdentifiers();

        $service->drain()->await();

        self::assertSame([], array_values(array_filter(
            array_diff(EventLoop::getIdentifiers(), $before),
            static fn(string $id): bool => EventLoop::isReferenced($id),
        )));
    }

    /**
     * Requests wait for three endpoints, and the first one's handler, running in another fiber, is still busy when the
     * flush is over: the drain leaves that subscription to its delivery and answers the others' requests itself
     * meanwhile. It ends once the first one's are answered as well, not at its limit.
     */
    public function testABusyEndpointDoesNotHoldUpTheRequestsOfTheOthers(): void
    {
        $transport = new ReconnectingTransport();
        $client = $this->client($transport);
        $hold = $this->hold();
        $service = $client->service('svc', '1.0.0')
            ->addEndpoint('one', 'svc.one', static function () use ($hold): string {
                $hold->holdUp();

                return 'ok';
            })
            ->addEndpoint('two', 'svc.two', static fn(): string => 'ok')
            ->addEndpoint('three', 'svc.three', static fn(): string => 'ok');
        $service->start()->await();
        $this->startReadLoop($client);
        $frames = '';
        foreach (['one', 'two', 'three'] as $endpoint) {
            foreach ([1, 2] as $number) {
                $frames .= ReconnectingTransport::msgFrame('svc.' . $endpoint, (int) $transport->sidFor('svc.' . $endpoint), 'x', '_INBOX.' . $endpoint . $number);
            }
        }
        $transport->pushFrame($frames);
        $hold->began->getFuture()->await(new TimeoutCancellation(2));

        $draining = $service->drain();
        $this->waitFor(static fn(): bool => self::answered($transport) === ['two1', 'two2', 'three1', 'three2'], "the others' requests are answered");
        self::assertTrue($hold->held);
        self::assertFalse($draining->isComplete());

        $hold->end('the test');
        $start = hrtime(true);
        $draining->await(new TimeoutCancellation(5));

        self::assertLessThan(1.5, (hrtime(true) - $start) / 1e9, 'the drain did not wait out its limit of 3 s');
        self::assertSame(['two1', 'two2', 'three1', 'three2', 'one1', 'one2'], self::answered($transport));
    }

    /** A stop() during a drain() does not cut it short: the drain still waits until its queue is empty. */
    public function testAStopDuringADrainDoesNotEndItsWait(): void
    {
        $transport = new ReconnectingTransport();
        $client = $this->client($transport);
        $hold = $this->hold();
        $service = $this->serviceHolding($client, $hold);
        $service->start()->await();
        $this->startReadLoop($client);
        self::request($transport, 'svc.work', 'a', 'b', 'c');
        $hold->began->getFuture()->await(new TimeoutCancellation(2));

        $draining = $service->drain();
        $this->waitFor(static fn(): bool => $transport->sidFor('svc.work') === null, 'the drain has unsubscribed');
        $service->stop()->await();
        delay(0.03);
        self::assertFalse($draining->isComplete(), 'the drain still waits');

        $hold->end('the test');
        $draining->await(new TimeoutCancellation(2));

        self::assertSame(['a', 'b', 'c'], self::answered($transport));
    }

    /**
     * The service's 13 subscriptions share one flush, so a server that does not answer its PING is reported once, not
     * once for each subscription.
     */
    public function testAFlushTheServerDoesNotAnswerIsReportedOnce(): void
    {
        $transport = new ReconnectingTransport();
        $client = $this->client($transport, requestTimeoutMs: 100);
        $service = $client->service('svc', '1.0.0')->addEndpoint('work', 'svc.work', static fn(): string => 'ok');
        $service->start()->await();
        $transport->answerPings = false;
        $pingsBefore = count($transport->controlLinesStartingWith('PING'));

        $service->drain()->await();
        $this->waitFor(fn(): bool => $this->errors !== [], 'the failed flush is reported');
        delay(0.02);

        self::assertSame(['Flush timed out waiting for server PONG'], $this->errors);
        self::assertCount($pingsBefore + 1, $transport->controlLinesStartingWith('PING'));
    }

    /**
     * A peer that has stopped reading holds up the UNSUBs: the drain gives up at its limit, and once the peer reads
     * again it gets every one of the 13. They go out in one write; written one after the other, the first would use up
     * the limit and the other 12 never be sent, so that the server went on routing requests to an instance that no
     * longer serves them.
     */
    public function testEveryUnsubscribeReachesAServerThatReadsAgainAfterTheLimit(): void
    {
        $transport = new ReconnectingTransport();
        $client = $this->client($transport, requestTimeoutMs: 100);
        $service = $client->service('svc', '1.0.0')->addEndpoint('work', 'svc.work', static fn(): string => 'ok');
        $service->start()->await();
        $transport->stallNextWriteContaining('UNSUB', 5.0);
        $this->resources()->onRelease($transport->releaseStalledWrites(...), 'the stalled write');

        $start = hrtime(true);
        $service->drain()->await();
        self::assertLessThan(2.0, (hrtime(true) - $start) / 1e9);
        self::assertSame([], $transport->controlLinesStartingWith('UNSUB '));
        $this->waitFor(fn(): bool => $this->errors !== [], 'the stalled write is reported');

        $transport->releaseStalledWrites();
        $this->waitFor(static fn(): bool => $transport->controlLinesStartingWith('UNSUB ') !== [], 'the server reads again');

        self::assertSame(
            array_map(static fn(int $sid): string => 'UNSUB ' . $sid, range(1, 13)),
            $transport->controlLinesStartingWith('UNSUB '),
        );
        self::assertSame(['drainSubscription timed out writing UNSUB (transport backpressure)'], $this->errors);
    }

    /**
     * A run() cancelled in the same step as the client's own drain() is called loses nothing: its service leaves the
     * requests to that drain. run() used to end with stop(), which discarded what the client's drain was about to deliver.
     */
    public function testARunCancelledBesideTheClientsDrainLosesNothing(): void
    {
        $transport = new ReconnectingTransport();
        $client = $this->client($transport);
        $hold = $this->hold();
        $stop = new DeferredCancellation();
        $run = $this->serviceHolding($client, $hold)->run(cancellation: $stop->getCancellation());
        $this->waitFor(static fn(): bool => $transport->sidFor('svc.work') !== null, 'the endpoint is subscribed');
        self::request($transport, 'svc.work', 'a', 'b', 'c');
        $hold->began->getFuture()->await(new TimeoutCancellation(2));

        $stop->cancel();
        $draining = $client->drain();
        delay(0.03);
        $hold->end('the test');
        Future\await([$draining, $run], new TimeoutCancellation(2));

        self::assertSame(['a', 'b', 'c'], self::answered($transport));
        self::assertSame([], $this->errors);
    }

    /**
     * An endpoint handler that drains its service and then ends run(), an "admin" endpoint that shuts the instance down:
     * its drain() does not wait for the requests queued behind another endpoint's running handler, but the drain() that
     * ends run() does (#453). run() used to return at once, and the disconnect() after it discarded them.
     */
    public function testARunThatAHandlerEndsAfterADrainWaitsForTheRequestsThatDrainLeftBehind(): void
    {
        $transport = new ReconnectingTransport();
        $hold = $this->hold();
        $run = $this->runShutDownByARequest($transport, $hold, static fn(): null => null);

        $this->waitFor(static fn(): bool => self::answered($transport) === ['shutdown'], 'the handler that ends run() has returned');
        delay(0.03);
        self::assertFalse($run->isComplete(), 'run() waits for the requests behind the held handler');

        $hold->end('the test');
        $start = hrtime(true);
        $run->await(new TimeoutCancellation(2));

        self::assertLessThan(1.5, (hrtime(true) - $start) / 1e9, 'run() did not wait out its limit of 3 s');
        self::assertSame(['shutdown', 'a', 'b', 'c'], self::answered($transport));
        self::assertSame([], $this->errors);
    }

    /** @return iterable<string, array{bool}> */
    public static function whoDrainedAtTheLimit(): iterable
    {
        yield 'the application drained' => [false];
        yield 'an endpoint handler drained' => [true];
    }

    /**
     * A drain() that ran into its limit has used it up for what is left: the end of run() after it does not wait for the
     * same requests again, whoever called that drain() (#453).
     */
    #[DataProvider('whoDrainedAtTheLimit')]
    public function testARunThatEndsAfterADrainAtItsLimitDoesNotWaitAgain(bool $byAHandler): void
    {
        $transport = new ReconnectingTransport();
        $client = $this->client($transport, requestTimeoutMs: 300);
        $hold = $this->hold();
        $service = $this->serviceHolding($client, $hold);
        $service->addEndpoint('drain', 'svc.drain', static function () use ($service): string {
            $service->drain()->await();

            return 'drained';
        });
        $stop = new DeferredCancellation();
        $run = $service->run(cancellation: $stop->getCancellation());
        $this->waitFor(static fn(): bool => $transport->sidFor('svc.drain') !== null, 'the endpoints are subscribed');
        $this->startReadLoop($client);
        self::request($transport, 'svc.work', 'a', 'b');
        $hold->began->getFuture()->await(new TimeoutCancellation(2));
        $start = hrtime(true);
        if ($byAHandler) {
            // A handler's drain() waits for its flush alone, which this server does not answer.
            $transport->answerPings = false;
            self::request($transport, 'svc.drain', 'drain');
            $this->waitFor(static fn(): bool => self::answered($transport) === ['drain'], "the handler's drain() has ended");
        } else {
            $service->drain()->await();
        }
        self::assertGreaterThan(0.25, (hrtime(true) - $start) / 1e9, 'the drain() took its limit of 0.3 s');

        $start = hrtime(true);
        $stop->cancel();
        $run->await(new TimeoutCancellation(2));

        self::assertLessThan(0.15, (hrtime(true) - $start) / 1e9, 'the end of run() did not take another limit');
        self::assertTrue($hold->held, 'the handler was still running');
    }

    /**
     * stop() waits for nobody, and so run() ends at once when a handler drained the service, stopped it and ended run():
     * what the drain() left behind is no longer waited for (#453).
     */
    public function testAStopAfterAHandlersDrainLetsRunEndAtOnce(): void
    {
        $hold = $this->hold();
        $run = $this->runShutDownByARequest(new ReconnectingTransport(), $hold, static function (Service $service): void {
            $service->stop()->await();
        });

        $run->await(new TimeoutCancellation(1));

        self::assertTrue($hold->held, 'the other handler was still running');
    }

    /** @return iterable<string, array{bool, bool}> */
    public static function controlMessageDeliveries(): iterable
    {
        yield "the service subscribed first, the drain's flush reads" => [false, false];
        yield "the application subscribed first, the drain's flush reads" => [true, false];
        yield "the service subscribed first, the application's loop reads" => [false, true];
        yield "the application subscribed first, the application's loop reads" => [true, true];
    }

    /**
     * A control message whose handler awaits the service's drain(), delivered while the client itself drains (#453): the
     * client's drain waits for that handler, so the handler's drain() must not wait for the client's. Both used to wait
     * out the request timeout, and what was queued behind the control message was discarded. The service's drain() now
     * answers the requests that are queued behind the control message itself, before the done handler runs.
     */
    #[DataProvider('controlMessageDeliveries')]
    public function testAHandlerThatTheClientsDrainWaitsForMayAwaitTheServicesDrain(bool $applicationFirst, bool $loopReads): void
    {
        $transport = new ReconnectingTransport();
        $client = $this->client($transport);
        $service = $client->service('svc', '1.0.0')->addEndpoint('work', 'svc.work', static fn(): string => 'ok');
        $this->recordTheAnswersAtDone($service, $transport);
        $control = $this->drainOnControlMessages($client, $service, $applicationFirst);
        $frames = self::frames($transport, 'svc.work', 'a', 'b') . self::frames($transport, 'app.stop', 'x', 'y');

        $start = hrtime(true);
        if ($loopReads) {
            // The loop has the socket when the drain begins, and the drain's flush is not over before both messages are
            // handled.
            $this->startReadLoop($client);
            delay(0.005);
            $transport->answerPings = false;
            $draining = $client->drain();
            $this->waitFor(static fn(): bool => $transport->sidFor('svc.work') === null && $transport->sidFor('app.stop') === null, 'the client drains');
            $transport->pushFrame($frames);
            $this->waitFor(static fn(): bool => $control->handled === 2, 'both control messages are handled');
            $transport->pushFrame("PONG\r\n");
        } else {
            $transport->pushFrame($frames);
            $draining = $client->drain();
        }
        $draining->await(new TimeoutCancellation(5));

        self::assertLessThan(1.5, (hrtime(true) - $start) / 1e9, 'no drain waited out its limit of 3 s');
        self::assertSame(2, $control->handled);
        self::assertSame(['a', 'b'], self::answered($transport));
        self::assertSame(['a', 'b'], $this->answeredAtDone);
        self::assertSame([], $this->errors);
    }

    /**
     * The same when the handler was running before the client's drain() began, its service's drain() still waiting for
     * the PONG of its own flush (#453).
     */
    public function testTheClientsDrainMayBeginDuringTheFlushOfAServicesDrain(): void
    {
        $transport = new ReconnectingTransport();
        $client = $this->client($transport);
        $service = $client->service('svc', '1.0.0')->addEndpoint('work', 'svc.work', static fn(): string => 'ok');
        $this->recordTheAnswersAtDone($service, $transport);
        $control = $this->drainOnControlMessages($client, $service, applicationFirst: true);
        $this->startReadLoop($client);
        $transport->answerPings = false;
        $pings = count($transport->controlLinesStartingWith('PING'));
        $transport->pushFrame(self::frames($transport, 'app.stop', 'x') . self::frames($transport, 'svc.work', 'a', 'b'));
        $this->waitFor(static fn(): bool => count($transport->controlLinesStartingWith('PING')) === $pings + 1, "the service's drain flushes");

        $start = hrtime(true);
        $draining = $client->drain();
        $this->waitFor(static fn(): bool => count($transport->controlLinesStartingWith('PING')) === $pings + 2, "the client's drain flushes");
        $transport->pushFrame("PONG\r\nPONG\r\n");
        $draining->await(new TimeoutCancellation(5));

        self::assertLessThan(1.5, (hrtime(true) - $start) / 1e9, 'no drain waited out its limit of 3 s');
        self::assertSame(1, $control->handled);
        self::assertSame(['a', 'b'], $this->answeredAtDone);
        self::assertSame([], $this->errors);
    }

    /** @return iterable<string, array{string, bool}> */
    public static function requestsBesideTheClientsDrain(): iterable
    {
        yield 'requests that are queued' => ['queued', false];
        yield "requests that arrive during the drain's flush" => ['late', false];
        yield "requests that arrive during the drain's flush, another subscription's handler running" => ['busy', false];
        yield "requests that arrive during the drain's flush, another subscription's handler running since before it" => ['busy before', false];
        yield "requests that arrive during the drain's flush, on the client's second connection" => ['late', true];
    }

    /**
     * run() is cancelled in the step in which the client's drain() is called: the done handler still runs only once
     * every request is answered, those included that the client's flush brings, so it can close what the endpoint
     * handlers use (#447, #453).
     */
    #[DataProvider('requestsBesideTheClientsDrain')]
    public function testTheDoneHandlerOfARunCancelledBesideTheClientsDrainRunsAfterTheLastAnswer(string $when, bool $secondConnection): void
    {
        $transport = new ReconnectingTransport();
        $client = $this->client($transport);
        if ($secondConnection) {
            // The end of this drain's flush says nothing about the flush of the next one.
            $client->drain()->await();
            $client->connect()->await();
        }
        $service = $client->service('svc', '1.0.0')->addEndpoint('work', 'svc.work', static function (): string {
            delay(0.01);

            return 'ok';
        });
        $this->recordTheAnswersAtDone($service, $transport);
        $hold = $this->hold();
        $client->subscribe('app.other', $hold->handler())->await();
        $stop = new DeferredCancellation();
        $run = $service->run(cancellation: $stop->getCancellation());
        $this->waitFor(static fn(): bool => $transport->sidFor('svc.work') !== null, 'the endpoint is subscribed');
        delay(0.01);
        $requests = self::frames($transport, 'svc.work', 'a', 'b', 'c');
        $other = self::frames($transport, 'app.other', 'other');

        if ($when === 'queued') {
            $transport->pushFrame($requests);
            delay(0.003);
            $stop->cancel();
            $draining = $client->drain();
        } else {
            if ($when === 'busy before') {
                // Some handler is running when run() calls drain(), but run() is not called by it.
                $transport->pushFrame($other);
                $hold->began->getFuture()->await(new TimeoutCancellation(2));
            }
            $transport->answerPings = false;
            $stop->cancel();
            $draining = $client->drain();
            $this->waitFor(static fn(): bool => $transport->sidFor('svc.work') === null && $transport->sidFor('app.other') === null, 'the client drains');
            if ($when === 'busy') {
                $transport->pushFrame($other);
                $hold->began->getFuture()->await(new TimeoutCancellation(2));
            }
            delay(0.02);
            self::assertNull($this->answeredAtDone, 'the done handler waits for the flush');
            $transport->pushFrame($requests);
            $transport->pushFrame("PONG\r\n");
            $hold->end('the test');
        }
        Future\await([$draining, $run], new TimeoutCancellation(5));

        self::assertSame(['a', 'b', 'c'], self::answered($transport));
        self::assertSame(['a', 'b', 'c'], $this->answeredAtDone);
        self::assertSame([], $this->errors);
    }

    /**
     * The limit of the service's drain() also holds for the requests it answers itself while the client drains: an
     * endpoint handler that takes longer does not keep it, nor the control message's handler that awaits it (#453).
     */
    public function testTheLimitHoldsForTheRequestsAServicesDrainAnswersDuringTheClientsDrain(): void
    {
        $transport = new ReconnectingTransport();
        $client = $this->client($transport, requestTimeoutMs: 300);
        $hold = $this->hold();
        $service = $this->serviceHolding($client, $hold);
        $control = $this->drainOnControlMessages($client, $service, applicationFirst: true);
        $transport->pushFrame(self::frames($transport, 'app.stop', 'x') . self::frames($transport, 'svc.work', 'a', 'b'));

        $start = hrtime(true);
        $draining = $client->drain();
        $this->waitFor(static fn(): bool => $control->handled === 1, "the service's drain() has ended");
        $took = (hrtime(true) - $start) / 1e9;

        self::assertTrue($hold->held, 'the endpoint handler was still running');
        self::assertGreaterThan(0.25, $took);
        self::assertLessThan(1.5, $took);
        $draining->await(new TimeoutCancellation(5));
        // The handler also held up the read of the drain's flush until the budget was over, so the PONG stayed unread (#500).
        self::assertSame([
            'drain deadline exceeded: 1 buffered message(s) were not delivered before close',
            'Flush timed out waiting for server PONG',
        ], $this->errors, 'request b');
    }

    /**
     * A run() whose endpoint `svc.work` is held up in the first of three requests, a to c, and which the request
     * `shutdown` to another endpoint then ends: its handler drains the service, does $next and cancels run().
     *
     * @param \Closure(Service): mixed $next
     * @return Future<void> The run().
     */
    private function runShutDownByARequest(ReconnectingTransport $transport, HeldUpDelivery $hold, \Closure $next): Future
    {
        $client = $this->client($transport);
        $stop = new DeferredCancellation();
        $service = $this->serviceHolding($client, $hold);
        $service->addEndpoint('admin', 'svc.admin', static function () use ($service, $next, $stop): string {
            $service->drain()->await();
            $next($service);
            $stop->cancel();

            return 'bye';
        });
        $run = $service->run(cancellation: $stop->getCancellation());
        $this->waitFor(static fn(): bool => $transport->sidFor('svc.admin') !== null, 'the endpoints are subscribed');
        // run()'s own read is held up in the handler of svc.work, so this loop reads what comes next.
        $this->startReadLoop($client);
        self::request($transport, 'svc.work', 'a', 'b', 'c');
        $hold->began->getFuture()->await(new TimeoutCancellation(2));
        self::request($transport, 'svc.admin', 'shutdown');

        return $run;
    }

    /**
     * Starts $service beside a subscription of the application's own on `app.stop`, made before or after the service's,
     * whose handler awaits the service's drain(). Messages are delivered in the order of the subscriptions.
     *
     * @return object{handled: int} Counts the messages whose handler has returned.
     */
    private function drainOnControlMessages(NatsClient $client, Service $service, bool $applicationFirst): object
    {
        $control = new class {
            public int $handled = 0;
        };
        $drain = static function () use ($service, $control): void {
            $service->drain()->await();
            ++$control->handled;
        };
        if ($applicationFirst) {
            $client->subscribe('app.stop', $drain)->await();
            $service->start()->await();
        } else {
            $service->start()->await();
            $client->subscribe('app.stop', $drain)->await();
        }

        return $control;
    }

    /** Has {@see $answeredAtDone} hold the names of the requests that were answered when the done handler ran. */
    private function recordTheAnswersAtDone(Service $service, ReconnectingTransport $transport): void
    {
        $service->onDone(function () use ($transport): void {
            $this->answeredAtDone = self::answered($transport);
        });
    }

    private function client(ReconnectingTransport $transport, int $requestTimeoutMs = 3_000): NatsClient
    {
        $client = $this->own(new NatsClient(new NatsOptions(
            connectTimeoutMs: 500,
            requestTimeoutMs: $requestTimeoutMs,
            pingIntervalSeconds: 0,
            errorListener: function (\Throwable $error): void {
                $this->errors[] = $error->getMessage();
            },
        ), $transport));
        $client->connect()->await();

        return $client;
    }

    /** A hold-up for one handler, let go at the latest when the test's resources are released. */
    private function hold(): HeldUpDelivery
    {
        $hold = new HeldUpDelivery(4.0);
        $this->resources()->onRelease(static fn() => $hold->end('the end of the test'), 'the held handler');

        return $hold;
    }

    /** A service whose endpoint `svc.work` (sid 13) is held up in the first request it gets. */
    private function serviceHolding(NatsClient $client, HeldUpDelivery $hold): Service
    {
        return $client->service('svc', '1.0.0')->addEndpoint('work', 'svc.work', static function (NatsMessage $message) use ($hold): string {
            $hold->holdUp();

            return 'ok';
        });
    }

    /** The application's own read loop, for a service that was started with start(). */
    private function startReadLoop(NatsClient $client): void
    {
        $stop = new DeferredCancellation();
        $this->resources()->ownOperation(async(static function () use ($client, $stop): void {
            $cancellation = $stop->getCancellation();
            try {
                while (!$cancellation->isRequested()) {
                    $client->processIncoming($cancellation)->await();
                }
            } catch (CancelledException) {
                // The end of the test.
            }
        }), $stop->cancel(...), 'the read loop');
    }

    /** Sends one read with a request of each name to the endpoint subscribed on $subject. */
    private static function request(ReconnectingTransport $transport, string $subject, string ...$names): void
    {
        $transport->pushFrame(self::frames($transport, $subject, ...$names));
    }

    /**
     * The frames of a request of each name for the subscription on $subject. The transport forgets a sid at its UNSUB, so
     * what is to arrive after that is built before.
     */
    private static function frames(ReconnectingTransport $transport, string $subject, string ...$names): string
    {
        $sid = $transport->sidFor($subject);
        self::assertNotNull($sid, $subject . ' is subscribed');

        return implode('', array_map(
            static fn(string $name): string => ReconnectingTransport::msgFrame($subject, $sid, 'x', '_INBOX.' . $name),
            $names,
        ));
    }

    /** @return list<string> The names of the requests answered so far, in the order of their replies. */
    private static function answered(ReconnectingTransport $transport): array
    {
        return array_map(
            static fn(string $line): string => explode(' ', substr($line, strlen('PUB _INBOX.')))[0],
            $transport->controlLinesStartingWith('PUB _INBOX.'),
        );
    }

    /** @param \Closure(): bool $condition */
    private function waitFor(\Closure $condition, string $what): void
    {
        $deadline = hrtime(true) + 2_000_000_000;
        while (!$condition() && hrtime(true) < $deadline) {
            delay(0.001);
        }

        self::assertTrue($condition(), $what);
    }
}
