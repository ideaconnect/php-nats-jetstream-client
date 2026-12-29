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
 * behind a running handler: its senders got no reply and timed out.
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
        $sid = (int) $transport->sidFor($subject);
        $transport->pushFrame(implode('', array_map(
            static fn(string $name): string => ReconnectingTransport::msgFrame($subject, $sid, 'x', '_INBOX.' . $name),
            $names,
        )));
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
