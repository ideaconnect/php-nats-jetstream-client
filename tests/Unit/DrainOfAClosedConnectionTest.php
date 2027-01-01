<?php

declare(strict_types=1);

namespace IDCT\NATS\Tests\Unit;

use Amp\ByteStream\StreamException;
use Amp\CancelledException;
use Amp\DeferredFuture;
use Amp\Future;
use Amp\TimeoutCancellation;
use IDCT\NATS\Connection\Enum\ConnectionEvent;
use IDCT\NATS\Connection\Enum\ConnectionState;
use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;
use IDCT\NATS\Core\NatsMessage;
use IDCT\NATS\Exception\ConnectionException;
use IDCT\NATS\Tests\Support\HeldDrainParticipant;
use IDCT\NATS\Tests\Support\HeldFailingWriteTransport;
use IDCT\NATS\Tests\Support\LateReadTransport;
use IDCT\NATS\Tests\Support\LoopbackNatsServer;
use IDCT\NATS\Tests\Support\OwnsTestResources;
use IDCT\NATS\Tests\Support\PeerClosingTransport;
use IDCT\NATS\Tests\Support\ReconnectingTransport;
use IDCT\NATS\Tests\Support\SpinBreakingTransport;
use IDCT\NATS\Transport\AmpSocketTransport;
use IDCT\NATS\Transport\TransportClosedException;
use IDCT\NATS\Transport\TransportInterface;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

use function Amp\async;
use function Amp\delay;

/**
 * drain() and drainSubscription() on a connection the server has closed, with nothing having read that yet (#477): the
 * messages that stand unread in front of the close are handed over, on a new connection where the client may reconnect,
 * so that their acks go out. A drain used to write into the closed socket, and close it with the messages still in it:
 * none was handed over, and nothing said so. What a publish made while the connection drains fails with (#480). And both
 * calls beside another fiber's read that waits on the socket, whose the unread bytes are (#485).
 *
 * On a real loopback socket (`tests/Support/LoopbackNatsServer.php`), over TCP and TLS where the difference counts: over
 * TLS nothing can be read any more once a second write has gone into the closed socket. The tests that count dials or
 * fail a write use the scripted server (`tests/Support/PeerClosingTransport.php`). A timeout given to an await only ends a
 * broken test ({@see self::WATCHDOG}), and is far below the drain's budget unless the test is about that.
 */
final class DrainOfAClosedConnectionTest extends TestCase
{
    use OwnsTestResources;

    /** Seconds after which a wait that should have ended fails the test. */
    private const WATCHDOG = 3;

    private const FOUND_CLOSED = 'Socket closed by peer (EOF), found before a write';
    private const NOT_SENT = 'Connection lost during the drain: the publish was not sent';
    private const STALE = "-ERR 'Stale Connection'\r\n";
    private const STALE_REPORT = "The server the connection left sent an error frame: 'Stale Connection'";

    private ?LoopbackNatsServer $server = null;

    /** @var list<string> The payloads the handler of "in" got. */
    private array $got = [];

    /** @var list<\Throwable> What the acks the handler of "in" published failed with ({@see acknowledge()}). */
    private array $refused = [];

    /** @var list<string> What the error listener heard. */
    private array $errors = [];

    /** @var list<string> The connection events. */
    private array $events = [];

    protected function tearDown(): void
    {
        $this->server?->close();
        $this->releaseOwnedResources();
    }

    /** @return iterable<string, array{bool}> */
    public static function transports(): iterable
    {
        yield 'TCP' => [false];
        yield 'TLS' => [true];
    }

    /**
     * drain() reconnects first: both messages are handed over, once and in order, their acks arrive on the new
     * connection, and the -ERR behind them is reported.
     */
    #[DataProvider('transports')]
    public function testADrainReconnectsAndHandsOverWhatStoodInFrontOfTheClose(bool $tls): void
    {
        [$server, $client] = $this->connected($tls, handler: $this->acknowledge(...));
        $this->closeBehind($server, $this->msg('m1') . $this->msg('m2') . self::STALE);

        $client->drain()->await(new TimeoutCancellation(self::WATCHDOG));

        self::assertSame(['m1', 'm2'], $this->got);
        self::assertSame([], $this->refused);
        $this->waitUntil(static fn(): bool => count($server->published()) >= 2);
        self::assertSame([[1, 'PUB ack.m1 1'], [1, 'PUB ack.m2 1']], $server->published());
        self::assertSame([self::STALE_REPORT], $this->errors);
        self::assertSame(['Connected', 'Disconnected', 'Reconnected', 'Closed'], $this->events);
        self::assertSame(ConnectionState::Closed, $client->state());
    }

    /**
     * A handler that waits for a reply, as ackSync() does, gets it: the messages are handed over once the reconnect is
     * over. From nats-server 2.12 on an INFO follows the first PONG, and the handlers used to run right behind it,
     * inside the reconnect that their requests waited for. Without a drain as well, after a publish() that found the
     * close.
     */
    #[DataProvider('callsThatFindTheClose')]
    public function testAHandlerThatWaitsForAReplyGetsItAfterTheReconnect(bool $drain): void
    {
        /** @var list<string> $replies */
        $replies = [];
        [$server, $client] = $this->connected(handler: static function (NatsMessage $message, NatsClient $client) use (&$replies): void {
            $replies[] = $client->request('confirm.' . $message->payload, 'x', 1_000)->await()->payload;
        });
        $server->infoAfterFirstPong = true;
        $answers = async(function () use ($server): void {
            foreach (['m1', 'm2'] as $payload) {
                $request = null;
                $this->waitUntil(static function () use ($server, $payload, &$request): bool {
                    foreach ($server->published() as [, $line]) {
                        $parts = explode(' ', $line);
                        $request = $parts[1] === 'confirm.' . $payload ? $parts[2] : $request;
                    }

                    return $request !== null;
                });
                $sid = $server->sidFor(substr((string) $request, 0, (int) strrpos((string) $request, '.')) . '.*');
                self::assertNotNull($sid);
                $server->send(ReconnectingTransport::msgFrame((string) $request, $sid, 'ok ' . $payload));
            }
        });
        $answers->ignore();
        $this->closeBehind($server, $this->msg('m1') . $this->msg('m2'));

        $call = $drain ? $client->drain() : $client->publish('orders', 'x');
        $call->await(new TimeoutCancellation(self::WATCHDOG));
        $this->waitUntil(static function () use (&$replies): bool {
            return count($replies) === 2;
        });

        self::assertSame(['ok m1', 'ok m2'], $replies);
        self::assertSame([], $this->errors);
        $answers->await(new TimeoutCancellation(self::WATCHDOG));
    }

    /** @return iterable<string, array{bool}> */
    public static function callsThatFindTheClose(): iterable
    {
        yield 'drain()' => [true];
        yield 'publish()' => [false];
    }

    /**
     * A client that may not reconnect, or not wait for it, gets the messages all the same: the application asked for
     * them, and a core message exists nowhere else. The acks fail, with an error of this library.
     */
    #[DataProvider('clientsThatStayWithoutAConnection')]
    public function testWithoutAReconnectTheMessagesAreHandedOverAndTheirAcksFail(bool $tls, bool $reconnect, int $attempts, bool $wait): void
    {
        [$server, $client] = $this->connected($tls, $reconnect, $attempts, $wait, handler: $this->acknowledge(...));
        $this->closeBehind($server, $this->msg('m1') . $this->msg('m2') . self::STALE);

        $client->drain()->await(new TimeoutCancellation(self::WATCHDOG));

        self::assertSame(['m1', 'm2'], $this->got);
        self::assertCount(2, $this->refused);
        foreach ($this->refused as $refused) {
            self::assertSame(ConnectionException::class, $refused::class);
            self::assertSame(self::NOT_SENT, $refused->getMessage());
            self::assertInstanceOf(TransportClosedException::class, $refused->getPrevious());
        }
        self::assertSame([self::STALE_REPORT, self::FOUND_CLOSED], $this->errors);
        self::assertSame(['Connected', 'Closed'], $this->events);
        self::assertSame(1, $server->connections());
    }

    /** @return iterable<string, array{bool, bool, int, bool}> */
    public static function clientsThatStayWithoutAConnection(): iterable
    {
        foreach (self::transports() as $transport => [$tls]) {
            yield $transport . ', reconnect off' => [$tls, false, 100, true];
            yield $transport . ', no attempt allowed' => [$tls, true, 0, true];
            yield $transport . ', waitForReconnect off' => [$tls, true, 100, false];
        }
    }

    /**
     * Such a client, and publishes made beside the drain, each one turn of the event loop later than the one before: none
     * resolves. One of them comes when the drain's read has met the end of the socket and the drain has not closed it yet.
     * That socket still takes a write, and the publish used to say so, its message lost.
     */
    #[DataProvider('clientsThatStayWithoutAConnection')]
    public function testNoPublishMadeBesideTheDrainIsLostInTheClosedSocket(bool $tls, bool $reconnect, int $attempts, bool $wait): void
    {
        [$server, $client] = $this->connected($tls, $reconnect, $attempts, $wait);
        $this->closeBehind($server, $this->msg('m1') . $this->msg('m2'));

        $drain = $client->drain();
        [$failures, $resolved] = $this->publishATurnApart($client);
        $drain->await(new TimeoutCancellation(self::WATCHDOG));

        self::assertSame([], $resolved, 'the turns after which a publish resolved');
        self::assertContainsOnlyInstancesOf(ConnectionException::class, $failures);
        self::assertSame(['m1', 'm2'], $this->got);
        self::assertSame([], $server->published());
    }

    /** The drain goes on once the reconnect is over, while the Reconnected listener still runs. */
    public function testTheDrainDoesNotWaitForTheReconnectedListener(): void
    {
        $gate = new DeferredFuture();
        $this->resources()->onRelease(static function () use ($gate): void {
            $gate->complete();
        }, 'the Reconnected listener');
        [$server, $client] = $this->connected(onEvent: static function (ConnectionEvent $event) use ($gate): void {
            if ($event === ConnectionEvent::Reconnected) {
                $gate->getFuture()->await();
            }
        });
        $this->closeBehind($server, $this->msg('m1') . $this->msg('m2'));

        $client->drain()->await(new TimeoutCancellation(self::WATCHDOG));

        self::assertSame(['m1', 'm2'], $this->got);
        self::assertSame(['Connected', 'Disconnected', 'Reconnected', 'Closed'], $this->events);
    }

    /**
     * With no message, no buffered publish and no pull consumer run left, the drain has no use for a new connection:
     * it dials none, so a server that is gone does not cost it its budget. A PING in front of the close changes nothing.
     */
    #[DataProvider('nothingToHandOver')]
    public function testADrainWithNothingLeftDialsNoServer(string ...$left): void
    {
        [$transport, $client] = $this->connectedToScriptedServer();
        $transport->inner->refuseDials();
        $transport->closeUnread(...$left);

        $client->drain()->await(new TimeoutCancellation(self::WATCHDOG));

        self::assertCount(1, $transport->inner->connectCalls);
        self::assertSame(['Connected', 'Disconnected', 'Closed'], $this->events);
        self::assertSame([], $this->errors);
        self::assertSame(ConnectionState::Closed, $client->state());
    }

    /** @return iterable<string, list<string>> */
    public static function nothingToHandOver(): iterable
    {
        yield 'nothing' => [];
        yield 'a PING' => ["PING\r\n"];
    }

    /** A publish made just before or after the drain waits in the reconnect buffer: it needs the new connection. */
    #[DataProvider('publishesBesideTheDrain')]
    public function testAPublishBesideADrainWithNothingLeftArrives(bool $publishFirst): void
    {
        [$transport, $client] = $this->connectedToScriptedServer();
        $transport->closeUnread();

        $publish = $publishFirst ? $client->publish('orders', 'x') : null;
        $drain = $client->drain();
        $publish ??= $client->publish('orders', 'x');
        Future\await([$publish, $drain], new TimeoutCancellation(self::WATCHDOG));

        self::assertSame(['PUB orders 1'], $transport->inner->controlLinesStartingWith('PUB', 1));
        self::assertSame([], $transport->lost);
        self::assertSame(['Connected', 'Disconnected', 'Reconnected', 'Closed'], $this->events);
    }

    /** @return iterable<string, array{bool}> */
    public static function publishesBesideTheDrain(): iterable
    {
        yield 'publish(), then drain()' => [true];
        yield 'drain(), then publish()' => [false];
    }

    /**
     * A pull consumer run holds messages the connection does not count, and its handler acks: the drain reconnects for
     * it, and asks it to hand over on the new connection.
     */
    public function testADrainReconnectsForAPullConsumerRun(): void
    {
        [$transport, $client] = $this->connectedToScriptedServer();
        $run = new HeldDrainParticipant();
        $run->held = 1;
        $client->addDrainParticipant($run);
        $transport->closeUnread();

        $drain = $client->drain();
        $this->waitUntil(static fn(): bool => $run->asked === 1);
        self::assertSame(1, $transport->inner->epoch());
        self::assertSame(ConnectionState::Draining, $client->state());

        $run->release();
        $drain->await(new TimeoutCancellation(self::WATCHDOG));
        self::assertSame(['Connected', 'Disconnected', 'Reconnected', 'Closed'], $this->events);
    }

    /**
     * A request made beside a drain with nothing left fails with the close, and does not start a reconnect of its own:
     * the listener hears of one loss.
     */
    public function testARequestBesideADrainWithNothingLeftStartsNoSecondReconnect(): void
    {
        [$server, $client] = $this->connected();
        // A first request, answered, so that the second one finds the reply inbox set up.
        $first = $client->request('svc', 'x');
        $this->waitUntil(static fn(): bool => $server->published() !== []);
        $replyTo = explode(' ', $server->published()[0][1])[2];
        $sid = $server->sidFor(substr($replyTo, 0, (int) strrpos($replyTo, '.')) . '.*');
        self::assertNotNull($sid);
        $server->send(ReconnectingTransport::msgFrame($replyTo, $sid, 'ok'));
        self::assertSame('ok', $first->await(new TimeoutCancellation(self::WATCHDOG))->payload);
        $this->closeBehind($server, '');

        $request = $client->request('svc', 'x');
        $request->ignore();
        $client->drain()->await(new TimeoutCancellation(self::WATCHDOG));

        try {
            $request->await(new TimeoutCancellation(self::WATCHDOG));
            self::fail('the request got a reply on a closed connection');
        } catch (ConnectionException $closed) {
            self::assertSame('Connection is not open', $closed->getMessage());
        }

        self::assertSame(['Connected', 'Disconnected', 'Closed'], $this->events);
        self::assertSame(1, $server->connections());
    }

    /**
     * Another fiber's read waits on the socket as the messages and the close come, and has not run again when the drain
     * begins: the messages are that read's. The drain finds the close behind them before it writes anything, and the read
     * gets them: over TLS it would get nothing any more.
     */
    #[DataProvider('transports')]
    public function testADrainWaitsForTheReadAnotherFiberHasUnderWay(bool $tls): void
    {
        [$server, $client] = $this->connected($tls);
        $read = $this->waitingRead($client);
        $server->send($this->msg('m1') . $this->msg('m2'));
        $server->closeClient();

        $client->drain()->await(new TimeoutCancellation(self::WATCHDOG));

        self::assertSame(['m1', 'm2'], $this->got);
        self::assertSame(ConnectionState::Closed, $client->state());
        $read->await(new TimeoutCancellation(self::WATCHDOG));
    }

    /**
     * The same with more than the waiting read takes at once: the rest stands behind it, and a write into the closed
     * socket would cost it over TCP as well. With drainSubscription() too, and no drain() at all.
     */
    #[DataProvider('largeBacklogs')]
    public function testMoreThanTheWaitingReadTakesAtOnceIsHandedOver(bool $tls, bool $subscriptionOnly): void
    {
        [$server, $client] = $this->connected($tls);
        $read = $this->waitingRead($client);
        $payloads = array_map(static fn(int $number): string => str_pad((string) $number, 1_000), range(1, 300));
        foreach ($payloads as $payload) {
            // One by one: of one large write a part would wait for the event loop, and the close behind it.
            $server->send($this->msg($payload));
        }
        $server->closeClient();

        $call = $subscriptionOnly ? $client->drainSubscription(1) : $client->drain();
        $call->await(new TimeoutCancellation(self::WATCHDOG));

        self::assertSame(array_map(trim(...), $payloads), array_map(trim(...), $this->got));
        $read->await(new TimeoutCancellation(self::WATCHDOG));
    }

    /** @return iterable<string, array{bool, bool}> */
    public static function largeBacklogs(): iterable
    {
        foreach (self::transports() as $transport => [$tls]) {
            yield $transport . ', drain()' => [$tls, false];
            yield $transport . ', drainSubscription()' => [$tls, true];
        }
    }

    /**
     * Publishes made beside a drain that finds the close behind the bytes of another fiber's read, each one turn of the
     * event loop later than the one before: the drain reconnects first, and each publish that resolves has arrived on the
     * new connection. The others failed.
     */
    #[DataProvider('transports')]
    public function testNoPublishMadeBesideADrainThatReconnectsForAWaitingReadIsLost(bool $tls): void
    {
        [$server, $client] = $this->connected($tls);
        $read = $this->waitingRead($client);
        $server->send($this->msg('m1') . $this->msg('m2'));
        $server->closeClient();

        $drain = $client->drain();
        [$failures, $resolved] = $this->publishATurnApart($client);
        $drain->await(new TimeoutCancellation(self::WATCHDOG));

        self::assertNotSame([], $resolved, 'the first publish waits in the reconnect buffer');
        sort($resolved);
        $this->waitUntil(static fn(): bool => count($server->published()) >= count($resolved));
        self::assertSame(array_map(static fn(int $turns): array => [1, "PUB orders.{$turns} 1"], $resolved), $server->published());
        self::assertContainsOnlyInstancesOf(ConnectionException::class, $failures);
        self::assertSame(['m1', 'm2'], $this->got);
        $read->await(new TimeoutCancellation(self::WATCHDOG));
    }

    /**
     * The drain's flush is long over, and a handler blocks PHP while the server sends a PING and closes: another fiber's
     * read waits for the PING, in front of the close. The handler's publish finds the close, and fails.
     */
    #[DataProvider('transports')]
    public function testAPublishOfAHandlerFailsWhenAReadWaitsInFrontOfTheClose(bool $tls): void
    {
        $gate = new DeferredFuture();
        [$server, $client] = $this->connected($tls, handler: function (NatsMessage $message, NatsClient $client) use ($gate): void {
            $gate->getFuture()->await();
            $this->server?->send("PING\r\n");
            $this->server?->closeClient();
            usleep(5_000);
            $this->acknowledge($message, $client);
        });
        $reads = [$this->waitingRead($client)];
        $server->send($this->msg('m1'));
        $this->waitUntil(fn(): bool => $this->got !== []);
        $reads[] = $this->waitingRead($client);

        $drain = $client->drain();
        // The drain's flush is over, and its delivery waits for the handler.
        $this->waitUntil(static fn(): bool => $reads[1]->isComplete());
        $reads[] = $this->waitingRead($client);
        $gate->complete();
        $drain->await(new TimeoutCancellation(self::WATCHDOG));

        self::assertCount(1, $this->refused);
        self::assertInstanceOf(ConnectionException::class, $this->refused[0]);
        self::assertSame(self::NOT_SENT, $this->refused[0]->getMessage());
        Future\awaitAll($reads, new TimeoutCancellation(self::WATCHDOG));
    }

    /**
     * The waiting read hands on its bytes one turn of the event loop late ({@see LateReadTransport}): the drain writes
     * nothing, and the recovery waits for that read before it closes the socket.
     */
    public function testTheRecoveryWaitsForAReadThatIsATurnLate(): void
    {
        $server = $this->server = LoopbackNatsServer::start();
        $options = $this->options($server->url());
        $transport = new LateReadTransport(new AmpSocketTransport($options));
        $client = $this->client($options, $transport);
        $this->subscribe($client, null);
        $read = $this->waitingRead($client);
        $server->send($this->msg('m1') . $this->msg('m2'));
        $server->closeClient();
        $transport->written = [];

        $client->drain()->await(new TimeoutCancellation(self::WATCHDOG));

        self::assertSame(['m1', 'm2'], $this->got);
        self::assertSame([], $transport->written);
        $read->await(new TimeoutCancellation(self::WATCHDOG));
    }

    /** Two publishes while the connection drains, the first beside a waiting read, the second once it is over: in order. */
    public function testPublishesBesideAndBehindAWaitingReadKeepTheirOrder(): void
    {
        $gate = new DeferredFuture();
        $transport = new ReconnectingTransport();
        $client = $this->client($this->options(), $transport);
        $this->subscribe($client, static function () use ($gate): void {
            $gate->getFuture()->await();
        });
        $transport->pushFrame($this->msg('m1'));
        $handling = $this->waitingRead($client);
        $this->waitUntil(fn(): bool => $this->got !== []);
        $drain = $client->drain();
        $this->waitUntil(static fn(): bool => $transport->controlLinesStartingWith('UNSUB') !== []);
        delay(0.02);
        $read = $this->waitingRead($client);

        $first = $client->publish('orders.1', 'x');
        delay(0);
        $transport->pushFrame("PING\r\n");
        $read->await(new TimeoutCancellation(self::WATCHDOG));
        $second = $client->publish('orders.2', 'x');
        Future\await([$first, $second], new TimeoutCancellation(self::WATCHDOG));
        $gate->complete();
        $drain->await(new TimeoutCancellation(self::WATCHDOG));

        self::assertSame(['PUB orders.1 1', 'PUB orders.2 1'], $transport->controlLinesStartingWith('PUB'));
        $handling->await(new TimeoutCancellation(self::WATCHDOG));
    }

    /**
     * A healthy server, and a handler that publishes without awaiting it, as its last act, beside another fiber's read:
     * the publishes are written before the drain finds the handler done and closes the connection.
     */
    public function testWhatAHandlerPublishesWithoutAwaitingItArrivesBeforeTheDrainCloses(): void
    {
        $gate = new DeferredFuture();
        /** @var list<Future<void>> $publishes */
        $publishes = [];
        [$server, $client] = $this->connected(handler: static function (NatsMessage $message, NatsClient $client) use ($gate, &$publishes): void {
            $gate->getFuture()->await();
            // The drain looks every millisecond whether the handler is done: its timer is due before any the publishes make.
            usleep(2_000);
            foreach ([1, 2, 3] as $number) {
                $publishes[] = $client->publish('orders.' . $number, 'x');
            }
        });
        $reads = [$this->waitingRead($client)];
        $server->send($this->msg('m1'));
        $this->waitUntil(fn(): bool => $this->got !== []);
        $reads[] = $this->waitingRead($client);

        $drain = $client->drain();
        $this->waitUntil(static fn(): bool => $reads[1]->isComplete());
        $reads[] = $this->waitingRead($client);
        $gate->complete();
        $drain->await(new TimeoutCancellation(self::WATCHDOG));

        Future\await($publishes, new TimeoutCancellation(self::WATCHDOG));
        $this->waitUntil(static fn(): bool => count($server->published()) >= 3);
        self::assertSame(['PUB orders.1 1', 'PUB orders.2 1', 'PUB orders.3 1'], array_column($server->published(), 1));
        Future\awaitAll($reads, new TimeoutCancellation(self::WATCHDOG));
    }

    /**
     * A publish made as the drain closes the connection, while another fiber's read still waits, and a Closed listener that
     * connects again: the publish fails on the old socket, and the new connection does not get it.
     */
    public function testAPublishWhoseDrainEndsMeanwhileDoesNotGoOutOnTheNextConnection(): void
    {
        $gate = new DeferredFuture();
        $transport = new ReconnectingTransport();
        /** @var NatsClient|null $client */
        $client = null;
        $client = $this->client($this->options(onEvent: static function (ConnectionEvent $event) use (&$client, $transport): void {
            if ($event === ConnectionEvent::Closed && $transport->epoch() === 0) {
                $client?->connect()->await();
            }
        }), $transport);
        $this->subscribe($client, static function () use ($gate): void {
            $gate->getFuture()->await();
        });
        $transport->pushFrame($this->msg('m1'));
        $reads = [$this->waitingRead($client)];
        $this->waitUntil(fn(): bool => $this->got !== []);
        /** @var Future<void>|null $publish */
        $publish = null;
        $transport->beforeClose = static function () use (&$publish, $client): void {
            $publish ??= $client->publish('orders', 'x');
        };

        $drain = $client->drain();
        $this->waitUntil(static fn(): bool => $transport->controlLinesStartingWith('UNSUB') !== []);
        delay(0.02);
        $reads[] = $this->waitingRead($client);
        $gate->complete();
        $drain->await(new TimeoutCancellation(self::WATCHDOG));

        self::assertInstanceOf(Future::class, $publish);
        $failure = self::failureOf($publish);
        self::assertInstanceOf(ConnectionException::class, $failure);
        self::assertSame(self::NOT_SENT, $failure->getMessage());
        self::assertSame(0, $failure->getCode());
        self::assertSame('The connection is gone', $failure->getPrevious()?->getMessage());
        self::assertSame(1, $transport->epoch());
        self::assertSame(ConnectionState::Open, $client->state());
        self::assertSame([], $transport->controlLinesStartingWith('PUB'));
        Future\awaitAll($reads, new TimeoutCancellation(self::WATCHDOG));
    }

    /** With no read waiting, nothing is waited for: each write is made before the event loop's next turn is over. */
    public function testWithNoReadWaitingTheWritesAreMadeAtOnce(): void
    {
        $transport = new ReconnectingTransport();
        $client = $this->client($this->options(), $transport);
        $this->subscribe($client, null);
        $second = $client->subscribe('other', static function (): void {})->await();
        $transport->answerPings = false;

        $subscriptionDrain = $client->drainSubscription($second);
        delay(0);
        self::assertSame(["UNSUB {$second}"], $transport->controlLinesStartingWith('UNSUB'));
        $transport->pushFrame("PONG\r\n");
        $subscriptionDrain->await(new TimeoutCancellation(self::WATCHDOG));

        $drain = $client->drain();
        delay(0);
        self::assertSame(["UNSUB {$second}", 'UNSUB 1'], $transport->controlLinesStartingWith('UNSUB'));
        $transport->pushFrame("PONG\r\n");
        $drain->await(new TimeoutCancellation(self::WATCHDOG));
    }

    /**
     * A healthy server, and drain() and drainSubscription() made while another fiber's read waits, in both orders and up to
     * two turns of the event loop apart: whichever comes first, the subscription gets its UNSUB, and only one. A flush of
     * drainSubscription() that began once the drain had taken over would report that the connection is not open.
     */
    #[DataProvider('bothDrains')]
    public function testASubscriptionBothDrainsTakeIsUnsubscribedOnce(bool $drainFirst, int $turns): void
    {
        $transport = new ReconnectingTransport();
        $client = $this->client($this->options(), $transport);
        $this->subscribe($client, null);
        $read = $this->waitingRead($client);

        $calls = [$drainFirst ? $client->drain() : $client->drainSubscription(1)];
        for ($turn = 0; $turn < $turns; $turn++) {
            delay(0);
        }
        $calls[] = $drainFirst ? $client->drainSubscription(1) : $client->drain();
        Future\await($calls, new TimeoutCancellation(self::WATCHDOG));

        self::assertSame(['UNSUB 1'], $transport->controlLinesStartingWith('UNSUB'));
        self::assertSame([], $this->errors);
        self::assertSame(ConnectionState::Closed, $client->state());
        $read->await(new TimeoutCancellation(self::WATCHDOG));
    }

    /** @return iterable<string, array{bool, int}> */
    public static function bothDrains(): iterable
    {
        foreach ([0, 1, 2] as $turns) {
            yield "drain(), drainSubscription() {$turns} turns later" => [true, $turns];
            yield "drainSubscription(), drain() {$turns} turns later" => [false, $turns];
        }
    }

    /** Another fiber's read that never ends does not hold the drain past its budget: closing the socket ends the read. */
    public function testAReadThatOutlastsTheDrainIsWaitedForWithinTheBudget(): void
    {
        $transport = new HeldFailingWriteTransport(new ReconnectingTransport());
        $client = $this->client($this->options(requestTimeoutMs: 200), $transport);
        $this->subscribe($client, null);
        $read = async(static fn(): int => $client->processIncoming(new TimeoutCancellation(self::WATCHDOG))->await());
        $read->ignore();
        delay(0.02);
        $transport->holdNextWriteContaining('UNSUB');

        $start = hrtime(true);
        $drain = $client->drain();
        $this->waitUntil(static fn(): bool => $transport->writeHeld());
        $transport->failHeldWrite(new StreamException('Broken pipe'));
        $drain->await(new TimeoutCancellation(self::WATCHDOG));
        $took = (hrtime(true) - $start) / 1e9;

        self::assertGreaterThan(0.19, $took);
        self::assertSame(['Broken pipe'], $this->errors);
        self::assertSame(['Connected', 'Closed'], $this->events);
        self::assertSame(ConnectionState::Closed, $client->state());
        self::assertNotInstanceOf(CancelledException::class, self::failureOf($read), 'the read ended with the socket');
    }

    /**
     * A transport of the application's own that finds the close and does not wake the read that waits
     * ({@see PeerClosingTransport}): the recovery and the drain wait for that read for one requestTimeoutMs, not for two,
     * and read nothing beside it.
     */
    #[DataProvider('callsBesideAReadThatIsNotWoken')]
    public function testAReadThatIsNotWokenIsWaitedForOnce(bool $drain, int $attempts): void
    {
        [$transport, $client] = $this->connectedToScriptedServer($attempts, requestTimeoutMs: 500);
        $read = $this->waitingRead($client);
        $transport->closeUnread($this->msg('m1'));

        $start = hrtime(true);
        $call = $drain ? $client->drain() : $client->publish('orders', 'x');
        $call->await(new TimeoutCancellation(self::WATCHDOG));
        $this->waitUntil(fn(): bool => in_array($drain ? 'Closed' : 'Reconnected', $this->events, true));
        $took = (hrtime(true) - $start) / 1e9;

        self::assertGreaterThan(0.49, $took);
        self::assertLessThan(0.9, $took);
        self::assertSame([], $this->got);
        self::assertSame([], $transport->lost);
        $read->ignore();
    }

    /** @return iterable<string, array{bool, int}> */
    public static function callsBesideAReadThatIsNotWoken(): iterable
    {
        yield 'publish()' => [false, 100];
        yield 'drain()' => [true, 100];
        yield 'drain(), no attempt allowed' => [true, 0];
    }

    /**
     * A drain() that cannot wait for a reconnect closes the connection and fails. Its deadline goes with it: on the next
     * connection, and with that deadline long past, a delivery still hands over more than one message.
     */
    public function testTheDeadlineOfADrainThatFailedDoesNotHoldOnTheNextConnection(): void
    {
        $transport = new ReconnectingTransport();
        $client = $this->client($this->options(wait: false, requestTimeoutMs: 100), $transport);
        $transport->refuseDials();
        $transport->dropConnection();
        $client->processIncoming(new TimeoutCancellation(0.01))->ignore();
        $this->waitUntil(static fn(): bool => $client->state() === ConnectionState::Connecting);
        $failure = self::failureOf($client->drain());
        self::assertSame('Cannot drain while reconnecting: the connection was closed instead', $failure?->getMessage());

        $transport->acceptDials();
        $client->connect()->await(new TimeoutCancellation(self::WATCHDOG));
        $this->subscribe($client, null);
        delay(0.12);
        $transport->pushFrame($this->msg('m1') . $this->msg('m2'));
        $client->processIncoming(new TimeoutCancellation(self::WATCHDOG))->await();

        self::assertSame(['m1', 'm2'], $this->got);
    }

    /**
     * A server that does not come back: the drain takes its budget, hands over the first message, whose ack fails, as a
     * drain without a connection does, and names the number of the others.
     */
    public function testAServerThatDoesNotComeBackCostsTheBudgetAndTheRestIsCounted(): void
    {
        [$transport, $client] = $this->connectedToScriptedServer(requestTimeoutMs: 200, handler: $this->acknowledge(...));
        $transport->inner->refuseDials();
        $transport->closeUnread($this->msg('m1') . $this->msg('m2') . $this->msg('m3'));

        $start = hrtime(true);
        $client->drain()->await(new TimeoutCancellation(self::WATCHDOG));

        self::assertGreaterThan(0.19, (hrtime(true) - $start) / 1e9);
        self::assertSame(['m1'], $this->got);
        self::assertCount(1, $this->refused);
        self::assertSame(['drain deadline exceeded: 2 buffered message(s) were not delivered before close'], $this->errors);
        self::assertSame(['Connected', 'Disconnected', 'Closed'], $this->events);
    }

    /**
     * A Disconnected listener that takes longer than the drain's budget holds the reconnect up, which has read the old
     * socket by then (#494): the first message is handed over and the others are counted, where all of them went with the
     * socket and nothing said so.
     */
    public function testADisconnectedListenerThatOutlastsTheBudgetDoesNotHideTheMessages(): void
    {
        [$server, $client] = $this->connected(
            requestTimeoutMs: 200,
            // The budget's timer can fire a moment before the deadline. The first message takes the drain past it.
            handler: static function (): void {
                delay(0.005);
            },
            onEvent: static function (ConnectionEvent $event): void {
                if ($event === ConnectionEvent::Disconnected) {
                    delay(0.4);
                }
            },
        );
        $this->closeBehind($server, $this->msg('m1') . $this->msg('m2') . $this->msg('m3'));

        $client->drain()->await(new TimeoutCancellation(self::WATCHDOG));

        self::assertSame(['m1'], $this->got);
        self::assertSame(['drain deadline exceeded: 2 buffered message(s) were not delivered before close'], $this->errors);
        self::assertSame(['Connected', 'Disconnected', 'Closed'], $this->events);
        self::assertSame(1, $server->connections());
    }

    /**
     * The same with an -ERR behind the messages. The reconnect has read it as well, and reports it once the Disconnected
     * listener is done: the drain has counted what it gave up by then (#494). The reconnect must not dial after that, on a
     * connection the drain has closed.
     */
    public function testAReconnectThatADrainGaveUpOnReportsTheErrAndDoesNotDial(): void
    {
        [$server, $client] = $this->connected(
            requestTimeoutMs: 200,
            onEvent: static function (ConnectionEvent $event): void {
                if ($event === ConnectionEvent::Disconnected) {
                    delay(0.3);
                }
            },
            onError: static function (string $error): void {
                if ($error === self::STALE_REPORT) {
                    delay(0.3);
                }
            },
        );
        $this->closeBehind($server, $this->msg('m1') . $this->msg('m2') . self::STALE);

        $client->drain()->await(new TimeoutCancellation(self::WATCHDOG));

        self::assertSame(['m1'], $this->got);
        self::assertSame(['drain deadline exceeded: 1 buffered message(s) were not delivered before close', self::STALE_REPORT], $this->errors);
        self::assertSame(['Connected', 'Disconnected', 'Closed'], $this->events);
        self::assertSame(1, $server->connections());
    }

    /**
     * A client that may not reconnect, or not wait for it, whose error listener takes longer than the drain's budget to
     * hear of the close: the drain has read the messages by then, and counts them.
     */
    #[DataProvider('clientsThatStayWithoutAConnection')]
    public function testAnErrorListenerThatOutlastsTheBudgetDoesNotHideTheMessages(bool $tls, bool $reconnect, int $attempts, bool $wait): void
    {
        [$server, $client] = $this->connected(
            $tls,
            $reconnect,
            $attempts,
            $wait,
            onError: static function (string $error): void {
                if ($error === self::FOUND_CLOSED) {
                    delay(0.4);
                }
            },
            requestTimeoutMs: 200,
        );
        $this->closeBehind($server, $this->msg('m1') . $this->msg('m2') . $this->msg('m3'));

        $client->drain()->await(new TimeoutCancellation(self::WATCHDOG));

        self::assertSame([], $this->got);
        self::assertSame([self::FOUND_CLOSED, 'drain deadline exceeded: 3 buffered message(s) were not delivered before close'], $this->errors);
        self::assertSame(['Connected', 'Closed'], $this->events);
    }

    /** A drain whose budget runs out while the reconnect dials leaves the socket alone: it is the new connection's. */
    public function testADrainThatGivesUpOnADialDoesNotAskTheNewSocket(): void
    {
        [$transport, $client] = $this->connectedToScriptedServer(requestTimeoutMs: 200);
        $transport->inner->holdNextDial();
        $this->resources()->onRelease($transport->inner->releaseDial(...), 'the held reconnect dial');
        $transport->closeUnread($this->msg('m1') . $this->msg('m2'));

        $drain = $client->drain();
        $this->waitUntil(static fn(): bool => count($transport->inner->connectCalls) === 2);
        $asked = $transport->peerChecks;
        $drain->await(new TimeoutCancellation(self::WATCHDOG));

        self::assertSame($asked, $transport->peerChecks);
        self::assertSame(['m1'], $this->got);
        self::assertSame(['drain deadline exceeded: 1 buffered message(s) were not delivered before close'], $this->errors);
    }

    /** A reconnect that gives up within the budget reports the messages, as it does without a drain, and ends the drain. */
    public function testAReconnectThatGivesUpEndsTheDrain(): void
    {
        [$transport, $client] = $this->connectedToScriptedServer(attempts: 1);
        $transport->inner->refuseDials();
        $transport->closeUnread($this->msg('m1') . $this->msg('m2'));

        $client->drain()->await(new TimeoutCancellation(self::WATCHDOG));

        self::assertSame([], $this->got);
        self::assertSame(['Connection closed: 2 parsed inbound message(s) were discarded undelivered'], $this->errors);
        self::assertSame(['Connected', 'Disconnected', 'Closed'], $this->events);
    }

    /**
     * A publish made while the connection drains, whose write fails: a ConnectionException, the write's own error behind
     * it, where Amp's StreamException came through, which `catch (NatsThrowable)` misses (#480).
     *
     * @param class-string<\Throwable> $errorClass
     */
    #[DataProvider('writeErrors')]
    public function testAPublishWhoseWriteFailsDuringTheDrainFailsWithAConnectionException(string $errorClass): void
    {
        [$transport, $client] = $this->connectedToScriptedServer(requestTimeoutMs: 200);
        $drain = $this->drainHeldInItsFlush($transport, $client);
        $error = new $errorClass('Broken pipe');
        $transport->inner->failNextWriteContaining('PUB orders', $error);

        $failure = self::failureOf($client->publish('orders', 'x'));

        self::assertInstanceOf(ConnectionException::class, $failure);
        self::assertSame(self::NOT_SENT, $failure->getMessage());
        self::assertSame(0, $failure->getCode());
        self::assertSame($error, $failure->getPrevious());
        $drain->await(new TimeoutCancellation(self::WATCHDOG));
        self::assertCount(1, $transport->inner->connectCalls, 'nothing reconnects while the connection drains');
    }

    /** @return iterable<string, array{class-string<\Throwable>}> What a built-in transport's write throws. */
    public static function writeErrors(): iterable
    {
        yield 'StreamException' => [StreamException::class];
        yield 'TransportClosedException' => [TransportClosedException::class];
    }

    /**
     * The same for a publish whose first write was under way as the drain began: that write fails, the one that follows on
     * the draining connection fails too, and the publish carries the second error.
     */
    public function testAPublishWhoseWriteFailsAsTheDrainBeginsFailsWithAConnectionException(): void
    {
        $inner = new ReconnectingTransport();
        $transport = new HeldFailingWriteTransport($inner);
        $client = $this->client($this->options(requestTimeoutMs: 200), $transport);
        $this->subscribe($client, null);
        $inner->answerPings = false;
        $transport->holdNextWriteContaining('PUB orders');
        $publish = $client->publish('orders', 'x');
        $this->waitUntil(static fn(): bool => $transport->writeHeld());
        $drain = $client->drain();
        $this->waitUntil(static fn(): bool => $client->state() === ConnectionState::Draining);
        $second = new StreamException('Broken pipe, again');
        $inner->failNextWriteContaining('PUB orders', $second);

        $transport->failHeldWrite(new StreamException('Broken pipe'));
        $failure = self::failureOf($publish);

        self::assertInstanceOf(ConnectionException::class, $failure);
        self::assertSame(self::NOT_SENT, $failure->getMessage());
        self::assertSame($second, $failure->getPrevious());
        $drain->await(new TimeoutCancellation(self::WATCHDOG));
        self::assertCount(1, $inner->connectCalls, 'nothing reconnects while the connection drains');
    }

    /**
     * The drain's own write has failed, over a transport that cannot tell whether the server has closed the socket: the
     * drain closes it before it delivers, so that a publish made meanwhile fails instead of going into it.
     */
    public function testAPublishFailsOnceTheDrainsOwnWriteHasFailed(): void
    {
        $inner = new ReconnectingTransport();
        $transport = new HeldFailingWriteTransport($inner);
        $gate = new DeferredFuture();
        $client = $this->client($this->options(), $transport);
        $this->subscribe($client, static function () use ($gate): void {
            $gate->getFuture()->await();
        });
        $inner->pushFrame($this->msg('m1'));
        $read = async(static fn(): int => $client->processIncoming(new TimeoutCancellation(self::WATCHDOG))->await());
        $this->waitUntil(fn(): bool => $this->got !== []);
        $transport->holdNextWriteContaining('UNSUB');

        $drain = $client->drain();
        $this->waitUntil(static fn(): bool => $transport->writeHeld());
        $transport->failHeldWrite(new StreamException('Broken pipe'));
        $this->waitUntil(static fn(): bool => !$inner->sessionLive());
        $failure = self::failureOf($client->publish('orders', 'x'));
        $gate->complete();
        $drain->await(new TimeoutCancellation(self::WATCHDOG));
        $read->await(new TimeoutCancellation(self::WATCHDOG));

        self::assertInstanceOf(ConnectionException::class, $failure);
        self::assertSame(self::NOT_SENT, $failure->getMessage());
        self::assertSame(['Broken pipe'], $this->errors);
        self::assertSame(['Connected', 'Closed'], $this->events);
    }

    /** The server closes the connection while it drains: a publish made then is not written into the closed socket. */
    public function testAPublishDuringTheDrainLooksForAClosedSocketBeforeItWrites(): void
    {
        [$transport, $client] = $this->connectedToScriptedServer(requestTimeoutMs: 200);
        $drain = $this->drainHeldInItsFlush($transport, $client);
        $transport->closeUnread();

        $failure = self::failureOf($client->publish('orders', 'x'));

        self::assertInstanceOf(ConnectionException::class, $failure);
        self::assertSame(self::NOT_SENT, $failure->getMessage());
        self::assertSame(self::FOUND_CLOSED, $failure->getPrevious()?->getMessage());
        self::assertSame([], $transport->lost);
        $drain->await(new TimeoutCancellation(self::WATCHDOG));
    }

    /**
     * drainSubscription() hands over what stood in front of the close, and reports the close it found. Two at once share
     * the reconnect. With waitForReconnect off it does not wait for the reconnect, which has to read the messages before
     * the subscription goes.
     */
    #[DataProvider('subscriptionDrains')]
    public function testDrainSubscriptionHandsOverWhatStoodInFrontOfTheClose(bool $tls, bool $wait, bool $two): void
    {
        [$server, $client] = $this->connected($tls, wait: $wait);
        $other = $client->subscribe('other', static function (): void {})->await();
        $client->flush()->await(new TimeoutCancellation(self::WATCHDOG));
        $this->closeBehind($server, $this->msg('m1') . $this->msg('m2'));

        $drains = $two ? [$client->drainSubscription($other), $client->drainSubscription(1)] : [$client->drainSubscription(1)];
        Future\await($drains, new TimeoutCancellation(self::WATCHDOG));

        self::assertSame(['m1', 'm2'], $this->got);
        self::assertSame(array_fill(0, count($drains), self::FOUND_CLOSED), $this->errors);
        $this->waitUntil(fn(): bool => in_array('Reconnected', $this->events, true));
        self::assertSame(['Connected', 'Disconnected', 'Reconnected'], $this->events);
        self::assertSame(2, $server->connections());
    }

    /** @return iterable<string, array{bool, bool, bool}> */
    public static function subscriptionDrains(): iterable
    {
        foreach (self::transports() as $transport => [$tls]) {
            yield $transport => [$tls, true, false];
            yield $transport . ', two at once' => [$tls, true, true];
            yield $transport . ', waitForReconnect off' => [$tls, false, false];
        }
    }

    /** With reconnect off the connection closes, and the messages are reported, as after any other write (#472). */
    public function testDrainSubscriptionWithReconnectOffReportsTheMessages(): void
    {
        [$server, $client] = $this->connected(reconnect: false);
        $this->closeBehind($server, $this->msg('m1') . $this->msg('m2'));

        $client->drainSubscription(1)->await(new TimeoutCancellation(self::WATCHDOG));

        self::assertSame([], $this->got);
        self::assertSame(['Connection closed: 2 parsed inbound message(s) were discarded undelivered', self::FOUND_CLOSED], $this->errors);
        self::assertSame(['Connected', 'Closed'], $this->events);
    }

    /**
     * A loop of reads beside a drain whose socket is gone gives the event loop its turns, so that the drain sees its
     * handlers done and ends. Every read of such a socket returns at once, and the loop used to spin with no timer firing
     * any more. Past 1,000 reads `tests/Support/SpinBreakingTransport.php` pauses each, so that a spin fails the test
     * instead of hanging it.
     *
     * @param bool $closed Whether the drain has closed the socket, its write having failed, or the socket is at its end,
     *        the server having closed it once the drain's PING was written.
     */
    #[DataProvider('deadSockets')]
    public function testALoopOfReadsBesideTheDrainDoesNotSpin(bool $closed): void
    {
        if ($closed) {
            $server = $this->server = LoopbackNatsServer::start();
            $options = $this->options($server->url(), reconnect: false);
            $transport = new SpinBreakingTransport(new AmpSocketTransport($options), 1_000);
            $send = $server->send(...);
            $end = $server->closeClient(...);
        } else {
            $options = $this->options(reconnect: false);
            $inner = new ReconnectingTransport();
            $transport = new SpinBreakingTransport($inner, 1_000);
            $send = $inner->pushFrame(...);
            $end = static function () use ($inner): void {
                $inner->answerPings = false;
                $inner->afterWrite = static fn(string $bytes) => $bytes === "PING\r\n" ? $inner->dropConnection() : null;
            };
        }

        $client = $this->client($options, $transport);
        $this->subscribe($client, static function (): void {
            delay(0.02);
        });
        $send($this->msg('m1') . $this->msg('m2') . $this->msg('m3'));
        $loop = async(static function () use ($client): void {
            while ($client->state() !== ConnectionState::Closed) {
                try {
                    $client->processIncoming(new TimeoutCancellation(self::WATCHDOG))->await();
                } catch (ConnectionException) {
                    // Closed meanwhile: the loop's condition ends it.
                }
            }
        });
        $this->waitUntil(fn(): bool => $this->got !== []);
        $end();

        $client->drain()->await(new TimeoutCancellation(self::WATCHDOG));

        $loop->await(new TimeoutCancellation(self::WATCHDOG));
        self::assertSame(['m1', 'm2', 'm3'], $this->got);
        self::assertLessThan(1_000, $transport->reads);
    }

    /** @return iterable<string, array{bool}> */
    public static function deadSockets(): iterable
    {
        yield 'closed by the drain' => [true];
        yield 'at its end' => [false];
    }

    /**
     * Another fiber's read of the client, which waits on the socket when this returns.
     *
     * @return Future<int>
     */
    private function waitingRead(NatsClient $client): Future
    {
        $read = async(static fn(): int => $client->processIncoming(new TimeoutCancellation(self::WATCHDOG))->await());
        $read->ignore();
        delay(0.02);

        return $read;
    }

    /**
     * Makes ten publishes, each one turn of the event loop later than the one before, and waits for them.
     *
     * @return array{array<int, \Throwable>, list<int>} What they failed with, and the turns after which one resolved.
     */
    private function publishATurnApart(NatsClient $client): array
    {
        $publishes = [];
        for ($turns = 0; $turns < 10; $turns++) {
            $publishes[] = async(static function () use ($client, $turns): void {
                for ($turn = 0; $turn < $turns; $turn++) {
                    delay(0);
                }

                $client->publish('orders.' . $turns, 'x')->await();
            });
        }

        [$failures, $resolved] = Future\awaitAll($publishes, new TimeoutCancellation(self::WATCHDOG));

        return [$failures, array_keys($resolved)];
    }

    /** Publishes an ack for $message, and records what that fails with. */
    private function acknowledge(NatsMessage $message, NatsClient $client): void
    {
        $failure = self::failureOf($client->publish('ack.' . $message->payload, 'x'));
        if ($failure !== null) {
            $this->refused[] = $failure;
        }
    }

    /**
     * Starts a drain() that stays in its flush, the server not answering its PING, and returns once it is there.
     *
     * @return Future<void>
     */
    private function drainHeldInItsFlush(PeerClosingTransport $transport, NatsClient $client): Future
    {
        $transport->inner->answerPings = false;
        $drain = $client->drain();
        $this->waitUntil(static fn(): bool => $transport->inner->controlLinesStartingWith('UNSUB') !== []);
        self::assertSame(ConnectionState::Draining, $client->state());

        return $drain;
    }

    /**
     * A client on a loopback server, subscribed to "in", with nothing left unread.
     *
     * @param (\Closure(NatsMessage, NatsClient): void)|null $handler Called with each message of "in", once it is recorded.
     * @param (\Closure(ConnectionEvent): void)|null $onEvent
     * @param (\Closure(string): void)|null $onError
     * @return array{LoopbackNatsServer, NatsClient}
     */
    private function connected(
        bool $tls = false,
        bool $reconnect = true,
        int $attempts = 100,
        bool $wait = true,
        ?\Closure $handler = null,
        ?\Closure $onEvent = null,
        ?\Closure $onError = null,
        int $requestTimeoutMs = 10_000,
    ): array {
        if ($tls && !\extension_loaded('openssl')) {
            self::markTestSkipped('ext-openssl is required to generate the self-signed test certificate');
        }

        $server = $this->server = LoopbackNatsServer::start($tls);
        $options = $this->options($server->url(), $reconnect, $attempts, $wait, $requestTimeoutMs, $onEvent, $onError);
        $client = $this->client($options, new AmpSocketTransport($options));
        $this->subscribe($client, $handler);

        return [$server, $client];
    }

    /**
     * @param (\Closure(NatsMessage, NatsClient): void)|null $handler Called with each message of "in", once it is recorded.
     * @return array{PeerClosingTransport, NatsClient}
     */
    private function connectedToScriptedServer(int $attempts = 100, int $requestTimeoutMs = 10_000, ?\Closure $handler = null): array
    {
        $transport = new PeerClosingTransport(new ReconnectingTransport());
        $client = $this->client($this->options(attempts: $attempts, requestTimeoutMs: $requestTimeoutMs), $transport);
        $this->subscribe($client, $handler);

        return [$transport, $client];
    }

    /**
     * @param int $requestTimeoutMs The drain's budget: by default far beyond {@see self::WATCHDOG}.
     * @param (\Closure(ConnectionEvent): void)|null $onEvent
     * @param (\Closure(string): void)|null $onError Called with the message of each error, once it is recorded.
     */
    private function options(
        string $url = 'nats://127.0.0.1:4222',
        bool $reconnect = true,
        int $attempts = 100,
        bool $wait = true,
        int $requestTimeoutMs = 10_000,
        ?\Closure $onEvent = null,
        ?\Closure $onError = null,
    ): NatsOptions {
        return new NatsOptions(
            servers: [$url],
            requestTimeoutMs: $requestTimeoutMs,
            reconnectEnabled: $reconnect,
            maxReconnectAttempts: $attempts,
            reconnectDelayMs: 1,
            reconnectMaxDelayMs: 2,
            reconnectJitterMs: 0,
            pingIntervalSeconds: 0,
            tlsVerifyPeer: false,
            errorListener: function (\Throwable $error) use ($onError): void {
                $this->errors[] = $error->getMessage();
                $onError?->__invoke($error->getMessage());
            },
            connectionListener: function (ConnectionEvent $event) use ($onEvent): void {
                $this->events[] = $event->name;
                $onEvent?->__invoke($event);
            },
            waitForReconnect: $wait,
        );
    }

    private function client(NatsOptions $options, TransportInterface $transport): NatsClient
    {
        $client = $this->own(new NatsClient($options, $transport));
        $client->connect()->await();

        return $client;
    }

    /** @param (\Closure(NatsMessage, NatsClient): void)|null $handler */
    private function subscribe(NatsClient $client, ?\Closure $handler): void
    {
        $sid = $client->subscribe('in', function (NatsMessage $message) use ($client, $handler): void {
            $this->got[] = $message->payload;
            $handler?->__invoke($message, $client);
        })->await();
        self::assertSame(1, $sid);
        $client->flush()->await(new TimeoutCancellation(self::WATCHDOG));
    }

    private function msg(string $payload): string
    {
        return ReconnectingTransport::msgFrame('in', 1, $payload);
    }

    /** The server sends $bytes and closes the connection, and nothing reads either. */
    private function closeBehind(LoopbackNatsServer $server, string $bytes): void
    {
        $server->send($bytes);
        $server->closeClient();
        delay(0.05);
    }

    /** @param Future<mixed> $future */
    private static function failureOf(Future $future): ?\Throwable
    {
        try {
            $future->await(new TimeoutCancellation(self::WATCHDOG));
        } catch (\Throwable $failure) {
            return $failure;
        }

        return null;
    }

    private function waitUntil(\Closure $condition): void
    {
        $deadline = hrtime(true) + self::WATCHDOG * 1_000_000_000;
        while (!$condition()) {
            if (hrtime(true) > $deadline) {
                self::fail('condition not reached within ' . self::WATCHDOG . ' s');
            }

            delay(0.001);
        }
    }
}
