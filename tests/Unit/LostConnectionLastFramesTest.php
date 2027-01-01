<?php

declare(strict_types=1);

namespace IDCT\NATS\Tests\Unit;

use Amp\CancelledException;
use Amp\Future;
use Amp\TimeoutCancellation;
use IDCT\NATS\Connection\Enum\ConnectionEvent;
use IDCT\NATS\Connection\Enum\ConnectionState;
use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;
use IDCT\NATS\Core\NatsMessage;
use IDCT\NATS\Exception\ConnectionException;
use IDCT\NATS\Tests\Support\LoopbackNatsServer;
use IDCT\NATS\Tests\Support\OwnsTestResources;
use IDCT\NATS\Tests\Support\PeerClosingTransport;
use IDCT\NATS\Tests\Support\ReconnectingTransport;
use IDCT\NATS\Transport\AmpSocketTransport;
use IDCT\NATS\Transport\TransportInterface;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

use function Amp\async;
use function Amp\delay;

/**
 * What a server sent before it closed the connection, and nothing had read when a write or a read noticed the close
 * (#472): the deliveries that came while a handler blocked PHP, and the -ERR 'Stale Connection' of a server that gave up
 * on the client meanwhile.
 *
 * Such bytes used to hide the close from the check before a write ({@see PeerClosedBeforeWriteTest}), so that an ACK was
 * taken by the closed socket and lost without an error, and the reconnect that the next write started closed the socket
 * with the deliveries still in it. The check now sees the close behind them, and the recovery reads them before it closes
 * the socket: the messages are handed over, the -ERR is reported.
 *
 * Most tests run on a real loopback socket (`tests/Support/LoopbackNatsServer.php`); those that need the server's last
 * words in chunks of their own use `tests/Support/PeerClosingTransport.php`. A timeout given to an await only ends a
 * broken test ({@see self::WATCHDOG}).
 */
final class LostConnectionLastFramesTest extends TestCase
{
    use OwnsTestResources;

    /** Seconds after which a wait that should have ended fails the test. */
    private const WATCHDOG = 3;

    private const STALE = "-ERR 'Stale Connection'\r\n";
    private const STALE_REPORT = "The server the connection left sent an error frame: 'Stale Connection'";

    private ?LoopbackNatsServer $server = null;

    /** @var list<string> The payloads the handler of "in" got. */
    private array $got = [];

    /** @var list<string> What the error listener heard. */
    private array $errors = [];

    /** @var list<string> The connection events. */
    private array $events = [];

    protected function tearDown(): void
    {
        $this->server?->close();
        $this->releaseOwnedResources();
    }

    /**
     * An ACK and a publish behind a PING, two messages, an -ERR and the close arrive on the next connection, once each,
     * both messages are handed over, once and in order, and the listener hears the -ERR. The PING is not answered: the
     * next server did not ask.
     */
    public function testTheWritesArriveAndWhatStoodInFrontOfTheCloseIsHandedOver(): void
    {
        [$server, $client] = $this->connected();
        $server->send("PING\r\n" . $this->msg('m1') . $this->hmsg('m2') . self::STALE);
        $this->closeUnread();

        $client->jetStream()->ack(new NatsMessage('orders', 1, '$JS.ACK.ORDERS.worker.1.1.1.0.0', 'x'))->await(new TimeoutCancellation(self::WATCHDOG));
        $client->publish('orders', 'x')->await(new TimeoutCancellation(self::WATCHDOG));
        $this->waitUntil(static fn(): bool => count($server->published()) >= 2);
        $client->flush()->await(new TimeoutCancellation(self::WATCHDOG));

        self::assertSame([[1, 'PUB $JS.ACK.ORDERS.worker.1.1.1.0.0 4'], [1, 'PUB orders 1']], $server->published());
        self::assertSame(['m1', 'm2 K=v'], $this->got);
        self::assertSame([self::STALE_REPORT], $this->errors);
        self::assertSame(['Connected', 'Disconnected', 'Reconnected'], $this->events);
        self::assertSame([], $server->pongs());
    }

    /**
     * Publishes made at once all arrive. Read by the check before a write, which suspends for it, what stood in front of
     * the close let one of them write into the closed socket.
     */
    #[DataProvider('publishesAtOnce')]
    public function testPublishesMadeAtOnceAllArrive(int $publishes): void
    {
        [$server, $client] = $this->connected();
        $server->send("PING\r\n" . $this->msg('m1') . $this->hmsg('m2') . self::STALE);
        $this->closeUnread();

        $made = [];
        for ($publish = 1; $publish <= $publishes; $publish++) {
            $made[] = $client->publish('orders.' . $publish, 'x');
        }

        Future\await($made, new TimeoutCancellation(self::WATCHDOG));
        $this->waitUntil(static fn(): bool => count($server->published()) >= $publishes);
        $client->flush()->await(new TimeoutCancellation(self::WATCHDOG));

        self::assertSame(array_map(static fn(int $publish): array => [1, "PUB orders.{$publish} 1"], range(1, $publishes)), $server->published());
        self::assertSame(['m1', 'm2 K=v'], $this->got);
        self::assertSame([self::STALE_REPORT], $this->errors);
    }

    /** @return iterable<string, array{int}> */
    public static function publishesAtOnce(): iterable
    {
        yield 'two' => [2];
        yield 'five' => [5];
    }

    /**
     * A push worker: the handler of the first message blocks PHP while more messages come and the server closes, then
     * publishes its ACK. What was queued behind the first message and what was still unread is handled once, in order, and
     * every ACK arrives.
     */
    public function testAWorkerWhoseHandlerBlocksHandlesTheRestOnceAndInOrder(): void
    {
        $server = null;
        $handler = function (NatsMessage $message) use (&$client, &$server): void {
            self::assertInstanceOf(NatsClient::class, $client);
            self::assertInstanceOf(LoopbackNatsServer::class, $server);
            if ($message->payload === 'm1') {
                $server->send($this->msg('m3') . $this->msg('m4') . self::STALE);
                $server->closeClient();
                usleep(20_000);
            }

            $client->publish('ack.' . $message->payload, 'x')->await(new TimeoutCancellation(self::WATCHDOG));
        };
        [$server, $client] = $this->connected(handler: $handler);
        $server->send($this->msg('m1') . $this->msg('m2'));
        $client->processIncoming(new TimeoutCancellation(self::WATCHDOG))->await();
        $this->waitUntil(static fn(): bool => count($server->published()) >= 4);

        self::assertSame(['m1', 'm2', 'm3', 'm4'], $this->got);
        self::assertSame([[1, 'PUB ack.m1 1'], [1, 'PUB ack.m2 1'], [1, 'PUB ack.m3 1'], [1, 'PUB ack.m4 1']], $server->published());
        self::assertSame([self::STALE_REPORT], $this->errors);
    }

    /**
     * With reconnect off the write fails instead of vanishing, the -ERR is reported, and the messages are reported as
     * discarded: a handler could not ack them any more.
     */
    #[DataProvider('writesWithReconnectOff')]
    public function testWithReconnectOffTheWriteFailsAndTheMessagesAreReported(string $write): void
    {
        [$server, $client] = $this->connected(new NatsOptions(reconnectEnabled: false, requestTimeoutMs: 1_000, pingIntervalSeconds: 0));
        $server->send($this->msg('m1') . $this->msg('m2') . self::STALE);
        $this->closeUnread();

        try {
            ($write === 'publish' ? $client->publish('orders', 'x') : $client->request('svc', 'x'))->await(new TimeoutCancellation(self::WATCHDOG));
            self::fail('the write behind the close went through');
        } catch (ConnectionException $failed) {
            self::assertSame('Reconnect is disabled', $failed->getMessage());
        }

        self::assertSame([self::STALE_REPORT, 'Connection closed: 2 parsed inbound message(s) were discarded undelivered'], $this->errors);
        self::assertSame([], $this->got);
        self::assertSame(['Connected', 'Closed'], $this->events);
        self::assertSame(1, $server->connections());
    }

    /** @return iterable<string, array{string}> */
    public static function writesWithReconnectOff(): iterable
    {
        yield 'publish()' => ['publish'];
        yield 'request()' => ['request'];
    }

    /** A read has taken the beginning of a message, and its end waits in front of the close: it is one message. */
    public function testAMessageAReadHasBegunIsCompleted(): void
    {
        [$server, $client] = $this->connected();
        $message = $this->msg('m1');
        $server->send(substr($message, 0, -3));
        $client->processIncoming(new TimeoutCancellation(self::WATCHDOG))->await();
        self::assertSame([], $this->got);
        $server->send(substr($message, -3) . $this->msg('m2'));
        $this->closeUnread();

        $this->publishAndWait($client);

        self::assertSame(['m1', 'm2'], $this->got);
        self::assertSame([], $this->errors);
    }

    /**
     * More messages than a subscription's queue holds (1,024), in several reads: the recovery reads them all before one is
     * delivered. In one read they would not reach the bound (#490).
     */
    public function testMoreMessagesThanTheQueueBoundAreAllHandedOver(): void
    {
        [, $client, $transport] = $this->connected();
        $payloads = self::payloads(2_000, 400);
        $this->sendWhileChecksTake($transport, implode('', array_map($this->msg(...), $payloads)));
        $this->closeUnread($transport);

        $this->publishAndWait($client);

        self::assertSame($payloads, $this->got);
        self::assertSame([], $this->errors);
    }

    /** 800 KB in front of the close: more than one read returns, and far more than checks held up to 2.52.21 (64 KiB). */
    public function testABacklogOfManyReadsIsAllHandedOver(): void
    {
        [, $client, $transport] = $this->connected();
        $payloads = self::payloads(800, 1_000);
        $this->sendWhileChecksTake($transport, implode('', array_map($this->msg(...), $payloads)));
        $this->closeUnread($transport);

        $this->publishAndWait($client);

        self::assertSame($payloads, $this->got);
        self::assertSame([], $this->errors);
    }

    /**
     * The queue that subscribeQueue() returns gets such a backlog in one delivery, after the last read of it: nobody could
     * have polled it in between, so all of it counts as one read's (#490). Up to 2.52.27 it kept 1,024 messages.
     */
    public function testAPollingQueueKeepsABacklogOfManyReadsPastItsBound(): void
    {
        [, $client, $transport] = $this->connected();
        $queue = $client->subscribeQueue('jobs')->await();
        $client->flush()->await(new TimeoutCancellation(self::WATCHDOG));
        $payloads = self::payloads(2_000, 400);
        $this->sendWhileChecksTake($transport, implode('', array_map(static fn(string $payload): string => ReconnectingTransport::msgFrame('jobs', $queue->sid, $payload), $payloads)));
        $this->closeUnread($transport);

        $this->publishAndWait($client);

        self::assertSame($payloads, array_map(static fn(NatsMessage $message): string => $message->payload, $queue->fetchAll(2_000)));
        self::assertSame(0, $queue->droppedCount());
        self::assertSame([], $this->errors);
    }

    /**
     * What checks took from a connection that is still open is all handed over. It comes back in reads of the usual size,
     * with a delivery in between: in one piece, 5,000 messages were 3,976 too many for the queue up to 2.52.27 (#490).
     */
    public function testABacklogTakenFromAnOpenConnectionIsAllHandedOver(): void
    {
        [$server, $client, $transport] = $this->connected();
        $payloads = self::payloads(5_000, 150);
        $this->sendWhileChecksTake($transport, implode('', array_map($this->msg(...), $payloads)));
        $client->publish('orders', 'x')->await(new TimeoutCancellation(self::WATCHDOG));

        $watchdog = new TimeoutCancellation(self::WATCHDOG);
        try {
            while (count($this->got) < 5_000 && $this->errors === []) {
                $client->processIncoming($watchdog)->await();
            }
        } catch (CancelledException) {
            // The assertions say what is missing.
        }

        self::assertSame([], $this->errors);
        self::assertSame($payloads, $this->got);
        self::assertSame(1, $server->connections());
    }

    /**
     * A disconnect() made while the recovery reads, by a listener it calls, ends it: the connection is Closed, nothing
     * dials again, and the events come in their order.
     */
    #[DataProvider('disconnectingListeners')]
    public function testADisconnectMadeByAListenerMeanwhileWins(bool $onDisconnected): void
    {
        $disconnect = function () use (&$client): void {
            self::assertInstanceOf(NatsClient::class, $client);
            $client->disconnect()->ignore();
        };
        [$server, $client, $transport] = $this->connected(
            onEvent: static fn(ConnectionEvent $event) => $onDisconnected && $event === ConnectionEvent::Disconnected ? $disconnect() : null,
            onError: static fn() => $onDisconnected ? null : $disconnect(),
        );
        $this->sendWhileChecksTake($transport, self::STALE . implode('', array_map($this->msg(...), self::payloads(800, 1_000))));
        $this->closeUnread($transport);

        try {
            $client->publish('orders', 'x')->await(new TimeoutCancellation(self::WATCHDOG));
        } catch (ConnectionException) {
            // Refused or accepted: the close discards it either way.
        }

        $this->waitUntil(fn(): bool => in_array('Closed', $this->events, true));
        delay(0.02);
        self::assertSame(['Connected', 'Disconnected', 'Closed'], $this->events);
        self::assertSame(ConnectionState::Closed, $client->state());
        self::assertSame([], $this->got);
        self::assertSame(1, $server->connections());
    }

    /** @return iterable<string, array{bool}> */
    public static function disconnectingListeners(): iterable
    {
        yield 'the connection listener, at Disconnected' => [true];
        yield 'the error listener, at the -ERR' => [false];
    }

    /**
     * The frames are the old connection's: its PONG completes no flush, its lame-duck INFO is no news of the next server,
     * and only its message counts.
     */
    public function testAPongAndAnInfoInFrontOfTheCloseMeanNothingAnyMore(): void
    {
        [$server, $client] = $this->connected();
        $server->send("PONG\r\nINFO {\"server_id\":\"OLD\",\"version\":\"2.9.0\",\"ldm\":true}\r\n" . $this->msg('m1'));
        $this->closeUnread();

        $publish = $client->publish('orders', 'x');
        $flush = $client->flush();
        $publish->await(new TimeoutCancellation(self::WATCHDOG));
        try {
            $flush->await(new TimeoutCancellation(self::WATCHDOG));
            self::fail('the flush took the old PONG for its own');
        } catch (ConnectionException $lost) {
            self::assertSame('Connection lost before the server answered the PING', $lost->getMessage());
        }

        $this->waitUntil(static fn(): bool => $server->published() !== []);
        $client->flush()->await(new TimeoutCancellation(self::WATCHDOG));
        self::assertSame([[1, 'PUB orders 1']], $server->published());
        self::assertSame(['m1'], $this->got);
        self::assertSame(['Connected', 'Disconnected', 'Reconnected'], $this->events);
        self::assertSame('L1', $client->serverInfo()?->serverId);
    }

    /**
     * Another fiber's read waits on the socket, and PHP was blocked when the close came: the recovery leaves the socket to
     * that read, where a second read is an error, and the publish arrives.
     */
    public function testTheRecoveryLeavesTheSocketToAReadThatWaits(): void
    {
        [$server, $client] = $this->connected();
        $read = async(static function () use ($client): void {
            $client->processIncoming(new TimeoutCancellation(self::WATCHDOG))->await();
        });
        delay(0.02);
        $server->closeClient();
        usleep(20_000);

        $this->publishAndWait($client);
        $read->await(new TimeoutCancellation(self::WATCHDOG));

        self::assertSame(['Socket closed by peer (EOF)'], $this->errors);
    }

    /**
     * subscribe() writes nothing into a closed socket (#482), so the subscribes start no reconnect. The publish behind
     * them does, and the recovery reads the messages all the same.
     */
    public function testSubscribesMadeAtOnceLoseNoMessage(): void
    {
        [$server, $client] = $this->connected();
        $server->send($this->msg('m1') . $this->msg('m2'));
        $this->closeUnread();

        $subscribes = [];
        for ($other = 1; $other <= 3; $other++) {
            $subscribes[] = $client->subscribe('other.' . $other, static function (): void {});
        }

        Future\await($subscribes, new TimeoutCancellation(self::WATCHDOG));
        $this->publishAndWait($client);
        $client->flush()->await(new TimeoutCancellation(self::WATCHDOG));

        self::assertSame(['m1', 'm2'], $this->got);
        self::assertSame([], $this->errors);
    }

    /**
     * The last messages of an auto-unsubscribe, unread in front of the close, are handed over. A subscription that has
     * reached its max with them is not subscribed again; one that has not is, for what is left.
     *
     * @param list<string> $replayed What the next connection is told about the subscription.
     * @param list<string> $handedOver What the handler has got once two more messages have come.
     */
    #[DataProvider('autoUnsubscribes')]
    public function testTheLastMessagesOfAnAutoUnsubscribeAreHandedOver(int $max, array $replayed, array $handedOver): void
    {
        [$transport, $client] = $this->connectedToScriptedServer();
        $client->unsubscribe(1, $max)->await(new TimeoutCancellation(self::WATCHDOG));
        $transport->closeUnread($this->msg('m1') . $this->msg('m2'));

        $client->publish('orders', 'x')->await(new TimeoutCancellation(self::WATCHDOG));
        $client->flush()->await(new TimeoutCancellation(self::WATCHDOG));
        self::assertSame(['m1', 'm2'], $this->got);
        self::assertSame(['PUB orders 1'], $transport->inner->controlLinesStartingWith('PUB', 1));
        self::assertSame($replayed, [...$transport->inner->controlLinesStartingWith('SUB', 1), ...$transport->inner->controlLinesStartingWith('UNSUB', 1)]);

        $transport->inner->pushFrame($this->msg('later 1') . $this->msg('later 2'));
        $client->flush()->await(new TimeoutCancellation(self::WATCHDOG));
        self::assertSame($handedOver, $this->got);
        self::assertSame([], $this->errors);
    }

    /** @return iterable<string, array{int, list<string>, list<string>}> */
    public static function autoUnsubscribes(): iterable
    {
        yield 'its max reached by what was unread' => [2, [], ['m1', 'm2']];
        yield 'one more to come' => [3, ['SUB in 1', 'UNSUB 1 1'], ['m1', 'm2', 'later 1']];
    }

    /**
     * The last message of an auto-unsubscribe waits behind a handler that itself waits for the reconnect. The reconnect
     * used to drop the subscription, which had reached its max, together with that message.
     */
    public function testTheLastMessageBehindAHandlerThatWaitsForTheReconnectIsHandedOver(): void
    {
        $handler = function (NatsMessage $message) use (&$transport, &$client): void {
            self::assertInstanceOf(PeerClosingTransport::class, $transport);
            self::assertInstanceOf(NatsClient::class, $client);
            if ($message->payload === 'm1') {
                $transport->closeUnread();
                $client->publish('orders', 'x')->await(new TimeoutCancellation(self::WATCHDOG));
                $client->flush()->await(new TimeoutCancellation(self::WATCHDOG));
            }
        };
        [$transport, $client] = $this->connectedToScriptedServer(handler: $handler);
        $client->unsubscribe(1, 2)->await(new TimeoutCancellation(self::WATCHDOG));
        $transport->inner->pushFrame($this->msg('m1') . $this->msg('m2'));
        $client->processIncoming(new TimeoutCancellation(self::WATCHDOG))->await();

        self::assertSame(['m1', 'm2'], $this->got);
        self::assertSame(['PUB orders 1'], $transport->inner->controlLinesStartingWith('PUB', 1));
        self::assertSame([], $transport->inner->controlLinesStartingWith('SUB', 1));
        self::assertSame([], $this->errors);
    }

    /**
     * The delivery whose handler noticed the loss goes on while the reconnect runs: what was queued behind its message and
     * what was unread is handled before a new connection is there, and the ACKs go out on it.
     */
    public function testADeliveryUnderWayGoesOnWhileTheReconnectRuns(): void
    {
        $handler = function (NatsMessage $message) use (&$transport, &$client): void {
            self::assertInstanceOf(PeerClosingTransport::class, $transport);
            self::assertInstanceOf(NatsClient::class, $client);
            if ($message->payload === 'm1') {
                $transport->inner->holdNextDial();
                $transport->closeUnread($this->msg('m3'));
            }

            $client->publish('ack.' . $message->payload, 'x')->await(new TimeoutCancellation(self::WATCHDOG));
        };
        [$transport, $client] = $this->connectedToScriptedServer(handler: $handler);
        $transport->inner->pushFrame($this->msg('m1') . $this->msg('m2'));
        $client->processIncoming(new TimeoutCancellation(self::WATCHDOG))->await();

        self::assertSame(['m1', 'm2', 'm3'], $this->got);
        self::assertSame(['Connected', 'Disconnected'], $this->events);
        self::assertSame(ConnectionState::Connecting, $client->state());

        $transport->inner->releaseDial();
        $client->flush()->await(new TimeoutCancellation(self::WATCHDOG));
        self::assertSame(['PUB ack.m1 1', 'PUB ack.m2 1', 'PUB ack.m3 1'], $transport->inner->controlLinesStartingWith('PUB', 1));
        self::assertSame(['m1', 'm2', 'm3'], $this->got);
        self::assertSame([], $this->errors);
    }

    /**
     * An -ERR that ends the connection starts the recovery while the server still holds the socket open: there is no close
     * to read up to, and a read would wait for the server.
     */
    public function testTheRecoveryDoesNotWaitForAServerThatHasNotClosed(): void
    {
        [$server, $client] = $this->connected();
        $server->send(self::STALE);

        try {
            $client->processIncoming()->await(new TimeoutCancellation(1));
            self::fail('the read did not fail with the -ERR');
        } catch (ConnectionException $stale) {
            self::assertStringContainsString('Stale Connection', $stale->getMessage());
        }

        self::assertSame(['Connected', 'Disconnected', 'Reconnected'], $this->events);
        self::assertSame(2, $server->connections());
    }

    /** A chunk that cannot be parsed is reported. What it held before the broken line, and the next chunk, still count. */
    public function testABrokenChunkIsReportedAndTheNextOneIsStillRead(): void
    {
        [$transport, $client] = $this->connectedToScriptedServer();
        $transport->closeUnread($this->msg('m1') . "NONSENSE\r\n", $this->msg('m2'));

        $client->publish('orders', 'x')->await(new TimeoutCancellation(self::WATCHDOG));
        $this->waitUntil(fn(): bool => count($this->got) >= 2);

        self::assertSame(['m1', 'm2'], $this->got);
        self::assertSame(['Unsupported control frame: NONSENSE'], $this->errors);
        self::assertSame(['PUB orders 1'], $transport->inner->controlLinesStartingWith('PUB', 1));
    }

    /** A read that fails with anything but the close is reported, and the reconnect goes on with what was read. */
    public function testAReadThatFailsOtherwiseIsReportedAndTheReconnectGoesOn(): void
    {
        [$transport, $client] = $this->connectedToScriptedServer();
        $transport->closeUnread($this->msg('m1'), new \RuntimeException('a broken frame'), $this->msg('m2'));

        $client->publish('orders', 'x')->await(new TimeoutCancellation(self::WATCHDOG));
        $this->waitUntil(static fn(): bool => $client->state() === ConnectionState::Open);
        $this->waitUntil(fn(): bool => $this->got !== []);

        self::assertSame(['m1'], $this->got);
        self::assertSame(['a broken frame'], $this->errors);
        self::assertSame(['PUB orders 1'], $transport->inner->controlLinesStartingWith('PUB', 1));
    }

    /** A reconnect that gives up reports the messages, as it reports any it discards: nothing goes in silence. */
    public function testAReconnectThatGivesUpReportsTheMessages(): void
    {
        [$transport, $client] = $this->connectedToScriptedServer(attempts: 1);
        $transport->inner->refuseDials();
        $transport->closeUnread($this->msg('m1') . $this->msg('m2'));

        $client->publish('orders', 'x')->await(new TimeoutCancellation(self::WATCHDOG));
        $this->waitUntil(fn(): bool => in_array('Closed', $this->events, true));

        self::assertSame([], $this->got);
        self::assertContains('Connection closed: 2 parsed inbound message(s) were discarded undelivered', $this->errors);
    }

    /** A first connect that fails and is tried again has no connection to read: the transport is not asked. */
    public function testAFirstConnectThatIsTriedAgainReadsNothing(): void
    {
        $transport = new PeerClosingTransport(new ReconnectingTransport());
        $transport->inner->refuseDials();
        $client = $this->client(self::fastReconnect(), $transport);
        $connect = $client->connect();
        $this->waitUntil(static fn(): bool => count($transport->inner->connectCalls) >= 2);
        $transport->inner->acceptDials();
        $connect->await(new TimeoutCancellation(self::WATCHDOG));

        self::assertSame(0, $transport->peerChecks);
        self::assertSame(['Connected'], $this->events);
    }

    /**
     * A client on a loopback server, subscribed to "in", with nothing left unread.
     *
     * @param (\Closure(NatsMessage): void)|null $handler Called with each message of "in", once it is recorded.
     * @param (\Closure(ConnectionEvent): mixed)|null $onEvent
     * @param (\Closure(): mixed)|null $onError
     * @return array{LoopbackNatsServer, NatsClient, AmpSocketTransport}
     */
    private function connected(?NatsOptions $options = null, ?\Closure $handler = null, ?\Closure $onEvent = null, ?\Closure $onError = null): array
    {
        $server = $this->server = LoopbackNatsServer::start();
        $options ??= self::fastReconnect();
        $transport = new AmpSocketTransport($options);
        $client = $this->client($options, $transport, $server->url(), $onEvent, $onError);
        $client->connect()->await();
        $this->subscribe($client, $handler);

        return [$server, $client, $transport];
    }

    /**
     * @param (\Closure(NatsMessage): void)|null $handler Called with each message of "in", once it is recorded.
     * @return array{PeerClosingTransport, NatsClient}
     */
    private function connectedToScriptedServer(int $attempts = 100, ?\Closure $handler = null): array
    {
        $transport = new PeerClosingTransport(new ReconnectingTransport());
        $client = $this->client(self::fastReconnect($attempts), $transport);
        $client->connect()->await();
        $this->subscribe($client, $handler);

        return [$transport, $client];
    }

    private static function fastReconnect(int $attempts = 100): NatsOptions
    {
        return new NatsOptions(
            maxReconnectAttempts: $attempts,
            reconnectDelayMs: 1,
            reconnectMaxDelayMs: 2,
            reconnectJitterMs: 0,
            pingIntervalSeconds: 0,
        );
    }

    /**
     * @param (\Closure(ConnectionEvent): mixed)|null $onEvent
     * @param (\Closure(): mixed)|null $onError
     */
    private function client(NatsOptions $options, TransportInterface $transport, string $url = 'nats://127.0.0.1:4222', ?\Closure $onEvent = null, ?\Closure $onError = null): NatsClient
    {
        return $this->own(new NatsClient(new NatsOptions(
            servers: [$url],
            requestTimeoutMs: $options->requestTimeoutMs,
            reconnectEnabled: $options->reconnectEnabled,
            maxReconnectAttempts: $options->maxReconnectAttempts,
            reconnectDelayMs: $options->reconnectDelayMs,
            reconnectMaxDelayMs: $options->reconnectMaxDelayMs,
            reconnectJitterMs: $options->reconnectJitterMs,
            pingIntervalSeconds: $options->pingIntervalSeconds,
            errorListener: function (\Throwable $error) use ($onError): void {
                $this->errors[] = $error->getMessage();
                $onError?->__invoke();
            },
            connectionListener: function (ConnectionEvent $event) use ($onEvent): void {
                $this->events[] = $event->name;
                $onEvent?->__invoke($event);
            },
        ), $transport));
    }

    /** @param (\Closure(NatsMessage): void)|null $handler */
    private function subscribe(NatsClient $client, ?\Closure $handler): void
    {
        $sid = $client->subscribe('in', function (NatsMessage $message) use ($handler): void {
            $this->got[] = $message->payload . ($message->rawHeaders === null ? '' : ' K=v');
            $handler?->__invoke($message);
        })->await();
        self::assertSame(1, $sid);
        $client->flush()->await(new TimeoutCancellation(self::WATCHDOG));
    }

    private function msg(string $payload): string
    {
        return ReconnectingTransport::msgFrame('in', 1, $payload);
    }

    private function hmsg(string $payload): string
    {
        return ReconnectingTransport::hmsgFrame('in', 1, "NATS/1.0\r\nK: v\r\n\r\n", $payload);
    }

    /** @return list<string> $count payloads of $length bytes that begin with their number. */
    private static function payloads(int $count, int $length): array
    {
        return array_map(static fn(int $number): string => str_pad($number . ' ', $length, '.'), range(1, $count));
    }

    /** Sends $bytes while nothing but checks takes them: they are more than the sockets hold. */
    private function sendWhileChecksTake(AmpSocketTransport $transport, string $bytes): void
    {
        $server = $this->server;
        self::assertNotNull($server);
        $sent = async(static fn() => $server->send($bytes));
        $sent->ignore(); // A test that fails before the end must not fail the next one as well.
        $this->waitUntil(static function () use ($transport, $sent): bool {
            self::assertFalse($transport->peerClosed());

            return $sent->isComplete();
        });
    }

    /** The server closes the connection, and nothing reads the close; with $transport, until the check sees it. */
    private function closeUnread(?AmpSocketTransport $transport = null): void
    {
        $this->server?->closeClient();
        if ($transport === null) {
            delay(0.05);

            return;
        }

        $this->waitUntil(static fn(): bool => $transport->peerClosed());
    }

    /** Publishes, and waits until the server has the message on the second connection and the client has caught up. */
    private function publishAndWait(NatsClient $client): void
    {
        $server = $this->server;
        self::assertNotNull($server);
        $client->publish('orders', 'x')->await(new TimeoutCancellation(self::WATCHDOG));
        $this->waitUntil(static fn(): bool => $server->published() !== []);
        $client->flush()->await(new TimeoutCancellation(self::WATCHDOG));
        self::assertSame([[1, 'PUB orders 1']], $server->published());
        self::assertSame(2, $server->connections());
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
