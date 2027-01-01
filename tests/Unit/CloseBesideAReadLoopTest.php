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
use IDCT\NATS\Tests\Support\LateReadTransport;
use IDCT\NATS\Tests\Support\LoopbackNatsServer;
use IDCT\NATS\Tests\Support\OwnsTestResources;
use IDCT\NATS\Tests\Support\ReconnectingTransport;
use IDCT\NATS\Transport\AmpSocketTransport;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

use function Amp\async;
use function Amp\delay;

/**
 * The server closes the connection while a loop of reads runs beside everything else, as an application's
 * processIncoming() loop or a service's run() does (#489). The loop's read then waits for the very bytes that stand in
 * front of the close. Up to 2.52.27 they hid the close from every write, and a write into the closed socket cost what the
 * loop had not read yet: all of it over TLS, most of it over TCP, and nothing said so. The check before a write now takes
 * the bytes and wakes the read.
 *
 * Each test leaves 300 messages of 1 kB and the close unread, many more than the loop reads at once with the small
 * `readChunkSizeBytes` used here, and blocks PHP meanwhile, as a handler does: the loop has not run again when the call
 * comes. On a real loopback socket (`tests/Support/LoopbackNatsServer.php`), over TCP and TLS. What the check does to a
 * waiting read of the transport is in {@see PeerClosedBeforeWriteTest}.
 *
 * To see a test fail on older code over TLS, use ext-event or ext-ev. On `stream_select` the event loop throws there, and
 * the tests that follow fail as well.
 */
final class CloseBesideAReadLoopTest extends TestCase
{
    use OwnsTestResources;

    /** Seconds after which a wait that should have ended fails the test. */
    private const WATCHDOG = 3;

    private const MESSAGES = 300;

    private ?LoopbackNatsServer $server = null;

    /** @var list<int> The numbers of the messages the handler of "in" got. */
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

    /** @return iterable<string, array{bool}> */
    public static function transports(): iterable
    {
        yield 'TCP' => [false];
        yield 'TLS' => [true];
    }

    /** No drain at all: three publishes. They go out on the next connection, and the loop's messages are handed over. */
    #[DataProvider('transports')]
    public function testPublishesBesideTheLoopArriveAndTheBacklogIsHandedOver(bool $tls): void
    {
        [$server, $client] = $this->connected($tls);
        $this->readInALoop($client);
        $this->leaveABacklogAndTheClose($server);

        foreach ([1, 2, 3] as $number) {
            $client->publish('orders.' . $number, 'x')->await(new TimeoutCancellation(self::WATCHDOG));
        }

        $this->waitUntil(static fn(): bool => count($server->published()) >= 3);
        $this->waitUntil(fn(): bool => count($this->got) >= self::MESSAGES);
        self::assertSame([[1, 'PUB orders.1 1'], [1, 'PUB orders.2 1'], [1, 'PUB orders.3 1']], $server->published());
        self::assertSame(range(1, self::MESSAGES), $this->got);
        self::assertSame(['Connected', 'Disconnected', 'Reconnected'], $this->events);
    }

    /**
     * A publish that comes while the loop works through the backlog, each row one turn of the event loop later than the
     * one before.
     */
    #[DataProvider('turnsIntoTheBacklog')]
    public function testAPublishMadeWhileTheLoopReadsTheBacklogLosesNothing(bool $tls, int $turns): void
    {
        [$server, $client] = $this->connected($tls, chunk: 2_048);
        $this->readInALoop($client);
        $this->leaveABacklogAndTheClose($server);
        for ($turn = 0; $turn < $turns; $turn++) {
            delay(0);
        }

        $client->publish('orders', 'x')->await(new TimeoutCancellation(self::WATCHDOG));

        $this->waitUntil(static fn(): bool => $server->published() !== []);
        $this->waitUntil(fn(): bool => count($this->got) >= self::MESSAGES);
        self::assertSame([[1, 'PUB orders 1']], $server->published());
        self::assertSame(range(1, self::MESSAGES), $this->got);
    }

    /** @return iterable<string, array{bool, int}> */
    public static function turnsIntoTheBacklog(): iterable
    {
        foreach (self::transports() as $transport => [$tls]) {
            foreach (range(0, 6) as $turns) {
                yield "{$transport}, {$turns} turns" => [$tls, $turns];
            }
        }
    }

    /**
     * drain() and drainSubscription(): the whole backlog is handed over, and what the handlers publish arrives on the new
     * connection.
     */
    #[DataProvider('drains')]
    public function testADrainBesideTheLoopHandsOverTheWholeBacklog(bool $tls, bool $subscriptionOnly, bool $acks): void
    {
        [$server, $client] = $this->connected($tls, handler: $acks ? static function (int $number, NatsClient $client): void {
            $client->publish('ack.' . $number, 'x')->await();
        } : null);
        $this->readInALoop($client);
        $this->leaveABacklogAndTheClose($server);

        $call = $subscriptionOnly ? $client->drainSubscription(1) : $client->drain();
        $call->await(new TimeoutCancellation(self::WATCHDOG));

        $this->waitUntil(fn(): bool => count($this->got) >= self::MESSAGES);
        self::assertSame(range(1, self::MESSAGES), $this->got);
        $expected = $acks ? array_map(static fn(int $number): array => [1, "PUB ack.{$number} 1"], range(1, self::MESSAGES)) : [];
        $this->waitUntil(static fn(): bool => count($server->published()) >= count($expected));
        self::assertSame($expected, $server->published());
        self::assertSame(['Connected', 'Disconnected', 'Reconnected', ...($subscriptionOnly ? [] : ['Closed'])], $this->events);
    }

    /** @return iterable<string, array{bool, bool, bool}> */
    public static function drains(): iterable
    {
        foreach (self::transports() as $transport => [$tls]) {
            foreach (['drain()' => false, 'drainSubscription()' => true] as $call => $subscriptionOnly) {
                yield "{$transport}, {$call}" => [$tls, $subscriptionOnly, false];
                yield "{$transport}, {$call}, acks" => [$tls, $subscriptionOnly, true];
            }
        }
    }

    /**
     * A client that does not wait for a reconnect: drainSubscription() gives the recovery one turn of the event loop to
     * read the backlog before the subscription goes, and a drain() hands it over without a connection.
     */
    #[DataProvider('callsThatDoNotWait')]
    public function testWithoutWaitingForTheReconnectTheWholeBacklogIsHandedOver(bool $tls, bool $subscriptionOnly): void
    {
        [$server, $client] = $this->connected($tls, wait: false);
        $this->readInALoop($client);
        $this->leaveABacklogAndTheClose($server);

        $call = $subscriptionOnly ? $client->drainSubscription(1) : $client->drain();
        $call->await(new TimeoutCancellation(self::WATCHDOG));

        $this->waitUntil(fn(): bool => count($this->got) >= self::MESSAGES);
        self::assertSame(range(1, self::MESSAGES), $this->got);
    }

    /** @return iterable<string, array{bool, bool}> */
    public static function callsThatDoNotWait(): iterable
    {
        foreach (self::transports() as $transport => [$tls]) {
            yield $transport . ', drainSubscription()' => [$tls, true];
            yield $transport . ', drain()' => [$tls, false];
        }
    }

    /**
     * Two such calls, for two subscriptions, the second a step behind the first: it finds the recovery started, and the
     * backlog not read yet. It gives the recovery its turn as well, also with no read waiting.
     */
    #[DataProvider('secondCalls')]
    public function testASecondDrainSubscriptionAStepLaterHandsOverTheWholeBacklog(bool $tls, bool $loop): void
    {
        [$server, $client] = $this->connected($tls, wait: false);
        $other = $client->subscribe('other', static function (): void {})->await();
        $client->flush()->await(new TimeoutCancellation(self::WATCHDOG));
        if ($loop) {
            $this->readInALoop($client);
        }

        $this->leaveABacklogAndTheClose($server);

        $first = $client->drainSubscription($other);
        // Called from a fiber of its own, the second one starts once the first has found the close.
        $second = async(static fn() => $client->drainSubscription(1)->await());
        Future\await([$first, $second], new TimeoutCancellation(self::WATCHDOG));

        $this->waitUntil(fn(): bool => count($this->got) >= self::MESSAGES);
        self::assertSame(range(1, self::MESSAGES), $this->got);
        self::assertSame(['Socket closed by peer (EOF), found before a write'], $this->errors, 'only the first call finds the close');
    }

    /** @return iterable<string, array{bool, bool}> */
    public static function secondCalls(): iterable
    {
        foreach (self::transports() as $transport => [$tls]) {
            yield $transport . ', no read waits' => [$tls, false];
            yield $transport . ', beside the loop' => [$tls, true];
        }
    }

    /**
     * Handlers that take longer than the drain's budget: the loop hands the backlog over while the drain still reconnects,
     * and stops at the drain's deadline. What is left is counted.
     */
    #[DataProvider('transports')]
    public function testTheLoopKeepsToTheBudgetOfADrainThatReconnects(bool $tls): void
    {
        [$server, $client] = $this->connected($tls, requestTimeoutMs: 200, handler: static function (): void {
            usleep(2_000);
        });
        $this->readInALoop($client);
        $this->leaveABacklogAndTheClose($server);

        $client->drain()->await(new TimeoutCancellation(self::WATCHDOG));

        $counted = 0;
        foreach ($this->errors as $error) {
            if (preg_match('/^drain deadline exceeded: (\d+) buffered message/', $error, $match) === 1) {
                $counted += (int) $match[1];
            }
        }

        self::assertGreaterThan(0, $counted);
        self::assertSame(self::MESSAGES, count($this->got) + $counted);
        self::assertSame(range(1, count($this->got)), $this->got);
    }

    /**
     * With reconnect off the publish fails, and no message goes missing without a word: what the loop's read had begun is
     * handed over, and the rest is reported.
     */
    #[DataProvider('transports')]
    public function testWithReconnectOffThePublishFailsAndTheRestIsReported(bool $tls): void
    {
        [$server, $client] = $this->connected($tls, reconnect: false);
        $this->readInALoop($client);
        $this->leaveABacklogAndTheClose($server);

        try {
            $client->publish('orders', 'x')->await(new TimeoutCancellation(self::WATCHDOG));
            self::fail('the publish resolved on a closed connection');
        } catch (ConnectionException $failure) {
            self::assertSame('Reconnect is disabled', $failure->getMessage());
        }

        self::assertCount(1, $this->errors);
        self::assertSame(1, preg_match('/^Connection closed: (\d+) parsed inbound message\(s\) were discarded undelivered$/', $this->errors[0], $match));
        self::assertSame(self::MESSAGES, count($this->got) + (int) ($match[1] ?? 0));
        self::assertSame(range(1, count($this->got)), $this->got);
        self::assertSame(['Connected', 'Closed'], $this->events);
    }

    /**
     * A healthy server: a waiting read costs neither call anything, and nor does a server that sends without a pause. The
     * UNSUB is written before the event loop's next turn is over.
     */
    #[DataProvider('healthyServers')]
    public function testOnAHealthyConnectionTheUnsubIsWrittenAtOnce(bool $tls, bool $subscriptionOnly, bool $flood): void
    {
        $server = $this->server = $this->start($tls);
        $options = $this->options($server->url());
        $transport = new LateReadTransport(new AmpSocketTransport($options));
        $client = $this->own(new NatsClient($options, $transport));
        $client->connect()->await();
        $this->subscribe($client, null);
        $this->readInALoop($client);
        $sending = $flood;
        $sent = 0;
        async(static function () use ($server, &$sending, &$sent): void {
            while ($sending) {
                $server->send(implode('', array_map(self::message(...), range($sent + 1, $sent + 60))));
                $sent += 60;
                delay(0);
            }
        })->ignore();
        delay(0.02);

        $call = $subscriptionOnly ? $client->drainSubscription(1) : $client->drain();
        delay(0);

        self::assertContains("UNSUB 1\r\n", $transport->written);
        // This server does not know what an UNSUB is: what it sends behind its PONG goes nowhere.
        $sending = false;
        $call->await(new TimeoutCancellation(self::WATCHDOG));
        self::assertSame($flood, $this->got !== []);
        self::assertSame($flood ? range(1, count($this->got)) : [], $this->got);
        self::assertSame([], $this->errors);
    }

    /** @return iterable<string, array{bool, bool, bool}> */
    public static function healthyServers(): iterable
    {
        foreach (self::transports() as $transport => [$tls]) {
            foreach (['drain()' => false, 'drainSubscription()' => true] as $call => $subscriptionOnly) {
                yield "{$transport}, {$call}, an idle server" => [$tls, $subscriptionOnly, false];
                yield "{$transport}, {$call}, a server that sends without a pause" => [$tls, $subscriptionOnly, true];
            }
        }
    }

    /** Reads in a fiber of its own until the connection is closed, and returns once the first read waits on the socket. */
    private function readInALoop(NatsClient $client): void
    {
        async(static function () use ($client): void {
            while ($client->state() !== ConnectionState::Closed) {
                try {
                    $client->processIncoming(new TimeoutCancellation(self::WATCHDOG))->await();
                } catch (ConnectionException) {
                    // Not open at the moment, on a client that does not wait for a reconnect.
                    delay(0.001);
                } catch (CancelledException) {
                    return;
                }
            }
        })->ignore();
        delay(0.02);
    }

    /** The server sends the messages and closes the connection, and the event loop does not run meanwhile. */
    private function leaveABacklogAndTheClose(LoopbackNatsServer $server): void
    {
        foreach (range(1, self::MESSAGES) as $number) {
            // One by one: of one large write a part would wait for the event loop, and the close behind it.
            $server->send(self::message($number));
        }

        $server->closeClient();
        usleep(5_000);
    }

    /** Message $number of "in", 1 kB long. */
    private static function message(int $number): string
    {
        return ReconnectingTransport::msgFrame('in', 1, str_pad($number . ' ', 1_000, '.'));
    }

    private function start(bool $tls): LoopbackNatsServer
    {
        if ($tls && !\extension_loaded('openssl')) {
            self::markTestSkipped('ext-openssl is required to generate the self-signed test certificate');
        }

        return LoopbackNatsServer::start($tls);
    }

    /**
     * A client on a loopback server, subscribed to "in", with nothing left unread.
     *
     * @param int<1, max> $chunk The client's readChunkSizeBytes.
     * @param (\Closure(int, NatsClient): void)|null $handler Called with the number of each message, once it is recorded.
     * @return array{LoopbackNatsServer, NatsClient}
     */
    private function connected(
        bool $tls,
        bool $reconnect = true,
        bool $wait = true,
        int $chunk = 4_096,
        int $requestTimeoutMs = 10_000,
        ?\Closure $handler = null,
    ): array {
        $server = $this->server = $this->start($tls);
        $options = $this->options($server->url(), $reconnect, $wait, $chunk, $requestTimeoutMs);
        $client = $this->own(new NatsClient($options, new AmpSocketTransport($options)));
        $client->connect()->await();
        $this->subscribe($client, $handler);

        return [$server, $client];
    }

    /** @param int<1, max> $chunk */
    private function options(string $url, bool $reconnect = true, bool $wait = true, int $chunk = 4_096, int $requestTimeoutMs = 10_000): NatsOptions
    {
        return new NatsOptions(
            servers: [$url],
            requestTimeoutMs: $requestTimeoutMs,
            reconnectEnabled: $reconnect,
            reconnectDelayMs: 1,
            reconnectMaxDelayMs: 2,
            reconnectJitterMs: 0,
            pingIntervalSeconds: 0,
            tlsVerifyPeer: false,
            errorListener: function (\Throwable $error): void {
                $this->errors[] = $error->getMessage();
            },
            connectionListener: function (ConnectionEvent $event): void {
                $this->events[] = $event->name;
            },
            waitForReconnect: $wait,
            readChunkSizeBytes: $chunk,
        );
    }

    /** @param (\Closure(int, NatsClient): void)|null $handler */
    private function subscribe(NatsClient $client, ?\Closure $handler): void
    {
        $sid = $client->subscribe('in', function (NatsMessage $message) use ($client, $handler): void {
            $this->got[] = (int) $message->payload;
            $handler?->__invoke((int) $message->payload, $client);
        })->await();
        self::assertSame(1, $sid);
        $client->flush()->await(new TimeoutCancellation(self::WATCHDOG));
    }

    private function waitUntil(\Closure $condition): void
    {
        $deadline = hrtime(true) + self::WATCHDOG * 1_000_000_000;
        while (!$condition()) {
            if (hrtime(true) > $deadline) {
                self::fail(sprintf('condition not reached within %d s, %d messages handed over', self::WATCHDOG, count($this->got)));
            }

            delay(0.001);
        }
    }
}
