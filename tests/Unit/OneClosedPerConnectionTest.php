<?php

declare(strict_types=1);

namespace IDCT\NATS\Tests\Unit;

use Amp\TimeoutCancellation;
use IDCT\NATS\Connection\Enum\ConnectionEvent;
use IDCT\NATS\Connection\Enum\ConnectionState;
use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;
use IDCT\NATS\Exception\ConnectionException;
use IDCT\NATS\Tests\Support\LoopbackNatsServer;
use IDCT\NATS\Tests\Support\OwnsTestResources;
use IDCT\NATS\Tests\Support\ReconnectingTransport;
use IDCT\NATS\Transport\AmpSocketTransport;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

use function Amp\delay;

/**
 * With reconnect off, or no reconnect attempt allowed, one connection ends with one Closed event, although a second
 * failure comes behind the one that ended it (#498). Each call still fails with the error it would get on its own. Up to
 * 2.52.30 the second failure closed the connection again, and the listener heard another Closed with that error. On a
 * real loopback socket (`tests/Support/LoopbackNatsServer.php`), over TCP and TLS. A write that fails second is in
 * {@see ZeroReconnectAttemptsTest}.
 *
 * And the other way round: a Closed announced for an earlier close does not stand for the end of a connection that has
 * opened since.
 */
final class OneClosedPerConnectionTest extends TestCase
{
    use OwnsTestResources;

    /** Seconds after which a wait that should have ended fails the test. */
    private const WATCHDOG = 3;

    private ?LoopbackNatsServer $server = null;

    /** @var list<string> The connection events, each Closed with its cause. */
    private array $events = [];

    /** @var list<string> What the error listener heard. */
    private array $errors = [];

    protected function tearDown(): void
    {
        $this->server?->close();
        $this->releaseOwnedResources();
    }

    /** @return iterable<string, array{bool, bool, int}> */
    public static function endings(): iterable
    {
        foreach (['TCP' => false, 'TLS' => true] as $transport => $tls) {
            yield $transport . ', reconnect off' => [$tls, false, 10];
            yield $transport . ', reconnect on, 0 attempts' => [$tls, true, 0];
        }
    }

    /**
     * One read brings a message and a fatal -ERR, with the close behind them. The handler's publish finds the close
     * before the read gets to its -ERR.
     */
    #[DataProvider('endings')]
    public function testAnErrReadBehindAHandlersPublishMakesNoSecondClose(bool $tls, bool $reconnectEnabled, int $maxReconnectAttempts): void
    {
        [$server, $client] = $this->connected($tls, $reconnectEnabled, $maxReconnectAttempts);
        $publishFailures = [];
        $client->subscribe('in', static function () use ($client, &$publishFailures): void {
            try {
                $client->publish('out', 'x')->await();
            } catch (ConnectionException $failure) {
                $publishFailures[] = $failure->getMessage();
            }
        })->await();
        $client->flush()->await(new TimeoutCancellation(self::WATCHDOG));

        $read = $client->processIncoming(new TimeoutCancellation(self::WATCHDOG));
        delay(0.02);
        $server->send(ReconnectingTransport::msgFrame('in', 1, 'x') . "-ERR 'Stale Connection'\r\n");
        $server->closeClient();

        try {
            $read->await();
            self::fail('the read met no error');
        } catch (ConnectionException $failure) {
            self::assertSame("Server sent error frame: 'Stale Connection'", $failure->getMessage());
        }

        self::assertSame(['Reconnect is disabled'], $publishFailures);
        self::assertSame(['Connected', 'Closed: Socket closed by peer (EOF), found before a write'], $this->events);
    }

    /** The read gets the EOF, and a publish ends the connection while the error listener still has that EOF. */
    #[DataProvider('endings')]
    public function testAReadWhoseEofComesSecondMakesNoSecondClose(bool $tls, bool $reconnectEnabled, int $maxReconnectAttempts): void
    {
        [$server, $client] = $this->connected($tls, $reconnectEnabled, $maxReconnectAttempts, errorListenerSeconds: 0.03);

        $read = $client->processIncoming(new TimeoutCancellation(self::WATCHDOG));
        delay(0.02);
        $server->closeClient();
        $this->waitUntil(fn(): bool => $this->errors !== []);

        try {
            $client->publish('out', 'x')->await(new TimeoutCancellation(self::WATCHDOG));
            self::fail('the publish resolved on a closed connection');
        } catch (ConnectionException $failure) {
            self::assertSame('Reconnect is disabled', $failure->getMessage());
        }

        try {
            $read->await();
            self::fail('the read met no error');
        } catch (ConnectionException $failure) {
            self::assertSame('Reconnect is disabled', $failure->getMessage());
            self::assertSame(0, $failure->getCode(), 'the code of a read that fails first');
            self::assertSame('Socket closed by peer (EOF)', $failure->getPrevious()?->getMessage());
        }

        self::assertSame(['Connected', 'Closed: Socket closed by peer (EOF), found before a write'], $this->events);
    }

    /**
     * Nobody waits for a disconnect() of a client that is not connected yet, and the connect() behind it opens a
     * connection. The disconnect() announces its Closed while that connect() dials. When the server closes the
     * connection later, the listener hears that too, and the next connect() dials.
     */
    #[DataProvider('endings')]
    public function testAConnectionThatOvertookADisconnectAnnouncesItsLoss(bool $tls, bool $reconnectEnabled, int $maxReconnectAttempts): void
    {
        [$server, $client] = $this->unconnected($tls, $reconnectEnabled, $maxReconnectAttempts);
        $disconnect = $client->disconnect();
        $client->connect()->await(new TimeoutCancellation(self::WATCHDOG));
        $disconnect->await(new TimeoutCancellation(self::WATCHDOG));
        self::assertSame(['Closed', 'Connected'], $this->events);

        $server->closeClient();
        try {
            $client->processIncoming(new TimeoutCancellation(self::WATCHDOG))->await();
            self::fail('the read met no error');
        } catch (ConnectionException $failure) {
            self::assertSame('Reconnect is disabled', $failure->getMessage());
        }

        self::assertSame(['Closed', 'Connected', 'Closed: Socket closed by peer (EOF)'], $this->events);
        self::assertSame(ConnectionState::Closed, $client->state());
        $client->connect()->await(new TimeoutCancellation(self::WATCHDOG));
        self::assertSame(2, $server->connections(), 'the next connect() dials');
    }

    /** @return iterable<string, array{string, bool}> */
    public static function closesOfYourOwn(): iterable
    {
        foreach (['disconnect()', 'drain()'] as $close) {
            yield "{$close}, reconnect off" => [$close, false];
            yield "{$close}, reconnect on" => [$close, true];
        }
    }

    /** The same for a close of your own, with reconnect on too. Up to 2.52.30 it was not announced. */
    #[DataProvider('closesOfYourOwn')]
    public function testAConnectionThatOvertookADisconnectAnnouncesTheCloseYouMake(string $close, bool $reconnectEnabled): void
    {
        [, $client] = $this->unconnected(false, $reconnectEnabled, 10);
        $disconnect = $client->disconnect();
        $client->connect()->await(new TimeoutCancellation(self::WATCHDOG));
        $disconnect->await(new TimeoutCancellation(self::WATCHDOG));

        ($close === 'drain()' ? $client->drain() : $client->disconnect())->await(new TimeoutCancellation(self::WATCHDOG));

        self::assertSame(['Closed', 'Connected', 'Closed'], $this->events);
    }

    /**
     * A client connected to a loopback server.
     *
     * @param float $errorListenerSeconds How long the error listener takes.
     * @return array{LoopbackNatsServer, NatsClient}
     */
    private function connected(bool $tls, bool $reconnectEnabled, int $maxReconnectAttempts, float $errorListenerSeconds = 0.0): array
    {
        [$server, $client] = $this->unconnected($tls, $reconnectEnabled, $maxReconnectAttempts, $errorListenerSeconds);
        $client->connect()->await();

        return [$server, $client];
    }

    /**
     * A client of a loopback server, before its first connect().
     *
     * @param float $errorListenerSeconds How long the error listener takes.
     * @return array{LoopbackNatsServer, NatsClient}
     */
    private function unconnected(bool $tls, bool $reconnectEnabled, int $maxReconnectAttempts, float $errorListenerSeconds = 0.0): array
    {
        if ($tls && !\extension_loaded('openssl')) {
            self::markTestSkipped('ext-openssl is required to generate the self-signed test certificate');
        }

        $server = $this->server = LoopbackNatsServer::start($tls);
        $options = new NatsOptions(
            servers: [$server->url()],
            reconnectEnabled: $reconnectEnabled,
            maxReconnectAttempts: $maxReconnectAttempts,
            pingIntervalSeconds: 0,
            tlsVerifyPeer: false,
            errorListener: function (\Throwable $error) use ($errorListenerSeconds): void {
                $this->errors[] = $error->getMessage();
                delay($errorListenerSeconds);
            },
            connectionListener: function (ConnectionEvent $event, ?\Throwable $error = null): void {
                $this->events[] = $error === null ? $event->name : $event->name . ': ' . $error->getMessage();
            },
        );

        return [$server, $this->own(new NatsClient($options, new AmpSocketTransport($options)))];
    }

    private function waitUntil(\Closure $condition): void
    {
        $deadline = hrtime(true) + self::WATCHDOG * 1_000_000_000;
        while (!$condition()) {
            if (hrtime(true) > $deadline) {
                self::fail(sprintf('condition not reached within %d s', self::WATCHDOG));
            }

            delay(0.001);
        }
    }
}
