<?php

declare(strict_types=1);

namespace IDCT\NATS\Tests\Unit;

use IDCT\NATS\Connection\Enum\ConnectionEvent;
use IDCT\NATS\Connection\NatsConnection;
use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Tests\Support\CompletionHoldingTransport;
use IDCT\NATS\Tests\Support\FakeTransport;
use IDCT\NATS\Tests\Support\OwnsTestResources;
use IDCT\NATS\Transport\TransportInterface;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * Discovered servers on a connection that starts TLS after the server's INFO (#307, nats.go v1.56.0): the INFO read
 * before the TLS upgrade is plaintext and not authenticated, so its `connect_urls` must not enter the reconnect pool,
 * or whoever can rewrite it chooses the server a reconnect dials and sends the CONNECT credentials to. The pool takes
 * its servers only from an INFO received inside TLS: one ahead of the first PONG, the one a 2.12+ server sends right
 * after it (in the PONG's chunk or a later read), and any later one. On a 2.12+ server, that first INFO inside TLS
 * stands in for the initial seed and, like it, emits no DiscoveredServers event; before 2.12, the server sends no
 * INFO there, so the first later INFO instead announces its list, as nats.go does. A plain connection, a
 * `tlsHandshakeFirst` connection and a `wss://` connection read their INFO without a TLS upgrade after it and still
 * seed from it.
 *
 * Over `tests/Support/FakeTransport.php` with `canUpgrade`: the INFO queued first is read before `upgradeTls()`, so
 * in plaintext; every dial starts without TLS. The plaintext INFO names `evil.example:4222`, an INFO inside TLS names
 * `n2.example:4222` (and `n3.example:4222`). The dials are compared by host and port, without the scheme a server is
 * dialled with.
 */
final class TlsAfterInfoDiscoveryTest extends TestCase
{
    use OwnsTestResources;

    private const SERVER = 'tls://n1.example:4222';

    private const PONG = "PONG\r\n";

    /** @var list<ConnectionEvent> */
    private array $events = [];

    protected function tearDown(): void
    {
        $this->releaseOwnedResources();
    }

    /**
     * @return iterable<string, array{string, bool, bool}>
     */
    public static function tlsAfterInfo(): iterable
    {
        yield 'a tls:// URL' => [self::SERVER, false, false];
        yield 'tlsRequired' => ['nats://n1.example:4222', true, false];
        yield 'the server requires TLS' => ['nats://n1.example:4222', false, true];
    }

    /**
     * T1-T3: each way to TLS after INFO upgrades the socket once and adds none of the plaintext INFO's servers; the
     * listener hears Connected only.
     */
    #[DataProvider('tlsAfterInfo')]
    public function testThePlaintextInfoAddsNoServers(string $server, bool $tlsRequired, bool $serverRequiresTls): void
    {
        $transport = $this->transport([self::plaintextInfo(tlsRequired: $serverRequiresTls), self::PONG]);
        $connection = $this->connection($transport, servers: [$server], tlsRequired: $tlsRequired);

        $connection->connect()->await();

        self::assertSame(1, $transport->upgradeTlsCalls);
        self::assertSame([], $connection->discoveredServers());
        self::assertSame([ConnectionEvent::Connected], $this->events);
    }

    /** T4: the INFO inside TLS in the PONG's chunk fills the pool, with no DiscoveredServers event. */
    public function testTheInfoInsideTlsInThePongsChunkFillsThePool(): void
    {
        $transport = $this->transport([self::plaintextInfo(), self::PONG . self::infoInsideTls(['n2.example:4222'])]);
        $connection = $this->connection($transport);

        $connection->connect()->await();

        self::assertSame(['n2.example:4222'], $connection->discoveredServers());
        self::assertSame([ConnectionEvent::Connected], $this->events);
    }

    /** T5: an INFO inside TLS ahead of the PONG replaces the plaintext one and seeds the pool, as before. */
    public function testTheInfoInsideTlsAheadOfThePongSeedsThePool(): void
    {
        $transport = $this->transport([self::plaintextInfo(), self::infoInsideTls(['n2.example:4222']), self::PONG]);
        $connection = $this->connection($transport);

        $connection->connect()->await();

        self::assertSame(['n2.example:4222'], $connection->discoveredServers());
        self::assertSame([ConnectionEvent::Connected], $this->events);
    }

    /**
     * T6: the INFO inside TLS in a later read fills the pool without a DiscoveredServers event; an INFO after it that
     * changes the list announces it, as every later INFO does.
     */
    public function testTheInfoInsideTlsInALaterReadFillsThePoolAndOnlyLaterInfosAnnounceTheirs(): void
    {
        $transport = $this->transport([
            self::plaintextInfo(),
            self::PONG,
            self::infoInsideTls(['n2.example:4222']),
            self::infoInsideTls(['n2.example:4222', 'n3.example:4222']),
        ]);
        $connection = $this->connection($transport);

        $connection->connect()->await();
        self::assertSame([], $connection->discoveredServers());

        $connection->processIncoming()->await();
        self::assertSame(['n2.example:4222'], $connection->discoveredServers());
        self::assertSame([ConnectionEvent::Connected], $this->events);

        $connection->processIncoming()->await();
        self::assertSame(['n2.example:4222', 'n3.example:4222'], $connection->discoveredServers());
        self::assertSame([ConnectionEvent::Connected, ConnectionEvent::DiscoveredServers], $this->events);
    }

    /**
     * @return iterable<string, array{string}>
     */
    public static function serversBefore212(): iterable
    {
        yield 'nats-server 2.11.17' => ['2.11.17'];
        yield 'nats-server 2.10.29' => ['2.10.29'];
        yield 'a version that does not parse' => ['dev'];
    }

    /**
     * A server before 2.12 sends no INFO after the first PONG, so the first INFO after connect() is a later change (a
     * server joining the cluster): it fills the pool and announces it, as nats.go does.
     */
    #[DataProvider('serversBefore212')]
    public function testOnAServerBefore212TheFirstInfoAfterConnectAnnouncesItsList(string $version): void
    {
        $transport = $this->transport([
            self::info(['connect_urls' => ['evil.example:4222'], 'tls_required' => true, 'version' => $version]),
            self::PONG,
            self::info(['connect_urls' => ['n2.example:4222'], 'tls_required' => true, 'version' => $version]),
        ]);
        $connection = $this->connection($transport);

        $connection->connect()->await();
        self::assertSame([], $connection->discoveredServers());

        $connection->processIncoming()->await();
        self::assertSame(['n2.example:4222'], $connection->discoveredServers());
        self::assertSame([ConnectionEvent::Connected, ConnectionEvent::DiscoveredServers], $this->events);
    }

    /** T7: a plain connection upgrades nothing and still seeds from its initial INFO. */
    public function testAPlainConnectionSeedsFromItsInitialInfo(): void
    {
        $transport = $this->transport([self::info(['connect_urls' => ['n2.example:4222']]), self::PONG]);
        $connection = $this->connection($transport, servers: ['nats://n1.example:4222']);

        $connection->connect()->await();

        self::assertSame(0, $transport->upgradeTlsCalls);
        self::assertSame(['n2.example:4222'], $connection->discoveredServers());
        self::assertSame([ConnectionEvent::Connected], $this->events);
    }

    /** T8: a tlsHandshakeFirst connection reads its INFO inside TLS and seeds from it. */
    public function testAHandshakeFirstConnectionSeedsFromItsInitialInfo(): void
    {
        $transport = $this->transport([self::infoInsideTls(['n2.example:4222']), self::PONG]);
        $transport->tlsActiveOnConnect = true;
        $connection = $this->connection($transport, tlsHandshakeFirst: true);

        $connection->connect()->await();

        self::assertSame(0, $transport->upgradeTlsCalls);
        self::assertSame(['n2.example:4222'], $connection->discoveredServers());
        self::assertSame([ConnectionEvent::Connected], $this->events);
    }

    /**
     * T9: a `wss://` connection has TLS up before its INFO. An INFO that requires TLS still runs the upgrade, which a
     * WebSocket transport makes a no-op, and the connection seeds from that INFO.
     */
    public function testAWebSocketConnectionSeedsFromItsInitialInfo(): void
    {
        $transport = $this->transport([self::infoInsideTls(['n2.example:4222']), self::PONG]);
        $transport->tlsActiveOnConnect = true;
        $connection = $this->connection($transport, servers: ['wss://n1.example:443']);

        $connection->connect()->await();

        self::assertSame(1, $transport->upgradeTlsCalls);
        self::assertSame(['n2.example:4222'], $connection->discoveredServers());
        self::assertSame([ConnectionEvent::Connected], $this->events);
    }

    /** T10: an INFO inside TLS without a list, then the connection is lost: the reconnect dials n1 again, never evil. */
    public function testWithoutAListInsideTlsTheReconnectDialsTheConfiguredServer(): void
    {
        $transport = $this->transport([
            self::plaintextInfo(),
            self::PONG,
            self::infoInsideTls(),
            FakeTransport::EOF,
            self::plaintextInfo(),
            self::PONG,
        ]);
        $connection = $this->connection($transport);
        $connection->connect()->await();

        $connection->processIncoming()->await();
        $connection->processIncoming()->await();

        self::assertSame(['n1.example:4222', 'n1.example:4222'], self::dials($transport));
    }

    /** T11: the INFO inside TLS names n2, then the connection is lost: the reconnect dials n2. */
    public function testAServerNamedInsideTlsIsDialledOnReconnect(): void
    {
        $transport = $this->transport([
            self::plaintextInfo(),
            self::PONG,
            self::infoInsideTls(['n2.example:4222']),
            FakeTransport::EOF,
            self::plaintextInfo(),
            self::PONG,
        ]);
        $connection = $this->connection($transport);
        $connection->connect()->await();

        $connection->processIncoming()->await();
        $connection->processIncoming()->await();

        self::assertSame(['n1.example:4222', 'n2.example:4222'], self::dials($transport));
    }

    /**
     * T12: the INFO inside TLS names n2 and n3; the reconnect to n2 reads a plaintext INFO naming evil and no INFO
     * inside TLS, which neither adds to nor clears the pool: the next reconnect dials n3.
     */
    public function testAReconnectsPlaintextInfoKeepsThePoolAsTheInfoInsideTlsLeftIt(): void
    {
        $transport = $this->transport([
            self::plaintextInfo(),
            self::PONG,
            self::infoInsideTls(['n2.example:4222', 'n3.example:4222']),
            FakeTransport::EOF,
            self::plaintextInfo(),
            self::PONG,
            FakeTransport::EOF,
            self::plaintextInfo(),
            self::PONG,
        ]);
        $connection = $this->connection($transport);
        $connection->connect()->await();

        $connection->processIncoming()->await();
        $connection->processIncoming()->await();
        self::assertSame(['n2.example:4222', 'n3.example:4222'], $connection->discoveredServers());

        $connection->processIncoming()->await();

        self::assertSame(['n1.example:4222', 'n2.example:4222', 'n3.example:4222'], self::dials($transport));
    }

    /**
     * T13: no list inside TLS, then a lame-duck INFO inside TLS and the server's close: the pool holds n1 alone, so
     * the reconnect dials n1 again, never evil.
     */
    public function testALameDuckWithoutAListInsideTlsReconnectsToTheConfiguredServer(): void
    {
        $transport = $this->transport([
            self::plaintextInfo(),
            self::PONG,
            self::infoInsideTls(),
            self::infoInsideTls(lameDuck: true),
            FakeTransport::EOF,
            self::plaintextInfo(),
            self::PONG,
        ]);
        $connection = $this->connection($transport);
        $connection->connect()->await();

        $connection->processIncoming()->await();
        $connection->processIncoming()->await();
        $connection->processIncoming()->await();

        self::assertSame(['n1.example:4222', 'n1.example:4222'], self::dials($transport));
    }

    /**
     * T14: the list inside TLS names n2, then a lame-duck INFO and the server's close: the connection moves to n2, and
     * never to evil. The notice starts no failover (#265): the connection stays on n1 until the server's close, and
     * the reconnect after it dials n2, so the dials are n1 and n2 and nothing else. A failover at the notice itself
     * would read the server's close from the fake's one read queue during its dial of n2 and dial n1 a third time.
     */
    public function testALameDuckAfterAListInsideTlsMovesToTheServerItNamed(): void
    {
        $transport = $this->transport([
            self::plaintextInfo(),
            self::PONG,
            self::infoInsideTls(['n2.example:4222']),
            self::infoInsideTls(lameDuck: true),
            FakeTransport::EOF,
            self::plaintextInfo(),
            self::PONG,
        ]);
        $connection = $this->connection($transport);
        $connection->connect()->await();

        $connection->processIncoming()->await();
        $connection->processIncoming()->await();
        $connection->processIncoming()->await();

        $dials = self::dials($transport);
        self::assertSame(['n1.example:4222', 'n2.example:4222'], $dials);
        self::assertNotContains('evil.example:4222', $dials);
    }

    /**
     * A connection that seeds after one whose seed was left out (a pool of a `tls://` server and a plain one): its
     * initial INFO is the seed, so the INFO after it announces a changed list, as on any connection.
     */
    public function testASeedingReconnectAfterALeftOutSeedLetsTheNextInfoAnnounceItsList(): void
    {
        $transport = $this->transport([
            self::plaintextInfo(),
            self::PONG,
            FakeTransport::EOF,
            self::info(['connect_urls' => ['n2.example:4222']]),
            self::PONG,
            self::info(['connect_urls' => ['n2.example:4222', 'n3.example:4222']]),
        ]);
        $connection = $this->connection($transport, servers: [self::SERVER, 'nats://n4.example:4222']);
        $connection->connect()->await();

        $connection->processIncoming()->await();
        self::assertSame(['n1.example:4222', 'n4.example:4222'], self::dials($transport));
        self::assertSame(['n2.example:4222'], $connection->discoveredServers());

        $connection->processIncoming()->await();

        self::assertSame(['n2.example:4222', 'n3.example:4222'], $connection->discoveredServers());
        self::assertSame(
            [ConnectionEvent::Connected, ConnectionEvent::Disconnected, ConnectionEvent::Reconnected, ConnectionEvent::DiscoveredServers],
            $this->events,
        );
    }

    /**
     * A transport that cannot tell whether TLS is up (no `TlsAwareTransportInterface`; here a decorator around the
     * fake) is taken for TLS after INFO whenever the upgrade runs: the plaintext INFO adds no servers.
     */
    public function testATransportWithoutTlsAwarenessIsTakenForTlsAfterInfo(): void
    {
        $fake = $this->transport([self::plaintextInfo(), self::PONG]);
        $connection = $this->connection(new CompletionHoldingTransport($fake));

        $connection->connect()->await();

        self::assertSame(1, $fake->upgradeTlsCalls);
        self::assertSame([], $connection->discoveredServers());
    }

    /**
     * @param list<string> $chunks
     */
    private function transport(array $chunks): FakeTransport
    {
        $transport = new FakeTransport($chunks);
        $transport->canUpgrade = true;

        return $transport;
    }

    /**
     * @param list<string> $servers
     */
    private function connection(
        TransportInterface $transport,
        array $servers = [self::SERVER],
        bool $tlsRequired = false,
        bool $tlsHandshakeFirst = false,
    ): NatsConnection {
        return $this->own(new NatsConnection(
            new NatsOptions(
                servers: $servers,
                reconnectDelayMs: 1,
                reconnectJitterMs: 0,
                maxReconnectAttempts: 3,
                pingIntervalSeconds: 0,
                tlsRequired: $tlsRequired,
                tlsHandshakeFirst: $tlsHandshakeFirst,
                connectionListener: function (ConnectionEvent $event): void {
                    $this->events[] = $event;
                },
            ),
            $transport,
        ));
    }

    /** The INFO read before the TLS upgrade: plaintext, so whoever rewrites it can name evil.example. */
    private static function plaintextInfo(bool $tlsRequired = true): string
    {
        $fields = ['connect_urls' => ['evil.example:4222']];
        if ($tlsRequired) {
            $fields['tls_required'] = true;
        }

        return self::info($fields);
    }

    /**
     * An INFO the server sends inside TLS, with the cluster's servers it names, if any.
     *
     * @param list<string> $connectUrls
     */
    private static function infoInsideTls(array $connectUrls = [], bool $lameDuck = false): string
    {
        $fields = ['tls_required' => true];
        if ($connectUrls !== []) {
            $fields['connect_urls'] = $connectUrls;
        }
        if ($lameDuck) {
            $fields['ldm'] = true;
        }

        return self::info($fields);
    }

    /**
     * @param array<string, mixed> $fields
     */
    private static function info(array $fields): string
    {
        $info = $fields + ['server_id' => 'S1', 'server_name' => 'n1', 'version' => '2.12.0', 'max_payload' => 1048576, 'headers' => true];

        return 'INFO ' . json_encode($info, JSON_THROW_ON_ERROR) . "\r\n";
    }

    /**
     * The servers dialled, as host:port: the scheme and the connect timeout of each dial left out.
     *
     * @return list<string>
     */
    private static function dials(FakeTransport $transport): array
    {
        return array_map(
            static fn(string $call): string => (string) preg_replace('#^[a-z][a-z0-9+.\-]*://|\|\d+$#i', '', $call),
            $transport->connectCalls,
        );
    }
}
