<?php

declare(strict_types=1);

namespace IDCT\NATS\Tests\Unit;

use Amp\Cancellation;
use Amp\Future;
use IDCT\NATS\Connection\Enum\ConnectionEvent;
use IDCT\NATS\Connection\NatsConnection;
use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Tests\Support\OwnsTestResources;
use IDCT\NATS\Transport\TlsAwareTransportInterface;
use IDCT\NATS\Transport\TransportClosedException;
use PHPUnit\Framework\TestCase;

use function Amp\async;

/**
 * Which address, scheme and credentials a server discovered through INFO `connect_urls` is dialled with (#306,
 * nats.go v1.56.0): the entry's address (host and port) only, with the scheme and credentials of the server whose
 * INFO listed it, and an address that is also a configured server's is dialled as that configured entry. Before, an
 * entry was dialled with whatever userinfo it carried (so whoever wrote `connect_urls` chose the identity the client
 * logged in with), with none when it carried none (so a client keeping its credentials in the server URL, #37, lost
 * them on a failover), and always with `nats://` (so behind a `tls://` URL the CONNECT could go out without TLS).
 *
 * Over {@see DiscoveryDialTransport}, a double of this file: one read queue per dial, the CONNECT of each dial
 * decoded, the TLS upgrade of each dial recorded. A failover is the server's close (`__EOF__`) after its INFO and
 * PONG. Each case asserts the exact DSN dialled and the exact credentials of that dial (`auth_token`, `user`, `pass`).
 * The TLS cases send their list in an INFO read after the upgrade, inside TLS (#307 ignores a list from the INFO read
 * in plaintext before it).
 */
final class DiscoveredServerCredentialsTest extends TestCase
{
    use OwnsTestResources;

    private const HOST = '127.0.0.1';

    private const PONG = "PONG\r\n";

    private const EOF = DiscoveryDialTransport::EOF;

    /** @var list<ConnectionEvent> */
    private array $events = [];

    protected function tearDown(): void
    {
        $this->releaseOwnedResources();
    }

    /** P01: a planted `token@` entry is dialled with the configured token, not the entry's. */
    public function testAPlantedTokenInAnEntryDoesNotReplaceTheConfiguredToken(): void
    {
        $transport = new DiscoveryDialTransport([
            [self::info(['planted@' . self::HOST . ':4223']), self::PONG, self::EOF],
            [self::info(), self::PONG],
        ]);
        $connection = $this->connection($transport, ['nats://' . self::HOST . ':4222'], token: 'configured');

        $this->failOverTo($connection, $transport, 2);

        self::assertSame('tcp://' . self::HOST . ':4223', $transport->dials[1]);
        self::assertSame(['auth_token' => 'configured'], $transport->credentials(1));
    }

    /** P02: a planted `user:pass@` entry is dialled with the configured user and password, not the entry's. */
    public function testAPlantedUserAndPasswordInAnEntryDoNotReplaceTheConfiguredOnes(): void
    {
        $transport = new DiscoveryDialTransport([
            [self::info(['mallory:planted@' . self::HOST . ':4223']), self::PONG, self::EOF],
            [self::info(), self::PONG],
        ]);
        $connection = $this->connection($transport, ['nats://' . self::HOST . ':4222'], username: 'alice', password: 's3cret');

        $this->failOverTo($connection, $transport, 2);

        self::assertSame('tcp://' . self::HOST . ':4223', $transport->dials[1]);
        self::assertSame(['user' => 'alice', 'pass' => 's3cret'], $transport->credentials(1));
    }

    /**
     * P03: the user and password of the configured URL go to a discovered bare `host:port`; connectedUrl() then shows
     * the URL dialled, with the inherited credentials.
     */
    public function testUserAndPasswordInTheServerUrlGoToADiscoveredServer(): void
    {
        $transport = new DiscoveryDialTransport([
            [self::info([self::HOST . ':4223']), self::PONG, self::EOF],
            [self::info(), self::PONG],
        ]);
        $connection = $this->connection($transport, ['nats://alice:s3cret@' . self::HOST . ':4222']);

        $this->failOverTo($connection, $transport, 2);

        self::assertSame('tcp://' . self::HOST . ':4223', $transport->dials[1]);
        self::assertSame(['user' => 'alice', 'pass' => 's3cret'], $transport->credentials(1));
        self::assertSame('nats://alice:s3cret@' . self::HOST . ':4223', $connection->connectedUrl());
    }

    /** P04: the token of the configured URL goes to a discovered bare `host:port`. */
    public function testATokenInTheServerUrlGoesToADiscoveredServer(): void
    {
        $transport = new DiscoveryDialTransport([
            [self::info([self::HOST . ':4223']), self::PONG, self::EOF],
            [self::info(), self::PONG],
        ]);
        $connection = $this->connection($transport, ['nats://cfg-token@' . self::HOST . ':4222']);

        $this->failOverTo($connection, $transport, 2);

        self::assertSame('tcp://' . self::HOST . ':4223', $transport->dials[1]);
        self::assertSame(['auth_token' => 'cfg-token'], $transport->credentials(1));
    }

    /** P05: as P01, the planted entry coming in an async INFO after the PONG. */
    public function testAPlantedTokenInAnAsyncInfoDoesNotReplaceTheConfiguredToken(): void
    {
        $transport = new DiscoveryDialTransport([
            [self::info(), self::PONG, self::info(['planted@' . self::HOST . ':4223']), self::EOF],
            [self::info(), self::PONG],
        ]);
        $connection = $this->connection($transport, ['nats://' . self::HOST . ':4222'], token: 'configured');

        $this->failOverTo($connection, $transport, 2);

        self::assertSame('tcp://' . self::HOST . ':4223', $transport->dials[1]);
        self::assertSame(['auth_token' => 'configured'], $transport->credentials(1));
    }

    /** P06: as P03, the entry coming in an async INFO after the PONG. */
    public function testUserAndPasswordInTheServerUrlGoToAServerOfAnAsyncInfo(): void
    {
        $transport = new DiscoveryDialTransport([
            [self::info(), self::PONG, self::info([self::HOST . ':4223']), self::EOF],
            [self::info(), self::PONG],
        ]);
        $connection = $this->connection($transport, ['nats://alice:s3cret@' . self::HOST . ':4222']);

        $this->failOverTo($connection, $transport, 2);

        self::assertSame('tcp://' . self::HOST . ':4223', $transport->dials[1]);
        self::assertSame(['user' => 'alice', 'pass' => 's3cret'], $transport->credentials(1));
    }

    /** P07: as P03, the entry coming in a lame-duck INFO, then the server's close. */
    public function testUserAndPasswordInTheServerUrlGoToTheServerOfALameDuckFailover(): void
    {
        $transport = new DiscoveryDialTransport([
            [self::info(), self::PONG, self::info([self::HOST . ':4223'], lameDuck: true), self::EOF],
            [self::info(), self::PONG],
        ]);
        $connection = $this->connection($transport, ['nats://alice:s3cret@' . self::HOST . ':4222']);

        $this->failOverTo($connection, $transport, 2);

        self::assertSame('tcp://' . self::HOST . ':4223', $transport->dials[1]);
        self::assertSame(['user' => 'alice', 'pass' => 's3cret'], $transport->credentials(1));
    }

    /** P08: as P01, the planted entry coming in a lame-duck INFO, then the server's close. */
    public function testAPlantedTokenInALameDuckInfoDoesNotReplaceTheConfiguredToken(): void
    {
        $transport = new DiscoveryDialTransport([
            [self::info(), self::PONG, self::info(['planted@' . self::HOST . ':4223'], lameDuck: true), self::EOF],
            [self::info(), self::PONG],
        ]);
        $connection = $this->connection($transport, ['nats://' . self::HOST . ':4222'], token: 'configured');

        $this->failOverTo($connection, $transport, 2);

        self::assertSame('tcp://' . self::HOST . ':4223', $transport->dials[1]);
        self::assertSame(['auth_token' => 'configured'], $transport->credentials(1));
    }

    /**
     * P09: two configured servers with credentials of their own, both listed by the INFO: each is dialled as
     * configured, and the pool holds two servers (the third dial is the first server again).
     */
    public function testAConfiguredServerListedByTheInfoIsDialledAsConfigured(): void
    {
        $list = [self::HOST . ':4222', self::HOST . ':4223'];
        $transport = new DiscoveryDialTransport([
            [self::info($list), self::PONG, self::EOF],
            [self::info($list), self::PONG, self::EOF],
            [self::info($list), self::PONG],
        ]);
        $connection = $this->connection($transport, self::aliceAndBob());

        $this->failOverTo($connection, $transport, 3);

        self::assertSame(
            ['tcp://' . self::HOST . ':4222', 'tcp://' . self::HOST . ':4223', 'tcp://' . self::HOST . ':4222'],
            $transport->dials,
        );
        self::assertSame(['user' => 'bob', 'pass' => 'pw'], $transport->credentials(1));
        self::assertSame(['user' => 'alice', 'pass' => 's3cret'], $transport->credentials(2));
    }

    /**
     * P10: a server that lists itself next to a peer adds no twin of the configured entry without credentials: the
     * next dial is the peer, with the configured URL's credentials.
     */
    public function testAServerListingItselfAddsNoTwinWithoutCredentials(): void
    {
        $transport = new DiscoveryDialTransport([
            [self::info([self::HOST . ':4222', self::HOST . ':4223']), self::PONG, self::EOF],
            [self::info(), self::PONG],
        ]);
        $connection = $this->connection($transport, ['nats://alice:s3cret@' . self::HOST . ':4222']);

        $this->failOverTo($connection, $transport, 2);

        self::assertSame('tcp://' . self::HOST . ':4223', $transport->dials[1]);
        self::assertSame(['user' => 'alice', 'pass' => 's3cret'], $transport->credentials(1));
    }

    /** P11: a server listed by the second configured server gets that server's credentials, not the first one's. */
    public function testAServerGetsTheCredentialsOfTheServerThatListedIt(): void
    {
        $transport = new DiscoveryDialTransport([
            [self::info(), self::PONG, self::EOF],
            [self::info([self::HOST . ':4224']), self::PONG, self::EOF],
            [self::info(), self::PONG],
        ]);
        $connection = $this->connection($transport, self::aliceAndBob());

        $this->failOverTo($connection, $transport, 3);

        self::assertSame('tcp://' . self::HOST . ':4224', $transport->dials[2]);
        self::assertSame(['user' => 'bob', 'pass' => 'pw'], $transport->credentials(2));
    }

    /**
     * P12: the credentials are those of the server whose INFO listed the entry, taken when the INFO came: a dial to
     * another server in between (here one whose handshake fails) does not change them.
     */
    public function testTheCredentialsAreTakenWhenTheInfoCameNotWhenThePoolIsRead(): void
    {
        $transport = new DiscoveryDialTransport([
            [self::info([self::HOST . ':4224']), self::PONG, self::EOF],
            [DiscoveryDialTransport::THROW],
            [self::info(), self::PONG],
        ]);
        $connection = $this->connection($transport, self::aliceAndBob());

        $this->failOverTo($connection, $transport, 3);

        self::assertSame('tcp://' . self::HOST . ':4223', $transport->dials[1]);
        self::assertSame('tcp://' . self::HOST . ':4224', $transport->dials[2]);
        self::assertSame(['user' => 'alice', 'pass' => 's3cret'], $transport->credentials(2));
    }

    /** P13: a server listed by a discovered server gets the credentials that server inherited. */
    public function testAServerListedByADiscoveredServerGetsTheCredentialsItInherited(): void
    {
        $transport = new DiscoveryDialTransport([
            [self::info([self::HOST . ':4223']), self::PONG, self::EOF],
            [self::info([self::HOST . ':4223', self::HOST . ':4224']), self::PONG, self::EOF],
            [self::info(), self::PONG],
        ]);
        $connection = $this->connection($transport, ['nats://alice:s3cret@' . self::HOST . ':4222']);

        $this->failOverTo($connection, $transport, 3);

        self::assertSame('tcp://' . self::HOST . ':4224', $transport->dials[2]);
        self::assertSame(['user' => 'alice', 'pass' => 's3cret'], $transport->credentials(2));
    }

    /**
     * P14: behind a `tls://` URL with credentials, a discovered server whose own INFO does not require TLS is dialled
     * `tls://`, upgraded, and gets the URL's credentials.
     */
    public function testADiscoveredServerBehindATlsUrlIsDialledWithTls(): void
    {
        $transport = new DiscoveryDialTransport([
            [self::info(tlsRequired: true), self::PONG, self::info([self::HOST . ':4223'], tlsRequired: true), self::EOF],
            [self::info(), self::PONG],
        ]);
        $connection = $this->connection($transport, ['tls://alice:s3cret@' . self::HOST . ':4222']);

        $this->failOverTo($connection, $transport, 2);

        self::assertSame('tls://' . self::HOST . ':4223', $transport->dials[1]);
        self::assertTrue($transport->upgraded[1]);
        self::assertSame(['user' => 'alice', 'pass' => 's3cret'], $transport->credentials(1));
    }

    /** P15: discoveredServers() returns the entries as advertised, without their userinfo. */
    public function testDiscoveredServersAreReturnedWithoutTheirUserinfo(): void
    {
        $transport = new DiscoveryDialTransport([
            [
                self::info(['planted@' . self::HOST . ':4223', 'nats://u:p@' . self::HOST . ':4224', self::HOST . ':4225']),
                self::PONG,
            ],
        ]);
        $connection = $this->connection($transport, ['nats://' . self::HOST . ':4222'], token: 'configured');

        $connection->connect()->await();

        self::assertSame(
            [self::HOST . ':4223', 'nats://' . self::HOST . ':4224', self::HOST . ':4225'],
            $connection->discoveredServers(),
        );
    }

    /** P16: as P14 with the configured token option and no credentials in the `tls://` URL. */
    public function testADiscoveredServerBehindATlsUrlGetsTheConfiguredTokenOverTls(): void
    {
        $transport = new DiscoveryDialTransport([
            [self::info(tlsRequired: true), self::PONG, self::info([self::HOST . ':4223'], tlsRequired: true), self::EOF],
            [self::info(), self::PONG],
        ]);
        $connection = $this->connection($transport, ['tls://' . self::HOST . ':4222'], token: 'configured');

        $this->failOverTo($connection, $transport, 2);

        self::assertSame('tls://' . self::HOST . ':4223', $transport->dials[1]);
        self::assertTrue($transport->upgraded[1]);
        self::assertSame(['auth_token' => 'configured'], $transport->credentials(1));
    }

    /** P17: as P14, the list coming in a second INFO, inside TLS, ahead of the PONG. */
    public function testADiscoveredServerOfAnInfoAheadOfThePongBehindATlsUrlIsDialledWithTls(): void
    {
        $transport = new DiscoveryDialTransport([
            [self::info(tlsRequired: true), self::info([self::HOST . ':4223'], tlsRequired: true), self::PONG, self::EOF],
            [self::info(), self::PONG],
        ]);
        $connection = $this->connection($transport, ['tls://alice:s3cret@' . self::HOST . ':4222']);

        $this->failOverTo($connection, $transport, 2);

        self::assertSame('tls://' . self::HOST . ':4223', $transport->dials[1]);
        self::assertTrue($transport->upgraded[1]);
        self::assertSame(['user' => 'alice', 'pass' => 's3cret'], $transport->credentials(1));
    }

    /**
     * Guard: lists are compared without the userinfo of their entries, so an async INFO repeating the list, or
     * changing only an entry's userinfo, announces nothing and keeps the credentials recorded with the list.
     */
    public function testAListThatDiffersOnlyInUserinfoIsTheSameList(): void
    {
        $entry = self::HOST . ':4223';
        $transport = new DiscoveryDialTransport([
            [self::info(['a@' . $entry]), self::PONG, self::info(['a@' . $entry]), self::info(['b@' . $entry]), self::EOF],
            [self::info(), self::PONG],
        ]);
        $connection = $this->connection($transport, ['nats://cfg-token@' . self::HOST . ':4222']);

        $this->failOverTo($connection, $transport, 2);

        self::assertSame([ConnectionEvent::Connected, ConnectionEvent::Disconnected, ConnectionEvent::Reconnected], $this->events);
        self::assertSame([$entry], $connection->discoveredServers());
        self::assertSame(['auth_token' => 'cfg-token'], $transport->credentials(1));
    }

    /**
     * Guard: addresses compare by the host in lower case and the port, 4222 when none is given, so a configured URL
     * without a port and in capitals is the same server as the entry the INFO lists for it.
     */
    public function testAConfiguredServerIsFoundByItsHostInLowerCaseAndTheDefaultPort(): void
    {
        $transport = new DiscoveryDialTransport([
            [self::info(['n1.example:4222', 'n2.example:4222']), self::PONG, self::EOF],
            [self::info(), self::PONG],
        ]);
        $connection = $this->connection($transport, ['nats://alice:s3cret@N1.Example']);

        $this->failOverTo($connection, $transport, 2);

        self::assertSame('tcp://n2.example:4222', $transport->dials[1]);
        self::assertSame(['user' => 'alice', 'pass' => 's3cret'], $transport->credentials(1));
    }

    /**
     * Guard: a configured server written without a scheme (`127.0.0.1:4222`) passes `nats://` and no userinfo on to
     * the servers it lists, so a listed server is dialled `tcp://` with the configured token.
     */
    public function testAServerListedByAConfiguredServerWithoutASchemeIsDialledNatsWithTheConfiguredToken(): void
    {
        $transport = new DiscoveryDialTransport([
            [self::info([self::HOST . ':4223']), self::PONG, self::EOF],
            [self::info(), self::PONG],
        ]);
        $connection = $this->connection($transport, [self::HOST . ':4222'], token: 'configured');

        $this->failOverTo($connection, $transport, 2);

        self::assertSame([self::HOST . ':4222', 'tcp://' . self::HOST . ':4223'], $transport->dials);
        self::assertFalse($transport->upgraded[1]);
        self::assertSame(['auth_token' => 'configured'], $transport->credentials(1));
    }

    /**
     * An address that `parse_url()` refuses (here a port out of range) compares by its whole text, the host in lower
     * case: `Bad.Example:99999` and `bad.example:99999` are one server, `bad.example:99998` is another. Dials 2 and 3
     * fail their handshake, so the pool's order shows in the dials.
     */
    public function testAnAddressThatCannotBeParsedComparesByItsTextInLowerCase(): void
    {
        $transport = new DiscoveryDialTransport([
            [
                self::info(['Bad.Example:99999', 'bad.example:99999', 'bad.example:99998', self::HOST . ':4223']),
                self::PONG,
                self::EOF,
            ],
            [DiscoveryDialTransport::THROW],
            [DiscoveryDialTransport::THROW],
            [self::info(), self::PONG],
        ]);
        $connection = $this->connection($transport, ['nats://' . self::HOST . ':4222']);

        $this->failOverTo($connection, $transport, 4);

        self::assertSame(
            [
                'tcp://' . self::HOST . ':4222',
                'tcp://Bad.Example:99999',
                'tcp://bad.example:99998',
                'tcp://' . self::HOST . ':4223',
            ],
            $transport->dials,
        );
        self::assertSame([], $transport->credentials(3));
    }

    /**
     * Guard: an address's key keeps the `:` between the host and the port, so two different `host:port` pairs whose
     * digits would otherwise join to the same text, `n1:14222` and `n11:4222`, stay two servers.
     */
    public function testAddressesWhoseHostAndPortJoinToTheSameTextAreTwoServers(): void
    {
        $transport = new DiscoveryDialTransport([
            [
                self::info(['n1:14222', 'n11:4222', self::HOST . ':4223']),
                self::PONG,
                self::EOF,
            ],
            [DiscoveryDialTransport::THROW],
            [DiscoveryDialTransport::THROW],
            [self::info(), self::PONG],
        ]);
        $connection = $this->connection($transport, ['nats://' . self::HOST . ':4222']);

        $this->failOverTo($connection, $transport, 4);

        self::assertSame(
            [
                'tcp://' . self::HOST . ':4222',
                'tcp://n1:14222',
                'tcp://n11:4222',
                'tcp://' . self::HOST . ':4223',
            ],
            $transport->dials,
        );
    }

    /**
     * Connects, then reads until the connection has dialled $dials times, each read taking one chunk of the current
     * dial's queue; a close in the queue starts the reconnect, which that read runs.
     */
    private function failOverTo(NatsConnection $connection, DiscoveryDialTransport $transport, int $dials): void
    {
        $connection->connect()->await();
        for ($read = 0; $read < 10 && count($transport->dials) < $dials; $read++) {
            $connection->processIncoming()->await();
        }

        self::assertCount($dials, $transport->dials);
        self::assertSame(ConnectionEvent::Reconnected, $this->events[array_key_last($this->events)] ?? null);
    }

    /**
     * @param list<string> $servers
     */
    private function connection(
        DiscoveryDialTransport $transport,
        array $servers,
        ?string $token = null,
        ?string $username = null,
        ?string $password = null,
    ): NatsConnection {
        return $this->own(new NatsConnection(
            new NatsOptions(
                servers: $servers,
                token: $token,
                username: $username,
                password: $password,
                reconnectDelayMs: 1,
                reconnectJitterMs: 0,
                maxReconnectAttempts: 3,
                pingIntervalSeconds: 0,
                randomizeServers: false,
                connectionListener: function (ConnectionEvent $event): void {
                    $this->events[] = $event;
                },
            ),
            $transport,
        ));
    }

    /**
     * Two configured servers, each with credentials of its own in its URL.
     *
     * @return list<string>
     */
    private static function aliceAndBob(): array
    {
        return ['nats://alice:s3cret@' . self::HOST . ':4222', 'nats://bob:pw@' . self::HOST . ':4223'];
    }

    /**
     * @param list<string> $connectUrls
     */
    private static function info(array $connectUrls = [], bool $tlsRequired = false, bool $lameDuck = false): string
    {
        $info = ['server_id' => 'S1', 'server_name' => 'n1', 'version' => '2.12.0', 'max_payload' => 1048576, 'headers' => true];
        if ($connectUrls !== []) {
            $info['connect_urls'] = $connectUrls;
        }

        if ($tlsRequired) {
            $info['tls_required'] = true;
        }

        if ($lameDuck) {
            $info['ldm'] = true;
        }

        return 'INFO ' . json_encode($info, JSON_THROW_ON_ERROR) . "\r\n";
    }
}

/**
 * A scripted server per dial: each connect() starts the read queue of that dial and leaves TLS off, upgradeTls()
 * marks that dial upgraded, and the CONNECT each dial writes is decoded. A read takes from the current dial's queue:
 * {@see EOF} is the server's close, {@see THROW} a failing read, and an empty queue reads nothing. A dial beyond the
 * scripted ones is refused.
 */
final class DiscoveryDialTransport implements TlsAwareTransportInterface
{
    public const EOF = '__EOF__';

    public const THROW = '__THROW__';

    /** @var list<string> The DSN of each dial. */
    public array $dials = [];

    /** @var array<int, bool> Whether each dial was upgraded to TLS, by dial index. */
    public array $upgraded = [];

    /** @var array<int, array<string, mixed>> The CONNECT payload each dial wrote. */
    private array $connects = [];

    private int $dial = -1;

    private bool $tlsActive = false;

    /**
     * @param list<list<string>> $readQueues The chunks of each dial, in dial order.
     */
    public function __construct(private array $readQueues) {}

    /**
     * The credentials the CONNECT of a dial carried: its `auth_token`, `user` and `pass`, those it has.
     *
     * @return array<string, mixed>
     */
    public function credentials(int $dial): array
    {
        return array_intersect_key($this->connects[$dial] ?? [], ['auth_token' => true, 'user' => true, 'pass' => true]);
    }

    public function connect(string $dsn, int $timeoutMs): Future
    {
        return async(function () use ($dsn): void {
            $this->dials[] = $dsn;
            $this->upgraded[] = false;
            $this->tlsActive = false;
            $this->dial++;
            if (!isset($this->readQueues[$this->dial])) {
                throw new TransportClosedException('Connection refused: no server scripted for dial ' . ($this->dial + 1));
            }
        });
    }

    public function upgradeTls(): Future
    {
        return async(function (): void {
            $this->upgraded[$this->dial] = true;
            $this->tlsActive = true;
        });
    }

    public function tlsActive(): bool
    {
        return $this->tlsActive;
    }

    public function write(string $bytes): Future
    {
        return async(function () use ($bytes): void {
            if (!str_starts_with($bytes, 'CONNECT ')) {
                return;
            }

            $end = strpos($bytes, "\r\n");
            $payload = json_decode(substr($bytes, 8, $end === false ? null : $end - 8), true, flags: JSON_THROW_ON_ERROR);
            self::assertIsArrayOfStringKeys($payload);
            $this->connects[$this->dial] = $payload;
        });
    }

    public function readLine(?Cancellation $cancellation = null): Future
    {
        return async(function (): string {
            if ($this->dial < 0 || !isset($this->readQueues[$this->dial]) || $this->readQueues[$this->dial] === []) {
                return '';
            }

            $chunk = array_shift($this->readQueues[$this->dial]);
            if ($chunk === self::EOF) {
                throw new TransportClosedException('Socket closed by peer (EOF)');
            }

            if ($chunk === self::THROW) {
                throw new \RuntimeException('Scripted read failure');
            }

            return $chunk;
        });
    }

    public function close(): Future
    {
        return async(static function (): void {});
    }

    /**
     * @phpstan-assert array<string, mixed> $payload
     */
    private static function assertIsArrayOfStringKeys(mixed $payload): void
    {
        if (!is_array($payload) || array_filter(array_keys($payload), 'is_string') !== array_keys($payload)) {
            throw new \UnexpectedValueException('The CONNECT payload is not a JSON object');
        }
    }
}
