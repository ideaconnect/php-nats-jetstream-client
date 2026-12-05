<?php

declare(strict_types=1);

namespace IDCT\NATS\Tests\Unit;

use IDCT\NATS\Connection\Enum\ConnectionEvent;
use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;
use IDCT\NATS\Protocol\ServerInfo;
use IDCT\NATS\Tests\Support\FakeTransport;
use IDCT\NATS\Tests\Support\OwnsTestResources;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * The account a connection is bound to and the connection's own id and address as the server sees it (#343):
 * INFO `remote_account`, `acc_is_sys`, `client_id` and `client_ip`, read by `ServerInfo::fromInfoPayload()` and
 * returned by `NatsClient::remoteAccount()`, `isSystemAccount()`, `clientId()` and `clientIp()`.
 *
 * nats-server 2.12+ sends the account only in the INFO that answers CONNECT (`connect_info: true`), which it writes
 * right after the first PONG, in the PONG's read or a later one; a server before 2.12 sends no such INFO. Later INFOs
 * of the same connection (a cluster topology change, lame duck mode) carry `client_id` and `client_ip` but no account
 * fields, so they keep the account, while every new connection starts over at null and false: only an INFO read after
 * CONNECT that answers it sets the account, and an account in the greeting is not taken.
 *
 * The connection tests run a `NatsClient` over `tests/Support/FakeTransport.php`: each queued chunk is one read.
 */
final class ServerInfoAccountTest extends TestCase
{
    use OwnsTestResources;

    private const PONG = "PONG\r\n";

    protected function tearDown(): void
    {
        $this->releaseOwnedResources();
    }

    public function testFromInfoPayloadReadsTheAccountAndTheConnectionFields(): void
    {
        $info = ServerInfo::fromInfoPayload([
            'remote_account' => 'APP',
            'acc_is_sys' => true,
            'client_id' => 12,
            'client_ip' => '192.0.2.10',
        ]);

        self::assertSame(['APP', true, 12, '192.0.2.10'], self::fields($info));
        self::assertSame(1, ServerInfo::fromInfoPayload(['client_id' => 1])->clientId);
    }

    public function testMissingFieldsReadAsNullAndFalse(): void
    {
        self::assertSame([null, false, null, null], self::fields(ServerInfo::fromInfoPayload([])));
    }

    public function testTheConstructorDefaultsAreNullAndFalse(): void
    {
        $info = new ServerInfo(
            serverId: 'S1',
            serverName: 'n1',
            version: '2.12.15',
            jetStreamEnabled: true,
            maxPayload: 1048576,
            headersSupported: true,
        );

        self::assertSame([null, false, null, null], self::fields($info));
    }

    /**
     * @return iterable<string, array{array<string, mixed>}>
     */
    public static function wrongValues(): iterable
    {
        yield 'remote_account 5' => [['remote_account' => 5]];
        yield 'remote_account ""' => [['remote_account' => '']];
        yield 'acc_is_sys "true"' => [['acc_is_sys' => 'true']];
        yield 'acc_is_sys 1' => [['acc_is_sys' => 1]];
        yield 'client_id "12"' => [['client_id' => '12']];
        yield 'client_id 1.5' => [['client_id' => 1.5]];
        yield 'client_id 0' => [['client_id' => 0]];
        yield 'client_ip 7' => [['client_ip' => 7]];
        yield 'client_ip ""' => [['client_ip' => '']];
    }

    /**
     * A wrong type, an empty string and a client id that is not a positive integer read as null (false for
     * `isSystemAccount`).
     *
     * @param array<string, mixed> $payload
     */
    #[DataProvider('wrongValues')]
    public function testWrongValuesReadAsNullOrFalse(array $payload): void
    {
        self::assertSame([null, false, null, null], self::fields(ServerInfo::fromInfoPayload($payload)));
    }

    /** withAccountOf() takes the account of the previous INFO and every other field of its own, in a new object. */
    public function testWithAccountOfTakesOnlyTheAccountOfThePreviousInfo(): void
    {
        $previous = ServerInfo::fromInfoPayload(['server_id' => 'OLD', 'remote_account' => 'SYS', 'acc_is_sys' => true, 'client_id' => 3, 'client_ip' => '192.0.2.1']);
        $later = ServerInfo::fromInfoPayload([
            'server_id' => 'S2',
            'server_name' => 'n2',
            'version' => '2.14.10',
            'jetstream' => true,
            'max_payload' => 2048,
            'headers' => true,
            'nonce' => 'abc',
            'tls_required' => true,
            'tls_available' => true,
            'ldm' => true,
            'connect_urls' => ['n3.example:4222'],
            'client_id' => 4,
            'client_ip' => '198.51.100.7',
        ]);

        $merged = $later->withAccountOf($previous);

        self::assertNotSame($later, $merged);
        self::assertNotSame($previous, $merged);
        self::assertSame(['SYS', true, 4, '198.51.100.7'], self::fields($merged));
        self::assertSame(
            ['S2', 'n2', '2.14.10', true, 2048, true, 'abc', true, true, true, ['n3.example:4222']],
            [
                $merged->serverId,
                $merged->serverName,
                $merged->version,
                $merged->jetStreamEnabled,
                $merged->maxPayload,
                $merged->headersSupported,
                $merged->nonce,
                $merged->tlsRequired,
                $merged->tlsAvailable,
                $merged->lameDuckMode,
                $merged->connectUrls,
            ],
        );
    }

    /** withAccountOf(null), the greeting's case: no account (null and false) and every other field of its own. */
    public function testWithAccountOfNullDropsOnlyTheAccount(): void
    {
        $greeting = ServerInfo::fromInfoPayload(['server_id' => 'S1', 'remote_account' => 'X', 'acc_is_sys' => true, 'client_id' => 5, 'client_ip' => '192.0.2.5']);

        $merged = $greeting->withAccountOf(null);

        self::assertNotSame($greeting, $merged);
        self::assertSame([null, false, 5, '192.0.2.5'], self::fields($merged));
        self::assertSame('S1', $merged->serverId);
    }

    public function testBeforeAnyConnectionEverythingIsUnknown(): void
    {
        $client = $this->client(new FakeTransport());

        self::assertSame([null, false, null, null], self::clientFields($client));
    }

    /**
     * @return iterable<string, array{array<string, mixed>, string, bool}>
     */
    public static function connectInfos(): iterable
    {
        yield 'an application account' => [['remote_account' => 'APP'], 'APP', false];
        yield 'the system account' => [['remote_account' => 'SYS', 'acc_is_sys' => true], 'SYS', true];
    }

    /**
     * The INFO that answers CONNECT in the PONG's read (the usual case): the account is known when connect()
     * resolves.
     *
     * @param array<string, mixed> $account
     */
    #[DataProvider('connectInfos')]
    public function testTheConnectInfoInThePongsReadIsKnownWhenConnectResolves(array $account, string $name, bool $system): void
    {
        $client = $this->client(new FakeTransport([self::info(), self::PONG . self::connectInfo($account)]));

        $client->connect()->await();

        self::assertSame($name, $client->remoteAccount());
        self::assertSame($system, $client->isSystemAccount());
    }

    /**
     * The INFO that answers CONNECT in a later read: connect() does not wait for it, so the account is unknown when
     * connect() resolves, and known after flush().
     */
    public function testTheConnectInfoInALaterReadIsKnownAfterFlush(): void
    {
        $client = $this->client(new FakeTransport([
            self::info(),
            self::PONG,
            self::connectInfo(['remote_account' => 'APP']),
            self::PONG,
        ]));

        $client->connect()->await();
        self::assertNull($client->remoteAccount());

        $client->flush()->await();

        self::assertSame('APP', $client->remoteAccount());
        self::assertFalse($client->isSystemAccount());
    }

    /**
     * A topology INFO (`connect_urls`) and a lame-duck INFO (`ldm`) carry no account fields: the account and the
     * system-account flag both stay, while everything else follows each INFO. The system account, because a shape
     * that keeps the name but resets the flag passes with an application account.
     */
    public function testLaterInfosWithoutConnectInfoKeepTheSystemAccount(): void
    {
        $client = $this->client(new FakeTransport([
            self::info(),
            self::PONG . self::connectInfo(['remote_account' => 'SYS', 'acc_is_sys' => true]),
            self::info(['connect_urls' => ['n2.example:4222']]),
            self::info(['ldm' => true]),
        ]));
        $client->connect()->await();

        $client->processIncoming()->await();
        self::assertSame(['n2.example:4222'], $client->discoveredServers());
        self::assertSame('SYS', $client->remoteAccount());
        self::assertTrue($client->isSystemAccount());

        $client->processIncoming()->await();
        self::assertTrue($client->serverInfo()?->lameDuckMode);
        self::assertSame('SYS', $client->remoteAccount());
        self::assertTrue($client->isSystemAccount());
    }

    /**
     * The handshake's own read applies the same rule as the later ones: an INFO without `connect_info` ahead of the
     * PONG keeps the account of an INFO that answered CONNECT before it. No server is known to send the account ahead
     * of the PONG; the test pins that every INFO after the greeting on the same connection is treated alike.
     */
    public function testAnInfoAheadOfThePongKeepsTheAccountOfAnEarlierOne(): void
    {
        $client = $this->client(new FakeTransport([
            self::info(),
            self::connectInfo(['remote_account' => 'SYS', 'acc_is_sys' => true]),
            self::info(['connect_urls' => ['n2.example:4222']]),
            self::PONG,
        ]));

        $client->connect()->await();

        self::assertSame(['n2.example:4222'], $client->discoveredServers());
        self::assertSame('SYS', $client->remoteAccount());
        self::assertTrue($client->isSystemAccount());
    }

    /** A reconnect whose INFO that answers CONNECT names another account: the new account, at the Reconnected event too. */
    public function testAReconnectTakesTheNewConnectionsAccount(): void
    {
        $atReconnected = [];
        $client = null;
        $client = $this->client(
            new FakeTransport([
                self::info(),
                self::PONG . self::connectInfo(['remote_account' => 'APP']),
                FakeTransport::EOF,
                self::info(),
                self::PONG . self::connectInfo(['remote_account' => 'OTHER']),
            ]),
            static function (ConnectionEvent $event) use (&$client, &$atReconnected): void {
                if ($event === ConnectionEvent::Reconnected && $client instanceof NatsClient) {
                    $atReconnected[] = $client->remoteAccount();
                }
            },
        );
        $client->connect()->await();
        self::assertSame('APP', $client->remoteAccount());

        $client->processIncoming()->await();

        self::assertSame('OTHER', $client->remoteAccount());
        self::assertSame(['OTHER'], $atReconnected);
    }

    /**
     * Connected as the system account, then a reconnect to a server before 2.12, which sends no INFO that answers
     * CONNECT: the account starts over at the new greeting, so it is unknown after the reconnect and a flush().
     */
    public function testAReconnectToAServerBefore212StartsOverAtNullAndFalse(): void
    {
        $client = $this->client(new FakeTransport([
            self::info(),
            self::PONG . self::connectInfo(['remote_account' => 'SYS', 'acc_is_sys' => true]),
            FakeTransport::EOF,
            self::info(['version' => '2.11.17']),
            self::PONG,
            self::PONG,
        ]));
        $client->connect()->await();
        self::assertSame('SYS', $client->remoteAccount());
        self::assertTrue($client->isSystemAccount());

        $client->processIncoming()->await();
        $client->flush()->await();

        self::assertSame('2.11.17', $client->serverInfo()?->version);
        self::assertNull($client->remoteAccount());
        self::assertFalse($client->isSystemAccount());
    }

    /**
     * A greeting that carries an account, `connect_info: true` included, from a server before 2.12 that sends no INFO
     * after the PONG: the greeting is read before CONNECT (in plaintext before a TLS upgrade), so its account is not
     * taken, and the later topology INFO keeps null and false.
     */
    public function testAnAccountInTheGreetingIsNotTaken(): void
    {
        $client = $this->client(new FakeTransport([
            self::info(['version' => '2.11.17', 'connect_info' => true, 'remote_account' => 'X', 'acc_is_sys' => true]),
            self::PONG,
            self::info(['version' => '2.11.17', 'connect_urls' => ['n2.example:4222']]),
            self::PONG,
        ]));

        $client->connect()->await();
        self::assertNull($client->remoteAccount());
        self::assertFalse($client->isSystemAccount());

        $client->flush()->await();

        self::assertSame(['n2.example:4222'], $client->discoveredServers());
        self::assertNull($client->remoteAccount());
        self::assertFalse($client->isSystemAccount());
    }

    /**
     * A greeting that carries an account, then the INFO that answers CONNECT in the read after the PONG's: the account
     * is unknown when connect() resolves, and the answer's after flush().
     */
    public function testAnAccountInTheGreetingIsNotTakenAheadOfTheConnectInfo(): void
    {
        $client = $this->client(new FakeTransport([
            self::info(['remote_account' => 'X', 'acc_is_sys' => true]),
            self::PONG,
            self::connectInfo(['remote_account' => 'APP']),
            self::PONG,
        ]));

        $client->connect()->await();
        self::assertNull($client->remoteAccount());
        self::assertFalse($client->isSystemAccount());

        $client->flush()->await();

        self::assertSame('APP', $client->remoteAccount());
        self::assertFalse($client->isSystemAccount());
    }

    /** The client id and address follow each INFO: the greeting's, then a later INFO's other values. */
    public function testTheClientIdAndAddressFollowEachInfo(): void
    {
        $client = $this->client(new FakeTransport([
            self::info(['client_id' => 12, 'client_ip' => '192.0.2.10']),
            self::PONG,
            self::info(['client_id' => 13, 'client_ip' => '198.51.100.7']),
        ]));

        $client->connect()->await();
        self::assertSame(12, $client->clientId());
        self::assertSame('192.0.2.10', $client->clientIp());

        $client->processIncoming()->await();
        self::assertSame(13, $client->clientId());
        self::assertSame('198.51.100.7', $client->clientIp());
    }

    /**
     * @param (\Closure(ConnectionEvent): void)|null $listener
     */
    private function client(FakeTransport $transport, ?\Closure $listener = null): NatsClient
    {
        return $this->own(new NatsClient(
            new NatsOptions(
                servers: ['nats://n1.example:4222'],
                reconnectDelayMs: 1,
                reconnectJitterMs: 0,
                maxReconnectAttempts: 3,
                pingIntervalSeconds: 0,
                connectionListener: $listener,
            ),
            $transport,
        ));
    }

    /**
     * The INFO that answers CONNECT, as a 2.12+ server sends it after the first PONG.
     *
     * @param array<string, mixed> $account
     */
    private static function connectInfo(array $account): string
    {
        return self::info(['connect_info' => true] + $account);
    }

    /**
     * @param array<string, mixed> $fields
     */
    private static function info(array $fields = []): string
    {
        $info = $fields + ['server_id' => 'S1', 'server_name' => 'n1', 'version' => '2.12.15', 'max_payload' => 1048576, 'headers' => true];

        return 'INFO ' . json_encode($info, JSON_THROW_ON_ERROR) . "\r\n";
    }

    /**
     * @return array{?string, bool, ?int, ?string}
     */
    private static function fields(ServerInfo $info): array
    {
        return [$info->remoteAccount, $info->isSystemAccount, $info->clientId, $info->clientIp];
    }

    /**
     * @return array{?string, bool, ?int, ?string}
     */
    private static function clientFields(NatsClient $client): array
    {
        return [$client->remoteAccount(), $client->isSystemAccount(), $client->clientId(), $client->clientIp()];
    }
}
