<?php

declare(strict_types=1);

namespace IDCT\NATS\Tests\Integration;

use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;
use PHPUnit\Framework\TestCase;

/**
 * The account a connection is bound to and the connection's id and address (#343) against live servers. nats-server
 * 2.12+ sends the account in the INFO right after the first PONG, which `connect()` does not wait for, so every test
 * asserts after `flush()`: the account may arrive in the read after the PONG's.
 *
 * The main fixture (`nats`, 2.12; `nats-214` in the second `composer test:e2e` stage) has no accounts, so its clients
 * land in the global account `$G`. The `nats-accounts` fixture (`build/nats/accounts.conf`) has the accounts ORIGIN and
 * TARGET, one user each; its test skips when the fixture is not running.
 */
final class ConnectionAccountIntegrationTest extends TestCase
{
    use IntegrationTestBootstrap;

    /** @var list<NatsClient> */
    private array $clients = [];

    protected function tearDown(): void
    {
        foreach ($this->clients as $client) {
            try {
                $client->disconnect()->await();
            } catch (\Throwable) {
            }
        }
        $this->clients = [];
    }

    public function testAServerWithoutAccountsBindsTheConnectionToTheGlobalAccount(): void
    {
        $this->requireIntegrationEnabled();

        $client = $this->connect(new NatsOptions(servers: [$this->integrationServerUrl()]));

        self::assertSame('$G', $client->remoteAccount());
        self::assertFalse($client->isSystemAccount());
        self::assertGreaterThan(0, $client->clientId());
        self::assertNotNull($client->clientIp());
        self::assertNotSame('', $client->clientIp());
    }

    public function testEachUserOfTheAccountsFixtureSeesItsOwnAccount(): void
    {
        $this->requireIntegrationEnabled();

        $url = $this->integrationAccountsServerUrl();
        // Probe the port without a client first: a NatsClient retries a refused first connect (maxReconnectAttempts,
        // with backoff), which would hold the test for minutes.
        $host = (string) (parse_url($url, PHP_URL_HOST) ?? '127.0.0.1');
        $port = (int) (parse_url($url, PHP_URL_PORT) ?? 4222);
        $probe = @stream_socket_client('tcp://' . $host . ':' . $port, $errorCode, $errorMessage, 2.0);
        if ($probe === false) {
            self::markTestSkipped('The nats-accounts fixture is not running at ' . $url . ' (' . $errorMessage . ').');
        }
        fclose($probe);

        $origin = $this->connect(new NatsOptions(servers: [$url], username: 'origin-user', password: 'origin-pass'));
        $target = $this->connect(new NatsOptions(servers: [$url], username: 'target-user', password: 'target-pass'));

        self::assertSame('ORIGIN', $origin->remoteAccount());
        self::assertFalse($origin->isSystemAccount());
        self::assertSame('TARGET', $target->remoteAccount());
        self::assertFalse($target->isSystemAccount());
        self::assertNotSame($origin->clientId(), $target->clientId());
    }

    private function connect(NatsOptions $options): NatsClient
    {
        $client = new NatsClient($options);
        $this->clients[] = $client;
        $client->connect()->await();
        $client->flush()->await();

        return $client;
    }
}
