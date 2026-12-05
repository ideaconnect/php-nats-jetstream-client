<?php

declare(strict_types=1);

namespace IDCT\NATS\Protocol;

/**
 * Parsed server INFO payload describing capabilities and limits.
 */
final class ServerInfo
{
    /**
     * Captures selected server capabilities from the INFO handshake payload.
     *
     * @param string $serverId Unique server identifier from INFO `server_id`.
     * @param string $serverName Human-readable server name from INFO `server_name`.
     * @param string $version Server version string from INFO `version`.
     * @param bool $jetStreamEnabled Whether INFO advertises JetStream support.
     * @param int $maxPayload Maximum accepted payload bytes (`max_payload`) for PUB/HPUB commands.
     * @param bool $headersSupported Whether server supports NATS headers (`headers` capability).
     * @param string|null $nonce Optional nonce challenge from INFO used for JWT/NKey signature auth.
     * @param bool $tlsRequired Whether the server requires a TLS upgrade (`tls_required`).
     * @param bool $tlsAvailable Whether the server offers an optional TLS upgrade (`tls_available`).
     * @param bool $lameDuckMode Whether the server has entered lame-duck mode (`ldm`); set in an async
     *                           INFO update when the server is shutting down gracefully.
     * @param list<string> $connectUrls Additional server endpoints advertised by the cluster
     *                                   (`connect_urls`) for client-side discovery/failover.
     * @param string|null $remoteAccount The account the connection is bound to (`remote_account`): `$G` on a server
     *                                   without accounts. nats-server 2.12+ sends it only in the INFO that answers
     *                                   CONNECT (`connect_info`), right after the first PONG; null when the INFO has
     *                                   none, or a value that is not a non-empty string.
     * @param bool $isSystemAccount Whether that account is the server's system account (`acc_is_sys`, sent with
     *                              `remote_account` and left out when false); false for anything but JSON `true`.
     * @param int|null $clientId The server's id of this connection (`client_id`), the `cid` that `connz`, `$SYS` events
     *                           and the server log name it by; null when missing or not a positive integer.
     * @param string|null $clientIp The connection's address as the server sees it (`client_ip`); null when missing or
     *                              not a non-empty string.
     */
    public function __construct(
        public readonly string $serverId,
        public readonly string $serverName,
        public readonly string $version,
        public readonly bool $jetStreamEnabled,
        public readonly int $maxPayload,
        public readonly bool $headersSupported,
        public readonly ?string $nonce = null,
        public readonly bool $tlsRequired = false,
        public readonly bool $tlsAvailable = false,
        public readonly bool $lameDuckMode = false,
        public readonly array $connectUrls = [],
        public readonly ?string $remoteAccount = null,
        public readonly bool $isSystemAccount = false,
        public readonly ?int $clientId = null,
        public readonly ?string $clientIp = null,
    ) {}

    /**
     * Creates a typed ServerInfo object from raw INFO JSON data.
     *
     * @param array<string,mixed> $payload
     */
    public static function fromInfoPayload(array $payload): self
    {
        $connectUrls = [];
        if (isset($payload['connect_urls']) && is_array($payload['connect_urls'])) {
            foreach ($payload['connect_urls'] as $url) {
                if (is_string($url) && $url !== '') {
                    $connectUrls[] = $url;
                }
            }
        }

        $remoteAccount = $payload['remote_account'] ?? null;
        $clientId = $payload['client_id'] ?? null;
        $clientIp = $payload['client_ip'] ?? null;

        return new self(
            serverId: (string) ($payload['server_id'] ?? ''),
            serverName: (string) ($payload['server_name'] ?? ''),
            version: (string) ($payload['version'] ?? ''),
            jetStreamEnabled: (bool) ($payload['jetstream'] ?? false),
            maxPayload: (int) ($payload['max_payload'] ?? 0),
            headersSupported: (bool) ($payload['headers'] ?? false),
            nonce: isset($payload['nonce']) ? (string) $payload['nonce'] : null,
            tlsRequired: (bool) ($payload['tls_required'] ?? false),
            tlsAvailable: (bool) ($payload['tls_available'] ?? false),
            lameDuckMode: (bool) ($payload['ldm'] ?? false),
            connectUrls: $connectUrls,
            remoteAccount: is_string($remoteAccount) && $remoteAccount !== '' ? $remoteAccount : null,
            isSystemAccount: ($payload['acc_is_sys'] ?? false) === true,
            clientId: is_int($clientId) && $clientId > 0 ? $clientId : null,
            clientIp: is_string($clientIp) && $clientIp !== '' ? $clientIp : null,
        );
    }

    /**
     * This INFO with the account of `$previous` ({@see $remoteAccount}, {@see $isSystemAccount}), or with none (null
     * and false) when `$previous` is null; every other field is this INFO's own. For an INFO that does not set the
     * account: only the INFO read after CONNECT that answers it (`connect_info: true`) does, so a later INFO of the
     * connection `$previous` describes (a cluster topology change, lame duck mode) leaves the account as it was, and
     * a new connection's greeting (null) starts it over at none, whatever the greeting carries. Always a new object.
     *
     * @internal For {@see \IDCT\NATS\Connection\NatsConnection}; not part of the supported API.
     */
    public function withAccountOf(?self $previous): self
    {
        return new self(
            serverId: $this->serverId,
            serverName: $this->serverName,
            version: $this->version,
            jetStreamEnabled: $this->jetStreamEnabled,
            maxPayload: $this->maxPayload,
            headersSupported: $this->headersSupported,
            nonce: $this->nonce,
            tlsRequired: $this->tlsRequired,
            tlsAvailable: $this->tlsAvailable,
            lameDuckMode: $this->lameDuckMode,
            connectUrls: $this->connectUrls,
            remoteAccount: $previous?->remoteAccount,
            isSystemAccount: $previous->isSystemAccount ?? false,
            clientId: $this->clientId,
            clientIp: $this->clientIp,
        );
    }
}
