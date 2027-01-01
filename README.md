# IDCT PHP NATS JetStream Client

[![codecov](https://codecov.io/gh/ideaconnect/php-nats-jetstream-client/graph/badge.svg?token=A816f4EXon)](https://codecov.io/gh/ideaconnect/php-nats-jetstream-client)
[![CI](https://github.com/ideaconnect/php-nats-jetstream-client/actions/workflows/ci.yml/badge.svg)](https://github.com/ideaconnect/php-nats-jetstream-client/actions/workflows/ci.yml)
[![Made in the EU](https://raw.githubusercontent.com/ideaconnect/made-in-the-eu/main/software-badge/made-in-the-eu.svg)](https://github.com/ideaconnect/made-in-the-eu)

Async-first NATS and JetStream client for PHP 8.2+ with support for core NATS messaging, JetStream, KeyValue, ObjectStore, and NATS microservices.

The library is built around Amp and provides a typed, high-level API for connection management, publish/subscribe, request/reply, reconnect handling, authentication flows, and JetStream resource management without falling back to blocking I/O.

It is intended for real application use, including service-to-service messaging, event processing, JetStream-backed persistence patterns, and NATS-based microservice discovery.

## Installation

Install from Packagist:

```bash
composer require idct/php-nats-jetstream-client
```

Package name: `idct/php-nats-jetstream-client`

Source repository: https://github.com/ideaconnect/php-nats-jetstream-client

## Index

- [Installation](#installation)
- [Features](#features)
- [NATS Server Version Requirements](#nats-server-version-requirements)
- [PHP Support Policy](#php-support-policy)
- [Usage](#usage)
- [Authentication Options](#authentication-options)
- [WebSocket Transport](#websocket-transport)
- [Connect and Publish/Subscribe](#connect-and-publishsubscribe)
- [Request/Reply](#requestreply)
- [Request Many (Scatter-Gather)](#request-many-scatter-gather)
- [Connection Statistics and RTT](#connection-statistics-and-rtt)
- [Headers and Server Info](#headers-and-server-info)
- [JetStream Stream and Durable Consumer](#jetstream-stream-and-durable-consumer)
- [JetStream Stream Update and Consumer Info](#jetstream-stream-update-and-consumer-info)
- [JetStream Pull Consumer (Fetch + ACK)](#jetstream-pull-consumer-fetch--ack)
- [JetStream Message Metadata](#jetstream-message-metadata)
- [JetStream Pull Consumer (NAK, Delayed NAK, TERM, In-Progress)](#jetstream-pull-consumer-nak-delayed-nak-term-in-progress)
- [Queue Group Subscribe](#queue-group-subscribe)
- [Polling Subscribe (SubscriptionQueue)](#polling-subscribe-subscriptionqueue)
- [JetStream Push Consumer (Durable)](#jetstream-push-consumer-durable)
- [JetStream Ephemeral Consumers](#jetstream-ephemeral-consumers)
- [Scheduled Publish Example (`@at`)](#scheduled-publish-example-at)
- [Distributed Counter](#distributed-counter)
- [KeyValue Bucket](#keyvalue-bucket)
- [Object Store Bucket](#object-store-bucket)
- [Object Store Streaming to Callback](#object-store-streaming-to-callback)
- [Object Store Streaming Upload](#object-store-streaming-upload)
- [Object Store Fast-ingest Uploads](#object-store-fast-ingest-uploads)
- [Services Framework](#services-framework)
- [Services: SCHEMA Discovery](#services-schema-discovery)
- [Graceful Drain](#graceful-drain)
- [Ordered Consumer](#ordered-consumer)
- [Consumer Pause/Resume](#consumer-pauseresume)
- [Consumer Reset](#consumer-reset)
- [Fetch Batch](#fetch-batch)
- [Stream Purge and List](#stream-purge-and-list)
- [Consumer List](#consumer-list)
- [Stream Message Get](#stream-message-get)
- [JetStream Direct Get](#jetstream-direct-get)
- [Atomic Batch Publish](#atomic-batch-publish)
- [Fast-ingest Batch Publish](#fast-ingest-batch-publish)
- [Credentials File Authentication](#credentials-file-authentication)
- [Typed Stream Configuration](#typed-stream-configuration)
- [Pull Consumer Batching/Iteration](#pull-consumer-batchingiteration)
- [Pull Consumer Priority Groups](#pull-consumer-priority-groups)
- [Stream Mirroring and Sourcing](#stream-mirroring-and-sourcing)
- [Republish and Subject Transform](#republish-and-subject-transform)
- [JetStream Domains and API Prefixes (Leaf Nodes, Account Imports)](#jetstream-domains-and-api-prefixes-leaf-nodes-account-imports)
- [Compatibility Mapping](#compatibility-mapping)
- [Behavior Notes](#behavior-notes)
  - [`processIncoming()`](#processincoming)
  - [Heartbeat and Request Timeouts](#heartbeat-and-request-timeouts)
  - [Reconnect Behavior](#reconnect-behavior)
  - [Slow Consumers](#slow-consumers)
  - [Handler Failures](#handler-failures)
  - [Ordered Consumer Gap Recovery](#ordered-consumer-gap-recovery)
- [Production Notes and Limitations](#production-notes-and-limitations)
- [Configuration Option Mapping](#configuration-option-mapping)
- [Performance Benchmark Recipe](#performance-benchmark-recipe)
- [Testing](#testing)
- [Contributing and contributors](#contributing-and-contributors)
- [Current Test Baseline](#current-test-baseline)
- [License](#license)

## Features

Current functionality includes:

- Core NATS connect/disconnect with graceful drain
- Publish and subscribe
- Request/reply with timeout and cancellation
- Reconnect with exponential backoff, server rotation, validated subscription replay, and async INFO updates
- Ping/pong heartbeat with `maxPingsOut` detection
- `max_payload` enforcement and `no_responders` negotiation
- Subject validation against NATS naming rules
- JetStream account info
- JetStream stream CRUD (create, update, get, delete, purge, list)
- JetStream consumer CRUD (durable + ephemeral, pull + push, list)
- JetStream pull consumers (fetch next, fetch batch, ACK/NAK/TERM/WPI, delayed NAK)
- JetStream push consumers with heartbeat/flow-control handling
- JetStream ordered consumers with automatic sequence tracking and gap recovery
- JetStream consumer pause/resume
- JetStream consumer delivery state reset (`resetConsumer()`, ADR-60, NATS 2.14+), and consumes that carry on when another client resets their consumer
- JetStream publish ACK
- JetStream stream message get by sequence - both the regular `STREAM.MSG.GET` request and the Direct Get API (`directGetStreamMessage()` / `directGetLastMessageForSubject()`) - and by subject over `STREAM.MSG.GET` (`getLastMessageForSubject()`, and `getNextMessageForSubject()` to walk a subject by sequence)
- JetStream atomic (all-or-nothing) batch publish (`batch()` -> `BatchPublisher`, ADR-50; requires `allow_atomic`, NATS 2.12+)
- JetStream fast-ingest batch publish (`fastPublisher()` -> `FastPublisher`, ADR-50; opt-in, flow-controlled and non-atomic; requires `allow_batched`, NATS 2.14+)
- Scheduled publish (`@at` support)
- Distributed counter CRDT (atomic `incrementCounter()` / `counterValue()`, arbitrary-precision values)
- KeyValue API (bucket lifecycle with history/TTL/storage options, put/get/update/delete/purge, watch, getAll/status)
- ObjectStore API (bucket lifecycle, put/get/delete/list/watch, chunked uploads, streaming upload via `putStream()`, opt-in fast-ingest uploads via `putFast()` / `putStreamFast()` on NATS 2.14+, SHA-256 digest verification)
- Connection `flush()` (PING/PONG round-trip) to confirm the server has processed prior writes
- Request-many scatter-gather (`requestMany()`: collect multiple replies bounded by max-count / stall / timeout)
- Connection traffic statistics (`statistics()` -> `ConnectionStats`) and round-trip-time measurement (`rtt()`)
- Microservices framework (service registration, PING/INFO/STATS/SCHEMA discovery, grouped endpoints)
- Server authorization methods: token, username/password, JWT + nonce signer, built-in NKey seed signer, credentials file parser
- Standalone NKey authentication (Ed25519 challenge signing without JWT)
- `no_echo` CONNECT option
- `tlsHandshakeFirst` TLS option
- Typed JetStream configuration enums (RetentionPolicy, StorageBackend, DiscardPolicy, DeliverPolicy, AckPolicy, ReplayPolicy)
- Max frame size limit in protocol parser (DoS protection)
- Queue-based polling subscribe API (`SubscriptionQueue` with `fetch()`, `next()`, `fetchAll()`)
- Bounded per-subscription buffers with slow-consumer policies (`DropOldest`, `DropNewest`, `Error`) - see [Slow Consumers](#slow-consumers)
- Pull-consumer batching/iteration chain API (`PullConsumerIterator` with `setBatching()`, `setIterations()`, `handle()`)
- Stream mirroring and sourcing configuration helpers (`StreamSource`)
- Republish and subject transform configuration helpers (`Republish`, `SubjectTransform`)
- JetStream domains and API prefixes (`jetStream(domain: 'hub')`, `jetStream(apiPrefix: '...')`): the JetStream of a hub through a leaf node, or of another account through an import - see [JetStream Domains and API Prefixes](#jetstream-domains-and-api-prefixes-leaf-nodes-account-imports)

Scheduling note: scheduled messages use the NATS scheduler headers (ADR-51) and accept `@at`, `@every`, 6-field cron, and the predefined aliases (`@daily`, `@hourly`, ...). Build expressions with `IDCT\NATS\JetStream\Schedule::at(...)`, `Schedule::atTimestamp(...)`, `Schedule::every(...)`, `Schedule::cron(...)`, or `Schedule::predefined(...)`. The target stream must be created with `allow_msg_schedules` (NATS 2.12+). NATS 2.12 runs only one-off `@at` schedules (with an optional TTL); `@every`, cron, the aliases and the `source`, `timeZone` and `rollup` arguments of `publishScheduled()` need NATS 2.14+ on the servers that hold the stream. `publishScheduled()` sends every schedule whatever version the connected server reports, and the server that stores it decides (see [NATS Server Version Requirements](#nats-server-version-requirements)).

## NATS Server Version Requirements

Core NATS (publish/subscribe, request/reply, headers, services) works against any server. JetStream
consumer management requires NATS 2.9+: all consumer helpers use the named `CONSUMER.CREATE` API
introduced in 2.9, with no fallback to the legacy `DURABLE.CREATE` form. Some features depend on
even newer NATS server versions; the table below lists the minimum version per feature, as guidance.

The client does not decide what a request may do from the server version ([ADR-44](https://github.com/nats-io/nats-architecture-and-design/blob/main/adr/ADR-44.md),
revision 4). The `version` in the INFO handshake is the release of the server the client is
connected to, while a JetStream request is answered by the meta leader or by the server that hosts
the stream, which may run another release: in a cluster during a rolling upgrade, or behind a
leafnode. So no call is refused, changed or sent elsewhere because of that version: every request
goes out, and the server's answer decides. (Up to 2.36.7 the client refused some calls before sending
them when INFO reported an older version; the CHANGELOG lists what an older server answers now.) How
a server without a feature shows up depends on the feature:

- **Version-gated stream/consumer config fields** (the `Server config` column below, for example
  creating a stream with `allow_msg_ttl` or `allow_msg_counter`): a server older than the field does
  not reject it by default. nats-server rejects unknown fields only in strict mode, which 2.10 does
  not have, 2.11 has only with `jetstream { strict: true }`, and 2.12 turns on by default. A default
  2.10 or 2.11 server drops the field and creates the stream without the feature, so the data path
  would then misbehave silently (a `publish(..., ttl:)` message that never expires, a counter subject
  full of plain messages, a schedule that never fires). The stream calls (`createStream()`,
  `addStream()`, `updateStream()`, `createOrUpdateStream()`) and the consumer create calls therefore
  check the server's reply, for every such field set to anything but its default (`false`, `0`,
  `'none'`, `[]`, `'default'` for `persist_mode` and a missing field ask for nothing; a negative
  `subject_delete_marker_ttl` is invalid, not off, and does ask). When the reply does not confirm a
  requested field, the call throws
  an `IDCT\NATS\Exception\UnsupportedFeatureException` (a subclass of `JetStreamException`) naming the
  field. The request was sent by then, and the message says only what the reply shows. A returned
  config without the field means the stream or consumer exists without it (`... stream "X" exists
  without it ...`). That does not make it new: a create returns an existing stream or consumer whose
  config matches the request, and the dropped field can make it match, so it may hold messages from
  before the call. A reply without a config confirms nothing (`... the state of stream "X" is unknown
  ...`). Either way, inspect it (`getStream()`, `getConsumer()`) before you change or delete it, and do
  not delete it as a rollback. `pause_until` also fails on any release when the call updates an existing
  consumer that has no pause, because a create-or-update never changes a consumer's pause (see
  [Consumer Pause/Resume](#consumer-pauseresume)). On 2.12+, `persist_mode: async` needs a file-storage
  stream with one replica and without `allow_atomic`, and no update can change a stream's persist mode,
  not even one that leaves the field out of an async stream's config; the server refuses those with
  `err_code` 10052, raised as a plain `JetStreamException`.

  A strict server's own `unknown field "X"` rejection is mapped to the same exception (nothing was set
  up then). Each carries the feature name, the required version, and the version the connected server
  reported in INFO, for information only: it may not be the server that answered.

  A 2.9 server does not know `filter_subjects` at all and ignores it, with two outcomes. A consumer
  create that sets it together with `deliver_policy: last_per_subject` (as
  `keys()` and a `watch()` whose `KeyWatchOptions` replays the current values do, see
  [Listing and watching some of the keys](#listing-and-watching-some-of-the-keys)) is refused by the
  server itself, before the reply check can run, with its own 400/`err_code` 10094
  (`consumer delivery policy is deliver last per subject, but optional filter subject is not set`). That
  refusal is mapped to the same `UnsupportedFeatureException` as well: nothing was set up, and the
  exception keeps the server's `code` and `err_code`. With any other deliver policy (`all`, `last`,
  `new`, `by_start_sequence`, `by_start_time`), as a `watch()` without `KeyWatchOptions` or with
  `includeHistory`, `updatesOnly` or `resumeFromRevision` asks for, the server creates the consumer
  without the filter, and the reply check above throws: that consumer exists, so inspect it before you
  change or delete it.
- **Atomic batch publish**: a server without atomic batches (before 2.12) acknowledges the batch start
  as a plain publish; `commit()` detects that reply shape and throws an `UnsupportedFeatureException`
  (`... treated the batch as plain publishes ...`) instead of storing the rest of the batch
  message-by-message. The start message is stored by then.
- **Recurring schedules and the newer scheduler headers**: a 2.12 server answers an `@every`, cron or
  alias schedule with its own 400 (`message schedules pattern is invalid`, err_code 10189), raised as
  a `JetStreamException`, and stores an `@at` schedule while ignoring `source` and `rollup` without an
  error: use those two only once the servers that hold the stream run 2.14+. (A `timeZone` is only
  accepted with a cron schedule.)
- **Batched Direct Get** (`directGetBatch()`, `directGetLastForSubjects()`): a server without it
  (before 2.11) answers a `multi_last` request with `408 Empty Request`, and any other batch request
  with a single message without the `Nats-Num-Pending` header (ADR-31). Either fails the call at once
  with an `UnsupportedFeatureException` for the feature `direct_get_batch`. KV `getAll()` and Object
  Store `list()` always try the batched request first, and fall back to one Direct Get per key or
  object on that exception, as they do on a stream without `allow_direct`.
- **Consumer pause** (`pauseConsumer()`, `resumeConsumer()`): a server before 2.11 does not answer
  `$JS.API.CONSUMER.PAUSE` at all. The request is sent whatever version INFO reports, so on such a
  server the call waits out the request timeout and fails with a `TimeoutException`. See
  [Consumer Pause/Resume](#consumer-pauseresume) for `pause_until` and the create-or-update rule.
- **Consumer reset** (`resetConsumer()`): a server before 2.14 does not answer
  `$JS.API.CONSUMER.RESET` at all. The request is sent whatever version INFO reports, so on such a
  server the call waits out the request timeout and fails with a `TimeoutException`, as it does on 2.14
  for a consumer that does not exist. (2.33.0 to 2.36.7 refused the reset before sending when INFO
  reported a version before 2.14.)
- **Other data-path calls** (for example `publish(..., ttl:)`) against a server or stream without the
  feature surface a plain `JetStreamException` built from the server's error response - or the server
  may silently ignore an unknown header - so consult the table before relying on them against older
  servers.
- **Checking a level**: where an ADR asks a client to check that the servers support a feature
  (ADR-8 and ADR-48 for limit markers), the check uses the JetStream API level that `$JS.API.INFO`
  reports, which the meta leader answers: `$js->accountInfo()->await()->apiLevel` (`null` before
  2.11; for example 1 on 2.11.17, 3 on 2.12.15 and 4 on 2.14.10).

| Feature | API | Min NATS | Server config / header |
| --- | --- | --- | --- |
| Named consumer create (all consumer helpers) | `createConsumer()`, `createEphemeralConsumer()`, ordered/push/pull subscribe helpers | 2.9 | n/a |
| Multi-subject consumer filters | `createConsumer(..., ['filter_subjects' => [...]])` | 2.10 | `filter_subjects` |
| KV keys and watch on several key patterns | `KeyValueBucket::keys(filter: [...])`, `listKeys(filter: [...])`, `watch($handler, [...])` | 2.10 | `filter_subjects` (one pattern is a `filter_subject`, 2.9) |
| Per-message / KV TTL | `publish(..., ttl:)`, `KeyValueBucket::put(..., ttl:)`, `delete/purge(..., tombstoneTtl:)` | 2.11 | `allow_msg_ttl`, `Nats-TTL` |
| Subject delete markers | KV/Object Store `watch()`/`get()` (handled automatically), `KeyValueBucket::create(['limit_marker_ttl' => ...])`, `updateBucket(['limit_marker_ttl' => ...])` | 2.11 | `subject_delete_marker_ttl`, `Nats-Marker-Reason` |
| Pull priority groups | `fetchBatch(..., $pull)`, `PullConsumerIterator::setGroup/setPriority/...`, `unpinConsumer()` | 2.11 (`prioritized` 2.12) | `priority_groups`/`priority_policy`, `Nats-Pin-Id` |
| Batched / multi Direct Get | `directGetBatch()`, `directGetLastForSubjects()` | 2.11 | `allow_direct` |
| Consumer pause | `pauseConsumer()`, `resumeConsumer()`, `createConsumer(..., ['pause_until' => ...])` | 2.11 | `pause_until`, `$JS.API.CONSUMER.PAUSE` |
| Scheduled publishing, one-off `@at` | `publishScheduled()` (with `scheduleTtl`), `Schedule::at/atTimestamp` | 2.12 | `allow_msg_schedules`, `Nats-Schedule`, `Nats-Schedule-Target`, `Nats-Schedule-TTL` |
| Scheduled publishing, recurring (`@every`/cron/aliases), `timeZone`, `source`, `rollup` | `publishScheduled()`, `Schedule::every/cron/predefined` | 2.14 | `allow_msg_schedules`, `Nats-Schedule-Time-Zone`, `Nats-Schedule-Source`, `Nats-Schedule-Rollup` |
| Atomic batch publish | `batch()` -> `BatchPublisher` | 2.12 | `allow_atomic`, `Nats-Batch-*` |
| Fast-ingest batch publish | `fastPublisher()` -> `FastPublisher` | 2.14 | `allow_batched`, reply subject `<inbox>.<flow>.<gap>.<seq>.<op>.$FI` |
| Object Store fast-ingest uploads | `putFast()`, `putStreamFast()`, `enableFastIngest()`, `ObjectStoreConfig::$allowBatched`, `updateBucket(new ObjectStoreConfig(allowBatched: true))` | 2.14 | `allow_batched` on the bucket's stream; see [Object Store Fast-ingest Uploads](#object-store-fast-ingest-uploads) |
| Consumer delivery state reset (ADR-60) | `resetConsumer()` | 2.14 | `$JS.API.CONSUMER.RESET` |
| Durable stream sourcing/mirroring through a named consumer (ADR-60) | `AckPolicy::FlowControl`, `StreamSource::consumer()` | 2.14 | `ack_policy: flow_control`, `consumer` of a source or mirror; sent as is, see [Durable sourcing](#durable-sourcing-nats-214) |
| Distributed counter CRDT | `incrementCounter()`, `counterValue()` | 2.12 | `allow_msg_counter`, `Nats-Incr` |
| Asynchronous stream persistence | `createStream(..., ['persist_mode' => 'async'])` | 2.12 | `persist_mode` |
| Publish de-duplication | `publish(..., msgId:)` | 2.2 | `Nats-Msg-Id` |

```php
use IDCT\NATS\Exception\UnsupportedFeatureException;

try {
    $js->batch()->add('orders.created', $payload)->add('orders.created', $payload2)->commit()->await();
} catch (UnsupportedFeatureException $e) {
    // e.g. "Atomic batch publish requires NATS server 2.12+, and the server treated the batch as plain
    // publishes (connected server reports 2.11.17)"
    echo "{$e->feature} needs NATS {$e->requiredVersion}; connected server reports {$e->serverVersion}\n";
}

try {
    $js->createStream('EVENTS', ['events.>'], ['allow_msg_ttl' => true])->await();
} catch (UnsupportedFeatureException $e) {
    // e.g. 'The "allow_msg_ttl" feature requires NATS server 2.11+, and the server (connected server reports
    // 2.10.29) ignored the field: stream "EVENTS" exists without it (it may have existed before this request:
    // inspect it before changing or deleting it)'
}
```

You can also query the requirement programmatically: `IDCT\NATS\JetStream\FeatureSupport::requiredVersion('allow_atomic')` returns `"2.12"`, and `requiredVersion('schedule_every')` returns `"2.14"` (likewise `schedule_cron`, `schedule_source`, `schedule_time_zone` and `schedule_rollup`), and the API features answer too: `requiredVersion('direct_get_batch')` is `"2.11"` (the version its `UnsupportedFeatureException` names), `requiredVersion('consumer_pause')` is `"2.11"` and `requiredVersion('consumer_reset')` is `"2.14"`. `FeatureSupport::requestedFields($config)` lists the version-gated fields a stream or consumer config asks for (config fields only: the `schedule_*` scheduler features and the API features are never among them). `FeatureSupport::serverIsOlderThan()` and `JetStreamContext::supportsBatchedDirectGet()` compare the connected server's INFO version and are deprecated by ADR-44: the library no longer calls them, and they will be removed in the next major release. To check what the servers support, read `accountInfo()->apiLevel` (above).

## PHP Support Policy

This library follows [PHP's official release schedule](https://www.php.net/supported-versions.php). The minimum required PHP version tracks the releases that still receive official support (active or security), and a version is dropped once it reaches end-of-life - we neither require a PHP version before it is broadly available nor keep supporting one after upstream stops patching it.

- **Current minimum: PHP 8.2.** CI runs the full test suite on every still-supported minor - currently **8.2, 8.3, 8.4, and 8.5**.
- **PHP 8.2 reaches end-of-life on 2026-12-31.** Support for PHP 8.2 will therefore be **dropped by the end of 2026**, after which the minimum becomes **PHP 8.3**. Applications that must stay on PHP 8.2 should pin to the last release made before that change.
- Mutation testing (Infection) requires PHP 8.3+ and so runs only on 8.3+ in CI, but it is a development-only tool - it does **not** affect the runtime requirement, and the library installs and runs on PHP 8.2.

## 🚀 This project looks for funding. Love my work? Support it! 💖

* ☕ **Buy me a coffee**: https://buymeacoffee.com/idct

* 💝 **Sponsor**: https://github.com/sponsors/ideaconnect

## Usage

> Every example below also ships as a runnable, self-contained script under [`examples/`](examples/) (one file per example, verified against dockerized NATS via [`scripts/run-examples.sh`](scripts/run-examples.sh)). See [examples/README.md](examples/README.md).

### Authentication Options

> 📄 **Runnable examples:** [`examples/auth-token.php`](examples/auth-token.php), [`examples/auth-userpass.php`](examples/auth-userpass.php), [`examples/auth-jwt-nkey.php`](examples/auth-jwt-nkey.php), [`examples/auth-standalone-nkey.php`](examples/auth-standalone-nkey.php), [`examples/auth-tls.php`](examples/auth-tls.php)

_Verified by: [NkeySeedSignerTest](tests/Unit/NkeySeedSignerTest.php), [NatsConnectionTest::testConnectIncludesJwtSignatureFromInfoNonce](tests/Unit/NatsConnectionTest.php); [NatsClientIntegrationTest](tests/Integration/NatsClientIntegrationTest.php) (`testTokenAuthSuccessAndFailure`, `testUserPasswordAuthSuccessAndFailure`, `testJwtNonceAuthenticationFlow`, `testStandaloneNkeyAuthenticationFlow`, `testTlsHandshakeFirstConnection`); [features/auth/](features/auth/)._

```php
<?php

declare(strict_types=1);

use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;
use IDCT\NATS\Auth\NkeySeedSigner;

// Token auth.
$tokenClient = new NatsClient(new NatsOptions(
	servers: ['nats://127.0.0.1:4222'],
	token: 's3cr3t-token',
));

// Username/password.
$passwordClient = new NatsClient(new NatsOptions(
	servers: ['nats://127.0.0.1:4222'],
	username: 'alice',
	password: 's3cr3t',
));

$signer = new NkeySeedSigner('SU...USER NKEY SEED...');

$jwtClient = new NatsClient(new NatsOptions(
	servers: ['nats://127.0.0.1:4222'],
	jwt: 'your-jwt-token',
	nkey: $signer->publicKey(),
	nonceSigner: $signer,
));

// Standalone NKey (Ed25519 challenge signing, no JWT): set nkey + nonceSigner and omit jwt.
$nkeyClient = new NatsClient(new NatsOptions(
	servers: ['nats://127.0.0.1:4222'],
	nkey: $signer->publicKey(),
	nonceSigner: $signer,
));

// TLS with CA and client cert/key.
$tlsClient = new NatsClient(new NatsOptions(
	servers: ['tls://127.0.0.1:4222'],
	tlsRequired: true,
	tlsCaFile: '/path/to/ca.pem',
	tlsCertFile: '/path/to/client-cert.pem',
	tlsKeyFile: '/path/to/client-key.pem',
));
```

`NkeySeedSigner` derives the public NKey from an encoded seed and emits the base64url Ed25519 nonce signature expected by NATS servers.

`NkeySeedSigner` requires the PHP sodium extension because NATS NKey authentication uses Ed25519 challenge signing.

### WebSocket Transport

> 📄 **Runnable example:** [`examples/websocket-transport.php`](examples/websocket-transport.php)

By default `NatsClient` uses the TCP transport (`AmpSocketTransport`). To connect over WebSocket - e.g. through a NATS gateway that only exposes `ws://` / `wss://` - construct a `WebSocketTransport` and inject it. The `ws://` / `wss://` endpoint goes in `servers`; `wss://` negotiates TLS during connect (using the same `tls*` options), and the optional `webSocketHeaders` / `webSocketCompression` options apply to the upgrade handshake.

```php
<?php

declare(strict_types=1);

use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;
use IDCT\NATS\Transport\WebSocketTransport;

$options = new NatsOptions(
    servers: ['ws://127.0.0.1:8080'],                    // or 'wss://...' for TLS
    webSocketCompression: true,                          // negotiate permessage-deflate (requires ext-zlib)
    webSocketHeaders: ['Authorization' => 'Bearer ...'], // extra headers on the upgrade request
);

$client = new NatsClient($options, new WebSocketTransport($options));
$client->connect()->await();
```

`ws://` / `wss://` URLs are only handled by `WebSocketTransport`; passing such a URL to the default TCP transport will not work. `wss://` requires `ext-openssl`, and `webSocketCompression` requires `ext-zlib`.

The transport enforces RFC 6455 and RFC 7692 strictly. A masked server-to-client frame, a fragmented or oversized control frame, `RSV1` without negotiated compression, a handshake that omits the `Upgrade` headers, and an extension response the client never offered all fail the connection instead of being tolerated. When compression is negotiated the server must echo `server_no_context_takeover`, because this codec inflates each message independently.

If you use the low-level `WebSocketFrameCodec` directly, note two contract changes in this release: `decode()` no longer throws on a strictness violation. It returns the frames it parsed before the violation and reports the violation through a new by-reference `$terminal` parameter, so no already-decoded data is discarded. It also rejects masked frames by default, since RFC 6455 forbids the server masking; pass `allowMasked: true` to decode client-written frames. `WebSocketFrameCodec::unmask()` is deprecated: use `decode(..., allowMasked: true)` instead.

_Verified by: [WebSocketTransportTest](tests/Unit/WebSocketTransportTest.php), [WebSocketFrameCodecTest](tests/Unit/WebSocketFrameCodecTest.php); live: [ClientParityIntegrationTest](tests/Integration/ClientParityIntegrationTest.php) (`testWebSocketTransportCarriesPubSubAndJetStream`, `testWebSocketCompressionAndCustomHeaders`)._

### Connect and Publish/Subscribe

> 📄 **Runnable example:** [`examples/publish-subscribe.php`](examples/publish-subscribe.php)

_Verified by: [NatsClientTest::testClientSubscribeAndProcessIncoming](tests/Unit/NatsClientTest.php); [NatsClientIntegrationTest::testFlushRoundTripConfirmsServerProcessing](tests/Integration/NatsClientIntegrationTest.php) (`flush()` round-trip); [features/core/connection.feature](features/core/connection.feature)._

```php
<?php

declare(strict_types=1);

use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;
use IDCT\NATS\Core\NatsMessage;

$client = new NatsClient(new NatsOptions(servers: ['nats://127.0.0.1:4222']));
$client->connect()->await();

$sid = $client->subscribe('orders.created', static function (NatsMessage $message): void {
	// Handle delivery.
	echo $message->payload . PHP_EOL;
})->await();

$client->publish('orders.created', '{"id":123}')->await();
$client->processIncoming()->await();

$client->unsubscribe($sid)->await();
$client->disconnect()->await();
```

### Request/Reply

> 📄 **Runnable example:** [`examples/request-reply.php`](examples/request-reply.php)

_Verified by: [NatsClientTest::testClientRequestReturnsReply](tests/Unit/NatsClientTest.php), [NatsConnectionTest::testRequestReturnsFirstReplyMessage](tests/Unit/NatsConnectionTest.php); [features/core/request_reply.feature](features/core/request_reply.feature)._

```php
<?php

declare(strict_types=1);

use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;

$client = new NatsClient(new NatsOptions());
$client->connect()->await();

$reply = $client->request('svc.echo', '{"hello":"world"}', 2000)->await();
echo $reply->payload . PHP_EOL;

$client->disconnect()->await();
```

`request()`, `requestWithHeaders()` and `requestMany()` share one reply-inbox subscription per connection, `_INBOX.<inbox>.*`, which the first request subscribes. The write that subscribes it carries a PING, and the PONG tells the client that the server took the subscription. When the server rejects it, request/reply fails fast instead of every request waiting out its timeout:

- for permissions (the account may not subscribe to `_INBOX.>`), every request fails with a `ConnectionException` that names the permission needed, until the connection closes for good and a new `connect()` tries again. A request already waiting on the inbox fails as soon as the `-ERR` is read, whichever fiber's read meets it - its own, an application `processIncoming()` loop's, the heartbeat's - its wait ended, on the socket or for the read slot another operation's read holds (#180); an error listener that answers the violation with `disconnect()` ends such a request with `Connection is not open` instead;
- for the connection's subscription limit (`maximum subscriptions exceeded`, an `-ERR` that names no subject), the requests waiting on the inbox fail as soon as the `-ERR` is read, whichever fiber's read meets it, their waits ended, on the socket or for the read slot (#180): a request already sent whose own read meets the `-ERR` fails with the server's error, any other with `request/reply failed: the server may have rejected the shared reply-inbox subscription ...`, both a `SubscriptionLimitException` (#242), and a `requestMany()` that has collected replies returns them. The next request subscribes the inbox again and waits until the server has taken the new subscription before it is sent, so while the limit holds requests fail without reaching the responder, and once a slot is free they work again, with no reconnect. Each of those requests costs a round trip (an UNSUB, a SUB and a PING out, an `-ERR` and a PONG back) and nothing throttles them, so a caller that retries should pause between attempts. That UNSUB releases the dropped inbox on the connection it was dropped on, in case the `-ERR` was another subscription's and the server still holds it (a drain releases it too); a reconnect forgets it, since the new server never held that subscription, and a replayed inbox the new server rejects is released once, by the replay (#193). Requests issued before the server has answered the first subscription after a connect, or while a reconnect's replay of the inbox is unconfirmed, are sent at once, as before, so they reach the responder even when the inbox is rejected.

A reconnect whose replay of the inbox is rejected is handled the same way, and an inbox the server has taken stays in place when another subscription is rejected. Another subscription's `-ERR` that arrives while the inbox's SUB is still on its way, or before its PONG, drops an inbox the server takes after all; the next request's write unsubscribes it, so the slot is not lost. A `drain()` keeps the inbox subscribed while it delivers, for the requests your handlers make then, and unsubscribes it once its delivery phase is over (#213, see [Graceful Drain](#graceful-drain)): a request whose set-up the drain overtakes, while the inbox's SUB is on its way or while the request waits for the server to take it, is sent once its set-up is over and gets its reply, and one whose set-up is still under way when that phase ends fails with `Connection is not open`, without being sent.

The inbox is `<inboxPrefix>.<inbox>.*`, where `<inboxPrefix>` is `NatsOptions::inboxPrefix` (default `_INBOX`), and every inbox JetStream subscribes to starts with the same prefix (#283): `<inboxPrefix>.JS.FETCH.<id>` for `fetchBatch()` and `fetchNext()`, `<inboxPrefix>.JS.PULL.<id>.*` for `pullConsumer()->handle()`, `<inboxPrefix>.JS.DGET.<id>` for `directGetBatch()` and `directGetLastForSubjects()`, `<inboxPrefix>.JS.PUSH.<id>` for a push subscription without a `deliverSubject`, `<inboxPrefix>.JS.ORD.<id>` for an ordered consumer and the `watch()` of KeyValue and Object Store, `<inboxPrefix>.KV.KEYS.<id>` for `keys()` and `purgeDeletes()` and `<inboxPrefix>.KV.HIST.<id>` for `history()`. The fast-ingest publisher's control inbox, `<inboxPrefix>.<batch id>.>` ([Fast-ingest Batch Publish](#fast-ingest-batch-publish)), followed the prefix already. A user who may subscribe only under its own prefix therefore needs subscribe permission on `<inboxPrefix>.>`: `permissions: { subscribe: { allow: ["acc.>"] } }` for a client with `inboxPrefix: 'acc'`. `<inboxPrefix>.*.*` is not enough: it covers the request inbox, three tokens, but not the JetStream inboxes, which have four (`acc.JS.FETCH.<id>`) or five (`acc.JS.PULL.<id>.*`), and the server refuses their subscriptions (measured for #283 on nats-server 2.12.15 and 2.15.3). Under such a grant `request()` works, `fetchBatch()`, `directGetBatch()` and `pullConsumer()->handle()` throw at once, naming the subject, `keys()`, `purgeDeletes()` and `history()` throw once their progress timeout is over, and a `watch()` or a push subscription receives nothing, the violation reaching the error listener only. _Verified by: [JetStreamInboxPrefixTest](tests/Unit/JetStreamInboxPrefixTest.php), [InboxPrefixIntegrationTest](tests/Integration/InboxPrefixIntegrationTest.php) (the user `prefixed-user` of `build/nats/userpass.conf`, who may subscribe under `acc.>` only)._

A request whose publish the server refuses for lack of permission fails at once too. The server answers a PUB to a subject the connection's user may not publish to with `-ERR 'Permissions Violation for Publish to "<subject>"'` and keeps the connection open; no responder gets the request. Every request in flight to that subject then fails with a `PermissionViolationException` whose `getSubject()` names it, as soon as the `-ERR` is read, whichever fiber's read meets it, and the error listener still hears of the `-ERR`; a `requestMany()` that has collected no reply throws it too, where it returned an empty list. One that has already collected a reply is not refused by a later `-ERR` for its subject: the reply is proof its own publish got through, so the `-ERR` answered another, and the collection goes on to its usual end (`maxResponses`, the stall interval, the total timeout, a 503, or a close) rather than stopping early; the error listener still hears the `-ERR`. A `requestMany()` that has collected nothing yet is still refused by it, as above. Before, such a request waited out its timeout and failed with a `TimeoutException`: a JetStream call made by a user who may not use that API, such as `getConsumer()` without the right to publish to `$JS.API.CONSUMER.INFO.>`, took the whole `requestTimeoutMs`, and a refused JetStream `publish()` looked like one whose acknowledgement was late and might still be stored, where it was never stored. The exception is not a `ConnectionException`: the connection stays open and requests to other subjects go on. Permissions belong to the user, so a request to the same subject is refused again until they change. A pull is refused the same way (#260): `fetchBatch()` and `fetchNext()`, which publish to `$JS.API.CONSUMER.MSG.NEXT.<stream>.<consumer>` with an inbox of their own, fail with a `PermissionViolationException` naming that subject as soon as the `-ERR` is read, whichever fiber's read meets it, instead of ending at their expiry plus a second with the `JetStreamException` (408) of an empty pull. A pull that has received a message is not refused: the message is proof its own publish got through, and the fetch publishes no more once it holds one, so an `-ERR` for its subject, before or after that message, answered another publish, another fetch of the same consumer or a plain publish, and the pull goes on to its usual end (its batch, its expiry, a terminal status, a lost connection) rather than stopping early; the error listener still hears the `-ERR`. A pull that has received no message (a heartbeat does not count) is still refused, whichever publish the `-ERR` answers. The exception is not a `JetStreamException`, so code that reads a 408 as "nothing to fetch" does not take the refusal for one. The pull consumer is refused too (#260): once the `-ERR` refusing its pull subject is read, whichever fiber's read meets it, the run hands its handler what its pulls hold, writes no further pull, does not call `onError`, and `handle()` throws a `PermissionViolationException` naming the subject, in a finite run and an infinite one alike. A finite run used to end at its pull's expiry as if the stream were empty, `handle()` returning 0, and an infinite one, a worker's loop, pulled for ever with nothing delivered, sending a refused pull per depth slot every expiry plus a second, only the error listener hearing of each `-ERR`. Unlike a fetch, a run is refused also when its pulls have received messages, since its next pull goes to the same subject from the same connection. `directGetBatch()`, which publishes to `$JS.API.DIRECT.GET.<stream>` with an inbox of its own, fails with a `PermissionViolationException` naming that subject as soon as the `-ERR` is read, instead of stalling out its expiry plus a second and failing with the stall `JetStreamException`; so do `KeyValueBucket::getAll()` and `ObjectStoreBucket::list()`, which read through it on every server since 2.37.0 (#272) and took 6 s, as their `get()` and `info()` have failed at once since 2.30.0. Neither falls back to one Direct Get per key or object then: their fallbacks take the `UnsupportedFeatureException` of a server without batched Direct Get and the 503 of a stream without Direct Get, and the refusal is neither. A Direct Get batch that has received a reply is not refused, as a pull that has received a message is not. For a subject the account maps to another one (below), the run goes on pulling and the batch stalls, as before. The `-ERR` names the subject and not the publish, so one left unread from an earlier refused publish refuses a later request, a pull that has received no message, a pull consumer run, or a Direct Get batch that has received no reply, to the same subject too. The subject is matched as the `-ERR` gives it, so one the client cannot match to the subject it published to still waits (#259): a request then fails with a `TimeoutException` at its timeout, and a pull ends as one nothing answers: at its expiry as an empty one (408) by default, or, with an `idle_heartbeat`, with the missed-heartbeat `JetStreamException` (code 0) once two heartbeat intervals pass with nothing, before its expiry. That is so for a subject the account maps to another one: the server checks the permission on the mapped subject and names that one.

The request that subscribes the inbox does so within its own budget - its timeout and its caller's cancellation - like the rest of the request: a SUB held up by backpressure on the socket, or the reconnect its failed write starts, no longer keeps it waiting past either (#194, #213). Requests that join its set-up wait within their own budgets too, and when the request that writes the SUB stops waiting for it, its SUB, if already out, is followed by an UNSUB, and a request that joined it subscribes the inbox itself rather than fail with the other request's timeout; a rejection or a closed connection still fails them all. _Verified by: [MuxInboxRejectionTest](tests/Unit/MuxInboxRejectionTest.php), [MuxReleaseAcrossReconnectTest](tests/Unit/MuxReleaseAcrossReconnectTest.php), [MuxInboxSetUpBudgetTest](tests/Unit/MuxInboxSetUpBudgetTest.php), [MuxInboxDropWakeupTest](tests/Unit/MuxInboxDropWakeupTest.php), [NatsConnectionTest::testRequestSurfacesMuxInboxPermissionRejection](tests/Unit/NatsConnectionTest.php)._

### Request Many (Scatter-Gather)

> 📄 **Runnable example:** [`examples/request-many.php`](examples/request-many.php)

_Verified by: [NatsConnectionTest](tests/Unit/NatsConnectionTest.php) (`testRequestManyCollectsUpToMaxResponses`, `testRequestManyStopsOnStallInterval`, `testRequestManyReturnsEmptyOnNoResponders`)._

`requestMany()` sends a single request and collects MULTIPLE replies (scatter-gather), returning a `list<NatsMessage>`. Collection stops on the first of: `$maxResponses` replies, a `no_responders` sentinel (returns `[]`), the per-message `$stallMs` gap, or `$totalTimeoutMs`.

```php
<?php

declare(strict_types=1);

use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;

$client = new NatsClient(new NatsOptions());
$client->connect()->await();

// Stop after 3 replies, or after the 2000ms total budget, whichever comes first.
$replies = $client->requestMany('svc.scan', 'who-is-there', null, 3, 2000)->await();

foreach ($replies as $reply) {
	echo $reply->payload . PHP_EOL;
}

// Time-bounded only: keep collecting until 200ms pass with no new reply.
$discovered = $client->requestMany('svc.scan', 'ping', null, null, 5000, 200)->await();
echo count($discovered) . ' responders' . PHP_EOL;

$client->disconnect()->await();
```

### Connection Statistics and RTT

> 📄 **Runnable example:** [`examples/connection-stats-rtt.php`](examples/connection-stats-rtt.php)

_Verified by: [NatsConnectionTest](tests/Unit/NatsConnectionTest.php) (`testConnectionAccessorsAndStatistics`, `testRttMeasuresPingPong`)._

`statistics()` returns an immutable `ConnectionStats` snapshot of traffic counters (`inMsgs`, `outMsgs`, `inBytes`, `outBytes`, `reconnects`). `rtt()` measures the round-trip time to the server with a PING/PONG exchange and resolves to a `float` in seconds.

```php
<?php

declare(strict_types=1);

use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;

$client = new NatsClient(new NatsOptions());
$client->connect()->await();

$client->publish('events.orders', '{"id":1}')->await();

$stats = $client->statistics();
echo "out: {$stats->outMsgs} msgs / {$stats->outBytes} bytes" . PHP_EOL;
echo "in:  {$stats->inMsgs} msgs / {$stats->inBytes} bytes" . PHP_EOL;
echo "reconnects: {$stats->reconnects}" . PHP_EOL;

$rttSeconds = $client->rtt()->await();
echo 'rtt: ' . round($rttSeconds * 1000, 2) . ' ms' . PHP_EOL;

$client->disconnect()->await();
```

### Headers and Server Info

> 📄 **Runnable example:** [`examples/headers-and-server-info.php`](examples/headers-and-server-info.php)

_Verified by: [NatsClientTest::testClientPublishWithHeadersAndRequestWithHeaders](tests/Unit/NatsClientTest.php), [NatsClientTest::testClientConnectAndPublishDelegatesToConnection](tests/Unit/NatsClientTest.php), [NatsHeadersTest::testAHeaderNameThatIsADecimalIntegerComesBackAsAnIntKey](tests/Unit/NatsHeadersTest.php); [features/core/headers_queueing.feature](features/core/headers_queueing.feature)._

```php
<?php

declare(strict_types=1);

use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;
use IDCT\NATS\Core\NatsHeaders;

$client = new NatsClient(new NatsOptions());
$client->connect()->await();

$client->publishWithHeaders('events.orders', '{"id":123}', [
	'Nats-Msg-Id' => 'orders-123',
	'Content-Type' => 'application/json',
])->await();

$reply = $client->requestWithHeaders('svc.echo', 'hello', [
	'X-Request-Id' => 'req-123',
], 2000)->await();

// Read headers off a delivered message. get() matches the name case-insensitively, which
// matters because publishers differ in how they canonicalize names (nats.go canonicalizes
// on read, so a Go publisher's "Nats-Msg-Id" may arrive as "nats-msg-id").
$headers = NatsHeaders::fromWireBlock($reply->rawHeaders);
echo NatsHeaders::get($headers, 'x-request-id') ?? '(none)', PHP_EOL;

echo $reply->payload . PHP_EOL;
echo $client->serverInfo()?->serverName . PHP_EOL;

$client->disconnect()->await();
```

Header names must be non-empty tokens without whitespace or `:`, and values must not contain CR
or LF; both throw `InvalidArgumentException`. A value may also be a `list<string>` to emit one
line per element (ADR-4 multi-value headers).

Values are written to the wire **verbatim**: surrounding whitespace is preserved byte for byte
(nats.go parity), so a signature or checksum carried in a header is not mutated on the way out.
The decoder still trims surrounding whitespace when reading, as an inbound tolerance. Use
`NatsHeaders::fromWireBlock()` to decode a delivered `rawHeaders` block (`fromWireBlockMulti()`
keeps repeated names) and `NatsHeaders::get()` for case-insensitive lookups; an exact-case match
always wins over a case-insensitive one. A header name that is a decimal integer, such as `1`, comes
back as an int key, as PHP stores such array keys, so cast a name to string before passing it to a
string function: whoever publishes a message chooses its headers. Both decoders declare their keys
as `int|string`, so static analysis points out such a call.

The client also keeps what the server says about the connection itself. `remoteAccount()` is the
account the connection is bound to (INFO `remote_account`), the one its credentials, JWT or NKey
landed in: `$G` on a server without accounts. `isSystemAccount()` says whether that is the server's
system account (`acc_is_sys`). `clientId()` is the server's id of the connection (`client_id`, the
`cid` that `connz`, `$SYS` events and the server log name it by), and `clientIp()` its address as the
server sees it (`client_ip`). `serverInfo()` has the same four as `remoteAccount`,
`isSystemAccount`, `clientId` and `clientIp`. The account needs nats-server 2.12 or later, which
sends it in an INFO right after the first PONG; against an older server `remoteAccount()` is null
and `isSystemAccount()` false. `connect()` does not wait for that INFO. It usually comes in the same
read as the PONG, and then the account is known when `connect()` resolves; otherwise it is known
after the next read, so call `flush()` first when you need it at once, as nats.go documents for
`RemoteAccount()`. A reconnect starts over: the new connection's account replaces the old one (null
until its INFO arrives, and for good on a server before 2.12), so a reconnect into another account
shows. Only that INFO sets the account: one in the server's greeting, which the client reads before
`CONNECT` (in plaintext before a TLS upgrade), is not taken. The id and the address come with every
INFO. _Verified by:
[ServerInfoAccountTest](tests/Unit/ServerInfoAccountTest.php); live:
[ConnectionAccountIntegrationTest](tests/Integration/ConnectionAccountIntegrationTest.php)._

```php
$client->connect()->await();
$client->flush()->await(); // the account may come in the read after the PONG's
echo $client->remoteAccount() ?? '(unknown: nats-server before 2.12)', PHP_EOL;
if ($client->isSystemAccount()) {
	throw new RuntimeException('Refusing to run in the system account');
}
echo 'cid ', $client->clientId() ?? '?', ' from ', $client->clientIp() ?? '?', PHP_EOL;
```

### JetStream Stream and Durable Consumer

> 📄 **Runnable example:** [`examples/jetstream-stream-and-consumer.php`](examples/jetstream-stream-and-consumer.php)

_Verified by: [JetStreamContextTest](tests/Unit/JetStreamContextTest.php) (`testStreamCrud`, `testConsumerCrud`, `testPublishWithAck`, `testCreateConsumerDefaultsAckPolicyToExplicit`); [JetStreamIntegrationTest::testJetStreamConsumerAndPublishAck](tests/Integration/JetStreamIntegrationTest.php); [features/jetstream-core/stream_lifecycle.feature](features/jetstream-core/stream_lifecycle.feature)._

```php
<?php

declare(strict_types=1);

use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;

$client = new NatsClient(new NatsOptions());
$client->connect()->await();

$js = $client->jetStream();
$js->createStream('ORDERS', ['orders.>'])->await();
// If you omit ack_policy, helper methods default it to explicit.
// Pass ack_policy explicitly when you need none/all.
$js->createConsumer('ORDERS', 'PROC', 'orders.created')->await();

$ack = $js->publish('orders.created', '{"id":123}')->await();
echo $ack->stream . ':' . $ack->seq . PHP_EOL;

$js->deleteConsumer('ORDERS', 'PROC')->await();
$js->deleteStream('ORDERS')->await();
$client->disconnect()->await();
```

### JetStream Stream Update and Consumer Info

> 📄 **Runnable example:** [`examples/stream-update-and-consumer-info.php`](examples/stream-update-and-consumer-info.php)

_Verified by: [JetStreamContextTest](tests/Unit/JetStreamContextTest.php) (`testUpdateStream`, `testConsumerCrud`); [ConfigMetadataJsonTest](tests/Unit/ConfigMetadataJsonTest.php) (`testConsumerLimitsSerializesAsDescribed`, `testCreateOrUpdateStreamFallbackCastsConsumerLimitsOnBothRequests`, `testReadModifyWriteRoundTripsConsumerLimitsAsJsonObject`); [JetStreamIntegrationTest](tests/Integration/JetStreamIntegrationTest.php) (`testJetStreamUpdateStreamConfiguration`, `testJetStreamUpdateStreamWithAReadBackConfiguration`); [features/jetstream-core/management.feature](features/jetstream-core/management.feature)._

```php
<?php

declare(strict_types=1);

use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;

$client = new NatsClient(new NatsOptions());
$client->connect()->await();

$js = $client->jetStream();
$js->createStream('ORDERS', ['orders.created'])->await();
$js->updateStream('ORDERS', [
	'subjects' => ['orders.created', 'orders.updated'],
])->await();

$js->createConsumer('ORDERS', 'PROC', 'orders.created')->await();
$consumerInfo = $js->getConsumer('ORDERS', 'PROC')->await();

echo $consumerInfo->streamName . PHP_EOL;
echo $consumerInfo->name . PHP_EOL;

// A config read with getStream() can be sent back as it is, with one field changed, through
// updateStream(): the client casts the server's own consumer_limits (always {}) back to a JSON
// object on the wire, so the rest of the read config travels unchanged (#387).
$config = $js->getStream('ORDERS')->await()->raw['config'];
$config['max_msgs'] = 100;
$js->updateStream('ORDERS', $config)->await();

$js->deleteConsumer('ORDERS', 'PROC')->await();
$js->deleteStream('ORDERS')->await();
$client->disconnect()->await();
```

Idempotent upserts are available when you do not want to branch on "exists vs. not": `createOrUpdateStream()` creates the stream or falls back to updating it when the name is already in use, and `addOrUpdateConsumer()` creates or updates a durable consumer. Both mirror nats.go / nats.java `CreateOrUpdateStream` / `CreateOrUpdateConsumer`.

_Verified by: [JetStreamContextTest](tests/Unit/JetStreamContextTest.php) (`testCreateOrUpdateStreamFallsBackToUpdate`, `testAddOrUpdateConsumerDelegatesToCreateConsumer`)._

```php
<?php

declare(strict_types=1);

use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;

$client = new NatsClient(new NatsOptions());
$client->connect()->await();

$js = $client->jetStream();

// Create the stream, or update its config if it already exists.
$js->createOrUpdateStream('ORDERS', ['orders.created', 'orders.updated'])->await();

// Create or update a durable consumer in one idempotent call.
$consumer = $js->addOrUpdateConsumer('ORDERS', 'PROC', 'orders.created')->await();
echo $consumer->name . PHP_EOL;

$client->disconnect()->await();
```

To read back what a stream or a consumer holds, `StreamInfo` and `ConsumerInfo` have readers that compute a typed answer from `raw` at each call, so an object built by hand with `raw` only answers as one hydrated from the server's reply. `StreamInfo` has `retention()` (`Limits` when the field is missing, the server's default; null for a policy this client does not know), `replicas()` (1 when missing), `clusterName()` (null on a single server, which reports no cluster name) and `messages()`. `ConsumerInfo` has `maxDeliver()` (null for no limit, which the server reports as -1), `filterSubjects()` (`filter_subject` and `filter_subjects` in one list, empty for a consumer without a filter), `ackPolicy()`, `deliverPolicy()`, `replayPolicy()`, `description()`, `numPending()` and `numAckPending()`. A missing field, or one of another type, gives the reader's default (null, an empty list, 0 or 1). `IDCT\NATS\Core\Subject::matches($filter, $subject)` tells whether a filter takes a subject, or every subject another filter takes (`foo.>` takes `foo.*`), by the rules of nats-server's `isSubsetMatchTokenized()` at v2.14.10 (`server/sublist.go`): `*` takes one token, `>` one token or more, a wildcard inside a longer token (`foo.*bar`) is a literal, and an empty token gives false, except one that a `>` of the filter takes (the server does not look at those: `foo.>` takes `foo.`). It validates nothing and never throws.

_Verified by: [ConsumerInfoTest](tests/Unit/ConsumerInfoTest.php), [StreamInfoTest](tests/Unit/StreamInfoTest.php), [SubjectTest](tests/Unit/SubjectTest.php) (the 18 rows of nats-server's `TestIsSubsetMatch` and more); [ModelReadersIntegrationTest::testTheReadersAnswerWhatTheServerReports](tests/Integration/ModelReadersIntegrationTest.php)._

```php
<?php

declare(strict_types=1);

use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;
use IDCT\NATS\Core\Subject;

$client = new NatsClient(new NatsOptions());
$client->connect()->await();

$js = $client->jetStream();
$stream = $js->getStream('ORDERS')->await();
echo $stream->retention()?->value . ', ' . $stream->replicas() . ' replica(s), ' . $stream->messages() . ' message(s)' . PHP_EOL;

$consumer = $js->getConsumer('ORDERS', 'PROC')->await();
echo 'max deliveries: ' . ($consumer->maxDeliver() ?? 'no limit') . PHP_EOL;
foreach ($consumer->filterSubjects() as $filter) {
	if (Subject::matches($filter, 'orders.created')) {
		echo "PROC takes orders.created through {$filter}" . PHP_EOL;
	}
}
echo $consumer->numPending() . ' pending, ' . $consumer->numAckPending() . ' waiting for an ack' . PHP_EOL;

$client->disconnect()->await();
```

### JetStream Pull Consumer (Fetch + ACK)

> 📄 **Runnable example:** [`examples/pull-consumer-fetch-ack.php`](examples/pull-consumer-fetch-ack.php)

_Verified by: [JetStreamContextTest](tests/Unit/JetStreamContextTest.php) (`testFetchNext`, `testFetchBatchThrowsTerminalStatusDescription`); [JetStreamIntegrationTest::testJetStreamPullFetchAndAck](tests/Integration/JetStreamIntegrationTest.php); [features/jetstream-core/consumer_helpers.feature](features/jetstream-core/consumer_helpers.feature)._

```php
<?php

declare(strict_types=1);

use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;

$client = new NatsClient(new NatsOptions());
$client->connect()->await();

$js = $client->jetStream();
$js->createStream('ORDERS', ['orders.created'])->await();
$js->createConsumer('ORDERS', 'PULL', 'orders.created')->await();
$js->publish('orders.created', '{"id":123}')->await();

$message = $js->fetchNext('ORDERS', 'PULL', 3000)->await();
$js->ack($message)->await();

$client->disconnect()->await();
```

When a pull request ends with a terminal JetStream status frame and no user message is delivered, `fetchNext()` / `fetchBatch()` raise `JetStreamException` with the server status code and description, for example `JetStream pull request ended with status 404: No Messages`.

At the connection's subscription limit the server rejects the fetch's reply inbox with `-ERR 'maximum subscriptions exceeded'`, which names no subject, and keeps the connection open. The client writes a `PING` behind the inbox's `SUB`, in the same write: the `PONG` answering it, or a delivery on the inbox, confirms that the server holds the inbox. A limit `-ERR` read before that fails the fetch at once, whichever read meets it: the fetch's own read fails it with the server's error (`Server sent error frame: 'maximum subscriptions exceeded'`); the heartbeat's read, or an application's `processIncoming()` loop's, fails it with a `SubscriptionLimitException` naming the inbox and the limit (`JetStream pull fetch failed: the server may have rejected its reply-inbox subscription "_INBOX.JS.FETCH.<nuid>" because the connection is at its subscription limit (maximum subscriptions exceeded). A retry subscribes a new one.`). Both are a `SubscriptionLimitException`, a `ConnectionException` (#242). Either way the inbox is unsubscribed, the connection stays open, and a retry once a subscription slot is free works. Such an `-ERR` cannot be told from another unconfirmed inbox's, so several inboxes unconfirmed at once - two fetches, a fetch and the shared reply inbox of `request()` - are all treated as rejected, and each call fails. A reconnect replays the inbox with a `PING` behind it again, under the same rule: a fetch whose replayed inbox the new server rejects fails with the limit error, its `SUB` write failed and replayed or not, and the replay unsubscribes the inbox. A permissions violation naming the inbox fails the fetch at once as well, quoting it. Before this rule a fetch learnt of the rejection only through its own read: when another read took the `-ERR`, it waited out its expiry and reported an empty pull (a 408) (#175).

_Verified by: [JetStreamInboxRejectionTest](tests/Unit/JetStreamInboxRejectionTest.php) (`testAFetchWhoseInboxSubIsRejectedWhileTheHeartbeatReadsTheErrFailsAtOnce`, `testAFetchWhoseInboxSubIsRejectedWhileAnApplicationLoopReadsTheErrFailsAtOnce`, `testTheOperationsOwnReadMeetingTheErrFailsItWithTheServersErrorAsBefore`, `testThePongBehindTheSubConfirmsTheInboxWhichALaterLimitErrLeavesAlone`, `testADeliveryOnTheInboxConfirmsItBeforeThePongBehindItsSub`, `testTwoInboxesUnconfirmedAtOnceAreBothTreatedAsRejected`, `testAnInboxUnconfirmedTogetherWithTheReplyInboxIsTreatedAsRejectedWithIt`, `testAPermissionsViolationNamingTheInboxFailsTheOperationAtOnce`, `testAFetchWhoseReplayedInboxIsRejectedByTheNewServerFailsWithTheLimitError`, `testAFetchWhoseSubWriteFailedAndWhoseReplayIsRejectedFailsWithTheLimitError`)._

For exactly-once-style processing use `ackSync()` instead of `ack()`: it sends the `+ACK` as a request and waits for the server to confirm the acknowledgement was durably recorded (double-ack). It throws if the delivered message carries no reply subject, and throws `TimeoutException` if no confirmation arrives within the optional timeout.

_Verified by: [JetStreamContextTest](tests/Unit/JetStreamContextTest.php) (`testAckSyncSendsAckAsRequestAndAwaitsConfirmation`, `testAckSyncThrowsForEmptyReplySubject`)._

```php
<?php

declare(strict_types=1);

use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;

$client = new NatsClient(new NatsOptions());
$client->connect()->await();

$js = $client->jetStream();
$message = $js->fetchNext('ORDERS', 'PULL', 3000)->await();

// Double-ack: block until the server confirms the ACK (250ms confirmation timeout).
$js->ackSync($message, 250)->await();

$client->disconnect()->await();
```

### JetStream Message Metadata

_Verified by: [JsMessageMetadataTest](tests/Unit/JsMessageMetadataTest.php); [ClientParityIntegrationTest](tests/Integration/ClientParityIntegrationTest.php) (`testMessageMetadataAndStreamSequenceOfReadTheV2AckSubject`, `testAckSyncAndMessageMetadataOnPulledMessage`)._

A message delivered by a JetStream consumer (pull or push) carries its delivery metadata in its `$JS.ACK` reply subject. `messageMetadata()` parses it into a `JsMessageMetadata` and throws `JetStreamException` for a message that was not a JetStream delivery (no parseable `$JS.ACK` reply subject). `streamSequenceOf()` returns only the stream sequence, or null for such a message.

```php
<?php

declare(strict_types=1);

use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;

$client = new NatsClient(new NatsOptions());
$client->connect()->await();

$js = $client->jetStream();
$message = $js->fetchNext('ORDERS', 'PULL', 3000)->await();

$meta = $js->messageMetadata($message);
echo $meta->stream . '/' . $meta->consumer . ' #' . $meta->streamSequence . PHP_EOL;
if ($meta->numDelivered > 1) {
    echo 'Redelivery ' . $meta->numDelivered . ', stored at ' . $meta->timestamp()->format(DATE_RFC3339_EXTENDED) . PHP_EOL;
}

$sequence = $js->streamSequenceOf($message); // the same as $meta->streamSequence

$js->ack($message)->await();
$client->disconnect()->await();
```

The fields of `JsMessageMetadata`:

- `stream`, `consumer`: the stream the message was stored in and the consumer that delivered it.
- `numDelivered`: the delivery count, 1 on the first delivery and more after a redelivery.
- `streamSequence`: the message's sequence in the stream (a Key/Value revision, for a bucket's stream).
- `consumerSequence`: this delivery's sequence in the consumer.
- `numPending`: how many messages the consumer still has to deliver after this one.
- `timestampNanos`: the server's store time in nanoseconds since the Unix epoch; `timestamp()` returns it as a UTC `DateTimeImmutable`.
- `domain`: the JetStream domain, or null.

`domain` is null for a server without a JetStream domain (its reply subject carries `_`), and for every delivery in the v1 form, whatever the server's domain. The v1 form (`$JS.ACK.<stream>.<consumer>.<delivered>.<sseq>.<cseq>.<ts>.<pending>`) has no domain token. Every server before 2.14 sends it, and so do 2.14 and 2.15 unless the `js_ack_fc_v2` feature flag is on (`feature_flags { js_ack_fc_v2: true }`); per [ADR-53](https://github.com/nats-io/nats-architecture-and-design/blob/main/adr/ADR-53.md), servers send the v2 form (`$JS.ACK.<domain>.<account hash>.<stream>.<consumer>.<delivered>.<sseq>.<cseq>.<ts>.<pending>`) by default from 2.16. The client reads both forms, and ignores tokens a server appends to the v2 form.

### JetStream Pull Consumer (NAK, Delayed NAK, TERM, In-Progress)

> 📄 **Runnable example:** [`examples/pull-consumer-nak-term.php`](examples/pull-consumer-nak-term.php)

_Verified by: [JetStreamContextTest::testAckHelpersPublishProtocolTokens](tests/Unit/JetStreamContextTest.php); [JetStreamIntegrationTest](tests/Integration/JetStreamIntegrationTest.php) (`testJetStreamPullNakWithDelayRedelivery`, `testJetStreamTermAndInProgressTokens`); [features/jetstream-core/consumer_helpers.feature](features/jetstream-core/consumer_helpers.feature)._

```php
<?php

declare(strict_types=1);

use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;

$client = new NatsClient(new NatsOptions());
$client->connect()->await();

$js = $client->jetStream();
$js->createStream('JOBS', ['jobs.>'])->await();
$js->createConsumer('JOBS', 'WORKER', 'jobs.>')->await();
$js->publish('jobs.process', '{"task":"rebuild"}')->await();

$message = $js->fetchNext('JOBS', 'WORKER', 3000)->await();

// Signal work-in-progress to extend the ack deadline.
$js->inProgress($message)->await();

// NAK: redeliver the message immediately.
$js->nak($message)->await();

// NAK with delay: redeliver after 5 seconds.
// $js->nakWithDelay($message, 5000)->await();

// TERM: terminate delivery, do not redeliver.
// $js->term($message)->await();

$js->deleteConsumer('JOBS', 'WORKER')->await();
$js->deleteStream('JOBS')->await();
$client->disconnect()->await();
```

### Queue Group Subscribe

> 📄 **Runnable example:** [`examples/queue-group-subscribe.php`](examples/queue-group-subscribe.php)

_Verified by: [NatsConnectionTest::testSubscribeWithQueueGroupSendsSubFrameAndDeliversToHandler](tests/Unit/NatsConnectionTest.php); [features/core/headers_queueing.feature](features/core/headers_queueing.feature)._

```php
<?php

declare(strict_types=1);

use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;
use IDCT\NATS\Core\NatsMessage;

$client = new NatsClient(new NatsOptions());
$client->connect()->await();

// Subscribe with a queue group for load-balanced delivery across workers.
$sid = $client->subscribe('tasks.process', static function (NatsMessage $message): void {
	echo 'Worker received: ' . $message->payload . PHP_EOL;
}, queue: 'workers')->await();

$client->publish('tasks.process', '{"job":"build"}')->await();
$client->processIncoming()->await();

$client->unsubscribe($sid)->await();
$client->disconnect()->await();
```

### Polling Subscribe (SubscriptionQueue)

> 📄 **Runnable example:** [`examples/polling-subscribe.php`](examples/polling-subscribe.php)

_Verified by: [SubscriptionQueueTest](tests/Unit/SubscriptionQueueTest.php) (`fetch`/`next`/`fetchAll`/`setTimeout`); [ConcurrentReadTest::testPollReturnsAMessageAnotherReadDeliversDuringItsPause](tests/Unit/ConcurrentReadTest.php); [OperationReadWakeupTest](tests/Unit/OperationReadWakeupTest.php); [ReadWakeupTest](tests/Unit/ReadWakeupTest.php); [ReadWakeupLifecycleTest](tests/Unit/ReadWakeupLifecycleTest.php); [NatsClientIntegrationTest::testSubscriptionQueuePollingDeliversLive](tests/Integration/NatsClientIntegrationTest.php); [features/core/headers_queueing.feature](features/core/headers_queueing.feature)._

```php
<?php

declare(strict_types=1);

use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;

$client = new NatsClient(new NatsOptions());
$client->connect()->await();

// subscribeQueue() returns a SubscriptionQueue for polling-style consumption.
$queue = $client->subscribeQueue('events.>', queue: 'workers')->await();
$queue->setTimeout(5.0);

// Non-blocking fetch - returns null if nothing available.
$msg = $queue->fetch();

// Blocking fetch - waits up to the configured timeout, returns null on timeout.
// With no timeout configured it performs a single processIncoming() cycle (like fetch()).
$msg = $queue->next();

// Batch fetch - collects up to 10 messages within the timeout window.
$messages = $queue->fetchAll(limit: 10);

$client->unsubscribe($queue->sid)->await();
$client->disconnect()->await();
```

A poll with a timeout returns a message as soon as it is in the queue, whichever read put it there: its own, or another fiber's, such as your own `processIncoming()` loop's. That holds when the delivery reaches the queue between the poll's reads and when it reaches it while the poll's read already waits, on the socket, behind that other read or for a reconnect: the read ends and the poll looks again. `next()` returns the message, and `fetchAll()` returns once it holds `limit` messages. The poll also takes what is already queued for its subscription before it reads: a message already in the queue's buffer, or one queued behind a delivery that another fiber's read is still running - a handler of another subscription ahead of it that awaits something for longer than the poll's timeout - the poll takes at once instead of reading (#179). This is what lets a subscription handler poll a queue of its own for a message delivered in the same chunk as the handler's: that message is queued behind the handler's own delivery, and the poll takes it from inside the handler. Only the poll's own subscription is taken ahead; the other subscriptions' queued messages keep their order for the delivery under way. The take is of what is already there when the poll looks, so two cases are unchanged: a poll whose own read brings the chunk runs any handler ahead of its message in that read's own delivery pass and returns the message once the handler returns, however long it takes; and while a reconnect is under way the poll waits for the reconnect first, within its timeout, and takes a message already queued for it once the connection is back.

A queue's buffer is bounded like its subscription's. If your application does not poll often enough, messages are dropped under the slow-consumer policy - see [Slow Consumers](#slow-consumers) for which ones, and how the loss is reported.

### JetStream Push Consumer (Durable)

> 📄 **Runnable example:** [`examples/push-consumer-durable.php`](examples/push-consumer-durable.php)

_Verified by: [JetStreamContextTest](tests/Unit/JetStreamContextTest.php) (`testSubscribePushConsumerHandlesFlowControl`, `testSubscribePushConsumerIgnoresHeartbeat`); [JetStreamIntegrationTest](tests/Integration/JetStreamIntegrationTest.php) (`testJetStreamPushConsumerHelperDelivery`, `testJetStreamPushFlowControlAndHeartbeat`); [features/jetstream-core/consumer_helpers.feature](features/jetstream-core/consumer_helpers.feature)._

```php
<?php

declare(strict_types=1);

use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;
use IDCT\NATS\Core\NatsMessage;

$client = new NatsClient(new NatsOptions());
$client->connect()->await();

$js = $client->jetStream();
$js->createStream('ORDERS', ['orders.created'])->await();

$sid = $js->subscribePushConsumer(
	stream: 'ORDERS',
	consumer: 'PUSH_PROC',
	handler: static function (NatsMessage $message) use ($js): void {
		// Heartbeats / flow-control are handled automatically by helper.
		$js->ack($message)->await();
	},
	filterSubject: 'orders.created',
)->await();

$js->publish('orders.created', '{"id":123}')->await();
$client->processIncoming()->await();

$client->unsubscribe($sid)->await();
$js->deleteConsumer('ORDERS', 'PUSH_PROC')->await();
$js->deleteStream('ORDERS')->await();
$client->disconnect()->await();
```

### JetStream Ephemeral Consumers

> 📄 **Runnable example:** [`examples/ephemeral-consumers.php`](examples/ephemeral-consumers.php)

_Verified by: [JetStreamContextTest](tests/Unit/JetStreamContextTest.php) (`testCreateEphemeralConsumer`, `testSubscribeEphemeralPushConsumer`); [JetStreamIntegrationTest](tests/Integration/JetStreamIntegrationTest.php) (`testJetStreamEphemeralPullConsumerFetchAndAck`, `testJetStreamEphemeralPushConsumerDelivery`); [features/jetstream-core/consumer_helpers.feature](features/jetstream-core/consumer_helpers.feature)._

```php
<?php

declare(strict_types=1);

use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;
use IDCT\NATS\Core\NatsMessage;

$client = new NatsClient(new NatsOptions());
$client->connect()->await();

$js = $client->jetStream();
$js->createStream('ORDERS', ['orders.created'])->await();

// Ephemeral pull consumer.
$ephemeral = $js->createEphemeralConsumer('ORDERS', 'orders.created')->await();
$js->publish('orders.created', '{"id":123}')->await();
$pullMessage = $js->fetchNext('ORDERS', $ephemeral->name)->await();
$js->ack($pullMessage)->await();

// Ephemeral push consumer.
$js->subscribeEphemeralPushConsumer(
	stream: 'ORDERS',
	handler: static function (NatsMessage $message) use ($js): void {
		$js->ack($message)->await();
	},
	filterSubject: 'orders.created',
)->await();

$client->disconnect()->await();
```

### Scheduled Publish Example (`@at`)

> 📄 **Runnable example:** [`examples/scheduled-publish.php`](examples/scheduled-publish.php)

_Verified by: [ScheduleTest](tests/Unit/ScheduleTest.php), [JetStreamContextTest](tests/Unit/JetStreamContextTest.php) (`testPublishScheduled`, `testPublishScheduledOmitsTtlWhenNotProvided`, `testPublishScheduledRejectsUnsupportedPattern`), [ScheduledPublishServerVersionTest](tests/Unit/ScheduledPublishServerVersionTest.php); [JetStreamIntegrationTest](tests/Integration/JetStreamIntegrationTest.php) (`testJetStreamScheduledPublish`, `testJetStreamScheduledPublishWithPerMessageTtl`, `testJetStreamScheduledPublishRejectsUnsupportedPatterns`, `testJetStreamScheduledPublishNeeds214ForRecurringSchedulesAndNewHeaders`); [features/jetstream-data/scheduled_publish.feature](features/jetstream-data/scheduled_publish.feature)._

Prerequisites: the backing stream must be created with `allow_msg_schedules: true`, and because this example sets `scheduleTtl`, also `allow_msg_ttl: true`. The stream's subject list must cover both the schedule subject and the target subject. Without these flags the server rejects the publish with `message schedules is disabled` or `per-message TTL is disabled`. This one-off `@at` schedule runs on NATS 2.12+; a recurring one (`Schedule::every()`, `cron()`, `predefined()`) and the `source`, `timeZone` and `rollup` arguments need NATS 2.14+.

```php
<?php

declare(strict_types=1);

use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;
use IDCT\NATS\JetStream\Schedule;
use DateTimeImmutable;

$client = new NatsClient(new NatsOptions(servers: ['nats://127.0.0.1:4222']));
$client->connect()->await();

$jetStream = $client->jetStream();

// The backing stream must cover the schedule and target subjects and enable scheduling.
// allow_msg_schedules is required for scheduled publish; allow_msg_ttl is required when
// you pass scheduleTtl.
$jetStream->createStream('ORDERS', [
	'schedules.orders.one',
	'events.orders',
], [
	'allow_msg_schedules' => true,
	'allow_msg_ttl' => true,
])->await();

$jetStream->publishScheduled(
	scheduleSubject: 'schedules.orders.one',
	targetSubject: 'events.orders',
	payload: json_encode(['id' => 123], JSON_THROW_ON_ERROR),
	schedule: Schedule::at(new DateTimeImmutable('+30 seconds')),
	scheduleTtl: '5m',
)->await();

$client->disconnect()->await();
```

### Distributed Counter

> 📄 **Runnable example:** [`examples/distributed-counter.php`](examples/distributed-counter.php)

_Verified by: [JetStreamContextTest](tests/Unit/JetStreamContextTest.php) (`testIncrementCounter`, `testIncrementCounterPreservesBigValue`, `testIncrementCounterRejectsMalformedDelta`, `testCounterValue`, `testCounterValueMissingReturnsZero`, `testCounterValueRethrowsNon404Exception`, `testIncrementCounterWithMalformedResponsePayload`, `testIncrementCounterWithApiErrorInResponse`, `testIncrementCounterWithIntegerValField`, `testIncrementCounterWithMissingValFieldThrows`)._

Distributed counters are an atomic, conflict-free (CRDT) increment subject backed by a JetStream stream. `incrementCounter()` applies a signed delta and returns the new total; `counterValue()` reads the current total via Direct Get (returning `"0"` when nothing is stored yet).

Requires NATS server 2.12+, and the backing stream must be created with `allow_msg_counter: true` (and `allow_direct: true`, since `counterValue()` reads via Direct Get). On a pre-2.12 server, `createStream()` with the counter flag is sent and then fails with an `UnsupportedFeatureException`: a default 2.10 or 2.11 server ignores the unknown field instead of rejecting it, so the reply check finds the flag missing from the returned config (the stream exists then, without it), and a strict 2.11 server's own `unknown field` rejection is mapped to the same exception. A stream created without the flag causes the increment request to be rejected, surfaced as a `JetStreamException`.

The delta is passed as an integer **string** (e.g. `"+5"`, `"-3"`, `"10"`); a malformed delta is rejected before dispatch. Counter totals are likewise returned as **strings** so values beyond `PHP_INT_MAX` are preserved exactly rather than truncated to a float.

```php
<?php

declare(strict_types=1);

use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;

$client = new NatsClient(new NatsOptions(servers: ['nats://127.0.0.1:4222']));
$client->connect()->await();

$js = $client->jetStream();

// The backing stream must enable allow_msg_counter (NATS 2.12+). allow_direct is required because
// counterValue() reads the current total via Direct Get.
$js->createStream('COUNTERS', ['counters.>'], [
	'allow_msg_counter' => true,
	'allow_direct' => true,
])->await();

// Atomically increment; the new total is returned as a string.
$total = $js->incrementCounter('counters.visits', '+5')->await();
echo "After increment: {$total}\n"; // "5"

$js->incrementCounter('counters.visits', '+3')->await();
$js->incrementCounter('counters.visits', '-1')->await();

// Read the current value via Direct Get ("0" if nothing stored yet).
$current = $js->counterValue('COUNTERS', 'counters.visits')->await();
echo "Current value: {$current}\n"; // "7"

$client->disconnect()->await();
```

### KeyValue Bucket

> 📄 **Runnable example:** [`examples/keyvalue-bucket.php`](examples/keyvalue-bucket.php)

_Verified by: [KeyValueBucketTest](tests/Unit/KeyValueBucketTest.php); [JetStreamIntegrationTest](tests/Integration/JetStreamIntegrationTest.php) (`testJetStreamKeyValueLifecycle`, `testJetStreamKeyValueAdvancedParityOperations`); [features/jetstream-data/key_value.feature](features/jetstream-data/key_value.feature)._

```php
<?php

declare(strict_types=1);

use Amp\CancelledException;
use Amp\TimeoutCancellation;
use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;
use IDCT\NATS\JetStream\KeyValue\KeyValueEntry;

$client = new NatsClient(new NatsOptions());
$client->connect()->await();

$js = $client->jetStream();
$kv = $js->keyValue('cfg');
$kv->create()->await();

// Register the watcher BEFORE the writes it should observe: watch() delivers live updates only
// (deliver_policy=new) and does not replay pre-existing values. Each entry carries its revision.
$watchSid = $kv->watch(static function (KeyValueEntry $entry): void {
	echo $entry->key . ':' . ($entry->value ?? '<deleted>') . ' (rev ' . ($entry->revision ?? 0) . ')' . PHP_EOL;
}, 'theme')->await();

$kv->put('theme', 'dark')->await();
$entry = $kv->get('theme')->await();
echo $entry?->value . PHP_EOL;

if ($entry !== null) {
	$kv->update('theme', 'light', $entry->revision ?? 1)->await();
}

$all = $kv->getAll()->await();
echo ($all['theme'] ?? '') . PHP_EOL;

$status = $kv->getStatus()->await();
echo $status['stream'] . PHP_EOL;

$kv->delete('theme')->await();
$kv->purge('theme')->await();

// Drive delivery so the watcher receives the buffered updates, bounded so it cannot block forever.
try {
	$cancellation = new TimeoutCancellation(2.0);
	while (true) {
		$client->processIncoming($cancellation)->await();
	}
} catch (CancelledException) {
}

$js->stopOrderedConsumer($watchSid)->await(); // watches ride ordered consumers: recreates rotate the internal sid, so stop via the context, not a plain unsubscribe
$kv->deleteBucket()->await();
$client->disconnect()->await();
```

`get()` returns `null` for a key with no record. A bucket whose stream does not exist, never created or deleted since the handle was made, is not a missing key: `get()`, `getRevision()`, `getAll()`, `keys()`, `history()`, `watch()`, `getStatus()` and `bind()` fail with a `JetStreamException` with code 404 and err_code 10059 (`ApiErrCode::STREAM_NOT_FOUND`, "stream not found"). `keyValue()` asks the server nothing, so a mistyped bucket name fails at its first read; `bind()` checks the bucket without reading a key.

_Verified by: [KeyValueBucketTest](tests/Unit/KeyValueBucketTest.php) (`testGetFallbackFailsWhenTheBucketDoesNotExist`, `testGetRevisionFailsWhenTheBucketDoesNotExist`); live: [JetStreamIntegrationTest](tests/Integration/JetStreamIntegrationTest.php) (`testJetStreamKeyValueReadsOfABucketThatDoesNotExistFail`)._

A revision conflict has one err_code on every bucket: `createKey()` of a key that exists, `update()` against a revision that is no longer the key's latest, and `delete()`/`purge()` with an `$expectedRevision` that is not, fail with a `JetStreamException` with code 400 and err_code 10071 (`ApiErrCode::STREAM_WRONG_LAST_SEQUENCE`). Check `getErrCode()` against that constant, not the message: `createKey()`'s is `Key already exists: KEY`, the others carry the server's wording. On a replicated bucket (`num_replicas` above 1) nats-server 2.11+ refuses a write that races another write to the same key with err_code 10164 (`ApiErrCode::STREAM_WRONG_LAST_SEQUENCE_CONSTANT`) instead; `update()`, `delete()` and `purge()` throw it again as 10071, with the server's own error in `getPrevious()`. `createKey()` takes a 10164 as it takes a 10071: it reads the key again, from the leader, and when the key exists it throws `Key already exists` with no previous exception. A conflict on its second attempt, against a delete tombstone that another writer replaced in the meantime, is `Key already exists` too, with that attempt's 10071 in `getPrevious()`. When the server refused that attempt with a 10164, that 10071 is the bucket's, and the 10164 is its `getPrevious()`, one level further down. `JetStreamContext::publish()` with `expectedLastSubjectSequence` passes the server's error on unchanged: on a replicated stream compare `getErrCode()` with both constants.

_Verified by: [KeyValueBucketTest](tests/Unit/KeyValueBucketTest.php) (`testCreateKeyExistsExceptionCarriesBothCodes`, `testCreateKeyTakesErrCode10164AsAConflictAndThrowsKeyExists`, `testCreateKeyRecreatesOverATombstoneAfterErrCode10164`, `testCreateKeyThrowsKeyExistsWhenItsSecondAttemptGetsErrCode10164`, `testCreateKeyThrowsKeyExistsWhenItsSecondAttemptGetsErrCode10071`, `testCreateKeyPassesOnAnotherErrorOfItsSecondAttempt`, `testARevisionConflictWithErrCode10164IsThrownAs10071WithTheServersErrorAsPrevious`, `testARevisionConflictWithErrCode10071IsPassedOnUnchanged`, `testAnotherErrorOfAWriteWithAnExpectedRevisionIsPassedOnUnchanged`, `testCreateKeyOverADeleteMarkerReadsItFromTheLeader`, `testCreateKeyExpectsTheLeadersMarkerWhileDirectGetHasAnOlderOne`, `testCreateKeyReadsWithDirectGetWhenTheLeaderRefuses`, `testCreateKeyThrowsAnyOtherFailureOfTheLeaderReadWithoutADirectGet`)._

`keys()`, `listKeys()`, `purgeDeletes()` and `history()` delete their ephemeral replay consumer when they finish, on every way out (an empty-bucket return, a normal return, or a thrown error) - a bare publish with no reply subject, sent without waiting for an answer, so it costs no extra round trip. When that delete is lost (a closed connection, a failed write), the server removes the consumer on its own after 5 minutes of inactivity, or after the stream's `consumer_limits.inactive_threshold` when that is lower. The server keeps that consumer in memory, whatever the bucket's storage is. A call whose replay is interrupted, by a lost connection or a restarted server, fails with a `JetStreamException`: its message says "interrupted" when records are missing or repeated, and "stalled" when nothing more arrives. With `waitForReconnect: false`, `reconnectEnabled: false` or `maxReconnectAttempts: 0`, or when the reconnect gives up during the call, a lost connection fails it with a `ConnectionException` instead. In both cases the call can be repeated once the client is connected again (a closed client needs `connect()` first), and `purgeDeletes()` has purged nothing by then.

_Verified by: [KeyValueBucketTest](tests/Unit/KeyValueBucketTest.php) (`testReplayDeletesItsConsumerExactlyOnceAfterUnsubscribing`, `testReplayDeletesItsConsumerWhenThereIsNoPending`, `testReplayDeletesItsConsumerAfterAStalledReplayThrows`, `testReplayDeletesThroughTheDomainPrefix`, `testReplayReturnsItsResultWhenTheDeleteWriteFails`, `testReplayWithoutAConsumerNameWritesNoDelete`, `testPurgeDeletesOnAnEmptyBucketSendsNoPurgeAndReturnsZero`, `testPurgeDeletesEndsItsReplayBeforeTheFirstPurge`, `testPurgeDeletesFailsOnAStalledReplayAndDeletesItsConsumer`, `testAnInterruptedReplayFailsTheCallAndDeletesItsConsumer`, `testAnInterruptedReplayDoesNotFailTheApplicationsOwnRead`, `testPurgeDeletesSendsNoPurgeWhenItsReplayIsInterrupted`), [OperationReadReconnectTest](tests/Unit/OperationReadReconnectTest.php) (`testWithWaitingDisabledAnOperationWhoseOwnReadRunsTheReconnectFailsAtOnce`, `testAnOperationWhoseOwnReadNoticesTheLossLearnsWhyWhenReconnectIsOff`, `testAnOperationWhoseOwnReadRunsAReconnectThatGivesUpGetsItsError`); live: [JetStreamIntegrationTest](tests/Integration/JetStreamIntegrationTest.php) (`testJetStreamKeyValueKeysAndHistoryDeleteTheirReplayConsumer`, `testJetStreamKeyValuePurgeDeletesRemovesMarkersAndKeepsYoungOnes`, `testJetStreamKeyValueReadKeepsItsReplayConsumerInMemory`, `testJetStreamKeyValueReadFailsWhenItsReplayMissesRecords`)._

#### A read right after a write

`get()` and `getAll()` use [Direct Get](#jetstream-direct-get), which any replica of the bucket may answer, and a replica can be a moment behind the leader. So on a bucket with `num_replicas` above 1, a read right after an acknowledged write can still show the key as it was before: `null` for a new key, the older value of an overwritten one, the last value of a deleted one. Nothing is lost, and the same read finds the write a moment later. A bucket with one replica has this too once it has a mirror bucket in the same domain, whose server also answers for the origin (`mirror_direct`, which `create()` sets for a mirror). It is how NATS defines Key-Value (ADR-8: no read-after-write consistency), and nats.go reads the same way.

To read back what you just wrote, pass the sequence of the write to `getRevision()`, which asks the leader (on a handle of the bucket itself, not of a mirror):

```php
$ack = $kv->put('theme', 'dark')->await();
$entry = $kv->getRevision('theme', $ack->seq)->await();
```

`createKey()` is not affected (#434). When its first write is refused it reads the key from the leader (`$JS.API.STREAM.MSG.GET.KV_<bucket>`), so a key that was just deleted can be created again at once. Two cases are left in which it can be refused with "Key already exists" right after a `delete()`, and can be repeated. One is a handle of a mirror bucket, because a mirror follows its origin in the background. The other is a user who may not publish to that subject, or whose account does not import it: the call then reads with Direct Get. For a user who may not publish to it, the error listener also hears of the refused request.

_Measured once for #429 on a three-node cluster with nats-server 2.10.29, 2.11.17, 2.12.15, 2.14.10 and 2.15.4; not covered by a test of this repository, which has no cluster._

#### Key expiry and limit markers

A key that the bucket's `ttl` (its stream's `max_age`) or its own TTL removes vanishes without a trace by default: a watcher sees nothing, and `get()` returns `null`. A bucket created with `limit_marker_ttl` (ADR-8's `LimitMarkerTTL`, nats.go's `KeyValueConfig.LimitMarkerTTL`) gets a marker in the key's place instead, which `watch()` delivers as a `PURGE` entry. The value is how long the marker itself stays, in nanoseconds, the unit of `ttl`:

```php
$kv->create([
	'ttl' => 3_000_000_000,              // keys expire 3 s after their last write
	'limit_marker_ttl' => 5_000_000_000, // the marker of an expired key stays for 5 s
])->await();

$sid = $kv->watch(static function (KeyValueEntry $entry): void {
	echo $entry->operation . ' ' . $entry->key . PHP_EOL;
}, '>')->await();

$kv->put('session', 'abc')->await();  // PUT session, then PURGE session about 3 s later
$kv->put('token', 'xyz', 1)->await(); // PUT token, then PURGE token about 1 s later
```

`limit_marker_ttl` is not a stream field: `create()` sends `allow_msg_ttl: true` and `subject_delete_marker_ttl` with the value instead, never the option itself (no server knows it, and 2.12+ refuses it as an unknown field). Since it sets `allow_msg_ttl`, it also turns on per-key TTLs (`put(..., ttl:)`, `createKey(..., ttl:)`, the `tombstoneTtl` of `delete()` and `purge()`). It wins over raw `allow_msg_ttl` and `subject_delete_marker_ttl` keys passed beside it. `0` or `null` asks for no markers and sends neither field.

`get()` of an expired key returns the marker, a `PURGE` entry with a `null` value, until the marker's own TTL has passed, and `null` after that.

The client does not check the value: the server judges it. nats-server 2.11 and later refuse each of these with a `JetStreamException` with code 400 and err_code 10052, and create nothing: a negative value ("subject delete marker TTL must not be negative"), one below a second ("subject delete marker TTL must be at least 1 second"), and a bucket with `mirror` ("subject delete markers forbidden on mirrors").

Markers need nats-server 2.11 or later. A 2.10 server does not know either field: it creates the bucket without them, and `create()` then fails with an `UnsupportedFeatureException` for `allow_msg_ttl`. The bucket exists by then, without markers. `updateBucket()` and `createOrUpdateBucket()` with `limit_marker_ttl` fail the same way on such a server, after it applied the update without the marker fields ([Changing a bucket's config](#changing-a-buckets-config)). To create or change nothing on such a server, check the API level first: `$js->accountInfo()->await()->apiLevel` of 1 or more means the servers support markers (`null` on 2.10).

`getStatus()` returns nine keys: `bucket`, `stream`, and from the stream's state `messages`, `last_sequence`, `bytes` and `subjects`; from its config `history` (`max_msgs_per_subject`), `ttl` (`max_age`, in nanoseconds) and `limit_marker_ttl` (`subject_delete_marker_ttl`, in nanoseconds). Each of the last three is 0 when the config lacks it.

_Verified by: [KeyValueBucketTest](tests/Unit/KeyValueBucketTest.php) (`testCreateWithLimitMarkerTtlSendsAllowMsgTtlAndTheMarkerTtlInsteadOfTheOption`, `testCreateWithoutLimitMarkerTtlSendsNoMarkerFields`, `testCreateWithALimitMarkerTtlThatAsksForNothingSendsNoMarkerFields`, `testCreateWithANegativeLimitMarkerTtlSendsItAndPassesTheServersRefusalOn`, `testLimitMarkerTtlWinsOverRawMarkerFieldsInEitherOrder`, `testCreateWithLimitMarkerTtlFailsWhenTheReplyDropsAMarkerField`, `testGetStatusReportsHistoryTtlAndLimitMarkerTtlFromTheConfig`, `testGetStatusReportsZeroForTheConfigFieldsItLacks`, `testGetStatusReturnsTheConfigFieldsAsInts`); live: [JetStreamIntegrationTest](tests/Integration/JetStreamIntegrationTest.php) (`testJetStreamKeyValueLimitMarkersReportExpiredKeysAsPurges`)._

#### Changing a bucket's config

`create()` never changes a bucket that exists: one that exists with another config is refused with err_code 10058 ("stream name already in use with a different configuration"). `updateBucket()` changes it (ADR-8's `UpdateKeyValue`), and `createOrUpdateBucket()` creates the bucket, or changes it when it exists (ADR-8's `CreateOrUpdateKeyValue`). Both take the options of `create()` and build the same stream config from them. `updateBucket()` sends it as `STREAM.UPDATE`; `createOrUpdateBucket()` sends it as `STREAM.CREATE`, and again as `STREAM.UPDATE` when the server answers 10058. (`update()` is the compare-and-set write of a key.)

`create()` without a `description` accepts a bucket that differs from its options only in its description, and leaves the bucket as it is: one that nats.go, `nats kv add` or an earlier release of this client made with the same settings (releases before this fix gave every bucket the description "KV bucket <name>"; for a mirror bucket, this holds with the `subjects` rule below (#401)). On 10058 it reads the bucket and, when the bucket has a description, sends the same `STREAM.CREATE` once more with that description and nothing else changed. The server judges every other field again, so a bucket with another config, such as another `history`, is still refused with 10058 and stays as it is. A new bucket gets no description unless you pass one, as with nats.go, so nats.go's `CreateKeyValue` and `nats kv add` accept a bucket this client made. A `description` you pass must match the bucket's.

A mirror or sourced bucket also gets nats.go's duplicate window: `create()`, `updateBucket()` and `createOrUpdateBucket()` send `duplicate_window` 2 minutes (120000000000 ns), or the `ttl` when that is shorter, unless you pass a `duplicate_window` yourself (`0` included). nats.go and `nats kv add` send that window for every bucket. The server fills in the same 2 minutes for a plain stream, but not for a mirror (on every release) and, since nats-server 2.14, not for a stream with sources, so without it each side's create of the other's mirror or sourced bucket was refused with 10058. Three cases work with it: `create()` of a mirror or sourced bucket that nats.go or `nats kv add` made, nats.go's create of one this client made, and `create()` of a sourced bucket that an earlier release of this client made on nats-server 2.10 to 2.12 (where the server filled in 2 minutes) once the server runs 2.14 or later. For a mirror bucket, the first two work only together with the `subjects` rule below: 2.51.3 sent the window, but still `"subjects":[]`, and both were still refused with 10058. A plain bucket gets no window from the client, since the server stores the same default.

A mirror bucket that an earlier release of this client made (any server), or a sourced one it made on nats-server 2.14 or later, is stored without a window. `create()` without a `duplicate_window` accepts it as well: on 10058, when the bucket's window is missing or 0, the second `STREAM.CREATE` leaves the default window out. When the bucket's description differs too (releases before 2.51.1 gave every bucket one), the same second create carries both corrections: the fallback retries once, never twice, and still sends no `STREAM.UPDATE`, so the bucket stays as it is (each of its creates still goes out in the two forms of `subjects` below). A bucket with another window (30 s, say) is still refused with 10058. On a server without a duplicate window limit (see below), `updateBucket()` with the bucket's `mirror` or `sources` gives such a bucket nats.go's window.

A mirror bucket has no subjects of its own. `create()` sends each `STREAM.CREATE` of it without a `subjects` key, as nats.go and `nats kv add` do, and when the server answers 10058, once more with `"subjects":[]` and nothing else changed (#401). The server compares a create of an existing bucket with the stored config as a whole, and an empty list is not the same as none there. A mirror made with `"subjects":[]`, as 2.51.3 and earlier releases of this client made every mirror bucket, holds the empty list only in the server's memory: the store writes the config without the key, so after a restart the list is gone, and in a cluster no node ever has it. So the form without the key matches a mirror bucket after a restart, in a cluster, and one that nats.go or `nats kv add` made, and the second form matches one an earlier release made on a server that has not restarted since. The fallback above runs only when both forms are refused. On a server that has not restarted since the bucket was made, `create()` of an existing mirror bucket sends one request when this release made it, two when 2.51.3 made it, and five when 2.51.2 or earlier made it (both forms, the lookup, then both forms without the window); after a restart, and in a cluster, it sends four (both forms, the lookup, then the form without the key and without the window: the server drops a mirror's duplicate window there too). `updateBucket()` and `createOrUpdateBucket()` send a mirror's `STREAM.UPDATE` without the key and with no retry: an update with `"subjects":[]` would put the empty list back into the server's memory, and the next `create()` would need its second request until the server restarts. An earlier release's `create()` of a mirror bucket this release made or updated is refused with 10058, as it already is after a restart and in a cluster, and `nats kv add --mirror` of one accepts it on a server that has not restarted since (after a restart natscli refuses its own mirror buckets too, for the window). The same rule holds for any stream without subjects that `$js->createStream()` and `$js->addStream()` send ([Stream Mirroring and Sourcing](#stream-mirroring-and-sourcing)).

On a server whose JetStream limits cap the duplicate window below 2 minutes (`jetstream { limits { duplicate_window: 30s } }`), `create()`, `updateBucket()` and `createOrUpdateBucket()` of a mirror or sourced bucket are refused with err_code 10052 ("duplicates window can not be larger then server limit of 30s") when you pass no `duplicate_window` and no `ttl` within the limit, as nats.go's create is. That holds for a bucket that exists too: the server checks the limit before it compares the config with the bucket's, so the fallback above never runs. Pass the bucket's own window. `'duplicate_window' => 0` sends what earlier releases of this client sent (the server reads 0 as no window), so each call then does what it did before: it creates a new mirror or sourced bucket, and accepts or updates one that an earlier release made. A sourced bucket that an earlier release made on nats-server 2.10 to 2.12 (the server filled in its default there, capped at the limit) and that 2.14 or later runs now is refused with 10058 with `0`, as by the earlier release: read its window (`$js->getStream('KV_<bucket>')->await()->raw['config']['duplicate_window']`) and pass that. A plain bucket is not affected.

On nats-server 2.10 and on 2.11.0 to 2.11.8 (2.10.29 and 2.11.8, for example), a bucket that `nats kv add` of natscli 0.0.31 to 0.1.6 made has an empty `placement` (`{}` in its stored config), and the client sends none: `create()` of such a bucket is refused with err_code 10058 and changes nothing, since the description fallback above reads back only the description, not `placement`. The way round is `create(['placement' => ['cluster' => '']])`, spelled exactly like that: an empty array (`'placement' => []`) goes out as a JSON array and the server refuses it with err_code 10025 ("invalid JSON"), and an empty `tags` list (`['tags' => []]`) still gets 10058. On those servers, `nats kv add` of natscli 0.1.6 or earlier refuses a bucket `create()` made, and natscli 0.2.0 and later send no placement and accept it. nats-server 2.11.9 and later (2.11.9, 2.11.17, 2.12.15, 2.14.10 and 2.15.3, for example) drop an empty placement from the stored config, also from buckets made before the upgrade, so a bucket on one of those servers needs nothing.

```php
$kv->create(['history' => 1])->await();

// Later: keep five values per key, and leave a marker for 5 s where a key expires.
$kv->updateBucket([
	'history' => 5,
	'limit_marker_ttl' => 5_000_000_000,
])->await();

// Where the bucket may not exist yet:
$kv->createOrUpdateBucket(['history' => 5, 'limit_marker_ttl' => 5_000_000_000])->await();
```

The options are the bucket's whole config, not a patch, as in nats.go: an option left out goes back to `create()`'s default (`history` back to 1, no `ttl`, no markers, no description), so pass every option the bucket should keep. An update without a `description` clears the bucket's, the default description an earlier release gave it included, as nats.go's `UpdateKeyValue` does. `updateBucket()` of a bucket that does not exist fails with err_code 10059 ("stream not found") and creates nothing. The server judges what may change. It refuses the rest with a `JetStreamException` that carries its err_code, and the bucket stays as it was: for example another `storage` or `deny_delete: false` with 10052, and a mirror of another origin with 10055.

`history` (and the raw `max_msgs_per_subject` key, checked the same way) must be an int from 1 to 64 (ADR-8); `0` or `null` means `1`, as nats.go and async-nats treat it. Anything else - a negative value, one above 64, or a non-int such as a string or a float - is refused with a `JetStreamException` before anything is sent, so `create()`, `updateBucket()` and `createOrUpdateBucket()` never make a bucket that `bind()` (or nats.go's `KeyValue()`) refuses to open, and never make one outside ADR-8's range. A bucket an earlier release of this client made with `history` 0 keeps every revision of every key: `create()` against such a bucket still fails with 10058 and changes nothing, but `updateBucket()` or `createOrUpdateBucket()` with `history` 0 (now sent as 1) changes it - on nats-server 2.12 and later the server then drops every revision but the newest of each key at once, while 2.10 and 2.11 keep the older ones until the key's next write.

Limit markers: on nats-server 2.11 and later, an update that leaves `limit_marker_ttl` out of a bucket that has markers asks to turn message TTLs off. The server refuses it with err_code 10052 ("message TTL status can not be disabled"), and nothing changes. To turn the markers off and keep per-key TTLs, pass `'allow_msg_ttl' => true` without `limit_marker_ttl`; the server never turns message TTLs off again. A 2.10 server applies an update with `limit_marker_ttl` without the marker fields (the other changes, such as `history`, take effect), and the call then fails with an `UnsupportedFeatureException` for `allow_msg_ttl`.

A mirror bucket: pass its `mirror` again in every update. On nats-server 2.12 and later, an update of a mirror bucket without `mirror` turns it into a standalone bucket with its own subjects that no longer follows its origin, and that cannot be undone: a later update with the `mirror` is refused with err_code 10055. The records the mirror had copied under the origin's subjects stay there, so after such an update the handle does not find them, although the stream still holds them. 2.10 and 2.11 refuse the update without `mirror` with 10055 instead. The client does not guard against it, as nats.go does not. After a successful update, the handle's routing follows the new config, as after `create()`: with `mirror`, its writes go through to the origin; without it, the handle uses the bucket's own subjects. A refused update leaves the routing as it was.

_Verified by: [KeyValueBucketTest](tests/Unit/KeyValueBucketTest.php) (`testUpdateBucketSendsTheConfigCreateSendsAsOneStreamUpdate`, `testCreateOrUpdateBucketSendsTheSameConfigAsStreamUpdateWhenTheBucketExists`, `testUpdateBucketOfAMissingBucketPassesTheServers10059OnAndSendsNothingElse`, `testUpdateBucketWithAMirrorWritesThroughToTheOrigin`, `testARefusedMirrorChangeKeepsTheMirrorPrefixes`, `testUpdateBucketWithoutTheMirrorPutsTheHandleOnTheBucketsOwnSubjects`, `testCreateOrUpdateBucketWithAMirrorWritesThroughToTheOrigin`, `testCreateOfABucketThatDiffersOnlyInItsDescriptionSendsTheCreateOnceMoreWithThatDescription`, `testCreateOfABucketThatDiffersInMoreThanItsDescriptionThrowsTheSecondRefusal`, `testCreateWithADescriptionOfItsOwnThrowsTheRefusalWithoutALookup`, `testCreateOfABucketWithoutADescriptionThrowsTheRefusalAfterTheLookup`, `testCreateWhoseLookupIsRefusedThrowsTheFirstRefusal`, `testCreateAndUpdateBucketWithoutADescriptionSendNone`, `testCreateOfAMirrorAcceptedAtTheSecondCreateWritesThroughToTheOrigin`, `testCreateSendsNatsGosDuplicateWindowForAMirrorOrSourcedBucketOnly`, `testUpdateBucketAndCreateOrUpdateBucketSendTheDuplicateWindowCreateSends`, `testCreateOfAMirrorBucketWithoutADuplicateWindowSendsTheCreateOnceMoreWithoutIt`, `testCreateOfAMirrorBucketWithADescriptionAndNoWindowSendsBothCorrectionsInOneCreate`, `testCreateWithADuplicateWindowOfItsOwnNeverLeavesItOut`, `testCreateOfAMirrorBucketWithAnotherDuplicateWindowThrowsTheRefusalAfterTheLookup`, `testCreateWithADescriptionOfItsOwnStillLeavesTheDefaultWindowOut`, `testCreateWithADescriptionAndADuplicateWindowOfItsOwnThrowsTheRefusalWithoutALookup`, `testCreateWhoseLookupHasNoConfigThrowsTheFirstRefusal`, `testCreateOfAnExistingMirrorBucketTriesTheFormWithoutSubjectsFirst`, `testUpdatesOfAMirrorBucketSendNoSubjectsKey`, `testHistoryZeroOrNullSendsMaxMsgsPerSubjectOneInOneRequest`, `testCreateSendsHistoryAtTheAdr8BoundariesUnchanged`, `testInvalidHistoryIsRefusedBeforeSendingAnything`); [StreamCreateWithoutSubjectsTest](tests/Unit/StreamCreateWithoutSubjectsTest.php); live: [JetStreamIntegrationTest](tests/Integration/JetStreamIntegrationTest.php) (`testJetStreamKeyValueUpdateBucketRaisesTheHistoryAndTurnsOnLimitMarkers`, `testJetStreamKeyValueUpdateBucketWithoutTheMirrorPromotesTheMirror`, `testJetStreamKeyValueCreateAcceptsABucketNatsGoMade`, `testJetStreamKeyValueCreateAcceptsABucketAnEarlierReleaseMadeAndKeepsItsDescription`, `testJetStreamKeyValueNatsGosCreateAcceptsABucketCreateMade`, `testJetStreamKeyValueCreateOfABucketAnEarlierReleaseMadeWithAnotherHistoryIsRefused`, `testJetStreamKeyValueCreateAcceptsAMirrorBucketNatsGoMade`, `testJetStreamKeyValueCreateAcceptsASourcedBucketNatsGoMade`, `testJetStreamKeyValueNatsGosCreateAcceptsAMirrorAndASourcedBucketCreateMade`, `testJetStreamKeyValueCreateAcceptsAMirrorBucketAnEarlierReleaseMadeAndLeavesItWithoutAWindow`, `testJetStreamKeyValueCreateAcceptsAMirrorBucketAReleaseBefore394MadeAndKeepsItsConfig`, `testJetStreamKeyValueCreateAcceptsAMirrorBucketMadeWithAnEmptySubjectsList`, `testJetStreamCreateOfAStreamWithoutSubjectsAcceptsOneMadeWithoutTheKey`), [NatsCliInteropIntegrationTest](tests/Integration/NatsCliInteropIntegrationTest.php) (`testCreateAcceptsAMirrorBucketNatsCliMade`, `testNatsCliAcceptsAMirrorBucketCreateMade`)._

#### Listing and watching some of the keys

`keys()` and its alias `listKeys()` take a key pattern, or a list of them, as `filter`: `keys(filter: 'tenant.42.>')` lists the live keys under `tenant.42.` only, and the server replays only those keys' latest records, not every key's. `watch()` takes a list as well as one pattern: `watch($handler, ['config.>', 'flags.*'])` follows both with one consumer, so their updates arrive in the order they were written, which two watches do not give. The filter is the second parameter of `keys()` and `listKeys()`, after the progress timeout, so pass it by name.

```php
$tenantKeys = $kv->keys(filter: 'tenant.42.>')->await();
$someKeys = $kv->keys(filter: ['config.>', 'flags.*'])->await();

$sid = $kv->watch(static function (KeyValueEntry $entry): void {
	echo $entry->key . '=' . ($entry->value ?? '<deleted>') . PHP_EOL;
}, ['config.>', 'flags.*'])->await();
```

A pattern is a key whose `.`-separated tokens may also be `*` (any one token) and, as the last token only, `>` (one or more tokens). Every pattern is checked before anything is sent: an empty pattern or token, a `>` before the last token, a character outside `[-/_=a-zA-Z0-9]`, or an empty list fails with a `JetStreamException` without an err_code. An empty list is not "every key" (nats.go's `WatchFiltered()` reads it that way): a list built from data that came back empty would list or watch the whole bucket. Pass `'>'` for every key. The string form of `watch()` is checked too; it used to send a malformed pattern as it was, and the server refused it with err_code 10052.

One pattern goes to the server as the consumer's `filter_subject`, as before. More than one go as `filter_subjects`, which needs NATS 2.10+: a server that drops the field fails the call with an `UnsupportedFeatureException` instead of listing or watching the whole bucket. On 2.9, which does not know `filter_subjects` at all, `keys()` and a `watch()` whose `KeyWatchOptions` replays the current values ask for `deliver_policy: last_per_subject`, and the server refuses the consumer itself (err_code 10094) before it could have dropped the field; that refusal becomes the same `UnsupportedFeatureException`. Patterns that overlap are left to the server, and its answer depends on the release. One pattern that covers another (`['a.>', 'a.1']`, `['>', 'c.1']`) or one given twice is refused with err_code 10138 ("consumer subject filters cannot overlap") by 2.10.29, 2.11.17, 2.12.15 and 2.14.10. Two that only share some keys (`['a.*', '*.1']`) are refused with 10138 by 2.10.29 and 2.11.17, while 2.12.15 and 2.14.10 accept them and deliver a key both match once.

_Verified by: [KeyValueBucketTest](tests/Unit/KeyValueBucketTest.php) (`testKeysSendsOnePatternAsTheSingleFilterSubject`, `testKeysSendsSeveralPatternsAsFilterSubjectsUnderTheBucketPrefix`, `testKeysWithSeveralPatternsFailsWhenTheReplyDropsFilterSubjects`, `testKeysWithSeveralPatternsFailsWhenTheServerRefusesTheCreateOn29`, `testWatchWithSeveralPatternsFailsWhenTheServerRefusesTheCreateOn29`, `testKeysRefusesAnInvalidPatternBeforeSendingAnything`, `testWatchRefusesAnInvalidPatternBeforeSendingAnything`, `testWatchSendsSeveralPatternsAsFilterSubjectsOfOneConsumer`, `testWatchSendsAListOfOnePatternAsTheSingleFilterSubject`, `testATwoPatternWatchRecreatedByItsWatchdogKeepsBothFilters`, `testATwoPatternWatchRecreatedAfterAGapKeepsBothFilters`, `testListKeysPassesItsFilterAndTimeoutOn`); live: [JetStreamIntegrationTest](tests/Integration/JetStreamIntegrationTest.php) (`testJetStreamKeyValueKeysWithKeyPatterns`, `testJetStreamKeyValueWatchOfTwoKeyPatterns`)._

#### Removing old delete markers

`delete()` and `purge()` leave a marker in the bucket's stream (`KV-Operation: DEL` or `PURGE`), and a marker without a TTL stays there until the bucket's `max_age` removes it. A bucket whose keys come and go (sessions, locks, per-job state) keeps one record per key it has ever deleted: `keys()` and `watch()` replay them, and they count against `max_msgs`, `max_bytes` and the stream's subject count. `purgeDeletes()` removes them, as nats.go's and nats.java's `PurgeDeletes()` do:

```php
// Markers older than 30 minutes go, with the revisions under them. Younger ones stay, and lose only the
// revisions under them.
$removed = $kv->purgeDeletes()->await();

$removed = $kv->purgeDeletes(3600)->await();   // keep the markers younger than an hour
$removed = $kv->purgeDeletes(-1)->await();     // remove every marker, whatever its age
```

The call replays the latest record of every key, headers only, as `keys()` does, and sends one `STREAM.PURGE` per key whose latest record is a marker (`DEL`, `PURGE`, or one the server wrote with `Nats-Marker-Reason`), one at a time. The threshold, `$olderThanSeconds`, is a number of seconds (not a duration string). A marker younger than a positive threshold keeps itself and loses only the revisions under it, so that a watcher still sees a delete that just happened. `0` or a negative number removes every marker, with what is under it. `null` is 1800 (30 minutes, nats.go's default); unlike nats.go, `0` is not the default. A marker's age is the client's clock minus the server's store timestamp, so clock skew between the two shifts it. The second parameter bounds the replay as the progress timeout of `keys()` does.

Records written after the call read the bucket are never removed. A marker is purged up to its own stream sequence: an old one at `seq` = the marker's sequence + 1, a young one at `seq` = the marker's own sequence, so a value put on a key between the replay and its purge survives (nats.go purges an old marker with the subject filter alone, which removes such a value too). A young marker at stream sequence 1 has nothing under it, so it gets no request at all (on nats-server 2.10 and 2.11, `seq: 1` removes every record of the key). The return value is the number of records removed, the sum of the server's `purged` counts, not a number of keys. A purge the server refuses throws its `JetStreamException`: the purges before it stay done, and the rest are not sent.

A handle that fronts a mirror (made by `create()`, `updateBucket()` or `createOrUpdateBucket()` with `mirror`, or by `bind()` to a mirror) is refused with a `JetStreamException` before anything is sent. A purge of the origin does not reach a mirror, so through such a handle the call would clean only the mirror's own copies, and look as if it had worked. Call it on a handle of the origin bucket; the mirror keeps its copies of what it removes. A handle attached to a mirror without `bind()` is not known to be one.

_Verified by: [KeyValueBucketTest](tests/Unit/KeyValueBucketTest.php) (`testPurgeDeletesPurgesAnOldMarkerUpToItsOwnSequence`, `testPurgeDeletesKeepsAYoungMarkerItself`, `testPurgeDeletesSkipsAYoungMarkerAtSequenceOneAndPurgesTheNextOne`, `testPurgeDeletesPurgesAnOldMarkerAtSequenceOne`, `testPurgeDeletesTreatsPurgeAndServerMarkersAsDeleteMarkersAndSkipsLiveKeys`, `testPurgeDeletesKeepsOnlyMarkersYoungerThanAPositiveThreshold`, `testPurgeDeletesReturnsTheSumOfThePurgedCounts`, `testPurgeDeletesThrowsARefusedPurgeAndSendsNoFurtherPurge`, `testPurgeDeletesRefusesAMirrorHandleBeforeSendingAnything`, `testPurgeDeletesThroughTheDomainPrefixFiltersOnTheStoredSubject`, `testPurgeDeletesCountsMarkersAsReplayProgress`); live: [JetStreamIntegrationTest](tests/Integration/JetStreamIntegrationTest.php) (`testJetStreamKeyValuePurgeDeletesRemovesMarkersAndKeepsYoungOnes`, `testJetStreamKeyValuePurgeDeletesSkipsAYoungMarkerAtSequenceOne`)._

#### Mirrored and sourced KV buckets

A bucket can be created with `sources` (copy entries in from other buckets, re-subjected into this
bucket's own prefix per ADR-57) or with `mirror` (a read replica that writes through to the origin).
Bucket names are translated to their backing `KV_`-prefixed streams for you. The `bucket` alias is
always prefixed, so `['bucket' => 'KV_x']` means the bucket literally named `KV_x`; an explicit
`name` (or a bare string entry) follows the nats.go convention of being used as-is when it already
starts with `KV_`. Supply your own `subject_transforms` to source a non-KV stream verbatim.
Such a bucket gets nats.go's duplicate window, 2 minutes or the `ttl` when that is shorter, unless you
pass `duplicate_window`: the server fills one in for neither a mirror nor, since 2.14, a stream with
sources, and nats.go's `CreateKeyValue` and `nats kv add` always send it. A mirror bucket's create and
update go out without a `subjects` key, as nats.go and `nats kv add` send them, and a create is sent
once more with `"subjects":[]` when the server answers 10058, for mirror buckets that earlier releases
made (#401; [Changing a bucket's config](#changing-a-buckets-config)).

Mirror routing lives on the handle: the instance that ran `create()`, `updateBucket()` or
`createOrUpdateBucket()` resolves it automatically, but
any other handle for the same bucket, including a fresh `keyValue()` in the same process, must call
`bind()` first. `bind()` reads `STREAM.INFO` and resolves the read and write prefixes, so reads hit
the origin's subjects and writes go through to the origin instead of into a stream that ingests
nothing:

```php
$mirror = $js->keyValue('cfg-replica');
$mirror->bind()->await();   // required on a handle that did not create the bucket

$mirror->put('theme', 'dark')->await();   // written through to the origin bucket
echo $mirror->get('theme')->await()?->value, PHP_EOL;
```

A mirror keeps its records under the origin's subjects, and its handle reads them there, whether the origin is in the same JetStream domain or in another one. When a `subject_transforms` entry of the mirror puts the records under the mirror's own prefix (`$KV.cfg-replica.>`), the handle reads them there instead. The mirror follows its origin in the background, so a read through it right after a write can miss that write. Mirror the original bucket, not another mirror: a mirror of a mirror holds the records under the first bucket's subjects while its handle asks for the middle one's, so it reads nothing, and a `put()` through it fails with a 503.

Do not give a mirror a `filter_subject` or `subject_transforms` when its origin is in the same domain. The mirror's server also answers the origin's Direct Gets, but it has only what the mirror stores, under the subjects the mirror stores it. So the origin's own `get()` returns `null` for keys that exist, in about half of the calls with one server for both. `mirror_direct: false` does not prevent it: the server sets it to the origin's `allow_direct`. For a copy of some of the keys, or a copy under its own prefix, use `sources`:

```php
$js->keyValue('web-cfg')->create(['sources' => [[
	'bucket' => 'cfg',
	'subject_transforms' => [
		['src' => '$KV.cfg.web.>', 'dest' => '$KV.web-cfg.web.>'],
		['src' => '$KV.cfg.flags.*', 'dest' => '$KV.web-cfg.flags.{{wildcard(1)}}'],
	],
]]])->await();
```

A transform filters and renames in one step. `src` picks records by their subject in the origin, and `dest` is the subject they get in this bucket, so it has to start with `$KV.<bucket>.`. With `'dest' => '$KV.web-cfg.>'` in the first entry, `web.theme` would be stored as `theme`. The first `*` of `src` is `{{wildcard(1)}}` in `dest`, the second `{{wildcard(2)}}`. No `src` of a source may cover another one (err_code 10147). Beside your own transforms a `name` is used as it is, so write `bucket`, or the stream's full name `KV_cfg`: with `'name' => 'cfg'` the create succeeds and the copy stays empty.

A `filter_subject` on a source without `subject_transforms` of its own is refused with a `JetStreamException` before anything is sent, because the client adds a transform to the source and the server takes one or the other. Only a source in another domain with this bucket's own name keeps its `filter_subject`: it needs no transform. Sources need nats-server 2.10 or later: 2.9 drops the transforms, and the bucket's handle finds nothing.

_Verified by: [KeyValueBucketTest](tests/Unit/KeyValueBucketTest.php) (`testMirrorHandleReadsWhereTheMirrorStoresItsRecords`, `testCreateKeyThroughAMirrorHandleOverADeleteMarkerExpectsTheMarkersSequence`, `testCreateMirrorEmptyExternalApiTreatedAsSameDomain`, `testASourceThatGetsTheClientsTransformRefusesAFilterSubject`, `testAFilterSubjectTheClientDoesNotRefuseIsSentAsGiven`); live: [JetStreamIntegrationTest](tests/Integration/JetStreamIntegrationTest.php) (`testJetStreamKeyValueMirrorHandlesReadWhatTheMirrorStores`, `testJetStreamKeyValueSourceTransformsCopyTheKeysTheyPick`)._

`purgeDeletes()` refuses a handle that fronts a mirror (created with `mirror`, or bound to one): call it on the origin bucket ([Removing old delete markers](#removing-old-delete-markers)).

To read a specific historical revision (stream sequence) of a key, use `getRevision()`. It returns `null` when nothing is stored at that sequence or when the sequence belongs to a different key, and throws for a non-positive revision.

_Verified by: [KeyValueBucketTest](tests/Unit/KeyValueBucketTest.php) (`testGetRevisionReturnsEntryAtSequence`, `testGetRevisionReturnsNullForDifferentKey`)._

```php
<?php

declare(strict_types=1);

use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;

$client = new NatsClient(new NatsOptions());
$client->connect()->await();

$kv = $client->jetStream()->keyValue('cfg');

// Load the value of 'theme' as it existed at stream sequence 2.
$historical = $kv->getRevision('theme', 2)->await();
echo $historical?->value ?? '<none>', PHP_EOL;

$client->disconnect()->await();
```

### Object Store Bucket

> 📄 **Runnable example:** [`examples/object-store-bucket.php`](examples/object-store-bucket.php)

_Verified by: [ObjectStoreBucketTest](tests/Unit/ObjectStoreBucketTest.php); [JetStreamIntegrationTest::testJetStreamObjectStoreLifecycle](tests/Integration/JetStreamIntegrationTest.php); [features/jetstream-data/object_store.feature](features/jetstream-data/object_store.feature)._

```php
<?php

declare(strict_types=1);

use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;

$client = new NatsClient(new NatsOptions());
$client->connect()->await();

$store = $client->jetStream()->objectStore('assets');
$store->create()->await();

$stored = $store->put('logo.txt', 'hello-object', ['content-type' => 'text/plain'])->await();
echo $stored->name . PHP_EOL;

$info = $store->info('logo.txt')->await();
echo $info?->digest . PHP_EOL;

$objectData = $store->get('logo.txt')->await();
echo $objectData?->data . PHP_EOL;

$objects = $store->list()->await();
foreach ($objects as $object) {
	echo $object->name . PHP_EOL;
}

$store->delete('logo.txt')->await();
$store->deleteBucket()->await();
$client->disconnect()->await();
```

`info()` and `get()` return `null` for an object with no record, and `get()` also for a deleted one. A store whose stream does not exist, never created or deleted since the handle was made, fails `info()`, `get()`, `getToCallback()`, `list()`, `watch()`, `getStatus()`, `updateMeta()` and `addLink()` with a `JetStreamException` with code 404 and err_code 10059 (`ApiErrCode::STREAM_NOT_FOUND`, "stream not found").

_Verified by: [ObjectStoreBucketTest](tests/Unit/ObjectStoreBucketTest.php) (`testInfoFallbackFailsWhenTheStoreDoesNotExist`, `testGetFailsWhenTheStoreDoesNotExist`); live: [JetStreamIntegrationTest](tests/Integration/JetStreamIntegrationTest.php) (`testJetStreamObjectStoreReadsOfAStoreThatDoesNotExistFail`)._

A `TimeoutException` or a `ConnectionException` from `put()` or `putStream()` means that the outcome is unknown: the server may have stored the object's meta record, or not. `info()` says which revision the name holds, and chunks that no meta names may be left behind, the new upload's when the meta was not stored, the previous revision's when it was. The upload purges its own chunks only when the meta certainly was not stored: the server refused it (an error answer, a no-responders 503, a permission refusal) or it could not be encoded. Up to 2.40.0 a timeout or a lost connection purged them too, and a meta the server had stored then named chunks that no longer existed, so `get()` of the name failed (#325). Overwrites and `delete()` purge the previous revision's chunks as a best effort: a purge or a lookup of the previous revision that fails, times out or loses its connection no longer fails a write that was stored, and the lookup has its answer before the new meta is written, so `delete()` and an overwrite with an empty object purge those chunks too (they used to read the new record and leave them). The last writer of a name wins, also when others write it while an upload (`put()`, `putStream()`, `putFast()`, `putStreamFast()`) or a `delete()` runs: the meta record is written over the revision the call read, over the newer one when the server refuses that, and only the chunks of the record it replaced are purged, so an object that another client renamed in between keeps its content (#424). This needs every writer of the bucket to work this way: an upload or a `delete()` by version 2.52.6 or older of this client, or by nats.go (v1.56.0: [Put](https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/object.go#L803-L805), [Delete](https://github.com/nats-io/nats.go/blob/v1.56.0/jetstream/object.go#L974-L976)), purges the chunks of the record it read at its start, so it can still take the content of an object that is renamed while it runs. On a replicated bucket the pauses before this client writes again can add up to 0.9 s when others write the same name. A call does not fail because others write the name: after nine refused writes the tenth expects no revision. After that write, or when a lookup of the name failed, nothing is purged and chunks that no meta names can be left behind.

_Verified by: [ObjectStoreBucketTest](tests/Unit/ObjectStoreBucketTest.php) (`testAnUploadWhoseMetaGetsNoAnswerPurgesNothing`, `testAnUploadWhoseMetaIsRefusedPurgesOnlyTheNewChunks`, `testAPutWhosePurgeOfThePreviousRevisionGetsNoAnswerReturnsTheObject`, `testAPutWhoseLookupGetsNoAnswerReturnsTheObjectAndPurgesNothing`, `testThePreviousRevisionIsReadBeforeTheNewMetaIsWritten`, `testAnUploadOrDeleteWritesOverTheRevisionItsLookupRead`, `testARefusedUploadOrDeleteWritesOverTheRecordItReadsNext`, `testAnUploadOrDeleteThatReadsItsOwnRecordPurgesNothing`, `testTheTenthWriteOfAnUploadOrDeleteExpectsNoRevision`, `testAnUploadOrDeleteWhoseLookupFailsExpectsNoRevision`, `testAnUploadOrDeleteWhoseSecondLookupFailsExpectsNoRevision`, `testAnUploadOrDeleteWaitsForAWriteThatIsNotStoredYet`, `testAnUploadOrDeleteThrowsAnyOtherRefusalOfTheWriteAtOnce`); live: [JetStreamIntegrationTest](tests/Integration/JetStreamIntegrationTest.php) (`testJetStreamObjectStoreDeleteAndEmptyOverwritePurgeThePreviousChunks`), [ClientParityIntegrationTest](tests/Integration/ClientParityIntegrationTest.php) (`testObjectStoreRenameDuringAnUploadOfTheOldNameKeepsTheRenamedObject`, `testObjectStoreRenameDuringADeleteOfTheOldNameKeepsTheRenamedObject`, `testObjectStorePutDuringAPutOfTheSameNameLeavesNoChunksBehind`)._

Buckets and objects support extra management operations. `seal()` makes a bucket permanently read-only (irreversible). `addLink()` / `addBucketLink()` create link objects pointing at another object or a whole bucket. `updateMeta()` renames an object and/or replaces its metadata WITHOUT re-uploading its bytes (the stored chunks are kept by NUID). It works on objects, links and bucket links, and keeps everything else in the stored record: the link, the description, the headers and the chunk size, also the ones that nats.go or the `nats` CLI wrote.

`updateMeta()` does not write over a record it has not read: each of its writes expects the revision it read, so another client's write of the same name in between is not overwritten with the older record. A re-tag is applied to the newer record, so a `put()` that came in between keeps its content. An object deleted in between fails with code 404. A rename onto a name that was taken in between is refused ("Cannot rename to an existing object"). After 10 refused writes the call throws the server's error. On a replicated bucket the server answers err_code 10164 while another write of the name is not stored yet; the call then pauses before it reads again, longer after each refused write, so it can wait up to 0.9 s. A rename fails with err_code 10071 (or 10164 on a replicated bucket) when the old name changed while it ran: the old name keeps its newer record, the new name is left deleted, and the call can be repeated. A rename by a user who may not publish the old name's record is taken back in the same way and throws a `PermissionViolationException`. A `TimeoutException` or a `ConnectionException` means that the outcome is unknown: `info()` of the names says what was stored. Between the two writes of a rename both names share the chunks, so when two other calls change both names in that time, such as a `delete()` of the new name and then a re-tag of the old one, the object can still be lost.

`addLink()` and `addBucketLink()` refuse the name of a live object. The name of a deleted object or
link is free (ADR-20), and re-pointing an existing link is allowed. nats.go's own `AddLink` still
refuses the name of a deleted object. Each link has a NUID of its own, so nats.go and the `nats` CLI
read and delete the links this client makes. A name that is taken while the call runs is refused too: the link is
written over the revision that was checked, and when the server refuses that, the name is checked again. After 10
refused writes the call throws the server's error. On a replicated bucket the pauses between those writes can add up to
0.9 s.

_Verified by: [ObjectStoreBucketTest](tests/Unit/ObjectStoreBucketTest.php) (`testSeal`, `testAddLink`, `testAddBucketLink`, `testAddLinkRejectsExistingLiveObject`, `testAddBucketLinkRejectsExistingLiveObject`, `testALinkTakesTheNameOfADeletedRecord`, `testEveryLinkGetsANuidOfItsOwn`, `testADeletedLinkReadsAsNull`, `testDeleteOfALinkPublishesThePlainTombstone`, `testUpdateMetaRenamesPreservingNuid`, `testUpdateMetaReplacesMetadataInPlace`, `testUpdateMetaRenamesALinkAsALink`, `testUpdateMetaRenameChangesOnlyTheNameAndTheTime`, `testUpdateMetaWritesOverTheRevisionItRead`, `testUpdateMetaAppliesTheChangeToTheNewerRecordAfterARefusedWrite`, `testUpdateMetaThrows404WhenTheObjectWasDeletedMeanwhile`, `testUpdateMetaThrowsTheServersErrorAfterTenRefusedWrites`, `testUpdateMetaWaitsForAWriteThatIsNotStoredYet`, `testUpdateMetaRenameIsRefusedWhenTheNewNameWasTakenMeanwhile`, `testUpdateMetaRenameTakesTheNewRecordBackWhenTheTombstoneIsRefused`, `testUpdateMetaRenameTakesTheNewRecordBackWhenTheTombstoneIsNotPermitted`, `testUpdateMetaRenameTakesNothingBackWhenTheTombstoneGetsNoAnswer`, `testALinkWritesOverTheRevisionItsCheckRead`, `testALinkIsRefusedWhenTheNameWasTakenMeanwhile`, `testARefusedLinkOfAFreeNameIsWrittenOverTheNewerRecord`, `testALinkRefusedTenTimesThrowsTheServersError`, `testUpdateMetaRetagsAnObjectThatDirectGetDoesNotHaveYet`, `testUpdateMetaRenamesOntoANameThatDirectGetStillHasAnObjectUnder`, `testUpdateMetaRenameReadsWithDirectGetWhenTheLeaderRefuses`, `testUpdateMetaThrowsAnyOtherFailureOfTheLeaderReadWithoutADirectGet`, `testUpdateMetaTakesARecordWithoutANameForNoObject`, `testUpdateMetaRenamesOntoARecordWithoutAName`, `testAddLinkFindsATargetThatDirectGetDoesNotHaveYet`, `testAddLinkRefusesADeletedTargetThatDirectGetStillHas`, `testAddLinkRefusesATargetWhoseRecordHasNoName`, `testAddLinkReadsTheTargetWithDirectGetWhenTheLeaderRefuses`, `testAddLinkThrowsAnyOtherFailureOfTheTargetReadWithoutADirectGet`, `testAddLinkRejectsAnEmptyTargetNameBeforeReadingIt`); live: [ClientParityIntegrationTest](tests/Integration/ClientParityIntegrationTest.php) (`testObjectStoreUpdateMetaKeepsLinksAndDescriptions`, `testObjectStoreLinkTakesTheNameOfADeletedRecord`, `testObjectStoreUpdateMetaKeepsAnUploadThatCameBetweenItsReadAndItsWrite`, `testObjectStoreRenameFailsWhenTheOldNameIsUploadedBeforeItsTombstone`, `testObjectStoreLinkIsRefusedWhenItsNameIsUploadedBeforeItsWrite`), [NatsCliInteropIntegrationTest](tests/Integration/NatsCliInteropIntegrationTest.php) (`testObjectStoreRenameKeepsTheDescriptionAndHeadersNatsCliStored`, `testNatsCliReadsAndDeletesLinksThisClientMade`)._

```php
<?php

declare(strict_types=1);

use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;

$client = new NatsClient(new NatsOptions());
$client->connect()->await();

$store = $client->jetStream()->objectStore('assets');
$store->create()->await();
$store->put('real.bin', 'payload')->await();
$store->put('logo.txt', 'logo')->await();

// Link to another object (optionally in a different bucket).
$store->addLink('shortcut', 'real.bin')->await();

// Link to a whole bucket.
$store->addBucketLink('mirror', 'other-bucket')->await();

// Rename without re-uploading; the stored chunks are preserved by NUID.
$store->updateMeta('logo.txt', 'brand.txt')->await();

// Replace only the metadata bag (no rename, no re-upload).
$store->updateMeta('brand.txt', null, ['team' => 'brand'])->await();

// Make the bucket permanently read-only (irreversible).
$store->seal()->await();

$client->disconnect()->await();
```

#### An object read right after a write

`info()`, `get()`, `getToCallback()` and `list()` read the object's record with Direct Get, so right after a write they can be behind, as Key-Value reads can ([A read right after a write](#a-read-right-after-a-write)). On a bucket with `num_replicas` above 1, `info()` and `get()` right after a `put()` can return `null`. Right after an overwrite or a `delete()` they can still find the older record, and `get()` can then fail with `Incomplete object download`, because that record's chunks are purged already. Nothing is lost, and the same call works a moment later. `put()` returns the `ObjectInfo` it stored, so no read is needed for that.

`updateMeta()` and `addLink()` are not affected (#434): they read the names, and the target of the link, from the leader (`$JS.API.STREAM.MSG.GET.OBJ_<bucket>`). `addLink()` needs that subject for the bucket of the link in any case. For a user who may not publish to that subject, or whose account does not import it, `updateMeta()` and the check of the link's target read with Direct Get. Right after another write such a call can then be refused although the object exists or the new name is free, and `addLink()` can link to a name that was just deleted or renamed away. For a user who may not publish to the subject, the error listener also hears of each refused request.

While the bucket has no leader, both calls fail. Right after the leader's server died, until another server has taken over, they get no answer, wait for the request timeout (`requestTimeoutMs`) and fail with a `TimeoutException`; a longer timeout does not help, a new call does. If too many servers are down for a new leader, they do that for the first seconds, and then fail at once with a `JetStreamException` with code 503.

_Measured once for #429, as for Key-Value, and for #440 (no leader); not covered by a test of this repository._

#### Changing an Object Store bucket's config

`create()` never changes a bucket that exists: one that exists with another config is refused with err_code 10058 ("stream name already in use with a different configuration"). `updateBucket()` changes it (nats.go's `UpdateObjectStore`), and `createOrUpdateBucket()` creates the bucket, or changes it when it exists (nats.go's `CreateOrUpdateObjectStore`). Both take the options of `create()`, an `ObjectStoreConfig` or a raw stream-config array, and build the same stream config from them. `updateBucket()` sends it as `STREAM.UPDATE`; `createOrUpdateBucket()` sends it as `STREAM.CREATE`, and again as `STREAM.UPDATE` when the server answers 10058. (`updateMeta()` changes one object's name or metadata, not the bucket.)

`create()` without a description (none in the `ObjectStoreConfig`, no `description` key in a raw array) accepts a bucket that differs from its options only in its description, and leaves the bucket as it is: one that nats.go or an earlier release of this client made with the same settings (releases before this fix gave every bucket the description "Object Store bucket <name>"). On 10058 it reads the bucket and, when the bucket has a description, sends the same `STREAM.CREATE` once more with that description and nothing else changed. The server judges every other field again, so a bucket with another config, such as another `maxBytes`, is still refused with 10058 and stays as it is. A new bucket gets no description unless you pass one, as with nats.go, so nats.go's `CreateObjectStore` accepts a bucket this client made. A description you pass must match the bucket's.

On nats-server 2.10 and on 2.11.0 to 2.11.8 (2.10.29 and 2.11.8, for example), a bucket that `nats object add` made has an empty `placement` (`{}` in its stored config) in natscli 0.0.31 to 0.5.2, also when made without `--cluster` or `--tags`, and the client sends none: `create()` of such a bucket is refused with err_code 10058 and changes nothing, since the description fallback above reads back only the description, not `placement`. The way round is `create(['placement' => ['cluster' => '']])` or `new ObjectStoreConfig(placement: ['cluster' => ''])`, spelled exactly like that: an empty array (`'placement' => []`) goes out as a JSON array and the server refuses it with err_code 10025 ("invalid JSON"), and an empty `tags` list (`['tags' => []]`) still gets 10058. The reverse fails the same way on those servers: `nats object add` of a bucket `create()` made is refused, as it is for a bucket nats.go's `CreateObjectStore` made, since neither sends a placement either. If the CLI has to accept a bucket this client made, make it with `['placement' => ['cluster' => '']]`; after that, nats.go's `CreateObjectStore` and a plain `create()` without that option no longer accept it either. `updateBucket()` and `createOrUpdateBucket()` without that option remove the empty placement from such a bucket: after that, `create()` accepts it and `nats object add` does not. nats-server 2.11.9 and later (2.11.9, 2.11.17, 2.12.15, 2.14.10 and 2.15.3, for example) drop an empty placement from the stored config, also from buckets made before the upgrade, so a bucket on one of those servers needs nothing, in either direction.

```php
use IDCT\NATS\JetStream\ObjectStore\ObjectStoreConfig;

$store->create(new ObjectStoreConfig(ttlSeconds: 60))->await();

// Later: keep objects for an hour, cap the bucket at 1 MiB and compress it.
$store->updateBucket(new ObjectStoreConfig(
	ttlSeconds: 3600,
	maxBytes: 1_048_576,
	compression: 's2',
	description: 'brand assets',
))->await();

// Where the bucket may not exist yet:
$store->createOrUpdateBucket(new ObjectStoreConfig(ttlSeconds: 3600, maxBytes: 1_048_576, compression: 's2'))->await();
```

The options are the bucket's whole config, not a patch, as in nats.go: an option left out goes back to `create()`'s default (no TTL, no size limit, no compression, no description: an update without one clears the bucket's, the default description an earlier release gave it included), and a raw option given to `create()` but not to the update, such as `metadata`, is removed. Pass every option the bucket should keep. `updateBucket()` of a bucket that does not exist fails with err_code 10059 ("stream not found") and creates nothing. The server judges what may change. It refuses the rest with a `JetStreamException` that carries its err_code, and the bucket stays as it was: for example another `storage` with 10052, and so an update of a bucket created with `storage: 'memory'` must pass it again (left out, it asks for file storage, the default, and is refused with 10052). A sealed bucket refuses every update with 10052 and stays sealed, with or without `sealed: true` in the options.

Fast ingest: on nats-server 2.14 and later, an update without `allowBatched: true` (or the option `allow_batched`) of a bucket that has the flag turns it off, and `putFast()` and `putStreamFast()` are then refused with err_code 10205. Pass the flag in every update of a bucket that uploads with them ([Object Store Fast-ingest Uploads](#object-store-fast-ingest-uploads)).

_Verified by: [ObjectStoreBucketTest](tests/Unit/ObjectStoreBucketTest.php) (`testUpdateBucketSendsTheConfigCreateSendsAsOneStreamUpdate`, `testUpdateBucketSendsTheWholeConfigNotAPatch`, `testCreateOrUpdateBucketSendsTheSameConfigAsStreamUpdateWhenTheBucketExists`, `testCreateOrUpdateBucketOfANewBucketSendsOnlyTheCreate`, `testUpdateBucketOfAMissingBucketPassesTheServers10059OnAndSendsNothingElse`, `testCreateOfABucketThatDiffersOnlyInItsDescriptionSendsTheCreateOnceMoreWithThatDescription`, `testCreateOfABucketThatDiffersInMoreThanItsDescriptionThrowsTheSecondRefusal`, `testCreateWithADescriptionOfItsOwnThrowsTheRefusalWithoutALookup`, `testCreateOfABucketWithoutADescriptionThrowsTheRefusalAfterTheLookup`, `testCreateWhoseLookupIsRefusedThrowsTheFirstRefusal`, `testCreateAndUpdateBucketWithoutADescriptionSendNone`); live: [JetStreamIntegrationTest](tests/Integration/JetStreamIntegrationTest.php) (`testJetStreamObjectStoreUpdateBucketChangesTheConfigAndTheBucketStaysWritable`, `testJetStreamObjectStoreUpdateBucketWithAnotherStorageIsRefused`, `testJetStreamObjectStoreUpdateBucketOfASealedBucketIsRefused`, `testJetStreamObjectStoreCreateAcceptsABucketNatsGoMade`, `testJetStreamObjectStoreCreateAcceptsABucketAnEarlierReleaseMadeAndKeepsItsDescription`, `testJetStreamObjectStoreNatsGosCreateAcceptsABucketCreateMade`, `testJetStreamObjectStoreCreateOfABucketAnEarlierReleaseMadeWithAnotherSizeLimitIsRefused`), [FastIngestIntegrationTest](tests/Integration/FastIngestIntegrationTest.php) (`testUpdateBucketWithoutAllowBatchedTurnsFastIngestOffAndWithItBackOn`)._

#### Watching an Object Store bucket

> 📄 **Runnable example:** [`examples/object-store-watch.php`](examples/object-store-watch.php)

`watch()` reports object metadata changes (puts, deletes, link creation) as they happen. Without
options it delivers only updates published after the watch starts; pass an `ObjectStoreWatchOptions`
to replay the current metadata of every existing object first, take full history, or go
updates-only. Like the KV watch it rides an ordered consumer, so a reconnect window or a reaped
consumer is replayed rather than lost, also before the first update, and it requests an idle heartbeat
by default (tune it with `ObjectStoreWatchOptions::$idleHeartbeat`). Stop it with
`stopOrderedConsumer()`:

```php
$store = $js->objectStore('assets');

$sid = $store->watch(static function (ObjectInfo $info): void {
	echo $info->name . ' changed' . PHP_EOL;
}, options: new ObjectStoreWatchOptions(idleHeartbeat: 10_000_000_000))->await();

// ... drive delivery with processIncoming() ...

$js->stopOrderedConsumer($sid)->await();
```

Object names are base64url-encoded into the metadata subject, so a watch pattern is either `>` (all
objects) or one exact name. A pattern containing `*` or `>` in any other position is rejected,
because it can never match an encoded name. If an object's own name legitimately contains those
characters, pass `exactName: true` to watch it:

```php
$sid = $store->watch($handler, 'report>2024', exactName: true)->await();
```

### Object Store Streaming to Callback

> 📄 **Runnable example:** [`examples/object-store-streaming-to-callback.php`](examples/object-store-streaming-to-callback.php)

The chunks are pulled in batches of at most 64, sized to the link: the first asks for about 512 KiB, and each later one for what the speed of the one before brings in 2 seconds, at most twice as many chunks. The callback has 5 minutes for each batch, counted from the request for that batch, so the transfer counts too. A lower `consumer_limits.inactive_threshold` on the bucket's stream is the limit instead. After that the download fails with a `JetStreamException` with code 503. A pull that meets no responder, as the first one of a download can on a cluster, is sent again with pauses of up to 1.35 s in all (#436), so the 503 of a consumer that is gone comes that much later. A link too slow to bring 512 KiB in 11 seconds (about 0.4 Mbit/s), or one chunk if that is larger, still ends in `Incomplete object download`.

_Verified by: [ObjectStoreBucketTest](tests/Unit/ObjectStoreBucketTest.php) (`testGetToCallbackInvokesCallbackOncePerChunk`, `testGetToCallbackInvokesCallbackOnceForSingleChunkObject`, `testADownloadCreatesItsConsumerWithAnInactiveThresholdOfFiveMinutes`, `testADownloadWhoseThresholdIsAboveTheStreamsLimitCreatesItsConsumerWithoutOne`, `testADownloadWhoseConsumerIsRefusedForAnotherReasonSendsOneCreate`, `testADownloadWhoseSecondCreateIsRefusedTooSendsNoThird`, `testADownloadStartsWithASmallPullAndDoublesItOnAFastLink`, `testADownloadAsksForLessWhenABatchArrivesSlowly`, `testASlowChunkCallbackDoesNotShrinkTheNextPull`, `testADownloadPullsTheRestAfterTheServerCutsAPullShort`, `testADownloadSendsARefusedPullAgainUntilItIsServed`, `testADownloadWhosePullIsRefusedTenTimesFailsWithThe503`, `testADownloadCountsTheRefusalsAnewAfterAServedPull`, `testADownloadHandsAChunkThatIsSentAgainToTheCallbackOnce`, `testTheNextDownloadBatchFollowsTheSpeedOfTheLastOne`); live: [JetStreamIntegrationTest](tests/Integration/JetStreamIntegrationTest.php) (`testJetStreamObjectStoreDownloadSurvivesACallbackSlowerThanFiveSeconds`, `testJetStreamObjectStoreDownloadFromABucketWithALowerConsumerLimit`); [features/jetstream-data/object_store.feature](features/jetstream-data/object_store.feature)._

```php
<?php

declare(strict_types=1);

use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;

$client = new NatsClient(new NatsOptions());
$client->connect()->await();

$store = $client->jetStream()->objectStore('assets');
$store->create()->await();
$store->put('logo.txt', 'hello-object')->await();

// getToCallback streams the object chunk-by-chunk: the callback is invoked once per stored
// chunk as it is downloaded (the whole object is never buffered in memory), and the SHA-256
// digest is verified incrementally after the final chunk.
$info = $store->getToCallback('logo.txt', static function (string $chunk): void {
	echo $chunk;
})->await();

echo PHP_EOL;
echo $info?->name . PHP_EOL;

$store->deleteBucket()->await();
$client->disconnect()->await();
```

### Object Store Streaming Upload

> 📄 **Runnable example:** [`examples/object-store-streaming-upload.php`](examples/object-store-streaming-upload.php)

_Verified by: [ObjectStoreBucketTest](tests/Unit/ObjectStoreBucketTest.php) (`testPutStreamReChunksAndComputesDigestIncrementally`, `testPutStreamReChunksLargeBlockAcrossManyChunks`); [JetStreamIntegrationTest](tests/Integration/JetStreamIntegrationTest.php) (`testJetStreamObjectStorePutStreamRoundTrip`)._

```php
<?php

declare(strict_types=1);

use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;

$client = new NatsClient(new NatsOptions());
$client->connect()->await();

$store = $client->jetStream()->objectStore('assets');
$store->create()->await();

// putStream() pulls the object's bytes from a producer callback (return the next block, or null at
// end of stream), so the whole payload is never held in memory. Blocks of any size are re-chunked to
// the bucket's chunk size, published in bounded in-flight windows, and the SHA-256 digest is computed
// incrementally - the streaming counterpart to getToCallback().
$handle = fopen('/path/to/large.bin', 'rb');
$info = $store->putStream('large.bin', static function () use ($handle): ?string {
	$block = fread($handle, 1 << 16);

	return ($block === '' || $block === false) ? null : $block;
})->await();
fclose($handle);

echo $info->size . ' bytes in ' . $info->chunks . ' chunks' . PHP_EOL;

$store->deleteBucket()->await();
$client->disconnect()->await();
```

#### Upload window

`put()` and `putStream()` publish an object's chunks in windows: up to the bucket handle's upload window of chunks
are published, then all their acknowledgements are awaited before the next ones are published. The window is 16
chunks by default (`ObjectStoreBucket::DEFAULT_UPLOAD_WINDOW`). Set it per handle, from 1 to 64
(`ObjectStoreBucket::MAX_UPLOAD_WINDOW`), with the second argument of `objectStore()`, for example
`objectStore('assets', 64)`, or with the `uploadWindow` argument of the `ObjectStoreBucket` constructor. Any other
value is refused with a `JetStreamException` before anything is sent. A handle is cheap, so a caller who wants a
deep window for one large upload can take a second handle for it.

A deeper window pays when the round trip to the server is long: with 16 chunks in flight, the wait for each window's
acknowledgements, not the server, sets the speed. Servers before 2.14 cannot take a [fast-ingest
upload](#object-store-fast-ingest-uploads), so there it is the only way to speed an upload up. On loopback the gain is
small (see the table).

The cost is memory: each chunk in flight takes about 4.5 times the chunk size of PHP memory, about 0.56 MiB with the
default 128 KiB chunk. For `put()` this comes on top of the object itself, which `put()` holds whole.

| | window 16 (default) | window 64 |
| --- | --- | --- |
| `putStream()` 64 MiB, loopback | 0.194 s | 0.161 s |
| `putStream()` 64 MiB, +2 ms round trip | 0.279 s | 0.171 s |
| `putStream()` 64 MiB, +20 ms round trip | 0.950 s | 0.348 s |
| `putStream()` 8 MiB, +20 ms round trip | 0.141 s | 0.072 s |
| `put()` 64 MiB, +20 ms round trip | 0.945 s | 0.361 s |
| `put()` 8 MiB, +20 ms round trip | 0.134 s | 0.066 s |
| PHP memory peak above the upload's start | +9.0 MiB (`put()` and `putStream()`) | +36.1 MiB (`put()`), +36.2 MiB (`putStream()`) |
| whole process peak, `put()` of a 64 MiB object | 78.2 MiB | 105.3 MiB |

Measured on one machine over loopback, with a delay proxy for the longer round trips, against nats-server 2.14.10 on
PHP 8.5 with 128 KiB chunks; the timings are medians of 3 runs. Every 64 MiB upload completed under the default
`memory_limit` of 128M, at windows 16, 32, 48 and 64. Not measured: a real network, TLS, a replicated stream, CPU.

_Verified by: [ObjectStoreBucketTest](tests/Unit/ObjectStoreBucketTest.php) (`testASetUploadWindowStopsPublishingChunksWhenItsFlushFails`, `testObjectStoreHandsItsUploadWindowToTheHandle`, `testTheConstructorRefusesAnUploadWindowOutOfRange`, `testObjectStoreRefusesAnUploadWindowOutOfRange`, `testAnUploadWindowAtEitherEndOfTheRangeIsAccepted`, `testTheOrderCheckSpansWindowsAtWindowOne`); live: [JetStreamIntegrationTest](tests/Integration/JetStreamIntegrationTest.php) (`testJetStreamObjectStoreUploadsAtTheMaximumWindowRoundTrip`)._

### Object Store Fast-ingest Uploads

_Verified by: [ObjectStoreBucketTest](tests/Unit/ObjectStoreBucketTest.php) (against a scripted server: `testAFastUploadAddsEveryChunkButTheLastAndCommitsTheLastInGapModeFail`, `testAStreamedFastUploadHoldsTheLastChunkBackForTheCommit`, `testAFastUploadWhoseCommitGetsNoAnswerSettlesThenPurgesOnce`, `testAProducerThatThrowsMidBatchEndsTheBatchAndPurgesItsChunks`, `testAFastUploadToABucketWithoutAllowBatchedNamesTheBucketAndTheWaysToAllowIt`, `testAFastUploadToAServerBefore214PurgesTheChunkItStoredAsAPlainPublish`, `testAFastUploadWhoseMetaGetsNoAnswerPurgesNothing`, `testEnableFastIngest`, and more), [ObjectStoreConfigTest](tests/Unit/ObjectStoreConfigTest.php) (`testAllowBatchedIsSentOnlyWhenTrue`); live: [FastIngestIntegrationTest](tests/Integration/FastIngestIntegrationTest.php) (against nats-server 2.14 in the second `composer test:e2e` stage: `testAFastUploadIsReadBack`, `testAFastOverwriteLeavesOnlyTheNewChunks`, `testAStreamedFastUploadWhoseProducerThrowsLeavesNothing`, `testAFastUploadToABucketWithoutTheFlagIsRefusedAndStoresNothing`, `testEnableFastIngestOnAnExistingBucketAllowsAFastUpload`, `testUpdateBucketWithoutAllowBatchedTurnsFastIngestOffAndWithItBackOn`; against the 2.12 fixture in the first: `testAFastUploadOnAServerBefore214LeavesNoChunkAndEnableFastIngestIsRefused`)._

`putFast()` and `putStreamFast()` store an object as `put()` and `putStream()` do, but upload its chunks as one
[fast-ingest batch](#fast-ingest-batch-publish) (ADR-50, NATS server 2.14+): every chunk but the last is added to the
batch and the last one commits it, so the chunks are not acknowledged one by one. They are opt-in: `put()` and
`putStream()` are unchanged. Each takes its twin's parameters, then the three settings of `fastPublisher()` with the
same names, defaults and ranges: `flow` (1 to 65535, default 100), `maxOutstandingAcks` (1 to 3, default 2) and
`ackTimeoutMs` (default: the request timeout). A setting out of range fails the upload with a `JetStreamException`
before anything is sent. The gap mode is always `fail`, so the first lost or refused chunk ends the batch and fails the
upload: an object with a chunk missing is of no use. The rest is `put()`'s: the chunk size, the digest, the meta record,
and the previous revision's lookup and purge. An empty object sends no batch, only its meta record. The notices of the
batch that do not end it (a control reply that is not JSON, one of an unknown type) go to the client's `errorListener`.

**The upload window does not apply.** The batch's flow control sets the pace, not the handle's [upload
window](#upload-window). `putFast()` holds the object, as `put()` does, plus about one chunk; `putStreamFast()` holds the
producer's block plus about one chunk, since it holds one chunk back so that the last chunk is the commit.

**When it pays off.** For large objects, and more so at longer round trips. A small upload pays fixed round trips: the
first chunk waits for the batch to start, and the commit for its PubAck. At +20 ms round trip the two modes break even
near 4 MiB, and an object of 2 MiB or less takes one round trip longer than with `put()`. Measured on
[#321](https://github.com/ideaconnect/php-nats-jetstream-client/issues/321) against nats-server 2.14.10, medians of 3
runs in seconds, with a stand-in that sent the same 128 KiB chunks through `fastPublisher()` at its defaults:

| object | round trip | `put()` (window 16) | fast-ingest batch |
| --- | --- | --- | --- |
| 1 MiB | loopback | 0.004 | 0.002 |
| 8 MiB | loopback | 0.025 | 0.014 |
| 64 MiB | loopback | 0.169 | 0.113 |
| 1 MiB | +2 ms | 0.010 | 0.012 |
| 8 MiB | +2 ms | 0.036 | 0.023 |
| 64 MiB | +2 ms | 0.266 | 0.118 |
| 1 MiB | +20 ms | 0.049 | 0.069 |
| 2 MiB | +20 ms | 0.051 | 0.070 |
| 4 MiB | +20 ms | 0.077 | 0.071 |
| 8 MiB | +20 ms | 0.134 | 0.081 |
| 64 MiB | +20 ms | 0.945 | 0.209 |

With these methods over loopback (nats-server 2.14.10, PHP 8.5, 64 MiB, medians of 3): `put()` 0.187 s and `putFast()`
0.104 s, `putStream()` 0.200 s and `putStreamFast()` 0.103 s. The PHP memory peak above the upload's start was +9.0 MiB
for `put()` and `putStream()`, +0.5 MiB for `putFast()` and +0.7 MiB for `putStreamFast()`. Not measured: a real
network, TLS, a replicated stream, objects over 64 MiB, many uploads at once.

**The flag.** The bucket's stream must allow fast-ingest batches (`allow_batched`):

- a new bucket: `create(new ObjectStoreConfig(allowBatched: true))`, or the array option `create(['allow_batched' =>
  true])`. The typed field sends `allow_batched` only when it is true, because a 2.12 server refuses the field whatever
  its value;
- an existing bucket: `enableFastIngest()`, a read-modify-write of the stream config as `seal()` does, returning the
  updated `StreamInfo`. `create()` with the flag on an existing bucket is refused (err_code 10058, the stream exists
  with a different configuration). Or `updateBucket()` with `allowBatched: true` and the rest of the bucket's options
  ([Changing an Object Store bucket's config](#changing-an-object-store-buckets-config)): its options are the whole
  config, so on 2.14 and later an update without `allowBatched: true` turns the flag off again, and fast uploads are then
  refused with err_code 10205.

On 2.14 and later, a fast upload into a bucket without the flag fails with a `JetStreamException` (code 400, err_code
10205) that names the bucket and these ways to set the flag; the server's error is its previous exception, and nothing
is stored.

**Older servers.** `create()` with the flag on 2.10 and 2.11 creates the stream without it, then throws an
`UnsupportedFeatureException`; 2.12 refuses the flag (err_code 10025) and creates no stream. `enableFastIngest()` throws
an `UnsupportedFeatureException` on 2.10 to 2.12 and leaves the stream as it was. A fast upload there throws an
`UnsupportedFeatureException` and leaves nothing behind: the server stored the first chunk as a plain publish, and the
upload purges it.

**The idle limit.** The server abandons a batch that has had no message for its batch timeout (`jetstream { limits {
batch { timeout } } }`, 10 seconds by default). A `putStreamFast()` producer that takes longer than that for one block
fails the upload with err_code 10208. There is no keep-alive ping.

**A failed upload** ends its batch with `settle()`, then purges the chunks stored under the new object's NUID, and
throws its own error, whatever `settle()` returned or threw. A producer's own exception is among them: it ends the
batch and its chunks are purged. When `settle()` returns, the server has handled every chunk sent, so the purge does
not race a chunk still on its way. When the server does not answer, the commit's wait and `settle()`'s each take up to
the ack timeout, so the upload throws after up to twice the ack timeout (about 0.4 s at `ackTimeoutMs: 200`), and the
purge goes out all the same. When the server cannot be reached at all, that purge fails too, and the chunks the server
stored stay under a NUID that no meta record names, as after a failed `put()`. The meta step is `put()`'s: a meta
record whose outcome is unknown (a `TimeoutException`, a `ConnectionException`) purges nothing and is rethrown, and
any other failure of it purges the new chunks.

```php
<?php

declare(strict_types=1);

use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;
use IDCT\NATS\JetStream\ObjectStore\ObjectStoreConfig;

$client = new NatsClient(new NatsOptions());
$client->connect()->await();

$store = $client->jetStream()->objectStore('videos');
$store->create(new ObjectStoreConfig(allowBatched: true))->await();   // or enableFastIngest() on an existing bucket

$bytes = file_get_contents('/path/to/intro.mp4');
if ($bytes !== false) {
	$info = $store->putFast('intro.mp4', $bytes)->await();
}

$handle = fopen('/path/to/large.bin', 'rb');
$info = $store->putStreamFast('large.bin', static function () use ($handle): ?string {
	$block = fread($handle, 1 << 16);

	return ($block === '' || $block === false) ? null : $block;
}, ackTimeoutMs: 5_000)->await();
fclose($handle);

echo $info->size . ' bytes in ' . $info->chunks . ' chunks' . PHP_EOL;

$client->disconnect()->await();
```

### Services Framework

> 📄 **Runnable example:** [`examples/services-framework.php`](examples/services-framework.php)

_Verified by: [ServiceTest](tests/Unit/ServiceTest.php); [NatsClientIntegrationTest](tests/Integration/NatsClientIntegrationTest.php) (`testServiceDiscoveryAndEndpoint`, `testServiceMultipleEndpoints`, `testServiceGroupedEndpointsHierarchy`, `testServiceEndpointsLoadBalanceAcrossInstances`, `testServiceDiscoverySendsEmptyStringNotNull`); [features/services/](features/services/)._

```php
<?php

declare(strict_types=1);

use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;
use IDCT\NATS\Core\NatsMessage;

$serviceClient = new NatsClient(new NatsOptions());
$serviceClient->connect()->await();

$service = $serviceClient->service('echo', '1.0.0', 'Echo demo')
	->addEndpoint('echo', 'svc.echo', static function (NatsMessage $message): string {
		return 'reply:' . $message->payload;
	});

// Handlers can also be provided as objects implementing
// IDCT\NATS\Services\ServiceEndpointHandlerInterface or class-string adapters.

$service->addGroup('svc')->addGroup('v1')->addEndpoint(
	'echo-v1',
	'echo',
	static function (NatsMessage $message): string {
		return 'v1:' . $message->payload;
	},
);

$service->start()->await();

// In another client you can call discovery or endpoint subjects:
// - $SRV.PING.echo
// - $SRV.INFO.echo
// - $SRV.STATS.echo
// - $SRV.SCHEMA.echo
// - svc.echo

$service->drain()->await();
$serviceClient->disconnect()->await();

// Optional runtime helper: start + process loop + drain on timeout.
// $service->run(timeoutSeconds: 30.0)->await();
```

The version of a service is a SemVer 2.0.0 string (ADR-32), so a calendar version is written without leading zeros:
`2026.1.5`, not `2026.01.05`.

By default every endpoint subscribes in a queue group, so the instances of a service share its requests: each request
goes to one instance. The default queue group is `q`, as in the NATS micro spec; `null` or `''` means no queue group, so
every instance answers every request (fan-out, for example a cache-invalidation or a status service). As in ADR-32, a
queue group can be set at three levels: on the service (`$client->service(..., queueGroup: 'v2')` or
`new Service(..., queueGroup: 'v2')`), on a group (`addGroup('orders', 'orders-workers')`, on the service or on a
group), and on an endpoint (`addEndpoint(..., queueGroup: 'audit')`). A level that sets none uses its parent's: an
endpoint takes its group's, a nested group its group's, and an endpoint or a group added to the service takes the
service's. "No queue group" passes down the same way, and a level below that sets a name of its own keeps it. "Not set"
is `Service::INHERIT_QUEUE_GROUP`, the default of `addGroup()` and `addEndpoint()`; given to the service it means `q`.
It contains whitespace, so it can never be a queue name, while an explicit `'q'`, `null` or `''` keeps its meaning at
every level. A queue group is checked at the call that gives it (`service()`, `new Service()`, `addGroup()` and
`addEndpoint()`, on the service or on a group): one that contains whitespace is not a queue name (ADR-6), and the call
throws an `\InvalidArgumentException` before anything is stored. `$SRV.INFO`, `$SRV.STATS` and `statsSnapshot()`
report the queue group each endpoint resolved to.

_Verified by: [ServiceTest](tests/Unit/ServiceTest.php) (`testServiceQueueGroupReachesEveryEndpointBelowIt`, `testGroupQueueGroupOverridesTheServiceAndPassesToNestedGroups`, `testEndpointQueueGroupOverridesItsGroupAndTheService`, `testNoQueueGroupOnTheServicePassesDownToEndpointsThatSetNone`, `testNoQueueGroupOnAGroupPassesDownToItsEndpointsAndNestedGroups`, `testNoQueueGroupOnAnEndpointOverridesANamedServiceAndGroup`, `testExplicitDefaultQueueGroupIsNotTakenForNotSet`, `testNothingSetAnywhereGivesTheDefaultQueueGroup`, `testInheritQueueGroupOnTheServiceGivesTheDefaultQueueGroup`, `testInheritQueueGroupCanNeverBeAQueueName`, `testServiceWithAQueueGroupThatHasWhitespaceThrowsAtTheCall`, `testQueueGroupWithWhitespaceThrowsAtTheCallAndStoresNothing`, `testInfoAndStatsReportTheResolvedQueueGroups`, `testAddEndpointOnAStartedServiceSubscribesWithTheResolvedQueueGroup`); [NatsClientIntegrationTest::testServiceAndGroupQueueGroupsDecideWhichInstancesAnswer](tests/Integration/NatsClientIntegrationTest.php)._

```php
<?php

declare(strict_types=1);

use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;
use IDCT\NATS\Core\NatsMessage;

$client = new NatsClient(new NatsOptions());
$client->connect()->await();

// Every instance of this service answers every request: no queue group on the service...
$service = $client->service('cache', '1.0.0', queueGroup: null)
	->addEndpoint('invalidate', 'cache.invalidate', static fn (NatsMessage $message): string => 'ok');

// ...except in this group, whose instances share the requests in the queue group "cache-stats".
$service->addGroup('cache.stats', 'cache-stats')
	->addEndpoint('hits', 'hits', static fn (NatsMessage $message): string => '42');

$service->start()->await();
```

Services expose runtime helpers: `statsSnapshot()` returns the current `io.nats.micro.v1.stats_response` array (per-endpoint `num_requests` / `num_errors` / `last_error` / `processing_time` / `average_processing_time`) with `null` for an endpoint's `queue_group` when it has none and for `last_error` before the endpoint has failed, `reset()` zeroes those counters, and `withRequestValidator()` enables opt-in per-request validation for endpoints declared with a `schema`. The validator receives the message and the endpoint schema and returns `null` to accept or a string rejection reason (which becomes a `VALIDATION_ERROR` error reply). A validator that throws is answered like a handler that throws: the requester gets a `HANDLER_ERROR` reply without the exception's text, which the endpoint keeps as its `last_error` and counts in `num_errors` (a `ServiceError` it throws is sent as chosen). ADR-32 types `description`, `queue_group` and `last_error` as strings, so the `$SRV.INFO` and `$SRV.STATS` wire replies send `""` instead of `null` for a service without a description and for an endpoint without a queue group or without an error yet (#349).

_Verified by: [ServiceTest](tests/Unit/ServiceTest.php) (`testStatsIncludeDetailedMetrics`, `testResetClearsStats`, `testRequestValidatorCanRejectRequests`, `testRequestValidatorThatThrowsIsAnsweredLikeAHandlerThatThrows`, `testRequestValidatorThatThrowsAServiceErrorGetsTheReplyItChose`, `testInfoSendsEmptyStringForNullDescriptionAndQueueGroup`, `testStatsSendsEmptyStringForNullQueueGroupAndLastError`, `testDiscoveryKeepsTheStringZeroUnchanged`, `testDiscoveryLeavesOtherNullsAndOtherRepliesAlone`, `testStatsSnapshotKeepsNullForNoQueueGroupAndNoError`)._

```php
<?php

declare(strict_types=1);

use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;
use IDCT\NATS\Core\NatsMessage;

$client = new NatsClient(new NatsOptions());
$client->connect()->await();

$service = $client->service('echo', '1.0.0')
	->withRequestValidator(static function (NatsMessage $message, array $schema): ?string {
		// Return null to accept, or a string describing why the request is rejected.
		return $message->payload === '' ? 'payload must not be empty' : null;
	})
	->addEndpoint('echo', 'svc.echo', static fn (NatsMessage $message): string => $message->payload, schema: ['type' => 'object']);

$service->start()->await();

// Inspect live counters.
$stats = $service->statsSnapshot();
echo $stats['endpoints'][0]['num_requests'] . PHP_EOL;

// Zero the runtime statistics.
$service->reset();

$service->drain()->await();
$client->disconnect()->await();
```

`run()` reads the client's shared connection, so its loop delivers the messages of every subscription on it,
not only the service's. A handler that throws during such a read - another subscription's - is reported
through the `errorListener` and logged at error level, the messages the read brought behind it are still
delivered, and the loop serves on without backing off. The same goes for a handler that throws a
`CancelledException`: only `run()`'s own timeout or cancellation stops the loop, or a connection closed for
good. A handler that awaits the very cancellation you pass to `run()`, and is still waiting when it fires,
therefore reports that `CancelledException` too. An endpoint handler's own exception never gets this far: it
becomes a `HANDLER_ERROR` reply. The loop's read also delivers what another read has queued and not yet
reached, instead of waiting for the server to send more: the messages behind a handler that awaits in
another fiber's delivery, or the rest of a subscription whose handler threw in your own `processIncoming()`
(see [Handler Failures](#handler-failures)). Not while a `disconnect()` is closing the connection: that is
the close's to discard. A read that receives anything during the close, the loop's or any other, still
delivers it with what it received. `drain()` reports such a handler as well, and its flush reads on to the
`PONG` that confirms the server has processed the `UNSUB`s.

A service can end in three ways:

- `drain()` is the graceful one. It unsubscribes everything, answers every request the client has already received,
  the ones queued behind a running handler included, then calls the `onDone()` handler and returns. That takes at most
  one request timeout (`requestTimeoutMs`, 10 s by default).
- `run()` ends with a `drain()` when its timeout or cancellation ends the loop, so a worker that cancels it on `SIGTERM`
  loses no request. It can therefore return up to one request timeout later than it was told to, while requests are
  waiting or the server does not answer: leave room for that in a supervisor's kill timeout.
- `stop()` ends at once. The requests already received and not yet handed to a handler are discarded, and their senders
  time out.

If your handlers can outlast the request timeout, call `$client->drain()` next: it gives what is left another request
timeout, while `disconnect()` discards it. An endpoint handler may await the `drain()` of its own service: that call
does not wait for the requests queued behind the handler, which are answered once it has returned. What ends next waits
for them: `run()`, or another `drain()`.

The handler of another subscription, a control message for example, or of a pull consumer may await the service's
`drain()` too, also while `$client->drain()` runs that handler. Two cases to avoid:

- Your endpoint handlers make requests of their own. The read that waits for such a reply can be the one that delivers
  the control message: the endpoint then waits for your handler, and your handler for the endpoint. The `drain()` ends at
  its limit, and the request can time out. Start the `drain()` there without awaiting it, or cancel `run()` instead.
- A handler, an endpoint's included, awaits an `async()` that awaits the `drain()`. The service knows a handler by its
  fiber, so it cannot tell, and the `drain()` can wait for that handler until its limit. Await it in the handler itself.

_Verified by: [ServiceDrainTest](tests/Unit/ServiceDrainTest.php), [PullConsumerClientDrainTest](tests/Unit/PullConsumerClientDrainTest.php) (`testAHandlerInTheDrainsHandOverMayAwaitTheDrainOfAService`); [NatsClientIntegrationTest::testAnInstanceStoppedDuringABurstAnswersWhatItHasReceived](tests/Integration/NatsClientIntegrationTest.php)._

The read of an operation - a `request()`, a JetStream call, a polling queue - reports another
subscription's handler that throws in the same way, delivers the rest and completes (see
[Handler Failures](#handler-failures)), so a `request()` that an endpoint handler makes gets its reply even
when its read delivers to such a handler. With `handlerErrorsFailOperations: true` it fails with that
handler's exception instead, as before that option existed, and the endpoint then answers its requester with
a `HANDLER_ERROR` reply and records that exception as its `last_error`.

_Verified by: [ServiceTest](tests/Unit/ServiceTest.php) (`testRunReportsASubscriptionHandlerThatThrowsAndReadsOn`, `testRunAnswersARequestReadBehindAMessageWhoseHandlerThrows`, `testRunDoesNotBackOffAfterAHandlerFails`, `testRunReportsAHandlerThatThrowsACancelledExceptionAndServesOn`, `testARequestAnotherFibersReadBringsBehindAThrowingHandlerIsAnsweredBeforeThatReadFails`, `testRunAnswersARequestTheReplayAfterAReconnectBroughtBehindAThrowingHandler`, `testRunStoppedWhileAHandlerAwaitsTheSameCancellationReportsThatHandlersCancelledException`, `testDrainReportsAHandlerThatThrowsDuringItsFlushAndReadsOnToItsPong`), [HandlerFailureDuringOperationTest](tests/Unit/HandlerFailureDuringOperationTest.php) (`testARequestAServiceEndpointMakesCompletesDespiteAnotherSubscriptionsHandlerFailure`), [ServerErrorKeepingConnectionTest](tests/Unit/ServerErrorKeepingConnectionTest.php) (`testYourOwnReadThrowsAfterDeliveringTheOtherSubscriptionsAndAServingReadDeliversTheRemainder`, `testAReadForAServingLoopThatWaitedForAnotherFibersReadDeliversWhatThatReadHasNotReached`), [WaitForReconnectTest](tests/Unit/WaitForReconnectTest.php) (`testAServingReadDeliveringWhatAnotherReadHasNotReachedLeavesTheHandshakeToTheRecovery`), [CloseIntentTest](tests/Unit/CloseIntentTest.php) (`testServingReadDuringADisconnectLeavesWhatAnEarlierReadLeftQueuedToTheClose`), [ReconnectedListenerTest](tests/Unit/ReconnectedListenerTest.php) (`testMessageTheReconnectReadIsNotDeliveredByAServiceLoopWhileTheListenersDisconnectIsUnderWay`, `testMessageTheReconnectReadIsNotDeliveredByAServiceLoopThatWaitedForTheReconnectWhenTheListenerAwaitsItsDisconnect`)._

Endpoints can be added before or after `start()`, also from inside a handler while `run()` serves. An endpoint
subject or a group name the client could never subscribe (whitespace, an empty token, a `>` not last, or `*`/`>`
not occupying a whole token) throws an `\InvalidArgumentException` naming it and the reason at the call that gives
it (`addEndpoint()`, `addGroup()`), before and after `start()`, before anything is stored; wildcards (`svc.*`,
`svc.>`) stay allowed. On a started service `addEndpoint()` also subscribes the new endpoint before it returns, so
it suspends the caller for the `SUB` write. When that subscribe throws (a closed connection), `addEndpoint()`
throws it and the endpoint is not added: `$SRV.INFO` and `$SRV.STATS` list only endpoints that were added, and the
same subject can be added again. An endpoint added while `start()` is subscribing is subscribed by that `start()`.
During and after `stop()` or `drain()`, `addEndpoint()` only stores the endpoint, and the next `start()` subscribes
it with the others; nothing it adds stays subscribed while the service is stopped. A `start()` called before a
`stop()` or `drain()` has ended returns at once and subscribes nothing: await the stop, then start again. A
`start()` called while another `start()` is still subscribing subscribes nothing of its own: it returns that
`start()`'s `Future`, so a `start()` that nobody awaited before `run()` does not leave a second set of
subscriptions behind. A `stop()` or `drain()` called while a `start()` is subscribing waits for that start's `SUB`
writes, then releases everything: the stop wins, and once both have ended the service is stopped, nothing of it is
subscribed, and the done handler has run once. If that `start()` fails, its own caller gets the failure, not the
stop. A handler that `addEndpoint()` does not support (neither a callable, a `ServiceEndpointHandlerInterface`,
nor the name of a class that can be built without arguments and implements it) makes it throw before anything is
stored.

_Verified by: [ServiceTest](tests/Unit/ServiceTest.php) (`testAddEndpointOnAStartedServiceSubscribesItBeforeReturning`, `testAddEndpointWhoseSubjectIsInvalidOnAStartedServiceThrowsAndLeavesNothingBehind`, `testAddEndpointOnAStartedServiceWhoseClientIsClosedThrowsAndLeavesNothingBehind`, `testStopReleasesALateEndpointAndTheNextStartSubscribesItOnce`, `testAddEndpointOnAStartedServiceSubscribesWithTheStoredQueueGroup`, `testEndpointAddedWhileStartIsSubscribingIsSubscribedByThatStart`, `testLateSubscribeThatAStopOvertakesIsReleased`, `testEndpointAddedWhileAStopReleasesTheSubscriptionsIsOnlyStored`, `testAddEndpointWithAnUnsupportedHandlerStoresNothing`, `testEndpointOnASubjectOfDigitsOnlyIsSubscribedAndAnswers`, `testStartDuringAStopLeavesNothingSubscribedAfterTheNextStop`, `testStartDuringAStopWhoseLastUnsubIsHeldLeavesNothingSubscribedAfterTheNextStop`, `testLateSubscribeOvertakenByADrainAndAStopIsReleased`, `testDoneHandlerThatAwaitsStartRestartsTheService`, `testTwoStartsBeforeEitherHasEndedSubscribeEverythingOnce`, `testAStartAwaitedWhileAnEarlierStartSubscribesReturnsWithTheServiceStarted`, `testRunAfterAStartNobodyAwaitedLeavesNothingSubscribed`, `testAStopCalledWhileAStartSubscribesWaitsForItAndReleasesEverything`, `testADrainCalledWhileAStartSubscribesFlushesTheUnsubsOfThatStart`, `testAStartAfterAStopThatOverlappedAStartStartsTheServiceOnce`, `testAnEndpointAddedAfterAStartThatAStopOverlappedIsOnlyStored`, `testAStartCalledWhileAStartFailsThrowsItsFailureAndALaterStartStartsOnce`, `testAStopCalledWhileAStartFailsLeavesTheFailureToTheStartsCaller`, `testADoneHandlerThatRestartsAfterAStopThatOverlappedAStartSubscribesOnce`, `testAStartAfterAStopWhileADrainStillFlushesSubscribesNothing`, `testAStartCalledBeforeAStopOfAServiceNeverStartedHasEndedSubscribesNothing`, `testInvalidSubjectOrGroupNameThrowsAtTheCallAndStoresNothing`, `testWildcardAndDottedSubjectsAreStillAcceptedAndSubscribed`); [NatsClientIntegrationTest::testServiceServesEndpointsAddedAfterStart](tests/Integration/NatsClientIntegrationTest.php)._

### Services: SCHEMA Discovery

> 📄 **Runnable example:** [`examples/services-schema-discovery.php`](examples/services-schema-discovery.php)

_Verified by: [ServiceTest](tests/Unit/ServiceTest.php) (schema validation + lifecycle observers), [BasicJsonSchemaValidatorTest](tests/Unit/BasicJsonSchemaValidatorTest.php); [NatsClientIntegrationTest::testServiceStatsAndObserversWithHeaders](tests/Integration/NatsClientIntegrationTest.php); [features/services/service_discovery.feature](features/services/service_discovery.feature)._

```php
<?php

declare(strict_types=1);

use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;
use IDCT\NATS\Core\NatsMessage;
use IDCT\NATS\Services\BasicJsonSchemaValidator;

$client = new NatsClient(new NatsOptions());
$client->connect()->await();

$service = $client->service('calc', '1.0.0', 'Calculator')
	->withSchemaValidator(new BasicJsonSchemaValidator())
	->addObserver(static function (string $event, $endpoint, NatsMessage $message, array $context): void {
		// Example events: request_start, request_error, request_end
		// Example context key: correlation_id (from X-Request-Id/traceparent headers)
	})
	->addEndpoint('add', 'calc.add', static function (NatsMessage $message): string {
		return 'result';
	}, schema: [
		'type' => 'object',
		'required' => ['a', 'b'],
		'properties' => [
			'a' => ['type' => 'integer'],
			'b' => ['type' => 'integer'],
		],
	]);

$service->start()->await();

// Another client can discover the schema:
// $reply = $client->request('$SRV.SCHEMA.calc', '')->await();
// The response includes endpoint schemas in the JSON payload.
// Invalid request payloads receive a structured envelope:
// {"type":"io.nats.micro.v1.error","code":"VALIDATION_ERROR","message":"...","error":"...","correlation_id":"..."}

$service->drain()->await();
$client->disconnect()->await();
```

### Graceful Drain

> 📄 **Runnable examples:** [`examples/graceful-drain.php`](examples/graceful-drain.php), [`examples/pull-consumer-graceful-drain.php`](examples/pull-consumer-graceful-drain.php)

_Verified by: [NatsConnectionTest](tests/Unit/NatsConnectionTest.php) (`testDrainUnsubscribesAllAndCloses`, `testDrainDeliversBufferedMessagesBeforeClosing`), [DrainLifecycleTest](tests/Unit/DrainLifecycleTest.php), [PullConsumerClientDrainTest](tests/Unit/PullConsumerClientDrainTest.php), [PullConsumerConnectionLossTest::testAnApplicationCloseDiscardsWhatThePullHoldsOnADisconnectAndHandsItOverOnADrain](tests/Unit/PullConsumerConnectionLossTest.php); live: [DrainLifecycleIntegrationTest](tests/Integration/DrainLifecycleIntegrationTest.php); [features/resilience/client_resilience.feature](features/resilience/client_resilience.feature)._

```php
<?php

declare(strict_types=1);

use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;
use IDCT\NATS\Core\NatsMessage;

$client = new NatsClient(new NatsOptions());
$client->connect()->await();

$client->subscribe('events.>', static function (NatsMessage $message): void {
	echo $message->payload . PHP_EOL;
})->await();

// Gracefully drain: unsubscribes all SIDs, delivers pending messages, then closes.
$client->drain()->await();
```

Note that `disconnect()` and a plain `unsubscribe($sid)` discard any locally queued,
undelivered messages (nats.go `Close()`/`Unsubscribe()` parity) - messages already received
from the server but not yet dispatched to a handler are dropped without warning. Use
`drain()` (whole connection) or `drainSubscription($sid)` (single subscription) as the
lossless teardown paths: both deliver the buffered backlog first. `drain()` also delivers what a JetStream
pull consumer run holds (#207). The run hands its handler a pull's messages only when the pull completes,
so its pulls can hold messages the connection received long before: once its flush is done, `drain()` asks
each run to hand its pulls over, in order, while the connection is Draining, and waits for that, your
handler included, within its budget. The acks your handler publishes (`ack()`, `nak()`, `term()`,
`inProgress()`) still go out then, and so do its requests (#213): `ackSync()` is confirmed, and a
JetStream publish, a Key/Value read or write, or a `request()` or `requestMany()` to a service gets its
reply, also when the worker has made no request before. The run then ends,
and its `handle()` resolves with the count, as after the iterator's `PullConsumerIterator::drain()`; while
the client drains, a run issues no new pull. Code the run calls (its handler, its `onError`, the
`errorListener` or logger while the run reports to them) that awaits the client's `drain()` holds that
drain for its whole budget, as a subscription handler that awaits it does: the drain waits for the run,
which goes on only once that call returns, and the rest of the pull is then discarded. Stop or drain the
iterator there and drain the client once `handle()` has resolved, or call the client's `drain()` from
another fiber, such as a signal handler, or without awaiting it. When the budget runs out first, `drain()`
closes the connection all the same: what the run still holds is discarded from then on, also while the
connection is being closed, and the "drain deadline exceeded" error below counts it. `disconnect()`
discards what a run holds wherever the run is, as it discards the connection's own queue: a handler in the
middle of a pull, also one that calls `disconnect()` itself, gets none of the rest, which stays unacked
for the server to deliver again after the ack wait (lost on a consumer without acks). `handle()` then
fails, with `Connection is not open` or the error of the read or write that met the close, except where
the client's `drain()` had already asked the run for its hand-over, or where a finite run has no pull left
to issue: it then resolves with its count. A `drain()` that finds no connection to drain (its budget ran
out before the reconnect it waited for was done, or that reconnect gave up) asks no run, and what the run
holds is discarded too. The client's `drain()` used to close the connection under the run and drop what
its pulls held (see [Pull Consumer Batching/Iteration](#pull-consumer-batchingiteration)).

`drain()` is bounded by roughly one `requestTimeoutMs` budget and always reaches the `Closed` state. It
ends as soon as the server answers its flush, also when another fiber - a `processIncoming()` loop, a
service's `run()`, a `request()` issued just before - reads the connection and takes that answer, and
the pull consumer runs it asked have handed over what they hold (see above). It does
not throw when a write fails against a dead socket: that failure is reported through the `errorListener`
and the teardown continues, so the connection is never stranded mid-drain. What the server had sent before
it closed the socket is read and handed over all the same (see below). A handler that throws while
the drain delivers is reported the same way, and the messages behind it - already queued, or still
arriving during the drain's flush - are still delivered. So is an `-ERR` the server keeps the connection
open for (`maximum subscriptions exceeded`, say; see [Reconnect Behavior](#reconnect-behavior)) during the
flush: it is reported, and the flush reads on to its `PONG`, so the messages behind it are delivered too,
or the drain waits out its budget when no `PONG` comes, and reports that; a fatal `-ERR` ends the flush.
Publishes your handlers issue while the drain is running share the same remaining budget rather than each
getting a fresh timeout, and anything still buffered when the budget runs out is dropped with a "drain
deadline exceeded" error naming the count. If you need the backlog delivered under all circumstances,
drain earlier rather than relying on a longer timeout.

When the server's `PONG` was not read within the budget, the drain reports that too (#500): your
`errorListener` hears `Flush timed out waiting for server PONG`, behind the count if there is one. The server
had sent more than the drain could read in time, or has stopped answering. What was still on its way then is
in no count, so take the number for the least that was lost. Up to 2.52.31 such a drain said nothing about it.

Requests work while the drain delivers (#213). The drain keeps the shared reply inbox subscribed until it
has delivered everything - its own backlog, what its flush brings, what the pull consumer runs hand over -
subscribes it for a connection's first request, and unsubscribes it once that delivery phase is over, so
a handler it runs can make requests: `ackSync()`, a JetStream publish, a Key/Value read or write,
`request()` and `requestMany()`. Each request keeps its own timeout and its caller's cancellation, and
also ends with the delivery phase: once everything is delivered, or at the drain's deadline, a request
still waiting fails with `Connection is not open` (a `requestMany()` returns what it has collected), so
the drain still closes within its one budget. From the deadline on no handler gets another message, the
first of a new delivery pass included, and what is left is counted for the "drain deadline exceeded"
report where it is at that moment, before the requests still waiting end. What the drain reads behind its
deadline is added to that count (#500); up to 2.52.31 it was not, and the number could be far too low. A
drain that found no connection to drain still hands the first message of its final backlog pass over, with
requests refused.
The round trips count against that budget: a hundred held messages acked with `ackSync()` at a 100 ms
round trip take all of the default 10 s. A request made by another fiber while the drain delivers is
sent as well, but the drain does not wait for it: one still waiting when the delivery phase ends fails
with `Connection is not open` although the server may have acted on it, so give a JetStream publish made
there a `msgId`. A request made after that phase, after a `disconnect()` that interrupts the drain, or
from the listener the "drain deadline exceeded" report goes to, fails with `Connection is not open`
without being sent. `subscribe()` stays refused while Draining, and so do the operations that need a
subscription of their own: `fetchBatch()`, `fetchNext()`, a pull consumer's new pulls, batched Direct
Get, Key/Value `keys()` and `history()`, and an Object Store download of more than one chunk. Before
2.24.4 every request failed at once with `Connection is not open` while Draining, so an `ackSync()`
handler processed every message the drain handed over twice: once then, and again after the ack wait.
`disconnect()` ends the requests in flight as it begins, wherever they wait, rather than once the close
of the transport fails their reads. _Verified by: [RequestsDuringDrainTest](tests/Unit/RequestsDuringDrainTest.php),
[PullConsumerClientDrainTest](tests/Unit/PullConsumerClientDrainTest.php) (`testAnAckSyncDuringTheDrainsHandOverIsConfirmed`,
`testAJetStreamPublishAKeyValueReadAndARequestManyDuringTheDrainsHandOverGetTheirReplies`,
`testARequestOutlastingTheDrainsBudgetEndsWithTheDeliveryPhase`); live:
[DrainLifecycleIntegrationTest](tests/Integration/DrainLifecycleIntegrationTest.php)
(`testAnAckSyncDuringTheDrainsHandOverIsConfirmedAgainstALiveServer`)._

A server that stops while nothing reads the connection - a restart while a handler blocks PHP, say -
leaves its messages unread in the socket, in front of its close. `drain()` looks for that close before it
writes anything, and reconnects first, within the same budget (#477). The messages are then handed over
on the new connection, in order, and what your handlers publish goes out: `ack()`, `ackSync()`, a reply. An
`-ERR` in front of the close goes to the `errorListener`. Your `connectionListener` hears `Disconnected` and
`Reconnected` before the drain's `Closed`; the drain does not wait for a `Reconnected` listener. Four cases
to know:

- Nothing is left to hand over, to send or to finish for a pull consumer run: the drain closes at once and
  dials no server.
- The server does not come back, or your `Disconnected` listener takes longer than the budget: the drain
  takes its whole budget. It then hands over the first message, whose `ack()` fails, and counts the others
  in the "drain deadline exceeded" error. On a client that may not reconnect, or not wait for it, an
  `errorListener` that takes longer than the budget to hear of the close has a similar effect: no message is
  handed over, and that error counts them all.
- The reconnect gives up while the drain waits for it, its attempts used up (`maxReconnectAttempts`) or its
  credentials refused: no message is handed over. The `errorListener` hears how many there were:
  `Connection closed: N parsed inbound message(s) were discarded undelivered`.
- The client may not reconnect (`reconnectEnabled: false` or `maxReconnectAttempts: 0`), or not wait for it
  (`waitForReconnect: false`): the messages are handed over without a connection. A core message exists
  nowhere else. A publish or an `ack()` made there fails with a `ConnectionException`, so a JetStream message
  comes again after its `ack_wait`.

Up to 2.52.23 such a `drain()` resolved with none of these messages handed over, and reported a failed
write at most. They are still lost with more than 4 MiB in front of the close.

All of this holds as well when another fiber's read waits on the socket as the close comes, that of a
`processIncoming()` loop say (#489). Such a loop can hand messages over while the drain still reconnects.
It stops at the drain's deadline too, and the drain counts the rest. Up to 2.52.27 messages were lost beside
such a read, and nothing said so: over TLS often all of them.

Your listeners and your logger may await (#494): the reconnect reads what the server had sent before it calls
any of them. However long one takes, each of those messages is handed over, or counted once in a report. Up to
2.52.29 a `Disconnected` listener that awaited could cost all of them without a report, and while the
`errorListener` awaited in the report of discarded messages, some of them were still handed over. With handlers
that compute past the drain's budget, "counted once" was not true up to 2.52.31 either: beside a read loop, a
client that does not reconnect first lost most of the messages without counting them (#500).
_Verified by: [DrainOfAClosedConnectionTest](tests/Unit/DrainOfAClosedConnectionTest.php),
[CloseBesideAReadLoopTest](tests/Unit/CloseBesideAReadLoopTest.php),
[ListenerThatAwaitsBehindACloseTest](tests/Unit/ListenerThatAwaitsBehindACloseTest.php),
[DrainPastItsBudgetTest](tests/Unit/DrainPastItsBudgetTest.php)._

A `drain()` issued while the client is reconnecting first waits for the reconnect within that same
budget: the reconnect flushes the publishes buffered during the outage, then the new connection is
drained as usual. The drain goes on as soon as the reconnect is over, without waiting for its
`Reconnected` listener or for a logger recording it. A `publish()` - or an `ack()` - whose failed write
started that reconnect is among the publishes it flushes: its frame went to the reconnect buffer, so the
drain finds it sent (#244). Before 2.27.1 such a publish was retried only after the listener and the
logger, so it could find the connection drained and closed by then and fail, its frame not sent. A write
that fails once the connection is Draining is not buffered and starts no reconnect: it goes to the socket
the drain holds, like any publish during the drain. When that write fails, or the server has closed the
socket, the publish fails with a `ConnectionException`, `Connection lost during the drain: the publish was
not sent`, the write's error as its previous one (#480); up to 2.52.23 the write's own error came through,
Amp's `StreamException` say. If the budget runs out first, the drain still reaches `Closed` -
the reconnect is stopped, the backlog pass runs, and the buffered publishes it discards are reported
through the `errorListener`. A drain that cannot wait - `waitForReconnect: false`, or a drain called from a
listener that runs inside the reconnect, such as a `Disconnected` listener - closes the connection and
throws, like nats.go's `Drain()` while reconnecting, so the reconnect cannot reopen a connection you are
shutting down. The messages not handed over by then are reported as discarded, those the server sent before
it closed the connection included (#494). A `Reconnected` listener runs once the reconnect is over, so a
drain it calls is an ordinary drain. See [Reconnect Behavior](#reconnect-behavior).

Every `drain()` ends with one `Closed` event. When the drain closes the connection itself, the event
comes once the drain is over, so a supervisor that reconnects on `Closed` can call `connect()` straight
from its listener. When something else closed it first - a reconnect that gave up, or a `disconnect()`
during the drain - that path's `Closed` is the only one. While a drain runs, including while it waits
for a reconnect, `connect()` is refused with `Cannot connect: drain in progress`, because the drain's
teardown would close a connection opened meanwhile. A `connect()` from a `Closed` listener also fails
at once (`Recovery was aborted before the connection opened`) while a reconnect the close stopped is
still winding down - one `Disconnected` listener awaiting the drain from inside that reconnect is enough -
so a supervisor should retry shortly rather than give up. `disconnect()` after `drain()` closes quietly: the
close is announced once.

`drainSubscription($sid)` unsubscribes one subscription, flushes, and delivers what already arrived for
it before removing it, all within one `requestTimeoutMs` budget; the UNSUB write is bounded by it too,
so a peer that stopped reading cannot hold the call. While the client is reconnecting it waits for the
reconnect within that budget, like `flush()`, and then drains the subscription on the new connection. A
reconnect never re-subscribes a subscription that is being drained - but one that had already
re-subscribed it keeps it until just before it goes live, and the server can still deliver on it until
then (a queue group's share, say); draining on the new connection delivers those messages too. It looks
for a connection the server has closed before it writes the UNSUB, as `drain()` does: that, or an UNSUB
that fails, starts the reconnect, and what the server had sent before it closed is handed over (#477),
within the same limits as for `drain()`, and also with `waitForReconnect: false`. With reconnect off the
messages are reported as discarded. When it cannot wait - `waitForReconnect: false`, called from a listener
inside the reconnect, or the budget ran out - it delivers what already arrived and removes the
subscription; messages the server sends on a subscription the reconnect already re-subscribed are then
dropped until the reconnect's UNSUB lands.
During a `drain()` the drain takes the subscription over: it has already unsubscribed it, its flush may
still bring messages for it, and it delivers those and what is queued before it removes every
subscription, so `drainSubscription()` resolves at once. Like `drain()`, it does not throw for a failed
UNSUB or flush or for a handler that throws: those are reported through the `errorListener`, and a
throwing handler does not cost the messages behind it, whether already queued or still arriving during
the flush. Its flush reads on past an `-ERR` the server keeps the connection open for, too, and reports
it. A connection lost during the flush - the server closing it right after such an `-ERR`, say - is
noticed by the flush's own read, which starts the reconnect; that runs on in a fiber of its own, and the
flush fails as soon as its first attempt ends the lost connection's `PONG`s, with `Connection lost before
the server answered the PING` (at once, with `Connection is not open`, when `waitForReconnect` is `false`),
so the call reports that and removes the subscription while the reconnect runs on. When a delivery for
the subscription is already under way - on another fiber, or it is your
handler draining its own subscription - that delivery hands over the messages queued behind it and then
removes the subscription, and `drainSubscription()` resolves without waiting for it. A second call for a
subscription that is already being drained resolves at once.

_Verified by: [DrainLifecycleTest](tests/Unit/DrainLifecycleTest.php) (`testDrainFlushReportsAnErrTheServerKeepsTheConnectionOpenForAndReadsOnToTheMessagesStillInFlight`, `testDrainFlushReadsOnPastANonClosingErrButEndsAtAFatalOneAfterIt`, `testDrainSubscriptionWhoseFlushMeetsAnErrAndThenACloseStartsTheReconnectAndResolvesBeforeItGivesUp`, `testDrainEndsPromptlyWhileAnotherFiberReads`, `testDrainIssuedRightAfterARequestEndsPromptly`, `testFlushEndsPromptlyWheneverAnotherFibersReadStartsAroundIt`, `testDrainEndsPromptlyAlongsideALoopThatLeftTheRestOfAFailingSubscriptionQueued`, `testADrainEndsPromptlyWhileAServiceLoopDeliversARead`)._

### Ordered Consumer

> 📄 **Runnable example:** [`examples/ordered-consumer.php`](examples/ordered-consumer.php)

_Verified by: [JetStreamContextTest](tests/Unit/JetStreamContextTest.php) (`testSubscribeOrderedConsumerSendsCorrectConfig`, `testSubscribeOrderedConsumerRecreatesOnSequenceGap`, `testSubscribeOrderedConsumerDeliversFilteredMessagesWithoutSpuriousRecreate`); [JetStreamIntegrationTest::testJetStreamOrderedConsumerWithFilteredSubjectAfterPriorMessages](tests/Integration/JetStreamIntegrationTest.php); [features/jetstream-core/consumer_helpers.feature](features/jetstream-core/consumer_helpers.feature)._

```php
<?php

declare(strict_types=1);

use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;
use IDCT\NATS\Core\NatsMessage;

$client = new NatsClient(new NatsOptions());
$client->connect()->await();

$js = $client->jetStream();
$js->createStream('EVENTS', ['events.>'])->await();

// Ordered consumer: ephemeral push consumer with flow control,
// idle heartbeat, and ack_policy=none for ordered delivery.
$sid = $js->subscribeOrderedConsumer(
	stream: 'EVENTS',
	handler: static function (NatsMessage $message): void {
		echo $message->payload . PHP_EOL;
	},
	filterSubject: 'events.>',
)->await();

$js->publish('events.order', '{"id":1}')->await();
$client->processIncoming()->await();

$js->stopOrderedConsumer($sid)->await(); // resolves the CURRENT sid even after gap-driven recreates rotated it
$js->deleteStream('EVENTS')->await();
$client->disconnect()->await();
```

`subscribeOrderedConsumer()` takes two further optional arguments. `consumerOverrides` merges extra
consumer configuration into the created instance, for example a deliver policy. When the consumer is
made again before its first delivery, a `new` consumer starts where its first consumer began, and any
other policy is applied again, so a `last_per_subject` consumer never replays the whole stream. On a
stream that was deleted and made again it starts by time instead
([Ordered Consumer Gap Recovery](#ordered-consumer-gap-recovery)).
`onConsumerCreated` is invoked once with the INITIAL instance's
`ConsumerInfo` (not on recreates), which is how a watch inspects `num_pending` (with `numPending()`)
to tell that it started with nothing pending:

```php
$sid = $js->subscribeOrderedConsumer(
	stream: 'EVENTS',
	handler: $handler,
	filterSubject: 'events.>',
	idleHeartbeatNs: 5_000_000_000,
	consumerOverrides: ['deliver_policy' => 'last_per_subject'],
	onConsumerCreated: static function (ConsumerInfo $info): void {
		echo 'initial instance ' . $info->name . ', pending: ' . $info->numPending() . PHP_EOL;
	},
)->await();
```

Always stop an ordered consumer with `stopOrderedConsumer($sid)`. A recreate rotates the internal
subscription id, so a plain `unsubscribe($sid)` only works until the first recreate, and it leaves
the server-side ephemeral consumer to expire on its own instead of deleting it.

### Consumer Pause/Resume

> 📄 **Runnable example:** [`examples/consumer-pause-resume.php`](examples/consumer-pause-resume.php)

Pausing and resuming a consumer needs NATS server 2.11+. A consumer can also be created paused:
`createConsumer(..., ['pause_until' => ...])` sets the `pause_until` config field, which the same 2.11+
applies to. Before 2.11 such a create fails with an `UnsupportedFeatureException` for `pause_until`
instead of silently delivering at once - the consumer exists, but unpaused - and `pauseConsumer()` /
`resumeConsumer()` get no answer at all from `$JS.API.CONSUMER.PAUSE`, so they fail with a
`TimeoutException` after the request timeout. A create-or-update of an existing consumer never changes
its pause: the server always keeps the pause the consumer already has, whatever `pause_until` the
request carries. Creating an unpaused consumer again with a future `pause_until` therefore fails the
call (the consumer exists without a pause); creating an already-paused consumer again, with its pause
still ahead or already past, succeeds and keeps the old pause. Change a pause with `pauseConsumer()` /
`resumeConsumer()`, not by creating the consumer again.

_Verified by: [FeatureSupportTest](tests/Unit/FeatureSupportTest.php) (`testRequestedFieldsForPauseUntil`, `testAssertHonoredForPauseUntil`); [JetStreamContextTest](tests/Unit/JetStreamContextTest.php) (`testPauseConsumerSendsCorrectPayload`, `testResumeConsumerSendsEmptyBody`, `testCreateConsumerFailsWhenReplyDropsPauseUntil`, `testCreateConsumerWithPauseUntilSucceedsWhenReplyConfirmsIt`); [JetStreamIntegrationTest](tests/Integration/JetStreamIntegrationTest.php) (`testJetStreamPauseAndResumeConsumer`, `testJetStreamCreateConsumerWithPauseUntil`); [features/jetstream-core/consumer_helpers.feature](features/jetstream-core/consumer_helpers.feature)._

```php
<?php

declare(strict_types=1);

use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;

$client = new NatsClient(new NatsOptions());
$client->connect()->await();

$js = $client->jetStream();
$js->createStream('ORDERS', ['orders.>'])->await();
$js->createConsumer('ORDERS', 'PROC', 'orders.created')->await();

// Pause the consumer until a specific time (ISO 8601 format). A time in the past resumes it
// immediately, so build the instant relative to now rather than hardcoding a date.
$until = (new DateTimeImmutable('+1 hour', new DateTimeZone('UTC')))->format(DATE_RFC3339);
$js->pauseConsumer('ORDERS', 'PROC', $until)->await();

// Resume the consumer immediately.
$js->resumeConsumer('ORDERS', 'PROC')->await();

$js->deleteConsumer('ORDERS', 'PROC')->await();
$js->deleteStream('ORDERS')->await();
$client->disconnect()->await();
```

### Consumer Reset

_Verified by: [ConsumerResetTest](tests/Unit/ConsumerResetTest.php); [ConsumerResetIntegrationTest](tests/Integration/ConsumerResetIntegrationTest.php) (the second `composer test:e2e` integration stage, against the `nats-214` fixture, a 2.14+ server; against the default `nats` fixture (2.12) only the timeout of a server without the reset API runs)._

`resetConsumer($stream, $consumer, $sequence)` resets a consumer's delivery state through `$JS.API.CONSUMER.RESET` (ADR-60, NATS 2.14+), to replay messages or to move past a range that cannot be processed without deleting and recreating the consumer: it keeps its name, its config and the clients bound to it. The pending and redelivery state is dropped and the consumer sequence starts again at 1.

- Without a sequence (or with `0`) delivery goes on just above the consumer's ack floor: messages delivered but not acknowledged are delivered again.
- With a sequence above 0 the next message delivered is the first one at or after that stream sequence, backward or forward. The server allows it only for a `deliver_policy` of `all`, `by_start_sequence` (not below `opt_start_seq`) or `by_start_time` (not before `opt_start_time`); anything else fails with a `JetStreamException` carrying code 400 and err_code 10204 (`ApiErrCode::CONSUMER_INVALID_RESET`).

The call resolves to the `ConsumerInfo` the server answers with (config, `delivered`, `ack_floor` and `num_pending` in `raw`) and `resetSequence`, the stream sequence the next delivery starts from. A negative sequence or an invalid name is refused before anything is sent. Any other reset is sent whatever version the connected server reports in INFO, since the consumer's own server answers it and may run a newer release (ADR-44); a server before 2.14 does not answer it, so the call fails with the request timeout (see [NATS Server Version Requirements](#nats-server-version-requirements)). The consumer itself answers its reset, so a consumer or stream that does not exist gets no answer either: the call fails with the request timeout, not with a "consumer not found" error.

```php
<?php

declare(strict_types=1);

use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;
use IDCT\NATS\Exception\JetStreamException;
use IDCT\NATS\JetStream\ApiErrCode;

$client = new NatsClient(new NatsOptions());
$client->connect()->await();

$js = $client->jetStream();
$js->createStream('ORDERS', ['orders.>'])->await();
$js->createConsumer('ORDERS', 'PROC', 'orders.created', ['ack_policy' => 'explicit'])->await();
$js->createConsumer('ORDERS', 'ONLY_NEW', 'orders.created', ['ack_policy' => 'explicit', 'deliver_policy' => 'new'])->await();

// Replay from stream sequence 42 after a bug fix.
$info = $js->resetConsumer('ORDERS', 'PROC', 42)->await();
echo "next delivery from stream sequence {$info->resetSequence}\n";

// Back to just above the ack floor: everything not acknowledged is delivered again.
$js->resetConsumer('ORDERS', 'PROC')->await();

try {
    // A consumer that delivers only new messages cannot be moved to a sequence.
    $js->resetConsumer('ORDERS', 'ONLY_NEW', 1)->await();
} catch (JetStreamException $e) {
    if ($e->getErrCode() === ApiErrCode::CONSUMER_INVALID_RESET) {
        echo "the consumer's config does not allow that sequence: {$e->getMessage()}\n";
    }
}

$client->disconnect()->await();
```

A reset made by another client (the `nats` CLI, an operator) does not break the consumes bound to the consumer: a pull consume and a push subscription keep delivering with consumer sequences starting again at 1, and an ordered consumer recreates itself from its last in-order message (see [Ordered Consumer Gap Recovery](#ordered-consumer-gap-recovery)).

### Fetch Batch

> 📄 **Runnable example:** [`examples/fetch-batch.php`](examples/fetch-batch.php)

_Verified by: [JetStreamContextTest](tests/Unit/JetStreamContextTest.php) (`testFetchBatch`, `testFetchBatchIgnoresTerminalStatusFrames`, `testFetchBatchThrowsWhenNoMessagesArrive`); [JetStreamIntegrationTest::testJetStreamFetchBatchHandlesStatusFrames](tests/Integration/JetStreamIntegrationTest.php); [features/jetstream-core/consumer_helpers.feature](features/jetstream-core/consumer_helpers.feature)._

```php
<?php

declare(strict_types=1);

use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;

$client = new NatsClient(new NatsOptions());
$client->connect()->await();

$js = $client->jetStream();
$js->createStream('LOGS', ['logs.>'])->await();
$js->createConsumer('LOGS', 'BATCH', 'logs.>')->await();

for ($i = 0; $i < 5; $i++) {
	$js->publish('logs.app', "log entry $i")->await();
}

// Fetch up to 5 messages in one batch.
$messages = $js->fetchBatch('LOGS', 'BATCH', batch: 5, expiresMs: 3000)->await();
foreach ($messages as $message) {
	$js->ack($message)->await();
}

$js->deleteConsumer('LOGS', 'BATCH')->await();
$js->deleteStream('LOGS')->await();
$client->disconnect()->await();
```

Notes:
1. A partial batch is valid. If the server delivers some messages and then ends the pull with a terminal status, the delivered messages are returned.
2. A terminal status only becomes an exception when no user message was delivered for that pull request.
3. The fetch's `expiresMs + 1000` ms budget starts before subscribing its inbox and covers reconnect,
   SUB/PUB backpressure, failed-write recovery and collection. An empty deadline is the usual
   `JetStreamException` with code 408 and message `No messages received within timeout`; a partial
   batch is still returned. A delayed send shortens server `expires` to fit the remaining budget,
   reserving 100 ms for its terminal response. A heartbeat that no longer fits the shortened expiry
   is omitted and its local miss check disabled. No new attempt starts after the operation ends;
   an already-started write can complete later. Inbox cleanup cannot overrun this budget (#188).
4. At the connection's subscription limit the fetch fails at once instead of reporting an empty batch after its expiry: with a `SubscriptionLimitException` naming its inbox when another read meets the server's `-ERR`, with the server's error when its own read does - see [JetStream Pull Consumer (Fetch + ACK)](#jetstream-pull-consumer-fetch--ack) (#175).
5. A fetch that ends with `JetStreamException` code 503 (`JetStream pull request ended with status 503`) met no responder for the consumer's pull subject. That happens when the consumer or its stream does not exist, and also in the last moments of a server that is going away - a graceful stop, or lame duck mode - which stops its consumers before it closes the connections (NATS 2.15 takes about 10 ms for each durable consumer on a file stream; nats-server 2.14.10 and 2.15.3 close the client connections first, see below). On a cluster it also happens for a moment after a consumer was made: the client's server may not yet know who serves the pulls of a consumer that `createConsumer()` or `createEphemeralConsumer()` has just returned (#436). The 503 alone cannot tell them apart; `diagnoseNoResponders()` asks the server for the consumer while it watches the connection, and tells which it was, so that a consumer loop does not end, or create the consumer again, on a server that is going away:

```php
use IDCT\NATS\Exception\JetStreamException;
use IDCT\NATS\JetStream\Enum\NoRespondersCause;

use function Amp\delay;

while (true) {
	try {
		$messages = $js->fetchBatch('LOGS', 'BATCH', batch: 10, expiresMs: 3000)->await();
	} catch (JetStreamException $e) {
		$empty = match ($e->getCode()) {
			// No messages within the expiry: a routine empty pull.
			404, 408 => true,
			// Asked right after the pull, about the connection it came on.
			503 => $js->diagnoseNoResponders('LOGS', 'BATCH')->await() === NoRespondersCause::ServerGoingAway,
			default => false,
		};
		if (!$empty) {
			// Another status, or a server that stays: the consumer or its stream is missing (ConsumerNotFound,
			// StreamNotFound), it exists and nothing served its pulls for a moment (ConsumerFound), JetStream
			// answered with an error (JetStreamError), or nothing answered on a connection that stays (NoAnswer).
			throw $e;
		}

		// The server is going away. Pause before the next pull: a server in lame duck mode keeps the connection
		// open for its grace period, and every pull meanwhile gets the 503 again at once.
		delay(1);
		continue;
	}

	foreach ($messages as $message) {
		$js->ack($message)->await();
	}
}
```

   A server that stays answers the question at once, with the consumer or with a 404 (`ConsumerNotFound` for err_code 10014, `StreamNotFound` for 10059), or with another error (`JetStreamError`, which a missing responder for the question is too). A server that is going away answers nothing: a graceful stop drops every JetStream API reply before it stops the first consumer, and lame duck mode stops JetStream before it tells the clients it is going away. So the cause is `ServerGoingAway` once the connection is gone, without waiting for the question's timeout: closed (with reconnect off the client closes it as the server does), being recovered or replaced by a reconnect, closed or drained by the application, or its server announced lame duck mode (`serverInfo()->lameDuckMode`). An answer read once the connection has been replaced is not about the 503 of the server before, and is `ServerGoingAway` too. Once the server has closed the connection, the next pull goes out on the connection that follows; until then - lame duck mode keeps it open for its grace period, 10 s by default, and the client stays on it (item 9 of [Reconnect Behavior](#reconnect-behavior)) - a pull gets the 503 again at once, and the diagnosis answers `ServerGoingAway` at once without asking, so a loop has to pause between pulls, as above. Nothing answering on a connection that stays is `NoAnswer`, at the timeout (`$timeoutMs`, the request timeout by default): a user allowed to pull but not to ask for consumer info, a server too busy to answer, or a server whose graceful stop takes longer than the timeout, as one released before 2.14.10 and 2.15.3 closes the connections only once it has stopped every consumer. The server refuses the question of a user who may not ask for consumer info at once, with a permissions violation, from a server going away as from one that stays, so the connection is watched for the rest of the timeout all the same: `ServerGoingAway` as soon as the server closes it or announces lame duck mode, with reconnect on while the client is still reconnecting, and `NoAnswer` at the timeout when it stays. Call it right after the pull's 503: it watches the connection that is current when it is called. It costs one round trip on a server that stays; call it only after a 503. The going-away behaviour was measured on nats-server 2.15.2, and the answers of a server that stays on 2.15.2 and 2.10.29. nats-server 2.14.10 and 2.15.3 changed the going-away behaviour: a graceful stop closes the client connections before it stops JetStream, and lame duck mode keeps JetStream running until it has closed them, so a client of such a server sees its connection close and its pulls get no 503 from the stop (measured on both).

   For a consumer made a moment ago on a cluster, `diagnoseNoResponders()` says `ConsumerFound`: pull again after a short pause. `pullConsumer()->handle()` without `setIterations()` goes on by itself and reports the 503 to `onError` once; with `setIterations(1)` it ends with 0 messages and the 503 in `onError`. Measured on nats-server 2.12.15 and 2.15.4 with an ephemeral consumer; a consumer of `createConsumer()` met the same 503 on both (#436). A download from the Object Store sends such a pull again by itself.

_Verified by: [DiagnoseNoRespondersTest](tests/Unit/DiagnoseNoRespondersTest.php) (`testTheAnswerOfAServerThatStaysTellsTheCause`, `testAQuestionTheServerClosesTheConnectionOnIsServerGoingAway`, `testAQuestionWhoseConnectionTheClientRecoversIsServerGoingAway`, `testAQuestionLeftUnansweredByAServerThatAnnouncesLameDuckModeIsServerGoingAway`, `testAnApplicationCloseWhileTheQuestionWaitsIsServerGoingAway`, `testAQuestionLeftUnansweredOnAConnectionThatStaysIsNoAnswerAtItsTimeout`, `testAQuestionTheServerRefusesOnAConnectionThatStaysIsNoAnswerAtItsTimeout`, `testAQuestionTheServerRefusesBeforeItGoesAwayIsServerGoingAway`, `testARefusedQuestionIsServerGoingAwayWhileTheReconnectItsWatchStartedIsStillDialling`, `testARefusedQuestionOnAConnectionThatStaysIsNoAnswerAtItsTimeoutWhateverAnIdleReadDoes`); [JetStreamIntegrationTest](tests/Integration/JetStreamIntegrationTest.php) (`testJetStreamDiagnoseNoRespondersOnAServerThatStays`)._

### Stream Purge and List

> 📄 **Runnable example:** [`examples/stream-purge-and-list.php`](examples/stream-purge-and-list.php)

_Verified by: [JetStreamContextTest](tests/Unit/JetStreamContextTest.php) (`testPurgeStream`, `testPurgeStreamWithSubjectFilter`, `testListStreams`); [JetStreamIntegrationTest](tests/Integration/JetStreamIntegrationTest.php) (`testJetStreamPurgeStreamByFilter`, `testJetStreamListStreams`); [features/jetstream-core/management.feature](features/jetstream-core/management.feature)._

```php
<?php

declare(strict_types=1);

use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;

$client = new NatsClient(new NatsOptions());
$client->connect()->await();

$js = $client->jetStream();
$js->createStream('LOGS', ['logs.>'])->await();
$js->publish('logs.app', 'entry 1')->await();
$js->publish('logs.app', 'entry 2')->await();

// Purge all messages from the stream.
$result = $js->purgeStream('LOGS')->await();
echo 'Purged: ' . $result['purged'] . PHP_EOL;

// Purge by subject filter.
// $js->purgeStream('LOGS', ['filter' => 'logs.app'])->await();

// List all streams.
$streams = $js->listStreams()->await();
foreach ($streams as $stream) {
	echo $stream->name . PHP_EOL;
}

$js->deleteStream('LOGS')->await();
$client->disconnect()->await();
```

### Consumer List

> 📄 **Runnable example:** [`examples/consumer-list.php`](examples/consumer-list.php)

_Verified by: [JetStreamContextTest::testListConsumers](tests/Unit/JetStreamContextTest.php); [JetStreamIntegrationTest::testJetStreamListConsumers](tests/Integration/JetStreamIntegrationTest.php); [features/jetstream-core/management.feature](features/jetstream-core/management.feature)._

```php
<?php

declare(strict_types=1);

use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;

$client = new NatsClient(new NatsOptions());
$client->connect()->await();

$js = $client->jetStream();
$js->createStream('ORDERS', ['orders.>'])->await();
$js->createConsumer('ORDERS', 'PROC_A', 'orders.created')->await();
$js->createConsumer('ORDERS', 'PROC_B', 'orders.updated')->await();

$consumers = $js->listConsumers('ORDERS')->await();
foreach ($consumers as $consumer) {
	echo $consumer->name . ' (push=' . ($consumer->push ? 'yes' : 'no') . ')' . PHP_EOL;
}

$js->deleteConsumer('ORDERS', 'PROC_A')->await();
$js->deleteConsumer('ORDERS', 'PROC_B')->await();
$js->deleteStream('ORDERS')->await();
$client->disconnect()->await();
```

### Stream Message Get

> 📄 **Runnable example:** [`examples/stream-message-get.php`](examples/stream-message-get.php)

_Verified by: [JetStreamContextTest](tests/Unit/JetStreamContextTest.php) (`testGetStreamMessage`, `testGetStreamMessagePreservesZeroPayload`, `testGetStreamMessageDecodesHeaders`, `testGetLastMessageForSubject`, `testGetNextMessageForSubjectSendsNextBySubj`, `testGetNextMessageForSubjectParsesTheStoredMessage`, `testGetNextMessageForSubjectSurfacesNoMessageFoundAs404`); [JetStreamIntegrationTest](tests/Integration/JetStreamIntegrationTest.php) (`testJetStreamGetStreamMessage`, `testJetStreamGetStreamMessagePreservesZeroAndHeaders`); [ClientParityIntegrationTest](tests/Integration/ClientParityIntegrationTest.php) (`testGetLastMessageForSubjectLive`, `testGetNextMessageForSubjectWalksASubjectLive`)._

`getStreamMessage()` fetches a stored message by sequence using the standard JetStream
`$JS.API.STREAM.MSG.GET` API. The returned `NatsMessage` preserves the stored subject, payload
(including a body that is exactly `"0"`), and any stored headers on `rawHeaders`.

The same API, served by the stream leader, also reads by subject, on any stream (no `allow_direct`
needed):

- `getLastMessageForSubject($stream, $subject)` returns the last message stored on a subject as a
  `NatsMessage` (`last_by_subj`; nats.go `GetLastMsgForSubject`, nats.java `getLastMessage`). The subject must be
  concrete: a wildcard is refused. A subject with no message fails with a `JetStreamException` with code 404.
- `getNextMessageForSubject($stream, $subject, $startSequence = 0)` returns the first message stored on
  the subject at or after `$startSequence` (`next_by_subj`; nats.go `GetMsg` with `WithGetMsgSubject`,
  nats.java `getNextMessage`). The subject may be a wildcard (`events.*`, `events.>`). The result is a
  `StoredMessage` with `subject`, `sequence`, `time` (the server's RFC 3339 store time, as sent),
  `payload` and `rawHeaders` (the stored headers), so a subject is walked by asking again from
  `sequence + 1`. When nothing is stored there at or after the start, the call fails with a
  `JetStreamException` with code 404 (err_code 10037, "no message found"). A stream that does not exist
  fails with code 404 too, with err_code 10059 ("stream not found"), so the walk below ends on err_code
  10037 only and rethrows everything else. An empty subject and a negative start sequence are refused
  before anything is sent.

```php
<?php

declare(strict_types=1);

use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;
use IDCT\NATS\Exception\JetStreamException;

$client = new NatsClient(new NatsOptions());
$client->connect()->await();

$js = $client->jetStream();
$js->createStream('EVENTS', ['events.>'])->await();
$js->publish('events.order', '{"id":1}')->await();
$js->publish('events.invoice', '{"id":2}')->await();
$js->publish('events.order', '{"id":3}')->await();

// Fetch message by stream sequence number.
$message = $js->getStreamMessage('EVENTS', 1)->await();
echo $message->payload . PHP_EOL;

// The last message stored on a subject.
$last = $js->getLastMessageForSubject('EVENTS', 'events.order')->await();
echo $last->payload . PHP_EOL; // {"id":3}

// Walk a subject: every answer carries its stream sequence, and "no message found" ends the walk.
$next = 0;
try {
    while (true) {
        $stored = $js->getNextMessageForSubject('EVENTS', 'events.order', $next)->await();
        echo $stored->sequence . ' ' . $stored->payload . PHP_EOL; // 1 {"id":1}, then 3 {"id":3}
        $next = $stored->sequence + 1;
    }
} catch (JetStreamException $e) {
    if ($e->getErrCode() !== 10037) { // 10037 is "no message found": the end of the walk
        throw $e;
    }
}

$js->deleteStream('EVENTS')->await();
$client->disconnect()->await();
```

Stored messages can be removed by sequence with `deleteMessage()`. By default this is a fast delete (`no_erase`: the sequence is unlinked but the bytes are left in place). Pass `secureErase: true` for a secure delete that overwrites the message data before removal (slower; mirrors nats.go `SecureDeleteMsg`).

_Verified by: [JetStreamContextTest::testDeleteMessageFastAndSecure](tests/Unit/JetStreamContextTest.php)._

```php
<?php

declare(strict_types=1);

use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;

$client = new NatsClient(new NatsOptions());
$client->connect()->await();

$js = $client->jetStream();

// Fast delete (default): unlink sequence 7, leave the bytes on disk.
$js->deleteMessage('ORDERS', 7)->await();

// Secure erase: overwrite the data for sequence 8 before removing it.
$js->deleteMessage('ORDERS', 8, secureErase: true)->await();

$client->disconnect()->await();
```

### JetStream Direct Get

> 📄 **Runnable example:** [`examples/jetstream-direct-get.php`](examples/jetstream-direct-get.php)

`directGetStreamMessage()` and `directGetLastMessageForSubject()` use the JetStream Direct Get API
(`$JS.API.DIRECT.GET`), which requires the stream to be created with `allow_direct: true`. Unlike
`getStreamMessage()` (regular `$JS.API.STREAM.MSG.GET`, served by the stream leader), Direct Get can
be answered by any replica. The server returns the stored message directly: the payload is the raw
body and the stream/sequence/subject/timestamp travel as `Nats-*` headers (preserved on `rawHeaders`).
A miss is raised as a `JetStreamException` (for example `404 Message Not Found`).

The replica that answers can be a moment behind the stream leader, so a Direct Get right after your own acknowledged
publish can still miss the message (404), or answer with an older message of the subject. The NATS
specification says so (ADR-31), and it holds for every call that reads this way: the methods here,
`counterValue()`, KeyValue `get()` and `getAll()`, Object Store `info()`, `get()`, `getToCallback()` and
`list()`. A stream with one replica has it too once it has a mirror in the same domain with
`mirror_direct: true`, because the mirror's server also answers for its origin. A mirror with a filter or a
subject transform answers for its origin too, from what it stores: a Direct Get of the origin can then answer 404
for a message the origin has, or return it under the mirror's subject. To read what you just
wrote, ask the leader: `getStreamMessage()` with the sequence of the PubAck, or
`getLastMessageForSubject()`.

```php
<?php

declare(strict_types=1);

use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;

$client = new NatsClient(new NatsOptions());
$client->connect()->await();

$js = $client->jetStream();
$js->createStream('EVENTS', ['events.>'], ['allow_direct' => true])->await();
$js->publish('events.order', '{"id":1}')->await();

// Direct Get by stream sequence.
$bySeq = $js->directGetStreamMessage('EVENTS', 1)->await();
echo $bySeq->subject . ': ' . $bySeq->payload . PHP_EOL;

// Direct Get the last message stored on a subject.
$last = $js->directGetLastMessageForSubject('EVENTS', 'events.order')->await();
echo $last->payload . PHP_EOL;

$js->deleteStream('EVENTS')->await();
$client->disconnect()->await();
```

_Verified by: [JetStreamContextTest](tests/Unit/JetStreamContextTest.php) (`testDirectGetStreamMessageReturnsRawBodyAndHeaders`, `testDirectGetLastMessageForSubjectRequestsLastBySubj`, `testDirectGetStreamMessageThrowsOnNotFound`); [JetStreamIntegrationTest::testJetStreamDirectGetStreamMessage](tests/Integration/JetStreamIntegrationTest.php)._

#### Batched / multi Direct Get

For multi-message reads the client adds two batched Direct Get helpers (ADR-31), which **require NATS
server 2.11+** in addition to the stream's `allow_direct`. Each issues a single request whose replies
stream to a private inbox, terminated by a 204 end-of-batch marker (or a final message carrying
`Nats-Num-Pending: 0`); a silent server is bounded by a no-progress interval of `$expiresMs + 1000` ms
(`$expiresMs` defaults to 5000). That interval starts before
inbox setup, covering reconnect and SUB/PUB backpressure. Each data reply renews the same interval,
including replies another reader dispatches while PUB completion is pending. A healthy batch may
therefore take longer than one interval; an incomplete batch with no progress throws its stall
error rather than returning a truncated prefix. The multi-subject helper applies the interval to
separate chunks. Cleanup is bounded by the current interval (#188).
`directGetBatch()` returns a `list<NatsMessage>`; an error status (e.g. `408`) is
raised as a `JetStreamException`.

At the connection's subscription limit the batch fails at once instead of reporting a stalled batch
after `$expiresMs` plus a second: with a `SubscriptionLimitException` naming its inbox (`Direct Get batch for
stream "<stream>" failed: the server may have rejected its reply-inbox subscription
"_INBOX.JS.DGET.<nuid>" because the connection is at its subscription limit (maximum subscriptions
exceeded). A retry subscribes a new one.`) when another read meets the server's `-ERR`, with the
server's error when its own read does. The inbox is confirmed by a `PING` behind its `SUB`, as a pull
fetch's is, under the same rules - several inboxes unconfirmed at once are all treated as rejected
(see [JetStream Pull Consumer (Fetch + ACK)](#jetstream-pull-consumer-fetch--ack), #175).

A batch whose request the server refuses for lack of permission fails at once too (#260): nats-server answers a
Direct Get by a user who may not publish to `$JS.API.DIRECT.GET.<stream>` with
`-ERR 'Permissions Violation for Publish to "<subject>"'` and keeps the connection open, and the call then throws a
`PermissionViolationException` naming that subject, whichever fiber's read meets the `-ERR`, where it used to stall
out its interval and fail with the stall error. `KeyValueBucket::getAll()` and `ObjectStoreBucket::list()`, which read
through `directGetLastForSubjects()` on every server since 2.37.0 (#272), fail the same way, where they used to take
6 s, and take neither of their fallbacks to one Direct Get per key or object: those take the
`UnsupportedFeatureException` of a server without batched Direct Get and the 503 of a stream without Direct Get. A
batch that has received a reply is not refused: the reply shows that its own request got through, so the `-ERR`
answered another publish, and the batch goes on to its end-of-batch marker or its stall (see
[Request/Reply](#requestreply) for how the `-ERR` is matched, #258, #259).

_Verified by: [RefusedDirectGetBatchTest](tests/Unit/RefusedDirectGetBatchTest.php);
[MuxInboxDropWakeupTest::testADirectGetBatchParkedOnTheSocketFailsAsSoonAsAnotherFibersReadBringsTheRefusalOfItsPublish](tests/Unit/MuxInboxDropWakeupTest.php);
[features/auth/userpass_auth.feature](features/auth/userpass_auth.feature)._

- `directGetLastForSubjects(string $stream, array $subjects, int $expiresMs = 5000)` fetches the
  latest message for each named subject in one round trip (`multi_last`). It expects **exact**
  subjects: a subject containing `*` or `>` is rejected with a `JetStreamException`. An empty
  `$subjects` array returns `[]` without contacting the server.
- `directGetBatch(string $stream, array $body, int $expiresMs = 5000)` issues a raw batched request;
  `$body` accepts keys such as `batch`, `seq`, `up_to_seq` and `multi_last`. `$expiresMs` must be
  greater than zero.

```php
$js = $client->jetStream();
$js->createStream('EVENTS', ['events.>'], ['allow_direct' => true])->await();
$js->publish('events.order', '{"id":1}')->await();
$js->publish('events.user', '{"id":2}')->await();

// Latest message per subject, in a single request.
$latest = $js->directGetLastForSubjects('EVENTS', ['events.order', 'events.user'])->await();
foreach ($latest as $msg) {
	echo $msg->subject . ': ' . $msg->payload . PHP_EOL;
}

// Raw batched get over a sequence range (here: up to 10 messages from sequence 1).
$range = $js->directGetBatch('EVENTS', ['seq' => 1, 'batch' => 10])->await();
echo count($range) . ' messages' . PHP_EOL;
```

_Verified by: [JetStreamContextTest](tests/Unit/JetStreamContextTest.php) (`testDirectGetBatchCollectsUntilEob`, `testDirectGetLastForSubjects`, `testDirectGetBatchSurfacesError`, `testDirectGetLastForSubjectsWithEmptySubjectsReturnsEmpty`, `testDirectGetLastForSubjectsRejectsWildcardSubjectWithStar`, `testDirectGetLastForSubjectsRejectsWildcardSubjectWithGreaterThan`, `testDirectGetBatchRejectsZeroExpiresMs`); [JetStreamInboxRejectionTest](tests/Unit/JetStreamInboxRejectionTest.php) (`testADirectGetBatchWhoseInboxSubIsRejectedWhileAnotherReadBringsTheErrFailsAtOnce`, `testAPermissionsViolationNamingTheInboxFailsTheOperationAtOnce`); [JetStreamIntegrationTest::testJetStreamBatchedDirectGet](tests/Integration/JetStreamIntegrationTest.php)._

### Atomic Batch Publish

> 📄 **Runnable example:** [`examples/atomic-batch-publish.php`](examples/atomic-batch-publish.php)

_Verified by: [BatchPublisherTest](tests/Unit/BatchPublisherTest.php) (`testCommitSendsBatchHeadersAndParsesAck`, `testCommitRejectedAtStart`, `testCommitAbortSurfacesError`, `testCommitEmptyBatchThrows`, `testBatchRejectsOversizedId`, `testAddAfterCommitThrows`, `testCountReturnsNumberOfStagedMessages`, `testBatchIdReturnsConstructedId`); [JetStreamIntegrationTest::testJetStreamAtomicBatchPublish](tests/Integration/JetStreamIntegrationTest.php)._

`$js->batch()` opens an atomic (all-or-nothing) JetStream publish batch (ADR-50). Messages are staged
with the fluent `add($subject, $payload, $headers = [])` and sent together on `commit()`, which returns
a `Future<PubAck>`. Every message carries a shared `Nats-Batch-Id` and an incrementing
`Nats-Batch-Sequence`; the final message carries `Nats-Batch-Commit: 1`, on which the server atomically
commits the whole batch and replies with a single `PubAck` whose `batchCount` is the committed count and
whose `batchId` echoes the batch id. If any consistency check fails the entire batch is aborted and
nothing is stored - the failure surfaces as a `JetStreamException`.

This is a NATS 2.12+ feature: the target stream must be created with `allow_atomic` enabled. On a
pre-2.12 server `createStream(..., ['allow_atomic' => true])` is sent and then fails with an
`UnsupportedFeatureException`: a default 2.10 or 2.11 server creates the stream without the field, and
the reply check finds it missing (the stream exists then: inspect it before you change or delete it),
while a strict 2.11 server rejects the field itself (see [NATS Server Version Requirements](#nats-server-version-requirements));
if the stream exists without `allow_atomic`, `commit()` surfaces a `JetStreamException` (e.g. "atomic
publish not enabled"). Pass your own batch id (1..64 characters) to `batch()`, or omit it to have one
generated. A single batch is capped at `BatchPublisher::MAX_MESSAGES` (1000) messages.

```php
<?php

declare(strict_types=1);

use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;

$client = new NatsClient(new NatsOptions());
$client->connect()->await();

$js = $client->jetStream();

// The stream must allow atomic batches (NATS 2.12+).
$js->createStream('ORDERS', ['orders.>'], ['allow_atomic' => true])->await();

// Stage messages, then commit them all atomically.
$batch = $js->batch()
	->add('orders.created', '{"id":1}')
	->add('orders.created', '{"id":2}')
	->add('orders.created', '{"id":3}');

echo $batch->count() . " messages staged in batch {$batch->batchId()}" . PHP_EOL;

$ack = $batch->commit()->await();

echo "Committed {$ack->batchCount} messages (batch {$ack->batchId})" . PHP_EOL;

$js->deleteStream('ORDERS')->await();
$client->disconnect()->await();
```

### Fast-ingest Batch Publish

_Verified by: [FastPublisherTest](tests/Unit/FastPublisherTest.php) (the protocol against a scripted server whose replies are those of nats-server 2.14.10 and 2.15.3: `testABatchOf26AtFlow10UsesItsOwnInboxAndTheReplySubjectsOfTheProtocol`, `testNothingAfterTheFirstMessageIsWrittenBeforeTheFirstAck`, `testMessage200WaitsUntilTheAckFor100Arrives`, `testAStalledMessagePingsAtTheHighestSequenceWhichThePingDoesNotAdvance`, `testAFirstReplyThatDoesNotStartTheBatchFailsTheFirstAdd`, `testAGapInFailModeEndsTheBatchWithItsPubAck`, `testARefusedMessageInOkModeReachesOnErrorAndTheCommitCountsTheSequence`, `testCloseSendsAnEobCommitToTheBatchSubject`, `testTheInfoVersionIsNeverChecked`, `testSettleAfterAStallThatTimedOutSendsAnEobOnANewSubscriptionAndReturnsThePubAck`, `testARefusalAndAGapReadWhileSettleWaitsDoNotEndItsWait`, and more); [FastIngestIntegrationTest](tests/Integration/FastIngestIntegrationTest.php) (against nats-server 2.14 in the second `composer test:e2e` stage, `testSettleEndsAnOpenBatchAndASecondSettleReturnsTheSame` among them, and `testAServerBefore214StoresTheFirstMessageAsAPlainPublish` against the 2.12 fixture in the first)._

`$js->fastPublisher()` starts a fast-ingest batch (ADR-50, NATS server 2.14+): a flow-controlled, non-atomic batch
publisher for callers who need throughput and accept the gap mode they pick. It is opt-in: `publish()`, `batch()` and
the Object Store's `put()` and `putStream()` are unchanged (Object Store has fast uploads of its own, see [Object Store
Fast-ingest Uploads](#object-store-fast-ingest-uploads)). One publisher is one batch; the target stream must be created
with `allow_batched`.

`add($subject, $payload, $headers = [])` publishes a message at once and returns a `Future<FastPubAck>`
(`batchSequence`, and `ackSequence`, the highest batch sequence the server had acknowledged). The first `add()` waits
for the server's first reply, which starts the batch. After that the server sends a flow ack every `msgs` messages
(never less often than the `flow` asked for, often more), and `add()` waits only when `maxOutstandingAcks` acks are
outstanding (1 to 3, default 2), pinging the batch every third of the ack timeout to recover a lost ack. Nothing travels
in headers: the batch's state is in each message's reply subject, `<inbox>.<flow>.<gap>.<seq>.<op>.$FI`, on a control
inbox of the batch's own (`<inboxPrefix>.<batch id>.>`), which is released when the batch ends.

The gap mode decides what a lost message or a refused one does. The server refuses a message that fails its own
check (`Nats-Expected-*` headers), and one that fails a check it makes before the message reaches the batch: a sealed
stream, a server or account limit, a message over the stream's `max_msg_size`, or batch publishing disabled on the
stream.

- `fail` (the default): it ends the batch. Every message up to the end was stored, in order. The call that reads the
  end waits for the PubAck the server ends the batch with: it comes with the next message or the commit, or else with
  the call's first ping, a third of the ack timeout later. That call throws a `FastBatchException` whose `pubAck` is
  that PubAck (`batchCount`: the last batch sequence stored) and whose previous exception is the gap or error notice
  (with the refused message's `batchSequence` and `getErrCode()`, for instance 10054 for a message over
  `max_msg_size`); every later call throws the same way without sending anything.
- `ok` (`continueOnGap: true`): the batch goes on, and `onError` receives each gap and each refused message as a
  `FastBatchException` (`batchSequence`, `getErrCode()`, for instance 10071 for a wrong last sequence). Some messages
  may be missing.

Two errors end the batch in both modes, because the server has dropped it: 10208 (`batch publish ID unknown`) and
10185 (a `Nats-Required-Api-Level` the server does not meet). The call that reads one throws a `JetStreamException`
with that `err_code`, and so does a call whose first message, commit, `close()` or ping is answered with an error.

In both modes `onError` also receives the notices that never end a batch: a 503 status answering an appended message
(no stream captures its subject, so that message is lost; in gap mode `fail` the gap at the next message then ends the
batch), a control reply that is not JSON, and one of a `type` the client does not know. `onError` runs in the fiber of
the next `add()`, `commit()`, `close()` or `settle()`, also of the one that throws the end of the batch; what it throws
goes to the client's `errorListener`. Without an `onError` the notices are dropped.

`commit($subject, $payload)` stores a last message and returns the batch's `PubAck`: `batchId` is the batch id, and
`batchCount` is the batch sequence of the commit, not the number of messages stored (in gap mode `ok`, a batch of four
whose second message was refused commits with count 4 and stores 3). `close()` ends the batch without storing a
message (an EOB commit to the subject of the first message), with `batchCount` the sequence of the last message.

`settle()` ends the batch and returns the server's word on it as a `FastBatchEnd`, also after a call that closed the
publisher without that word: an ack timeout, or a read that failed while the first `add()` or the commit waited. It is
the one call that works on a closed publisher, and it tells three outcomes apart:

- **The server's answer**, in `pubAck` and `failure`. `pubAck` is the PubAck the server ended the batch with, whatever
  its count, and null when the end was an error or a status. `failure` is null when that PubAck counts every message
  sent (the commit's batch sequence, or the EOB commit's minus one); otherwise it is the exception `add()` and
  `commit()` throw for that end: a `FastBatchException` carrying the PubAck after a gap or a refused message, a
  `JetStreamException` with err_code 10208 for a batch the server no longer knows.
- **Nothing sent**, `nothingSent()`: the publisher never sent a message (a fresh one, or a first `add()` or a lone
  `commit()` whose control inbox could not be subscribed), so there is no batch on the server.
- **No answer**: `settle()` throws, a `TimeoutException` after the ack timeout, the subscribe's `ConnectionException` on
  a client that is not connected, the error of a read that failed while it waited, or the server's rejection of the
  control inbox it subscribed again (a `SubscriptionLimitException` or a `ConnectionException`, as `add()` throws it;
  a rejection of an earlier subscription does not count). It may be called again.

An end the publisher knows already (the commit's PubAck, the error or the PubAck a failed call threw) is returned at
once, without sending anything. Otherwise `settle()` subscribes the control inbox again when it was released, sends an
EOB commit at the next batch sequence and waits up to the ack timeout, without pings, for the reply that ends the
batch; a flow ack, a gap or a refused message does not end that wait. When it returns, the server has handled every
message the publisher sent and the publisher sends nothing more, so a caller can clean up what the batch stored
without waiting for the server to abandon the batch. It does not promise that the server's batch has ended: a check
the server makes before a message reaches the batch (a sealed stream, a server or account limit) can answer the EOB
commit with an error and leave the batch open until the server abandons it.

- **One fiber per publisher.** Await each `add()`, `commit()`, `close()` and `settle()` before the next one; a call
  made while another is still running fails without sending anything.
- **End every batch.** A publisher releases its control inbox when the batch ends: `commit()`, `close()`, `settle()`,
  a failure that ends it, or an ack timeout. One left without any of them keeps its inbox subscribed until the
  connection closes.
- **A call that fails.** It closes the publisher (every later `add()`, `commit()` and `close()` then fails without
  sending anything) when the first message or the commit could not be sent, when the connection failed while the
  first `add()` or the commit waited for the server (a fatal `-ERR`, a lost connection, a ping of the commit that
  could not be sent: the reply may have been lost with it), when the client closed for good (reconnect off or given
  up, `disconnect()`) while a stalled `add()` waited, when the server rejected the control inbox, and on an ack
  timeout. It leaves the batch open in two cases, and in neither is the call's message in the batch: an appended
  message that could not be sent (an over-`max_payload` payload, a closed connection: its batch sequence is not used,
  so the server sees no gap), and a control inbox that could not be subscribed for another reason (nothing was sent;
  the next `add()` or `commit()` subscribes again). One exception, with `slowConsumerErrorsFailOperations` or
  `handlerErrorsFailOperations` on: another subscription's overflow or failing handler, read in a stall, fails that
  `add()` with its own error and leaves the batch open with the call's message in it. Either way, `settle()` then
  ends the batch and says where it ended, as the example below does before it cleans up.
- **A stall across a reconnect.** A stalled `add()` has sent its message, which keeps its batch sequence, so it waits
  across a reconnect, as Orbit's does: a fatal `-ERR` or a lost connection does not end it. While the client
  reconnects it skips the pings it cannot send (a reconnect buffer that is full or off), and once the client is back a
  ping recovers the ack the old connection lost. A nonfatal `-ERR` (a permissions violation) goes to the client's
  `errorListener`. The ack timeout still bounds the whole wait: a reconnect that takes longer ends the `add()` with a
  `TimeoutException` and closes the batch.
- **Idle batches.** The server abandons a batch that has had no message for the time its
  `jetstream { limits { batch { timeout } } }` setting gives, 10 seconds by default ([stream.go
  v2.14.10](https://github.com/nats-io/nats-server/blob/v2.14.10/server/stream.go#L501-L511),
  [v2.15.3](https://github.com/nats-io/nats-server/blob/v2.15.3/server/stream.go#L526-L536); the setting is read in
  [opts.go v2.14.10](https://github.com/nats-io/nats-server/blob/v2.14.10/server/opts.go#L2604-L2606),
  [v2.15.3](https://github.com/nats-io/nats-server/blob/v2.15.3/server/opts.go#L2623-L2625)), without a word; what it
  stored stays in the stream. The next message, commit or ping then fails with err_code 10208 (`batch publish ID
  unknown`), which surfaces as a `JetStreamException` at the next read: a stall, the commit, or the `add()` after it.
- **Limits.** By default 1,000 fast-ingest batches in flight per stream and 50,000 per server ([stream.go
  v2.14.10](https://github.com/nats-io/nats-server/blob/v2.14.10/server/stream.go#L501-L511),
  [v2.15.3](https://github.com/nats-io/nats-server/blob/v2.15.3/server/stream.go#L526-L536)): the server settings
  `max_inflight_per_stream` and `max_inflight_total` in the same `batch {}` block (read in [opts.go
  v2.14.10](https://github.com/nats-io/nats-server/blob/v2.14.10/server/opts.go#L2598-L2601), applied in [stream.go
  v2.14.10](https://github.com/nats-io/nats-server/blob/v2.14.10/server/stream.go#L7979-L7989)). The first message of a
  batch past either fails with 10211. A batch has no size limit.
- **Errors at the start.** A stream without `allow_batched` refuses the batch with 10205; a subject no stream captures
  gets the `JetStreamException` (503) of a JetStream publish without responders. Nothing more is sent.
- **Older servers.** `createStream(..., ['allow_batched' => true])` fails with an `UnsupportedFeatureException` on a
  server older than 2.14, like every version-gated field, and a default 2.10 or a non-strict 2.11 server has created
  the stream without the field by then: inspect it before you change or delete it (see [NATS Server Version
  Requirements](#nats-server-version-requirements)). A 2.10 to 2.12 server stores a fast-ingest message as a plain
  publish: the first `add()` (or a `commit()` without one) then throws an `UnsupportedFeatureException` (feature
  `allow_batched`, 2.14) naming the stream and sequence the message was stored at, and sends nothing more. The
  publisher never checks the INFO version.
- **Not covered.** Keep-alive pings while the application is idle, and recovering a batch the server ended while the
  client was away (beyond what the gap mode gives).

```php
<?php

declare(strict_types=1);

use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;
use IDCT\NATS\Exception\FastBatchException;
use IDCT\NATS\Exception\NatsThrowable;

$client = new NatsClient(new NatsOptions());
$client->connect()->await();

$js = $client->jetStream();

// The stream must allow fast-ingest batches (NATS 2.14+).
$js->createStream('METRICS', ['metrics.>'], ['allow_batched' => true])->await();

$fast = $js->fastPublisher(flow: 100, maxOutstandingAcks: 2);
try {
	for ($i = 1; $i < 10_000; $i++) {
		$fast->add('metrics.cpu', (string) $i)->await();
	}
	$ack = $fast->commit('metrics.cpu', 'last')->await();
	echo "Batch {$ack->batchId} committed at batch sequence {$ack->batchCount}" . PHP_EOL;
} catch (FastBatchException $e) {
	// Gap mode `fail`: the batch ended early; messages up to this batch sequence were stored, in order.
	echo 'Stored up to ' . $e->pubAck?->batchCount . ': ' . $e->getMessage() . PHP_EOL;
}

// A batch that must be all or nothing: after a failure, settle() before the cleanup. Once it returns, the server
// stores nothing more of the batch, so the purge does not race a message still on its way. The batch writes to a
// subject nothing else writes to, so that the purge removes this batch's messages and no others.
$fast = $js->fastPublisher();
$subject = 'metrics.upload.' . $fast->batchId();
try {
	foreach (['part-1', 'part-2', 'part-3'] as $part) {
		$fast->add($subject, $part)->await();
	}
	$fast->commit($subject, 'last')->await();
} catch (NatsThrowable $e) {   // an ack timeout and a failed read included, not only a JetStreamException
	$end = $fast->settle()->await();   // throws only when the server does not answer; it may be called again
	if (!$end->nothingSent()) {
		$js->purgeStream('METRICS', ['filter' => $subject])->await();
	}
}

$client->disconnect()->await();
```

### Credentials File Authentication

> 📄 **Runnable example:** [`examples/auth-credentials-file.php`](examples/auth-credentials-file.php)

_Verified by: [CredentialsParserTest](tests/Unit/CredentialsParserTest.php) (`testParseAcceptsCanonicalNscMarkersWithSixDashEnd`, `testFromFileParsesRealNscFixtureWhenPresent`), [NkeySeedSignerTest](tests/Unit/NkeySeedSignerTest.php); [features/auth/jwt_and_nkey_auth.feature](features/auth/jwt_and_nkey_auth.feature)._

```php
<?php

declare(strict_types=1);

use IDCT\NATS\Auth\CredentialsParser;
use IDCT\NATS\Auth\NkeySeedSigner;
use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;

// Parse a .creds file to extract JWT and NKey seed.
$creds = CredentialsParser::fromFile('/path/to/user.creds');
$signer = new NkeySeedSigner($creds['nkeySeed']);

$client = new NatsClient(new NatsOptions(
	servers: ['nats://127.0.0.1:4222'],
	jwt: $creds['jwt'],
	nkey: $signer->publicKey(),
	nonceSigner: $signer,
));
```

### Typed Stream Configuration

> 📄 **Runnable example:** [`examples/typed-stream-configuration.php`](examples/typed-stream-configuration.php)

_Verified by: the [JetStream enums](src/JetStream/Enum/) are exercised end-to-end (all six via `->value`) in [features/jetstream-core/management.feature](features/jetstream-core/management.feature) and [JetStreamContextTest](tests/Unit/JetStreamContextTest.php)._

Stream and consumer configuration supports typed enums for type-safe options:

```php
<?php

declare(strict_types=1);

use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;
use IDCT\NATS\JetStream\Enum\AckPolicy;
use IDCT\NATS\JetStream\Enum\DeliverPolicy;
use IDCT\NATS\JetStream\Enum\DiscardPolicy;
use IDCT\NATS\JetStream\Enum\ReplayPolicy;
use IDCT\NATS\JetStream\Enum\RetentionPolicy;
use IDCT\NATS\JetStream\Enum\StorageBackend;

$client = new NatsClient(new NatsOptions());
$client->connect()->await();

$js = $client->jetStream();

// Create stream with typed configuration.
$js->createStream('ORDERS', ['orders.>'], [
	'retention' => RetentionPolicy::Limits->value,
	'storage' => StorageBackend::Memory->value,
	'discard' => DiscardPolicy::Old->value,
	'max_msgs' => 100_000,
	'max_bytes' => 50 * 1024 * 1024,
	'max_age' => 86_400_000_000_000,  // 24h in nanoseconds
	'num_replicas' => 1,
	'duplicate_window' => 120_000_000_000,  // 2 min in nanoseconds
])->await();

// Create consumer with typed configuration.
$js->createConsumer('ORDERS', 'PROC', 'orders.created', [
	'deliver_policy' => DeliverPolicy::New->value,
	'ack_policy' => AckPolicy::Explicit->value,
	'replay_policy' => ReplayPolicy::Instant->value,
	'max_deliver' => 5,
	'max_ack_pending' => 1000,
	'ack_wait' => 30_000_000_000,  // 30s in nanoseconds
])->await();

$js->deleteConsumer('ORDERS', 'PROC')->await();
$js->deleteStream('ORDERS')->await();
$client->disconnect()->await();
```

### Pull Consumer Batching/Iteration

> 📄 **Runnable examples:** [`examples/pull-consumer-batching-iteration.php`](examples/pull-consumer-batching-iteration.php), [`examples/pull-consumer-graceful-drain.php`](examples/pull-consumer-graceful-drain.php), [`examples/pull-consumer-restart.php`](examples/pull-consumer-restart.php)

_Verified by: [PullConsumerIteratorTest](tests/Unit/PullConsumerIteratorTest.php); [PullConsumerWakeUpTest](tests/Unit/PullConsumerWakeUpTest.php); [PullConsumerConnectionLossTest](tests/Unit/PullConsumerConnectionLossTest.php); [PullConsumerConnectionEndingFrameTest](tests/Unit/PullConsumerConnectionEndingFrameTest.php); [PullConsumerServerErrorTest](tests/Unit/PullConsumerServerErrorTest.php); [OperationServerErrorReportingTest](tests/Unit/OperationServerErrorReportingTest.php); [PullConsumerClientDrainTest](tests/Unit/PullConsumerClientDrainTest.php); [PullConsumerReconnectTest](tests/Unit/PullConsumerReconnectTest.php); [PullConsumerOverflowTest](tests/Unit/PullConsumerOverflowTest.php); [JetStreamIntegrationTest::testJetStreamPullIteratorBatching](tests/Integration/JetStreamIntegrationTest.php); [JetStreamIntegrationTest::testAPullConsumerRestartedWithStopAndHandleInOneTickHandsWhatFollowsToTheNewHandler](tests/Integration/JetStreamIntegrationTest.php); [features/jetstream-core/consumer_helpers.feature](features/jetstream-core/consumer_helpers.feature)._

The fluent `PullConsumerIterator` drives the pipelined pull engine: it keeps up to `setDepth()` (default 2) pull round-trips in flight while your handler processes earlier ones, preserving message order, with configurable batch size, expiry, and iteration count. `setOnError()` receives errors the engine does not treat as routine, and `stop()` / `drain()` end the run from inside the handler or from another fiber (a signal handler's timer, a supervisor), ending the engine's wait on the socket at once; a `drain()` still lets the pulls already in flight complete first:

```php
<?php

declare(strict_types=1);

use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;
use IDCT\NATS\Core\NatsMessage;
use IDCT\NATS\JetStream\JetStreamContext;

$client = new NatsClient(new NatsOptions());
$client->connect()->await();

$js = $client->jetStream();

// Process messages in batches of 10, up to 5 iterations.
$totalProcessed = $js->pullConsumer('ORDERS', 'PROC')
	->setBatching(10)
	->setExpiresMs(5000)
	->setIterations(5)
	->handle(function (NatsMessage $msg, JetStreamContext $js): void {
		echo 'Processing: ' . $msg->payload . PHP_EOL;
		$js->ack($msg)->await();
	})->await();

echo "Processed {$totalProcessed} messages total." . PHP_EOL;

$client->disconnect()->await();
```

`stop()` and `drain()` act on the runs active when they are called, and each `handle()` run has stop and drain flags of its own (#189), so `stop()` followed by `handle()` restarts the consumer, in the same tick too, as a supervisor that changes the batch size on a signal does: the earlier run ends on its stop, its pull inbox released (or never subscribed, when the stop came before the run's engine started, #198) and whatever it holds left undelivered as after any `stop()`, and the new run starts clean, with the settings it was started with. After `drain()` and `handle()` the earlier run still delivers its pulls in flight to its own handler, next to the new run, and then ends without pulling again. The earlier run's handler may still be running when the new run starts, while it awaits an ack as another fiber restarts the consumer, say, or when the handler restarts its own consumer: await the earlier run's future first where two handlers must never run at once. Runs started on one iterator without a `stop()` in between all go on, sharing a priority group's pin, and one `stop()` ends them all, each at once. A `stop()` or `drain()` outside a run changes no later run. Up to 2.24.6 the runs of one iterator shared its two flags, so a `handle()` while a run was still active cleared a `stop()` or `drain()` that run had not seen yet: the earlier run went on next to the new one, with its own handler and settings, the two splitting the stream between them, until a later `stop()` reached it at its pull's deadline (its expiry plus a second).

Each run's initial pull-inbox subscription uses one `requestTimeoutMs` budget for connection readiness, its `SUB` write and any failed-write recovery. `stop()` or `drain()` during this setup ends the run promptly with zero messages processed and no pull issued (#198). A signal latched before the engine starts skips the subscription. Without a signal, setup waits for recovery within that budget and then pulls normally; a timeout fails the run with a `TimeoutException` (`Subscribe to "_INBOX.JS.PULL.….*" timed out within the operation budget`), or with the inbox's rejection when the server already rejected it (the run's reply inbox, below). This is the iterator's `drain()`; draining the client has its own shutdown contract (see [Graceful Drain](#graceful-drain)). Up to 2.25.8 a `stop()` or `drain()` during that setup was seen only once the setup ended: when the reconnect came back, the run subscribed its inbox on the new connection only to release it at once, and when it did not within `requestTimeoutMs`, `handle()` failed with the subscribe's `TimeoutException` although the run had been told to stop; a `SUB` write that met a dead socket again could add a second `requestTimeoutMs`.

```php
<?php

declare(strict_types=1);

use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;
use IDCT\NATS\Core\NatsMessage;
use IDCT\NATS\JetStream\JetStreamContext;

$client = new NatsClient(new NatsOptions());
$client->connect()->await();

$handler = function (NatsMessage $msg, JetStreamContext $js): void {
	$js->ack($msg)->await();
};

// An infinite run (no setIterations()).
$iterator = $client->jetStream()->pullConsumer('ORDERS', 'PROC')->setBatching(10);
$run = $iterator->handle($handler);

// Later, a supervisor reconfigures the consumer: the current run ends on its stop, and the
// new run pulls with the new batch size. Awaiting the stopped run first is optional.
$iterator->stop();
$newRun = $iterator->setBatching(3)->handle($handler);
$stoppedRunProcessed = $run->await();

// At shutdown, one stop() ends every run still active on the iterator.
$iterator->stop();
$newRun->await();

$client->disconnect()->await();
```

A run that fails hands your handler what its pulls have received before `handle()` throws (#197). The engine holds a pull's messages until the pull completes (its batch full, a status from the server, or its deadline), so a run can fail with messages the handler has not seen yet: when its read fails because the connection is going (lost with `waitForReconnect: false`, a reconnect that gave up, reconnect off, or a fatal `-ERR` or a `PONG` the socket would not take where the run does not go on past it, see below), when a pull's write fails (the reconnect it ran gave up, or reconnect is off), when the server rejects the run's reply inbox (see below), or when the read fails for a reason the options make its own (another subscription's handler with `handlerErrorsFailOperations`, an overflow with `slowConsumerErrorsFailOperations`). The handler gets them first, in the order they arrived, and `handle()` then throws that error unchanged, so you still learn why the run ended. The server counted those messages as delivered: dropped with the run, as they used to be, they came again only after the ack wait, or never on a consumer without acks (`ack_policy: none`) or with `max_deliver: 1`, which is also why `fetchBatch()` returns its partial batch when its read fails with the connection going. A `stop()` made before or during that delivery leaves the rest undelivered, as anywhere else, and so does a `disconnect()` before or during it, or a `drain()` of the client once its budget has run out: the close discards them, as `disconnect()` discards any message received and not yet handed to a handler (see [Graceful Drain](#graceful-drain)), rather than run your handler after the close has returned, with every ack failing. A `drain()` of the client within its budget does not: your handler gets them, and its acks go out (#207, see below). The iterator's `drain()` changes nothing for a run that fails: it lets the pulls in flight complete, and a failure meanwhile hands over what they hold all the same. The handler's acks go out as any publish does then: buffered while a reconnect is in flight (see [Reconnect Behavior](#reconnect-behavior), item 5), sent on a connection the failure left open, and failing on a closed one (reconnect off, a reconnect that gave up), the message then processed but left unacked, so the server delivers it again after the ack wait unless the consumer's `max_deliver` is reached. A handler that throws during that delivery, such as the one above when its ack fails on a closed connection, ends it: the rest is left undelivered and unacked, for the server to deliver again after the ack wait (never on a consumer without acks or with `max_deliver: 1`), and its exception goes to the `errorListener` and to the logger (`NATS connection error: ...`), since `handle()` throws the run's own failure, which came first. A handler that throws at any other time ends the run at once, as always, with its own exception and the other messages left undelivered. Before that hand-over the run closes its reply inbox to new deliveries (#212): on an open connection it writes the inbox's `UNSUB` with a `PING` behind it, and what the server sent before the `UNSUB` still reaches the pulls, and so your handler, in order, once the server's `PONG` is in, within one `requestTimeoutMs` budget; while a reconnect is under way the inbox is only taken out of the reconnect's replay, and while the client's `drain()` is under way the drain's own `UNSUB` and flush stand in for it. The server then stops serving the run's pulls, so what is published while your handler works through the hand-over stays in the stream for the next pull, neither delivered nor counted. It used to go to the failed run's pulls for as long as the hand-over lasted, and the run dropped it unacked: on a consumer without acks or with `max_deliver: 1` it was lost. The release costs the failing run one round trip. One that runs out of its budget (a server that does not answer the `PING`, a peer that stopped reading) or whose read fails is reported to the `errorListener` and the logger as a warning, never in place of the run's own failure, and what the server sends after that is not delivered to the failed run; a `stop()` ends the release at once, the rest left undelivered as above. _Verified by: [PullConsumerConnectionLossTest](tests/Unit/PullConsumerConnectionLossTest.php); [PullConsumerFailedRunInboxReleaseTest](tests/Unit/PullConsumerFailedRunInboxReleaseTest.php); live: [JetStreamIntegrationTest::testAFailedPullConsumerRunLeavesWhatIsPublishedDuringItsHandOverForTheNextPull](tests/Integration/JetStreamIntegrationTest.php)._

A run's read that meets an `-ERR` the server keeps the connection open for (`maximum subscriptions exceeded`, `Invalid Publish Subject`, a `Permissions Violation` such as `... for Publish with Reply of ...`) reports it to the `errorListener` and to the logger (`NATS connection error: ...`) and goes on, finite or infinite, its pulls and what they hold kept (#209). Such an `-ERR` answers a `SUB` or `PUB` of something else on the connection, such as an application's `subscribe()` beyond the subscription limit, and used to end the run with `ConnectionException: Server sent error frame: ...`, though the run had nothing to do with it. The server's rejection of the run's own reply inbox still ends it, with the `JetStreamException` naming the inbox (see below), also when the run's own read is the one that meets the `-ERR`. Another subscription's handler failure under `handlerErrorsFailOperations` and an overflow under `slowConsumerErrorsFailOperations` still end the run when they share a chunk with such an `-ERR`, and a fatal `-ERR` keeps the rules above and below.

An infinite run (no `setIterations()`) goes on when a frame ends the connection, as it goes on after a lost connection, once the reconnect has reopened it (#210). Such a frame is a fatal `-ERR`, such as `Stale Connection`, which the server sends to a client that left its `PING`s unanswered for a few intervals (a handler that blocks the event loop with synchronous work, a paused process), or `User Authentication Expired` for a user JWT that `jwtProvider` renews on the reconnect, or a server `PING` whose `PONG` the socket would not take. With reconnect on and `waitForReconnect` enabled, the defaults, the frame's error goes to the `errorListener` and to the logger (`NATS connection error: Server sent error frame: 'Stale Connection'`) instead of out of `handle()`; what the pulls held when the connection ended goes to the handler as part of the run, in the order it arrived, and counts in the result of `handle()` (a `stop()` or a `disconnect()` ends that delivery as above, while the client's `drain()` lets it finish, see below, a pinned group takes its pin from it as from any delivery, and a handler that throws there ends the run with its own exception); and the run then pulls on the new connection. It used to end with the frame's error although the connection was open again, so that a worker stopped consuming until something started it again. A pull status that the same read brought, in the frame's chunk, is looked at before the run pulls on, as one read before a lost connection is (#214): a terminal one, such as the `409 Consumer Deleted` that a process blocked long enough to draw `Stale Connection` can find in the socket next to that `-ERR`, goes to `onError` once and ends the run with its count, with no pull on the new connection; a `423` drops the group's pin; a routine one changes nothing; and a pull that brought messages keeps its status unread, as in the retire phase. Such a status used to leave with the pulls, so that a run on a deleted consumer polled on, `onError` hearing only a 503. _Verified by: [PullConsumerConnectionEndingFrameTest](tests/Unit/PullConsumerConnectionEndingFrameTest.php), [PullConsumerStatusInTheChunkOfAConnectionEndingFrameTest](tests/Unit/PullConsumerStatusInTheChunkOfAConnectionEndingFrameTest.php)._ A finite run still ends with the frame's error, as above, and so does an infinite one with reconnect off or `waitForReconnect: false`, whose connection you are closing, or whose reconnect gave up, or whose new server refused the credentials, while the read that met the frame was still waiting for it. A reconnect that gives up only after that read stopped waiting for it (the read waits at most the run's `setExpiresMs()` plus one second), as one against a server that stays down does with the default options, ends the run as after a lost connection: the frame's error has gone to the `errorListener`, and `handle()` throws `Reconnect attempts exhausted`. Likewise, with `reconnectBufferSize: 0`, a pull the run issues while a reconnect that outlasted that read's wait is still under way is refused, and `handle()` throws `Connection is not open`, as after a lost connection.

An infinite run hands your handler every message it receives, across a reconnect too (#187). When the connection reconnects, the run cannot tell which of its pull requests the server still holds: a server that restarted forgot them, but one that outlived the connection (a dropped socket, a `Stale Connection` close) serves them once the reconnect has subscribed the run's reply inbox again, and a pull the run writes during the outage goes out from the reconnect buffer afterwards. So the run ends its pulls in flight and pulls again at once, and what they had received goes to your handler first, in the order it arrived; a status one of them got on the old connection, such as a `409 Consumer Deleted` or a `423` for a stale pin, neither ends the run nor drops a group's pin. What the server sends for a request the run no longer counts goes to the run's newer pulls, and what none of them has room for is held for your handler, in arrival order, behind what the pulls hold, and counts in the result of `handle()`: across a reconnect your handler can get more messages than `setBatching()` times `setDepth()`, and the run issues no new pull until it has handed them over. The iterator's `drain()`, the client's `drain()` within its budget and a run that fails hand those messages over as they hand over what the pulls hold, and `stop()`, `disconnect()` and a `drain()` whose budget has run out leave them unacked. A terminal status, such as `409 Consumer Deleted`, also hands over what the pulls behind the one it ended hold before `handle()` resolves. Before it reports that status to `onError`, the run closes its reply inbox to new deliveries (#211), as a run that fails does (#212): the inbox's `UNSUB` with a `PING` behind it, and what the server sent the pulls behind the status before the `UNSUB` read into them until the `PONG`, within one `requestTimeoutMs` budget, whatever their expiry and also with nothing behind the status. That covers a consumer deleted and recreated under the same name while your handler works: the waiting pull's `409 Consumer Deleted` waits unread on the socket, the refill the run issues when the handler returns reaches the recreated consumer, which serves it at once, and its messages, a read after the `409`, used to be read after the run's `UNSUB` and dropped (lost on a consumer with `ack_policy: none` or `max_deliver: 1`); they now reach your handler and count in the result. `onError` gets the status once, after the release, with nothing more routed to the run; a `stop()` made during the release returns the count delivered so far without calling `onError`, a rejection of the inbox recorded meanwhile ends the run with the rejection instead, and the client's `drain()` asking for the hand-over meanwhile ends it with the hand-over. The run never pulls again on that path. _Verified by: [PullConsumerTerminalStatusInboxReleaseTest](tests/Unit/PullConsumerTerminalStatusInboxReleaseTest.php); live: [JetStreamIntegrationTest::testAPullConsumerRunEndedByATerminalStatusHandsOverWhatALaterPullReceivedAfterIt](tests/Integration/JetStreamIntegrationTest.php)._ The run used to drop such messages, and the server delivered them again only after `ack_wait`, or never on a consumer with `ack_policy: none` or `max_deliver: 1`. A finite run (`setIterations()`) is unchanged: it does not end its pull at a reconnect, keeps its exact count, and drops a message past its last pull's batch, as `fetchBatch()` drops one past its batch. _Verified by: [PullConsumerReconnectTest](tests/Unit/PullConsumerReconnectTest.php); [PullConsumerOverflowTest](tests/Unit/PullConsumerOverflowTest.php); live: [JetStreamIntegrationTest::testAPullConsumerHandlesWhatARequestTheServerKeptAcrossAReconnectBrings](tests/Integration/JetStreamIntegrationTest.php)._

Closing the connection while a run goes on follows the rule of the connection's own queues: the client's `drain()` hands over what the run's pulls hold, and `disconnect()` discards it, wherever the run is (#207). Once the drain's flush is done, the run hands every pull in flight to your handler, in the order the messages arrived, while the connection is Draining, so that the acks your handler publishes (`ack()`, `nak()`, `term()`, `inProgress()`) still go out, and `drain()` waits for that, your handler included, within its budget (about `requestTimeoutMs`); the run then ends, and `handle()` resolves with its count, as after the iterator's `drain()`. A drain that first waits for a reconnect also hands over what the pulls held before the connection dropped, since an ack is valid on any connection. The requests your handler makes during that hand-over are taken too (#213): `ackSync()` is confirmed, and a JetStream publish or a Key/Value read or write gets its reply, also when the worker has made no request before, all within the drain's budget; one still waiting when the budget runs out fails with `Connection is not open`, and the rest of the pull is discarded and counted (see [Graceful Drain](#graceful-drain)). Before 2.24.4 those requests failed at once with `Connection is not open`, and every message the drain handed over to a handler that acked with `ackSync()` came again after the ack wait. Code the run calls (its handler, its `onError`, the `errorListener` or logger while the run reports to them) that awaits the client's `drain()` holds that drain for its whole budget, as a subscription handler that awaits it does: the drain waits for the very hand-over that waits for it, and the rest of the pull is then discarded. Stop or drain the iterator there and drain the client once `handle()` has resolved, or start the client's `drain()` from another fiber, such as a signal handler, or without awaiting it. While the client drains, the run issues no new pull, which could bring nothing once the drain has unsubscribed the run's inbox, and a run with nothing in flight ends with its count. When the budget runs out first, `drain()` closes the connection anyway: the rest is discarded from its `drain deadline exceeded` report on, which counts it, also while the connection is being closed, and `handle()` still resolves with what was handed over, unless the run was writing a pull as the drain closed the connection, which fails `handle()` with that write's error. A handler that throws during that hand-over ends the run with its own exception, as anywhere else, and a `stop()` leaves the rest undelivered; `drain()` does not wait out its budget for either. When the connection is lost, or a fatal `-ERR` ends it, during the drain's flush, the run still hands over what it holds, as the drain delivers its own backlog then, but the acks of that hand-over fail or are lost with the connection. A `disconnect()`, from your handler or from another fiber, ends whatever delivery is under way before the next message, the hand-over of a pull the run retires included, and the hand-over the client's `drain()` asked for: the rest stays unacked, for the server to deliver again after the ack wait (lost on a consumer without acks or with `max_deliver: 1`). `handle()` then fails, with `Connection is not open` where the run's next read or pull meets the closed connection, or with the transport's own error (`The connection is gone`) where its next pull's write meets a `disconnect()` from another fiber that is still closing the connection. It resolves with its count instead where the client's `drain()` had already asked the run for its hand-over, and where a finite run has no pull left to issue. A `drain()` that finds no connection to drain (its budget ran out before the reconnect it waited for was done, or that reconnect gave up) asks no run: the run's read fails, and what it holds is discarded, `handle()` failing with `Connection is not open` or the reconnect's own error (`Reconnect attempts exhausted`). Nor does a `drain()` whose flush a `disconnect()` cut short: the run fails as after any `disconnect()`. The client's `drain()` used to close the connection under the run, so that a worker that drained its client on `SIGTERM` lost what the pulls held (gone on a consumer without acks, delivered again after the ack wait otherwise), and a pull the run retired was handed over whole after a `disconnect()`, your handler running after the close had returned with every ack failing. _Verified by: [PullConsumerClientDrainTest](tests/Unit/PullConsumerClientDrainTest.php); [PullConsumerConnectionLossTest](tests/Unit/PullConsumerConnectionLossTest.php) (`testAnApplicationCloseDiscardsWhatThePullHoldsOnADisconnectAndHandsItOverOnADrain`, `testADisconnectFromTheHandlerEndsTheHandOverOfARetiredPull`, `testADisconnectFromAnotherFiberDuringTheRetirePhaseLeavesTheRestUndelivered`, `testADisconnectThatDiscardsAFullPullDoesNotEndAFiniteRunAsAnEmptyRetire`, `testADisconnectDuringTheRetirePhaseDoesNotTurnALaterPullsStatusIntoTheRunsEnd`); [PullConsumerConnectionEndingFrameTest](tests/Unit/PullConsumerConnectionEndingFrameTest.php) (`testAConnectionDrainUnderWayWhenTheFramesErrorReachesTheEngineEndsTheRunAfterTheHandOver`, `testAClientDrainDuringTheHandOverLetsItFinishAndTheRunWritesNoPullAfter`)._

The run's reply inbox (`_INBOX.JS.PULL.<nuid>.*`) is confirmed by a `PING` behind its `SUB`, as a pull fetch's is (see [JetStream Pull Consumer (Fetch + ACK)](#jetstream-pull-consumer-fetch--ack)). At the connection's subscription limit a limit `-ERR` read before that confirmation, whichever fiber's read meets it, fails `handle()` fast with a `JetStreamException` (`Pull consumer reply inbox "_INBOX.JS.PULL.<nuid>.*" may have been rejected by the server because the connection is at its subscription limit ('maximum subscriptions exceeded'). ...`), the inbox released, where the engine used to retire pull after pull at their deadlines (#175); a permissions violation naming the inbox fails it the same way (#167), also one that comes mid-run, as nats-server sends when a configuration reload withdraws the permission. Either way the handler first gets what the pulls received before the rejection, as above (#197), on a connection that is still open. A mid-run rejection that another read meets while the engine is not reading for it (your handler's own `processIncoming()`, an application's read loop while the handler or `onError` waits, or a reconnect's replay of the inbox) ends the run the same way, once the handler or `onError` returns, or at once while the run waits for its pulls or in its idle backoff, and no further pull goes out on the rejected inbox, nor the retry of a pull whose write failed (#206). A pull already handed to the socket, or already in the reconnect buffer, still goes out. A finite run that has delivered its last batch throws the rejection too, rather than return its count, and so does a run that a later pull's terminal status, such as `409 Consumer Deleted`, would have ended. A `stop()` keeps its precedence, and `handle()` then returns its count; a handler or `onError` that throws ends the run with its own exception. Such a rejection used to be seen only once the run's next pulls, which no reply could reach, had waited out their deadline, up to `setExpiresMs()` plus a second later, and a finite run with no pull left to issue returned as usual, without the error; on a server with leaf nodes or gateways, nats-server can serve such a pull although nobody receives its reply, so it could take a batch that, on a consumer with `ack_policy: none` or `max_deliver: 1`, was lost. Start the consumer again once the permission is back or a subscription slot is free.

A run whose pulls the server refuses for lack of permission ends the same way (#260). nats-server answers a pull by a user who may not publish to `$JS.API.CONSUMER.MSG.NEXT.<stream>.<consumer>` with `-ERR 'Permissions Violation for Publish to "<subject>"'` and keeps the connection open, so no message and no status ever come for it. Whichever fiber's read meets that `-ERR`, the run's own, your handler's `processIncoming()` or an application's read loop, the handler first gets what the pulls hold, no further pull goes out, `onError` is not called, and `handle()` throws a `PermissionViolationException` whose `getSubject()` is the pull subject (with the domain or API prefix of `jetStream()`), which is not a `JetStreamException`. That holds for a finite run and an infinite one alike, and also for a run whose pulls have received messages: its next pull would go to the same subject from the same connection, and the permissions are the user's. A `stop()` keeps its precedence, and a handler that throws still ends the run with its own exception, as for a rejected inbox. A finite run used to end at its pull's expiry as if the stream were empty, `handle()` returning 0, and an infinite run kept sending a refused pull per depth slot every `setExpiresMs()` plus a second, for ever, with nothing delivered and only the `errorListener` hearing of each `-ERR`. The `-ERR` is matched by subject: a refused plain publish to the pull subject ends the run too, and one whose subject the client cannot match, such as a subject the account maps to another one, ends nothing (see [Request/Reply](#requestreply), #258, #259). Grant the user permission to publish to the pull subject and start the consumer again.

_Verified by: [JetStreamInboxRejectionTest](tests/Unit/JetStreamInboxRejectionTest.php) (`testAPullConsumerWhoseInboxSubIsRejectedWhileAnotherReadBringsTheErrFailsFast`, `testAPullConsumerWhoseReplayedInboxIsRejectedByTheNewServerFailsWithTheLimitError`); [PullPipelineTest::testPermissionRejectedPullInboxFailsFastInsteadOfSpinning](tests/Unit/PullPipelineTest.php); [PullConsumerConnectionLossTest::testARunWhoseInboxIsRejectedHandsTheHandlerWhatItsPullReceivedFirst](tests/Unit/PullConsumerConnectionLossTest.php); [PullConsumerInboxRejectionTest](tests/Unit/PullConsumerInboxRejectionTest.php); [GuardedPublishTest](tests/Unit/GuardedPublishTest.php); [PullConsumerRefusedPullTest](tests/Unit/PullConsumerRefusedPullTest.php); [features/auth/userpass_auth.feature](features/auth/userpass_auth.feature)._

### Pull Consumer Priority Groups

> 📄 **Runnable example:** [`examples/pull-consumer-priority-groups.php`](examples/pull-consumer-priority-groups.php)

_Verified by: [PullConsumerIteratorTest::testHandleRePinsOnStalePin](tests/Unit/PullConsumerIteratorTest.php); [PullConsumerIteratorTest::testBuildPullIncludesAllOptionalFields](tests/Unit/PullConsumerIteratorTest.php); [JetStreamContextTest::testCreateConsumerWithPriorityGroups](tests/Unit/JetStreamContextTest.php); [JetStreamContextTest::testUnpinConsumer](tests/Unit/JetStreamContextTest.php); [JetStreamContextTest::testPinIdOf](tests/Unit/JetStreamContextTest.php); [PullConsumerPinRetentionTest](tests/Unit/PullConsumerPinRetentionTest.php); [JetStreamIntegrationTest::testJetStreamPinnedGroupKeepsItsPinWhenARunEndsBeforeItsFirstPullRetires](tests/Integration/JetStreamIntegrationTest.php)._

ADR-42 priority groups let several pull clients share one consumer while the server steers delivery. Create the consumer with `priority_groups` (a non-empty array of 1..16-character group names) and a `priority_policy` - one of `overflow`, `pinned_client`, or `prioritized`. The priority-group fields require **NATS server 2.11+**; the `prioritized` policy requires **2.12+**. A default 2.10 server drops the priority-group fields, and the consumer create call then fails with the reply check's `UnsupportedFeatureException`; a 2.11 server rejects a `prioritized` policy itself. See [NATS Server Version Requirements](#nats-server-version-requirements).

Then pull under a group with the `PullConsumerIterator` setters: `setGroup()` (required for any priority policy), and as the policy needs them `setPriority()` (0-9, for `prioritized`), `setMinPending()` / `setMinAckPending()` (for `overflow`), plus the general `setMaxBytes()` and `setNoWait()`. Under the `pinned_client` policy the server pins one client at a time: the iterator automatically captures the `Nats-Pin-Id` from the messages it receives and resends it on subsequent pulls, and transparently re-pins if the pin goes stale (the server returns a 423 status). Call `JetStreamContext::pinIdOf($msg)` to read a message's pin id, and `JetStreamContext::unpinConsumer($stream, $consumer, $group)` to release the active pin so another client can take over.

The pin is remembered as soon as a message carrying it arrives, before the handler sees the message, and it is the iterator's: a later `handle()` on the same iterator resends it in its first pull, however the earlier run ended - a failure, `stop()`, a lost connection or the client's `drain()`, also before its first batch was delivered (#208). Only a 423 that rejects the pin the iterator's own pull sent clears it; a 423 that arrives late for an older pin leaves a newer one alone. A grouped run pulls one request at a time until the first batch under its pin has been delivered, then up to `setDepth()`; a run that starts with the pin pipelines at once. A new iterator starts without a pin. Up to 2.25.8 the pin was taken only from a batch the run delivered: a run that ended while its first pull still held messages left the iterator without the pin, and the next `handle()` pulled without it, so the server held that pull, and every other client of the group, until the pin's `priority_timeout` (two minutes by default) had passed.

```php
<?php

declare(strict_types=1);

use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;
use IDCT\NATS\Core\NatsMessage;
use IDCT\NATS\JetStream\JetStreamContext;

$client = new NatsClient(new NatsOptions());
$client->connect()->await();

$js = $client->jetStream();

// Create a pull consumer with a pinned-client priority group (NATS 2.11+).
$js->createConsumer('ORDERS', 'PROC', null, [
	'priority_groups' => ['g1'],
	'priority_policy' => 'pinned_client',
])->await();

// Pull under the group. The iterator captures and resends the Nats-Pin-Id
// automatically, and re-pins transparently if the pin goes stale (423).
$totalProcessed = $js->pullConsumer('ORDERS', 'PROC')
	->setGroup('g1')
	->setBatching(10)
	->setExpiresMs(5000)
	->setIterations(5)
	->setMaxBytes(1048576)
	->handle(function (NatsMessage $msg, JetStreamContext $js): void {
		// Inspect the pin id carried by the first message of the pinned group.
		$pinId = $js->pinIdOf($msg); // string|null
		echo 'Processing: ' . $msg->payload . PHP_EOL;
		$js->ack($msg)->await();
	})->await();

echo "Processed {$totalProcessed} messages total." . PHP_EOL;

// Release the active pin so another client can take over the group.
$js->unpinConsumer('ORDERS', 'PROC', 'g1')->await();

$client->disconnect()->await();
```

### Stream Mirroring and Sourcing

> 📄 **Runnable example:** [`examples/stream-mirroring-and-sourcing.php`](examples/stream-mirroring-and-sourcing.php)

_Verified by: [StreamSourceTest](tests/Unit/StreamSourceTest.php); [features/jetstream-core/config_helpers.feature](features/jetstream-core/config_helpers.feature) (live source filtering + mirror replication); [DurableSourcingIntegrationTest](tests/Integration/DurableSourcingIntegrationTest.php) (the second `composer test:e2e` integration stage, against the `nats-214` fixture, a 2.14+ server; against the default `nats` fixture (2.12) only the refusals run)._

Use `StreamSource` to build mirror/source configuration arrays:

```php
<?php

declare(strict_types=1);

use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;
use IDCT\NATS\JetStream\Configuration\StreamSource;

$client = new NatsClient(new NatsOptions());
$client->connect()->await();

$mirror = StreamSource::mirror('ORDERS')->toArray();

$aggregateSources = [
	StreamSource::source('ORDERS')->filterSubject('orders.>')->toArray(),
	StreamSource::source('PAYMENTS')->startSeq(100)->toArray(),
];

$remoteMirror = StreamSource::mirror('ORIGIN')
	->external('$JS.hub.API', '_DELIVER.hub')
	->toArray();

var_dump($mirror, $aggregateSources, $remoteMirror);

$client->disconnect()->await();
```

Use those arrays in `createStream()` or `updateStream()` options. Source configurations work with the current high-level API and are covered against the live fixture stack. Mirror-only stream configs also work through `createStream()` when you pass an empty `subjects` list together with the `mirror` configuration. `createStream()` and `addStream()` send a stream without subjects of its own (a mirror, or a stream that only sources) without the `subjects` key, as nats.go and the `nats` CLI do, and when the server answers err_code 10058, once more with `"subjects":[]` and nothing else changed (#401): the server stores such a stream without the list, so after a restart and in a cluster only the form without the key matches it, while a stream an earlier release made with `[]` matches the second form until the server restarts. Any other answer to the first request is passed on as it is. `updateStream()` leaves an empty `subjects` list out, with no retry. An earlier release's create of such a stream that this release made or updated is refused with 10058, as it already is after a restart.

#### Durable sourcing (NATS 2.14+)

A 2.14+ server sources or mirrors a WorkQueue or Interest stream reliably by itself (ADR-60): give the origin as above (`StreamSource::source('JOBS')`, `StreamSource::mirror('JOBS')`) and the server creates a durable consumer with the `flow_control` ack policy on the origin, so a message leaves the origin only after the sourcing stream has stored it. It removes that consumer together with the sourcing stream. Nothing new is needed in the client's config for this.

Name a consumer of your own with `StreamSource::consumer($name, $deliverSubject)` when its configuration should be yours or it should outlive the sourcing stream (deleting the sourcing stream leaves a consumer of your own in place). ADR-60 moves the start sequence, start time and filter subject onto that consumer: `toArray()` refuses `consumer()` together with `startSeq()`, `startTime()` or `filterSubject()` with a `JetStreamException` that names them (the server's own error, err_code 10215 for a source and 10213 for a mirror, names no field).

Create the consumer first, on the origin, and give the source its exact deliver subject. The server checks neither when the sourcing stream is created: a stream that names a consumer that does not exist, delivers to another subject or acks explicitly is created without an error and stays empty (a consumer created later is picked up on a retry, after seconds or tens of seconds). For the consumer, a durable name, a deliver subject outside the origin's own subjects and `AckPolicy::FlowControl` are enough: the server sets `flow_control` and the 1 s idle heartbeat itself, and refuses `ack_wait`, `backoff` and a positive `max_deliver` on it.

```php
<?php

declare(strict_types=1);

use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;
use IDCT\NATS\JetStream\Configuration\ConsumerConfiguration;
use IDCT\NATS\JetStream\Configuration\StreamConfiguration;
use IDCT\NATS\JetStream\Configuration\StreamSource;
use IDCT\NATS\JetStream\Enum\AckPolicy;
use IDCT\NATS\JetStream\Enum\RetentionPolicy;

$client = new NatsClient(new NatsOptions());
$client->connect()->await();
$js = $client->jetStream();

$js->addStream(StreamConfiguration::create('JOBS')->subjects('jobs.>')->retention(RetentionPolicy::WorkQueue))->await();

// 1. The consumer, on the origin.
$js->addConsumer('JOBS', ConsumerConfiguration::create()
	->durable('JOBS_ARCHIVE')
	->deliverSubject('deliver.jobs.archive')
	->ackPolicy(AckPolicy::FlowControl))->await();

// 2. The sourcing stream names it, with the same deliver subject.
$js->createStream('ARCHIVE', [], [
	'sources' => [StreamSource::source('JOBS')->consumer('JOBS_ARCHIVE', 'deliver.jobs.archive')->toArray()],
])->await();

$client->disconnect()->await();
```

The client checks the server version for neither of the two; a server before 2.14 answers:

| Request | 2.10, 2.11 | 2.12 |
| --- | --- | --- |
| a consumer with `AckPolicy::FlowControl` | refused: 400, err_code 10025 (`invalid JSON`) | refused: 400, err_code 10025 (`invalid JSON`) |
| a source or mirror with `consumer()` | the stream is created without `consumer` and sources the old way; the client does not notice | refused: 400, err_code 10025 (`unknown field "consumer"`) |
| a WorkQueue origin sourced without `consumer()` | sourced the old way, which the server did not support for such an origin before 2.14: the work queue is emptied at once | as 2.10 and 2.11 |

Each refusal is a plain `JetStreamException` (`getCode()` 400, `getErrCode()` 10025). With the order above, an older server already refuses step 1. When you set the source up against a server of unknown version, check the `StreamInfo` that `createStream()` returns (`raw['config']['sources']`) for the `consumer` object.

### Republish and Subject Transform

> 📄 **Runnable example:** [`examples/republish-and-subject-transform.php`](examples/republish-and-subject-transform.php)

_Verified by: [RepublishAndTransformTest](tests/Unit/RepublishAndTransformTest.php); [features/jetstream-core/config_helpers.feature](features/jetstream-core/config_helpers.feature) (live republish + subject transform)._

Configure republish rules and subject transforms on streams:

```php
<?php

declare(strict_types=1);

use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;
use IDCT\NATS\JetStream\Configuration\Republish;
use IDCT\NATS\JetStream\Configuration\SubjectTransform;

$client = new NatsClient(new NatsOptions());
$client->connect()->await();

$js = $client->jetStream();

// Republish all order messages to a monitoring subject.
$js->createStream('ORDERS', ['orders.>'], [
	'republish' => Republish::create('orders.>', 'monitor.orders.>')->toArray(),
])->await();

// Republish headers only (strip payload) for lightweight notifications.
$js->createStream('EVENTS', ['events.>'], [
	'republish' => Republish::create('events.>', 'notify.events.>')->headersOnly()->toArray(),
])->await();

// Apply a subject transform to remap subjects on ingest.
$js->createStream('MAPPED', ['raw.>'], [
	'subject_transform' => SubjectTransform::create('raw.>', 'processed.>')->toArray(),
])->await();

$client->disconnect()->await();
```

### JetStream Domains and API Prefixes (Leaf Nodes, Account Imports)

_Verified by: [JetStreamDomainTest](tests/Unit/JetStreamDomainTest.php); [JetStreamDomainIntegrationTest](tests/Integration/JetStreamDomainIntegrationTest.php) (live, through the `nats-leaf` fixture: a leaf node without JetStream connected to the `nats-hub` fixture, which runs JetStream with `jetstream { domain: hub }`); [JetStreamAccountImportIntegrationTest](tests/Integration/JetStreamAccountImportIntegrationTest.php) (live, through the `nats-accounts` fixture: an ORIGIN account that runs JetStream and a TARGET account, with none of its own, that imports it)._

By default a JetStream context sends its API requests to `$JS.API.>`, the JetStream of the account the client is connected to. Two common deployments serve it elsewhere:

- **A JetStream domain.** A client connected to a leaf node reaches the hub's JetStream (or the hub a leaf node's) under the domain, on `$JS.<domain>.API.>`. A leaf node without JetStream of its own answers `$JS.API.>` with no responders, so the default context fails there with a `JetStreamException` (503).
- **An API prefix.** An account that imports another account's JetStream API (an import of `$JS.API.>` with `to: "JS.from-a.API.>"`) reaches it under that prefix. The export needs `response: stream`, and the import needs more than `$JS.API.>` alone; see [Account imports](#account-imports) below.

Pass the domain or the prefix to `jetStream()`, as nats.go does with `jetstream.NewWithDomain()` / `jetstream.NewWithAPIPrefix()` and nats.java with `JetStreamOptions.domain()` / `prefix()`:

```php
<?php

declare(strict_types=1);

use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;

// Connected to a leaf node whose hub runs JetStream with `jetstream { domain: hub }`.
$client = new NatsClient(new NatsOptions(servers: ['nats://leaf.example.net:4222']));
$client->connect()->await();

$js = $client->jetStream(domain: 'hub');   // API requests go to $JS.hub.API.>
echo $js->apiPrefix(), PHP_EOL;            // $JS.hub.API.

$js->createStream('ORDERS', ['orders.>'])->await();
$js->createConsumer('ORDERS', 'worker')->await();
$js->publish('orders.created', '{"id":1}')->await();   // published to orders.created itself

foreach ($js->fetchBatch('ORDERS', 'worker', 10)->await() as $message) {
	$js->ack($message)->await();
}

// The KV and Object Store buckets of the context use its prefix too.
$kv = $js->keyValue('config');
$kv->create()->await();
$kv->put('theme', 'dark')->await();

// An account that imports another account's JetStream API under JS.from-a.API.
$imported = $client->jetStream(apiPrefix: 'JS.from-a.API');

$client->disconnect()->await();
```

- `jetStream()` without arguments is unchanged and returns the same context every time. Each domain or prefix gets a context of its own, kept the same way; a domain and the equivalent prefix (`domain: 'hub'`, `apiPrefix: '$JS.hub.API'`) share one. `new JetStreamContext($client, domain: 'hub')` works too.
- A domain is a single subject token: an empty domain, or one with `.`, `*`, `>`, whitespace or a control character, is refused with a `JetStreamException`, and so are an empty prefix, a prefix with an empty token (`JS..API`), a wildcard or whitespace, and a domain together with a prefix (this client's own rule: nats.go's `jetstream` package has a constructor for each, while its legacy `nats.Domain()` / `nats.APIPrefix()` options and nats.java's `JetStreamOptions` let the last one set win). A trailing `.` is added to a prefix without one. Nothing is sent for a refused domain or prefix.
- Every JetStream API request of the context uses its prefix: streams, consumers, account info, message get and delete, Direct Get, pulls (`CONSUMER.MSG.NEXT`, from `fetchBatch()` and `pullConsumer()->handle()`), pause, unpin, reset (`resetConsumer()`), and the requests of its KV and Object Store buckets. A JetStream publish and the Object Store's chunk and meta publishes go to their own subjects, and acks and flow-control replies to the reply subject the server gave; through an account import those reply subjects need imports of their own, see [Account imports](#account-imports) below.
- KV writes (`put()`, `create()`, `update()`, `delete()`, `purge()`) go through the prefix, as nats.go's do: `$JS.hub.API.$KV.<bucket>.<key>`. nats-server maps `$JS.<domain>.API.$KV.>` back to `$KV.>` in the domain's account, while a plain `$KV.` publish from a leaf node gets no responders. For an account import, import the other account's `$KV.>` under the same prefix (`to: "JS.from-a.API.$KV.>"`), and the subjects of the streams and Object Stores you publish to under their own names. The stored subjects stay `$KV.<bucket>.<key>`, so reads and watches are unchanged for a JetStream domain; through an account import they need the further entries in [Account imports](#account-imports) below.
- The `domain` shorthand of a KV mirror or source, and `StreamSource::external()`, are independent of the context's prefix: they name where the ORIGIN stream lives. A KV mirror of a bucket in another domain writes through that origin's API, not through the context's prefix.
- No call is decided from the version in the INFO of the server the client is connected to (ADR-44, see [NATS Server Version Requirements](#nats-server-version-requirements)). Through a leaf node that is the leaf node's version, not the version of the hub that answers the JetStream requests, and the requests go out whatever it says: through a 2.12 leaf node a 2.14 hub answers `resetConsumer()`, and the hub's reply, not the leaf node's version, decides a version-gated stream or consumer field, a `batch()` commit and a `publishScheduled()` call too. (2.34.0 to 2.36.7 read the leaf node's version and refused the reset before sending it.)

#### Account imports

_Measured once for #281, against nats-server 2.10.29, 2.11.17, 2.12.15, 2.14.10 and 2.15.3 with this client at 2.34.0; the config with every entry is covered live by [JetStreamAccountImportIntegrationTest](tests/Integration/JetStreamAccountImportIntegrationTest.php)._

This is the account config that passed every call below, with one user added to each account for the measurement; on 2.10.29 `directGetBatch()` fails with or without an import, since batched Direct Get needs nats-server 2.11. `orders.>` stands for the subjects of the streams the importing account publishes to, and `DELIVER.READER.>` for a delivery subject the caller chose:

```
accounts {
  ORIGIN {
    jetstream: enabled
    exports [
      { service: "$JS.API.>", response: stream, accounts: [TARGET] }
      { service: "$KV.>", accounts: [TARGET] }
      { service: "orders.>", accounts: [TARGET] }
      { service: "$O.>", accounts: [TARGET] }
      { service: "$JS.ACK.>", accounts: [TARGET] }
      { service: "$JS.FC.>", accounts: [TARGET] }
      { stream: "_INBOX.JS.ORD.>", accounts: [TARGET] }
      { stream: "_INBOX.JS.PUSH.>", accounts: [TARGET] }
      { stream: "_INBOX.KV.KEYS.>", accounts: [TARGET] }
      { stream: "_INBOX.KV.HIST.>", accounts: [TARGET] }
      { stream: "DELIVER.READER.>", accounts: [TARGET] }
    ]
  }
  TARGET {
    imports [
      { service: { account: ORIGIN, subject: "$JS.API.>" }, to: "JS.from-a.API.>" }
      { service: { account: ORIGIN, subject: "$KV.>" }, to: "JS.from-a.API.$KV.>" }
      { service: { account: ORIGIN, subject: "orders.>" } }
      { service: { account: ORIGIN, subject: "$O.>" } }
      { service: { account: ORIGIN, subject: "$JS.ACK.>" } }
      { service: { account: ORIGIN, subject: "$JS.FC.>" } }
      { stream: { account: ORIGIN, subject: "_INBOX.JS.ORD.>" } }
      { stream: { account: ORIGIN, subject: "_INBOX.JS.PUSH.>" } }
      { stream: { account: ORIGIN, subject: "_INBOX.KV.KEYS.>" } }
      { stream: { account: ORIGIN, subject: "_INBOX.KV.HIST.>" } }
      { stream: { account: ORIGIN, subject: "DELIVER.READER.>" } }
    ]
  }
}
```

With only the imports the bullets above already describe (`$JS.API.>` under a prefix, `$KV.>` under the same prefix, and the subjects you publish to under their own names), these already work: `accountInfo()`, creating and deleting streams, consumers and buckets, `publish()`, a pull of one message (`fetchBatch()` with a batch of 1), KV `put()`, `get()`, `update()`, `delete()` and Object Store `put()`. `fetchNext()` and the `get()` of a one-chunk object pass the same way too.

The calls in this table need one of the four further entries in the config above as well. Without it some of them throw, and others return as if they had worked or receive nothing; the last column says which:

| Entry | Calls that need it | Without it |
| --- | --- | --- |
| `response: stream` on the export of `$JS.API.>` | every call with several replies to one request: `fetchBatch()` above 1, `pullConsumer()->handle()`, `directGetBatch()`; on nats-server 2.11 and later also `getAll()` and Object Store `list()`; the `get()` of an object of several chunks | Only the first reply arrives. `fetchBatch()` of 5 returned 1 after 3.0 s (its expiry was 2 s), although the server had delivered all 5 and left 4 pending for nobody. `handle()` handled 1 of 3. `directGetBatch()`, `getAll()` (3 keys) and `list()` (3 objects) threw `JetStreamException` "Direct Get batch for stream "..." stalled: no progress for 6000 ms (received 1 message(s), no end-of-batch marker)" (3000 ms for `directGetBatch()`, whose expiry was 2 s). `get()` of 3 chunks threw `JetStreamException` "Incomplete object download: expected 3 chunks, received 1" after 21 s (measured with 2.52.2; with 2.34.0 it was a 503 after 11 s). |
| import of `$JS.ACK.>` | `ack()`, `nak()`, `term()`, `inProgress()`, `ackSync()`; `nakWithDelay()` by reading (it publishes the same way, `src/JetStream/JetStreamContext.php:4668`) | `ack()`, `nak()`, `term()` and `inProgress()` returned without an error and reached nobody: ORIGIN read 1, 2, 3 and 4 pending acks after the four calls and an ack floor of 0 (with the import: 0, 1, 0, 1 and an ack floor of 3), and a message acked with `ack()` came again after its 1 s ack wait. `ackSync()` failed at once with `NatsException` "No responders for subject $JS.ACK....". |
| a stream export that covers the delivery subject | `subscribeOrderedConsumer()` and the `watch()` of KeyValue and Object Store (`_INBOX.JS.ORD.`), `keys()` (`_INBOX.KV.KEYS.`, the replay `purgeDeletes()` shares, by reading), `history()` (`_INBOX.KV.HIST.`), `subscribePushConsumer()` and `subscribeEphemeralPushConsumer()` (`_INBOX.JS.PUSH.`, or the caller's own `deliverSubject`); these are the subjects of the default `inboxPrefix`, another prefix takes the place of `_INBOX` in each (see below) | Subscriptions and watches received nothing, and nothing reached the error listener in the 12 s watched. `keys()` and `history()` threw `JetStreamException` "Key enumeration stalled: no progress for 2.000 s (collected 0 key(s), replay not caught up)" and "Key history for "theme" stalled: ..." once their progress timeout was over (2 s in the measurement, 5 s by default). |
| import of `$JS.FC.>` | everything on an ordered consumer: `subscribeOrderedConsumer()`, both `watch()`; a push consumer created with `flow_control`, by reading | Delivery stopped after 2.0 MB with no error: 128 of 300 16 KB messages on a replay, and 128 of 200 when they were published one by one while the consumer read. With the import: 300 of 300 and 200 of 200. |

The push side of this client delivers on one of four subjects, here with the default inbox prefix: `_INBOX.JS.ORD.` for an ordered consumer, ridden by `subscribeOrderedConsumer()` and the `watch()` of KeyValue and Object Store; `_INBOX.KV.KEYS.` for `keys()` and `purgeDeletes()`; `_INBOX.KV.HIST.` for `history()`; and `_INBOX.JS.PUSH.` for a push subscription without its own delivery subject (`subscribePushConsumer()`, `subscribeEphemeralPushConsumer()`). They start with `NatsOptions::inboxPrefix` (default `_INBOX`, see [Configuration Option Mapping](#configuration-option-mapping)), as every inbox of the client does since #283: another prefix gives `<inboxPrefix>.JS.ORD.`, `<inboxPrefix>.KV.KEYS.`, `<inboxPrefix>.KV.HIST.` and `<inboxPrefix>.JS.PUSH.`. A stream export covering one of them hands the importing account everything published on it, not only what one import's own calls deliver: while a client of ORIGIN watched a bucket of its own, a client of TARGET subscribed directly to `_INBOX.JS.ORD.>` received the same two values as that watch, and none of them without the export. `accounts: [...]` on an export only limits which account may import it, not what that account receives once it does. A push subscription is kept to itself with a `deliverSubject:` of its own, exported to that account alone instead of the whole `_INBOX.JS.PUSH.>`: `subscribePushConsumer(deliverSubject: 'DELIVER.READER.one')` worked with a stream export of `DELIVER.READER.>` alone, and `subscribeEphemeralPushConsumer()` takes the same argument (by reading). `watch()`, `keys()`, `purgeDeletes()`, `history()` and `subscribeOrderedConsumer()` have no such argument.

_Measured for #283 against nats-server 2.10.29, 2.11.17, 2.12.15, 2.14.10 and 2.15.3 with a stand-in of the change that made the JetStream inboxes follow `inboxPrefix`; not covered by a test of this repository._

An `inboxPrefix` of the importing account's own takes the place of the four `_INBOX.*` stream exports. TARGET's clients connect with `inboxPrefix: 'accI'`, ORIGIN exports one stream, `{ stream: "accI.>", accounts: [TARGET] }`, and TARGET imports it, `{ stream: { account: ORIGIN, subject: "accI.>" } }`, in place of the exports and imports of `_INBOX.JS.ORD.>`, `_INBOX.JS.PUSH.>`, `_INBOX.KV.KEYS.>` and `_INBOX.KV.HIST.>`; the other entries of the config above stay. The 34 calls of that measurement passed on 2.11.17 to 2.15.3, and 33 on 2.10.29, which has no batched Direct Get. The four `_INBOX.*` exports are what a client of TARGET on the default prefix needs, and they hand the deliveries of ORIGIN's own clients to TARGET as well, as above. The prefix export does not: while a client of ORIGIN on the default prefix watched a bucket of its own, a client of TARGET subscribed to `accI.>` received none of the 2 values that watch got (on 2.12.15 and 2.15.3). A client of ORIGIN that sets `inboxPrefix: 'accI'` itself hands them over, 2 of 2, so the prefix of an importing account must be that account's alone.

The export's response threshold (`threshold` on a service export, default 2 minutes, [`server/const.go:237` at nats-server v2.12.15](https://github.com/nats-io/nats-server/blob/v2.12.15/server/const.go#L237)) is how long after a request a reply still reaches the importing account. With `threshold: "2s"`, a `fetchBatch()` of one message with an expiry of 6 s, whose message was published after 4 s, ended with `JetStreamException` (408) "No messages received within timeout" although the message was there. This client's default waits are shorter than the default threshold (a pull waits 3 s, an Object Store download 10 s); a pull given an `expiresMs` above 2 minutes needs a longer threshold (by reading: the 2-minute default was not run).

See the NATS documentation, [Cross-account subjects, "Consumers driven from another account"](https://docs.nats.io/reference/2.14/jetstream/cross-account-subjects), for the `response: stream`, `$JS.ACK.>` and delivery-subject entries above. `$JS.FC.>` is this measurement's own finding: that page lists `$JS.FC` for sourcing, not in its config for a client.

## Compatibility Mapping

This repository tracks parity against the basis-company `nats.php` README examples while exposing an Amp-first API.

| Section | Status | Notes |
| --- | --- | --- |
| Connecting and Auth | workflow parity | Basic, token, username/password, JWT nonce signing, credentials file, and TLS CA/cert/key options are supported. |
| Publish Subscribe | workflow parity | Callback, queue-group, and polling queue (`SubscriptionQueue` with `fetch()`/`next()`/`fetchAll()`) patterns are supported. |
| Request Response | workflow parity | Awaited request/reply with timeout and cancellation is covered, but the API shape differs from basis-company's `dispatch()` and callback request helpers. |
| JetStream API Usage | workflow parity | Stream/consumer lifecycle, pull/push flows, ephemeral consumers, scheduling, ordered-consumer helpers, batching/iteration chain API, republish/subject-transform live behavior, mirror/source live behavior, and typed enums are covered. |
| Microservices | workflow parity | Service registration, discovery (PING/INFO/STATS/SCHEMA), grouped hierarchy, enriched endpoint stats (requests/errors/last-error/processing time), reset API, opt-in schema validation hook with built-in adapter, handler adapters (callable/object/class-string), request lifecycle observers, standardized error envelopes, and run-loop helper are covered. |
| Key Value Storage | workflow parity | Core KV flows plus update/purge/getAll/status parity are covered. |
| Object Store | parity | Uses the official on-wire layout (meta subjects keyed by `base64url(name)`, chunks under a per-object NUID subject, `SHA-256=<base64url>` digest, rollup meta), so buckets interoperate with the `nats` CLI and other clients. Bucket/object lifecycle, streaming download, object listing, chunked uploads, and digest verification are covered. Overwrites and deletes purge the previous revision's chunks. |

## Behavior Notes

### `processIncoming()`

_Verified by: [NatsConnectionTest](tests/Unit/NatsConnectionTest.php) (`testProcessIncomingDispatchesMsgToSubscriber`, `testProcessIncomingUpdatesServerInfoFromAsyncInfoFrame`); [ConcurrentReadTest](tests/Unit/ConcurrentReadTest.php)._

`processIncoming()` reads a single transport chunk, parses all complete frames from it, and dispatches them to subscription callbacks. Before it reads, it continues the subscriptions whose delivery an earlier read stopped at a handler that threw, with nothing new on the wire, and throws the next such failure without reading (see [Handler Failures](#handler-failures)); a read already waiting when another fiber's read stops a subscription that way returns 0 frames, so that the next one continues it (#199). The read is bounded only by the optional `Cancellation` you pass: without one it suspends until a chunk arrives (or the peer closes the connection), so it is **not** a poll. Because one read returns only a single chunk (and TCP may coalesce several protocol messages into one chunk), call it in a loop, and pass a `TimeoutCancellation` when you need the loop to stay responsive on a quiet connection:

```php
use Amp\CancelledException;
use Amp\TimeoutCancellation;

// Process whatever arrives for up to 1 second, without parking on an idle socket.
$deadlineSeconds = hrtime(true) / 1e9 + 1.0;
while (hrtime(true) / 1e9 < $deadlineSeconds) {
	try {
		$client->processIncoming(new TimeoutCancellation(0.25))->await();
	} catch (CancelledException) {
		// No frame arrived in this slice; keep polling until the deadline.
	}
}
```

The connection reads its socket from one fiber at a time. When another fiber is already reading - a `request()` waiting for its reply, a `flush()`, the heartbeat reading the answer to its `PING` - `processIncoming()` and `readIncoming()` wait for that read to finish, bounded by the `Cancellation` you pass, and then return without reading (`0` frames): that read delivered what it read. Before they wait, they still continue the subscriptions a handler failure stopped (see [Handler Failures](#handler-failures)); what they deliver there is not counted. A loop of these calls therefore always lets the event loop run its timers and socket reads, the other fiber's read included. A flush - `flush()`, `rtt()`, `drain()`, `drainSubscription()` - ends as soon as the server answers its `PING`, whichever fiber's read takes the answer, and whatever that read still waits for; a flush whose `PING` went out before the connection dropped fails as soon as the reconnect begins, since its answer died with the old socket.

The library's operations that read while they wait for a result of their own - `request()` and `requestMany()`, a `SubscriptionQueue` poll, `fetchBatch()` and `fetchNext()`, `directGetBatch()`, a pull consumer, Key/Value `keys()` and `history()` - end their read, without reading, as soon as their reply comes or anything is delivered to their subscription by whichever fiber's read, and look again: a delivery still under way when their read started (held up in another subscription's handler that awaits, or in the write of a `PONG`), one made in the event-loop hops before their read began, or the one a reconnect they waited for makes. Such an operation also takes what is already queued for its own subscription before it reads or waits for another fiber's read, so it gets its result even while a handler ahead of it - in another fiber, or the very handler the operation runs in when a handler polls a `SubscriptionQueue` of its own - is still running (#179); the reorder is only ever of the operation's own subscription ahead of another subscription's message queued with it, and order within a subscription and between the other subscriptions is unchanged. The take is only of what is already queued when the operation looks: an operation whose own read brings the chunk runs any handler ahead of its message in that read's pass and returns once that handler does, and one started while a reconnect is under way waits for the reconnect first, within its own timeout, then takes a message already queued for it once the connection is back. So does one whose own read started the reconnect: it is let go once the reconnect is over, as the operations that joined it are, and takes what the reconnect read for its subscription even while a `Reconnected` listener, or the handler of a lower sid in the delivery after the reconnect, still runs (#202). `request()` and `requestMany()`, whose replies share one inbox, read with no own subscription and are unchanged. Your own reads have no such wake-up: `processIncoming()` and `readIncoming()` read until the server sends something or their cancellation fires. A custom transport's `readLine()` must keep every byte it has not returned when its cancellation ends it, a partial frame included, since the connection cancels reads to wake operations and then reads on; the built-in transports do. A read belongs to the connection it started on: end a pending read when `close()` ends that connection, never return one connection's bytes from a read started on another, and start each `connect()` with fresh buffers, as the built-in transports do. A read that still completes after its connection was replaced or closed is parsed with that connection's parser and handled as the old server's: its messages go to the subscriptions still registered, a late reply on the request inbox included, while its `PING`, `PONG` and `INFO` are not applied to the new connection, its `-ERR` is only reported through the `errorListener` (`The server the connection left sent an error frame: ...`), and corrupt bytes in it start no recovery of the new one (#205). _Verified by: [OperationReadWakeupTest](tests/Unit/OperationReadWakeupTest.php), [ReadWakeupTest](tests/Unit/ReadWakeupTest.php), [ReadWakeupLifecycleTest](tests/Unit/ReadWakeupLifecycleTest.php), [LateTransportReadTest](tests/Unit/LateTransportReadTest.php)._

The client also applies asynchronous `INFO` updates received after connect, so `serverInfo()` can change during the lifetime of an open connection when the server advertises updated capabilities such as `max_payload` or cluster topology details. Each `INFO` replaces `serverInfo()` as a whole, with one exception: the account (`remoteAccount`, `isSystemAccount`), which only the `INFO` that answers `CONNECT` carries, survives the later `INFO`s of the connection (cluster topology, lame duck mode) until the next connection's greeting; everything else, `clientId` and `clientIp` included, follows each `INFO` (see [Headers and Server Info](#headers-and-server-info)). An `INFO` whose payload is not a JSON object, broken JSON included, is reported to the `errorListener` and the last server info is kept; the `INFO` the server greets a new connection with fails the connect, or the reconnect attempt, instead. _Verified by: [NatsConnectionTest::testMalformedAsyncInfoDoesNotTearDownTheReadLoop](tests/Unit/NatsConnectionTest.php), [ServerErrorKeepingConnectionTest](tests/Unit/ServerErrorKeepingConnectionTest.php) (`testAnInfoThatIsNotAJsonObjectIsReportedWithoutFailingTheRead`, `testAnInitialInfoThatIsNotAJsonObjectFailsTheConnectAsBrokenJsonDoes`)._

### Heartbeat and Request Timeouts

_Verified by: [NatsConnectionTest](tests/Unit/NatsConnectionTest.php) (`testIdleConnectionStaysOpenViaHeartbeatSelfRead`, `testHeartbeatReadHandlesEmptyErrorAndFatalFrames`, `testRequestTimeoutCancelsReadAndAllowsSubsequentRequest`, `testMaxPingsOutTriggersReconnect`); live: [NatsClientIntegrationTest](tests/Integration/NatsClientIntegrationTest.php) (`testIdleConnectionStaysOpenViaHeartbeat`, `testRequestTimeoutDoesNotPoisonConnection`)._

The heartbeat timer answers its own `PONG`: after sending a `PING` it performs a short, bounded read to consume the reply (unless an application `processIncoming()` read is already in flight). Liveness detection therefore does not depend on the application continuously calling `processIncoming()`, so an otherwise idle connection (for example a pure publisher) is not closed by spurious `maxPingsOut` detection. Only an actual server `PONG` resets the outstanding-ping counter - other inbound frames (data, `INFO`, `PING`) do not - so a server that keeps sending data but stops answering `PING`s is still detected via `maxPingsOut`.

Request and pull-fetch timeouts cancel the underlying socket read rather than leaving it pending. A timed-out `request()` (or `fetchBatch()`/`fetchNext()`) cleanly releases the read, so it cannot orphan an in-flight read or trigger a spurious reconnect on the next operation.

### Reconnect Behavior

_Verified by: [NatsConnectionTest](tests/Unit/NatsConnectionTest.php) (`testBackoffDelayIsExponential`, `testConnectRotatesServersOnReconnectAttempts`, `testReconnectRetriesWhenResubscribeGetsFatalServerError`, `testReconnectBackoffDelayProgression`, `testReconnectAttemptsExhaustedReturnsClosed`); live: [NatsClientIntegrationTest](tests/Integration/NatsClientIntegrationTest.php) (`testSeveredLiveConnectionMidIdleReconnectsAndResumesDelivery`, `testConnectWithServerRotationFallback`)._

`maxReconnectAttempts: 0` allows no reconnect: a lost connection ends as it does with `reconnectEnabled: false` - Closed, the `Closed` event carrying the error that ended it, and the operation that noticed the loss failing the same way (`Reconnect is disabled` with that error as its previous, or the server's own error for a fatal `-ERR`). The count is for the whole server pool, not per server: at `0` no other server of the pool is dialled either. Up to 2.31.0 the recovery after a lost connection made one attempt all the same; set `maxReconnectAttempts: 1` to keep that single retry. _Verified by: [ZeroReconnectAttemptsTest](tests/Unit/ZeroReconnectAttemptsTest.php)._

When a connection drops, `reconnectEnabled` is `true` and `maxReconnectAttempts` is above `0`:

1. **Exponential backoff**: delay is computed as `reconnectDelayMs * 2^(attempt - 1)`, capped at `reconnectMaxDelayMs`, with random jitter up to `reconnectJitterMs`.
2. **Server rotation**: the client cycles through configured servers in order, then through the servers the cluster advertised (INFO `connect_urls`, listed by `discoveredServers()`). On a connection that starts TLS after the server's INFO (a `tls://` URL, `tlsRequired`, `tlsContext`, or a server whose INFO requires TLS, without `tlsHandshakeFirst`), the client takes discovered servers only from an INFO received inside TLS. The INFO read before the handshake is not authenticated and adds no servers (#307, as in nats.go v1.56.0). nats-server 2.12 and later sends its server list inside TLS right after the first PONG. Against an older server, a client with a single configured URL has no discovered servers until that server sends a later INFO, so configure more than one URL to keep failover. `wss://` and `tlsHandshakeFirst` connections read their INFO inside TLS and keep using it. A server discovered through INFO `connect_urls` is dialled at the entry's address (host and port) only. Its scheme and its credentials are those of the server whose INFO listed it, and an address that is also a configured server's is dialled as that configured entry (#306, as nats.go v1.56.0 does). So the userinfo of an entry (`planted@host:4222`) is never used, a client that keeps its credentials in the server URL (`nats://alice:secret@n1:4222`) sends them to the servers `n1` advertises as well, and behind a `tls://` URL a discovered server is dialled `tls://`. Addresses compare by the host in lower case and the port (4222 when none is given), so a server that lists itself adds no second entry. `discoveredServers()` returns the entries as advertised, without their userinfo. `connectedUrl()` returns the URL dialled: after a failover to a discovered server it shows the credentials that server inherited, as it shows a configured URL's own. _Verified by: [TlsAfterInfoDiscoveryTest](tests/Unit/TlsAfterInfoDiscoveryTest.php), [DiscoveredServerCredentialsTest](tests/Unit/DiscoveredServerCredentialsTest.php)._
3. **Subscription replay**: all active subscriptions are replayed (SUB commands resent) after reconnect. A subscription removed while the reconnect is between replaying and going live - `unsubscribe()` can then only remove it locally - is unsubscribed on the new connection before it goes live, so the server does not keep delivering to it; an auto-unsubscribe max armed in that window (`unsubscribe($sid, $max)`) is sent there too, counting only what was received before the outage. A subscription that has reached its max by then is not replayed: it stays until the messages still queued for it are handed over (#472). A `drainSubscription()` issued in that window waits for the reconnect and drains on the new connection, so the messages the server still sends on the re-subscribed sid are delivered. _Verified by: [DrainLifecycleTest](tests/Unit/DrainLifecycleTest.php) (`testSubscriptionRemovedWhileAReconnectReplaysIsUnsubscribedBeforeTheConnectionOpens`, `testAutoUnsubscribeArmedWhileAReconnectReplaysReachesTheServer`, `testAutoUnsubscribeArmedWhileAReconnectReplaysCountsWhatWasReceivedBefore`, `testDrainSubscriptionWhileAReconnectReplaysDeliversWhatTheServerSendsBeforeItsUnsubscribe`), [LostConnectionLastFramesTest](tests/Unit/LostConnectionLastFramesTest.php) (`testTheLastMessagesOfAnAutoUnsubscribeAreHandedOver`, `testTheLastMessageBehindAHandlerThatWaitsForTheReconnectIsHandedOver`)._
4. **Replay validation**: reconnect does not treat replayed subscriptions as successful if the server immediately answers with a fatal `-ERR` during replay. In that case reconnect keeps retrying until a healthy server accepts the replay or attempts are exhausted. A rejection the server keeps the connection open for, such as a replayed SUB beyond the maximum subscriptions, is reported to the `errorListener` instead, and the reconnect completes (see the `-ERR` kinds below).
5. **Published messages during reconnect are buffered and replayed**: while a reconnect is in flight, publishes are held in an outbound buffer (up to `reconnectBufferSize`, default 8 MiB, matching nats.go) and flushed in order on a successful reconnect. A plain `publish()` or `publishWithHeaders()` issued on an Open connection writes directly; if that write discovers a dead socket, the frame goes to the same buffer and the publish resolves once it is accepted there, while the reconnect it starts runs on its own: the publish does not wait for the reconnect, with either `waitForReconnect` (#244). A write into a socket the server has already closed is handled the same way, before it is made (#252): the connection reads the socket only while an operation waits for a reply, so the close of a server that stopped while nothing read the connection (a restart, a rolling upgrade, a failover, `docker stop`) stays unread, and a frame written then used to be taken by the socket and reach no server - a publish resolved with its message lost, an `ack()` was lost and its message handled again after `ack_wait`, a request waited for a reply to a frame no server received until its timeout. Before writing a publish, or a request (item 6), the connection now asks the transport whether the server has closed the socket (`Transport\PeerCloseAwareTransportInterface::peerClosed()`, which both built-in transports answer without waiting, in about half a microsecond when nothing is unread), and a yes counts as a write that failed: the publish's frame goes to the reconnect buffer, the request recovers and writes again within its budget, and with reconnect off both fail with `Reconnect is disabled`. The connection asks the same before a `SUB`, an `UNSUB`, a `PING` or a `PONG` - of `subscribe()`, `unsubscribe()`, `flush()`, `rtt()`, the heartbeat and the answer to a server's `PING` - and there a yes is no failure: the frame is not written, and the next read, publish or request finds the close (#482). Written into the closed socket, such a frame reached no server and could lose what stood unread in front of the close, without a word: part of a large backlog over plain TCP, and over TLS and `wss://` all of it once a second write followed. Whatever nothing has read may stand in front of the close: the server's `PING`, messages, an `-ERR` such as the `Stale Connection` a server sends when a handler has blocked PHP for more than about 4 minutes, over TLS the `close_notify` alert, over WebSocket the Close frame (#469, #472). The reconnect reads it before it closes the old socket, whichever read or write noticed the loss, and before it calls your `connectionListener`, your `errorListener` or your logger, so that one that awaits holds no message up (#494): `Disconnected` comes once everything is read. The messages go to their handlers in order and all of them, since `maxPendingMessagesPerSubscription` does not apply to them (nor to the queue of a `subscribeQueue()`, unless it was full before, see [Slow Consumers](#slow-consumers)). They are handed over once the reconnect is done, with one exception: a delivery already under way, such as the one whose handler made the write that noticed the loss, goes on while the reconnect runs. What handlers publish meanwhile, an `ack()` included, waits in the reconnect buffer. An `-ERR` goes to the `errorListener` behind the `Disconnected` (`The server the connection left sent an error frame: ...`). When the connection ends instead, with reconnect off or once the attempts run out, the messages still queued are not handed over, since a handler could not ack them any more, but reported: `Connection closed: N parsed inbound message(s) were discarded undelivered`. The `drain()` of a client that may not reconnect (`reconnectEnabled: false` or `maxReconnectAttempts: 0`), or not wait for it (`waitForReconnect: false`), hands them over all the same (#477, see [Graceful Drain](#graceful-drain)). With reconnect off and nothing but the heartbeat reading, no more is handed over than its reads bring, one of at most `readChunkSizeBytes` (128 KiB) per interval until it gives the connection up (`maxPingsOut`: after two by default), and the rest is reported as discarded the same way. From 2.28.0 to 2.52.20 any unread byte hid the close, and in 2.52.21 a message or an `-ERR` still did. The `ack()` was then lost, and most of what a push consumer had been sent ahead was not handled before its `ack_wait` ran out. The question is also answered with yes once a read has met the close, until the connection closes the socket: up to 2.52.23 a publish made while the `errorListener` that hears of the close still ran resolved with its message lost (#477). Nor does a read hide the close that waits on the socket meanwhile, that of a `processIncoming()` loop say: the connection takes what stands there to look behind it, and the read returns it. Up to 2.52.27 such a read hid the close, and messages in front of it could be lost as well (#489). A frame is still lost in three cases. More than 4 MiB stand unread in front of the close. A handler publishes many times in a row without giving the event loop a turn (`Amp\delay(0)` gives it one) while messages keep coming in: after ten checks that found something new, the connection cannot tell until the next turn. And a custom transport without the interface is written to without the question. _Verified by: [PeerClosedBeforeWriteTest](tests/Unit/PeerClosedBeforeWriteTest.php), [LostConnectionLastFramesTest](tests/Unit/LostConnectionLastFramesTest.php), [CloseBesideAReadLoopTest](tests/Unit/CloseBesideAReadLoopTest.php), [ListenerThatAwaitsBehindACloseTest](tests/Unit/ListenerThatAwaitsBehindACloseTest.php), [ControlFrameOnAClosedConnectionTest](tests/Unit/ControlFrameOnAClosedConnectionTest.php)._ The same holds for what is built on them: a JetStream `ack()`, `nak()`, `term()` and `inProgress()`, `respond()`, a service's replies, and the intermediate messages of an atomic batch, whose commit, a request, waits for the reconnect and goes out behind them. Before 2.27.1 such a publish ran the whole reconnect inline and wrote again afterwards: with the default policy a caller waited about 100 s for a server that did not come back, and the publish failed with `Reconnect attempts exhausted`. The frame is now subject to what happens to every buffered publish: it is sent after the subscription replay, before the connection is Open again, in the order the frames were accepted - so it may land ahead of frames other fibers buffered during the outage before it noticed the loss, but never ahead of one accepted before it; it is discarded and reported out of band (`Reconnect exhausted: N bytes of buffered publishes were discarded`, then the `Closed` event) when the reconnect gives up or fails authentication; it is discarded without a report by a `disconnect()`, the deliberately lossy close; and after a flush write that failed it is sent again on the next attempt, so it may arrive twice. A frame that fails every write fails every flush, and uses up the reconnect's attempts. A frame the buffer has no room for fails the publish at once with `Connection is not open`, the write's error as its previous one, and the reconnect goes on; a failed write that finds the connection closed, being closed, or closed and reopened since it began fails the publish with its own error, and the frame is not sent on a later connection. Only two waits are left: the original write, and, under sustained publishing while the reconnect flushes, the flush itself - once it has drained the buffer eight times it takes no more frames, and a publish that comes then, this one included, waits for the reconnect to end and is then written to the new connection, or fails if the reconnect closed it (#165). To wait until the frame has gone out, call `flush()`, which waits for the reconnect within `requestTimeoutMs` when `waitForReconnect` is on; for the server's confirmation use a JetStream publish or `ackSync()` - a resolved `ack()` does not mean the server recorded it. These APIs have no timeout or caller cancellation. Requests use the bounded send path described in item 6. _Verified by: [FailedPublishWriteTest](tests/Unit/FailedPublishWriteTest.php); live: [JetStreamIntegrationTest](tests/Integration/JetStreamIntegrationTest.php) (`testAPlainAckWhoseWriteMeetsTheDeadSocketReachesTheRestoredServer`)._ A publish is rejected (throws) only when the buffer is full, when `reconnectBufferSize` is `0` (buffering disabled), when the connection is closed / not reconnecting, or while `disconnect()` or `drain()` is closing it (the reconnect is stopping, so nothing would ever send the buffered bytes). _Verified by: [NatsConnectionTest](tests/Unit/NatsConnectionTest.php) (`testPublishBuffersDuringReconnectAndFlushesOnReconnect`, `testPublishWithHeadersBuffersDuringReconnectAndRecordsOutbound`, `testPublishBufferOverflowThrowsDuringReconnect`)._
6. **Operations issued during a reconnect wait for it**: `request()`, `requestWithHeaders()`, `requestMany()`, `subscribe()`, `flush()`, `rtt()`, `processIncoming()`/`readIncoming()`, `SubscriptionQueue` polling, `drain()` and `drainSubscription()` wait for an in-flight reconnect within their own timeout instead of failing at once with `Connection is not open`, then run on the new connection. The timeout is one budget: a request's covers the wait, the set-up of the reply inbox, the publish and the reply; `subscribe()`, `flush()`, `rtt()`, `drain()` and `drainSubscription()` use `requestTimeoutMs`; `processIncoming()` is bounded by the cancellation you pass, and without one waits for the whole reconnect; a `SubscriptionQueue` waits within its timeout, so `fetch()`, and `next()` or `fetchAll()` without a timeout, return nothing during a reconnect instead of throwing. An operation whose wait runs out throws a `TimeoutException`. A `drain()` whose budget runs out still closes the connection, and a `drain()` that cannot wait closes it and throws - see [Graceful Drain](#graceful-drain). A reconnect that gives up surfaces its own error (for example `Reconnect attempts exhausted`). A publish buffered during a reconnect yields one event-loop tick. One of the library's operations whose read waited for the reconnect looks again before it reads the new socket, so a pull consumer ends its pulls in flight and pulls again right after the reconnect, not at their deadline, and what those pulls received, or what the server still sends for them, reaches its handler (#187, see [Pull Consumer Batching/Iteration](#pull-consumer-batchingiteration)). A pull consumer run's subscribe of its inbox, before its first pull, waits for a reconnect in flight within one `requestTimeoutMs` for the whole set-up, its `SUB` write and the recovery of a failed write included, and the iterator's `stop()` or `drain()` ends that wait at once, the run returning 0 with no pull issued (#198); draining the client has its own contract (see [Graceful Drain](#graceful-drain)). The waiting is what lets a synchronous application - a queue worker or daemon that only ever awaits one operation at a time - drive a reconnect the heartbeat started in the background: a reconnect advances only while something waits on the event loop, so operations that failed on the spot used to leave it stalled until the process restarted. Operations still fail at once when no reconnect is in flight (a closed connection) and when issued inside the reconnect - called from a connection/error listener while it is in flight, a `Disconnected` listener, say - since the reconnect waits for that listener. Whether an operation is issued inside the reconnect is decided when it is called (#203): one issued before the reconnect began waits for it within its own timeout, even when the fiber that called it goes on to run that reconnect; `waitForReconnect: false` and a close still end it at once. A `Reconnected` listener runs once the reconnect is over, and its operations run as usual: one that finds the new connection gone already reconnects it again (see item 8). A connection/error listener must not await a future kept from before the reconnect whose operation now waits for that reconnect: the reconnect waits for the listener, so the two wait for each other, a `request()` until its own timeout, `connect()` and a read without a cancellation for good. Only an operation issued inside the reconnect is refused; where an existing future is awaited later cannot be told. Your own `processIncoming()` or `readIncoming()` whose read is the first to notice a dead connection runs the reconnect itself and waits for all of it. One of the library's operations whose own read is the first to notice - a `request()` or `requestMany()`, a `SubscriptionQueue` poll, `fetchBatch()`, `fetchNext()` or `directGetBatch()`, a pull consumer, Key/Value `keys()` or `history()`: every operation that reads for a result of its own - or whose read brings a chunk that fails to parse (an unknown control line, a malformed `MSG`, a frame over the server's bound: a server or proxy bug; the frames ahead of the bad bytes are delivered first, #195), starts the reconnect and waits for it only within its own timeout, like a failed write does: it times out while the reconnect carries on, or returns the result that a delivery still under way brings during the outage, and with `waitForReconnect: false` it fails at once with `Connection is not open`, the read's error as its previous. Such a read also waits only until the reconnect is over, as an operation that joined it does: not for the `Reconnected` listener, nor for the delivery of what the reconnect read, which go on in the reconnect's fiber (#202, item 8); its operation then looks again, takes what is queued for its own subscription, or reads its reply on the new socket. A failed write still waits for all of the reconnect within its timeout. A `requestMany()` or `fetchBatch()` (and so `fetchNext()`) whose read fails that way, or because the reconnect gave up or reconnect is off, or because it brought a fatal `-ERR` (see the `-ERR` kinds below) or a `PING` whose `PONG` the socket would not take, returns the replies or the partial batch it has received, and throws the read's error only when it has received nothing. A pull consumer run whose read fails that way, or because the reconnect gave up or reconnect is off, or whose pull's write fails because the reconnect it ran gave up or reconnect is off, hands its handler what its pulls have received, in order, and `handle()` then throws that error (#197, see [Pull Consumer Batching/Iteration](#pull-consumer-batchingiteration)), and so does a finite run whose read meets a fatal `-ERR` or a `PONG` the socket would not take. An infinite run whose read meets one with waiting enabled goes on instead, as it goes on after a lost connection: the error goes to the `errorListener` and the logger, the handler gets what the pulls held as part of the run, and the run pulls again on the new connection once the reconnect is done; a reconnect that gives up ends the run, with the frame's error when it gave up while that read was still waiting for it, and with `Reconnect attempts exhausted` when it gave up later, as after a lost connection (#210). A `flush()`, `rtt()` or `drainSubscription()` flush whose own read is the first to notice fails with `Connection lost before the server answered the PING` as soon as the reconnect's first attempt ends the dead connection's `PONG`s, as one waiting for a reconnect another fiber runs does, or at once with `Connection is not open` when waiting is disabled; `drainSubscription()` reports that and removes the subscription while the reconnect runs on. An operation that times out before such a reconnect gives up does not see `Reconnect attempts exhausted`: the `Closed` event carries it. A `request()`, `requestWithHeaders()` or `requestMany()` whose own PUB/HPUB write is the first to notice also waits within its original budget, or fails at once with `Connection is not open` when waiting is disabled. It retries at most once after recovery, rechecking the deadline and shared reply inbox before writing; it never enters the reconnect publish buffer and is never retried after timeout or cancellation. When the write on the new connection fails too, the call fails with a `ConnectionException`, `Connection lost again: the write failed on the new connection too`, the write's error its previous one, and the client starts reconnecting again without the call waiting for it (#471). The same holds for whatever else sends a request or a pull: the JetStream API calls and `publish()`, `fetchBatch()`, `fetchNext()`, `directGetBatch()` and a pull consumer's pull, which ends an infinite run as any failed pull write does. Up to 2.52.22 the write's own error came through, Amp's `StreamException` say, and the connection stayed Open on the dead socket. Inline socket write backpressure is included in this budget. A transport write already started can finish after the caller times out or cancels, so either outcome can still have server-side effects. `requestMany()` throws `TimeoutException` if the send cannot complete within its budget; after a successful send, its collection timeout returns the replies collected, possibly none. A `subscribe()`, `flush()` or `rtt()` whose own write fails starts the reconnect and waits for it the same way, within its timeout, and a `subscribe()` then runs on the new connection; so does the request whose write of the reply inbox's SUB fails, within the request's own timeout and cancellation (#194), never sent once that budget has run out; a `flush()` or `rtt()` fails anyway, with `Connection lost before the server answered the PING`, since what it was to confirm went to the dead connection. Into a socket the server has already closed, with nothing having read that yet, they write nothing (item 5, #482): `subscribe()` returns at once, several made at once too, and the reconnect that the next read, publish or request starts subscribes it; a `flush()` or `rtt()` meets the close with its own read, and a request with its publish. A `drainSubscription()` whose UNSUB is the first to notice starts the reconnect and waits for it the same way, and reports the write's error (#477). `unsubscribe()` does not throw on a dead socket - the server dropped the subscription with the connection - and leaves the reconnect to the next operation that needs the socket. Set `waitForReconnect: false` to fail fast instead. _Verified by: [WaitForReconnectTest](tests/Unit/WaitForReconnectTest.php), [FailedControlWriteTest](tests/Unit/FailedControlWriteTest.php), [FailedRequestWriteTest](tests/Unit/FailedRequestWriteTest.php), [FailedSecondWriteTest](tests/Unit/FailedSecondWriteTest.php), [OperationReadReconnectTest](tests/Unit/OperationReadReconnectTest.php), [OperationReadReconnectLifecycleTest](tests/Unit/OperationReadReconnectLifecycleTest.php), [PullConsumerConnectionLossTest](tests/Unit/PullConsumerConnectionLossTest.php), [PullConsumerConnectionEndingFrameTest](tests/Unit/PullConsumerConnectionEndingFrameTest.php); live: [NatsClientIntegrationTest](tests/Integration/NatsClientIntegrationTest.php) (`testRequestIssuedDuringReconnectWaitsForItAgainstALiveServer`, `testSubscribeIssuedDuringReconnectDeliversAfterItAgainstALiveServer`, `testRequestDuringReconnectFailsFastAgainstALiveServerWhenWaitingIsDisabled`, `testDrainDuringReconnectDeliversBufferedPublishesAgainstALiveServer`), [JetStreamIntegrationTest](tests/Integration/JetStreamIntegrationTest.php) (`testJetStreamPublishDuringReconnectWaitsForTheAckAgainstALiveServer`, `testJetStreamFetchDuringReconnectWaitsForItAgainstALiveServer`); [features/resilience/client_resilience.feature](features/resilience/client_resilience.feature)._ `fetchBatch()` / `fetchNext()` share their expiry plus a second across setup, recovery and collection, while batched Direct Get uses that interval as a renewable no-progress budget; these batch setup waits are not capped by `requestTimeoutMs`. Their own failed PUB writes obey `waitForReconnect` too (#188).
7. **Closing stops a reconnect promptly**: `disconnect()` and `drain()` stop an in-flight reconnect at once. They cut its backoff delay short and stop its dial - Amp's retry pauses between refused attempts included - and a step of its handshake fails as soon as they close the socket. Both then wait for that reconnect, or a `connect()` still dialling, to end before they return, so a `connect()` issued after the close dials afresh. A `Reconnected` listener is not part of the reconnect: it runs once the reconnect is over, and they do not wait for one still running. A custom transport that cannot stop its dial - one that does not implement `CancellableDialTransportInterface` - is waited for, up to `connectTimeoutMs`. A `connect()` issued while the close is still winding the reconnect down fails at once, because the close wins, and a close called from a connection/error listener inside the reconnect does not wait for it. A reconnect stopped this way reports no exhaustion - the close is the caller's - and delivers nothing: what is queued is the close's to deliver (`drain()`) or discard (`disconnect()`). A `disconnect()` also wins over a `connect()` that is still dialling or retrying its first dial, the last retry included. And a read, write or heartbeat that fails on a connection you have since closed and reopened leaves the new connection alone. A reconnect the server refuses to authenticate reports the buffered publishes it discards, as one that runs out of attempts does. Every close is announced with one `Closed` event, also when a `disconnect()` - or a `drain()` running out of time - comes while a connect or reconnect that gave up is still closing the socket: that path announces it. So is a close the heartbeat makes when it gives up with reconnect off or `maxReconnectAttempts: 0` while its previous PONG read, or a PING write, is still pending: that read or write then fails on the closed connection and leaves it alone, where up to 2.31.0 it closed it again and the listener heard a second `Closed`, carrying `Socket closed by peer (EOF)` (#268). The same holds for every other read or write that fails once the connection has ended: it fails as it would on its own and closes nothing. Up to 2.52.30 it closed the connection again, and the listener heard another `Closed` with that error (#498). _Verified by: [DrainLifecycleTest](tests/Unit/DrainLifecycleTest.php) (`testConnectRightAfterADrainThatRanOutOfTimeSucceeds`, `testDisconnectDuringTheLastReconnectBackoffDoesNotReportExhaustion`, `testDrainWaitingForAReconnectThatFailsAuthenticationEndsClosedAndReportsTheDiscardedPublishes`), [CloseIntentTest](tests/Unit/CloseIntentTest.php), [ZeroReconnectAttemptsTest](tests/Unit/ZeroReconnectAttemptsTest.php) (`testMissedPingsMakeNoDialAndCloseOnceWithTheCause`, `testAHeartbeatTimerThatGivesUpMakesNoDialAndClosesOnceWithTheCause`, `testAPingWriteThatFailsAfterTheConnectionEndedMakesNoSecondClose`, `testAWriteThatFailsAfterTheConnectionEndedMakesNoSecondClose`, `testAConnectBehindAStalledPublishThatFailedSucceeds`), [OneClosedPerConnectionTest](tests/Unit/OneClosedPerConnectionTest.php), [AmpSocketTransportTest](tests/Unit/AmpSocketTransportTest.php) and [WebSocketTransportTest](tests/Unit/WebSocketTransportTest.php) (`testDialStoppedDuringTheRetryPause...`)._
8. **Connection listeners hear of a reconnect once it is over**: a reconnect announces the new connection - `Reconnected`, or `Connected` when it completed a failed initial `connect()` - once it is over, after letting go of the operations that waited for it. Those operations, a `connect()` that joined the reconnect and publishes parked on its flush may then run while the listener is still busy; an operation whose own read or write was the first to notice the dead connection, and which so started the reconnect, returns after the listener when it waits for the reconnect to its end - your own `processIncoming()` or `readIncoming()` always does, and so does one of the library's operations whose write started it, while its timeout lasts and nothing else ends its wait (see item 6) - unless the announcement is delivered from the event loop, see below. One of the library's operations whose read started the reconnect is let go when the reconnect is over, with the operations that joined it, and no longer waits for the listener or for the delivery of what the reconnect read (#202): a slow listener, or the handler of a lower sid in that delivery, used to make such an operation time out with its message queued, or its reply on the new socket, and a `request()`'s reply was then lost. The listener and that delivery go on in the reconnect's fiber. A request's reply already queued on the shared request inbox behind such a handler still waits for that handler. A `drain()` that waited for the reconnect may therefore drain and close the connection while the listener still runs; a `publish()` whose failed write started the reconnect is not caught out by that, since its frame went to the reconnect buffer and was flushed before the connection opened (#244) - see [Graceful Drain](#graceful-drain). A close the listener makes takes over what the reconnect read, even one still under way when the listener returns: `drain()` delivers it, `disconnect()` discards it, though a read that receives anything during the close still delivers it with what it received, as any read does. What the listener calls runs as it would anywhere else: an operation that finds the new connection gone already reconnects it again, and the listener hears `Disconnected` and `Reconnected` - or one `Closed`, if that reconnect gives up - while its call is still running. An open announced while another `Connected` or `Reconnected` call is under way - typically the call whose operation had to reconnect - is delivered from the event loop rather than from that operation, so that listener calls do not nest one level deeper with every connection a flapping server drops; that operation then goes on at once, and the messages the reconnect read can reach their subscription handlers before the listener hears of the connection. The listener hears of a connection only while it is still the open one: one closed, being closed, replaced or lost before the listener could be told is not announced, and when it was lost, neither is its loss, so a `Reconnected` listener always finds the connection Open and never hears of it after the `Closed` that ended it. The logger records every transition all the same. Do not hold a lock across an await on the same connection in such a listener: a call nested in it may need that lock. When a `Connected` listener lets the new connection die and returns with the next reconnect in flight, the `connect()` that dialled fails with `Connect was aborted before the connection opened`, while a `connect()` that joined it has already succeeded; the connection comes back once that reconnect is done. _Verified by: [ReconnectedListenerTest](tests/Unit/ReconnectedListenerTest.php), [OperationRecoveryCompletionTest](tests/Unit/OperationRecoveryCompletionTest.php), [DrainLifecycleTest](tests/Unit/DrainLifecycleTest.php) (`testDrainDoesNotWaitForASlowReconnectedListener`, `testSupervisorReconnectingAfterADrainFromAReconnectedListenerOpensANewConnection`)._
9. **Lame duck mode**: a server about to shut down says so with an async `INFO` carrying `"ldm":true` (lame duck mode), usually naming the servers still available in `connect_urls`. The connection emits `LameDuck`, once per connection (after `DiscoveredServers`, when the `INFO`'s `connect_urls`, compared without their entries' userinfo, differ from the last ones seen), keeps `serverInfo()->lameDuckMode` set, and does nothing else: it stays on that server until the server closes it (#265). nats-server keeps its clients' connections for a grace period after the notice (`lame_duck_grace_period`, 10 s by default) and then closes them one at a time over its `lame_duck_duration` (2 minutes by default), so the replies already on their way when the client reads the notice still come. The close is then a lost connection like any other: the reconnect runs (`Disconnected`, then `Reconnected`, the subscriptions replayed, buffered publishes flushed) and dials the other servers of the pool, those the `INFO` named included. nats.go, nats.java, nats.js and nats.py do not reconnect on the notice either; they only report it. Up to 2.37.0 the client failed over at the notice when reconnect was on and the pool held more than one server (#47): that closed the socket a reply was coming on, and the operation whose read brought the notice lost its reply whenever the reply came in a later read than the `INFO` - a `request()`, or a JetStream `publish()` whose message the server had stored, timed out at its deadline, and a fetch ended with a 408 and its message came again only after `ack_wait`. The listener of both events runs once everything that the read brought is queued and the server's `PING`s in it are answered (#488), so it may wait, `flush()` or `drain()`: messages stay in order, and `drain()` and `drainSubscription()` hand over all of them. `serverInfo()` and `discoveredServers()` have changed by then. A listener that calls `disconnect()` discards the messages of that read with the rest of the backlog. An event is not announced once its connection has been replaced or has ended. Up to 2.52.26 the listener ran in the middle of what the read brought. When it read, or a second fiber read while it waited, the messages of the next read were handed over first, and a `LameDuck` listener that called `drain()` or `drainSubscription()` lost what stood behind the notice, without a report. _Verified by: [LameDuckNoticeKeepsTheConnectionTest](tests/Unit/LameDuckNoticeKeepsTheConnectionTest.php), [LameDuckChunkRemainderTest](tests/Unit/LameDuckChunkRemainderTest.php), [ChunkDispatchOrderTest](tests/Unit/ChunkDispatchOrderTest.php), [NatsConnectionTest](tests/Unit/NatsConnectionTest.php) (`testConnectionListenerReceivesLameDuckAndDiscoveredServers`)._

**A JetStream publish lost with its connection.** A JetStream `publish()` is a request: its frame goes out once, and the request then waits for the PubAck. When the connection drops after the frame went out and before the ack came, the reconnect replays the reply inbox and the request reads on, on the new socket (item 6). If the server that took the frame was the stream's leader and went down with the connection, no ack can come any more, and by default the publish waits out the rest of `requestTimeoutMs` and throws a `TimeoutException`: the outcome is unknown, so publish again with the same `msgId` to settle it. With `resendJetStreamPublishOnReconnect: true`, a publish that carries a `msgId` does that itself, at once (#249): once the reconnect is over, it writes the same frame (subject, payload, headers, reply subject) on the new connection, within its own timeout, and whichever reply comes first resolves it. The `Nats-Msg-Id` makes the second copy harmless: a message the stream already stored is answered with a PubAck whose `duplicate` is `true`, which callers should treat as success. A `409 duplicate message id is in process` (err_code 10158, NATS 2.11+) answering the second frame means the first is still being stored: the publish keeps waiting for the first frame's ack, and ends with the `TimeoutException` if none comes. The frame goes out a second time at most once per publish attempt, only when the connection was replaced (never because the ack is slow), and the second write is logged at `info` (`NATS request sent again on the new connection`, with the subject and the connection generations, never the payload). A publish whose own read notices the lost connection with `waitForReconnect: false` still fails at once with `Connection is not open`. A publish's read can also notice the loss by a server `PING` whose `PONG` the socket does not take (#470); up to 2.52.20 the first call after a server restart on an idle connection met this. The frame then goes out again in the same way, within the same timeout, and the failure goes to the `errorListener`. A publish that may not go out again fails with a `ConnectionException`, `Connection lost: the socket did not take the PONG`, the socket's error its previous one: at once with `waitForReconnect: false` or with reconnect off, otherwise (option off, or no `msgId`) once the reconnect is done or the publish's own timeout runs out. Publishes without a `msgId`, plain requests, other JetStream API calls, atomic batches and Key/Value or Object Store writes are never sent again. Two limits keep the option off by default: the stream's `duplicate_window` must be longer than the request timeout (the 2-minute default is), and on a NATS 2.10 cluster a new stream leader can take a publish before it has applied what the old leader replicated, so a copy may be stored twice there. _Verified by: [JetStreamPublishResendOnReconnectTest](tests/Unit/JetStreamPublishResendOnReconnectTest.php)._

Server `-ERR` frames come in three kinds:

- **Reported.** `Invalid Subject`, `Permissions Violation for Publish to ...` and `Permissions Violation for Subscription to ...` neither fail a read nor close the connection: they are passed to the `errorListener` once the read that brought them has queued the rest of what it read. When the subscription the server refused is the shared reply inbox, request/reply fails fast until the connection closes for good - see [Request/Reply](#requestreply).
- **Failing the read, keeping the connection.** `maximum subscriptions exceeded`, `Invalid Publish Subject` and any other `Permissions Violation` (such as `... for Publish with Reply of ...`) fail the read that brought them, `flush()` and `rtt()` included, and the connection stays open. The heartbeat's read, a service's `run()`, a pull consumer's run (`handle()`, finite or infinite, #209), the flushes of `drain()`, `drainSubscription()` and a service's `drain()`, and a reconnect's replay report them to the `errorListener` instead and carry on, the flushes reading on to their `PONG`; a pull consumer whose own reply inbox the server rejects still fails, through that inbox's confirmation. So a reconnect whose replayed SUB the server rejects completes; a rejection that arrives after the replay's short poll fails the read that brings it. When the server rejects the shared reply inbox for the subscription limit, the next request subscribes it again - see [Request/Reply](#requestreply). The JetStream pull fetch, pull consumer and batched Direct Get inboxes are confirmed the same way, by a `PING` behind their `SUB`: a limit `-ERR` read before that fails the call at once, whichever read meets it, and the inbox is unsubscribed - see [JetStream Pull Consumer (Fetch + ACK)](#jetstream-pull-consumer-fetch--ack) (#175). If the server closes the connection anyway, as it does after `maximum subscriptions exceeded` when an account's subscription limit is lowered, the EOF ends it. The limit's error is a `SubscriptionLimitException`, a `ConnectionException` with the same message, whether a read throws it or reports it, and so are the errors the client builds for an inbox the `-ERR` dropped (#242); the other errors here keep the plain `ConnectionException`. The type tells the reason only: it does not say the connection stays open, nor that a given inbox was rejected. A pull consumer run still fails with a `JetStreamException`, with the typed error as its previous one when its subscribe reported the rejection.
- **Fatal.** Any other `-ERR` - `Stale Connection`, `Authorization Violation`, `Maximum Payload Violation`, ... - comes right before the server closes the connection. `Stale Connection`, for one, goes to a client that stopped answering its pings, which a synchronous application that sat idle for a few minutes meets on its next call. The connection then ends like one whose read failed, wherever the `-ERR` is read, the heartbeat's own read included: it reconnects, or with reconnect off closes for good, and the read that brought the `-ERR` fails with the server's error once the connection is Closed or, with reconnect on, once the reconnect is done or that read's own timeout runs out (it does not wait with `waitForReconnect: false`). A `requestMany()`, `fetchBatch()` or `fetchNext()` whose read brought it returns what it had received instead, whatever the reconnect has done by then, and fails with the server's error only when it has received nothing (#196). Before 2.24.6 it failed with the error, and what it had received was lost, whenever the reconnect had already reopened the connection, as a quick one does: replies the caller never saw, and fetched messages the server counted as delivered, which came again only after the ack wait (never on a consumer without acks or with `max_deliver: 1`). An infinite pull consumer run whose read brought it reports the error to the `errorListener` and the logger instead of throwing it and goes on, as after a lost connection, pulling again once the reconnect is done; a finite run ends with it, and so does an infinite one with reconnect off, with `waitForReconnect: false`, or whose reconnect gave up while that read was still waiting for it; a reconnect that gives up later ends the run with `Reconnect attempts exhausted`, as after a lost connection (#210, see [Pull Consumer Batching/Iteration](#pull-consumer-batchingiteration)). A fatal `-ERR` read together with one of the others still ends the connection.

A server `PING` whose `PONG` the socket would not take ends the connection like a fatal `-ERR` (during a `drain()` it ends the drain's flush instead). The call whose read brought the `PING` fails with a `ConnectionException`, `Connection lost: the socket did not take the PONG`, its previous one the socket's error, such as Amp's `StreamException` on a TCP socket (#470). Unlike after a fatal `-ERR`, a request whose reply came in the same read returns it, and a JetStream publish that may be sent again is sent again (see above); the failure then goes to the `errorListener`. Nothing else a frame raises ends the connection. _Verified by: [ConnectionEndingFrameTest](tests/Unit/ConnectionEndingFrameTest.php), [PullConsumerConnectionEndingFrameTest](tests/Unit/PullConsumerConnectionEndingFrameTest.php), [JetStreamPublishResendOnReconnectTest](tests/Unit/JetStreamPublishResendOnReconnectTest.php), [ServerErrorKeepingConnectionTest](tests/Unit/ServerErrorKeepingConnectionTest.php), [SubscriptionLimitExceptionTest](tests/Unit/SubscriptionLimitExceptionTest.php), [DrainLifecycleTest](tests/Unit/DrainLifecycleTest.php) (`testDrainFlushStillEndsAtOnceAtAPongTheSocketWouldNotTake`, `testAServiceReadingDuringADrainReportsAPongTheSocketWouldNotTakeOnce`), [OperationReadReconnectTest](tests/Unit/OperationReadReconnectTest.php) (`testACollectionWhoseReadMeetsAFatalErrorReturnsWhatItReceivedAlsoOnceTheReconnectReopenedTheConnection`, `testACompleteCollectionWhoseChunkAlsoBringsAFatalErrorReturnsItsResult`, `testACollectionWhoseReadFailsWithTheConnectionStayingOpenStillFails`)._

The initial handshake is bounded by `connectTimeoutMs`, not by a fixed number of transport reads. During bootstrap the client will also answer server `PING` frames and process async `INFO` updates while waiting for the initial `PONG`.

### Slow Consumers

_Verified by: [SlowConsumerErrorPolicyTest](tests/Unit/SlowConsumerErrorPolicyTest.php); [ReadReportTest](tests/Unit/ReadReportTest.php); [ChunkDispatchOrderTest](tests/Unit/ChunkDispatchOrderTest.php); [PendingBoundPerReadTest](tests/Unit/PendingBoundPerReadTest.php); [LostConnectionLastFramesTest](tests/Unit/LostConnectionLastFramesTest.php) (`testAPollingQueueKeepsABacklogOfManyReadsPastItsBound`); [NatsConnectionTest](tests/Unit/NatsConnectionTest.php) (`testSlowConsumerDropOldestPolicy`, `testSlowConsumerDropNewestPolicy`, `testErrorListenerReceivesSlowConsumerDrop`, `testSlowConsumerErrorPolicyThrows`, `testSlowConsumerErrorPolicyOverflowIsASlowConsumerExceptionNamingTheSid`, `testSlowConsumerErrorPolicyOverflowSurfacesToListenerOnceNotTwice`, `testSlowConsumerErrorPolicyOverflowCountsTowardAutoUnsubAndDoesNotLeak`); [SubscriptionQueueTest](tests/Unit/SubscriptionQueueTest.php) (`testEnqueueDropOldestIncrementsDroppedCountAndNotifiesErrorListener`, `testEnqueueDropNewestIncrementsDroppedCountAndNotifiesErrorListener`, `testEnqueueThrowsOnOverflowWhenPolicyIsError`); [JetStreamContextTest](tests/Unit/JetStreamContextTest.php) (`testOrderedConsumerQueuesMoreThanThePendingBoundOnItsFirstInbox`, `testOrderedConsumerAnswersAFlowControlRequestWhenItsHandlerReachesIt`)._

Each subscription buffers the messages read for it until its handler takes them, up to `maxPendingMessagesPerSubscription` (1024 by default). What earlier reads left in the buffer counts, not what the same read brought (#490): one read can bring more small messages than the bound, and no handler could have taken any of them yet. So a read that finds room is kept whole, and a buffer holds at most the bound and one read more. A read brings up to `readChunkSizeBytes` (128 KiB by default); over a WebSocket connection it hands on whole frames, decompressed, which can be more. Up to 2.52.28 every message counted, and a handler that kept up lost the rest of such a read.

The inboxes the client itself uses to collect a known number of messages - JetStream fetches and pull consumers, batched Direct Get, Key/Value `keys()` and `history()` - are exempt: the request bounds what they collect. So is the inbox that all requests share: a dropped reply there is a request that times out. So are ordered consumers (`subscribeOrderedConsumer()`) and both `watch()` calls, Key/Value and Object Store, for another reason: a message dropped there only makes the client create the consumer again. The server's flow control bounds them instead, with at most 32 MiB sent ahead of the handler; in PHP that was about 40 MB for messages of 10 KB and about 100 MB for 250,000 messages of one byte (long keys come on top: the server does not count the subject), so leave room in `memory_limit` when the handler is slower than the server. A `processIncoming()` call returns once what is queued is handed over, which on a long replay with a slow handler can be the whole replay (100,000 keys with `$kv->get()`: one call of 47 s); `stopOrderedConsumer()` inside the handler ends it at once. Messages that a lost connection left unread are exempt on every subscription (#472): the reconnect reads them in one go, faster than handlers take them, and at most 4 MiB of them are kept (over a compressed WebSocket connection, 4 MiB before decompression) - see [Reconnect Behavior](#reconnect-behavior), item 5. So are messages that one read brings while an earlier one, in another fiber or around the listener that reads, still waits to answer the server's `PING` or for a listener (#488): what that read queued could not be handed over yet, so the handler has not fallen behind. The bound does count there while a handler of that subscription is running, or after one failed and left the rest of its queue. The queue that `subscribeQueue()` returns has a buffer of its own with the same bound. It gets such a backlog in one piece, and keeps all of it unless it was full before.

On every other subscription, when a subscriber falls behind and its buffer is full before a read, `slowConsumerPolicy` decides what happens to each message that read brings for it:

| Policy | What is dropped | How you find out |
|---|---|---|
| `DropOldest` (default) | the oldest buffered message, to make room | a `NatsException` ("Slow consumer on sid N: dropped oldest message") passed to the `errorListener`, and logged at debug level |
| `DropNewest` | the new message | the same, with "dropped newest message" |
| `Error` | the new message | a `SlowConsumerException`, thrown or passed to the `errorListener` and logged at error level - see below |

Core NATS does not resend a dropped message; a JetStream consumer with acknowledgements redelivers it once its `ack_wait` expires. A dropped message still counts toward an auto-unsubscribe limit set with `unsubscribe($sid, $max)`, because the server counted it when it sent it.

Whatever the policy, a read reports what it dropped once it has queued everything else it read. So an `errorListener` may react by reading on the connection - `drainSubscription()` to stop a subscriber that cannot keep up, say - without messages overtaking one another. A logger that throws on a report fails neither the read nor the delivery of the messages the policy kept.

`Error` loses the message just as the drop policies do; what it adds is that the loss is hard to miss. The `SlowConsumerException` is a `ConnectionException` whose `sid` names the subscription that fell behind - the connection itself is fine. Where it surfaces depends on which read ran into the full buffer:

- **Your own reads throw it.** `processIncoming()` and `readIncoming()` deliver everything else they read, then throw the exception; a second overflow in the same read is passed to the `errorListener`. Catch it and keep reading. Any other failure in the same read, such as an `-ERR`, is thrown in its place, and the overflow is passed to the `errorListener`.
- **Operations report it and complete.** Many calls read the socket themselves while they wait for a result of their own: `request()`, `requestMany()` and everything built on them (JetStream publish, `ackSync()`, stream and consumer management, Key/Value and Object Store calls), `flush()`, `rtt()`, `fetchBatch()`/`fetchNext()`, `directGetBatch()`, pull consumers, Key/Value `keys()` and `history()`, and `SubscriptionQueue` polling. Such a read picks up messages for every subscription. When one of those messages overflows another subscription's buffer, the operation does not fail: the exception is passed to the `errorListener` and the operation returns its result. Only an overflow of the operation's own subscription fails it, once the rest of that read is delivered. A poll of the queue that `subscribeQueue()` returns seldom meets one: it reads only when the queue is empty, and one read alone does not overflow an empty queue (#490). It can, for example when that read is held up in another subscription's handler and the reads of other fibers fill the queue meanwhile.
- **Background reads report it.** The heartbeat's own read, a reconnect re-subscribing, and the flushes of `drain()` and `drainSubscription()` report the overflow and carry on. So does `Service::run()`, which has no caller to fail.

Each of these overflows reaches you exactly once: thrown to the read, or passed to the `errorListener` and logged at error level. An overflow of another subscription found by an operation, and every overflow found in the background, is only reported, so with `Error` register an `errorListener` - one that drains the subscription that fell behind (`drainSubscription($error->sid)`) is a natural reaction:

```php
use IDCT\NATS\Connection\Enum\SlowConsumerPolicy;
use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;
use IDCT\NATS\Exception\SlowConsumerException;

$client = new NatsClient(new NatsOptions(
    slowConsumerPolicy: SlowConsumerPolicy::Error,
    errorListener: static function (\Throwable $error): void {
        if ($error instanceof SlowConsumerException) {
            // A message for subscription $error->sid was dropped: its handler cannot keep up.
        }
    },
));
$client->connect()->await();

try {
    $client->processIncoming()->await();
} catch (SlowConsumerException $e) {
    // The same, found by your own read; everything else it read was delivered.
}
```

Previously an overflow failed whichever operation's read happened to run into it - even a `request()` whose reply had already arrived, or a fetch that had already collected its messages. To keep that behavior, set `slowConsumerErrorsFailOperations: true`: the operations listed above then fail with an overflow of any subscription, as `processIncoming()` does. `Service::run()` and the background reads still only report it. An overflow of a `SubscriptionQueue`'s polling buffer (below) that is thrown is then also passed to the `errorListener`, as it was before, so that code which swallows an operation's failure cannot lose it.

A `SubscriptionQueue` keeps its own polling buffer on top of the subscription's, with the same limit and policy, and counts what it drops in `droppedCount()`. There too only what earlier reads left counts (#490): a read that finds room is kept whole. The buffer fills when your application does not poll the queue often enough, and its overflow follows the same rules: under `Error` it is a `SlowConsumerException` naming the queue's subscription, thrown to your own read and reported when an operation or a background read runs into it. Either way the messages behind it in the same read, for other subscriptions, are still delivered. A poll that fails, on another subscription's overflow with `slowConsumerErrorsFailOperations` say, keeps what it had already taken from the buffer: `fetchAll()` puts those messages back, in order, for the next call. Messages that arrived before `subscribeQueue()` returned the queue, and do not fit in it, are counted and reported. Under `DropOldest` and `DropNewest` its drops are reported like the subscription's. `droppedCount()` counts this buffer's drops alone. A message can also be dropped in front of it, when another subscription's handler holds the delivery up while further reads come in: that drop is only reported.

### Handler Failures

A subscription handler that throws fails the read that ran it only when that read is your own. Where the exception surfaces depends on which read ran the handler:

- **Your own reads throw it.** `processIncoming()` and `readIncoming()` throw the exception of the handler that threw, once the read has delivered the messages it brought for the other subscriptions: a `request()`, a JetStream fetch or a `SubscriptionQueue` poll in another fiber whose result is among them gets it from that read, rather than with the server's next bytes. Only the failing subscription's own delivery stops at the failing message: its later messages stay queued, in order, and your next `processIncoming()` or `readIncoming()` continues with them before it reads, with nothing new on the wire (as does any read that receives anything, or a serving loop's read); its result still counts only what it read. When that read is your own it throws again if the next handler throws, so each failure of that subscription reaches you one read at a time; an operation's or a background read that delivers them reports the failure instead. If you stop reading instead, they wait for the next read that receives anything, and a `disconnect()` discards them. The later subscriptions of a delivery held up in another fiber's handler that awaits are not continued, unless a handler failure had already stopped one of them, which is then continued whole, in order, the messages the held-up delivery brought for it included; the others wait for that delivery, which goes on once the handler returns. If another fiber's read stops a subscription at a handler failure while your `processIncoming()` or `readIncoming()` waits on the socket or for the read slot - a second read of yours, or an operation under `handlerErrorsFailOperations` whose read is held up in a handler that awaits - your read wakes and returns zero frames, and your next call continues the stopped subscription before it reads, throwing its next handler failure if there is one (#199); it used to wait for the server's next bytes or its own cancellation. So keep reading after both exceptions and zero-frame results. When a second subscription's handler throws in the same read, that exception is passed to the `errorListener` and logged at error level, since one read throws one exception; without an `errorListener` or a logger it is seen nowhere. Catch inside the handler what it can handle, and otherwise catch the exception and keep reading.
- **Operations report it and complete.** The calls that read the socket while they wait for a result of their own - the operations listed under [Slow Consumers](#slow-consumers) - deliver messages for every subscription. When another subscription's handler throws there, the exception is passed to the `errorListener` and logged at error level, the rest of the read is delivered, and the operation returns its result: a `request()` whose reply arrived behind it gets the reply, a fetch keeps its messages, and a `request()` made inside a service endpoint does not turn into a `HANDLER_ERROR` reply. That includes a `CancelledException` a handler throws, which an operation does not take for the end of its own wait. A handler of the operation's own subscription that throws still fails it; that is only ever a subscription the library makes for the operation, such as a `SubscriptionQueue`'s or a fetch's, never one of yours.
- **Background reads report it.** The heartbeat's read, a reconnect (its handshake, and the delivery after it, which an operation's own read may run), the flushes of `drain()` and `drainSubscription()`, and a service's `run()` report it and deliver the rest.

A failure that a read reports - an operation's, a background read's, or your own read's for a second subscription that fails in the same read - is visible nowhere without an `errorListener` or a logger, so register an `errorListener`, or catch inside the handler what it can handle.

Previously another subscription's handler failure failed whichever operation's read happened to run that handler - even a `request()` whose reply had already arrived. To keep that behavior, set `handlerErrorsFailOperations: true`: the operations then fail with the exception of any handler their read runs, as `processIncoming()` does, after that read has delivered the other subscriptions' messages behind it, as `processIncoming()` does too; only the failing subscription's later messages wait for a later read. The background reads still only report it. A handler's `CancelledException` is then taken for the end of the operation's own wait, as it was: the operation stops waiting early or times out, and the exception is not reported - unless the operation's own result arrived in the same read behind it, which the read delivers first: the operation then completes with it, and the `CancelledException` is neither thrown nor reported.

An `-ERR` that fails a read but leaves the connection open, such as `maximum subscriptions exceeded`, is different: it fails the operation whose read meets it, whichever subscription or publish it answers. It names neither, and it is often the answer to what the operation itself sent, its `SUB` or its `PUB`. A service's `run()` and a pull consumer's run are serving loops: they report it and go on (#209). See [Reconnect Behavior](#reconnect-behavior).

_Verified by: [HandlerFailureDuringOperationTest](tests/Unit/HandlerFailureDuringOperationTest.php), [HandlerFailureInYourOwnReadTest](tests/Unit/HandlerFailureInYourOwnReadTest.php), [StoppedSubscriptionReadWakeupTest](tests/Unit/StoppedSubscriptionReadWakeupTest.php), [ServerErrorKeepingConnectionTest](tests/Unit/ServerErrorKeepingConnectionTest.php) (`testAnOperationsReadReportsAHandlerThatThrowsUnlessConfiguredToFail`, `testYourOwnReadThrowsAfterDeliveringTheOtherSubscriptionsAndAServingReadDeliversTheRemainder`, `testYourOwnNextReadDeliversTheRemainderAndSaysItReadNothing`, `testAnOperationsReadLeavesTheRemainderToYourNextRead`), [CloseIntentTest](tests/Unit/CloseIntentTest.php) (`testYourReadDuringADisconnectLeavesTheRemainderOfAFailingSubscriptionToTheClose`, `testAPassUnderWayWhenADisconnectBeginsGoesOnToTheOtherStoppedSubscriptions`), [DrainLifecycleTest::testYourReadDuringADrainLeavesARemainderUnderWayToItsDeliveryAndReads](tests/Unit/DrainLifecycleTest.php), [WaitForReconnectTest::testYourReadContinuingARemainderLeavesTheHandshakeToTheRecovery](tests/Unit/WaitForReconnectTest.php), [MuxInboxRejectionTest::testAHandlerFailureWhileARequestWaitsForTheNewMuxIsReportedUnlessConfiguredToFail](tests/Unit/MuxInboxRejectionTest.php), [SlowConsumerErrorPolicyTest::testAnOverflowEscapingAHandlerIsThatHandlersFailure](tests/Unit/SlowConsumerErrorPolicyTest.php)._

### Ordered Consumer Gap Recovery

_Verified by: [JetStreamContextTest](tests/Unit/JetStreamContextTest.php) (`testSubscribeOrderedConsumerRecreatesOnSequenceGap`, `testSubscribeOrderedConsumerDeliversFilteredMessagesWithoutSpuriousRecreate`, `testABusyOrderedHandlerIsNotTakenForASilentConsumer`, `testAnOrderedConsumerThatDiesBehindABusyHandlerIsMadeAgainAfterIt`, `testAPushConsumerIsNotReportedNotActiveWhileItsHandlerRuns`, `testAnOrderedConsumerLostBeforeItsFirstMessageIsMadeAgainWhereItBegan`, `testMessagesOfTheReplacedConsumerAreHandedOverOnceAndOneAtATime`, `testAHandlerThatMakesARequestWhileItsConsumerIsMadeAgainComesBack`, `testARecreateGoesOnAfterTheCallItWaitsForThrows`, `testAReplayWhoseCreateReplyWasLostIsNotHandedOverAgain`, `testNothingIsHandedOverAfterAStopThatComesWhileARecreateWaitsForTheHandler`, `testAConsumerMadeAgainStartsByTimeOnlyOnAStreamThatIsNotTheOneItRead`, `testTheStreamIsNotLookedUpForAStartThatIsNotBySequence`, `testAMessageHandedOverDuringTheLookupDoesNotMakeItAnotherStream`, `testAStartByTimeIsBehindWhatWasHandedOverWhileTheRecreateWaitedForTheHandler`, `testAnUnansweredLookupIsMadeAtEveryAttemptAndTheLastOneMakesTheConsumer`, `testAStreamMadeAgainIsNoticedWhenALaterAttemptGetsTheAnswer`, `testEveryAttemptLooksTheStreamUpAgain`, `testAStreamNotFoundAtEveryAttemptEndsTheConsumerWithoutACreate`, `testAConsumerWithNoTimeToStartAtIsMadeAsBeforeOnAStreamMadeAgain`, `testALookupRefusedForLackOfPermissionIsNotMadeAgain`, `testTheStartTimeIsKeptUntilTheStreamMadeAgainHandsSomethingOver`, `testAStreamMadeAgainIsReadBySequenceOnceItHasHandedSomethingOver`, `testALookupThatMeetsALostConnectionPutsTheRecreateOff`, `testARecreateStartedByAReadInsideTheHandlerCallDoesNotWaitForIt`); [ConsumerResetTest](tests/Unit/ConsumerResetTest.php) (`testAnOrderedConsumerResetBackwardRecreatesItselfWithoutADuplicate`, `testAnOrderedConsumerResetForwardWhileIdleRecreatesItselfWithoutAGap`); [JetStreamIntegrationTest](tests/Integration/JetStreamIntegrationTest.php) (`testJetStreamOrderedConsumerWithFilteredSubjectAfterPriorMessages`, `testJetStreamKeyValueUpdatesOnlyWatchKeepsTheUpdatesPublishedAfterItsConsumerWasLostUnused`, `testJetStreamKeyValueWatchHandsOverEverythingWrittenToABucketMadeAgain`); [ConsumerResetIntegrationTest::testAnOrderedConsumerRecreatesItselfAfterAnotherClientResetsItsConsumer](tests/Integration/ConsumerResetIntegrationTest.php) (2.14+)._

`subscribeOrderedConsumer()` tracks the JetStream **consumer** delivery sequence (which is contiguous per delivery, even for a filtered consumer over a stream that also carries non-matching subjects). If a push is missed - the consumer sequence skips - the consumer is transparently deleted and recreated starting just after the last in-order message; the out-of-order message that exposed the gap is **discarded** (not forwarded), and the recreated consumer replays the missing range in order. Delivery to your callback therefore stays in order and gap-free, with no duplicates and no recreate storm. If the restart point has been pruned/expired, recovery resumes from the next available message. If the recreate itself fails (for example the stream was deleted or a leadership change is in progress), the error is contained to this ordered consumer rather than disrupting delivery to other subscriptions on the connection.

A reset of the ordered consumer's consumer by another client (ADR-60 `$JS.API.CONSUMER.RESET`, for example from the `nats` CLI) is recovered the same way: its consumer sequence starts again at 1, so the next delivery, or while it is idle the next idle heartbeat (whose `Nats-Last-Consumer` then falls below what was delivered), recreates it from the last in-order message. A reset backward delivers no duplicate, and a reset forward past the stream's tail does not hold new messages back.

A stream that is deleted and made again under its name, for example a memory bucket after a restart of its server, counts its sequences from 1 again. So before a recreate that would start by sequence, the consumer asks for the stream's `STREAM.INFO`. The stream is another one when it ends before the sequence already read, or was created after the consumer. The new consumer then starts by time: just after the last message handed over, or, when nothing was handed over, from when the lost consumer was created. A watch thus goes on with everything in the new stream. Revisions start at 1 again, and the watch does not say which keys (or objects) of the old bucket are gone. A mirror keeps the sequences of its origin and is never taken for another stream.

That lookup is one more request for each such recreate, and the user needs permission for it. Without the permission the consumer is made by sequence as before, the refusal reaches the `errorListener` once per consumer, and a stream made again is not noticed. Where the account maps the API subjects, the refusal names the mapped subject and the client takes it for no answer: each recreate then waits for three request timeouts, 30 s by default, and the refusal is reported three times. A lookup that gets no answer is made again at the next attempt, and the last attempt makes the consumer without it. A lookup that finds no stream is a failed attempt too, and no consumer is made then, since the stream can be back a moment later. A stream still away at the last attempt ends the consumer, with the same report as before. One case stays open: the stream's creation time is the same and it has already passed the old sequence when the consumer is back, so what it holds up to that sequence is not delivered. That takes a server that lost the end of a stream's store, or a memory stream with one replica in a cluster.

A separate idle-heartbeat watchdog covers the case the sequence-gap logic cannot: because the gap check only runs when a frame arrives, a consumer that is reaped (for example after an `inactive_threshold` lapse or a server-side ordered-consumer restart) and then stops delivering entirely would otherwise leave a live subscription to a deliver inbox nothing will ever publish to again - no data, no heartbeat, no error, forever. The ordered consumer requests a periodic `idle_heartbeat`, and if no frame (data, heartbeat, or flow-control) arrives for two intervals the watchdog transparently recreates it from the last in-order point - the same recovery the gap path uses - firing at most once per silence episode. Tune the interval with the optional `idleHeartbeatNs` argument to `subscribeOrderedConsumer()`. If the recreate collides with a connection drop it is deferred rather than treated as terminal: the watchdog retries it with a fresh attempt budget once the connection is open again, so a reconnect blip does not kill the consumer.

A slow handler is not a silent consumer. While your handler runs, the watchdog leaves the consumer alone and the next message waits for the call to return. A consumer that died meanwhile is noticed two to three intervals after the handler returned, 10 to 15 s by default. A handler that never returns holds its consumer for good, and nothing reports it, so give the waits inside it a limit. An application that wants to go on meanwhile puts the message into a queue and works on it in a fiber of its own. The watchdog only knows what has been read: when the handler of another subscription holds your only reading loop that long, the consumer is still made again.

A caller-owned push consumer created with `idle_heartbeat` is watched too, but because the library cannot recreate a consumer it does not own, a stall there surfaces a descriptive "not active" error through the `errorListener` instead. The same rule holds for its handler: no "not active" report is made while it runs, and a consumer that went silent meanwhile is reported two to three intervals after it returned. When the handler of another subscription holds your only reading loop that long, the "not active" report can still be wrong. Those consumers also get the ADR-9 heartbeat gap check: each idle heartbeat's `Nats-Last-Consumer` is compared against the sequence delivered locally, and a mismatch (including a consumer replaced server-side or reset by another client, which restarts the sequence at 1) is reported once per episode through the `errorListener` and the logger; delivery goes on, and the check follows the new numbering.

The same watchdog protects KV **and Object Store** watches, which both ride ordered consumers and request a default `idle_heartbeat` (tunable via `KeyWatchOptions::$idleHeartbeat` and `ObjectStoreWatchOptions::$idleHeartbeat`), so a reconnect window or a reaped watch consumer is replayed from the last seen revision instead of becoming a silent permanent gap. This includes the time before the first update: an updates-only watch then starts again where it began. Stop a watch (or any ordered consumer) with `JetStreamContext::stopOrderedConsumer($sid)`, which resolves the current subscription even after recreates rotated it; a plain `unsubscribe()` only works until the first recreate.

## Production Notes and Limitations

- **Runtime requirements.** PHP 8.2+ on the async runtime `amphp/amp ^3.1.3` and `amphp/socket ^2.3` (which requires `ext-openssl` for TLS). Amp 3.1.3 is the floor because earlier 3.1 releases report a `CompositeCancellation`'s cancellation only one event-loop tick after one of its parts fired, and with waiting for a reconnect disabled a request whose reply came in the same read as a server's lame-duck `INFO` lost that reply (#200). `ext-sodium` is additionally required for NKey / JWT authentication, and `ext-zlib` for WebSocket permessage-deflate compression; both are optional otherwise (declared under `suggest`). The library is async-first; it does **not** require Swoole/ReactPHP or `ext-sockets`.
- **Concurrency model.** Message delivery, request replies, and JetStream pull/push consumption are driven by reads. An application must run a `processIncoming()` loop (directly, or indirectly via helpers such as `request()`, `flush()`, `SubscriptionQueue::next()`, or the consumer iterators, which pump it for you) for callbacks to fire. An idle, publisher-only connection stays alive on its own because the heartbeat timer self-reads `PONG`s - see [Heartbeat and Request Timeouts](#heartbeat-and-request-timeouts).
- **One connection per fiber/process boundary.** A `NatsConnection` serializes its writes and owns a single socket read; share a connection within a coroutine tree, not across independent concurrent readers.
- **Interoperability.** KeyValue and Object Store buckets use the official NATS layouts (`KV_`/`OBJ_` streams, base64url object-name encoding, `SHA-256=`-prefixed base64url digests), so buckets written by this client are readable by the `nats` CLI and other official clients, and vice-versa.
- **Observability.** Pass a PSR-3 `LoggerInterface` via `new NatsOptions(logger: $logger)` to capture lifecycle events (connect, disconnect, reconnect, close, server discovery, lame-duck), per-attempt reconnect/backoff, and async errors. It defaults to a `NullLogger`. For structured, programmatic hooks (metrics, alerting, circuit breakers) without parsing log strings, pass typed closures instead: `connectionListener: Closure(ConnectionEvent $event, ?Throwable $error): void` is invoked on connection-lifecycle transitions, and `errorListener: Closure(Throwable $error): void` on async errors. The connection listener hears of a connection only while it is still the open one: a connection closed, being closed, replaced or lost before the listener was told it opened is not announced, and when it was lost, neither is its loss, though a `Closed` still is. Only the logger records every transition - see [Reconnect Behavior](#reconnect-behavior). Exceptions thrown by a listener are swallowed so a faulty hook cannot disrupt the connection; so are those a logger throws while it logs a lifecycle transition, a failed reconnect attempt, or any error it reports - and such an error still reaches the `errorListener`. _Verified by: [NatsConnectionTest::testLoggerCapturesLifecycleEvents](tests/Unit/NatsConnectionTest.php)._
- **Server version requirements.** Newer features (per-message TTL, atomic batch publish, scheduled publish, priority groups, counters, batched Direct Get) require recent NATS servers - see [NATS Server Version Requirements](#nats-server-version-requirements).
- **An `-ERR` can fail an unrelated operation.** An operation's read (a `request()`, a JetStream call, a polling queue) delivers messages for every subscription on the connection. Another subscription's handler that throws there is reported and the operation completes (see [Handler Failures](#handler-failures)), but an `-ERR` the server keeps the connection open for, such as its rejection of another subscription's SUB, fails the operation whose read meets it, even when its own result has arrived: the `-ERR` names no subscription. A service's `run()` and a pull consumer's run (`handle()`) report it instead and go on (#209); a request, a fetch, a batched Direct Get and a queue poll still fail on it. See [Reconnect Behavior](#reconnect-behavior).

## Configuration Option Mapping

`NatsOptions` fields and defaults (every default below is asserted by [NatsOptionsTest::testDefaultsMatchDocumentedValues](tests/Unit/NatsOptionsTest.php)):

| Option | Type | Default | Notes |
| --- | --- | --- | --- |
| `servers` | `list<string>` | `['nats://127.0.0.1:4222']` | Supports `nats://` and `tls://` endpoints. A server URL's `user:pass@` or `token@` is used as that server's credentials and passed on to the servers it advertises in INFO `connect_urls` (see [Reconnect Behavior](#reconnect-behavior), item 2). |
| `name` | `string` | `idct-php-nats-client` | Sent in CONNECT payload. |
| `inboxPrefix` | `string` | `_INBOX` | Prefix of every inbox the client subscribes to: the request inbox and JetStream's reply and delivery inboxes (`<inboxPrefix>.JS.FETCH.<id>`, `<inboxPrefix>.KV.KEYS.<id>` and so on, see [Request/Reply](#requestreply) for the list and the permission they need). |
| `connectTimeoutMs` | `int` | `5000` | Transport connect timeout in milliseconds. |
| `requestTimeoutMs` | `int` | `10000` | Default request/reply timeout. |
| `reconnectEnabled` | `bool` | `true` | Enables reconnect flow. |
| `maxReconnectAttempts` | `int` | `10` | Max reconnect attempts before closing. `0` makes none: a lost connection closes at once, as with `reconnectEnabled` off. |
| `reconnectDelayMs` | `int` | `100` | Base reconnect backoff delay. |
| `reconnectMaxDelayMs` | `int` | `10000` | Maximum reconnect delay (caps exponential backoff). |
| `reconnectJitterMs` | `int` | `50` | Random jitter added to reconnect delay. |
| `pingIntervalSeconds` | `int\|float` | `30` | Client heartbeat interval in seconds; fractional values allowed, `0` disables. |
| `maxPingsOut` | `int` | `2` | Max outstanding pings before failure. |
| `verbose` | `bool` | `false` | NATS verbose protocol mode. |
| `pedantic` | `bool` | `false` | NATS pedantic protocol mode. |
| `noEcho` | `bool` | `false` | Suppresses server echo of own published messages. |
| `tlsRequired` | `bool` | `false` | Forces TLS context in transport. |
| `tlsHandshakeFirst` | `bool` | `false` | When `true`, performs the TLS handshake immediately after connecting (before server INFO). When `false` (default), the client uses the standard NATS flow: read the plaintext INFO, then upgrade to TLS when TLS is required (option, `tls://` scheme, or server `tls_required`). That flow takes discovered servers (`connect_urls`) only from an INFO received inside TLS, never from the plaintext INFO (#307). |
| `tlsCaFile` | `?string` | `null` | CA bundle path for peer verification. |
| `tlsCertFile` | `?string` | `null` | Client certificate path. |
| `tlsKeyFile` | `?string` | `null` | Client private key path. |
| `tlsKeyPassphrase` | `?string` | `null` | Passphrase for encrypted key file. |
| `tlsPeerName` | `?string` | `null` | Overrides TLS peer name (SNI/verification). |
| `tlsVerifyPeer` | `bool` | `true` | Enables certificate verification. |
| `token` | `?string` | `null` | Token auth, encoded as `auth_token`. |
| `username` | `?string` | `null` | Username auth field. |
| `password` | `?string` | `null` | Password auth field. |
| `jwt` | `?string` | `null` | JWT user credential. |
| `nkey` | `?string` | `null` | Public NKey for JWT auth mode or standalone NKey challenge-response auth. |
| `nonceSigner` | `?NonceSignerInterface` | `null` | Signs the server nonce for JWT or standalone NKey auth. |
| `maxPendingMessagesPerSubscription` | `int` | `1024` | Messages buffered per subscription until its handler takes them. Only what earlier reads left counts, so a buffer can hold one read more. It does not bound the exempt inboxes, ordered consumers and watches among them. See [Slow Consumers](#slow-consumers). |
| `slowConsumerPolicy` | `SlowConsumerPolicy` | `DropOldest` | One of `DropOldest`, `DropNewest`, `Error`: what happens to a message that finds its subscription's buffer full, and how you learn about it. See [Slow Consumers](#slow-consumers). |
| `connectionListener` | `?Closure(ConnectionEvent,?Throwable):void` | `null` | Typed hook for connection-lifecycle transitions (connect/disconnect/reconnect/close/discovery/lame-duck). Listener exceptions are swallowed. |
| `errorListener` | `?Closure(Throwable):void` | `null` | Typed hook for async errors. Listener exceptions are swallowed. |
| `jwtProvider` | `?Closure():string` | `null` | Supplies the JWT at connect time (e.g. for credential rotation), overriding `jwt`. |
| `tokenProvider` | `?Closure():string` | `null` | Supplies the auth token at connect time (e.g. for credential rotation), overriding `token`. |
| `reconnectBufferSize` | `int` | `8388608` | Max bytes of outbound publishes buffered while reconnecting; flushed on a successful reconnect. `0` disables buffering (publishes while disconnected throw). 8 MiB, matching nats.go. |
| `tlsContext` | `?ClientTlsContext` | `null` | Escape hatch: a pre-built Amp TLS context used verbatim for the handshake (in-memory PEM, ALPN, custom verification). When set, the connection is treated as TLS-required. |
| `randomizeServers` | `bool` | `false` | Shuffle the configured server pool once at construction so a client fleet spreads its initial connections across the cluster. |
| `retryOnFailedInitialConnect` | `bool` | `false` | Retry the very first connection (up to `maxReconnectAttempts`, with backoff) when it fails, even if `reconnectEnabled` is off. |
| `webSocketHeaders` | `array<string,string>` | `[]` | Extra headers sent on the WebSocket upgrade request (only used by the WebSocket transport). |
| `webSocketCompression` | `bool` | `false` | Negotiate permessage-deflate on the WebSocket transport (requires `ext-zlib`). |
| `logger` | `?Psr\Log\LoggerInterface` | `null` | PSR-3 logger for lifecycle/reconnect/error events; defaults to a `NullLogger`. |
| `readChunkSizeBytes` | `int` | `131072` | Max bytes a single transport socket read may return (Amp socket chunk size), up from Amp's 8 KiB default. Larger reads divide the per-chunk syscall/fiber/parser overhead for large payloads without forcing larger reads, so small messages are unaffected. Must be at least 1. |
| `waitForReconnect` | `bool` | `true` | While a reconnect is in flight, `request()`/`requestWithHeaders()`/`requestMany()`, `subscribe()`, `flush()`, `rtt()`, `processIncoming()`/`readIncoming()`, `drain()` and `drainSubscription()` wait for it within their own timeout instead of failing with `Connection is not open`, and a publish buffered meanwhile yields one event-loop tick - which is what lets a synchronous application drive the reconnect. `false` fails fast, except that `drain()` then closes the connection and throws, and `drainSubscription()` delivers what already arrived and removes the subscription. See [Reconnect Behavior](#reconnect-behavior). |
| `slowConsumerErrorsFailOperations` | `bool` | `false` | With `SlowConsumerPolicy::Error`: `true` lets an overflow of any subscription fail the operation whose read ran into it - even a `request()` whose reply had already arrived - as before this option existed. By default such an operation reports the overflow through the `errorListener` and completes. `Service::run()` reports it either way. See [Slow Consumers](#slow-consumers). |
| `handlerErrorsFailOperations` | `bool` | `false` | `true` lets a subscription handler that throws fail the operation whose read ran it - even a `request()` whose reply had already arrived - as before this option existed, when a handler's `CancelledException` could also end an operation's wait early (unless the operation's own result arrived in the same read behind it, which is delivered first and completes it). By default such an operation reports the handler's exception through the `errorListener`, delivers the rest of its read and completes; a handler of the operation's own subscription still fails it. `processIncoming()` and `readIncoming()` throw it, and `Service::run()` reports it, either way. See [Handler Failures](#handler-failures). |
| `resendJetStreamPublishOnReconnect` | `bool` | `false` | `true` lets a JetStream `publish()` that carries a `msgId` write its frame once more on the new connection when the connection it went out on is replaced (a reconnect) before its PubAck came, within its own timeout, instead of waiting out that timeout for an ack the lost server can no longer send. Needs a stream `duplicate_window` longer than the request timeout; on a NATS 2.10 cluster a copy may be stored twice. See [Reconnect Behavior](#reconnect-behavior), "A JetStream publish lost with its connection". |

## Performance Benchmark Recipe

Quick local publish/request benchmark (single process).

The responder is pumped by a single long-lived background loop rather than one
`processIncoming()` call per request. `processIncoming()` consumes one transport chunk, and TCP
can coalesce several protocol messages into one chunk, so a one-call-per-request responder
desynchronizes and stalls. A continuous read loop (cancelled when the run finishes) avoids that:

```php
<?php

declare(strict_types=1);

use Amp\CancelledException;
use Amp\DeferredCancellation;
use IDCT\NATS\Connection\NatsOptions;
use IDCT\NATS\Core\NatsClient;
use IDCT\NATS\Core\NatsMessage;
use function Amp\async;

$iterations = 5000;
$subject = 'bench.echo';

$server = new NatsClient(new NatsOptions());
$client = new NatsClient(new NatsOptions());

$server->connect()->await();
$client->connect()->await();

$server->subscribe($subject, static function (NatsMessage $message) use ($server): void {
	if ($message->replyTo !== null) {
		$server->publish($message->replyTo, 'ok')->await();
	}
})->await();

// Drive the responder from one continuous background read loop.
$serverCancel = new DeferredCancellation();
$serverLoop = async(static function () use ($server, $serverCancel): void {
	$cancellation = $serverCancel->getCancellation();
	while (!$cancellation->isRequested()) {
		try {
			$server->processIncoming($cancellation)->await();
		} catch (CancelledException) {
			break;
		}
	}
});

$start = hrtime(true);
for ($i = 0; $i < $iterations; $i++) {
	$client->request($subject, 'x', 2000)->await();
}
$elapsedNs = hrtime(true) - $start;

$serverCancel->cancel();
$serverLoop->await();

$totalMs = $elapsedNs / 1_000_000;
$rps = $iterations / max(0.001, ($elapsedNs / 1_000_000_000));

echo 'iterations=' . $iterations . PHP_EOL;
echo 'total_ms=' . number_format($totalMs, 2, '.', '') . PHP_EOL;
echo 'req_per_sec=' . number_format($rps, 2, '.', '') . PHP_EOL;

$client->disconnect()->await();
$server->disconnect()->await();
```

A ready-to-run version of this recipe ships at [`scripts/benchmark.php`](scripts/benchmark.php) (it also measures fire-and-forget publish throughput):

```bash
docker compose up -d nats
NATS_URL=nats://127.0.0.1:14222 BENCH_ITER=5000 php scripts/benchmark.php
docker compose down
```

### Sample baseline

Single process, single connection, loopback. Numbers are environment-specific (CPU, loopback vs network, server config) and are a relative baseline, not a guarantee.

| Metric | Result |
| --- | --- |
| Request/reply (synchronous round-trip) | ~800 req/s (~1.25 ms/req) |
| Fire-and-forget publish (each awaited) | ~15,000 msg/s |

_Measured with PHP 8.5, `nats-server` 2.12.9, 5,000 iterations, 16-byte payloads, on a WSL2 loopback. Request/reply is latency-bound (each request awaits its reply on one connection); both publish and request loops await every call, so these reflect serialized per-call throughput rather than peak pipelined rates._

## Testing

Typical local workflow:

```bash
composer install
composer test:unit
composer test:bdd
composer stan
composer test:e2e
```

Additional useful commands:

```bash
composer test
RUN_INTEGRATION=1 composer test:integration
NATS_URL=nats://127.0.0.1:14232 RUN_INTEGRATION=1 composer test:integration:2.14
composer test:bdd
BEHAT_SUITE=core composer test:bdd
composer test:integration:repeat
composer fixture:jwt:check
composer fixture:jwt
composer fix
composer infection
INFECTION_DIFF_BASE=origin/main composer infection
```

`composer infection` runs [Infection](https://infection.github.io/) mutation testing against the `unit` testsuite (no Docker; needs a coverage driver - Xdebug or PCOV). It is a quality gate on top of line coverage: it makes small changes ("mutants") to `src/` and fails if the tests don't catch them. The suite scores ~94% Covered MSI and CI enforces a strict 90% floor via the dedicated `mutation` job. That job runs on `main` after a merge (and on a manual `workflow_dispatch` run of the CI workflow), not on pull requests: the full run takes about 50 minutes. The nightly workflow re-scores the whole tree every day. So before you push a change to `src/`, run Infection on your changed lines: `INFECTION_DIFF_BASE=origin/main composer infection` mutates only the lines changed against `origin/main` (`--git-diff-lines`) and fails below the same 90% floor. The diff run gives each mutant a longer time budget than the full run (`infection-diff.json5`), and it also fails when a mutant was skipped as over that budget, because a skipped mutant was not tested and is left out of the score. The full run allows some (about 9% today): it fails when more than 15% of all mutants were skipped (`INFECTION_MAX_SKIPPED`). A surviving mutant that no test can kill is named in the pull request, with the reason. The strictness is overridable for local exploration, e.g. `INFECTION_MIN_MSI=0 composer infection -- --show-mutations`.

Infection requires **PHP 8.3+** and is intentionally **not** in `require-dev` (so the library stays installable on PHP 8.2). The CI `mutation` job installs it on the fly; to run mutation testing locally, add it first: `composer require --dev infection/infection:^0.35.9`.

`composer test:e2e` is the preferred compose-backed validation path. It checks the committed JWT fixtures, starts the local NATS stack, waits for readiness, runs unit tests, runs the integration suite twice (against the `nats` fixture, 2.12, then against `nats-214`, 2.14, failing the second run on any skipped test), runs the Behat feature suite, and tears the stack down again. `SKIP_UNIT_TESTS=1 composer test:e2e` leaves out the unit stage; CI sets it, because its coverage step and the Unit + Static jobs already run the unit suite.

The compose servers run without debug or trace logging. To trace one while debugging, add `"-DV"` to its `command` in `docker-compose.yml` and recreate it with `docker compose up -d --force-recreate <name>`.

`composer test:bdd` runs only the Behat feature suite against the same local Docker Compose fixtures. Use `BEHAT_SUITE=core composer test:bdd` to run a narrower slice while iterating locally, or `BEHAT_SUITE=core composer test:e2e` to keep the rest of the e2e flow and narrow only the Behat stage.

Base integration endpoint:

- `NATS_URL` (default: `nats://127.0.0.1:14222`)

When you run `docker compose up -d` in this repository, additional local auth fixtures are available by default:

- token auth: `nats://127.0.0.1:14223` with token `local-test-token`
- username/password auth: `nats://127.0.0.1:14224` with `local-user` / `local-pass`
- TLS handshake-first auth: `tls://127.0.0.1:14225` using the generated files under `build/tls/`
- JWT auth: `nats://127.0.0.1:14227` using the generated operator/account resolver chain under `build/nats/jwt/`
- standalone NKey auth: `nats://127.0.0.1:14226` with seed `SUACSSL3UAHUDXKFSNVUZRF5UHPMWZ6BFDTJ7M6USDXIEDNPPQYYYCU3VY`
- JetStream domain: a hub `nats://127.0.0.1:14230` running JetStream with `jetstream { domain: hub }`, and a leaf node `nats://127.0.0.1:14231` without JetStream connected to it (`build/nats/hub.conf`, `build/nats/leaf.conf`); `scripts/wait-for-nats-services.sh` waits until the leaf node's connection to the hub is up
- nats-server 2.14: `nats://127.0.0.1:14232` (`nats-214`), used only by the second `composer test:e2e` integration stage (`composer test:integration:2.14`) to run the integration suite against a server newer than the other fixtures' 2.12
- account import: `nats://127.0.0.1:14233` (`nats-accounts`), an ORIGIN account running JetStream and a TARGET account, with none of its own, that imports it for `jetStream(apiPrefix:)` (`build/nats/accounts.conf`)

The integration tests use those defaults automatically. Override them with environment variables when you want to target external infrastructure instead.

To regenerate the committed local JWT fixture artifacts and resolver config intentionally, run:

```bash
composer fixture:jwt
```

If the local `nats-jwt` compose service is already running, the regeneration script recreates it so the server picks up the new operator/account resolver state immediately.

To verify the committed JWT fixture is in sync with the regeneration script, run:

```bash
composer fixture:jwt:check
```

- `NATS_TLS_URL`: TLS-enabled server URL used by `testTlsHandshakeFirstConnection`
- `NATS_TLS_CA_FILE`: optional CA bundle path for TLS verification
- `NATS_TLS_CERT_FILE`: optional client certificate path for TLS/mTLS
- `NATS_TLS_KEY_FILE`: optional client private key path for TLS/mTLS
- `NATS_TLS_SKIP_VERIFY`: set to `1` to disable peer verification in the TLS integration test
- `NATS_TOKEN_URL`: token-auth server URL used by `testTokenAuthSuccessAndFailure`
- `NATS_TOKEN`: valid token for the token-auth endpoint
- `NATS_TOKEN_INVALID`: invalid token used for the negative token-auth path
- `NATS_USERPASS_URL`: username/password-auth server URL used by `testUserPasswordAuthSuccessAndFailure`
- `NATS_USERNAME`: valid username for the user/password endpoint
- `NATS_PASSWORD`: valid password for the user/password endpoint
- `NATS_BAD_PASSWORD`: invalid password used for the negative user/password path
- `NATS_JWT_URL`: JWT-auth server URL used by `testJwtNonceAuthenticationFlow` (default: `nats://127.0.0.1:14227`)
- `NATS_JWT`: user JWT presented in the CONNECT payload (defaults to `build/nats/jwt/user.jwt`)
- `NATS_JWT_NKEY_SEED`: encoded user seed used by `NkeySeedSigner` to derive the public NKey and sign the server nonce (defaults to `build/nats/jwt/user.seed`)
- `NATS_NKEY_URL`: standalone NKey-auth server URL used by `testStandaloneNkeyAuthenticationFlow`
- `NATS_NKEY_SEED`: encoded user seed used by `NkeySeedSigner` for standalone NKey challenge-response auth
- `NATS_HUB_URL`: JetStream hub with the domain `hub` used by `JetStreamDomainIntegrationTest` (default: `nats://127.0.0.1:14230`)
- `NATS_LEAF_URL`: leaf node without JetStream connected to that hub, used by `JetStreamDomainIntegrationTest`, which skips when nothing listens there (default: `nats://127.0.0.1:14231`)
- `NATS_ACCOUNTS_URL`: account-import fixture used by `JetStreamAccountImportIntegrationTest`, which skips when nothing listens there (default: `nats://127.0.0.1:14233`)

Example overrides for external infrastructure:

```bash
# Base server override.
RUN_INTEGRATION=1 \
NATS_URL=nats://demo.example.net:4222 \
composer test:integration

# Token auth override.
RUN_INTEGRATION=1 \
NATS_TOKEN_URL=nats://token.example.net:4222 \
NATS_TOKEN=prod-token-value \
NATS_TOKEN_INVALID=wrong-token \
./vendor/bin/phpunit --testsuite integration --filter testTokenAuthSuccessAndFailure

# Username/password override.
RUN_INTEGRATION=1 \
NATS_USERPASS_URL=nats://auth.example.net:4222 \
NATS_USERNAME=alice \
NATS_PASSWORD=s3cr3t \
NATS_BAD_PASSWORD=wrong-pass \
./vendor/bin/phpunit --testsuite integration --filter testUserPasswordAuthSuccessAndFailure

# TLS override with strict verification.
RUN_INTEGRATION=1 \
NATS_TLS_URL=tls://tls.example.net:4222 \
NATS_TLS_CA_FILE=/path/to/ca.pem \
NATS_TLS_CERT_FILE=/path/to/client-cert.pem \
NATS_TLS_KEY_FILE=/path/to/client-key.pem \
./vendor/bin/phpunit --testsuite integration --filter 'testTlsHandshakeFirstConnection|testTlsConnectionFailsWithoutClientCertificate|testTlsConnectionFailsWithWrongCa|testTlsConnectionFailsWithPeerNameMismatch'

# JWT auth override.
RUN_INTEGRATION=1 \
NATS_JWT_URL=nats://jwt.example.net:4222 \
NATS_JWT="$(cat /path/to/user.jwt)" \
NATS_JWT_NKEY_SEED="$(cat /path/to/user.seed)" \
./vendor/bin/phpunit --testsuite integration --filter testJwtNonceAuthenticationFlow

# Standalone NKey auth override.
RUN_INTEGRATION=1 \
NATS_NKEY_URL=nats://nkey.example.net:4222 \
NATS_NKEY_SEED="$(cat /path/to/user.seed)" \
./vendor/bin/phpunit --testsuite integration --filter testStandaloneNkeyAuthenticationFlow
```

Focused auth/TLS integration run:

```bash
RUN_INTEGRATION=1 ./vendor/bin/phpunit --testsuite integration --filter 'testTlsHandshakeFirstConnection|testTlsConnectionFailsWithoutClientCertificate|testTlsConnectionFailsWithWrongCa|testTlsConnectionFailsWithPeerNameMismatch|testTokenAuthSuccessAndFailure|testUserPasswordAuthSuccessAndFailure|testJwtNonceAuthenticationFlow|testStandaloneNkeyAuthenticationFlow'
```

To do a quick local flake check against the compose-backed environment, run:

```bash
composer test:integration:repeat
```

CI has no soak job: repeat the integration suite locally with `composer test:integration:repeat`.

## Contributing and contributors

Contributions should keep changes focused and paired with the narrowest useful verification.

- Add or update tests when behavior changes.
- Prefer `composer test:unit` for small local changes and `composer test:e2e` for auth, transport, protocol, JetStream, or integration-fixture changes.
- Do not hand-edit generated JWT fixture files under `build/nats/jwt/`; regenerate them with `composer fixture:jwt`.
- Run `composer stan` for code changes and `composer fix` when style adjustments are needed.
- Review `AGENTS.md` for repository structure, standards, and continuation guidance before larger changes.

Many thanks for all the contributions:
* [@amirdzhanyane-bit](https://www.github.com/amirdzhanyane-bit) [Protocol messages fragmentation issue](https://github.com/ideaconnect/php-nats-jetstream-client/issues/2)

## Current Test Baseline

- Unit tests cover protocol encoding/parsing, handshake/state transitions, subscriptions, backpressure policies, request/reply flows, reconnect/server-rotation behavior, and exponential backoff.
- Unit tests also cover JetStream account info, stream and consumer CRUD, publish acknowledgments, API error mapping, fetch batch, ordered consumers, consumer pause/resume, KV bucket options, ObjectStore chunking and digest verification.
- Unit tests cover microservices framework including PING/INFO/STATS/SCHEMA discovery and grouped endpoint hierarchy.
- Integration tests cover live connect/disconnect, publish-subscribe roundtrip, request-reply, connection rotation fallback, JetStream stream/consumer lifecycle with publish-ack flow, KV operations, ObjectStore operations, and service discovery.
- Integration tests also cover local token auth, username/password auth, TLS handshake-first auth including strict peer-validation, hostname mismatch, and missing-client-cert failures, resolver-backed JWT auth, and standalone NKey auth.
- Static analysis runs with PHPStan level 8.
- Combined unit + integration line coverage is ~99.4%, enforced at a 97% floor in CI (the build fails below it).
- Mutation testing (Infection) scores ~94% Covered MSI, enforced at a 90% floor in CI on `main` after each merge and nightly; about 9% of the mutants are skipped as over the time budget and left out of the score, with a limit of 15%; a pull request's changed lines are checked locally before the push (`INFECTION_DIFF_BASE=origin/main composer infection`).
- The suite is catalogued file by file, one line per test, in [TESTS.md](TESTS.md).

## License

This project is licensed under the **BSD 3-Clause License** - see the [LICENSE](LICENSE) file for the full text. Copyright © IDCT - Bartosz Pachołek.
