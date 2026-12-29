# AGENTS.md

This repository is an async-first PHP NATS and JetStream client built on Amp.

Use this file as the authoritative project guide for coding agents working in this repository. If another instruction file is shorter or less specific, follow this file.

## Repository Purpose

- Library: async NATS client with JetStream, KeyValue, ObjectStore, and service-framework support.
- Runtime stack: PHP 8.2+, Amp 3.x, Amp Socket, PHPUnit 11, PHPStan 2, PHP CS Fixer.
- Test infrastructure: local Docker Compose NATS fixtures, including token, user/pass, TLS, NKey, and JWT-auth servers.

## Repository Structure

- `src/Auth/`
  Authentication helpers such as credentials parsing, nonce signing, and NKey seed handling.

- `src/Connection/`
  Connection runtime, options, reconnect logic, and connection-state enums.

- `src/Core/`
  High-level client primitives: `NatsClient`, messages, headers, inbox generation, polling queue API.

- `src/Exception/`
  Library exception hierarchy. Prefer existing exception types over introducing new ones.

- `src/JetStream/`
  JetStream context, API subject helpers, configuration builders, consumers, KeyValue, ObjectStore, and response models.

- `src/Protocol/`
  Wire codec, parser, parsed frame model, and server INFO handling.

- `src/Services/`
  Microservice framework, endpoint registration, schema validation, and service grouping.

- `src/Transport/`
  Transport abstraction and Amp socket implementation.

- `tests/Unit/`
  Fast unit tests. Update these whenever behavior or validation changes.

- `tests/Integration/`
  Live NATS integration tests. These are gated by `RUN_INTEGRATION=1` and target the Docker Compose fixtures.

- `tests/Behat/`
  Behat step definitions and support helpers for end-to-end feature coverage against the real fixture stack.

- `tests/Support/`
  Fakes and helpers shared by tests.

- `features/`
  Behat Gherkin feature files grouped by domain (`core`, `auth`, `jetstream-core`, `jetstream-data`, `services`, `resilience`).

- `scripts/`
  Repo automation: coverage checks, JWT fixture generation/checking, NATS readiness, repeated integration runs, and full end-to-end test flow.

- `build/nats/`
  NATS config fixtures for token, user/pass, TLS, NKey, and JWT services, the JetStream domain hub/leaf pair (`hub.conf`, `leaf.conf`), and the account-import pair (`accounts.conf`).

- `build/nats/jwt/`
  Generated JWT/NKey artifacts used by the JWT-auth NATS fixture.
  Do not hand-edit these files.

- `build/tls/`
  TLS fixture material used by integration tests.

- `docker-compose.yml`
  Local integration fixture stack. Services expose client ports `14222` to `14233` (`14229` is `nats-ws`'s WebSocket port; `14230` is `nats-hub`, a JetStream hub with the domain `hub`, and `14231` is `nats-leaf`, a leaf node without JetStream connected to it; `14232` is `nats-214`, a plain nats-server 2.14 for the second `composer test:e2e` integration stage, while every other server runs 2.12; `14233` is `nats-accounts`, an ORIGIN account with JetStream and a TARGET account, with none of its own, that imports it for `jetStream(apiPrefix:)`) and monitoring ports `18222` to `18233`.

## Commands Agents Should Know

### Core development commands

- Install dependencies:
  `composer install`

- Run all tests known to PHPUnit:
  `composer test`

- Run unit tests only:
  `composer test:unit`

- Run integration tests only:
  `RUN_INTEGRATION=1 composer test:integration`

- Run integration tests against the 2.14 server (`nats-214`), failing on any skipped test:
  `NATS_URL=nats://127.0.0.1:14232 RUN_INTEGRATION=1 composer test:integration:2.14`

- Run Behat feature tests:
  `composer test:bdd`

- Run a specific Behat suite:
  `BEHAT_SUITE=core composer test:bdd`

- Run repeated integration tests for flake detection:
  `composer test:integration:repeat`

- Run full end-to-end validation:
  `composer test:e2e`

- Run static analysis:
  `composer stan`

- Apply coding style fixes:
  `composer fix`

- Generate coverage summary:
  `composer coverage`

- Enforce coverage threshold:
  `composer coverage:check`

- Run mutation testing (Infection) on the lines you changed, against `origin/main`; it fails below a 90% MSI. Needs
  PHP 8.3+, a coverage driver (Xdebug or PCOV) and Infection, which is not in `require-dev`
  (`composer require --dev infection/infection:^0.35.9`; do not commit the change it makes to `composer.json`):
  `INFECTION_DIFF_BASE=origin/main composer infection`

- Run mutation testing on the whole unit-covered tree (well over an hour):
  `composer infection`

### JWT fixture commands

- Regenerate JWT fixtures intentionally:
  `composer fixture:jwt`

- Check whether committed JWT fixtures drift from generated output:
  `composer fixture:jwt:check`

## Testing Workflow

Choose the narrowest useful test first, then broaden only as needed.

### Minimum expectations by change type

- Pure doc or instruction-file changes:
  No PHP tests required.

- Small implementation change in one class:
  Run the relevant unit test file, then `composer test:unit` if behavior changed meaningfully.

- Changes in `src/Protocol/`, `src/Connection/`, `src/Auth/`, or `src/Transport/`:
  Run targeted unit tests, then `composer test:unit`.
  If auth or wire behavior changed, prefer `composer test:e2e` before finishing.

- Changes in `src/JetStream/`, `src/Services/`, or integration scripts:
  Run targeted unit tests if present, then `composer test:e2e`.

- Changes that alter a documented workflow or README example:
  Run the relevant Behat suite if one exists, then broaden to `composer test:bdd` or `composer test:e2e` when the change affects multiple flows.

- Changes to `docker-compose.yml`, `build/nats/*.conf`, JWT fixtures, or integration bootstrap:
  Run `composer fixture:jwt:check` if JWT-related, then `composer test:e2e`.

- Any change to `src/`, before you push:
  Run `INFECTION_DIFF_BASE=origin/main composer infection`. CI's `mutation` job runs only after the merge, on `main`
  (and `mutation-nightly.yml` every day), not on pull requests, so this local run is the only mutation check a pull
  request gets.

### Integration test facts

- Integration tests skip unless `RUN_INTEGRATION=1`.
- Default integration endpoints come from `tests/Integration/IntegrationTestBootstrap.php` and target local fixture ports.
- The preferred local flow is `composer test:e2e`.
- Behat feature tests reuse the same Docker Compose fixture stack and readiness flow via `composer test:bdd`.
- `scripts/run-tests-e2e.sh` performs JWT fixture validation first, then starts compose, waits for readiness, runs unit tests, runs integration tests against `nats` (2.12), runs them again against `nats-214` (2.14), and runs Behat.
- `scripts/run-tests-bdd.sh` performs the same fixture preflight and readiness flow before running Behat.
- `scripts/wait-for-nats-services.sh` polls the monitoring port of every compose server; keep its port list in step with `docker-compose.yml` when adding a server.
- `composer test:e2e` runs the integration suite twice: against `nats` (2.12) and against `nats-214` (2.14, `composer test:integration:2.14`). The second run fails when any test is skipped. A live test that needs a server newer than 2.12 skips itself on an older one, so it runs in the second stage; a test that can pass only on a server older than 2.14 has `ServerBefore214` in its name, and the second run leaves it out (`--exclude-filter ServerBefore214`). The first stage's server sends the v1 JetStream ack and flow-control subjects, the second stage's the v2 form (`js_ack_fc_v2` in its config file, `build/nats/nats-214.conf`; the default from 2.16), so both forms run live.
- `KEEP_NATS_SERVICES=1 composer test:e2e` leaves compose services running after the run.
- `SKIP_JWT_FIXTURE_CHECK=1 composer test:e2e` skips JWT fixture validation when explicitly desired.
- `SKIP_UNIT_TESTS=1 composer test:e2e` skips the unit stage. CI's E2E job sets it: its coverage step and the Unit + Static jobs already run the unit suite.
- `BEHAT_SUITE=core composer test:e2e` narrows only the Behat stage while keeping the unit/integration steps intact.
- The compose servers run without debug or trace logging (`-D`/`-V`), and their healthchecks probe every 30 s; nothing reads either. Add `"-DV"` to a service's `command` locally when you need a protocol trace.

## Development Standards

### PHP style and language usage

- Keep `declare(strict_types=1);` in PHP files.
- Match the existing style: final classes where appropriate, enums for constrained values, readonly properties for immutable state, and typed constructor promotion.
- Keep public APIs and exception behavior stable unless the task requires breaking change.
- Prefer explicit validation and clear error messages for protocol and configuration inputs.
- Preserve typed PHPDoc for arrays such as `array<string,mixed>` and `list<string>`.
- Avoid one-letter variable names unless there is a strong local reason.

### Async and Amp rules

- This codebase is Amp-oriented. Do not introduce blocking waits in async paths.
- Prefer `Amp\delay()` over `sleep()` or `usleep()` in code that can run inside the event loop.
- Be careful with cancellation and timeout handling. Keep semantics consistent across related APIs.
- When polling, avoid tight spins; yield cooperatively.

### Protocol and parsing rules

- Treat all wire input as hostile or malformed until validated.
- Check lengths, negative values, and framing boundaries before slicing strings.
- Be conservative around header serialization. Never allow CR/LF injection into wire headers.
- Avoid legacy stateful functions when simpler explicit parsing is available.

### Testing standards

- When fixing a bug, add or update a test that exercises the bug path.
- Keep test names descriptive and behavior-oriented.
- If exception wording changes intentionally, update the tests in the same change.
- Prefer Behat for end-to-end documented workflows and PHPUnit for low-level protocol edges and exhaustive negative cases.
- A unit test owns what it starts on the event loop (#183): register each client or connection with `$this->own(...)` (`tests/Support/OwnsTestResources.php`, or `ReconnectScenarios`, which uses it) right after constructing it, and call `releaseOwnedResources()` from `tearDown()`. The shutdown closes everything, joins the closes and fails the test when something is still running. Register what only the test can end through `$this->resources()`: a background operation with its own cancellation (`ownOperation()`), a fixture gate such as a held dial or a stalled write (`onRelease()`), a listener that would reconnect on Closed or an injected close failure (`onStop()`). Do not cancel every loop callback in `setUp()`/`tearDown()`: that hides what a test leaves running. A class whose tests arm heartbeat watchdogs makes the scope in `setUp()` and calls `releaseOwnedResourcesAndTheirWatchdogs()`.
- The scripted servers keep the write order a socket keeps (#192). `stallNextWriteContaining()` holds a write back before the server receives it, and every later write waits behind it. To keep an operation suspended in a write whose bytes must already have reached the server, hold the write's completion instead: `ReconnectingTransport::holdCompletionOfNextWriteContaining()`, or `tests/Support/CompletionHoldingTransport.php` around another transport. Do not stage a test on a later write overtaking an earlier one.

### Editing boundaries

- Do not edit `vendor/`.
- Do not manually edit generated JWT fixture files under `build/nats/jwt/` or `build/nats/jwt.conf`; use the fixture scripts.
- Do not hand-edit files only produced as test artifacts or generated output unless the task is explicitly about regeneration.
- Avoid broad reformatting unrelated files.

## Repository-Specific Guidance

### Auth and fixture cautions

- JWT integration depends on artifacts under `build/nats/jwt/` and `build/nats/jwt.conf`.
- `scripts/check-jwt-fixture.sh` regenerates fixtures before diffing them, so treat it as a mutating check.
- `scripts/regenerate-jwt-fixture.sh` may recreate the `nats-jwt` compose service if it is already running.

### Static analysis expectations

- PHPStan is configured at level 8 for both `src` and `tests`.
- Keep new code free of avoidable PHPStan noise.
- If a change introduces a new warning, fix it before finishing.

### Existing workflow expectations

- CI uses the same compose stack and readiness script as local integration runs.
- CI (`.github/workflows/ci.yml`) runs for every pull request and for every push to `main`; a newer commit of a pull
  request cancels the run of the older one. Its `mutation` job (the full Infection run, about 84 minutes) runs only
  for a push to `main` and for a manual `workflow_dispatch`; `mutation-nightly.yml` runs it every day.
- Scripts in `scripts/` are part of the supported workflow. Prefer reusing them over duplicating their logic in new commands.

## How Agents Should Work In This Repo

### Before editing

- Read the relevant source and nearby tests first.
- Check whether the task touches protocol parsing, auth, JetStream behavior, or integration fixtures, because those areas usually require broader validation.

### While editing

- Keep changes focused and minimal.
- Fix root causes, not only symptoms.
- Preserve naming, public API shape, and file organization unless a structural change is explicitly required.

### Before finishing

- Run the narrowest useful verification, then the broader suite required by the change type.
- Mention any tests you could not run.
- Mention any generated files or fixture scripts you had to invoke.

## Preferred Continuation Strategy For Future Agents

When continuing previous work:

1. Inspect the current diff before making more edits.
2. Read the touched source files and their closest tests.
3. Reuse existing scripts instead of inventing ad hoc commands.
4. If integration or fixture behavior is involved, prefer `composer test:e2e` over manually reproducing only part of the flow.
5. If JWT auth is involved, account for fixture validation and possible compose service recreation.

## Short Checklist

- Did you avoid editing generated fixture files by hand?
- Did you update or add tests for behavior changes?
- Did you use `delay()` instead of blocking sleeps in Amp code?
- Did you preserve strict typing and typed PHPDoc?
- Did you run the right verification command for the area you changed?
