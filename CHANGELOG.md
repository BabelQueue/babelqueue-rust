# Changelog

All notable changes to `babelqueue-rust` are documented here.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).
The envelope wire format is versioned separately by `meta.schema_version`
(currently **1**), see the contract at [babelqueue.com](https://babelqueue.com).

## [Unreleased]

## [0.3.1] - 2026-12-29

`babelqueue` and `babelqueue-redis` 0.3.1 (tags `v0.3.1` and `redis/v0.3.1`). PATCH. No source, public API or wire
change; the envelope stays at `schema_version: 1`.

### Changed

- Metadata only: the crate descriptions, keywords and the README introduction use the canonical
  BabelQueue wording.

## [0.1.1] - 2026-12-29 (babelqueue-rabbitmq, babelqueue-kafka)

`babelqueue-rabbitmq` and `babelqueue-kafka` 0.1.1 (tags `rabbitmq/v0.1.1` and `kafka/v0.1.1`).
PATCH. No source, public API or wire change; the envelope stays at `schema_version: 1`.

### Changed

- Metadata only: the crate descriptions, keywords and the README introduction use the canonical
  BabelQueue wording.

## [kafka 0.1.0] - 2026-12-09

`babelqueue-kafka` 0.1.0 makes its first release, with the tag `kafka/v0.1.0`. The workspace
version (the core, `babelqueue-redis`) is unchanged; the wire envelope stays `schema_version: 1`.

### Added

- `babelqueue-kafka` 0.1.0 (broker-bindings section 6, ADR-0046), on `rdkafka` 0.40.0 (librdkafka
  2.16.0, built from the bundled sources and linked statically). This is the one crate with a C
  dependency; it is opt-in, and the core and the other crates stay C-free. `KafkaTransport`:
  the `bq-` record headers and `CreateTime` = `meta.created_at` on every publish, out-of-band
  headers through `HeaderPublisher`, a consumer-group consumer with `enable.auto.commit=false`
  (process-then-commit), `bq-attempts` as the authoritative attempt count, the `bq-schema-version`
  gate (section 6.7), `Releaser` as the retry-tier republish (`<topic>.retry.<n>`,
  `n = min(attempts, N - 1) + 1`) and, without tiers, the bounded in-place retry with a per-offset
  delivery count (ADR-0044 decision 3), `DeadLetterSettler` writing `<topic>.dlq` with the key of
  the consumed record and then committing, `publish_delayed` (smallest covering tier, never a
  clamp), `declare_topics` and the `Reinjector` (re-inject consumer: pause and resume, wait out the
  tier, write value and key byte for byte, commit after the write). Options: topic prefix, group,
  client id, retry tiers (`DEFAULT_RETRY_TIERS`), produce timeout, any librdkafka setting through
  `Options::set`. Features: `cmake-build`, `ssl`, `ssl-vendored` (off by default).
- The Kafka conformance runner (`crates/babelqueue-kafka/tests/conformance.rs`): the `kafka`,
  `backoff` and `kafka_poison` sections, each case offline on the records the transport builds and
  live on what a broker really carries, plus live tests against a real broker.
- CI: a Kafka broker started on a free host port in the `brokers` job, an MSRV leg for
  `babelqueue-kafka`, the Kafka sections merged into `results.json`. Release: the `kafka/v*` tag.

### Notes

- Building `babelqueue-kafka` needs C and C++ compilers and GNU make; `cmake-build` needs CMake and
  is the way on Windows (not tested in CI). MSRV 1.85 (the workspace floor), measured; `rdkafka`
  declares 1.74 and its README 1.89.
- The `kafka_poison` rows `meta.created_at negative`, `meta.created_at negative zero` and
  `attempts negative zero` are reported as `skip` with the reason: the manifest says `no_identity`,
  the core decoder rejects a negative integer member and says `poison` (the same bodies are `poison`
  in `identity_verdict`, which passes). The fate on Kafka is the same (DLQ, `reason: poison`) and the
  live half checks it.
- The core conformance runner classifies the `kafka`, `backoff` and `kafka_poison` sections as run
  by `babelqueue-kafka`.

## [0.3.0] - 2026-12-09

The conformance suite moves to 1.14.0 (the notify token a poison pop consumes, and the counted,
delayed retry of the Redis legacy layout) and the RabbitMQ transport lands as a crate of its own.
The wire envelope stays `schema_version: 1`. `babelqueue` and `babelqueue-redis` are released at
0.3.0 (no change to their public API); `babelqueue-rabbitmq` makes its first release, 0.1.0, with
the tag `rabbitmq/v0.1.0`. The conformance suite is pinned to 1.14.0; its release is cut after this
change lands, so `fetch.sh --check` reports 404 until then.

### Added

- `babelqueue-rabbitmq` 0.1.0 (broker-bindings section 2, AMQP 0-9-1, on the pure-Rust `lapin`
  client, no C dependency): `RabbitMqTransport` with durable queues and an optional named exchange
  (`direct` / `topic` / `fanout` / `x-delayed-message`) bound with routing key = queue name; the
  contract properties (`type`, `correlation_id`, `message_id`, `timestamp`, `app_id`,
  `content_type`, `content_encoding`, persistent delivery) and native-typed headers
  (`x-schema-version`, `x-source-lang`, `x-attempts`) on every publish; out-of-band headers through
  `HeaderPublisher` (a contract header wins a collision); `basic.get` with manual ack and a polling
  wait; `Releaser` as republish-with-`attempts + 1`-then-ack, with `x-delay` through a delayed
  exchange (`publish_delayed` without one is an error, a release without one is immediate); a lazy,
  self-healing connection; `Delivery::delivery_count` from `x-attempts`. Opt-in `tls-rustls` feature
  for `amqps://`. The DLQ-off terminal drop (ADR-0044) and poison (ADR-0035, ADR-0045) are the
  core `App`'s, unchanged.
- The RabbitMQ conformance runner (`crates/babelqueue-rabbitmq/tests/conformance.rs`): the
  `rabbitmq` section, once offline on the properties the transport builds and once live on the
  message a broker really delivers, plus live tests against a real broker.
- The Redis conformance runner executes the `retry` op and the `processing_json` / `ready_json` /
  `raw_json` expectations of `redis_layout.legacy_retry_delay`. The two rows with a positive
  `release_delay` are reported as `skip` citing ADR-0044: this SDK has no explicit failure-delay
  option.
- CI: a RabbitMQ service container beside Redis (job `brokers`, renamed from `redis`), an MSRV leg
  for `babelqueue-rabbitmq`, the `rabbitmq` section merged into `results.json`. Release: the
  `rabbitmq/v*` tag.

### Changed

- **Behaviour change (core):** with dead-lettering off, a body that does not decode (poison) and that
  the transport cannot release (no `Releaser`, or `ReleaseError::Unsupported`, as RabbitMQ answers
  for a body it cannot re-encode with a counter) is dropped at once with `reason=dead_letter_disabled`
  (error-handling section 6.1, broker-bindings section 2.5), not `reason=exhausted` after a single
  delivery. `exhausted` remains for a poison body released in place until `max_attempts` is reached.
  Transport-flagged poison (Redis) is unchanged: it is still dead-lettered raw.
- The Redis live tests and conformance runner no longer fall back to `redis://127.0.0.1:6379/0`
  when `REDIS_URL` is unset: without it the broker-bound cases skip (with `BQ_REQUIRE_REDIS` they
  fail), so a bare `cargo test` cannot touch an unrelated Redis on the well-known port. The RabbitMQ
  tests behave the same with `RABBITMQ_URL`.
- The vendored conformance 1.14.0 `manifest.json` carries the corrected `rabbitmq.description` (the
  Laravel driver's republish bumps only the `x-attempts` header, not the body's `attempts`).
- The core conformance runner classifies the `rabbitmq` section as run by
  `crates/babelqueue-rabbitmq/tests/conformance.rs` (it was a skip).
- Conformance pin 1.13.0 -> 1.14.0. The Redis `pcall_poison` cases now expect `notify: 0`; the
  zset reserve script already consumed the token, so no transport change was needed.
- `deny.toml` allows `CDLA-Permissive-2.0` (`webpki-root-certs`, reached through the opt-in
  `tls-rustls` feature of `babelqueue-rabbitmq`).
- `Cargo.lock`: `serde` / `serde_core` / `serde_derive` 1.0.229 -> 1.0.230 (1.0.229 is yanked),
  `serde_json` 1.0.154 -> 1.0.157 (RUSTSEC-2026-0649, -0650, -0659) and `time` 0.3.45 -> 0.3.55
  (RUSTSEC-2026-0009, reached only through the `tls-rustls` feature) so that `cargo deny check`
  passes. No `Cargo.toml` requirement changed.

## [0.2.0] - 2026-12-05

DLQ-off terminal drop (ADR-0044, ACTION_PLAN X-29) and the lone-surrogate conformance rows
(ADR-0045, X-30). The wire envelope stays `schema_version: 1`. The conformance suite is pinned to
1.13.0; its release is cut after this change lands, so `fetch.sh --check` reports 404 until then.

### Added

- `App::on_terminal_drop` with `TerminalDropEvent` and `TerminalDropReason`: the warning every
  terminal drop writes (`reason` = `exhausted` | `unknown_urn` | `dead_letter_disabled`, `meta_id`,
  `trace_id`, `queue`, and `attempts` when counted). The event renders as one
  `terminal drop: reason=... meta_id=... trace_id=... queue=... [attempts=...]` line. Without a hook
  the line goes to standard error, so a drop is never silent.
- `App::process`: runs one reserved `Delivery` through the consumer path, for callers that own the
  polling.
- The Redis conformance runner executes the `terminal` op and `expect.logged` of
  `redis_layout.dlq_disabled` / `legacy_dlq_disabled` (both layouts, live Redis).

### Changed

- With dead-lettering off an exhausted handler failure, an unknown URN under `fail` that used up its
  attempts, and a poison body that used up its attempts are acknowledged **and logged** (they were
  dropped silently).
- **Behaviour change:** `UnknownUrnStrategy::DeadLetter` with dead-lettering off no longer writes to
  `<queue>.dlq`; it drops the message with a `dead_letter_disabled` warning. The same holds for a
  poison body under that strategy and for a version-gated delivery under any strategy except
  `Delete`. Turn dead-lettering on (`App::dead_letter(true)`) to keep those messages.
  `UnknownUrnStrategy::Delete` stays a silent, deliberate drop; a delivery a transport flagged as poison
  (Redis) is still dead-lettered.
- `Releaser::release_for_retry` (provided method, defaults to `release`): the runtime calls it for a
  retry under the attempt cap (a handler failure, an unknown URN under `fail`, a poison body on its
  bounded path) with the backoff delay, zero when none is configured; `UnknownUrnStrategy::Release`
  keeps calling `release`. Existing `Releaser` implementations compile unchanged.
- `babelqueue-redis`, legacy layout: a retry under the attempt cap is no longer ready again at once. The
  reservation is re-armed in `:processing` under the re-encoded body (`attempts + 1`) with a deadline
  of `floor(now) + ceil(delay)`, where `delay` is the backoff (`App::backoff`) or, without one, the
  `retry_after` lease; the sweep that runs before every reserve returns it afterwards. With
  `retry_after` disabled and no backoff it returns to the ready list at once, counted. An explicit
  `release` with a zero delay stays immediate (the `legacy_release_gate` conformance cases); with a
  non-zero delay it defers the same way. The zset layout already delayed through `:delayed`.
- A lone surrogate escape inside the value of an unknown top-level member or of an unknown `meta`
  member (any depth) makes the body poison (ADR-0045, I-JSON); before, those values were kept
  unchecked. Only surrogates are checked there: the raw text and every other value stay as they were.
- Conformance 1.13.0 is vendored (`identity_verdict` 127 rows, `pulsar_exhaustion`, `version_gate_*`,
  the new Redis blocks). CI and release pin it.

## [0.1.0] - 2026-12-05

First release: the `babelqueue` core and the `babelqueue-redis` transport. The wire envelope is
`schema_version: 1`; the conformance suite is pinned to 1.12.0 (`results.json` is attached to the
GitHub release), including the `redis_layout.dlq_key` and `legacy_dlq_key` blocks (ADR-0043), asserted by the Redis runner.
The date is set when the tag is pushed.

### Added

#### `babelqueue` (core)

- Envelope codec: `make`, `decode`, `Envelope::encode`. `data` and unknown keys are kept as raw
  text and re-emitted byte for byte (only `attempts` changes); strict `data` serializer that rejects
  forbidden keys and non-finite numbers; the inbound `urn` alias; failures are values
  (`DecodeError`, `EncodeError`).
- Runtime: `App` publishes and consumes by URN over an async `Transport` (native `async fn` in
  traits, no executor), with the unknown-URN strategies, the `schema_version` gate, poison routing,
  retry with backoff and jitter, the dead-letter `dead_letter` block (same shape as the Go and
  Python SDKs) and containment of handler panics. Optional transport capabilities are separate
  traits (`HeaderPublisher`, `Releaser`, `DeadLetterSettler`).
- `InMemoryTransport` for tests and broker-free runs; idempotency wrapper (ADR-0022); payload
  schema subset (ADR-0024); conformance `results.json` writer (ADR-0032).
- Only `serde`, `serde_json` and `getrandom` are linked; `unsafe` code is forbidden.

#### `babelqueue-redis`

- Redis transport (broker-bindings section 1) with both layouts: Laravel-compatible zset
  (`queues:<name>`, `:delayed`, `:reserved`, `:notify`; the default) and the legacy reliable queue.
- Laravel's pop script, delayed publishing, in-place release, `retry_after` recovery, a blocking
  connection pool, invalid UTF-8 bodies routed to poison. Optional `tls-rustls` feature.

#### Project

- CI: fmt, clippy, docs, tests on stable and each crate's MSRV, `cargo deny`, vendored conformance
  check (`fetch.sh --check`), live Redis tests with `BQ_REQUIRE_REDIS`.
- Release workflow: a `v*` tag publishes `babelqueue`, a `redis/v*` tag publishes
  `babelqueue-redis`, through crates.io trusted publishing.

### Notes

- MSRV: `babelqueue` 1.85, `babelqueue-redis` 1.88 (set by the `redis` crate). Raising an MSRV is a
  MINOR release.

[Unreleased]: https://github.com/BabelQueue/babelqueue-rust/compare/v0.2.0...HEAD
[0.2.0]: https://github.com/BabelQueue/babelqueue-rust/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/BabelQueue/babelqueue-rust/releases/tag/v0.1.0
