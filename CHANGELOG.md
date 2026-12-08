# Changelog

All notable changes to `babelqueue-rust` are documented here.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).
The envelope wire format is versioned separately by `meta.schema_version`
(currently **1**), see the contract at [babelqueue.com](https://babelqueue.com).

## [Unreleased]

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
