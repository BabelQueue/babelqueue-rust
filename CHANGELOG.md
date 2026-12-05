# Changelog

All notable changes to `babelqueue-rust` are documented here.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).
The envelope wire format is versioned separately by `meta.schema_version`
(currently **1**), see the contract at [babelqueue.com](https://babelqueue.com).

## [Unreleased]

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

[Unreleased]: https://github.com/BabelQueue/babelqueue-rust/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/BabelQueue/babelqueue-rust/releases/tag/v0.1.0
