# BabelQueue for Rust

[![CI](https://github.com/BabelQueue/babelqueue-rust/actions/workflows/ci.yml/badge.svg)](https://github.com/BabelQueue/babelqueue-rust/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)
[![BabelQueue conformance](https://img.shields.io/badge/BabelQueue-conformance%20matrix-10B981.svg)](https://babelqueue.com/compatibility/)

> **Polyglot Queues, Simplified.** Read and write the canonical BabelQueue message
> envelope from Rust, so your Rust services exchange messages with Laravel, Symfony,
> Python, Go, Java, .NET and Node over one strict JSON format, on the broker you already run.

The full standard is documented at **[babelqueue.com](https://babelqueue.com)**.

> **Status: work in progress, not yet published.** This repository currently holds the
> workspace skeleton, CI and the vendored conformance suite. The codec, the runtime and the
> Redis transport land next; the first release is `0.1.0`.

## Workspace

| Crate | What |
| :--- | :--- |
| [`babelqueue`](crates/babelqueue) | Framework-agnostic core: envelope codec, contracts, dead-letter helpers. Runtime-free. |
| [`babelqueue-redis`](crates/babelqueue-redis) | Redis transport (broker-bindings section 1). Needs `tokio`. |

The core depends only on `serde`, `serde_json` and `getrandom`, and forbids `unsafe` code.
The wire envelope stays at `schema_version: 1`.

## Development

```bash
cargo fmt --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace
cargo deny check
```

The conformance suite is vendored under `testdata/conformance/`, pinned to the release in
`testdata/conformance/CONFORMANCE_VERSION`. CI verifies it against that release with
`fetch.sh --check`.

Minimum supported Rust version: the `rust-version` in [`Cargo.toml`](Cargo.toml) (edition 2024).
A bump of it is a MINOR release.

## License

MIT, see [LICENSE](LICENSE).
