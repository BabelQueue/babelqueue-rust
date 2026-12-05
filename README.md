# BabelQueue for Rust

[![CI](https://github.com/BabelQueue/babelqueue-rust/actions/workflows/ci.yml/badge.svg)](https://github.com/BabelQueue/babelqueue-rust/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)
[![BabelQueue conformance](https://img.shields.io/badge/BabelQueue-conformance%20matrix-10B981.svg)](https://babelqueue.com/compatibility/)

> **Polyglot Queues, Simplified.** Read and write the canonical BabelQueue message
> envelope from Rust, so your Rust services exchange messages with Laravel, Symfony,
> Python, Go, Java, .NET and Node over one strict JSON format, on the broker you already run.

The full standard is documented at **[babelqueue.com](https://babelqueue.com)**.

## Install

```bash
cargo add babelqueue babelqueue-redis serde_json
cargo add tokio --features macros,rt-multi-thread
```

`babelqueue` is the runtime-free core (envelope codec, `App`, in-memory transport);
`babelqueue-redis` adds the Redis transport and needs `tokio`. Use `babelqueue` alone to read and
write envelopes, or to plug in your own `Transport`.

## Quick start

```rust
use babelqueue::{App, HandlerError};
use babelqueue_redis::RedisTransport;
use serde_json::{Value, json};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let transport = RedisTransport::connect("redis://localhost:6379/0").await?;
    let mut app = App::new(transport).queue("orders");

    // Identity is the URN, never a class name: a Laravel, Python or Go producer sends the same one.
    app.handle("urn:babel:orders:created", |env, _delivery| async move {
        let data: Value = env.data().map_err(|e| HandlerError::msg(e.to_string()))?;
        println!("order {} (produced by {})", data["order_id"], env.meta().lang());
        Ok(())
    });

    app.publish("urn:babel:orders:created", &json!({ "order_id": 1042 })).await?;
    app.drain("orders", 0).await?; // or `app.run(shutdown)` for a long-running worker
    Ok(())
}
```

The Redis transport defaults to the Laravel-compatible zset layout (`queues:<name>`), so a Laravel
`babelqueue-redis` connection and the other SDKs' Redis transports share the queue; the legacy
reliable-queue layout is `Options::layout(Layout::Legacy)`. The `redis-orders` example in
[babelqueue-examples](https://github.com/BabelQueue/babelqueue-examples) runs a PHP (Laravel
layout) producer against a Rust consumer.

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
