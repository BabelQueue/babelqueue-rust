# BabelQueue for Rust

[![CI](https://github.com/BabelQueue/babelqueue-rust/actions/workflows/ci.yml/badge.svg)](https://github.com/BabelQueue/babelqueue-rust/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)
[![BabelQueue conformance](https://img.shields.io/badge/BabelQueue-conformance%20matrix-10B981.svg)](https://babelqueue.com/compatibility/)

BabelQueue is an open-source, broker-agnostic message standard and SDK family that lets PHP (Laravel, Symfony), Python, Go, Node.js, Java and .NET services, plus Rust in a 0.x preview, exchange queue jobs over one strict, versioned JSON envelope on brokers you already run, such as Redis, RabbitMQ or Kafka, with no PHP `serialize()` on the wire. Documentation: [babelqueue.com](https://babelqueue.com).

> **Polyglot Queues, Simplified.** Read and write the canonical BabelQueue message
> envelope from Rust, so your Rust services exchange messages with Laravel, Symfony,
> Python, Go, Java, .NET and Node over one strict JSON format, on the broker you already run.

The full standard is documented at **[babelqueue.com](https://babelqueue.com)**.

## Install

```bash
cargo add babelqueue babelqueue-redis serde_json   # or babelqueue-rabbitmq, or babelqueue-kafka
cargo add tokio --features macros,rt-multi-thread
```

`babelqueue` is the runtime-free core (envelope codec, `App`, in-memory transport);
`babelqueue-redis`, `babelqueue-rabbitmq` and `babelqueue-kafka` add the Redis, RabbitMQ and Kafka
transports and need `tokio`. Use `babelqueue` alone to read and write envelopes, or to plug in your own `Transport`.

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

The RabbitMQ transport (AMQP 0-9-1, pure-Rust `lapin`) swaps in the same way. It connects lazily,
declares durable queues, projects the contract properties and headers on every publish and
retries by republishing with `attempts + 1`; delays need an `x-delayed-message` exchange.

```rust
use babelqueue::App;
use babelqueue_rabbitmq::RabbitMqTransport;

let transport = RabbitMqTransport::new("amqp://guest:guest@localhost:5672/%2f");
let mut app = App::new(transport).queue("orders").with_header_publisher().with_releaser();
```

## Kafka

`babelqueue-kafka` is the Apache Kafka transport (broker-bindings section 6). It is built on
[`rdkafka`](https://crates.io/crates/rdkafka), the Rust binding of librdkafka, so it carries a C
dependency that the other crates do not have (a deliberate, crate-scoped relaxation of the
zero-heavy-dependencies rule, ADR-0046): an application that does not depend on this crate keeps a
C-free build. The public API names no `rdkafka` type.

```rust
use babelqueue::App;
use babelqueue_kafka::{DEFAULT_RETRY_TIERS, KafkaTransport, Options};

let options = Options::new("localhost:9092")
    .group_id("orders-workers")
    .retry_tiers(DEFAULT_RETRY_TIERS); // opt-in; leave it out for in-place retry
let transport = KafkaTransport::new(options);
let app = App::new(transport.clone())
    .queue("orders")
    .dead_letter(true)
    .with_header_publisher()
    .with_releaser()
    .with_dead_letter_settler();

// With retry tiers, run a re-inject consumer (in this process or another one), or retried and
// delayed messages never return to their work topic:
let reinjector = transport.reinjector(&["orders"])?;
// tokio::spawn(async move { reinjector.run(shutdown).await });
```

* **Produce:** the value is the envelope bytes untouched; the record timestamp is `meta.created_at`;
  the `bq-job`, `bq-trace-id`, `bq-message-id`, `bq-schema-version`, `bq-source-lang` and
  `bq-attempts` headers are UTF-8 strings. Writes wait for the broker (`acks=all`, idempotent).
* **Consume:** a consumer-group member with `enable.auto.commit=false`; the offset is committed after
  the handler returned (at-least-once, so handlers must be idempotent). `bq-attempts` is the
  authoritative attempt count; a record whose `bq-schema-version` is not `1` is dead-lettered
  unread.
* **Retry and delay:** with retry tiers a failed message is republished to `<topic>.retry.<n>` with
  `attempts + 1` and the `Reinjector` carries it back after the tier. Without tiers a handler
  failure is retried in place (the offset is not committed and the same record is handed out again,
  counted per offset in this process) until the attempt cap, then it goes to `<topic>.dlq` or is
  dropped with a logged warning. A delay (`release`, `publish_delayed`) without tiers is an error,
  never a silent fallback.
* **Topics** are declared by `KafkaTransport::declare_topics`, not on the hot path.
* Extra librdkafka settings (TLS, SASL, ...) go through `Options::set("security.protocol", "SSL")`.
  Credentials are never printed. TLS, SASL and SCRAM are librdkafka's own; the test suite runs
  against a plaintext broker, so they are **not exercised in CI**.

This release uses `rdkafka` 0.40.0 with librdkafka 2.16.0. A new `rdkafka` minor is a MINOR of
`babelqueue-kafka` and is named in the CHANGELOG, because an application that enables extra
`rdkafka` features (below) must move its own `rdkafka` dependency with it.

### Building

librdkafka is compiled from the sources bundled in `rdkafka-sys` and linked statically; nothing is
searched on the system. Building needs a **C and a C++ compiler** (librdkafka's configure script
requires both) and **GNU make**, and nothing else.

| Feature of `babelqueue-kafka` | What it does |
| :--- | :--- |
| *(none)* | The default: static librdkafka built with its own configure script; gzip, snappy, lz4 and zstd records can be read. |
| `cmake-build` | Build librdkafka with CMake instead (needs CMake). **The way on Windows**; Windows is not tested in CI. |
| `ssl` | TLS (`SSL`, `SASL_SSL`) and SCRAM through the system OpenSSL. |
| `ssl-vendored` | The same through an OpenSSL built from source (needs perl). |

The other `rdkafka` features are not re-exported; enable them by adding the same minor of `rdkafka`
to your own `Cargo.toml` (Cargo unifies the features):

```toml
[dependencies]
babelqueue-kafka = "0.1"
# Link the system librdkafka (>= 2.16.0, found with pkg-config) instead of the bundled one:
rdkafka = { version = "0.40", features = ["dynamic-linking"] }
# or, for Kerberos: features = ["gssapi"]
```

`dynamic-linking` is also the way to pick up a librdkafka security fix before `rdkafka-sys` ships
it: librdkafka advisories are not in RustSec and `cargo deny` cannot see C code, so follow the
[librdkafka releases](https://github.com/confluentinc/librdkafka/releases).

A librdkafka crash takes the process down (a Rust panic handler cannot catch it), as in the other
SDKs that use librdkafka (PHP, Python, .NET): run workers under a supervisor.

### Licenses

The crate and `rdkafka` are MIT. A binary that links librdkafka statically also carries librdkafka
(BSD-2-Clause) and the third-party code it bundles (BSD-3-Clause, MIT, zlib, ISC, Apache-2.0,
public domain; see librdkafka's
[`LICENSES.txt`](https://github.com/confluentinc/librdkafka/blob/master/LICENSES.txt)): their
notices are the distributor's to carry. `cargo deny` sees only the Rust graph.

## Workspace

| Crate | What |
| :--- | :--- |
| [`babelqueue`](crates/babelqueue) | Framework-agnostic core: envelope codec, contracts, dead-letter helpers. Runtime-free. |
| [`babelqueue-redis`](crates/babelqueue-redis) | Redis transport (broker-bindings section 1). Needs `tokio`. |
| [`babelqueue-rabbitmq`](crates/babelqueue-rabbitmq) | RabbitMQ transport (broker-bindings section 2, AMQP 0-9-1). Needs `tokio`. |
| [`babelqueue-kafka`](crates/babelqueue-kafka) | Apache Kafka transport (broker-bindings section 6), on `rdkafka` (librdkafka, a C dependency, ADR-0046). Needs `tokio`. |

The core depends only on `serde`, `serde_json` and `getrandom`, and forbids `unsafe` code; so do the
transport crates (the C code of `babelqueue-kafka` is librdkafka's).
The wire envelope stays at `schema_version: 1`.

## Development

```bash
cargo fmt --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace
cargo deny check
```

The live tests and conformance runners of the transport crates need a broker: set `REDIS_URL`,
`RABBITMQ_URL` and `KAFKA_BROKERS` (`host:port`) to your own instances (`BQ_REQUIRE_REDIS` /
`BQ_REQUIRE_RABBITMQ` / `BQ_REQUIRE_KAFKA` turn a missing broker from a skip into a failure, as CI
does). None of them has a default, so a bare `cargo test` never touches a broker you did not name.
Building `babelqueue-kafka` needs C and C++ compilers and GNU make (see Kafka above).

The conformance suite is vendored under `testdata/conformance/`, pinned to the release in
`testdata/conformance/CONFORMANCE_VERSION`. CI verifies it against that release with
`fetch.sh --check`.

Minimum supported Rust version: the `rust-version` in [`Cargo.toml`](Cargo.toml) (edition 2024).
A bump of it is a MINOR release.

## License

MIT, see [LICENSE](LICENSE).
