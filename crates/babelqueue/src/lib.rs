//! BabelQueue core for Rust: the language-agnostic queue message envelope.
//!
//! The wire envelope (`{job, trace_id, data, meta, attempts}`) is frozen at `schema_version: 1`
//! (ADR-0041). This crate holds the codec and the broker-agnostic runtime.
//!
//! * [`make`] builds a new envelope from a URN and any `Serialize` value; [`Envelope::encode`]
//!   renders it as compact JSON in the canonical frame.
//! * [`decode`] reads a received body. `data` and every unknown key are kept as raw text, so a
//!   re-emit (retry, dead-letter, redrive, relay) writes them back byte for byte and only
//!   `attempts` changes.
//! * Failures are values: [`DecodeError`] (a poison body) and [`EncodeError`] (a rejected key or
//!   payload). Non-fatal findings of a decode come back as [`Decoded::warnings`].
//!
//! The codec is synchronous and needs no async runtime. Only `serde`, `serde_json` and `getrandom`
//! are linked (GR-7).
//!
//! # Runtime
//!
//! * [`App`] publishes and consumes by URN over a [`Transport`] (`publish` / `pop` / `ack`, native
//!   `async fn` in traits, no executor). It implements the unknown-URN strategies, the version gate,
//!   poison routing, retry with [`Backoff`], the DLQ `dead_letter` block ([`annotate`],
//!   [`poison_dead_letter_body`]) and contains handler panics.
//! * Optional transport capabilities are separate traits ([`HeaderPublisher`], [`Releaser`],
//!   [`DeadLetterSettler`]) switched on with `App::with_*`.
//! * [`InMemoryTransport`] backs tests and broker-free runs.
//! * [`idempotency`] (ADR-0022) and [`schema`] (ADR-0024) wrap a handler; [`results`] writes the
//!   conformance `results.json`.
//!
//! # Known encoding difference
//!
//! `serde_json` does not escape U+2028 and U+2029, while the PHP and Go encoders do. Both forms are
//! the same JSON value; the conformance suite compares structure, not bytes.

#![forbid(unsafe_code)]

mod app;
mod backoff;
mod codec;
mod dlq;
mod envelope;
mod error;
mod memory;
mod poison;
mod transport;
mod uuid;

pub mod idempotency;
pub mod results;
pub mod schema;

pub use app::{
    App, DeadLetterEvent, HandlerError, HandlerFuture, PublishError, TerminalDropEvent,
    TerminalDropReason, UNSUPPORTED_SCHEMA_ROUTE_PREFIX, UnknownUrnStrategy,
    truncate_declared_version,
};
pub use backoff::{Backoff, Jitter};
pub use codec::decode::{Decoded, decode};
pub use codec::encode::{MakeOptions, make};
pub use dlq::{FailureCause, annotate};
pub use envelope::{DeadLetter, Envelope, Meta};
pub use error::{DecodeError, EncodeError};
pub use memory::InMemoryTransport;
pub use poison::poison_dead_letter_body;
pub use schema::{Schema, SchemaError, SchemaWarning};
pub use transport::{
    DeadLetterSettler, Delivery, HeaderPublisher, ReleaseError, Releaser, Transport, TransportError,
};

/// The wire-envelope `meta.schema_version` this SDK reads and writes.
pub const SCHEMA_VERSION: u32 = 1;

/// The `meta.lang` tag this SDK stamps on the messages it produces.
pub const SOURCE_LANG: &str = "rust";
