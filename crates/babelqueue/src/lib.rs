//! BabelQueue core for Rust: the language-agnostic queue message envelope.
//!
//! The wire envelope (`{job, trace_id, data, meta, attempts}`) is frozen at `schema_version: 1`
//! (ADR-0041). This crate holds the codec; the runtime lands in a later phase of the Rust SDK plan.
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
//! # Known encoding difference
//!
//! `serde_json` does not escape U+2028 and U+2029, while the PHP and Go encoders do. Both forms are
//! the same JSON value; the conformance suite compares structure, not bytes.

#![forbid(unsafe_code)]

mod codec;
mod envelope;
mod error;
mod uuid;

pub use codec::decode::{Decoded, decode};
pub use codec::encode::{MakeOptions, make};
pub use envelope::{DeadLetter, Envelope, Meta};
pub use error::{DecodeError, EncodeError};

/// The wire-envelope `meta.schema_version` this SDK reads and writes.
pub const SCHEMA_VERSION: u32 = 1;

/// The `meta.lang` tag this SDK stamps on the messages it produces.
pub const SOURCE_LANG: &str = "rust";
