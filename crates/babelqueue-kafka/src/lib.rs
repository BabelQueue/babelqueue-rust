//! BabelQueue Apache Kafka transport (broker-bindings section 6) for Rust.
//!
//! [`KafkaTransport`] implements the core's [`Transport`](babelqueue::Transport) over Kafka with
//! [`rdkafka`](https://crates.io/crates/rdkafka), the Rust binding of librdkafka (the same engine
//! as the Python, .NET and PHP SDKs). It carries both halves of section 6: the producer (the
//! `bq-` record headers and `CreateTime` of sections 6.2 and 6.3) and the consumer
//! (process-then-commit with `bq-attempts` as the authoritative counter, the retry tiers and
//! the [`Reinjector`] of section 6.4, the dead-letter topic and the bounded in-place retry of
//! section 6.5).
//!
//! ```no_run
//! # async fn demo() -> Result<(), Box<dyn std::error::Error>> {
//! use babelqueue::App;
//! use babelqueue_kafka::{DEFAULT_RETRY_TIERS, KafkaTransport, Options};
//!
//! let options = Options::new("localhost:9092")
//!     .group_id("orders-workers")
//!     .retry_tiers(DEFAULT_RETRY_TIERS);
//! let transport = KafkaTransport::new(options);
//! let app = App::new(transport.clone())
//!     .queue("orders")
//!     .dead_letter(true)
//!     .with_header_publisher()
//!     .with_releaser()
//!     .with_dead_letter_settler();
//! // Retry tiers need a re-inject consumer, in this process or another one.
//! let reinjector = transport.reinjector(&["orders"])?;
//! # let _ = (app, reinjector);
//! # Ok(())
//! # }
//! ```
//!
//! # Build requirements
//!
//! This crate is the one place in the Rust SDK with a C dependency (ADR-0046): librdkafka is built
//! from the sources bundled in `rdkafka-sys` and linked statically. Building needs a C and a C++
//! compiler (librdkafka's configure script requires both) and GNU make; the `cmake-build` feature
//! builds with CMake instead (and is the way on Windows). The `ssl` and `ssl-vendored` features add
//! TLS and SCRAM through OpenSSL. The README gives the recipes for the rest (system librdkafka,
//! GSSAPI).
//!
//! # Connection
//!
//! The connection is lazy (section 6.6): nothing connects before the first operation, and
//! librdkafka owns reconnection and metadata refresh. Offsets are committed by hand
//! (`enable.auto.commit` is always `false`), so a handler runs at least once.

#![forbid(unsafe_code)]

mod error;
mod options;
mod record;
mod reinject;
mod transport;

pub use error::{ClientError, UsageError};
pub use options::{DEFAULT_RETRY_TIERS, DEFAULT_RETRY_TIERS_MS, Options};
pub use record::retry_topic;
pub use reinject::Reinjector;
pub use transport::KafkaTransport;

/// Hooks for this crate's conformance runner and live tests: the pure record logic of the binding.
/// Not part of the API; it may change in any release.
#[doc(hidden)]
pub mod __conformance {
    use std::collections::HashMap;
    use std::time::Duration;

    use crate::error::UsageError;
    use crate::record;

    /// A record the transport would write.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct Record {
        /// The topic.
        pub topic: String,
        /// The key; `None` is a null key.
        pub key: Option<Vec<u8>>,
        /// The value.
        pub payload: Vec<u8>,
        /// The headers, in order.
        pub headers: Vec<(String, Vec<u8>)>,
        /// The `CreateTime` in Unix milliseconds.
        pub timestamp_ms: Option<i64>,
    }

    impl From<record::OutRecord> for Record {
        fn from(r: record::OutRecord) -> Self {
            Self {
                topic: r.topic,
                key: r.key,
                payload: r.payload.unwrap_or_default(),
                headers: r
                    .headers
                    .into_iter()
                    .map(|(k, v)| (k, v.unwrap_or_default()))
                    .collect(),
                timestamp_ms: r.timestamp_ms,
            }
        }
    }

    /// The record of a plain publish of `body` to `topic` with `extra` out-of-band headers.
    #[must_use]
    pub fn publish_record(topic: &str, body: &[u8], extra: &HashMap<String, String>) -> Record {
        record::publish_record(topic.to_owned(), body, None, extra, 1).into()
    }

    /// What a retry republish wrote.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct Retry {
        /// The record.
        pub record: Record,
        /// The 1-based tier index.
        pub tier_index: usize,
        /// The tier in milliseconds.
        pub tier_ms: u128,
        /// The `attempts` of the republished body.
        pub body_attempts: u64,
    }

    /// The record of a retry or release republish of `body`, consumed from `work_topic` with `key`.
    ///
    /// # Errors
    ///
    /// No retry tiers, or a body that is not an envelope.
    pub fn retry_record(
        work_topic: &str,
        tiers_ms: &[u64],
        body: &[u8],
        key: Option<&[u8]>,
    ) -> Result<Retry, UsageError> {
        let tiers: Vec<Duration> = tiers_ms
            .iter()
            .map(|ms| Duration::from_millis(*ms))
            .collect();
        let (record, plan) =
            record::retry_record(work_topic, &tiers, body, key, &HashMap::new(), 1)?;
        Ok(Retry {
            record: record.into(),
            tier_index: plan.tier_index,
            tier_ms: plan.tier.as_millis(),
            body_attempts: plan.body_attempts,
        })
    }

    /// The record of a delayed publish of `body` by `delay_ms` (the smallest covering tier).
    ///
    /// # Errors
    ///
    /// No retry tiers, or a delay above the largest tier.
    pub fn delayed_record(
        work_topic: &str,
        tiers_ms: &[u64],
        body: &[u8],
        delay_ms: u64,
    ) -> Result<Record, UsageError> {
        let tiers: Vec<Duration> = tiers_ms
            .iter()
            .map(|ms| Duration::from_millis(*ms))
            .collect();
        record::delayed_publish_record(work_topic, &tiers, body, Duration::from_millis(delay_ms), 1)
            .map(Into::into)
    }

    /// `body` with `attempts` reconciled to the authoritative `bq-attempts` header value.
    #[must_use]
    pub fn reconcile_attempts(body: &[u8], header_attempts: Option<u64>) -> Vec<u8> {
        record::reconcile_attempts(body, header_attempts)
    }

    /// The version the section 6.7 gate rejects, for a `bq-schema-version` header that is absent
    /// (`None`), null (`Some(None)`) or has a value (`Some(Some(..))`).
    #[must_use]
    pub fn rejected_schema_version(header: Option<Option<&[u8]>>) -> Option<String> {
        let headers: Vec<(String, Option<Vec<u8>>)> = header
            .map(|value| vec![("bq-schema-version".to_owned(), value.map(<[u8]>::to_vec))])
            .unwrap_or_default();
        record::unsupported_schema_version(&headers)
    }
}
