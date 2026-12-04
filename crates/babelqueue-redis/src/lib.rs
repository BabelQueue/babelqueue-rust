//! BabelQueue Redis transport (broker-bindings section 1) for Rust.
//!
//! [`RedisTransport`] implements the core's [`Transport`](babelqueue::Transport) over Redis, with
//! both layouts of section 1.1:
//!
//! * [`Layout::Zset`] (the default): Laravel's `queues:<name>` layout with `:delayed`, `:reserved`
//!   and `:notify`, Laravel's pop script, delayed publishing and in-place release. A queue in this
//!   layout is shared with Laravel workers and with the other SDKs' zset transports.
//! * [`Layout::Legacy`]: the reliable-queue layout (`<name>`, `<name>:processing`,
//!   `<name>:processing:deadlines`) with the token-gated settle and the sweep of section 1.7.
//!
//! ```no_run
//! # async fn demo() -> Result<(), Box<dyn std::error::Error>> {
//! use babelqueue::App;
//! use babelqueue_redis::RedisTransport;
//!
//! let transport = RedisTransport::connect("redis://localhost:6379/0").await?;
//! let app = App::new(transport).queue("orders").with_releaser().with_dead_letter_settler();
//! # let _ = app;
//! # Ok(())
//! # }
//! ```
//!
//! `retry_after` defaults to 90 s (see [`Options::retry_after`]): keep the handler timeout shorter,
//! or a message that is still being processed is recovered and processed twice. Redis Cluster needs
//! a hash tag in the queue name (`{orders}`), chosen by the caller (section 1.5).
//!
//! Enable the `tls-rustls` feature for `rediss://` URLs.

#![forbid(unsafe_code)]

mod error;
mod frame;
mod keys;
mod options;
mod scripts;
mod transport;

pub use error::UsageError;
pub use keys::{
    DEFAULT_KEY_PREFIX, DEFAULT_RETRY_AFTER, Keys, LegacyKeys, delay_score, legacy_keys, zset_keys,
};
pub use options::{Layout, Options};
pub use transport::RedisTransport;

/// The Redis client types that appear in this crate's API, re-exported so a caller need not depend
/// on a matching `redis` version to name them.
pub use redis::{Client, RedisError};
