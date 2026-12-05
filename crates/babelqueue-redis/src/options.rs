//! Configuration of a [`RedisTransport`](crate::RedisTransport).

use std::fmt;
use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::keys::{DEFAULT_KEY_PREFIX, DEFAULT_RETRY_AFTER};

/// Which of the two Redis layouts of broker-bindings section 1.1 a transport speaks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub enum Layout {
    /// Laravel's layout, canonical and the default here: `queues:<name>` plus `:delayed`,
    /// `:reserved` and `:notify`. A queue in this layout is shared with Laravel workers and the
    /// other SDKs' zset transports, and supports delayed messages and in-place release.
    #[default]
    Zset,
    /// The legacy reliable-queue layout: `<name>`, `<name>:processing` and
    /// `<name>:processing:deadlines`. It has no delayed set.
    Legacy,
}

/// The clock of a transport: fractional epoch seconds.
pub(crate) type Clock = Arc<dyn Fn() -> f64 + Send + Sync>;

/// Settings of a [`RedisTransport`](crate::RedisTransport). Build one with [`Options::new`] and the
/// builder methods; every setting has the default of the contract.
#[derive(Clone)]
pub struct Options {
    pub(crate) layout: Layout,
    pub(crate) key_prefix: String,
    pub(crate) retry_after: Option<Duration>,
    pub(crate) migration_batch_size: Option<NonZeroU32>,
    pub(crate) response_timeout: Duration,
    pub(crate) clock: Clock,
}

impl Options {
    /// The defaults: zset layout, key prefix `queues:`, `retry_after` 90 s, no migration batch
    /// limit, a 5 s response timeout and the system clock.
    #[must_use]
    pub fn new() -> Self {
        Self {
            layout: Layout::default(),
            key_prefix: DEFAULT_KEY_PREFIX.to_owned(),
            retry_after: Some(DEFAULT_RETRY_AFTER),
            migration_batch_size: None,
            response_timeout: Duration::from_secs(5),
            clock: Arc::new(wall_clock),
        }
    }

    /// Selects the layout (default [`Layout::Zset`]).
    #[must_use]
    pub fn layout(mut self, layout: Layout) -> Self {
        self.layout = layout;
        self
    }

    /// The key prefix of the zset layout (default `queues:`). The queue name is used as given:
    /// the SDK neither adds nor removes braces, so a Redis Cluster hash tag is the caller's choice
    /// (section 1.5).
    #[must_use]
    pub fn key_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.key_prefix = prefix.into();
        self
    }

    /// The reservation window (default 90 s). In the zset layout an expired `:reserved` member is
    /// made ready again and counts as an attempt; in the legacy layout an expired deadline member
    /// is swept back to the ready list. A [`Duration`] cannot be negative, which is how the
    /// contract's "a negative value is a configuration error" holds here.
    #[must_use]
    pub fn retry_after(mut self, window: Duration) -> Self {
        self.retry_after = Some(window);
        self
    }

    /// The `retry_after: null` setting: this consumer never recovers expired `:reserved` members
    /// (zset layout) and its legacy deadline members score `+inf`. It still sweeps other
    /// consumers' expired legacy members.
    #[must_use]
    pub fn without_retry_after(mut self) -> Self {
        self.retry_after = None;
        self
    }

    /// Bounds how many members one migrate (zset) or sweep (legacy) moves; the default is no
    /// limit (`migration_batch_size: -1`).
    #[must_use]
    pub fn migration_batch_size(mut self, limit: NonZeroU32) -> Self {
        self.migration_batch_size = Some(limit);
        self
    }

    /// How long a command may take before the connection reports a timeout (default 5 s).
    #[must_use]
    pub fn response_timeout(mut self, timeout: Duration) -> Self {
        self.response_timeout = timeout;
        self
    }

    /// Replaces the clock with `clock`, which returns fractional epoch seconds. The score of a
    /// delayed message, a reservation deadline and every migrate use it; it exists so tests can pin
    /// time, as the conformance suite does.
    #[must_use]
    pub fn clock(mut self, clock: impl Fn() -> f64 + Send + Sync + 'static) -> Self {
        self.clock = Arc::new(clock);
        self
    }
}

impl Default for Options {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for Options {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Options")
            .field("layout", &self.layout)
            .field("key_prefix", &self.key_prefix)
            .field("retry_after", &self.retry_after)
            .field("migration_batch_size", &self.migration_batch_size)
            .field("response_timeout", &self.response_timeout)
            .finish_non_exhaustive()
    }
}

fn wall_clock() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0.0, |d| d.as_secs_f64())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_defaults_are_the_zset_layout_with_a_90_second_window() {
        let options = Options::default();
        assert_eq!(options.layout, Layout::Zset);
        assert_eq!(Layout::default(), Layout::Zset);
        assert_eq!(options.key_prefix, "queues:");
        assert_eq!(options.retry_after, Some(Duration::from_secs(90)));
        assert_eq!(options.migration_batch_size, None);
    }

    #[test]
    fn retry_after_can_be_disabled_and_set_again() {
        let options = Options::new()
            .without_retry_after()
            .retry_after(Duration::from_secs(5));
        assert_eq!(options.retry_after, Some(Duration::from_secs(5)));
        assert_eq!(Options::new().without_retry_after().retry_after, None);
    }

    #[test]
    fn a_pinned_clock_is_what_now_returns() {
        let options = Options::new().clock(|| 1234.5);
        assert!((options.clock)().to_bits() == 1234.5_f64.to_bits());
    }
}
