//! Key names and the score formula of broker-bindings section 1.

use std::time::Duration;

/// Laravel's default Redis queue key prefix.
pub const DEFAULT_KEY_PREFIX: &str = "queues:";

/// The default reservation window (Laravel's `retry_after`, 90 s): a reserved member whose deadline
/// has passed is made ready again.
pub const DEFAULT_RETRY_AFTER: Duration = Duration::from_secs(90);

/// The Redis key names of one logical queue in the zset layout (broker-bindings section 1.1).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Keys {
    /// The ready list: `RPUSH` on produce, `LPOP` inside the reserve script on consume.
    pub ready: String,
    /// The delayed set, scored by available-at in epoch seconds (section 1.6).
    pub delayed: String,
    /// The reserved set of in-flight jobs, scored by the `retry_after` deadline (section 1.7).
    pub reserved: String,
    /// The blocking-pop wake-up list (section 1.6).
    pub notify: String,
}

/// The Redis key names of one logical queue in the legacy reliable-queue layout (section 1.1).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct LegacyKeys {
    /// The ready list: produce and consume.
    pub ready: String,
    /// The processing list of in-flight bodies, moved there by the reserve script.
    pub processing: String,
    /// The sorted set of `<token>:<raw>` members scored by the recovery deadline (section 1.7).
    pub deadlines: String,
}

/// The zset-layout key names of `queue` under `prefix` (`queues:` is Laravel's default).
#[must_use]
pub fn zset_keys(prefix: &str, queue: &str) -> Keys {
    let ready = format!("{prefix}{queue}");
    Keys {
        delayed: format!("{ready}:delayed"),
        reserved: format!("{ready}:reserved"),
        notify: format!("{ready}:notify"),
        ready,
    }
}

/// The legacy-layout key names of `queue`.
#[must_use]
pub fn legacy_keys(queue: &str) -> LegacyKeys {
    LegacyKeys {
        ready: queue.to_owned(),
        processing: format!("{queue}:processing"),
        deadlines: format!("{queue}:processing:deadlines"),
    }
}

/// The one score formula of the contract (`redis_delay`): `floor(now) + ceil(delay)`, whole epoch
/// seconds. `now` is fractional epoch seconds from the client clock. The reservation deadline of a
/// reserve is the same function of `retry_after`.
#[must_use]
pub fn delay_score(now: f64, delay: Duration) -> i64 {
    let whole = delay
        .as_secs()
        .saturating_add(u64::from(delay.subsec_nanos() > 0));
    // `as` saturates on overflow and maps NaN to 0, which is the behaviour wanted for a clock.
    (now.floor() as i64).saturating_add(i64::try_from(whole).unwrap_or(i64::MAX))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zset_keys_follow_section_1_1() {
        let k = zset_keys("queues:", "emails.high");
        assert_eq!(k.ready, "queues:emails.high");
        assert_eq!(k.delayed, "queues:emails.high:delayed");
        assert_eq!(k.reserved, "queues:emails.high:reserved");
        assert_eq!(k.notify, "queues:emails.high:notify");
    }

    #[test]
    fn a_custom_prefix_is_used_verbatim() {
        assert_eq!(zset_keys("app:", "q").ready, "app:q");
    }

    #[test]
    fn legacy_keys_follow_section_1_1() {
        let k = legacy_keys("orders");
        assert_eq!(k.ready, "orders");
        assert_eq!(k.processing, "orders:processing");
        assert_eq!(k.deadlines, "orders:processing:deadlines");
    }

    #[test]
    fn the_score_is_floor_now_plus_ceil_delay() {
        let d = Duration::from_secs_f64;
        assert_eq!(delay_score(1000.7, d(1.5)), 1002);
        assert_eq!(delay_score(1000.2, d(0.1)), 1001);
        assert_eq!(delay_score(1000.5, d(3.0)), 1003);
        assert_eq!(delay_score(1000.0, Duration::ZERO), 1000);
        assert_eq!(delay_score(1000.0, Duration::from_nanos(1)), 1001);
    }

    #[test]
    fn a_degenerate_clock_cannot_overflow_the_score() {
        assert_eq!(delay_score(f64::NAN, Duration::from_secs(2)), 2);
        assert_eq!(delay_score(f64::MAX, Duration::from_secs(2)), i64::MAX);
    }
}
