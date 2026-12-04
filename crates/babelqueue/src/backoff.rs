//! Worker-side retry backoff (ADR-0034 section 9).

use std::time::Duration;

/// How a computed retry delay is randomised.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Jitter {
    /// The computed delay is applied exactly (the default).
    #[default]
    None,
    /// The delay is drawn uniformly from `[0, d(n)]`.
    Full,
}

/// The retry delay formula: `d(n) = min(max, base * multiplier^(n-1))` with `n = attempts + 1`
/// (1-based), `max == 0` meaning no cap. With [`Jitter::Full`] the delay is `uniform(0, d(n))`.
///
/// The defaults (`base` 0, `multiplier` 1, `max` 0) yield a zero delay, so an unconfigured runtime
/// retries at once.
///
/// ```
/// use std::time::Duration;
/// use babelqueue::{Backoff, Jitter};
///
/// let backoff = Backoff::new(Duration::from_secs(1))
///     .multiplier(2.0)
///     .max(Duration::from_secs(10))
///     .jitter(Jitter::None);
/// assert_eq!(backoff.delay(3), Duration::from_secs(4));
/// assert_eq!(backoff.delay(20), Duration::from_secs(10));
/// ```
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Backoff {
    base: Duration,
    multiplier: f64,
    max: Duration,
    jitter: Jitter,
}

impl Default for Backoff {
    fn default() -> Self {
        Self {
            base: Duration::ZERO,
            multiplier: 1.0,
            max: Duration::ZERO,
            jitter: Jitter::None,
        }
    }
}

impl Backoff {
    /// A backoff with the given base delay, multiplier 1, no cap and no jitter.
    #[must_use]
    pub fn new(base: Duration) -> Self {
        Self {
            base,
            ..Self::default()
        }
    }

    /// Sets the growth factor between consecutive retries. A value below 1 (or not finite) is
    /// ignored.
    #[must_use]
    pub fn multiplier(mut self, multiplier: f64) -> Self {
        if multiplier.is_finite() && multiplier >= 1.0 {
            self.multiplier = multiplier;
        }
        self
    }

    /// Sets the cap on a computed delay (`0` = no cap).
    #[must_use]
    pub fn max(mut self, max: Duration) -> Self {
        self.max = max;
        self
    }

    /// Sets the jitter mode.
    #[must_use]
    pub fn jitter(mut self, jitter: Jitter) -> Self {
        self.jitter = jitter;
        self
    }

    /// The deterministic delay `d(n)` for the `n`-th failure (`n = attempts + 1`; `0` is read as
    /// `1`), before any jitter.
    #[must_use]
    pub fn base_delay(&self, n: u64) -> Duration {
        let base = self.base.as_secs_f64();
        if base <= 0.0 {
            return Duration::ZERO;
        }
        let exponent = i32::try_from(n.max(1) - 1).unwrap_or(i32::MAX);
        let mut seconds = base * self.multiplier.powi(exponent);
        let cap = self.max.as_secs_f64();
        if cap > 0.0 && seconds > cap {
            seconds = cap;
        }
        Duration::try_from_secs_f64(seconds).unwrap_or(Duration::MAX)
    }

    /// The delay to wait before the `n`-th retry, with jitter applied from the operating system's
    /// randomness.
    #[must_use]
    pub fn delay(&self, n: u64) -> Duration {
        self.delay_with(n, random_unit)
    }

    /// Like [`Backoff::delay`] with a caller-supplied random source returning a value in `[0, 1)`.
    #[must_use]
    pub fn delay_with(&self, n: u64, random: impl FnOnce() -> f64) -> Duration {
        let d = self.base_delay(n);
        match self.jitter {
            Jitter::Full if !d.is_zero() => d.mul_f64(random().clamp(0.0, 1.0)),
            _ => d,
        }
    }
}

/// A uniform value in `[0, 1)` from `getrandom`; `0.5` if the system has no randomness (jitter is
/// best effort and must never fail a retry).
fn random_unit() -> f64 {
    let mut bytes = [0u8; 8];
    if getrandom::fill(&mut bytes).is_err() {
        return 0.5;
    }
    // 53 random bits fill an f64 mantissa exactly.
    #[allow(clippy::cast_precision_loss)]
    let unit = (u64::from_le_bytes(bytes) >> 11) as f64 / (1u64 << 53) as f64;
    unit
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_are_zero() {
        assert_eq!(Backoff::default().delay(1), Duration::ZERO);
        assert_eq!(Backoff::default().delay(5), Duration::ZERO);
    }

    #[test]
    fn exponential_growth_is_capped() {
        let b = Backoff::new(Duration::from_secs(1))
            .multiplier(2.0)
            .max(Duration::from_secs(10));
        let secs: Vec<u64> = (1..=6).map(|n| b.delay(n).as_secs()).collect();
        assert_eq!(secs, [1, 2, 4, 8, 10, 10]);
    }

    #[test]
    fn huge_exponent_saturates_instead_of_panicking() {
        let b = Backoff::new(Duration::from_secs(2)).multiplier(10.0);
        assert_eq!(b.delay(u64::MAX), Duration::MAX);
    }

    #[test]
    fn full_jitter_is_scaled_by_the_random_draw() {
        let b = Backoff::new(Duration::from_secs(4)).jitter(Jitter::Full);
        assert_eq!(b.delay_with(1, || 0.5), Duration::from_secs(2));
        assert_eq!(b.delay_with(1, || 0.0), Duration::ZERO);
        for _ in 0..50 {
            assert!(b.delay(1) <= Duration::from_secs(4));
        }
    }

    #[test]
    fn multiplier_below_one_is_ignored() {
        let b = Backoff::new(Duration::from_secs(3)).multiplier(0.5);
        assert_eq!(b.delay(4), Duration::from_secs(3));
    }
}
