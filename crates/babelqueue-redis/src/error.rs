//! Errors of this crate that are not the Redis client's.

use std::error::Error;
use std::fmt;

/// An operation the configured layout, or the given input, cannot do. It reaches the caller wrapped
/// in a [`TransportError`](babelqueue::TransportError).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum UsageError {
    /// Delayed publishing needs the zset layout: the legacy layout has no delayed set.
    DelayNeedsZsetLayout,
    /// A body with headers must be UTF-8 to ride inside the legacy header frame.
    HeadersNeedUtf8Body,
    /// The delivery was not reserved by a Redis transport.
    ForeignDelivery,
    /// The system random source failed while making a reservation token.
    Random(String),
    /// Redis answered a reserve with something that is not `{job, reserved}`.
    UnexpectedReply(String),
}

impl fmt::Display for UsageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::DelayNeedsZsetLayout => {
                f.write_str("babelqueue-redis: delayed publish needs the zset layout")
            }
            Self::HeadersNeedUtf8Body => {
                f.write_str("babelqueue-redis: a body with headers must be valid UTF-8")
            }
            Self::ForeignDelivery => {
                f.write_str("babelqueue-redis: the delivery was not reserved by a Redis transport")
            }
            Self::Random(e) => write!(f, "babelqueue-redis: random source failed: {e}"),
            Self::UnexpectedReply(r) => write!(f, "babelqueue-redis: unexpected reserve reply {r}"),
        }
    }
}

impl Error for UsageError {}
