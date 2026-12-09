//! Errors of this crate. None of them exposes a type of the Kafka client.

use std::error::Error;
use std::fmt;

/// An operation the configuration, or the given input, cannot do. It reaches the caller wrapped in
/// a [`TransportError`](babelqueue::TransportError).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum UsageError {
    /// A delay, a `release` or a retry needs a retry tier and none is configured
    /// ([`Options::retry_tiers`](crate::Options::retry_tiers)): a delay is never silently dropped
    /// or turned into a coarse redelivery (section 6.4).
    RetryTiersRequired,
    /// The requested delay is above the largest configured tier: there is no clamp (section 6.4).
    DelayExceedsTiers {
        /// The requested delay in milliseconds.
        delay_ms: u128,
        /// The largest tier in milliseconds.
        largest_ms: u128,
    },
    /// The transport has no consumer group, so it cannot consume
    /// ([`Options::group_id`](crate::Options::group_id)).
    GroupIdRequired,
    /// The delivery was not reserved by a Kafka transport.
    ForeignDelivery,
    /// The body is not an envelope, so it cannot be republished with `attempts + 1`.
    UndecodableBody,
    /// The transport was closed.
    Closed,
}

impl fmt::Display for UsageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::RetryTiersRequired => f.write_str(
                "babelqueue-kafka: a delay or a release needs retry tiers (broker-bindings section 6.4); none is configured",
            ),
            Self::DelayExceedsTiers {
                delay_ms,
                largest_ms,
            } => write!(
                f,
                "babelqueue-kafka: a delay of {delay_ms} ms exceeds the largest retry tier of {largest_ms} ms"
            ),
            Self::GroupIdRequired => f.write_str(
                "babelqueue-kafka: consuming needs a consumer group (Options::group_id)",
            ),
            Self::ForeignDelivery => f.write_str(
                "babelqueue-kafka: the delivery was not reserved by a Kafka transport",
            ),
            Self::UndecodableBody => {
                f.write_str("babelqueue-kafka: the body is not an envelope and cannot be republished")
            }
            Self::Closed => f.write_str("babelqueue-kafka: the transport is closed"),
        }
    }
}

impl Error for UsageError {}

/// A failure of the Kafka client (librdkafka), reduced to its code and message so no client type
/// leaks into this crate's API.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientError {
    code: Option<String>,
    message: String,
}

impl ClientError {
    pub(crate) fn new(code: Option<String>, message: String) -> Self {
        Self { code, message }
    }

    /// The librdkafka error code name (`BrokerTransportFailure`, `UnknownTopicOrPartition`, ...)
    /// when the failure carries one.
    #[must_use]
    pub fn code(&self) -> Option<&str> {
        self.code.as_deref()
    }

    /// The client's message.
    #[must_use]
    pub fn message(&self) -> &str {
        &self.message
    }
}

impl fmt::Display for ClientError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "babelqueue-kafka: {}", self.message)
    }
}

impl Error for ClientError {}
