//! Errors of this crate that are not the AMQP client's.

use std::error::Error;
use std::fmt;

/// An operation the configuration, or the given input, cannot do. It reaches the caller wrapped in
/// a [`TransportError`](babelqueue::TransportError).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum UsageError {
    /// Delayed publishing needs an `x-delayed-message` exchange ([`Options::exchange`]
    /// with [`ExchangeType::Delayed`]): a delay is never silently dropped (section 2.4).
    ///
    /// [`Options::exchange`]: crate::Options::exchange
    /// [`ExchangeType::Delayed`]: crate::ExchangeType::Delayed
    DelayNeedsDelayedExchange,
    /// A queue or exchange name is longer than the 255 bytes an AMQP short string holds.
    NameTooLong(usize),
    /// The delivery was not reserved by a RabbitMQ transport.
    ForeignDelivery,
    /// The broker negatively acknowledged a published message (publisher confirms are on).
    PublishNacked,
    /// The broker returned a published message as unroutable.
    PublishReturned,
    /// The connection could not be established within the connect timeout.
    ConnectTimeout,
}

impl fmt::Display for UsageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::DelayNeedsDelayedExchange => f.write_str(
                "babelqueue-rabbitmq: delayed publish needs an x-delayed-message exchange",
            ),
            Self::NameTooLong(n) => write!(
                f,
                "babelqueue-rabbitmq: a name of {n} bytes exceeds the 255 bytes of an AMQP short string"
            ),
            Self::ForeignDelivery => f.write_str(
                "babelqueue-rabbitmq: the delivery was not reserved by a RabbitMQ transport",
            ),
            Self::PublishNacked => {
                f.write_str("babelqueue-rabbitmq: the broker negatively acknowledged the publish")
            }
            Self::PublishReturned => {
                f.write_str("babelqueue-rabbitmq: the broker returned the message as unroutable")
            }
            Self::ConnectTimeout => {
                f.write_str("babelqueue-rabbitmq: connecting to the broker timed out")
            }
        }
    }
}

impl Error for UsageError {}
