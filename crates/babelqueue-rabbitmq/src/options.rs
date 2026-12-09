//! Configuration of a [`RabbitMqTransport`](crate::RabbitMqTransport).

use std::time::Duration;

/// The type of the exchange the transport publishes through (broker-bindings section 2.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub enum ExchangeType {
    /// A `direct` exchange.
    #[default]
    Direct,
    /// A `topic` exchange.
    Topic,
    /// A `fanout` exchange.
    Fanout,
    /// An `x-delayed-message` exchange (the `rabbitmq_delayed_message_exchange` plugin): the only
    /// exchange that can delay a message (section 2.4). Its inner routing type is
    /// [`Options::delayed_type`].
    Delayed,
}

impl ExchangeType {
    /// The AMQP exchange type name.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Direct => "direct",
            Self::Topic => "topic",
            Self::Fanout => "fanout",
            Self::Delayed => "x-delayed-message",
        }
    }
}

/// Options of a [`RabbitMqTransport`](crate::RabbitMqTransport). Build one with [`Options::new`]
/// and the builder methods.
///
/// By default the transport publishes through AMQP's default exchange (routing key = queue name),
/// with publisher confirms on.
#[derive(Debug, Clone)]
pub struct Options {
    pub(crate) exchange: Option<(String, ExchangeType)>,
    pub(crate) delayed_type: ExchangeType,
    pub(crate) confirms: bool,
    pub(crate) poll_interval: Duration,
    pub(crate) connect_timeout: Duration,
    pub(crate) connection_name: String,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            exchange: None,
            delayed_type: ExchangeType::Direct,
            confirms: true,
            poll_interval: Duration::from_millis(100),
            connect_timeout: Duration::from_secs(10),
            connection_name: "babelqueue-rust".to_owned(),
        }
    }
}

impl Options {
    /// The defaults: the default exchange, publisher confirms on, a 100 ms poll interval, a 10 s
    /// connect timeout.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Publishes through the named, durable exchange of the given type, declared on first use and
    /// bound to every queue the transport declares with routing key = queue name (section 2.1).
    /// An empty name means the default exchange.
    #[must_use]
    pub fn exchange(mut self, name: impl Into<String>, kind: ExchangeType) -> Self {
        let name = name.into();
        self.exchange = (!name.is_empty()).then_some((name, kind));
        self
    }

    /// The inner routing type of an [`ExchangeType::Delayed`] exchange (`x-delayed-type`); `direct`
    /// by default. [`ExchangeType::Delayed`] itself is not a routing type and is read as `direct`.
    #[must_use]
    pub fn delayed_type(mut self, kind: ExchangeType) -> Self {
        self.delayed_type = if kind == ExchangeType::Delayed {
            ExchangeType::Direct
        } else {
            kind
        };
        self
    }

    /// Whether a publish waits for the broker's confirm (default `true`). Without confirms a
    /// publish returns once the frame is written, so a message can be lost between a retry's
    /// republish and the ack of the original (section 2.5 relies on the republish being durable).
    #[must_use]
    pub fn publisher_confirms(mut self, enabled: bool) -> Self {
        self.confirms = enabled;
        self
    }

    /// How long a `pop` that found the queue empty sleeps before it asks again (default 100 ms).
    /// The consume is `basic.get` (section 2.5), so a wait is a series of gets.
    #[must_use]
    pub fn poll_interval(mut self, interval: Duration) -> Self {
        self.poll_interval = interval.max(Duration::from_millis(1));
        self
    }

    /// The bound on establishing a connection (default 10 s).
    #[must_use]
    pub fn connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = timeout;
        self
    }

    /// The connection name shown in the broker's management UI (default `babelqueue-rust`).
    #[must_use]
    pub fn connection_name(mut self, name: impl Into<String>) -> Self {
        self.connection_name = name.into();
        self
    }

    /// Whether the configured exchange is an `x-delayed-message` one.
    pub(crate) fn has_delayed_exchange(&self) -> bool {
        matches!(self.exchange, Some((_, ExchangeType::Delayed)))
    }
}
