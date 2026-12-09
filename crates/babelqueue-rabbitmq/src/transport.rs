//! [`RabbitMqTransport`]: the RabbitMQ binding (broker-bindings section 2) behind the core's
//! [`Transport`] trait.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use babelqueue::{
    Delivery, HeaderPublisher, ReleaseError, Releaser, Transport, TransportError, decode,
};
use lapin::message::BasicGetMessage;
use lapin::options::{
    BasicAckOptions, BasicGetOptions, BasicPublishOptions, ConfirmSelectOptions,
    ExchangeDeclareOptions, QueueBindOptions, QueueDeclareOptions,
};
use lapin::types::{AMQPValue, FieldTable, LongString, ShortString};
use lapin::{
    Acker, BasicProperties, Channel, Confirmation, Connection, ConnectionProperties, ExchangeKind,
};
use tokio::sync::Mutex;

use crate::error::UsageError;
use crate::options::{ExchangeType, Options};

/// The contract headers of section 2.3. An out-of-band header of the same name never overrides
/// them, and a delivery's copies of them are not carried over to a republished message.
const CONTRACT_HEADERS: [&str; 4] = ["x-schema-version", "x-source-lang", "x-attempts", "x-delay"];

/// The acknowledgement handle of a reservation, carried inside the [`Delivery`].
struct Handle {
    acker: Acker,
}

/// The connection state behind the lazy factory (section 2.6): built on first use and after a drop.
#[derive(Default)]
struct Link {
    connection: Option<Connection>,
    channel: Option<Channel>,
    /// The queues declared (and bound) on the current channel.
    declared: HashSet<String>,
}

struct Inner {
    url: String,
    options: Options,
    link: Mutex<Link>,
}

/// A RabbitMQ transport for the [`App`](babelqueue::App) runtime.
///
/// * **Topology** (section 2.1): each queue is declared durable, non-exclusive, non-auto-delete on
///   first use; with a named exchange ([`Options::exchange`]) the exchange is declared durable and
///   the queue bound to it with routing key = queue name. Publishing goes through the exchange
///   with routing key = queue name (the default exchange when none is named).
/// * **Produce** (sections 2.2 and 2.3): persistent delivery, `content_type`, `content_encoding`,
///   `type` (the URN), `correlation_id` (`trace_id`), `message_id` (`meta.id`), `timestamp`,
///   `app_id`, and the native-typed headers `x-schema-version`, `x-source-lang` and `x-attempts`.
///   Out-of-band headers ([`HeaderPublisher`]: a W3C `traceparent`, the replay-bypass marker) ride
///   in the same header table; a contract header always wins a key collision.
/// * **Consume** (section 2.5): `basic.get` with manual ack. The body is bytes and is returned
///   untouched; a body that is not an envelope is the runtime's poison to dead-letter.
///   [`Delivery::delivery_count`] is `x-attempts + 1` when the header is present, so the attempt
///   bound holds for messages whose body cannot carry the counter.
/// * **Release** (section 2.5): [`Releaser::release`] republishes a fresh copy with `attempts + 1`
///   (and `x-delay` through a delayed exchange) first, then acknowledges the original, so a crash
///   in between duplicates the message and never loses it. Without a delayed exchange a release
///   happens at once, as section 2.4 requires; [`publish_delayed`](Self::publish_delayed) on
///   such a transport is an error, never a silent drop.
/// * **Connection** (section 2.6): lazy and self-healing. Nothing connects before the first
///   operation, and a dropped connection or channel is rebuilt by the next one; the operation that
///   met the outage returns an error. A message that was reserved when the connection dropped is
///   requeued by the broker.
///
/// Opt the optional capabilities into the `App` with `with_header_publisher()` and
/// `with_releaser()`. There is no gated dead-letter step: the dead-letter write and the ack are two
/// operations, the same at-least-once contract as a retry.
///
/// Cancelling a `pop` future between the broker's reply and its return leaves that one message
/// unacknowledged until the channel closes; the broker then requeues it, nothing is lost.
#[derive(Clone)]
pub struct RabbitMqTransport {
    inner: Arc<Inner>,
}

impl std::fmt::Debug for RabbitMqTransport {
    // The URL carries credentials: it is never printed.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RabbitMqTransport")
            .field("options", &self.inner.options)
            .finish_non_exhaustive()
    }
}

fn amqp_err(e: lapin::Error) -> TransportError {
    TransportError::new(e)
}

fn usage_err(e: UsageError) -> TransportError {
    TransportError::new(e)
}

fn short(name: &str) -> Result<ShortString, TransportError> {
    ShortString::try_new(name).map_err(|_| usage_err(UsageError::NameTooLong(name.len())))
}

impl RabbitMqTransport {
    /// A transport for `url` (`amqp://` or, with the `tls-rustls` feature, `amqps://`) with the
    /// default [`Options`]. It does not connect until the first operation.
    #[must_use]
    pub fn new(url: impl Into<String>) -> Self {
        Self::with_options(url, Options::default())
    }

    /// A transport for `url` with `options`. It does not connect until the first operation.
    #[must_use]
    pub fn with_options(url: impl Into<String>, options: Options) -> Self {
        Self {
            inner: Arc::new(Inner {
                url: url.into(),
                options,
                link: Mutex::new(Link::default()),
            }),
        }
    }

    /// Like [`RabbitMqTransport::new`], but connects at once, so a bad URL or an unreachable broker
    /// fails here instead of on the first publish.
    ///
    /// # Errors
    ///
    /// A bad URL, or a broker that cannot be reached within the connect timeout.
    pub async fn connect(url: impl Into<String>) -> Result<Self, TransportError> {
        Self::connect_with(url, Options::default()).await
    }

    /// Like [`RabbitMqTransport::with_options`], but connects at once.
    ///
    /// # Errors
    ///
    /// A bad URL, or a broker that cannot be reached within the connect timeout.
    pub async fn connect_with(
        url: impl Into<String>,
        options: Options,
    ) -> Result<Self, TransportError> {
        let transport = Self::with_options(url, options);
        transport.channel().await?;
        Ok(transport)
    }

    /// The options this transport was built with.
    #[must_use]
    pub fn options(&self) -> &Options {
        &self.inner.options
    }

    /// Closes the channel and the connection. The next operation connects again.
    ///
    /// # Errors
    ///
    /// The broker's error on closing; the transport is reset either way.
    pub async fn close(&self) -> Result<(), TransportError> {
        let mut link = self.inner.link.lock().await;
        link.declared.clear();
        let channel = link.channel.take();
        let connection = link.connection.take();
        drop(link);
        if let Some(channel) = channel
            && channel.status().connected()
        {
            let _ = channel.close(200, "OK".into()).await;
        }
        match connection {
            Some(connection) if connection.status().connected() => {
                connection.close(200, "OK".into()).await.map_err(amqp_err)
            }
            _ => Ok(()),
        }
    }

    /// Schedules an already-encoded envelope on `queue` for delivery after `delay`, through the
    /// `x-delayed-message` exchange (`x-delay` in milliseconds, section 2.4).
    ///
    /// # Errors
    ///
    /// [`UsageError::DelayNeedsDelayedExchange`] when no delayed exchange is configured, or an AMQP
    /// error.
    pub async fn publish_delayed(
        &self,
        queue: &str,
        body: &[u8],
        delay: Duration,
    ) -> Result<(), TransportError> {
        if !self.inner.options.has_delayed_exchange() {
            return Err(usage_err(UsageError::DelayNeedsDelayedExchange));
        }
        self.publish_raw(queue, body, &HashMap::new(), Some(delay))
            .await
    }

    // ----- connection and topology -------------------------------------------------------------

    /// A channel with `queue` declared (and bound), connecting or reconnecting first when needed.
    async fn prepare(&self, queue: &str) -> Result<Channel, TransportError> {
        let queue_name = short(queue)?;
        let mut link = self.inner.link.lock().await;
        let channel = self.live_channel(&mut link).await?;
        if !link.declared.contains(queue) {
            self.declare(&channel, queue_name).await?;
            link.declared.insert(queue.to_owned());
        }
        Ok(channel)
    }

    /// A live channel, without declaring anything.
    async fn channel(&self) -> Result<Channel, TransportError> {
        let mut link = self.inner.link.lock().await;
        self.live_channel(&mut link).await
    }

    async fn live_channel(&self, link: &mut Link) -> Result<Channel, TransportError> {
        if let Some(channel) = &link.channel
            && channel.status().connected()
        {
            return Ok(channel.clone());
        }
        link.channel = None;
        link.declared.clear();
        if !link
            .connection
            .as_ref()
            .is_some_and(|c| c.status().connected())
        {
            link.connection = None;
            link.connection = Some(self.dial().await?);
        }
        let connection = link.connection.as_ref().expect("connection was just set");
        let channel = connection.create_channel().await.map_err(amqp_err)?;
        if self.inner.options.confirms {
            channel
                .confirm_select(ConfirmSelectOptions::default())
                .await
                .map_err(amqp_err)?;
        }
        link.channel = Some(channel.clone());
        Ok(channel)
    }

    async fn dial(&self) -> Result<Connection, TransportError> {
        let options = &self.inner.options;
        let properties = ConnectionProperties::default()
            .with_connection_name(LongString::from(options.connection_name.as_str()));
        match tokio::time::timeout(
            options.connect_timeout,
            Connection::connect(&self.inner.url, properties),
        )
        .await
        {
            Ok(connected) => connected.map_err(amqp_err),
            Err(_) => Err(usage_err(UsageError::ConnectTimeout)),
        }
    }

    /// Declares the exchange (when named), the durable queue and the binding (section 2.1).
    async fn declare(&self, channel: &Channel, queue: ShortString) -> Result<(), TransportError> {
        let options = &self.inner.options;
        if let Some((name, kind)) = &options.exchange {
            let exchange = short(name)?;
            let (kind, arguments) = exchange_kind(*kind, options.delayed_type);
            channel
                .exchange_declare(
                    exchange.clone(),
                    kind,
                    ExchangeDeclareOptions {
                        durable: true,
                        ..ExchangeDeclareOptions::default()
                    },
                    arguments,
                )
                .await
                .map_err(amqp_err)?;
            channel
                .queue_declare(
                    queue.clone(),
                    QueueDeclareOptions {
                        durable: true,
                        ..QueueDeclareOptions::default()
                    },
                    FieldTable::default(),
                )
                .await
                .map_err(amqp_err)?;
            return channel
                .queue_bind(
                    queue.clone(),
                    exchange,
                    queue,
                    QueueBindOptions::default(),
                    FieldTable::default(),
                )
                .await
                .map_err(amqp_err);
        }
        channel
            .queue_declare(
                queue,
                QueueDeclareOptions {
                    durable: true,
                    ..QueueDeclareOptions::default()
                },
                FieldTable::default(),
            )
            .await
            .map(drop)
            .map_err(amqp_err)
    }

    // ----- publish -----------------------------------------------------------------------------

    async fn publish_raw(
        &self,
        queue: &str,
        body: &[u8],
        headers: &HashMap<String, String>,
        delay: Option<Duration>,
    ) -> Result<(), TransportError> {
        let routing_key = short(queue)?;
        let channel = self.prepare(queue).await?;
        let exchange = match &self.inner.options.exchange {
            Some((name, _)) => short(name)?,
            None => ShortString::default(),
        };
        let delay_ms = delay.map(|d| i32::try_from(d.as_millis()).unwrap_or(i32::MAX));
        let confirm = channel
            .basic_publish(
                exchange,
                routing_key,
                BasicPublishOptions {
                    // An unroutable message must fail the publish, not vanish behind an ack. A
                    // delayed exchange routes only when the delay has passed, so it cannot say.
                    mandatory: self.inner.options.confirms
                        && !self.inner.options.has_delayed_exchange(),
                    ..BasicPublishOptions::default()
                },
                body,
                properties(body, headers, delay_ms),
            )
            .await
            .map_err(amqp_err)?;
        match confirm.await.map_err(amqp_err)? {
            Confirmation::Ack(None) | Confirmation::NotRequested => Ok(()),
            Confirmation::Ack(Some(_)) => Err(usage_err(UsageError::PublishReturned)),
            Confirmation::Nack(_) => Err(usage_err(UsageError::PublishNacked)),
        }
    }

    // ----- acknowledgement ---------------------------------------------------------------------

    fn handle(delivery: &Delivery) -> Result<&Handle, TransportError> {
        delivery
            .handle::<Handle>()
            .ok_or_else(|| usage_err(UsageError::ForeignDelivery))
    }

    async fn ack_handle(handle: &Handle, queue: &str) -> Result<(), TransportError> {
        if handle
            .acker
            .ack(BasicAckOptions::default())
            .await
            .map_err(amqp_err)?
        {
            return Ok(());
        }
        // The channel the message was reserved on is gone (or the delivery was settled already):
        // the broker has requeued it and will deliver it again.
        tracing::warn!(
            queue,
            "babelqueue-rabbitmq: delivery is no longer acknowledgeable"
        );
        Ok(())
    }
}

/// The lapin exchange kind and declaration arguments of a configured exchange type.
fn exchange_kind(kind: ExchangeType, delayed_type: ExchangeType) -> (ExchangeKind, FieldTable) {
    let mut arguments = FieldTable::default();
    let kind = match kind {
        ExchangeType::Direct => ExchangeKind::Direct,
        ExchangeType::Topic => ExchangeKind::Topic,
        ExchangeType::Fanout => ExchangeKind::Fanout,
        ExchangeType::Delayed => {
            arguments.insert(
                "x-delayed-type".into(),
                AMQPValue::LongString(delayed_type.as_str().into()),
            );
            ExchangeKind::Custom(ExchangeType::Delayed.as_str().to_owned())
        }
    };
    (kind, arguments)
}

/// The AMQP properties and header table of a publish of `body` (sections 2.2 and 2.3).
///
/// A body that is not an envelope (a poison body on its way to a dead-letter queue) gets the static
/// properties only. Property values that exceed an AMQP short string (255 bytes) are left out
/// rather than truncated: the body stays the authority, the properties are a projection.
fn properties(
    body: &[u8],
    extra: &HashMap<String, String>,
    delay_ms: Option<i32>,
) -> BasicProperties {
    let mut headers = FieldTable::default();
    for (key, value) in extra {
        if key.is_empty()
            || value.is_empty()
            || CONTRACT_HEADERS.contains(&key.as_str())
            || key.len() > 255
        {
            continue;
        }
        headers.insert(
            key.as_str().into(),
            AMQPValue::LongString(value.as_str().into()),
        );
    }
    let mut props = BasicProperties::default()
        .with_content_type("application/json".into())
        .with_content_encoding("utf-8".into())
        .with_delivery_mode(2)
        .with_app_id("babelqueue".into());
    if let Ok(decoded) = decode(body) {
        let envelope = decoded.envelope();
        // The contract headers are written last so they win any key collision.
        let attempts = i32::try_from(envelope.attempts()).unwrap_or(i32::MAX);
        headers.insert("x-attempts".into(), AMQPValue::LongInt(attempts));
        let schema_version = i32::try_from(envelope.meta().schema_version()).unwrap_or(0);
        if schema_version != 0 {
            headers.insert(
                "x-schema-version".into(),
                AMQPValue::LongInt(schema_version),
            );
        }
        if !envelope.meta().lang().is_empty() {
            headers.insert(
                "x-source-lang".into(),
                AMQPValue::LongString(envelope.meta().lang().into()),
            );
        }
        if let Ok(urn) = ShortString::try_new(envelope.job()) {
            props = props.with_type(urn);
        }
        if let Ok(trace_id) = ShortString::try_new(envelope.trace_id()) {
            props = props.with_correlation_id(trace_id);
        }
        if let Ok(id) = ShortString::try_new(envelope.meta().id()) {
            props = props.with_message_id(id);
        }
        // `meta.created_at` is milliseconds; an AMQP timestamp is seconds.
        if let Ok(millis) = u64::try_from(envelope.meta().created_at())
            && millis > 0
        {
            props = props.with_timestamp(millis / 1000);
        }
    }
    if let Some(ms) = delay_ms {
        headers.insert("x-delay".into(), AMQPValue::LongInt(ms));
    }
    if headers.inner().is_empty() {
        props
    } else {
        props.with_headers(headers)
    }
}

/// The publish properties of `body` with `extra` headers, exposed for the conformance runner.
#[doc(hidden)]
#[must_use]
pub fn __properties(body: &[u8], extra: &HashMap<String, String>) -> BasicProperties {
    properties(body, extra, None)
}

/// An integer header value, whichever AMQP integer type the producer chose.
fn header_int(value: &AMQPValue) -> Option<i64> {
    match value {
        AMQPValue::ShortShortInt(v) => Some(i64::from(*v)),
        AMQPValue::ShortShortUInt(v) => Some(i64::from(*v)),
        AMQPValue::ShortInt(v) => Some(i64::from(*v)),
        AMQPValue::ShortUInt(v) => Some(i64::from(*v)),
        AMQPValue::LongInt(v) => Some(i64::from(*v)),
        AMQPValue::LongUInt(v) => Some(i64::from(*v)),
        AMQPValue::LongLongInt(v) => Some(*v),
        _ => None,
    }
}

/// The inbound header table as flat strings (AMQP headers are typed; the runtime's are not). Nested
/// tables, arrays and void values have no string form and are left out.
fn flatten_headers(table: &FieldTable) -> HashMap<String, String> {
    let mut out = HashMap::with_capacity(table.inner().len());
    for (key, value) in table.inner() {
        let text = match value {
            AMQPValue::LongString(s) => String::from_utf8_lossy(s.as_bytes()).into_owned(),
            AMQPValue::ShortString(s) => s.as_str().to_owned(),
            AMQPValue::Boolean(b) => b.to_string(),
            AMQPValue::Float(v) => v.to_string(),
            AMQPValue::Double(v) => v.to_string(),
            AMQPValue::Timestamp(v) => v.to_string(),
            other => match header_int(other) {
                Some(v) => v.to_string(),
                None => continue,
            },
        };
        out.insert(key.as_str().to_owned(), text);
    }
    out
}

/// Builds the delivery of a `basic.get` answer.
fn to_delivery(queue: &str, message: BasicGetMessage) -> Delivery {
    let delivery = message.delivery;
    let table = delivery.properties.headers().as_ref();
    let headers = table.map(flatten_headers).unwrap_or_default();
    // `x-attempts` is the authoritative retry counter (section 2.5); the runtime reads
    // `delivery_count - 1` as a floor for the envelope's `attempts`. Absent (an externally produced
    // message), the envelope's own `attempts` decides.
    let count = table
        .and_then(|t| t.inner().get("x-attempts"))
        .and_then(header_int)
        .and_then(|n| u64::try_from(n).ok())
        .map_or(0, |n| n.saturating_add(1));
    Delivery::new(queue, delivery.data)
        .with_headers(headers)
        .with_delivery_count(count)
        .with_handle(Handle {
            acker: delivery.acker,
        })
}

/// Re-encodes `raw` through the codec with the next attempt count; unknown top-level and `meta`
/// keys are carried verbatim (ADR-0031). `None` when the body cannot be decoded into an envelope.
///
/// The count is `max(body attempts, floor) + 1`, where `floor` is the broker-side count of the
/// delivery (`x-attempts`, authoritative for RabbitMQ, section 2.5): a producer that only bumps the
/// header (the Laravel driver's republish) must not see its count rewound to the body's.
///
/// This differs from the Redis crate's helper of the same shape on purpose (Redis has no header to
/// honour), so the two are not shared.
fn body_for_release(raw: &[u8], floor: u64) -> Option<Vec<u8>> {
    let mut envelope = match decode(raw) {
        Ok(decoded) => decoded.into_envelope(),
        Err(e) => e.partial()?.envelope().clone(),
    };
    envelope.set_attempts(envelope.attempts().max(floor).saturating_add(1));
    envelope.encode().ok()
}

/// The headers of a delivery that a republished copy carries: the out-of-band ones. `x-*` headers
/// are the contract's own (rewritten from the body) or the broker's (`x-death`, `x-delay`).
fn carried_headers(headers: &HashMap<String, String>) -> HashMap<String, String> {
    headers
        .iter()
        .filter(|(key, _)| !key.starts_with("x-"))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect()
}

impl Transport for RabbitMqTransport {
    async fn publish(&self, queue: &str, body: &[u8]) -> Result<(), TransportError> {
        self.publish_raw(queue, body, &HashMap::new(), None).await
    }

    /// `basic.get` with manual ack. An empty queue is asked again every
    /// [`Options::poll_interval`] until `timeout` has passed, so a message that arrives during the
    /// wait is delivered within one interval.
    async fn pop(
        &self,
        queue: &str,
        timeout: Duration,
    ) -> Result<Option<Delivery>, TransportError> {
        let deadline = Instant::now() + timeout;
        loop {
            let channel = self.prepare(queue).await?;
            let got = channel
                .basic_get(short(queue)?, BasicGetOptions { no_ack: false })
                .await
                .map_err(amqp_err)?;
            if let Some(message) = got {
                return Ok(Some(to_delivery(queue, message)));
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Ok(None);
            }
            tokio::time::sleep(left.min(self.inner.options.poll_interval)).await;
        }
    }

    async fn ack(&self, delivery: &Delivery) -> Result<(), TransportError> {
        Self::ack_handle(Self::handle(delivery)?, &delivery.queue).await
    }
}

impl HeaderPublisher for RabbitMqTransport {
    /// Publishes `body` with `headers` merged into the AMQP header table beside the contract
    /// headers; empty keys and values are skipped and a contract header always wins a collision.
    async fn publish_with_headers(
        &self,
        queue: &str,
        body: &[u8],
        headers: &HashMap<String, String>,
    ) -> Result<(), TransportError> {
        self.publish_raw(queue, body, headers, None).await
    }
}

impl Releaser for RabbitMqTransport {
    /// Republishes a fresh copy of the message (`max(body attempts, x-attempts) + 1`, the out-of-band headers kept, and
    /// `x-delay` when a delayed exchange is configured and `delay` is not zero) and then
    /// acknowledges the original (section 2.5). Without a delayed exchange the copy is available at
    /// once (section 2.4). A body that does not decode yields [`ReleaseError::Unsupported`], and the
    /// `App` falls back to re-publish plus ack.
    async fn release(&self, delivery: &Delivery, delay: Duration) -> Result<(), ReleaseError> {
        let handle = Self::handle(delivery).map_err(ReleaseError::Failed)?;
        let floor = delivery.delivery_count.saturating_sub(1);
        let body = body_for_release(&delivery.body, floor).ok_or(ReleaseError::Unsupported)?;
        let delay = if delay.is_zero() {
            None
        } else if self.inner.options.has_delayed_exchange() {
            Some(delay)
        } else {
            tracing::warn!(
                queue = %delivery.queue,
                "babelqueue-rabbitmq: no x-delayed-message exchange, the release is not delayed"
            );
            None
        };
        self.publish_raw(
            &delivery.queue,
            &body,
            &carried_headers(&delivery.headers),
            delay,
        )
        .await
        .map_err(ReleaseError::Failed)?;
        Self::ack_handle(handle, &delivery.queue)
            .await
            .map_err(ReleaseError::Failed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ENVELOPE: &[u8] = br#"{"job":"urn:acme:a","trace_id":"t-1","data":{"a":1},"meta":{"id":"i-1","queue":"q","lang":"php","schema_version":1,"created_at":1749132727000},"attempts":2}"#;

    fn header<'a>(props: &'a BasicProperties, key: &str) -> Option<&'a AMQPValue> {
        props.headers().as_ref()?.inner().get(key)
    }

    #[test]
    fn the_contract_properties_are_projected_from_the_envelope() {
        let props = properties(ENVELOPE, &HashMap::new(), None);
        assert_eq!(
            props.kind().as_ref().map(ShortString::as_str),
            Some("urn:acme:a")
        );
        assert_eq!(
            props.correlation_id().as_ref().map(ShortString::as_str),
            Some("t-1")
        );
        assert_eq!(
            props.message_id().as_ref().map(ShortString::as_str),
            Some("i-1")
        );
        assert_eq!(
            props.app_id().as_ref().map(ShortString::as_str),
            Some("babelqueue")
        );
        assert_eq!(
            props.content_type().as_ref().map(ShortString::as_str),
            Some("application/json")
        );
        assert_eq!(
            props.content_encoding().as_ref().map(ShortString::as_str),
            Some("utf-8")
        );
        assert_eq!(*props.delivery_mode(), Some(2));
        assert_eq!(*props.timestamp(), Some(1_749_132_727));
        assert_eq!(header(&props, "x-attempts"), Some(&AMQPValue::LongInt(2)));
        assert_eq!(
            header(&props, "x-schema-version"),
            Some(&AMQPValue::LongInt(1))
        );
        assert_eq!(
            header(&props, "x-source-lang"),
            Some(&AMQPValue::LongString("php".into()))
        );
        assert!(header(&props, "x-delay").is_none());
    }

    #[test]
    fn a_contract_header_wins_a_collision_and_blank_entries_are_skipped() {
        let extra = HashMap::from([
            ("x-attempts".to_owned(), "99".to_owned()),
            ("x-delay".to_owned(), "5000".to_owned()),
            ("traceparent".to_owned(), "00-a-b-01".to_owned()),
            (String::new(), "v".to_owned()),
            ("blank".to_owned(), String::new()),
        ]);
        let props = properties(ENVELOPE, &extra, None);
        assert_eq!(header(&props, "x-attempts"), Some(&AMQPValue::LongInt(2)));
        assert!(header(&props, "x-delay").is_none());
        assert_eq!(
            header(&props, "traceparent"),
            Some(&AMQPValue::LongString("00-a-b-01".into()))
        );
        assert!(header(&props, "blank").is_none());
        assert_eq!(props.headers().as_ref().unwrap().inner().len(), 4);
    }

    #[test]
    fn a_body_that_is_not_an_envelope_gets_the_static_properties_only() {
        let props = properties(b"not json", &HashMap::new(), None);
        assert!(props.kind().is_none());
        assert!(props.correlation_id().is_none());
        assert!(props.headers().is_none());
        assert_eq!(
            props.app_id().as_ref().map(ShortString::as_str),
            Some("babelqueue")
        );
        assert_eq!(*props.delivery_mode(), Some(2));
    }

    #[test]
    fn an_over_long_identifier_is_left_out_not_a_panic() {
        let long = "x".repeat(300);
        let body = format!(
            r#"{{"job":"urn:acme:a","trace_id":"{long}","data":{{}},"meta":{{"id":"{long}","queue":"q","lang":"rust","schema_version":1,"created_at":1}},"attempts":0}}"#
        );
        let props = properties(body.as_bytes(), &HashMap::new(), None);
        assert!(props.correlation_id().is_none());
        assert!(props.message_id().is_none());
        assert_eq!(
            props.kind().as_ref().map(ShortString::as_str),
            Some("urn:acme:a")
        );
    }

    #[test]
    fn a_delay_rides_in_x_delay_milliseconds() {
        let props = properties(ENVELOPE, &HashMap::new(), Some(2500));
        assert_eq!(header(&props, "x-delay"), Some(&AMQPValue::LongInt(2500)));
    }

    #[test]
    fn inbound_headers_are_flattened_to_strings() {
        let mut table = FieldTable::default();
        table.insert("a".into(), AMQPValue::LongString("s".into()));
        table.insert("n".into(), AMQPValue::LongLongInt(7));
        table.insert("b".into(), AMQPValue::Boolean(true));
        table.insert("t".into(), AMQPValue::FieldTable(FieldTable::default()));
        let flat = flatten_headers(&table);
        assert_eq!(flat["a"], "s");
        assert_eq!(flat["n"], "7");
        assert_eq!(flat["b"], "true");
        assert!(!flat.contains_key("t"));
    }

    #[test]
    fn x_headers_are_not_carried_over_to_a_republished_copy() {
        let carried = carried_headers(&HashMap::from([
            ("x-attempts".to_owned(), "1".to_owned()),
            ("x-delay".to_owned(), "1000".to_owned()),
            ("traceparent".to_owned(), "00-a-b-01".to_owned()),
        ]));
        assert_eq!(carried.len(), 1);
        assert_eq!(carried["traceparent"], "00-a-b-01");
    }

    #[test]
    fn release_re_encodes_with_attempts_plus_one_and_keeps_unknown_keys() {
        let raw = br#"{"job":"urn:acme:a","trace_id":"t","data":{},"meta":{"id":"i","queue":"q","lang":"php","schema_version":1,"created_at":1,"x":[]},"attempts":2,"extra":{}}"#;
        let out: serde_json::Value =
            serde_json::from_slice(&body_for_release(raw, 0).unwrap()).unwrap();
        assert_eq!(out["attempts"], 3);
        assert_eq!(out["extra"], serde_json::json!({}));
        assert_eq!(out["meta"]["x"], serde_json::json!([]));
    }

    #[test]
    fn release_counts_from_the_larger_of_the_body_and_the_header() {
        let body = |attempts: u64| {
            format!(
                r#"{{"job":"urn:acme:a","trace_id":"t","data":{{}},"meta":{{"id":"i","queue":"q","lang":"php","schema_version":1,"created_at":1}},"attempts":{attempts}}}"#
            )
        };
        let next = |attempts: u64, floor: u64| -> u64 {
            let out: serde_json::Value = serde_json::from_slice(
                &body_for_release(body(attempts).as_bytes(), floor).unwrap(),
            )
            .unwrap();
            out["attempts"].as_u64().unwrap()
        };
        assert_eq!(
            next(0, 3),
            4,
            "header ahead of the body (a Laravel republish)"
        );
        assert_eq!(next(1, 2), 3);
        assert_eq!(next(5, 2), 6, "body ahead of the header");
        assert_eq!(next(0, 0), 1);
    }

    #[test]
    fn release_of_an_undecodable_body_is_unsupported() {
        assert!(body_for_release(b"not json", 0).is_none());
    }

    #[test]
    fn a_delayed_exchange_declares_its_inner_type() {
        let (kind, arguments) = exchange_kind(ExchangeType::Delayed, ExchangeType::Topic);
        assert!(matches!(kind, ExchangeKind::Custom(ref k) if k == "x-delayed-message"));
        assert_eq!(
            arguments.inner().get("x-delayed-type"),
            Some(&AMQPValue::LongString("topic".into()))
        );
        let (kind, arguments) = exchange_kind(ExchangeType::Fanout, ExchangeType::Direct);
        assert!(matches!(kind, ExchangeKind::Fanout));
        assert!(arguments.inner().is_empty());
    }

    #[test]
    fn debug_never_prints_the_url() {
        let transport = RabbitMqTransport::new("amqp://user:s3cret@host/");
        assert!(!format!("{transport:?}").contains("s3cret"));
    }
}
