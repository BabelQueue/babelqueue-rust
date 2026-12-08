//! The broker contract the [`App`](crate::App) runtime talks to.
//!
//! [`Transport`] is the minimal `publish` / `pop` / `ack` triple. Optional capabilities
//! ([`HeaderPublisher`], [`Releaser`], [`DeadLetterSettler`]) are separate traits: a transport that
//! has one opts in with the matching `App::with_*` builder, so the choice is made by what the
//! transport offers and is checked at compile time.
//!
//! The traits use native `async fn` in traits and name the `Send` bound on the returned future
//! (`-> impl Future<Output = ..> + Send`), so no `async-trait` macro and no executor is involved.
//! Implement them with plain `async fn`.

use std::any::Any;
use std::collections::HashMap;
use std::error::Error;
use std::fmt;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

type BoxError = Box<dyn Error + Send + Sync + 'static>;

/// A broker or store failure, wrapping whatever error the client library produced.
#[derive(Debug)]
pub struct TransportError(BoxError);

impl TransportError {
    /// Wraps a client error.
    pub fn new(source: impl Into<BoxError>) -> Self {
        Self(source.into())
    }

    /// The wrapped error.
    #[must_use]
    pub fn inner(&self) -> &(dyn Error + Send + Sync + 'static) {
        &*self.0
    }
}

impl fmt::Display for TransportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "babelqueue: transport: {}", self.0)
    }
}

impl Error for TransportError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(&*self.0)
    }
}

/// Why a [`Releaser::release`] did not release the message.
#[derive(Debug)]
#[non_exhaustive]
pub enum ReleaseError {
    /// The transport cannot release this delivery in place. The [`App`](crate::App) falls back to
    /// re-publishing the message and acknowledging the original.
    Unsupported,
    /// The release failed. The message stays reserved and the broker redelivers it when the
    /// reservation lapses.
    Failed(TransportError),
}

impl fmt::Display for ReleaseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unsupported => f.write_str("babelqueue: release is not supported"),
            Self::Failed(e) => write!(f, "babelqueue: release failed: {e}"),
        }
    }
}

impl Error for ReleaseError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Unsupported => None,
            Self::Failed(e) => Some(e),
        }
    }
}

/// A message reserved from a queue, plus the transport-private handle used to acknowledge it.
///
/// A transport builds one with [`Delivery::new`] and the `with_*` methods; the struct is
/// `#[non_exhaustive]` so fields can be added without breaking transports.
#[derive(Clone)]
#[non_exhaustive]
pub struct Delivery {
    /// The raw message body, exactly as the broker returned it. It is bytes, not text: a body that
    /// is not valid UTF-8 is poison and is dead-lettered with its bytes intact.
    pub body: Vec<u8>,
    /// The queue the message was reserved from.
    pub queue: String,
    /// Out-of-band transport headers that came with the message (a W3C `traceparent`, the
    /// replay-bypass marker). Empty for a transport that does not surface them.
    pub headers: HashMap<String, String>,
    /// The broker's own delivery count for this reservation (`1` on the first delivery), or `0` when
    /// the transport does not track one. The runtime treats `delivery_count - 1` as a floor for the
    /// envelope's `attempts`, so the attempt bound still holds when a message is released in place
    /// and its body cannot carry the counter.
    pub delivery_count: u64,
    /// An optional routing override: when set, the handler is looked up by this URN instead of the
    /// body's, and the body is left untouched. A transport whose broker carries the URN out of band
    /// fills it.
    pub route_urn: Option<String>,
    /// Set by a transport that classified this delivery as poison itself (the Redis zset reserve
    /// script, broker-bindings section 1.1). The runtime then runs no handler and no retry: it
    /// writes the body unchanged to the dead-letter queue and settles the reservation.
    pub poison: bool,
    handle: Option<Arc<dyn Any + Send + Sync>>,
}

impl Delivery {
    /// A delivery of `body` reserved from `queue`, with no headers, no delivery count, no routing
    /// override and no handle.
    #[must_use]
    pub fn new(queue: impl Into<String>, body: impl Into<Vec<u8>>) -> Self {
        Self {
            body: body.into(),
            queue: queue.into(),
            headers: HashMap::new(),
            delivery_count: 0,
            route_urn: None,
            poison: false,
            handle: None,
        }
    }

    /// Sets the out-of-band headers.
    #[must_use]
    pub fn with_headers(mut self, headers: HashMap<String, String>) -> Self {
        self.headers = headers;
        self
    }

    /// Sets the broker's delivery count (`1` on the first delivery).
    #[must_use]
    pub fn with_delivery_count(mut self, count: u64) -> Self {
        self.delivery_count = count;
        self
    }

    /// Sets the routing override URN.
    #[must_use]
    pub fn with_route_urn(mut self, urn: impl Into<String>) -> Self {
        self.route_urn = Some(urn.into());
        self
    }

    /// Marks the delivery as poison (see [`Delivery::poison`]).
    #[must_use]
    pub fn with_poison(mut self, poison: bool) -> Self {
        self.poison = poison;
        self
    }

    /// Attaches the transport-private acknowledgement handle.
    #[must_use]
    pub fn with_handle<H: Any + Send + Sync>(mut self, handle: H) -> Self {
        self.handle = Some(Arc::new(handle));
        self
    }

    /// The acknowledgement handle, when the transport attached one of type `H`.
    #[must_use]
    pub fn handle<H: Any>(&self) -> Option<&H> {
        self.handle.as_deref().and_then(|h| h.downcast_ref::<H>())
    }
}

impl fmt::Debug for Delivery {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Delivery")
            .field("queue", &self.queue)
            .field("body_len", &self.body.len())
            .field("headers", &self.headers)
            .field("delivery_count", &self.delivery_count)
            .field("route_urn", &self.route_urn)
            .field("poison", &self.poison)
            .finish_non_exhaustive()
    }
}

/// The minimal broker contract: publish a raw (already encoded) body, reserve the next message and
/// acknowledge it. Implement it to back the runtime with any broker; [`InMemoryTransport`](crate::InMemoryTransport)
/// backs tests and local runs.
pub trait Transport: Send + Sync {
    /// Appends an already-encoded envelope to `queue`.
    fn publish(
        &self,
        queue: &str,
        body: &[u8],
    ) -> impl Future<Output = Result<(), TransportError>> + Send;

    /// Reserves the next message from `queue`, waiting up to `timeout`. Resolves to `None` when no
    /// message arrives in time. Waiting is the transport's job (a blocking pop, a long poll): the
    /// core owns no timer.
    fn pop(
        &self,
        queue: &str,
        timeout: Duration,
    ) -> impl Future<Output = Result<Option<Delivery>, TransportError>> + Send;

    /// Acknowledges (removes) a previously reserved message.
    fn ack(&self, delivery: &Delivery) -> impl Future<Output = Result<(), TransportError>> + Send;
}

/// Optional capability: publish a body together with out-of-band transport headers, for brokers
/// that carry per-message metadata (ADR-0027, ADR-0028). Opt in with
/// [`App::with_header_publisher`](crate::App::with_header_publisher); without it headers are
/// dropped and the publish is a plain one.
pub trait HeaderPublisher: Transport {
    /// Appends `body` to `queue` with `headers`.
    fn publish_with_headers(
        &self,
        queue: &str,
        body: &[u8],
        headers: &HashMap<String, String>,
    ) -> impl Future<Output = Result<(), TransportError>> + Send;
}

/// Optional capability: return a reserved message to its queue in place, to be redelivered after
/// `delay`, instead of re-publishing a copy and acknowledging the original. Opt in with
/// [`App::with_releaser`](crate::App::with_releaser).
///
/// On [`ReleaseError::Unsupported`] the runtime falls back to re-publish plus ack; on any other
/// error the message stays reserved and the broker redelivers it when the reservation lapses.
pub trait Releaser: Transport {
    /// Releases `delivery` back to its queue after `delay`.
    fn release(
        &self,
        delivery: &Delivery,
        delay: Duration,
    ) -> impl Future<Output = Result<(), ReleaseError>> + Send;

    /// Releases `delivery` because its processing failed under the attempt cap (a handler failure, an
    /// unknown URN under `fail`, a poison body on its bounded retry path), as opposed to a release
    /// the caller asked for ([`Releaser::release`], e.g. `UnknownUrnStrategy::Release`). `delay` is
    /// the runtime's backoff delay, zero when none is configured. The default is
    /// [`Releaser::release`]; a transport whose layout has no delay of its own overrides it to
    /// re-arm the reservation (the Redis legacy layout falls back to its `retry_after` lease).
    fn release_for_retry(
        &self,
        delivery: &Delivery,
        delay: Duration,
    ) -> impl Future<Output = Result<(), ReleaseError>> + Send {
        self.release(delivery, delay)
    }
}

/// Optional capability: write `body` to `dlq_queue` and settle `delivery` (the equivalent of an
/// ack) in one gated step. A transport whose acknowledgement is only valid for the consumer that
/// still owns the reservation (Redis: the deadline-member gate of broker-bindings section 1.7)
/// implements it, so a consumer whose reservation expired writes nothing instead of producing a
/// duplicate in the dead-letter queue. Opt in with
/// [`App::with_dead_letter_settler`](crate::App::with_dead_letter_settler).
///
/// When it returns `Ok` the message is settled and the runtime does not ack it again; on error the
/// message stays unsettled.
pub trait DeadLetterSettler: Transport {
    /// Writes `body` to `dlq_queue` and settles `delivery`.
    fn dead_letter(
        &self,
        delivery: &Delivery,
        dlq_queue: &str,
        body: &[u8],
    ) -> impl Future<Output = Result<(), TransportError>> + Send;
}
