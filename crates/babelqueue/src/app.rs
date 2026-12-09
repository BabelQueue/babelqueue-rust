//! The optional BabelQueue runtime: produce and consume polyglot messages over a
//! [`Transport`].
//!
//! Routing is by URN; the wire format is the canonical envelope (the same codec the other SDKs
//! use). Retry uses the top-level `attempts` counter; failures past
//! [`App::max_attempts`] go to a dead-letter queue when [`App::dead_letter`] is on. With dead-lettering
//! off the runtime drops what it cannot keep and says so: every such terminal drop reaches
//! [`App::on_terminal_drop`] (ADR-0044), or stderr when no hook is set.
//!
//! The runtime is not tied to an executor. It never sleeps: waiting is the transport's job
//! ([`Transport::pop`]'s timeout, the delay of [`Releaser::release`]), and shutdown is a future the
//! caller supplies. A handler that panics is caught and counted as a failure, so one bad message
//! cannot take the worker down.

use std::any::Any;
use std::collections::HashMap;
use std::error::Error;
use std::fmt;
use std::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::{Pin, pin};
use std::str::FromStr;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use serde::Serialize;

use crate::SCHEMA_VERSION;
use crate::backoff::Backoff;
use crate::codec::decode::decode;
use crate::codec::encode::{MakeOptions, make};
use crate::dlq::{FailureCause, annotate};
use crate::envelope::{Envelope, is_blank_ascii};
use crate::error::{DecodeError, EncodeError};
use crate::poison::poison_dead_letter_body;
use crate::transport::{
    DeadLetterSettler, Delivery, HeaderPublisher, ReleaseError, Releaser, Transport, TransportError,
};

type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// The future a handler returns.
pub type HandlerFuture = BoxFuture<'static, Result<(), HandlerError>>;

type Handler = Arc<dyn Fn(Arc<Envelope>, Arc<Delivery>) -> HandlerFuture + Send + Sync>;

/// The reserved [`Delivery::route_urn`] prefix a transport uses to hand over a delivery it
/// version-gated (broker-bindings section 5.7 step 3). It is not a `urn:babel:` URN, so no handler
/// owns it. The runtime dead-letters such a delivery directly, with no retry and without decoding it.
pub const UNSUPPORTED_SCHEMA_ROUTE_PREFIX: &str = "babelqueue:unsupported-schema-version:";

const DECLARED_VERSION_MAX_CHARS: usize = 64;

/// Caps a rejected `bq-schema-version` value at 64 characters followed by `...`, so a huge header
/// cannot inflate a log line, a route or a dead-letter record. A value of at most 64 characters is
/// returned unchanged. Transports apply it to the rejected value before reporting it or building
/// the reserved route; the gate comparison itself uses the full value.
#[must_use]
pub fn truncate_declared_version(value: &str) -> String {
    match value.char_indices().nth(DECLARED_VERSION_MAX_CHARS) {
        Some((at, _)) => format!("{}...", &value[..at]),
        None => value.to_owned(),
    }
}

// ---------------------------------------------------------------------------------------------
// Errors
// ---------------------------------------------------------------------------------------------

/// What a handler returns on failure. It triggers the retry and dead-letter path; its message and
/// type name are recorded in `dead_letter.error` and `dead_letter.exception`.
///
/// Any `std::error::Error` converts into it with `?`; [`HandlerError::msg`] builds one from text.
#[derive(Debug, Clone)]
pub struct HandlerError {
    message: String,
    exception: String,
}

impl HandlerError {
    /// A failure with a plain message.
    pub fn msg(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            exception: "babelqueue::HandlerError".to_owned(),
        }
    }

    /// The failure message.
    #[must_use]
    pub fn message(&self) -> &str {
        &self.message
    }

    /// The failure type name.
    #[must_use]
    pub fn exception(&self) -> &str {
        &self.exception
    }

    fn cause(&self) -> FailureCause {
        FailureCause::new(self.message.clone(), self.exception.clone())
    }
}

impl fmt::Display for HandlerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl<E: Error + Send + Sync + 'static> From<E> for HandlerError {
    fn from(error: E) -> Self {
        Self {
            message: error.to_string(),
            exception: crate::dlq::public_type_name::<E>(),
        }
    }
}

/// Why a publish failed.
#[derive(Debug)]
#[non_exhaustive]
pub enum PublishError {
    /// The envelope could not be built or encoded; nothing reached the transport.
    Encode(EncodeError),
    /// The transport rejected the publish.
    Transport(TransportError),
}

impl fmt::Display for PublishError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Encode(e) => write!(f, "babelqueue: publish: {e}"),
            Self::Transport(e) => write!(f, "babelqueue: publish: {e}"),
        }
    }
}

impl Error for PublishError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Encode(e) => Some(e),
            Self::Transport(e) => Some(e),
        }
    }
}

impl From<EncodeError> for PublishError {
    fn from(e: EncodeError) -> Self {
        Self::Encode(e)
    }
}

impl From<TransportError> for PublishError {
    fn from(e: TransportError) -> Self {
        Self::Transport(e)
    }
}

// ---------------------------------------------------------------------------------------------
// Options and hooks
// ---------------------------------------------------------------------------------------------

/// What happens to a message whose URN has no handler.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum UnknownUrnStrategy {
    /// Treat it as a failure: retry up to [`App::max_attempts`], then dead-letter or drop (the
    /// default).
    #[default]
    Fail,
    /// Acknowledge and drop it.
    Delete,
    /// Return it to the queue (after [`App::unknown_urn_release_delay`] on a [`Releaser`]) so a
    /// worker that has a handler can take it.
    Release,
    /// Write it to the dead-letter queue at once, with reason `unknown_urn`. With dead-lettering
    /// off ([`App::dead_letter`]) nothing is ever written: the message is acknowledged and dropped
    /// with a warning (a terminal drop, reason `dead_letter_disabled`, ADR-0044).
    DeadLetter,
}

impl UnknownUrnStrategy {
    /// The configuration name: `fail`, `delete`, `release` or `dead_letter`.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Fail => "fail",
            Self::Delete => "delete",
            Self::Release => "release",
            Self::DeadLetter => "dead_letter",
        }
    }
}

impl FromStr for UnknownUrnStrategy {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "fail" => Ok(Self::Fail),
            "delete" => Ok(Self::Delete),
            "release" => Ok(Self::Release),
            "dead_letter" => Ok(Self::DeadLetter),
            other => Err(format!(
                "unknown strategy {other:?}: expected fail, delete, release or dead_letter"
            )),
        }
    }
}

/// One dead-letter the runtime itself carried out and confirmed, as reported to the
/// [`App::on_dead_letter`] hook (ADR-0039 section 5.1).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct DeadLetterEvent {
    /// The source queue: `meta.queue` of the message when it has one, else the delivery's queue.
    pub queue: String,
    /// The dead-letter queue the record was written to.
    pub dead_letter_queue: String,
    /// The `dead_letter.reason` written into the record (`failed`, `unknown_urn`, `poison`), or
    /// `None` for a raw version-gated body, which carries no block.
    pub reason: Option<String>,
}

/// Why the runtime ended a message itself with the dead-letter queue off (ADR-0044 decision 2).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum TerminalDropReason {
    /// A handler failure (or a poison body on a bounded retry path) reached the attempt cap.
    Exhausted,
    /// An unknown URN under [`UnknownUrnStrategy::Fail`] reached the attempt cap.
    UnknownUrn,
    /// The runtime was to dead-letter the message ([`UnknownUrnStrategy::DeadLetter`], a version-gated
    /// delivery) but dead-lettering is off.
    DeadLetterDisabled,
}

impl TerminalDropReason {
    /// The `reason` log field: `exhausted`, `unknown_urn` or `dead_letter_disabled`.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Exhausted => "exhausted",
            Self::UnknownUrn => "unknown_urn",
            Self::DeadLetterDisabled => "dead_letter_disabled",
        }
    }
}

/// One terminal drop: the runtime itself acknowledged a message that was not handled and is kept
/// nowhere, because dead-lettering is off (ADR-0044 decision 1). Reported to
/// [`App::on_terminal_drop`] exactly once per drop.
///
/// Its [`Display`](fmt::Display) form is the warning record: `reason=… meta_id=… trace_id=…
/// queue=…`, then `attempts=…` when the counted attempts are known.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct TerminalDropEvent {
    /// Why the message was dropped.
    pub reason: TerminalDropReason,
    /// The envelope's `meta.id`; empty when the body is not an envelope.
    pub meta_id: String,
    /// The envelope's `trace_id`; empty when the body is not an envelope.
    pub trace_id: String,
    /// The queue the delivery came from.
    pub queue: String,
    /// The counted attempts (ADR-0036 decision 8) when known.
    pub attempts: Option<u64>,
}

impl fmt::Display for TerminalDropEvent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "terminal drop: reason={} meta_id={} trace_id={} queue={}",
            self.reason.as_str(),
            self.meta_id,
            self.trace_id,
            self.queue
        )?;
        match self.attempts {
            Some(attempts) => write!(f, " attempts={attempts}"),
            None => Ok(()),
        }
    }
}

type ErrorHook = Arc<dyn Fn(&Delivery, &(dyn Error + 'static)) + Send + Sync>;
type WarningHook = Arc<dyn Fn(&Delivery, &str) + Send + Sync>;
type DeadLetterHook = Arc<dyn Fn(&DeadLetterEvent) + Send + Sync>;
type TerminalDropHook = Arc<dyn Fn(&TerminalDropEvent) + Send + Sync>;

#[derive(Default)]
struct Hooks {
    ack_error: Option<ErrorHook>,
    release_error: Option<ErrorHook>,
    dead_letter_error: Option<ErrorHook>,
    warning: Option<WarningHook>,
    dead_letter: Option<DeadLetterHook>,
    terminal_drop: Option<TerminalDropHook>,
}

/// `(meta.id, trace_id)` of an envelope, for the terminal-drop record.
fn envelope_identity(env: &Envelope) -> (String, String) {
    (env.meta().id().to_owned(), env.trace_id().to_owned())
}

/// `(meta.id, trace_id)` of a raw body when it still decodes to an envelope (a partial decode
/// counts), empty strings otherwise: a body that is not an envelope has no identity to log.
fn body_identity(body: &[u8]) -> (String, String) {
    match decode(body) {
        Ok(decoded) => envelope_identity(decoded.envelope()),
        Err(e) => e
            .partial()
            .map(|partial| envelope_identity(partial.envelope()))
            .unwrap_or_default(),
    }
}

/// Runs a user hook, discarding a panic so a misbehaving hook never changes how the message is
/// settled or stops the consume loop.
fn guarded(f: impl FnOnce()) {
    let _ = catch_unwind(AssertUnwindSafe(f));
}

// ---------------------------------------------------------------------------------------------
// Optional transport capabilities
// ---------------------------------------------------------------------------------------------

type PublishHeadersFn<T> = for<'a> fn(
    &'a T,
    &'a str,
    &'a [u8],
    &'a HashMap<String, String>,
) -> BoxFuture<'a, Result<(), TransportError>>;
type ReleaseFn<T> =
    for<'a> fn(&'a T, &'a Delivery, Duration) -> BoxFuture<'a, Result<(), ReleaseError>>;
type DeadLetterFn<T> =
    for<'a> fn(&'a T, &'a Delivery, &'a str, &'a [u8]) -> BoxFuture<'a, Result<(), TransportError>>;

struct Capabilities<T> {
    publish_with_headers: Option<PublishHeadersFn<T>>,
    release: Option<ReleaseFn<T>>,
    release_for_retry: Option<ReleaseFn<T>>,
    dead_letter: Option<DeadLetterFn<T>>,
}

impl<T> Default for Capabilities<T> {
    fn default() -> Self {
        Self {
            publish_with_headers: None,
            release: None,
            release_for_retry: None,
            dead_letter: None,
        }
    }
}

fn publish_with_headers_via<'a, T: HeaderPublisher>(
    transport: &'a T,
    queue: &'a str,
    body: &'a [u8],
    headers: &'a HashMap<String, String>,
) -> BoxFuture<'a, Result<(), TransportError>> {
    Box::pin(transport.publish_with_headers(queue, body, headers))
}

fn release_via<'a, T: Releaser>(
    transport: &'a T,
    delivery: &'a Delivery,
    delay: Duration,
) -> BoxFuture<'a, Result<(), ReleaseError>> {
    Box::pin(transport.release(delivery, delay))
}

fn release_for_retry_via<'a, T: Releaser>(
    transport: &'a T,
    delivery: &'a Delivery,
    delay: Duration,
) -> BoxFuture<'a, Result<(), ReleaseError>> {
    Box::pin(transport.release_for_retry(delivery, delay))
}

fn dead_letter_via<'a, T: DeadLetterSettler>(
    transport: &'a T,
    delivery: &'a Delivery,
    dlq_queue: &'a str,
    body: &'a [u8],
) -> BoxFuture<'a, Result<(), TransportError>> {
    Box::pin(transport.dead_letter(delivery, dlq_queue, body))
}

// ---------------------------------------------------------------------------------------------
// App
// ---------------------------------------------------------------------------------------------

/// The runtime: publishes messages and consumes them by URN over a [`Transport`].
///
/// ```
/// use std::sync::Arc;
/// use babelqueue::{App, Envelope, Delivery, HandlerError, InMemoryTransport};
///
/// # fn main() { futures_lite_block_on(async {
/// let mut app = App::new(InMemoryTransport::new()).queue("orders");
/// app.handle("urn:babel:orders:created", |env: Arc<Envelope>, _: Arc<Delivery>| async move {
///     let order: serde_json::Value = env.data()?;
///     assert_eq!(order["order_id"], 1042);
///     Ok::<(), HandlerError>(())
/// });
/// app.publish("urn:babel:orders:created", &serde_json::json!({"order_id": 1042})).await.unwrap();
/// assert_eq!(app.drain("orders", 0).await.unwrap(), 1);
/// # }); }
/// # fn futures_lite_block_on<F: std::future::Future>(f: F) -> F::Output {
/// #     let mut f = std::pin::pin!(f);
/// #     let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
/// #     loop { if let std::task::Poll::Ready(v) = f.as_mut().poll(&mut cx) { return v; } }
/// # }
/// ```
pub struct App<T: Transport> {
    transport: T,
    queue: String,
    unknown_urn: UnknownUrnStrategy,
    max_attempts: u64,
    dead_letter: bool,
    dead_letter_queue: Option<String>,
    dead_letter_suffix: String,
    poll_timeout: Duration,
    backoff: Backoff,
    unknown_urn_delay: Duration,
    hooks: Hooks,
    handlers: HashMap<String, Handler>,
    capabilities: Capabilities<T>,
}

impl<T: Transport> App<T> {
    /// A runtime over `transport`: default queue `default`, [`UnknownUrnStrategy::Fail`], 3
    /// attempts, no dead-lettering, DLQ suffix `.dlq`, a 1 s poll timeout and no backoff.
    #[must_use]
    pub fn new(transport: T) -> Self {
        Self {
            transport,
            queue: "default".to_owned(),
            unknown_urn: UnknownUrnStrategy::Fail,
            max_attempts: 3,
            dead_letter: false,
            dead_letter_queue: None,
            dead_letter_suffix: ".dlq".to_owned(),
            poll_timeout: Duration::from_secs(1),
            backoff: Backoff::default(),
            unknown_urn_delay: Duration::ZERO,
            hooks: Hooks::default(),
            handlers: HashMap::new(),
            capabilities: Capabilities::default(),
        }
    }

    /// Sets the queue `publish`, `run` use when none is given (default `default`).
    #[must_use]
    pub fn queue(mut self, queue: impl Into<String>) -> Self {
        self.queue = queue.into();
        self
    }

    /// Sets how many delivery attempts a message gets before it is dead-lettered or dropped
    /// (default 3).
    #[must_use]
    pub fn max_attempts(mut self, attempts: u64) -> Self {
        self.max_attempts = attempts;
        self
    }

    /// Sets what happens to a message whose URN has no handler.
    #[must_use]
    pub fn unknown_urn_strategy(mut self, strategy: UnknownUrnStrategy) -> Self {
        self.unknown_urn = strategy;
        self
    }

    /// Turns on routing of exhausted and failed messages to a dead-letter queue. Off (the default),
    /// nothing is ever written to one: what cannot be kept is dropped with a warning
    /// ([`App::on_terminal_drop`]).
    #[must_use]
    pub fn dead_letter(mut self, enabled: bool) -> Self {
        self.dead_letter = enabled;
        self
    }

    /// Overrides the dead-letter queue name (default: the source queue plus the suffix).
    #[must_use]
    pub fn dead_letter_queue(mut self, queue: impl Into<String>) -> Self {
        self.dead_letter_queue = Some(queue.into());
        self
    }

    /// Sets the suffix appended to the source queue to name its dead-letter queue (default `.dlq`).
    #[must_use]
    pub fn dead_letter_suffix(mut self, suffix: impl Into<String>) -> Self {
        self.dead_letter_suffix = suffix.into();
        self
    }

    /// Sets how long [`Transport::pop`] may wait each iteration (default 1 s). A shutdown is
    /// noticed between polls, so this bounds the shutdown latency of a blocking transport.
    #[must_use]
    pub fn poll_timeout(mut self, timeout: Duration) -> Self {
        self.poll_timeout = timeout;
        self
    }

    /// Sets the retry backoff (default none). It takes effect on a transport registered with
    /// [`App::with_releaser`]; any other transport re-publishes the retry at once.
    #[must_use]
    pub fn backoff(mut self, backoff: Backoff) -> Self {
        self.backoff = backoff;
        self
    }

    /// Sets the redelivery delay of [`UnknownUrnStrategy::Release`] (default 0). Like
    /// [`App::backoff`], it takes effect on a [`Releaser`].
    #[must_use]
    pub fn unknown_urn_release_delay(mut self, delay: Duration) -> Self {
        self.unknown_urn_delay = delay;
        self
    }

    /// Observes a failed acknowledgement. An ack failure is never treated as a handler failure: a
    /// message whose handler succeeded is not retried because its ack failed (the broker redelivers
    /// it when the reservation lapses, which consumer-side idempotency absorbs).
    #[must_use]
    pub fn on_ack_error(
        mut self,
        hook: impl Fn(&Delivery, &(dyn Error + 'static)) + Send + Sync + 'static,
    ) -> Self {
        self.hooks.ack_error = Some(Arc::new(hook));
        self
    }

    /// Observes a failed in-place release or a failed retry re-publish. A failed release still
    /// counts as handled: the message is neither re-published nor acked, and the broker redelivers
    /// it when its reservation lapses. A failed re-publish leaves the message unacknowledged.
    #[must_use]
    pub fn on_release_error(
        mut self,
        hook: impl Fn(&Delivery, &(dyn Error + 'static)) + Send + Sync + 'static,
    ) -> Self {
        self.hooks.release_error = Some(Arc::new(hook));
        self
    }

    /// Observes a failed dead-letter write (the publish to the DLQ, or the record's encoding). The
    /// message is never acknowledged: it stays with the broker, which redelivers it when its
    /// reservation lapses.
    #[must_use]
    pub fn on_dead_letter_error(
        mut self,
        hook: impl Fn(&Delivery, &(dyn Error + 'static)) + Send + Sync + 'static,
    ) -> Self {
        self.hooks.dead_letter_error = Some(Arc::new(hook));
        self
    }

    /// Observes each dead-letter the runtime carried out and confirmed (ADR-0039 section 5.1). It is
    /// not called when the write fails, when the broker dead-letters on its own, or when
    /// dead-lettering is off and the message is dropped.
    #[must_use]
    pub fn on_dead_letter(
        mut self,
        hook: impl Fn(&DeadLetterEvent) + Send + Sync + 'static,
    ) -> Self {
        self.hooks.dead_letter = Some(Arc::new(hook));
        self
    }

    /// Observes each terminal drop (ADR-0044): a message the runtime acknowledged although it was
    /// not handled, because dead-lettering is off ([`App::dead_letter`]) and the retries are used up
    /// or the strategy was to dead-letter it. It is the warning log of the contract: the core has
    /// no logger, so the hook is where a service writes it. Without a hook the runtime writes the
    /// event (`babelqueue: ` plus its [`Display`](fmt::Display) form) to standard error, so a drop is
    /// never silent. A message dropped by [`UnknownUrnStrategy::Delete`] is the operator's choice and
    /// is not reported.
    #[must_use]
    pub fn on_terminal_drop(
        mut self,
        hook: impl Fn(&TerminalDropEvent) + Send + Sync + 'static,
    ) -> Self {
        self.hooks.terminal_drop = Some(Arc::new(hook));
        self
    }

    /// Observes the non-fatal findings of a decode (a dropped forbidden key, ADR-0031 (c)). The
    /// core has no logger, so they are handed to this hook, before the poison check: a message about
    /// to be dead-lettered is the one whose producer most needs to hear about them.
    #[must_use]
    pub fn on_warning(mut self, hook: impl Fn(&Delivery, &str) + Send + Sync + 'static) -> Self {
        self.hooks.warning = Some(Arc::new(hook));
        self
    }

    /// Registers `handler` as the consumer of `urn` (the last registration wins).
    ///
    /// The handler gets the decoded [`Envelope`] and the [`Delivery`] it came with, both shared
    /// (`Arc`), and returns `Ok` to acknowledge or an error to take the retry and dead-letter path.
    /// A panic is caught and treated as an error. `data` is parsed lazily: `env.data::<Order>()`.
    pub fn handle<F, Fut>(&mut self, urn: impl Into<String>, handler: F)
    where
        F: Fn(Arc<Envelope>, Arc<Delivery>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), HandlerError>> + Send + 'static,
    {
        let handler: Handler = Arc::new(move |env, delivery| Box::pin(handler(env, delivery)));
        self.handlers.insert(urn.into(), handler);
    }

    /// The queue `publish` and `run` use when none is given.
    #[must_use]
    pub fn default_queue(&self) -> &str {
        &self.queue
    }

    /// The underlying transport.
    #[must_use]
    pub fn transport(&self) -> &T {
        &self.transport
    }

    // ----- publishing -------------------------------------------------------------------------

    /// Builds the canonical envelope for `(urn, data)` on the default queue and publishes it,
    /// returning the message id (`meta.id`).
    ///
    /// # Errors
    ///
    /// [`PublishError::Encode`] when the envelope cannot be built (nothing reaches the transport),
    /// [`PublishError::Transport`] when the transport rejects it.
    pub async fn publish<D: Serialize + ?Sized>(
        &self,
        urn: &str,
        data: &D,
    ) -> Result<String, PublishError> {
        let opts = MakeOptions::new().queue(self.queue.clone());
        let env = self.publish_with(urn, data, opts, &HashMap::new()).await?;
        Ok(env.meta().id().to_owned())
    }

    /// Like [`App::publish`] with explicit [`MakeOptions`] (the target queue, a trace to continue,
    /// `meta` extensions) and out-of-band transport `headers` (a W3C `traceparent` for cross-hop
    /// span linkage, ADR-0028), returning the envelope it published. The headers ride beside the
    /// envelope on the transport's per-message metadata channel; the envelope is never touched.
    ///
    /// Headers are propagated when the transport was registered with
    /// [`App::with_header_publisher`] and `headers` is not empty; otherwise this is a plain publish.
    ///
    /// # Errors
    ///
    /// As [`App::publish`].
    pub async fn publish_with<D: Serialize + ?Sized>(
        &self,
        urn: &str,
        data: &D,
        opts: MakeOptions,
        headers: &HashMap<String, String>,
    ) -> Result<Envelope, PublishError> {
        let env = make(urn, data, opts)?;
        let body = env.encode()?;
        match self.capabilities.publish_with_headers {
            Some(publish) if !headers.is_empty() => {
                publish(&self.transport, env.meta().queue(), &body, headers).await?;
            }
            _ => self.transport.publish(env.meta().queue(), &body).await?,
        }
        Ok(env)
    }

    // ----- consuming --------------------------------------------------------------------------

    /// Consumes the default queue until `shutdown` resolves. See [`App::consume`].
    ///
    /// # Errors
    ///
    /// The first [`TransportError`] from [`Transport::pop`].
    pub async fn run<S: Future<Output = ()>>(&self, shutdown: S) -> Result<(), TransportError> {
        self.consume(&self.queue, shutdown).await
    }

    /// Processes messages from `queue` until `shutdown` resolves, then returns `Ok`. A single bad
    /// message never stops the loop: it is retried or dead-lettered. `shutdown` is checked between
    /// pops (it is polled with a no-op waker), so it is observed within one poll timeout.
    ///
    /// Run one consume loop per queue per task. The loop yields to the executor only through the
    /// transport: a transport whose `pop` never returns `Pending` (a polling or busy one) would
    /// starve a single-threaded executor and the task that triggers `shutdown`.
    /// [`InMemoryTransport`](crate::InMemoryTransport) yields once on an empty queue for that
    /// reason.
    ///
    /// # Errors
    ///
    /// The first [`TransportError`] from [`Transport::pop`]; the loop does not retry a failing
    /// transport, the caller decides (reconnect, back off, exit).
    pub async fn consume<S: Future<Output = ()>>(
        &self,
        queue: &str,
        shutdown: S,
    ) -> Result<(), TransportError> {
        let mut shutdown = pin!(shutdown);
        loop {
            if is_ready(shutdown.as_mut()) {
                return Ok(());
            }
            if let Some(delivery) = self.transport.pop(queue, self.poll_timeout).await? {
                self.dispatch(delivery).await;
            }
        }
    }

    /// Processes up to `max` messages from `queue` and returns the count, stopping early when the
    /// queue is empty. With `max == 0` it drains until empty. Useful for tests and one-shot workers.
    ///
    /// # Errors
    ///
    /// The first [`TransportError`] from [`Transport::pop`].
    pub async fn drain(&self, queue: &str, max: usize) -> Result<usize, TransportError> {
        let mut processed = 0;
        while max == 0 || processed < max {
            let Some(delivery) = self.transport.pop(queue, self.poll_timeout).await? else {
                break;
            };
            self.dispatch(delivery).await;
            processed += 1;
        }
        Ok(processed)
    }

    /// Runs one already-reserved `delivery` through the consumer path: decode, route by URN, handler,
    /// then ack, retry, dead-letter or terminal drop. [`App::consume`] and [`App::drain`] do exactly
    /// this for each message they pop; call it when a caller owns the polling (a custom loop, a
    /// test that reserves on the transport itself).
    pub async fn process(&self, delivery: Delivery) {
        self.dispatch(delivery).await;
    }

    async fn dispatch(&self, delivery: Delivery) {
        // A version-gated delivery can never be handled by any registered handler and a retry cannot
        // change that: it is dead-lettered directly, before the body is decoded.
        if delivery
            .route_urn
            .as_deref()
            .is_some_and(|r| r.starts_with(UNSUPPORTED_SCHEMA_ROUTE_PREFIX))
        {
            self.settle_version_gated(&delivery).await;
            return;
        }
        // A delivery the transport classified as poison is dead-lettered with its body untouched,
        // whatever decode would make of it: no handler and no retry may run for it.
        if delivery.poison {
            let cause = match decode(&delivery.body) {
                Ok(decoded) => unsupported_schema_cause(decoded.envelope()),
                Err(e) if e.is_no_identity() => None,
                Err(e) => Some(decode_cause(&e)),
            };
            self.settle_raw_poison(&delivery, cause.as_ref()).await;
            return;
        }

        // A blank routing override (an empty header value) names nothing: it is no override, and the
        // body's own URN routes the message.
        let route = delivery.route_urn.as_deref().filter(|r| !is_blank_ascii(r));
        let mut env = match decode(&delivery.body) {
            Ok(decoded) => {
                self.warn_all(&delivery, decoded.warnings());
                decoded.into_envelope()
            }
            // ADR-0032 section 6: a body with no valid job or urn alias is poison. The one
            // exception is a delivery whose transport supplied the identity out of band
            // (`route_urn`): the body is not rewritten and the override names the handler.
            Err(e) if e.is_no_identity() && route.is_some() => {
                let partial = e
                    .partial()
                    .map(|d| (d.envelope().clone(), d.warnings().to_vec()));
                let Some((env, warnings)) = partial else {
                    return self.route_poison(&delivery, decode_cause(&e)).await;
                };
                self.warn_all(&delivery, &warnings);
                env
            }
            Err(e) => {
                if let Some(partial) = e.partial() {
                    self.warn_all(&delivery, partial.warnings());
                }
                self.route_poison(&delivery, decode_cause(&e)).await;
                return;
            }
        };
        // message-envelope.md section 8 rule 2 / error-handling.md section 7: an envelope whose
        // `meta.schema_version` this SDK does not support is poison. No handler runs for it and a
        // retry cannot change the verdict.
        if let Some(cause) = unsupported_schema_cause(&env) {
            self.route_poison(&delivery, cause).await;
            return;
        }
        // The broker's own delivery count is a floor for attempts: an in-place release does not
        // rewrite the body, so without it such a message would never reach `max_attempts`.
        let native = delivery.delivery_count.saturating_sub(1);
        if native > env.attempts() {
            env.set_attempts(native);
        }
        let urn = route.map_or_else(|| env.urn().to_owned(), str::to_owned);
        if is_blank_ascii(&urn) {
            let cause =
                FailureCause::new("babelqueue: the message names no URN", "babelqueue::Poison");
            self.route_poison(&delivery, cause).await;
            return;
        }
        let Some(handler) = self.handlers.get(&urn) else {
            self.route_unknown(&delivery, &urn, env).await;
            return;
        };

        let shared_env = Arc::new(env);
        let shared_delivery = Arc::new(delivery);
        let outcome = call_handler(
            handler,
            Arc::clone(&shared_env),
            Arc::clone(&shared_delivery),
        )
        .await;
        let delivery = &*shared_delivery;
        match outcome {
            Ok(()) => self.ack(delivery).await,
            Err(failure) => {
                let env = Arc::try_unwrap(shared_env).unwrap_or_else(|shared| (*shared).clone());
                self.retry_or_dead_letter(delivery, env, &failure.cause(), false)
                    .await;
            }
        }
    }

    fn warn_all(&self, delivery: &Delivery, warnings: &[String]) {
        if let Some(hook) = &self.hooks.warning {
            for warning in warnings {
                guarded(|| hook(delivery, warning));
            }
        }
    }

    async fn ack(&self, delivery: &Delivery) {
        if let Err(e) = self.transport.ack(delivery).await {
            if let Some(hook) = &self.hooks.ack_error {
                guarded(|| hook(delivery, &e));
            }
        }
    }

    /// Acknowledges `delivery` unless a gated operation already settled it.
    async fn settle(&self, delivery: &Delivery, settled: bool) {
        if !settled {
            self.ack(delivery).await;
        }
    }

    // ----- failure routing --------------------------------------------------------------------

    /// A body that does not decode (or has no identity and no routing override). No handler can
    /// ever be registered for it, so only the unknown-URN strategies that make sense apply: with
    /// dead-lettering on (and not [`UnknownUrnStrategy::Delete`]) it is never retried (a retry could
    /// only re-publish a body that cannot be re-encoded) and is written to the DLQ with its original
    /// bytes preserved; `Delete` drops it. With dead-lettering off there is nowhere to put it (not
    /// even under [`UnknownUrnStrategy::DeadLetter`], which then drops with a warning, ADR-0044): it
    /// is released in place while the broker's delivery count stays under `max_attempts` (on a
    /// [`Releaser`]), then dropped with a warning (`exhausted`). A transport that cannot release it
    /// (no `Releaser`, or [`ReleaseError::Unsupported`]) drops it at once with `dead_letter_disabled`.
    async fn route_poison(&self, delivery: &Delivery, cause: FailureCause) {
        if self.unknown_urn == UnknownUrnStrategy::Delete {
            self.ack(delivery).await;
            return;
        }
        if self.dead_letter {
            self.settle_raw_poison(delivery, Some(&cause)).await;
            return;
        }
        let (meta_id, trace_id) = body_identity(&delivery.body);
        let counted = (delivery.delivery_count > 0).then_some(delivery.delivery_count);
        if self.unknown_urn == UnknownUrnStrategy::DeadLetter {
            self.terminal_drop(
                delivery,
                TerminalDropReason::DeadLetterDisabled,
                (meta_id, trace_id),
                counted,
            )
            .await;
            return;
        }
        let seen = delivery.delivery_count.max(1);
        if seen < self.max_attempts {
            if self
                .release_for_retry(delivery, self.backoff.delay(seen))
                .await
            {
                return;
            }
            // Attempts remain, but this transport cannot hand the body back (no `Releaser`, or a
            // release that answers `Unsupported`, as a body that does not decode does on RabbitMQ):
            // nothing can retry it and there is no DLQ to keep it in. That is the contract's
            // `dead_letter_disabled` (error-handling section 6.1), not an exhausted retry.
            self.terminal_drop(
                delivery,
                TerminalDropReason::DeadLetterDisabled,
                (meta_id, trace_id),
                counted,
            )
            .await;
            return;
        }
        self.terminal_drop(
            delivery,
            TerminalDropReason::Exhausted,
            (meta_id, trace_id),
            counted,
        )
        .await;
    }

    /// Ends `delivery` for good with dead-lettering off: one warning (the [`App::on_terminal_drop`]
    /// hook, else standard error), then the ack that removes it from the queue.
    async fn terminal_drop(
        &self,
        delivery: &Delivery,
        reason: TerminalDropReason,
        (meta_id, trace_id): (String, String),
        attempts: Option<u64>,
    ) {
        let event = TerminalDropEvent {
            reason,
            meta_id,
            trace_id,
            queue: delivery.queue.clone(),
            attempts,
        };
        match &self.hooks.terminal_drop {
            Some(hook) => guarded(|| hook(&event)),
            None => eprintln!("babelqueue: {event}"),
        }
        self.ack(delivery).await;
    }

    /// Dead-letters an undecodable body without retrying it: the record follows ADR-0035
    /// (spliced when the body is a strict JSON object, otherwise wrapped), acknowledged only after
    /// the DLQ write succeeded.
    async fn settle_raw_poison(&self, delivery: &Delivery, cause: Option<&FailureCause>) {
        let attempts = delivery.delivery_count.saturating_sub(1);
        let record = poison_dead_letter_body(&delivery.body, &delivery.queue, attempts, cause);
        match self
            .dead_letter_raw(delivery, &record, Some("poison"), &delivery.queue)
            .await
        {
            Ok(settled) => self.settle(delivery, settled).await,
            Err(e) => self.leave_dead_letter_unsettled(delivery, &e),
        }
    }

    /// Settles a version-gated delivery without retrying it and without ever running a handler: it
    /// is acknowledged (dropped) under [`UnknownUrnStrategy::Delete`], dead-lettered when
    /// dead-lettering is on and otherwise acknowledged and dropped with a warning (ADR-0044
    /// decision 4: nothing is ever written with dead-lettering off, whatever the strategy). The DLQ
    /// record is the raw body, byte-identical to the incoming one:
    /// an unknown schema is never best-effort parsed or re-encoded, so no `dead_letter` block is
    /// added.
    async fn settle_version_gated(&self, delivery: &Delivery) {
        if self.unknown_urn == UnknownUrnStrategy::Delete {
            self.ack(delivery).await;
            return;
        }
        if !self.dead_letter {
            self.terminal_drop(
                delivery,
                TerminalDropReason::DeadLetterDisabled,
                body_identity(&delivery.body),
                None,
            )
            .await;
            return;
        }
        match self
            .dead_letter_raw(delivery, &delivery.body, None, &delivery.queue)
            .await
        {
            Ok(settled) => self.settle(delivery, settled).await,
            Err(e) => self.leave_dead_letter_unsettled(delivery, &e),
        }
    }

    async fn route_unknown(&self, delivery: &Delivery, urn: &str, env: Envelope) {
        match self.unknown_urn {
            UnknownUrnStrategy::Delete => self.ack(delivery).await,
            UnknownUrnStrategy::Release => {
                if self.release(delivery, self.unknown_urn_delay).await {
                    return;
                }
                match self
                    .transport
                    .publish(&delivery.queue, &delivery.body)
                    .await
                {
                    Ok(()) => self.ack(delivery).await,
                    Err(e) => self.leave_republish_unsettled(delivery, &e),
                }
            }
            // The immediate dead-letter (dead-lettering on) carries no cause (`error` and `exception` are `null`), like the
            // Go and Python SDKs; only the retry path (`fail`) records one.
            UnknownUrnStrategy::DeadLetter => {
                if self.dead_letter {
                    self.dead_letter_message(delivery, env, "unknown_urn", None)
                        .await;
                } else {
                    self.terminal_drop(
                        delivery,
                        TerminalDropReason::DeadLetterDisabled,
                        envelope_identity(&env),
                        // The counted attempts (ADR-0036 decision 8): the reconciled counter plus
                        // this delivery, as on the retry path.
                        Some(env.attempts().saturating_add(1)),
                    )
                    .await;
                }
            }
            UnknownUrnStrategy::Fail => {
                let cause = unknown_urn_cause(urn);
                self.retry_or_dead_letter(delivery, env, &cause, true).await;
            }
        }
    }

    async fn retry_or_dead_letter(
        &self,
        delivery: &Delivery,
        mut env: Envelope,
        cause: &FailureCause,
        unknown_urn: bool,
    ) {
        env.increment_attempts();
        if env.attempts() < self.max_attempts {
            // A releaser redelivers the original in place; the broker's own delivery count then
            // carries the incremented attempt (no re-publish, no ack).
            if self
                .release_for_retry(delivery, self.backoff.delay(env.attempts()))
                .await
            {
                return;
            }
            let published = match env.encode() {
                Ok(body) => self
                    .transport
                    .publish(&delivery.queue, &body)
                    .await
                    .map_err(|e| Box::new(e) as Box<dyn Error + Send + Sync>),
                Err(e) => Err(Box::new(e) as Box<dyn Error + Send + Sync>),
            };
            match published {
                Ok(()) => self.ack(delivery).await,
                Err(e) => self.leave_republish_unsettled(delivery, &*e),
            }
            return;
        }
        if self.dead_letter {
            let reason = if unknown_urn { "unknown_urn" } else { "failed" };
            self.dead_letter_message(delivery, env, reason, Some(cause))
                .await;
            return;
        }
        // Retries exhausted and no dead-letter configured: a terminal drop (ack so it leaves the
        // queue, and say so, ADR-0044).
        let reason = if unknown_urn {
            TerminalDropReason::UnknownUrn
        } else {
            TerminalDropReason::Exhausted
        };
        self.terminal_drop(
            delivery,
            reason,
            envelope_identity(&env),
            Some(env.attempts()),
        )
        .await;
    }

    async fn dead_letter_message(
        &self,
        delivery: &Delivery,
        env: Envelope,
        reason: &str,
        cause: Option<&FailureCause>,
    ) {
        // `dead_letter.original_queue` is wire data: `meta.queue` when non-empty, else the
        // delivery's queue. The event's queue is not wire data: a blank `meta.queue` names no
        // queue, so the delivery's own stands in.
        let meta_queue = env.meta().queue().to_owned();
        let original_queue = if meta_queue.is_empty() {
            delivery.queue.clone()
        } else {
            meta_queue.clone()
        };
        let event_queue = if is_blank_ascii(&meta_queue) {
            delivery.queue.clone()
        } else {
            meta_queue
        };
        let attempts = env.attempts();
        let annotated = annotate(env, reason, &original_queue, attempts, cause);
        let body = match annotated.encode() {
            Ok(body) => body,
            Err(e) => {
                self.leave_dead_letter_unsettled(delivery, &e);
                return;
            }
        };
        match self
            .dead_letter_raw(delivery, &body, Some(reason), &event_queue)
            .await
        {
            Ok(settled) => self.settle(delivery, settled).await,
            Err(e) => self.leave_dead_letter_unsettled(delivery, &e),
        }
    }

    /// Writes `body` to the dead-letter queue of `delivery`. With a [`DeadLetterSettler`] it is one
    /// gated step that also settles the delivery (`Ok(true)`: the caller must not ack); otherwise
    /// the body is published and the caller acks. After a confirmed write it notifies the
    /// [`App::on_dead_letter`] hook; a failed write notifies nothing.
    async fn dead_letter_raw(
        &self,
        delivery: &Delivery,
        body: &[u8],
        reason: Option<&str>,
        source_queue: &str,
    ) -> Result<bool, TransportError> {
        let target = self.dead_letter_target(delivery);
        let settled = if let Some(settle) = self.capabilities.dead_letter {
            settle(&self.transport, delivery, &target, body).await?;
            true
        } else {
            self.transport.publish(&target, body).await?;
            false
        };
        if let Some(hook) = &self.hooks.dead_letter {
            let event = DeadLetterEvent {
                queue: source_queue.to_owned(),
                dead_letter_queue: target,
                reason: reason.map(str::to_owned),
            };
            guarded(|| hook(&event));
        }
        Ok(settled)
    }

    fn dead_letter_target(&self, delivery: &Delivery) -> String {
        self.dead_letter_queue
            .clone()
            .unwrap_or_else(|| format!("{}{}", delivery.queue, self.dead_letter_suffix))
    }

    /// Hands `delivery` back through the transport's in-place release. `false` only when the
    /// transport has no releaser or reports it unsupported for this message, so the caller falls
    /// back to re-publish plus ack. Any other failure is reported and still counts as handled: the
    /// message is neither re-published nor acked and the broker redelivers it when its reservation
    /// lapses (a release never deletes the message).
    async fn release(&self, delivery: &Delivery, delay: Duration) -> bool {
        self.release_via(self.capabilities.release, delivery, delay)
            .await
    }

    /// [`App::release`] for a retry under the attempt cap: it goes through
    /// [`Releaser::release_for_retry`], which a transport may treat differently from an explicit
    /// release.
    async fn release_for_retry(&self, delivery: &Delivery, delay: Duration) -> bool {
        self.release_via(self.capabilities.release_for_retry, delivery, delay)
            .await
    }

    async fn release_via(
        &self,
        release: Option<ReleaseFn<T>>,
        delivery: &Delivery,
        delay: Duration,
    ) -> bool {
        let Some(release) = release else {
            return false;
        };
        match release(&self.transport, delivery, delay).await {
            Ok(()) => true,
            Err(ReleaseError::Unsupported) => false,
            Err(e) => {
                if let Some(hook) = &self.hooks.release_error {
                    guarded(|| hook(delivery, &e));
                }
                true
            }
        }
    }

    /// A dead-letter write failed: the message is not acknowledged (acknowledging it would lose
    /// it), so it stays with the broker, and the failure is reported.
    fn leave_dead_letter_unsettled(&self, delivery: &Delivery, error: &(dyn Error + 'static)) {
        if let Some(hook) = &self.hooks.dead_letter_error {
            guarded(|| hook(delivery, error));
        }
    }

    /// A re-publish that was to replace `delivery` failed: it is not acknowledged and the failure is
    /// reported.
    fn leave_republish_unsettled(&self, delivery: &Delivery, error: &(dyn Error + 'static)) {
        if let Some(hook) = &self.hooks.release_error {
            guarded(|| hook(delivery, error));
        }
    }
}

// Capability opt-ins: each is available only for a transport that implements the trait, so what the
// runtime does is decided by what the transport offers, never by its name.

impl<T: HeaderPublisher> App<T> {
    /// Propagates out-of-band headers on [`App::publish_with`] through the transport's
    /// [`HeaderPublisher`] capability.
    #[must_use]
    pub fn with_header_publisher(mut self) -> Self {
        self.capabilities.publish_with_headers = Some(publish_with_headers_via::<T>);
        self
    }
}

impl<T: Releaser> App<T> {
    /// Retries and [`UnknownUrnStrategy::Release`] return the message to its queue in place through
    /// the transport's [`Releaser`] capability (honouring the backoff delay) instead of re-publishing
    /// a copy.
    #[must_use]
    pub fn with_releaser(mut self) -> Self {
        self.capabilities.release = Some(release_via::<T>);
        self.capabilities.release_for_retry = Some(release_for_retry_via::<T>);
        self
    }
}

impl<T: DeadLetterSettler> App<T> {
    /// Dead-letter writes go through the transport's [`DeadLetterSettler`] capability, one gated
    /// step that also settles the message.
    #[must_use]
    pub fn with_dead_letter_settler(mut self) -> Self {
        self.capabilities.dead_letter = Some(dead_letter_via::<T>);
        self
    }
}

/// Polls `future` once with a no-op waker and reports whether it resolved. The `Context` lives only
/// inside this synchronous function: a `Context` held across an `.await` would make the consume
/// future `!Send`.
fn is_ready<F: Future<Output = ()>>(future: Pin<&mut F>) -> bool {
    future
        .poll(&mut Context::from_waker(Waker::noop()))
        .is_ready()
}

fn decode_cause(error: &DecodeError) -> FailureCause {
    FailureCause::new(error.to_string(), "babelqueue::DecodeError")
}

/// The poison cause of an envelope whose `meta.schema_version` is not [`SCHEMA_VERSION`] (an absent
/// or `null` version reads as 0 and is unsupported too); `None` when the version is supported.
fn unsupported_schema_cause(env: &Envelope) -> Option<FailureCause> {
    let version = env.meta().schema_version();
    (version != i64::from(SCHEMA_VERSION)).then(|| {
        FailureCause::new(
            format!("babelqueue: unsupported meta.schema_version {version}"),
            "babelqueue::UnsupportedSchemaVersion",
        )
    })
}

fn unknown_urn_cause(urn: &str) -> FailureCause {
    FailureCause::new(
        format!("babelqueue: no handler registered for URN {urn:?}"),
        "babelqueue::UnknownUrn",
    )
}

// ---------------------------------------------------------------------------------------------
// Panic containment
// ---------------------------------------------------------------------------------------------

/// Polls a handler future inside `catch_unwind`, so a panic in any poll becomes a value.
struct CatchUnwind {
    future: HandlerFuture,
}

impl Future for CatchUnwind {
    type Output = Result<Result<(), HandlerError>, Box<dyn Any + Send>>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let future = self.future.as_mut();
        match catch_unwind(AssertUnwindSafe(|| future.poll(cx))) {
            Ok(Poll::Pending) => Poll::Pending,
            Ok(Poll::Ready(result)) => Poll::Ready(Ok(result)),
            Err(payload) => Poll::Ready(Err(payload)),
        }
    }
}

/// Calls a handler and awaits it, turning a panic (in the call or in any poll of the future) into
/// a [`HandlerError`] with exception `panic`. Without it one panicking handler would take the whole
/// worker down.
async fn call_handler(
    handler: &Handler,
    env: Arc<Envelope>,
    delivery: Arc<Delivery>,
) -> Result<(), HandlerError> {
    let handler = handler.as_ref();
    let future = match catch_unwind(AssertUnwindSafe(|| handler(env, delivery))) {
        Ok(future) => future,
        Err(payload) => return Err(panic_error(payload.as_ref())),
    };
    match (CatchUnwind { future }).await {
        Ok(result) => result,
        Err(payload) => Err(panic_error(payload.as_ref())),
    }
}

fn panic_error(payload: &(dyn Any + Send)) -> HandlerError {
    let text = payload
        .downcast_ref::<&str>()
        .map(|s| (*s).to_owned())
        .or_else(|| payload.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "non-string panic payload".to_owned());
    HandlerError {
        message: format!("handler panicked: {text}"),
        exception: "panic".to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn declared_version_is_capped_at_64_characters() {
        let long = "v".repeat(100);
        let capped = truncate_declared_version(&long);
        assert_eq!(capped, format!("{}...", "v".repeat(64)));
        assert_eq!(truncate_declared_version("2"), "2");
        let exact = "x".repeat(64);
        assert_eq!(truncate_declared_version(&exact), exact);
        let multibyte = "\u{e9}".repeat(70);
        assert_eq!(
            truncate_declared_version(&multibyte),
            format!("{}...", "\u{e9}".repeat(64))
        );
    }

    #[test]
    fn strategies_parse_by_configuration_name() {
        for s in [
            UnknownUrnStrategy::Fail,
            UnknownUrnStrategy::Delete,
            UnknownUrnStrategy::Release,
            UnknownUrnStrategy::DeadLetter,
        ] {
            assert_eq!(s.as_str().parse::<UnknownUrnStrategy>(), Ok(s));
        }
        assert!("nope".parse::<UnknownUrnStrategy>().is_err());
    }
}
