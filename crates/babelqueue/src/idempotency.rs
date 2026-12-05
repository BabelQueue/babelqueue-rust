//! Optional consumer-side dedupe keyed on `meta.id` (ADR-0022).
//!
//! [`wrap`] decorates a handler so a message whose `meta.id` was already processed is skipped
//! instead of run again. The contract is a seen-set: it answers "was this id processed?", not
//! "what did it return". It gives post-success dedupe under at-least-once delivery and idempotent
//! handlers (error-handling.md section 1); it is not exactly-once delivery and not an in-flight
//! concurrency lock. The wire envelope is never touched.

use std::collections::HashSet;
use std::error::Error;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use crate::app::{HandlerError, HandlerFuture};
use crate::envelope::Envelope;
use crate::transport::Delivery;

type BoxError = Box<dyn Error + Send + Sync + 'static>;

/// A failure of a [`Store`] (a lost connection, a rejected write).
#[derive(Debug)]
pub struct StoreError(BoxError);

impl StoreError {
    /// Wraps a client error.
    pub fn new(source: impl Into<BoxError>) -> Self {
        Self(source.into())
    }
}

impl fmt::Display for StoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "babelqueue: idempotency store: {}", self.0)
    }
}

impl Error for StoreError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(&*self.0)
    }
}

/// A pluggable record of message ids that have already been processed, keyed on the envelope's
/// `meta.id` (the canonical per-message identity, distinct from `trace_id`). The reference
/// [`InMemoryStore`] is for tests and single-process consumers; production backends (Redis, a
/// database table) implement the same three methods.
pub trait Store: Send + Sync {
    /// Whether this message id has already been processed.
    fn seen(&self, message_id: &str) -> impl Future<Output = Result<bool, StoreError>> + Send;
    /// Records this message id as processed.
    fn remember(&self, message_id: &str) -> impl Future<Output = Result<(), StoreError>> + Send;
    /// Drops a message id (manual eviction; a backend may also expire ids on its own TTL).
    fn forget(&self, message_id: &str) -> impl Future<Output = Result<(), StoreError>> + Send;
}

/// A process-local [`Store`]. It is shared by reference-counting (`Arc<InMemoryStore>`), not
/// shared across workers and not persistent: use a Redis- or database-backed store for fleets.
#[derive(Debug, Default)]
pub struct InMemoryStore {
    seen: Mutex<HashSet<String>>,
}

impl InMemoryStore {
    /// An empty store.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashSet<String>> {
        self.seen
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

impl Store for InMemoryStore {
    async fn seen(&self, message_id: &str) -> Result<bool, StoreError> {
        Ok(self.lock().contains(message_id))
    }

    async fn remember(&self, message_id: &str) -> Result<(), StoreError> {
        self.lock().insert(message_id.to_owned());
        Ok(())
    }

    async fn forget(&self, message_id: &str) -> Result<(), StoreError> {
        self.lock().remove(message_id);
        Ok(())
    }
}

/// Decorates `handler` so a message whose `meta.id` was already processed successfully is skipped.
/// It composes with the runtime's ack-on-success, retry-on-error contract:
///
/// * an already-seen id returns `Ok`, so the runtime acks it and the broker stops redelivering;
/// * a handler error leaves the id unmarked and propagates, so retry and dead-letter still apply
///   and a later delivery runs the handler again;
/// * a store error on lookup is surfaced (the message is retried once the store recovers) rather
///   than guessing the dedupe state;
/// * a message with no usable `meta.id` runs unchanged (fail open);
/// * a failed `remember` after a successful handler is ignored (the documented at-least-once
///   dual-write window: a later redelivery may reprocess).
///
/// Register the result like any handler: `app.handle(urn, idempotency::wrap(store, handler))`.
pub fn wrap<S, F, Fut>(
    store: Arc<S>,
    handler: F,
) -> impl Fn(Arc<Envelope>, Arc<Delivery>) -> HandlerFuture + Send + Sync + 'static
where
    S: Store + 'static,
    F: Fn(Arc<Envelope>, Arc<Delivery>) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<(), HandlerError>> + Send + 'static,
{
    let handler = Arc::new(handler);
    move |env: Arc<Envelope>, delivery: Arc<Delivery>| -> Pin<Box<dyn Future<Output = _> + Send>> {
        let store = Arc::clone(&store);
        let handler = Arc::clone(&handler);
        Box::pin(async move {
            let id = env.meta().id().to_owned();
            if id.is_empty() {
                return handler(env, delivery).await;
            }
            if store.seen(&id).await.map_err(HandlerError::from)? {
                return Ok(());
            }
            handler(env, delivery).await?;
            let _ = store.remember(&id).await;
            Ok(())
        })
    }
}
