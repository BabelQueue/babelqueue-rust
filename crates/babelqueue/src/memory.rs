//! An in-process [`Transport`] for tests and broker-free local runs.

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::Mutex;
use std::task::{Context, Poll};
use std::time::Duration;

use crate::transport::{Delivery, HeaderPublisher, Transport, TransportError};

struct Stored {
    body: Vec<u8>,
    headers: HashMap<String, String>,
}

/// An in-process queue set. It is safe for concurrent use. [`Transport::pop`] returns immediately
/// (it does not wait for the timeout) and resolves to `None` on an empty queue. A consume loop over
/// it would spin, so an empty pop yields to the executor once (`Pending` once, after waking itself)
/// before it resolves: a task that triggers shutdown still gets to run on a single-threaded
/// executor. [`App::drain`](crate::App::drain) is still the better fit for tests. A popped message is removed at
/// once, so [`Transport::ack`] is a no-op and nothing is redelivered.
#[derive(Default)]
pub struct InMemoryTransport {
    queues: Mutex<HashMap<String, VecDeque<Stored>>>,
}

impl InMemoryTransport {
    /// An empty transport.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<String, VecDeque<Stored>>> {
        // A poisoned lock only means another thread panicked mid-operation on a plain map.
        self.queues
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn push(&self, queue: &str, body: &[u8], headers: HashMap<String, String>) {
        self.lock()
            .entry(queue.to_owned())
            .or_default()
            .push_back(Stored {
                body: body.to_vec(),
                headers,
            });
    }

    /// How many messages are pending on `queue`.
    #[must_use]
    pub fn size(&self, queue: &str) -> usize {
        self.lock().get(queue).map_or(0, VecDeque::len)
    }

    /// The bodies pending on `queue`, oldest first, without removing them.
    #[must_use]
    pub fn bodies(&self, queue: &str) -> Vec<Vec<u8>> {
        self.lock()
            .get(queue)
            .map(|q| q.iter().map(|m| m.body.clone()).collect())
            .unwrap_or_default()
    }

    /// The headers of the messages pending on `queue`, oldest first, without removing them.
    #[must_use]
    pub fn headers(&self, queue: &str) -> Vec<HashMap<String, String>> {
        self.lock()
            .get(queue)
            .map(|q| q.iter().map(|m| m.headers.clone()).collect())
            .unwrap_or_default()
    }
}

impl Transport for InMemoryTransport {
    async fn publish(&self, queue: &str, body: &[u8]) -> Result<(), TransportError> {
        self.push(queue, body, HashMap::new());
        Ok(())
    }

    async fn pop(
        &self,
        queue: &str,
        _timeout: Duration,
    ) -> Result<Option<Delivery>, TransportError> {
        let stored = self.lock().get_mut(queue).and_then(VecDeque::pop_front);
        if stored.is_none() {
            YieldOnce(false).await;
        }
        Ok(stored.map(|m| Delivery::new(queue, m.body).with_headers(m.headers)))
    }

    async fn ack(&self, _delivery: &Delivery) -> Result<(), TransportError> {
        Ok(())
    }
}

impl HeaderPublisher for InMemoryTransport {
    async fn publish_with_headers(
        &self,
        queue: &str,
        body: &[u8],
        headers: &HashMap<String, String>,
    ) -> Result<(), TransportError> {
        self.push(queue, body, headers.clone());
        Ok(())
    }
}

/// Pending exactly once, after scheduling its own wake-up.
struct YieldOnce(bool);

impl Future for YieldOnce {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.0 {
            return Poll::Ready(());
        }
        self.0 = true;
        cx.waker().wake_by_ref();
        Poll::Pending
    }
}
