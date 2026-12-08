//! [`RedisTransport`]: the Redis binding (broker-bindings section 1) behind the core's
//! [`Transport`] trait.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use babelqueue::{
    DeadLetterSettler, Delivery, HeaderPublisher, ReleaseError, Releaser, Transport,
    TransportError, decode,
};
use redis::aio::{ConnectionManager, ConnectionManagerConfig, MultiplexedConnection};
use redis::{AsyncConnectionConfig, Client, RedisError, Value};

use crate::error::UsageError;
use crate::frame::{frame_value, unframe};
use crate::keys::{Keys, LegacyKeys, delay_score, legacy_keys, zset_keys};
use crate::options::{Layout, Options};
use crate::scripts;

/// Upper bound of one blocking wait (section 1.6): the transport migrates and looks again at least
/// this often, so a delayed message that falls due while a consumer waits is delivered within one
/// slice.
const BLOCK_SLICE: Duration = Duration::from_secs(1);
/// The shortest wait worth a `BLPOP`; below it the transport sleeps (Redis rounds a timeout up to a
/// millisecond, and a zero timeout would block forever).
const MIN_BLOCK: Duration = Duration::from_millis(1);
/// How many idle blocking connections a transport keeps for reuse.
const MAX_IDLE_BLOCKING: usize = 16;
/// Legacy sleep-poll back-off (section 1.7): first and maximum pause between two empty polls.
const POLL_INITIAL: Duration = Duration::from_millis(100);
const POLL_MAX: Duration = Duration::from_secs(1);

/// The acknowledgement handle of a reservation, carried inside the [`Delivery`].
#[derive(Debug)]
enum Handle {
    /// A zset reservation: the popped head (the handler's body) and the member written to
    /// `:reserved` (cjson re-encoded, or the head itself for a poison pop).
    Zset { job: Vec<u8>, reserved: Vec<u8> },
    /// A legacy reservation: the stored list value and the token of its deadline member.
    Legacy { raw: Vec<u8>, token: String },
}

/// A Redis transport for the [`App`](babelqueue::App) runtime.
///
/// It speaks either of the two layouts of broker-bindings section 1.1 ([`Layout`]); the zset layout
/// (Laravel's, shared with Laravel workers) is the default.
///
/// * **Reserve** runs Laravel's pop script (zset) or the `LMOVE` reserve with a deadline member
///   (legacy), after migrating due delayed and expired reserved members (zset) or sweeping expired
///   deadline members (legacy). Delivery is at-least-once: a reservation that is not acknowledged
///   returns after `retry_after` and counts as an attempt (zset).
/// * **Poison** is classified here, where the bytes are still raw: a body that is not valid UTF-8,
///   that the reserve script could not decode, that the codec rejects (including an identity-less
///   one) or that carries an unsupported `meta.schema_version` comes back as a [`Delivery`] with
///   [`Delivery::poison`] set, and the `App` dead-letters its exact bytes instead of handing it to
///   a handler.
/// * **Bodies are bytes**, never `String`: invalid UTF-8 is never repaired.
/// * **Connection**: commands run on a [`ConnectionManager`], which reconnects after a dropped
///   connection; the operation that met the outage returns an error, the next one reconnects. A
///   message reserved when the connection dropped comes back through the `retry_after` recovery.
///   A blocking wait (`BLPOP` on the notify list) takes a connection of its own from a small pool
///   of idle ones (opening one when the pool is empty), so it never holds up an ack and concurrent
///   `pop`s on one transport, or on its clones, each wait on their own connection instead of
///   queueing behind one another.
///
/// Opt the optional capabilities into the `App` with `with_releaser()` (in-place release: a delayed
/// hand-back in the zset layout) and `with_dead_letter_settler()` (the gated dead-letter write).
///
/// Cancelling a `pop` future after its reserve script was sent can strand that one reservation in
/// `:reserved` (or `:processing`) until `retry_after` brings it back; nothing is lost.
#[derive(Clone)]
pub struct RedisTransport {
    conn: ConnectionManager,
    client: Client,
    /// Idle connections for blocking waits. A wait takes one out and puts it back when its `BLPOP`
    /// returned; a connection whose wait failed or was cancelled is dropped, never reused.
    blocking: Arc<Mutex<Vec<MultiplexedConnection>>>,
    options: Options,
}

impl std::fmt::Debug for RedisTransport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RedisTransport")
            .field("options", &self.options)
            .finish_non_exhaustive()
    }
}

fn redis_err(e: RedisError) -> TransportError {
    TransportError::new(e)
}

fn usage_err(e: UsageError) -> TransportError {
    TransportError::new(e)
}

impl RedisTransport {
    /// Connects to `url` (`redis://` or, with the `tls-rustls` feature, `rediss://`) with the
    /// default [`Options`].
    ///
    /// # Errors
    ///
    /// A bad URL, or a server that cannot be reached.
    pub async fn connect(url: &str) -> Result<Self, RedisError> {
        Self::connect_with(url, Options::default()).await
    }

    /// Connects to `url` with `options`.
    ///
    /// # Errors
    ///
    /// A bad URL, or a server that cannot be reached.
    pub async fn connect_with(url: &str, options: Options) -> Result<Self, RedisError> {
        Self::from_client(Client::open(url)?, options).await
    }

    /// Connects with an existing client (bring your own TLS, credentials and database).
    ///
    /// # Errors
    ///
    /// A server that cannot be reached.
    pub async fn from_client(client: Client, options: Options) -> Result<Self, RedisError> {
        let conn = ConnectionManager::new_with_config(
            client.clone(),
            ConnectionManagerConfig::new().set_response_timeout(Some(options.response_timeout)),
        )
        .await?;
        // Blocking connections are opened on demand: the legacy layout never opens one.
        Ok(Self {
            conn,
            client,
            blocking: Arc::new(Mutex::new(Vec::new())),
            options,
        })
    }

    /// The zset-layout key names of `queue` under the configured prefix.
    #[must_use]
    pub fn zset_keys(&self, queue: &str) -> Keys {
        zset_keys(&self.options.key_prefix, queue)
    }

    /// The legacy-layout key names of `queue`.
    #[must_use]
    pub fn legacy_keys(&self, queue: &str) -> LegacyKeys {
        legacy_keys(queue)
    }

    /// Schedules an already-encoded envelope on `queue` for delivery after `delay` (zset layout
    /// only): `ZADD <queue>:delayed floor(now)+ceil(delay) body`. It writes no notify token; the
    /// migrate that moves the message writes one (section 1.6).
    ///
    /// # Errors
    ///
    /// A Redis error, or [`UsageError::DelayNeedsZsetLayout`] in the legacy layout.
    pub async fn publish_delayed(
        &self,
        queue: &str,
        body: &[u8],
        delay: Duration,
    ) -> Result<(), TransportError> {
        if self.options.layout != Layout::Zset {
            return Err(usage_err(UsageError::DelayNeedsZsetLayout));
        }
        let score = delay_score(self.now(), delay);
        redis::cmd("ZADD")
            .arg(self.zset_keys(queue).delayed)
            .arg(score)
            .arg(body)
            .query_async::<()>(&mut self.conn.clone())
            .await
            .map_err(redis_err)
    }

    fn now(&self) -> f64 {
        (self.options.clock)()
    }

    /// The reservation deadline of a reserve made now: `floor(now) + retry_after`, or `+inf` when
    /// `retry_after` is null.
    fn deadline_arg(&self, now: f64) -> String {
        self.options.retry_after.map_or_else(
            || "+inf".to_owned(),
            |window| delay_score(now, window).to_string(),
        )
    }

    fn batch_arg(&self) -> String {
        self.options
            .migration_batch_size
            .map_or_else(|| "-1".to_owned(), |n| n.to_string())
    }

    // ----- migrate and sweep ------------------------------------------------------------------

    /// Moves due `:delayed` members and then expired `:reserved` members (unless `retry_after` is
    /// null) to the ready list, in that order (sections 1.6 and 1.7).
    async fn migrate_zset(&self, keys: &Keys, now: f64) -> Result<(), TransportError> {
        let floor = (now.floor() as i64).to_string();
        let batch = self.batch_arg();
        let mut sources = vec![&keys.delayed];
        if self.options.retry_after.is_some() {
            sources.push(&keys.reserved);
        }
        for source in sources {
            scripts::MIGRATE
                .key(source)
                .key(&keys.ready)
                .key(&keys.notify)
                .arg(&floor)
                .arg(&batch)
                .invoke_async::<Value>(&mut self.conn.clone())
                .await
                .map_err(redis_err)?;
        }
        Ok(())
    }

    /// Moves expired legacy reservations back to the ready list (section 1.7). It runs before every
    /// reserve, whatever the `retry_after` setting.
    async fn sweep_legacy(&self, keys: &LegacyKeys, now: f64) -> Result<(), TransportError> {
        scripts::SWEEP_LEGACY
            .key(&keys.ready)
            .key(&keys.processing)
            .key(&keys.deadlines)
            .arg((now.floor() as i64).to_string())
            .arg(self.batch_arg())
            .invoke_async::<i64>(&mut self.conn.clone())
            .await
            .map_err(redis_err)?;
        Ok(())
    }

    /// Runs the migrate of the zset layout once, with the transport's clock. Conformance and test
    /// support, not part of the API.
    #[doc(hidden)]
    pub async fn __migrate(&self, queue: &str) -> Result<(), TransportError> {
        if self.options.layout == Layout::Zset {
            self.migrate_zset(&self.zset_keys(queue), self.now())
                .await?;
        }
        Ok(())
    }

    /// Runs the sweep of the legacy layout once, with the transport's clock. Conformance and test
    /// support, not part of the API.
    #[doc(hidden)]
    pub async fn __sweep(&self, queue: &str) -> Result<(), TransportError> {
        if self.options.layout == Layout::Legacy {
            self.sweep_legacy(&legacy_keys(queue), self.now()).await?;
        }
        Ok(())
    }

    /// A legacy-layout reservation named by its token and stored value, as the conformance suite
    /// writes one. Test support, not part of the API.
    #[doc(hidden)]
    #[must_use]
    pub fn __legacy_delivery(queue: &str, raw: &[u8], token: &str) -> Delivery {
        Delivery::new(queue, raw.to_vec()).with_handle(Handle::Legacy {
            raw: raw.to_vec(),
            token: token.to_owned(),
        })
    }

    // ----- reserve ----------------------------------------------------------------------------

    /// One non-blocking reservation attempt: migrate (zset) or sweep (legacy), then the layout's
    /// reserve script. `None` when the queue is empty.
    async fn reserve_once(&self, queue: &str) -> Result<Option<Delivery>, TransportError> {
        let now = self.now();
        match self.options.layout {
            Layout::Legacy => self.reserve_legacy(queue, now).await,
            _ => self.reserve_zset(queue, now).await,
        }
    }

    async fn reserve_zset(
        &self,
        queue: &str,
        now: f64,
    ) -> Result<Option<Delivery>, TransportError> {
        let keys = self.zset_keys(queue);
        self.migrate_zset(&keys, now).await?;
        let reply: Value = scripts::RESERVE_ZSET
            .key(&keys.ready)
            .key(&keys.reserved)
            .key(&keys.notify)
            .arg(self.deadline_arg(now))
            .invoke_async(&mut self.conn.clone())
            .await
            .map_err(redis_err)?;
        Ok(parse_reserve(reply)?.map(|(job, reserved)| zset_delivery(queue, job, reserved)))
    }

    async fn reserve_legacy(
        &self,
        queue: &str,
        now: f64,
    ) -> Result<Option<Delivery>, TransportError> {
        let keys = legacy_keys(queue);
        self.sweep_legacy(&keys, now).await?;
        let token = new_token()?;
        let raw: Option<Vec<u8>> = scripts::RESERVE_LEGACY
            .key(&keys.ready)
            .key(&keys.processing)
            .key(&keys.deadlines)
            .arg(self.deadline_arg(now))
            .arg(&token)
            .invoke_async(&mut self.conn.clone())
            .await
            .map_err(redis_err)?;
        Ok(raw.map(|raw| legacy_delivery(queue, raw, token)))
    }

    /// Waits for work for at most `wait` (never more than one slice): a `BLPOP` on the notify list
    /// (zset; the timeout is fractional seconds, Redis 6 and later) or a sleep (legacy layout, whose
    /// reserve is non-blocking, and a wait too short for `BLPOP`).
    async fn wait_for_work(&self, queue: &str, wait: Duration) -> Result<(), TransportError> {
        if self.options.layout == Layout::Zset && wait >= MIN_BLOCK {
            // Woken by a token, or timed out: either way the ready list is the source of truth.
            self.blpop(&self.zset_keys(queue).notify, wait).await
        } else {
            tokio::time::sleep(wait).await;
            Ok(())
        }
    }

    /// `BLPOP key timeout` on a connection of its own. A pooled connection that fails (the server
    /// restarted, an idle timeout) is dropped and the wait is repeated once on a fresh one.
    async fn blpop(&self, key: &str, wait: Duration) -> Result<(), TransportError> {
        let pooled = self
            .blocking
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pop();
        if let Some(mut conn) = pooled
            && Self::blpop_on(&mut conn, key, wait).await.is_ok()
        {
            self.release_blocking(conn);
            return Ok(());
        }
        let config = AsyncConnectionConfig::new()
            .set_response_timeout(Some(BLOCK_SLICE + self.options.response_timeout));
        let mut conn = self
            .client
            .get_multiplexed_async_connection_with_config(&config)
            .await
            .map_err(redis_err)?;
        Self::blpop_on(&mut conn, key, wait).await?;
        self.release_blocking(conn);
        Ok(())
    }

    async fn blpop_on(
        conn: &mut MultiplexedConnection,
        key: &str,
        wait: Duration,
    ) -> Result<(), TransportError> {
        redis::cmd("BLPOP")
            .arg(key)
            .arg(wait.as_secs_f64())
            .query_async::<Value>(conn)
            .await
            .map(drop)
            .map_err(redis_err)
    }

    fn release_blocking(&self, conn: MultiplexedConnection) {
        let mut idle = self.blocking.lock().unwrap_or_else(PoisonError::into_inner);
        if idle.len() < MAX_IDLE_BLOCKING {
            idle.push(conn);
        }
    }

    // ----- shared settle helpers --------------------------------------------------------------

    fn handle(delivery: &Delivery) -> Result<&Handle, TransportError> {
        delivery
            .handle::<Handle>()
            .ok_or_else(|| usage_err(UsageError::ForeignDelivery))
    }

    /// The gated legacy move of release and dead-letter: after the deadline-member gate, drop the
    /// processing item and push `body` to `destination`. A reservation that already expired
    /// touches nothing and logs a warning.
    async fn legacy_move(
        &self,
        queue: &str,
        raw: &[u8],
        token: &str,
        destination: &str,
        body: &[u8],
    ) -> Result<(), TransportError> {
        let keys = legacy_keys(queue);
        let moved: i64 = scripts::MOVE_LEGACY
            .key(&keys.processing)
            .key(&keys.deadlines)
            .key(destination)
            .arg(token)
            .arg(raw)
            .arg(body)
            .invoke_async(&mut self.conn.clone())
            .await
            .map_err(redis_err)?;
        if moved == 0 {
            tracing::warn!(queue, "babelqueue-redis: reservation expired");
        }
        Ok(())
    }
}

impl RedisTransport {
    /// The gated deferred release of the legacy layout: the reservation stays in `:processing`
    /// under `body` and a deadline `delay` from now, and the sweep returns it to the ready list when
    /// the deadline passes. A reservation that already expired touches nothing and logs a warning.
    async fn legacy_defer(
        &self,
        queue: &str,
        raw: &[u8],
        token: &str,
        body: &[u8],
        delay: Duration,
    ) -> Result<(), TransportError> {
        let keys = legacy_keys(queue);
        let moved: i64 = scripts::DEFER_LEGACY
            .key(&keys.processing)
            .key(&keys.deadlines)
            .arg(token)
            .arg(raw)
            .arg(body)
            .arg(delay_score(self.now(), delay).to_string())
            .invoke_async(&mut self.conn.clone())
            .await
            .map_err(redis_err)?;
        if moved == 0 {
            tracing::warn!(queue, "babelqueue-redis: reservation expired");
        }
        Ok(())
    }
}

// ----- Transport ------------------------------------------------------------------------------

impl Transport for RedisTransport {
    /// Appends the encoded envelope to `queue`. The bytes are stored exactly as given: no framing,
    /// no added fields (the `redis` conformance invariant).
    async fn publish(&self, queue: &str, body: &[u8]) -> Result<(), TransportError> {
        let mut conn = self.conn.clone();
        match self.options.layout {
            Layout::Legacy => redis::cmd("RPUSH")
                .arg(queue)
                .arg(body)
                .query_async::<()>(&mut conn)
                .await
                .map_err(redis_err),
            _ => {
                let keys = self.zset_keys(queue);
                scripts::PUSH
                    .key(&keys.ready)
                    .key(&keys.notify)
                    .arg(body)
                    .invoke_async::<Value>(&mut conn)
                    .await
                    .map(drop)
                    .map_err(redis_err)
            }
        }
    }

    /// Reserves the next message of `queue`, waiting up to `timeout`; a zero `timeout` makes one
    /// non-blocking attempt. Every iteration migrates and runs the reserve, and waits at most one
    /// second (zset) or backs off from 100 ms to 1 s (legacy) between empty polls.
    async fn pop(
        &self,
        queue: &str,
        timeout: Duration,
    ) -> Result<Option<Delivery>, TransportError> {
        let limit = Instant::now().checked_add(timeout);
        let mut backoff = POLL_INITIAL;
        loop {
            if let Some(delivery) = self.reserve_once(queue).await? {
                return Ok(Some(delivery));
            }
            let mut wait = match self.options.layout {
                Layout::Legacy => {
                    let wait = backoff;
                    backoff = (backoff * 2).min(POLL_MAX);
                    wait
                }
                _ => BLOCK_SLICE,
            };
            if let Some(limit) = limit {
                let remaining = limit.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    return Ok(None);
                }
                wait = wait.min(remaining);
            }
            self.wait_for_work(queue, wait).await?;
        }
    }

    /// Acknowledges a reservation. Zset: `ZREM` of the `:reserved` member. Legacy: the gated ack,
    /// which removes the reservation's own deadline member and, only if that worked, exactly one
    /// copy of the processing item, so a late ack never deletes another consumer's copy.
    async fn ack(&self, delivery: &Delivery) -> Result<(), TransportError> {
        let mut conn = self.conn.clone();
        match Self::handle(delivery)? {
            Handle::Zset { reserved, .. } => redis::cmd("ZREM")
                .arg(self.zset_keys(&delivery.queue).reserved)
                .arg(reserved)
                .query_async::<()>(&mut conn)
                .await
                .map_err(redis_err),
            Handle::Legacy { raw, token } => {
                let keys = legacy_keys(&delivery.queue);
                let acked: i64 = scripts::ACK_LEGACY
                    .key(&keys.processing)
                    .key(&keys.deadlines)
                    .arg(token)
                    .arg(raw)
                    .invoke_async(&mut conn)
                    .await
                    .map_err(redis_err)?;
                if acked == 0 {
                    tracing::warn!(queue = %delivery.queue, "babelqueue-redis: reservation expired");
                }
                Ok(())
            }
        }
    }
}

impl HeaderPublisher for RedisTransport {
    /// Legacy layout: a non-empty header map is stored as a transport-owned frame beside the
    /// frozen envelope (ADR-0028). Zset layout: no frame is ever written (it would break Laravel
    /// workers and the pop script's `cjson` decode), so the headers are dropped and the bare
    /// envelope is published; `trace_id` stays in the envelope.
    async fn publish_with_headers(
        &self,
        queue: &str,
        body: &[u8],
        headers: &HashMap<String, String>,
    ) -> Result<(), TransportError> {
        if self.options.layout == Layout::Zset {
            return self.publish(queue, body).await;
        }
        let value =
            frame_value(body, headers).ok_or_else(|| usage_err(UsageError::HeadersNeedUtf8Body))?;
        self.publish(queue, &value).await
    }
}

impl Releaser for RedisTransport {
    /// Returns a reserved message to the queue to be redelivered after `delay`.
    ///
    /// Zset: one script removes the reservation from `:reserved` and adds the body to `:delayed` at
    /// `floor(now)+ceil(delay)`; the body is the message re-encoded by the codec with
    /// `attempts + 1`, unknown keys and their types preserved. Legacy: a gated release with
    /// `attempts + 1`. That layout has no delayed set, so a non-zero `delay` keeps the message in
    /// `:processing` under a new deadline of `floor(now)+ceil(delay)` and the sweep that runs before
    /// every reserve brings it back after the delay; a zero `delay` moves it to the ready list at
    /// once (the `legacy_release_gate` conformance cases).
    /// A body that does not decode yields [`ReleaseError::Unsupported`], and the `App` falls back
    /// to re-publish plus ack.
    async fn release(&self, delivery: &Delivery, delay: Duration) -> Result<(), ReleaseError> {
        self.release_after(delivery, delay).await
    }

    /// A retry under the attempt cap. Zset: as [`Releaser::release`]. Legacy: the reservation is
    /// re-armed for `delay` (the runtime's backoff) or, when there is none, for the `retry_after`
    /// lease, so a transient failure does not use up the attempts within milliseconds; with
    /// `retry_after` disabled and no backoff the message returns to the ready list at once, counted
    /// (`attempts + 1`). An explicit `release` with a zero delay stays immediate (the
    /// `legacy_release_gate` conformance cases).
    async fn release_for_retry(
        &self,
        delivery: &Delivery,
        delay: Duration,
    ) -> Result<(), ReleaseError> {
        let delay = match (self.options.layout, delay.is_zero()) {
            (Layout::Legacy, true) => self.options.retry_after.unwrap_or(delay),
            _ => delay,
        };
        self.release_after(delivery, delay).await
    }
}

impl RedisTransport {
    async fn release_after(
        &self,
        delivery: &Delivery,
        delay: Duration,
    ) -> Result<(), ReleaseError> {
        let handle = Self::handle(delivery).map_err(ReleaseError::Failed)?;
        match handle {
            Handle::Zset { job, reserved } => {
                let body = body_for_release(job).ok_or(ReleaseError::Unsupported)?;
                let keys = self.zset_keys(&delivery.queue);
                scripts::RELEASE_ZSET
                    .key(&keys.delayed)
                    .key(&keys.reserved)
                    .arg(reserved)
                    .arg(&body)
                    .arg(delay_score(self.now(), delay).to_string())
                    .invoke_async::<Value>(&mut self.conn.clone())
                    .await
                    .map(drop)
                    .map_err(|e| ReleaseError::Failed(redis_err(e)))
            }
            Handle::Legacy { raw, token } => {
                let body = body_for_release(&delivery.body).ok_or(ReleaseError::Unsupported)?;
                let framed =
                    frame_value(&body, &delivery.headers).ok_or(ReleaseError::Unsupported)?;
                if delay.is_zero() {
                    return self
                        .legacy_move(&delivery.queue, raw, token, &delivery.queue, &framed)
                        .await
                        .map_err(ReleaseError::Failed);
                }
                self.legacy_defer(&delivery.queue, raw, token, &framed, delay)
                    .await
                    .map_err(ReleaseError::Failed)
            }
        }
    }
}

impl DeadLetterSettler for RedisTransport {
    /// Writes `body` to `dlq_queue` and drops the reservation in one gated step. Zset: one script
    /// that `ZREM`s the reserved member and, only when that removed it, pushes `body` (and a notify
    /// token) to the dead-letter queue. Legacy: behind the deadline-member gate shared with ack and
    /// release. A consumer whose reservation expired writes nothing and logs a warning, so the
    /// message is never both dead-lettered and handled by its new owner.
    async fn dead_letter(
        &self,
        delivery: &Delivery,
        dlq_queue: &str,
        body: &[u8],
    ) -> Result<(), TransportError> {
        match Self::handle(delivery)? {
            Handle::Zset { reserved, .. } => {
                let keys = self.zset_keys(&delivery.queue);
                let dlq = self.zset_keys(dlq_queue);
                let written: i64 = scripts::DEAD_LETTER_ZSET
                    .key(&keys.reserved)
                    .key(&dlq.ready)
                    .key(&dlq.notify)
                    .arg(reserved)
                    .arg(body)
                    .invoke_async(&mut self.conn.clone())
                    .await
                    .map_err(redis_err)?;
                if written == 0 {
                    tracing::warn!(queue = %delivery.queue, "babelqueue-redis: reservation expired");
                }
                Ok(())
            }
            Handle::Legacy { raw, token } => {
                self.legacy_move(&delivery.queue, raw, token, dlq_queue, body)
                    .await
            }
        }
    }
}

// ----- classification and helpers -------------------------------------------------------------

/// The popped head and the member written to `:reserved`.
type Reservation = (Vec<u8>, Vec<u8>);

/// Reads the reply of the zset reserve script: `nil` or an array of two nils for an empty queue,
/// `{job, reserved}` otherwise.
fn parse_reserve(reply: Value) -> Result<Option<Reservation>, TransportError> {
    match reply {
        Value::Nil => Ok(None),
        Value::Array(items) => {
            let mut items = items.into_iter();
            match (items.next(), items.next(), items.next()) {
                (None | Some(Value::Nil), ..) => Ok(None),
                (Some(Value::BulkString(job)), Some(Value::BulkString(reserved)), None) => {
                    Ok(Some((job, reserved)))
                }
                (first, second, _) => Err(usage_err(UsageError::UnexpectedReply(format!(
                    "[{first:?}, {second:?}, ..]"
                )))),
            }
        }
        other => Err(usage_err(UsageError::UnexpectedReply(format!("{other:?}")))),
    }
}

/// Builds the delivery of a zset reservation from the reserve script's answer.
fn zset_delivery(queue: &str, job: Vec<u8>, reserved: Vec<u8>) -> Delivery {
    let (poison, attempts) = classify_zset(&job, &reserved);
    Delivery::new(queue, job.clone())
        .with_delivery_count(attempts)
        .with_poison(poison)
        .with_handle(Handle::Zset { job, reserved })
}

/// Whether a zset reservation is poison, and the attempt count the handler sees (the head's
/// `attempts` plus one; a poison head was written to `:reserved` raw, not incremented, and counts
/// as 1). Poison has four sources, dead-lettered by the `App` raw and gated in every configuration:
///
/// * the reserve script returned `{job, job}` for a head it could not decode or re-encode;
/// * the stored bytes are not valid UTF-8, even when cjson and the codec can decode them
///   (section 1.1 "Invalid UTF-8");
/// * the script accepted the head but the codec rejects it (cjson is more lenient: a string
///   `meta`, a fractional `attempts`), so no handler or retry could ever use it;
/// * an identity-less body, with neither a valid `job` nor a valid `urn` (ADR-0036 decision 4);
/// * a body whose `meta.schema_version` is not the supported one (message-envelope section 8
///   rule 2, error-handling section 7).
fn classify_zset(job: &[u8], reserved: &[u8]) -> (bool, u64) {
    if job == reserved
        || std::str::from_utf8(job).is_err()
        || std::str::from_utf8(reserved).is_err()
    {
        return (true, 1);
    }
    match decode(job) {
        Ok(decoded) => (
            !schema_version_supported(decoded.envelope()),
            decoded.envelope().attempts().saturating_add(1),
        ),
        Err(_) => (true, lenient_attempts(job).saturating_add(1)),
    }
}

/// Whether the envelope's `meta.schema_version` is the supported one. The codec reads an absent or
/// `null` member as 0, which is as unsupported as an explicit `2`: error-handling section 7 makes
/// such a body poison, dead-lettered on Redis in every configuration.
fn schema_version_supported(envelope: &babelqueue::Envelope) -> bool {
    envelope.meta().schema_version() == i64::from(babelqueue::SCHEMA_VERSION)
}

/// The `attempts` member of a body the codec rejected, as far as it can be read; 0 otherwise.
fn lenient_attempts(job: &[u8]) -> u64 {
    serde_json::from_slice::<serde_json::Value>(job)
        .ok()
        .and_then(|doc| doc.get("attempts")?.as_f64())
        .filter(|a| *a >= 0.0)
        .map_or(0, |a| a as u64)
}

/// Builds the delivery of a legacy reservation. A stored value that is not valid UTF-8 is poison
/// and is never unframed (decoding the frame would replace the bad bytes with U+FFFD, and the
/// dead-letter record must carry the exact stored bytes); otherwise the frame, if any, is opened
/// and a body the codec rejects is poison. The layout has no delivery counter, so the count is 0.
fn legacy_delivery(queue: &str, raw: Vec<u8>, token: String) -> Delivery {
    if std::str::from_utf8(&raw).is_err() {
        return Delivery::new(queue, raw.clone())
            .with_poison(true)
            .with_handle(Handle::Legacy { raw, token });
    }
    let (body, headers) = unframe(&raw);
    let poison = decode(&body).map_or(true, |d| !schema_version_supported(d.envelope()));
    Delivery::new(queue, body)
        .with_headers(headers)
        .with_poison(poison)
        .with_handle(Handle::Legacy { raw, token })
}

/// Re-encodes `raw` through the codec with `attempts + 1`; unknown top-level and `meta` keys are
/// carried verbatim (ADR-0031). `None` when the body cannot be decoded into an envelope.
fn body_for_release(raw: &[u8]) -> Option<Vec<u8>> {
    let mut envelope = match decode(raw) {
        Ok(decoded) => decoded.into_envelope(),
        Err(e) => e.partial()?.envelope().clone(),
    };
    envelope.increment_attempts();
    envelope.encode().ok()
}

/// A reservation token: 128 bits from the system CSPRNG as 32 lowercase hex digits (section 1.7).
fn new_token() -> Result<String, TransportError> {
    let mut bytes = [0_u8; 16];
    getrandom::fill(&mut bytes).map_err(|e| usage_err(UsageError::Random(e.to_string())))?;
    let mut token = String::with_capacity(32);
    for byte in bytes {
        token.push(char::from(b"0123456789abcdef"[usize::from(byte >> 4)]));
        token.push(char::from(b"0123456789abcdef"[usize::from(byte & 0x0f)]));
    }
    Ok(token)
}

#[cfg(test)]
mod tests {
    use super::*;

    const ENVELOPE: &[u8] = br#"{"job":"urn:acme:a","trace_id":"t","data":{"a":1},"meta":{"id":"i","queue":"q","lang":"php","schema_version":1,"created_at":1},"attempts":2}"#;

    #[test]
    fn tokens_are_32_lowercase_hex_and_distinct() {
        let a = new_token().unwrap();
        let b = new_token().unwrap();
        assert_eq!(a.len(), 32);
        assert!(
            a.bytes()
                .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
        );
        assert_ne!(a, b);
    }

    #[test]
    fn a_valid_head_is_delivered_with_attempts_plus_one() {
        let (poison, count) = classify_zset(ENVELOPE, b"{...reserved...}");
        assert!(!poison);
        assert_eq!(count, 3);
    }

    #[test]
    fn job_equal_to_reserved_is_poison_with_count_one() {
        assert_eq!(classify_zset(b"not json", b"not json"), (true, 1));
    }

    #[test]
    fn invalid_utf8_is_poison_even_when_cjson_re_encoded_it() {
        let bad = [b'{', 0xff, b'}'];
        assert!(classify_zset(&bad, b"{\"attempts\":1}").0);
        assert!(classify_zset(b"{\"attempts\":1}", &bad).0);
    }

    #[test]
    fn a_body_the_codec_rejects_is_poison_and_keeps_its_attempts() {
        let (poison, count) = classify_zset(br#"{"meta":"x","attempts":4}"#, b"{}");
        assert!(poison);
        assert_eq!(count, 5);
    }

    #[test]
    fn an_explicit_unsupported_schema_version_is_poison_and_keeps_its_attempts() {
        let text = std::str::from_utf8(ENVELOPE).unwrap();
        let body = text
            .replacen("\"schema_version\":1", "\"schema_version\":2", 1)
            .into_bytes();
        assert_ne!(body, ENVELOPE);
        let (poison, count) = classify_zset(&body, b"{}");
        assert!(poison);
        assert_eq!(count, 3);
        assert!(legacy_delivery("q", body, "t".repeat(32)).poison);
    }

    #[test]
    fn a_missing_or_null_schema_version_is_poison_too() {
        for body in [
            br#"{"job":"urn:acme:a","trace_id":"t","data":{},"meta":{"id":"i"},"attempts":0}"#.as_slice(),
            br#"{"job":"urn:acme:a","trace_id":"t","data":{},"meta":{"schema_version":null},"attempts":0}"#,
            br#"{"job":"urn:acme:a","trace_id":"t","data":{},"attempts":0}"#,
        ] {
            assert!(classify_zset(body, b"{}").0, "{}", String::from_utf8_lossy(body));
            assert!(legacy_delivery("q", body.to_vec(), "t".repeat(32)).poison);
        }
    }

    #[test]
    fn an_identity_less_body_is_poison() {
        let body = br#"{"trace_id":"t","data":{},"meta":{},"attempts":0}"#;
        assert!(classify_zset(body, b"{}").0);
    }

    #[test]
    fn a_legacy_frame_is_opened_and_its_headers_surface() {
        let framed = frame_value(
            ENVELOPE,
            &HashMap::from([("traceparent".into(), "00-a-b-01".into())]),
        )
        .unwrap();
        let delivery = legacy_delivery("q", framed.clone(), "t".repeat(32));
        assert_eq!(delivery.body, ENVELOPE);
        assert_eq!(delivery.headers["traceparent"], "00-a-b-01");
        assert!(!delivery.poison);
        match delivery.handle::<Handle>() {
            Some(Handle::Legacy { raw, .. }) => assert_eq!(raw, &framed),
            other => panic!("unexpected handle {other:?}"),
        }
    }

    #[test]
    fn a_legacy_invalid_utf8_value_is_poison_and_is_not_unframed() {
        let raw = b"{\"__bq_frame\":1,\"body\":\"\xff\"}".to_vec();
        let delivery = legacy_delivery("q", raw.clone(), "t".repeat(32));
        assert!(delivery.poison);
        assert_eq!(delivery.body, raw);
    }

    #[test]
    fn release_re_encodes_with_attempts_plus_one_and_keeps_unknown_keys() {
        let raw = br#"{"job":"urn:acme:a","trace_id":"t","data":{},"meta":{"id":"i","queue":"q","lang":"php","schema_version":1,"created_at":1,"x":[]},"attempts":2,"extra":{}}"#;
        let out: serde_json::Value =
            serde_json::from_slice(&body_for_release(raw).unwrap()).unwrap();
        assert_eq!(out["attempts"], 3);
        assert_eq!(out["extra"], serde_json::json!({}));
        assert_eq!(out["meta"]["x"], serde_json::json!([]));
    }

    #[test]
    fn release_of_an_undecodable_body_is_unsupported() {
        assert!(body_for_release(b"not json").is_none());
    }

    #[test]
    fn the_reserve_reply_of_an_empty_queue_is_none() {
        assert!(parse_reserve(Value::Nil).unwrap().is_none());
        assert!(
            parse_reserve(Value::Array(vec![Value::Nil, Value::Nil]))
                .unwrap()
                .is_none()
        );
        assert!(parse_reserve(Value::Array(vec![])).unwrap().is_none());
    }

    #[test]
    fn the_reserve_reply_carries_job_and_reserved_as_bytes() {
        let reply = Value::Array(vec![
            Value::BulkString(vec![0xff]),
            Value::BulkString(vec![0xfe]),
        ]);
        assert_eq!(
            parse_reserve(reply).unwrap(),
            Some((vec![0xff], vec![0xfe]))
        );
        assert!(parse_reserve(Value::Int(1)).is_err());
    }
}
