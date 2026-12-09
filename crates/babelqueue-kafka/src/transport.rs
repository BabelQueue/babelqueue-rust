//! [`KafkaTransport`]: the Apache Kafka binding (broker-bindings section 6) behind the core's
//! [`Transport`] trait, on librdkafka through `rdkafka`.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use babelqueue::{
    DeadLetterSettler, Delivery, HeaderPublisher, ReleaseError, Releaser, Transport, TransportError,
};
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::message::{BorrowedMessage, Header, Headers, Message, OwnedHeaders};
use rdkafka::producer::{FutureProducer, FutureRecord, Producer};
use rdkafka::topic_partition_list::{Offset, TopicPartitionList};
use rdkafka::util::Timeout;

use crate::error::{ClientError, UsageError};
use crate::options::Options;
use crate::record::{
    InRecord, OutRecord, delayed_publish_record, header_attempts, is_retryable, out_of_band,
    publish_record, reconcile_attempts, retry_record, retry_topic, unsupported_schema_route,
    unsupported_schema_version,
};

/// How long a record is held back before it is handed out again after a failed write
/// (section 6.5): the broker is probably down, and the handler should not spin on it.
const REWIND_PAUSE: Duration = Duration::from_secs(1);

/// The in-process delivery table is bounded: a consumer settles a record before it handles the
/// next, so a handful of entries is the norm; the cap guards against records fetched and never
/// settled.
const MAX_TRACKED_RECORDS: usize = 1024;

pub(crate) fn client_err(e: &KafkaError) -> TransportError {
    TransportError::new(ClientError::new(
        e.rdkafka_error_code().map(|code| format!("{code:?}")),
        e.to_string(),
    ))
}

pub(crate) fn usage_err(e: UsageError) -> TransportError {
    TransportError::new(e)
}

pub(crate) fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

/// A broker-side condition the native client recovers from by itself (section 6.6: it owns
/// reconnection, metadata refresh and group rebalancing): the consume loop waits instead of failing.
pub(crate) fn is_transient(e: &KafkaError) -> bool {
    matches!(
        e.rdkafka_error_code(),
        Some(
            RDKafkaErrorCode::BrokerTransportFailure
                | RDKafkaErrorCode::AllBrokersDown
                | RDKafkaErrorCode::OperationTimedOut
                | RDKafkaErrorCode::RequestTimedOut
                | RDKafkaErrorCode::NetworkException
                | RDKafkaErrorCode::Resolve
                | RDKafkaErrorCode::CoordinatorLoadInProgress
                | RDKafkaErrorCode::CoordinatorNotAvailable
                | RDKafkaErrorCode::NotCoordinator
                | RDKafkaErrorCode::RebalanceInProgress
                | RDKafkaErrorCode::UnknownMemberId
                | RDKafkaErrorCode::IllegalGeneration
                // A topic that does not exist yet (auto-creation is on its way, or the operator is
                // about to declare it): the consumer waits for it.
                | RDKafkaErrorCode::UnknownTopicOrPartition
        )
    )
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// A record whose handler failed and that `pop` must hand out again before it fetches anything
/// else: the offset was not committed, and reading on would let a later commit move past it.
struct Pending {
    record: Arc<InRecord>,
    not_before: Option<Instant>,
}

#[derive(Default)]
struct State {
    pending: Option<Pending>,
    /// Deliveries of an uncommitted record in this process, by partition and offset, the first
    /// delivery included. The counter restarts empty with the process (section 6.5).
    deliveries: HashMap<(i32, i64), u64>,
}

/// One consumer of one queue: a librdkafka consumer in the group, subscribed to the work topic.
pub(crate) struct QueueConsumer {
    topic: String,
    consumer: StreamConsumer,
    state: Mutex<State>,
}

impl QueueConsumer {
    fn count_delivery(&self, record: &InRecord) -> u64 {
        let mut state = lock(&self.state);
        if state.deliveries.len() >= MAX_TRACKED_RECORDS {
            state.deliveries.clear();
        }
        let count = state
            .deliveries
            .entry((record.partition, record.offset))
            .or_insert(0);
        *count += 1;
        *count
    }

    /// A commit is cumulative: nothing at or below the committed offset can be redelivered, so its
    /// counts are dropped.
    fn forget_through(&self, partition: i32, offset: i64) {
        lock(&self.state)
            .deliveries
            .retain(|(p, o), _| *p != partition || *o > offset);
    }

    /// Queues `record` to be handed out again by the next `pop`.
    fn redeliver(&self, record: &Arc<InRecord>, not_before: Option<Instant>, uncount: bool) {
        let mut state = lock(&self.state);
        if uncount {
            // The redelivery is not a new handler failure (a failed write of a retry or a
            // dead-letter record): it must not add to the count of the offset.
            let key = (record.partition, record.offset);
            match state.deliveries.get(&key).copied() {
                Some(n) if n > 1 => {
                    state.deliveries.insert(key, n - 1);
                }
                _ => {
                    state.deliveries.remove(&key);
                }
            }
        }
        state.pending = Some(Pending {
            record: Arc::clone(record),
            not_before,
        });
    }

    fn pending_not_before(&self) -> Option<Option<Instant>> {
        lock(&self.state).pending.as_ref().map(|p| p.not_before)
    }

    fn take_pending(&self) -> Option<Arc<InRecord>> {
        lock(&self.state).pending.take().map(|p| p.record)
    }

    /// Whether the partition of `record` is still assigned to this consumer: a record that was
    /// rebalanced away belongs to another member now, which reads it from the committed offset.
    fn owns(&self, record: &InRecord) -> bool {
        match self.consumer.assignment() {
            Ok(assignment) => assignment
                .elements_for_topic(&record.topic)
                .iter()
                .any(|e| e.partition() == record.partition),
            Err(_) => true,
        }
    }

    /// Commits `record`'s offset (the next one to read), blocking: it runs on a blocking thread.
    fn commit_blocking(&self, record: &InRecord) -> Result<(), KafkaError> {
        let mut offsets = TopicPartitionList::new();
        offsets.add_partition_offset(
            &record.topic,
            record.partition,
            Offset::Offset(record.offset + 1),
        )?;
        self.consumer.commit(&offsets, CommitMode::Sync)
    }
}

/// The acknowledgement handle of a reservation, carried inside the [`Delivery`].
struct Handle {
    record: Arc<InRecord>,
    consumer: Arc<QueueConsumer>,
}

struct Inner {
    options: Options,
    producer: Mutex<Option<FutureProducer>>,
    consumers: Mutex<HashMap<String, Arc<QueueConsumer>>>,
    closed: AtomicBool,
}

/// An Apache Kafka transport for the [`App`](babelqueue::App) runtime.
///
/// * **Topology** (section 6.1): one topic per logical queue, `<prefix><queue>`; optional tier
///   topics `<topic>.retry.<n>` and the dead-letter topic `<topic>.dlq`. Topics are declared by
///   [`declare_topics`](Self::declare_topics), not on the hot path.
/// * **Produce** (sections 6.2 and 6.3): the value is the envelope bytes untouched, the record
///   timestamp mirrors `meta.created_at`, and the headers `bq-job`, `bq-trace-id`, `bq-message-id`,
///   `bq-schema-version`, `bq-source-lang` and `bq-attempts` are UTF-8 strings. Out-of-band headers
///   ([`HeaderPublisher`]: a W3C `traceparent`, the replay-bypass marker) ride beside them; a `bq-`
///   header always wins a key collision. Writes wait for the broker's acknowledgement
///   (`acks=all`, idempotent producer).
/// * **Consume** (section 6.5): group member with `enable.auto.commit=false`; a record is
///   *reserved* by being polled and is acknowledged by committing its offset after the handler
///   returned (process-then-commit, at-least-once). `bq-attempts` is the authoritative attempt
///   count: the delivered body carries it, and a record whose `bq-schema-version` is not `1` is
///   version-gated before its body is read (section 6.7).
/// * **Retry** ([`Releaser`], section 6.5): with retry tiers a failed message is republished to
///   `<topic>.retry.<n>` with `attempts + 1` and its offset is committed; the
///   [`Reinjector`](crate::Reinjector) brings it back after the tier. Without tiers a handler
///   failure is retried *in place*: the offset is not committed and the same record is handed out
///   again, counted per offset in this process, until the runtime's attempt cap settles it. A
///   `release`, which needs a delay, raises without tiers.
/// * **Dead letter** ([`DeadLetterSettler`]): the record is written to `<topic>.dlq` with the key
///   of the consumed record, then the offset is committed.
/// * **Connection** (section 6.6): lazy. Nothing connects before the first operation; librdkafka
///   owns reconnection and metadata refresh.
///
/// Opt the capabilities into the `App` with `with_header_publisher()`, `with_releaser()` and
/// `with_dead_letter_settler()`.
///
/// Run one consume loop per queue per task. A write that fails after the handler ran (a retry or
/// dead-letter record) leaves the offset uncommitted and hands the record out again after a short
/// pause: nothing is lost, and the handler may run again.
#[derive(Clone)]
pub struct KafkaTransport {
    inner: Arc<Inner>,
}

impl std::fmt::Debug for KafkaTransport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KafkaTransport")
            .field("options", &self.inner.options)
            .finish_non_exhaustive()
    }
}

impl KafkaTransport {
    /// A transport with `options`. It does not connect until the first operation.
    #[must_use]
    pub fn new(options: Options) -> Self {
        Self {
            inner: Arc::new(Inner {
                options,
                producer: Mutex::new(None),
                consumers: Mutex::new(HashMap::new()),
                closed: AtomicBool::new(false),
            }),
        }
    }

    /// The options this transport was built with.
    #[must_use]
    pub fn options(&self) -> &Options {
        &self.inner.options
    }

    /// Closes the consumers (leaving their group) and flushes the producer. A closed transport
    /// fails every later operation with [`UsageError::Closed`]; closing twice is a no-op.
    ///
    /// # Errors
    ///
    /// The client's error when flushing the producer fails.
    pub async fn close(&self) -> Result<(), TransportError> {
        if self.inner.closed.swap(true, Ordering::SeqCst) {
            return Ok(());
        }
        let consumers: Vec<_> = lock(&self.inner.consumers)
            .drain()
            .map(|(_, c)| c)
            .collect();
        let producer = lock(&self.inner.producer).take();
        let flush = tokio::task::spawn_blocking(move || {
            drop(consumers);
            match producer {
                Some(producer) => producer.flush(Duration::from_secs(10)),
                None => Ok(()),
            }
        })
        .await;
        match flush {
            Ok(result) => result.map_err(|e| client_err(&e)),
            Err(e) => Err(TransportError::new(e)),
        }
    }

    /// Declares the topics of `queues` through the admin client (section 6.1): the work topic, one
    /// `<topic>.retry.<n>` topic per configured tier (`LogAppendTime`, so the broker clock sets the
    /// record timestamp the re-inject consumer waits on) and, with `dead_letter`, `<topic>.dlq`
    /// with infinite retention. Topics that exist are left as they are.
    ///
    /// # Errors
    ///
    /// The client's error when the admin request or a topic creation fails.
    pub async fn declare_topics(
        &self,
        queues: &[&str],
        dead_letter: bool,
    ) -> Result<(), TransportError> {
        self.ensure_open()?;
        let options = &self.inner.options;
        // (name, extra config)
        let mut wanted: Vec<(String, Vec<(&str, &str)>)> = Vec::new();
        for queue in queues {
            let topic = options.topic(queue);
            for n in 1..=options.retry_tiers.len() {
                wanted.push((
                    retry_topic(&topic, n),
                    vec![("message.timestamp.type", "LogAppendTime")],
                ));
            }
            if dead_letter {
                wanted.push((format!("{topic}.dlq"), vec![("retention.ms", "-1")]));
            }
            wanted.push((topic, Vec::new()));
        }
        let admin: AdminClient<DefaultClientContext> =
            self.client_config().create().map_err(|e| client_err(&e))?;
        let topics: Vec<NewTopic<'_>> = wanted
            .iter()
            .map(|(name, config)| {
                let mut topic = NewTopic::new(
                    name,
                    options.partitions,
                    TopicReplication::Fixed(options.replication_factor),
                );
                for (key, value) in config {
                    topic = topic.set(key, value);
                }
                topic
            })
            .collect();
        let results = admin
            .create_topics(
                &topics,
                &AdminOptions::new().request_timeout(Some(Duration::from_secs(30))),
            )
            .await
            .map_err(|e| client_err(&e))?;
        for result in results {
            match result {
                Ok(_) | Err((_, RDKafkaErrorCode::TopicAlreadyExists)) => {}
                Err((name, code)) => {
                    return Err(TransportError::new(ClientError::new(
                        Some(format!("{code:?}")),
                        format!("creating topic {name} failed: {code}"),
                    )));
                }
            }
        }
        Ok(())
    }

    /// Schedules an already-encoded envelope on `queue` for delivery after `delay` (section 6.4):
    /// it is written to the smallest retry tier that covers the delay, with `bq-delay` = the
    /// requested delay and `bq-original-topic` = the work topic, and reaches the work topic when a
    /// [`Reinjector`](crate::Reinjector) has waited the tier out.
    ///
    /// # Errors
    ///
    /// [`UsageError::RetryTiersRequired`] without retry tiers and
    /// [`UsageError::DelayExceedsTiers`] above the largest tier (a delay is never clamped), or the
    /// client's error.
    pub async fn publish_delayed(
        &self,
        queue: &str,
        body: &[u8],
        delay: Duration,
    ) -> Result<(), TransportError> {
        let options = &self.inner.options;
        let record = delayed_publish_record(
            &options.topic(queue),
            &options.retry_tiers,
            body,
            delay,
            now_ms(),
        )
        .map_err(usage_err)?;
        self.write(&record).await
    }

    // ----- clients ------------------------------------------------------------------------------

    fn ensure_open(&self) -> Result<(), TransportError> {
        if self.inner.closed.load(Ordering::SeqCst) {
            return Err(usage_err(UsageError::Closed));
        }
        Ok(())
    }

    /// The settings every client shares: the user's extras, then the ones the transport owns.
    pub(crate) fn client_config(&self) -> ClientConfig {
        let options = &self.inner.options;
        let mut config = ClientConfig::new();
        for (key, value) in &options.extra {
            config.set(key, value);
        }
        config.set("bootstrap.servers", &options.brokers);
        config.set("client.id", &options.client_id);
        config
    }

    fn producer(&self) -> Result<FutureProducer, TransportError> {
        self.ensure_open()?;
        let mut slot = lock(&self.inner.producer);
        if let Some(producer) = slot.as_ref() {
            return Ok(producer.clone());
        }
        let options = &self.inner.options;
        let mut config = ClientConfig::new();
        // Defaults a caller may override through `Options::set`.
        config.set("acks", "all");
        config.set("enable.idempotence", "true");
        config.set(
            "message.timeout.ms",
            options.produce_timeout.as_millis().to_string(),
        );
        for (key, value) in self.client_config().config_map() {
            config.set(key, value);
        }
        let producer: FutureProducer = config.create().map_err(|e| client_err(&e))?;
        *slot = Some(producer.clone());
        Ok(producer)
    }

    /// The consumer settings of group `group_id`: manual commit is required by section 6.6.
    pub(crate) fn consumer_config(&self, group_id: &str) -> ClientConfig {
        let mut config = ClientConfig::new();
        config.set("auto.offset.reset", "earliest");
        for (key, value) in self.client_config().config_map() {
            config.set(key, value);
        }
        config.set("group.id", group_id);
        config.set("enable.auto.commit", "false");
        config
    }

    fn consumer(&self, queue: &str) -> Result<Arc<QueueConsumer>, TransportError> {
        self.ensure_open()?;
        let mut consumers = lock(&self.inner.consumers);
        if let Some(consumer) = consumers.get(queue) {
            return Ok(Arc::clone(consumer));
        }
        let group_id = self
            .inner
            .options
            .group_id
            .as_deref()
            .ok_or_else(|| usage_err(UsageError::GroupIdRequired))?;
        let topic = self.inner.options.topic(queue);
        let consumer: StreamConsumer = self
            .consumer_config(group_id)
            .create()
            .map_err(|e| client_err(&e))?;
        consumer
            .subscribe(&[topic.as_str()])
            .map_err(|e| client_err(&e))?;
        let consumer = Arc::new(QueueConsumer {
            topic,
            consumer,
            state: Mutex::new(State::default()),
        });
        consumers.insert(queue.to_owned(), Arc::clone(&consumer));
        Ok(consumer)
    }

    // ----- write --------------------------------------------------------------------------------

    /// Writes `record` and waits for the broker's acknowledgement.
    pub(crate) async fn write(&self, record: &OutRecord) -> Result<(), TransportError> {
        let producer = self.producer()?;
        let mut headers = OwnedHeaders::new_with_capacity(record.headers.len());
        for (key, value) in &record.headers {
            headers = headers.insert(Header {
                key,
                value: value.as_deref(),
            });
        }
        let mut outgoing = FutureRecord::<[u8], [u8]>::to(&record.topic).headers(headers);
        if let Some(payload) = &record.payload {
            outgoing = outgoing.payload(payload.as_slice());
        }
        if let Some(key) = &record.key {
            outgoing = outgoing.key(key.as_slice());
        }
        if let Some(timestamp) = record.timestamp_ms {
            outgoing = outgoing.timestamp(timestamp);
        }
        let timeout = Timeout::After(self.inner.options.produce_timeout);
        match producer.send(outgoing, timeout).await {
            Ok(_) => Ok(()),
            Err((e, _)) => Err(client_err(&e)),
        }
    }

    // ----- consume ------------------------------------------------------------------------------

    fn handle(delivery: &Delivery) -> Result<&Handle, TransportError> {
        delivery
            .handle::<Handle>()
            .ok_or_else(|| usage_err(UsageError::ForeignDelivery))
    }

    /// Builds the delivery of `record`: version gate first (the body is not read for a rejected
    /// version), then the authoritative `bq-attempts` reconciled into the body.
    fn to_delivery(queue: &str, consumer: &Arc<QueueConsumer>, record: Arc<InRecord>) -> Delivery {
        let count = consumer.count_delivery(&record);
        let body_in = record.value.as_deref().unwrap_or_default();
        let out_of_band = out_of_band(&record.headers);
        let delivery = if let Some(version) = unsupported_schema_version(&record.headers) {
            Delivery::new(queue, body_in).with_route_urn(unsupported_schema_route(&version))
        } else {
            let body = reconcile_attempts(body_in, header_attempts(&record.headers));
            Delivery::new(queue, body)
        };
        delivery
            .with_headers(out_of_band)
            .with_delivery_count(count)
            .with_handle(Handle {
                record,
                consumer: Arc::clone(consumer),
            })
    }

    async fn commit(handle: &Handle) -> Result<(), TransportError> {
        let consumer = Arc::clone(&handle.consumer);
        let record = Arc::clone(&handle.record);
        let committed = tokio::task::spawn_blocking(move || {
            consumer.commit_blocking(&record).map(|()| {
                consumer.forget_through(record.partition, record.offset);
            })
        })
        .await;
        match committed {
            Ok(result) => result.map_err(|e| client_err(&e)),
            Err(e) => Err(TransportError::new(e)),
        }
    }

    /// The write of a retry or dead-letter record failed: the consumed record stays uncommitted
    /// and is handed out again after a pause (a later commit would otherwise move past it).
    fn rewind(handle: &Handle) {
        handle
            .consumer
            .redeliver(&handle.record, Some(Instant::now() + REWIND_PAUSE), true);
    }
}

/// Owns a consumed message: the client's borrow ends with its poll.
pub(crate) fn owned(message: &BorrowedMessage<'_>) -> InRecord {
    let headers = message
        .headers()
        .map(|headers| {
            (0..headers.count())
                .filter_map(|i| headers.try_get(i))
                .map(|h| (h.key.to_owned(), h.value.map(<[u8]>::to_vec)))
                .collect()
        })
        .unwrap_or_default();
    InRecord {
        topic: message.topic().to_owned(),
        partition: message.partition(),
        offset: message.offset(),
        timestamp_ms: message.timestamp().to_millis(),
        key: message.key().map(<[u8]>::to_vec),
        value: message.payload().map(<[u8]>::to_vec),
        headers,
    }
}

impl Transport for KafkaTransport {
    async fn publish(&self, queue: &str, body: &[u8]) -> Result<(), TransportError> {
        let record = publish_record(
            self.inner.options.topic(queue),
            body,
            None,
            &HashMap::new(),
            now_ms(),
        );
        self.write(&record).await
    }

    /// Polls the queue's consumer for up to `timeout`. The first poll joins the consumer group,
    /// which can take longer than a short `timeout`: such a pop answers `None` until the group is
    /// joined.
    async fn pop(
        &self,
        queue: &str,
        timeout: Duration,
    ) -> Result<Option<Delivery>, TransportError> {
        let deadline = Instant::now() + timeout;
        let consumer = self.consumer(queue)?;
        // A record whose handler failed below the cap is handed out again before anything is
        // fetched.
        if let Some(not_before) = consumer.pending_not_before() {
            if let Some(at) = not_before {
                let now = Instant::now();
                if at > now {
                    let wait = (at - now).min(deadline.saturating_duration_since(now));
                    tokio::time::sleep(wait).await;
                    if Instant::now() < at {
                        return Ok(None);
                    }
                }
            }
            if let Some(record) = consumer.take_pending() {
                if consumer.owns(&record) {
                    return Ok(Some(Self::to_delivery(queue, &consumer, record)));
                }
                // Rebalanced away: the new owner reads it from the committed offset.
            }
        }
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            match tokio::time::timeout(left, consumer.consumer.recv()).await {
                Err(_) => return Ok(None),
                Ok(Ok(message)) => {
                    let record = Arc::new(owned(&message));
                    return Ok(Some(Self::to_delivery(queue, &consumer, record)));
                }
                Ok(Err(e)) if is_transient(&e) => {
                    tracing::warn!(
                        topic = %consumer.topic,
                        error = %e,
                        "babelqueue-kafka: the broker is not ready, waiting"
                    );
                    let pause = deadline
                        .saturating_duration_since(Instant::now())
                        .min(Duration::from_millis(250));
                    if pause.is_zero() {
                        return Ok(None);
                    }
                    tokio::time::sleep(pause).await;
                }
                Ok(Err(e)) => return Err(client_err(&e)),
            }
        }
    }

    /// Commits the offset after the handler returned (process-then-commit, section 6.5).
    async fn ack(&self, delivery: &Delivery) -> Result<(), TransportError> {
        Self::commit(Self::handle(delivery)?).await
    }
}

impl HeaderPublisher for KafkaTransport {
    /// Publishes `body` with `headers` as record headers beside the `bq-` projection; blank keys
    /// and values are skipped and a `bq-` header always wins a collision.
    async fn publish_with_headers(
        &self,
        queue: &str,
        body: &[u8],
        headers: &HashMap<String, String>,
    ) -> Result<(), TransportError> {
        let record = publish_record(
            self.inner.options.topic(queue),
            body,
            None,
            headers,
            now_ms(),
        );
        self.write(&record).await
    }
}

impl Releaser for KafkaTransport {
    /// A release (the caller asked for one, section 6.5): the message goes to its retry tier,
    /// `<topic>.retry.<n>` with `n = min(attempts, N - 1) + 1`, with `attempts + 1`, and the
    /// original offset is committed. The tier sets the delay: `delay` is not applied. Without retry
    /// tiers a release cannot be honoured and fails with [`UsageError::RetryTiersRequired`] (the
    /// record is handed out again, as for any failed write). A body that is not an envelope yields
    /// [`ReleaseError::Unsupported`].
    async fn release(&self, delivery: &Delivery, _delay: Duration) -> Result<(), ReleaseError> {
        let handle = Self::handle(delivery).map_err(ReleaseError::Failed)?;
        self.republish_to_tier(delivery, handle).await
    }

    /// A retry under the attempt cap (section 6.5). With retry tiers it is the tier republish of
    /// `release`. Without tiers the record is retried *in place*: nothing is
    /// written, the offset is not committed and the next `pop` hands the same record out again with
    /// a delivery count one higher, until the runtime's attempt cap settles it. A body that is not
    /// an envelope is never retried through the work topic and yields [`ReleaseError::Unsupported`].
    async fn release_for_retry(
        &self,
        delivery: &Delivery,
        delay: Duration,
    ) -> Result<(), ReleaseError> {
        // Poison is never retried, with or without tiers: the runtime then drops it at once
        // (`dead_letter_disabled`) or has dead-lettered it already.
        if !is_retryable(&delivery.body) {
            return Err(ReleaseError::Unsupported);
        }
        if !self.inner.options.retry_tiers.is_empty() {
            return self.release(delivery, delay).await;
        }
        let handle = Self::handle(delivery).map_err(ReleaseError::Failed)?;
        if !is_retryable(&delivery.body) {
            return Err(ReleaseError::Unsupported);
        }
        handle.consumer.redeliver(&handle.record, None, false);
        Ok(())
    }
}

impl KafkaTransport {
    async fn republish_to_tier(
        &self,
        delivery: &Delivery,
        handle: &Handle,
    ) -> Result<(), ReleaseError> {
        let options = &self.inner.options;
        let key = handle.record.key.as_deref();
        let built = retry_record(
            &handle.record.topic,
            &options.retry_tiers,
            &delivery.body,
            key,
            &delivery.headers,
            now_ms(),
        );
        let (record, _) = match built {
            Ok(built) => built,
            Err(UsageError::UndecodableBody) => return Err(ReleaseError::Unsupported),
            Err(e) => {
                Self::rewind(handle);
                return Err(ReleaseError::Failed(usage_err(e)));
            }
        };
        if let Err(e) = self.write(&record).await {
            Self::rewind(handle);
            return Err(ReleaseError::Failed(e));
        }
        Self::commit(handle).await.map_err(ReleaseError::Failed)
    }
}

impl DeadLetterSettler for KafkaTransport {
    /// Writes `body` to `dlq_queue` with the key of the consumed record, then commits its offset:
    /// one gated step, so the runtime does not acknowledge the delivery again. A failed write
    /// leaves the offset uncommitted and hands the record out again.
    async fn dead_letter(
        &self,
        delivery: &Delivery,
        dlq_queue: &str,
        body: &[u8],
    ) -> Result<(), TransportError> {
        let handle = Self::handle(delivery)?;
        let record = publish_record(
            self.inner.options.topic(dlq_queue),
            body,
            handle.record.key.clone(),
            &HashMap::new(),
            now_ms(),
        );
        if let Err(e) = self.write(&record).await {
            Self::rewind(handle);
            return Err(e);
        }
        Self::commit(handle).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::record::{HEADER_ATTEMPTS, header};

    /// The `bq-attempts` header value of `record`.
    fn attempts_header(record: &InRecord) -> Option<String> {
        header(&record.headers, HEADER_ATTEMPTS)
            .flatten()
            .map(|v| String::from_utf8_lossy(v).into_owned())
    }

    #[test]
    fn debug_never_prints_a_credential() {
        let transport = KafkaTransport::new(
            Options::new("host:9092")
                .set("sasl.password", "s3cret")
                .set("sasl.username", "svc"),
        );
        let text = format!("{transport:?}");
        assert!(!text.contains("s3cret"));
        assert!(text.contains("sasl.password"));
    }

    #[test]
    fn transient_conditions_are_the_ones_the_native_client_recovers_from() {
        let transient = KafkaError::MessageConsumption(RDKafkaErrorCode::BrokerTransportFailure);
        assert!(is_transient(&transient));
        let topic = KafkaError::MessageConsumption(RDKafkaErrorCode::UnknownTopicOrPartition);
        assert!(is_transient(&topic));
        let fatal = KafkaError::MessageConsumption(RDKafkaErrorCode::TopicAuthorizationFailed);
        assert!(!is_transient(&fatal));
    }

    #[test]
    fn the_consumer_owns_manual_commit_whatever_the_extras_say() {
        let transport = KafkaTransport::new(
            Options::new("host:9092")
                .group_id("g")
                .client_id("c")
                .set("enable.auto.commit", "true")
                .set("group.id", "other")
                .set("bootstrap.servers", "elsewhere:1"),
        );
        let config = transport.consumer_config("g");
        let map = config.config_map();
        assert_eq!(map["enable.auto.commit"], "false");
        assert_eq!(map["group.id"], "g");
        assert_eq!(map["bootstrap.servers"], "host:9092");
        assert_eq!(map["client.id"], "c");
        assert_eq!(map["auto.offset.reset"], "earliest");
    }

    #[test]
    fn a_caller_may_override_the_offset_reset_default() {
        let transport =
            KafkaTransport::new(Options::new("host:9092").set("auto.offset.reset", "latest"));
        assert_eq!(
            transport.consumer_config("g").config_map()["auto.offset.reset"],
            "latest"
        );
    }

    #[test]
    fn the_topic_is_the_queue_behind_the_prefix() {
        let options = Options::new("h:1").topic_prefix("bq.");
        assert_eq!(options.topic("orders"), "bq.orders");
        assert_eq!(Options::new("h:1").topic("orders"), "orders");
    }

    #[test]
    fn retry_tiers_are_sorted() {
        let options = Options::new("h:1").retry_tiers_ms([30_000, 5_000]);
        assert_eq!(
            options.configured_retry_tiers(),
            [Duration::from_millis(5_000), Duration::from_millis(30_000)]
        );
    }

    #[test]
    fn a_header_lookup_finds_the_first_one() {
        let record = InRecord {
            topic: "t".to_owned(),
            partition: 0,
            offset: 0,
            timestamp_ms: None,
            key: None,
            value: None,
            headers: vec![
                ("bq-attempts".to_owned(), Some(b"2".to_vec())),
                ("bq-attempts".to_owned(), Some(b"9".to_vec())),
            ],
        };
        assert_eq!(attempts_header(&record).as_deref(), Some("2"));
    }

    #[tokio::test]
    async fn consuming_without_a_group_is_a_usage_error_and_nothing_connects() {
        let transport = KafkaTransport::new(Options::new("127.0.0.1:1"));
        let err = transport.pop("orders", Duration::from_millis(10)).await;
        let message = err.expect_err("no group id").to_string();
        assert!(message.contains("consumer group"), "{message}");
    }

    #[tokio::test]
    async fn a_delay_without_tiers_or_above_the_largest_tier_is_an_error_before_any_write() {
        let body = br#"{"job":"urn:acme:a","trace_id":"t","data":{},"meta":{"id":"i","queue":"q","lang":"php","schema_version":1,"created_at":1},"attempts":0}"#;
        let none = KafkaTransport::new(Options::new("127.0.0.1:1"));
        let err = none
            .publish_delayed("orders", body, Duration::from_millis(1))
            .await
            .expect_err("no tiers");
        assert!(err.to_string().contains("retry tiers"), "{err}");
        let tiered = KafkaTransport::new(Options::new("127.0.0.1:1").retry_tiers_ms([1_000]));
        let err = tiered
            .publish_delayed("orders", body, Duration::from_millis(1_001))
            .await
            .expect_err("above the largest tier");
        assert!(err.to_string().contains("exceeds"), "{err}");
    }

    #[tokio::test]
    async fn a_closed_transport_refuses_work() {
        let transport = KafkaTransport::new(Options::new("127.0.0.1:1").group_id("g"));
        transport.close().await.unwrap();
        transport.close().await.unwrap();
        let err = transport.publish("q", b"x").await.expect_err("closed");
        assert!(err.to_string().contains("closed"), "{err}");
    }
}
