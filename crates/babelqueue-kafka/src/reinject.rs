//! The re-inject consumer of the retry-topic pattern (broker-bindings section 6.4).

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

use babelqueue::TransportError;
use rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
use rdkafka::topic_partition_list::{Offset, TopicPartitionList};

use crate::error::UsageError;
use crate::options::Options;
use crate::record::{InRecord, reinject_record, retry_topic};
use crate::transport::{KafkaTransport, client_err, is_transient, now_ms, owned, usage_err};

/// The longest the loop sleeps before it looks at the shutdown signal and the held records again.
const TICK: Duration = Duration::from_millis(500);

/// A record parked until its tier has elapsed. Its partition is paused meanwhile.
struct Held {
    record: InRecord,
    due: Instant,
}

/// Drains the retry topics `<topic>.retry.<n>` back into their work topics (broker-bindings
/// section 6.4). Kafka has no delayed delivery: the retry-topic pattern parks a record in a tier
/// topic, and this consumer carries it back once the tier has elapsed. A deployment that sets
/// [`Options::retry_tiers`] MUST run one `Reinjector` for its work topics, or retried and delayed
/// messages are never redelivered. Build one with [`KafkaTransport::reinjector`].
///
/// For every record of `<topic>.retry.<n>` it:
///
/// * waits until `record.timestamp + tier`, clamped to `[now, now + tier]`, by pausing the
///   partition and polling on, so the consumer stays in its group however long the tier is, and
///   partitions wait independently;
/// * writes the value and the key, byte for byte, to the topic in `bq-original-topic`, without
///   decoding the value and without touching `attempts`; it drops `bq-delay` and
///   `bq-original-topic` and keeps every other header (`traceparent` included);
/// * commits the retry-topic offset only after the broker acknowledged that write. A failed write
///   is tried again and never committed (at-least-once).
///
/// The retry topics SHOULD be created with `message.timestamp.type=LogAppendTime`
/// ([`KafkaTransport::declare_topics`] does), so the broker's clock sets `record.timestamp`.
pub struct Reinjector {
    transport: KafkaTransport,
    group_id: String,
    /// Retry topic to its tier.
    tiers: HashMap<String, Duration>,
    /// The retry topics, in a stable order.
    topics: Vec<String>,
}

impl std::fmt::Debug for Reinjector {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Reinjector")
            .field("group_id", &self.group_id)
            .field("topics", &self.topics)
            .finish_non_exhaustive()
    }
}

impl KafkaTransport {
    /// A [`Reinjector`] for the retry topics of `queues` (every configured tier of every queue).
    ///
    /// # Errors
    ///
    /// [`UsageError::RetryTiersRequired`] without retry tiers, [`UsageError::GroupIdRequired`]
    /// without a consumer group (the re-inject group is `<group_id>-reinject` unless
    /// [`Options::reinject_group_id`] says otherwise).
    pub fn reinjector(&self, queues: &[&str]) -> Result<Reinjector, TransportError> {
        let options: &Options = self.options();
        if options.retry_tiers.is_empty() {
            return Err(usage_err(UsageError::RetryTiersRequired));
        }
        let group_id = options
            .reinject_group_id
            .clone()
            .or_else(|| options.group_id.as_ref().map(|g| format!("{g}-reinject")))
            .ok_or_else(|| usage_err(UsageError::GroupIdRequired))?;
        let mut tiers = HashMap::new();
        let mut topics = Vec::new();
        for queue in queues {
            let work = options.topic(queue);
            for (index, tier) in options.retry_tiers.iter().enumerate() {
                let topic = retry_topic(&work, index + 1);
                tiers.insert(topic.clone(), *tier);
                topics.push(topic);
            }
        }
        Ok(Reinjector {
            transport: self.clone(),
            group_id,
            tiers,
            topics,
        })
    }
}

impl Reinjector {
    /// Consumes the retry topics until `shutdown` resolves, then returns `Ok`. Records that were
    /// read but not yet carried back stay uncommitted and are read again by the next run.
    ///
    /// # Errors
    ///
    /// The client's error when the consumer cannot be created or fails for a reason it does not
    /// recover from by itself.
    pub async fn run<S: Future<Output = ()>>(&self, shutdown: S) -> Result<(), TransportError> {
        let consumer: Arc<StreamConsumer> = Arc::new(
            self.transport
                .consumer_config(&self.group_id)
                .create()
                .map_err(|e| client_err(&e))?,
        );
        let topics: Vec<&str> = self.topics.iter().map(String::as_str).collect();
        consumer.subscribe(&topics).map_err(|e| client_err(&e))?;
        let mut shutdown = pin!(shutdown);
        // The records of a paused partition, oldest first.
        let mut held: HashMap<(String, i32), VecDeque<Held>> = HashMap::new();
        loop {
            // Carry what is due.
            let now = Instant::now();
            let due_keys: Vec<(String, i32)> = held
                .iter()
                .filter(|(_, queue)| queue.front().is_some_and(|h| h.due <= now))
                .map(|(key, _)| key.clone())
                .collect();
            for key in due_keys {
                let Some(next) = held.get(&key).and_then(|queue| queue.front()) else {
                    continue;
                };
                if !self.carry(&consumer, &next.record, shutdown.as_mut()).await {
                    return Ok(());
                }
                if let Some(queue) = held.get_mut(&key) {
                    queue.pop_front();
                    if queue.is_empty() {
                        held.remove(&key);
                        resume(&consumer, &key.0, key.1);
                    }
                }
            }
            let wait = held
                .values()
                .filter_map(|queue| queue.front())
                .map(|h| h.due.saturating_duration_since(Instant::now()))
                .min()
                .map_or(TICK, |next| next.min(TICK));
            let received = tokio::select! {
                () = &mut shutdown => return Ok(()),
                received = tokio::time::timeout(wait, consumer.recv()) => received,
            };
            let message = match received {
                Err(_) => continue,
                Ok(Ok(message)) => message,
                Ok(Err(e)) if is_transient(&e) => {
                    tracing::warn!(error = %e, "babelqueue-kafka: re-inject: the broker is not ready, waiting");
                    tokio::time::sleep(Duration::from_millis(250)).await;
                    continue;
                }
                Ok(Err(e)) => return Err(client_err(&e)),
            };
            let record = owned(&message);
            drop(message);
            let tier = self
                .tiers
                .get(&record.topic)
                .copied()
                .unwrap_or(Duration::ZERO);
            let key = (record.topic.clone(), record.partition);
            let wait = wait_for(record.timestamp_ms, tier, now_ms());
            if wait.is_zero() && !held.contains_key(&key) {
                if !self.carry(&consumer, &record, shutdown.as_mut()).await {
                    return Ok(());
                }
                continue;
            }
            // Park it and pause the partition: the consumer keeps polling (it stays in its group)
            // while the tier runs out, and nothing behind the record is read before it.
            if !held.contains_key(&key) {
                pause(&consumer, &key.0, key.1);
            }
            held.entry(key).or_default().push_back(Held {
                record,
                due: Instant::now() + wait,
            });
        }
    }

    /// Writes the record to its work topic until the broker acknowledges it, then commits the
    /// retry-topic offset. `false` when `shutdown` resolved first.
    async fn carry<S: Future<Output = ()>>(
        &self,
        consumer: &Arc<StreamConsumer>,
        record: &InRecord,
        mut shutdown: std::pin::Pin<&mut S>,
    ) -> bool {
        let out = reinject_record(record);
        let mut pause = Duration::from_millis(100);
        loop {
            let attempt = tokio::select! {
                () = shutdown.as_mut() => return false,
                attempt = self.transport.write(&out) => attempt,
            };
            match attempt {
                Ok(()) => break,
                Err(e) => {
                    tracing::warn!(
                        topic = %out.topic,
                        error = %e,
                        "babelqueue-kafka: re-inject: the write failed, trying again"
                    );
                    tokio::select! {
                        () = shutdown.as_mut() => return false,
                        () = tokio::time::sleep(pause) => {}
                    }
                    pause = (pause * 2).min(Duration::from_secs(5));
                }
            }
        }
        // Commit only after the broker acknowledged the write above.
        let mut pause = Duration::from_millis(100);
        loop {
            let consumer_c = Arc::clone(consumer);
            let (topic, partition, offset) =
                (record.topic.clone(), record.partition, record.offset);
            let commit = tokio::task::spawn_blocking(move || {
                let mut offsets = TopicPartitionList::new();
                offsets.add_partition_offset(&topic, partition, Offset::Offset(offset + 1))?;
                consumer_c.commit(&offsets, CommitMode::Sync)
            });
            let outcome = tokio::select! {
                () = shutdown.as_mut() => return false,
                outcome = commit => outcome,
            };
            match outcome {
                Ok(Ok(())) => return true,
                other => {
                    tracing::warn!(
                        topic = %record.topic,
                        "babelqueue-kafka: re-inject: the commit failed ({}), trying again",
                        match other {
                            Ok(Err(e)) => e.to_string(),
                            Err(e) => e.to_string(),
                            Ok(Ok(())) => String::new(),
                        }
                    );
                    tokio::select! {
                        () = shutdown.as_mut() => return false,
                        () = tokio::time::sleep(pause) => {}
                    }
                    pause = (pause * 2).min(Duration::from_secs(5));
                }
            }
        }
    }
}

/// How long a record still has to wait: the target is `record.timestamp + tier`, clamped to
/// `[now, now + tier]` (section 6.4). The wait starts when the record was written to the retry
/// topic, never when it was consumed; a skewed timestamp can neither skip the delay (a record dated
/// in the future waits at most one tier) nor hold the record beyond it (an old record is carried at
/// once). A record without a timestamp counts as old.
pub(crate) fn wait_for(timestamp_ms: Option<i64>, tier: Duration, now_ms: i64) -> Duration {
    let Some(timestamp) = timestamp_ms else {
        return Duration::ZERO;
    };
    let tier_ms = i64::try_from(tier.as_millis()).unwrap_or(i64::MAX);
    let target = timestamp.saturating_add(tier_ms);
    let clamped = target.clamp(now_ms, now_ms.saturating_add(tier_ms));
    Duration::from_millis(u64::try_from(clamped - now_ms).unwrap_or(0))
}

fn partition_list(topic: &str, partition: i32) -> TopicPartitionList {
    let mut list = TopicPartitionList::new();
    list.add_partition(topic, partition);
    list
}

fn pause(consumer: &StreamConsumer, topic: &str, partition: i32) {
    if let Err(e) = consumer.pause(&partition_list(topic, partition)) {
        tracing::warn!(topic, partition, error = %e, "babelqueue-kafka: re-inject: pausing the partition failed");
    }
}

fn resume(consumer: &StreamConsumer, topic: &str, partition: i32) {
    if let Err(e) = consumer.resume(&partition_list(topic, partition)) {
        tracing::warn!(topic, partition, error = %e, "babelqueue-kafka: re-inject: resuming the partition failed");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TIER: Duration = Duration::from_millis(5_000);

    #[test]
    fn a_fresh_record_waits_the_whole_tier() {
        assert_eq!(wait_for(Some(1_000), TIER, 1_000), TIER);
    }

    #[test]
    fn a_record_waits_what_is_left_of_its_tier() {
        assert_eq!(
            wait_for(Some(1_000), TIER, 3_000),
            Duration::from_millis(3_000)
        );
    }

    #[test]
    fn an_old_record_is_carried_at_once() {
        assert_eq!(wait_for(Some(1_000), TIER, 60_000), Duration::ZERO);
        assert_eq!(wait_for(None, TIER, 60_000), Duration::ZERO);
    }

    #[test]
    fn a_record_dated_in_the_future_waits_at_most_one_tier() {
        assert_eq!(wait_for(Some(10_000_000), TIER, 1_000), TIER);
    }

    #[test]
    fn a_reinjector_needs_tiers_and_a_group() {
        let none = KafkaTransport::new(Options::new("h:1").group_id("g"));
        assert!(none.reinjector(&["orders"]).is_err());
        let ungrouped = KafkaTransport::new(Options::new("h:1").retry_tiers_ms([1_000]));
        assert!(ungrouped.reinjector(&["orders"]).is_err());
    }

    #[test]
    fn a_reinjector_consumes_every_tier_of_every_queue_in_its_own_group() {
        let transport = KafkaTransport::new(
            Options::new("h:1")
                .group_id("workers")
                .topic_prefix("bq.")
                .retry_tiers_ms([1_000, 2_000]),
        );
        let reinjector = transport.reinjector(&["orders", "mail"]).unwrap();
        assert_eq!(reinjector.group_id, "workers-reinject");
        assert_eq!(
            reinjector.topics,
            [
                "bq.orders.retry.1",
                "bq.orders.retry.2",
                "bq.mail.retry.1",
                "bq.mail.retry.2"
            ]
        );
        assert_eq!(
            reinjector.tiers["bq.orders.retry.2"],
            Duration::from_millis(2_000)
        );
    }
}
