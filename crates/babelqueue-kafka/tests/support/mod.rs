//! Helpers shared by the live tests and the conformance runner: a raw librdkafka client to put
//! records on a topic and read them back, independent of the transport under test.
//!
//! The broker comes from `KAFKA_BROKERS`. There is deliberately no default: a test that falls back
//! to the well-known local port would touch whatever broker another project runs there. With
//! `BQ_REQUIRE_KAFKA` set a missing broker FAILS; without it the live tests skip and say so.

#![allow(dead_code)]

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer, StreamConsumer};
use rdkafka::message::{Header, Headers, Message, OwnedHeaders};
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::topic_partition_list::{Offset, TopicPartitionList};
use rdkafka::util::Timeout;

pub fn brokers() -> Option<String> {
    std::env::var("KAFKA_BROKERS")
        .ok()
        .filter(|u| !u.is_empty())
}

pub fn require_kafka() -> bool {
    std::env::var("BQ_REQUIRE_KAFKA").is_ok_and(|v| !v.is_empty())
}

/// The broker, or `None` after saying the test is skipped. With `BQ_REQUIRE_KAFKA` a missing broker
/// panics instead.
pub fn brokers_or_skip(what: &str) -> Option<String> {
    match brokers() {
        Some(brokers) => Some(brokers),
        None => {
            assert!(
                !require_kafka(),
                "BQ_REQUIRE_KAFKA is set and {what} needs a broker: KAFKA_BROKERS is not set (there is no default broker)"
            );
            eprintln!(
                "SKIPPED {what}: KAFKA_BROKERS is not set (set BQ_REQUIRE_KAFKA to make this a failure)"
            );
            None
        }
    }
}

pub fn unique(prefix: &str) -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    format!("{prefix}{nanos}-{}-{n}", std::process::id())
}

/// A record as read back from a topic.
#[derive(Debug, Clone)]
pub struct Got {
    pub partition: i32,
    pub offset: i64,
    pub key: Option<Vec<u8>>,
    pub value: Option<Vec<u8>>,
    pub headers: Vec<(String, Option<Vec<u8>>)>,
    pub timestamp_ms: Option<i64>,
}

impl Got {
    pub fn header(&self, name: &str) -> Option<String> {
        self.headers
            .iter()
            .find(|(k, _)| k == name)
            .and_then(|(_, v)| v.as_ref())
            .map(|v| String::from_utf8_lossy(v).into_owned())
    }

    pub fn has_header(&self, name: &str) -> bool {
        self.headers.iter().any(|(k, _)| k == name)
    }

    pub fn json(&self) -> serde_json::Value {
        serde_json::from_slice(self.value.as_deref().expect("a value")).expect("a JSON value")
    }
}

fn base_config(brokers: &str) -> ClientConfig {
    let mut config = ClientConfig::new();
    config.set("bootstrap.servers", brokers);
    config
}

pub fn producer(brokers: &str) -> FutureProducer {
    base_config(brokers)
        .set("message.timeout.ms", "15000")
        .create()
        .expect("a producer")
}

/// Writes one record with headers (a `None` value is a header with a null value) and waits for the
/// broker's acknowledgement.
pub async fn produce(
    brokers: &str,
    topic: &str,
    key: Option<&[u8]>,
    value: &[u8],
    headers: &[(&str, Option<&[u8]>)],
) {
    let producer = producer(brokers);
    let mut owned = OwnedHeaders::new();
    for (name, v) in headers {
        owned = owned.insert(Header {
            key: name,
            value: *v,
        });
    }
    let mut record = FutureRecord::<[u8], [u8]>::to(topic)
        .payload(value)
        .headers(owned);
    if let Some(key) = key {
        record = record.key(key);
    }
    producer
        .send(record, Timeout::After(Duration::from_secs(15)))
        .await
        .unwrap_or_else(|(e, _)| panic!("producing to {topic}: {e}"));
}

/// Reads `topic` from the start, with a group of its own, until `count` records arrived or `wait`
/// has passed. With `count == 0` it reads for the whole `wait` (to assert that nothing is there).
pub async fn read_topic(brokers: &str, topic: &str, count: usize, wait: Duration) -> Vec<Got> {
    let consumer: StreamConsumer = base_config(brokers)
        .set("group.id", unique("bq-reader-"))
        .set("enable.auto.commit", "false")
        .set("auto.offset.reset", "earliest")
        .create()
        .expect("a reader");
    consumer.subscribe(&[topic]).expect("subscribe");
    let deadline = Instant::now() + wait;
    let mut got = Vec::new();
    while count == 0 || got.len() < count {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            break;
        }
        match tokio::time::timeout(left, consumer.recv()).await {
            Err(_) => break,
            Ok(Ok(message)) => got.push(Got {
                partition: message.partition(),
                offset: message.offset(),
                key: message.key().map(<[u8]>::to_vec),
                value: message.payload().map(<[u8]>::to_vec),
                headers: message
                    .headers()
                    .map(|h| {
                        (0..h.count())
                            .filter_map(|i| h.try_get(i))
                            .map(|h| (h.key.to_owned(), h.value.map(<[u8]>::to_vec)))
                            .collect()
                    })
                    .unwrap_or_default(),
                timestamp_ms: message.timestamp().to_millis(),
            }),
            // The topic may not exist yet, or the group is still joining.
            Ok(Err(_)) => tokio::time::sleep(Duration::from_millis(100)).await,
        }
    }
    got
}

/// The offset `group` committed on partition 0 of `topic` (the next record to read), if any. The
/// group coordinator of a fresh broker may still be loading: a failed lookup is asked again.
pub fn committed_offset(brokers: &str, group: &str, topic: &str) -> Option<i64> {
    let consumer: BaseConsumer = base_config(brokers)
        .set("group.id", group)
        .set("enable.auto.commit", "false")
        .create()
        .expect("a consumer");
    let mut attempts = 0;
    let committed = loop {
        let mut list = TopicPartitionList::new();
        list.add_partition(topic, 0);
        match consumer.committed_offsets(list, Duration::from_secs(10)) {
            Ok(committed) => break committed,
            Err(e) if attempts < 20 => {
                attempts += 1;
                eprintln!("committed offsets of {group}: {e}, asking again");
                std::thread::sleep(Duration::from_millis(300));
            }
            Err(e) => panic!("committed offsets: {e}"),
        }
    };
    match committed.find_partition(topic, 0)?.offset() {
        Offset::Offset(n) => Some(n),
        _ => None,
    }
}
