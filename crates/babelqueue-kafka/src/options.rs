//! Configuration of a [`KafkaTransport`](crate::KafkaTransport).

use std::collections::BTreeMap;
use std::fmt;
use std::time::Duration;

/// The RECOMMENDED retry tier list of broker-bindings section 6.4, in milliseconds: 5 s, 30 s,
/// 5 min and 30 min. Retry tiers are opt-in: the transport enables none by itself.
pub const DEFAULT_RETRY_TIERS_MS: [u64; 4] = [5_000, 30_000, 300_000, 1_800_000];

/// The RECOMMENDED retry tier list of broker-bindings section 6.4 as durations. See
/// [`DEFAULT_RETRY_TIERS_MS`].
pub const DEFAULT_RETRY_TIERS: [Duration; 4] = [
    Duration::from_millis(DEFAULT_RETRY_TIERS_MS[0]),
    Duration::from_millis(DEFAULT_RETRY_TIERS_MS[1]),
    Duration::from_millis(DEFAULT_RETRY_TIERS_MS[2]),
    Duration::from_millis(DEFAULT_RETRY_TIERS_MS[3]),
];

/// Options of a [`KafkaTransport`](crate::KafkaTransport). Build one with [`Options::new`] and the
/// builder methods.
///
/// Connection settings have their own methods; every other librdkafka setting goes through
/// [`Options::set`] as a string key and value (`security.protocol`, `sasl.mechanisms`, `ssl.*`, ...).
/// The transport owns `bootstrap.servers`, `group.id`, `client.id` and `enable.auto.commit`
/// (broker-bindings section 6.6 requires manual commit): a [`set`](Options::set) of those keys is
/// overridden. Credentials passed through [`set`](Options::set) are never printed: `Debug` shows
/// the key names only.
#[derive(Clone)]
pub struct Options {
    pub(crate) brokers: String,
    pub(crate) group_id: Option<String>,
    pub(crate) reinject_group_id: Option<String>,
    pub(crate) client_id: String,
    pub(crate) topic_prefix: String,
    pub(crate) retry_tiers: Vec<Duration>,
    pub(crate) produce_timeout: Duration,
    pub(crate) partitions: i32,
    pub(crate) replication_factor: i32,
    pub(crate) extra: BTreeMap<String, String>,
}

impl fmt::Debug for Options {
    // `extra` may hold `sasl.password` or a private key: only its key names are printed.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Options")
            .field("brokers", &self.brokers)
            .field("group_id", &self.group_id)
            .field("reinject_group_id", &self.reinject_group_id)
            .field("client_id", &self.client_id)
            .field("topic_prefix", &self.topic_prefix)
            .field("retry_tiers", &self.retry_tiers)
            .field("produce_timeout", &self.produce_timeout)
            .field("partitions", &self.partitions)
            .field("replication_factor", &self.replication_factor)
            .field("extra_keys", &self.extra.keys().collect::<Vec<_>>())
            .finish()
    }
}

impl Options {
    /// Options for the comma-separated `host:port` bootstrap list `brokers`: no group id (so the
    /// transport can publish but not consume), no topic prefix, no retry tiers, the client id
    /// `babelqueue-rust`, a 30 s produce timeout, one partition and the broker's default
    /// replication factor for topics created by [`declare_topics`](crate::KafkaTransport::declare_topics).
    #[must_use]
    pub fn new(brokers: impl Into<String>) -> Self {
        Self {
            brokers: brokers.into(),
            group_id: None,
            reinject_group_id: None,
            client_id: "babelqueue-rust".to_owned(),
            topic_prefix: String::new(),
            retry_tiers: Vec::new(),
            produce_timeout: Duration::from_secs(30),
            partitions: 1,
            replication_factor: -1,
            extra: BTreeMap::new(),
        }
    }

    /// The consumer group of the consumer (`group.id`). Required to consume: offset commits are
    /// per group (section 6.6).
    #[must_use]
    pub fn group_id(mut self, group_id: impl Into<String>) -> Self {
        self.group_id = Some(group_id.into());
        self
    }

    /// The consumer group of the re-inject consumer ([`KafkaTransport::reinjector`](crate::KafkaTransport::reinjector)),
    /// which should differ from the work consumers' group. Defaults to `<group_id>-reinject`.
    #[must_use]
    pub fn reinject_group_id(mut self, group_id: impl Into<String>) -> Self {
        self.reinject_group_id = Some(group_id.into());
        self
    }

    /// The client id shown in broker logs and metrics (`client.id`, default `babelqueue-rust`).
    #[must_use]
    pub fn client_id(mut self, client_id: impl Into<String>) -> Self {
        self.client_id = client_id.into();
        self
    }

    /// A prefix added to every queue name to form the topic (`<prefix><queue>`, section 6.1);
    /// empty by default, `bq.` is recommended on a shared cluster. Retry and dead-letter topics
    /// follow the prefixed work topic.
    #[must_use]
    pub fn topic_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.topic_prefix = prefix.into();
        self
    }

    /// Enables the retry-topic pattern with these delay tiers (section 6.4): tier `n` (1-based, in
    /// ascending order of delay) is the topic `<topic>.retry.<n>`. The tiers are sorted. Without
    /// tiers a failed handler is retried in place (section 6.5) and a delay is an error. Pass
    /// [`DEFAULT_RETRY_TIERS`] for the recommended list.
    ///
    /// A deployment that sets tiers must run a [`Reinjector`](crate::Reinjector), or retried and
    /// delayed messages never return to their work topic.
    #[must_use]
    pub fn retry_tiers(mut self, tiers: impl IntoIterator<Item = Duration>) -> Self {
        self.retry_tiers = tiers.into_iter().collect();
        self.retry_tiers.sort_unstable();
        self
    }

    /// [`Options::retry_tiers`] from millisecond values.
    #[must_use]
    pub fn retry_tiers_ms(self, tiers: impl IntoIterator<Item = u64>) -> Self {
        self.retry_tiers(tiers.into_iter().map(Duration::from_millis))
    }

    /// How long a publish waits for the broker's acknowledgement before it fails (default 30 s;
    /// librdkafka's `message.timeout.ms`).
    #[must_use]
    pub fn produce_timeout(mut self, timeout: Duration) -> Self {
        self.produce_timeout = timeout.max(Duration::from_millis(1));
        self
    }

    /// The partition count of topics created by [`declare_topics`](crate::KafkaTransport::declare_topics)
    /// (default 1, the queue-like FIFO of section 6.1).
    #[must_use]
    pub fn partitions(mut self, partitions: i32) -> Self {
        self.partitions = partitions.max(1);
        self
    }

    /// The replication factor of topics created by [`declare_topics`](crate::KafkaTransport::declare_topics);
    /// `-1` (the default) leaves it to the broker.
    #[must_use]
    pub fn replication_factor(mut self, replication_factor: i32) -> Self {
        self.replication_factor = replication_factor;
        self
    }

    /// Sets any other librdkafka configuration property (TLS, SASL, timeouts, ...), for the
    /// producer, the consumers and the admin client alike. See the librdkafka `CONFIGURATION.md`.
    #[must_use]
    pub fn set(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.extra.insert(key.into(), value.into());
        self
    }

    /// The configured retry tiers, ascending.
    #[must_use]
    pub fn configured_retry_tiers(&self) -> &[Duration] {
        &self.retry_tiers
    }

    /// The topic of `queue`: the queue name behind the configured prefix.
    pub(crate) fn topic(&self, queue: &str) -> String {
        format!("{}{queue}", self.topic_prefix)
    }
}
