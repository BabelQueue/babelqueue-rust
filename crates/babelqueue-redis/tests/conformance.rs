//! The Redis conformance runner (GR-5): the `redis`, `redis_layout` and `redis_delay` sections of
//! the vendored suite under `testdata/conformance/`, run against this crate.
//!
//! * `redis_delay` and the static key names of `redis_layout` need no broker.
//! * `redis` (payload identity) and the behavioural blocks of `redis_layout` (the zset and legacy
//!   state machines) replay against a live Redis named by `REDIS_URL` (no default: a run
//!   without it never reaches for a Redis that happens to listen on the well-known port), with the clock pinned per step. When `BQ_REQUIRE_REDIS` is set a
//!   missing broker FAILS; when it is unset those cases skip and say so. Each case uses its own
//!   queue name and deletes only its own keys, never `FLUSHDB`.
//! * Since conformance 1.14.0 the `retry` op (the SDK's real consumer path below the cap, with the
//!   clock pinned and `backoff` as a fixed base delay) and the expectations `processing_json`,
//!   `ready_json` and the `raw_json` of a `deadlines` entry run `redis_layout.legacy_retry_delay`;
//!   a row with a positive `release_delay` is a `skip` citing ADR-0044 (this SDK has no explicit
//!   failure-delay option).
//! * `results_json` runs every case of the three sections and, when `BQ_CONFORMANCE_RESULTS` names
//!   a path, merges them into that `results.json` (the core runner writes its sections the same
//!   way). Asking for the file needs a broker, as `BQ_REQUIRE_REDIS` does: a results file without the
//!   live cases would be incomplete.

use std::collections::{BTreeSet, HashMap};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use babelqueue::results::{CaseResult, Results, manifest_case_ids};
use babelqueue::{
    App, Backoff, DeadLetterSettler, Delivery, Envelope, HandlerError, ReleaseError, Releaser,
    TerminalDropEvent, Transport, UnknownUrnStrategy,
};
use babelqueue_redis::{Layout, Options, RedisTransport, delay_score, legacy_keys, zset_keys};
use redis::aio::MultiplexedConnection;
use serde_json::Value;

/// One entry per case of a section: the manifest case id and the violations found (empty = pass).
type Outcomes = Vec<(String, Vec<String>)>;

fn suite_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../testdata/conformance")
}

fn manifest() -> Value {
    let raw = fs::read(suite_dir().join("manifest.json")).expect("read manifest.json");
    serde_json::from_slice(&raw).expect("parse manifest.json")
}

/// The broker to test against. There is deliberately no default: a test that falls back to the
/// well-known local port would touch whatever Redis another project runs there.
fn redis_url() -> Option<String> {
    std::env::var("REDIS_URL").ok().filter(|u| !u.is_empty())
}

fn require_redis() -> bool {
    std::env::var("BQ_REQUIRE_REDIS").is_ok_and(|v| !v.is_empty())
}

/// An admin connection to the broker, or the reason there is none.
async fn admin() -> Result<MultiplexedConnection, String> {
    let Some(url) = redis_url() else {
        return Err("REDIS_URL is not set (there is no default broker)".to_owned());
    };
    let client = redis::Client::open(url.as_str()).map_err(|e| format!("bad REDIS_URL: {e}"))?;
    let connect = async {
        let mut conn = client.get_multiplexed_async_connection().await?;
        redis::cmd("PING").query_async::<String>(&mut conn).await?;
        Ok::<_, redis::RedisError>(conn)
    };
    match tokio::time::timeout(Duration::from_secs(3), connect).await {
        Ok(Ok(conn)) => Ok(conn),
        Ok(Err(e)) => Err(format!("no redis broker at {url}: {e}")),
        Err(_) => Err(format!("no redis broker at {url}: timed out")),
    }
}

/// The admin connection, or `None` after saying the live cases are skipped. With
/// `BQ_REQUIRE_REDIS` a missing broker panics instead.
async fn admin_or_skip(what: &str) -> Option<MultiplexedConnection> {
    match admin().await {
        Ok(conn) => Some(conn),
        Err(why) => {
            assert!(
                !require_redis(),
                "BQ_REQUIRE_REDIS is set and {what} needs a broker: {why}"
            );
            eprintln!("SKIPPED {what}: {why} (set BQ_REQUIRE_REDIS to make this a failure)");
            None
        }
    }
}

fn case_name(case: &Value) -> Option<String> {
    case.get("name")
        .and_then(Value::as_str)
        .filter(|n| !n.is_empty())
        .map(str::to_owned)
}

/// The prefix of a "violation" that is really a skip: a case this SDK is not subject to (the manifest
/// says which rows an SDK without a given option reports as `skip`), with the reason after it.
const SKIP_PREFIX: &str = "SKIP: ";

/// The skip reason of an outcome, when it is one.
fn skip_reason(violations: &[String]) -> Option<&str> {
    match violations {
        [only] => only.strip_prefix(SKIP_PREFIX),
        _ => None,
    }
}

fn assert_clean(section: &str, outcomes: &Outcomes) {
    let failures: Vec<String> = outcomes
        .iter()
        .filter(|(_, violations)| skip_reason(violations).is_none())
        .flat_map(|(id, violations)| violations.iter().map(move |v| format!("[{id}] {v}")))
        .collect();
    assert!(
        failures.is_empty(),
        "section {section:?}: {} violations across {} cases:\n{}",
        failures.len(),
        outcomes.len(),
        failures.join("\n")
    );
}

fn seconds(s: f64) -> Duration {
    Duration::from_nanos((s * 1e9).round() as u64)
}

// ---------------------------------------------------------------------------------------------
// redis_delay (no broker)
// ---------------------------------------------------------------------------------------------

fn eval_redis_delay() -> Outcomes {
    let manifest = manifest();
    let cases = manifest["redis_delay"]["cases"]
        .as_array()
        .expect("redis_delay cases");
    assert!(!cases.is_empty(), "redis_delay has no cases");
    cases
        .iter()
        .enumerate()
        .map(|(i, case)| {
            let id = case_name(case).unwrap_or_else(|| format!("redis_delay#{i}"));
            let now = case["now"].as_f64().expect("now");
            let delay = case["delay"].as_f64().expect("delay");
            let want = case["expect_score"].as_i64().expect("expect_score");
            let got = delay_score(now, seconds(delay));
            let violations = if got == want {
                vec![]
            } else {
                vec![format!("delay_score({now}, {delay}s) = {got}, want {want}")]
            };
            (id, violations)
        })
        .collect()
}

// ---------------------------------------------------------------------------------------------
// redis: payload identity
// ---------------------------------------------------------------------------------------------

/// A queue name no other case, test or process shares: wall clock, process id and a counter (the
/// tests of this file run concurrently and the clock alone can repeat).
fn unique(prefix: &str) -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    format!("{prefix}{nanos}-{}-{n}", std::process::id())
}

async fn eval_redis(admin: &MultiplexedConnection) -> Outcomes {
    let manifest = manifest();
    let file = manifest["redis"]["payload_identity"]["envelope_file"]
        .as_str()
        .expect("payload_identity.envelope_file");
    let want = fs::read(suite_dir().join(file)).expect("payload identity fixture");
    let mut violations = Vec::new();
    for (name, layout) in [("zset", Layout::Zset), ("legacy", Layout::Legacy)] {
        let queue = unique(&format!("bq-conformance-identity-{name}-"));
        let transport = RedisTransport::connect_with(
            &redis_url().expect("admin() connected"),
            Options::new().layout(layout),
        )
        .await
        .expect("connect");
        let mut cleanup = Cleanup::new(admin.clone(), &queue);
        cleanup.run().await;
        let outcome = async {
            transport
                .publish(&queue, &want)
                .await
                .map_err(|e| e.to_string())?;
            let delivery = transport
                .pop(&queue, Duration::from_secs(1))
                .await
                .map_err(|e| e.to_string())?
                .ok_or("pop returned nothing")?;
            let same = delivery.body == want;
            transport.ack(&delivery).await.map_err(|e| e.to_string())?;
            Ok::<bool, String>(same)
        }
        .await;
        match outcome {
            Ok(true) => {}
            Ok(false) => violations.push(format!(
                "{name}: the reserved element differs from the published bytes"
            )),
            Err(e) => violations.push(format!("{name}: {e}")),
        }
        cleanup.run().await;
    }
    vec![("payload_identity".to_owned(), violations)]
}

// ---------------------------------------------------------------------------------------------
// redis_layout: static key names and the behavioural state machines
// ---------------------------------------------------------------------------------------------

fn eval_layout_static() -> Outcomes {
    let manifest = manifest();
    let cases = manifest["redis_layout"]["cases"]
        .as_array()
        .expect("redis_layout cases");
    cases
        .iter()
        .enumerate()
        .map(|(i, case)| {
            let id = case_name(case).unwrap_or_else(|| format!("redis_layout#{i}"));
            let keys = zset_keys(
                case["key_prefix"].as_str().expect("key_prefix"),
                case["queue"].as_str().expect("queue"),
            );
            let got = [
                ("ready", keys.ready),
                ("delayed", keys.delayed),
                ("reserved", keys.reserved),
                ("notify", keys.notify),
            ];
            let violations = got
                .iter()
                .filter(|(name, key)| case["expect"][*name].as_str() != Some(key))
                .map(|(name, key)| format!("{name} key = {key:?}, want {}", case["expect"][*name]))
                .collect();
            (id, violations)
        })
        .collect()
}

/// Deletes only the keys of one case's queue (never `FLUSHDB`: the broker may be shared).
struct Cleanup {
    conn: MultiplexedConnection,
    keys: Vec<String>,
}

impl Cleanup {
    fn new(conn: MultiplexedConnection, queue: &str) -> Self {
        let mut keys = Vec::new();
        for q in [queue.to_owned(), format!("{queue}.dlq")] {
            let legacy = legacy_keys(&q);
            let zset = zset_keys("queues:", &q);
            keys.extend([legacy.ready, legacy.processing, legacy.deadlines]);
            keys.extend([zset.ready, zset.delayed, zset.reserved, zset.notify]);
        }
        // The legacy layout's DLQ has no notify list, but the dlq_key blocks assert it stays absent.
        keys.push(format!("{queue}.dlq:notify"));
        Self { conn, keys }
    }

    async fn run(&mut self) {
        redis::cmd("DEL")
            .arg(&self.keys)
            .query_async::<()>(&mut self.conn)
            .await
            .expect("cleanup");
    }
}

fn score_of(v: &Value) -> f64 {
    match v {
        Value::Number(n) => n.as_f64().expect("score"),
        Value::String(s) if s == "+inf" => f64::INFINITY,
        Value::String(s) => s.parse().expect("score string"),
        other => panic!("unsupported score {other}"),
    }
}

/// The member bytes of a `{member | member_json | body_json | token+raw}` entry, when it names one
/// exactly.
fn exact_member(entry: &Value) -> Option<String> {
    entry
        .get("member")
        .and_then(Value::as_str)
        .map(str::to_owned)
}

struct CaseRun {
    admin: MultiplexedConnection,
    transport: RedisTransport,
    clock: Arc<AtomicU64>,
    queue: String,
    layout: Layout,
    held: HashMap<String, Delivery>,
    /// The terminal-drop warnings the last `terminal` step captured (ADR-0044 decision 2).
    drops: Arc<Mutex<Vec<TerminalDropEvent>>>,
    /// `(meta.id, trace_id)` of the body the last `terminal` step handled: what the warning must name.
    terminal_identity: (String, String),
    violations: Vec<String>,
}

impl CaseRun {
    fn ready_key(&self) -> String {
        match self.layout {
            Layout::Legacy => self.queue.clone(),
            _ => zset_keys("queues:", &self.queue).ready,
        }
    }

    /// The default DLQ list of the case's layout (ADR-0043).
    fn dlq_key(&self) -> String {
        let dlq = format!("{}.dlq", self.queue);
        match self.layout {
            Layout::Legacy => dlq,
            _ => zset_keys("queues:", &dlq).ready,
        }
    }

    /// The DLQ key the other layout would use; it must stay empty.
    fn other_layout_dlq_key(&self) -> String {
        let dlq = format!("{}.dlq", self.queue);
        match self.layout {
            Layout::Legacy => zset_keys("queues:", &dlq).ready,
            _ => dlq,
        }
    }

    fn fail(&mut self, label: &str, what: String) {
        self.violations.push(format!("{label}: {what}"));
    }

    async fn lrange(&mut self, key: &str) -> Vec<Vec<u8>> {
        redis::cmd("LRANGE")
            .arg(key)
            .arg(0)
            .arg(-1)
            .query_async(&mut self.admin)
            .await
            .expect("LRANGE")
    }

    async fn llen(&mut self, key: &str) -> i64 {
        redis::cmd("LLEN")
            .arg(key)
            .query_async(&mut self.admin)
            .await
            .expect("LLEN")
    }

    async fn zrange(&mut self, key: &str) -> Vec<(Vec<u8>, f64)> {
        let flat: Vec<Vec<u8>> = redis::cmd("ZRANGE")
            .arg(key)
            .arg(0)
            .arg(-1)
            .arg("WITHSCORES")
            .query_async(&mut self.admin)
            .await
            .expect("ZRANGE");
        flat.chunks(2)
            .map(|pair| {
                let score = String::from_utf8_lossy(&pair[1])
                    .parse::<f64>()
                    .expect("score");
                (pair[0].clone(), score)
            })
            .collect()
    }

    /// Seeds the case's initial state.
    async fn seed(&mut self, state: &Value) {
        let zset = zset_keys("queues:", &self.queue);
        let ready = self.ready_key();
        let processing = legacy_keys(&self.queue).processing;
        let deadlines = legacy_keys(&self.queue).deadlines;
        for v in state["ready"].as_array().into_iter().flatten() {
            self.rpush(&ready, v.as_str().expect("ready member")).await;
        }
        for v in state["processing"].as_array().into_iter().flatten() {
            self.rpush(&processing, v.as_str().expect("processing member"))
                .await;
        }
        if self.layout == Layout::Zset {
            for _ in 0..state["notify"].as_i64().unwrap_or(0) {
                self.rpush(&zset.notify, "1").await;
            }
            for (key, field) in [(&zset.delayed, "delayed"), (&zset.reserved, "reserved")] {
                for d in state[field].as_array().into_iter().flatten() {
                    self.zadd(
                        key,
                        score_of(&d["score"]),
                        d["member"].as_str().expect("member").as_bytes(),
                    )
                    .await;
                }
            }
            if let Some(g) = state.get("delayed_generate") {
                let template = g["member"].as_str().expect("generate member");
                for i in 0..g["count"].as_u64().expect("count") {
                    let member = template.replace("%03d", &format!("{i:03}"));
                    self.zadd(&zset.delayed, score_of(&g["score"]), member.as_bytes())
                        .await;
                }
            }
        }
        for d in state["deadlines"].as_array().into_iter().flatten() {
            let member = exact_member(d).unwrap_or_else(|| {
                format!(
                    "{}:{}",
                    d["token"].as_str().expect("token"),
                    d["raw"].as_str().expect("raw")
                )
            });
            self.zadd(&deadlines, score_of(&d["score"]), member.as_bytes())
                .await;
        }
    }

    async fn rpush(&mut self, key: &str, value: &str) {
        redis::cmd("RPUSH")
            .arg(key)
            .arg(value.as_bytes())
            .query_async::<()>(&mut self.admin)
            .await
            .expect("RPUSH");
    }

    async fn zadd(&mut self, key: &str, score: f64, member: &[u8]) {
        redis::cmd("ZADD")
            .arg(key)
            .arg(score)
            .arg(member)
            .query_async::<()>(&mut self.admin)
            .await
            .expect("ZADD");
    }

    fn reservation(&self, label: &str, step: &Value) -> Result<Delivery, String> {
        match &step["reservation"] {
            Value::String(name) => self
                .held
                .get(name)
                .cloned()
                .ok_or_else(|| format!("{label}: no held reservation {name:?}")),
            Value::Object(literal) => Ok(RedisTransport::__legacy_delivery(
                &self.queue,
                literal["raw"].as_str().ok_or("reservation.raw")?.as_bytes(),
                literal["token"].as_str().ok_or("reservation.token")?,
            )),
            other => Err(format!("{label}: bad reservation {other}")),
        }
    }

    async fn step(&mut self, index: usize, step: &Value) {
        let op = step["op"].as_str().expect("op");
        let label = format!("step {index} ({op})");
        self.clock.store(
            step["now"].as_f64().expect("now").to_bits(),
            Ordering::SeqCst,
        );
        let mut outcome = String::new();
        let mut handler_body = Vec::new();
        let mut reported = None;
        let queue = self.queue.clone();
        let result: Result<(), String> = async {
            match op {
                "reserve" => {
                    let popped = self
                        .transport
                        .pop(&queue, Duration::ZERO)
                        .await
                        .map_err(|e| e.to_string())?;
                    match popped {
                        None => outcome = "empty".to_owned(),
                        Some(delivery) => {
                            outcome = if delivery.poison {
                                "poison"
                            } else {
                                "delivered"
                            }
                            .to_owned();
                            handler_body = delivery.body.clone();
                            reported = Some(delivery.delivery_count);
                            if let Some(name) = step["as"].as_str() {
                                self.held.insert(name.to_owned(), delivery);
                            }
                        }
                    }
                }
                "migrate" => self
                    .transport
                    .__migrate(&queue)
                    .await
                    .map_err(|e| e.to_string())?,
                "sweep" => self
                    .transport
                    .__sweep(&queue)
                    .await
                    .map_err(|e| e.to_string())?,
                "push_delayed" => self
                    .transport
                    .publish_delayed(
                        &queue,
                        step["body"].as_str().expect("body").as_bytes(),
                        seconds(step["delay"].as_f64().expect("delay")),
                    )
                    .await
                    .map_err(|e| e.to_string())?,
                "release" => {
                    let delivery = self.reservation(&label, step)?;
                    let delay = seconds(step["delay"].as_f64().unwrap_or(0.0));
                    match self.transport.release(&delivery, delay).await {
                        Ok(()) => {}
                        Err(ReleaseError::Unsupported) => return Err("release unsupported".into()),
                        Err(e) => return Err(e.to_string()),
                    }
                }
                "ack" => {
                    let delivery = self.reservation(&label, step)?;
                    self.transport
                        .ack(&delivery)
                        .await
                        .map_err(|e| e.to_string())?;
                }
                "dead_letter" => {
                    let delivery = self.reservation(&label, step)?;
                    // The App's DEFAULT DLQ name (ADR-0043); no explicit DLQ queue or key is configured.
                    let dlq = format!("{queue}.dlq");
                    let body = delivery.body.clone();
                    self.transport
                        .dead_letter(&delivery, &dlq, &body)
                        .await
                        .map_err(|e| e.to_string())?;
                }
                "terminal" => {
                    let delivery = self.reservation(&label, step)?;
                    self.terminal(step, delivery).await?;
                }
                "retry" => {
                    let delivery = self.reservation(&label, step)?;
                    self.retry(step, delivery).await?;
                }
                other => return Err(format!("unknown op {other:?}")),
            }
            Ok(())
        }
        .await;
        if let Err(e) = result {
            if e.starts_with(SKIP_PREFIX) {
                self.violations.push(e);
            } else {
                self.fail(&label, e);
            }
            return;
        }
        let expect = step
            .get("expect")
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default();
        for (key, want) in &expect {
            self.assert_expect(&label, key, want, &outcome, &handler_body, reported)
                .await;
        }
    }

    /// The `terminal` op (1.13.0): hands the held reservation to the SDK's real consumer path
    /// ([`App::process`]) configured with dead-lettering OFF and the case's attempt cap, and captures
    /// the terminal-drop warnings it writes.
    async fn terminal(&mut self, step: &Value, delivery: Delivery) -> Result<(), String> {
        let body: Value = serde_json::from_slice(&delivery.body).map_err(|e| e.to_string())?;
        self.terminal_identity = (
            body["meta"]["id"].as_str().unwrap_or_default().to_owned(),
            body["trace_id"].as_str().unwrap_or_default().to_owned(),
        );
        let app = self.consumer(step, &body, step["dead_letter"].as_bool().unwrap_or(false))?;
        let sink = Arc::clone(&self.drops);
        sink.lock().unwrap().clear();
        let app = app.on_terminal_drop(move |event| sink.lock().unwrap().push(event.clone()));
        app.process(delivery).await;
        Ok(())
    }

    /// The `retry` op (1.14.0): the same real consumer path below the cap, with the clock pinned and
    /// the case's `backoff` as a fixed base delay (multiplier 1, no jitter, no cap). Dead-lettering
    /// stays at the default (on). This SDK has no explicit failure-delay option, so a row with a
    /// positive `release_delay` is reported as a skip citing ADR-0044 (see the block description).
    async fn retry(&mut self, step: &Value, delivery: Delivery) -> Result<(), String> {
        if step["release_delay"].as_f64().is_some_and(|d| d > 0.0) {
            return Err(format!(
                "{SKIP_PREFIX}this SDK has no explicit failure/release delay option (ADR-0044)"
            ));
        }
        let body: Value = serde_json::from_slice(&delivery.body).map_err(|e| e.to_string())?;
        let mut app = self.consumer(step, &body, true)?;
        if let Some(backoff) = step["backoff"].as_f64().filter(|b| *b > 0.0) {
            app = app.backoff(Backoff::new(seconds(backoff)));
        }
        app.process(delivery).await;
        Ok(())
    }

    /// An [`App`] on this case's transport with the step's attempt cap, the trigger's handler (or
    /// strategy) and the releaser and dead-letter capabilities on.
    fn consumer(
        &self,
        step: &Value,
        body: &Value,
        dead_letter: bool,
    ) -> Result<App<RedisTransport>, String> {
        let urn = body["job"].as_str().ok_or("step: body has no job")?;
        let cap = step["max_attempts"].as_u64().ok_or("step: max_attempts")?;
        let mut app = App::new(self.transport.clone())
            .queue(self.queue.clone())
            .max_attempts(cap)
            .dead_letter(dead_letter)
            .with_releaser()
            .with_dead_letter_settler();
        match step["trigger"].as_str() {
            Some("handler_fails") => {
                app.handle(urn, |_env: Arc<Envelope>, _delivery: Arc<Delivery>| async {
                    Err::<(), _>(HandlerError::msg("boom"))
                })
            }
            Some("unknown_urn") => {
                let strategy: UnknownUrnStrategy = step["on_unknown_urn"]
                    .as_str()
                    .ok_or("step: on_unknown_urn")?
                    .parse()?;
                app = app.unknown_urn_strategy(strategy);
            }
            other => return Err(format!("step: unknown trigger {other:?}")),
        }
        Ok(app)
    }

    /// `expect.logged`: exactly one captured warning, with the reason and the body's identity.
    fn assert_logged(&mut self, label: &str, want: &Value) {
        let events = self.drops.lock().unwrap().clone();
        let [event] = events.as_slice() else {
            self.fail(
                label,
                format!("logged {} warnings, want exactly 1", events.len()),
            );
            return;
        };
        let record = event.to_string();
        if want["reason"].as_str() != Some(event.reason.as_str()) {
            self.fail(label, format!("logged reason in {record:?}, want {want}"));
        }
        let (meta_id, trace_id) = self.terminal_identity.clone();
        let queue = self.queue.clone();
        for (what, needle) in [
            ("meta.id", meta_id.as_str()),
            ("trace_id", trace_id.as_str()),
            ("queue", queue.as_str()),
        ] {
            if needle.is_empty() || !record.contains(needle) {
                self.fail(
                    label,
                    format!("record {record:?} lacks the {what} {needle}"),
                );
            }
        }
    }

    async fn assert_expect(
        &mut self,
        label: &str,
        key: &str,
        want: &Value,
        outcome: &str,
        handler_body: &[u8],
        reported: Option<u64>,
    ) {
        let zset = zset_keys("queues:", &self.queue);
        let legacy = legacy_keys(&self.queue);
        match key {
            "outcome" => {
                if want.as_str() != Some(outcome) {
                    self.fail(label, format!("outcome = {outcome:?}, want {want}"));
                }
            }
            "handler_body" => {
                if want.as_str().map(str::as_bytes) != Some(handler_body) {
                    self.fail(
                        label,
                        format!(
                            "handler_body = {:?}, want {want}",
                            String::from_utf8_lossy(handler_body)
                        ),
                    );
                }
            }
            "reported_attempts" => {
                if want.as_u64() != reported {
                    self.fail(
                        label,
                        format!("reported_attempts = {reported:?}, want {want}"),
                    );
                }
            }
            "ready" => {
                let got = self.lrange(&self.ready_key()).await;
                self.assert_list(label, "ready", &got, &strings(want));
            }
            "processing" => {
                let got = self.lrange(&legacy.processing).await;
                self.assert_list(label, "processing", &got, &strings(want));
            }
            "processing_json" => {
                let got = self.lrange(&legacy.processing).await;
                self.assert_json_list(label, "processing_json", &got, want);
            }
            "ready_json" => {
                let got = self.lrange(&self.ready_key()).await;
                self.assert_json_list(label, "ready_json", &got, want);
            }
            "ready_generate" => {
                let template = want["member"].as_str().expect("member");
                let members: Vec<String> = (0..want["count"].as_u64().expect("count"))
                    .map(|i| template.replace("%03d", &format!("{i:03}")))
                    .collect();
                let got = self.lrange(&self.ready_key()).await;
                self.assert_list(label, "ready_generate", &got, &members);
            }
            "notify" => {
                let n = self.llen(&zset.notify).await;
                if want.as_i64() != Some(n) {
                    self.fail(label, format!("notify = {n}, want {want}"));
                }
            }
            "ready_count" => {
                let n = self.llen(&self.ready_key()).await;
                if want.as_i64() != Some(n) {
                    self.fail(label, format!("ready_count = {n}, want {want}"));
                }
            }
            // The default DLQ (ADR-0043): in the zset layout `<queue>.dlq` is an ordinary queue
            // (`queues:<queue>.dlq` plus a notify token); in the legacy layout the bare `<queue>.dlq`.
            "dlq_count" => {
                let n = self.llen(&self.dlq_key()).await;
                if want.as_i64() != Some(n) {
                    self.fail(label, format!("dlq_count = {n}, want {want}"));
                }
            }
            "dlq_notify_count" => {
                let n = self.llen(&format!("{}:notify", self.dlq_key())).await;
                if want.as_i64() != Some(n) {
                    self.fail(label, format!("dlq_notify_count = {n}, want {want}"));
                }
            }
            "other_layout_dlq_count" => {
                let n = self.llen(&self.other_layout_dlq_key()).await;
                if want.as_i64() != Some(n) {
                    self.fail(label, format!("other_layout_dlq_count = {n}, want {want}"));
                }
            }
            "delayed" => {
                self.assert_zset(label, "delayed", &zset.delayed, want, false)
                    .await
            }
            "reserved" => {
                self.assert_zset(label, "reserved", &zset.reserved, want, false)
                    .await
            }
            "deadlines" => {
                self.assert_zset(label, "deadlines", &legacy.deadlines, want, true)
                    .await
            }
            "logged" => self.assert_logged(label, want),
            "tokens_distinct" => {
                let members = self.zrange(&legacy.deadlines).await;
                let tokens: Vec<&[u8]> = members
                    .iter()
                    .filter(|(m, _)| m.len() >= 34)
                    .map(|(m, _)| &m[..32])
                    .collect();
                let distinct = tokens.iter().collect::<BTreeSet<_>>().len() == tokens.len();
                if want.as_bool() != Some(distinct) {
                    self.fail(label, format!("tokens_distinct = {distinct}, want {want}"));
                }
            }
            other => self.fail(label, format!("unsupported expect key {other:?}")),
        }
    }

    /// Compares a list with the expected bodies as parsed JSON, in list order.
    fn assert_json_list(&mut self, label: &str, name: &str, got: &[Vec<u8>], want: &Value) {
        let want = want.as_array().expect("json list expectation");
        let parsed: Vec<Option<Value>> =
            got.iter().map(|m| serde_json::from_slice(m).ok()).collect();
        let same = parsed.len() == want.len()
            && parsed.iter().zip(want).all(|(g, w)| g.as_ref() == Some(w));
        if !same {
            let text: Vec<String> = got
                .iter()
                .map(|m| String::from_utf8_lossy(m).into_owned())
                .collect();
            self.fail(label, format!("{name} = {text:?}, want {want:?}"));
        }
    }

    fn assert_list(&mut self, label: &str, name: &str, got: &[Vec<u8>], want: &[String]) {
        let got_text: Vec<String> = got
            .iter()
            .map(|m| String::from_utf8_lossy(m).into_owned())
            .collect();
        let same = got.len() == want.len()
            && got
                .iter()
                .zip(want)
                .all(|(g, w)| g.as_slice() == w.as_bytes());
        if !same {
            self.fail(label, format!("{name} = {got_text:?}, want {want:?}"));
        }
    }

    /// Compares a sorted set with the expected entries: same size, and every expected entry matches
    /// a distinct member with the same score (order is not asserted).
    async fn assert_zset(
        &mut self,
        label: &str,
        name: &str,
        key: &str,
        want: &Value,
        deadlines: bool,
    ) {
        let want = want.as_array().expect("zset expectation");
        let got = self.zrange(key).await;
        if got.len() != want.len() {
            let members: Vec<String> = got
                .iter()
                .map(|(m, s)| format!("{}@{s}", String::from_utf8_lossy(m)))
                .collect();
            self.fail(
                label,
                format!(
                    "{name} has {} members, want {}: {members:?}",
                    got.len(),
                    want.len()
                ),
            );
            return;
        }
        let mut used = vec![false; got.len()];
        for entry in want {
            let score = score_of(&entry["score"]);
            let hit = got.iter().enumerate().position(|(i, (member, s))| {
                !used[i] && same_score(*s, score) && member_matches(entry, member, deadlines)
            });
            match hit {
                Some(i) => used[i] = true,
                None => self.fail(label, format!("{name} lacks {entry}")),
            }
        }
    }
}

fn same_score(a: f64, b: f64) -> bool {
    a == b || (a.is_infinite() && b.is_infinite() && a.is_sign_positive() == b.is_sign_positive())
}

fn strings(v: &Value) -> Vec<String> {
    v.as_array()
        .expect("string list")
        .iter()
        .map(|s| s.as_str().expect("string").to_owned())
        .collect()
}

fn member_matches(entry: &Value, member: &[u8], deadlines: bool) -> bool {
    if deadlines && entry.get("token").is_some() {
        if member.len() < 34 || member[32] != b':' {
            return false;
        }
        let token = &member[..32];
        let token_ok = match entry["token"].as_str() {
            Some("<any>") => token
                .iter()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(b)),
            Some(t) => t.as_bytes() == token,
            None => false,
        };
        if let Some(expected) = entry.get("raw_json") {
            return token_ok
                && serde_json::from_slice::<Value>(&member[33..])
                    .is_ok_and(|actual| &actual == expected);
        }
        return token_ok && entry["raw"].as_str().map(str::as_bytes) == Some(&member[33..]);
    }
    for key in ["member_json", "body_json"] {
        if let Some(expected) = entry.get(key) {
            return serde_json::from_slice::<Value>(member).is_ok_and(|actual| &actual == expected);
        }
    }
    entry["member"].as_str().map(str::as_bytes) == Some(member)
}

async fn run_case(admin: &MultiplexedConnection, case: &Value) -> Vec<String> {
    let layout = match case["layout"].as_str() {
        Some("zset") => Layout::Zset,
        Some("legacy") => Layout::Legacy,
        other => return vec![format!("unknown layout {other:?}")],
    };
    let queue = unique(&format!(
        "bqconf-{}-",
        case["queue"].as_str().unwrap_or("q")
    ));
    let clock = Arc::new(AtomicU64::new(0.0_f64.to_bits()));
    let pinned = Arc::clone(&clock);
    let mut options = Options::new()
        .layout(layout)
        .clock(move || f64::from_bits(pinned.load(Ordering::SeqCst)));
    options = match case["retry_after"].as_f64() {
        Some(seconds_) => options.retry_after(seconds(seconds_)),
        None => options.without_retry_after(),
    };
    if let Some(n) = case["migration_batch_size"]
        .as_u64()
        .and_then(|n| u32::try_from(n).ok())
    {
        options = options.migration_batch_size(n.try_into().expect("batch size is non-zero"));
    }
    let transport =
        match RedisTransport::connect_with(&redis_url().expect("admin() connected"), options).await
        {
            Ok(t) => t,
            Err(e) => return vec![format!("connect: {e}")],
        };
    let mut run = CaseRun {
        admin: admin.clone(),
        transport,
        clock,
        queue: queue.clone(),
        layout,
        held: HashMap::new(),
        drops: Arc::default(),
        terminal_identity: (String::new(), String::new()),
        violations: Vec::new(),
    };
    let mut cleanup = Cleanup::new(admin.clone(), &queue);
    cleanup.run().await;
    run.seed(&case["state"]).await;
    for (i, step) in case["steps"].as_array().expect("steps").iter().enumerate() {
        run.step(i, step).await;
    }
    cleanup.run().await;
    run.violations
}

/// The behavioural blocks of `redis_layout`, case id `<block>/<name>`.
async fn eval_layout_behaviour(admin: &MultiplexedConnection) -> Outcomes {
    let manifest = manifest();
    let section = manifest["redis_layout"].as_object().expect("redis_layout");
    let mut blocks: Vec<&String> = section
        .keys()
        .filter(|k| !matches!(k.as_str(), "description" | "cases"))
        .collect();
    blocks.sort();
    assert!(!blocks.is_empty(), "redis_layout has no behavioural blocks");
    let mut outcomes = Vec::new();
    for block in blocks {
        for (i, case) in section[block]["cases"]
            .as_array()
            .expect("block cases")
            .iter()
            .enumerate()
        {
            let id = format!(
                "{block}/{}",
                case_name(case).unwrap_or_else(|| i.to_string())
            );
            outcomes.push((id, run_case(admin, case).await));
        }
    }
    outcomes
}

// ---------------------------------------------------------------------------------------------
// Tests, one per manifest section
// ---------------------------------------------------------------------------------------------

#[test]
fn redis_delay() {
    assert_clean("redis_delay", &eval_redis_delay());
}

#[test]
fn redis_layout_static_key_names() {
    assert_clean("redis_layout", &eval_layout_static());
}

#[tokio::test(flavor = "multi_thread")]
async fn redis() {
    let Some(admin) = admin_or_skip("redis (payload identity)").await else {
        return;
    };
    assert_clean("redis", &eval_redis(&admin).await);
}

#[tokio::test(flavor = "multi_thread")]
async fn redis_layout() {
    let mut outcomes = eval_layout_static();
    if let Some(admin) = admin_or_skip("redis_layout (behavioural blocks)").await {
        outcomes.extend(eval_layout_behaviour(&admin).await);
    }
    assert_clean("redis_layout", &outcomes);
}

/// Runs every case of the three sections once, writes their results, and checks that the cases
/// run are exactly the cases the manifest defines.
#[tokio::test(flavor = "multi_thread")]
async fn results_json() {
    // A results file without the live cases would be incomplete, so asking for one needs a broker
    // as much as BQ_REQUIRE_REDIS does.
    let wants_file = std::env::var("BQ_CONFORMANCE_RESULTS").is_ok_and(|p| !p.is_empty());
    let admin = match admin().await {
        Ok(conn) => conn,
        Err(why) if wants_file || require_redis() => {
            panic!("results.json needs a broker for the live cases: {why}")
        }
        Err(why) => {
            eprintln!("SKIPPED results_json: {why} (set BQ_REQUIRE_REDIS to make this a failure)");
            return;
        }
    };
    let manifest = manifest();
    let version = fs::read_to_string(suite_dir().join("CONFORMANCE_VERSION"))
        .map(|v| v.trim().to_owned())
        .unwrap_or_else(|_| {
            manifest["conformance_version"]
                .as_str()
                .unwrap_or("")
                .to_owned()
        });
    // The workspace's results identify the core crate; the transport crates are bindings of it.
    let mut results = Results::new(
        "babelqueue-rust/babelqueue",
        env!("CARGO_PKG_VERSION"),
        version,
    );
    results.bindings = vec!["redis".to_owned()];

    let mut layout = eval_layout_static();
    layout.extend(eval_layout_behaviour(&admin).await);
    let sections = [
        ("redis", eval_redis(&admin).await),
        ("redis_layout", layout),
        ("redis_delay", eval_redis_delay()),
    ];
    let mut problems = Vec::new();
    for (section, outcomes) in sections {
        let ran: BTreeSet<&str> = outcomes.iter().map(|(id, _)| id.as_str()).collect();
        let ids = manifest_case_ids(&manifest, section);
        let want: BTreeSet<&str> = ids.iter().map(String::as_str).collect();
        if ran != want || outcomes.len() != ids.len() {
            problems.push(format!(
                "section {section:?}: ran {} cases, the manifest defines {} (missing {:?}, extra {:?})",
                outcomes.len(),
                ids.len(),
                want.difference(&ran).collect::<Vec<_>>(),
                ran.difference(&want).collect::<Vec<_>>()
            ));
        }
        for (id, violations) in outcomes {
            let result = if let Some(why) = skip_reason(&violations) {
                CaseResult::skip(why)
            } else if violations.is_empty() {
                CaseResult::pass()
            } else {
                problems.push(format!(
                    "conformance fail: {section}/{id}: {}",
                    violations.join("; ")
                ));
                CaseResult::fail(violations.join("; "))
            };
            results.record(section, &id, result);
        }
    }

    if let Some(path) = std::env::var("BQ_CONFORMANCE_RESULTS")
        .ok()
        .filter(|p| !p.is_empty())
    {
        let path = Path::new(&path);
        let mut merged = match Results::read(path) {
            Ok(Some(mut existing)) => {
                // A file from another run (another pin or version) is not this run's to extend:
                // mixing them would leave a header and cases that no run produced.
                assert!(
                    existing.sdk == results.sdk
                        && existing.version == results.version
                        && existing.conformance_version == results.conformance_version,
                    "{} was written by another run ({} {} against {}); use a fresh path or delete it",
                    path.display(),
                    existing.sdk,
                    existing.version,
                    existing.conformance_version
                );
                // The sections this run owns are replaced whole, so a case a later suite no
                // longer has does not linger.
                for section in results.sections.keys() {
                    existing.sections.remove(section);
                }
                existing.generated_at.clone_from(&results.generated_at);
                existing
            }
            Ok(None) => results.clone(),
            Err(e) => panic!("read {}: {e}", path.display()),
        };
        merged.merge(results.clone());
        merged.write(path).expect("write results.json");
        let cases: usize = merged.sections.values().map(|s| s.len()).sum();
        println!(
            "wrote {}: {} sections, {cases} cases, bindings {:?}",
            path.display(),
            merged.sections.len(),
            merged.bindings
        );
    }
    problems.extend(results.schema_violations());
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}
