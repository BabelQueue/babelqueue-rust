//! Behaviour of the `App` runtime over in-memory and instrumented transports: routing, retry,
//! dead-lettering, poison and version-gated deliveries, the optional transport capabilities, panic
//! containment, and the idempotency and schema handler wrappers.
//!
//! No async runtime is linked: the futures here never stay pending on a real event, so a no-op waker
//! drives them.

use std::collections::HashMap;
use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use babelqueue::idempotency::{self, InMemoryStore};
use babelqueue::schema::{self, MapProvider};
use babelqueue::{
    App, Backoff, DeadLetterEvent, DeadLetterSettler, Delivery, Envelope, HandlerError,
    HeaderPublisher, InMemoryTransport, MakeOptions, ReleaseError, Releaser, TerminalDropEvent,
    TerminalDropReason, Transport, TransportError, UNSUPPORTED_SCHEMA_ROUTE_PREFIX,
    UnknownUrnStrategy, decode, make,
};
use serde_json::{Value, json};

const URN: &str = "urn:babel:orders:created";

fn block_on<F: Future>(future: F) -> F::Output {
    let mut future = std::pin::pin!(future);
    let mut cx = Context::from_waker(Waker::noop());
    loop {
        if let Poll::Ready(value) = future.as_mut().poll(&mut cx) {
            return value;
        }
        std::thread::yield_now();
    }
}

fn assert_send<T: Send>(_: &T) {}

/// A future that is pending exactly once, to give a handler a real suspension point.
struct YieldOnce(bool);

impl Future for YieldOnce {
    type Output = ();
    fn poll(mut self: std::pin::Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.0 {
            return Poll::Ready(());
        }
        self.0 = true;
        cx.waker().wake_by_ref();
        Poll::Pending
    }
}

// ---------------------------------------------------------------------------------------------
// An instrumented transport implementing every optional capability
// ---------------------------------------------------------------------------------------------

#[derive(Clone, Copy, PartialEq, Eq)]
enum ReleaseMode {
    Ok,
    Unsupported,
    Fail,
}

struct Spy {
    inner: InMemoryTransport,
    acks: AtomicUsize,
    fail_publish_to: Mutex<Option<String>>,
    fail_ack: Mutex<bool>,
    release_mode: Mutex<ReleaseMode>,
    releases: Mutex<Vec<(String, Duration)>>,
    /// The releases that came through `release_for_retry` (a retry under the cap), a subset of `releases`.
    retry_releases: Mutex<Vec<(String, Duration)>>,
    settled: Mutex<Vec<(String, Vec<u8>)>>,
    delivery_counts: Mutex<HashMap<String, u64>>,
}

impl Spy {
    fn new() -> Self {
        Self {
            inner: InMemoryTransport::new(),
            acks: AtomicUsize::new(0),
            fail_publish_to: Mutex::new(None),
            fail_ack: Mutex::new(false),
            release_mode: Mutex::new(ReleaseMode::Ok),
            releases: Mutex::new(Vec::new()),
            retry_releases: Mutex::new(Vec::new()),
            settled: Mutex::new(Vec::new()),
            delivery_counts: Mutex::new(HashMap::new()),
        }
    }

    fn put(&self, queue: &str, body: &[u8]) {
        block_on(self.inner.publish(queue, body)).unwrap();
    }
}

impl Transport for Spy {
    async fn publish(&self, queue: &str, body: &[u8]) -> Result<(), TransportError> {
        if self.fail_publish_to.lock().unwrap().as_deref() == Some(queue) {
            return Err(TransportError::new("publish refused"));
        }
        self.inner.publish(queue, body).await
    }

    async fn pop(
        &self,
        queue: &str,
        timeout: Duration,
    ) -> Result<Option<Delivery>, TransportError> {
        let popped = self.inner.pop(queue, timeout).await?;
        Ok(
            popped.map(|d| match self.delivery_counts.lock().unwrap().get(queue) {
                Some(count) => d.with_delivery_count(*count),
                None => d,
            }),
        )
    }

    async fn ack(&self, _delivery: &Delivery) -> Result<(), TransportError> {
        if *self.fail_ack.lock().unwrap() {
            return Err(TransportError::new("ack refused"));
        }
        self.acks.fetch_add(1, SeqCst);
        Ok(())
    }
}

impl HeaderPublisher for Spy {
    async fn publish_with_headers(
        &self,
        queue: &str,
        body: &[u8],
        headers: &HashMap<String, String>,
    ) -> Result<(), TransportError> {
        self.inner.publish_with_headers(queue, body, headers).await
    }
}

impl Releaser for Spy {
    async fn release(&self, delivery: &Delivery, delay: Duration) -> Result<(), ReleaseError> {
        match *self.release_mode.lock().unwrap() {
            ReleaseMode::Unsupported => Err(ReleaseError::Unsupported),
            ReleaseMode::Fail => Err(ReleaseError::Failed(TransportError::new("release refused"))),
            ReleaseMode::Ok => {
                self.releases
                    .lock()
                    .unwrap()
                    .push((delivery.queue.clone(), delay));
                Ok(())
            }
        }
    }

    async fn release_for_retry(
        &self,
        delivery: &Delivery,
        delay: Duration,
    ) -> Result<(), ReleaseError> {
        self.release_noting_retry(delivery, delay).await
    }
}

impl Spy {
    async fn release_noting_retry(
        &self,
        delivery: &Delivery,
        delay: Duration,
    ) -> Result<(), ReleaseError> {
        self.retry_releases
            .lock()
            .unwrap()
            .push((delivery.queue.clone(), delay));
        Releaser::release(self, delivery, delay).await
    }
}

impl DeadLetterSettler for Spy {
    async fn dead_letter(
        &self,
        delivery: &Delivery,
        dlq_queue: &str,
        body: &[u8],
    ) -> Result<(), TransportError> {
        let _ = delivery;
        self.settled
            .lock()
            .unwrap()
            .push((dlq_queue.to_owned(), body.to_vec()));
        Ok(())
    }
}

// ---------------------------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------------------------

fn body(urn: &str, data: &Value, queue: &str) -> Vec<u8> {
    make(urn, data, MakeOptions::new().queue(queue))
        .unwrap()
        .encode()
        .unwrap()
}

fn parse(bytes: &[u8]) -> Value {
    serde_json::from_slice(bytes).unwrap()
}

fn memory_app() -> App<InMemoryTransport> {
    App::new(InMemoryTransport::new()).queue("orders")
}

fn counting_handler(
    counter: &Arc<AtomicUsize>,
) -> impl Fn(Arc<Envelope>, Arc<Delivery>) -> std::future::Ready<Result<(), HandlerError>>
+ Send
+ Sync
+ 'static {
    let counter = Arc::clone(counter);
    move |_env, _delivery| {
        counter.fetch_add(1, SeqCst);
        std::future::ready(Ok(()))
    }
}

// ---------------------------------------------------------------------------------------------
// Routing and publish
// ---------------------------------------------------------------------------------------------

#[test]
fn a_published_message_reaches_its_handler_with_lazy_typed_data() {
    #[derive(serde::Deserialize)]
    struct Order {
        order_id: u64,
    }
    let seen = Arc::new(Mutex::new(Vec::new()));
    let mut app = memory_app();
    let sink = Arc::clone(&seen);
    app.handle(URN, move |env: Arc<Envelope>, delivery: Arc<Delivery>| {
        let sink = Arc::clone(&sink);
        async move {
            let order: Order = env.data()?;
            sink.lock()
                .unwrap()
                .push((order.order_id, delivery.queue.clone()));
            Ok(())
        }
    });
    let id = block_on(app.publish(URN, &json!({"order_id": 1042}))).unwrap();
    assert_eq!(id.len(), 36);
    assert_eq!(block_on(app.drain("orders", 0)).unwrap(), 1);
    assert_eq!(*seen.lock().unwrap(), [(1042, "orders".to_owned())]);
    assert_eq!(app.transport().size("orders"), 0);
}

#[test]
fn publish_with_options_targets_the_given_queue_and_keeps_the_trace() {
    let app = memory_app();
    let opts = MakeOptions::new().queue("billing").trace_id("trace-7");
    let env = block_on(app.publish_with(URN, &json!({"a": 1}), opts, &HashMap::new())).unwrap();
    assert_eq!(env.trace_id(), "trace-7");
    let bodies = app.transport().bodies("billing");
    assert_eq!(bodies.len(), 1);
    assert_eq!(parse(&bodies[0])["meta"]["queue"], "billing");
    assert_eq!(app.transport().size("orders"), 0);
}

#[test]
fn publish_rejects_a_non_object_payload_before_the_transport_sees_it() {
    let app = memory_app();
    let err = block_on(app.publish(URN, &json!([1, 2]))).unwrap_err();
    assert!(matches!(err, babelqueue::PublishError::Encode(_)));
    assert_eq!(app.transport().size("orders"), 0);
}

#[test]
fn headers_travel_only_with_the_header_publisher_capability() {
    let headers = HashMap::from([("traceparent".to_owned(), "00-aa-bb-01".to_owned())]);
    let plain = memory_app();
    block_on(plain.publish_with(
        URN,
        &json!({}),
        MakeOptions::new().queue("orders"),
        &headers,
    ))
    .unwrap();
    assert_eq!(plain.transport().headers("orders"), [HashMap::new()]);

    let with = memory_app().with_header_publisher();
    block_on(with.publish_with(
        URN,
        &json!({}),
        MakeOptions::new().queue("orders"),
        &headers,
    ))
    .unwrap();
    assert_eq!(
        with.transport().headers("orders"),
        std::slice::from_ref(&headers)
    );

    let mut seen = Vec::new();
    let delivery = block_on(with.transport().pop("orders", Duration::ZERO))
        .unwrap()
        .unwrap();
    seen.push(delivery.headers.get("traceparent").cloned());
    assert_eq!(seen, [Some("00-aa-bb-01".to_owned())]);
}

#[test]
fn the_route_urn_override_picks_the_handler_and_leaves_the_body_alone() {
    let hits = Arc::new(AtomicUsize::new(0));
    let mut app = memory_app();
    app.handle("urn:babel:other", counting_handler(&hits));
    let delivery =
        Delivery::new("orders", body(URN, &json!({}), "orders")).with_route_urn("urn:babel:other");
    block_on(app.transport().publish("orders", &delivery.body)).unwrap();
    // The in-memory transport cannot carry a route URN, so dispatch through a custom pop.
    struct Routed(InMemoryTransport);
    impl Transport for Routed {
        async fn publish(&self, q: &str, b: &[u8]) -> Result<(), TransportError> {
            self.0.publish(q, b).await
        }
        async fn pop(&self, q: &str, t: Duration) -> Result<Option<Delivery>, TransportError> {
            Ok(self
                .0
                .pop(q, t)
                .await?
                .map(|d| d.with_route_urn("urn:babel:other")))
        }
        async fn ack(&self, d: &Delivery) -> Result<(), TransportError> {
            self.0.ack(d).await
        }
    }
    let mut routed = App::new(Routed(InMemoryTransport::new())).queue("orders");
    routed.handle("urn:babel:other", counting_handler(&hits));
    block_on(routed.transport().publish("orders", &delivery.body)).unwrap();
    assert_eq!(block_on(routed.drain("orders", 0)).unwrap(), 1);
    assert_eq!(hits.load(SeqCst), 1);
}

#[test]
fn consume_stops_when_the_shutdown_future_resolves_and_the_future_is_send() {
    let hits = Arc::new(AtomicUsize::new(0));
    let mut app = memory_app();
    app.handle(URN, counting_handler(&hits));
    block_on(app.publish(URN, &json!({}))).unwrap();
    block_on(app.publish(URN, &json!({}))).unwrap();
    let polls = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&polls);
    // Pending for three checks, then ready.
    let shutdown = std::future::poll_fn(move |_| {
        if counter.fetch_add(1, SeqCst) >= 3 {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    });
    let run = app.run(shutdown);
    assert_send(&run);
    block_on(run).unwrap();
    assert_eq!(hits.load(SeqCst), 2);
    assert_eq!(polls.load(SeqCst), 4);
}

// ---------------------------------------------------------------------------------------------
// Retry and dead-letter
// ---------------------------------------------------------------------------------------------

fn failing_app(strategy_dead_letter: bool) -> App<InMemoryTransport> {
    let mut app = memory_app()
        .max_attempts(3)
        .dead_letter(strategy_dead_letter);
    app.handle(URN, |_env: Arc<Envelope>, _d: Arc<Delivery>| async {
        Err::<(), _>(HandlerError::msg("boom"))
    });
    app
}

#[test]
fn a_failure_is_republished_with_attempts_plus_one_and_the_rest_untouched() {
    let app = failing_app(true);
    let original = body(
        URN,
        &json!({"order_id": 1, "big": 12345678901234567890u64}),
        "orders",
    );
    block_on(app.transport().publish("orders", &original)).unwrap();
    assert_eq!(block_on(app.drain("orders", 1)).unwrap(), 1);
    let retried = app.transport().bodies("orders");
    assert_eq!(retried.len(), 1);
    let (before, after) = (parse(&original), parse(&retried[0]));
    assert_eq!(after["attempts"], 1);
    assert_eq!(after["data"], before["data"]);
    assert_eq!(after["meta"], before["meta"]);
    assert_eq!(after["trace_id"], before["trace_id"]);
}

#[test]
fn exhausted_retries_write_a_dead_letter_record_and_notify_the_observer() {
    let events: Arc<Mutex<Vec<DeadLetterEvent>>> = Arc::default();
    let sink = Arc::clone(&events);
    let app = failing_app(true).on_dead_letter(move |e| sink.lock().unwrap().push(e.clone()));
    let original = body(URN, &json!({"order_id": 7}), "orders");
    block_on(app.transport().publish("orders", &original)).unwrap();
    assert_eq!(block_on(app.drain("orders", 0)).unwrap(), 3);
    assert_eq!(app.transport().size("orders"), 0);
    let dlq = app.transport().bodies("orders.dlq");
    assert_eq!(dlq.len(), 1);
    let record = parse(&dlq[0]);
    assert_eq!(record["data"], json!({"order_id": 7}));
    assert_eq!(record["job"], URN);
    let block = &record["dead_letter"];
    assert_eq!(block["reason"], "failed");
    assert_eq!(block["error"], "boom");
    assert_eq!(block["exception"], "babelqueue::HandlerError");
    assert_eq!(block["original_queue"], "orders");
    assert_eq!(block["attempts"], 3);
    assert_eq!(block["lang"], "rust");
    assert!(decode(&dlq[0]).unwrap().envelope().dead_letter().is_some());
    let events = events.lock().unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].queue, "orders");
    assert_eq!(events[0].dead_letter_queue, "orders.dlq");
    assert_eq!(events[0].reason.as_deref(), Some("failed"));
}

#[test]
fn exhausted_retries_without_dead_lettering_drop_the_message() {
    let app = failing_app(false);
    block_on(
        app.transport()
            .publish("orders", &body(URN, &json!({}), "orders")),
    )
    .unwrap();
    assert_eq!(block_on(app.drain("orders", 0)).unwrap(), 3);
    assert_eq!(app.transport().size("orders"), 0);
    assert_eq!(app.transport().size("orders.dlq"), 0);
}

#[test]
fn the_dead_letter_queue_name_can_be_overridden() {
    let mut app = memory_app()
        .max_attempts(1)
        .dead_letter(true)
        .dead_letter_queue("parked");
    app.handle(URN, |_e: Arc<Envelope>, _d: Arc<Delivery>| async {
        Err::<(), _>(HandlerError::msg("x"))
    });
    block_on(app.publish(URN, &json!({}))).unwrap();
    block_on(app.drain("orders", 0)).unwrap();
    assert_eq!(app.transport().size("parked"), 1);

    let mut suffixed = memory_app()
        .max_attempts(1)
        .dead_letter(true)
        .dead_letter_suffix("-dead");
    suffixed.handle(URN, |_e: Arc<Envelope>, _d: Arc<Delivery>| async {
        Err::<(), _>(HandlerError::msg("x"))
    });
    block_on(suffixed.publish(URN, &json!({}))).unwrap();
    block_on(suffixed.drain("orders", 0)).unwrap();
    assert_eq!(suffixed.transport().size("orders-dead"), 1);
}

#[test]
fn the_brokers_delivery_count_is_a_floor_for_attempts() {
    let spy = Spy::new();
    spy.delivery_counts
        .lock()
        .unwrap()
        .insert("orders".into(), 3);
    let mut app = App::new(spy)
        .queue("orders")
        .max_attempts(3)
        .dead_letter(true);
    app.handle(URN, |_e: Arc<Envelope>, _d: Arc<Delivery>| async {
        Err::<(), _>(HandlerError::msg("x"))
    });
    app.transport()
        .put("orders", &body(URN, &json!({}), "orders"));
    // attempts 0 in the body, delivery 3 => floor 2, failing makes 3 => dead-lettered at once.
    block_on(app.drain("orders", 0)).unwrap();
    assert_eq!(app.transport().inner.size("orders"), 0);
    let dlq = app.transport().inner.bodies("orders.dlq");
    assert_eq!(dlq.len(), 1);
    assert_eq!(parse(&dlq[0])["attempts"], 3);
}

// ---------------------------------------------------------------------------------------------
// Handler panics
// ---------------------------------------------------------------------------------------------

#[test]
fn a_panicking_handler_does_not_take_the_worker_down_and_takes_the_retry_path() {
    let healthy = Arc::new(AtomicUsize::new(0));
    let mut app = memory_app().max_attempts(2).dead_letter(true);
    app.handle(URN, |_e: Arc<Envelope>, _d: Arc<Delivery>| async {
        let _ = YieldOnce(false).await;
        panic!("boom in a later poll");
    });
    app.handle(
        "urn:babel:sync-panic",
        |_e: Arc<Envelope>, _d: Arc<Delivery>| -> std::future::Ready<Result<(), HandlerError>> {
            panic!("boom before the future exists")
        },
    );
    app.handle("urn:babel:healthy", counting_handler(&healthy));

    block_on(app.publish(URN, &json!({}))).unwrap();
    block_on(app.publish("urn:babel:sync-panic", &json!({}))).unwrap();
    block_on(app.publish("urn:babel:healthy", &json!({}))).unwrap();
    // 2 panicking messages x 2 attempts + 1 healthy message; the worker keeps going throughout.
    assert_eq!(block_on(app.drain("orders", 0)).unwrap(), 5);
    assert_eq!(healthy.load(SeqCst), 1);
    assert_eq!(app.transport().size("orders"), 0);

    let dlq: Vec<Value> = app
        .transport()
        .bodies("orders.dlq")
        .iter()
        .map(|b| parse(b))
        .collect();
    assert_eq!(dlq.len(), 2);
    let errors: Vec<&str> = dlq
        .iter()
        .map(|r| r["dead_letter"]["error"].as_str().unwrap())
        .collect();
    assert!(errors.contains(&"handler panicked: boom in a later poll"));
    assert!(errors.contains(&"handler panicked: boom before the future exists"));
    for record in &dlq {
        assert_eq!(record["dead_letter"]["exception"], "panic");
        assert_eq!(record["dead_letter"]["reason"], "failed");
        assert_eq!(record["dead_letter"]["attempts"], 2);
    }
}

#[test]
fn a_panicking_hook_never_changes_how_the_message_is_settled() {
    let mut app = memory_app()
        .max_attempts(1)
        .dead_letter(true)
        .on_dead_letter(|_| panic!("hook bug"));
    app.handle(URN, |_e: Arc<Envelope>, _d: Arc<Delivery>| async {
        Err::<(), _>(HandlerError::msg("x"))
    });
    block_on(app.publish(URN, &json!({}))).unwrap();
    assert_eq!(block_on(app.drain("orders", 0)).unwrap(), 1);
    assert_eq!(app.transport().size("orders.dlq"), 1);
}

// ---------------------------------------------------------------------------------------------
// Unknown URNs
// ---------------------------------------------------------------------------------------------

#[test]
fn unknown_urn_fail_retries_then_dead_letters_with_reason_unknown_urn() {
    let app = memory_app().max_attempts(2).dead_letter(true);
    block_on(app.publish("urn:babel:nobody", &json!({"k": "v"}))).unwrap();
    assert_eq!(block_on(app.drain("orders", 0)).unwrap(), 2);
    let record = parse(&app.transport().bodies("orders.dlq")[0]);
    assert_eq!(record["dead_letter"]["reason"], "unknown_urn");
    assert_eq!(record["dead_letter"]["exception"], "babelqueue::UnknownUrn");
    assert_eq!(record["data"], json!({"k": "v"}));
}

#[test]
fn unknown_urn_delete_acknowledges_and_drops() {
    let app = memory_app()
        .unknown_urn_strategy(UnknownUrnStrategy::Delete)
        .dead_letter(true);
    block_on(app.publish("urn:babel:nobody", &json!({}))).unwrap();
    block_on(app.drain("orders", 0)).unwrap();
    assert_eq!(app.transport().size("orders"), 0);
    assert_eq!(app.transport().size("orders.dlq"), 0);
}

#[test]
fn unknown_urn_release_puts_the_same_bytes_back_without_a_new_attempt() {
    let app = memory_app().unknown_urn_strategy(UnknownUrnStrategy::Release);
    let original = body("urn:babel:nobody", &json!({"x": 1}), "orders");
    block_on(app.transport().publish("orders", &original)).unwrap();
    assert_eq!(block_on(app.drain("orders", 1)).unwrap(), 1);
    assert_eq!(app.transport().bodies("orders"), [original]);
}

#[test]
fn unknown_urn_release_uses_the_in_place_releaser_with_its_delay() {
    let spy = Spy::new();
    let app = App::new(spy)
        .queue("orders")
        .unknown_urn_strategy(UnknownUrnStrategy::Release)
        .unknown_urn_release_delay(Duration::from_secs(9))
        .with_releaser();
    app.transport()
        .put("orders", &body("urn:babel:nobody", &json!({}), "orders"));
    block_on(app.drain("orders", 0)).unwrap();
    assert_eq!(
        *app.transport().releases.lock().unwrap(),
        [("orders".to_owned(), Duration::from_secs(9))]
    );
    assert_eq!(app.transport().acks.load(SeqCst), 0);
    assert_eq!(app.transport().inner.size("orders"), 0);
}

#[test]
fn unknown_urn_dead_letter_writes_immediately_with_dead_lettering_on() {
    let app = memory_app()
        .dead_letter(true)
        .unknown_urn_strategy(UnknownUrnStrategy::DeadLetter);
    block_on(app.publish("urn:babel:nobody", &json!({}))).unwrap();
    block_on(app.drain("orders", 0)).unwrap();
    let record = parse(&app.transport().bodies("orders.dlq")[0]);
    assert_eq!(record["dead_letter"]["reason"], "unknown_urn");
    assert_eq!(record["attempts"], 0);
    // No cause on the immediate dead-letter, like the Go and Python SDKs.
    assert_eq!(record["dead_letter"]["error"], Value::Null);
    assert_eq!(record["dead_letter"]["exception"], Value::Null);
}

// ---------------------------------------------------------------------------------------------
// Poison and version-gated deliveries
// ---------------------------------------------------------------------------------------------

#[test]
fn poison_bodies_are_dead_lettered_with_their_bytes_and_never_retried() {
    let hits = Arc::new(AtomicUsize::new(0));
    let mut app = memory_app().dead_letter(true);
    app.handle(URN, counting_handler(&hits));
    let spliceable = br#"{"a":1e400,"a":2}"#.to_vec();
    let not_json = b"hello \x00 world".to_vec();
    let invalid_utf8 = b"{\"a\":\"\xff\"}".to_vec();
    for raw in [&spliceable, &not_json, &invalid_utf8, &b"[1,2]".to_vec()] {
        block_on(app.transport().publish("orders", raw)).unwrap();
    }
    assert_eq!(block_on(app.drain("orders", 0)).unwrap(), 4);
    assert_eq!(hits.load(SeqCst), 0);
    assert_eq!(app.transport().size("orders"), 0);

    let dlq = app.transport().bodies("orders.dlq");
    assert_eq!(dlq.len(), 4);
    let texts: Vec<String> = dlq
        .iter()
        .map(|b| String::from_utf8(b.clone()).unwrap())
        .collect();
    assert!(texts[0].starts_with(r#"{"a":1e400,"a":2,"dead_letter":{"reason":"poison""#));
    assert!(texts[1].starts_with(r#"{"raw":"hello \u0000 world","dead_letter""#));
    assert!(texts[2].contains(r#""raw_encoding":"base64""#));
    assert!(texts[3].starts_with(r#"{"raw":"[1,2]","dead_letter""#));
    for record in &texts {
        assert!(record.contains(r#""reason":"poison""#));
        assert!(record.contains(r#""original_queue":"orders""#));
    }
}

fn versioned_body(schema_version: &str) -> Vec<u8> {
    format!(
        r#"{{"job":"{URN}","trace_id":"t","data":{{"a":1}},"meta":{{"id":"v-1","queue":"orders","lang":"php","schema_version":{schema_version},"created_at":1}},"attempts":0}}"#
    )
    .into_bytes()
}

#[test]
fn an_unsupported_schema_version_is_poison_and_never_reaches_a_handler() {
    // message-envelope.md section 8 rule 2, error-handling.md section 7: 2, 0 and null are all
    // unsupported; the DLQ record is the original object plus a `dead_letter` block.
    for version in ["2", "0", "null"] {
        let hits = Arc::new(AtomicUsize::new(0));
        let mut app = memory_app().dead_letter(true);
        app.handle(URN, counting_handler(&hits));
        let body = versioned_body(version);
        block_on(app.transport().publish("orders", &body)).unwrap();
        assert_eq!(block_on(app.drain("orders", 0)).unwrap(), 1, "{version}");
        assert_eq!(hits.load(SeqCst), 0, "{version}: no handler call");
        assert_eq!(app.transport().size("orders"), 0, "{version}");
        let dlq = app.transport().bodies("orders.dlq");
        assert_eq!(dlq.len(), 1, "{version}");
        let record = parse(&dlq[0]);
        assert_eq!(record["job"], URN, "{version}");
        assert_eq!(record["data"], json!({"a": 1}), "{version}");
        assert_eq!(record["dead_letter"]["reason"], "poison", "{version}");
        assert!(
            record["dead_letter"]["error"]
                .as_str()
                .unwrap()
                .contains("schema_version"),
            "{version}"
        );
    }
}

#[test]
fn an_unsupported_schema_version_is_never_handled_with_the_dead_letter_queue_off() {
    for app in [
        memory_app().dead_letter(false),
        memory_app()
            .dead_letter(true)
            .unknown_urn_strategy(UnknownUrnStrategy::Delete),
    ] {
        let hits = Arc::new(AtomicUsize::new(0));
        let mut app = app;
        app.handle(URN, counting_handler(&hits));
        block_on(app.transport().publish("orders", &versioned_body("2"))).unwrap();
        block_on(app.drain("orders", 0)).unwrap();
        assert_eq!(hits.load(SeqCst), 0);
    }
}

#[test]
fn a_supported_schema_version_still_reaches_the_handler() {
    let hits = Arc::new(AtomicUsize::new(0));
    let mut app = memory_app().dead_letter(true);
    app.handle(URN, counting_handler(&hits));
    block_on(app.transport().publish("orders", &versioned_body("1"))).unwrap();
    block_on(app.drain("orders", 0)).unwrap();
    assert_eq!(hits.load(SeqCst), 1);
    assert_eq!(app.transport().size("orders.dlq"), 0);
}

#[test]
fn an_object_without_identity_is_poison_and_spliced() {
    let app = memory_app().dead_letter(true);
    block_on(
        app.transport()
            .publish("orders", br#"{"data":{"x":1},"attempts":0}"#),
    )
    .unwrap();
    block_on(app.drain("orders", 0)).unwrap();
    let record = parse(&app.transport().bodies("orders.dlq")[0]);
    assert_eq!(record["data"], json!({"x": 1}));
    assert_eq!(record["dead_letter"]["reason"], "poison");
    assert!(
        record["dead_letter"]["error"]
            .as_str()
            .unwrap()
            .contains("no valid job or urn")
    );
}

#[test]
fn poison_is_dropped_under_delete_and_when_there_is_no_dead_letter_queue() {
    for app in [
        memory_app()
            .dead_letter(true)
            .unknown_urn_strategy(UnknownUrnStrategy::Delete),
        memory_app().dead_letter(false),
    ] {
        block_on(app.transport().publish("orders", b"garbage")).unwrap();
        assert_eq!(block_on(app.drain("orders", 0)).unwrap(), 1);
        assert_eq!(app.transport().size("orders"), 0);
        assert_eq!(app.transport().size("orders.dlq"), 0);
    }
}

#[test]
fn poison_without_a_dead_letter_queue_is_released_in_place_while_attempts_remain() {
    let spy = Spy::new();
    spy.delivery_counts
        .lock()
        .unwrap()
        .insert("orders".into(), 1);
    let app = App::new(spy)
        .queue("orders")
        .max_attempts(3)
        .with_releaser();
    app.transport().put("orders", b"garbage");
    block_on(app.drain("orders", 0)).unwrap();
    assert_eq!(app.transport().releases.lock().unwrap().len(), 1);
    assert_eq!(app.transport().acks.load(SeqCst), 0);

    // Third delivery: out of attempts, dropped.
    app.transport()
        .delivery_counts
        .lock()
        .unwrap()
        .insert("orders".into(), 3);
    app.transport().put("orders", b"garbage");
    block_on(app.drain("orders", 0)).unwrap();
    assert_eq!(app.transport().releases.lock().unwrap().len(), 1);
    assert_eq!(app.transport().acks.load(SeqCst), 1);
}

#[test]
fn poison_a_transport_cannot_release_is_dead_letter_disabled_not_exhausted() {
    // Attempts remain (delivery 1 of 3) but the release answers `Unsupported`: the drop is logged
    // as `dead_letter_disabled`, once, and the message is acknowledged.
    let spy = Spy::new();
    *spy.release_mode.lock().unwrap() = ReleaseMode::Unsupported;
    let log: Arc<Mutex<Vec<TerminalDropEvent>>> = Arc::default();
    let sink = Arc::clone(&log);
    let app = App::new(spy)
        .queue("orders")
        .max_attempts(3)
        .with_releaser()
        .on_terminal_drop(move |e| sink.lock().unwrap().push(e.clone()));
    app.transport().put("orders", b"garbage");
    block_on(app.drain("orders", 0)).unwrap();
    assert_eq!(app.transport().acks.load(SeqCst), 1);
    assert!(app.transport().releases.lock().unwrap().is_empty());
    let log = log.lock().unwrap();
    assert_eq!(log.len(), 1);
    assert_eq!(log[0].reason, TerminalDropReason::DeadLetterDisabled);

    // Out of attempts the reason stays `exhausted`, whatever the release would have said.
    let spy = Spy::new();
    spy.delivery_counts
        .lock()
        .unwrap()
        .insert("orders".into(), 3);
    *spy.release_mode.lock().unwrap() = ReleaseMode::Unsupported;
    let log: Arc<Mutex<Vec<TerminalDropEvent>>> = Arc::default();
    let sink = Arc::clone(&log);
    let app = App::new(spy)
        .queue("orders")
        .max_attempts(3)
        .with_releaser()
        .on_terminal_drop(move |e| sink.lock().unwrap().push(e.clone()));
    app.transport().put("orders", b"garbage");
    block_on(app.drain("orders", 0)).unwrap();
    assert_eq!(log.lock().unwrap()[0].reason, TerminalDropReason::Exhausted);
}

#[test]
fn a_blank_route_override_is_no_override_and_follows_the_strategy() {
    struct BlankRoute(InMemoryTransport);
    impl Transport for BlankRoute {
        async fn publish(&self, q: &str, b: &[u8]) -> Result<(), TransportError> {
            self.0.publish(q, b).await
        }
        async fn pop(&self, q: &str, t: Duration) -> Result<Option<Delivery>, TransportError> {
            Ok(self.0.pop(q, t).await?.map(|d| d.with_route_urn(" ")))
        }
        async fn ack(&self, d: &Delivery) -> Result<(), TransportError> {
            self.0.ack(d).await
        }
    }
    // A valid envelope still reaches the handler named by its own URN, and nothing is dead-lettered
    // even with dead-lettering off or the Delete strategy.
    for strategy in [UnknownUrnStrategy::Fail, UnknownUrnStrategy::Delete] {
        let hits = Arc::new(AtomicUsize::new(0));
        let mut app = App::new(BlankRoute(InMemoryTransport::new()))
            .queue("orders")
            .unknown_urn_strategy(strategy);
        app.handle(URN, counting_handler(&hits));
        block_on(app.publish(URN, &json!({}))).unwrap();
        block_on(app.drain("orders", 0)).unwrap();
        assert_eq!(hits.load(SeqCst), 1);
        assert_eq!(app.transport().0.size("orders.dlq"), 0);
    }
    // An identity-less body with a blank override is poison and obeys the strategy: dropped here.
    let app = App::new(BlankRoute(InMemoryTransport::new()))
        .queue("orders")
        .unknown_urn_strategy(UnknownUrnStrategy::Delete);
    block_on(app.transport().publish("orders", br#"{"data":{}}"#)).unwrap();
    block_on(app.drain("orders", 0)).unwrap();
    assert_eq!(app.transport().0.size("orders.dlq"), 0);
    assert_eq!(app.transport().0.size("orders"), 0);
}

#[test]
fn an_empty_in_memory_pop_yields_to_the_executor_once() {
    let transport = InMemoryTransport::new();
    let mut pop = std::pin::pin!(transport.pop("empty", Duration::ZERO));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(pop.as_mut().poll(&mut cx).is_pending());
    assert!(matches!(pop.as_mut().poll(&mut cx), Poll::Ready(Ok(None))));
}

#[test]
fn a_decode_failure_is_recorded_under_its_public_type_name() {
    let app = memory_app().dead_letter(true);
    block_on(app.transport().publish("orders", b"not json")).unwrap();
    block_on(app.drain("orders", 0)).unwrap();
    let record = parse(&app.transport().bodies("orders.dlq")[0]);
    assert_eq!(
        record["dead_letter"]["exception"],
        "babelqueue::DecodeError"
    );
}

#[test]
fn a_transport_flagged_poison_delivery_is_dead_lettered_untouched_whatever_decode_says() {
    struct Flagging(InMemoryTransport);
    impl Transport for Flagging {
        async fn publish(&self, q: &str, b: &[u8]) -> Result<(), TransportError> {
            self.0.publish(q, b).await
        }
        async fn pop(&self, q: &str, t: Duration) -> Result<Option<Delivery>, TransportError> {
            Ok(self.0.pop(q, t).await?.map(|d| d.with_poison(true)))
        }
        async fn ack(&self, d: &Delivery) -> Result<(), TransportError> {
            self.0.ack(d).await
        }
    }
    let hits = Arc::new(AtomicUsize::new(0));
    let mut app = App::new(Flagging(InMemoryTransport::new()))
        .queue("orders")
        .unknown_urn_strategy(UnknownUrnStrategy::DeadLetter);
    app.handle(URN, counting_handler(&hits));
    // A body that decodes cleanly, so only the flag makes it poison.
    block_on(
        app.transport()
            .publish("orders", &body(URN, &json!({"ok": true}), "orders")),
    )
    .unwrap();
    block_on(app.drain("orders", 0)).unwrap();
    assert_eq!(hits.load(SeqCst), 0);
    let record = parse(&app.transport().0.bodies("orders.dlq")[0]);
    assert_eq!(record["dead_letter"]["reason"], "poison");
    assert_eq!(record["data"], json!({"ok": true}));
}

struct Gated(InMemoryTransport);
impl Transport for Gated {
    async fn publish(&self, q: &str, b: &[u8]) -> Result<(), TransportError> {
        self.0.publish(q, b).await
    }
    async fn pop(&self, q: &str, t: Duration) -> Result<Option<Delivery>, TransportError> {
        Ok(self
            .0
            .pop(q, t)
            .await?
            .map(|d| d.with_route_urn(format!("{UNSUPPORTED_SCHEMA_ROUTE_PREFIX}2"))))
    }
    async fn ack(&self, d: &Delivery) -> Result<(), TransportError> {
        self.0.ack(d).await
    }
}

#[test]
fn a_version_gated_delivery_is_dead_lettered_raw_and_never_decoded_or_handled() {
    let hits = Arc::new(AtomicUsize::new(0));
    let mut app = App::new(Gated(InMemoryTransport::new()))
        .queue("orders")
        .dead_letter(true);
    app.handle(URN, counting_handler(&hits));
    let raw =
        br#"{"job":"urn:babel:orders:created","meta":{"schema_version":2},"unreadable":"#.to_vec();
    block_on(app.transport().publish("orders", &raw)).unwrap();
    block_on(app.drain("orders", 0)).unwrap();
    assert_eq!(hits.load(SeqCst), 0);
    // Byte-identical, no dead_letter block.
    assert_eq!(app.transport().0.bodies("orders.dlq"), [raw]);
}

#[test]
fn a_version_gated_delivery_is_dropped_under_delete_or_without_dead_lettering() {
    for app in [
        App::new(Gated(InMemoryTransport::new()))
            .queue("orders")
            .dead_letter(true)
            .unknown_urn_strategy(UnknownUrnStrategy::Delete),
        App::new(Gated(InMemoryTransport::new())).queue("orders"),
    ] {
        block_on(app.transport().publish("orders", b"{}")).unwrap();
        block_on(app.drain("orders", 0)).unwrap();
        assert_eq!(app.transport().0.size("orders.dlq"), 0);
        assert_eq!(app.transport().0.size("orders"), 0);
    }
}

#[test]
fn decode_warnings_reach_the_hook_before_the_handler_runs() {
    let warnings: Arc<Mutex<Vec<String>>> = Arc::default();
    let sink = Arc::clone(&warnings);
    let hits = Arc::new(AtomicUsize::new(0));
    let mut app = memory_app().on_warning(move |_d, w| sink.lock().unwrap().push(w.to_owned()));
    app.handle(URN, counting_handler(&hits));
    let with_forbidden = br#"{"job":"urn:babel:orders:created","trace_id":"t","data":{},"timestamp":1,"meta":{"id":"i","queue":"orders","lang":"go","schema_version":1,"created_at":1},"attempts":0}"#;
    block_on(app.transport().publish("orders", with_forbidden)).unwrap();
    block_on(app.drain("orders", 0)).unwrap();
    assert_eq!(hits.load(SeqCst), 1);
    assert_eq!(warnings.lock().unwrap().len(), 1);
}

// ---------------------------------------------------------------------------------------------
// Optional capabilities and failures of the broker
// ---------------------------------------------------------------------------------------------

fn spy_app() -> App<Spy> {
    let mut app = App::new(Spy::new()).queue("orders").max_attempts(3);
    app.handle(URN, |_e: Arc<Envelope>, _d: Arc<Delivery>| async {
        Err::<(), _>(HandlerError::msg("x"))
    });
    app
}

#[test]
fn a_releaser_returns_the_message_in_place_with_the_backoff_delay() {
    let app = spy_app()
        .backoff(Backoff::new(Duration::from_secs(2)).multiplier(2.0))
        .with_releaser();
    app.transport()
        .put("orders", &body(URN, &json!({}), "orders"));
    assert_eq!(block_on(app.drain("orders", 0)).unwrap(), 1);
    // n = attempts + 1 = 1 -> 2s. Released, not re-published, not acked.
    assert_eq!(
        *app.transport().releases.lock().unwrap(),
        [("orders".to_owned(), Duration::from_secs(2))]
    );
    assert_eq!(app.transport().inner.size("orders"), 0);
    assert_eq!(app.transport().acks.load(SeqCst), 0);
}

#[test]
fn a_failed_handler_and_an_unknown_urn_under_fail_release_for_retry_but_the_release_strategy_does_not()
 {
    // A handler failure and an unknown URN under `fail` are retries under the cap: they reach
    // `Releaser::release_for_retry` with the backoff delay (zero when there is none).
    let app = spy_app().with_releaser();
    app.transport()
        .put("orders", &body(URN, &json!({}), "orders"));
    app.transport()
        .put("orders", &body("urn:babel:nobody", &json!({}), "orders"));
    block_on(app.drain("orders", 2)).unwrap();
    assert_eq!(
        *app.transport().retry_releases.lock().unwrap(),
        [
            ("orders".to_owned(), Duration::ZERO),
            ("orders".to_owned(), Duration::ZERO)
        ]
    );
    // `UnknownUrnStrategy::Release` is an explicit release: plain `Releaser::release`.
    let app = App::new(Spy::new())
        .queue("orders")
        .unknown_urn_strategy(UnknownUrnStrategy::Release)
        .with_releaser();
    app.transport()
        .put("orders", &body("urn:babel:nobody", &json!({}), "orders"));
    block_on(app.drain("orders", 1)).unwrap();
    assert_eq!(app.transport().releases.lock().unwrap().len(), 1);
    assert!(app.transport().retry_releases.lock().unwrap().is_empty());
}

#[test]
fn an_unsupported_release_falls_back_to_republish_and_ack() {
    let app = spy_app().with_releaser();
    *app.transport().release_mode.lock().unwrap() = ReleaseMode::Unsupported;
    app.transport()
        .put("orders", &body(URN, &json!({}), "orders"));
    block_on(app.drain("orders", 1)).unwrap();
    assert_eq!(app.transport().inner.size("orders"), 1);
    assert_eq!(app.transport().acks.load(SeqCst), 1);
}

#[test]
fn a_failed_release_is_reported_and_leaves_the_message_with_the_broker() {
    let reported = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&reported);
    let app = spy_app().with_releaser().on_release_error(move |_d, _e| {
        counter.fetch_add(1, SeqCst);
    });
    *app.transport().release_mode.lock().unwrap() = ReleaseMode::Fail;
    app.transport()
        .put("orders", &body(URN, &json!({}), "orders"));
    block_on(app.drain("orders", 1)).unwrap();
    assert_eq!(reported.load(SeqCst), 1);
    assert_eq!(app.transport().inner.size("orders"), 0, "not re-published");
    assert_eq!(app.transport().acks.load(SeqCst), 0, "not acked");
}

#[test]
fn a_dead_letter_settler_writes_and_settles_in_one_step_without_a_second_ack() {
    let app = spy_app()
        .max_attempts(1)
        .dead_letter(true)
        .with_dead_letter_settler();
    app.transport()
        .put("orders", &body(URN, &json!({"k": 1}), "orders"));
    block_on(app.drain("orders", 0)).unwrap();
    let settled = app.transport().settled.lock().unwrap().clone();
    assert_eq!(settled.len(), 1);
    assert_eq!(settled[0].0, "orders.dlq");
    assert_eq!(parse(&settled[0].1)["dead_letter"]["reason"], "failed");
    assert_eq!(
        app.transport().acks.load(SeqCst),
        0,
        "settled by the transport, not acked again"
    );
    assert_eq!(
        app.transport().inner.size("orders.dlq"),
        0,
        "went through the settler, not publish"
    );
}

#[test]
fn a_failed_dead_letter_write_never_acknowledges_the_message() {
    let reported = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&reported);
    let app = spy_app()
        .max_attempts(1)
        .dead_letter(true)
        .on_dead_letter_error(move |_d, e| {
            assert!(e.to_string().contains("publish refused"));
            counter.fetch_add(1, SeqCst);
        });
    *app.transport().fail_publish_to.lock().unwrap() = Some("orders.dlq".into());
    app.transport()
        .put("orders", &body(URN, &json!({}), "orders"));
    block_on(app.drain("orders", 0)).unwrap();
    assert_eq!(reported.load(SeqCst), 1);
    assert_eq!(app.transport().acks.load(SeqCst), 0);
    assert_eq!(app.transport().inner.size("orders.dlq"), 0);
}

#[test]
fn a_failed_retry_republish_is_reported_and_not_acknowledged() {
    let reported = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&reported);
    let app = spy_app().on_release_error(move |_d, _e| {
        counter.fetch_add(1, SeqCst);
    });
    *app.transport().fail_publish_to.lock().unwrap() = Some("orders".into());
    app.transport()
        .put("orders", &body(URN, &json!({}), "orders"));
    block_on(app.drain("orders", 0)).unwrap();
    assert_eq!(reported.load(SeqCst), 1);
    assert_eq!(app.transport().acks.load(SeqCst), 0);
}

#[test]
fn an_ack_failure_is_reported_and_is_not_a_handler_failure() {
    let reported = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&reported);
    let hits = Arc::new(AtomicUsize::new(0));
    let mut app = App::new(Spy::new())
        .queue("orders")
        .max_attempts(3)
        .on_ack_error(move |_d, _e| {
            counter.fetch_add(1, SeqCst);
        });
    app.handle(URN, counting_handler(&hits));
    *app.transport().fail_ack.lock().unwrap() = true;
    app.transport()
        .put("orders", &body(URN, &json!({}), "orders"));
    block_on(app.drain("orders", 0)).unwrap();
    assert_eq!(hits.load(SeqCst), 1);
    assert_eq!(reported.load(SeqCst), 1);
    assert_eq!(
        app.transport().inner.size("orders"),
        0,
        "no retry was published"
    );
}

#[test]
fn a_failing_pop_ends_the_loop_with_the_transport_error() {
    struct Broken;
    impl Transport for Broken {
        async fn publish(&self, _: &str, _: &[u8]) -> Result<(), TransportError> {
            Ok(())
        }
        async fn pop(&self, _: &str, _: Duration) -> Result<Option<Delivery>, TransportError> {
            Err(TransportError::new("connection lost"))
        }
        async fn ack(&self, _: &Delivery) -> Result<(), TransportError> {
            Ok(())
        }
    }
    let app = App::new(Broken);
    let err = block_on(app.run(std::future::pending::<()>())).unwrap_err();
    assert!(err.to_string().contains("connection lost"));
    assert!(block_on(app.drain("default", 0)).is_err());
}

// ---------------------------------------------------------------------------------------------
// Handler wrappers
// ---------------------------------------------------------------------------------------------

#[test]
fn idempotency_collapses_a_redelivery_to_one_effect() {
    let hits = Arc::new(AtomicUsize::new(0));
    let store = Arc::new(InMemoryStore::new());
    let mut app = memory_app();
    app.handle(
        URN,
        idempotency::wrap(Arc::clone(&store), counting_handler(&hits)),
    );
    let one = body(URN, &json!({"n": 1}), "orders");
    block_on(app.transport().publish("orders", &one)).unwrap();
    block_on(app.transport().publish("orders", &one)).unwrap();
    block_on(app.publish(URN, &json!({"n": 1}))).unwrap(); // a distinct meta.id
    assert_eq!(block_on(app.drain("orders", 0)).unwrap(), 3);
    assert_eq!(hits.load(SeqCst), 2);
}

#[test]
fn a_failed_handler_leaves_the_id_unmarked_so_the_retry_runs_again() {
    let hits = Arc::new(AtomicUsize::new(0));
    let attempts = Arc::clone(&hits);
    let store = Arc::new(InMemoryStore::new());
    let mut app = memory_app().max_attempts(3);
    app.handle(
        URN,
        idempotency::wrap(
            Arc::clone(&store),
            move |_e: Arc<Envelope>, _d: Arc<Delivery>| {
                let n = attempts.fetch_add(1, SeqCst);
                async move {
                    if n == 0 {
                        Err(HandlerError::msg("first try fails"))
                    } else {
                        Ok(())
                    }
                }
            },
        ),
    );
    block_on(app.publish(URN, &json!({}))).unwrap();
    assert_eq!(block_on(app.drain("orders", 0)).unwrap(), 2);
    assert_eq!(hits.load(SeqCst), 2);
}

#[test]
fn schema_wrap_sends_invalid_data_down_the_dead_letter_path() {
    let provider = Arc::new(
        MapProvider::new()
            .with_schema(
                URN,
                br#"{"type":"object","required":["order_id"],"properties":{"order_id":{"type":"integer","minimum":1}},"additionalProperties":false}"#,
            )
            .unwrap(),
    );
    let hits = Arc::new(AtomicUsize::new(0));
    let mut app = memory_app().max_attempts(2).dead_letter(true);
    app.handle(
        URN,
        schema::wrap(Arc::clone(&provider), counting_handler(&hits)),
    );
    app.handle(
        "urn:babel:unregistered",
        schema::wrap(Arc::clone(&provider), counting_handler(&hits)),
    );
    block_on(app.publish(URN, &json!({"order_id": 5}))).unwrap();
    block_on(app.publish(URN, &json!({"order_id": 0, "extra": true}))).unwrap();
    block_on(app.publish("urn:babel:unregistered", &json!({"anything": 1}))).unwrap();
    block_on(app.drain("orders", 0)).unwrap();
    assert_eq!(
        hits.load(SeqCst),
        2,
        "the valid one and the unregistered URN"
    );
    let dlq = app.transport().bodies("orders.dlq");
    assert_eq!(dlq.len(), 1);
    let error = parse(&dlq[0])["dead_letter"]["error"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(
        error.contains("additional property \"extra\" is not allowed"),
        "{error}"
    );
    assert!(error.contains("must be >= 1"), "{error}");
    assert!(schema::check(&*provider, URN, &json!({"order_id": 9})).is_ok());
    assert!(schema::check(&*provider, URN, &json!({})).is_err());
}

// ---------------------------------------------------------------------------------------------
// Terminal drop with dead-lettering off (ADR-0044)
// ---------------------------------------------------------------------------------------------

type DropLog = Arc<Mutex<Vec<TerminalDropEvent>>>;

fn with_drop_log(app: App<InMemoryTransport>) -> (App<InMemoryTransport>, DropLog) {
    let log: DropLog = Arc::default();
    let sink = Arc::clone(&log);
    (
        app.on_terminal_drop(move |e| sink.lock().unwrap().push(e.clone())),
        log,
    )
}

fn no_handler_app(attempts: u64, strategy: UnknownUrnStrategy) -> App<InMemoryTransport> {
    memory_app()
        .max_attempts(attempts)
        .unknown_urn_strategy(strategy)
}

#[test]
fn an_exhausted_failure_with_dead_lettering_off_is_dropped_and_logged_once() {
    let (app, log) = with_drop_log(failing_app(false));
    let original = body(URN, &json!({"order_id": 7}), "orders");
    block_on(app.transport().publish("orders", &original)).unwrap();
    assert_eq!(block_on(app.drain("orders", 0)).unwrap(), 3);
    assert_eq!(app.transport().size("orders"), 0);
    assert_eq!(app.transport().size("orders.dlq"), 0);
    let log = log.lock().unwrap();
    assert_eq!(log.len(), 1, "one record per terminal drop, none per retry");
    let parsed = parse(&original);
    assert_eq!(log[0].reason, TerminalDropReason::Exhausted);
    assert_eq!(log[0].meta_id, parsed["meta"]["id"].as_str().unwrap());
    assert_eq!(log[0].trace_id, parsed["trace_id"].as_str().unwrap());
    assert_eq!(log[0].queue, "orders");
    assert_eq!(log[0].attempts, Some(3));
}

#[test]
fn the_terminal_drop_record_renders_the_contract_fields() {
    let (app, log) = with_drop_log(failing_app(false));
    block_on(
        app.transport()
            .publish("orders", &body(URN, &json!({}), "orders")),
    )
    .unwrap();
    block_on(app.drain("orders", 0)).unwrap();
    let line = log.lock().unwrap()[0].to_string();
    assert!(
        line.starts_with("terminal drop: reason=exhausted meta_id="),
        "{line}"
    );
    assert!(line.contains(" trace_id="), "{line}");
    assert!(line.ends_with(" queue=orders attempts=3"), "{line}");
    // Not an envelope, no counted attempts: the identity fields are empty and `attempts` is left out.
    let (app, log) = with_drop_log(no_handler_app(3, UnknownUrnStrategy::DeadLetter));
    block_on(app.process(gated_delivery(b"not json")));
    assert_eq!(
        log.lock().unwrap()[0].to_string(),
        "terminal drop: reason=dead_letter_disabled meta_id= trace_id= queue=orders"
    );
}

#[test]
fn an_unknown_urn_under_fail_ends_in_a_logged_drop_at_the_cap() {
    let (app, log) = with_drop_log(no_handler_app(2, UnknownUrnStrategy::Fail));
    block_on(app.publish("urn:babel:nobody", &json!({}))).unwrap();
    assert_eq!(block_on(app.drain("orders", 0)).unwrap(), 2);
    assert_eq!(app.transport().size("orders"), 0);
    assert_eq!(app.transport().size("orders.dlq"), 0);
    let log = log.lock().unwrap();
    assert_eq!(log.len(), 1);
    assert_eq!(log[0].reason, TerminalDropReason::UnknownUrn);
    assert_eq!(log[0].attempts, Some(2));
}

#[test]
fn the_dead_letter_strategy_with_dead_lettering_off_drops_and_never_writes() {
    let (app, log) = with_drop_log(no_handler_app(3, UnknownUrnStrategy::DeadLetter));
    block_on(app.publish("urn:babel:nobody", &json!({}))).unwrap();
    assert_eq!(block_on(app.drain("orders", 0)).unwrap(), 1);
    assert_eq!(app.transport().size("orders"), 0);
    assert_eq!(app.transport().size("orders.dlq"), 0);
    let log = log.lock().unwrap();
    assert_eq!(log.len(), 1);
    assert_eq!(log[0].reason, TerminalDropReason::DeadLetterDisabled);
    assert!(!log[0].meta_id.is_empty() && !log[0].trace_id.is_empty());
    // A first delivery has been counted once (ADR-0036 decision 8), not zero times.
    assert_eq!(log[0].attempts, Some(1));
}

#[test]
fn nothing_is_logged_when_the_message_is_kept_or_the_drop_is_the_operators_choice() {
    // Dead-lettering on: the DLQ keeps the message.
    let (app, log) = with_drop_log(failing_app(true));
    block_on(
        app.transport()
            .publish("orders", &body(URN, &json!({}), "orders")),
    )
    .unwrap();
    block_on(app.drain("orders", 0)).unwrap();
    assert_eq!(app.transport().size("orders.dlq"), 1);
    // An explicit delete.
    let (delete, delete_log) = with_drop_log(no_handler_app(3, UnknownUrnStrategy::Delete));
    block_on(delete.publish("urn:babel:nobody", &json!({}))).unwrap();
    block_on(delete.drain("orders", 0)).unwrap();
    // A handled message.
    let (mut ok, ok_log) = with_drop_log(memory_app());
    let hits = Arc::new(AtomicUsize::new(0));
    ok.handle(URN, counting_handler(&hits));
    block_on(ok.publish(URN, &json!({}))).unwrap();
    block_on(ok.drain("orders", 0)).unwrap();
    assert_eq!(hits.load(SeqCst), 1);
    for log in [log, delete_log, ok_log] {
        assert!(log.lock().unwrap().is_empty());
    }
}

#[test]
fn a_poison_body_with_dead_lettering_off_is_dropped_and_logged_at_the_cap() {
    let (app, log) = with_drop_log(memory_app());
    block_on(app.transport().publish("orders", b"garbage")).unwrap();
    assert_eq!(block_on(app.drain("orders", 0)).unwrap(), 1);
    assert_eq!(app.transport().size("orders.dlq"), 0);
    let log = log.lock().unwrap();
    assert_eq!(log.len(), 1);
    // No `Releaser` on the in-memory transport: nothing could retry the body, so the drop is the
    // contract's `dead_letter_disabled`, not an exhausted retry.
    assert_eq!(log[0].reason, TerminalDropReason::DeadLetterDisabled);
    assert!(log[0].meta_id.is_empty() && log[0].trace_id.is_empty());
    assert_eq!(log[0].queue, "orders");
}

#[test]
fn poison_under_the_dead_letter_strategy_with_dead_lettering_off_is_logged_not_written() {
    let (app, log) = with_drop_log(no_handler_app(3, UnknownUrnStrategy::DeadLetter));
    block_on(app.transport().publish("orders", b"garbage")).unwrap();
    block_on(app.drain("orders", 0)).unwrap();
    assert_eq!(app.transport().size("orders.dlq"), 0);
    let log = log.lock().unwrap();
    assert_eq!(log.len(), 1);
    assert_eq!(log[0].reason, TerminalDropReason::DeadLetterDisabled);
}

#[test]
fn a_version_gated_delivery_with_dead_lettering_off_is_dropped_and_logged_never_written() {
    for strategy in [
        UnknownUrnStrategy::Fail,
        UnknownUrnStrategy::Release,
        UnknownUrnStrategy::DeadLetter,
    ] {
        let (app, log) = with_drop_log(no_handler_app(3, strategy));
        let original = versioned_body("2");
        let delivery = gated_delivery(&original);
        block_on(app.process(delivery));
        assert_eq!(app.transport().size("orders.dlq"), 0, "{strategy:?}");
        let log = log.lock().unwrap();
        assert_eq!(log.len(), 1, "{strategy:?}");
        assert_eq!(log[0].reason, TerminalDropReason::DeadLetterDisabled);
        assert_eq!(log[0].attempts, None);
    }
    // The explicit delete is the operator's choice and stays silent.
    let (app, log) = with_drop_log(no_handler_app(3, UnknownUrnStrategy::Delete));
    block_on(app.process(gated_delivery(&versioned_body("2"))));
    assert!(log.lock().unwrap().is_empty());
}

fn gated_delivery(body: &[u8]) -> Delivery {
    Delivery::new("orders", body.to_vec())
        .with_route_urn(format!("{UNSUPPORTED_SCHEMA_ROUTE_PREFIX}2"))
}

#[test]
fn a_panicking_terminal_drop_hook_does_not_change_the_settlement() {
    let app = failing_app(false).on_terminal_drop(|_| panic!("hook bug"));
    block_on(
        app.transport()
            .publish("orders", &body(URN, &json!({}), "orders")),
    )
    .unwrap();
    assert_eq!(block_on(app.drain("orders", 0)).unwrap(), 3);
    assert_eq!(app.transport().size("orders"), 0);
}
