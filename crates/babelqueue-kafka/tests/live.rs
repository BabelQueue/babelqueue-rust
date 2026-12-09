//! Live tests of `babelqueue-kafka` against a real Kafka broker (broker-bindings section 6).
//!
//! The broker comes from `KAFKA_BROKERS` (`host:port`); there is no default, so a run without it
//! never reaches for a broker that happens to listen on the well-known port. With
//! `BQ_REQUIRE_KAFKA` set a missing broker FAILS the test; without it the test skips and says so.
//! Every test uses topics and groups of its own and never touches anyone else's.

mod support;

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use babelqueue::{
    App, DeadLetterSettler, Delivery, Envelope, HandlerError, MakeOptions, ReleaseError, Releaser,
    TerminalDropEvent, TerminalDropReason, Transport, UnknownUrnStrategy, make,
};
use babelqueue_kafka::{KafkaTransport, Options, retry_topic};
use serde_json::json;
use support::{brokers_or_skip, committed_offset, produce, read_topic, unique};

const URN: &str = "urn:babel:orders:created";
const READ: Duration = Duration::from_secs(20);

macro_rules! broker {
    ($what:expr) => {
        match brokers_or_skip($what) {
            Some(brokers) => brokers,
            None => return,
        }
    };
}

fn body(queue: &str, data: serde_json::Value) -> Vec<u8> {
    make(URN, &data, MakeOptions::new().queue(queue))
        .expect("an envelope")
        .encode()
        .expect("encoded")
}

fn app(transport: &KafkaTransport, queue: &str) -> App<KafkaTransport> {
    App::new(transport.clone())
        .queue(queue)
        .poll_timeout(Duration::from_millis(500))
        .with_header_publisher()
        .with_releaser()
        .with_dead_letter_settler()
}

/// Drives the consume loop one message at a time until `done`. The first pops only join the group.
async fn run_until(app: &App<KafkaTransport>, queue: &str, mut done: impl FnMut() -> bool) {
    let start = Instant::now();
    while !done() {
        assert!(
            start.elapsed() < Duration::from_secs(90),
            "timed out waiting for the consumer"
        );
        app.drain(queue, 1).await.expect("drain");
    }
}

async fn pop(transport: &KafkaTransport, queue: &str) -> Delivery {
    let start = Instant::now();
    loop {
        assert!(
            start.elapsed() < Duration::from_secs(90),
            "timed out waiting for a delivery"
        );
        if let Some(delivery) = transport
            .pop(queue, Duration::from_millis(500))
            .await
            .expect("pop")
        {
            return delivery;
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_message_round_trips_and_its_offset_is_committed_after_the_handler() {
    let brokers = broker!("round trip");
    let (queue, group) = (unique("bqlive-rt-"), unique("bqlive-g-"));
    let transport = KafkaTransport::new(Options::new(&brokers).group_id(&group));
    let mut app = app(&transport, &queue);
    let seen: Arc<Mutex<Vec<serde_json::Value>>> = Arc::default();
    let sink = Arc::clone(&seen);
    app.handle(URN, move |env: Arc<Envelope>, _: Arc<Delivery>| {
        let sink = Arc::clone(&sink);
        async move {
            sink.lock().unwrap().push(env.data::<serde_json::Value>()?);
            Ok::<(), HandlerError>(())
        }
    });
    let id = app.publish(URN, &json!({"n": 1})).await.expect("publish");
    run_until(&app, &queue, || !seen.lock().unwrap().is_empty()).await;
    assert_eq!(*seen.lock().unwrap(), vec![json!({"n": 1})]);

    // The commit is synchronous: by the time the handler's message is acknowledged it is there.
    assert_eq!(committed_offset(&brokers, &group, &queue), Some(1));

    let got = read_topic(&brokers, &queue, 1, READ).await;
    assert_eq!(got.len(), 1);
    let record = &got[0];
    assert_eq!(record.header("bq-job").as_deref(), Some(URN));
    assert_eq!(record.header("bq-message-id").as_deref(), Some(id.as_str()));
    assert_eq!(record.header("bq-schema-version").as_deref(), Some("1"));
    assert_eq!(record.header("bq-source-lang").as_deref(), Some("rust"));
    assert_eq!(record.header("bq-attempts").as_deref(), Some("0"));
    assert_eq!(
        record.timestamp_ms,
        record.json()["meta"]["created_at"].as_i64()
    );
    assert_eq!(record.key, None, "the key is null by default (section 6.1)");
    transport.close().await.expect("close");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_out_of_band_header_rides_beside_the_contract_headers() {
    let brokers = broker!("out-of-band headers");
    let queue = unique("bqlive-oob-");
    let transport = KafkaTransport::new(Options::new(&brokers));
    let app = app(&transport, &queue);
    let headers = HashMap::from([
        ("traceparent".to_owned(), "00-aa-bb-01".to_owned()),
        ("bq-attempts".to_owned(), "99".to_owned()),
    ]);
    app.publish_with(URN, &json!({}), MakeOptions::new().queue(&queue), &headers)
        .await
        .expect("publish");
    let got = read_topic(&brokers, &queue, 1, READ).await;
    assert_eq!(got[0].header("traceparent").as_deref(), Some("00-aa-bb-01"));
    assert_eq!(got[0].header("bq-attempts").as_deref(), Some("0"));
    transport.close().await.expect("close");
}

#[tokio::test(flavor = "multi_thread")]
async fn without_tiers_a_failing_handler_is_retried_in_place_then_dead_lettered_once() {
    let brokers = broker!("in-place retry with a DLQ");
    let (queue, group) = (unique("bqlive-inplace-"), unique("bqlive-g-"));
    let transport = KafkaTransport::new(Options::new(&brokers).group_id(&group));
    let mut app = app(&transport, &queue).dead_letter(true).max_attempts(3);
    let calls = Arc::new(AtomicUsize::new(0));
    let counts: Arc<Mutex<Vec<u64>>> = Arc::default();
    let (counter, sink) = (Arc::clone(&calls), Arc::clone(&counts));
    app.handle(URN, move |_: Arc<Envelope>, d: Arc<Delivery>| {
        let (counter, sink) = (Arc::clone(&counter), Arc::clone(&sink));
        async move {
            counter.fetch_add(1, Ordering::SeqCst);
            sink.lock().unwrap().push(d.delivery_count);
            Err::<(), _>(HandlerError::msg("boom"))
        }
    });
    produce(
        &brokers,
        &queue,
        Some(b"customer-7"),
        &body(&queue, json!({"n": 1})),
        &[],
    )
    .await;
    let dlq = format!("{queue}.dlq");
    run_until(&app, &queue, || calls.load(Ordering::SeqCst) >= 3).await;
    let dead = read_topic(&brokers, &dlq, 1, READ).await;
    assert_eq!(calls.load(Ordering::SeqCst), 3, "the cap is 3 deliveries");
    // The delivery count is the in-process count of this offset, the first delivery included.
    assert_eq!(*counts.lock().unwrap(), vec![1, 2, 3]);
    assert_eq!(dead.len(), 1, "one DLQ record, written at the cap only");
    let record = dead[0].json();
    assert_eq!(record["dead_letter"]["reason"], "failed");
    assert_eq!(record["dead_letter"]["attempts"], 3);
    assert_eq!(dead[0].key.as_deref(), Some(&b"customer-7"[..]));
    // Nothing was republished to the work topic, and the offset moved past the record.
    assert_eq!(
        read_topic(&brokers, &queue, 0, Duration::from_secs(2))
            .await
            .len(),
        1
    );
    assert_eq!(committed_offset(&brokers, &group, &queue), Some(1));
    transport.close().await.expect("close");
}

#[tokio::test(flavor = "multi_thread")]
async fn without_tiers_and_without_a_dlq_the_cap_is_a_logged_terminal_drop() {
    let brokers = broker!("in-place retry without a DLQ");
    let (queue, group) = (unique("bqlive-drop-"), unique("bqlive-g-"));
    let transport = KafkaTransport::new(Options::new(&brokers).group_id(&group));
    let drops: Arc<Mutex<Vec<TerminalDropEvent>>> = Arc::default();
    let sink = Arc::clone(&drops);
    let mut app = app(&transport, &queue)
        .max_attempts(3)
        .on_terminal_drop(move |event| sink.lock().unwrap().push(event.clone()));
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&calls);
    app.handle(URN, move |_: Arc<Envelope>, _: Arc<Delivery>| {
        let counter = Arc::clone(&counter);
        async move {
            counter.fetch_add(1, Ordering::SeqCst);
            Err::<(), _>(HandlerError::msg("boom"))
        }
    });
    produce(&brokers, &queue, None, &body(&queue, json!({})), &[]).await;
    run_until(&app, &queue, || !drops.lock().unwrap().is_empty()).await;
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    let drops = drops.lock().unwrap().clone();
    assert_eq!(drops.len(), 1);
    assert_eq!(drops[0].reason, TerminalDropReason::Exhausted);
    assert_eq!(drops[0].attempts, Some(3));
    assert_eq!(committed_offset(&brokers, &group, &queue), Some(1));
    transport.close().await.expect("close");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_record_that_already_has_attempts_counts_them_towards_the_cap() {
    let brokers = broker!("attempts carried by the record");
    let (queue, group) = (unique("bqlive-carried-"), unique("bqlive-g-"));
    let transport = KafkaTransport::new(Options::new(&brokers).group_id(&group));
    let mut app = app(&transport, &queue).dead_letter(true).max_attempts(3);
    let calls = Arc::new(AtomicUsize::new(0));
    let attempts: Arc<Mutex<Vec<u64>>> = Arc::default();
    let (counter, sink) = (Arc::clone(&calls), Arc::clone(&attempts));
    app.handle(URN, move |env: Arc<Envelope>, _: Arc<Delivery>| {
        let (counter, sink) = (Arc::clone(&counter), Arc::clone(&sink));
        async move {
            counter.fetch_add(1, Ordering::SeqCst);
            sink.lock().unwrap().push(env.attempts());
            Err::<(), _>(HandlerError::msg("boom"))
        }
    });
    // The body says 0, the header says 2: the header wins (section 6.5).
    produce(
        &brokers,
        &queue,
        None,
        &body(&queue, json!({})),
        &[("bq-attempts", Some(b"2"))],
    )
    .await;
    run_until(&app, &queue, || calls.load(Ordering::SeqCst) >= 1).await;
    let dead = read_topic(&brokers, &format!("{queue}.dlq"), 1, READ).await;
    assert_eq!(
        *attempts.lock().unwrap(),
        vec![2],
        "bq-attempts is authoritative"
    );
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "2 carried + this one = the cap of 3"
    );
    assert_eq!(dead[0].json()["dead_letter"]["attempts"], 3);
    transport.close().await.expect("close");
}

#[tokio::test(flavor = "multi_thread")]
async fn with_tiers_a_failure_is_republished_to_its_retry_topic_and_the_offset_commits() {
    let brokers = broker!("tier republish");
    let (queue, group) = (unique("bqlive-tier-"), unique("bqlive-g-"));
    let options = Options::new(&brokers)
        .group_id(&group)
        .retry_tiers_ms([300, 600]);
    let transport = KafkaTransport::new(options);
    let mut app = app(&transport, &queue).max_attempts(5);
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&calls);
    app.handle(URN, move |_: Arc<Envelope>, _: Arc<Delivery>| {
        let counter = Arc::clone(&counter);
        async move {
            counter.fetch_add(1, Ordering::SeqCst);
            Err::<(), _>(HandlerError::msg("boom"))
        }
    });
    produce(
        &brokers,
        &queue,
        Some(b"customer-9"),
        &body(&queue, json!({"n": 9})),
        &[("traceparent", Some(b"00-aa-bb-01"))],
    )
    .await;
    run_until(&app, &queue, || calls.load(Ordering::SeqCst) >= 1).await;
    let retried = read_topic(&brokers, &retry_topic(&queue, 1), 1, READ).await;
    assert_eq!(retried.len(), 1);
    let record = &retried[0];
    assert_eq!(record.header("bq-attempts").as_deref(), Some("1"));
    assert_eq!(record.header("bq-delay").as_deref(), Some("300"));
    assert_eq!(
        record.header("bq-original-topic").as_deref(),
        Some(queue.as_str())
    );
    assert_eq!(record.header("traceparent").as_deref(), Some("00-aa-bb-01"));
    assert_eq!(record.key.as_deref(), Some(&b"customer-9"[..]));
    assert_eq!(record.json()["attempts"], 1);
    assert_eq!(record.json()["data"], json!({"n": 9}));
    assert_eq!(committed_offset(&brokers, &group, &queue), Some(1));
    assert_eq!(
        read_topic(&brokers, &queue, 0, Duration::from_secs(2))
            .await
            .len(),
        1,
        "nothing was written back to the work topic"
    );
    transport.close().await.expect("close");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_reinjector_carries_a_retried_message_back_after_its_tier() {
    let brokers = broker!("re-inject cycle");
    let (queue, group) = (unique("bqlive-reinject-"), unique("bqlive-g-"));
    let options = Options::new(&brokers)
        .group_id(&group)
        .retry_tiers_ms([1_500]);
    let transport = KafkaTransport::new(options);
    // The retry topics are declared the way a deployment does: LogAppendTime.
    transport
        .declare_topics(&[&queue], false)
        .await
        .expect("declare topics");
    let mut app = app(&transport, &queue).max_attempts(5);
    let seen: Arc<Mutex<Vec<u64>>> = Arc::default();
    let sink = Arc::clone(&seen);
    app.handle(URN, move |env: Arc<Envelope>, _: Arc<Delivery>| {
        let sink = Arc::clone(&sink);
        async move {
            let attempts = env.attempts();
            sink.lock().unwrap().push(attempts);
            if attempts == 0 {
                Err(HandlerError::msg("first time fails"))
            } else {
                Ok(())
            }
        }
    });
    let stop = Arc::new(tokio::sync::Notify::new());
    let reinjector = transport.reinjector(&[&queue]).expect("a reinjector");
    let waiter = Arc::clone(&stop);
    let reinject =
        tokio::spawn(async move { reinjector.run(async move { waiter.notified().await }).await });
    produce(
        &brokers,
        &queue,
        Some(b"customer-3"),
        &body(&queue, json!({"n": 3})),
        &[("traceparent", Some(b"00-aa-bb-01"))],
    )
    .await;
    run_until(&app, &queue, || seen.lock().unwrap().len() >= 2).await;
    stop.notify_one();
    reinject.await.expect("join").expect("the reinjector ran");
    assert_eq!(*seen.lock().unwrap(), vec![0, 1]);

    let retried = read_topic(&brokers, &retry_topic(&queue, 1), 1, READ).await;
    let work = read_topic(&brokers, &queue, 2, READ).await;
    assert_eq!(work.len(), 2, "the original and the re-injected copy");
    let back = &work[1];
    assert_eq!(back.header("bq-attempts").as_deref(), Some("1"));
    assert!(!back.has_header("bq-delay"), "bq-delay is dropped");
    assert!(
        !back.has_header("bq-original-topic"),
        "bq-original-topic is dropped"
    );
    assert_eq!(back.header("traceparent").as_deref(), Some("00-aa-bb-01"));
    assert_eq!(back.key.as_deref(), Some(&b"customer-3"[..]));
    assert_eq!(
        back.value, retried[0].value,
        "the value is carried byte for byte"
    );
    let waited = back.timestamp_ms.unwrap() - retried[0].timestamp_ms.unwrap();
    assert!(
        waited >= 1_400,
        "the tier of 1500 ms was waited out, not skipped: {waited} ms"
    );
    assert_eq!(
        committed_offset(
            &brokers,
            &format!("{group}-reinject"),
            &retry_topic(&queue, 1)
        ),
        Some(1)
    );
    transport.close().await.expect("close");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_delayed_publish_lands_on_the_smallest_covering_tier_with_the_requested_delay() {
    let brokers = broker!("delayed publish");
    let queue = unique("bqlive-delay-");
    let transport =
        KafkaTransport::new(Options::new(&brokers).retry_tiers_ms([1_000, 5_000, 30_000]));
    let payload = body(&queue, json!({}));
    transport
        .publish_delayed(&queue, &payload, Duration::from_millis(2_000))
        .await
        .expect("publish_delayed");
    let got = read_topic(&brokers, &retry_topic(&queue, 2), 1, READ).await;
    assert_eq!(got[0].header("bq-delay").as_deref(), Some("2000"));
    assert_eq!(
        got[0].header("bq-original-topic").as_deref(),
        Some(queue.as_str())
    );
    assert_eq!(got[0].value.as_deref(), Some(payload.as_slice()));
    let above = transport
        .publish_delayed(&queue, &payload, Duration::from_millis(30_001))
        .await;
    assert!(above.is_err(), "above the largest tier is never clamped");
    transport.close().await.expect("close");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_release_without_tiers_raises_and_the_record_is_not_lost() {
    let brokers = broker!("release without tiers");
    let (queue, group) = (unique("bqlive-release-"), unique("bqlive-g-"));
    let transport = KafkaTransport::new(Options::new(&brokers).group_id(&group));
    produce(&brokers, &queue, None, &body(&queue, json!({"n": 1})), &[]).await;
    let delivery = pop(&transport, &queue).await;
    let outcome = transport.release(&delivery, Duration::ZERO).await;
    assert!(
        matches!(outcome, Err(ReleaseError::Failed(_))),
        "a delay with no tier is an error, never a silent fallback"
    );
    // Nothing was committed: the record is handed out again.
    assert_eq!(committed_offset(&brokers, &group, &queue), None);
    let again = pop(&transport, &queue).await;
    assert_eq!(again.body, delivery.body);
    assert_eq!(
        again.delivery_count, 1,
        "a failed release is not a new delivery"
    );
    transport.close().await.expect("close");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_dead_letter_write_hands_the_record_out_again_uncounted() {
    let brokers = broker!("failed dead-letter write");
    let (queue, group) = (unique("bqlive-rewind-"), unique("bqlive-g-"));
    let options = Options::new(&brokers)
        .group_id(&group)
        .produce_timeout(Duration::from_secs(2));
    let transport = KafkaTransport::new(options);
    produce(&brokers, &queue, None, &body(&queue, json!({"n": 1})), &[]).await;
    let delivery = pop(&transport, &queue).await;
    // A topic name the broker rejects: the write fails and must not commit.
    let failed = transport
        .dead_letter(&delivery, "not a valid topic name!", &delivery.body)
        .await;
    assert!(failed.is_err());
    assert_eq!(committed_offset(&brokers, &group, &queue), None);
    let started = Instant::now();
    let again = pop(&transport, &queue).await;
    assert!(
        started.elapsed() >= Duration::from_millis(500),
        "the redelivery is paused, not a hot loop"
    );
    assert_eq!(again.body, delivery.body);
    assert_eq!(again.delivery_count, 1);
    transport.close().await.expect("close");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_null_key_and_an_empty_key_survive_the_dead_letter_write() {
    let brokers = broker!("key preservation");
    let (queue, group) = (unique("bqlive-key-"), unique("bqlive-g-"));
    let transport = KafkaTransport::new(Options::new(&brokers).group_id(&group));
    let dlq = format!("{queue}.dlq");
    produce(
        &brokers,
        &queue,
        None,
        &body(&queue, json!({"k": "null"})),
        &[],
    )
    .await;
    produce(
        &brokers,
        &queue,
        Some(b""),
        &body(&queue, json!({"k": "empty"})),
        &[],
    )
    .await;
    for _ in 0..2 {
        let delivery = pop(&transport, &queue).await;
        transport
            .dead_letter(&delivery, &dlq, &delivery.body)
            .await
            .expect("dead letter");
    }
    let got = read_topic(&brokers, &dlq, 2, READ).await;
    assert_eq!(got[0].key, None, "a null key stays null");
    assert_eq!(
        got[1].key.as_deref(),
        Some(&b""[..]),
        "an empty key stays empty"
    );
    transport.close().await.expect("close");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_body_that_is_not_an_envelope_is_dead_lettered_as_poison_without_a_handler() {
    let brokers = broker!("poison to the DLQ");
    let (queue, group) = (unique("bqlive-poison-"), unique("bqlive-g-"));
    let transport = KafkaTransport::new(Options::new(&brokers).group_id(&group));
    let mut app = app(&transport, &queue).dead_letter(true);
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&calls);
    app.handle(URN, move |_: Arc<Envelope>, _: Arc<Delivery>| {
        let counter = Arc::clone(&counter);
        async move {
            counter.fetch_add(1, Ordering::SeqCst);
            Ok::<(), HandlerError>(())
        }
    });
    produce(&brokers, &queue, Some(b"k"), b"not-json", &[]).await;
    let dlq = format!("{queue}.dlq");
    run_until(&app, &queue, || {
        committed_offset(&brokers, &group, &queue) == Some(1)
    })
    .await;
    let dead = read_topic(&brokers, &dlq, 1, READ).await;
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(dead[0].json()["dead_letter"]["reason"], "poison");
    assert_eq!(dead[0].key.as_deref(), Some(&b"k"[..]));
    transport.close().await.expect("close");
}

#[tokio::test(flavor = "multi_thread")]
async fn poison_without_a_dlq_and_without_tiers_is_dropped_at_once_and_logged() {
    let brokers = broker!("poison without a DLQ");
    let (queue, group) = (unique("bqlive-poisondrop-"), unique("bqlive-g-"));
    let transport = KafkaTransport::new(Options::new(&brokers).group_id(&group));
    let drops: Arc<Mutex<Vec<TerminalDropEvent>>> = Arc::default();
    let sink = Arc::clone(&drops);
    let app = app(&transport, &queue)
        .on_terminal_drop(move |event| sink.lock().unwrap().push(event.clone()));
    produce(&brokers, &queue, None, b"not-json", &[]).await;
    run_until(&app, &queue, || !drops.lock().unwrap().is_empty()).await;
    let drops = drops.lock().unwrap().clone();
    assert_eq!(
        drops.len(),
        1,
        "one delivery: poison is never retried in place"
    );
    assert_eq!(drops[0].reason, TerminalDropReason::DeadLetterDisabled);
    assert_eq!(committed_offset(&brokers, &group, &queue), Some(1));
    transport.close().await.expect("close");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_record_with_an_unsupported_schema_version_header_is_dead_lettered_raw_unread() {
    let brokers = broker!("version gate");
    let (queue, group) = (unique("bqlive-gate-"), unique("bqlive-g-"));
    let transport = KafkaTransport::new(Options::new(&brokers).group_id(&group));
    let mut app = app(&transport, &queue).dead_letter(true);
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&calls);
    app.handle(URN, move |_: Arc<Envelope>, _: Arc<Delivery>| {
        let counter = Arc::clone(&counter);
        async move {
            counter.fetch_add(1, Ordering::SeqCst);
            Ok::<(), HandlerError>(())
        }
    });
    let payload = body(&queue, json!({"n": 1}));
    produce(
        &brokers,
        &queue,
        None,
        &payload,
        &[("bq-schema-version", Some(b"2"))],
    )
    .await;
    run_until(&app, &queue, || {
        committed_offset(&brokers, &group, &queue) == Some(1)
    })
    .await;
    let dead = read_topic(&brokers, &format!("{queue}.dlq"), 1, READ).await;
    assert_eq!(calls.load(Ordering::SeqCst), 0, "no handler, no retry");
    assert_eq!(
        dead[0].value.as_deref(),
        Some(payload.as_slice()),
        "the raw body, byte for byte, with no dead_letter block"
    );
    transport.close().await.expect("close");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unknown_urn_under_fail_is_retried_in_place_and_then_dropped() {
    let brokers = broker!("unknown URN under fail");
    let (queue, group) = (unique("bqlive-unknown-"), unique("bqlive-g-"));
    let transport = KafkaTransport::new(Options::new(&brokers).group_id(&group));
    let drops: Arc<Mutex<Vec<TerminalDropEvent>>> = Arc::default();
    let sink = Arc::clone(&drops);
    let app = app(&transport, &queue)
        .unknown_urn_strategy(UnknownUrnStrategy::Fail)
        .max_attempts(2)
        .on_terminal_drop(move |event| sink.lock().unwrap().push(event.clone()));
    produce(&brokers, &queue, None, &body(&queue, json!({})), &[]).await;
    run_until(&app, &queue, || !drops.lock().unwrap().is_empty()).await;
    assert_eq!(
        drops.lock().unwrap()[0].reason,
        TerminalDropReason::UnknownUrn
    );
    assert_eq!(committed_offset(&brokers, &group, &queue), Some(1));
    transport.close().await.expect("close");
}

#[tokio::test(flavor = "multi_thread")]
async fn declare_topics_creates_the_work_retry_and_dead_letter_topics_idempotently() {
    use rdkafka::admin::{AdminClient, AdminOptions, ResourceSpecifier};
    use rdkafka::client::DefaultClientContext;
    use rdkafka::config::ClientConfig;

    let brokers = broker!("declare topics");
    let queue = unique("bqlive-declare-");
    let transport = KafkaTransport::new(
        Options::new(&brokers)
            .retry_tiers_ms([1_000, 2_000])
            .partitions(2),
    );
    transport
        .declare_topics(&[&queue], true)
        .await
        .expect("declare");
    transport
        .declare_topics(&[&queue], true)
        .await
        .expect("declaring again is a no-op");
    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", &brokers)
        .create()
        .expect("admin");
    let topics = [
        queue.clone(),
        retry_topic(&queue, 1),
        retry_topic(&queue, 2),
        format!("{queue}.dlq"),
    ];
    let specs: Vec<_> = topics
        .iter()
        .map(|t| ResourceSpecifier::Topic(t.as_str()))
        .collect();
    let described = admin
        .describe_configs(&specs, &AdminOptions::new())
        .await
        .expect("describe");
    let config = |index: usize, key: &str| -> Option<String> {
        described[index]
            .as_ref()
            .expect("a topic config")
            .get(key)
            .and_then(|entry| entry.value.clone())
    };
    assert_eq!(
        config(1, "message.timestamp.type").as_deref(),
        Some("LogAppendTime")
    );
    assert_eq!(
        config(2, "message.timestamp.type").as_deref(),
        Some("LogAppendTime")
    );
    assert_eq!(config(3, "retention.ms").as_deref(), Some("-1"));
    assert_eq!(
        config(0, "message.timestamp.type").as_deref(),
        Some("CreateTime")
    );
    let probe: rdkafka::consumer::BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", &brokers)
        .set("group.id", unique("bqlive-meta-"))
        .create()
        .expect("consumer");
    use rdkafka::consumer::Consumer;
    let metadata = probe
        .fetch_metadata(Some(&queue), Duration::from_secs(10))
        .expect("metadata");
    assert_eq!(metadata.topics()[0].partitions().len(), 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_topic_prefix_applies_to_every_topic_the_transport_writes() {
    let brokers = broker!("topic prefix");
    let (queue, group) = (unique("bqlive-prefix-"), unique("bqlive-g-"));
    let prefix = "bqtest.";
    let transport = KafkaTransport::new(
        Options::new(&brokers)
            .group_id(&group)
            .topic_prefix(prefix)
            .retry_tiers_ms([300]),
    );
    let mut app = app(&transport, &queue).dead_letter(true).max_attempts(2);
    let calls = Arc::new(AtomicU64::new(0));
    let counter = Arc::clone(&calls);
    app.handle(URN, move |_: Arc<Envelope>, _: Arc<Delivery>| {
        let counter = Arc::clone(&counter);
        async move {
            counter.fetch_add(1, Ordering::SeqCst);
            Err::<(), _>(HandlerError::msg("boom"))
        }
    });
    app.publish(URN, &json!({})).await.expect("publish");
    run_until(&app, &queue, || calls.load(Ordering::SeqCst) >= 1).await;
    let retried = read_topic(&brokers, &format!("{prefix}{queue}.retry.1"), 1, READ).await;
    assert_eq!(
        retried[0].header("bq-original-topic").as_deref(),
        Some(format!("{prefix}{queue}").as_str()),
        "the original topic is the real, prefixed one: the re-inject consumer writes there"
    );
    transport.close().await.expect("close");
}

/// A body whose `meta.schema_version` this SDK does not read, on a record with no `bq-*` header
/// (a producer that is not BabelQueue): the header gate cannot catch it, the decoder accepts it, and
/// the runtime calls it poison afterwards.
fn unsupported_version_body(queue: &str) -> Vec<u8> {
    let text = String::from_utf8(body(queue, json!({"n": 1}))).expect("utf-8");
    assert!(text.contains(r#""schema_version":1"#));
    text.replace(r#""schema_version":1"#, r#""schema_version":2"#)
        .into_bytes()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_headerless_unsupported_version_body_is_dropped_at_once_without_tiers() {
    let brokers = broker!("poison body of an unsupported version, no tiers");
    let (queue, group) = (unique("bqlive-v2-"), unique("bqlive-g-"));
    let transport = KafkaTransport::new(Options::new(&brokers).group_id(&group));
    let drops: Arc<Mutex<Vec<TerminalDropEvent>>> = Arc::default();
    let sink = Arc::clone(&drops);
    let app = app(&transport, &queue)
        .max_attempts(3)
        .on_terminal_drop(move |event| sink.lock().unwrap().push(event.clone()));
    produce(
        &brokers,
        &queue,
        None,
        &unsupported_version_body(&queue),
        &[],
    )
    .await;
    run_until(&app, &queue, || !drops.lock().unwrap().is_empty()).await;
    let drops = drops.lock().unwrap().clone();
    assert_eq!(
        drops.len(),
        1,
        "one delivery: poison is never retried in place"
    );
    assert_eq!(drops[0].reason, TerminalDropReason::DeadLetterDisabled);
    assert_eq!(committed_offset(&brokers, &group, &queue), Some(1));
    transport.close().await.expect("close");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_headerless_unsupported_version_body_is_never_sent_to_a_retry_topic() {
    let brokers = broker!("poison body of an unsupported version, with tiers");
    let (queue, group) = (unique("bqlive-v2t-"), unique("bqlive-g-"));
    let options = Options::new(&brokers)
        .group_id(&group)
        .retry_tiers_ms([200]);
    let transport = KafkaTransport::new(options);
    let drops: Arc<Mutex<Vec<TerminalDropEvent>>> = Arc::default();
    let sink = Arc::clone(&drops);
    let app = app(&transport, &queue)
        .max_attempts(3)
        .on_terminal_drop(move |event| sink.lock().unwrap().push(event.clone()));
    produce(
        &brokers,
        &queue,
        None,
        &unsupported_version_body(&queue),
        &[],
    )
    .await;
    run_until(&app, &queue, || !drops.lock().unwrap().is_empty()).await;
    let drops = drops.lock().unwrap().clone();
    assert_eq!(drops.len(), 1);
    assert_eq!(drops[0].reason, TerminalDropReason::DeadLetterDisabled);
    assert_eq!(committed_offset(&brokers, &group, &queue), Some(1));
    assert!(
        read_topic(&brokers, &retry_topic(&queue, 1), 0, Duration::from_secs(2))
            .await
            .is_empty(),
        "nothing was written to the retry topic"
    );
    transport.close().await.expect("close");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_reinjector_keeps_a_null_header_and_a_null_value_null() {
    let brokers = broker!("re-inject of null header and tombstone");
    let (queue, group) = (unique("bqlive-null-"), unique("bqlive-g-"));
    let options = Options::new(&brokers)
        .group_id(&group)
        .retry_tiers_ms([200]);
    let transport = KafkaTransport::new(options);
    transport
        .declare_topics(&[&queue], false)
        .await
        .expect("declare topics");
    let retry = retry_topic(&queue, 1);
    // A record a tool other than this SDK put on the retry topic: a null header, a null value.
    {
        use rdkafka::message::{Header, OwnedHeaders};
        use rdkafka::producer::FutureRecord;
        use rdkafka::util::Timeout;
        let headers = OwnedHeaders::new()
            .insert(Header {
                key: "bq-original-topic",
                value: Some(queue.as_bytes()),
            })
            .insert(Header {
                key: "x-tenant",
                value: None::<&[u8]>,
            });
        let record = FutureRecord::<[u8], [u8]>::to(&retry)
            .key(b"k".as_slice())
            .headers(headers);
        support::producer(&brokers)
            .send(record, Timeout::After(Duration::from_secs(15)))
            .await
            .unwrap_or_else(|(e, _)| panic!("producing: {e}"));
    }
    let stop = Arc::new(tokio::sync::Notify::new());
    let reinjector = transport.reinjector(&[&queue]).expect("a reinjector");
    let waiter = Arc::clone(&stop);
    let task =
        tokio::spawn(async move { reinjector.run(async move { waiter.notified().await }).await });
    let got = read_topic(&brokers, &queue, 1, Duration::from_secs(60)).await;
    stop.notify_one();
    task.await.expect("join").expect("the reinjector ran");
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].value, None, "a tombstone stays a tombstone");
    assert_eq!(got[0].key.as_deref(), Some(&b"k"[..]));
    assert!(
        got[0]
            .headers
            .iter()
            .any(|(k, v)| k == "x-tenant" && v.is_none()),
        "a null header keeps its null: {:?}",
        got[0].headers
    );
    assert!(!got[0].has_header("bq-original-topic"));
    transport.close().await.expect("close");
}
