//! Live tests of the RabbitMQ transport against a real broker named by `RABBITMQ_URL` (no default:
//! without it the tests skip): byte-exact bodies, the headers a consumer sees,
//! a `pop` that waits and wakes, `App` retry and dead-lettering, the DLQ-off terminal drop, poison,
//! delays with and without a delayed exchange, a named exchange, and a connection that is closed
//! and comes back.
//!
//! Without a broker every test skips and says so; with `BQ_REQUIRE_RABBITMQ` set a missing broker
//! fails instead (the CI rabbitmq job sets it). Each test uses its own queue names and deletes only
//! its own queues. They run on the real clock.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use babelqueue::{App, Backoff, HandlerError, HeaderPublisher, Releaser, Transport};
use babelqueue_rabbitmq::{ExchangeType, Options, RabbitMqTransport};
use lapin::options::{
    BasicAckOptions, BasicGetOptions, BasicPublishOptions, ExchangeDeclareOptions,
    ExchangeDeleteOptions, QueueDeclareOptions, QueueDeleteOptions,
};
use lapin::types::{AMQPValue, FieldTable};
use lapin::{BasicProperties, Channel, Connection, ConnectionProperties, ExchangeKind};
use serde_json::{Value, json};

/// The broker to test against. There is deliberately no default: a test that falls back to the
/// well-known local port would touch whatever broker another project runs there.
fn rabbitmq_url() -> Option<String> {
    std::env::var("RABBITMQ_URL").ok().filter(|u| !u.is_empty())
}

/// A broker handle for inspecting and seeding queues behind the transport's back.
struct Admin {
    _connection: Connection,
    channel: Channel,
}

async fn admin() -> Option<Admin> {
    let connect = async {
        let Some(url) = rabbitmq_url() else {
            return Err("RABBITMQ_URL is not set (there is no default broker)".to_owned());
        };
        let connection = Connection::connect(&url, ConnectionProperties::default())
            .await
            .map_err(|e| e.to_string())?;
        let channel = connection
            .create_channel()
            .await
            .map_err(|e| e.to_string())?;
        Ok::<_, String>(Admin {
            _connection: connection,
            channel,
        })
    };
    match tokio::time::timeout(Duration::from_secs(5), connect).await {
        Ok(Ok(admin)) => Some(admin),
        other => {
            // The URL holds credentials: only the error is reported.
            let why = match other {
                Ok(Err(e)) => e,
                _ => "timed out".to_owned(),
            };
            assert!(
                std::env::var("BQ_REQUIRE_RABBITMQ").is_err(),
                "BQ_REQUIRE_RABBITMQ is set and there is no broker at RABBITMQ_URL: {why}"
            );
            eprintln!(
                "SKIPPED: no rabbitmq broker at RABBITMQ_URL: {why} (set BQ_REQUIRE_RABBITMQ to fail)"
            );
            None
        }
    }
}

/// Binds the admin handle, or returns when there is no broker.
macro_rules! live {
    ($admin:ident) => {
        let Some($admin) = admin().await else {
            return;
        };
    };
}

impl Admin {
    async fn declare(&self, queue: &str) {
        self.channel
            .queue_declare(
                queue.into(),
                QueueDeclareOptions {
                    durable: true,
                    ..QueueDeclareOptions::default()
                },
                FieldTable::default(),
            )
            .await
            .expect("declare");
    }

    /// Publishes raw bytes straight to the queue through the default exchange.
    async fn seed(&self, queue: &str, body: &[u8], properties: BasicProperties) {
        self.declare(queue).await;
        self.channel
            .basic_publish(
                "".into(),
                queue.into(),
                BasicPublishOptions::default(),
                body,
                properties,
            )
            .await
            .expect("publish")
            .await
            .expect("confirm");
    }

    /// Takes the next message off the queue behind the transport's back, acknowledged.
    async fn take(&self, queue: &str) -> Option<lapin::message::Delivery> {
        let got = self
            .channel
            .basic_get(queue.into(), BasicGetOptions { no_ack: false })
            .await
            .expect("basic.get")?;
        got.delivery
            .acker
            .ack(BasicAckOptions::default())
            .await
            .expect("ack");
        Some(got.delivery)
    }

    /// How many messages wait in the queue (declaring it when it does not exist).
    async fn depth(&self, queue: &str) -> u32 {
        self.channel
            .queue_declare(
                queue.into(),
                QueueDeclareOptions {
                    durable: true,
                    ..QueueDeclareOptions::default()
                },
                FieldTable::default(),
            )
            .await
            .expect("declare")
            .message_count()
    }

    async fn delete(&self, queues: &[&str]) {
        for queue in queues {
            let _ = self
                .channel
                .queue_delete(queue.to_string().into(), QueueDeleteOptions::default())
                .await;
        }
    }
}

fn unique(tag: &str) -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    format!(
        "bqlive-{tag}-{nanos}-{}-{}",
        std::process::id(),
        COUNTER.fetch_add(1, Ordering::SeqCst)
    )
}

fn transport(options: Options) -> RabbitMqTransport {
    RabbitMqTransport::with_options(rabbitmq_url().expect("admin() connected"), options)
}

fn envelope(urn: &str, queue: &str) -> Vec<u8> {
    babelqueue::make(
        urn,
        &json!({"n": 1}),
        babelqueue::MakeOptions::new().queue(queue),
    )
    .expect("make")
    .encode()
    .expect("encode")
}

fn json_of(bytes: &[u8]) -> Value {
    serde_json::from_slice(bytes).expect("JSON")
}

fn header<'a>(delivery: &'a lapin::message::Delivery, key: &str) -> Option<&'a AMQPValue> {
    delivery.properties.headers().as_ref()?.inner().get(key)
}

// ---------------------------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn publish_stores_the_bytes_untouched_and_pop_returns_them() {
    live!(admin);
    let queue = unique("bytes");
    let transport = transport(Options::new());
    let body = envelope("urn:babel:t:ok", &queue);
    transport.publish(&queue, &body).await.expect("publish");
    let delivery = transport
        .pop(&queue, Duration::from_secs(2))
        .await
        .expect("pop")
        .expect("a delivery");
    assert_eq!(delivery.body, body);
    assert_eq!(delivery.queue, queue);
    assert_eq!(delivery.delivery_count, 1, "x-attempts 0 is delivery 1");
    assert!(!delivery.poison);
    transport.ack(&delivery).await.expect("ack");
    assert_eq!(admin.depth(&queue).await, 0);
    admin.delete(&[&queue]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn out_of_band_headers_ride_the_header_table_and_surface_on_the_delivery() {
    live!(admin);
    let queue = unique("headers");
    let transport = transport(Options::new());
    let body = envelope("urn:babel:t:ok", &queue);
    let headers = HashMap::from([
        (
            "traceparent".to_owned(),
            "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01".to_owned(),
        ),
        ("x-attempts".to_owned(), "41".to_owned()),
    ]);
    transport
        .publish_with_headers(&queue, &body, &headers)
        .await
        .expect("publish");
    let delivery = transport
        .pop(&queue, Duration::from_secs(2))
        .await
        .expect("pop")
        .expect("a delivery");
    assert_eq!(
        delivery.headers["traceparent"],
        "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
    );
    assert_eq!(
        delivery.headers["x-attempts"], "0",
        "the contract header wins"
    );
    assert_eq!(delivery.headers["x-source-lang"], "rust");
    transport.ack(&delivery).await.expect("ack");
    admin.delete(&[&queue]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_body_that_is_not_utf8_is_stored_and_returned_byte_for_byte() {
    live!(admin);
    let queue = unique("raw");
    let transport = transport(Options::new());
    let bad: &[u8] = b"{\"job\":\"urn:babel:t:ok\",\"data\":{\"s\":\"\xff\xfe\"}}";
    transport.publish(&queue, bad).await.expect("publish");
    let delivery = transport
        .pop(&queue, Duration::from_secs(2))
        .await
        .expect("pop")
        .expect("a delivery");
    assert_eq!(delivery.body, bad);
    assert_eq!(
        delivery.delivery_count, 0,
        "no x-attempts: the body decides"
    );
    transport.ack(&delivery).await.expect("ack");
    admin.delete(&[&queue]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_empty_queue_waits_the_timeout_and_a_message_that_arrives_meanwhile_is_delivered() {
    live!(admin);
    let queue = unique("wait");
    let transport = transport(Options::new().poll_interval(Duration::from_millis(20)));
    let started = Instant::now();
    assert!(
        transport
            .pop(&queue, Duration::from_millis(400))
            .await
            .expect("pop")
            .is_none()
    );
    assert!(started.elapsed() >= Duration::from_millis(400));
    assert!(started.elapsed() < Duration::from_secs(3));

    let body = envelope("urn:babel:t:ok", &queue);
    let late = transport.clone();
    let late_queue = queue.clone();
    let late_body = body.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(300)).await;
        late.publish(&late_queue, &late_body)
            .await
            .expect("publish");
    });
    let started = Instant::now();
    let delivery = transport
        .pop(&queue, Duration::from_secs(5))
        .await
        .expect("pop")
        .expect("the late message");
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "woke on the arrival, not the timeout"
    );
    assert_eq!(delivery.body, body);
    transport.ack(&delivery).await.expect("ack");
    admin.delete(&[&queue]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn x_attempts_is_the_authoritative_delivery_count() {
    live!(admin);
    let queue = unique("xattempts");
    let transport = transport(Options::new());
    let mut table = FieldTable::default();
    table.insert("x-attempts".into(), AMQPValue::LongInt(2));
    admin
        .seed(
            &queue,
            &envelope("urn:babel:t:ok", &queue),
            BasicProperties::default().with_headers(table),
        )
        .await;
    let delivery = transport
        .pop(&queue, Duration::from_secs(2))
        .await
        .expect("pop")
        .expect("a delivery");
    assert_eq!(delivery.delivery_count, 3);
    transport.ack(&delivery).await.expect("ack");
    admin.delete(&[&queue]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_release_republishes_with_attempts_plus_one_and_acks_the_original() {
    live!(admin);
    let queue = unique("release");
    let transport = transport(Options::new());
    let body = envelope("urn:babel:t:ok", &queue);
    transport
        .publish_with_headers(
            &queue,
            &body,
            &HashMap::from([("traceparent".to_owned(), "00-a-b-01".to_owned())]),
        )
        .await
        .expect("publish");
    let first = transport
        .pop(&queue, Duration::from_secs(2))
        .await
        .expect("pop")
        .expect("a delivery");
    transport
        .release(&first, Duration::ZERO)
        .await
        .expect("release");
    // The original is settled: exactly one message, the fresh copy, is in the queue.
    let second = admin.take(&queue).await.expect("the republished copy");
    assert_eq!(json_of(&second.data)["attempts"], 1);
    assert_eq!(header(&second, "x-attempts"), Some(&AMQPValue::LongInt(1)));
    assert_eq!(
        header(&second, "traceparent"),
        Some(&AMQPValue::LongString("00-a-b-01".into())),
        "out-of-band headers survive a release"
    );
    assert_eq!(
        second
            .properties
            .correlation_id()
            .as_ref()
            .map(|s| s.as_str().to_owned()),
        json_of(&body)["trace_id"].as_str().map(str::to_owned),
        "correlation_id is preserved"
    );
    assert!(admin.take(&queue).await.is_none(), "no stray copy");
    admin.delete(&[&queue]).await;
}

/// A message whose header is ahead of its body (what the Laravel driver's republish produces: it
/// bumps `x-attempts` and leaves the body's `attempts` alone) must keep counting from the header.
#[tokio::test(flavor = "multi_thread")]
async fn a_release_counts_from_x_attempts_when_the_header_is_ahead_of_the_body() {
    live!(admin);
    let queue = unique("relhdr");
    let transport = transport(Options::new());
    let mut table = FieldTable::default();
    table.insert("x-attempts".into(), AMQPValue::LongInt(3));
    admin
        .seed(
            &queue,
            &envelope("urn:babel:t:ok", &queue),
            BasicProperties::default().with_headers(table),
        )
        .await;
    let first = transport
        .pop(&queue, Duration::from_secs(2))
        .await
        .expect("pop")
        .expect("a delivery");
    assert_eq!(first.delivery_count, 4);
    transport
        .release(&first, Duration::ZERO)
        .await
        .expect("release");
    let copy = admin.take(&queue).await.expect("the republished copy");
    assert_eq!(header(&copy, "x-attempts"), Some(&AMQPValue::LongInt(4)));
    assert_eq!(
        json_of(&copy.data)["attempts"],
        4,
        "the body follows the header"
    );
    admin.delete(&[&queue]).await;
}

/// The same through the runtime: a failing handler on a message that arrives at `x-attempts` 3
/// republishes it at 4, not at the body's 1.
#[tokio::test(flavor = "multi_thread")]
async fn an_app_retry_keeps_the_header_count_of_a_message_it_did_not_start() {
    live!(admin);
    let queue = unique("apphdr");
    let mut table = FieldTable::default();
    table.insert("x-attempts".into(), AMQPValue::LongInt(3));
    admin
        .seed(
            &queue,
            &envelope("urn:babel:t:fail", &queue),
            BasicProperties::default().with_headers(table),
        )
        .await;
    let mut app = App::new(transport(Options::new()))
        .queue(queue.clone())
        .max_attempts(10)
        .dead_letter(true)
        .poll_timeout(Duration::from_millis(100))
        .with_releaser();
    app.handle("urn:babel:t:fail", |_env, _delivery| async {
        Err(HandlerError::msg("boom"))
    });
    // One delivery: pop, fail, republish.
    let delivery = app
        .transport()
        .pop(&queue, Duration::from_secs(2))
        .await
        .expect("pop")
        .expect("a delivery");
    app.process(delivery).await;
    let copy = admin.take(&queue).await.expect("the republished copy");
    assert_eq!(header(&copy, "x-attempts"), Some(&AMQPValue::LongInt(4)));
    assert_eq!(json_of(&copy.data)["attempts"], 4);
    admin.delete(&[&queue]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_app_retries_a_failing_handler_then_dead_letters_it() {
    live!(admin);
    let queue = unique("app");
    let dlq = format!("{queue}.dlq");
    let mut app = App::new(transport(
        Options::new().poll_interval(Duration::from_millis(20)),
    ))
    .queue(queue.clone())
    .max_attempts(2)
    .dead_letter(true)
    .poll_timeout(Duration::from_millis(200))
    .with_releaser();
    let handled = Arc::new(AtomicUsize::new(0));
    let failed = Arc::new(AtomicUsize::new(0));
    let h = Arc::clone(&handled);
    app.handle("urn:babel:t:ok", move |_env, _delivery| {
        let h = Arc::clone(&h);
        async move {
            h.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    });
    let f = Arc::clone(&failed);
    app.handle("urn:babel:t:fail", move |_env, _delivery| {
        let f = Arc::clone(&f);
        async move {
            f.fetch_add(1, Ordering::SeqCst);
            Err(HandlerError::msg("boom"))
        }
    });
    app.publish("urn:babel:t:ok", &json!({"n": 1}))
        .await
        .expect("publish ok");
    app.publish("urn:babel:t:fail", &json!({"n": 2}))
        .await
        .expect("publish fail");

    let processed = app.drain(&queue, 0).await.expect("drain");
    assert_eq!(handled.load(Ordering::SeqCst), 1);
    assert_eq!(
        failed.load(Ordering::SeqCst),
        2,
        "two attempts, then the DLQ"
    );
    assert_eq!(processed, 3, "ok, fail, and the fail retry");

    let record = json_of(&admin.take(&dlq).await.expect("a dead-letter record").data);
    assert_eq!(record["job"], "urn:babel:t:fail");
    assert_eq!(record["dead_letter"]["original_queue"], queue.as_str());
    assert_eq!(record["dead_letter"]["reason"], "failed");
    assert_eq!(admin.depth(&queue).await, 0);
    assert_eq!(admin.depth(&dlq).await, 0);
    admin.delete(&[&queue, &dlq]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn with_the_dead_letter_queue_off_an_exhausted_message_is_dropped_with_one_warning() {
    live!(admin);
    let queue = unique("dlqoff");
    let dlq = format!("{queue}.dlq");
    let drops = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&drops);
    let mut app = App::new(transport(
        Options::new().poll_interval(Duration::from_millis(20)),
    ))
    .queue(queue.clone())
    .max_attempts(2)
    .dead_letter(false)
    .poll_timeout(Duration::from_millis(200))
    .with_releaser()
    .on_terminal_drop(move |event| sink.lock().unwrap().push(event.to_string()));
    let failed = Arc::new(AtomicUsize::new(0));
    let f = Arc::clone(&failed);
    app.handle("urn:babel:t:fail", move |_env, _delivery| {
        let f = Arc::clone(&f);
        async move {
            f.fetch_add(1, Ordering::SeqCst);
            Err(HandlerError::msg("boom"))
        }
    });
    app.publish("urn:babel:t:fail", &json!({"n": 1}))
        .await
        .expect("publish");
    app.drain(&queue, 0).await.expect("drain");

    assert_eq!(
        failed.load(Ordering::SeqCst),
        2,
        "bounded retry, then the drop"
    );
    let drops = drops.lock().unwrap().clone();
    assert_eq!(drops.len(), 1, "exactly one warning: {drops:?}");
    assert!(drops[0].contains("reason=exhausted"), "{}", drops[0]);
    assert!(drops[0].contains(&format!("queue={queue}")), "{}", drops[0]);
    assert_eq!(admin.depth(&queue).await, 0, "acked and gone");
    assert_eq!(
        admin.depth(&dlq).await,
        0,
        "nothing is written with the DLQ off"
    );
    admin.delete(&[&queue, &dlq]).await;
}

/// With the DLQ off a body that is not an envelope is acknowledged and dropped with one warning;
/// nothing is written anywhere. The reason is `dead_letter_disabled` (section 2.5): the body cannot
/// be republished with a counter, so no retry could ever handle it.
#[tokio::test(flavor = "multi_thread")]
async fn with_the_dead_letter_queue_off_a_body_that_is_not_an_envelope_is_dropped_with_one_warning()
{
    live!(admin);
    let queue = unique("poisonoff");
    let dlq = format!("{queue}.dlq");
    admin
        .seed(&queue, b"not json at all", BasicProperties::default())
        .await;
    let drops = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&drops);
    let app = App::new(transport(
        Options::new().poll_interval(Duration::from_millis(20)),
    ))
    .queue(queue.clone())
    .max_attempts(3)
    .dead_letter(false)
    .poll_timeout(Duration::from_millis(200))
    .with_releaser()
    .on_terminal_drop(move |event| sink.lock().unwrap().push(event.to_string()));
    app.drain(&queue, 0).await.expect("drain");
    let drops = drops.lock().unwrap().clone();
    assert_eq!(drops.len(), 1, "exactly one warning: {drops:?}");
    assert!(
        drops[0].contains("reason=dead_letter_disabled"),
        "{}",
        drops[0]
    );
    assert!(drops[0].contains(&format!("queue={queue}")), "{}", drops[0]);
    assert_eq!(admin.depth(&queue).await, 0, "acknowledged and gone");
    assert_eq!(
        admin.depth(&dlq).await,
        0,
        "nothing is written with the DLQ off"
    );
    admin.delete(&[&queue, &dlq]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn invalid_utf8_is_dead_lettered_as_base64_poison_and_never_handled() {
    live!(admin);
    let queue = unique("poison");
    let dlq = format!("{queue}.dlq");
    let bad: &[u8] = b"{\"job\":\"urn:babel:t:ok\",\"data\":{\"s\":\"\xff\xfe\"}}";
    admin.seed(&queue, bad, BasicProperties::default()).await;

    let mut app = App::new(transport(
        Options::new().poll_interval(Duration::from_millis(20)),
    ))
    .queue(queue.clone())
    .dead_letter(true)
    .poll_timeout(Duration::from_millis(200))
    .with_releaser();
    let handled = Arc::new(AtomicUsize::new(0));
    let h = Arc::clone(&handled);
    app.handle("urn:babel:t:ok", move |_env, _delivery| {
        let h = Arc::clone(&h);
        async move {
            h.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    });
    app.drain(&queue, 0).await.expect("drain");
    assert_eq!(
        handled.load(Ordering::SeqCst),
        0,
        "poison never reaches a handler"
    );

    let record = json_of(&admin.take(&dlq).await.expect("a poison record").data);
    assert_eq!(record["raw_encoding"], "base64");
    assert_eq!(base64_decode(record["raw"].as_str().expect("raw")), bad);
    assert_eq!(record["dead_letter"]["reason"], "poison");
    assert_eq!(admin.depth(&queue).await, 0);
    admin.delete(&[&queue, &dlq]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_delay_without_a_delayed_exchange_is_an_error_to_publish_and_immediate_to_release() {
    live!(admin);
    let queue = unique("nodelay");
    let transport = transport(Options::new().poll_interval(Duration::from_millis(20)));
    let body = envelope("urn:babel:t:ok", &queue);
    let err = transport
        .publish_delayed(&queue, &body, Duration::from_secs(5))
        .await
        .expect_err("a delay is never silently dropped");
    assert!(err.to_string().contains("x-delayed-message"), "{err}");
    assert_eq!(admin.depth(&queue).await, 0, "nothing was published");

    // A retry whose backoff is 30 s: without a delayed exchange the release is at once.
    let mut app = App::new(transport)
        .queue(queue.clone())
        .max_attempts(3)
        .dead_letter(true)
        .backoff(Backoff::new(Duration::from_secs(30)))
        .poll_timeout(Duration::from_millis(200))
        .with_releaser();
    let seen = Arc::new(AtomicUsize::new(0));
    let s = Arc::clone(&seen);
    app.handle("urn:babel:t:ok", move |_env, _delivery| {
        let s = Arc::clone(&s);
        async move {
            if s.fetch_add(1, Ordering::SeqCst) == 0 {
                Err(HandlerError::msg("first time"))
            } else {
                Ok(())
            }
        }
    });
    app.publish("urn:babel:t:ok", &json!({"n": 1}))
        .await
        .expect("publish");
    let started = Instant::now();
    app.drain(&queue, 0).await.expect("drain");
    assert_eq!(seen.load(Ordering::SeqCst), 2);
    assert!(
        started.elapsed() < Duration::from_secs(10),
        "the 30 s backoff was not waited"
    );
    admin.delete(&[&queue]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_named_exchange_routes_by_queue_name_and_the_queue_is_bound_to_it() {
    live!(admin);
    let exchange = unique("ex");
    let queue = unique("exq");
    let transport = transport(Options::new().exchange(exchange.clone(), ExchangeType::Topic));
    let body = envelope("urn:babel:t:ok", &queue);
    transport.publish(&queue, &body).await.expect("publish");
    let delivery = transport
        .pop(&queue, Duration::from_secs(2))
        .await
        .expect("pop")
        .expect("a delivery");
    assert_eq!(delivery.body, body);
    transport.ack(&delivery).await.expect("ack");

    // The binding exists on the broker: a publish through the exchange by someone else lands too.
    admin
        .channel
        .basic_publish(
            exchange.as_str().into(),
            queue.as_str().into(),
            BasicPublishOptions::default(),
            &body,
            BasicProperties::default(),
        )
        .await
        .expect("publish");
    let got = transport
        .pop(&queue, Duration::from_secs(2))
        .await
        .expect("pop")
        .expect("routed by the binding");
    transport.ack(&got).await.expect("ack");
    admin.delete(&[&queue]).await;
    let _ = admin
        .channel
        .exchange_delete(exchange.as_str().into(), ExchangeDeleteOptions::default())
        .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_closed_connection_is_replaced_and_an_unacked_message_comes_back() {
    live!(admin);
    let queue = unique("reconnect");
    let transport = transport(Options::new());
    let body = envelope("urn:babel:t:ok", &queue);
    transport.publish(&queue, &body).await.expect("publish");
    let held = transport
        .pop(&queue, Duration::from_secs(2))
        .await
        .expect("pop")
        .expect("a delivery");

    // The connection goes away with the message unacknowledged: the broker requeues it.
    transport.close().await.expect("close");
    // The next operation reconnects by itself, and the message is delivered again.
    let again = transport
        .pop(&queue, Duration::from_secs(5))
        .await
        .expect("pop after the close")
        .expect("the requeued message");
    assert_eq!(again.body, body);
    // The stale handle's channel is gone: acking it is a logged no-op, never an error and never a
    // settle of the redelivered message.
    transport
        .ack(&held)
        .await
        .expect("a stale ack is not an error");
    transport.ack(&again).await.expect("ack");
    assert_eq!(admin.depth(&queue).await, 0);

    transport
        .publish(&queue, &body)
        .await
        .expect("publish after the close");
    let last = transport
        .pop(&queue, Duration::from_secs(2))
        .await
        .expect("pop")
        .expect("a delivery");
    transport.ack(&last).await.expect("ack");
    admin.delete(&[&queue]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_delayed_exchange_delays_a_publish_and_a_release_when_the_plugin_is_installed() {
    live!(admin);
    // Probe the plugin on a throwaway exchange; without it the broker refuses the type.
    let probe = unique("probe");
    let mut arguments = FieldTable::default();
    arguments.insert(
        "x-delayed-type".into(),
        AMQPValue::LongString("direct".into()),
    );
    let Ok(probe_channel) = admin._connection.create_channel().await else {
        panic!("a second channel");
    };
    let declared = probe_channel
        .exchange_declare(
            probe.as_str().into(),
            ExchangeKind::Custom("x-delayed-message".to_owned()),
            ExchangeDeclareOptions::default(),
            arguments,
        )
        .await;
    if declared.is_err() {
        eprintln!(
            "SKIPPED: the rabbitmq_delayed_message_exchange plugin is not installed on this broker"
        );
        return;
    }
    let _ = probe_channel
        .exchange_delete(probe.as_str().into(), ExchangeDeleteOptions::default())
        .await;

    let exchange = unique("dex");
    let queue = unique("dq");
    let transport = transport(
        Options::new()
            .exchange(exchange.clone(), ExchangeType::Delayed)
            .poll_interval(Duration::from_millis(50)),
    );
    let body = envelope("urn:babel:t:ok", &queue);
    transport
        .publish_delayed(&queue, &body, Duration::from_millis(1500))
        .await
        .expect("publish_delayed");
    let started = Instant::now();
    assert!(
        transport
            .pop(&queue, Duration::from_millis(500))
            .await
            .expect("pop")
            .is_none(),
        "not yet"
    );
    let delivery = transport
        .pop(&queue, Duration::from_secs(5))
        .await
        .expect("pop")
        .expect("after the delay");
    assert!(
        started.elapsed() >= Duration::from_millis(1000),
        "{:?}",
        started.elapsed()
    );
    // The delivery still carries the plugin's x-delay header; a release with no delay must not
    // inherit it and wait again.
    transport
        .release(&delivery, Duration::ZERO)
        .await
        .expect("release");
    let at_once = transport
        .pop(&queue, Duration::from_millis(500))
        .await
        .expect("pop")
        .expect("an undelayed release arrives at once");
    transport
        .release(&at_once, Duration::from_millis(1000))
        .await
        .expect("release");
    assert!(
        transport
            .pop(&queue, Duration::from_millis(300))
            .await
            .expect("pop")
            .is_none(),
        "the release is delayed too"
    );
    let released = transport
        .pop(&queue, Duration::from_secs(5))
        .await
        .expect("pop")
        .expect("after the release delay");
    transport.ack(&released).await.expect("ack");
    admin.delete(&[&queue]).await;
    let _ = admin
        .channel
        .exchange_delete(exchange.as_str().into(), ExchangeDeleteOptions::default())
        .await;
}

/// Standard base64 (RFC 4648, padded), enough to read a poison record back.
fn base64_decode(text: &str) -> Vec<u8> {
    let value = |c: u8| match c {
        b'A'..=b'Z' => c - b'A',
        b'a'..=b'z' => c - b'a' + 26,
        b'0'..=b'9' => c - b'0' + 52,
        b'+' => 62,
        b'/' => 63,
        other => panic!("not base64: {other}"),
    };
    let mut out = Vec::new();
    for chunk in text.trim_end_matches('=').as_bytes().chunks(4) {
        let mut acc = 0_u32;
        for (i, c) in chunk.iter().enumerate() {
            acc |= u32::from(value(*c)) << (18 - 6 * i);
        }
        out.extend_from_slice(&acc.to_be_bytes()[1..=chunk.len() - 1]);
    }
    out
}
