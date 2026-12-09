//! Live tests of the Redis transport against a real Redis named by `REDIS_URL` (no default:
//! without it the tests skip): the default layout, `App` round trips in both layouts, delays,
//! `retry_after` recovery, poison, concurrent consumers, a blocking pop that wakes, and a
//! connection that is killed and comes back.
//!
//! Without a broker every test skips and says so; with `BQ_REQUIRE_REDIS` set a missing broker
//! fails instead (the CI redis job sets it). Each test uses its own queue name and deletes only its
//! own keys, never `FLUSHDB`. They run on the real clock.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use babelqueue::{App, Backoff, HandlerError, Releaser, Transport, UnknownUrnStrategy};
use babelqueue_redis::{Layout, Options, RedisTransport, legacy_keys, zset_keys};
use redis::aio::MultiplexedConnection;
use serde_json::{Value, json};
use tokio::sync::RwLock;

/// The reconnect test kills connections of the server, so it runs alone: every other test holds the
/// read side while it runs.
static EXCLUSIVE: RwLock<()> = RwLock::const_new(());

/// The broker to test against. There is deliberately no default: a test that falls back to the
/// well-known local port would touch whatever Redis another project runs there.
fn redis_url() -> Option<String> {
    std::env::var("REDIS_URL").ok().filter(|u| !u.is_empty())
}

async fn admin() -> Option<MultiplexedConnection> {
    let Some(url) = redis_url() else {
        assert!(
            std::env::var("BQ_REQUIRE_REDIS").is_err(),
            "BQ_REQUIRE_REDIS is set and REDIS_URL is not"
        );
        eprintln!(
            "SKIPPED: REDIS_URL is not set (there is no default broker; set BQ_REQUIRE_REDIS to fail)"
        );
        return None;
    };
    let connect = async {
        let client = redis::Client::open(url.as_str())?;
        let mut conn = client.get_multiplexed_async_connection().await?;
        redis::cmd("PING").query_async::<String>(&mut conn).await?;
        Ok::<_, redis::RedisError>(conn)
    };
    match tokio::time::timeout(Duration::from_secs(3), connect).await {
        Ok(Ok(conn)) => Some(conn),
        other => {
            let why = match other {
                Ok(Err(e)) => e.to_string(),
                _ => "timed out".to_owned(),
            };
            assert!(
                std::env::var("BQ_REQUIRE_REDIS").is_err(),
                "BQ_REQUIRE_REDIS is set and there is no broker at {url}: {why}"
            );
            eprintln!("SKIPPED: no redis broker at {url}: {why} (set BQ_REQUIRE_REDIS to fail)");
            None
        }
    }
}

/// Binds the admin connection and the shared guard, or returns when there is no broker.
macro_rules! live {
    ($admin:ident, $guard:ident) => {
        let $guard = EXCLUSIVE.read().await;
        let Some(mut $admin) = admin().await else {
            return;
        };
        let _ = &mut $admin;
    };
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

/// Every key a queue can use in either layout, with its dead-letter queue.
fn all_keys(queue: &str) -> Vec<String> {
    let mut keys = Vec::new();
    for q in [queue.to_owned(), format!("{queue}.dlq")] {
        let l = legacy_keys(&q);
        let z = zset_keys("queues:", &q);
        keys.extend([
            l.ready,
            l.processing,
            l.deadlines,
            z.ready,
            z.delayed,
            z.reserved,
            z.notify,
        ]);
    }
    keys
}

async fn del(conn: &mut MultiplexedConnection, queue: &str) {
    redis::cmd("DEL")
        .arg(all_keys(queue))
        .query_async::<()>(conn)
        .await
        .expect("DEL");
}

async fn llen(conn: &mut MultiplexedConnection, key: &str) -> i64 {
    redis::cmd("LLEN")
        .arg(key)
        .query_async(conn)
        .await
        .expect("LLEN")
}

async fn zcard(conn: &mut MultiplexedConnection, key: &str) -> i64 {
    redis::cmd("ZCARD")
        .arg(key)
        .query_async(conn)
        .await
        .expect("ZCARD")
}

async fn lpop(conn: &mut MultiplexedConnection, key: &str) -> Option<Vec<u8>> {
    redis::cmd("LPOP")
        .arg(key)
        .query_async(conn)
        .await
        .expect("LPOP")
}

async fn transport(layout: Layout, options: Options) -> RedisTransport {
    RedisTransport::connect_with(
        &redis_url().expect("admin() connected"),
        options.layout(layout),
    )
    .await
    .expect("connect")
}

fn envelope(urn: &str, queue: &str) -> Vec<u8> {
    let env = babelqueue::make(
        urn,
        &json!({"n": 1}),
        babelqueue::MakeOptions::new().queue(queue),
    )
    .expect("make");
    env.encode().expect("encode")
}

const LAYOUTS: [(&str, Layout); 2] = [("zset", Layout::Zset), ("legacy", Layout::Legacy)];

/// The dead-letter queue's first record, parsed.
async fn dead_letter_record(
    conn: &mut MultiplexedConnection,
    layout: Layout,
    queue: &str,
) -> Value {
    let key = match layout {
        Layout::Legacy => format!("{queue}.dlq"),
        _ => zset_keys("queues:", &format!("{queue}.dlq")).ready,
    };
    let raw = lpop(conn, &key).await.expect("a dead-letter record");
    serde_json::from_slice(&raw).expect("the record is JSON")
}

// ---------------------------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn the_default_layout_is_zset() {
    live!(admin, _guard);
    let queue = unique("default");
    del(&mut admin, &queue).await;
    // Neither `Options` nor `connect` names a layout.
    let transport = RedisTransport::connect(&redis_url().expect("admin() connected"))
        .await
        .expect("connect");
    transport.publish(&queue, b"{}").await.expect("publish");

    let zset = zset_keys("queues:", &queue);
    assert_eq!(
        llen(&mut admin, &zset.ready).await,
        1,
        "the message is on queues:<name>"
    );
    assert_eq!(
        llen(&mut admin, &zset.notify).await,
        1,
        "and signals the notify list"
    );
    assert_eq!(
        llen(&mut admin, &queue).await,
        0,
        "the legacy list stays empty"
    );
    del(&mut admin, &queue).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn publish_stores_the_bytes_untouched_and_pop_returns_them() {
    live!(admin, _guard);
    for (name, layout) in LAYOUTS {
        let queue = unique(name);
        let transport = transport(layout, Options::new()).await;
        let body = envelope("urn:babel:t:bytes", &queue);
        transport.publish(&queue, &body).await.expect("publish");
        let delivery = transport
            .pop(&queue, Duration::from_secs(1))
            .await
            .expect("pop")
            .expect("a delivery");
        assert_eq!(delivery.body, body, "{name}");
        assert!(!delivery.poison, "{name}");
        transport.ack(&delivery).await.expect("ack");
        assert!(
            transport
                .pop(&queue, Duration::ZERO)
                .await
                .expect("pop")
                .is_none(),
            "{name}: acked messages do not come back"
        );
        del(&mut admin, &queue).await;
    }
}

/// A retry under the cap goes back through the transport's release with the app's backoff delay: on
/// the zset layout the message waits in `:delayed` instead of being ready again at once.
#[tokio::test(flavor = "multi_thread")]
async fn a_retry_under_the_cap_waits_out_the_backoff_on_the_zset_layout() {
    live!(admin, _guard);
    let queue = unique("backoff");
    del(&mut admin, &queue).await;
    let mut app = App::new(transport(Layout::Zset, Options::new()).await)
        .queue(queue.clone())
        .max_attempts(3)
        .backoff(Backoff::new(Duration::from_secs(30)))
        .poll_timeout(Duration::from_millis(200))
        .with_releaser();
    app.handle("urn:babel:t:fail", |_env, _delivery| async {
        Err(HandlerError::msg("transient"))
    });
    app.publish("urn:babel:t:fail", &json!({"n": 1}))
        .await
        .expect("publish");
    assert_eq!(app.drain(&queue, 1).await.expect("drain"), 1);
    let z = zset_keys("queues:", &queue);
    assert_eq!(zcard(&mut admin, &z.delayed).await, 1, "waits in :delayed");
    assert_eq!(
        llen(&mut admin, &z.ready).await,
        0,
        "not ready again at once"
    );
    assert_eq!(zcard(&mut admin, &z.reserved).await, 0);
    del(&mut admin, &queue).await;
}

/// The legacy layout has no delayed set: a retry under the cap with a backoff stays in `:processing`
/// under a deadline of now + backoff and the sweep returns it, with `attempts + 1`, only after that.
#[tokio::test(flavor = "multi_thread")]
async fn a_retry_under_the_cap_waits_out_the_backoff_on_the_legacy_layout() {
    live!(admin, _guard);
    let queue = unique("legacy-backoff");
    del(&mut admin, &queue).await;
    let offset = Arc::new(AtomicU64::new(0));
    let skew = Arc::clone(&offset);
    let start = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_secs_f64();
    let options = Options::new().clock(move || start + skew.load(Ordering::SeqCst) as f64);
    let mut app = App::new(transport(Layout::Legacy, options).await)
        .queue(queue.clone())
        .max_attempts(3)
        .backoff(Backoff::new(Duration::from_secs(30)))
        .poll_timeout(Duration::from_millis(200))
        .with_releaser();
    app.handle("urn:babel:t:fail", |_env, _delivery| async {
        Err(HandlerError::msg("transient"))
    });
    app.publish("urn:babel:t:fail", &json!({"n": 1}))
        .await
        .expect("publish");
    assert_eq!(app.drain(&queue, 1).await.expect("drain"), 1);
    let keys = legacy_keys(&queue);
    assert_eq!(llen(&mut admin, &keys.ready).await, 0, "not ready at once");
    assert_eq!(llen(&mut admin, &keys.processing).await, 1, "held back");
    assert_eq!(zcard(&mut admin, &keys.deadlines).await, 1);
    let early = app
        .transport()
        .pop(&queue, Duration::ZERO)
        .await
        .expect("pop");
    assert!(early.is_none(), "not redelivered before the backoff");

    offset.store(31, Ordering::SeqCst);
    let back = app
        .transport()
        .pop(&queue, Duration::ZERO)
        .await
        .expect("pop")
        .expect("redelivered after the backoff");
    let body: Value = serde_json::from_slice(&back.body).expect("json");
    assert_eq!(body["attempts"], 1, "the retry counted once");
    del(&mut admin, &queue).await;
}

/// Legacy retry without a backoff: the reservation is re-armed for the `retry_after` lease (a
/// transient failure must not burn the attempts within milliseconds); an explicit `release` with a
/// zero delay still returns the message at once, counted.
#[tokio::test(flavor = "multi_thread")]
async fn a_legacy_retry_without_a_backoff_waits_out_retry_after_but_an_explicit_release_does_not() {
    live!(admin, _guard);
    let queue = unique("legacy-lease");
    del(&mut admin, &queue).await;
    let offset = Arc::new(AtomicU64::new(0));
    let skew = Arc::clone(&offset);
    let start = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_secs_f64();
    let options = Options::new()
        .retry_after(Duration::from_secs(90))
        .clock(move || start + skew.load(Ordering::SeqCst) as f64);
    let mut app = App::new(transport(Layout::Legacy, options).await)
        .queue(queue.clone())
        .max_attempts(3)
        .poll_timeout(Duration::from_millis(200))
        .with_releaser();
    app.handle("urn:babel:t:fail", |_env, _delivery| async {
        Err(HandlerError::msg("transient"))
    });
    app.publish("urn:babel:t:fail", &json!({"n": 1}))
        .await
        .expect("publish");
    assert_eq!(app.drain(&queue, 1).await.expect("drain"), 1);
    let keys = legacy_keys(&queue);
    assert_eq!(llen(&mut admin, &keys.ready).await, 0);
    assert_eq!(llen(&mut admin, &keys.processing).await, 1, "re-armed");
    offset.store(60, Ordering::SeqCst);
    let early = app.transport().pop(&queue, Duration::ZERO).await;
    assert!(early.expect("pop").is_none(), "still inside the lease");
    offset.store(91, Ordering::SeqCst);
    let back = app
        .transport()
        .pop(&queue, Duration::ZERO)
        .await
        .expect("pop")
        .expect("redelivered once the lease has passed");
    let body: Value = serde_json::from_slice(&back.body).expect("json");
    assert_eq!(body["attempts"], 1, "counted once");

    // An explicit release with a zero delay is immediate, whatever `retry_after` says.
    app.transport()
        .release(&back, Duration::ZERO)
        .await
        .expect("release");
    assert_eq!(llen(&mut admin, &keys.ready).await, 1);
    assert_eq!(llen(&mut admin, &keys.processing).await, 0);
    del(&mut admin, &queue).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_app_retries_a_failing_handler_then_dead_letters_it() {
    live!(admin, _guard);
    for (name, layout) in LAYOUTS {
        let queue = unique(name);
        del(&mut admin, &queue).await;
        // A legacy retry without a backoff waits out the `retry_after` lease (tested below); with
        // the lease disabled it returns to the ready list at once, counted, which is what this
        // end-to-end retry-then-dead-letter walk needs.
        let options = match layout {
            Layout::Legacy => Options::new().without_retry_after(),
            _ => Options::new(),
        };
        let mut app = App::new(transport(layout, options).await)
            .queue(queue.clone())
            .max_attempts(2)
            .dead_letter(true)
            .poll_timeout(Duration::from_millis(200))
            .with_releaser()
            .with_dead_letter_settler();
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
        assert_eq!(handled.load(Ordering::SeqCst), 1, "{name}");
        assert_eq!(
            failed.load(Ordering::SeqCst),
            2,
            "{name}: two attempts, then the DLQ"
        );
        assert_eq!(processed, 3, "{name}: ok, fail, and the fail retry");

        let record = dead_letter_record(&mut admin, layout, &queue).await;
        assert_eq!(record["job"], "urn:babel:t:fail", "{name}");
        assert_eq!(
            record["dead_letter"]["original_queue"],
            queue.as_str(),
            "{name}"
        );
        assert_eq!(record["dead_letter"]["reason"], "failed", "{name}");
        // Nothing is left reserved, processing, delayed or ready.
        let z = zset_keys("queues:", &queue);
        let l = legacy_keys(&queue);
        assert_eq!(zcard(&mut admin, &z.reserved).await, 0, "{name}");
        assert_eq!(zcard(&mut admin, &z.delayed).await, 0, "{name}");
        assert_eq!(zcard(&mut admin, &l.deadlines).await, 0, "{name}");
        assert_eq!(llen(&mut admin, &l.processing).await, 0, "{name}");
        assert_eq!(
            llen(&mut admin, &z.ready).await + llen(&mut admin, &l.ready).await,
            0,
            "{name}"
        );
        del(&mut admin, &queue).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_delayed_publish_arrives_between_one_and_three_and_a_half_seconds() {
    live!(admin, _guard);
    let queue = unique("delay");
    del(&mut admin, &queue).await;
    let transport = transport(Layout::Zset, Options::new()).await;
    let body = envelope("urn:babel:t:delayed", &queue);
    transport
        .publish_delayed(&queue, &body, Duration::from_secs(2))
        .await
        .expect("publish_delayed");
    let zset = zset_keys("queues:", &queue);
    assert_eq!(zcard(&mut admin, &zset.delayed).await, 1);
    assert_eq!(
        llen(&mut admin, &zset.notify).await,
        0,
        "a delayed publish does not notify"
    );

    let started = Instant::now();
    assert!(
        transport
            .pop(&queue, Duration::ZERO)
            .await
            .expect("pop")
            .is_none()
    );
    let delivery = loop {
        if let Some(d) = transport
            .pop(&queue, Duration::from_secs(1))
            .await
            .expect("pop")
        {
            break d;
        }
        assert!(started.elapsed() < Duration::from_secs(6), "never arrived");
    };
    let waited = started.elapsed();
    assert_eq!(delivery.body, body);
    assert!(
        waited >= Duration::from_secs(1) && waited <= Duration::from_millis(3500),
        "arrived after {waited:?}, expected 1.0 to 3.5 s"
    );
    transport.ack(&delivery).await.expect("ack");
    del(&mut admin, &queue).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn delayed_publish_needs_the_zset_layout() {
    live!(admin, _guard);
    let transport = transport(Layout::Legacy, Options::new()).await;
    let err = transport
        .publish_delayed("q", b"{}", Duration::from_secs(1))
        .await
        .expect_err("legacy has no delayed set");
    assert!(err.to_string().contains("zset layout"), "{err}");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unacked_reservation_comes_back_after_retry_after() {
    live!(admin, _guard);
    for (name, layout) in LAYOUTS {
        let queue = unique(name);
        del(&mut admin, &queue).await;
        let transport = transport(layout, Options::new().retry_after(Duration::from_secs(1))).await;
        let body = envelope("urn:babel:t:recover", &queue);
        transport.publish(&queue, &body).await.expect("publish");
        let first = transport
            .pop(&queue, Duration::from_secs(1))
            .await
            .expect("pop")
            .expect("first");
        assert!(
            transport
                .pop(&queue, Duration::ZERO)
                .await
                .expect("pop")
                .is_none()
        );

        tokio::time::sleep(Duration::from_millis(2200)).await;
        let second = transport
            .pop(&queue, Duration::from_secs(1))
            .await
            .expect("pop")
            .expect("recovered");
        match layout {
            // The recovered zset member carries attempts + 1: a recovery counts as an attempt.
            Layout::Zset => {
                assert_eq!(first.delivery_count, 1);
                assert_eq!(second.delivery_count, 2, "{name}");
            }
            // The legacy sweep moves the body byte for byte and does not touch attempts.
            _ => assert_eq!(second.body, body, "{name}"),
        }
        transport.ack(&second).await.expect("ack");
        // The first reservation is stale now: acking it must not remove anything of the second's.
        transport
            .ack(&first)
            .await
            .expect("stale ack is not an error");
        del(&mut admin, &queue).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn invalid_utf8_is_dead_lettered_as_base64_poison_and_never_handled() {
    live!(admin, _guard);
    for (name, layout) in LAYOUTS {
        let queue = unique(name);
        del(&mut admin, &queue).await;
        let bad: &[u8] = b"{\"job\":\"urn:babel:t:ok\",\"data\":{\"s\":\"\xff\xfe\"}}";
        let key = match layout {
            Layout::Legacy => queue.clone(),
            _ => zset_keys("queues:", &queue).ready,
        };
        redis::cmd("RPUSH")
            .arg(&key)
            .arg(bad)
            .query_async::<()>(&mut admin)
            .await
            .expect("RPUSH");
        if layout == Layout::Zset {
            let notify = zset_keys("queues:", &queue).notify;
            redis::cmd("RPUSH")
                .arg(notify)
                .arg(1)
                .query_async::<()>(&mut admin)
                .await
                .expect("RPUSH");
        }

        let mut app = App::new(transport(layout, Options::new()).await)
            .queue(queue.clone())
            .dead_letter(true)
            .poll_timeout(Duration::from_millis(200))
            .with_dead_letter_settler();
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
            "{name}: poison never reaches a handler"
        );

        let record = dead_letter_record(&mut admin, layout, &queue).await;
        assert_eq!(record["raw_encoding"], "base64", "{name}");
        assert_eq!(
            base64_decode(record["raw"].as_str().expect("raw")),
            bad,
            "{name}"
        );
        assert_eq!(record["dead_letter"]["reason"], "poison", "{name}");
        let z = zset_keys("queues:", &queue);
        let l = legacy_keys(&queue);
        assert_eq!(
            zcard(&mut admin, &z.reserved).await,
            0,
            "{name}: the reservation is removed"
        );
        assert_eq!(llen(&mut admin, &l.processing).await, 0, "{name}");
        del(&mut admin, &queue).await;
    }
}

/// Bodies whose `meta.schema_version` is not `1`: explicit, missing, `null`, and no `meta` at all.
const UNSUPPORTED_VERSION_BODIES: [(&str, &str); 4] = [
    (
        "v2",
        r#"{"job":"urn:babel:t:ok","trace_id":"trace-v2","data":{"a":1},"meta":{"id":"v2-1","queue":"q","lang":"php","schema_version":2,"created_at":1796400000000},"attempts":0}"#,
    ),
    (
        "no-version",
        r#"{"job":"urn:babel:t:ok","trace_id":"trace-v2","data":{"a":1},"meta":{"id":"v2-1","queue":"q","lang":"php","created_at":1796400000000},"attempts":0}"#,
    ),
    (
        "null-version",
        r#"{"job":"urn:babel:t:ok","trace_id":"trace-v2","data":{"a":1},"meta":{"id":"v2-1","queue":"q","lang":"php","schema_version":null,"created_at":1796400000000},"attempts":0}"#,
    ),
    (
        "no-meta",
        r#"{"job":"urn:babel:t:ok","trace_id":"trace-v2","data":{"a":1},"attempts":0}"#,
    ),
];

#[tokio::test(flavor = "multi_thread")]
async fn an_unsupported_schema_version_is_dead_lettered_in_every_configuration_and_never_handled() {
    live!(admin, _guard);
    for (name, layout) in LAYOUTS {
        for (kind, body) in UNSUPPORTED_VERSION_BODIES {
            // Redis poison is unconditional (error-handling section 7): neither the DLQ switch nor
            // the unknown-URN strategy matters.
            for (dead_letter, strategy) in [
                (true, UnknownUrnStrategy::Fail),
                (false, UnknownUrnStrategy::Fail),
                (true, UnknownUrnStrategy::Delete),
                (false, UnknownUrnStrategy::Delete),
            ] {
                let queue = unique(name);
                del(&mut admin, &queue).await;
                let key = match layout {
                    Layout::Legacy => queue.clone(),
                    _ => zset_keys("queues:", &queue).ready,
                };
                redis::cmd("RPUSH")
                    .arg(&key)
                    .arg(body.as_bytes())
                    .query_async::<()>(&mut admin)
                    .await
                    .expect("RPUSH");
                if layout == Layout::Zset {
                    let notify = zset_keys("queues:", &queue).notify;
                    redis::cmd("RPUSH")
                        .arg(notify)
                        .arg(1)
                        .query_async::<()>(&mut admin)
                        .await
                        .expect("RPUSH");
                }

                let mut app = App::new(transport(layout, Options::new()).await)
                    .queue(queue.clone())
                    .dead_letter(dead_letter)
                    .unknown_urn_strategy(strategy)
                    .poll_timeout(Duration::from_millis(200))
                    .with_dead_letter_settler();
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
                let tag = format!("{name} {kind} dead_letter={dead_letter} {strategy:?}");
                assert_eq!(handled.load(Ordering::SeqCst), 0, "{tag}: no handler call");

                let record = dead_letter_record(&mut admin, layout, &queue).await;
                assert_eq!(record["job"], "urn:babel:t:ok", "{tag}");
                assert_eq!(record["data"], json!({"a": 1}), "{tag}: bytes untouched");
                assert_eq!(record["dead_letter"]["reason"], "poison", "{tag}");
                let z = zset_keys("queues:", &queue);
                let l = legacy_keys(&queue);
                assert_eq!(zcard(&mut admin, &z.reserved).await, 0, "{tag}");
                assert_eq!(llen(&mut admin, &l.processing).await, 0, "{tag}");
                del(&mut admin, &queue).await;
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_consumers_see_every_message_exactly_once() {
    live!(admin, _guard);
    for (name, layout) in LAYOUTS {
        let queue = unique(name);
        del(&mut admin, &queue).await;
        let producer = transport(layout, Options::new()).await;
        let total = 60;
        for i in 0..total {
            let body = format!(
                r#"{{"job":"urn:babel:t:n","trace_id":"t","data":{{"i":{i}}},"meta":{{"id":"{i}","queue":"{queue}","lang":"rust","schema_version":1,"created_at":1}},"attempts":0}}"#
            );
            producer
                .publish(&queue, body.as_bytes())
                .await
                .expect("publish");
        }
        let mut tasks = Vec::new();
        for _ in 0..4 {
            let consumer = transport(layout, Options::new()).await;
            let queue = queue.clone();
            tasks.push(tokio::spawn(async move {
                let mut seen = Vec::new();
                while let Some(d) = consumer
                    .pop(&queue, Duration::from_millis(300))
                    .await
                    .expect("pop")
                {
                    consumer.ack(&d).await.expect("ack");
                    seen.push(String::from_utf8(d.body).expect("utf8"));
                }
                seen
            }));
        }
        let mut all = Vec::new();
        for task in tasks {
            all.extend(task.await.expect("task"));
        }
        let unique_bodies: BTreeSet<&String> = all.iter().collect();
        assert_eq!(all.len(), total, "{name}: every message delivered");
        assert_eq!(unique_bodies.len(), total, "{name}: none twice");
        del(&mut admin, &queue).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_blocking_pop_wakes_on_the_notify_token_not_the_slice() {
    live!(admin, _guard);
    let queue = unique("wake");
    del(&mut admin, &queue).await;
    let consumer = transport(Layout::Zset, Options::new()).await;
    let producer = transport(Layout::Zset, Options::new()).await;
    let started = Instant::now();
    let waiting = {
        let queue = queue.clone();
        tokio::spawn(async move { consumer.pop(&queue, Duration::from_secs(5)).await })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    producer
        .publish(&queue, &envelope("urn:babel:t:wake", &queue))
        .await
        .expect("publish");
    let delivery = waiting
        .await
        .expect("task")
        .expect("pop")
        .expect("delivery");
    let waited = started.elapsed();
    assert!(
        waited < Duration::from_millis(900),
        "the BLPOP on :notify should wake at once, it took {waited:?}"
    );
    drop(delivery);
    del(&mut admin, &queue).await;
}

/// Regression: the blocking waits of one transport used to share a single connection, so N
/// concurrent `pop`s queued behind one another (each `BLPOP` held it for a second), woke late, and
/// past six of them hit the response timeout. Every wait now has a connection of its own.
#[tokio::test(flavor = "multi_thread")]
async fn concurrent_pops_on_one_transport_do_not_queue_behind_each_other() {
    live!(admin, _guard);
    let shared = transport(Layout::Zset, Options::new()).await;
    let queues: Vec<String> = (0..10).map(|i| unique(&format!("shared{i}"))).collect();
    for q in &queues {
        del(&mut admin, q).await;
    }
    let started = Instant::now();
    // Ten waiters on ten empty queues, all on clones of one transport, each asking for far longer
    // than the old six-second response timeout of the shared connection.
    let waiters: Vec<_> = queues
        .iter()
        .map(|q| {
            let t = shared.clone();
            let q = q.clone();
            tokio::spawn(async move { t.pop(&q, Duration::from_secs(12)).await })
        })
        .collect();
    tokio::time::sleep(Duration::from_millis(400)).await;
    // A message for the last waiter: with a shared connection its BLPOP sat behind nine others.
    let last = queues.len() - 1;
    shared
        .publish(
            &queues[last],
            &envelope("urn:babel:t:shared", &queues[last]),
        )
        .await
        .expect("publish");
    let mut waiters = waiters;
    let winner = waiters.pop().expect("a waiter");
    let delivery = winner.await.expect("task").expect("pop").expect("delivery");
    let waited = started.elapsed();
    assert!(
        waited < Duration::from_millis(1200),
        "the last of ten concurrent waiters woke after {waited:?}; it queued behind the others"
    );
    drop(delivery);
    // The other waiters are still waiting, healthy; stop them.
    for w in &waiters {
        assert!(
            !w.is_finished(),
            "a waiter ended early (a timeout or an error)"
        );
        w.abort();
    }
    for q in &queues {
        del(&mut admin, q).await;
    }
}

/// Regression: with the default one-second `poll_timeout` the wait used to be a plain sleep, so
/// `BLPOP` never ran and a message that arrived while a consumer idled waited out the slice.
#[tokio::test(flavor = "multi_thread")]
async fn a_one_second_pop_still_wakes_on_the_notify_token() {
    live!(admin, _guard);
    let queue = unique("short");
    del(&mut admin, &queue).await;
    let consumer = transport(Layout::Zset, Options::new()).await;
    let producer = transport(Layout::Zset, Options::new()).await;
    let started = Instant::now();
    let waiting = {
        let queue = queue.clone();
        tokio::spawn(async move { consumer.pop(&queue, Duration::from_secs(1)).await })
    };
    tokio::time::sleep(Duration::from_millis(250)).await;
    producer
        .publish(&queue, &envelope("urn:babel:t:short", &queue))
        .await
        .expect("publish");
    let delivery = waiting
        .await
        .expect("task")
        .expect("pop")
        .expect("delivery");
    let waited = started.elapsed();
    assert!(
        waited < Duration::from_millis(700),
        "woke after {waited:?}; the wait was a sleep, not a BLPOP"
    );
    drop(delivery);
    del(&mut admin, &queue).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_killed_connection_is_replaced_and_the_queue_keeps_working() {
    let _exclusive = EXCLUSIVE.write().await;
    let Some(mut admin) = admin().await else {
        return;
    };
    for (name, layout) in LAYOUTS {
        let queue = unique(name);
        del(&mut admin, &queue).await;
        let before = client_ids(&mut admin).await;
        let transport = transport(layout, Options::new()).await;
        transport
            .publish(&queue, b"{}")
            .await
            .expect("publish before the kill");
        let mine: Vec<u64> = client_ids(&mut admin)
            .await
            .into_iter()
            .filter(|id| !before.contains(id))
            .collect();
        assert!(
            !mine.is_empty(),
            "{name}: the transport has a connection to kill"
        );
        for id in &mine {
            redis::cmd("CLIENT")
                .arg("KILL")
                .arg("ID")
                .arg(id)
                .query_async::<i64>(&mut admin)
                .await
                .expect("CLIENT KILL");
        }

        // The operation that meets the outage may fail; the next ones reconnect.
        let mut published = false;
        for _ in 0..20 {
            if transport.publish(&queue, b"{\"after\":1}").await.is_ok() {
                published = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        assert!(
            published,
            "{name}: publish never recovered after the connection was killed"
        );
        let mut delivered = None;
        for _ in 0..20 {
            match transport.pop(&queue, Duration::from_millis(200)).await {
                Ok(Some(d)) => {
                    delivered = Some(d);
                    break;
                }
                Ok(None) | Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
            }
        }
        let delivery = delivered.unwrap_or_else(|| panic!("{name}: pop never recovered"));
        let now = client_ids(&mut admin).await;
        assert!(
            mine.iter().all(|id| !now.contains(id)),
            "{name}: the killed connections are gone"
        );
        assert!(
            now.iter()
                .any(|id| !before.contains(id) && !mine.contains(id)),
            "{name}: the manager opened a new connection"
        );
        transport.ack(&delivery).await.expect("ack after reconnect");
        del(&mut admin, &queue).await;
    }
}

async fn client_ids(admin: &mut MultiplexedConnection) -> BTreeSet<u64> {
    let list: String = redis::cmd("CLIENT")
        .arg("LIST")
        .query_async(admin)
        .await
        .expect("CLIENT LIST");
    list.lines()
        .filter_map(|line| {
            line.split_whitespace()
                .find_map(|f| f.strip_prefix("id=")?.parse().ok())
        })
        .collect()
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
