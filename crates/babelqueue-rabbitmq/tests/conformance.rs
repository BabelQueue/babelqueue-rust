//! The RabbitMQ conformance runner (GR-5): the `rabbitmq` section of the vendored suite under
//! `testdata/conformance/`, run against this crate.
//!
//! The section pins the AMQP 0-9-1 property projection of broker-bindings section 2.2 and 2.3 on
//! the byte-identical envelope `fixtures/order-created.json`. It runs twice: offline, on the
//! properties the transport builds for a publish, and live, on the message a broker really
//! delivers after a publish through the transport (properties and header types as the broker
//! carries them). The live half needs the broker named by `RABBITMQ_URL`; there is no default, so a
//! run without it never reaches for a broker that happens to listen on the well-known port. When `BQ_REQUIRE_RABBITMQ` is set a missing broker
//! FAILS; when it is unset the live half skips and says so.
//!
//! `results_json` runs the section and, when `BQ_CONFORMANCE_RESULTS` names a path, merges the case
//! into that `results.json` (the core runner and the Redis runner write their sections the same
//! way). Asking for the file needs a broker, as `BQ_REQUIRE_RABBITMQ` does: a results file without
//! the live half would be incomplete. The results carry the workspace version (the core's), not
//! this crate's own: the parts of one workspace run must agree on it.

use std::collections::{BTreeSet, HashMap};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use babelqueue::results::{CaseResult, Results, manifest_case_ids};
use babelqueue::{Transport, TransportError};
use babelqueue_rabbitmq::{__properties, Options, RabbitMqTransport};
use lapin::options::{BasicAckOptions, BasicGetOptions, QueueDeleteOptions};
use lapin::types::AMQPValue;
use lapin::{BasicProperties, Channel, Connection, ConnectionProperties};
use serde_json::Value;

const SECTION: &str = "rabbitmq";
const CASE: &str = "property_projection";

fn suite_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../testdata/conformance")
}

fn manifest() -> Value {
    let raw = fs::read(suite_dir().join("manifest.json")).expect("read manifest.json");
    serde_json::from_slice(&raw).expect("parse manifest.json")
}

/// The broker to test against. There is deliberately no default: a test that falls back to the
/// well-known local port would touch whatever broker another project runs there.
fn rabbitmq_url() -> Option<String> {
    std::env::var("RABBITMQ_URL").ok().filter(|u| !u.is_empty())
}

fn require_rabbitmq() -> bool {
    std::env::var("BQ_REQUIRE_RABBITMQ").is_ok_and(|v| !v.is_empty())
}

/// The `version` of `[workspace.package]`: the version the workspace's results carry.
fn workspace_version() -> String {
    let manifest =
        fs::read_to_string(PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../Cargo.toml"))
            .expect("read the workspace Cargo.toml");
    let mut in_package = false;
    for line in manifest.lines() {
        let line = line.trim();
        if line.starts_with('[') {
            in_package = line == "[workspace.package]";
        } else if in_package
            && let Some(rest) = line.strip_prefix("version")
            && let Some(v) = rest.trim_start().strip_prefix('=')
        {
            return v.trim().trim_matches('"').to_owned();
        }
    }
    panic!("no version in [workspace.package]");
}

fn unique(prefix: &str) -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    format!("{prefix}{nanos}-{}-{n}", std::process::id())
}

/// An admin channel on the broker, or the reason there is none.
async fn admin() -> Result<(Connection, Channel), String> {
    let Some(url) = rabbitmq_url() else {
        return Err("RABBITMQ_URL is not set (there is no default broker)".to_owned());
    };
    let connect = async {
        let connection = Connection::connect(&url, ConnectionProperties::default()).await?;
        let channel = connection.create_channel().await?;
        Ok::<_, lapin::Error>((connection, channel))
    };
    match tokio::time::timeout(Duration::from_secs(5), connect).await {
        Ok(Ok(admin)) => Ok(admin),
        // The URL holds credentials: only the error is reported.
        Ok(Err(e)) => Err(format!("no rabbitmq broker at RABBITMQ_URL: {e}")),
        Err(_) => Err("no rabbitmq broker at RABBITMQ_URL: timed out".to_owned()),
    }
}

/// What the section pins, read from the manifest.
struct Projection {
    envelope: Vec<u8>,
    properties: HashMap<String, String>,
    schema_version: i64,
    source_lang: String,
    attempts: i64,
}

fn projection() -> Projection {
    let manifest = manifest();
    let proj = &manifest[SECTION]["property_projection"];
    let file = proj["envelope_file"].as_str().expect("envelope_file");
    let properties = proj["properties"]
        .as_object()
        .expect("properties")
        .iter()
        .map(|(k, v)| (k.clone(), v.as_str().expect("property value").to_owned()))
        .collect();
    Projection {
        envelope: fs::read(suite_dir().join(file)).expect("envelope fixture"),
        properties,
        schema_version: proj["headers"]["x-schema-version"]
            .as_i64()
            .expect("x-schema-version"),
        source_lang: proj["headers"]["x-source-lang"]
            .as_str()
            .expect("x-source-lang")
            .to_owned(),
        attempts: proj["headers"]["x-attempts"].as_i64().expect("x-attempts"),
    }
}

fn integer(value: &AMQPValue) -> Option<i64> {
    match value {
        AMQPValue::ShortShortInt(v) => Some(i64::from(*v)),
        AMQPValue::ShortShortUInt(v) => Some(i64::from(*v)),
        AMQPValue::ShortInt(v) => Some(i64::from(*v)),
        AMQPValue::ShortUInt(v) => Some(i64::from(*v)),
        AMQPValue::LongInt(v) => Some(i64::from(*v)),
        AMQPValue::LongUInt(v) => Some(i64::from(*v)),
        AMQPValue::LongLongInt(v) => Some(*v),
        _ => None,
    }
}

/// Checks `props` against the section: the five properties, and the three headers NATIVE-typed
/// (AMQP field tables carry integers as integers, not strings).
fn check_projection(who: &str, props: &BasicProperties, want: &Projection) -> Vec<String> {
    let mut violations = Vec::new();
    let got = [
        ("type", props.kind().as_ref().map(|s| s.as_str().to_owned())),
        (
            "correlation_id",
            props
                .correlation_id()
                .as_ref()
                .map(|s| s.as_str().to_owned()),
        ),
        (
            "message_id",
            props.message_id().as_ref().map(|s| s.as_str().to_owned()),
        ),
        (
            "app_id",
            props.app_id().as_ref().map(|s| s.as_str().to_owned()),
        ),
        (
            "content_type",
            props.content_type().as_ref().map(|s| s.as_str().to_owned()),
        ),
    ];
    for (name, value) in got {
        if value.as_deref() != want.properties.get(name).map(String::as_str) {
            violations.push(format!(
                "{who}: {name} = {value:?}, want {:?}",
                want.properties.get(name)
            ));
        }
    }
    let table = props.headers().as_ref().map(|t| t.inner());
    let header = |key: &str| table.and_then(|t| t.get(key));
    for (key, expected) in [
        ("x-schema-version", want.schema_version),
        ("x-attempts", want.attempts),
    ] {
        match header(key).and_then(integer) {
            Some(n) if n == expected => {}
            other => violations.push(format!(
                "{who}: header {key} = {:?} (as integer {other:?}), want the number {expected}",
                header(key)
            )),
        }
    }
    match header("x-source-lang") {
        Some(AMQPValue::LongString(s)) if s.as_bytes() == want.source_lang.as_bytes() => {}
        other => violations.push(format!(
            "{who}: header x-source-lang = {other:?}, want {:?}",
            want.source_lang
        )),
    }
    violations
}

/// Offline half: the properties the transport builds for the fixture.
fn eval_offline(want: &Projection) -> Vec<String> {
    check_projection(
        "offline",
        &__properties(&want.envelope, &HashMap::new()),
        want,
    )
}

/// Live half: publish the fixture through the transport and read what the broker delivers.
async fn eval_live(admin: &Channel, want: &Projection) -> Vec<String> {
    let queue = unique("bqconf-projection-");
    let transport =
        RabbitMqTransport::with_options(rabbitmq_url().expect("admin() connected"), Options::new());
    let mut violations = Vec::new();
    let outcome: Result<(), TransportError> = transport.publish(&queue, &want.envelope).await;
    match outcome {
        Err(e) => violations.push(format!("live: publish: {e}")),
        Ok(()) => match admin
            .basic_get(queue.as_str().into(), BasicGetOptions { no_ack: false })
            .await
        {
            Ok(Some(message)) => {
                let delivery = message.delivery;
                if delivery.data != want.envelope {
                    violations.push(
                        "live: the delivered body differs from the published bytes".to_owned(),
                    );
                }
                if *delivery.properties.delivery_mode() != Some(2) {
                    violations.push(format!(
                        "live: delivery_mode = {:?}, want 2 (persistent)",
                        delivery.properties.delivery_mode()
                    ));
                }
                violations.extend(check_projection("live", &delivery.properties, want));
                let _ = delivery.acker.ack(BasicAckOptions::default()).await;
            }
            Ok(None) => {
                violations.push("live: the published message is not in the queue".to_owned())
            }
            Err(e) => violations.push(format!("live: basic.get: {e}")),
        },
    }
    let _ = admin
        .queue_delete(queue.as_str().into(), QueueDeleteOptions::default())
        .await;
    let _ = transport.close().await;
    violations
}

/// The admin channel, or `None` after saying the live half is skipped. With `BQ_REQUIRE_RABBITMQ`
/// a missing broker panics instead.
async fn admin_or_skip(what: &str) -> Option<(Connection, Channel)> {
    match admin().await {
        Ok(admin) => Some(admin),
        Err(why) => {
            assert!(
                !require_rabbitmq(),
                "BQ_REQUIRE_RABBITMQ is set and {what} needs a broker: {why}"
            );
            eprintln!("SKIPPED {what}: {why} (set BQ_REQUIRE_RABBITMQ to make this a failure)");
            None
        }
    }
}

#[test]
fn the_projection_holds_offline() {
    let violations = eval_offline(&projection());
    assert!(violations.is_empty(), "{}", violations.join("\n"));
}

/// The section's case id is the manifest's own, so the runner and the suite move together.
#[test]
fn the_section_has_exactly_the_case_this_runner_runs() {
    assert_eq!(
        manifest_case_ids(&manifest(), SECTION),
        vec![CASE.to_owned()]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn rabbitmq() {
    let want = projection();
    let mut violations = eval_offline(&want);
    if let Some((_connection, admin)) = admin_or_skip("rabbitmq (live projection)").await {
        violations.extend(eval_live(&admin, &want).await);
    }
    assert!(violations.is_empty(), "{}", violations.join("\n"));
}

/// Runs the section once, writes its result, and checks that the case run is the case the manifest
/// defines.
#[tokio::test(flavor = "multi_thread")]
async fn results_json() {
    let wants_file = std::env::var("BQ_CONFORMANCE_RESULTS").is_ok_and(|p| !p.is_empty());
    let (_connection, admin) = match admin().await {
        Ok(admin) => admin,
        Err(why) if wants_file || require_rabbitmq() => {
            panic!("results.json needs a broker for the live half: {why}")
        }
        Err(why) => {
            eprintln!(
                "SKIPPED results_json: {why} (set BQ_REQUIRE_RABBITMQ to make this a failure)"
            );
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
    // The workspace's results identify the core crate; the transport crates are bindings of it, so
    // the version is the workspace's, not this crate's own.
    let mut results = Results::new("babelqueue-rust/babelqueue", workspace_version(), version);
    results.bindings = vec!["amqp".to_owned()];

    let want = projection();
    let mut violations = eval_offline(&want);
    violations.extend(eval_live(&admin, &want).await);
    let outcomes = vec![(CASE.to_owned(), violations)];

    let mut problems = Vec::new();
    let ran: BTreeSet<&str> = outcomes.iter().map(|(id, _)| id.as_str()).collect();
    let ids = manifest_case_ids(&manifest, SECTION);
    let defined: BTreeSet<&str> = ids.iter().map(String::as_str).collect();
    if ran != defined || outcomes.len() != ids.len() {
        problems.push(format!(
            "section {SECTION:?}: ran {} cases, the manifest defines {} (missing {:?}, extra {:?})",
            outcomes.len(),
            ids.len(),
            defined.difference(&ran).collect::<Vec<_>>(),
            ran.difference(&defined).collect::<Vec<_>>()
        ));
    }
    for (id, violations) in outcomes {
        let result = if violations.is_empty() {
            CaseResult::pass()
        } else {
            problems.push(format!(
                "conformance fail: {SECTION}/{id}: {}",
                violations.join("; ")
            ));
            CaseResult::fail(violations.join("; "))
        };
        results.record(SECTION, &id, result);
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
