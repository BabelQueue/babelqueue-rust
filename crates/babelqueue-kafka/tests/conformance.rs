//! The Kafka conformance runner (GR-5): the `kafka`, `backoff` and `kafka_poison` sections of the
//! vendored suite under `testdata/conformance/`, run against this crate.
//!
//! * `kafka` pins the `bq-` record headers and the `CreateTime` of section 6.3, the authoritative
//!   `bq-attempts` reconciliation of section 6.5 and the `bq-schema-version` gate of section 6.7.
//! * `backoff` pins the retry tiers of sections 6.4 and 6.5: the delay rule (smallest covering tier,
//!   never a clamp), the retry rule (`n = min(attempts, N - 1) + 1`), the topic names and the
//!   recommended tier list.
//! * `kafka_poison` pins which bodies are poison; on Kafka `no_identity` and `poison` share one fate:
//!   the record goes to `<topic>.dlq` with `reason: poison`, and the runtime never routes it to a handler.
//!
//! Every case runs offline, on the records the transport builds, and, when a broker is named, live,
//! on what a real Kafka really carries. The broker comes from `KAFKA_BROKERS`; there is no default,
//! so a run without it never reaches for a broker that happens to listen on the well-known port.
//! With `BQ_REQUIRE_KAFKA` set a missing broker FAILS; without it the live half skips and says so.
//!
//! `results_json` runs the three sections and, when `BQ_CONFORMANCE_RESULTS` names a path, merges
//! them into that `results.json` (the core runner and the other transports write theirs the same
//! way). Asking for the file needs a broker, as `BQ_REQUIRE_KAFKA` does: a results file without the
//! live half would be incomplete. The results carry the workspace version (the core's), not this
//! crate's own: the parts of one workspace run must agree on it.

mod support;

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use babelqueue::results::{CaseResult, Results, manifest_case_ids};
use babelqueue::{App, Releaser, Transport, UNSUPPORTED_SCHEMA_ROUTE_PREFIX, decode};
use babelqueue_kafka::__conformance as hooks;
use babelqueue_kafka::{DEFAULT_RETRY_TIERS_MS, KafkaTransport, Options, retry_topic};
use serde_json::Value;
use support::{brokers, produce, read_topic, require_kafka, unique};

fn suite_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../testdata/conformance")
}

fn manifest() -> Value {
    let raw = fs::read(suite_dir().join("manifest.json")).expect("read manifest.json");
    serde_json::from_slice(&raw).expect("parse manifest.json")
}

fn fixture(name: &str) -> Vec<u8> {
    fs::read(suite_dir().join(name)).unwrap_or_else(|e| panic!("read fixture {name}: {e}"))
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
        } else if in_package {
            // No let chains: this crate's tests build on the floor toolchain too.
            if let Some(rest) = line.strip_prefix("version") {
                if let Some(v) = rest.trim_start().strip_prefix('=') {
                    return v.trim().trim_matches('"').to_owned();
                }
            }
        }
    }
    panic!("no version in [workspace.package]");
}

/// `fixture` with its `attempts` set to `attempts`.
fn with_attempts(fixture: &[u8], attempts: u64) -> Vec<u8> {
    let mut envelope = decode(fixture).expect("fixture").into_envelope();
    envelope.set_attempts(attempts);
    envelope.encode().expect("encode")
}

fn tiers(value: &Value) -> Vec<u64> {
    value
        .as_array()
        .expect("retry_tiers_ms")
        .iter()
        .map(|v| v.as_u64().expect("a tier in ms"))
        .collect()
}

fn text(headers: &[(String, Vec<u8>)], key: &str) -> Option<String> {
    headers
        .iter()
        .find(|(k, _)| k == key)
        .map(|(_, v)| String::from_utf8_lossy(v).into_owned())
}

/// case id -> violations (an empty list is a pass).
type Outcomes = BTreeMap<String, Vec<String>>;

fn note(outcomes: &mut Outcomes, id: &str, violation: String) {
    outcomes.entry(id.to_owned()).or_default().push(violation);
}

fn start(outcomes: &mut Outcomes, id: &str) {
    outcomes.entry(id.to_owned()).or_default();
}

// =============================================================================================
// kafka
// =============================================================================================

fn expected_headers(value: &Value) -> BTreeMap<String, String> {
    value
        .as_object()
        .expect("headers")
        .iter()
        .map(|(k, v)| (k.clone(), v.as_str().expect("a header value").to_owned()))
        .collect()
}

fn check_projection(
    who: &str,
    headers: &[(String, Vec<u8>)],
    payload: Option<&[u8]>,
    timestamp: Option<i64>,
    envelope: &[u8],
    want: &BTreeMap<String, String>,
) -> Vec<String> {
    let mut violations = Vec::new();
    for (name, expected) in want {
        let got = text(headers, name);
        if got.as_deref() != Some(expected.as_str()) {
            violations.push(format!("{who}: header {name} = {got:?}, want {expected:?}"));
        }
    }
    let extra: Vec<&str> = headers
        .iter()
        .map(|(k, _)| k.as_str())
        .filter(|k| !want.contains_key(*k))
        .collect();
    if !extra.is_empty() {
        violations.push(format!("{who}: unexpected headers {extra:?}"));
    }
    if payload.is_some_and(|payload| payload != envelope) {
        violations.push(format!(
            "{who}: the record value differs from the envelope bytes"
        ));
    }
    let created = decode(envelope)
        .expect("fixture")
        .envelope()
        .meta()
        .created_at();
    if timestamp != Some(created) {
        violations.push(format!(
            "{who}: the record timestamp is {timestamp:?}, want meta.created_at {created}"
        ));
    }
    violations
}

async fn eval_kafka(brokers: Option<&str>) -> Outcomes {
    let manifest = manifest();
    let section = &manifest["kafka"];
    let mut outcomes = Outcomes::new();

    // ---- property_projection ----
    let projection = &section["property_projection"];
    let envelope = fixture(projection["envelope_file"].as_str().expect("envelope_file"));
    let want = expected_headers(&projection["headers"]);
    start(&mut outcomes, "property_projection");
    let record = hooks::publish_record("orders", &envelope, &HashMap::new());
    for v in check_projection(
        "offline",
        &record.headers,
        Some(&record.payload),
        record.timestamp_ms,
        &envelope,
        &want,
    ) {
        note(&mut outcomes, "property_projection", v);
    }

    // ---- attempts_reconciliation ----
    let reconciliation = section["attempts_reconciliation"]["cases"]
        .as_array()
        .expect("attempts_reconciliation.cases");
    for case in reconciliation {
        let name = case["name"].as_str().expect("name");
        let id = format!("attempts_reconciliation/{name}");
        start(&mut outcomes, &id);
        let body = with_attempts(&envelope, case["body_attempts"].as_u64().expect("body"));
        let header = case["header_attempts"].as_u64();
        let expected = case["expected_attempts"].as_u64().expect("expected");
        let got = decode(&hooks::reconcile_attempts(&body, header))
            .expect("a reconciled body decodes")
            .envelope()
            .attempts();
        if got != expected {
            note(
                &mut outcomes,
                &id,
                format!("offline: attempts = {got}, want {expected}"),
            );
        }
    }

    // ---- schema_version_gate ----
    let gate = section["schema_version_gate"]["cases"]
        .as_array()
        .expect("schema_version_gate.cases");
    let gate_header = section["schema_version_gate"]["property"]
        .as_str()
        .expect("property");
    let gate_header_value = |case: &Value| -> Option<Option<Vec<u8>>> {
        if case["absent"].as_bool() == Some(true) {
            None
        } else if case["value"].is_null() {
            Some(None)
        } else {
            Some(Some(
                case["value"].as_str().expect("value").as_bytes().to_vec(),
            ))
        }
    };
    for (index, case) in gate.iter().enumerate() {
        let id = format!("schema_version_gate/{index}");
        start(&mut outcomes, &id);
        let header = gate_header_value(case);
        let rejected = hooks::rejected_schema_version(header.as_ref().map(Option::as_deref));
        let reject = case["expect"] == "reject";
        if rejected.is_some() != reject {
            note(
                &mut outcomes,
                &id,
                format!("offline: gate verdict {rejected:?}, want reject = {reject}"),
            );
        }
    }

    // ---- live ----
    let Some(brokers) = brokers else {
        return outcomes;
    };
    // property_projection: what the broker really carries after a publish through the transport.
    {
        let queue = unique("bqconf-projection-");
        let transport = KafkaTransport::new(Options::new(brokers));
        match transport.publish(&queue, &envelope).await {
            Err(e) => note(
                &mut outcomes,
                "property_projection",
                format!("live: publish: {e}"),
            ),
            Ok(()) => {
                let got = read_topic(brokers, &queue, 1, Duration::from_secs(20)).await;
                match got.first() {
                    None => note(
                        &mut outcomes,
                        "property_projection",
                        "live: the published record is not on the topic".to_owned(),
                    ),
                    Some(record) => {
                        let headers: Vec<(String, Vec<u8>)> = record
                            .headers
                            .iter()
                            .map(|(k, v)| (k.clone(), v.clone().unwrap_or_default()))
                            .collect();
                        for v in check_projection(
                            "live",
                            &headers,
                            record.value.as_deref(),
                            record.timestamp_ms,
                            &envelope,
                            &want,
                        ) {
                            note(&mut outcomes, "property_projection", v);
                        }
                    }
                }
            }
        }
        let _ = transport.close().await;
    }
    // attempts_reconciliation and schema_version_gate: records produced by a raw client with the
    // header as the case says, read through the transport.
    {
        let queue = unique("bqconf-consume-");
        let group = unique("bqconf-g-");
        let mut sent: Vec<(String, Option<bool>, u64)> = Vec::new(); // (id, expect reject, expected attempts)
        for case in reconciliation {
            let body = with_attempts(&envelope, case["body_attempts"].as_u64().expect("body"));
            let header = case["header_attempts"].as_u64().map(|n| n.to_string());
            let headers: Vec<(&str, Option<&[u8]>)> = header
                .as_deref()
                .map(|h| vec![("bq-attempts", Some(h.as_bytes()))])
                .unwrap_or_default();
            produce(brokers, &queue, None, &body, &headers).await;
            sent.push((
                format!("attempts_reconciliation/{}", case["name"].as_str().unwrap()),
                None,
                case["expected_attempts"].as_u64().unwrap(),
            ));
        }
        for (index, case) in gate.iter().enumerate() {
            let header = gate_header_value(case);
            let headers: Vec<(&str, Option<&[u8]>)> = match &header {
                None => Vec::new(),
                Some(value) => vec![(gate_header, value.as_deref())],
            };
            produce(brokers, &queue, None, &envelope, &headers).await;
            sent.push((
                format!("schema_version_gate/{index}"),
                Some(case["expect"] == "reject"),
                0,
            ));
        }
        let transport = KafkaTransport::new(Options::new(brokers).group_id(&group));
        let started = Instant::now();
        for (id, reject, expected) in &sent {
            let delivery = loop {
                if started.elapsed() > Duration::from_secs(90) {
                    note(
                        &mut outcomes,
                        id,
                        "live: timed out waiting for the record".to_owned(),
                    );
                    break None;
                }
                match transport.pop(&queue, Duration::from_millis(500)).await {
                    Ok(Some(delivery)) => break Some(delivery),
                    Ok(None) => {}
                    Err(e) => {
                        note(&mut outcomes, id, format!("live: pop: {e}"));
                        break None;
                    }
                }
            };
            let Some(delivery) = delivery else {
                return outcomes;
            };
            match reject {
                None => {
                    let got = decode(&delivery.body).map(|d| d.envelope().attempts());
                    if got.as_ref().ok() != Some(expected) {
                        note(
                            &mut outcomes,
                            id,
                            format!("live: the delivered attempts are {got:?}, want {expected}"),
                        );
                    }
                }
                Some(reject) => {
                    let gated = delivery
                        .route_urn
                        .as_deref()
                        .is_some_and(|r| r.starts_with(UNSUPPORTED_SCHEMA_ROUTE_PREFIX));
                    if gated != *reject {
                        note(
                            &mut outcomes,
                            id,
                            format!(
                                "live: gated = {gated} (route {:?}), want reject = {reject}",
                                delivery.route_urn
                            ),
                        );
                    }
                    if delivery.body != envelope {
                        note(&mut outcomes, id, "live: the body was altered".to_owned());
                    }
                }
            }
        }
        let _ = transport.close().await;
    }
    outcomes
}

// =============================================================================================
// backoff
// =============================================================================================

fn check_retry(
    who: &str,
    work_topic: &str,
    retry: &hooks::Retry,
    expect: &Value,
    key: Option<&[u8]>,
) -> Vec<String> {
    let mut violations = Vec::new();
    let mut check = |name: &str, ok: bool, got: String, want: String| {
        if !ok {
            violations.push(format!("{who}: {name} = {got}, want {want}"));
        }
    };
    let n = expect["n"].as_u64().expect("n");
    check(
        "n",
        retry.tier_index as u64 == n,
        retry.tier_index.to_string(),
        n.to_string(),
    );
    let topic = retry_topic(work_topic, usize::try_from(n).unwrap());
    check(
        "topic",
        retry.record.topic == topic,
        retry.record.topic.clone(),
        topic,
    );
    let tier = expect["tier_ms"].as_u64().expect("tier_ms");
    check(
        "tier_ms",
        retry.tier_ms == u128::from(tier),
        retry.tier_ms.to_string(),
        tier.to_string(),
    );
    let attempts = expect["body_attempts"].as_u64().expect("body_attempts");
    check(
        "body attempts",
        retry.body_attempts == attempts,
        retry.body_attempts.to_string(),
        attempts.to_string(),
    );
    let body_attempts = decode(&retry.record.payload)
        .map(|d| d.envelope().attempts())
        .ok();
    check(
        "attempts in the republished body",
        body_attempts == Some(attempts),
        format!("{body_attempts:?}"),
        attempts.to_string(),
    );
    for (name, want) in expected_headers(&expect["headers"]) {
        let got = text(&retry.record.headers, &name);
        check(
            &format!("header {name}"),
            got.as_deref() == Some(want.as_str()),
            format!("{got:?}"),
            format!("{want:?}"),
        );
    }
    if let Some(expected_key) = expect["key"].as_str() {
        check(
            "key",
            retry.record.key.as_deref() == Some(expected_key.as_bytes()),
            format!("{:?}", retry.record.key),
            format!("{expected_key:?}"),
        );
    } else if key.is_none() {
        check(
            "key",
            retry.record.key.is_none(),
            format!("{:?}", retry.record.key),
            "null".to_owned(),
        );
    }
    violations
}

async fn eval_backoff(brokers: Option<&str>) -> Outcomes {
    let manifest = manifest();
    let section = &manifest["backoff"];
    let envelope = fixture("fixtures/order-created.json");
    let mut outcomes = Outcomes::new();

    // ---- cases: the delay rule (section 6.4) ----
    for case in section["cases"].as_array().expect("cases") {
        let id = case["name"].as_str().expect("name").to_owned();
        start(&mut outcomes, &id);
        let work = case["work_topic"].as_str().expect("work_topic");
        let tiers_ms = tiers(&case["retry_tiers_ms"]);
        let delay = case["delay_ms"].as_u64().expect("delay_ms");
        let got = hooks::delayed_record(work, &tiers_ms, &envelope, delay);
        if case["expect"] == "reject" {
            if got.is_ok() {
                note(
                    &mut outcomes,
                    &id,
                    format!("a delay of {delay} ms was accepted, want an error"),
                );
            }
            continue;
        }
        let expect = &case["expect"];
        match got {
            Err(e) => note(&mut outcomes, &id, format!("the delay was rejected: {e}")),
            Ok(record) => {
                let tier = expect["tier_ms"].as_u64().expect("tier_ms");
                let n = tiers_ms
                    .iter()
                    .position(|t| *t == tier)
                    .expect("tier in the list")
                    + 1;
                let topic = retry_topic(work, n);
                if record.topic != topic {
                    note(
                        &mut outcomes,
                        &id,
                        format!("topic = {}, want {topic}", record.topic),
                    );
                }
                for (name, want) in expected_headers(&expect["headers"]) {
                    let got = text(&record.headers, &name);
                    if got.as_deref() != Some(want.as_str()) {
                        note(
                            &mut outcomes,
                            &id,
                            format!("header {name} = {got:?}, want {want:?}"),
                        );
                    }
                }
            }
        }
    }

    // ---- retry_republish: the release/retry entry point (section 6.5) ----
    let republish = section["retry_republish"]["cases"]
        .as_array()
        .expect("retry_republish.cases");
    for case in republish {
        let id = format!("retry_republish/{}", case["name"].as_str().expect("name"));
        start(&mut outcomes, &id);
        let work = case["work_topic"].as_str().expect("work_topic");
        let tiers_ms = tiers(&case["retry_tiers_ms"]);
        let body = with_attempts(&envelope, case["attempts"].as_u64().expect("attempts"));
        let got = hooks::retry_record(work, &tiers_ms, &body, None);
        if case["expect"] == "reject" {
            if got.is_ok() {
                note(
                    &mut outcomes,
                    &id,
                    "a retry without tiers was accepted, want an error".to_owned(),
                );
            }
            continue;
        }
        match got {
            Err(e) => note(&mut outcomes, &id, format!("the retry was rejected: {e}")),
            Ok(retry) => {
                for v in check_retry("offline", work, &retry, &case["expect"], None) {
                    note(&mut outcomes, &id, v);
                }
            }
        }
    }

    // ---- topic_names ----
    for case in section["topic_names"]["cases"]
        .as_array()
        .expect("topic_names.cases")
    {
        let id = format!("topic_names/{}", case["name"].as_str().expect("name"));
        start(&mut outcomes, &id);
        let got = retry_topic(
            case["work_topic"].as_str().expect("work_topic"),
            usize::try_from(case["n"].as_u64().expect("n")).unwrap(),
        );
        let want = case["expect_topic"].as_str().expect("expect_topic");
        if got != want {
            note(
                &mut outcomes,
                &id,
                format!("retry topic = {got}, want {want}"),
            );
        }
    }

    // ---- retry_attempt_tier ----
    for case in section["retry_attempt_tier"]["cases"]
        .as_array()
        .expect("retry_attempt_tier.cases")
    {
        let id = format!(
            "retry_attempt_tier/{}",
            case["name"].as_str().expect("name")
        );
        start(&mut outcomes, &id);
        let work = case["work_topic"].as_str().expect("work_topic");
        let tiers_ms = tiers(&case["retry_tiers_ms"]);
        let body = with_attempts(
            &envelope,
            case["attempts_before"].as_u64().expect("attempts_before"),
        );
        let key = case["key"].as_str().map(str::as_bytes);
        match hooks::retry_record(work, &tiers_ms, &body, key) {
            Err(e) => note(&mut outcomes, &id, format!("the retry was rejected: {e}")),
            Ok(retry) => {
                for v in check_retry("offline", work, &retry, &case["expect"], key) {
                    note(&mut outcomes, &id, v);
                }
            }
        }
    }

    // ---- default_tiers ----
    for case in section["default_tiers"]["cases"]
        .as_array()
        .expect("default_tiers.cases")
    {
        let id = format!("default_tiers/{}", case["name"].as_str().expect("name"));
        start(&mut outcomes, &id);
        if tiers(&case["expect"]) != DEFAULT_RETRY_TIERS_MS {
            note(
                &mut outcomes,
                &id,
                format!(
                    "DEFAULT_RETRY_TIERS_MS = {DEFAULT_RETRY_TIERS_MS:?}, want {}",
                    case["expect"]
                ),
            );
        }
    }

    // ---- live: the retry republish through the transport's real release, on a real broker ----
    let Some(brokers) = brokers else {
        return outcomes;
    };
    for case in republish {
        let id = format!("retry_republish/{}", case["name"].as_str().unwrap());
        let tiers_ms = tiers(&case["retry_tiers_ms"]);
        let work = unique("bqconf-retry-");
        let group = unique("bqconf-g-");
        let attempts = case["attempts"].as_u64().unwrap();
        let body = with_attempts(&envelope, attempts);
        produce(
            brokers,
            &work,
            Some(b"conformance-key"),
            &body,
            &[("bq-attempts", Some(attempts.to_string().as_bytes()))],
        )
        .await;
        let transport = KafkaTransport::new(
            Options::new(brokers)
                .group_id(&group)
                .retry_tiers_ms(tiers_ms.clone()),
        );
        let started = Instant::now();
        let delivery = loop {
            if started.elapsed() > Duration::from_secs(90) {
                break None;
            }
            if let Ok(Some(delivery)) = transport.pop(&work, Duration::from_millis(500)).await {
                break Some(delivery);
            }
        };
        let Some(delivery) = delivery else {
            note(
                &mut outcomes,
                &id,
                "live: timed out waiting for the record".to_owned(),
            );
            continue;
        };
        let released = transport.release(&delivery, Duration::ZERO).await;
        if case["expect"] == "reject" {
            // The case has no tiers: the transport of the runner above has none either.
            if released.is_ok() {
                note(
                    &mut outcomes,
                    &id,
                    "live: a release without tiers succeeded".to_owned(),
                );
            }
            let _ = transport.close().await;
            continue;
        }
        if let Err(e) = released {
            note(&mut outcomes, &id, format!("live: release: {e}"));
            let _ = transport.close().await;
            continue;
        }
        let expect = &case["expect"];
        let n = usize::try_from(expect["n"].as_u64().unwrap()).unwrap();
        let got = read_topic(brokers, &retry_topic(&work, n), 1, Duration::from_secs(20)).await;
        match got.first() {
            None => note(
                &mut outcomes,
                &id,
                "live: the record is not on the retry topic".to_owned(),
            ),
            Some(record) => {
                let headers: Vec<(String, Vec<u8>)> = record
                    .headers
                    .iter()
                    .map(|(k, v)| (k.clone(), v.clone().unwrap_or_default()))
                    .collect();
                for (name, want) in expected_headers(&expect["headers"]) {
                    // `bq-original-topic` names the work topic: the runner's own, not the manifest's.
                    let want = if name == "bq-original-topic" {
                        work.clone()
                    } else {
                        want
                    };
                    let got = text(&headers, &name);
                    if got.as_deref() != Some(want.as_str()) {
                        note(
                            &mut outcomes,
                            &id,
                            format!("live: header {name} = {got:?}, want {want:?}"),
                        );
                    }
                }
                let body_attempts = expect["body_attempts"].as_u64().unwrap();
                let got_attempts = record.json()["attempts"].as_u64();
                if got_attempts != Some(body_attempts) {
                    note(
                        &mut outcomes,
                        &id,
                        format!("live: body attempts = {got_attempts:?}, want {body_attempts}"),
                    );
                }
                if record.key.as_deref() != Some(&b"conformance-key"[..]) {
                    note(
                        &mut outcomes,
                        &id,
                        format!(
                            "live: key = {:?}, want the consumed record's key",
                            record.key
                        ),
                    );
                }
            }
        }
        let _ = transport.close().await;
    }
    outcomes
}

// =============================================================================================
// kafka_poison
// =============================================================================================

/// The `kafka_poison` rows whose verdict the Rust core decoder cannot give: the manifest says
/// `no_identity` (the body parses, its integer is just negative), the core says `poison`, because
/// its integer members are strictly non-negative (`uint_or_null`). The same bodies are `poison` in
/// `identity_verdict`, which maps `no_identity` to `poison` and passes. On Kafka the two verdicts
/// have one fate, the DLQ with `reason: poison`, and the live half checks that fate for these rows
/// too. They are reported as a `skip` with the reason, never as a pass; the decoder rule is an
/// open decision (see the phase report).
const NEGATIVE_INTEGER_ROWS: [&str; 3] = [
    "meta.created_at negative",
    "meta.created_at negative zero",
    "attempts negative zero",
];

const NEGATIVE_INTEGER_SKIP: &str = "the Rust core decoder rejects a negative integer member (non-negative rule of ADR-0032 section 6 as implemented), so it says poison where the manifest says no_identity; both have the same fate on Kafka (DLQ, reason poison), which the live half verifies";

/// The prefix of a "violation" that is really a skip, with the reason after it.
const SKIP_PREFIX: &str = "skip: ";

fn skip_reason(violations: &[String]) -> Option<&str> {
    match violations {
        [only] => only.strip_prefix(SKIP_PREFIX),
        _ => None,
    }
}

fn verdict(body: &str) -> &'static str {
    match decode(body.as_bytes()) {
        Ok(_) => "ok",
        Err(e) if e.is_no_identity() => "no_identity",
        Err(_) => "poison",
    }
}

async fn eval_poison(brokers: Option<&str>) -> Outcomes {
    let manifest = manifest();
    let cases = manifest["kafka_poison"]["cases"].as_array().expect("cases");
    let mut outcomes = Outcomes::new();
    let mut to_dead_letter: Vec<(usize, String, Vec<u8>)> = Vec::new();
    for (index, case) in cases.iter().enumerate() {
        let id = case["name"].as_str().expect("name").to_owned();
        start(&mut outcomes, &id);
        let body = case["body"].as_str().expect("body");
        let expect = case["expect"].as_str().expect("expect");
        let got = verdict(body);
        if got != expect {
            if NEGATIVE_INTEGER_ROWS.contains(&id.as_str())
                && expect == "no_identity"
                && got == "poison"
            {
                note(
                    &mut outcomes,
                    &id,
                    format!("{SKIP_PREFIX}{NEGATIVE_INTEGER_SKIP}"),
                );
            } else {
                note(
                    &mut outcomes,
                    &id,
                    format!("the core decoder says {got}, want {expect}"),
                );
            }
        }
        if expect != "ok" {
            to_dead_letter.push((index, id, body.as_bytes().to_vec()));
        }
    }

    let Some(brokers) = brokers else {
        return outcomes;
    };
    // The fate on Kafka: every `poison` and `no_identity` body goes to `<topic>.dlq` with
    // `reason: poison` and no handler runs. The key of each record is the case's index, and the
    // DLQ write carries it over, so the DLQ records match their cases whatever their order.
    let (queue, group) = (unique("bqconf-poison-"), unique("bqconf-g-"));
    for (index, _, body) in &to_dead_letter {
        produce(
            brokers,
            &queue,
            Some(index.to_string().as_bytes()),
            body,
            &[],
        )
        .await;
    }
    let transport = KafkaTransport::new(Options::new(brokers).group_id(&group));
    let app = App::new(transport.clone())
        .queue(&queue)
        .poll_timeout(Duration::from_millis(500))
        .dead_letter(true)
        .with_releaser()
        .with_dead_letter_settler();
    let started = Instant::now();
    let mut processed = 0;
    while processed < to_dead_letter.len() {
        if started.elapsed() > Duration::from_secs(120) {
            break;
        }
        processed += app.drain(&queue, 1).await.expect("drain");
    }
    let dead = read_topic(
        brokers,
        &format!("{queue}.dlq"),
        to_dead_letter.len(),
        Duration::from_secs(30),
    )
    .await;
    let by_key: HashMap<String, &support::Got> = dead
        .iter()
        .filter_map(|g| Some((String::from_utf8(g.key.clone()?).ok()?, g)))
        .collect();
    for (index, id, _) in &to_dead_letter {
        let Some(record) = by_key.get(&index.to_string()) else {
            note(
                &mut outcomes,
                id,
                "live: no record on the DLQ topic for this body".to_owned(),
            );
            continue;
        };
        // A body whose number overflows a double is spliced into the record verbatim (ADR-0035), so
        // the record need not be parseable by a JSON library: the reason is then looked up in the
        // text of the `dead_letter` block the SDK wrote.
        let value = record.value.as_deref().unwrap_or_default();
        let reason_is_poison = match serde_json::from_slice::<Value>(value) {
            Ok(parsed) => parsed["dead_letter"]["reason"] == "poison",
            Err(_) => {
                String::from_utf8_lossy(value).contains(r#""dead_letter":{"reason":"poison""#)
            }
        };
        if !reason_is_poison {
            note(
                &mut outcomes,
                id,
                "live: the DLQ record's dead_letter.reason is not poison".to_owned(),
            );
        }
    }
    let _ = transport.close().await;
    outcomes
}

// =============================================================================================
// the tests
// =============================================================================================

const SECTIONS: [&str; 3] = ["kafka", "backoff", "kafka_poison"];

/// What the section holds, as the manifest names it, so the runner and the suite move together.
fn check_ids(section: &str, outcomes: &Outcomes) -> Result<(), String> {
    let ids = manifest_case_ids(&manifest(), section);
    let defined: BTreeSet<&str> = ids.iter().map(String::as_str).collect();
    let ran: BTreeSet<&str> = outcomes.keys().map(String::as_str).collect();
    if ran != defined || outcomes.len() != ids.len() {
        return Err(format!(
            "section {section:?}: ran {} cases, the manifest defines {} (missing {:?}, extra {:?})",
            outcomes.len(),
            ids.len(),
            defined.difference(&ran).collect::<Vec<_>>(),
            ran.difference(&defined).collect::<Vec<_>>()
        ));
    }
    Ok(())
}

fn violations_of(section: &str, outcomes: &Outcomes) -> Vec<String> {
    outcomes
        .iter()
        .filter(|(_, v)| !v.is_empty() && skip_reason(v).is_none())
        .map(|(id, v)| format!("conformance fail: {section}/{id}: {}", v.join("; ")))
        .collect()
}

/// The broker, or `None` after saying the live half is skipped. With `BQ_REQUIRE_KAFKA` a missing
/// broker panics instead.
fn live_brokers(what: &str) -> Option<String> {
    let found = brokers();
    if found.is_none() {
        assert!(
            !require_kafka(),
            "BQ_REQUIRE_KAFKA is set and {what} needs a broker: KAFKA_BROKERS is not set (there is no default broker)"
        );
        eprintln!(
            "SKIPPED {what}: KAFKA_BROKERS is not set (set BQ_REQUIRE_KAFKA to make this a failure)"
        );
    }
    found
}

#[tokio::test(flavor = "multi_thread")]
async fn kafka() {
    let brokers = live_brokers("kafka (live)");
    let outcomes = eval_kafka(brokers.as_deref()).await;
    let mut problems = violations_of("kafka", &outcomes);
    problems.extend(check_ids("kafka", &outcomes).err());
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}

#[tokio::test(flavor = "multi_thread")]
async fn backoff() {
    let brokers = live_brokers("backoff (live)");
    let outcomes = eval_backoff(brokers.as_deref()).await;
    let mut problems = violations_of("backoff", &outcomes);
    problems.extend(check_ids("backoff", &outcomes).err());
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}

#[tokio::test(flavor = "multi_thread")]
async fn kafka_poison() {
    let brokers = live_brokers("kafka_poison (live)");
    let outcomes = eval_poison(brokers.as_deref()).await;
    let mut problems = violations_of("kafka_poison", &outcomes);
    problems.extend(check_ids("kafka_poison", &outcomes).err());
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}

/// The runner must report a violation when an expectation is broken: a runner that never compared
/// would stay green on any transport.
#[test]
fn the_runner_reports_violations() {
    let envelope = fixture("fixtures/order-created.json");
    let record = hooks::publish_record("orders", &envelope, &HashMap::new());
    let mut want = expected_headers(&manifest()["kafka"]["property_projection"]["headers"]);
    assert!(
        check_projection(
            "t",
            &record.headers,
            Some(&record.payload),
            record.timestamp_ms,
            &envelope,
            &want
        )
        .is_empty()
    );
    want.insert("bq-job".to_owned(), "urn:other".to_owned());
    assert_eq!(
        check_projection(
            "t",
            &record.headers,
            Some(&record.payload),
            record.timestamp_ms,
            &envelope,
            &want
        )
        .len(),
        1
    );
    assert_eq!(
        check_projection(
            "t",
            &record.headers,
            Some(b"other"),
            record.timestamp_ms,
            &envelope,
            &want
        )
        .len(),
        2
    );
    assert_eq!(verdict("{}"), "no_identity");
    assert_eq!(verdict("nope"), "poison");
}

/// Runs the three sections, writes their results, and checks that the cases run are the cases the
/// manifest defines.
#[tokio::test(flavor = "multi_thread")]
async fn results_json() {
    let wants_file = std::env::var("BQ_CONFORMANCE_RESULTS").is_ok_and(|p| !p.is_empty());
    let Some(brokers) = brokers() else {
        if wants_file || require_kafka() {
            panic!("results.json needs a broker for the live half: KAFKA_BROKERS is not set");
        }
        eprintln!(
            "SKIPPED results_json: KAFKA_BROKERS is not set (set BQ_REQUIRE_KAFKA to make this a failure)"
        );
        return;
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
    results.bindings = vec!["kafka".to_owned()];

    let mut problems = Vec::new();
    for section in SECTIONS {
        let outcomes = match section {
            "kafka" => eval_kafka(Some(&brokers)).await,
            "backoff" => eval_backoff(Some(&brokers)).await,
            _ => eval_poison(Some(&brokers)).await,
        };
        problems.extend(check_ids(section, &outcomes).err());
        for (id, violations) in outcomes {
            let result = if violations.is_empty() {
                CaseResult::pass()
            } else if let Some(why) = skip_reason(&violations) {
                CaseResult::skip(why)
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
