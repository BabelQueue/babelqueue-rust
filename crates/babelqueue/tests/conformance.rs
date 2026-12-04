//! The cross-SDK conformance runner (GR-5): the codec sections of the vendored suite under
//! `testdata/conformance/`, run against this core.
//!
//! One test per manifest section, named after it (`cases`, `roundtrip`, `data_shape`,
//! `forbidden_keys`, `extension_write`, `encode_reject`, `trim`, `job_type`, `identity_verdict`).
//! A section missing from the manifest is a hard failure, never a skip, so the suite and the runner
//! move together. `manifest_sections_are_all_classified` fails when the manifest holds a section
//! this runner has not classified, and prints the pass/pending/skip table of every section.
//!
//! Per-message fields (`meta.id`, `trace_id`, `meta.created_at`) are intrinsically unique: they are
//! checked for presence, not for value. Key order and whitespace are not asserted.

use std::fs;
use std::path::PathBuf;

use babelqueue::{DecodeError, EncodeError, Envelope, MakeOptions, decode, make};
use serde_json::{Map, Value, json};

// ---------------------------------------------------------------------------------------------
// Suite access
// ---------------------------------------------------------------------------------------------

fn suite_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../testdata/conformance")
}

fn manifest() -> Value {
    let raw = fs::read(suite_dir().join("manifest.json")).expect("read manifest.json");
    serde_json::from_slice(&raw).expect("parse manifest.json")
}

/// The `cases` array of one manifest section (the top-level `cases` array for `cases`).
fn section_cases(name: &str) -> Vec<Value> {
    let manifest = manifest();
    let cases = if name == "cases" {
        manifest.get("cases")
    } else {
        manifest.get(name).and_then(|s| s.get("cases"))
    };
    let cases = cases
        .unwrap_or_else(|| panic!("manifest has no {name:?} section"))
        .as_array()
        .unwrap_or_else(|| panic!("{name:?} cases is not an array"))
        .clone();
    assert!(!cases.is_empty(), "section {name:?} has no cases");
    cases
}

fn fixture(file: &str) -> Vec<u8> {
    fs::read(suite_dir().join(file)).unwrap_or_else(|e| panic!("read fixture {file}: {e}"))
}

fn text<'a>(case: &'a Value, key: &str) -> &'a str {
    case.get(key)
        .and_then(Value::as_str)
        .unwrap_or_else(|| panic!("case lacks string {key:?}: {case}"))
}

fn name(case: &Value) -> &str {
    text(case, "name")
}

/// Runs `check` on every case of a section and fails with every violation, case by case.
fn run_section(section: &str, check: impl Fn(&Value) -> Vec<String>) {
    let cases = section_cases(section);
    let mut failures = Vec::new();
    for case in &cases {
        for violation in check(case) {
            failures.push(format!("[{}] {violation}", name(case)));
        }
    }
    assert!(
        failures.is_empty(),
        "section {section:?}: {} violations across {} cases:\n{}",
        failures.len(),
        cases.len(),
        failures.join("\n")
    );
}

// ---------------------------------------------------------------------------------------------
// Assertions shared by the sections
// ---------------------------------------------------------------------------------------------

fn parse(bytes: &[u8]) -> Result<Value, String> {
    serde_json::from_slice(bytes).map_err(|e| format!("emitted bytes are not JSON: {e}"))
}

/// Evaluates `expect_preserved` (pointer -> value, same JSON type) and
/// `expect_absent_after_reencode` (pointers that must not exist) against one parsed document.
fn check_pointers(doc: &Value, preserved: Option<&Value>, absent: Option<&Value>) -> Vec<String> {
    let mut violations = Vec::new();
    if let Some(preserved) = preserved.and_then(Value::as_object) {
        for (pointer, want) in preserved {
            match doc.pointer(pointer) {
                None => violations.push(format!("{pointer} missing after re-encode")),
                Some(got) if got != want => {
                    violations.push(format!("{pointer} = {got}, want {want}"));
                }
                Some(_) => {}
            }
        }
    }
    for pointer in absent
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
    {
        if doc.pointer(pointer).is_some() {
            violations.push(format!("{pointer} present after re-encode, must be absent"));
        }
    }
    violations
}

/// decode -> attempts + 1 -> encode, the chain every SDK runs on retry, redrive and relay.
fn reemit(body: &[u8]) -> Result<(Envelope, Vec<String>, Value), String> {
    let decoded = decode(body).map_err(|e| format!("decode: {e}"))?;
    let (mut env, warnings) = decoded.into_parts();
    env.increment_attempts();
    let out = env.encode().map_err(|e| format!("encode: {e}"))?;
    let doc = parse(&out)?;
    Ok((env, warnings, doc))
}

fn json_to_string(v: &Value) -> String {
    serde_json::to_string(v).expect("serialize JSON value")
}

// ---------------------------------------------------------------------------------------------
// Sections
// ---------------------------------------------------------------------------------------------

/// `cases`: the golden fixtures decode, are accepted (or rejected) and carry the expected values.
#[test]
fn cases() {
    run_section("cases", |case| {
        let body = fixture(text(case, "file"));
        let valid = case.get("valid").and_then(Value::as_bool).expect("valid");
        let decoded = decode(&body);
        if !valid {
            let accepted = decoded.as_ref().is_ok_and(|d| d.envelope().accepts());
            return if accepted {
                vec![format!(
                    "invalid fixture must be rejected ({})",
                    text(case, "reason")
                )]
            } else {
                vec![]
            };
        }
        let decoded = match decoded {
            Ok(d) => d,
            Err(e) => return vec![format!("valid fixture failed to decode: {e}")],
        };
        let env = decoded.envelope();
        let expect = &case["expect"];
        let mut v = Vec::new();
        if !env.accepts() {
            v.push("valid fixture must be accepted".to_owned());
        }
        if env.job() != text(expect, "urn") {
            v.push(format!("urn = {:?}, want {:?}", env.job(), expect["urn"]));
        }
        if json!(env.attempts()) != expect["attempts"] {
            v.push(format!(
                "attempts = {}, want {}",
                env.attempts(),
                expect["attempts"]
            ));
        }
        if env.meta().lang() != text(expect, "lang") {
            v.push(format!(
                "lang = {:?}, want {}",
                env.meta().lang(),
                expect["lang"]
            ));
        }
        if json!(env.meta().schema_version()) != expect["schema_version"] {
            v.push(format!(
                "schema_version = {}, want {}",
                env.meta().schema_version(),
                expect["schema_version"]
            ));
        }
        if let Some(want) = expect.get("data") {
            match env.data::<Value>() {
                Ok(got) if &got == want => {}
                Ok(got) => v.push(format!("data = {got}, want {want}")),
                Err(e) => v.push(format!("data: {e}")),
            }
        }
        if env.trace_id().is_empty() || env.meta().id().is_empty() || env.meta().created_at() == 0 {
            v.push(
                "per-message fields (trace_id, meta.id, meta.created_at) must be present"
                    .to_owned(),
            );
        }
        if let Some(want) = expect.get("dead_letter") {
            match env.dead_letter() {
                None => v.push("expected a dead_letter block".to_owned()),
                Some(dl) => {
                    if let Some(reason) = want.get("reason").and_then(Value::as_str) {
                        if dl.reason != reason {
                            v.push(format!(
                                "dead_letter.reason = {:?}, want {reason:?}",
                                dl.reason
                            ));
                        }
                    }
                    if let Some(queue) = want.get("original_queue").and_then(Value::as_str) {
                        if dl.original_queue != queue {
                            v.push(format!(
                                "dead_letter.original_queue = {:?}, want {queue:?}",
                                dl.original_queue
                            ));
                        }
                    }
                }
            }
        }
        v
    });
}

/// The DLQ helper (`apply_dead_letter`) is part of the runtime phase. Until it lands the runner
/// takes the fallback the manifest allows: a runner that does not know the field runs the case as a
/// plain decode -> attempts + 1 -> encode chain.
fn apply_dead_letter(_env: &mut Envelope, _reason: &str, _original_queue: &str) -> bool {
    false
}

/// `roundtrip`: unknown keys survive decode -> attempts + 1 -> encode with the same value and type.
#[test]
fn roundtrip() {
    run_section("roundtrip", |case| {
        let body = fixture(text(case, "file"));
        let decoded = match decode(&body) {
            Ok(d) => d,
            Err(e) => return vec![format!("decode: {e}")],
        };
        let mut v = Vec::new();
        if !decoded.envelope().accepts() {
            v.push("roundtrip fixture must be accepted".to_owned());
        }
        if !decoded.warnings().is_empty() {
            v.push(format!(
                "decode must emit no warning, got {:?}",
                decoded.warnings()
            ));
        }
        let (mut env, _) = decoded.into_parts();
        env.increment_attempts();
        let mut dead_lettered = false;
        if let Some(apply) = case.get("apply_dead_letter") {
            dead_lettered = apply_dead_letter(
                &mut env,
                text(apply, "reason"),
                text(apply, "original_queue"),
            );
        }
        let doc = match env
            .encode()
            .map_err(|e| e.to_string())
            .and_then(|b| parse(&b))
        {
            Ok(doc) => doc,
            Err(e) => return [v, vec![e]].concat(),
        };
        if doc.pointer("/attempts") != Some(&case["expect_attempts"]) {
            v.push(format!(
                "attempts = {:?}, want {}",
                doc.pointer("/attempts"),
                case["expect_attempts"]
            ));
        }
        v.extend(check_pointers(
            &doc,
            case.get("expect_preserved"),
            case.get("expect_absent_after_reencode"),
        ));
        if dead_lettered {
            if let Some(want) = case.get("expect_dead_letter").and_then(Value::as_object) {
                for (key, want) in want {
                    if doc.pointer(&format!("/dead_letter/{key}")) != Some(want) {
                        v.push(format!(
                            "dead_letter.{key} = {:?}, want {want}",
                            doc.pointer(&format!("/dead_letter/{key}"))
                        ));
                    }
                }
            }
        }
        v
    });
}

/// `data_shape`: `data` is always a JSON object; an empty map encodes as `{}` and an array is
/// rejected on decode.
#[test]
fn data_shape() {
    run_section("data_shape", |case| match text(case, "mode") {
        "encode" => {
            let opts = MakeOptions::new().queue(text(case, "queue"));
            let env = match make(text(case, "urn"), &case["data"], opts) {
                Ok(env) => env,
                Err(e) => return vec![format!("make: {e}")],
            };
            let out = match env.encode() {
                Ok(out) => out,
                Err(e) => return vec![format!("encode: {e}")],
            };
            let top: Map<String, Value> = match parse(&out) {
                Ok(Value::Object(top)) => top,
                Ok(other) => return vec![format!("emitted bytes are not a JSON object: {other}")],
                Err(e) => return vec![e],
            };
            // Compare the raw text of `data` (insignificant whitespace removed), not a parsed value:
            // an empty map must be `{}`, never `[]`.
            let raw: std::collections::BTreeMap<String, Box<serde_json::value::RawValue>> =
                serde_json::from_slice(&out).expect("object of raw values");
            let got: String = raw["data"]
                .get()
                .chars()
                .filter(|c| !c.is_whitespace())
                .collect();
            let mut v = Vec::new();
            if got != text(case, "expect_encoded_data_json") {
                v.push(format!(
                    "data encoded as {got}, want {}",
                    case["expect_encoded_data_json"]
                ));
            }
            if !top.contains_key("data") {
                v.push("emitted envelope has no data".to_owned());
            }
            v
        }
        "decode" => {
            let accepted =
                decode(&fixture(text(case, "file"))).is_ok_and(|d| d.envelope().accepts());
            let want = case["valid"].as_bool().expect("valid");
            if accepted == want {
                vec![]
            } else {
                vec![format!(
                    "accepted = {accepted}, want {want} ({})",
                    case["reason"]
                )]
            }
        }
        other => vec![format!("unknown data_shape mode {other:?}")],
    });
}

/// `forbidden_keys` (K-15): decode succeeds with a warning naming the key, and a re-encode never
/// emits it.
#[test]
fn forbidden_keys() {
    run_section("forbidden_keys", |case| {
        if text(case, "expect") != "warn" {
            return vec![format!("unsupported expect {}", case["expect"])];
        }
        let decoded = match decode(&fixture(text(case, "file"))) {
            Ok(d) => d,
            Err(e) => return vec![format!("decode must succeed (warn, not reject): {e}")],
        };
        let mut v = Vec::new();
        let key = text(case, "forbidden_key");
        if !decoded.warnings().iter().any(|w| w.contains(key)) {
            v.push(format!(
                "no warning names {key}; warnings = {:?}",
                decoded.warnings()
            ));
        }
        let out = match decoded.envelope().encode() {
            Ok(out) => out,
            Err(e) => return [v, vec![format!("encode: {e}")]].concat(),
        };
        match parse(&out) {
            Ok(doc) => v.extend(check_pointers(
                &doc,
                case.get("expect_preserved"),
                case.get("expect_absent_after_reencode"),
            )),
            Err(e) => v.push(e),
        }
        v
    });
}

/// `extension_write`: the producer `meta` write API lands each entry in `meta`, and the entries
/// survive a decode -> attempts + 1 -> encode retry hop.
#[test]
fn extension_write() {
    run_section("extension_write", |case| {
        let mut opts = MakeOptions::new().queue(text(case, "queue"));
        for (key, value) in case["meta"].as_object().expect("meta object") {
            opts = opts.meta(key, value);
        }
        let env = match make(text(case, "urn"), &case["data"], opts) {
            Ok(env) => env,
            Err(e) => return vec![format!("make: {e}")],
        };
        let out = match env.encode() {
            Ok(out) => out,
            Err(e) => return vec![format!("encode: {e}")],
        };
        let mut v = Vec::new();
        match parse(&out) {
            Ok(doc) => v.extend(
                check_pointers(&doc, case.get("expect_envelope"), None)
                    .into_iter()
                    .map(|m| format!("first emit: {m}")),
            ),
            Err(e) => return vec![e],
        }
        match reemit(&out) {
            Ok((_, _, doc)) => {
                v.extend(
                    check_pointers(&doc, case.get("expect_envelope"), None)
                        .into_iter()
                        .map(|m| format!("after retry hop: {m}")),
                );
                if doc.pointer("/attempts") != Some(&json!(1)) {
                    v.push(format!("attempts = {:?}, want 1", doc.pointer("/attempts")));
                }
            }
            Err(e) => v.push(e),
        }
        v
    });
}

/// `encode_reject`: a forbidden or core-colliding key fails the producer/encode path with an error
/// and no envelope JSON is produced.
#[test]
fn encode_reject() {
    run_section("encode_reject", |case| {
        if text(case, "expect") != "reject" {
            return vec![format!("unsupported expect {}", case["expect"])];
        }
        let offending = text(case, "offending_key");
        let mut opts = MakeOptions::new().queue(text(case, "queue"));
        if let Some(meta) = case.get("meta").and_then(Value::as_object) {
            for (key, value) in meta {
                opts = opts.meta(key, value);
            }
        }
        // `meta_entries` is the ordered form that can express a repeated key; the write API takes
        // one entry per call, so this runner can run it.
        for pair in case
            .get("meta_entries")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            opts = opts.meta(pair[0].as_str().expect("meta_entries key"), &pair[1]);
        }
        let rejected: Result<Vec<u8>, EncodeError> = make(text(case, "urn"), &case["data"], opts)
            .and_then(|mut env| {
                let extras = |key: &str| -> Vec<(String, String)> {
                    case.get(key)
                        .and_then(Value::as_object)
                        .map(|m| {
                            m.iter()
                                .map(|(k, v)| (k.clone(), json_to_string(v)))
                                .collect()
                        })
                        .unwrap_or_default()
                };
                let (top, meta) = (extras("extras_top"), extras("extras_meta"));
                let top: Vec<(&str, &str)> =
                    top.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
                let meta: Vec<(&str, &str)> =
                    meta.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
                env.__set_extras_for_conformance(&top, &meta)
                    .map_err(EncodeError::Serialize)?;
                env.encode()
            });
        match rejected {
            Ok(out) => vec![format!(
                "must be rejected, but produced {}",
                String::from_utf8_lossy(&out)
            )],
            Err(e) if e.to_string().contains(offending) => vec![],
            Err(e) => vec![format!(
                "rejected, but the error does not name {offending}: {e}"
            )],
        }
    });
}

/// `trim` (ADR-0032 section 5): the closed ASCII whitespace set trims on `make` and decides blank on
/// decode/accepts; re-emit never trims.
#[test]
fn trim() {
    run_section("trim", |case| match text(case, "mode") {
        "make" => {
            let mut opts = MakeOptions::new();
            if let Some(trace_id) = case.get("trace_id").and_then(Value::as_str) {
                opts = opts.trace_id(trace_id);
            }
            let made = make(text(case, "urn"), &json!({}), opts);
            match (&case["expect"], made) {
                (Value::String(s), Err(_)) if s == "reject" => vec![],
                (Value::String(s), Ok(env)) if s == "reject" => {
                    vec![format!("must reject, got job {:?}", env.job())]
                }
                (Value::Object(want), Ok(env)) => {
                    let mut v = Vec::new();
                    if want.get("job").and_then(Value::as_str) != Some(env.job()) {
                        v.push(format!(
                            "job = {:?}, want {}",
                            env.job(),
                            case["expect"]["job"]
                        ));
                    }
                    if let Some(trace_id) = want.get("trace_id").and_then(Value::as_str) {
                        if env.trace_id() != trace_id {
                            v.push(format!(
                                "trace_id = {:?}, want {trace_id:?}",
                                env.trace_id()
                            ));
                        }
                    }
                    v
                }
                (_, Err(e)) => vec![format!("make: {e}")],
                (other, _) => vec![format!("unsupported expect {other}")],
            }
        }
        "decode" => {
            let valid = case["valid"].as_bool().expect("valid");
            match (decode(&fixture(text(case, "file"))), valid) {
                (Ok(d), true) => {
                    let mut v = Vec::new();
                    if d.envelope().job() != text(&case["expect"], "urn") {
                        v.push(format!(
                            "urn = {:?}, want {}",
                            d.envelope().job(),
                            case["expect"]["urn"]
                        ));
                    }
                    let warned = !d.warnings().is_empty();
                    if Some(warned) != case["expect_warning"].as_bool() {
                        v.push(format!(
                            "warned = {warned}, want {}",
                            case["expect_warning"]
                        ));
                    }
                    v
                }
                (Err(_), false) => vec![],
                (Ok(d), false) => vec![format!(
                    "must fail to decode, got job {:?}",
                    d.envelope().job()
                )],
                (Err(e), true) => vec![format!("decode: {e}")],
            }
        }
        "accepts" => {
            let decoded = decode(&fixture(text(case, "file")));
            let decode_ok = case["expect_decode_ok"]
                .as_bool()
                .expect("expect_decode_ok");
            let want = case["expect_accepts"].as_bool().expect("expect_accepts");
            match decoded {
                Ok(d) if decode_ok => {
                    if d.envelope().accepts() == want {
                        vec![]
                    } else {
                        vec![format!("accepts = {}, want {want}", d.envelope().accepts())]
                    }
                }
                Ok(_) => vec!["decode must fail".to_owned()],
                Err(e) => vec![format!("decode must succeed: {e}")],
            }
        }
        "reemit" => match reemit(&fixture(text(case, "file"))) {
            Ok((_, _, doc)) => {
                let mut v = check_pointers(&doc, case.get("expect_preserved"), None);
                if doc.pointer("/attempts") != Some(&case["expect_attempts"]) {
                    v.push(format!(
                        "attempts = {:?}, want {}",
                        doc.pointer("/attempts"),
                        case["expect_attempts"]
                    ));
                }
                v
            }
            Err(e) => vec![e],
        },
        other => vec![format!("unknown trim mode {other:?}")],
    });
}

/// `job_type` (ADR-0032 section 6): a `job` that is not a string is ignored with a warning and the
/// identity falls back to a string `urn`; without a valid identity decode fails.
#[test]
fn job_type() {
    run_section("job_type", |case| {
        let valid = case["valid"].as_bool().expect("valid");
        match (decode(&fixture(text(case, "file"))), valid) {
            (Ok(d), true) => {
                let mut v = Vec::new();
                if d.envelope().job() != text(&case["expect"], "urn") {
                    v.push(format!(
                        "urn = {:?}, want {}",
                        d.envelope().job(),
                        case["expect"]["urn"]
                    ));
                }
                let warned = !d.warnings().is_empty();
                if Some(warned) != case["expect_warning"].as_bool() {
                    v.push(format!(
                        "warned = {warned} ({:?}), want {}",
                        d.warnings(),
                        case["expect_warning"]
                    ));
                }
                v
            }
            (Err(DecodeError::NoIdentity(_)), false) => vec![],
            (Err(e), false) => vec![format!("must fail with no identity, failed with: {e}")],
            (Ok(d), false) => vec![format!(
                "must fail to decode, got job {:?}",
                d.envelope().job()
            )],
            (Err(e), true) => vec![format!("decode: {e}")],
        }
    });
}

/// `identity_verdict` (ADR-0036 decision 4): the verdict of the core decoder on a raw body. `ok`
/// decodes into an envelope with a valid identity; `poison` does not.
#[test]
fn identity_verdict() {
    run_section("identity_verdict", |case| {
        let decoded = decode(text(case, "body").as_bytes());
        match (text(case, "expect"), decoded) {
            ("ok", Ok(d)) if !d.envelope().job().is_empty() => vec![],
            ("ok", Ok(_)) => vec!["decoded without a valid identity".to_owned()],
            ("ok", Err(e)) => vec![format!("decode error {e}, expect ok")],
            ("poison", Err(_)) => vec![],
            ("poison", Ok(d)) => vec![format!(
                "body decoded (job {:?}), expect poison",
                d.envelope().job()
            )],
            (other, _) => vec![format!("unknown expect {other:?}")],
        }
    });
}

// ---------------------------------------------------------------------------------------------
// Section bookkeeping
// ---------------------------------------------------------------------------------------------

enum Status {
    /// Run by a test in this file.
    Pass,
    /// Core scope, but part of a later phase of the plan (the runtime).
    Pending(&'static str),
    /// Out of this SDK's scope, with the reason.
    Skip(&'static str),
}

fn classify(section: &str) -> Option<Status> {
    use Status::{Pass, Pending, Skip};
    const BROKER: &str = "broker binding outside the Rust MVP (Redis only)";
    Some(match section {
        "cases" | "roundtrip" | "data_shape" | "forbidden_keys" | "extension_write"
        | "encode_reject" | "trim" | "job_type" | "identity_verdict" => Pass,
        "idempotency" => Pending("idempotency helper, Phase 03 (ADR-0022)"),
        "payload_schema" | "payload_schema_unicode" | "payload_schema_keywords" => {
            Pending("payload-schema subset, Phase 03 (ADR-0024)")
        }
        "retry_backoff" => Pending("retry backoff, Phase 03 (ADR-0034 section 9)"),
        "poison_dlq" => Pending("poison routing and DLQ block, Phase 03 (ADR-0035/0036/0037)"),
        "redis" | "redis_layout" | "redis_delay" => Pending("babelqueue-redis, Phase 04"),
        "sqs" | "delay" | "version_gate_sqs" => {
            Skip("Amazon SQS binding: no Rust transport in 0.1")
        }
        "asb" | "version_gate_asb" => Skip("Azure Service Bus binding: no Rust transport in 0.1"),
        "pulsar" | "pulsar_exhaustion" | "version_gate_pulsar" => {
            Skip("Pulsar binding: no Rust transport in 0.1")
        }
        "kafka" | "backoff" | "kafka_poison" => {
            Skip("Kafka binding: no Rust transport in 0.1 (ADR-0041 decision 5)")
        }
        "artemis" | "version_gate_artemis" => Skip("Artemis binding: no Rust transport in 0.1"),
        "rabbitmq" => Skip(BROKER),
        "traceparent" | "span-shape" | "trace-id" | "metrics" => {
            Skip("OpenTelemetry (babelqueue-otel, first MINOR; ADR-0041 decision 6)")
        }
        _ => return None,
    })
}

#[test]
fn manifest_sections_are_all_classified() {
    let manifest = manifest();
    let sections = manifest["sections"].as_object().expect("manifest.sections");
    let mut unclassified = Vec::new();
    println!(
        "conformance {} (schema_version {})",
        manifest["conformance_version"], manifest["schema_version"]
    );
    for (section, info) in sections {
        match classify(section) {
            Some(Status::Pass) => println!("  pass     {section} (scope {})", info["scope"]),
            Some(Status::Pending(why)) => {
                println!("  pending  {section} (scope {}): {why}", info["scope"])
            }
            Some(Status::Skip(why)) => {
                println!("  skip     {section} (scope {}): {why}", info["scope"])
            }
            None => unclassified.push(section.clone()),
        }
    }
    assert!(
        unclassified.is_empty(),
        "the manifest has sections this runner has not classified: {unclassified:?}"
    );
    // The sections run here must exist in the manifest, in the shape the runner reads.
    for section in sections
        .keys()
        .filter(|s| matches!(classify(s), Some(Status::Pass)))
    {
        assert!(!section_cases(section).is_empty());
    }
}

/// The runner must report a violation when an expectation is broken: a runner that ignored
/// `expect_preserved` or `expect_absent_after_reencode` would stay green on the same input.
#[test]
fn runner_reports_violations() {
    let body = br#"{"job":"urn:acme:a","trace_id":"t","data":{"order_id":1},"meta":{"id":"i","queue":"orders","lang":"php","schema_version":1,"created_at":1749132727000},"attempts":0,"extra_top":1}"#;
    let (_, _, doc) = reemit(body).expect("reemit");
    assert!(check_pointers(&doc, Some(&json!({"/extra_top": 1})), None).is_empty());
    assert_eq!(
        check_pointers(&doc, Some(&json!({"/extra_top": 2})), None).len(),
        1
    );
    assert_eq!(
        check_pointers(&doc, Some(&json!({"/missing": 1})), None).len(),
        1
    );
    assert_eq!(
        check_pointers(&doc, None, Some(&json!(["/extra_top"]))).len(),
        1
    );
    assert!(check_pointers(&doc, None, Some(&json!(["/absent"]))).is_empty());
    // {} and [] are different JSON types.
    assert_eq!(
        check_pointers(&json!({"d": {}}), Some(&json!({"/d": []})), None).len(),
        1
    );
}
