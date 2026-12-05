//! The cross-SDK conformance runner (GR-5): every `core` section of the vendored suite under
//! `testdata/conformance/`, run against this crate.
//!
//! One test per manifest section, named after it (`cases`, `roundtrip`, `data_shape`,
//! `forbidden_keys`, `extension_write`, `encode_reject`, `trim`, `job_type`, `identity_verdict`,
//! `idempotency`, `payload_schema`, `payload_schema_unicode`, `payload_schema_keywords`,
//! `retry_backoff`, `poison_dlq`). A section missing from the manifest is a hard failure, never a
//! skip, so the suite and the runner move together. `manifest_sections_are_all_classified` fails
//! when the manifest holds a section this runner has not classified, and prints the pass/pending/skip
//! table of every section.
//!
//! `results_json` runs every `core` section again, case by case, and when `BQ_CONFORMANCE_RESULTS`
//! names a path writes the `results.json` of ADR-0032 section 2 there, merged into the file when it
//! already exists (a transport crate's runner writes its sections the same way, so the order of the
//! runners does not matter). It fails on any case that failed (after writing the file), on a section
//! or case the manifest has and the run lacks, and on a file that violates
//! `schema/results.schema.json`. The sections of a binding whose crate ships its own runner are that
//! runner's to run; `scripts/check-conformance-results.py` checks the merged file for all of them.
//!
//! Per-message fields (`meta.id`, `trace_id`, `meta.created_at`) are intrinsically unique: they are
//! checked for presence, not for value. Key order and whitespace are not asserted.

use std::collections::BTreeSet;
use std::fs;
use std::future::Future;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use babelqueue::idempotency::{self, InMemoryStore, Store};
use babelqueue::results::{CaseResult, Results, manifest_case_ids};
use babelqueue::{
    Backoff, DecodeError, Delivery, EncodeError, Envelope, FailureCause, HandlerError, Jitter,
    MakeOptions, Schema, annotate, decode, make, poison_dead_letter_body,
};
use serde_json::{Map, Value, json};

/// One entry per case of a section: the manifest case id and the violations found (empty = pass).
type Outcomes = Vec<(String, Vec<String>)>;

/// Drives a future to completion on the calling thread. The futures here (in-memory transport and
/// store, handlers that never wait) never stay pending, so a no-op waker is enough; no runtime is
/// linked.
fn block_on<F: Future>(future: F) -> F::Output {
    use std::task::{Context, Poll, Waker};
    let mut future = std::pin::pin!(future);
    let mut cx = Context::from_waker(Waker::noop());
    loop {
        if let Poll::Ready(value) = future.as_mut().poll(&mut cx) {
            return value;
        }
        std::thread::yield_now();
    }
}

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

/// The manifest case id of the `index`-th element of a `cases` array: its `name`, else
/// `<section>#<index>` (results.schema.json).
fn case_id(section: &str, index: usize, case: &Value) -> String {
    case.get("name")
        .and_then(Value::as_str)
        .filter(|n| !n.is_empty())
        .map_or_else(|| format!("{section}#{index}"), str::to_owned)
}

/// Runs `check` on every case of a section and returns the violations case by case.
fn eval_section(section: &str, check: impl Fn(&Value) -> Vec<String>) -> Outcomes {
    section_cases(section)
        .iter()
        .enumerate()
        .map(|(i, case)| (case_id(section, i, case), check(case)))
        .collect()
}

/// Fails with every violation of a section, case by case.
fn assert_clean(section: &str, outcomes: &Outcomes) {
    let failures: Vec<String> = outcomes
        .iter()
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
fn eval_cases() -> Outcomes {
    eval_section("cases", |case| {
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
    })
}

/// `apply_dead_letter`: moves the message to the dead-letter queue with the SDK's own DLQ helper
/// ([`annotate`]) and reports that it did.
fn apply_dead_letter(env: &mut Envelope, reason: &str, original_queue: &str) -> bool {
    *env = annotate(env.clone(), reason, original_queue, env.attempts(), None);
    true
}

/// `roundtrip`: unknown keys survive decode -> attempts + 1 -> encode with the same value and type.
fn eval_roundtrip() -> Outcomes {
    eval_section("roundtrip", |case| {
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
    })
}

/// `data_shape`: `data` is always a JSON object; an empty map encodes as `{}` and an array is
/// rejected on decode.
fn eval_data_shape() -> Outcomes {
    eval_section("data_shape", |case| match text(case, "mode") {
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
    })
}

/// `forbidden_keys` (K-15): decode succeeds with a warning naming the key, and a re-encode never
/// emits it.
fn eval_forbidden_keys() -> Outcomes {
    eval_section("forbidden_keys", |case| {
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
    })
}

/// `extension_write`: the producer `meta` write API lands each entry in `meta`, and the entries
/// survive a decode -> attempts + 1 -> encode retry hop.
fn eval_extension_write() -> Outcomes {
    eval_section("extension_write", |case| {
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
    })
}

/// `encode_reject`: a forbidden or core-colliding key fails the producer/encode path with an error
/// and no envelope JSON is produced.
fn eval_encode_reject() -> Outcomes {
    eval_section("encode_reject", |case| {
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
    })
}

/// `trim` (ADR-0032 section 5): the closed ASCII whitespace set trims on `make` and decides blank on
/// decode/accepts; re-emit never trims.
fn eval_trim() -> Outcomes {
    eval_section("trim", |case| match text(case, "mode") {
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
    })
}

/// `job_type` (ADR-0032 section 6): a `job` that is not a string is ignored with a warning and the
/// identity falls back to a string `urn`; without a valid identity decode fails.
fn eval_job_type() -> Outcomes {
    eval_section("job_type", |case| {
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
    })
}

/// `identity_verdict` (ADR-0036 decision 4): the verdict of the core decoder on a raw body. `ok`
/// decodes into an envelope with a valid identity; `poison` does not.
fn eval_identity_verdict() -> Outcomes {
    eval_section("identity_verdict", |case| {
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
    })
}

/// `idempotency` (ADR-0022): the dedupe key is `meta.id` verbatim, and each sequence collapses
/// at-least-once deliveries to the expected number of effects.
fn eval_idempotency() -> Outcomes {
    let manifest = manifest();
    let section = &manifest["idempotency"];
    let mut outcomes: Outcomes = vec![(
        "dedup_key".to_owned(),
        idempotency_dedup_key(&section["dedup_key"]),
    )];
    let cases = section["sequences"]["cases"]
        .as_array()
        .expect("idempotency.sequences.cases");
    assert!(!cases.is_empty(), "idempotency section has no sequences");
    for case in cases {
        outcomes.push((
            format!("sequences/{}", name(case)),
            idempotency_sequence(case),
        ));
    }
    outcomes
}

fn idempotency_dedup_key(key: &Value) -> Vec<String> {
    let body = fixture(text(key, "envelope_file"));
    let env = match decode(&body) {
        Ok(d) => d.into_envelope(),
        Err(e) => return vec![format!("decode: {e}")],
    };
    let store = Arc::new(InMemoryStore::new());
    let handler = idempotency::wrap(
        Arc::clone(&store),
        |_env: Arc<Envelope>, _d: Arc<Delivery>| async { Ok::<(), HandlerError>(()) },
    );
    let expected = text(key, "expected_key");
    let mut v = Vec::new();
    if let Err(e) = block_on(handler(
        Arc::new(env.clone()),
        Arc::new(Delivery::new("q", body)),
    )) {
        v.push(format!("handler: {e}"));
    }
    // A redelivery of this envelope must hit the key the suite pins.
    match block_on(store.seen(expected)) {
        Ok(true) => {}
        other => v.push(format!(
            "seen-set is not keyed on meta.id {expected:?}: {other:?}"
        )),
    }
    if env.meta().id() != expected {
        v.push(format!(
            "meta.id = {:?}, want {expected:?}",
            env.meta().id()
        ));
    }
    v
}

/// An envelope whose only interesting member is `meta.id`, decoded from a literal body.
fn envelope_with_id(id: &str) -> Envelope {
    let id = serde_json::to_string(id).expect("id as JSON");
    let body = format!(
        r#"{{"job":"urn:conformance:idempotency","trace_id":"t","data":{{}},"meta":{{"id":{id},"queue":"q","lang":"rust","schema_version":1,"created_at":1}},"attempts":0}}"#
    );
    decode(body.as_bytes()).expect("decode").into_envelope()
}

fn idempotency_sequence(case: &Value) -> Vec<String> {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};

    let store = Arc::new(InMemoryStore::new());
    let effects = Arc::new(AtomicUsize::new(0));
    let invoked = Arc::new(AtomicBool::new(false));
    let throwing = Arc::new(AtomicBool::new(false));
    let handler = {
        let (effects, invoked, throwing) = (
            Arc::clone(&effects),
            Arc::clone(&invoked),
            Arc::clone(&throwing),
        );
        idempotency::wrap(
            Arc::clone(&store),
            move |_env: Arc<Envelope>, _d: Arc<Delivery>| {
                let (effects, invoked, throwing) = (
                    Arc::clone(&effects),
                    Arc::clone(&invoked),
                    Arc::clone(&throwing),
                );
                async move {
                    // An effect is every handler invocation: a throwing handler's side effect fired
                    // too (the id just stays unmarked).
                    invoked.store(true, SeqCst);
                    effects.fetch_add(1, SeqCst);
                    if throwing.load(SeqCst) {
                        Err(HandlerError::msg("conformance handler failure"))
                    } else {
                        Ok(())
                    }
                }
            },
        )
    };
    let mut v = Vec::new();
    for (i, delivery) in case["deliveries"]
        .as_array()
        .expect("deliveries")
        .iter()
        .enumerate()
    {
        let id = text(delivery, "meta_id");
        if delivery.get("forget_before").and_then(Value::as_bool) == Some(true) {
            if let Err(e) = block_on(store.forget(id)) {
                v.push(format!("delivery {i}: forget: {e}"));
            }
        }
        let outcome = delivery
            .get("outcome")
            .and_then(Value::as_str)
            .unwrap_or("ok");
        throwing.store(outcome == "throw", SeqCst);
        invoked.store(false, SeqCst);
        let result = block_on(handler(
            Arc::new(envelope_with_id(id)),
            Arc::new(Delivery::new("q", Vec::new())),
        ));
        let want_run = text(delivery, "expect_effect") == "run";
        if invoked.load(SeqCst) != want_run {
            v.push(format!(
                "delivery {i}: handler invoked = {}, want {want_run}",
                invoked.load(SeqCst)
            ));
        }
        if want_run && outcome == "throw" && result.is_ok() {
            v.push(format!(
                "delivery {i}: a throwing handler must propagate its error"
            ));
        }
        if (!want_run || outcome == "ok") && result.is_err() {
            v.push(format!("delivery {i}: unexpected error {result:?}"));
        }
    }
    let want = case["expected_effects"].as_u64().expect("expected_effects");
    if effects.load(SeqCst) as u64 != want {
        v.push(format!("effects = {}, want {want}", effects.load(SeqCst)));
    }
    v
}

fn parse_schema(schema: &Value) -> Result<Schema, String> {
    Schema::parse(&serde_json::to_vec(schema).expect("schema as JSON")).map_err(|e| e.to_string())
}

/// `payload_schema` and `payload_schema_unicode` (ADR-0024): one shared `schema`, each case's
/// `data` must get the case's `valid` verdict.
fn eval_shared_schema(section: &str) -> Outcomes {
    let manifest = manifest();
    let schema = match parse_schema(&manifest[section]["schema"]) {
        Ok(s) => s,
        Err(e) => return vec![(section.to_owned(), vec![format!("parse schema: {e}")])],
    };
    eval_section(section, |case| {
        let errors = schema.validate(&case["data"]);
        let want = case["valid"].as_bool().expect("valid");
        if errors.is_empty() == want {
            vec![]
        } else {
            vec![format!(
                "valid = {}, want {want} (errors: {errors:?})",
                errors.is_empty()
            )]
        }
    })
}

fn eval_payload_schema() -> Outcomes {
    eval_shared_schema("payload_schema")
}

fn eval_payload_schema_unicode() -> Outcomes {
    eval_shared_schema("payload_schema_unicode")
}

/// `payload_schema_keywords` (ADR-0024): every case carries its own schema; it passes when both
/// the verdict and the registration warnings (compared as a multiset of `{pointer, keyword}`, never
/// the message text) match.
fn eval_payload_schema_keywords() -> Outcomes {
    eval_section("payload_schema_keywords", |case| {
        let schema = match parse_schema(&case["schema"]) {
            Ok(s) => s,
            Err(e) => return vec![format!("parse schema: {e}")],
        };
        let mut v = Vec::new();
        let errors = schema.validate(&case["data"]);
        let want = case["valid"].as_bool().expect("valid");
        if errors.is_empty() != want {
            v.push(format!(
                "valid = {}, want {want} (errors: {errors:?})",
                errors.is_empty()
            ));
        }
        let mut got: Vec<(String, String)> = schema
            .warnings()
            .iter()
            .map(|w| (w.pointer.clone(), w.keyword.clone()))
            .collect();
        let mut expected: Vec<(String, String)> = case
            .get("warnings")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .map(|w| (text(w, "pointer").to_owned(), text(w, "keyword").to_owned()))
            .collect();
        got.sort();
        expected.sort();
        if got != expected {
            v.push(format!("warnings = {got:?}, want {expected:?}"));
        }
        v
    })
}

/// `retry_backoff` (ADR-0034 section 9): `d(n) = min(max, base * multiplier^(n-1))`; with
/// `retry_jitter: none` the delay is exact, with `full` it stays within `[min, max]` over a few
/// draws.
fn eval_retry_backoff() -> Outcomes {
    eval_section("retry_backoff", |case| {
        let secs = |key: &str| {
            case[key]
                .as_f64()
                .unwrap_or_else(|| panic!("{key}: {case}"))
        };
        let jitter = match text(case, "retry_jitter") {
            "none" => Jitter::None,
            "full" => Jitter::Full,
            other => return vec![format!("unknown retry_jitter {other:?}")],
        };
        let backoff = Backoff::new(Duration::from_secs_f64(secs("retry_backoff")))
            .multiplier(secs("retry_backoff_multiplier"))
            .max(Duration::from_secs_f64(secs("retry_backoff_max")))
            .jitter(jitter);
        let n = case["n"].as_u64().expect("n");
        let mut v = Vec::new();
        if let Some(want) = case.get("expect_delay_seconds").and_then(Value::as_f64) {
            let got = backoff.delay(n).as_secs_f64();
            if (got - want).abs() > 1e-9 {
                v.push(format!("delay = {got}s, want {want}s"));
            }
        }
        if let Some(range) = case.get("expect_delay_range_seconds") {
            let (min, max) = (
                range["min"].as_f64().unwrap(),
                range["max"].as_f64().unwrap(),
            );
            for _ in 0..8 {
                let got = backoff.delay(n).as_secs_f64();
                if got < min - 1e-9 || got > max + 1e-9 {
                    v.push(format!("delay = {got}s outside [{min}, {max}]"));
                }
            }
        }
        v
    })
}

/// Standard base64 decoding for `body_base64` (the suite uses padded RFC 4648 section 4 text).
fn base64_decode(text: &str) -> Vec<u8> {
    let value = |c: u8| match c {
        b'A'..=b'Z' => u32::from(c - b'A'),
        b'a'..=b'z' => u32::from(c - b'a') + 26,
        b'0'..=b'9' => u32::from(c - b'0') + 52,
        b'+' => 62,
        b'/' => 63,
        other => panic!("not base64: {other}"),
    };
    let bytes: Vec<u8> = text.bytes().filter(|c| *c != b'=').collect();
    let mut out = Vec::new();
    for chunk in bytes.chunks(4) {
        let n = chunk.iter().fold(0u32, |acc, c| (acc << 6) | value(*c)) << (6 * (4 - chunk.len()));
        let produced = chunk.len() * 6 / 8;
        out.extend_from_slice(&n.to_be_bytes()[1..=produced]);
    }
    out
}

/// The top-level members of a JSON object as `(unescaped key, raw value text)`, read by an
/// iterative scanner so a repeated member, an out-of-range number or very deep nesting cannot trip
/// it. The text must be a valid object (the record under test is checked for that by the SDK's own
/// strict scan); `None` when it does not even look like one.
fn top_level_members(record: &str) -> Option<Vec<(String, String)>> {
    let b = record.as_bytes();
    let skip_ws = |mut i: usize| {
        while b
            .get(i)
            .is_some_and(|c| matches!(c, b' ' | b'\t' | b'\r' | b'\n'))
        {
            i += 1;
        }
        i
    };
    let string_end = |start: usize| {
        let mut i = start + 1;
        while *b.get(i)? != b'"' {
            i += if b[i] == b'\\' { 2 } else { 1 };
        }
        Some(i + 1)
    };
    let mut i = skip_ws(0);
    if b.get(i) != Some(&b'{') {
        return None;
    }
    i = skip_ws(i + 1);
    let mut members = Vec::new();
    if b.get(i) == Some(&b'}') {
        return Some(members);
    }
    loop {
        if b.get(i) != Some(&b'"') {
            return None;
        }
        let key_end = string_end(i)?;
        let key: String = serde_json::from_str(&record[i..key_end]).ok()?;
        i = skip_ws(key_end);
        if b.get(i) != Some(&b':') {
            return None;
        }
        i = skip_ws(i + 1);
        let value_start = i;
        let mut depth = 0usize;
        loop {
            match *b.get(i)? {
                b'"' => {
                    i = string_end(i)?;
                    continue;
                }
                b'{' | b'[' => depth += 1,
                b'}' | b']' if depth > 0 => depth -= 1,
                b',' | b'}' if depth == 0 => break,
                _ => {}
            }
            i += 1;
        }
        members.push((key, record[value_start..i].trim_end().to_owned()));
        match b[i] {
            b',' => i = skip_ws(i + 1),
            _ => return Some(members),
        }
    }
}

/// `poison_dlq` (ADR-0035): the DLQ record written for a poison body has the specified shape.
fn eval_poison_dlq() -> Outcomes {
    let manifest = manifest();
    let original_queue = text(&manifest["poison_dlq"], "original_queue").to_owned();
    eval_section("poison_dlq", |case| {
        let body = match case.get("body_base64").and_then(Value::as_str) {
            Some(encoded) => base64_decode(encoded),
            None => text(case, "body").as_bytes().to_vec(),
        };
        let cause = FailureCause::new("poison", "conformance");
        let record = poison_dead_letter_body(&body, &original_queue, 0, Some(&cause));
        let Ok(record) = String::from_utf8(record) else {
            return vec!["record is not valid UTF-8".to_owned()];
        };
        let Some(members) = top_level_members(&record) else {
            return vec![format!("record is not a JSON object: {record}")];
        };
        let mut v = Vec::new();
        // (1) a top-level dead_letter object with reason poison and the original queue.
        let block = members
            .iter()
            .rev()
            .find(|(k, _)| k == "dead_letter")
            .and_then(|(_, raw)| serde_json::from_str::<Value>(raw).ok());
        match &block {
            Some(b)
                if b["reason"] == "poison" && b["original_queue"] == original_queue.as_str() => {}
            other => v.push(format!(
                "dead_letter = {other:?}, want reason poison and original_queue {original_queue:?}"
            )),
        }
        // (2) without dead_letter, the rest equals expect.record as parsed JSON.
        let expect = &case["expect"];
        let want = &expect["record"];
        let parsed = serde_json::from_str::<Value>(&record).ok().map(|mut doc| {
            if let Some(o) = doc.as_object_mut() {
                o.remove("dead_letter");
            }
            doc
        });
        match text(expect, "shape") {
            "splice_or_wrapper" => {
                if parsed.as_ref() == Some(want) {
                    return v; // the wrapper
                }
                // Otherwise a byte-level splice that passes three structural checks.
                for literal in expect["splice_literals"]
                    .as_array()
                    .expect("splice_literals")
                {
                    let literal = literal.as_str().expect("literal");
                    if !record.contains(literal) {
                        v.push(format!("record does not contain {literal:?} verbatim"));
                    }
                }
                let keys: BTreeSet<&str> = members.iter().map(|(k, _)| k.as_str()).collect();
                if keys.contains("raw") || keys.contains("raw_encoding") {
                    v.push("spliced record has a top-level raw or raw_encoding member".to_owned());
                }
                let mut want_keys: BTreeSet<&str> = expect["splice_keys"]
                    .as_array()
                    .expect("splice_keys")
                    .iter()
                    .filter_map(Value::as_str)
                    .collect();
                want_keys.insert("dead_letter");
                if keys != want_keys {
                    v.push(format!("top-level members = {keys:?}, want {want_keys:?}"));
                }
            }
            _ => {
                if parsed.as_ref() != Some(want) {
                    v.push(format!(
                        "record without dead_letter = {parsed:?}, want {want}"
                    ));
                }
            }
        }
        v
    })
}

// ---------------------------------------------------------------------------------------------
// The core sections as a table
// ---------------------------------------------------------------------------------------------

/// The runner of a `core`-scope section, by manifest name.
fn core_runner(section: &str) -> Option<fn() -> Outcomes> {
    Some(match section {
        "cases" => eval_cases,
        "roundtrip" => eval_roundtrip,
        "data_shape" => eval_data_shape,
        "forbidden_keys" => eval_forbidden_keys,
        "extension_write" => eval_extension_write,
        "encode_reject" => eval_encode_reject,
        "trim" => eval_trim,
        "job_type" => eval_job_type,
        "identity_verdict" => eval_identity_verdict,
        "idempotency" => eval_idempotency,
        "payload_schema" => eval_payload_schema,
        "payload_schema_unicode" => eval_payload_schema_unicode,
        "payload_schema_keywords" => eval_payload_schema_keywords,
        "retry_backoff" => eval_retry_backoff,
        "poison_dlq" => eval_poison_dlq,
        _ => return None,
    })
}

/// One `#[test]` per section, named after it.
macro_rules! section_tests {
    ($($name:ident => $eval:ident),+ $(,)?) => {
        $(
            #[test]
            fn $name() {
                assert_clean(stringify!($name), &$eval());
            }
        )+
    };
}

section_tests! {
    cases => eval_cases,
    roundtrip => eval_roundtrip,
    data_shape => eval_data_shape,
    forbidden_keys => eval_forbidden_keys,
    extension_write => eval_extension_write,
    encode_reject => eval_encode_reject,
    trim => eval_trim,
    job_type => eval_job_type,
    identity_verdict => eval_identity_verdict,
    idempotency => eval_idempotency,
    payload_schema => eval_payload_schema,
    payload_schema_unicode => eval_payload_schema_unicode,
    payload_schema_keywords => eval_payload_schema_keywords,
    retry_backoff => eval_retry_backoff,
    poison_dlq => eval_poison_dlq,
}

// ---------------------------------------------------------------------------------------------
// Section bookkeeping
// ---------------------------------------------------------------------------------------------

enum Status {
    /// Run by a test in this file.
    Pass,
    /// Run by the conformance runner of another crate of this workspace.
    Elsewhere(&'static str),
    /// Out of this SDK's scope, with the reason.
    Skip(&'static str),
}

fn classify(section: &str) -> Option<Status> {
    use Status::{Elsewhere, Pass, Skip};
    const BROKER: &str = "broker binding outside the Rust MVP (Redis only)";
    if core_runner(section).is_some() {
        return Some(Pass);
    }
    Some(match section {
        "redis" | "redis_layout" | "redis_delay" => {
            Elsewhere("crates/babelqueue-redis/tests/conformance.rs")
        }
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
            Some(Status::Elsewhere(runner)) => {
                println!("  elsewhere {section} (scope {}): {runner}", info["scope"])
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
        assert!(!manifest_case_ids(&manifest, section).is_empty());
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

// ---------------------------------------------------------------------------------------------
// results.json
// ---------------------------------------------------------------------------------------------

/// The bindings this workspace carries, derived from its transport crates and never hand-listed: a
/// crate in `crates/` that maps to a binding counts once it ships a conformance runner
/// (`tests/conformance.rs`) for that binding's sections.
fn derive_bindings() -> Vec<String> {
    const TRANSPORT_CRATES: [(&str, &str); 4] = [
        ("babelqueue-redis", "redis"),
        ("babelqueue-rabbitmq", "amqp"),
        ("babelqueue-kafka", "kafka"),
        ("babelqueue-otel", "otel"),
    ];
    let crates_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("..");
    let mut bindings: Vec<String> = TRANSPORT_CRATES
        .iter()
        .filter(|(dir, _)| crates_dir.join(dir).join("tests/conformance.rs").is_file())
        .map(|(_, binding)| (*binding).to_owned())
        .collect();
    bindings.sort();
    bindings
}

/// Runs every in-scope section case by case, writes `results.json` when `BQ_CONFORMANCE_RESULTS`
/// names a path, and fails on a failed case, a missing section or case, or a document that violates
/// the results schema. The file is written first, so a failing run still leaves it behind.
#[test]
fn results_json() {
    let manifest = manifest();
    let version = fs::read_to_string(suite_dir().join("CONFORMANCE_VERSION"))
        .map(|v| v.trim().to_owned())
        .unwrap_or_else(|_| {
            manifest["conformance_version"]
                .as_str()
                .unwrap_or("")
                .to_owned()
        });
    let mut results = Results::new(
        "babelqueue-rust/babelqueue",
        env!("CARGO_PKG_VERSION"),
        version,
    );
    results.bindings = derive_bindings();
    let mut carried: BTreeSet<String> = results.bindings.iter().cloned().collect();
    carried.insert("core".to_owned());

    let mut problems = Vec::new();
    let sections = manifest["sections"].as_object().expect("manifest.sections");
    for (section, info) in sections {
        let scope = info["scope"].as_str().expect("scope");
        if !carried.contains(scope) {
            continue;
        }
        let Some(run) = core_runner(section) else {
            // A transport crate with a conformance runner of its own runs its sections and merges
            // them into the same results.json.
            if scope != "core" {
                continue;
            }
            problems.push(format!(
                "compliance gap: section {section:?} (scope {scope:?}) is in scope but has no runner"
            ));
            continue;
        };
        let outcomes = run();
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
            let result = if violations.is_empty() {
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

    if let Ok(path) = std::env::var("BQ_CONFORMANCE_RESULTS") {
        if !path.is_empty() {
            let path = std::path::Path::new(&path);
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
            let results = &merged;
            let cases: usize = results.sections.values().map(|s| s.len()).sum();
            println!(
                "wrote {}: {} sections, {cases} cases, bindings {:?}",
                path.display(),
                results.sections.len(),
                results.bindings
            );
        }
    }
    problems.extend(results.schema_violations());
    problems.extend(schema_drift(&results));
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}

/// Guards the in-code schema check against drifting from the vendored `results.schema.json`: the
/// document's members must be exactly the schema's required, closed set.
fn schema_drift(results: &Results) -> Vec<String> {
    let raw = fs::read(suite_dir().join("schema/results.schema.json")).expect("results schema");
    let schema: Value = serde_json::from_slice(&raw).expect("parse results schema");
    let doc = results.to_json();
    let doc = doc.as_object().expect("results document");
    let mut v = Vec::new();
    for required in schema["required"].as_array().expect("required") {
        let key = required.as_str().expect("required key");
        if !doc.contains_key(key) {
            v.push(format!("results.json lacks required member {key:?}"));
        }
    }
    let known = schema["properties"].as_object().expect("properties");
    for key in doc.keys() {
        if !known.contains_key(key) {
            v.push(format!(
                "results.json has member {key:?} the schema does not allow"
            ));
        }
    }
    if schema["additionalProperties"] != json!(false) {
        v.push("the results schema is no longer closed; revisit schema_violations".to_owned());
    }
    v
}
