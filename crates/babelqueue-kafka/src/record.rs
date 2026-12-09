//! The Kafka record of the binding (broker-bindings section 6), as plain data: how an envelope
//! becomes a record, how a consumed record becomes a delivery, and which retry tier a record goes
//! to. Nothing here touches the client or the broker, so the whole contract is unit-testable.

use std::collections::HashMap;
use std::time::Duration;

use babelqueue::{
    SCHEMA_VERSION, UNSUPPORTED_SCHEMA_ROUTE_PREFIX, decode, truncate_declared_version,
};

use crate::error::UsageError;

pub(crate) const HEADER_JOB: &str = "bq-job";
pub(crate) const HEADER_TRACE_ID: &str = "bq-trace-id";
pub(crate) const HEADER_MESSAGE_ID: &str = "bq-message-id";
pub(crate) const HEADER_SCHEMA_VERSION: &str = "bq-schema-version";
pub(crate) const HEADER_SOURCE_LANG: &str = "bq-source-lang";
pub(crate) const HEADER_ATTEMPTS: &str = "bq-attempts";
pub(crate) const HEADER_DELAY: &str = "bq-delay";
pub(crate) const HEADER_ORIGINAL_TOPIC: &str = "bq-original-topic";

/// The record headers the transport owns (section 6.3 and 6.4). They are never accepted from, nor
/// surfaced as, out-of-band transport headers: an out-of-band header of the same name never wins.
const CONTRACT_HEADERS: [&str; 8] = [
    HEADER_JOB,
    HEADER_TRACE_ID,
    HEADER_MESSAGE_ID,
    HEADER_SCHEMA_VERSION,
    HEADER_SOURCE_LANG,
    HEADER_ATTEMPTS,
    HEADER_DELAY,
    HEADER_ORIGINAL_TOPIC,
];

pub(crate) type Headers = Vec<(String, Vec<u8>)>;

/// Headers of a record to write. A value of `None` is a header carried with a null value, which a
/// re-inject must not turn into an empty one (section 6.4).
pub(crate) type OutHeaders = Vec<(String, Option<Vec<u8>>)>;

/// A record to write: what the producer is given.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct OutRecord {
    pub(crate) topic: String,
    /// `None` is a null key; `Some(empty)` is an empty key. Both are kept as they are.
    pub(crate) key: Option<Vec<u8>>,
    /// `None` is a null value (a tombstone), carried as such by the re-inject consumer.
    pub(crate) payload: Option<Vec<u8>>,
    pub(crate) headers: OutHeaders,
    /// `CreateTime` in Unix milliseconds.
    pub(crate) timestamp_ms: Option<i64>,
}

/// A consumed record, owned (the client's borrowed message cannot outlive its poll).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct InRecord {
    pub(crate) topic: String,
    pub(crate) partition: i32,
    pub(crate) offset: i64,
    pub(crate) timestamp_ms: Option<i64>,
    pub(crate) key: Option<Vec<u8>>,
    /// `None` is a null value (a tombstone), which is not an envelope.
    pub(crate) value: Option<Vec<u8>>,
    /// A header value is `None` when the record carries the key with a null value.
    pub(crate) headers: Vec<(String, Option<Vec<u8>>)>,
}

fn is_blank_ascii(bytes: &[u8]) -> bool {
    bytes
        .iter()
        .all(|b| matches!(b, b' ' | b'\t' | b'\n' | 0x0b | 0x0c | b'\r'))
}

fn some_values(headers: Headers) -> OutHeaders {
    headers.into_iter().map(|(k, v)| (k, Some(v))).collect()
}

/// Whether a failed message may be retried through the work topic: its body is an envelope this SDK
/// reads. A body that does not decode, or whose `meta.schema_version` is not supported, is poison
/// (message-envelope section 8 rule 2): it is never retried and with no dead-letter topic it is
/// dropped at once (section 6.5, ADR-0044 `dead_letter_disabled`), whether or not a record header
/// told the consumer so first (a producer that is not BabelQueue sets none).
pub(crate) fn is_retryable(body: &[u8]) -> bool {
    decode(body).is_ok_and(|d| d.envelope().meta().schema_version() == i64::from(SCHEMA_VERSION))
}

/// The section 6.3 projection of `body`: the `bq-` headers and the record timestamp
/// (`meta.created_at`, Unix milliseconds). A body that is not an envelope (a poison body on its way
/// to a dead-letter topic) has neither.
pub(crate) fn projection(body: &[u8]) -> (Headers, Option<i64>) {
    let Ok(decoded) = decode(body) else {
        return (Vec::new(), None);
    };
    let envelope = decoded.envelope();
    let mut headers = Headers::with_capacity(6);
    let mut add = |key: &str, value: &str| {
        if !value.is_empty() {
            headers.push((key.to_owned(), value.as_bytes().to_vec()));
        }
    };
    add(HEADER_JOB, envelope.job());
    add(HEADER_TRACE_ID, envelope.trace_id());
    add(HEADER_MESSAGE_ID, envelope.meta().id());
    if envelope.meta().schema_version() != 0 {
        add(
            HEADER_SCHEMA_VERSION,
            &envelope.meta().schema_version().to_string(),
        );
    }
    add(HEADER_SOURCE_LANG, envelope.meta().lang());
    add(HEADER_ATTEMPTS, &envelope.attempts().to_string());
    let created = envelope.meta().created_at();
    (headers, (created > 0).then_some(created))
}

/// Appends the out-of-band headers (a W3C `traceparent`, the replay-bypass marker) to `dst`, in key
/// order so the record is deterministic. Blank keys and values, every contract header name (a `bq-`
/// header always wins a collision) and a key `dst` already carries are skipped.
pub(crate) fn append_out_of_band(dst: &mut Headers, extra: &HashMap<String, String>) {
    let mut keys: Vec<&String> = extra
        .iter()
        .filter(|(key, value)| {
            !key.is_empty() && !value.is_empty() && !CONTRACT_HEADERS.contains(&key.as_str())
        })
        .map(|(key, _)| key)
        .collect();
    keys.sort();
    for key in keys {
        if !dst.iter().any(|(existing, _)| existing == key) {
            dst.push((key.clone(), extra[key].as_bytes().to_vec()));
        }
    }
}

/// The record of a plain publish of `body` to `topic`: the projection, then `extra`.
pub(crate) fn publish_record(
    topic: String,
    body: &[u8],
    key: Option<Vec<u8>>,
    extra: &HashMap<String, String>,
    now_ms: i64,
) -> OutRecord {
    let (mut headers, created) = projection(body);
    append_out_of_band(&mut headers, extra);
    OutRecord {
        topic,
        key,
        payload: Some(body.to_vec()),
        headers: some_values(headers),
        timestamp_ms: created.or(Some(now_ms)).filter(|ms| *ms > 0),
    }
}

// ----- retry tiers (sections 6.4 and 6.5) --------------------------------------------------------

/// The retry topic of the 1-based tier `n` of `topic`: `<topic>.retry.<n>` (section 6.4). `n` is a
/// tier index, never a delay.
#[must_use]
pub fn retry_topic(topic: &str, n: usize) -> String {
    format!("{topic}.retry.{n}")
}

/// The tier a release or retry of a record that already has `attempts_before` attempts goes to
/// (section 6.5): `n = min(attempts_before, N - 1) + 1` of the `N` tiers, so the last tier is kept
/// once they run out. `None` when no tier is configured.
pub(crate) fn tier_for_attempts(
    tiers: &[Duration],
    attempts_before: u64,
) -> Option<(usize, Duration)> {
    let last = tiers.len().checked_sub(1)?;
    let index = usize::try_from(attempts_before).map_or(last, |n| n.min(last));
    Some((index + 1, tiers[index]))
}

/// The tier a delay of `delay` goes to (section 6.4): the smallest tier at least as long as the
/// delay. A delay above the largest tier, or any delay with no tier configured, is an error: there
/// is no clamp.
pub(crate) fn tier_for_delay(
    tiers: &[Duration],
    delay: Duration,
) -> Result<(usize, Duration), UsageError> {
    let Some(largest) = tiers.last() else {
        return Err(UsageError::RetryTiersRequired);
    };
    tiers
        .iter()
        .position(|tier| *tier >= delay)
        .map(|index| (index + 1, tiers[index]))
        .ok_or(UsageError::DelayExceedsTiers {
            delay_ms: delay.as_millis(),
            largest_ms: largest.as_millis(),
        })
}

/// What a retry republish wrote, for the caller and the tests.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RetryPlan {
    pub(crate) tier_index: usize,
    pub(crate) tier: Duration,
    pub(crate) body_attempts: u64,
}

/// The record of a retry or release republish of the consumed record whose body is `body` (section
/// 6.5): the body with `attempts + 1` (unknown keys kept, ADR-0031) on the tier topic
/// `<work_topic>.retry.<n>`, `bq-attempts` = `attempts + 1`, `bq-delay` = the tier in milliseconds,
/// `bq-original-topic` = the work topic, the consumed record's key byte for byte and the
/// out-of-band headers of the consumed record. Its timestamp is `now_ms`: the re-inject consumer
/// starts the wait there, so a retry of an old message must not look as if its tier had elapsed.
pub(crate) fn retry_record(
    work_topic: &str,
    tiers: &[Duration],
    body: &[u8],
    key: Option<&[u8]>,
    out_of_band: &HashMap<String, String>,
    now_ms: i64,
) -> Result<(OutRecord, RetryPlan), UsageError> {
    if !is_retryable(body) {
        return Err(UsageError::UndecodableBody);
    }
    let mut envelope = match decode(body) {
        Ok(decoded) => decoded.into_envelope(),
        Err(_) => return Err(UsageError::UndecodableBody),
    };
    let (tier_index, tier) =
        tier_for_attempts(tiers, envelope.attempts()).ok_or(UsageError::RetryTiersRequired)?;
    let body_attempts = envelope.attempts().saturating_add(1);
    envelope.set_attempts(body_attempts);
    let next = envelope.encode().map_err(|_| UsageError::UndecodableBody)?;
    let mut record = delayed_record(
        retry_topic(work_topic, tier_index),
        work_topic,
        &next,
        key,
        tier.as_millis(),
        now_ms,
    );
    let mut extra = Headers::new();
    append_out_of_band(&mut extra, out_of_band);
    record.headers.extend(some_values(extra));
    Ok((
        record,
        RetryPlan {
            tier_index,
            tier,
            body_attempts,
        },
    ))
}

/// The record of a delayed publish of `body` (section 6.4): on the smallest tier topic that covers
/// `delay`, `bq-delay` = the requested delay, `bq-original-topic` = the work topic.
pub(crate) fn delayed_publish_record(
    work_topic: &str,
    tiers: &[Duration],
    body: &[u8],
    delay: Duration,
    now_ms: i64,
) -> Result<OutRecord, UsageError> {
    let (tier_index, _) = tier_for_delay(tiers, delay)?;
    Ok(delayed_record(
        retry_topic(work_topic, tier_index),
        work_topic,
        body,
        None,
        delay.as_millis(),
        now_ms,
    ))
}

fn delayed_record(
    topic: String,
    work_topic: &str,
    body: &[u8],
    key: Option<&[u8]>,
    delay_ms: u128,
    now_ms: i64,
) -> OutRecord {
    let (mut headers, _) = projection(body);
    headers.push((HEADER_DELAY.to_owned(), delay_ms.to_string().into_bytes()));
    headers.push((
        HEADER_ORIGINAL_TOPIC.to_owned(),
        work_topic.as_bytes().to_vec(),
    ));
    OutRecord {
        topic,
        key: key.map(<[u8]>::to_vec),
        payload: Some(body.to_vec()),
        headers: some_values(headers),
        timestamp_ms: Some(now_ms),
    }
}

/// The record the re-inject consumer writes for the retry-topic record `record` (section 6.4): the
/// value and the key byte for byte (a null value stays null, a null key stays null), every header
/// but `bq-delay` and `bq-original-topic` unchanged (a header with a null value keeps its null),
/// addressed to `bq-original-topic` (the retry topic's name without its `.retry.<n>` suffix when the
/// header is missing).
pub(crate) fn reinject_record(record: &InRecord) -> OutRecord {
    let mut target = None;
    let mut headers = OutHeaders::with_capacity(record.headers.len());
    for (key, value) in &record.headers {
        match key.as_str() {
            HEADER_ORIGINAL_TOPIC => {
                if target.is_none() {
                    target = value
                        .as_deref()
                        .filter(|v| !v.is_empty())
                        .map(|v| String::from_utf8_lossy(v).into_owned());
                }
            }
            HEADER_DELAY => {}
            _ => headers.push((key.clone(), value.clone())),
        }
    }
    OutRecord {
        topic: target.unwrap_or_else(|| strip_retry_suffix(&record.topic)),
        key: record.key.clone(),
        payload: record.value.clone(),
        headers,
        timestamp_ms: None,
    }
}

/// `orders.retry.2` -> `orders`; a name without a `.retry.<digits>` suffix is returned as it is.
pub(crate) fn strip_retry_suffix(topic: &str) -> String {
    if let Some(at) = topic.rfind(".retry.") {
        let tail = &topic[at + ".retry.".len()..];
        if !tail.is_empty() && tail.bytes().all(|b| b.is_ascii_digit()) {
            return topic[..at].to_owned();
        }
    }
    topic.to_owned()
}

// ----- consume (sections 6.3, 6.5 and 6.7) ------------------------------------------------------

/// The first header named `name`. `Some(None)` is a header present with a null value.
pub(crate) fn header<'a>(
    headers: &'a [(String, Option<Vec<u8>>)],
    name: &str,
) -> Option<Option<&'a [u8]>> {
    headers
        .iter()
        .find(|(key, _)| key == name)
        .map(|(_, value)| value.as_deref())
}

/// The section 6.7 version gate on the `bq-schema-version` header, read before the body is
/// decoded. An absent header, a null value and a blank value (empty or ASCII whitespace only: the
/// same set in every SDK) fall through to the normal decode path; any other value is compared
/// as-is, never trimmed, and anything but exactly `1` is rejected. Returns the rejected value.
pub(crate) fn unsupported_schema_version(headers: &[(String, Option<Vec<u8>>)]) -> Option<String> {
    let value = header(headers, HEADER_SCHEMA_VERSION)??;
    if is_blank_ascii(value) || value == b"1" {
        return None;
    }
    Some(String::from_utf8_lossy(value).into_owned())
}

/// The reserved route of a version-gated delivery: the core's prefix and the rejected version,
/// capped and query-escaped. No handler owns it and the runtime dead-letters the delivery without
/// decoding it.
pub(crate) fn unsupported_schema_route(version: &str) -> String {
    let capped = truncate_declared_version(version);
    let mut route = String::from(UNSUPPORTED_SCHEMA_ROUTE_PREFIX);
    for byte in capped.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                route.push(char::from(byte));
            }
            b' ' => route.push('+'),
            other => route.push_str(&format!("%{other:02X}")),
        }
    }
    route
}

/// The `bq-attempts` header as a number: the first one, a non-negative decimal. A null, blank or
/// unparsable value is no header at all (the body's own `attempts` then decides).
pub(crate) fn header_attempts(headers: &[(String, Option<Vec<u8>>)]) -> Option<u64> {
    let value = header(headers, HEADER_ATTEMPTS)??;
    std::str::from_utf8(value).ok()?.trim().parse::<u64>().ok()
}

/// The body with `attempts` set to the authoritative `bq-attempts` header (section 6.5: Kafka has
/// no delivery count, so the header is THE counter and the body's own `attempts` is only the
/// fallback for a record without it). It is an override, not a maximum. The body is returned byte
/// for byte unless the two differ; a body that does not decode is returned untouched (it is poison
/// and is dead-lettered as it came).
pub(crate) fn reconcile_attempts(body: &[u8], header_attempts: Option<u64>) -> Vec<u8> {
    let Some(attempts) = header_attempts else {
        return body.to_vec();
    };
    let Ok(decoded) = decode(body) else {
        return body.to_vec();
    };
    let mut envelope = decoded.into_envelope();
    if envelope.attempts() == attempts {
        return body.to_vec();
    }
    envelope.set_attempts(attempts);
    envelope.encode().unwrap_or_else(|_| body.to_vec())
}

/// The out-of-band headers of a consumed record, as the runtime reads them: every header that is
/// not a contract header, the first of each key, with a UTF-8 value that is not empty.
pub(crate) fn out_of_band(headers: &[(String, Option<Vec<u8>>)]) -> HashMap<String, String> {
    let mut out = HashMap::new();
    for (key, value) in headers {
        if key.is_empty() || CONTRACT_HEADERS.contains(&key.as_str()) || out.contains_key(key) {
            continue;
        }
        if let Some(text) = value
            .as_deref()
            .filter(|v| !v.is_empty())
            .and_then(|v| std::str::from_utf8(v).ok())
        {
            out.insert(key.clone(), text.to_owned());
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    const ENVELOPE: &[u8] = br#"{"job":"urn:acme:a","trace_id":"t-1","data":{"a":1},"meta":{"id":"i-1","queue":"q","lang":"php","schema_version":1,"created_at":1749132727000},"attempts":2}"#;
    const TIERS: [Duration; 3] = [
        Duration::from_millis(5_000),
        Duration::from_millis(30_000),
        Duration::from_millis(300_000),
    ];

    fn text(headers: &Headers, key: &str) -> Option<String> {
        headers
            .iter()
            .find(|(k, _)| k == key)
            .map(|(_, v)| String::from_utf8(v.clone()).unwrap())
    }

    fn otext(headers: &OutHeaders, key: &str) -> Option<String> {
        headers
            .iter()
            .find(|(k, _)| k == key)
            .and_then(|(_, v)| v.clone())
            .map(|v| String::from_utf8(v).unwrap())
    }

    fn in_headers(pairs: &[(&str, Option<&str>)]) -> Vec<(String, Option<Vec<u8>>)> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), v.map(|v| v.as_bytes().to_vec())))
            .collect()
    }

    #[test]
    fn the_projection_carries_the_six_contract_headers_and_the_created_at_timestamp() {
        let (headers, created) = projection(ENVELOPE);
        assert_eq!(text(&headers, HEADER_JOB).as_deref(), Some("urn:acme:a"));
        assert_eq!(text(&headers, HEADER_TRACE_ID).as_deref(), Some("t-1"));
        assert_eq!(text(&headers, HEADER_MESSAGE_ID).as_deref(), Some("i-1"));
        assert_eq!(text(&headers, HEADER_SCHEMA_VERSION).as_deref(), Some("1"));
        assert_eq!(text(&headers, HEADER_SOURCE_LANG).as_deref(), Some("php"));
        assert_eq!(text(&headers, HEADER_ATTEMPTS).as_deref(), Some("2"));
        assert_eq!(headers.len(), 6);
        assert_eq!(created, Some(1_749_132_727_000));
    }

    #[test]
    fn a_body_that_is_not_an_envelope_has_no_projection() {
        let (headers, created) = projection(b"not json");
        assert!(headers.is_empty());
        assert_eq!(created, None);
    }

    #[test]
    fn a_contract_header_wins_a_collision_and_blank_entries_are_skipped() {
        let extra = HashMap::from([
            ("bq-attempts".to_owned(), "99".to_owned()),
            ("bq-delay".to_owned(), "5".to_owned()),
            ("traceparent".to_owned(), "00-a-b-01".to_owned()),
            (String::new(), "v".to_owned()),
            ("blank".to_owned(), String::new()),
        ]);
        let record = publish_record("orders".to_owned(), ENVELOPE, None, &extra, 5);
        assert_eq!(
            otext(&record.headers, HEADER_ATTEMPTS).as_deref(),
            Some("2")
        );
        assert!(otext(&record.headers, HEADER_DELAY).is_none());
        assert_eq!(
            otext(&record.headers, "traceparent").as_deref(),
            Some("00-a-b-01")
        );
        assert_eq!(record.headers.len(), 7);
        assert_eq!(record.timestamp_ms, Some(1_749_132_727_000));
    }

    #[test]
    fn the_timestamp_of_a_non_envelope_is_the_publish_time() {
        let record = publish_record("dlq".to_owned(), b"raw", None, &HashMap::new(), 1234);
        assert_eq!(record.timestamp_ms, Some(1234));
        assert!(record.headers.is_empty());
    }

    #[test]
    fn the_retry_tier_follows_the_attempt_count_and_stays_on_the_last() {
        let n = |attempts| tier_for_attempts(&TIERS, attempts).map(|(n, _)| n);
        assert_eq!(n(0), Some(1));
        assert_eq!(n(1), Some(2));
        assert_eq!(n(2), Some(3));
        assert_eq!(n(3), Some(3));
        assert_eq!(n(u64::MAX), Some(3));
        assert_eq!(tier_for_attempts(&[], 0), None);
    }

    #[test]
    fn the_delay_tier_is_the_smallest_that_covers_the_delay_and_never_clamps() {
        let ms = |ms| tier_for_delay(&TIERS, Duration::from_millis(ms)).map(|(n, _)| n);
        assert_eq!(ms(1), Ok(1));
        assert_eq!(ms(5_000), Ok(1));
        assert_eq!(ms(5_001), Ok(2));
        assert_eq!(ms(300_000), Ok(3));
        assert_eq!(
            ms(300_001),
            Err(UsageError::DelayExceedsTiers {
                delay_ms: 300_001,
                largest_ms: 300_000
            })
        );
        assert_eq!(
            tier_for_delay(&[], Duration::from_millis(1)),
            Err(UsageError::RetryTiersRequired)
        );
    }

    #[test]
    fn a_retry_record_bumps_attempts_and_carries_the_key_and_the_out_of_band_headers() {
        let extra = HashMap::from([("traceparent".to_owned(), "00-a-b-01".to_owned())]);
        let (record, plan) =
            retry_record("orders", &TIERS, ENVELOPE, Some(b"customer-1"), &extra, 42).unwrap();
        assert_eq!(record.topic, "orders.retry.3");
        assert_eq!(plan.tier_index, 3);
        assert_eq!(plan.body_attempts, 3);
        assert_eq!(record.key.as_deref(), Some(&b"customer-1"[..]));
        assert_eq!(
            otext(&record.headers, HEADER_ATTEMPTS).as_deref(),
            Some("3")
        );
        assert_eq!(
            otext(&record.headers, HEADER_DELAY).as_deref(),
            Some("300000")
        );
        assert_eq!(
            otext(&record.headers, HEADER_ORIGINAL_TOPIC).as_deref(),
            Some("orders")
        );
        assert_eq!(
            otext(&record.headers, "traceparent").as_deref(),
            Some("00-a-b-01")
        );
        assert_eq!(record.timestamp_ms, Some(42));
        let body: serde_json::Value =
            serde_json::from_slice(record.payload.as_deref().unwrap()).unwrap();
        assert_eq!(body["attempts"], 3);
        assert_eq!(body["data"], serde_json::json!({"a": 1}));
    }

    #[test]
    fn a_retry_without_tiers_or_without_an_envelope_is_an_error() {
        assert_eq!(
            retry_record("orders", &[], ENVELOPE, None, &HashMap::new(), 1).unwrap_err(),
            UsageError::RetryTiersRequired
        );
        assert_eq!(
            retry_record("orders", &TIERS, b"nope", None, &HashMap::new(), 1).unwrap_err(),
            UsageError::UndecodableBody
        );
    }

    #[test]
    fn a_null_key_stays_null_and_an_empty_key_stays_empty() {
        let none = retry_record("o", &TIERS, ENVELOPE, None, &HashMap::new(), 1)
            .unwrap()
            .0;
        assert_eq!(none.key, None);
        let empty = retry_record("o", &TIERS, ENVELOPE, Some(b""), &HashMap::new(), 1)
            .unwrap()
            .0;
        assert_eq!(empty.key, Some(Vec::new()));
    }

    #[test]
    fn a_delayed_publish_records_the_requested_delay_not_the_tier() {
        let record =
            delayed_publish_record("orders", &TIERS, ENVELOPE, Duration::from_millis(5_001), 9)
                .unwrap();
        assert_eq!(record.topic, "orders.retry.2");
        assert_eq!(
            otext(&record.headers, HEADER_DELAY).as_deref(),
            Some("5001")
        );
        assert_eq!(
            otext(&record.headers, HEADER_ATTEMPTS).as_deref(),
            Some("2")
        );
        assert_eq!(record.payload.as_deref(), Some(ENVELOPE));
    }

    #[test]
    fn the_re_inject_record_keeps_value_key_and_headers_but_two() {
        let record = InRecord {
            topic: "orders.retry.1".to_owned(),
            partition: 0,
            offset: 3,
            timestamp_ms: Some(1),
            key: Some(b"k".to_vec()),
            value: Some(ENVELOPE.to_vec()),
            headers: in_headers(&[
                ("bq-job", Some("urn:acme:a")),
                ("bq-delay", Some("5000")),
                ("bq-original-topic", Some("bq.orders")),
                ("traceparent", Some("00-a-b-01")),
                ("null-header", None),
            ]),
        };
        let out = reinject_record(&record);
        assert_eq!(out.topic, "bq.orders");
        assert_eq!(out.key.as_deref(), Some(&b"k"[..]));
        assert_eq!(out.payload.as_deref(), Some(ENVELOPE));
        let keys: Vec<&str> = out.headers.iter().map(|(k, _)| k.as_str()).collect();
        assert_eq!(keys, ["bq-job", "traceparent", "null-header"]);
        assert_eq!(
            out.headers[2].1, None,
            "a header with a null value keeps its null"
        );
    }

    #[test]
    fn the_re_inject_record_keeps_a_null_value_and_a_null_key_null() {
        let record = InRecord {
            topic: "orders.retry.1".to_owned(),
            partition: 0,
            offset: 0,
            timestamp_ms: None,
            key: None,
            value: None,
            headers: in_headers(&[
                ("bq-original-topic", Some("orders")),
                ("x-tenant", Some("")),
            ]),
        };
        let out = reinject_record(&record);
        assert_eq!(out.topic, "orders");
        assert_eq!(out.payload, None, "a tombstone stays a tombstone");
        assert_eq!(out.key, None);
        assert_eq!(out.headers, vec![("x-tenant".to_owned(), Some(Vec::new()))]);
    }

    /// A body this SDK cannot read is poison, never retried through the work topic, however it
    /// arrived (here: no `bq-*` header told the consumer so).
    #[test]
    fn a_body_with_an_unsupported_schema_version_is_not_retryable() {
        let v2 = String::from_utf8(ENVELOPE.to_vec())
            .unwrap()
            .replace(r#""schema_version":1"#, r#""schema_version":2"#);
        assert!(is_retryable(ENVELOPE));
        assert!(!is_retryable(v2.as_bytes()));
        assert!(!is_retryable(b"not json"));
        let no_version = String::from_utf8(ENVELOPE.to_vec())
            .unwrap()
            .replace(r#""schema_version":1,"#, "");
        assert!(!is_retryable(no_version.as_bytes()));
        assert_eq!(
            retry_record("orders", &TIERS, v2.as_bytes(), None, &HashMap::new(), 1).unwrap_err(),
            UsageError::UndecodableBody
        );
    }

    #[test]
    fn the_re_inject_target_falls_back_to_the_topic_without_its_retry_suffix() {
        assert_eq!(strip_retry_suffix("orders.retry.2"), "orders");
        assert_eq!(strip_retry_suffix("orders.v2.retry.12"), "orders.v2");
        assert_eq!(strip_retry_suffix("orders.retry.x"), "orders.retry.x");
        assert_eq!(strip_retry_suffix("orders"), "orders");
    }

    #[test]
    fn the_version_gate_compares_as_is_and_treats_blank_and_null_as_absent() {
        let gate = |value: Option<Option<&str>>| {
            let headers = value
                .map(|v| in_headers(&[(HEADER_SCHEMA_VERSION, v)]))
                .unwrap_or_default();
            unsupported_schema_version(&headers)
        };
        assert_eq!(gate(None), None);
        assert_eq!(gate(Some(None)), None);
        assert_eq!(gate(Some(Some("1"))), None);
        assert_eq!(gate(Some(Some(""))), None);
        assert_eq!(gate(Some(Some(" \t\n\u{b}\u{c}\r"))), None);
        assert_eq!(gate(Some(Some("2"))), Some("2".to_owned()));
        assert_eq!(gate(Some(Some("01"))), Some("01".to_owned()));
        assert_eq!(gate(Some(Some(" 1"))), Some(" 1".to_owned()));
        assert_eq!(gate(Some(Some("\u{a0}"))), Some("\u{a0}".to_owned()));
        assert_eq!(gate(Some(Some("\u{feff}"))), Some("\u{feff}".to_owned()));
    }

    #[test]
    fn the_unsupported_route_is_escaped_and_capped() {
        assert_eq!(
            unsupported_schema_route("2"),
            format!("{UNSUPPORTED_SCHEMA_ROUTE_PREFIX}2")
        );
        assert!(unsupported_schema_route("a b/\u{a0}").ends_with("a+b%2F%C2%A0"));
        let long = "9".repeat(100);
        assert!(unsupported_schema_route(&long).ends_with(&format!("{}...", "9".repeat(64))));
    }

    #[test]
    fn the_header_is_the_authoritative_attempt_count_even_when_lower() {
        let attempts = |body_attempts: u64, header: Option<u64>| -> u64 {
            let body = format!(
                r#"{{"job":"urn:acme:a","trace_id":"t","data":{{}},"meta":{{"id":"i","queue":"q","lang":"php","schema_version":1,"created_at":1}},"attempts":{body_attempts}}}"#
            );
            let out = reconcile_attempts(body.as_bytes(), header);
            let value: serde_json::Value = serde_json::from_slice(&out).unwrap();
            value["attempts"].as_u64().unwrap()
        };
        assert_eq!(attempts(0, Some(0)), 0);
        assert_eq!(attempts(0, Some(2)), 2);
        assert_eq!(attempts(3, None), 3);
        assert_eq!(attempts(5, Some(1)), 1);
        assert_eq!(attempts(1, Some(4)), 4);
    }

    #[test]
    fn a_matching_or_missing_header_leaves_the_body_byte_for_byte() {
        assert_eq!(reconcile_attempts(ENVELOPE, Some(2)), ENVELOPE);
        assert_eq!(reconcile_attempts(ENVELOPE, None), ENVELOPE);
        assert_eq!(reconcile_attempts(b"not json", Some(4)), b"not json");
    }

    #[test]
    fn an_unparsable_attempts_header_is_no_header() {
        let h = |v: Option<&str>| header_attempts(&in_headers(&[(HEADER_ATTEMPTS, v)]));
        assert_eq!(h(Some("3")), Some(3));
        assert_eq!(h(Some("x")), None);
        assert_eq!(h(Some("-1")), None);
        assert_eq!(h(None), None);
        assert_eq!(header_attempts(&[]), None);
    }

    #[test]
    fn out_of_band_headers_exclude_the_contract_ones() {
        let oob = out_of_band(&in_headers(&[
            ("bq-job", Some("urn:acme:a")),
            ("bq-delay", Some("5")),
            ("traceparent", Some("00-a-b-01")),
            ("traceparent", Some("second")),
            ("empty", Some("")),
            ("null", None),
        ]));
        assert_eq!(oob.len(), 1);
        assert_eq!(oob["traceparent"], "00-a-b-01");
    }
}
