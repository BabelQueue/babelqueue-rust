//! The transport-owned header frame of the legacy layout (ADR-0028).
//!
//! A Redis list value has no metadata channel, so out-of-band headers (a W3C `traceparent`, the
//! replay-bypass marker) ride in a small JSON frame that is not the wire envelope:
//!
//! ```text
//! {"__bq_frame":1,"headers":{"traceparent":"00-..."},"body":"<raw wire envelope>"}
//! ```
//!
//! The frozen envelope never carries `__bq_frame`, so its presence tells a frame from a bare
//! envelope. The frame is written only when there are headers; a plain publish stores the bare
//! envelope byte for byte. The zset layout forbids the frame (it would break Laravel workers and
//! the pop script's `cjson` decode), so headers are dropped there.

use std::collections::HashMap;

use serde_json::{Map, Value, json};

const SENTINEL: &[u8] = b"\"__bq_frame\"";

/// The value to push for `body` and `headers`: the body verbatim when no header survives (blank
/// keys and blank values are dropped), the frame otherwise. `None` when headers are present but
/// the body is not UTF-8 and so cannot ride inside a JSON string.
pub(crate) fn frame_value(body: &[u8], headers: &HashMap<String, String>) -> Option<Vec<u8>> {
    let clean: Map<String, Value> = headers
        .iter()
        .filter(|(k, v)| !k.is_empty() && !v.is_empty())
        .map(|(k, v)| (k.clone(), Value::String(v.clone())))
        .collect();
    if clean.is_empty() {
        return Some(body.to_vec());
    }
    let body = std::str::from_utf8(body).ok()?;
    serde_json::to_vec(&json!({"__bq_frame": 1, "headers": clean, "body": body})).ok()
}

/// Interprets a stored list value: a frame yields its body and headers, anything else (a bare
/// envelope, a non-JSON value, JSON without the sentinel) is the body with no headers, so queues
/// written by an older version consume unchanged.
pub(crate) fn unframe(value: &[u8]) -> (Vec<u8>, HashMap<String, String>) {
    if value.first() != Some(&b'{') || !value.windows(SENTINEL.len()).any(|w| w == SENTINEL) {
        return (value.to_vec(), HashMap::new());
    }
    let Ok(Value::Object(frame)) = serde_json::from_slice::<Value>(value) else {
        return (value.to_vec(), HashMap::new());
    };
    let is_frame = frame
        .get("__bq_frame")
        .and_then(Value::as_f64)
        .is_some_and(|v| v != 0.0);
    let Some(Value::String(body)) = frame.get("body").filter(|_| is_frame) else {
        return (value.to_vec(), HashMap::new());
    };
    let headers = frame
        .get("headers")
        .and_then(Value::as_object)
        .map(|h| {
            h.iter()
                .filter_map(|(k, v)| Some((k.clone(), v.as_str()?.to_owned())))
                .filter(|(k, v)| !k.is_empty() && !v.is_empty())
                .collect()
        })
        .unwrap_or_default();
    (body.clone().into_bytes(), headers)
}

#[cfg(test)]
mod tests {
    use super::*;

    const ENVELOPE: &[u8] =
        br#"{"job":"urn:acme:a","trace_id":"t","data":{},"meta":{},"attempts":0}"#;

    fn headers(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect()
    }

    #[test]
    fn no_headers_stores_the_bare_envelope_byte_for_byte() {
        assert_eq!(frame_value(ENVELOPE, &HashMap::new()).unwrap(), ENVELOPE);
        let blank = headers(&[("", "x"), ("k", "")]);
        assert_eq!(frame_value(ENVELOPE, &blank).unwrap(), ENVELOPE);
    }

    #[test]
    fn headers_round_trip_through_a_frame() {
        let h = headers(&[("traceparent", "00-aa-bb-01")]);
        let stored = frame_value(ENVELOPE, &h).unwrap();
        assert!(stored.starts_with(b"{\"__bq_frame\":1"));
        let (body, got) = unframe(&stored);
        assert_eq!(body, ENVELOPE);
        assert_eq!(got, h);
    }

    #[test]
    fn a_bare_envelope_is_not_a_frame() {
        let (body, h) = unframe(ENVELOPE);
        assert_eq!(body, ENVELOPE);
        assert!(h.is_empty());
    }

    #[test]
    fn values_that_only_look_like_frames_stay_bare() {
        for value in [
            br#"{"__bq_frame":0,"body":"x"}"#.as_slice(),
            br#"{"__bq_frame":1}"#,
            br#"{"__bq_frame":1,"body":7}"#,
            br#"{"__bq_frame": not json"#,
            b"plain text",
            b"",
        ] {
            let (body, h) = unframe(value);
            assert_eq!(body, value, "{}", String::from_utf8_lossy(value));
            assert!(h.is_empty());
        }
    }

    #[test]
    fn a_frame_without_headers_has_an_empty_header_map() {
        let (body, h) = unframe(br#"{"__bq_frame":1,"body":"{}"}"#);
        assert_eq!(body, b"{}");
        assert!(h.is_empty());
    }

    #[test]
    fn headers_cannot_ride_with_a_non_utf8_body() {
        let h = headers(&[("k", "v")]);
        assert!(frame_value(&[0xff, 0xfe], &h).is_none());
        assert_eq!(
            frame_value(&[0xff, 0xfe], &HashMap::new()).unwrap(),
            vec![0xff, 0xfe]
        );
    }
}
