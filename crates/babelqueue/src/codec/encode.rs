//! The producer side: [`make`], the `meta` write API and [`Envelope::encode`].

use std::io::Write as _;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::Serialize;
use serde_json::value::RawValue;

use super::strict::serialize_strict;
use crate::envelope::{DeadLetter, Envelope, Meta, RawMember, trim_ascii};
use crate::error::EncodeError;
use crate::uuid::uuid_v4;
use crate::{SCHEMA_VERSION, SOURCE_LANG};

/// Core `meta` keys; an extension entry may not reuse them (ADR-0031 (b)).
pub(crate) const CORE_META_KEYS: [&str; 5] =
    ["id", "queue", "lang", "schema_version", "created_at"];
/// Top-level keys the frame writes itself.
const CORE_TOP_KEYS: [&str; 6] = ["job", "trace_id", "data", "meta", "attempts", "dead_letter"];
/// Forbidden top-level keys (message-envelope.md section 10). `urn` is forbidden as a producer
/// field and is handled with them.
pub(crate) const FORBIDDEN_TOP_KEYS: [&str; 2] = ["timestamp", "urn"];
/// Forbidden `meta` keys (message-envelope.md section 10).
pub(crate) const FORBIDDEN_META_KEYS: [&str; 4] = ["max_retries", "attempts", "source", "ts"];

/// Options of [`make`]: the queue name, a trace to continue and the `meta` extension entries.
///
/// ```
/// use babelqueue::MakeOptions;
///
/// let opts = MakeOptions::new()
///     .queue("orders")
///     .trace_id("7b3f9c2a-e41d-4f88-9b2a-1c0d5e6f7a8b")
///     .meta("vendor_flag", &true);
/// # let _ = opts;
/// ```
#[derive(Debug)]
pub struct MakeOptions {
    queue: String,
    trace_id: Option<String>,
    meta: Vec<RawMember>,
    /// The first rejected `meta` entry; surfaced by [`make`], like Go's `WithMeta`.
    meta_error: Option<EncodeError>,
}

impl Default for MakeOptions {
    fn default() -> Self {
        Self {
            queue: "default".to_owned(),
            trace_id: None,
            meta: Vec::new(),
            meta_error: None,
        }
    }
}

impl MakeOptions {
    /// Default options: queue `default`, a fresh trace id, no `meta` extensions.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the logical queue name recorded in `meta.queue` (default `default`).
    #[must_use]
    pub fn queue(mut self, queue: impl Into<String>) -> Self {
        self.queue = queue.into();
        self
    }

    /// Continues an existing trace: the id is trimmed with the ASCII set and reused unchanged, even
    /// when it is not a UUID. A blank value is ignored and a fresh id is minted.
    #[must_use]
    pub fn trace_id(mut self, trace_id: impl Into<String>) -> Self {
        self.trace_id = Some(trace_id.into());
        self
    }

    /// Adds one extension entry to `meta`, next to the core keys (ADR-0031 (b)). A vendor block is
    /// supplied as the whole value of `ext` (`meta.ext.<vendor>` is the recommended shape).
    ///
    /// The entry is rejected, and [`make`] returns the error, when the key is empty, collides with a
    /// core `meta` key, is a forbidden key (message-envelope.md section 10), was already supplied,
    /// or its value cannot be encoded as JSON. Matching is exact and case-sensitive. The first
    /// rejection wins.
    #[must_use]
    pub fn meta<T: Serialize + ?Sized>(mut self, key: &str, value: &T) -> Self {
        if self.meta_error.is_some() {
            return self;
        }
        let pointer = || format!("/meta/{key}");
        let rejected = if key.is_empty() {
            Some(EncodeError::EmptyKey)
        } else if CORE_META_KEYS.contains(&key) {
            Some(EncodeError::ReservedKey { pointer: pointer() })
        } else if FORBIDDEN_META_KEYS.contains(&key) {
            Some(EncodeError::ForbiddenKey { pointer: pointer() })
        } else if self.meta.iter().any(|(k, _)| k == key) {
            Some(EncodeError::DuplicateKey { pointer: pointer() })
        } else {
            None
        };
        if let Some(err) = rejected {
            self.meta_error = Some(err);
            return self;
        }
        match to_raw(value) {
            Ok(raw) => self.meta.push((key.to_owned(), raw)),
            Err(err) => self.meta_error = Some(err),
        }
        self
    }
}

/// Builds the canonical envelope for a `(urn, data)` pair.
///
/// The URN and an explicit trace id are trimmed with the ASCII set (ADR-0032 section 5); a fresh v4
/// UUID is minted for `trace_id` unless one is continued and always for `meta.id`. `attempts`
/// starts at 0, `meta.lang` is `rust`, `meta.schema_version` is 1 and `meta.created_at` is the
/// current Unix time in milliseconds. `data` is written straight from the caller's `Serialize`
/// implementation in its field order, through a strict proxy that rejects `NaN`/infinite floats.
///
/// # Errors
///
/// [`EncodeError::EmptyUrn`] when the URN is blank, [`EncodeError::DataNotObject`] when `data` does
/// not serialize to a JSON object (an empty map is `{}`), [`EncodeError::NonFiniteFloat`], the
/// first rejected [`MakeOptions::meta`] entry, or [`EncodeError::Serialize`].
///
/// ```
/// use std::collections::BTreeMap;
///
/// let mut data = BTreeMap::new();
/// data.insert("order_id", 1042);
/// let env = babelqueue::make("urn:babel:orders:created", &data, babelqueue::MakeOptions::new().queue("orders"))?;
/// assert_eq!(env.job(), "urn:babel:orders:created");
/// assert_eq!(env.data_json(), Some(r#"{"order_id":1042}"#));
/// # Ok::<(), babelqueue::EncodeError>(())
/// ```
pub fn make<T: Serialize + ?Sized>(
    urn: &str,
    data: &T,
    opts: MakeOptions,
) -> Result<Envelope, EncodeError> {
    let urn = trim_ascii(urn);
    if urn.is_empty() {
        return Err(EncodeError::EmptyUrn);
    }
    if let Some(err) = opts.meta_error {
        return Err(err);
    }
    let trace_id = match opts.trace_id.as_deref().map(trim_ascii) {
        Some(t) if !t.is_empty() => t.to_owned(),
        _ => uuid_v4()?,
    };
    let data = to_raw(data)?;
    if !data.get().starts_with('{') {
        return Err(EncodeError::DataNotObject);
    }
    let created_at = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|d| i64::try_from(d.as_millis()).ok())
        .unwrap_or_default();
    Ok(Envelope {
        job: urn.to_owned(),
        trace_id,
        data: Some(data),
        meta: Meta {
            id: uuid_v4()?,
            queue: opts.queue,
            lang: SOURCE_LANG.to_owned(),
            schema_version: i64::from(SCHEMA_VERSION),
            created_at,
        },
        attempts: 0,
        dead_letter: None,
        extras: Vec::new(),
        meta_extras: opts.meta,
    })
}

/// Serializes any value strictly and keeps the text as a raw JSON value.
fn to_raw<T: Serialize + ?Sized>(value: &T) -> Result<Box<RawValue>, EncodeError> {
    let bytes = serialize_strict(value)?;
    // `serde_json` produced these bytes, so they are valid UTF-8 and valid JSON.
    let text = String::from_utf8(bytes)
        .map_err(|e| EncodeError::Serialize(serde::ser::Error::custom(e)))?;
    RawValue::from_string(text).map_err(EncodeError::Serialize)
}

impl Envelope {
    /// Renders the envelope as compact UTF-8 JSON in the canonical frame:
    /// `{"job","trace_id","data","meta":{"id","queue","lang","schema_version","created_at",<meta
    /// extras>},"attempts"[,"dead_letter"][,<extras>]}`, without whitespace.
    ///
    /// `data` and every unknown key are written back as the raw text they were built or decoded
    /// from; `job` and `trace_id` are never trimmed. Strings are written by `serde_json`: `/` and
    /// non-ASCII are not escaped (the equivalent of `JSON_UNESCAPED_SLASHES|UNICODE`). U+2028 and
    /// U+2029 are not escaped either, where PHP and Go escape them; the two forms are the same JSON.
    ///
    /// # Errors
    ///
    /// [`EncodeError::ForbiddenKey`] or [`EncodeError::ReservedKey`] when an extra carried by the
    /// envelope is a forbidden key (including a leftover `urn`) or collides with a core key.
    /// Nothing is produced then. A decoded envelope never carries such a key, so it always
    /// re-encodes.
    pub fn encode(&self) -> Result<Vec<u8>, EncodeError> {
        self.check_extras()?;
        let data_len = self.data.as_deref().map_or(4, |d| d.get().len());
        let mut out = Vec::with_capacity(
            192 + self.job.len() + self.trace_id.len() + data_len + self.meta.queue.len(),
        );
        out.extend_from_slice(b"{\"job\":");
        write_str(&mut out, &self.job)?;
        out.extend_from_slice(b",\"trace_id\":");
        write_str(&mut out, &self.trace_id)?;
        out.extend_from_slice(b",\"data\":");
        out.extend_from_slice(
            self.data
                .as_deref()
                .map_or("null", RawValue::get)
                .as_bytes(),
        );
        out.extend_from_slice(b",\"meta\":{\"id\":");
        write_str(&mut out, &self.meta.id)?;
        out.extend_from_slice(b",\"queue\":");
        write_str(&mut out, &self.meta.queue)?;
        out.extend_from_slice(b",\"lang\":");
        write_str(&mut out, &self.meta.lang)?;
        write_num(&mut out, b",\"schema_version\":", self.meta.schema_version);
        write_num(&mut out, b",\"created_at\":", self.meta.created_at);
        write_members(&mut out, &self.meta_extras)?;
        out.push(b'}');
        write_num(&mut out, b",\"attempts\":", self.attempts);
        if let Some(dl) = &self.dead_letter {
            out.extend_from_slice(b",\"dead_letter\":");
            write_dead_letter(&mut out, dl)?;
        }
        write_members(&mut out, &self.extras)?;
        out.push(b'}');
        Ok(out)
    }

    /// The encode-reject guard (ADR-0031 (b), (c)): applies to the extras the envelope carries,
    /// whatever their origin.
    fn check_extras(&self) -> Result<(), EncodeError> {
        for (key, _) in &self.extras {
            let pointer = || format!("/{key}");
            if FORBIDDEN_TOP_KEYS.contains(&key.as_str()) {
                return Err(EncodeError::ForbiddenKey { pointer: pointer() });
            }
            if CORE_TOP_KEYS.contains(&key.as_str()) {
                return Err(EncodeError::ReservedKey { pointer: pointer() });
            }
        }
        for (key, _) in &self.meta_extras {
            let pointer = || format!("/meta/{key}");
            if FORBIDDEN_META_KEYS.contains(&key.as_str()) {
                return Err(EncodeError::ForbiddenKey { pointer: pointer() });
            }
            if CORE_META_KEYS.contains(&key.as_str()) {
                return Err(EncodeError::ReservedKey { pointer: pointer() });
            }
        }
        Ok(())
    }
}

fn write_str(out: &mut Vec<u8>, s: &str) -> Result<(), EncodeError> {
    serde_json::to_writer(out, s).map_err(EncodeError::Serialize)
}

fn write_num(out: &mut Vec<u8>, prefix: &[u8], n: impl std::fmt::Display) {
    out.extend_from_slice(prefix);
    // Writing into a `Vec<u8>` cannot fail.
    let _ = write!(out, "{n}");
}

/// Appends `,"key":<raw>` for every member.
fn write_members(out: &mut Vec<u8>, members: &[RawMember]) -> Result<(), EncodeError> {
    for (key, raw) in members {
        out.push(b',');
        write_str(out, key)?;
        out.push(b':');
        out.extend_from_slice(raw.get().as_bytes());
    }
    Ok(())
}

fn write_opt_str(out: &mut Vec<u8>, s: Option<&str>) -> Result<(), EncodeError> {
    match s {
        Some(s) => write_str(out, s),
        None => {
            out.extend_from_slice(b"null");
            Ok(())
        }
    }
}

pub(crate) fn write_dead_letter(out: &mut Vec<u8>, dl: &DeadLetter) -> Result<(), EncodeError> {
    out.extend_from_slice(b"{\"reason\":");
    write_str(out, &dl.reason)?;
    out.extend_from_slice(b",\"error\":");
    write_opt_str(out, dl.error.as_deref())?;
    out.extend_from_slice(b",\"exception\":");
    write_opt_str(out, dl.exception.as_deref())?;
    write_num(out, b",\"failed_at\":", dl.failed_at);
    out.extend_from_slice(b",\"original_queue\":");
    write_str(out, &dl.original_queue)?;
    write_num(out, b",\"attempts\":", dl.attempts);
    out.extend_from_slice(b",\"lang\":");
    write_str(out, &dl.lang)?;
    out.push(b'}');
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use serde::Serialize;
    use serde_json::json;

    use super::*;
    use crate::decode;

    #[derive(Serialize)]
    struct Payload {
        zeta: u8,
        alpha: &'static str,
    }

    fn payload() -> Payload {
        Payload {
            zeta: 1,
            alpha: "a",
        }
    }

    #[test]
    fn frame_is_canonical_compact_and_keeps_struct_field_order() {
        let env = make(
            "urn:babel:orders:created",
            &payload(),
            MakeOptions::new()
                .queue("orders")
                .trace_id("trace-1")
                .meta("vendor", &json!({"a":[1,2]})),
        )
        .expect("make");
        let body = String::from_utf8(env.encode().expect("encode")).expect("utf-8");
        let created_at = env.meta().created_at();
        let id = env.meta().id().to_owned();
        assert_eq!(
            body,
            format!(
                r#"{{"job":"urn:babel:orders:created","trace_id":"trace-1","data":{{"zeta":1,"alpha":"a"}},"meta":{{"id":"{id}","queue":"orders","lang":"rust","schema_version":1,"created_at":{created_at},"vendor":{{"a":[1,2]}}}},"attempts":0}}"#
            )
        );
        assert!(
            created_at > 1_700_000_000_000,
            "created_at is Unix milliseconds"
        );
    }

    #[test]
    fn make_defaults_mint_distinct_uuids() {
        let a = make("urn:a", &payload(), MakeOptions::new()).expect("make");
        let b = make("urn:a", &payload(), MakeOptions::new()).expect("make");
        assert_eq!(a.meta().queue(), "default");
        assert_eq!(a.meta().lang(), "rust");
        assert_eq!(a.meta().schema_version(), 1);
        assert_eq!(a.attempts(), 0);
        assert_ne!(a.trace_id(), b.trace_id());
        assert_ne!(a.meta().id(), b.meta().id());
        assert_ne!(a.trace_id(), a.meta().id());
    }

    #[test]
    fn make_trims_ascii_only_and_continues_a_trace_unchanged() {
        let env = make(
            " \turn:a\n",
            &payload(),
            MakeOptions::new().trace_id("\n not-a-uuid \t"),
        )
        .expect("make");
        assert_eq!(env.job(), "urn:a");
        assert_eq!(env.trace_id(), "not-a-uuid");
        let env = make(
            "\u{3000}urn:a",
            &payload(),
            MakeOptions::new().trace_id("  "),
        )
        .expect("make");
        assert_eq!(env.job(), "\u{3000}urn:a");
        assert_eq!(
            env.trace_id().len(),
            36,
            "a blank trace id is replaced by a fresh UUID"
        );
        assert!(matches!(
            make(" \t\r\n", &payload(), MakeOptions::new()),
            Err(EncodeError::EmptyUrn)
        ));
    }

    #[test]
    fn data_must_be_an_object() {
        let empty: BTreeMap<String, u8> = BTreeMap::new();
        let env = make("urn:a", &empty, MakeOptions::new()).expect("make");
        assert_eq!(env.data_json(), Some("{}"));
        for bad in [json!([]), json!(null), json!(5), json!("x"), json!(true)] {
            assert!(
                matches!(
                    make("urn:a", &bad, MakeOptions::new()),
                    Err(EncodeError::DataNotObject)
                ),
                "{bad}"
            );
        }
        assert!(matches!(
            make("urn:a", &vec![1, 2], MakeOptions::new()),
            Err(EncodeError::DataNotObject)
        ));
        // A raw value is passed through the proxy verbatim, so its root is checked on the text.
        let raw = RawValue::from_string("[1]".to_owned()).expect("raw");
        assert!(matches!(
            make("urn:a", &*raw, MakeOptions::new()),
            Err(EncodeError::DataNotObject)
        ));
        let raw = RawValue::from_string(r#"{"n":1.0e2}"#.to_owned()).expect("raw");
        let env = make("urn:a", &*raw, MakeOptions::new()).expect("make");
        assert_eq!(env.data_json(), Some(r#"{"n":1.0e2}"#));
    }

    #[test]
    fn non_finite_floats_are_rejected_in_data_and_meta() {
        let data = json!({"ok": 1});
        let mut bad = BTreeMap::new();
        bad.insert("amount", f64::NAN);
        assert!(matches!(
            make("urn:a", &bad, MakeOptions::new()),
            Err(EncodeError::NonFiniteFloat)
        ));
        bad.insert("amount", f64::INFINITY);
        assert!(matches!(
            make("urn:a", &bad, MakeOptions::new()),
            Err(EncodeError::NonFiniteFloat)
        ));
        let opts = MakeOptions::new().meta("score", &f64::NEG_INFINITY);
        assert!(matches!(
            make("urn:a", &data, opts),
            Err(EncodeError::NonFiniteFloat)
        ));
    }

    #[test]
    fn meta_write_api_rejects_empty_core_forbidden_and_repeated_keys() {
        let ok = json!({"order_id": 1});
        let cases: [(&str, &str); 4] = [
            ("id", "/meta/id"),
            ("schema_version", "/meta/schema_version"),
            ("ts", "/meta/ts"),
            ("source", "/meta/source"),
        ];
        for (key, pointer) in cases {
            let err = make("urn:a", &ok, MakeOptions::new().meta(key, &1)).expect_err(key);
            assert!(err.to_string().contains(pointer), "{err}");
        }
        assert!(matches!(
            make("urn:a", &ok, MakeOptions::new().meta("", &1)),
            Err(EncodeError::EmptyKey)
        ));
        assert!(matches!(
            make(
                "urn:a",
                &ok,
                MakeOptions::new().meta("ext", &1).meta("ext", &2)
            ),
            Err(EncodeError::DuplicateKey { .. })
        ));
        // Matching is case-sensitive: `TS` is an ordinary key.
        assert!(make("urn:a", &ok, MakeOptions::new().meta("TS", &1)).is_ok());
        // The first rejection wins.
        let err =
            make("urn:a", &ok, MakeOptions::new().meta("ts", &1).meta("", &1)).expect_err("first");
        assert!(matches!(err, EncodeError::ForbiddenKey { .. }));
    }

    #[test]
    fn encode_rejects_extras_with_forbidden_or_core_keys_and_writes_nothing() {
        let base = make("urn:a", &payload(), MakeOptions::new()).expect("make");
        type Extras<'a> = &'a [(&'a str, &'a str)];
        let cases: [(Extras, Extras, &str); 6] = [
            (&[("timestamp", "1")], &[], "/timestamp"),
            (&[("urn", r#""urn:a""#)], &[], "/urn"),
            (&[("job", r#""x""#)], &[], "/job"),
            (&[], &[("max_retries", "3")], "/meta/max_retries"),
            (&[], &[("created_at", "0")], "/meta/created_at"),
            (&[], &[("source", r#""s""#)], "/meta/source"),
        ];
        for (top, meta, pointer) in cases {
            let mut env = base.clone();
            env.__set_extras_for_conformance(top, meta)
                .expect("raw extras");
            let err = env.encode().expect_err(pointer);
            assert!(err.to_string().contains(pointer), "{err}");
        }
        // Case-variants of forbidden keys are ordinary unknown keys.
        let mut env = base;
        env.__set_extras_for_conformance(&[("Timestamp", "1")], &[("TS", "1")])
            .expect("raw extras");
        assert!(env.encode().is_ok());
    }

    #[test]
    fn re_emit_writes_raw_text_back_byte_for_byte_and_only_attempts_changes() {
        let body = r#"{"job":" urn:a\t","trace_id":" t ","data":{"n":1.0e2,"big":18446744073709551616,"s":"é\/","z":-0.0,"o":{"b":1,"a":2}},"meta":{"id":"i","queue":"q","lang":"php","schema_version":1,"created_at":1,"x-foo":1E+2},"attempts":2,"extra":[1, 2 ,{"k":null}]}"#;
        let mut env = decode(body.as_bytes()).expect("decode").into_envelope();
        env.increment_attempts();
        let out = String::from_utf8(env.encode().expect("encode")).expect("utf-8");
        // Whitespace inside the raw `extra` array is part of its raw text and is kept.
        assert_eq!(out, body.replace(r#""attempts":2"#, r#""attempts":3"#));
    }

    #[test]
    fn dead_letter_block_is_written_after_attempts_and_before_extras() {
        let mut env = make("urn:a", &payload(), MakeOptions::new()).expect("make");
        let dl = DeadLetter {
            reason: "failed".to_owned(),
            error: Some("boom \"x\"".to_owned()),
            failed_at: 5,
            original_queue: "orders".to_owned(),
            attempts: 3,
            lang: "rust".to_owned(),
            ..DeadLetter::empty()
        };
        env.set_dead_letter(Some(dl));
        env.__set_extras_for_conformance(&[("extra_top", "1")], &[])
            .expect("extras");
        let out = String::from_utf8(env.encode().expect("encode")).expect("utf-8");
        assert!(
            out.ends_with(
                r#""attempts":0,"dead_letter":{"reason":"failed","error":"boom \"x\"","exception":null,"failed_at":5,"original_queue":"orders","attempts":3,"lang":"rust"},"extra_top":1}"#
            ),
            "{out}"
        );
        let back = decode(out.as_bytes()).expect("decode").into_envelope();
        assert_eq!(
            back.dead_letter().map(|d| d.reason.as_str()),
            Some("failed")
        );
    }

    #[test]
    fn absent_data_re_emits_as_null() {
        let env = decode(br#"{"job":"urn:a"}"#)
            .expect("decode")
            .into_envelope();
        assert!(!env.accepts());
        let out = String::from_utf8(env.encode().expect("encode")).expect("utf-8");
        assert!(out.contains(r#""data":null"#), "{out}");
    }
}
