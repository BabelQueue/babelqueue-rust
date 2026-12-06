//! The consumer side: [`decode`] (ADR-0041 D2, design D3).
//!
//! The body is scanned once with `serde_json`: the top-level object (and, later, `meta` and
//! `dead_letter`) is walked member by member as `(String, &RawValue)` pairs, so `data` and every
//! unknown key are captured as raw text and written back verbatim on re-emit. A key that occurs more
//! than once resolves to its last occurrence (the value is replaced, never merged). Known members
//! are typed from their raw text; the numbers inside `data` get one validation pass so an
//! out-of-range number (`1e400`) makes the body poison.

use std::collections::HashMap;
use std::fmt;

use serde::de::{self, DeserializeSeed, Deserializer, IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde_json::value::RawValue;

use super::encode::FORBIDDEN_META_KEYS;
use crate::envelope::{DeadLetter, Envelope, Meta, RawMember, is_blank_ascii};
use crate::error::DecodeError;

/// A decoded envelope together with the non-fatal findings of the decode.
#[derive(Debug, Clone)]
pub struct Decoded {
    envelope: Envelope,
    warnings: Vec<String>,
}

impl Decoded {
    /// The envelope.
    #[must_use]
    pub fn envelope(&self) -> &Envelope {
        &self.envelope
    }

    /// Consumes the result and returns the envelope, dropping the warnings.
    #[must_use]
    pub fn into_envelope(self) -> Envelope {
        self.envelope
    }

    /// The non-fatal problems the decode found: a dropped forbidden key
    /// (message-envelope.md section 10), a dropped `urn` alias next to a non-blank `job`, or a
    /// non-string `job` that was ignored (ADR-0032 section 6). Each names the key as an RFC 6901
    /// pointer, for example `/meta/max_retries`. Empty for a clean envelope.
    #[must_use]
    pub fn warnings(&self) -> &[String] {
        &self.warnings
    }

    /// Splits the result into the envelope and its warnings.
    #[must_use]
    pub fn into_parts(self) -> (Envelope, Vec<String>) {
        (self.envelope, self.warnings)
    }
}

/// Decodes a raw message body.
///
/// `urn` is accepted as an inbound alias for `job` when `job` is missing, empty, only ASCII
/// whitespace or not a string; the decoded envelope carries the URN as `job` and never keeps `urn`.
/// When a non-blank `job` and a `urn` are both present, `job` wins and `urn` is dropped with a
/// warning. Unknown top-level and `meta` keys are kept, in order, for re-emit; forbidden keys
/// (`timestamp`, `meta.max_retries`, `meta.attempts`, `meta.source`, `meta.ts`) are dropped with a
/// warning. Envelope keys match byte for byte and case-sensitively: `JOB` is an unknown key. A
/// member that occurs more than once resolves to its last occurrence.
///
/// The body is *poison* when decoding fails: it is not one valid JSON document (empty, truncated, a
/// byte order mark, trailing data, `NaN`, a leading-zero number, invalid UTF-8), its top-level value
/// is not an object, a known member has the wrong type (an integer member must be written as
/// `0|[1-9][0-9]*` within the signed 64-bit range), `data` is not an object, `data` holds an
/// out-of-range number, or there is no valid identity (ADR-0032 section 6, ADR-0036 decision 4). A
/// JSON `null` document has no identity either.
///
/// # Errors
///
/// A [`DecodeError`]; [`DecodeError::NoIdentity`] carries the envelope decoded so far.
///
/// ```
/// let body = br#"{"job":"urn:babel:orders:created","trace_id":"t","data":{"order_id":1042},"meta":{"id":"i","queue":"orders","lang":"go","schema_version":1,"created_at":1749132727000},"attempts":0}"#;
/// let decoded = babelqueue::decode(body)?;
/// assert_eq!(decoded.envelope().job(), "urn:babel:orders:created");
/// assert!(decoded.envelope().accepts());
/// assert!(decoded.warnings().is_empty());
/// # Ok::<(), babelqueue::DecodeError>(())
/// ```
pub fn decode(raw: &[u8]) -> Result<Decoded, DecodeError> {
    let mut de = serde_json::Deserializer::from_slice(raw);
    let top = (&mut de)
        .deserialize_any(MembersVisitor { allow_null: true })
        .map_err(DecodeError::Json)?;
    de.end().map_err(DecodeError::Json)?;
    match top {
        Some(members) => build(members),
        // A JSON `null` document names no handler: it has no identity.
        None => Err(DecodeError::NoIdentity(Box::new(Decoded {
            envelope: Envelope::empty(),
            warnings: Vec::new(),
        }))),
    }
}

// ---------------------------------------------------------------------------------------------
// Member scanning
// ---------------------------------------------------------------------------------------------

/// Below this many members the duplicate lookup is a linear scan; from here on a hash index takes
/// over, so a body with very many keys cannot make decode quadratic.
///
/// Measured with the `top_level_keys` benchmark (extra unknown top-level keys, release build): a
/// scan-only lookup costs 1.78 us at 16 extra keys, 4.40 us at 40 and 46.9 us at 200 (quadratic); an
/// index built at 16 costs 2.15 us, 4.19 us and 17.1 us. Building the index only pays off above
/// about 30 keys, so the switch is at 32, well past a normal envelope (about 10 members).
const INDEX_THRESHOLD: usize = 32;

/// The members of one JSON object in first-seen order; a repeated key replaces the earlier value in
/// place (last wins).
struct Members<'de> {
    items: Vec<(String, &'de RawValue)>,
    index: Option<HashMap<String, usize>>,
}

impl<'de> Members<'de> {
    fn new() -> Self {
        Self {
            items: Vec::new(),
            index: None,
        }
    }

    fn insert(&mut self, key: String, value: &'de RawValue) {
        if let Some(index) = &mut self.index {
            if let Some(&slot) = index.get(&key) {
                self.items[slot].1 = value;
            } else {
                index.insert(key.clone(), self.items.len());
                self.items.push((key, value));
            }
            return;
        }
        if let Some(slot) = self.items.iter_mut().find(|(k, _)| *k == key) {
            slot.1 = value;
            return;
        }
        self.items.push((key, value));
        if self.items.len() >= INDEX_THRESHOLD {
            self.index = Some(
                self.items
                    .iter()
                    .enumerate()
                    .map(|(i, (k, _))| (k.clone(), i))
                    .collect(),
            );
        }
    }
}

/// Walks one JSON object into [`Members`]; with `allow_null` a JSON `null` yields `None`.
struct MembersVisitor {
    allow_null: bool,
}

impl<'de> Visitor<'de> for MembersVisitor {
    type Value = Option<Members<'de>>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(if self.allow_null {
            "a JSON object (the envelope) or null"
        } else {
            "a JSON object"
        })
    }

    fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
        if self.allow_null {
            Ok(None)
        } else {
            Err(E::invalid_type(de::Unexpected::Unit, &self))
        }
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let mut members = Members::new();
        while let Some(key) = map.next_key::<String>()? {
            let value: &'de RawValue = map.next_value()?;
            members.insert(key, value);
        }
        Ok(Some(members))
    }
}

fn members_of<'de>(text: &'de str, pointer: &str) -> Result<Members<'de>, DecodeError> {
    let mut de = serde_json::Deserializer::from_str(text);
    match (&mut de).deserialize_any(MembersVisitor { allow_null: false }) {
        Ok(Some(members)) => Ok(members),
        Ok(None) => Err(invalid(pointer, "an object")),
        Err(_) => Err(invalid(pointer, "a well-formed JSON object")),
    }
}

// ---------------------------------------------------------------------------------------------
// `data` validation
// ---------------------------------------------------------------------------------------------

/// Parses every value of a JSON document the way a consumer would read it, and throws it away: a
/// number that does not fit an `f64` (`1e400`) and an invalid string escape make it fail. The raw
/// text is never altered.
struct Validate;

impl<'de> Visitor<'de> for Validate {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("any JSON value")
    }

    fn visit_bool<E: de::Error>(self, _: bool) -> Result<(), E> {
        Ok(())
    }

    fn visit_i64<E: de::Error>(self, _: i64) -> Result<(), E> {
        Ok(())
    }

    fn visit_u64<E: de::Error>(self, _: u64) -> Result<(), E> {
        Ok(())
    }

    fn visit_f64<E: de::Error>(self, _: f64) -> Result<(), E> {
        Ok(())
    }

    fn visit_str<E: de::Error>(self, _: &str) -> Result<(), E> {
        Ok(())
    }

    fn visit_unit<E: de::Error>(self) -> Result<(), E> {
        Ok(())
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
        while seq.next_element_seed(ValidateSeed)?.is_some() {}
        Ok(())
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
        while map.next_key::<IgnoredAny>()?.is_some() {
            map.next_value_seed(ValidateSeed)?;
        }
        Ok(())
    }
}

struct ValidateSeed;

impl<'de> DeserializeSeed<'de> for ValidateSeed {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_any(Validate)
    }
}

/// Rejects a lone surrogate escape anywhere in the strings (member names included) of a JSON value,
/// and nothing else: a number outside the `f64` range in an unknown member stays accepted and its
/// text is kept verbatim (ADR-0045). `text` is already well-formed JSON (it is a `RawValue`), so the
/// scan only tracks string boundaries and `\u` escapes; a `\uXXXX` high surrogate must be followed
/// by a `\uXXXX` low one, and a low one may only follow a high one.
fn reject_lone_surrogates(text: &str, pointer: &str) -> Result<(), DecodeError> {
    if has_lone_surrogate(text.as_bytes()) {
        return Err(invalid(
            pointer,
            "made of strings without a lone surrogate escape (ADR-0045)",
        ));
    }
    Ok(())
}

fn unicode_escape(bytes: &[u8], at: usize) -> Option<u32> {
    if bytes.get(at) != Some(&b'\\') || bytes.get(at + 1) != Some(&b'u') {
        return None;
    }
    let hex = std::str::from_utf8(bytes.get(at + 2..at + 6)?).ok()?;
    u32::from_str_radix(hex, 16).ok()
}

fn has_lone_surrogate(bytes: &[u8]) -> bool {
    let (mut i, mut in_string) = (0, false);
    while i < bytes.len() {
        match (in_string, bytes[i]) {
            (_, b'"') => {
                in_string = !in_string;
                i += 1;
            }
            (true, b'\\') => match unicode_escape(bytes, i) {
                Some(0xD800..=0xDBFF) => match unicode_escape(bytes, i + 6) {
                    Some(0xDC00..=0xDFFF) => i += 12,
                    _ => return true,
                },
                Some(0xDC00..=0xDFFF) => return true,
                Some(_) => i += 6,
                None => i += 2,
            },
            _ => i += 1,
        }
    }
    false
}

fn validate_data(text: &str) -> Result<(), DecodeError> {
    let mut de = serde_json::Deserializer::from_str(text);
    (&mut de).deserialize_any(Validate).map_err(|_| {
        invalid(
            "/data",
            "made of well-formed values (a number outside the f64 range or a bad string escape is rejected)",
        )
    })
}

// ---------------------------------------------------------------------------------------------
// Typing the known members
// ---------------------------------------------------------------------------------------------

enum Kind {
    Null,
    String,
    Object,
    Other,
}

fn kind(raw: &RawValue) -> Kind {
    match raw.get().as_bytes().first() {
        Some(b'n') => Kind::Null,
        Some(b'"') => Kind::String,
        Some(b'{') => Kind::Object,
        _ => Kind::Other,
    }
}

fn invalid(pointer: &str, expected: &'static str) -> DecodeError {
    DecodeError::InvalidField {
        pointer: pointer.to_owned(),
        expected,
    }
}

/// Reads a JSON string value. A failure (a lone surrogate escape) is reported against the member, not
/// as a `serde_json` error: its line and column would count inside the member text, not the body.
fn json_string(raw: &RawValue, pointer: &str) -> Result<String, DecodeError> {
    serde_json::from_str(raw.get()).map_err(|_| invalid(pointer, "a well-formed JSON string"))
}

/// A string member; `null` reads as absent.
fn string_or_null(raw: &RawValue, pointer: &str) -> Result<Option<String>, DecodeError> {
    match kind(raw) {
        Kind::Null => Ok(None),
        Kind::String => json_string(raw, pointer).map(Some),
        _ => Err(invalid(pointer, "a string or null")),
    }
}

/// An integer member; `null` reads as absent. The text must be `0|[1-9][0-9]*` and fit `i64`, so a
/// fractional, exponent-form, negative (including `-0`) or overflowing number is rejected.
fn uint_or_null(raw: &RawValue, pointer: &str) -> Result<Option<i64>, DecodeError> {
    const EXPECTED: &str = "a non-negative integer within the signed 64-bit range, or null";
    let text = raw.get();
    if text == "null" {
        return Ok(None);
    }
    let lexical = match text.as_bytes() {
        [b'0'] => true,
        [b'1'..=b'9', rest @ ..] => rest.iter().all(u8::is_ascii_digit),
        _ => false,
    };
    if !lexical {
        return Err(invalid(pointer, EXPECTED));
    }
    text.parse::<i64>()
        .map(Some)
        .map_err(|_| invalid(pointer, EXPECTED))
}

fn owned(raw: &RawValue) -> Box<RawValue> {
    raw.to_owned()
}

fn forbidden_warning(pointer: &str) -> String {
    format!(
        "babelqueue: dropped forbidden non-canonical envelope key {pointer} (message-envelope.md section 10)"
    )
}

fn meta_from(raw: &RawValue) -> Result<(Meta, Vec<RawMember>, Vec<String>), DecodeError> {
    let mut meta = Meta::empty();
    let mut extras = Vec::new();
    let mut forbidden = Vec::new();
    if matches!(kind(raw), Kind::Null) {
        return Ok((meta, extras, forbidden));
    }
    if !matches!(kind(raw), Kind::Object) {
        return Err(invalid("/meta", "an object or null"));
    }
    for (name, value) in members_of(raw.get(), "/meta")?.items {
        match name.as_str() {
            "id" => meta.id = string_or_null(value, "/meta/id")?.unwrap_or_default(),
            "queue" => meta.queue = string_or_null(value, "/meta/queue")?.unwrap_or_default(),
            "lang" => meta.lang = string_or_null(value, "/meta/lang")?.unwrap_or_default(),
            "schema_version" => {
                meta.schema_version = uint_or_null(value, "/meta/schema_version")?.unwrap_or(0);
            }
            "created_at" => {
                meta.created_at = uint_or_null(value, "/meta/created_at")?.unwrap_or(0);
            }
            other if FORBIDDEN_META_KEYS.contains(&other) => forbidden.push(name),
            _ => {
                reject_lone_surrogates(value.get(), &format!("/meta/{name}"))?;
                extras.push((name, owned(value)));
            }
        }
    }
    forbidden.sort_unstable();
    Ok((meta, extras, forbidden))
}

fn dead_letter_from(raw: &RawValue) -> Result<Option<DeadLetter>, DecodeError> {
    if matches!(kind(raw), Kind::Null) {
        return Ok(None);
    }
    if !matches!(kind(raw), Kind::Object) {
        return Err(invalid("/dead_letter", "an object or null"));
    }
    let mut dl = DeadLetter::empty();
    for (name, value) in members_of(raw.get(), "/dead_letter")?.items {
        match name.as_str() {
            "reason" => {
                dl.reason = string_or_null(value, "/dead_letter/reason")?.unwrap_or_default()
            }
            "error" => dl.error = string_or_null(value, "/dead_letter/error")?,
            "exception" => dl.exception = string_or_null(value, "/dead_letter/exception")?,
            "failed_at" => {
                dl.failed_at = uint_or_null(value, "/dead_letter/failed_at")?.unwrap_or(0);
            }
            "original_queue" => {
                dl.original_queue =
                    string_or_null(value, "/dead_letter/original_queue")?.unwrap_or_default();
            }
            "attempts" => {
                dl.attempts =
                    uint_or_null(value, "/dead_letter/attempts")?.map_or(0, i64::unsigned_abs);
            }
            "lang" => dl.lang = string_or_null(value, "/dead_letter/lang")?.unwrap_or_default(),
            _ => {} // unknown dead_letter members are not carried
        }
    }
    Ok(Some(dl))
}

fn build(members: Members<'_>) -> Result<Decoded, DecodeError> {
    let mut env = Envelope::empty();
    let mut warnings = Vec::new();

    let mut job_ignored = false;
    let mut alias: Option<String> = None; // the `urn` alias, when it is a string
    let mut urn_seen = false;
    let mut forbidden_top: Vec<&str> = Vec::new();
    let mut meta_forbidden: Vec<String> = Vec::new();

    for (name, value) in members.items {
        match name.as_str() {
            "job" => match kind(value) {
                // ADR-0032 section 6: a `job` that is not a string (`null` included) is ignored.
                Kind::String => {
                    env.job = json_string(value, "/job")?;
                }
                _ => job_ignored = true,
            },
            "urn" => {
                urn_seen = true;
                if matches!(kind(value), Kind::String) {
                    alias = Some(json_string(value, "/urn")?);
                }
            }
            "trace_id" => {
                env.trace_id = string_or_null(value, "/trace_id")?.unwrap_or_default();
            }
            "data" => match kind(value) {
                Kind::Null => {}
                Kind::Object => {
                    validate_data(value.get())?;
                    env.data = Some(owned(value));
                }
                _ => return Err(invalid("/data", "an object or null")),
            },
            "meta" => (env.meta, env.meta_extras, meta_forbidden) = meta_from(value)?,
            "attempts" => {
                env.attempts = uint_or_null(value, "/attempts")?.map_or(0, i64::unsigned_abs);
            }
            "dead_letter" => env.dead_letter = dead_letter_from(value)?,
            "timestamp" => forbidden_top.push("timestamp"),
            _ => {
                reject_lone_surrogates(value.get(), &format!("/{name}"))?;
                env.extras.push((name, owned(value)));
            }
        }
    }

    // The `urn` key itself is never kept. It is silent only when it is the identity (a blank `job`
    // and a string alias); otherwise it is dropped with a warning: next to a non-blank `job`, `job`
    // wins, and a non-string alias is no alias at all.
    let alias_takes_over = alias.is_some() && is_blank_ascii(&env.job);
    if urn_seen && !alias_takes_over {
        forbidden_top.push("urn");
    }
    if let (true, Some(alias)) = (alias_takes_over, alias) {
        env.job = alias; // copied verbatim; a padded alias stays padded and is judged by the consumer
    }

    if job_ignored {
        warnings.push(
            "babelqueue: ignored non-string envelope key /job (ADR-0032 section 6)".to_owned(),
        );
    }
    forbidden_top.sort_unstable();
    warnings.extend(
        forbidden_top
            .iter()
            .map(|k| forbidden_warning(&format!("/{k}"))),
    );
    warnings.extend(
        meta_forbidden
            .iter()
            .map(|k| forbidden_warning(&format!("/meta/{k}"))),
    );

    let blank = is_blank_ascii(&env.job);
    let decoded = Decoded {
        envelope: env,
        warnings,
    };
    if blank {
        return Err(DecodeError::NoIdentity(Box::new(decoded)));
    }
    Ok(decoded)
}

#[cfg(test)]
mod tests {
    use serde::Deserialize;

    use super::*;

    const GOOD_META: &str = r#""meta":{"id":"i","queue":"q","lang":"php","schema_version":1,"created_at":1700000000000}"#;

    fn body(job: &str, extra: &str) -> String {
        format!(
            r#"{{"job":{job},"trace_id":"t","data":{{"a":1}},{GOOD_META},"attempts":0{extra}}}"#
        )
    }

    fn ok(text: &str) -> Decoded {
        decode(text.as_bytes()).unwrap_or_else(|e| panic!("{text}: {e}"))
    }

    fn poison(text: &str) -> DecodeError {
        decode(text.as_bytes()).expect_err(text)
    }

    #[test]
    fn decodes_a_canonical_envelope() {
        let decoded = ok(&body(r#""urn:babel:orders:created""#, ""));
        let env = decoded.envelope();
        assert_eq!(env.job(), "urn:babel:orders:created");
        assert_eq!(env.trace_id(), "t");
        assert_eq!(env.data_json(), Some(r#"{"a":1}"#));
        assert_eq!(env.meta().id(), "i");
        assert_eq!(env.meta().queue(), "q");
        assert_eq!(env.meta().lang(), "php");
        assert_eq!(env.meta().schema_version(), 1);
        assert_eq!(env.meta().created_at(), 1_700_000_000_000);
        assert_eq!(env.attempts(), 0);
        assert!(env.accepts());
        assert!(decoded.warnings().is_empty());
    }

    #[test]
    fn data_is_read_lazily_into_a_caller_type() {
        #[derive(Deserialize)]
        struct Order {
            a: u8,
        }
        let env = ok(&body(r#""urn:a""#, "")).into_envelope();
        assert_eq!(env.data::<Order>().expect("order").a, 1);
        assert!(matches!(env.data::<Vec<u8>>(), Err(DecodeError::Data(_))));
        let no_data = ok(r#"{"job":"urn:a"}"#).into_envelope();
        assert!(matches!(no_data.data::<Order>(), Err(DecodeError::Data(_))));
    }

    #[test]
    fn syntax_problems_are_poison() {
        for bad in [
            "",
            "   ",
            "not-json",
            r#"{"job":"urn:a""#,
            "[]",
            "123",
            "\"s\"",
            "true",
            "\u{feff}{\"job\":\"urn:a\"}",
            r#"{"job":"urn:a"} trailing"#,
            r#"{"job":"urn:a"}{"job":"urn:b"}"#,
            r#"{"job":"urn:a","attempts":01}"#,
            r#"{"job":"urn:a","attempts":NaN}"#,
            "{'job':'urn:a'}",
        ] {
            assert!(matches!(poison(bad), DecodeError::Json(_)), "{bad:?}");
        }
        assert!(
            matches!(decode(b"{\"job\":\"\xff\"}"), Err(DecodeError::Json(_))),
            "invalid UTF-8"
        );
    }

    #[test]
    fn a_null_document_and_an_empty_object_have_no_identity() {
        for text in ["null", "{}", r#"{"x":1}"#] {
            assert!(poison(text).is_no_identity(), "{text}");
        }
    }

    #[test]
    fn known_members_of_the_wrong_type_are_poison() {
        for bad in [
            r#"{"job":"urn:a","trace_id":7}"#,
            r#"{"job":"urn:a","data":[]}"#,
            r#"{"job":"urn:a","data":"x"}"#,
            r#"{"job":"urn:a","meta":"x"}"#,
            r#"{"job":"urn:a","meta":[]}"#,
            r#"{"job":"urn:a","meta":{"id":5}}"#,
            r#"{"job":"urn:a","meta":{"lang":true}}"#,
            r#"{"job":"urn:a","meta":{"created_at":"2026"}}"#,
            r#"{"job":"urn:a","meta":{"schema_version":1.0}}"#,
            r#"{"job":"urn:a","attempts":"3"}"#,
            r#"{"job":"urn:a","dead_letter":"x"}"#,
            r#"{"job":"urn:a","dead_letter":{"reason":5}}"#,
            r#"{"job":"urn:a","dead_letter":{"attempts":"3"}}"#,
        ] {
            assert!(
                matches!(poison(bad), DecodeError::InvalidField { .. }),
                "{bad}"
            );
        }
    }

    #[test]
    fn integer_members_must_be_plain_non_negative_i64_literals() {
        for good in ["0", "1", "2", "9223372036854775807"] {
            let text = format!(r#"{{"job":"urn:a","attempts":{good}}}"#);
            assert_eq!(
                ok(&text).envelope().attempts(),
                good.parse::<u64>().expect("u64")
            );
        }
        for bad in [
            "1.5",
            "1.0",
            "1e0",
            "1E2",
            "-0",
            "-1",
            "9223372036854775808",
            "1e400",
            "00",
        ] {
            let text = format!(r#"{{"job":"urn:a","attempts":{bad}}}"#);
            assert!(decode(text.as_bytes()).is_err(), "attempts {bad}");
        }
        for bad in ["1.5", "1e3", "1.0", "-0", "9223372036854775808"] {
            let text = format!(r#"{{"job":"urn:a","meta":{{"created_at":{bad}}}}}"#);
            assert!(decode(text.as_bytes()).is_err(), "created_at {bad}");
        }
    }

    #[test]
    fn null_known_members_read_as_their_zero_value() {
        let env = ok(
            r#"{"job":"urn:a","trace_id":null,"data":null,"meta":null,"attempts":null,"dead_letter":null}"#,
        )
        .into_envelope();
        assert_eq!(env.trace_id(), "");
        assert!(env.data_json().is_none());
        assert_eq!(env.meta(), &Meta::empty());
        assert_eq!(env.attempts(), 0);
        assert!(env.dead_letter().is_none());
        assert!(!env.accepts());
        let env = ok(r#"{"job":"urn:a","meta":{"schema_version":null,"id":null}}"#).into_envelope();
        assert_eq!(env.meta().schema_version(), 0);
    }

    #[test]
    fn duplicate_keys_resolve_to_the_last_occurrence() {
        assert_eq!(ok(r#"{"job":5,"job":"urn:x"}"#).envelope().job(), "urn:x");
        assert!(poison(r#"{"job":"urn:x","job":5}"#).is_no_identity());
        // Objects are replaced, never merged.
        let env = ok(
            r#"{"job":"urn:a","data":{"a":1},"data":{"b":2},"meta":{"id":"i","x":1},"meta":{"queue":"q"}}"#,
        )
        .into_envelope();
        assert_eq!(env.data_json(), Some(r#"{"b":2}"#));
        assert_eq!(env.meta().id(), "");
        assert_eq!(env.meta().queue(), "q");
        assert_eq!(env.meta_extras().count(), 0);
        // A repeated unknown key keeps its first position and takes the last value.
        let env = ok(r#"{"job":"urn:a","x":1,"y":2,"x":3}"#).into_envelope();
        assert_eq!(
            env.extras().collect::<Vec<_>>(),
            vec![("x", "3"), ("y", "2")]
        );
    }

    #[test]
    fn many_keys_decode_without_a_quadratic_blowup_and_still_deduplicate() {
        let mut text = String::from(r#"{"job":"urn:a""#);
        for i in 0..5_000 {
            text.push_str(&format!(r#","k{i}":{i}"#));
        }
        text.push_str(r#","k0":"last","k4999":"last"}"#);
        let env = ok(&text).into_envelope();
        assert_eq!(env.extras().count(), 5_000);
        let extras: HashMap<_, _> = env.extras().collect();
        assert_eq!(extras["k0"], r#""last""#);
        assert_eq!(extras["k4999"], r#""last""#);
        assert_eq!(extras["k17"], "17");
    }

    #[test]
    fn keys_are_case_sensitive() {
        let text = r#"{"job":"urn:a","JOB":"urn:shadow","Data":{"x":1},"data":{"a":1},"META":5,"meta":{"Queue":"shadow","queue":"q"},"Attempts":9}"#;
        let decoded = ok(text);
        let env = decoded.envelope();
        assert_eq!(env.job(), "urn:a");
        assert_eq!(env.meta().queue(), "q");
        assert_eq!(env.attempts(), 0);
        let extras: Vec<_> = env.extras().collect();
        assert_eq!(
            extras,
            vec![
                ("JOB", r#""urn:shadow""#),
                ("Data", r#"{"x":1}"#),
                ("META", "5"),
                ("Attempts", "9")
            ]
        );
        assert_eq!(
            env.meta_extras().collect::<Vec<_>>(),
            vec![("Queue", r#""shadow""#)]
        );
        assert!(decoded.warnings().is_empty());
        assert!(poison(r#"{"JOB":"urn:x"}"#).is_no_identity());
    }

    #[test]
    fn urn_alias_and_job_type_rules() {
        // job missing / empty / ASCII-blank: the alias is the identity, silently, and verbatim.
        for job in [
            "",
            r#""job":"","#,
            r#""job":" \t\r\n","#,
            r#""job":"\u000b\u000c ","#,
        ] {
            let text = format!(r#"{{{job}"urn":"  urn:b  ","data":{{}}}}"#);
            let decoded = ok(&text);
            assert_eq!(decoded.envelope().job(), "  urn:b  ", "{text}");
            assert!(decoded.warnings().is_empty(), "{text}");
            assert_eq!(decoded.envelope().extras().count(), 0, "urn is never kept");
        }
        // job not a string: ignored with a warning, alias takes over.
        for job in ["null", "5", "true", "{}", "[]"] {
            let text = format!(r#"{{"job":{job},"urn":"urn:b"}}"#);
            let decoded = ok(&text);
            assert_eq!(decoded.envelope().job(), "urn:b", "{text}");
            assert_eq!(decoded.warnings().len(), 1, "{text}");
            assert!(decoded.warnings()[0].contains("/job"));
        }
        // job and urn both usable: job wins, urn is dropped with a warning naming /urn.
        let decoded = ok(r#"{"job":"urn:a","urn":"urn:b"}"#);
        assert_eq!(decoded.envelope().job(), "urn:a");
        assert!(decoded.warnings().iter().any(|w| w.contains("/urn")));
        // a non-string urn next to a good job is dropped with a warning too.
        assert!(
            ok(r#"{"job":"urn:a","urn":5}"#)
                .warnings()
                .iter()
                .any(|w| w.contains("/urn"))
        );
        // a Unicode space is not blank: it does not fall back to the alias.
        let decoded = ok("{\"job\":\"\u{2003}\",\"urn\":\"urn:b\"}");
        assert_eq!(decoded.envelope().job(), "\u{2003}");
        assert!(decoded.warnings().iter().any(|w| w.contains("/urn")));
        // no valid identity at all.
        for text in [
            r#"{"job":null}"#,
            r#"{"job":"  "}"#,
            r#"{"job":"","urn":""}"#,
            r#"{"job":[],"urn":[]}"#,
            r#"{"urn":5}"#,
            r#"{"job":5,"urn":" \t"}"#,
        ] {
            assert!(poison(text).is_no_identity(), "{text}");
        }
    }

    #[test]
    fn no_identity_hands_back_the_envelope_decoded_so_far() {
        let err = poison(r#"{"job":5,"attempts":4,"timestamp":1}"#);
        let partial = err.partial().expect("partial");
        assert_eq!(partial.envelope().attempts(), 4);
        assert_eq!(partial.warnings().len(), 2, "{:?}", partial.warnings());
        assert!(poison("[]").partial().is_none());
    }

    #[test]
    fn forbidden_keys_are_dropped_with_a_warning_and_never_re_emitted() {
        let decoded = ok(&body(
            r#""urn:a""#,
            r#","timestamp":5,"extra":1"#,
        ).replace(r#""created_at":1700000000000"#, r#""created_at":1700000000000,"max_retries":3,"attempts":1,"source":"s","ts":2,"keep":true"#));
        let env = decoded.envelope();
        assert_eq!(decoded.warnings().len(), 5, "{:?}", decoded.warnings());
        for pointer in [
            "/timestamp",
            "/meta/attempts",
            "/meta/max_retries",
            "/meta/source",
            "/meta/ts",
        ] {
            assert!(
                decoded.warnings().iter().any(|w| w.contains(pointer)),
                "{pointer}"
            );
        }
        assert_eq!(env.extras().collect::<Vec<_>>(), vec![("extra", "1")]);
        assert_eq!(
            env.meta_extras().collect::<Vec<_>>(),
            vec![("keep", "true")]
        );
        let out =
            String::from_utf8(env.encode().expect("a decoded envelope re-encodes")).expect("utf-8");
        for gone in ["timestamp", "max_retries", "source", "\"ts\""] {
            assert!(!out.contains(gone), "{gone} in {out}");
        }
        // forbidden keys of odd types are still just dropped.
        assert!(
            ok(r#"{"job":"urn:a","timestamp":"x","meta":{"max_retries":"x","ts":{}}}"#)
                .warnings()
                .len()
                == 3
        );
    }

    #[test]
    fn unknown_keys_keep_their_raw_text_and_order() {
        let text = r#"{"job":"urn:a","z":{"b":1.0,"a":[1E2]},"y":null,"data":{},"meta":{"vendor":{"k":1},"ext":{"acme":{"tier":"gold"}}},"x-foo":-0.0}"#;
        let env = ok(text).into_envelope();
        assert_eq!(
            env.extras().collect::<Vec<_>>(),
            vec![
                ("z", r#"{"b":1.0,"a":[1E2]}"#),
                ("y", "null"),
                ("x-foo", "-0.0")
            ]
        );
        assert_eq!(
            env.meta_extras().collect::<Vec<_>>(),
            vec![
                ("vendor", r#"{"k":1}"#),
                ("ext", r#"{"acme":{"tier":"gold"}}"#)
            ]
        );
    }

    #[test]
    fn data_numbers_are_validated_but_re_emitted_verbatim() {
        let env = ok(r#"{"job":"urn:a","data":{"n":1.0e2,"big":18446744073709551616,"neg":-0.0}}"#)
            .into_envelope();
        assert_eq!(
            env.data_json(),
            Some(r#"{"n":1.0e2,"big":18446744073709551616,"neg":-0.0}"#)
        );
        for bad in [r#"{"n":1e400}"#, r#"{"a":[{"n":-1e999}]}"#] {
            let text = format!(r#"{{"job":"urn:a","data":{bad}}}"#);
            assert!(
                matches!(poison(&text), DecodeError::InvalidField { ref pointer, .. } if pointer == "/data"),
                "{bad}"
            );
        }
    }

    #[test]
    fn member_level_failures_name_the_member_not_a_sub_document_position() {
        // `serde_json` would report line 1 column 35 here, counted inside the data text.
        let text = r#"{"job":"u","trace_id":"t","data":{"n":18446744073709551616,"f":1e400}}"#;
        let message = poison(text).to_string();
        assert!(message.contains("/data"), "{message}");
        assert!(!message.contains("column"), "{message}");
        let message = poison(r#"{"job":"urn:a","trace_id":"\ud800"}"#).to_string();
        assert!(message.contains("/trace_id"), "{message}");
    }

    #[test]
    fn a_lone_surrogate_in_data_is_poison() {
        // Documented spec gap (design D3): there is no conformance case for it. The validation pass
        // reads strings the way a consumer would, and a lone surrogate cannot be read as a string.
        assert!(decode(br#"{"job":"urn:a","data":{"s":"\ud800"}}"#).is_err());
        assert!(decode(r#"{"job":"urn:a","data":{"s":"😀"}}"#.as_bytes()).is_ok());
    }

    #[test]
    fn a_lone_surrogate_in_an_unknown_member_value_is_poison() {
        // ADR-0045: any JSON string, at any depth, in an unknown top-level or `meta` member.
        for text in [
            r#"{"job":"urn:a","x":"\ud800"}"#,
            r#"{"job":"urn:a","x":["ok",{"k":"\udc00"}]}"#,
            r#"{"job":"urn:a","x":{"\ud800":1}}"#,
            r#"{"job":"urn:a","meta":{"vendor":"\ud83d"}}"#,
            r#"{"job":"urn:a","meta":{"vendor":{"deep":["\ud83d!"]}}}"#,
        ] {
            let err = poison(text);
            assert!(
                matches!(err, DecodeError::InvalidField { ref pointer, .. } if pointer == "/x" || pointer == "/meta/vendor"),
                "{text}: {err}"
            );
        }
        // A valid pair, an escaped backslash and a raw non-BMP character stay accepted and verbatim,
        // and so does a number outside the f64 range (only surrogates are checked here).
        let value = r#""😀 \\ud800 😀""#;
        let text = format!(r#"{{"job":"urn:a","x":{value},"y":1e400}}"#);
        let env = ok(&text).into_envelope();
        assert_eq!(
            env.extras().collect::<Vec<_>>(),
            vec![("x", value), ("y", "1e400")]
        );
    }

    #[test]
    fn deeply_nested_data_is_bounded() {
        let deep = format!("{}{}", "[".repeat(10_000), "]".repeat(10_000));
        let text = format!(r#"{{"job":"urn:a","data":{{"d":{deep}}}}}"#);
        assert!(
            decode(text.as_bytes()).is_err(),
            "serde_json's recursion limit applies"
        );
    }

    #[test]
    fn dead_letter_block_is_typed_and_unknown_members_are_dropped() {
        let env = ok(
            r#"{"job":"urn:a","dead_letter":{"reason":"failed","error":null,"exception":"E","failed_at":5,"original_queue":"orders","attempts":3,"lang":"cobol","unknown":1}}"#,
        )
        .into_envelope();
        let dl = env.dead_letter().expect("dead_letter");
        assert_eq!(dl.reason, "failed");
        assert_eq!(dl.error, None);
        assert_eq!(dl.exception.as_deref(), Some("E"));
        assert_eq!((dl.failed_at, dl.attempts), (5, 3));
        assert_eq!(dl.original_queue, "orders");
        assert_eq!(dl.lang, "cobol");
    }

    #[test]
    fn accepts_follows_the_consumer_rules() {
        assert!(ok(&body(r#""urn:a""#, "")).envelope().accepts());
        let blank_trace =
            ok(&body(r#""urn:a""#, "").replace(r#""trace_id":"t""#, r#""trace_id":" \t\n""#));
        assert!(!blank_trace.envelope().accepts(), "blank trace_id");
        let v2 =
            ok(&body(r#""urn:a""#, "").replace(r#""schema_version":1"#, r#""schema_version":2"#));
        assert!(!v2.envelope().accepts(), "unknown schema_version");
        assert!(
            !ok(&body(r#""urn:a""#, "").replace(r#""trace_id":"t","#, ""))
                .envelope()
                .accepts()
        );
    }

    #[test]
    fn re_emit_never_trims_and_keeps_an_unusual_lang() {
        let text = format!(
            r#"{{"job":" urn:a\t","trace_id":"{ideographic}t ","data":{{}},"meta":{{"id":"i","queue":"q","lang":"Rust 1","schema_version":1,"created_at":1}},"attempts":0}}"#,
            ideographic = '\u{3000}'
        );
        let env = ok(&text).into_envelope();
        assert_eq!(env.job(), " urn:a\t");
        assert_eq!(env.trace_id(), "\u{3000}t ");
        assert_eq!(env.meta().lang(), "Rust 1");
        let out = env.encode().expect("encode");
        let back = decode(&out).expect("decode").into_envelope();
        assert_eq!(back.job(), env.job());
        assert_eq!(back.trace_id(), env.trace_id());
        assert_eq!(back.meta(), env.meta());
    }
}
