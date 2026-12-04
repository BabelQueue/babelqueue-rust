//! The envelope value: the in-memory form of the canonical wire message.

use serde::de::DeserializeOwned;
use serde_json::value::RawValue;

use crate::SCHEMA_VERSION;
use crate::error::DecodeError;

/// A raw JSON member kept verbatim, in the order it was seen.
pub(crate) type RawMember = (String, Box<RawValue>);

/// The canonical BabelQueue message: `{job, trace_id, data, meta, attempts}` plus an optional
/// `dead_letter` block (message-envelope.md sections 2, 3 and 10b).
///
/// An envelope comes from [`make`](crate::make) (a new message) or [`decode`](crate::decode) (a
/// received one). `data` and every unknown key are kept as the raw JSON text they arrived as, so a
/// re-emit ([`Envelope::encode`]) writes them back byte for byte; only `attempts` changes on a retry.
#[derive(Debug, Clone)]
pub struct Envelope {
    pub(crate) job: String,
    pub(crate) trace_id: String,
    /// `None` when `data` was absent or `null` on the wire. Such an envelope is not accepted
    /// ([`Envelope::accepts`]) and re-emits `"data":null`.
    pub(crate) data: Option<Box<RawValue>>,
    pub(crate) meta: Meta,
    pub(crate) attempts: u64,
    pub(crate) dead_letter: Option<DeadLetter>,
    /// Unknown top-level members, in insertion order (message-envelope.md section 8 rule 7).
    pub(crate) extras: Vec<RawMember>,
    /// Unknown `meta` members, in insertion order.
    pub(crate) meta_extras: Vec<RawMember>,
}

/// The immutable producer metadata block (message-envelope.md section 4).
///
/// A member that was absent or `null` on the wire reads as its zero value (`""`, `0`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Meta {
    pub(crate) id: String,
    pub(crate) queue: String,
    pub(crate) lang: String,
    pub(crate) schema_version: i64,
    pub(crate) created_at: i64,
}

impl Meta {
    /// The all-zero block of a body whose `meta` was absent or `null`. Crate-private: there is no
    /// public way to build an empty envelope.
    pub(crate) fn empty() -> Self {
        Self {
            id: String::new(),
            queue: String::new(),
            lang: String::new(),
            schema_version: 0,
            created_at: 0,
        }
    }

    /// The unique id of this specific message (distinct from `trace_id`).
    #[must_use]
    pub fn id(&self) -> &str {
        &self.id
    }

    /// The logical queue name the message was produced onto (not the broker key).
    #[must_use]
    pub fn queue(&self) -> &str {
        &self.queue
    }

    /// The producer language tag. Observability only, never routing: it is kept as it arrived, even
    /// when it does not match the tag pattern (ADR-0040).
    #[must_use]
    pub fn lang(&self) -> &str {
        &self.lang
    }

    /// The envelope schema version the producer declared.
    #[must_use]
    pub fn schema_version(&self) -> i64 {
        self.schema_version
    }

    /// Production time as Unix epoch milliseconds, UTC.
    #[must_use]
    pub fn created_at(&self) -> i64 {
        self.created_at
    }
}

/// The additive block carried by a message on a dead-letter queue (message-envelope.md section 10b,
/// ADR-0009). Unknown members of the block are not carried.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct DeadLetter {
    /// Why the message was dead-lettered: `failed`, `unknown_urn` or `poison`.
    pub reason: String,
    /// The failure message, or `None` when no cause was supplied (`null` on the wire).
    pub error: Option<String>,
    /// The failure type, or `None` when no cause was supplied (`null` on the wire).
    pub exception: Option<String>,
    /// When the message failed, as Unix epoch milliseconds, UTC.
    pub failed_at: i64,
    /// The queue the message was consumed from.
    pub original_queue: String,
    /// The attempts the message had made when it was dead-lettered.
    pub attempts: u64,
    /// The language tag of the SDK that dead-lettered the message.
    pub lang: String,
}

impl DeadLetter {
    /// A block of empty strings and zeros, filled in member by member. Crate-private: a dead-letter
    /// block is built by the SDK (the DLQ helper) and read back by callers, never assembled outside.
    pub(crate) fn empty() -> Self {
        Self {
            reason: String::new(),
            error: None,
            exception: None,
            failed_at: 0,
            original_queue: String::new(),
            attempts: 0,
            lang: String::new(),
        }
    }
}

impl Envelope {
    /// An envelope with no identity and no data, the starting point of `decode`. Crate-private and
    /// deliberately not `Default`: an empty envelope is not a valid message and must not be buildable
    /// (and encodable) from outside the crate.
    pub(crate) fn empty() -> Self {
        Self {
            job: String::new(),
            trace_id: String::new(),
            data: None,
            meta: Meta::empty(),
            attempts: 0,
            dead_letter: None,
            extras: Vec::new(),
            meta_extras: Vec::new(),
        }
    }

    /// The message URN: the canonical `job`, with the inbound `urn` alias already resolved by
    /// [`decode`](crate::decode). Never trimmed on decode or re-emit.
    #[must_use]
    pub fn job(&self) -> &str {
        &self.job
    }

    /// Alias of [`Envelope::job`]; identity is the URN, never a class name.
    #[must_use]
    pub fn urn(&self) -> &str {
        &self.job
    }

    /// The correlation id, preserved unchanged across every hop.
    #[must_use]
    pub fn trace_id(&self) -> &str {
        &self.trace_id
    }

    /// The `meta` block.
    #[must_use]
    pub fn meta(&self) -> &Meta {
        &self.meta
    }

    /// The top-level transport retry counter.
    #[must_use]
    pub fn attempts(&self) -> u64 {
        self.attempts
    }

    /// Sets the retry counter, saturating at `i64::MAX` (the largest value every SDK reads back).
    pub fn set_attempts(&mut self, attempts: u64) {
        self.attempts = attempts.min(i64::MAX.unsigned_abs());
    }

    /// Adds one to the retry counter (the step of every retry, redrive and relay hop).
    pub fn increment_attempts(&mut self) {
        self.set_attempts(self.attempts.saturating_add(1));
    }

    /// The `dead_letter` block, present only on a dead-lettered message.
    #[must_use]
    pub fn dead_letter(&self) -> Option<&DeadLetter> {
        self.dead_letter.as_ref()
    }

    /// Attaches, replaces or (with `None`) removes the `dead_letter` block.
    pub fn set_dead_letter(&mut self, dead_letter: Option<DeadLetter>) {
        self.dead_letter = dead_letter;
    }

    /// The raw JSON text of `data` exactly as received or built, or `None` when it was absent or
    /// `null`.
    #[must_use]
    pub fn data_json(&self) -> Option<&str> {
        self.data.as_deref().map(RawValue::get)
    }

    /// Reads `data` into a caller type. The text is parsed lazily, here, not on decode.
    ///
    /// # Errors
    ///
    /// [`DecodeError::Data`] when `data` is absent or does not fit `T`.
    pub fn data<T: DeserializeOwned>(&self) -> Result<T, DecodeError> {
        serde_json::from_str(self.data_json().unwrap_or("null")).map_err(DecodeError::Data)
    }

    /// The unknown top-level members as `(key, raw JSON text)` pairs, in insertion order.
    pub fn extras(&self) -> impl Iterator<Item = (&str, &str)> {
        self.extras.iter().map(|(k, v)| (k.as_str(), v.get()))
    }

    /// The unknown `meta` members as `(key, raw JSON text)` pairs, in insertion order.
    pub fn meta_extras(&self) -> impl Iterator<Item = (&str, &str)> {
        self.meta_extras.iter().map(|(k, v)| (k.as_str(), v.get()))
    }

    /// Whether a consumer should accept this envelope: a non-blank URN, a supported
    /// `meta.schema_version`, a non-blank `trace_id` and a `data` object. It is the consumer-side
    /// counterpart of the producer JSON Schema, and it accepts the `urn` alias that the schema does
    /// not.
    #[must_use]
    pub fn accepts(&self) -> bool {
        !is_blank_ascii(&self.job)
            && self.meta.schema_version == i64::from(SCHEMA_VERSION)
            && self.data.is_some()
            && !is_blank_ascii(&self.trace_id)
    }

    /// Test-only hook for the conformance runner: places raw JSON members directly into the
    /// unknown-key containers, standing for extras carried over from an inbound message. Not part
    /// of the public API and not covered by semver.
    #[doc(hidden)]
    pub fn __set_extras_for_conformance(
        &mut self,
        top: &[(&str, &str)],
        meta: &[(&str, &str)],
    ) -> Result<(), serde_json::Error> {
        for (key, raw) in top {
            self.extras
                .push(((*key).to_owned(), RawValue::from_string((*raw).to_owned())?));
        }
        for (key, raw) in meta {
            self.meta_extras
                .push(((*key).to_owned(), RawValue::from_string((*raw).to_owned())?));
        }
        Ok(())
    }
}

/// The closed ASCII whitespace set of the conformance suite (ADR-0032 section 5): space, `\t`,
/// `\n`, `\v`, `\f`, `\r`. Unicode spaces (U+00A0, U+2003, U+3000, ...) are part of the value, so
/// this is deliberately not `str::trim`.
fn is_ascii_ws(c: char) -> bool {
    matches!(c, ' ' | '\t' | '\n' | '\u{0B}' | '\u{0C}' | '\r')
}

/// Trims [`is_ascii_ws`] from both ends.
pub(crate) fn trim_ascii(s: &str) -> &str {
    s.trim_matches(is_ascii_ws)
}

/// Whether `s` is empty or only ASCII whitespace.
pub(crate) fn is_blank_ascii(s: &str) -> bool {
    s.chars().all(is_ascii_ws)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ascii_trim_covers_exactly_the_six_characters() {
        assert_eq!(
            trim_ascii(" \t\n\u{0B}\u{0C}\rurn:a \r\u{0C}\u{0B}\n\t "),
            "urn:a"
        );
        for unicode_space in ["\u{00A0}", "\u{2003}", "\u{3000}"] {
            let s = format!("{unicode_space}urn:a{unicode_space}");
            assert_eq!(trim_ascii(&s), s);
            assert!(!is_blank_ascii(unicode_space));
        }
        assert!(is_blank_ascii(""));
        assert!(is_blank_ascii(" \t\n\u{0B}\u{0C}\r"));
    }

    #[test]
    fn attempts_saturate_at_i64_max() {
        let mut env = Envelope::empty();
        env.set_attempts(u64::MAX);
        assert_eq!(env.attempts(), i64::MAX.unsigned_abs());
        env.increment_attempts();
        assert_eq!(env.attempts(), i64::MAX.unsigned_abs());
    }
}
