//! The dead-letter record of a poison body (ADR-0035, error-handling.md section 6).
//!
//! A body that is a strict RFC 8259 JSON object without a top-level `dead_letter` member is
//! *spliced* at byte level: every original byte is kept and only the `dead_letter` member is
//! inserted, so no value is ever re-encoded (a `1e400` or a 64-bit integer stays as written, a
//! repeated member name is not collapsed). Anything else is *wrapped* as
//! `{"raw": <string>, "raw_encoding"?: "base64", "dead_letter": ...}`: `raw` is the body as plain
//! text when it is valid UTF-8 and otherwise the standard base64 of the exact bytes with
//! `raw_encoding` `base64`. U+FFFD substitution never happens.

use crate::codec::encode::write_dead_letter;
use crate::dlq::{FailureCause, dead_letter_block};

/// Builds the dead-letter record of an undecodable `body` read from `original_queue`.
///
/// The `dead_letter` block carries reason `poison`, the given `attempts` and `cause` (what made the
/// body poison, when known).
///
/// ```
/// let record = babelqueue::poison_dead_letter_body(br#"{"job":"urn:x","data":{}}"#, "orders", 0, None);
/// let text = String::from_utf8(record).unwrap();
/// assert!(text.starts_with(r#"{"job":"urn:x","data":{},"dead_letter":{"reason":"poison""#));
///
/// let wrapped = babelqueue::poison_dead_letter_body(b"not json", "orders", 0, None);
/// assert!(String::from_utf8(wrapped).unwrap().starts_with(r#"{"raw":"not json","dead_letter""#));
/// ```
#[must_use]
pub fn poison_dead_letter_body(
    body: &[u8],
    original_queue: &str,
    attempts: u64,
    cause: Option<&FailureCause>,
) -> Vec<u8> {
    let block = dead_letter_block("poison", original_queue, attempts, cause);
    let mut dead_letter = Vec::new();
    // The block holds only valid UTF-8 strings and integers, so this cannot fail; a minimal block
    // still leaves a parseable record if it ever did.
    if write_dead_letter(&mut dead_letter, &block).is_err() {
        dead_letter = br#"{"reason":"poison"}"#.to_vec();
    }
    build_poison_record(body, &dead_letter)
}

fn build_poison_record(body: &[u8], dead_letter: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(body.len() + dead_letter.len() + 32);
    if is_spliceable_object(body) {
        let trimmed = trim_json_space(body);
        let inner = trim_json_space(&trimmed[1..trimmed.len() - 1]);
        if inner.is_empty() {
            out.extend_from_slice(b"{\"dead_letter\":");
        } else {
            out.extend_from_slice(&trimmed[..trimmed.len() - 1]);
            out.extend_from_slice(b",\"dead_letter\":");
        }
        out.extend_from_slice(dead_letter);
        out.push(b'}');
        return out;
    }
    out.extend_from_slice(b"{\"raw\":");
    match std::str::from_utf8(body) {
        Ok(text) => out.extend_from_slice(&json_string(text)),
        Err(_) => {
            out.extend_from_slice(&json_string(&base64_standard(body)));
            out.extend_from_slice(b",\"raw_encoding\":\"base64\"");
        }
    }
    out.extend_from_slice(b",\"dead_letter\":");
    out.extend_from_slice(dead_letter);
    out.push(b'}');
    out
}

fn json_string(text: &str) -> Vec<u8> {
    // Serializing a `&str` cannot fail.
    serde_json::to_vec(text).unwrap_or_else(|_| b"\"\"".to_vec())
}

fn is_json_space(c: u8) -> bool {
    matches!(c, b' ' | b'\t' | b'\r' | b'\n')
}

fn trim_json_space(mut bytes: &[u8]) -> &[u8] {
    while let [first, rest @ ..] = bytes {
        if !is_json_space(*first) {
            break;
        }
        bytes = rest;
    }
    while let [rest @ .., last] = bytes {
        if !is_json_space(*last) {
            break;
        }
        bytes = rest;
    }
    bytes
}

/// Standard base64 (RFC 4648 section 4) with padding.
fn base64_standard(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let b0 = u32::from(chunk[0]);
        let b1 = chunk.get(1).copied().map_or(0, u32::from);
        let b2 = chunk.get(2).copied().map_or(0, u32::from);
        let n = (b0 << 16) | (b1 << 8) | b2;
        let sextet = |shift: u32| char::from(ALPHABET[((n >> shift) & 0x3f) as usize]);
        out.push(sextet(18));
        out.push(sextet(12));
        out.push(if chunk.len() > 1 { sextet(6) } else { '=' });
        out.push(if chunk.len() > 2 { sextet(0) } else { '=' });
    }
    out
}

// ---------------------------------------------------------------------------------------------
// Strict JSON object check
// ---------------------------------------------------------------------------------------------

/// Whether `body` is a single strict RFC 8259 JSON object that is valid UTF-8, carries no unpaired
/// surrogate escape and has no top-level `dead_letter` member (ADR-0035 section 1).
///
/// The scan is iterative, so nesting depth is bounded only by the body size: a deeply nested body
/// is still a valid object and is spliced, which a recursive parser with a depth limit could not do.
pub(crate) fn is_spliceable_object(body: &[u8]) -> bool {
    if std::str::from_utf8(body).is_err() {
        return false;
    }
    matches!(scan_strict_object(body), Some(false))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Expect {
    Value,
    ValueOrEnd,
    KeyOrEnd,
    Key,
    Colon,
    AfterValue,
}

/// `Some(has_top_level_dead_letter)` when `b` is a strict JSON object; `None` otherwise.
fn scan_strict_object(b: &[u8]) -> Option<bool> {
    let mut i = skip_space(b, 0);
    if b.get(i) != Some(&b'{') {
        return None;
    }
    let mut stack: Vec<u8> = Vec::new();
    let mut expect = Expect::Value;
    let mut has_dead_letter = false;
    loop {
        i = skip_space(b, i);
        let c = *b.get(i)?;
        match expect {
            Expect::Value | Expect::ValueOrEnd => match c {
                b'{' => {
                    stack.push(b'{');
                    i += 1;
                    expect = Expect::KeyOrEnd;
                }
                b'[' => {
                    stack.push(b'[');
                    i += 1;
                    expect = Expect::ValueOrEnd;
                }
                b']' if expect == Expect::ValueOrEnd => {
                    stack.pop();
                    i += 1;
                    expect = Expect::AfterValue;
                }
                b'"' => {
                    i = scan_string(b, i, None)?;
                    expect = Expect::AfterValue;
                }
                b'-' | b'0'..=b'9' => {
                    i = scan_number(b, i)?;
                    expect = Expect::AfterValue;
                }
                b't' => {
                    i = scan_literal(b, i, b"true")?;
                    expect = Expect::AfterValue;
                }
                b'f' => {
                    i = scan_literal(b, i, b"false")?;
                    expect = Expect::AfterValue;
                }
                b'n' => {
                    i = scan_literal(b, i, b"null")?;
                    expect = Expect::AfterValue;
                }
                _ => return None,
            },
            Expect::KeyOrEnd | Expect::Key => match c {
                b'}' if expect == Expect::KeyOrEnd => {
                    stack.pop();
                    i += 1;
                    expect = Expect::AfterValue;
                }
                b'"' => {
                    let mut key = (stack.len() == 1).then(String::new);
                    i = scan_string(b, i, key.as_mut())?;
                    if key.as_deref() == Some("dead_letter") {
                        has_dead_letter = true;
                    }
                    expect = Expect::Colon;
                }
                _ => return None,
            },
            Expect::Colon => {
                if c != b':' {
                    return None;
                }
                i += 1;
                expect = Expect::Value;
            }
            Expect::AfterValue => {
                let top = *stack.last()?;
                match c {
                    b',' => {
                        i += 1;
                        expect = if top == b'{' {
                            Expect::Key
                        } else {
                            Expect::Value
                        };
                    }
                    b'}' if top == b'{' => {
                        stack.pop();
                        i += 1;
                    }
                    b']' if top == b'[' => {
                        stack.pop();
                        i += 1;
                    }
                    _ => return None,
                }
            }
        }
        if stack.is_empty() {
            break;
        }
    }
    (skip_space(b, i) == b.len()).then_some(has_dead_letter)
}

fn skip_space(b: &[u8], mut i: usize) -> usize {
    while b.get(i).is_some_and(|c| is_json_space(*c)) {
        i += 1;
    }
    i
}

fn scan_literal(b: &[u8], i: usize, literal: &[u8]) -> Option<usize> {
    b.get(i..i + literal.len())
        .is_some_and(|s| s == literal)
        .then_some(i + literal.len())
}

/// `-?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][+-]?[0-9]+)?`, returning the index past the number.
fn scan_number(b: &[u8], mut i: usize) -> Option<usize> {
    let digits = |b: &[u8], mut i: usize| {
        let start = i;
        while b.get(i).is_some_and(u8::is_ascii_digit) {
            i += 1;
        }
        (i > start).then_some(i)
    };
    if b.get(i) == Some(&b'-') {
        i += 1;
    }
    match b.get(i)? {
        b'0' => i += 1,
        b'1'..=b'9' => i = digits(b, i)?,
        _ => return None,
    }
    if b.get(i) == Some(&b'.') {
        i = digits(b, i + 1)?;
    }
    if matches!(b.get(i), Some(b'e' | b'E')) {
        i += 1;
        if matches!(b.get(i), Some(b'+' | b'-')) {
            i += 1;
        }
        i = digits(b, i)?;
    }
    Some(i)
}

/// Scans the string literal starting at `b[start]` (a quote) and returns the index past its closing
/// quote. `None` for a control character, a bad escape or an unpaired surrogate escape. When `key`
/// is given the unescaped text is collected into it.
fn scan_string(b: &[u8], start: usize, mut key: Option<&mut String>) -> Option<usize> {
    let mut i = start + 1;
    loop {
        let c = *b.get(i)?;
        match c {
            b'"' => return Some(i + 1),
            0x00..=0x1f => return None,
            b'\\' => {
                let e = *b.get(i + 1)?;
                let simple = match e {
                    b'"' => Some('"'),
                    b'\\' => Some('\\'),
                    b'/' => Some('/'),
                    b'b' => Some('\u{8}'),
                    b'f' => Some('\u{c}'),
                    b'n' => Some('\n'),
                    b'r' => Some('\r'),
                    b't' => Some('\t'),
                    b'u' => None,
                    _ => return None,
                };
                if let Some(ch) = simple {
                    if let Some(k) = key.as_deref_mut() {
                        k.push(ch);
                    }
                    i += 2;
                    continue;
                }
                let cp = hex4(b, i + 2)?;
                i += 6;
                let ch = match cp {
                    0xD800..=0xDBFF => {
                        if b.get(i) != Some(&b'\\') || b.get(i + 1) != Some(&b'u') {
                            return None;
                        }
                        let low = hex4(b, i + 2)?;
                        if !(0xDC00..=0xDFFF).contains(&low) {
                            return None;
                        }
                        i += 6;
                        char::from_u32(0x1_0000 + ((cp - 0xD800) << 10) + (low - 0xDC00))
                    }
                    0xDC00..=0xDFFF => return None,
                    _ => char::from_u32(cp),
                };
                if let (Some(k), Some(ch)) = (key.as_deref_mut(), ch) {
                    k.push(ch);
                }
            }
            _ => {
                // The body is valid UTF-8, so a multi-byte sequence is copied whole.
                let len = utf8_len(c);
                if let Some(k) = key.as_deref_mut() {
                    k.push_str(std::str::from_utf8(b.get(i..i + len)?).ok()?);
                }
                i += len;
            }
        }
    }
}

fn utf8_len(first: u8) -> usize {
    match first {
        0xF0..=0xFF => 4,
        0xE0..=0xEF => 3,
        0xC0..=0xDF => 2,
        _ => 1,
    }
}

fn hex4(b: &[u8], at: usize) -> Option<u32> {
    let digits = b.get(at..at + 4)?;
    digits.iter().try_fold(0u32, |acc, c| {
        char::from(*c).to_digit(16).map(|d| (acc << 4) | d)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(body: &[u8]) -> String {
        String::from_utf8(poison_dead_letter_body(body, "orders", 2, None)).unwrap()
    }

    #[test]
    fn spliceable_objects() {
        for ok in [
            r"{}",
            r#" {"a":1} "#,
            r#"{"a":[1,2,{"b":null}],"c":"é😀"}"#,
            r#"{"n":1e400,"m":-0.0e+5}"#,
            r#"{"a":1,"a":2}"#,
        ] {
            assert!(is_spliceable_object(ok.as_bytes()), "{ok}");
        }
    }

    #[test]
    fn rejected_bodies() {
        for bad in [
            "",
            "[]",
            "null",
            r#"{"a":1,}"#,
            r#"{"a":01}"#,
            r#"{"a":NaN}"#,
            r#"{"a":1} x"#,
            "\u{feff}{}",
            r#"{"a":"\ud800"}"#,
            r#"{"a":"\udc00"}"#,
            r#"{"a":"\ud800A"}"#,
            "{\"a\":\"tab\tinside\"}",
            r#"{"a":[1}"#,
            r#"{"a":{]}"#,
            r#"{"dead_letter":1}"#,
            r#"{"dead_letter":1}"#,
            r#"{"a":.5}"#,
            r#"{"a":1.}"#,
            r#"{"a":"\x"}"#,
        ] {
            assert!(!is_spliceable_object(bad.as_bytes()), "{bad:?}");
        }
        assert!(!is_spliceable_object(b"{\"a\":\"\xff\"}"));
    }

    #[test]
    fn a_nested_dead_letter_key_does_not_block_a_splice() {
        assert!(is_spliceable_object(br#"{"a":{"dead_letter":1}}"#));
    }

    #[test]
    fn deep_nesting_is_spliced_without_recursion() {
        let mut body = String::from("{\"a\":");
        body.push_str(&"[".repeat(100_000));
        body.push_str(&"]".repeat(100_000));
        body.push('}');
        assert!(is_spliceable_object(body.as_bytes()));
    }

    #[test]
    fn splice_keeps_every_byte_and_appends_the_block() {
        let out = record(br#"{"n":1e400,"n":2}"#);
        assert!(
            out.starts_with(r#"{"n":1e400,"n":2,"dead_letter":{"reason":"poison","error":null"#)
        );
        assert!(out.ends_with(r#""original_queue":"orders","attempts":2,"lang":"rust"}}"#));
    }

    #[test]
    fn an_empty_object_gets_only_the_block() {
        assert!(record(b" { } ").starts_with(r#"{"dead_letter":{"reason":"poison""#));
    }

    #[test]
    fn invalid_utf8_is_base64_never_replacement() {
        let out = record(b"{\"a\":\"\xff\xfe\"}");
        assert!(out.contains(r#""raw":"eyJhIjoi//4ifQ==","raw_encoding":"base64","dead_letter""#));
        assert!(!out.contains('\u{fffd}'));
    }

    #[test]
    fn base64_padding() {
        assert_eq!(base64_standard(b""), "");
        assert_eq!(base64_standard(b"f"), "Zg==");
        assert_eq!(base64_standard(b"fo"), "Zm8=");
        assert_eq!(base64_standard(b"foo"), "Zm9v");
        assert_eq!(base64_standard(b"foob"), "Zm9vYg==");
    }

    #[test]
    fn wrapper_for_non_objects_and_for_an_existing_dead_letter_key() {
        assert!(record(b"[1]").starts_with(r#"{"raw":"[1]","dead_letter""#));
        assert!(
            record(br#"{"dead_letter":1}"#)
                .starts_with(r#"{"raw":"{\"dead_letter\":1}","dead_letter""#)
        );
    }
}
