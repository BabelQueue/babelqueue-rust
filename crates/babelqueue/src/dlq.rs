//! The `dead_letter` block (message-envelope.md section 10b, ADR-0009).

use std::time::{SystemTime, UNIX_EPOCH};

use crate::SOURCE_LANG;
use crate::envelope::{DeadLetter, Envelope};

/// Why a message failed: the error text and the type of the failure, as written to
/// `dead_letter.error` and `dead_letter.exception`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FailureCause {
    message: String,
    exception: String,
}

impl FailureCause {
    /// A cause with an explicit message and failure type name.
    #[must_use]
    pub fn new(message: impl Into<String>, exception: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            exception: exception.into(),
        }
    }

    /// A cause from an error value: its `Display` text and its Rust type name.
    #[must_use]
    pub fn from_error<E: std::error::Error + ?Sized>(error: &E) -> Self {
        Self::new(error.to_string(), public_type_name::<E>())
    }

    /// The failure message.
    #[must_use]
    pub fn message(&self) -> &str {
        &self.message
    }

    /// The failure type name.
    #[must_use]
    pub fn exception(&self) -> &str {
        &self.exception
    }
}

/// `std::any::type_name::<T>()` with this crate's private module segments removed, so the string
/// recorded in `dead_letter.exception` names the public path (`babelqueue::DecodeError`, not
/// `babelqueue::error::DecodeError`). `type_name` is not guaranteed stable across compiler
/// versions; the SDK's own failures use fixed names instead (see `decode_cause`).
pub(crate) fn public_type_name<T: ?Sized>() -> String {
    let mut name = std::any::type_name::<T>().to_owned();
    for private in [
        "error",
        "transport",
        "app",
        "dlq",
        "memory",
        "poison",
        "envelope",
        "codec",
    ] {
        name = strip_segment(&name, &format!("babelqueue::{private}::"));
    }
    name
}

/// Replaces `path` (for example `babelqueue::error::`) with `babelqueue::` wherever it starts a path:
/// at the beginning of the name or after a separator such as `<`, `,`, ` `, `(`, `&`, `[`. A match
/// inside a longer crate name (`acme_babelqueue::error::E`) is left alone.
fn strip_segment(name: &str, path: &str) -> String {
    let mut out = String::with_capacity(name.len());
    let mut rest = name;
    while let Some(at) = rest.find(path) {
        let boundary = rest[..at]
            .chars()
            .next_back()
            .is_none_or(|c| !(c.is_alphanumeric() || c == '_' || c == ':'));
        // `out` already holds what precedes `rest`, so the boundary also looks at it at the start.
        let boundary = if at == 0 {
            out.chars()
                .next_back()
                .is_none_or(|c| !(c.is_alphanumeric() || c == '_' || c == ':'))
        } else {
            boundary
        };
        out.push_str(&rest[..at]);
        out.push_str(if boundary { "babelqueue::" } else { path });
        rest = &rest[at + path.len()..];
    }
    out.push_str(rest);
    out
}

/// Builds the block this SDK writes: `failed_at` is now (Unix milliseconds, UTC) and `lang` is
/// `rust`. A missing cause is `null` on the wire.
pub(crate) fn dead_letter_block(
    reason: &str,
    original_queue: &str,
    attempts: u64,
    cause: Option<&FailureCause>,
) -> DeadLetter {
    let failed_at = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|d| i64::try_from(d.as_millis()).ok())
        .unwrap_or_default();
    DeadLetter {
        reason: reason.to_owned(),
        error: cause.map(|c| c.message.clone()),
        exception: cause.map(|c| c.exception.clone()),
        failed_at,
        original_queue: original_queue.to_owned(),
        attempts,
        lang: SOURCE_LANG.to_owned(),
    }
}

/// Returns `env` with a `dead_letter` block attached, recording why and where it failed.
///
/// The envelope is otherwise unchanged: `job`, `trace_id`, `data`, unknown keys and `attempts` are
/// re-emitted as they were. The block is always built afresh: an existing `dead_letter` block (a
/// message that is dead-lettered a second time, for example after a redrive) is replaced as a
/// whole, and unknown members of the old block are not carried. `reason` is `failed`,
/// `unknown_urn` or `poison`.
///
/// ```
/// use babelqueue::{MakeOptions, annotate};
///
/// let env = babelqueue::make("urn:babel:orders:created", &serde_json::json!({"order_id": 1}), MakeOptions::new())?;
/// let dead = annotate(env, "failed", "orders", 3, None);
/// assert_eq!(dead.dead_letter().map(|d| d.reason.as_str()), Some("failed"));
/// # Ok::<(), babelqueue::EncodeError>(())
/// ```
#[must_use]
pub fn annotate(
    mut env: Envelope,
    reason: &str,
    original_queue: &str,
    attempts: u64,
    cause: Option<&FailureCause>,
) -> Envelope {
    env.set_dead_letter(Some(dead_letter_block(
        reason,
        original_queue,
        attempts,
        cause,
    )));
    env
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{MakeOptions, decode, make};

    #[test]
    fn exception_names_use_public_paths() {
        assert_eq!(
            FailureCause::from_error(&crate::DecodeError::InvalidField {
                pointer: String::new(),
                expected: "x"
            })
            .exception(),
            "babelqueue::DecodeError"
        );
        assert_eq!(
            public_type_name::<crate::TransportError>(),
            "babelqueue::TransportError"
        );
        // Another crate's path is never rewritten, even when its name contains ours.
        assert_eq!(
            strip_segment(
                "acme_babelqueue::error::PaymentFailed",
                "babelqueue::error::"
            ),
            "acme_babelqueue::error::PaymentFailed"
        );
        assert_eq!(
            strip_segment(
                "Wrapper<my_babelqueue::app::E, babelqueue::app::F>",
                "babelqueue::app::"
            ),
            "Wrapper<my_babelqueue::app::E, babelqueue::F>"
        );
        assert_eq!(
            strip_segment("babelqueue::app::E", "babelqueue::app::"),
            "babelqueue::E"
        );
        assert_eq!(
            public_type_name::<crate::schema::InvalidPayload>(),
            "babelqueue::schema::InvalidPayload"
        );
    }

    #[test]
    fn annotate_replaces_an_existing_block_and_keeps_the_payload() {
        let env = make("urn:x:y", &serde_json::json!({"a": 1}), MakeOptions::new()).unwrap();
        let first = annotate(
            env,
            "failed",
            "q1",
            1,
            Some(&FailureCause::new("boom", "E")),
        );
        let second = annotate(first, "unknown_urn", "q2", 4, None);
        let block = second.dead_letter().unwrap();
        assert_eq!(block.reason, "unknown_urn");
        assert_eq!(block.original_queue, "q2");
        assert_eq!(block.attempts, 4);
        assert_eq!(block.error, None);
        assert_eq!(block.lang, "rust");
        assert!(block.failed_at > 1_700_000_000_000);
        let back = decode(&second.encode().unwrap()).unwrap().into_envelope();
        assert_eq!(back.data_json(), Some(r#"{"a":1}"#));
        assert_eq!(back.dead_letter(), Some(block));
    }
}
