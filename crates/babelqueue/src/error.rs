//! Error types of the codec. Hand-written `Display` + `std::error::Error` (ADR-0041 D2: no
//! `thiserror` in the core).

use std::error::Error;
use std::fmt;

use crate::codec::decode::Decoded;

/// Why a message body could not be decoded, or why its `data` could not be read.
///
/// On the consume path every variant except [`DecodeError::Data`] means the body is *poison*: it is
/// never handed to a handler (ADR-0035, ADR-0036 decision 4).
#[derive(Debug)]
#[non_exhaustive]
pub enum DecodeError {
    /// The body is not valid JSON (empty, truncated, a byte order mark, trailing data, `NaN`, a
    /// leading-zero number, invalid UTF-8, ...) or its top-level value is not an object. Line and column
    /// count in the body; problems found later inside a member are [`DecodeError::InvalidField`].
    Json(serde_json::Error),
    /// A member has the wrong JSON type or an invalid value: a non-object `data`, a `meta` that is
    /// not an object, an integer member that is fractional, in exponent form, negative or outside the
    /// signed 64-bit range, a `data` holding a number outside the `f64` range or a bad string escape
    /// (a lone surrogate), or a string member with a bad escape.
    InvalidField {
        /// RFC 6901 pointer of the offending member, for example `/meta/created_at`.
        pointer: String,
        /// What the member must be.
        expected: &'static str,
    },
    /// Neither a valid string `job` nor a valid string `urn` alias is present (ADR-0032 section 6).
    /// The envelope decoded so far, with its warnings, is available through
    /// [`DecodeError::partial`].
    NoIdentity(Box<Decoded>),
    /// The body decoded, but its `data` does not fit the requested type (or is absent).
    Data(serde_json::Error),
}

impl DecodeError {
    /// The envelope decoded so far when the failure is [`DecodeError::NoIdentity`]; `None` for every
    /// other failure. A consumer uses it to log the decode warnings and to read `attempts` of a
    /// message it is about to dead-letter.
    #[must_use]
    pub fn partial(&self) -> Option<&Decoded> {
        match self {
            Self::NoIdentity(decoded) => Some(decoded),
            _ => None,
        }
    }

    /// Whether the failure is a missing identity (as opposed to a malformed body).
    #[must_use]
    pub fn is_no_identity(&self) -> bool {
        matches!(self, Self::NoIdentity(_))
    }
}

impl fmt::Display for DecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Json(e) => write!(f, "babelqueue: invalid envelope JSON: {e}"),
            Self::InvalidField { pointer, expected } => {
                write!(
                    f,
                    "babelqueue: envelope member {pointer} must be {expected}"
                )
            }
            Self::NoIdentity(_) => {
                f.write_str("babelqueue: envelope has no valid job or urn identity")
            }
            Self::Data(e) => write!(f, "babelqueue: envelope data: {e}"),
        }
    }
}

impl Error for DecodeError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Json(e) | Self::Data(e) => Some(e),
            _ => None,
        }
    }
}

/// Why an envelope could not be built or encoded. Nothing is written when encode fails: a forbidden
/// or colliding key is rejected, never silently dropped (message-envelope.md section 10, ADR-0031).
#[derive(Debug)]
#[non_exhaustive]
pub enum EncodeError {
    /// The URN is empty after the ASCII trim.
    EmptyUrn,
    /// A forbidden non-canonical key (message-envelope.md section 10) was supplied.
    ForbiddenKey {
        /// RFC 6901 pointer of the key, for example `/meta/ts`.
        pointer: String,
    },
    /// A `meta` entry collides with a core key (`id`, `queue`, `lang`, `schema_version`,
    /// `created_at`), or an extra collides with a top-level core key.
    ReservedKey {
        /// RFC 6901 pointer of the key.
        pointer: String,
    },
    /// The same `meta` key was supplied more than once. A repeat is rejected, never merged.
    DuplicateKey {
        /// RFC 6901 pointer of the key.
        pointer: String,
    },
    /// A `meta` key is the empty string.
    EmptyKey,
    /// `data` does not serialize to a JSON object (a sequence, `null` or a scalar).
    DataNotObject,
    /// A `NaN` or infinite float was found; JSON cannot carry it.
    NonFiniteFloat,
    /// The value's `Serialize` implementation failed.
    Serialize(serde_json::Error),
    /// The operating system could not provide random bytes for a UUID.
    Entropy(String),
}

impl fmt::Display for EncodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyUrn => f.write_str("babelqueue: URN is empty"),
            Self::ForbiddenKey { pointer } => write!(
                f,
                "babelqueue: forbidden non-canonical envelope key {pointer} (message-envelope.md section 10)"
            ),
            Self::ReservedKey { pointer } => {
                write!(
                    f,
                    "babelqueue: key {pointer} collides with a core envelope key"
                )
            }
            Self::DuplicateKey { pointer } => {
                write!(f, "babelqueue: key {pointer} supplied more than once")
            }
            Self::EmptyKey => f.write_str("babelqueue: meta key must not be empty"),
            Self::DataNotObject => f.write_str("babelqueue: data must serialize to a JSON object"),
            Self::NonFiniteFloat => {
                f.write_str("babelqueue: NaN and infinite floats are not valid JSON")
            }
            Self::Serialize(e) => write!(f, "babelqueue: cannot serialize value: {e}"),
            Self::Entropy(e) => write!(f, "babelqueue: no random bytes for a UUID: {e}"),
        }
    }
}

impl Error for EncodeError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Serialize(e) => Some(e),
            _ => None,
        }
    }
}
