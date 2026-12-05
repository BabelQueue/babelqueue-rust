//! Optional, dependency-free per-URN payload validation (ADR-0024).
//!
//! A [`Provider`] supplies a JSON Schema for a message URN and the message's `data` is validated
//! against it. It is opt-in: a URN with no registered schema is never validated.
//!
//! The validator is an intentionally small subset of JSON Schema (draft-07), enough to describe a
//! message's `data`: `type` (a name or a union array), `required`, `properties`,
//! `additionalProperties` (boolean), `items`, `enum`, `const`, `minLength`, `maxLength` and
//! `minimum`. A keyword outside the subset never changes a verdict (it is evaluated as if absent),
//! but parsing a schema reports one [`SchemaWarning`] per unsupported keyword occurrence
//! ([`Schema::warnings`]), so a silently unenforced constraint is never a surprise. The `jsonschema`
//! crate is deliberately not used (GR-7).

use std::collections::BTreeMap;
use std::error::Error;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use serde_json::{Number, Value};

use crate::app::{HandlerError, HandlerFuture};
use crate::envelope::Envelope;
use crate::transport::Delivery;

/// One unsupported keyword found when a schema was parsed. The schema is evaluated as if the
/// keyword were absent, so a warning never changes a verdict.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SchemaWarning {
    /// The RFC 6901 JSON Pointer, within the schema document, of the schema object carrying the
    /// keyword: `""` for the root, then `/properties/<name>`, `/items`, `/additionalProperties`
    /// (property names escaped `~` to `~0`, `/` to `~1`).
    pub pointer: String,
    /// The unsupported keyword, for example `pattern`.
    pub keyword: String,
}

impl fmt::Display for SchemaWarning {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "schema: unsupported keyword {:?} at {:?} is ignored",
            self.keyword, self.pointer
        )
    }
}

/// A schema document that could not be parsed.
#[derive(Debug)]
pub enum SchemaError {
    /// The document is not valid JSON.
    Json(serde_json::Error),
    /// The document is valid JSON but its root is not an object.
    NotAnObject,
}

impl fmt::Display for SchemaError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Json(e) => write!(f, "schema: parse: {e}"),
            Self::NotAnObject => f.write_str("schema: the document root must be a JSON object"),
        }
    }
}

impl Error for SchemaError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Json(e) => Some(e),
            Self::NotAnObject => None,
        }
    }
}

const TYPE_NAMES: [&str; 7] = [
    "object", "array", "string", "integer", "number", "boolean", "null",
];

const SUPPORTED: [&str; 10] = [
    "type",
    "required",
    "properties",
    "additionalProperties",
    "items",
    "enum",
    "const",
    "minLength",
    "maxLength",
    "minimum",
];

const ANNOTATION: [&str; 7] = [
    "$schema",
    "$id",
    "title",
    "description",
    "examples",
    "default",
    "$comment",
];

/// A parsed (subset) JSON Schema node.
#[derive(Debug, Clone, Default)]
pub struct Schema {
    types: Vec<String>,
    required: Vec<String>,
    properties: BTreeMap<String, Schema>,
    additional_properties: Option<bool>,
    items: Option<Box<Schema>>,
    enumeration: Option<Vec<Value>>,
    constant: Option<Value>,
    min_length: Option<i64>,
    max_length: Option<i64>,
    minimum: Option<f64>,
    warnings: Vec<SchemaWarning>,
}

impl Schema {
    /// Parses a (subset) JSON Schema document. Every unsupported keyword is reported once per
    /// occurrence through [`Schema::warnings`]; the annotation keywords (`$schema`, `$id`, `title`,
    /// `description`, `examples`, `default`, `$comment`) and every `x-*` extension keyword never warn.
    ///
    /// # Errors
    ///
    /// [`SchemaError`] when the document is not a JSON object.
    ///
    /// ```
    /// use babelqueue::Schema;
    ///
    /// let schema = Schema::parse(br#"{"type":"object","required":["order_id"],"properties":{"order_id":{"type":"integer","minimum":1}}}"#)?;
    /// assert!(schema.validate(&serde_json::json!({"order_id": 7})).is_empty());
    /// assert!(!schema.validate(&serde_json::json!({})).is_empty());
    /// # Ok::<(), babelqueue::SchemaError>(())
    /// ```
    pub fn parse(raw: &[u8]) -> Result<Self, SchemaError> {
        let doc: Value = serde_json::from_slice(raw).map_err(SchemaError::Json)?;
        let Value::Object(map) = &doc else {
            return Err(SchemaError::NotAnObject);
        };
        let mut schema = Self::from_map(map);
        collect_warnings(map, "", &mut schema.warnings);
        Ok(schema)
    }

    /// The unsupported-keyword warnings [`Schema::parse`] produced for the document, in a
    /// deterministic order. Empty for a schema inside the supported subset.
    #[must_use]
    pub fn warnings(&self) -> &[SchemaWarning] {
        &self.warnings
    }

    fn from_map(map: &serde_json::Map<String, Value>) -> Self {
        let mut s = Self::default();
        match map.get("type") {
            Some(Value::String(t)) => s.types.push(t.clone()),
            Some(Value::Array(list)) => {
                s.types
                    .extend(list.iter().filter_map(Value::as_str).map(str::to_owned));
            }
            _ => {}
        }
        if let Some(Value::Array(req)) = map.get("required") {
            s.required
                .extend(req.iter().filter_map(Value::as_str).map(str::to_owned));
        }
        if let Some(Value::Object(props)) = map.get("properties") {
            for (name, sub) in props {
                if let Value::Object(sub) = sub {
                    s.properties.insert(name.clone(), Self::from_map(sub));
                }
            }
        }
        if let Some(Value::Bool(b)) = map.get("additionalProperties") {
            s.additional_properties = Some(*b);
        }
        if let Some(Value::Object(items)) = map.get("items") {
            s.items = Some(Box::new(Self::from_map(items)));
        }
        if let Some(Value::Array(values)) = map.get("enum") {
            s.enumeration = Some(values.clone());
        }
        if let Some(c) = map.get("const") {
            s.constant = Some(c.clone());
        }
        // A fractional length bound is truncated toward zero; the cast saturates.
        s.min_length = map.get("minLength").and_then(length_bound);
        s.max_length = map.get("maxLength").and_then(length_bound);
        s.minimum = map.get("minimum").and_then(Value::as_f64);
        s
    }

    /// Checks `value` against the schema and returns the sorted, human-readable violations. An
    /// empty result means the value is valid.
    #[must_use]
    pub fn validate(&self, value: &Value) -> Vec<String> {
        let mut errors = Vec::new();
        self.check("", value, &mut errors);
        errors.sort();
        errors
    }

    fn check(&self, path: &str, value: &Value, errors: &mut Vec<String>) {
        let at = |msg: String| {
            if path.is_empty() {
                msg
            } else {
                format!("{path}: {msg}")
            }
        };
        if let Some(c) = &self.constant {
            if !json_equal(value, c) {
                errors.push(at(format!("must equal const {c}")));
            }
        }
        if let Some(values) = &self.enumeration {
            if !values.iter().any(|e| json_equal(value, e)) {
                errors.push(at("value is not one of the allowed enum values".to_owned()));
            }
        }
        let types: Vec<&str> = self
            .types
            .iter()
            .map(String::as_str)
            .filter(|t| TYPE_NAMES.contains(t))
            .collect();
        if types.is_empty() {
            return;
        }
        let Some(matched) = types.iter().copied().find(|t| matches_type(t, value)) else {
            errors.push(at(if let [only] = types.as_slice() {
                type_message(only).to_owned()
            } else {
                format!("must be one of the types {}", types.join(", "))
            }));
            return;
        };
        match matched {
            "object" => self.check_object(path, value, errors, &at),
            "array" => self.check_array(path, value, errors),
            "string" => {
                // Lengths count Unicode code points: not UTF-8 bytes, UTF-16 units or grapheme
                // clusters (the cross-SDK rule).
                let n = value.as_str().map_or(0, |s| s.chars().count());
                let n = i64::try_from(n).unwrap_or(i64::MAX);
                if let Some(min) = self.min_length {
                    if n < min {
                        errors.push(at(format!("must be at least {min} characters")));
                    }
                }
                if let Some(max) = self.max_length {
                    if n > max {
                        errors.push(at(format!("must be at most {max} characters")));
                    }
                }
            }
            "integer" | "number" => {
                if let (Some(min), Some(f)) = (self.minimum, value.as_f64()) {
                    if f < min {
                        errors.push(at(format!("must be >= {min}")));
                    }
                }
            }
            _ => {}
        }
    }

    fn check_object(
        &self,
        path: &str,
        value: &Value,
        errors: &mut Vec<String>,
        at: &dyn Fn(String) -> String,
    ) {
        let Value::Object(obj) = value else {
            errors.push(at("must be an object".to_owned()));
            return;
        };
        for req in &self.required {
            if !obj.contains_key(req) {
                errors.push(at(format!("missing required property {req:?}")));
            }
        }
        for (key, v) in obj {
            if let Some(sub) = self.properties.get(key) {
                sub.check(&join(path, key), v, errors);
            } else if self.additional_properties == Some(false) {
                errors.push(at(format!("additional property {key:?} is not allowed")));
            }
        }
    }

    fn check_array(&self, path: &str, value: &Value, errors: &mut Vec<String>) {
        let Value::Array(list) = value else {
            errors.push(if path.is_empty() {
                "must be an array".to_owned()
            } else {
                format!("{path}: must be an array")
            });
            return;
        };
        if let Some(items) = &self.items {
            for (i, item) in list.iter().enumerate() {
                items.check(&format!("{path}[{i}]"), item, errors);
            }
        }
    }
}

fn length_bound(v: &Value) -> Option<i64> {
    #[allow(clippy::cast_possible_truncation)]
    v.as_f64().filter(|f| f.is_finite()).map(|f| f as i64)
}

fn join(path: &str, key: &str) -> String {
    if path.is_empty() {
        key.to_owned()
    } else {
        format!("{path}.{key}")
    }
}

fn type_message(name: &str) -> &'static str {
    match name {
        "object" => "must be an object",
        "array" => "must be an array",
        "string" => "must be a string",
        "integer" => "must be an integer",
        "number" => "must be a number",
        "boolean" => "must be a boolean",
        _ => "must be null",
    }
}

fn matches_type(name: &str, value: &Value) -> bool {
    match name {
        "object" => value.is_object(),
        "array" => value.is_array(),
        "string" => value.is_string(),
        "integer" => matches!(value, Value::Number(n) if is_integral(n)),
        "number" => value.is_number(),
        "boolean" => value.is_boolean(),
        "null" => value.is_null(),
        _ => false,
    }
}

/// A number whose mathematical value is integral: `1.0`, `1e0` and `1e2` are integers, `1.5` is not
/// (draft-07).
fn is_integral(n: &Number) -> bool {
    n.is_i64()
        || n.is_u64()
        || n.as_f64()
            .is_some_and(|f| f.is_finite() && f.fract() == 0.0)
}

/// A number as either an exact integer or a non-integral float, so `1`, `1.0` and `1e0` compare
/// equal by mathematical value.
#[derive(PartialEq)]
enum Exact {
    Int(i128),
    Frac(f64),
}

fn exact(n: &Number) -> Exact {
    if let Some(i) = n.as_i64() {
        return Exact::Int(i128::from(i));
    }
    if let Some(u) = n.as_u64() {
        return Exact::Int(i128::from(u));
    }
    let f = n.as_f64().unwrap_or(f64::NAN);
    // |f| < 1e38 fits an i128, and an integral f64 converts exactly.
    #[allow(clippy::cast_possible_truncation)]
    if f.is_finite() && f.fract() == 0.0 && f.abs() < 1e38 {
        Exact::Int(f as i128)
    } else {
        Exact::Frac(f)
    }
}

/// Equality as `const` and `enum` require: numbers by mathematical value, recursively inside arrays
/// (element by element, in order) and objects (same key set, key order irrelevant). A boolean
/// never equals a number, a string never equals a number and `null` equals only `null`.
fn json_equal(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Number(x), Value::Number(y)) => exact(x) == exact(y),
        (Value::Array(x), Value::Array(y)) => {
            x.len() == y.len() && x.iter().zip(y).all(|(p, q)| json_equal(p, q))
        }
        (Value::Object(x), Value::Object(y)) => {
            x.len() == y.len()
                && x.iter()
                    .all(|(k, p)| y.get(k).is_some_and(|q| json_equal(p, q)))
        }
        _ => a == b,
    }
}

/// Walks the schema document the way the conformance suite pins it: only into the values of
/// `properties`, `items` and `additionalProperties` (each when a JSON object), and never into the
/// value of an unsupported keyword.
fn collect_warnings(
    map: &serde_json::Map<String, Value>,
    pointer: &str,
    out: &mut Vec<SchemaWarning>,
) {
    let mut keys: Vec<&String> = map.keys().collect();
    keys.sort();
    for k in keys {
        if SUPPORTED.contains(&k.as_str())
            || ANNOTATION.contains(&k.as_str())
            || k.starts_with("x-")
        {
            continue;
        }
        out.push(SchemaWarning {
            pointer: pointer.to_owned(),
            keyword: k.clone(),
        });
    }
    if let Some(Value::Object(props)) = map.get("properties") {
        let mut names: Vec<&String> = props.keys().collect();
        names.sort();
        for name in names {
            if let Some(Value::Object(sub)) = props.get(name) {
                let escaped = name.replace('~', "~0").replace('/', "~1");
                collect_warnings(sub, &format!("{pointer}/properties/{escaped}"), out);
            }
        }
    }
    if let Some(Value::Object(items)) = map.get("items") {
        collect_warnings(items, &format!("{pointer}/items"), out);
    }
    if let Some(Value::Object(extra)) = map.get("additionalProperties") {
        collect_warnings(extra, &format!("{pointer}/additionalProperties"), out);
    }
}

// ---------------------------------------------------------------------------------------------
// Providers and the handler decorator
// ---------------------------------------------------------------------------------------------

/// A source of per-URN data schemas. [`MapProvider`] is the in-memory reference; a production
/// provider (a registry client, an embedded bundle) implements the same single method.
pub trait Provider: Send + Sync {
    /// The schema registered for `urn`, or `None` when it has none (validation is then skipped).
    fn schema(&self, urn: &str) -> Option<Arc<Schema>>;
}

/// An in-memory [`Provider`]. It is read-only after construction.
#[derive(Debug, Clone, Default)]
pub struct MapProvider {
    schemas: BTreeMap<String, Arc<Schema>>,
}

impl MapProvider {
    /// An empty provider.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers the raw JSON Schema of `urn`, replacing an earlier one.
    ///
    /// # Errors
    ///
    /// [`SchemaError`] when `raw` is not a JSON object.
    pub fn with_schema(mut self, urn: impl Into<String>, raw: &[u8]) -> Result<Self, SchemaError> {
        self.schemas
            .insert(urn.into(), Arc::new(Schema::parse(raw)?));
        Ok(self)
    }
}

impl Provider for MapProvider {
    fn schema(&self, urn: &str) -> Option<Arc<Schema>> {
        self.schemas.get(urn).cloned()
    }
}

/// The message `data` does not match the schema registered for its URN.
#[derive(Debug)]
pub struct InvalidPayload {
    /// The URN whose schema was violated.
    pub urn: String,
    /// The violations, sorted.
    pub violations: Vec<String>,
}

impl fmt::Display for InvalidPayload {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "babelqueue/schema: message data does not match its URN schema for {:?}: {}",
            self.urn,
            self.violations.join("; ")
        )
    }
}

impl Error for InvalidPayload {}

/// The producer-side guard: validates `data` against the schema registered for `urn`. It returns
/// `Ok` when the data is valid or when no schema is registered (opt-in).
///
/// # Errors
///
/// [`InvalidPayload`] listing the violations.
pub fn check(provider: &dyn Provider, urn: &str, data: &Value) -> Result<(), InvalidPayload> {
    let Some(schema) = provider.schema(urn) else {
        return Ok(());
    };
    let violations = schema.validate(data);
    if violations.is_empty() {
        Ok(())
    } else {
        Err(InvalidPayload {
            urn: urn.to_owned(),
            violations,
        })
    }
}

/// Decorates `handler` to validate each message's `data` against its URN schema before the handler
/// runs (a consumer-side safety net). Valid data, or no schema for the URN, runs the handler
/// unchanged; invalid data returns [`InvalidPayload`], so the message takes the retry and
/// dead-letter path. Because invalid data will not become valid on retry it exhausts its attempts
/// and is dead-lettered: prefer [`check`] on the producer side to keep it out of the queue.
pub fn wrap<P, F, Fut>(
    provider: Arc<P>,
    handler: F,
) -> impl Fn(Arc<Envelope>, Arc<Delivery>) -> HandlerFuture + Send + Sync + 'static
where
    P: Provider + 'static,
    F: Fn(Arc<Envelope>, Arc<Delivery>) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<(), HandlerError>> + Send + 'static,
{
    let handler = Arc::new(handler);
    move |env: Arc<Envelope>, delivery: Arc<Delivery>| -> Pin<Box<dyn Future<Output = _> + Send>> {
        let provider = Arc::clone(&provider);
        let handler = Arc::clone(&handler);
        Box::pin(async move {
            if provider.schema(env.urn()).is_some() {
                let data: Value = env.data().map_err(HandlerError::from)?;
                check(&*provider, env.urn(), &data).map_err(HandlerError::from)?;
            }
            handler(env, delivery).await
        })
    }
}
