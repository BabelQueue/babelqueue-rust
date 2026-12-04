//! The conformance `results.json` model (ADR-0032 section 2).
//!
//! A conformance runner records the outcome of every case it ran with [`Results::record`] and
//! writes the file with [`Results::write`]. The shape follows `schema/results.schema.json` of the
//! vendored suite; [`Results::schema_violations`] re-checks the invariants of that schema in code,
//! so the file is validated without a JSON Schema library.
//!
//! This is conformance tooling, not part of the messaging API: the runners of this workspace use
//! it, and an application has no reason to.

use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::{Map, Value, json};

/// The outcome of one conformance case.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Status {
    /// The case ran and met its expectation.
    Pass,
    /// The case ran and did not meet its expectation.
    Fail,
    /// The case was not run; only legal with a reason that cites an ADR.
    Skip,
}

impl Status {
    fn as_str(self) -> &'static str {
        match self {
            Self::Pass => "pass",
            Self::Fail => "fail",
            Self::Skip => "skip",
        }
    }

    fn parse(text: &str) -> Option<Self> {
        match text {
            "pass" => Some(Self::Pass),
            "fail" => Some(Self::Fail),
            "skip" => Some(Self::Skip),
            _ => None,
        }
    }
}

/// One case result: a status and, for a failure or a skip, the reason.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CaseResult {
    /// The outcome.
    pub status: Status,
    /// Why the case failed or was skipped. A skip must cite an `ADR-NNNN`.
    pub reason: Option<String>,
}

impl CaseResult {
    /// A passing case.
    #[must_use]
    pub fn pass() -> Self {
        Self {
            status: Status::Pass,
            reason: None,
        }
    }

    /// A failing case with its reason.
    #[must_use]
    pub fn fail(reason: impl Into<String>) -> Self {
        Self {
            status: Status::Fail,
            reason: Some(reason.into()),
        }
    }

    /// A skipped case; `reason` must cite the authorising ADR.
    #[must_use]
    pub fn skip(reason: impl Into<String>) -> Self {
        Self {
            status: Status::Skip,
            reason: Some(reason.into()),
        }
    }
}

/// The results of running one package against the conformance suite.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Results {
    /// Package identity, for example `babelqueue-rust/babelqueue`.
    pub sdk: String,
    /// The version of the package under test.
    pub version: String,
    /// The suite version the run was made against (the value of `CONFORMANCE_VERSION`).
    pub conformance_version: String,
    /// RFC 3339 timestamp of the run.
    pub generated_at: String,
    /// Every binding the package carries, derived from the workspace's transport crates.
    pub bindings: Vec<String>,
    /// Section name, then case id, then result.
    pub sections: BTreeMap<String, BTreeMap<String, CaseResult>>,
}

const BINDINGS: [&str; 8] = [
    "redis", "amqp", "sqs", "asb", "pulsar", "kafka", "artemis", "otel",
];

impl Results {
    /// An empty result set stamped with the current time.
    #[must_use]
    pub fn new(
        sdk: impl Into<String>,
        version: impl Into<String>,
        conformance_version: impl Into<String>,
    ) -> Self {
        Self {
            sdk: sdk.into(),
            version: version.into(),
            conformance_version: conformance_version.into(),
            generated_at: rfc3339_utc(SystemTime::now()),
            bindings: Vec::new(),
            sections: BTreeMap::new(),
        }
    }

    /// Records the result of one case, replacing an earlier one with the same id.
    pub fn record(&mut self, section: &str, case_id: &str, result: CaseResult) {
        self.sections
            .entry(section.to_owned())
            .or_default()
            .insert(case_id.to_owned(), result);
    }

    /// Adds the sections and bindings of `other` into this set (a later runner of the same
    /// package, for example a transport crate). Cases of `other` win on a clash.
    pub fn merge(&mut self, other: Self) {
        for binding in other.bindings {
            if !self.bindings.contains(&binding) {
                self.bindings.push(binding);
            }
        }
        self.bindings.sort();
        for (section, cases) in other.sections {
            self.sections.entry(section).or_default().extend(cases);
        }
    }

    /// The JSON document, shaped like `schema/results.schema.json`.
    #[must_use]
    pub fn to_json(&self) -> Value {
        let mut sections = Map::new();
        for (section, cases) in &self.sections {
            let mut out = Map::new();
            for (id, result) in cases {
                let mut entry = Map::new();
                entry.insert("status".to_owned(), json!(result.status.as_str()));
                if let Some(reason) = &result.reason {
                    entry.insert("reason".to_owned(), json!(reason));
                }
                out.insert(id.clone(), Value::Object(entry));
            }
            sections.insert(section.clone(), Value::Object(out));
        }
        json!({
            "sdk": self.sdk,
            "version": self.version,
            "conformance_version": self.conformance_version,
            "generated_at": self.generated_at,
            "bindings": self.bindings,
            "sections": sections,
        })
    }

    /// Reads a results document back.
    ///
    /// # Errors
    ///
    /// A description of the first member that is missing or has the wrong type.
    pub fn from_json(doc: &Value) -> Result<Self, String> {
        let text = |key: &str| -> Result<String, String> {
            doc.get(key)
                .and_then(Value::as_str)
                .map(str::to_owned)
                .ok_or_else(|| format!("{key} must be a string"))
        };
        let bindings = doc
            .get("bindings")
            .and_then(Value::as_array)
            .ok_or("bindings must be an array")?
            .iter()
            .map(|b| {
                b.as_str()
                    .map(str::to_owned)
                    .ok_or("binding must be a string")
            })
            .collect::<Result<Vec<_>, _>>()?;
        let mut results = Self {
            sdk: text("sdk")?,
            version: text("version")?,
            conformance_version: text("conformance_version")?,
            generated_at: text("generated_at")?,
            bindings,
            sections: BTreeMap::new(),
        };
        let sections = doc
            .get("sections")
            .and_then(Value::as_object)
            .ok_or("sections must be an object")?;
        for (section, cases) in sections {
            let cases = cases
                .as_object()
                .ok_or_else(|| format!("section {section} must be an object"))?;
            for (id, case) in cases {
                let status = case
                    .get("status")
                    .and_then(Value::as_str)
                    .and_then(Status::parse)
                    .ok_or_else(|| format!("{section}/{id}: status must be pass, fail or skip"))?;
                let reason = case
                    .get("reason")
                    .and_then(Value::as_str)
                    .map(str::to_owned);
                results.record(section, id, CaseResult { status, reason });
            }
        }
        Ok(results)
    }

    /// Reads `path`, or `None` when it does not exist.
    ///
    /// # Errors
    ///
    /// An I/O error, or invalid JSON or an invalid shape as [`io::ErrorKind::InvalidData`].
    pub fn read(path: &Path) -> io::Result<Option<Self>> {
        let raw = match fs::read(path) {
            Ok(raw) => raw,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e),
        };
        let invalid = |e: String| io::Error::new(io::ErrorKind::InvalidData, e);
        let doc: Value = serde_json::from_slice(&raw).map_err(|e| invalid(e.to_string()))?;
        Self::from_json(&doc).map(Some).map_err(invalid)
    }

    /// Writes the pretty-printed document to `path`, creating parent directories.
    ///
    /// # Errors
    ///
    /// Any I/O error.
    pub fn write(&self, path: &Path) -> io::Result<()> {
        if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
            fs::create_dir_all(parent)?;
        }
        let mut text = serde_json::to_string_pretty(&self.to_json()).map_err(io::Error::other)?;
        text.push('\n');
        fs::write(path, text)
    }

    /// Re-checks the invariants of `schema/results.schema.json`: the member shapes and patterns, the
    /// `bindings` enumeration and uniqueness, the status enumeration, and that a `skip` carries a
    /// reason citing an `ADR-NNNN`. An empty list means the document conforms.
    #[must_use]
    pub fn schema_violations(&self) -> Vec<String> {
        let mut v = Vec::new();
        if self.sdk.is_empty() {
            v.push("sdk must not be empty".to_owned());
        }
        if self.version.is_empty() {
            v.push("version must not be empty".to_owned());
        }
        if !is_semver_triple(&self.conformance_version) {
            v.push(format!(
                "conformance_version {:?} does not match ^[0-9]+\\.[0-9]+\\.[0-9]+$",
                self.conformance_version
            ));
        }
        if !is_rfc3339(&self.generated_at) {
            v.push(format!(
                "generated_at {:?} is not an RFC 3339 timestamp",
                self.generated_at
            ));
        }
        for (i, binding) in self.bindings.iter().enumerate() {
            if !BINDINGS.contains(&binding.as_str()) {
                v.push(format!("bindings: {binding:?} is not a known binding"));
            }
            if self.bindings[..i].contains(binding) {
                v.push(format!("bindings: {binding:?} is listed twice"));
            }
        }
        for (section, cases) in &self.sections {
            for (id, result) in cases {
                let reason = result.reason.as_deref();
                if reason.is_some_and(str::is_empty) {
                    v.push(format!("{section}/{id}: reason must not be empty"));
                }
                if result.status == Status::Skip && !reason.is_some_and(cites_adr) {
                    v.push(format!(
                        "{section}/{id}: a skip needs a reason citing ADR-NNNN"
                    ));
                }
            }
        }
        v
    }
}

fn is_semver_triple(text: &str) -> bool {
    let parts: Vec<&str> = text.split('.').collect();
    parts.len() == 3
        && parts
            .iter()
            .all(|p| !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()))
}

fn cites_adr(reason: &str) -> bool {
    reason.match_indices("ADR-").any(|(at, _)| {
        reason
            .as_bytes()
            .get(at + 4..at + 8)
            .is_some_and(|d| d.iter().all(u8::is_ascii_digit))
    })
}

/// `YYYY-MM-DDThh:mm:ss(.f+)?(Z|+hh:mm|-hh:mm)`, the pattern the schema pins.
fn is_rfc3339(text: &str) -> bool {
    let b = text.as_bytes();
    let digit = |i: usize| b.get(i).is_some_and(u8::is_ascii_digit);
    let shape = b"dddd-dd-ddTdd:dd:dd";
    let head_ok = shape.iter().enumerate().all(|(i, s)| match s {
        b'd' => digit(i),
        other => b.get(i) == Some(other) || (*other == b'T' && b.get(i) == Some(&b't')),
    });
    if !head_ok {
        return false;
    }
    let mut i = 19;
    if b.get(i) == Some(&b'.') {
        i += 1;
        let start = i;
        while digit(i) {
            i += 1;
        }
        if i == start {
            return false;
        }
    }
    match b.get(i) {
        Some(b'Z' | b'z') => i + 1 == b.len(),
        Some(b'+' | b'-') => {
            b.len() == i + 6
                && digit(i + 1)
                && digit(i + 2)
                && b[i + 3] == b':'
                && digit(i + 4)
                && digit(i + 5)
        }
        _ => false,
    }
}

/// The case ids of a manifest section, by the rule in `results.schema.json`.
///
/// A section's `cases` array gives one case per element, identified by its `name`, else by
/// `<section>#<0-based index>` (the top-level `cases` array is the section named `cases`). A
/// sub-key object with its own `cases` array yields `<sub-key>/<name>` (or `<sub-key>/<index>`);
/// any other object sub-key is a single case keyed by the sub-key. `description`, `schema` and
/// `cases` themselves are never cases.
#[must_use]
pub fn manifest_case_ids(manifest: &Value, section: &str) -> Vec<String> {
    let body = if section == "cases" {
        json!({ "cases": manifest.get("cases").cloned().unwrap_or(Value::Null) })
    } else {
        manifest.get(section).cloned().unwrap_or(Value::Null)
    };
    let name_of = |case: &Value| {
        case.get("name")
            .and_then(Value::as_str)
            .filter(|n| !n.is_empty())
            .map(str::to_owned)
    };
    let mut ids = Vec::new();
    if let Some(cases) = body.get("cases").and_then(Value::as_array) {
        for (i, case) in cases.iter().enumerate() {
            ids.push(name_of(case).unwrap_or_else(|| format!("{section}#{i}")));
        }
    }
    if let Some(object) = body.as_object() {
        let mut keys: Vec<&String> = object.keys().collect();
        keys.sort();
        for key in keys {
            if matches!(key.as_str(), "description" | "schema" | "cases") {
                continue;
            }
            let Some(sub) = object[key].as_object() else {
                continue;
            };
            if let Some(cases) = sub.get("cases").and_then(Value::as_array) {
                for (i, case) in cases.iter().enumerate() {
                    ids.push(format!(
                        "{key}/{}",
                        name_of(case).unwrap_or_else(|| i.to_string())
                    ));
                }
            } else {
                ids.push(key.clone());
            }
        }
    }
    ids
}

/// Formats `time` as an RFC 3339 UTC timestamp with second precision (`2026-12-04T09:30:00Z`).
#[must_use]
pub fn rfc3339_utc(time: SystemTime) -> String {
    let secs = time
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_secs()).unwrap_or(i64::MAX / 2));
    let (days, rem) = (secs.div_euclid(86_400), secs.rem_euclid(86_400));
    let (year, month, day) = civil_from_days(days);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}Z",
        rem / 3600,
        rem % 3600 / 60,
        rem % 60
    )
}

/// Days since 1970-01-01 to a proleptic Gregorian (year, month, day), after Howard Hinnant's
/// `civil_from_days`.
fn civil_from_days(days: i64) -> (i64, i64, i64) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    (year, month, day)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[test]
    fn timestamps_are_rfc3339() {
        assert_eq!(rfc3339_utc(UNIX_EPOCH), "1970-01-01T00:00:00Z");
        assert_eq!(
            rfc3339_utc(UNIX_EPOCH + Duration::from_secs(1_749_132_727)),
            "2025-06-05T14:12:07Z"
        );
        assert_eq!(
            rfc3339_utc(UNIX_EPOCH + Duration::from_secs(951_782_400)),
            "2000-02-29T00:00:00Z"
        );
        assert!(is_rfc3339(&rfc3339_utc(SystemTime::now())));
        assert!(is_rfc3339("2026-12-04T09:30:00.123+03:00"));
        assert!(!is_rfc3339("2026-12-04 09:30:00Z"));
        assert!(!is_rfc3339("2026-12-04T09:30:00"));
    }

    #[test]
    fn a_skip_must_cite_an_adr() {
        let mut r = Results::new("sdk", "1.0.0", "1.11.0");
        r.record("s", "a", CaseResult::skip("no reason given"));
        r.record("s", "b", CaseResult::skip("not carried (ADR-0041)"));
        r.record("s", "c", CaseResult::pass());
        let violations = r.schema_violations();
        assert_eq!(violations.len(), 1, "{violations:?}");
        assert!(violations[0].contains("s/a"));
    }

    #[test]
    fn unknown_and_repeated_bindings_are_violations() {
        let mut r = Results::new("sdk", "1.0.0", "1.11");
        r.bindings = vec!["redis".into(), "redis".into(), "nats".into()];
        assert_eq!(r.schema_violations().len(), 3);
    }

    #[test]
    fn json_round_trips_and_merges() {
        let mut a = Results::new("sdk", "dev", "1.11.0");
        a.record("cases", "x", CaseResult::pass());
        let mut b = Results::new("sdk", "dev", "1.11.0");
        b.bindings = vec!["redis".into()];
        b.record("redis", "y", CaseResult::fail("boom"));
        a.merge(b);
        let back = Results::from_json(&a.to_json()).unwrap();
        assert_eq!(back, a);
        assert_eq!(back.bindings, ["redis"]);
        assert_eq!(back.sections.len(), 2);
    }

    #[test]
    fn case_ids_follow_the_schema_rule() {
        let manifest = json!({
            "cases": [{"name": "a"}, {}],
            "idem": {
                "description": "d",
                "dedup_key": {"k": 1},
                "sequences": {"cases": [{"name": "s1"}, {}]},
                "schema": {"type": "object"},
                "cases": [{"name": "n"}]
            }
        });
        assert_eq!(manifest_case_ids(&manifest, "cases"), ["a", "cases#1"]);
        assert_eq!(
            manifest_case_ids(&manifest, "idem"),
            ["n", "dedup_key", "sequences/s1", "sequences/1"]
        );
    }
}
