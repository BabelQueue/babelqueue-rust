//! BabelQueue core for Rust: the language-agnostic queue message envelope.
//!
//! This crate is a skeleton; the codec and runtime land in later phases of the
//! Rust SDK plan (ADR-0041). The wire envelope stays at `schema_version: 1`.

#![forbid(unsafe_code)]

// The three allowed core dependencies (ADR-0041 D3) are declared now so the lockfile, `cargo deny`
// and the MSRV check cover them; the codec phase starts using them for real.
use getrandom as _;
use serde as _;
use serde_json as _;

/// The wire-envelope `meta.schema_version` this SDK reads and writes.
pub const SCHEMA_VERSION: u32 = 1;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn schema_version_is_frozen_at_one() {
        assert_eq!(SCHEMA_VERSION, 1);
    }

    // Guards the dependency decisions of ADR-0041 D2/D3 that the codec phase builds on:
    // `serde_json` has `raw_value` (verbatim re-emit of numbers), `serde` and `getrandom` link.
    #[test]
    fn raw_value_keeps_number_text_and_getrandom_links() {
        let raw: Box<serde_json::value::RawValue> =
            serde_json::from_str("1.0e2").expect("valid JSON number");
        assert_eq!(raw.get(), "1.0e2");

        let mut a = [0u8; 16];
        let mut b = [0u8; 16];
        getrandom::fill(&mut a).expect("getrandom");
        getrandom::fill(&mut b).expect("getrandom");
        assert_ne!(a, b);

        fn is_serialize<T: serde::Serialize + ?Sized>() {}
        is_serialize::<str>();
    }
}
