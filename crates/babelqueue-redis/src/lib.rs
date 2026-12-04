//! BabelQueue Redis transport (broker-bindings section 1) for Rust.
//!
//! This crate is a skeleton; the transport lands in a later phase of the Rust
//! SDK plan (ADR-0041).

#![forbid(unsafe_code)]

/// The core crate's wire `schema_version`, re-exported so the skeleton links the core.
pub const SCHEMA_VERSION: u32 = babelqueue::SCHEMA_VERSION;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn links_the_core() {
        assert_eq!(SCHEMA_VERSION, 1);
    }
}
