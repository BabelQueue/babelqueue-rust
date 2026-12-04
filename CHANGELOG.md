# Changelog

All notable changes to `babelqueue-rust` are documented here.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).
The envelope wire format is versioned separately by `meta.schema_version`
(currently **1**), see the contract at [babelqueue.com](https://babelqueue.com).

## [Unreleased]

### Added

- Cargo workspace skeleton: `babelqueue` (core) and `babelqueue-redis` crates (ADR-0041).
- CI: fmt, clippy, docs, tests on stable and the MSRV toolchain, `cargo deny`, and a vendored
  conformance suite check pinned to conformance 1.11.0.
