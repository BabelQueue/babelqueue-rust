#!/usr/bin/env python3
"""Merge the partial conformance results of one workspace run into a single results.json (ADR-0032).

usage: merge-conformance-results.py <out.json> <part.json> [<part.json> ...]

Run from the repository root. Each workspace crate with a conformance runner writes the sections it
ran (`BQ_CONFORMANCE_RESULTS=<path> cargo test -p <crate> --test conformance`). This script joins
those files:

  * the parts must agree on `sdk`, `version` and `conformance_version`, and no section may appear
    in two parts (a section is one runner's);
  * `bindings` is derived from the transport crates in `crates/` and never taken from the parts
    or written by hand; a crate this script does not know fails the merge;
  * `generated_at` is the latest of the parts.

The result is checked afterwards by check-conformance-results.py, the release gate.
"""
import json
import os
import sys

# Workspace crate directory -> binding it carries (the schema enum). A new transport crate must be
# listed here, or the merge fails on the unknown crate. KEEP IN SYNC with CRATE_BINDINGS in
# check-conformance-results.py and `derive_bindings` in crates/babelqueue/tests/conformance.rs.
CRATE_BINDINGS = {
    "babelqueue-redis": "redis",
    "babelqueue-rabbitmq": "amqp",
    "babelqueue-kafka": "kafka",
    "babelqueue-otel": "otel",
}

# Crates that carry no binding: the core.
NON_BINDING_CRATES = {"babelqueue"}


def derive_bindings(crates_dir="crates"):
    """Bindings carried by the source tree, and the crates it cannot classify."""
    bindings, errors = set(), []
    for entry in sorted(os.listdir(crates_dir)):
        if not os.path.isfile(os.path.join(crates_dir, entry, "Cargo.toml")) or entry in NON_BINDING_CRATES:
            continue
        if entry in CRATE_BINDINGS:
            bindings.add(CRATE_BINDINGS[entry])
        else:
            errors.append(f"unknown crate crates/{entry}/: add it to CRATE_BINDINGS (a transport) "
                          "or NON_BINDING_CRATES in this script")
    return sorted(bindings), errors


def merge(parts):
    """Joins the parsed `parts` into one results document; returns (document, errors)."""
    errors = []
    first = parts[0]
    merged = {key: first[key] for key in ("sdk", "version", "conformance_version")}
    sections = {}
    for i, part in enumerate(parts):
        for key in ("sdk", "version", "conformance_version"):
            if part.get(key) != merged[key]:
                errors.append(f"part {i} has {key} {part.get(key)!r}, part 0 has {merged[key]!r}")
        for name, cases in part.get("sections", {}).items():
            if name in sections:
                errors.append(f"section {name!r} is in more than one part")
            sections[name] = cases
    bindings, derive_errors = derive_bindings()
    errors += derive_errors
    merged["generated_at"] = max(part["generated_at"] for part in parts)
    merged["bindings"] = bindings
    merged["sections"] = dict(sorted(sections.items()))
    return merged, errors


def main(argv):
    if len(argv) < 3:
        print(__doc__, file=sys.stderr)
        return 2
    out, paths = argv[1], argv[2:]
    parts = []
    for path in paths:
        with open(path) as f:
            parts.append(json.load(f))
    merged, errors = merge(parts)
    if errors:
        print("merge FAILED:", file=sys.stderr)
        for e in errors:
            print(" - " + e, file=sys.stderr)
        return 1
    with open(out, "w") as f:
        json.dump(merged, f, indent=2)
        f.write("\n")
    total = sum(len(cases) for cases in merged["sections"].values())
    print(f"merged {len(parts)} parts into {out}: {len(merged['sections'])} sections, "
          f"{total} cases, bindings={merged['bindings']}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
