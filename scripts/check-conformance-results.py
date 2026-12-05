#!/usr/bin/env python3
"""Validate a conformance results.json (ADR-0032).

usage: check-conformance-results.py <results.json> <vendor-dir> <expected-conformance-version>

Run from the repository root. Fails (exit 1) when results.json
  * does not conform to schema/results.schema.json,
  * reports a conformance_version other than the pinned one,
  * has a `fail` case,
  * omits a binding whose crate is present in this workspace, or lists one whose crate is absent
    (bindings are derived from the source tree, never hand-written),
  * omits a section (or a case id) that the manifest puts in scope for the reported bindings, or
    carries a section that is out of scope or that the manifest does not define.

Needs the `jsonschema` package (CI pins it); without it the check cannot run and fails.
"""
import json
import os
import sys

from jsonschema import Draft202012Validator

# Workspace crate directory -> binding it carries (schema enum). Any transport crate added to the
# workspace must be listed here, or the check fails on the unknown crate.
# KEEP IN SYNC with CRATE_BINDINGS in merge-conformance-results.py and `derive_bindings` in
# crates/babelqueue/tests/conformance.rs: the runners write results from their own copy, this
# script re-derives the set independently as the release gate.
CRATE_BINDINGS = {
    "babelqueue-redis": "redis",
    "babelqueue-rabbitmq": "amqp",
    "babelqueue-kafka": "kafka",
    "babelqueue-otel": "otel",
}

# Crates that carry no binding: the core.
NON_BINDING_CRATES = {"babelqueue"}


def case_ids(section, body):
    """The case-id rule of results.schema.json."""
    def named(prefix, fallback, items):
        return [prefix + (c["name"] if isinstance(c, dict) and isinstance(c.get("name"), str) and c["name"] else fallback(i))
                for i, c in enumerate(items)]

    if isinstance(body, list):
        return named("", lambda i: f"{section}#{i}", body)
    if not isinstance(body, dict):
        return []
    ids = []
    if isinstance(body.get("cases"), list):
        ids += named("", lambda i: f"{section}#{i}", body["cases"])
    for key, value in body.items():
        if key in ("description", "schema", "cases") or not isinstance(value, dict):
            continue
        if isinstance(value.get("cases"), list):
            ids += named(key + "/", str, value["cases"])
        else:
            ids.append(key)
    return ids


def derive_bindings(crates_dir="crates"):
    """Bindings carried by the source tree; fails on a crate it cannot classify."""
    errors = []
    bindings = set()
    for entry in sorted(os.listdir(crates_dir)):
        if not os.path.isfile(os.path.join(crates_dir, entry, "Cargo.toml")) or entry in NON_BINDING_CRATES:
            continue
        if entry in CRATE_BINDINGS:
            bindings.add(CRATE_BINDINGS[entry])
        else:
            errors.append(f"unknown crate crates/{entry}/: add it to CRATE_BINDINGS (a transport) "
                          "or NON_BINDING_CRATES in this script")
    return sorted(bindings), errors


def main():
    if len(sys.argv) != 4:
        print(__doc__, file=sys.stderr)
        return 2
    results_path, vendor, pinned = sys.argv[1:4]
    with open(results_path) as f:
        results = json.load(f)
    with open(os.path.join(vendor, "manifest.json")) as f:
        manifest = json.load(f)
    with open(os.path.join(vendor, "schema", "results.schema.json")) as f:
        schema = json.load(f)
    errors = [e.message for e in Draft202012Validator(schema).iter_errors(results)]

    if results.get("conformance_version") != pinned:
        errors.append(f"conformance_version {results.get('conformance_version')!r} != pinned {pinned!r}")

    derived, derive_errors = derive_bindings()
    errors += derive_errors
    if sorted(results.get("bindings", [])) != derived:
        errors.append(f"bindings {sorted(results.get('bindings', []))} != bindings derived from the source tree {derived}")

    carried = {"core", *derived}
    sections = results.get("sections", {})
    for name, meta in manifest["sections"].items():
        if meta["scope"] not in carried:
            if name in sections:
                errors.append(f"section {name!r} (scope {meta['scope']}) is out of scope and must be absent")
            continue
        if name not in sections:
            errors.append(f"in-scope section {name!r} is missing from results.json")
            continue
        body = {"cases": manifest["cases"]} if name == "cases" else manifest.get(name)
        expected = case_ids(name, body)
        missing = [i for i in expected if i not in sections[name]]
        if missing:
            errors.append(f"section {name!r} is missing cases: {', '.join(missing)}")
        extra = [i for i in sections[name] if i not in expected]
        if extra:
            errors.append(f"section {name!r} has cases the manifest does not define: {', '.join(extra)}")
    for name in sections:
        if name not in manifest["sections"]:
            errors.append(f"section {name!r} is not defined by the manifest")

    failed = [f"{s}/{i}" for s, cs in sections.items() for i, r in cs.items() if r.get("status") == "fail"]
    if failed:
        errors.append("failing cases: " + ", ".join(failed))

    if errors:
        print("results.json check FAILED:", file=sys.stderr)
        for e in errors:
            print(" - " + e, file=sys.stderr)
        return 1
    total = sum(len(cs) for cs in sections.values())
    print(f"results.json OK: {len(sections)} sections, {total} cases, bindings={results['bindings']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
