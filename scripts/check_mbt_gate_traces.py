#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Trace-loading and negative-control rules of scripts/check_mbt_gate.py (#2306).

Every registered replay must read a Quint trace (its registered fixture as the
argument of an `include_str!`/file read reachable from its test, or
`quint_connect`), every MBT test file must read one, and every spec with a non-negative replay must have a negative-control replay.
Known gaps live in `scripts/mbt-trace-gate-baseline.json`, one row per violation
with the issue that removes it. A violation outside the baseline fails; a row
that no longer matches a violation is reported so the baseline can shrink, and
a row whose key the base commit's baseline lacks fails.
Design: docs/design/mbt-definition-and-gate.md section 7.
"""

from __future__ import annotations

import json
import re
from pathlib import Path

from bug_pr_mbt_routes import rust_identifier, rust_module_items, rust_tokens
from check_direct_spin_mutex import _git_show_text, detect_base_ref
from check_mbt_gate_negative import ReplaySource, RustPath, fixture_paths, fixture_references, read_paths
from check_mbt_gate_scan import TEST_ATTR_RE, ReplayEntry, Violation, fail, iter_repo_files, strip_comments

BASELINE_REL = "scripts/mbt-trace-gate-baseline.json"
TRACE_CODES = ("TRACE_NOT_LOADED", "MBT_FILE_WITHOUT_TRACE", "SPEC_WITHOUT_NEGATIVE_CONTROL")
# The baseline only shrinks: its size and issues when #2306 was last rebased onto main at dec18a4b4.
BASELINE_CEILING = 151
BASELINE_ISSUES = frozenset({"#1889", "#1891", "#1893", "#1895", "#1896", "#1898", "#1900", "#1901", "#2175"})
QUINT_ATTRIBUTES = frozenset({"quint_run", "quint_test"})
ITEM_MODIFIERS = frozenset({"pub", "async", "unsafe", "const", "extern"})
ISSUE_RE = re.compile(r"^#[1-9][0-9]*$")


class TraceSource:
    """An MBT source parsed with the negative-control reader, so a fixture counts only as a read argument."""

    def __init__(self, text: str) -> None:
        self.parsed = ReplaySource.parse(text)
        self.quint_tests = quint_attributed_functions(self.parsed, list(rust_tokens(text)))

    def all_items(self) -> dict[RustPath, list[str]]:
        return {**self.parsed.constants, **{path: function.body for path, function in self.parsed.functions.items()}}

    def reads_trace(self, bodies: dict[RustPath, list[str]], calls_quint: bool) -> bool:
        """A `#[quint_run]`/`#[quint_test]` function, a quint-connect runner call, or a `.json` read in `bodies`."""
        reads = (value for path, body in bodies.items() for value, _ in read_paths(self.parsed, path[:-1], body))
        return bool(self.quint_tests & bodies.keys()) or calls_quint or any(value.suffix == ".json" for value in reads)

    def reads_any_trace(self) -> bool:
        calls_quint = any(self.parsed.reachable(path)[1] for path in self.parsed.functions)
        return self.reads_trace(self.all_items(), calls_quint)

    def registered_test(self, entry: ReplayEntry) -> RustPath | None:
        test = entry.data.get("test")
        return self.parsed.test_path(test) if isinstance(test, str) and test else None

    def test_reads_quint_trace(self, test: RustPath) -> bool:
        """A fixture-less registration: its test is a quint attribute test or reaches a quint-connect runner call."""
        bodies, calls_quint = self.parsed.reachable(test)
        return calls_quint or bool(self.quint_tests & bodies.keys())

    def unread_fixtures(self, entry: ReplayEntry, test: RustPath) -> list[str]:
        """Registered fixtures that the registered test and the helpers it calls never read."""
        bodies = self.parsed.reachable(test)[0]
        return sorted(str(missing) for missing in fixture_paths(entry) - fixture_references(entry, self.parsed, bodies))


def matching_opening(tokens: list[str], closing: int, opener: str, closer: str) -> int | None:
    depth = 0
    for index in range(closing, -1, -1):
        depth += {closer: 1, opener: -1}.get(tokens[index], 0)
        if depth == 0:
            return index
    return None


def attributes_before(tokens: list[str], index: int) -> list[list[str]]:
    """The outer attributes `#[...]` right before the item at `index`, each as its tokens inside the brackets."""
    attributes: list[list[str]] = []
    end = index
    while end > 0:
        if tokens[end - 1] == ")":
            opening = matching_opening(tokens, end - 1, "(", ")")
            if opening is None or tokens[opening - 1 : opening] != ["pub"]:
                break
            end = opening
        elif tokens[end - 1] in ITEM_MODIFIERS:
            end -= 1
        else:
            break
    while end > 0 and tokens[end - 1] == "]":
        start = matching_opening(tokens, end - 1, "[", "]")
        if start is None or start < 1 or tokens[start - 1] != "#":
            break
        attributes.append(tokens[start + 1 : end - 1])
        end = start - 1
    return attributes


def quint_attributed_functions(parsed: ReplaySource, tokens: list[str]) -> set[RustPath]:
    """Functions carrying a `quint_run`/`quint_test` attribute, with `use ... as` aliases resolved; strings never match."""
    found: set[RustPath] = set()
    for scope, index in rust_module_items(tokens, {"fn"}):
        scope = tuple(map(rust_identifier, scope))
        for attribute in attributes_before(tokens, index):
            end = next((i for i, token in enumerate(attribute) if token in {"(", "=", "]"}), len(attribute))
            path = tuple(rust_identifier(token) for token in attribute[:end] if token != ":")
            if path and parsed.resolve(scope, path)[-1] in QUINT_ATTRIBUTES:
                found.add((*scope, rust_identifier(tokens[index + 1])))
    return found


def check_replay_trace_loading(
    root: Path, replays: dict[str, ReplayEntry], evidence: dict[str, TraceSource], violations: list[Violation]
) -> None:
    """The registered test reads each registered fixture, or reads a trace through quint-connect when it has none."""
    for entry in replays.values():
        source = entry.data.get("source")
        if not isinstance(source, str) or not source or not (root / source).is_file():
            fail(violations, "TRACE_NOT_LOADED", entry.path, "replay has no MBT source that reads a Quint trace")
            continue
        found = evidence[source]
        test = found.registered_test(entry)
        if test is None:
            fail(
                violations,
                "TRACE_NOT_LOADED",
                entry.path,
                f"registered test `{entry.data.get('test')}` is not a function of `{source}`",
            )
        elif fixture_paths(entry):
            missing = found.unread_fixtures(entry, test)
            if missing:
                fail(
                    violations,
                    "TRACE_NOT_LOADED",
                    entry.path,
                    f"`{source}` does not load registered fixture(s) {missing}",
                )
        elif entry.data.get("mode") == "quint-connect" and not found.test_reads_quint_trace(test):
            fail(
                violations,
                "TRACE_NOT_LOADED",
                entry.path,
                f"`{source}` neither calls a quint-connect runner nor carries a quint attribute",
            )
        elif not found.reads_trace(*found.parsed.reachable(test)):
            fail(
                violations,
                "TRACE_NOT_LOADED",
                entry.path,
                f"`{source}` reads neither a trace fixture nor quint-connect traces",
            )


def mbt_test_files(root: Path) -> list[str]:
    """Return `*mbt*.rs` / `*_replay_test.rs` files with a test attribute, as check_unregistered_mbt_files sees them."""
    found: list[str] = []
    for base_name in ("crates", "tools"):
        base_dir = root / base_name
        if not base_dir.is_dir():
            continue
        for rs_path in iter_repo_files(base_dir, ".rs"):
            rel = rs_path.relative_to(root).as_posix()
            name = rs_path.name.lower()
            if rel.startswith("tools/syn-check/tests/ui/") or (
                "mbt" not in name and not name.endswith("_replay_test.rs")
            ):
                continue
            if TEST_ATTR_RE.search(strip_comments(rs_path.read_text(encoding="utf-8"))):
                found.append(rel)
    return found


def check_mbt_files_read_traces(
    evidence: dict[str, TraceSource], mbt_files: list[str], violations: list[Violation]
) -> None:
    for rel in mbt_files:
        if not evidence[rel].reads_any_trace():
            fail(
                violations,
                "MBT_FILE_WITHOUT_TRACE",
                rel,
                "MBT test file reads no Quint trace (fixture JSON or quint-connect)",
            )


def check_specs_have_negative_controls(replays: dict[str, ReplayEntry], violations: list[Violation]) -> None:
    """A spec with a non-negative replay needs a replay of its own with `role: negative`.

    Being named in `negative_controls` does not count: a positive replay could name itself.
    """
    negatives = {rid for rid, entry in replays.items() if entry.data.get("role") == "negative"}
    by_spec: dict[str, list[str]] = {}
    for rid, entry in replays.items():
        spec = entry.data.get("spec")
        if isinstance(spec, str) and spec:
            by_spec.setdefault(spec, []).append(rid)
    for spec, ids in sorted(by_spec.items()):
        if any(rid not in negatives for rid in ids) and not any(rid in negatives for rid in ids):
            fail(violations, "SPEC_WITHOUT_NEGATIVE_CONTROL", spec, f"no negative-control replay among {sorted(ids)}")


def base_baseline_keys(root: Path, base_ref: str | None) -> set[tuple[str, str]] | None:
    """Keys of the baseline at the base commit, or None when the base has no baseline yet."""
    text = _git_show_text(root, base_ref, BASELINE_REL) if base_ref else None
    try:
        rows = json.loads(text) if text is not None else None
    except json.JSONDecodeError:
        return None
    if not isinstance(rows, list):
        return None
    return {(row.get("code"), row.get("path")) for row in rows if isinstance(row, dict)}


def load_baseline(
    root: Path, violations: list[Violation], base_keys: set[tuple[str, str]] | None
) -> set[tuple[str, str]]:
    """Read `(code, path)` keys from the baseline; a row without a tracking issue, or new since the base, is itself a violation."""
    path = root / BASELINE_REL
    if not path.is_file():
        return set()
    try:
        rows = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as error:
        fail(violations, "INVALID_TRACE_BASELINE", BASELINE_REL, f"invalid JSON: {error}")
        return set()
    keys: set[tuple[str, str]] = set()
    for row in rows if isinstance(rows, list) else [None]:
        if not (
            isinstance(row, dict)
            and row.get("code") in TRACE_CODES
            and isinstance(row.get("path"), str)
            and isinstance(row.get("issue"), str)
            and ISSUE_RE.match(row["issue"])
        ):
            fail(
                violations,
                "INVALID_TRACE_BASELINE",
                BASELINE_REL,
                f"row needs a known `code`, `path`, and `issue` like `#2294`: {row!r}",
            )
            continue
        if row["issue"] not in BASELINE_ISSUES:
            fail(
                violations,
                "INVALID_TRACE_BASELINE",
                BASELINE_REL,
                f"issue {row['issue']} is not one the baseline was created with",
            )
        key = (row["code"], row["path"])
        if base_keys is not None and key not in base_keys:
            fail(
                violations,
                "INVALID_TRACE_BASELINE",
                BASELINE_REL,
                f"row {row['code']} {row['path']} is not in the base baseline; fix the violation instead",
            )
            continue
        keys.add(key)
    if isinstance(rows, list) and len(rows) > BASELINE_CEILING:
        fail(
            violations,
            "INVALID_TRACE_BASELINE",
            BASELINE_REL,
            f"{len(rows)} rows exceed the ceiling {BASELINE_CEILING}; fix the violation instead",
        )
    return keys


def check_trace_rules(
    root: Path, replays: dict[str, ReplayEntry], base_ref: str | None = None
) -> tuple[list[Violation], list[str]]:
    """Return `(violations outside the baseline, stale baseline keys)`; the baseline may only lose keys against `base_ref`."""
    found: list[Violation] = []
    mbt_files = mbt_test_files(root)
    sources = {entry.data["source"] for entry in replays.values() if isinstance(entry.data.get("source"), str)}
    evidence = {
        rel: TraceSource((root / rel).read_text(encoding="utf-8"))
        for rel in sorted(sources | set(mbt_files))
        if rel and (root / rel).is_file()
    }
    check_replay_trace_loading(root, replays, evidence, found)
    check_mbt_files_read_traces(evidence, mbt_files, found)
    check_specs_have_negative_controls(replays, found)
    baseline_problems: list[Violation] = []
    baseline = load_baseline(root, baseline_problems, base_baseline_keys(root, base_ref or detect_base_ref(root, None)))
    current = {(v.code, v.path) for v in found}
    stale = sorted(f"{code} {path}" for code, path in baseline - current)
    return baseline_problems + [v for v in found if (v.code, v.path) not in baseline], stale
