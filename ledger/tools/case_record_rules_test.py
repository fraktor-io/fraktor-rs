#!/usr/bin/env python3
"""Tests that the goal gate and the ledger checks judge a case record by one rule (issue #1611).

Before #1611 rollup.py accepted an excluded record without a reason, and the
ledger check (ledger_case_fields._approved_names) accepted a not_built record
whose name had white space around it. Every reader of cases.excluded and
cases.not_built now asks excluded_approvals.is_valid_case_record.

    uv run --with pyyaml python3 ledger/tools/case_record_rules_test.py
"""

import sys
import tempfile
import traceback
from pathlib import Path

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent))

import excluded_approvals  # noqa: E402
import lineage  # noqa: E402
import rollup  # noqa: E402
from ledger_case_fields import _approved_names  # noqa: E402
from ledger_node_check import _check_counts  # noqa: E402

APPROVAL = {"approved_by": "owner", "approved_at": "2026-11-25"}


def _excluded(name="a", **fields) -> dict:
    return {"name": name, "reason": "r", **APPROVAL, **fields}


def _not_built(name="a", **fields) -> dict:
    return {"name": name, "reason": "r", "alternative": "x", **APPROVAL, **fields}


def _green(excluded=None, not_built=None) -> dict:
    """A green node with one ported case and one case in each given list."""
    cases = {"ported": 1, "passing": 1}
    if excluded is not None:
        cases["excluded"] = excluded
    if not_built is not None:
        cases["not_built"] = not_built
    cases["total"] = 1 + len(excluded or []) + len(not_built or [])
    return {"id": "S.scala", "status": "green", "cases": cases}


def _verdicts(node) -> tuple[bool, bool, bool]:
    """(goal gate done, goal gate records clean, ledger check clean) for one node."""
    errors = []
    _check_counts(node, node["cases"], node["cases"]["ported"], None, "", errors)
    with tempfile.TemporaryDirectory() as tmp:
        done = rollup.is_done(node, Path(tmp))
    return done, not rollup.not_built_problems(node), not errors


# The reproductions of #1611 and their controls: (label, node, valid).
NODES = [
    (
        "an excluded record without a reason (#1611, 1)",
        _green(excluded=[{"name": "a", **APPROVAL}], not_built=[]),
        False,
    ),
    ("a not_built record whose name has white space around it (#1611, 3)", _green(not_built=[_not_built(" a")]), False),
    (
        "an excluded record whose name has white space around it",
        _green(excluded=[_excluded("a ")], not_built=[]),
        False,
    ),
    ("an excluded record with a blank reason", _green(excluded=[_excluded(reason="  ")], not_built=[]), False),
    ("a not_built record without an alternative", _green(not_built=[{"name": "a", "reason": "r", **APPROVAL}]), False),
    ("control: complete records", _green(excluded=[_excluded("a")], not_built=[_not_built("b")]), True),
]


def test_the_goal_gate_and_the_ledger_check_agree() -> None:
    for label, node, valid in NODES:
        done, records_clean, counts_clean = _verdicts(node)
        assert done == counts_clean == valid, (label, done, counts_clean)
        # A green node that lists not_built cases is checked record by record in the goal gate too.
        if "not_built" in node["cases"]:
            assert records_clean == valid, (label, rollup.not_built_problems(node))


def test_every_reader_uses_the_same_record_rule() -> None:
    for label, node, valid in NODES:
        cases = node["cases"]
        for kind in ("excluded", "not_built"):
            records = cases.get(kind) or []
            rule = all(excluded_approvals.is_valid_case_record(r, kind) for r in records)
            assert _approved_names(records, kind)[1] == rule, (label, kind)
            assert rollup.case_counts([node])[kind] == (len(records) if rule else 0), (label, kind)
        assert (
            all(
                excluded_approvals.is_valid_case_record(r, kind)
                for kind in ("excluded", "not_built")
                for r in cases.get(kind) or []
            )
            == valid
        ), label


def test_the_already_green_counts_use_the_same_record_rule() -> None:
    for label, node, valid in NODES:
        with tempfile.TemporaryDirectory() as tmp:
            ledger = Path(tmp) / "nodes.yaml"
            ledger.write_text(yaml.safe_dump({"nodes": [node]}), encoding="utf-8")
            counts = (
                excluded_approvals.count_excluded(str(ledger), node["id"]),
                excluded_approvals.count_not_built(str(ledger), node["id"]),
            )
        want = (len(node["cases"]["excluded"]), len(node["cases"]["not_built"])) if valid else None
        if valid:
            assert counts == want, (label, counts)
        else:
            assert None in counts, (label, counts)


def test_the_carried_check_uses_the_same_record_rule() -> None:
    carried = [{"name": "c"}]
    for label, node, valid in NODES:
        cases = dict(node["cases"], carried=carried, ported=2, passing=2, total=node["cases"]["total"] + 1)
        problems = lineage.carried_count_problems(dict(node, cases=cases), cases, carried)
        assert (problems == []) == valid, (label, problems)


def test_the_test_rejects_the_rule_rollup_had_before_1611() -> None:
    """Negative control: with rollup's old excluded rule (approval only) the two checks disagree."""
    shared = rollup.is_valid_case_record

    def before(record, kind):
        if kind == "excluded":
            return isinstance(record, dict) and excluded_approvals.is_approved_by_human(record)
        return shared(record, kind)

    rollup.is_valid_case_record = before
    try:
        node = NODES[0][1]
        assert rollup.case_counts([node])["excluded"] == 1, "the old rule counts the record"
        try:
            test_every_reader_uses_the_same_record_rule()
        except AssertionError:
            pass
        else:
            raise AssertionError("the test accepted rollup's rule from before #1611")
    finally:
        rollup.is_valid_case_record = shared


def test_the_test_rejects_the_rule_the_ledger_check_had_before_1611() -> None:
    """Negative control: with the ledger check's old name rule (strip) the two checks disagree."""
    shared = excluded_approvals.is_valid_case_record

    def before(record, kind):
        if isinstance(record, dict) and isinstance(record.get("name"), str):
            record = dict(record, name=record["name"].strip())
        return shared(record, kind)

    excluded_approvals.is_valid_case_record = before
    rollup.is_valid_case_record = shared
    try:
        try:
            test_the_goal_gate_and_the_ledger_check_agree()
        except AssertionError:
            pass
        else:
            raise AssertionError("the test accepted the ledger check's rule from before #1611")
    finally:
        excluded_approvals.is_valid_case_record = shared


def main() -> int:
    tests = [
        test_the_goal_gate_and_the_ledger_check_agree,
        test_every_reader_uses_the_same_record_rule,
        test_the_already_green_counts_use_the_same_record_rule,
        test_the_carried_check_uses_the_same_record_rule,
        test_the_test_rejects_the_rule_rollup_had_before_1611,
        test_the_test_rejects_the_rule_the_ledger_check_had_before_1611,
    ]
    failures = 0
    for test in tests:
        try:
            test()
        except Exception:
            failures += 1
            print(f"FAIL {test.__name__}:")
            traceback.print_exc()
        else:
            print(f"ok   {test.__name__}")
    print(f"{len(tests) - failures} passed, {failures} failed")
    return 0 if failures == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
