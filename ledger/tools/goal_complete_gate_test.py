#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Core status, not_built, and mixed-green tests for goal_complete_gate.py (plus real-doc shard 0/4)."""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import subprocess
import tempfile

from goal_complete_gate_test_support import (
    ROLLUP,
    check_real_goal_documents_shard,
    copy_rollup,
    ledger_yaml,
    make_run,
    one_goal_doc,
    order_with,
    run_gate,
    run_tests,
    write,
)


def test_pending_node_is_not_complete():
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        ids = ["a/A.scala", "a/B.scala"]
        ledger = ledger_yaml([(ids[0], "green", "G0z"), (ids[1], "unported", "G0z")])
        response = make_run(root, order_with(["docs/goals/g0z-stub.md"]), ledger, one_goal_doc("G0z", ids))
        result = run_gate(root, response)
        assert result["exit_code"] != 0, result
        assert "a/B.scala" in result["output"], result
        print("1. pending node: exit_code =", result["exit_code"])


def test_all_green_is_complete():
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        ids = ["a/A.scala", "a/B.scala"]
        ledger = ledger_yaml([(ids[0], "green", "G0z"), (ids[1], "green", "G0z")])
        response = make_run(root, order_with(["docs/goals/g0z-stub.md"]), ledger, one_goal_doc("G0z", ids))
        result = run_gate(root, response)
        assert result["exit_code"] == 0, result
        print("2. all green: exit_code =", result["exit_code"])


def test_green_and_do_not_port_is_complete():
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        ids = ["a/A.scala", "a/B.scala"]
        ledger = ledger_yaml([(ids[0], "green", "G0z"), (ids[1], "do_not_port", "G0z")])
        response = make_run(root, order_with(["docs/goals/g0z-stub.md"]), ledger, one_goal_doc("G0z", ids))
        result = run_gate(root, response)
        assert result["exit_code"] == 0, result
        print("3. green + do_not_port: exit_code =", result["exit_code"])


NOT_BUILT_CASE = (
    "    total: 1\n"
    "    ported: 0\n"
    "    passing: 0\n"
    "    excluded: []\n"
    "    not_built:\n"
    "    - name: someCase\n"
    "      reason: the original checks a Java helper\n"
    "      alternative: a Rust match\n"
)


def not_built_node(node_id: str, goal: str, approval: str, cases: str = NOT_BUILT_CASE) -> str:
    """作らない区分のノード。approval はケースの要素に足す承認の行。"""
    return (
        f"- id: {node_id}\n"
        f"  kind: test\n"
        f"  pekko:\n"
        f"    module: stub\n"
        f"  status: not_built\n"
        f"  triage:\n"
        f"    kind: not_built\n"
        f"    reason: served by the language\n"
        f"  cases:\n"
        f"{cases}{approval}"
        f"  goal: {goal}\n"
    )


APPROVAL = "      approved_by: someone\n      approved_at: 2026-01-01\n"


def test_green_and_not_built_is_complete():
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        ids = ["a/A.java", "a/B.java"]
        ledger = ledger_yaml([(ids[0], "green", "G0w")]) + not_built_node(ids[1], "G0w", APPROVAL)
        response = make_run(root, order_with(["docs/goals/g0w-stub.md"]), ledger, one_goal_doc("G0w", ids))
        result = run_gate(root, response)
        assert result["exit_code"] == 0, result
        print("28. green + not_built: exit_code =", result["exit_code"])


MIXED_GREEN_CASES = (
    "    total: 3\n"
    "    ported: 2\n"
    "    passing: 2\n"
    "    excluded: []\n"
    "    not_built:\n"
    "    - name: someCase\n"
    "      reason: the original checks a JVM-only helper\n"
    "      alternative: a compile_fail doctest\n"
)


def mixed_green_node(node_id: str, goal: str, approval: str, cases: str = MIXED_GREEN_CASES) -> str:
    """混在ノード。移植 2 件と作らない 1 件を持つ green。approval は要素へ足す承認の行。"""
    return (
        f"- id: {node_id}\n"
        f"  kind: test\n"
        f"  pekko:\n"
        f"    module: stub\n"
        f"  status: green\n"
        f"  cases:\n"
        f"{cases}{approval}"
        f"  goal: {goal}\n"
    )


def test_mixed_green_with_approved_not_built_is_complete():
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        ids = ["a/A.java"]
        ledger = "nodes:\n" + mixed_green_node(ids[0], "G0x", APPROVAL)
        response = make_run(root, order_with(["docs/goals/g0x-stub.md"]), ledger, one_goal_doc("G0x", ids))
        result = run_gate(root, response)
        assert result["exit_code"] == 0, result
        print("41. mixed green + approved not_built: exit_code =", result["exit_code"])


def test_mixed_green_with_unapproved_not_built_is_not_complete():
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        ids = ["a/A.java"]
        ledger = "nodes:\n" + mixed_green_node(ids[0], "G0y", "")
        response = make_run(root, order_with(["docs/goals/g0y-stub.md"]), ledger, one_goal_doc("G0y", ids))
        result = run_gate(root, response)
        assert result["exit_code"] != 0, result
        assert "a/A.java" in result.get("output", ""), result
        print("42. mixed green + unapproved not_built: exit_code =", result["exit_code"])


def test_mixed_green_with_count_mismatch_is_not_complete():
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        ids = ["a/A.java"]
        cases = MIXED_GREEN_CASES.replace("    total: 3\n", "    total: 4\n")
        ledger = "nodes:\n" + mixed_green_node(ids[0], "G0z", APPROVAL, cases)
        response = make_run(root, order_with(["docs/goals/g0z-stub.md"]), ledger, one_goal_doc("G0z", ids))
        result = run_gate(root, response)
        assert result["exit_code"] != 0, result
        print("43. mixed green + count mismatch: exit_code =", result["exit_code"])


def test_mixed_green_with_unapproved_excluded_is_not_complete():
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        ids = ["a/A.java"]
        cases = (
            "    total: 4\n"
            "    ported: 2\n"
            "    passing: 2\n"
            "    excluded:\n"
            "    - name: excludedCase\n"
            "      reason: the original checks a JVM-only helper\n"
            "    not_built:\n"
            "    - name: someCase\n"
            "      reason: the original checks a JVM-only helper\n"
            "      alternative: a compile_fail doctest\n"
            "      approved_by: someone\n"
            "      approved_at: 2026-01-01\n"
        )
        ledger = "nodes:\n" + mixed_green_node(ids[0], "G0u", "", cases)
        response = make_run(root, order_with(["docs/goals/g0u-stub.md"]), ledger, one_goal_doc("G0u", ids))
        result = run_gate(root, response)
        assert result["exit_code"] != 0, result
        print("44. mixed green + unapproved excluded: exit_code =", result["exit_code"])


def test_mixed_green_with_cross_list_duplicate_is_not_complete():
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        ids = ["a/A.java"]
        cases = (
            "    total: 4\n"
            "    ported: 2\n"
            "    passing: 2\n"
            "    excluded:\n"
            "    - name: sharedCase\n"
            "      reason: the original checks a JVM-only helper\n"
            "      approved_by: someone\n"
            "      approved_at: 2026-01-01\n"
            "    not_built:\n"
            "    - name: sharedCase\n"
            "      reason: the original checks a JVM-only helper\n"
            "      alternative: a compile_fail doctest\n"
            "      approved_by: someone\n"
            "      approved_at: 2026-01-01\n"
        )
        ledger = "nodes:\n" + mixed_green_node(ids[0], "G0t", "", cases)
        response = make_run(root, order_with(["docs/goals/g0t-stub.md"]), ledger, one_goal_doc("G0t", ids))
        result = run_gate(root, response)
        assert result["exit_code"] != 0, result
        print("45. mixed green + cross-list duplicate: exit_code =", result["exit_code"])


def test_mixed_green_with_ported_above_passing_is_not_complete():
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        ids = ["a/A.java"]
        cases = MIXED_GREEN_CASES.replace("    ported: 2\n", "    ported: 3\n")
        ledger = "nodes:\n" + mixed_green_node(ids[0], "G0s", APPROVAL, cases)
        response = make_run(root, order_with(["docs/goals/g0s-stub.md"]), ledger, one_goal_doc("G0s", ids))
        result = run_gate(root, response)
        assert result["exit_code"] != 0, result
        print("46. mixed green + ported above passing: exit_code =", result["exit_code"])


def test_mixed_green_with_negative_counts_is_not_complete():
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        ids = ["a/A.java"]
        cases = (
            "    total: 1\n"
            "    ported: -1\n"
            "    passing: -1\n"
            "    excluded: []\n"
            "    not_built:\n"
            "    - name: someCase\n"
            "      reason: the original checks a JVM-only helper\n"
            "      alternative: a compile_fail doctest\n" + APPROVAL + "    - name: otherCase\n"
            "      reason: the original checks a JVM-only helper\n"
            "      alternative: a compile_fail doctest\n"
        )
        ledger = "nodes:\n" + mixed_green_node(ids[0], "G0v", APPROVAL, cases)
        response = make_run(root, order_with(["docs/goals/g0v-stub.md"]), ledger, one_goal_doc("G0v", ids))
        result = run_gate(root, response)
        assert result["exit_code"] != 0, result
        print("48. mixed green + negative counts: exit_code =", result["exit_code"])


def test_mixed_green_with_scalar_not_built_is_not_complete():
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        ids = ["a/A.java"]
        cases = "    total: 3\n    ported: 2\n    passing: 2\n    excluded: []\n    not_built: someCase\n"
        ledger = "nodes:\n" + mixed_green_node(ids[0], "G0r", "", cases)
        response = make_run(root, order_with(["docs/goals/g0r-stub.md"]), ledger, one_goal_doc("G0r", ids))
        result = run_gate(root, response)
        assert result["exit_code"] != 0, result
        print("47. mixed green + scalar not_built: exit_code =", result["exit_code"])


def test_not_built_without_approval_is_not_complete():
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        ids = ["a/A.java"]
        ledger = "nodes:\n" + not_built_node(ids[0], "G0v", "")
        response = make_run(root, order_with(["docs/goals/g0v-stub.md"]), ledger, one_goal_doc("G0v", ids))
        result = run_gate(root, response)
        assert result["exit_code"] != 0, result
        assert "a/A.java" in result.get("output", ""), result
        print("29. not_built without approval: exit_code =", result["exit_code"])


def assert_not_built_incomplete(
    label: str, approval: str, cases: str = NOT_BUILT_CASE, names_node: bool = True
) -> None:
    """関門が完了にしないことを確かめる。names_node なら未完了の一覧に id が出ることも確かめる。"""
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        ids = ["a/A.java"]
        ledger = "nodes:\n" + not_built_node(ids[0], "G0u", approval, cases)
        response = make_run(root, order_with(["docs/goals/g0u-stub.md"]), ledger, one_goal_doc("G0u", ids))
        result = run_gate(root, response)
        assert result["exit_code"] != 0, (label, result)
        if names_node:
            assert "a/A.java" in result.get("output", ""), (label, result)
        print(f"{label}: exit_code =", result["exit_code"])


def test_not_built_with_malformed_approval_is_not_complete():
    """承認記録は除外と同じ is_approved_by_human で検査する（空でないだけでは通さない）。"""
    assert_not_built_incomplete(
        "30a. not_built with a nonexistent quoted date", "      approved_by: someone\n      approved_at: '2026-02-30'\n"
    )
    assert_not_built_incomplete(
        "30b. not_built with an unquoted nonexistent date",
        "      approved_by: someone\n      approved_at: 2026-02-30\n",
        # 関門自身の台帳の読み込み（PyYAML の既定）がこの日付で失敗し、判定不能で止まる。
        names_node=False,
    )
    assert_not_built_incomplete(
        "30c. not_built with a timestamp instead of a date",
        "      approved_by: someone\n      approved_at: 2026-01-01T00:00:00Z\n",
    )
    assert_not_built_incomplete(
        "30d. not_built with a list as the approver", "      approved_by: [someone]\n      approved_at: 2026-01-01\n"
    )
    assert_not_built_incomplete(
        "30e. not_built with a blank approver", "      approved_by: '  '\n      approved_at: 2026-01-01\n"
    )


def test_not_built_with_duplicated_case_names_is_not_complete():
    """件数が total と合っていても、同じケース名の重複で欠けたケースを埋めさせない。"""
    record = (
        "    - name: someCase\n"
        "      reason: the original checks a Java helper\n"
        "      alternative: a Rust match\n"
        "      approved_by: someone\n      approved_at: 2026-01-01\n"
    )
    cases = "    total: 2\n    ported: 0\n    passing: 0\n    excluded: []\n    not_built:\n" + record + record
    assert_not_built_incomplete("31. not_built with duplicated case names", "", cases)


def test_not_built_with_a_blank_case_name_is_not_complete():
    cases = NOT_BUILT_CASE.replace("name: someCase", "name: '  '")
    assert_not_built_incomplete("32. not_built with a blank case name", APPROVAL, cases)


def test_not_built_with_a_nonzero_or_missing_passing_is_not_complete():
    """全件が作らない区分のノードは、ported と passing がどちらも整数の 0 である。"""
    for label, line in (
        ("34a. passing 1", "    passing: 1\n"),
        ("34b. passing null", "    passing: null\n"),
        ("34c. passing false", "    passing: false\n"),
        ("34d. passing missing", ""),
    ):
        cases = NOT_BUILT_CASE.replace("    passing: 0\n", line)
        assert_not_built_incomplete(f"{label}: not_built", APPROVAL, cases)


def test_non_list_not_built_record_is_diagnosed_without_crashing():
    """cases.not_built の配列でない誤記で集計が止まらず、そのノードの記録不足として出る。"""
    cases = "    total: 1\n    ported: 0\n    passing: 0\n    excluded: []\n    not_built: 1\n"
    assert_not_built_incomplete("35a. not_built record that is not a list", "", cases)
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        ids = ["a/A.java"]
        ledger = ledger_yaml([(ids[0], "green", "G0t")]) + not_built_node("b/B.java", "G0s", "", cases)
        response = make_run(root, order_with(["docs/goals/g0t-stub.md"]), ledger, one_goal_doc("G0t", ids))
        result = run_gate(root, response)
        assert result["exit_code"] == 0, result
        print("35b. another goal's non-list not_built record: exit_code =", result["exit_code"])


def test_another_goals_not_built_shortfall_stays_out_of_the_goal_pending_list():
    """ほかのゴールの記録不足は、対象ゴールの未完了一覧に入らない（triage はその一覧で判定する）。"""
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        ids = ["a/A.java"]
        ledger = ledger_yaml([(ids[0], "unported", "G0r")]) + not_built_node("b/B.java", "G0q", "")
        response = make_run(root, order_with(["docs/goals/g0r-stub.md"]), ledger, one_goal_doc("G0r", ids))
        result = run_gate(root, response)
        assert result["exit_code"] != 0, result
        pending = result["output"].split("未完了", 1)[1]
        assert "a/A.java (unported)" in pending, result
        assert "b/B.java" not in pending, result
        own = ledger_yaml([(ids[0], "unported", "G0r")]) + not_built_node("b/B.java", "G0r", "")
        response = make_run(root, order_with(["docs/goals/g0r-stub.md"]), own, one_goal_doc("G0r", ids + ["b/B.java"]))
        result = run_gate(root, response)
        pending = result["output"].split("未完了", 1)[1]
        assert "b/B.java (not_built、作らない区分の記録が不足" in pending, result
        print("36. another goal's shortfall stays out, the goal's own is listed: exit_code =", result["exit_code"])


def raw_not_built_node(node_id: str, goal: str, triage: str, cases: str) -> str:
    """triage と cases の YAML をそのまま差し込んだ not_built のノード（壊れた記録の再現用）。"""
    return (
        f"- id: {node_id}\n"
        f"  kind: test\n"
        f"  pekko:\n"
        f"    module: stub\n"
        f"  status: not_built\n"
        f"{triage}{cases}"
        f"  goal: {goal}\n"
    )


GOOD_TRIAGE = "  triage:\n    kind: not_built\n    reason: served by the language\n"
GOOD_CASES = "  cases:\n" + NOT_BUILT_CASE + APPROVAL


def test_non_mapping_triage_or_cases_is_diagnosed_and_other_goals_continue():
    """triage や cases がマッピングでなくても止まらない。対象なら未完了、ほかのゴールは判定を続ける。"""
    for label, triage, cases in (
        ("37a. triage that is not a mapping", "  triage: not_built\n", GOOD_CASES),
        ("37b. cases that is not a mapping", GOOD_TRIAGE, "  cases: 1\n"),
    ):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            broken = raw_not_built_node("b/B.java", "G0p", triage, cases)
            response = make_run(
                root, order_with(["docs/goals/g0p-stub.md"]), "nodes:\n" + broken, one_goal_doc("G0p", ["b/B.java"])
            )
            result = run_gate(root, response)
            assert result["exit_code"] == 1, (label, result)
            pending = result["output"].split("未完了", 1)[1]
            assert "b/B.java (not_built、作らない区分の記録が不足" in pending, (label, result)
            ledger = ledger_yaml([("a/A.java", "green", "G0o")]) + broken
            response = make_run(root, order_with(["docs/goals/g0o-stub.md"]), ledger, one_goal_doc("G0o", ["a/A.java"]))
            result = run_gate(root, response)
            assert result["exit_code"] == 0, (label, result)
            print(f"{label}: own goal incomplete, another goal exit_code =", result["exit_code"])


def test_check_needs_continues_past_another_goals_broken_not_built():
    """check_needs は、ほかのゴールの壊れた not_built の記録で止まらない。"""
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        copy_rollup(root)
        write(
            root / "ledger" / "tools" / "check_needs.py", (ROLLUP.parent / "check_needs.py").read_text(encoding="utf-8")
        )
        write(root / "ledger" / "capabilities.yaml", "capabilities: []\n")
        ledger = (
            "nodes:\n"
            "- id: a/A.java\n  kind: test\n  pekko:\n    module: stub\n"
            "  status: green\n  needs:\n    testkit: []\n  goal: G0n\n"
            + raw_not_built_node("b/B.java", "G0m", "  triage: not_built\n", "  cases: 1\n")
        )
        write(root / "ledger" / "nodes.yaml", ledger)
        proc = subprocess.run(
            [
                sys.executable,
                "ledger/tools/check_needs.py",
                "--ledger",
                "ledger/nodes.yaml",
                "--capabilities",
                "ledger/capabilities.yaml",
                "--goal",
                "G0n",
            ],
            cwd=str(root),
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == 0, (proc.stdout, proc.stderr)
        print("38. check_needs past another goal's broken not_built: exit", proc.returncode)


def test_not_built_node_with_an_exclusion_is_not_complete_or_double_counted():
    """全件を作らないノードに承認済みの除外を残すと未完了で、除外の有効件数にも数えない。"""
    excluded = (
        "    excluded:\n"
        "    - name: someCase\n      reason: also excluded\n"
        "      approved_by: someone\n      approved_at: 2026-01-01\n"
    )
    cases = NOT_BUILT_CASE.replace("    excluded: []\n", excluded)
    assert_not_built_incomplete("39a. not_built with an approved exclusion of the same case", APPROVAL, cases)
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        ledger = "nodes:\n" + not_built_node("a/A.java", "G0l", APPROVAL, cases)
        response = make_run(root, order_with(["docs/goals/g0l-stub.md"]), ledger, one_goal_doc("G0l", ["a/A.java"]))
        result = run_gate(root, response)
        assert "除外=0（記録 1） 作らない=0（記録 1）" in result["output"], result
        print("39b. the double record is counted only as recorded")


def test_not_built_with_a_non_integer_total_or_padded_duplicate_name_is_not_complete():
    """total は正の整数で、ケース名の前後の空白で重複の判定をすり抜けさせない。"""
    assert_not_built_incomplete(
        "40a. not_built with total: true", APPROVAL, NOT_BUILT_CASE.replace("    total: 1\n", "    total: true\n")
    )
    record = (
        "    - name: {name}\n"
        "      reason: the original checks a Java helper\n"
        "      alternative: a Rust match\n"
        "      approved_by: someone\n      approved_at: 2026-01-01\n"
    )
    cases = (
        "    total: 2\n    ported: 0\n    passing: 0\n    excluded: []\n"
        "    not_built:\n" + record.format(name="someCase") + record.format(name="'someCase '")
    )
    assert_not_built_incomplete("40b. not_built with a duplicated name padded by a space", "", cases)


def test_real_goal_documents_match_current_ledger_shard_0():
    check_real_goal_documents_shard(0)


def main() -> int:
    return run_tests(
        [
            test_pending_node_is_not_complete,
            test_all_green_is_complete,
            test_green_and_do_not_port_is_complete,
            test_green_and_not_built_is_complete,
            test_mixed_green_with_approved_not_built_is_complete,
            test_mixed_green_with_unapproved_not_built_is_not_complete,
            test_mixed_green_with_count_mismatch_is_not_complete,
            test_mixed_green_with_unapproved_excluded_is_not_complete,
            test_mixed_green_with_cross_list_duplicate_is_not_complete,
            test_mixed_green_with_ported_above_passing_is_not_complete,
            test_mixed_green_with_negative_counts_is_not_complete,
            test_mixed_green_with_scalar_not_built_is_not_complete,
            test_not_built_without_approval_is_not_complete,
            test_not_built_with_malformed_approval_is_not_complete,
            test_not_built_with_duplicated_case_names_is_not_complete,
            test_not_built_with_a_blank_case_name_is_not_complete,
            test_not_built_with_a_nonzero_or_missing_passing_is_not_complete,
            test_non_list_not_built_record_is_diagnosed_without_crashing,
            test_another_goals_not_built_shortfall_stays_out_of_the_goal_pending_list,
            test_non_mapping_triage_or_cases_is_diagnosed_and_other_goals_continue,
            test_check_needs_continues_past_another_goals_broken_not_built,
            test_not_built_node_with_an_exclusion_is_not_complete_or_double_counted,
            test_not_built_with_a_non_integer_total_or_padded_duplicate_name_is_not_complete,
            test_real_goal_documents_match_current_ledger_shard_0,
        ]
    )


if __name__ == "__main__":
    raise SystemExit(main())
