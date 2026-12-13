#!/usr/bin/env python3
"""Tests that rollup.is_done reads the counts of every green node (issue #1610).

Before #1610 a green node without cases.not_built was done whatever its counts
said. Each case runs the same node with and without the broken count.

    uv run --with pyyaml python3 ledger/tools/rollup_counts_test.py
"""

import sys
import tempfile
import traceback
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import check_needs  # noqa: E402
import rollup  # noqa: E402
from ledger_node_check import _check_counts  # noqa: E402


def _green(total, ported, passing, **cases) -> dict:
    return {
        "id": "S.scala",
        "status": "green",
        "goal": "G",
        "cases": {"total": total, "ported": ported, "passing": passing, **cases},
    }


def _done(node) -> bool:
    with tempfile.TemporaryDirectory() as tmp:
        return rollup.is_done(node, Path(tmp))


def test_a_green_node_whose_passing_differs_from_ported_is_not_done() -> None:
    assert _done(_green(3, 3, 3)), "control: counts that add up are done"
    assert not _done(_green(3, 3, 0)), "#1610: passing 0 of ported 3 is not done"
    assert rollup.count_problems(_green(3, 3, 0)) == ["a green node needs cases.passing == cases.ported (0 != 3)"]


def test_a_green_node_whose_total_does_not_add_up_is_not_done() -> None:
    assert not _done(_green(5, 3, 3))
    assert not _done(_green(None, 3, 3)), "the counts must be integers"


def test_the_carried_cases_bound_ported() -> None:
    carried = [{"name": "a", "rust_test": "x.rs"}, {"name": "b", "rust_test": "x.rs"}]
    assert not _done(_green(1, 1, 1, carried=carried))
    assert _done(_green(2, 2, 2, carried=carried)), "control"


def test_rollup_and_the_ledger_check_share_the_green_rules() -> None:
    for node in (_green(3, 3, 0), _green(5, 3, 3), _green(3, 3, 3)):
        errors = []
        _check_counts(node, node["cases"], node["cases"]["ported"], None, "", errors)
        assert rollup.count_problems(node) == errors, (node, errors)


def test_check_needs_does_not_supply_a_goal_with_a_broken_green_node() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        assert check_needs.green_goals([_green(3, 3, 0)], {}, Path(tmp)) == set()
        assert check_needs.green_goals([_green(3, 3, 3)], {}, Path(tmp)) == {"G"}, "control"


def main() -> int:
    tests = [
        test_a_green_node_whose_passing_differs_from_ported_is_not_done,
        test_a_green_node_whose_total_does_not_add_up_is_not_done,
        test_the_carried_cases_bound_ported,
        test_rollup_and_the_ledger_check_share_the_green_rules,
        test_check_needs_does_not_supply_a_goal_with_a_broken_green_node,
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
