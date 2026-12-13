#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Verify gate selection on real diffs from the pre-split comparison (#2522)."""

from __future__ import annotations

import contextlib
import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

SCRIPTS = Path(__file__).resolve().parent
CASES_PATH = SCRIPTS / "select_fast_gates_parity_cases.json"
sys.path.insert(0, str(SCRIPTS))

import select_fast_gates  # noqa: E402
import select_fast_gates_git  # noqa: E402


def write_snapshot_fixture(root: Path, snapshot: dict[str, list[str]]) -> None:
    """Materialize frozen ledger, MBT, and license manifest fixtures for the real readers."""
    nodes_lines = ["nodes:"]
    for idx, path in enumerate(snapshot["ledger_test_files"]):
        nodes_lines.append(f"- id: exact-{idx}\n  rust:\n    test_file: {path}")
    for idx, path in enumerate(snapshot["ledger_outside_files"]):
        nodes_lines.append(f"- id: outside-{idx}\n  rust:\n    cases_outside_test_file:\n    - file: {path}")
    ledger = root / "ledger" / "nodes.yaml"
    ledger.parent.mkdir(parents=True, exist_ok=True)
    ledger.write_text("\n".join(nodes_lines) + "\n", encoding="utf-8")

    replays_dir = root / "mbt-replays"
    replays_dir.mkdir(parents=True, exist_ok=True)
    for idx, source in enumerate(snapshot["mbt_sources"]):
        (replays_dir / f"case_{idx}.json").write_text(json.dumps({"source": source}) + "\n", encoding="utf-8")

    manifest = root / "docs" / "design" / "issue-206-file-origin.tsv"
    manifest.parent.mkdir(parents=True, exist_ok=True)
    rows = ["path\t走査範囲", *(f"{path}\tother" for path in snapshot["license_manifest_paths"])]
    manifest.write_text("\n".join(rows) + "\n", encoding="utf-8")


def select_gates_for_case(fixture_root: Path, base: str, paths: set[str], spdx_changed: bool) -> list[str]:
    def fake_tracked_paths(_base: str, *filters: str) -> set[str]:
        if filters == ("-G", "SPDX-License-Identifier:"):
            return {"spdx"} if spdx_changed else set()
        return paths

    with (
        contextlib.chdir(fixture_root),
        mock.patch.object(select_fast_gates, "merge_base", return_value=base),
        mock.patch.object(select_fast_gates, "changed_paths", return_value=paths),
        mock.patch.object(select_fast_gates_git, "tracked_paths", side_effect=fake_tracked_paths),
    ):
        return select_fast_gates.select_gates(False)


class SelectFastGatesParityTest(unittest.TestCase):
    def setUp(self) -> None:
        self.payload = json.loads(CASES_PATH.read_text(encoding="utf-8"))
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.fixture_root = Path(tmp.name)
        write_snapshot_fixture(self.fixture_root, self.payload["snapshot"])

    def test_real_pr_and_merge_group_diffs_select_expected_gates(self) -> None:
        cases = self.payload["cases"]
        self.assertGreaterEqual(sum(c["kind"] == "pr" for c in cases), 20)
        self.assertGreaterEqual(sum(c["kind"] == "merge_group" for c in cases), 1)
        for case in cases:
            with self.subTest(kind=case["kind"], base=case["base"], head=case["head"]):
                actual = select_gates_for_case(
                    self.fixture_root, case["base"], set(case["paths"]), bool(case["spdx_changed"])
                )
                self.assertEqual(actual, case["gates"])

    def test_negative_control_detects_missing_dynamic_ledger_matching(self) -> None:
        target = next(case for case in self.payload["cases"] if case["head"] == "175c22e1b")
        with mock.patch.object(select_fast_gates, "ledger_path_matcher", return_value=lambda _path: False):
            actual = select_gates_for_case(
                self.fixture_root, target["base"], set(target["paths"]), bool(target["spdx_changed"])
            )
        self.assertNotEqual(actual, target["gates"])
        self.assertNotIn("ledger", actual)


if __name__ == "__main__":
    unittest.main()
