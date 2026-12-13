#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Unit tests for conditional_exclusion validation and the 68 stream ledger entries (#2200)."""

from __future__ import annotations

import collections
import copy
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

TOOLS_DIR = Path(__file__).resolve().parent
REPO_ROOT = TOOLS_DIR.parents[1]
if str(TOOLS_DIR) not in sys.path:
    sys.path.insert(0, str(TOOLS_DIR))

import rollup  # noqa: E402
from conditional_exclusion import conditional_exclusion_problems  # noqa: E402
from ledger_node_check import check_node  # noqa: E402
from stream_inventory_git import STREAM_MODULES  # noqa: E402

LEDGER_PATH = REPO_ROOT / "ledger" / "nodes.yaml"
EXPECTED_BUNDLES = {
    "bundle-1-javadsl": 34,
    "bundle-2-tck": 24,
    "bundle-3-jvm-specific": 8,
    "bundle-4-instrumentation": 1,
    "bundle-5-tls-engine-selection": 1,
}
TLS_REMAINING_IDS = (
    "stream-tests/src/test/scala/org/apache/pekko/stream/io/TlsSpec.scala",
    "stream-tests/src/test/scala/org/apache/pekko/stream/io/TlsGraphStageCancellationSpec.scala",
    "stream-tests/src/test/scala/org/apache/pekko/stream/io/TlsGraphStageEdgeCasesSpec.scala",
    "stream-tests/src/test/scala/org/apache/pekko/stream/io/TlsGraphStageIsolatedSpec.scala",
    "stream-tests/src/test/scala/org/apache/pekko/stream/io/TlsTransportBackpressureSpec.scala",
    "stream-tests/src/test/scala/org/apache/pekko/stream/io/TlsTransportOutputCancelSpec.scala",
)


def _sample_node(*, status: str = "unported", fulfilled: bool = False, evidence: str | None = None) -> dict:
    alt: dict = {
        "kind": "rust_test",
        "target": "crates/fraktor-stream-testkit/tests/rs_publisher_rules_test.rs",
        "description": "Reactive Streams Rule 1.x Publisher rules test",
        "fulfilled": fulfilled,
    }
    if evidence is not None:
        alt["evidence"] = evidence
    return {
        "id": "stream-tests-tck/src/test/scala/org/apache/pekko/stream/tck/EmptyPublisherTest.scala",
        "name": "stream-tests-tck:EmptyPublisherTest",
        "kind": "test",
        "pekko": {"module": "stream-tests-tck", "class": "EmptyPublisherTest", "test_cases_approx": 0},
        "status": status,
        "triage": {"kind": "pending", "reason": "conditional exclusion pending"},
        "cases": {"total": None, "ported": None, "passing": None, "excluded": []},
        "rust": {"crate": None, "test_file": None},
        "goal": None,
        "conditional_exclusion": {
            "bundle": "bundle-2-tck",
            "decision": "2026-12-09 オーナー承認（案 A）",
            "approved_by": "owner (案 A)",
            "approved_at": "2026-12-09",
            "inquiry_doc": "docs/design/stream-exclusion-inquiry/bundle2-tck-rules.md",
            "reason": "TCK conditional exclusion",
            "alternatives": [alt],
        },
    }


class ConditionalExclusionUnitTest(unittest.TestCase):
    """Schema and premature-completion guard tests."""

    def test_unported_with_unfulfilled_alternatives_is_valid_and_not_done(self) -> None:
        node = _sample_node(status="unported", fulfilled=False)
        self.assertEqual(conditional_exclusion_problems(node, REPO_ROOT), [])
        self.assertEqual(check_node(node, REPO_ROOT, REPO_ROOT / "pekko", True), [])
        self.assertFalse(rollup.is_done(node, REPO_ROOT))

    def test_negative_control_blocks_premature_green_do_not_port_and_not_built(self) -> None:
        for forbidden_status in ("green", "do_not_port", "not_built"):
            node = _sample_node(status=forbidden_status, fulfilled=False)
            probs = conditional_exclusion_problems(node, REPO_ROOT)
            self.assertTrue(probs, f"expected violation for premature {forbidden_status}")
            self.assertIn("unfulfilled", probs[-1])
            self.assertTrue(check_node(node, REPO_ROOT, REPO_ROOT / "pekko", True))
            self.assertFalse(rollup.is_done(node, REPO_ROOT))

    def test_negative_control_blocks_completion_candidate_even_when_unported(self) -> None:
        node = _sample_node(status="unported", fulfilled=False)
        errors = check_node(node, REPO_ROOT, REPO_ROOT / "pekko", True, completion=True)
        self.assertTrue(any("unfulfilled" in err for err in errors), errors)

    def test_negative_control_rollup_cli_rejects_premature_green_goal(self) -> None:
        ledger_text = (
            "nodes:\n"
            "- id: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/TlsEngineSelectionSpec.scala\n"
            "  name: stream-tests:TlsEngineSelectionSpec\n"
            "  kind: test\n"
            "  pekko:\n"
            "    module: stream-tests\n"
            "    class: TlsEngineSelectionSpec\n"
            "    test_cases_approx: 2\n"
            "  status: green\n"
            "  triage:\n"
            "    kind: pending\n"
            "    reason: premature green test\n"
            "  cases:\n"
            "    total: 0\n"
            "    ported: 0\n"
            "    passing: 0\n"
            "    excluded: []\n"
            "  rust:\n"
            "    crate: null\n"
            "    test_file: null\n"
            "  goal: G9z\n"
            "  verified_against: v2.0.0\n"
            "  conditional_exclusion:\n"
            "    bundle: bundle-5-tls-engine-selection\n"
            '    decision: "2026-12-09 オーナー承認（案 A）"\n'
            '    approved_by: "owner (案 A)"\n'
            '    approved_at: "2026-12-09"\n'
            '    inquiry_doc: "docs/design/stream-exclusion-inquiry/bundles3-5-jvm-specific.md"\n'
            '    reason: "TLS engine selection"\n'
            "    alternatives:\n"
            "      - kind: rust_test\n"
            '        target: "stage-10-config-precedence"\n'
            '        description: "config precedence unit test"\n'
            "        fulfilled: false\n"
        )
        with tempfile.TemporaryDirectory() as tmp:
            ledger_file = Path(tmp) / "nodes.yaml"
            ledger_file.write_text(ledger_text, encoding="utf-8")
            proc = subprocess.run(
                [sys.executable, str(TOOLS_DIR / "rollup.py"), "--ledger", str(ledger_file), "--goal", "G9z"],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertNotEqual(proc.returncode, 0, proc.stdout + proc.stderr)
            self.assertIn("unfulfilled", proc.stdout + proc.stderr)

    def test_fulfilled_without_evidence_is_rejected(self) -> None:
        node = _sample_node(status="do_not_port", fulfilled=True, evidence=None)
        probs = conditional_exclusion_problems(node, REPO_ROOT)
        self.assertTrue(any("evidence" in p for p in probs), probs)

    def test_fulfilled_with_evidence_allows_closing(self) -> None:
        node = _sample_node(status="do_not_port", fulfilled=True, evidence="PR #9999 rs_publisher_rules_test.rs")
        self.assertEqual(conditional_exclusion_problems(node, REPO_ROOT), [])
        self.assertTrue(rollup.is_done(node, REPO_ROOT))

    def test_invalid_schema_fields_are_rejected(self) -> None:
        bad_date = _sample_node()
        bad_date["conditional_exclusion"]["approved_at"] = "2026-12-09T18:54:00Z"
        self.assertTrue(conditional_exclusion_problems(bad_date, REPO_ROOT))

        bad_doc = _sample_node()
        bad_doc["conditional_exclusion"]["inquiry_doc"] = "docs/does-not-exist.md"
        self.assertTrue(conditional_exclusion_problems(bad_doc, REPO_ROOT))

        bad_bool = _sample_node()
        bad_bool["conditional_exclusion"]["alternatives"][0]["fulfilled"] = "false"
        self.assertTrue(conditional_exclusion_problems(bad_bool, REPO_ROOT))


class StreamLedgerRegistrationTest(unittest.TestCase):
    """Verify the 68 approved stream conditional exclusions in ledger/nodes.yaml."""

    def test_real_ledger_has_exact_68_entries_respecting_fulfillment_and_excludes_remaining_tls(self) -> None:
        nodes = rollup.load_nodes(str(LEDGER_PATH))
        by_id = {n["id"]: n for n in nodes}
        ce_nodes = [
            n for n in nodes if n["pekko"]["module"] in STREAM_MODULES and n.get("conditional_exclusion") is not None
        ]

        counts = collections.Counter(n["conditional_exclusion"]["bundle"] for n in ce_nodes)
        self.assertEqual(len(ce_nodes), 68)
        self.assertEqual(dict(counts), EXPECTED_BUNDLES)

        for node in ce_nodes:
            ce = node["conditional_exclusion"]
            self.assertEqual(ce.get("approved_at"), "2026-12-09", node["id"])
            self.assertIn("オーナー承認", ce.get("decision", ""), node["id"])
            self.assertIn("案 A", ce.get("decision", ""), node["id"])
            self.assertEqual(conditional_exclusion_problems(node, REPO_ROOT), [], node["id"])

            all_fulfilled = all(alt.get("fulfilled") is True for alt in ce["alternatives"])
            if not all_fulfilled:
                self.assertNotIn(node.get("status"), ("green", "do_not_port", "not_built"), node["id"])
                self.assertFalse(rollup.is_done(node, REPO_ROOT), node["id"])
                # Negative control on unfulfilled real nodes: premature green / do_not_port must fail.
                for premature in ("green", "do_not_port"):
                    mutated = copy.deepcopy(node)
                    mutated["status"] = premature
                    self.assertTrue(conditional_exclusion_problems(mutated, REPO_ROOT), (node["id"], premature))
                    self.assertFalse(rollup.is_done(mutated, REPO_ROOT), (node["id"], premature))
            else:
                for alt in ce["alternatives"]:
                    self.assertTrue(isinstance(alt.get("evidence"), str) and alt["evidence"].strip(), node["id"])

        for tls_id in TLS_REMAINING_IDS:
            self.assertIn(tls_id, by_id, f"missing TLS node {tls_id}")
            self.assertIsNone(by_id[tls_id].get("conditional_exclusion"), f"TLS node must not be excluded: {tls_id}")


if __name__ == "__main__":
    unittest.main()
