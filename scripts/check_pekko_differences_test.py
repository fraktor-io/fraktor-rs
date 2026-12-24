#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Tests for scripts/check_pekko_differences.py.

Usage:
    uv run --with pyyaml python3 scripts/check_pekko_differences_test.py
"""

from __future__ import annotations

import contextlib
import io
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent))

from check_pekko_differences import main  # noqa: E402


def write_entry(
    directory: Path,
    filename: str,
    *,
    category: str = "一時的（原典どおりに戻す）",
    topic: str = "topic",
    pekko_source: str = "",
    current_behavior: str = "current behavior",
    issue: str = "#311",
    resolution_plan: str = "",
    status: str = "open",
) -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    doc = {
        "category": category,
        "topic": topic,
        "pekko_source": pekko_source,
        "current_behavior": current_behavior,
        "issue": issue,
        "resolution_plan": resolution_plan,
        "status": status,
    }
    path = directory / filename
    path.write_text(yaml.safe_dump(doc, allow_unicode=True, sort_keys=False), encoding="utf-8")
    return path


def node(node_id: str, status: str, reason: str) -> str:
    return "\n".join(
        [
            f"- id: {node_id}",
            "  name: name",
            "  kind: test",
            f"  status: {status}",
            "  triage:",
            "    kind: pending",
            f"    reason: {reason}",
        ]
    )


def run_quietly(argv: list[str]) -> tuple[int, str, str]:
    stdout, stderr = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
        code = main(argv)
    return code, stdout.getvalue(), stderr.getvalue()


class CheckPekkoDifferencesTest(unittest.TestCase):
    def test_flags_ported_nodes_that_reference_temporary_issues(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            diffs = root / "pekko-differences"
            write_entry(diffs, "311.yaml", issue="#311", topic="sender")
            write_entry(
                diffs,
                "340.yaml",
                category="環境の違い（JVM 固有。写していないのではない）",
                issue="#340",
                topic="rlimit",
                status="—",
            )
            write_entry(
                diffs,
                "350.yaml",
                category="原典に定めが無い（fraktor の公開 API の選び）",
                issue="#350",
                topic="strategy",
                status="—",
            )
            ledger = root / "nodes.yaml"
            ledger.write_text(
                "\n".join(
                    [
                        "nodes:",
                        node("hash-ref-node", "green", "直すのは #311"),
                        node(
                            "issues-path-node",
                            "green",
                            "後続は https://github.com/fraktor-io/fraktor-rs/issues/311 である",
                        ),
                        node("unported-node", "unported", "直すのは #311"),
                        node("environment-node", "green", "記録は #340"),
                        node("unrelated-node", "green", "直すのは #999"),
                    ]
                )
                + "\n",
                encoding="utf-8",
            )

            code, stdout, _ = run_quietly(["--differences", str(diffs), "--ledger", str(ledger)])

        self.assertEqual(code, 1)
        self.assertIn("食い違い: 2 件", stdout)
        self.assertIn("issue #311（sender）: hash-ref-node", stdout)
        self.assertIn("issue #311（sender）: issues-path-node", stdout)
        self.assertNotIn("unported-node", stdout)
        self.assertNotIn("environment-node", stdout)
        self.assertNotIn("unrelated-node", stdout)

    def test_legacy_single_file_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            diffs = root / "pekko-differences"
            write_entry(diffs, "311.yaml", issue="#311", topic="sender")
            (root / "pekko-differences.md").write_text("# legacy\n", encoding="utf-8")
            ledger = root / "nodes.yaml"
            ledger.write_text("nodes: []\n", encoding="utf-8")

            code, _, stderr = run_quietly(["--differences", str(diffs), "--ledger", str(ledger)])

        self.assertEqual(code, 2)
        self.assertIn("pekko-differences.md", stderr)
        self.assertIn("1件1ファイル", stderr)

    def test_passing_single_file_path_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            legacy = root / "pekko-differences.md"
            legacy.write_text("# legacy\n", encoding="utf-8")
            ledger = root / "nodes.yaml"
            ledger.write_text("nodes: []\n", encoding="utf-8")

            code, _, stderr = run_quietly(["--differences", str(legacy), "--ledger", str(ledger)])

        self.assertEqual(code, 2)
        self.assertIn("単一ファイル", stderr)

    def test_stray_file_and_bad_filename_are_rejected(self) -> None:
        for bad_name in ("notes.md", "foo.ja.md", "README.en.md", "notes.txt", "311.yml", "Upper.yaml"):
            with self.subTest(bad_name=bad_name), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                diffs = root / "pekko-differences"
                diffs.mkdir()
                (diffs / bad_name).write_text("category: x\n", encoding="utf-8")
                ledger = root / "nodes.yaml"
                ledger.write_text("nodes: []\n", encoding="utf-8")

                code, _, stderr = run_quietly(["--differences", str(diffs), "--ledger", str(ledger)])

            self.assertEqual(code, 2)
            self.assertIn(bad_name, stderr)

    def test_malformed_entry_schema_exits_2(self) -> None:
        cases = (
            ("missing-field", "category: 一時的\ntopic: t\n"),
            (
                "non-string-value",
                "category: 一時的\ntopic: t\npekko_source: ''\ncurrent_behavior: b\n"
                "issue: 311\nresolution_plan: ''\nstatus: open\n",
            ),
            (
                "empty-required",
                "category: 一時的\ntopic: ''\npekko_source: ''\ncurrent_behavior: b\n"
                "issue: '#311'\nresolution_plan: ''\nstatus: open\n",
            ),
            ("not-mapping", "- item1\n- item2\n"),
            (
                "duplicate-key",
                "category: 一時的\ncategory: 環境の違い\ntopic: t\npekko_source: ''\n"
                "current_behavior: b\nissue: '#311'\nresolution_plan: ''\nstatus: —\n",
            ),
            ("unhashable-key", "? [category]\n: x\n"),
        )
        for label, content in cases:
            with self.subTest(label=label), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                diffs = root / "pekko-differences"
                diffs.mkdir()
                (diffs / "311.yaml").write_text(content, encoding="utf-8")
                ledger = root / "nodes.yaml"
                ledger.write_text("nodes: []\n", encoding="utf-8")

                code, _, stderr = run_quietly(["--differences", str(diffs), "--ledger", str(ledger)])

            self.assertEqual(code, 2, stderr)

    def test_api_visible_takes_only_false_on_a_lasting_entry(self) -> None:
        lasting, temporary = ("環境の違い（JVM 固有）", "—"), ("Temporary (to be brought back)", "open")
        cases = (
            ("lasting-false", lasting, "false", 0),
            ("lasting-true", lasting, "true", 2),
            ("lasting-text", lasting, "'false'", 2),
            ("lasting-zero", lasting, "0", 2),
            ("lasting-empty", lasting, "", 2),
            ("temporary-false", temporary, "false", 2),
        )
        for label, (category, status), value, expected in cases:
            with self.subTest(label=label), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                diffs = root / "pekko-differences"
                entry = write_entry(diffs, "311.yaml", category=category, status=status)
                with entry.open("a", encoding="utf-8") as file:
                    file.write(f"api_visible: {value}\n")
                ledger = root / "nodes.yaml"
                ledger.write_text("nodes: []\n", encoding="utf-8")

                code, _, stderr = run_quietly(["--differences", str(diffs), "--ledger", str(ledger)])

                self.assertEqual(code, expected, stderr)
                if expected:
                    self.assertIn("`api_visible`", stderr)
                    self.assertIn("311.yaml", stderr)

    def test_references_next_to_japanese_text_are_found(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            diffs = root / "pekko-differences"
            write_entry(diffs, "311.yaml", issue="#311", topic="sender")
            ledger = root / "nodes.yaml"
            ledger.write_text(
                "\n".join(
                    [
                        "nodes:",
                        node("japanese-node", "green", "直すのは#311"),
                        node("restore-node", "green", "復元は#311"),
                        node("longer-number-node", "green", "直すのは#3110"),
                    ]
                )
                + "\n",
                encoding="utf-8",
            )

            code, stdout, _ = run_quietly(["--differences", str(diffs), "--ledger", str(ledger)])

        self.assertEqual(code, 1)
        self.assertIn("食い違い: 2 件", stdout)
        self.assertIn(": japanese-node", stdout)
        self.assertIn(": restore-node", stdout)
        self.assertNotIn("longer-number-node", stdout)

    def test_matches_quoted_and_indented_ids_and_comment_references(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            diffs = root / "pekko-differences"
            write_entry(diffs, "311.yaml", issue="#311", topic="sender")
            ledger = root / "nodes.yaml"
            ledger.write_text(
                "\n".join(
                    [
                        "nodes:",
                        '  - id: "quoted-node"',
                        "    status: green",
                        '    reason: "x"',
                        "    # 復元は #311",
                        "  - id: inline-node  # 行内のコメント",
                        "    status: green",
                        '    reason: "x"',
                        "    # 直すのは #311",
                    ]
                )
                + "\n",
                encoding="utf-8",
            )

            code, stdout, _ = run_quietly(["--differences", str(diffs), "--ledger", str(ledger)])

        self.assertEqual(code, 1)
        self.assertIn("食い違い: 2 件", stdout)
        self.assertIn(": quoted-node", stdout)
        self.assertIn(": inline-node", stdout)

    def test_closed_temporary_entry_is_rejected(self) -> None:
        for state in ("closed", "closed（#385）"):
            with self.subTest(state=state), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                diffs = root / "pekko-differences"
                write_entry(diffs, "356.yaml", issue="#356", topic="timer guard", status=state)
                ledger = root / "nodes.yaml"
                ledger.write_text("nodes: []\n", encoding="utf-8")

                code, _, stderr = run_quietly(["--differences", str(diffs), "--ledger", str(ledger)])

            self.assertEqual(code, 2)
            self.assertIn("削除", stderr)

    def test_closed_non_temporary_entry_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            diffs = root / "pekko-differences"
            write_entry(diffs, "350.yaml", category="環境の違い", issue="#350", topic="api", status="closed")
            ledger = root / "nodes.yaml"
            ledger.write_text("nodes: []\n", encoding="utf-8")

            code, _, stderr = run_quietly(["--differences", str(diffs), "--ledger", str(ledger)])

        self.assertEqual(code, 2)
        self.assertIn("削除", stderr)

    def test_ported_node_passes_when_resolved_entry_is_removed(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            diffs = root / "pekko-differences"
            diffs.mkdir()
            (diffs / "README.md").write_text("# rules\n", encoding="utf-8")
            ledger = root / "nodes.yaml"
            ledger.write_text(
                "\n".join(["nodes:", node("restored-node", "green", "直した #356")]) + "\n", encoding="utf-8"
            )

            code, stdout, _ = run_quietly(["--differences", str(diffs), "--ledger", str(ledger)])

        self.assertEqual(code, 0)
        self.assertIn("食い違い: 0 件", stdout)

    def test_readme_ja_companion_is_allowed(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            diffs = root / "pekko-differences"
            diffs.mkdir()
            (diffs / "README.md").write_text("# rules\n", encoding="utf-8")
            (diffs / "README.ja.md").write_text("# ルール\n", encoding="utf-8")
            write_entry(diffs, "311.yaml", issue="#311", topic="sender", status="open")
            ledger = root / "nodes.yaml"
            ledger.write_text("nodes: []\n", encoding="utf-8")

            code, stdout, stderr = run_quietly(["--differences", str(diffs), "--ledger", str(ledger)])

        self.assertEqual(code, 0, stderr)
        self.assertIn("の一時的なずれ: 1 件", stdout)

    def test_temporary_count_excludes_non_temporary_entries(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            diffs = root / "pekko-differences"
            diffs.mkdir()
            (diffs / "README.md").write_text("# rules\n", encoding="utf-8")
            write_entry(diffs, "311.yaml", issue="#311", topic="sender", status="open")
            write_entry(diffs, "333.yaml", issue="#333", topic="order", status="open")
            write_entry(diffs, "340.yaml", category="環境の違い", issue="#340", topic="rlimit", status="—")
            ledger = root / "nodes.yaml"
            ledger.write_text("nodes: []\n", encoding="utf-8")

            code, stdout, _ = run_quietly(["--differences", str(diffs), "--ledger", str(ledger)])

        self.assertEqual(code, 0)
        self.assertIn("の一時的なずれ: 2 件", stdout)

    def test_duplicate_open_temporary_entry_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            diffs = root / "pekko-differences"
            write_entry(diffs, "311-a.yaml", issue="#311", topic="sender", status="open")
            write_entry(diffs, "311-b.yaml", issue="#311", topic="sender", status="open")
            ledger = root / "nodes.yaml"
            ledger.write_text("nodes: []\n", encoding="utf-8")

            code, _, stderr = run_quietly(["--differences", str(diffs), "--ledger", str(ledger)])

        self.assertEqual(code, 2)
        self.assertIn("#311", stderr)
        self.assertIn("削除", stderr)

    def test_invalid_temporary_state_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            diffs = root / "pekko-differences"
            write_entry(diffs, "311.yaml", issue="#311", topic="sender", status="resolved")
            ledger = root / "nodes.yaml"
            ledger.write_text("nodes: []\n", encoding="utf-8")

            code, _, stderr = run_quietly(["--differences", str(diffs), "--ledger", str(ledger)])

        self.assertEqual(code, 2)
        self.assertIn("open", stderr)
        self.assertIn("削除", stderr)

    def test_english_temporary_category_is_validated_and_checked_against_ledger(self) -> None:
        for category in (
            "temporary",
            "Temporary",
            "Temporary (to be aligned with upstream Pekko)",
            "temporary: follow-up",
        ):
            with self.subTest(category=category), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                diffs = root / "pekko-differences"
                write_entry(
                    diffs,
                    "152-classic-creation-does-not-wait.yaml",
                    category=category,
                    issue="#152",
                    topic="classic creation wait",
                    status="open",
                )
                write_entry(
                    diffs,
                    "340-env.yaml",
                    category="Environment difference (JVM-only)",
                    issue="#340",
                    topic="rlimit",
                    status="—",
                )
                ledger = root / "nodes.yaml"
                ledger.write_text(
                    "\n".join(
                        [
                            "nodes:",
                            node("classic-ext-node", "green", "tracked in #152"),
                            node("env-node", "green", "tracked in #340"),
                        ]
                    )
                    + "\n",
                    encoding="utf-8",
                )

                code, stdout, stderr = run_quietly(["--differences", str(diffs), "--ledger", str(ledger)])

            self.assertEqual(code, 1, stderr)
            self.assertIn("の一時的なずれ: 1 件", stdout)
            self.assertIn("食い違い: 1 件", stdout)
            self.assertIn("issue #152（classic creation wait）: classic-ext-node", stdout)
            self.assertNotIn("env-node", stdout)

    def test_english_temporary_category_rejects_invalid_status_issue_and_duplicates(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            diffs = root / "pekko-differences"
            write_entry(
                diffs,
                "152.yaml",
                category="Temporary (to be aligned with upstream Pekko)",
                issue="#152",
                topic="wait",
                status="resolved",
            )
            ledger = root / "nodes.yaml"
            ledger.write_text("nodes: []\n", encoding="utf-8")

            code, _, stderr = run_quietly(["--differences", str(diffs), "--ledger", str(ledger)])

        self.assertEqual(code, 2)
        self.assertIn("open", stderr)

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            diffs = root / "pekko-differences"
            write_entry(
                diffs,
                "152.yaml",
                category="temporary",
                issue="152",
                topic="wait",
                status="open",
            )
            ledger = root / "nodes.yaml"
            ledger.write_text("nodes: []\n", encoding="utf-8")

            code, _, stderr = run_quietly(["--differences", str(diffs), "--ledger", str(ledger)])

        self.assertEqual(code, 2)
        self.assertIn("#N", stderr)

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            diffs = root / "pekko-differences"
            write_entry(diffs, "152-ja.yaml", category="一時的（原典どおりに戻す）", issue="#152", topic="wait")
            write_entry(diffs, "152-en.yaml", category="Temporary (to be aligned)", issue="#152", topic="wait")
            ledger = root / "nodes.yaml"
            ledger.write_text("nodes: []\n", encoding="utf-8")

            code, _, stderr = run_quietly(["--differences", str(diffs), "--ledger", str(ledger)])

        self.assertEqual(code, 2)
        self.assertIn("#152", stderr)

    def test_conflict_output_includes_actionable_hint(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            diffs = root / "pekko-differences"
            write_entry(diffs, "311.yaml", issue="#311", topic="sender", status="open")
            ledger = root / "nodes.yaml"
            ledger.write_text("nodes:\n" + node("conflict-node", "green", "直すのは #311") + "\n", encoding="utf-8")

            code, stdout, _ = run_quietly(["--differences", str(diffs), "--ledger", str(ledger)])

        self.assertEqual(code, 1)
        self.assertIn("hint:", stdout)
        self.assertIn("削除", stdout)

    def test_render_outputs_deterministic_markdown_table(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            diffs = root / "pekko-differences"
            write_entry(diffs, "1511.yaml", issue="#1511", topic="second | piped")
            write_entry(diffs, "336.yaml", category="環境の違い", issue="#336", topic="first", status="—")

            code, stdout, stderr = run_quietly(["--differences", str(diffs), "--render"])

        self.assertEqual(code, 0, stderr)
        lines = stdout.splitlines()
        self.assertEqual(len(lines), 4)
        self.assertIn("#336", lines[2])
        self.assertIn("#1511", lines[3])
        self.assertIn("second \\| piped", lines[3])

    def test_parallel_branches_adding_different_entries_merge_cleanly(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp) / "repo"
            repo.mkdir()

            def git(*args: str) -> subprocess.CompletedProcess[str]:
                return subprocess.run(
                    ["git", "-C", str(repo), "-c", "user.name=Test", "-c", "user.email=t@example.invalid", *args],
                    check=True,
                    capture_output=True,
                    text=True,
                )

            git("init", "-q", "-b", "main")
            diffs = repo / "docs" / "pekko-differences"
            write_entry(diffs, "219.yaml", issue="#219", topic="base")
            git("add", "-A")
            git("commit", "-qm", "base")

            git("switch", "-qc", "branch-a", "main")
            write_entry(diffs, "1511.yaml", issue="#1511", topic="entry a")
            git("add", "-A")
            git("commit", "-qm", "add 1511")

            git("switch", "-qc", "branch-b", "main")
            write_entry(diffs, "1512.yaml", issue="#1512", topic="entry b")
            git("add", "-A")
            git("commit", "-qm", "add 1512")

            merged = subprocess.run(
                ["git", "-C", str(repo), "merge-tree", "--write-tree", "branch-a", "branch-b"],
                capture_output=True,
                text=True,
            )

        self.assertEqual(merged.returncode, 0, merged.stdout + merged.stderr)


if __name__ == "__main__":
    unittest.main()
