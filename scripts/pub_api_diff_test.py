#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Tests for scripts/pub_api_diff.py.

Usage:
    python3 scripts/pub_api_diff_test.py
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from pub_api_diff import CrateDiff, compute_diffs, export_crates_at_ref, item_path, render_markdown  # noqa: E402


class ItemPathTest(unittest.TestCase):
    def test_takes_the_first_path_of_the_line(self) -> None:
        cases = {
            "pub fn fraktor_actor::kernel::ActorSystem::new(id: crate::Id) -> Self": "fraktor_actor::kernel::ActorSystem::new",
            "pub unsafe trait fraktor_actor::kernel::sync::RawLock": "fraktor_actor::kernel::sync::RawLock",
            "pub struct fraktor_testkit::test_kit::ClassOf<T>": "fraktor_testkit::test_kit::ClassOf",
            "pub const fraktor_testkit::coroner::DEFAULT: Duration": "fraktor_testkit::coroner::DEFAULT",
            "pub type fraktor_actor::Mdc = alloc::collections::BTreeMap<String, String>": "fraktor_actor::Mdc",
        }
        for line, path in cases.items():
            self.assertEqual(item_path(line), path, line)


class ExportTest(unittest.TestCase):
    def test_a_ref_that_names_no_commit_is_an_error(self) -> None:
        root = Path(__file__).resolve().parents[1]
        with tempfile.TemporaryDirectory() as tmp, self.assertRaisesRegex(RuntimeError, "not a commit"):
            export_crates_at_ref(root, "no-such-ref-279", Path(tmp))


class ComputeDiffsTest(unittest.TestCase):
    def test_separates_new_paths_from_changed_signatures(self) -> None:
        base = {
            "fraktor-actor": [
                "pub struct fraktor_actor::kernel::ActorSystem",
                "pub fn fraktor_actor::kernel::ActorSystem::old(&self)",
                "pub fn fraktor_actor::kernel::ActorSystem::mark(&mut self, limit: usize)",
            ]
        }
        head = {
            "fraktor-actor": [
                "pub struct fraktor_actor::kernel::ActorSystem",
                "pub fn fraktor_actor::kernel::ActorSystem::actor_of_named(&self)",
                "pub fn fraktor_actor::kernel::ActorSystem::mark(&mut self, _limit: usize)",
            ],
            "fraktor-testkit": ["pub struct fraktor_testkit::TestKit"],
        }
        self.assertEqual(
            compute_diffs(base, head),
            [
                CrateDiff(
                    crate="fraktor-actor",
                    added=("pub fn fraktor_actor::kernel::ActorSystem::actor_of_named(&self)",),
                    changed=("pub fn fraktor_actor::kernel::ActorSystem::mark(&mut self, _limit: usize)",),
                    removed_count=1,
                ),
                CrateDiff(
                    crate="fraktor-testkit", added=("pub struct fraktor_testkit::TestKit",), changed=(), removed_count=0
                ),
            ],
        )


class RenderMarkdownTest(unittest.TestCase):
    def test_no_additions(self) -> None:
        md = render_markdown(
            [CrateDiff(crate="fraktor-actor", added=(), changed=(), removed_count=0)], "aaa1111", "bbb2222"
        )
        self.assertIn("Newly added `pub` items: **0**", md)
        self.assertIn("No new `pub` items added.", md)
        self.assertNotIn("<details>", md)

    def test_lists_additions_by_crate_and_folds_the_changes(self) -> None:
        diffs = [
            CrateDiff(
                crate="fraktor-actor",
                added=("pub fn fraktor_actor::kernel::ActorSystem::actor_of_named(&self)",),
                changed=("pub fn fraktor_actor::kernel::ActorSystem::mark(&mut self, _limit: usize)",),
                removed_count=0,
            )
        ]
        md = render_markdown(diffs, "aaa1111", "worktree")
        self.assertIn("### `fraktor-actor` (+1)", md)
        self.assertIn("+ pub fn fraktor_actor::kernel::ActorSystem::actor_of_named(&self)", md)
        self.assertIn("signature changed: 1", md)
        details = md.index("<details>")
        self.assertGreater(md.index("_limit"), details)


class RustBuildPauseTest(unittest.TestCase):
    """While paused, the script stops before cargo; otherwise it reaches cargo (#817)."""

    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp)
        repo = self.tmp / "repo"
        (repo / "crates" / "c" / "src").mkdir(parents=True)
        (repo / "crates" / "c" / "src" / "lib.rs").write_text("pub struct C;\n", encoding="utf-8")
        git = ["git", "-C", str(repo), "-c", "user.name=t", "-c", "user.email=t@example.invalid"]
        for args in (["init", "-q"], ["add", "."], ["commit", "-q", "-m", "c"]):
            subprocess.run([*git, *args], check=True, capture_output=True)
        self.repo = repo
        self.bin = self.tmp / "bin"
        self.bin.mkdir()
        self.log = self.tmp / "cargo.log"
        self.summary = self.tmp / "summary.md"
        cargo = self.bin / "cargo"
        cargo.write_text(f'#!/bin/sh\necho "$*" >> "{self.log}"\nexit 1\n', encoding="utf-8")
        cargo.chmod(0o755)

    def run_script(self, active: bool) -> subprocess.CompletedProcess[str]:
        pause = self.tmp / "pause.json"
        pause.write_text(json.dumps({"active": active}), encoding="utf-8")
        env = dict(
            os.environ,
            PATH=f"{self.bin}{os.pathsep}{os.environ.get('PATH', '')}",
            FRAKTOR_LOCAL_RUST_PAUSE_FILE=str(pause),
        )
        script = Path(__file__).resolve().parent / "pub_api_diff.py"
        return subprocess.run(
            [sys.executable, str(script), "--root", str(self.repo), "--base", "HEAD", "--summary", str(self.summary)],
            env=env,
            capture_output=True,
            text=True,
            check=False,
            timeout=120,
        )

    def cargo_calls(self) -> str:
        return self.log.read_text(encoding="utf-8") if self.log.exists() else ""

    def test_paused_reports_not_run_before_cargo(self) -> None:
        result = self.run_script(active=True)
        self.assertEqual(result.returncode, 1)
        self.assertIn("停止中", result.stderr)
        self.assertEqual(self.cargo_calls(), "")
        summary = self.summary.read_text(encoding="utf-8")
        for report in (result.stdout, summary):
            self.assertIn("未実施", report)
            self.assertIn("停止中", report)
            self.assertNotIn("No new `pub` items", report)
            self.assertNotIn("Newly added", report)

    def test_not_paused_reaches_cargo(self) -> None:
        self.run_script(active=False)
        self.assertIn("pub_api_list", self.cargo_calls())


if __name__ == "__main__":
    unittest.main()
