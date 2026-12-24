#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Controls for quint_changes.py.

The negative control is #1592 (#1603, #1604): main changed
listeners_order.qnt after the event's base.sha, and a diff against that base
counted it as the PR's.
"""

from __future__ import annotations

import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import quint_changes  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent


def git(root, *args):
    return subprocess.run(["git", "-C", str(root), *args], check=True, capture_output=True, text=True).stdout.strip()


def write(root, path, text):
    file = root / path
    file.parent.mkdir(parents=True, exist_ok=True)
    file.write_text(text, encoding="utf-8")


class ClassifyTests(unittest.TestCase):
    def test_a_spec_runs_without_the_registration(self):
        self.assertEqual(quint_changes.classify({"crates/a/specs/a.qnt"}), (True, False))

    def test_nested_spec_kind_subdirs_run_without_the_registration(self):
        for subdir, suffix in (("interface", "_contract"), ("boundary", "_boundary"), ("impl", "_impl")):
            path = f"crates/actor/kernel/specs/{subdir}/sample{suffix}.qnt"
            with self.subTest(path=path):
                self.assertEqual(quint_changes.classify({path}), (True, False))

    def test_the_recorded_pass_files_and_workflows_disable_the_recorded_passes(self):
        """Code from the tested tree decides what a recorded pass skips, so its change runs every spec (#597)."""
        for path in (
            ".github/workflows/quint-verify.yml",
            ".github/workflows/quint-result-record.yml",
            "scripts/quint_result_cache.py",
            "scripts/quint_result_record.py",
        ):
            with self.subTest(path=path):
                self.assertEqual(quint_changes.classify({path}), (True, True))

    def test_the_registration_runs_with_the_registration(self):
        for path in ("quint-verify.json", "quint-verify/a.json", "scripts/mbt_registry.py"):
            with self.subTest(path=path):
                self.assertEqual(quint_changes.classify({path}), (True, True))

    def test_the_planner_runs_every_spec_on_every_shard(self):
        for path in ("scripts/quint_changes.py", "scripts/quint_empty_shards.py", "scripts/quint_pr_shards.py"):
            with self.subTest(path=path):
                self.assertEqual(quint_changes.classify({path}), (True, True))

    def test_other_files_do_not_run(self):
        self.assertEqual(
            quint_changes.classify({"crates/a/src/lib.rs", "specs/notes.md", "quint-verify.json.bak"}), (False, False)
        )


class MainMovedTests(unittest.TestCase):
    """A PR run checks out the merge of the PR head into a main that moved after the event's base.sha."""

    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        root = self.root = Path(self.directory.name)
        git(root, "init", "-q", "-b", "main")
        git(root, "config", "user.email", "test@example.invalid")
        git(root, "config", "user.name", "test")
        write(root, "specs/main.qnt", "module main {}\n")
        write(root, "src/lib.rs", "\n")
        git(root, "add", "-A")
        git(root, "commit", "-qm", "base")
        self.stale_base = git(root, "rev-parse", "HEAD")
        git(root, "checkout", "-q", "-b", "pr")

    def merge(self):
        """Move main past the PR's base with a `.qnt` and a registration, then merge the PR into it."""
        git(self.root, "checkout", "-q", "main")
        write(self.root, "specs/main.qnt", "module main { val x = 1 }\n")
        write(self.root, "quint-verify/main.json", "{}\n")
        git(self.root, "add", "-A")
        git(self.root, "commit", "-qm", "main changes a spec and a registration")
        self.main = git(self.root, "rev-parse", "HEAD")
        git(self.root, "merge", "-q", "--no-ff", "-m", "the merge a PR run checks out", "pr")

    def commit_pr(self, path, text):
        write(self.root, path, text)
        git(self.root, "add", "-A")
        git(self.root, "commit", "-qm", "the PR changes " + path)

    def outputs(self, *args):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "out.txt"
            with open(Path(directory) / "stdout.txt", "w") as stdout:
                saved, sys.stdout = sys.stdout, stdout
                try:
                    quint_changes.main(["--root", str(self.root), *args, "--github-output", str(output)])
                finally:
                    sys.stdout = saved
            return dict(line.split("=", 1) for line in output.read_text(encoding="utf-8").splitlines())

    def test_a_pr_that_changes_no_spec_does_not_run(self):
        self.commit_pr("src/lib.rs", "// changed\n")
        self.merge()
        self.assertEqual(
            self.outputs("--event", "pull_request"),
            {"base": self.main, "should_run": "false", "registry_changed": "false"},
        )

    def test_a_pr_that_changes_a_spec_runs(self):
        self.commit_pr("specs/pr.qnt", "module pr {}\n")
        self.merge()
        self.assertEqual(
            self.outputs("--event", "pull_request"),
            {"base": self.main, "should_run": "true", "registry_changed": "false"},
        )

    def test_a_pr_that_changes_only_the_planner_runs_every_spec(self):
        self.commit_pr("scripts/quint_pr_shards.py", "# changed\n")
        self.merge()
        self.assertEqual(
            self.outputs("--event", "pull_request"),
            {"base": self.main, "should_run": "true", "registry_changed": "true"},
        )

    def test_a_pr_that_changes_only_the_planner_runs_every_spec(self):
        self.commit_pr("scripts/quint_pr_shards.py", "# changed\n")
        self.merge()
        self.assertEqual(self.outputs("--event", "pull_request"),
                         {"base": self.main, "should_run": "true", "registry_changed": "true"})

    def test_the_diff_against_the_stale_base_counts_what_only_main_changed(self):
        # 負の対照：#1604 の前の数え方（event の base.sha と merge の HEAD を比べる）。
        self.commit_pr("src/lib.rs", "// changed\n")
        self.merge()
        self.assertEqual(quint_changes.classify(quint_changes.changed_files(self.root, self.stale_base)), (True, True))

    def test_a_merge_group_compares_with_its_base(self):
        self.commit_pr("src/lib.rs", "// changed\n")
        self.merge()
        self.assertEqual(
            self.outputs("--event", "merge_group", "--merge-group-base", self.main),
            {"base": self.main, "should_run": "false", "registry_changed": "false"},
        )
        self.assertEqual(
            self.outputs("--event", "merge_group", "--merge-group-base", self.stale_base)["should_run"], "true"
        )

    def test_a_pull_request_head_that_is_no_merge_fails(self):
        self.commit_pr("src/lib.rs", "// changed\n")
        with self.assertRaises(subprocess.CalledProcessError):
            self.outputs("--event", "pull_request")

    def test_a_merge_group_without_a_base_fails(self):
        with self.assertRaises(SystemExit):
            self.outputs("--event", "merge_group")


class WorkflowTests(unittest.TestCase):
    def test_the_empty_shard_plan_stops_at_every_registry_change(self):
        """registry_changed runs every spec, so the base planner must not mark a shard empty (#597)."""
        workflow = (ROOT / ".github/workflows/quint-verify.yml").read_text(encoding="utf-8")
        step = workflow[workflow.index("      - name: Check whether the base can plan empty shards") :]
        guard = step[step.index("git diff --quiet") :]
        guard = guard[: guard.index("; then")].split()
        for pattern in quint_changes.REGISTRY:
            with self.subTest(pattern=pattern):
                self.assertIn(pattern.removesuffix("/*"), guard)

    def test_the_workflow_takes_the_base_from_this_script(self):
        workflow = (ROOT / ".github/workflows/quint-verify.yml").read_text(encoding="utf-8")
        code = "\n".join(line for line in workflow.splitlines() if not line.lstrip().startswith("#"))
        self.assertNotIn("pull_request.base.sha", code)
        self.assertIn("python3 scripts/quint_changes.py --event", workflow)
        self.assertIn(
            "base-ref: ${{ needs.changes.outputs.pr_run == '' && needs.changes.outputs.registry_changed != 'true'"
            " && needs.changes.outputs.base || '' }}",
            workflow,
        )


if __name__ == "__main__":
    unittest.main()
