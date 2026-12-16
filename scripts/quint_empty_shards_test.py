#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0

import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import textwrap
import unittest
from pathlib import Path

from quint_empty_shards import SHARDS, empty_shards

ROOT = Path(__file__).resolve().parent.parent


class SelectorCheckoutTests(unittest.TestCase):
    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.root = Path(work.name)
        scripts = self.root / "scripts"
        scripts.mkdir()
        for name in ("quint_empty_shards.py", "mbt_registry.py"):
            shutil.copyfile(ROOT / "scripts" / name, scripts / name)
        self.shadow = scripts / "run_verify.py"
        self.shadow.write_text("raise AssertionError('loaded selector from scripts')\n", encoding="utf-8")
        self.selector = self.root / ".quint-verify-ci/actions/quint-verify/run_verify.py"
        self.selector.parent.mkdir(parents=True)
        registry = self.root / "quint-verify"
        registry.mkdir()
        specs = [{"spec": "a.qnt", "timeout_sec": 80}, {"spec": "b.qnt", "timeout_sec": 60}]
        for spec in specs:
            (registry / Path(spec["spec"]).with_suffix(".json")).write_text(json.dumps(spec), encoding="utf-8")
        (self.root / "manifest.json").write_text(json.dumps({"specs": specs}), encoding="utf-8")

    def run_selector(self):
        result = subprocess.run(
            [sys.executable, "scripts/quint_empty_shards.py", "--manifest", "manifest.json", "--base", "HEAD^"],
            cwd=self.root,
            capture_output=True,
            text=True,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        return result.stdout.strip()

    def test_uses_checked_out_file_despite_same_name_in_scripts(self):
        self.selector.write_text(
            "import json\n"
            "from types import SimpleNamespace\n"
            "def load_manifest(path):\n"
            "    return [SimpleNamespace(**s) for s in json.loads(path.read_text())['specs']]\n"
            "def select_entries(entries, *args):\n"
            "    return SimpleNamespace(entries=entries[:1], reason='first spec')\n",
            encoding="utf-8",
        )
        self.assertEqual(self.run_selector(), "empty_shards=[2, 3, 4, 5, 6, 7]")

    def test_missing_selector_keeps_all_actions(self):
        self.assertEqual(self.run_selector(), "empty_shards=[]")

    def test_selector_symlink_keeps_all_actions(self):
        self.selector.symlink_to(self.shadow)
        self.assertEqual(self.run_selector(), "empty_shards=[]")


class WorkflowTests(unittest.TestCase):
    workflow = (ROOT / ".github/workflows/quint-verify.yml").read_text(encoding="utf-8")
    changes = workflow.split("  changes:", 1)[1].split("  quint-verify-pr:", 1)[0]

    def test_pr_cannot_replace_the_final_decision(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            scripts = root / "scripts"
            scripts.mkdir()
            for name in ("quint_empty_shards.py", "mbt_registry.py"):
                shutil.copyfile(ROOT / "scripts" / name, scripts / name)
            registry = root / "quint-verify"
            registry.mkdir()
            (registry / "a.json").write_text('{"spec":"a.qnt","timeout_sec":60}', encoding="utf-8")
            subprocess.run(["git", "init", "-q"], cwd=root, check=True)
            subprocess.run(["git", "add", "."], cwd=root, check=True)
            subprocess.run(
                ["git", "-c", "user.name=Test", "-c", "user.email=test@example.org", "commit", "-qm", "base"],
                cwd=root,
                check=True,
            )
            (scripts / "quint_empty_shards.py").write_text('print("empty_shards=[1, 2, 3, 4]")\n', encoding="utf-8")
            selector = root / ".quint-verify-ci/actions/quint-verify/run_verify.py"
            selector.parent.mkdir(parents=True)
            selector.write_text(
                "from types import SimpleNamespace\n"
                "def load_manifest(path): return [SimpleNamespace(spec='a.qnt')]\n"
                "def select_entries(entries, *args): return SimpleNamespace(entries=entries, reason='all')\n",
                encoding="utf-8",
            )
            step = self.changes.split("id: empty\n", 1)[1].split("      - ", 1)[0]
            body = textwrap.dedent(step.split("run: |\n", 1)[1])
            output = root / "output"
            env = dict(os.environ, GITHUB_OUTPUT=str(output), RUNNER_TEMP=work, BASE="HEAD")
            subprocess.run(["bash", "-e", "-c", body], cwd=root, env=env, check=True)
            self.assertEqual(output.read_text().strip(), "empty_shards=[]")

    def plan_base(self, head_shards):
        """Runs the plan step on a base whose empty-shard script counts six shards."""
        step = self.changes.split("id: plan\n", 1)[1].split("      - ", 1)[0]
        body = textwrap.dedent(step.split("run: |\n", 1)[1])
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            script = root / "scripts/quint_empty_shards.py"
            script.parent.mkdir()
            script.write_text("SHARDS = 6\n", encoding="utf-8")
            (root / "a.qnt").write_text("module a {}\n", encoding="utf-8")
            git = ["git", "-c", "user.name=Test", "-c", "user.email=test@example.org"]
            subprocess.run(["git", "init", "-q"], cwd=root, check=True)
            subprocess.run([*git, "add", "."], cwd=root, check=True)
            subprocess.run([*git, "commit", "-qm", "base"], cwd=root, check=True)
            base = subprocess.run(["git", "rev-parse", "HEAD"], cwd=root, capture_output=True, text=True).stdout.strip()
            script.write_text(f"SHARDS = {head_shards}\n", encoding="utf-8")
            (root / "a.qnt").write_text("module a { val x = 1 }\n", encoding="utf-8")
            subprocess.run([*git, "commit", "-qam", "head"], cwd=root, check=True)
            output = root / "output"
            env = dict(os.environ, GITHUB_OUTPUT=str(output), GITHUB_EVENT_NAME="merge_group", MERGE_GROUP_BASE=base)
            subprocess.run(["bash", "-e", "-c", body], cwd=root, env=env, check=True)
            return output.read_text().strip() if output.exists() else ""

    def test_moving_from_six_shards_runs_every_shard(self):
        # The base's script would mark shards of a six-shard split as empty.
        self.assertEqual(self.plan_base(head_shards=7), "")
        self.assertTrue(self.plan_base(head_shards=6).startswith("base="))

    def test_allocator_changes_disable_empty_shard_skips(self):
        plan = self.changes.split("id: plan\n", 1)[1].split("      - ", 1)[0]
        self.assertIn("scripts/quint_pr_shards.py", plan.split())

    def test_only_the_extra_checkout_can_fail_without_stopping_detection(self):
        steps = self.changes.split("      - ")
        checkout = next(s for s in steps if "repository: j5ik2o/ci" in s)
        self.assertIn("continue-on-error: true", checkout)
        self.assertIn("        timeout-minutes: 1", checkout.splitlines())
        self.assertIn("id: selector", checkout)
        self.assertIn("steps.selector.outcome == 'success'", next(s for s in steps if "id: empty\n" in s))
        self.assertIn("steps.empty.outputs.empty_shards || '[]'", self.changes)
        self.assertEqual(self.changes.count("continue-on-error:"), 1)
        self.assertLess(self.changes.index("id: empty\n"), self.changes.index("python3 scripts/"))


class EmptyShardTests(unittest.TestCase):
    specs = [{"spec": name + ".qnt", "timeout_sec": seconds} for name, seconds in zip("abcd", (80, 70, 60, 90))]

    def test_shard_before_cutoff_and_before_filtering(self):
        self.assertEqual(empty_shards(self.specs, {"b.qnt"}), [1, 2, 4, 5, 6, 7])
        self.assertEqual(empty_shards(self.specs, {"d.qnt", "c.qnt"}), [2, 3, 5, 6, 7])

    def test_no_affected_spec(self):
        self.assertEqual(empty_shards(self.specs, set()), [1, 2, 3, 4, 5, 6, 7])

    def test_all_specs_fallback_keeps_even_unallocated_shards(self):
        self.assertEqual(empty_shards(self.specs[:1], {"a.qnt"}), [])

    def test_unregistered_selection_cannot_prove_a_shard_empty(self):
        with self.assertRaises(ValueError):
            empty_shards(self.specs, {"unknown.qnt"})

    def test_selector_matches_the_verification_action_and_shard_count(self):
        workflow = (ROOT / ".github/workflows/quint-verify.yml").read_text(encoding="utf-8")
        pin = re.search(r"repository: j5ik2o/ci\s+ref: ([a-f0-9]{40})\s", workflow)
        self.assertIsNotNone(pin)
        pr = workflow.split("  quint-verify-pr:", 1)[1].split("  quint-verify-full-changed:", 1)[0]
        self.assertIn(f"uses: j5ik2o/ci/actions/quint-verify@{pin[1]}", pr)
        self.assertIn("shard: ${{ fromJSON(needs.changes.outputs.pr_shards) }}", pr)
        self.assertIn(f"pr_shards: ${{{{ steps.cache.outputs.pr_shards || '{list(range(1, SHARDS + 1))}' }}}}", workflow)
        self.assertIn(f"--shards {SHARDS} ", pr)


if __name__ == "__main__":
    unittest.main()
