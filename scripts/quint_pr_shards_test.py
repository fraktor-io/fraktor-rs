# SPDX-License-Identifier: Apache-2.0
"""Check that the plan is common to every Quint PR shard."""

import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from copy import deepcopy
from pathlib import Path

import mbt_registry
import quint_pr_shards as shards
from quint_empty_shards import SHARDS, empty_shards

ROOT = Path(__file__).resolve().parent.parent
# The four specs a hand-written table moved out of the second of four shards (#2621).
FORMER_MOVES = (
    "crates/actor/kernel/specs/impl/death_watch_impl.qnt",
    "crates/actor/kernel/specs/interface/bounded_blocking_queue_contract.qnt",
    "crates/stream/kernel/specs/hub.qnt",
    "crates/remote/kernel/specs/interface/remote_compression_contract.qnt",
)


class ShardPlanTest(unittest.TestCase):
    def test_explicit_all_only(self):
        self.assertTrue(shards.checks_all({".github/workflows/quint-verify.yml"}))
        self.assertTrue(shards.checks_all({"quint-verify/new.json"}))
        self.assertTrue(shards.checks_all({"scripts/mbt_registry.py"}))
        self.assertTrue(shards.checks_all({"scripts/quint_pr_shards.py"}))
        self.assertFalse(shards.checks_all({"crates/x/specs/a.qnt"}))
        self.assertFalse(shards.checks_all(set()))
        self.assertFalse(shards.checks_all(None))

    def setUp(self):
        self.specs = [{"spec": f"crates/x/specs/a{i}.qnt", "timeout_sec": 30 + 7 * i % 50} for i in range(40)]
        self.original = [
            mbt_registry.with_cutoff(mbt_registry.shard_quint_specs(self.specs, i, SHARDS), 120) for i in range(SHARDS)
        ]

    def test_seven_shards(self):
        self.assertEqual(SHARDS, 7)
        self.assertEqual(len(shards.partition(self.specs, False)), 7)

    def test_the_split_is_the_registered_weight_split_whether_or_not_every_spec_runs(self):
        for all_specs in (False, True):
            self.assertEqual(shards.partition(self.specs, all_specs), self.original)

    def test_no_spec_moves_by_name(self):
        # The former table moved these four when all of them sat in the second shard.
        fixture = [{"spec": f"a{i}.qnt", "timeout_sec": 121 - i} for i in range(4 * SHARDS)]
        second = [row["spec"] for row in mbt_registry.shard_quint_specs(fixture, 1, SHARDS)]
        for row in fixture:
            if row["spec"] in second[:4]:
                row["spec"] = FORMER_MOVES[second.index(row["spec"])]
        lpt = [mbt_registry.with_cutoff(mbt_registry.shard_quint_specs(fixture, i, SHARDS), 120) for i in range(SHARDS)]
        self.assertEqual(set(FORMER_MOVES), {row["spec"] for row in lpt[1]})
        self.assertEqual(shards.partition(fixture, True), lpt)
        self.assertFalse(hasattr(shards, "MOVES"))

    def test_plan_cannot_silently_change(self):
        for all_specs in (False, True):
            plan = shards.fingerprint(self.original, all_specs)
            shards.validate(self.original, all_specs, plan)
            with self.assertRaises(ValueError):
                shards.validate(self.original, not all_specs, plan)
            for mutation in ("missing", "duplicate", "depth", "invariant", "timeout_sec", "fewer shards"):
                edited = deepcopy(self.original)
                if mutation == "missing":
                    edited[0].pop()
                elif mutation == "duplicate":
                    edited[2].append(edited[1][0])
                elif mutation == "fewer shards":
                    edited = edited[:4]
                else:
                    edited[1][0]["max_steps" if mutation == "depth" else mutation] = 2
                with self.subTest(mutation=mutation), self.assertRaises(ValueError):
                    shards.validate(edited, all_specs, plan)

    def test_a_selected_spec_leaves_every_other_shard_empty(self):
        groups = shards.partition(self.specs, False)
        for number, group in enumerate(groups, 1):
            for row in group:
                expected = [k for k in range(1, SHARDS + 1) if k != number]
                self.assertEqual(empty_shards(self.specs, {row["spec"]}), expected)


class CommandLineTest(unittest.TestCase):
    """Runs the script as the workflow does, on the registered specs of this tree."""

    def run_script(self, *args):
        result = subprocess.run(
            [sys.executable, str(ROOT / "scripts/quint_pr_shards.py"), *args], cwd=ROOT, capture_output=True, text=True
        )
        return result

    def test_every_shard_once_and_nothing_left_out(self):
        plan = self.run_script("--base", "", "--shards", str(SHARDS), "--cutoff-sec", "120")
        self.assertEqual(plan.returncode, 0, plan.stderr)
        plan = plan.stdout.strip().removeprefix("plan=")
        registered = {row["spec"] for row in mbt_registry.load_quint(mbt_registry.WorkTree(ROOT))["specs"]}
        seen = []
        with tempfile.TemporaryDirectory() as work:
            for shard in range(SHARDS):
                out = Path(work) / f"{shard}.json"
                done = self.run_script(
                    "--base",
                    "",
                    "--plan",
                    plan,
                    "--shard",
                    str(shard),
                    "--shards",
                    str(SHARDS),
                    "--cutoff-sec",
                    "120",
                    "--output",
                    str(out),
                )
                self.assertEqual(done.returncode, 0, done.stderr)
                rows = json.loads(out.read_text())["specs"]
                self.assertTrue(rows, f"shard {shard + 1} is empty")
                seen += [row["spec"] for row in rows]
        self.assertEqual(len(seen), len(set(seen)))
        self.assertEqual(set(seen), registered)

    def test_a_shard_outside_the_matrix_or_another_count_is_refused(self):
        for shard, count in ((str(SHARDS), str(SHARDS)), ("0", "6")):
            with self.subTest(shard=shard, count=count):
                refused = self.run_script(
                    "--base",
                    "",
                    "--plan",
                    "x",
                    "--shard",
                    shard,
                    "--shards",
                    count,
                    "--cutoff-sec",
                    "120",
                    "--output",
                    "/dev/null",
                )
                self.assertEqual(refused.returncode, 2, refused.stderr)

    def test_a_job_refuses_a_plan_it_did_not_compute(self):
        plan = self.run_script("--base", "", "--shards", str(SHARDS), "--cutoff-sec", "120").stdout.strip()
        other = self.run_script("--base", "", "--shards", str(SHARDS), "--cutoff-sec", "121").stdout.strip()
        self.assertNotEqual(plan, other)
        with tempfile.TemporaryDirectory() as work:
            done = self.run_script(
                "--base",
                "",
                "--plan",
                other.removeprefix("plan="),
                "--shard",
                "0",
                "--shards",
                str(SHARDS),
                "--cutoff-sec",
                "120",
                "--output",
                f"{work}/0.json",
            )
        self.assertNotEqual(done.returncode, 0)
        self.assertIn("一致しません", done.stderr)


WORKFLOW = ROOT / ".github/workflows/quint-verify.yml"


def git(root, *args):
    return subprocess.run(
        ["git", "-c", "user.name=t", "-c", "user.email=t@example.invalid", *args],
        cwd=root,
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()


class PlanHandoffTest(unittest.TestCase):
    """The detector's and each shard job's run lines of quint-verify.yml, run as the workflow runs them."""

    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.root = Path(work.name) / "repo"
        (self.root / "scripts").mkdir(parents=True)
        for name in ("quint_pr_shards.py", "quint_empty_shards.py", "quint_changes.py", "mbt_registry.py"):
            shutil.copyfile(ROOT / "scripts" / name, self.root / "scripts" / name)
        (self.root / "quint-verify").mkdir()
        for name, seconds in zip("abcdef", (90, 80, 70, 60, 50, 40)):
            (self.root / f"{name}.qnt").write_text(f"module {name} {{}}\n", encoding="utf-8")
            (self.root / "quint-verify" / f"{name}.json").write_text(
                json.dumps(
                    {"spec": f"{name}.qnt", "main": name, "invariant": "inv", "max_steps": 2, "timeout_sec": seconds}
                ),
                encoding="utf-8",
            )
        git(self.root, "init", "-q", "-b", "main")
        git(self.root, "add", ".")
        git(self.root, "commit", "-qm", "base")
        self.base = git(self.root, "rev-parse", "HEAD")
        # A registration change checks every spec.
        (self.root / "quint-verify" / "a.json").write_text(
            json.dumps({"spec": "a.qnt", "main": "a", "invariant": "inv", "max_steps": 3, "timeout_sec": 90}),
            encoding="utf-8",
        )
        git(self.root, "commit", "-qam", "registration")
        workflow = WORKFLOW.read_text(encoding="utf-8")
        lines = [
            line.strip().removeprefix("run: ")
            for line in workflow.splitlines()
            if "run: python3 scripts/quint_pr_shards.py" in line
        ]
        self.assertEqual(len(lines), 2, lines)
        self.detect, self.shard = lines

    def run_line(self, line, **env):
        temp = Path(tempfile.mkdtemp(dir=self.root.parent))
        output = temp / "output"
        result = subprocess.run(
            ["bash", "-eo", "pipefail", "-c", line],
            cwd=self.root,
            capture_output=True,
            text=True,
            env=dict(os.environ, GITHUB_OUTPUT=str(output), RUNNER_TEMP=str(temp), **env),
        )
        return result, output, temp / "quint-verify.json"

    def plan(self, base):
        result, output, _ = self.run_line(self.detect, BASE=base)
        self.assertEqual(result.returncode, 0, result.stderr)
        return output.read_text(encoding="utf-8").strip().removeprefix("plan=")

    def test_each_shard_job_writes_its_part_of_the_published_plan(self):
        plan = self.plan(self.base)
        seen = []
        for shard in range(1, SHARDS + 1):
            result, _, manifest = self.run_line(self.shard, BASE=self.base, PLAN=plan, SHARD=str(shard))
            self.assertEqual(result.returncode, 0, result.stderr)
            seen += [row["spec"] for row in json.loads(manifest.read_text(encoding="utf-8"))["specs"]]
        self.assertEqual(sorted(seen), [f"{name}.qnt" for name in "abcdef"])

    def test_a_job_rejects_a_plan_it_did_not_compute(self):
        plan = self.plan(self.base)
        other = self.plan("HEAD")  # No change since HEAD: not every spec is checked.
        self.assertNotEqual(plan, other)
        altered = ("0" if plan[0] != "0" else "1") + plan[1:]
        for label, env in (
            ("another base", {"BASE": "HEAD", "PLAN": plan}),
            ("other plan", {"BASE": self.base, "PLAN": other}),
            ("lost plan", {"BASE": self.base, "PLAN": ""}),
            ("altered plan", {"BASE": self.base, "PLAN": altered}),
        ):
            for shard in range(1, SHARDS + 1):
                with self.subTest(label=label, shard=shard):
                    result, _, manifest = self.run_line(self.shard, SHARD=str(shard), **env)
                    self.assertNotEqual(result.returncode, 0)
                    self.assertFalse(manifest.exists())


if __name__ == "__main__":
    unittest.main()
