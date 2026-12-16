#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Check when a recorded Quint pass skips a spec and when a pass is recorded (#597)."""

import json
import re
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

import mbt_registry
import quint_pr_shards
import quint_result_cache as cache
import quint_result_record as record
import yaml

ROOT = Path(__file__).resolve().parent.parent
IMPORT = re.compile(r'from "([^"]+)"')
REPO = "fraktor-io/fraktor-rs"
WORKFLOW_TEXT = (
    'env:\n  QUINT_VERSION: "0.35.0"\n  APALACHE_VERSION: "0.62.4"\n'
    "jobs:\n  a:\n    steps:\n      - uses: j5ik2o/ci/actions/quint-verify@abc123\n"
)
VERSIONS = cache.workflow_versions(WORKFLOW_TEXT)


def parse(text):
    return SimpleNamespace(targets=tuple(IMPORT.findall(text)), uncertain="UNCERTAIN" in text)


def keys(files, entries=None, mode="pr", versions=VERSIONS):
    entries = entries or [{"spec": spec} for spec in ("a.qnt", "b.qnt", "c.qnt") if spec in files]
    return {e["spec"]: cache.spec_key(e, mode, versions, files.get, parse) for e in entries}


# b.qnt imports lib.qnt through mid.qnt; c.qnt imports nothing.
FILES = {
    "a.qnt": 'module a { import lib.* from "./lib" }',
    "b.qnt": 'module b { import mid.* from "mid.qnt" }',
    "mid.qnt": 'module mid { import lib.* from "./lib" }',
    "lib.qnt": "module lib { val x = 1 }",
    "c.qnt": "module c { val y = 2 }",
}


class KeyTests(unittest.TestCase):
    def test_unchanged_inputs_give_the_same_key(self):
        self.assertEqual(keys(FILES), keys(dict(FILES)))

    def test_a_changed_spec_changes_only_its_key(self):
        before, after = keys(FILES), keys({**FILES, "c.qnt": "module c { val y = 3 }"})
        self.assertEqual({s for s in before if before[s] != after[s]}, {"c.qnt"})

    def test_a_changed_import_changes_the_keys_of_its_direct_and_transitive_importers(self):
        before, after = keys(FILES), keys({**FILES, "lib.qnt": "module lib { val x = 2 }"})
        self.assertEqual({s for s in before if before[s] != after[s]}, {"a.qnt", "b.qnt"})

    def test_a_renamed_import_changes_the_key(self):
        renamed = {**FILES, "a.qnt": 'module a { import lib.* from "./lib2" }', "lib2.qnt": FILES["lib.qnt"]}
        self.assertNotEqual(keys(FILES)["a.qnt"], keys(renamed)["a.qnt"])

    def test_a_deleted_or_uncertain_or_escaping_import_gives_no_key(self):
        deleted = {k: v for k, v in FILES.items() if k != "lib.qnt"}
        self.assertEqual(keys(deleted), {"a.qnt": None, "b.qnt": None, "c.qnt": keys(FILES)["c.qnt"]})
        self.assertIsNone(keys({**FILES, "c.qnt": "module c { UNCERTAIN }"})["c.qnt"])
        escaping = {**FILES, "c.qnt": 'module c { import x.* from "../x" }', "../x.qnt": "module x {}"}
        self.assertIsNone(keys(escaping)["c.qnt"])

    def test_a_version_bump_or_another_budget_or_mode_changes_the_key(self):
        base = keys(FILES)["c.qnt"]
        bumped = cache.workflow_versions(WORKFLOW_TEXT.replace("0.62.4", "0.62.5"))
        self.assertNotEqual(base, keys(FILES, versions=bumped)["c.qnt"])
        self.assertNotEqual(base, keys(FILES, versions={**VERSIONS, "action": "def456"})["c.qnt"])
        self.assertNotEqual(base, keys(FILES, entries=[{"spec": "c.qnt", "max_steps": 3}])["c.qnt"])
        self.assertNotEqual(base, keys(FILES, mode="full")["c.qnt"])

    def test_the_workflow_pins_one_action_commit_and_both_versions(self):
        versions = cache.workflow_versions((ROOT / cache.WORKFLOW).read_text(encoding="utf-8"))
        self.assertRegex(versions["action"], r"^[0-9a-f]{40}$")
        with self.assertRaises(ValueError):
            cache.workflow_versions(WORKFLOW_TEXT + "      - uses: j5ik2o/ci/actions/quint-verify@other\n")


def caches(*entries):
    return {"actions_caches": [{"key": key, "ref": ref} for key, ref in entries]}


class SymlinkTests(unittest.TestCase):
    """The action reads a symlinked spec's imports beside its target, so such a spec gets no key."""

    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.root = Path(work.name)
        for path, text in {"specs/lib.qnt": "module lib {}", "other/lib.qnt": "module lib { val x = 9 }"}.items():
            (self.root / path).parent.mkdir(parents=True, exist_ok=True)
            (self.root / path).write_text(text, encoding="utf-8")
        (self.root / "other/a.qnt").write_text('module a { import lib.* from "./lib" }', encoding="utf-8")

    def key(self, spec="specs/a.qnt"):
        return cache.spec_key({"spec": spec}, "pr", VERSIONS, cache.regular_files(self.root), parse)

    def test_a_regular_spec_has_a_key(self):
        (self.root / "specs/a.qnt").write_text('module a { import lib.* from "./lib" }', encoding="utf-8")
        self.assertIsNotNone(self.key())

    def test_a_symlinked_import_does_not_fall_through_to_an_extensionless_sibling(self):
        """The action opens the symlinked `lib.qnt` before `lib`, so hashing `lib` would miss its target."""
        (self.root / "specs/a.qnt").write_text('module a { import lib.* from "./lib" }', encoding="utf-8")
        (self.root / "specs/lib").write_text("module lib {}", encoding="utf-8")
        (self.root / "specs/lib.qnt").unlink()
        (self.root / "specs/lib.qnt").symlink_to("../other/lib.qnt")
        self.assertIsNone(self.key())

    def test_a_symlinked_spec_import_or_directory_has_no_key(self):
        (self.root / "specs/a.qnt").symlink_to("../other/a.qnt")
        self.assertIsNone(self.key())
        (self.root / "specs/a.qnt").unlink()
        (self.root / "specs/a.qnt").write_text('module a { import lib.* from "./lib" }', encoding="utf-8")
        (self.root / "specs/lib.qnt").unlink()
        (self.root / "specs/lib.qnt").symlink_to("../other/lib.qnt")
        self.assertIsNone(self.key())
        (self.root / "linked").symlink_to("other")
        self.assertIsNone(self.key("linked/a.qnt"))


class LookupTests(unittest.TestCase):
    def test_lists_only_records_in_the_main_scope(self):
        urls = []

        def get(url):
            urls.append(url)
            return caches(
                ("quint-pass-v1-main", "refs/heads/main"),
                ("quint-pass-v1-pr", "refs/pull/1/merge"),
                ("quint-pass-v1-queue", "refs/heads/gh-readonly-queue/main/pr-1-abc"),
                ("quint-apalache-x", "refs/heads/main"),
            )

        self.assertEqual(cache.recorded_keys(REPO, get), {"quint-pass-v1-main"})
        self.assertIn("ref=refs/heads/main", urls[0])

    def test_an_unreadable_list_counts_as_no_record(self):
        def fail(url):
            raise OSError("HTTP 500")

        self.assertEqual(cache.recorded_keys(REPO, fail), set())
        self.assertEqual(cache.recorded_keys(REPO, lambda url: {"unexpected": []}), set())
        self.assertEqual(cache.recorded_keys(REPO, lambda url: {"actions_caches": [None]}), set())

    def test_a_recorded_pass_skips_and_a_missing_one_runs(self):
        key_of = {"a.qnt": "quint-pass-v1-a", "b.qnt": "quint-pass-v1-b", "c.qnt": None}
        groups = [[{"spec": "a.qnt"}, {"spec": "c.qnt"}], [{"spec": "b.qnt"}]] + [[] for _ in range(5)]
        plan = cache.plan_pr(groups, {"a.qnt", "b.qnt", "c.qnt"}, lambda e, m: key_of[e["spec"]], {"quint-pass-v1-a"})
        self.assertEqual(plan["1"], [{"spec": "c.qnt", "key": None}])
        self.assertEqual(plan["2"], [{"spec": "b.qnt", "key": "quint-pass-v1-b"}])
        self.assertEqual(plan["3"], [])

    def test_specs_the_action_would_not_select_are_not_planned(self):
        groups = [[{"spec": "a.qnt"}, {"spec": "c.qnt"}]] + [[] for _ in range(6)]
        plan = cache.plan_pr(groups, {"c.qnt"}, lambda e, m: None, set())
        self.assertEqual(plan["1"], [{"spec": "c.qnt", "key": None}])

    def test_the_shard_runs_only_the_planned_specs(self):
        group = [{"spec": "a.qnt"}, {"spec": "c.qnt"}]
        plan = json.dumps({"1": [{"spec": "c.qnt", "key": None}]})
        self.assertEqual(quint_pr_shards.planned(group, 0, plan), [{"spec": "c.qnt"}])
        self.assertEqual(quint_pr_shards.planned(group, 0, ""), group)
        with self.assertRaises(ValueError):
            quint_pr_shards.planned(group, 0, json.dumps({"1": [{"spec": "x.qnt", "key": None}]}))


SELECTOR = """
import json, re
from types import SimpleNamespace
def parse_qnt_imports(text):
    return SimpleNamespace(targets=tuple(re.findall(r'from "([^"]+)"', text)), uncertain=False)
def load_manifest(path):
    return [SimpleNamespace(**s) for s in json.loads(path.read_text())["specs"]]
def select_entries(entries, mode, root, manifest, base_ref):
    return SimpleNamespace(entries=tuple(entries), reason="all")
"""


class LookupCommandTests(unittest.TestCase):
    """Change detection's lookup, from the registry to the GitHub outputs."""

    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.root = Path(work.name)
        files = {
            cache.WORKFLOW: WORKFLOW_TEXT,
            cache.SELECTOR: SELECTOR,
            "specs/a.qnt": "module a {}",
            "specs/b.qnt": "module b {}",
        }
        self.entries = [{"spec": f"specs/{n}.qnt", "invariant": "inv", "max_steps": 2} for n in "ab"]
        for entry in self.entries:
            files[f"quint-verify/{Path(entry['spec']).stem}.json"] = json.dumps(entry)
        for path, text in files.items():
            (self.root / path).parent.mkdir(parents=True, exist_ok=True)
            (self.root / path).write_text(text, encoding="utf-8")
        (self.root / "full.json").write_text(json.dumps({"specs": self.entries}), encoding="utf-8")
        tree = mbt_registry.WorkTree(self.root)
        pr_entry = mbt_registry.with_cutoff([self.entries[0]], cache.CUTOFF_SEC)[0]
        self.recorded = [
            cache.spec_key(pr_entry, "pr", VERSIONS, tree.read, parse),
            cache.spec_key(self.entries[1], "full", VERSIONS, tree.read, parse),
        ]
        original = cache.api_get
        self.addCleanup(lambda: setattr(cache, "api_get", original))
        cache.api_get = lambda url: caches(*[(key, "refs/heads/main") for key in self.recorded])

    def outputs(self):
        out = self.root / "out"
        argv = [
            "--root",
            str(self.root),
            "lookup",
            "--repository",
            REPO,
            "--pr",
            "--full-manifest",
            str(self.root / "full.json"),
        ]
        self.assertEqual(cache.main([*argv, "--github-output", str(out)]), 0)
        lines = out.read_text(encoding="utf-8").splitlines() if out.exists() else []
        return dict(line.split("=", 1) for line in lines)

    def test_recorded_passes_leave_their_specs_out_of_each_job(self):
        outputs = self.outputs()
        runs = {spec["spec"] for shard in json.loads(outputs["pr_run"]).values() for spec in shard}
        self.assertEqual(runs, {"specs/b.qnt"})
        self.assertEqual(len(json.loads(outputs["pr_shards"])), 1)
        self.assertEqual([s["spec"] for s in json.loads(outputs["full_run"])], ["specs/a.qnt"])
        self.assertEqual(json.loads(outputs["full_manifest"]), {"specs": [self.entries[0]]})
        self.assertEqual(outputs["full_count"], "1")

    def test_a_changed_spec_runs_again(self):
        (self.root / "specs/a.qnt").write_text("module a { val x = 1 }", encoding="utf-8")
        runs = {spec["spec"] for shard in json.loads(self.outputs()["pr_run"]).values() for spec in shard}
        self.assertEqual(runs, {"specs/a.qnt", "specs/b.qnt"})

    def test_without_the_selector_nothing_is_skipped(self):
        (self.root / cache.SELECTOR).unlink()
        self.assertEqual(self.outputs(), {})


def git(root, *args):
    return subprocess.run(["git", "-C", str(root), *args], check=True, capture_output=True, text=True).stdout.strip()


class RecordTests(unittest.TestCase):
    """A repository whose main has a.qnt, and a pull request that changes it."""

    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.root = Path(work.name)
        git(self.root, "init", "-q", "-b", "main")
        git(self.root, "config", "user.email", "ci@example.com")
        git(self.root, "config", "user.name", "ci")
        self.entry = {"spec": "specs/a.qnt", "invariant": "inv", "max_steps": 2, "timeout_sec": 60}
        self.write(cache.WORKFLOW, WORKFLOW_TEXT)
        self.write("quint-verify/a.json", json.dumps(self.entry))
        self.write("specs/lib.qnt", "module lib { val x = 1 }")
        self.write("specs/a.qnt", 'module a { import lib.* from "./lib" }')
        self.main = self.commit("main")
        git(self.root, "checkout", "-q", "-b", "pr")
        self.write("specs/lib.qnt", "module lib { val x = 2 }")
        self.head = self.commit("pr")
        self.artifacts = self.root.parent / f"{self.root.name}-artifacts"
        self.addCleanup(lambda: shutil.rmtree(self.artifacts, ignore_errors=True))

    def write(self, path, text):
        file = self.root / path
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_text(text, encoding="utf-8")

    def commit(self, message):
        git(self.root, "add", "-A")
        git(self.root, "commit", "-q", "-m", message)
        return git(self.root, "rev-parse", "HEAD")

    def merge(self, onto="main"):
        """The commit a pull_request run tests: the pull request head merged into `onto`."""
        git(self.root, "checkout", "-q", "--detach", onto)
        git(self.root, "merge", "-q", "--no-ff", "-m", "merge", self.head)
        tested = git(self.root, "rev-parse", "HEAD")
        git(self.root, "checkout", "-q", "main")
        return tested

    def evidence(self, tested, job="quint-pass-pr-1", entry=None, key=None, mode="pr"):
        entry = entry or mbt_registry.with_cutoff([self.entry], cache.CUTOFF_SEC)[0]
        tree = mbt_registry.GitTree(self.root, tested)
        key = key or cache.spec_key(entry, mode, VERSIONS, tree.read, parse)
        folder = self.artifacts / job
        folder.mkdir(parents=True, exist_ok=True)
        proof = {"mode": mode, "tested": tested, "specs": [{"entry": entry, "key": key}]}
        (folder / "evidence.json").write_text(json.dumps(proof), encoding="utf-8")
        return key

    def run_record(self, conclusion="success", jobs=None, **run):
        run = {
            "id": 7,
            "event": "pull_request",
            "path": cache.WORKFLOW,
            "head_sha": self.head,
            "head_branch": "feature",
            "repository": {"full_name": REPO},
            "head_repository": {"full_name": REPO},
            **run,
        }
        listed = {"jobs": [{"name": name, "conclusion": conclusion} for name in jobs or [cache.pr_job(1)]]}
        return record.record_keys(self.root, run, REPO, self.artifacts, parse, lambda url: listed)

    def test_records_a_pass_the_tested_commit_reproduces(self):
        key = self.evidence(self.merge())
        self.assertEqual(self.run_record(), [key])

    def test_never_records_a_failed_cancelled_or_unknown_job(self):
        self.evidence(self.merge())
        self.assertEqual(self.run_record(conclusion="failure"), [])
        self.assertEqual(self.run_record(conclusion="cancelled"), [])
        self.evidence(self.merge(), job="quint-pass-pr-9")
        self.assertEqual(self.run_record(conclusion="failure"), [])

    def test_does_not_trust_the_key_or_entry_in_the_evidence(self):
        self.evidence(self.merge(), key="quint-pass-v1-forged")
        self.assertEqual(self.run_record(), [])
        budget = {**mbt_registry.with_cutoff([self.entry], cache.CUTOFF_SEC)[0], "max_steps": 1}
        self.evidence(self.merge(), entry=budget)
        self.assertEqual(self.run_record(), [])

    def test_never_records_a_fork_a_merge_group_or_another_workflow(self):
        self.evidence(self.merge())
        self.assertEqual(self.run_record(head_repository={"full_name": "someone/fraktor-rs"}), [])
        self.assertEqual(self.run_record(head_repository=None), [])
        queue = {"event": "merge_group", "head_branch": "gh-readonly-queue/main/pr-1-abc", "head_repository": None}
        self.assertEqual(self.run_record(**queue), [])
        self.assertEqual(self.run_record(**{**queue, "head_repository": {"full_name": REPO}}), [])
        self.assertEqual(self.run_record(path=".github/workflows/fake.yml"), [])

    def test_never_records_a_head_that_changes_executed_files(self):
        clean = self.head
        for path in ("scripts/mbt_registry.py", ".github/actions/x/action.yml", ".npmrc", "crates/x/package.json"):
            with self.subTest(path=path):
                git(self.root, "checkout", "-q", "-B", "pr", clean)
                self.write(path, "changed")
                self.head = self.commit(path)
                git(self.root, "checkout", "-q", "main")
                self.evidence(self.merge())
                self.assertEqual(self.run_record(), [])

    def test_never_records_a_tested_commit_that_changes_executed_files(self):
        tested = self.merge()
        git(self.root, "checkout", "-q", "--detach", tested)
        self.write("scripts/mbt_registry.py", "changed")
        git(self.root, "add", "-A")
        tree = git(self.root, "write-tree")
        git(self.root, "reset", "-q", "--hard", tested)
        git(self.root, "checkout", "-q", "main")
        crafted = git(self.root, "commit-tree", tree, "-p", self.main, "-p", self.head, "-m", "crafted")
        self.evidence(crafted)
        self.assertEqual(self.run_record(), [])

    def test_never_records_a_commit_that_is_not_the_head_merged_into_main(self):
        self.evidence(self.head)
        self.assertEqual(self.run_record(), [])
        self.evidence(self.merge())
        self.assertEqual(self.run_record(head_sha=self.main), [])
        git(self.root, "branch", "side", self.main)
        git(self.root, "checkout", "-q", "side")
        self.write("specs/side.qnt", "module side {}")
        self.commit("side")
        git(self.root, "checkout", "-q", "main")
        self.evidence(self.merge(onto="side"))
        self.assertEqual(self.run_record(), [])

    def test_never_records_a_crafted_tested_commit_from_a_head_that_runs_its_own_code(self):
        """A head that rewrites the workflow can name any commit with the right parents as tested."""
        git(self.root, "checkout", "-q", "pr")
        self.write("scripts/forge.py", "print('forge')")
        self.head = self.commit("the head runs its own code")
        git(self.root, "checkout", "-q", "main")
        self.write("specs/lib.qnt", "module lib { val x = 3 }")
        git(self.root, "add", "-A")
        tree = git(self.root, "write-tree")
        git(self.root, "reset", "-q", "--hard", "main")
        crafted = git(self.root, "commit-tree", tree, "-p", self.main, "-p", self.head, "-m", "crafted")
        self.evidence(crafted)
        self.assertEqual(self.run_record(), [])

    def test_an_unreadable_artifact_skips_only_itself(self):
        key = self.evidence(self.merge())
        (self.artifacts / "quint-pass-full").mkdir()
        (self.artifacts / "quint-pass-full" / "evidence.json").write_text("{not json", encoding="utf-8")
        self.evidence("not-a-sha", job="quint-pass-pr-2", key="quint-pass-v1-x")
        jobs = [cache.pr_job(1), cache.pr_job(2), cache.FULL_JOB]
        self.assertEqual(self.run_record(jobs=jobs), [key])
        self.assertEqual(self.run_record(head_sha="0" * 40), [])

    def test_keys_past_the_matrix_limit_are_counted_in_the_summary(self):
        summary = self.root / "summary.md"
        keys = [f"quint-pass-v1-{i:03}" for i in range(record.MAX_RECORDS + 4)]
        self.assertEqual(record.capped(keys, summary), keys[: record.MAX_RECORDS])
        self.assertIn(f"4 of {record.MAX_RECORDS + 4} Quint pass records were left unrecorded", summary.read_text())
        self.assertEqual(record.capped(keys[:3], self.root / "none.md"), keys[:3])
        self.assertFalse((self.root / "none.md").exists())

    def test_never_records_a_symlinked_spec(self):
        git(self.root, "checkout", "-q", "pr")
        (self.root / "specs/real.qnt").write_text((self.root / "specs/a.qnt").read_text(), encoding="utf-8")
        (self.root / "specs/a.qnt").unlink()
        (self.root / "specs/a.qnt").symlink_to("real.qnt")
        self.head = self.commit("symlink the spec")
        git(self.root, "checkout", "-q", "main")
        tested = self.merge()
        self.evidence(tested, key="quint-pass-v1-" + "0" * 64)
        self.assertEqual(self.run_record(), [])
        tree = mbt_registry.GitTree(self.root, tested)
        with self.assertRaises(cache.Symlinked):
            record.regular_blobs(tree)("specs/a.qnt")
        self.assertIsNotNone(record.regular_blobs(tree)("specs/real.qnt"))

    def test_classifies_executed_paths(self):
        self.assertTrue(record.runs_code("scripts/x.py"))
        self.assertTrue(record.runs_code("crates/a/.npmrc"))
        self.assertFalse(record.runs_code("crates/a/specs/x.qnt"))
        self.assertFalse(record.runs_code("quint-verify/x.json"))


class EvidenceTests(unittest.TestCase):
    def test_names_the_verified_specs_with_keys_and_the_tested_commit(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            git(root, "init", "-q")
            git(
                root,
                "-c",
                "user.email=ci@example.com",
                "-c",
                "user.name=ci",
                "commit",
                "-q",
                "--allow-empty",
                "-m",
                "x",
            )
            manifest = root / "m.json"
            manifest.write_text(json.dumps({"specs": [{"spec": "a.qnt"}, {"spec": "b.qnt"}]}), encoding="utf-8")
            plan = json.dumps([{"spec": "a.qnt", "key": "quint-pass-v1-a"}, {"spec": "b.qnt", "key": None}])
            out = root / "out/evidence.json"
            args = ["--root", work, "evidence", "--mode", "pr", "--manifest", str(manifest), "--plan", plan]
            self.assertEqual(cache.main([*args, "--output", str(out)]), 0)
            proof = json.loads(out.read_text(encoding="utf-8"))
            self.assertEqual(proof["tested"], git(root, "rev-parse", "HEAD"))
            self.assertEqual(proof["specs"], [{"entry": {"spec": "a.qnt"}, "key": "quint-pass-v1-a"}])
            sharded = json.dumps({"2": json.loads(plan)})
            self.assertEqual(cache.main([*args[:-1], sharded, "--shard", "2", "--output", str(out)]), 0)
            self.assertEqual(json.loads(out.read_text(encoding="utf-8"))["specs"], proof["specs"])
            with self.assertRaises(SystemExit):
                cache.main([*args[:-1], json.dumps([{"spec": "a.qnt", "key": None}]), "--output", str(out)])


class WorkflowTests(unittest.TestCase):
    def setUp(self):
        self.verify = yaml.safe_load((ROOT / cache.WORKFLOW).read_text(encoding="utf-8"))
        self.record = yaml.safe_load((ROOT / ".github/workflows/quint-result-record.yml").read_text(encoding="utf-8"))

    def steps(self, job):
        return {
            step.get("id") or step.get("name") or step.get("uses"): step for step in self.verify["jobs"][job]["steps"]
        }

    def test_job_names_match_the_evidence_artifacts(self):
        self.assertEqual(
            self.verify["jobs"]["quint-verify-pr"]["name"], "Quint Verify (PR, shard ${{ matrix.shard }}/7)"
        )
        self.assertEqual(cache.pr_job(3), "Quint Verify (PR, shard 3/7)")
        self.assertEqual(self.verify["jobs"]["quint-verify-full-changed"]["name"], cache.FULL_JOB)

    def test_fork_pull_requests_neither_read_nor_write(self):
        same_repo = "github.event.pull_request.head.repo.full_name == github.repository"
        self.assertIn(same_repo, self.steps("changes")["cache"]["if"])
        for job in ("quint-verify-pr", "quint-verify-full-changed"):
            upload = [s for s in self.verify["jobs"][job]["steps"] if "upload-artifact" in s.get("uses", "")]
            self.assertEqual(len(upload), 1)
            self.assertIn(same_repo, upload[0]["if"])
            self.assertIn("github.event_name == 'pull_request'", upload[0]["if"])

    def test_the_recorder_parses_imports_with_the_action_the_runs_use(self):
        versions = cache.workflow_versions((ROOT / cache.WORKFLOW).read_text(encoding="utf-8"))
        selector = [
            s for s in self.record["jobs"]["check"]["steps"] if s.get("with", {}).get("repository") == "j5ik2o/ci"
        ]
        self.assertEqual([s["with"]["ref"] for s in selector], [versions["action"]])

    def test_a_registry_change_runs_every_spec_without_the_records(self):
        self.assertIn("steps.filter.outputs.registry_changed == 'false'", self.steps("changes")["cache"]["if"])

    def test_only_the_default_branch_workflow_writes(self):
        trigger = self.record[True]
        self.assertEqual(list(trigger), ["workflow_run"])
        self.assertEqual(trigger["workflow_run"]["workflows"], ["Quint Verify"])
        self.assertEqual(self.record["permissions"], {})
        self.assertEqual(self.record["jobs"]["check"]["permissions"], {"contents": "read", "actions": "read"})
        save = self.record["jobs"]["save"]
        self.assertEqual(save["permissions"], {})
        self.assertEqual(save["strategy"]["matrix"]["key"], "${{ fromJSON(needs.check.outputs.keys) }}")
        self.assertEqual(save["cache-mode"], "write-only")
        self.assertEqual(self.record["jobs"]["check"]["cache-mode"], "none")
        uses = [step["uses"] for step in save["steps"] if "uses" in step]
        self.assertEqual(len(uses), 1)
        self.assertRegex(uses[0], r"^actions/cache/save@[0-9a-f]{40}$")
        text = (ROOT / ".github/workflows/quint-result-record.yml").read_text(encoding="utf-8")
        self.assertNotIn("npm", text)
        for workflow in (self.verify, self.record):
            self.assertNotIn("pull_request_target", workflow[True])


if __name__ == "__main__":
    unittest.main()
