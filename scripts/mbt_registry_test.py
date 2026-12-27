#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
import contextlib
import io
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import bug_pr_mbt_routes  # noqa: E402
import mbt_registry  # noqa: E402
import mbt_test_selection  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
LEGACY = (mbt_registry.TARGETS_FILE, mbt_registry.REPLAYS_FILE, mbt_registry.QUINT_FILE)
GIT_ENV = {**os.environ, "GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_NOSYSTEM": "1"}


def git(root, *args, check=True):
    command = ["git", "-C", str(root), "-c", "user.name=t", "-c", "user.email=t@example.invalid", *args]
    return subprocess.run(command, capture_output=True, text=True, env=GIT_ENV, check=check)


def write(root, path, value):
    target = root / path
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def replay_row(spec, test):
    return {"spec": spec, "package": "p", "target": "t", "test": test, "job": "quint", "step": "s"}


def quint_entry(spec):
    return {"spec": spec, "main": Path(spec).stem, "invariant": "invariant", "max_steps": 5}


def target_row(spec, replay):
    return {"issue": 1, "spec": spec, "module": Path(spec).stem, "replay": replay}


def add_registration(root, name):
    spec = f"crates/c/specs/{name}.qnt"
    write(root, f"{mbt_registry.REPLAYS_DIR}/{name}-replay.json", replay_row(spec, f"{name}_test"))
    write(root, f"{mbt_registry.TARGETS_DIR}/bug-{name}.json", target_row(spec, f"{name}-replay"))
    entry = quint_entry(spec)
    entry.update(full_max_steps=entry["max_steps"], full_timeout_sec=90)
    write(root, f"{mbt_registry.QUINT_DIR}/{name}.json", entry)


class Repo:
    def __init__(self, root):
        self.root = root
        git(root, "init", "-q", "-b", "main")

    def commit(self, message):
        git(self.root, "add", "-A")
        git(self.root, "commit", "-q", "-m", message)
        return git(self.root, "rev-parse", "HEAD").stdout.strip()

    def branch(self, name, start, change):
        git(self.root, "checkout", "-q", "-b", name, start)
        change(self.root)
        return self.commit(name)

    def merge_tree(self, left, right):
        return git(self.root, "merge-tree", "--write-tree", left, right, check=False)


def legacy_documents(name):
    spec = f"crates/c/specs/{name}.qnt"
    replay = {k: v for k, v in replay_row(spec, f"{name}_test").items() if k != "spec"}
    return {
        mbt_registry.TARGETS_FILE: {
            "targets": {f"bug-{name}": target_row(spec, f"{name}-replay")},
            "retired": {"bug-0": "#0 を外した"},
        },
        mbt_registry.REPLAYS_FILE: {spec: {f"{name}-replay": replay}},
        mbt_registry.QUINT_FILE: {"specs": [quint_entry(spec)]},
    }


class JsonDocumentTests(unittest.TestCase):
    def test_a_repeated_key_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "negative_controls"):
            mbt_registry.json_document('{"negative_controls": ["a"], "negative_controls": ["b"]}', "x.json")

    def test_distinct_keys_are_read(self):
        self.assertEqual(mbt_registry.json_document('{"a": 1, "b": {"c": 2}}', "x.json"), {"a": 1, "b": {"c": 2}})

    def test_a_past_commit_with_a_repeated_key_is_still_read(self):
        """The base a report compares with may predate the check (#1397)."""
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            git(root, "init", "-q")
            (root / mbt_registry.REPLAYS_DIR).mkdir(parents=True)
            (root / mbt_registry.REPLAYS_DIR / "x.json").write_text(
                '{"role": "a", "role": "positive"}', encoding="utf-8"
            )
            git(root, "add", "-A")
            git(root, "commit", "-qm", "x")
            commit = git(root, "rev-parse", "HEAD").stdout.strip()
            entries = list(mbt_registry.entry_files(mbt_registry.GitTree(root, commit), mbt_registry.REPLAYS_DIR))
            self.assertEqual(entries, [("x", f"{mbt_registry.REPLAYS_DIR}/x.json", {"role": "positive"})])
            with self.assertRaisesRegex(ValueError, "role"):
                list(mbt_registry.entry_files(mbt_registry.WorkTree(root), mbt_registry.REPLAYS_DIR))


class PreSplitCommitTests(unittest.TestCase):
    """A commit made before the split reads as the same registries as its entry files."""

    def setUp(self):
        self.root = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.root)
        self.repo = Repo(self.root)

    def test_a_pre_split_commit_reads_like_its_entry_files(self):
        documents = legacy_documents("old")
        for path, value in documents.items():
            write(self.root, path, value)
        old = self.repo.commit("single files")
        for path in LEGACY:
            (self.root / path).unlink()
        add_registration(self.root, "old")
        write(self.root, f"{mbt_registry.QUINT_DIR}/old.json", documents[mbt_registry.QUINT_FILE]["specs"][0])
        write(self.root, f"{mbt_registry.RETIRED_DIR}/bug-0.json", "#0 を外した")
        new = self.repo.commit("one file per entry")
        self.assertEqual(
            mbt_registry.dump(mbt_registry.GitTree(self.root, old)),
            mbt_registry.dump(mbt_registry.GitTree(self.root, new)),
        )
        self.assertEqual(
            mbt_registry.dump(mbt_registry.WorkTree(self.root)), mbt_registry.dump(mbt_registry.GitTree(self.root, new))
        )
        self.assertEqual(
            bug_pr_mbt_routes.catalog_routes(mbt_registry.GitTree(self.root, old)),
            bug_pr_mbt_routes.catalog_routes(mbt_registry.GitTree(self.root, new)),
        )

    def test_a_commit_reads_its_single_files_and_entry_files_together(self):
        for path, value in legacy_documents("old").items():
            write(self.root, path, value)
        add_registration(self.root, "new")
        tree = mbt_registry.GitTree(self.root, self.repo.commit("both, as main had them after #1341"))
        dumped = mbt_registry.dump(tree)
        self.assertEqual(set(dumped["targets"]["targets"]), {"bug-old", "bug-new"})
        self.assertEqual(
            {entry["spec"] for entry in dumped["quint"]}, {"crates/c/specs/old.qnt", "crates/c/specs/new.qnt"}
        )

    def test_an_id_in_both_the_single_file_and_a_file_of_a_commit_is_rejected(self):
        spec = "crates/c/specs/s.qnt"
        write(self.root, mbt_registry.REPLAYS_FILE, {spec: {"r": replay_row(spec, "t")}})
        write(self.root, f"{mbt_registry.REPLAYS_DIR}/r.json", replay_row(spec, "t"))
        write(self.root, mbt_registry.TARGETS_FILE, {"targets": {"bug-1": target_row(spec, "r")}, "retired": {}})
        write(self.root, f"{mbt_registry.TARGETS_DIR}/bug-1.json", target_row(spec, "r"))
        write(self.root, mbt_registry.QUINT_FILE, {"specs": [quint_entry(spec)]})
        write(self.root, f"{mbt_registry.QUINT_DIR}/s.json", quint_entry(spec))
        tree = mbt_registry.GitTree(self.root, self.repo.commit("duplicates"))
        with self.assertRaisesRegex(ValueError, "`r` が"):
            mbt_registry.load_replays(tree)
        with self.assertRaisesRegex(ValueError, "`bug-1` が"):
            mbt_registry.load_targets(tree)
        with self.assertRaisesRegex(ValueError, f"`{spec}` が"):
            mbt_registry.load_quint(tree)


class SingleFileGateTests(unittest.TestCase):
    """`check`, run by the fast gates, fails when the working tree has a single file."""

    def setUp(self):
        self.root = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.root)
        add_registration(self.root, "base")

    def check(self):
        return mbt_registry.main(["--root", str(self.root), "check"])

    def test_the_entry_files_pass(self):
        self.assertEqual(self.check(), 0)

    def test_each_full_budget_field_is_required(self):
        spec = "crates/c/specs/base.qnt"
        path = "quint-verify/base.json"
        valid = {**quint_entry(spec), "full_max_steps": 5, "full_timeout_sec": 90}
        for field, other in (("full_max_steps", "full_timeout_sec"), ("full_timeout_sec", "full_max_steps")):
            with self.subTest(field=field):
                entry = valid.copy()
                del entry[field]
                write(self.root, path, entry)
                stderr = io.StringIO()
                with contextlib.redirect_stderr(stderr):
                    result = self.check()
                self.assertEqual(result, 1)
                self.assertIn(f"`{path}`", stderr.getvalue())
                self.assertIn(f"`{field}`", stderr.getvalue())
                self.assertNotIn(f"`{other}`", stderr.getvalue())

    def test_the_real_registries_pass(self):
        self.assertEqual(mbt_registry.main(["--root", str(ROOT), "check"]), 0)
        for path in LEGACY:
            self.assertFalse((ROOT / path).exists(), path)

    def test_each_single_file_fails(self):
        for path, value in legacy_documents("appended").items():
            with self.subTest(path=path):
                write(self.root, path, value)
                self.assertEqual(self.check(), 1)
                (self.root / path).unlink()
                self.assertEqual(self.check(), 0)

    def test_a_working_tree_of_single_files_only_fails(self):
        for directory in (mbt_registry.TARGETS_DIR, mbt_registry.REPLAYS_DIR, mbt_registry.QUINT_DIR):
            shutil.rmtree(self.root / directory)
        for path, value in legacy_documents("old").items():
            write(self.root, path, value)
        self.assertEqual(self.check(), 1)

    def test_a_missing_registry_fails(self):
        shutil.rmtree(self.root / mbt_registry.QUINT_DIR)
        self.assertEqual(self.check(), 1)

    def test_quint_manifest_for_one_spec_has_only_that_spec(self):
        add_registration(self.root, "other")
        expected = {**quint_entry("crates/c/specs/other.qnt"), "full_max_steps": 5, "full_timeout_sec": 90}
        output = self.root / "out/manifest.json"
        command = ["--root", str(self.root), "quint-manifest", str(output), "--spec"]
        self.assertEqual(mbt_registry.main([*command, expected["spec"]]), 0)
        self.assertEqual(json.loads(output.read_text())["specs"], [expected])
        output.unlink()
        self.assertEqual(mbt_registry.main([*command, "crates/none/specs/none.qnt"]), 1)
        self.assertFalse(output.exists())

    def test_quint_manifest_passes_proof_part_of_through(self):
        # The verify action reads only the keys it knows, as it does for `veil`; check_mbt_gate.py checks the value.
        add_registration(self.root, "part")
        path = self.root / mbt_registry.QUINT_DIR / "part.json"
        entry = {**json.loads(path.read_text()), "proof_part_of": "crates/c/specs/whole.qnt"}
        mbt_registry.write_json(path, entry)
        output = self.root / "out/manifest.json"
        command = ["--root", str(self.root), "quint-manifest", str(output), "--spec", entry["spec"]]
        self.assertEqual(mbt_registry.main([*command, "--cutoff-sec", "120"]), 0)
        manifest = json.loads(output.read_text())["specs"]
        self.assertEqual(manifest, [{**entry, "timeout_sec": 120}])


class EvidenceUrlTests(unittest.TestCase):
    """`check` fails on an evidence `url` that shows no result, as each of these did."""

    # The reach records as they were written, with the commit that wrote each.
    PAST_MISTAKES = {
        "bug-1564": ("fbe43b28d", "https://github.com/fraktor-io/fraktor-rs/issues/1564"),
        "bug-1754": ("dceb9dfe0", "https://github.com/fraktor-io/fraktor-rs/issues/1754"),
        "bug-1565": ("0bc6143b9", "https://github.com/fraktor-io/fraktor-rs/pull/1843"),
    }

    def setUp(self):
        self.root = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.root)
        add_registration(self.root, "base")

    def check_with(self, kind, url):
        row = target_row("crates/c/specs/base.qnt", "base-replay")
        row["evidence"] = {kind: {"detail": "d", "url": url}, "pending": {"quint": "マージ後に埋める"}}
        write(self.root, f"{mbt_registry.TARGETS_DIR}/bug-base.json", row)
        stderr = io.StringIO()
        with contextlib.redirect_stderr(stderr):
            status = mbt_registry.main(["--root", str(self.root), "check"])
        return status, stderr.getvalue()

    def test_the_urls_of_past_mistakes_fail_and_name_the_fix(self):
        for name, (commit, url) in self.PAST_MISTAKES.items():
            with self.subTest(target=name, commit=commit):
                status, stderr = self.check_with("reach", url)
                self.assertEqual(status, 1)
                self.assertIn("evidence.pending.reach", stderr)
                self.assertIn("actions/runs/<run>/job/<job>", stderr)

    def test_a_ci_job_and_a_file_pinned_to_a_commit_pass(self):
        for url in (
            "https://github.com/fraktor-io/fraktor-rs/actions/runs/47917227027/job/146970313924",
            "https://github.com/fraktor-io/fraktor-rs/blob/a3c7e2ea2f6938384dbfe5bbf603166a3ef14abe/crates/c/tests/t.json",
            "https://github.com/fraktor-io/fraktor-rs/blob/a3c7e2ea2f6938384dbfe5bbf603166a3ef14abe/.github/workflows/ci.yml",
        ):
            with self.subTest(url=url):
                self.assertEqual(self.check_with("quint", url), (0, ""))

    def test_a_run_without_its_job_or_a_moving_branch_fails(self):
        for url in (
            "https://github.com/fraktor-io/fraktor-rs/actions/runs/47917227027",
            "https://github.com/fraktor-io/fraktor-rs/blob/main/crates/c/tests/t.json",
            "",
            # A browser normalizes these to blob/main/README.md (PR #2312 review).
            "https://github.com/fraktor-io/fraktor-rs/blob/a3c7e2ea2f6938384dbfe5bbf603166a3ef14abe/../main/README.md",
            "https://github.com/fraktor-io/fraktor-rs/blob/a3c7e2ea2f6938384dbfe5bbf603166a3ef14abe/%2e%2e/main/README.md",
            "https://github.com/fraktor-io/fraktor-rs/blob/a3c7e2ea2f6938384dbfe5bbf603166a3ef14abe//../main/README.md",
            "https://github.com/fraktor-io/fraktor-rs/blob/a3c7e2ea2f6938384dbfe5bbf603166a3ef14abe/crates/./c.json",
        ):
            with self.subTest(url=url):
                self.assertEqual(self.check_with("rust", url)[0], 1)


class ParallelBranchTests(unittest.TestCase):
    """Two PRs that each register a different entry merge without a conflict."""

    def setUp(self):
        self.root = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.root)
        self.repo = Repo(self.root)
        add_registration(self.root, "base")
        self.base = self.repo.commit("base")

    def test_entries_added_as_files_do_not_conflict(self):
        left = self.repo.branch("left", self.base, lambda root: add_registration(root, "left"))
        right = self.repo.branch("right", self.base, lambda root: add_registration(root, "right"))
        merged = self.repo.merge_tree(left, right)
        self.assertEqual(merged.returncode, 0, merged.stdout)
        tree = mbt_registry.GitTree(self.root, merged.stdout.split()[0])
        self.assertEqual(set(mbt_registry.load_targets(tree)["targets"]), {"bug-base", "bug-left", "bug-right"})
        self.assertEqual(
            {rid for rows in mbt_registry.load_replays(tree).values() for rid in rows},
            {"base-replay", "left-replay", "right-replay"},
        )
        self.assertEqual(len(mbt_registry.load_quint(tree)["specs"]), 3)

    def test_the_same_id_on_two_branches_conflicts(self):
        def register(test):
            return lambda root: write(
                root, f"{mbt_registry.REPLAYS_DIR}/same.json", replay_row("crates/c/specs/s.qnt", test)
            )

        left = self.repo.branch("left", self.base, register("left_test"))
        right = self.repo.branch("right", self.base, register("right_test"))
        self.assertEqual(self.repo.merge_tree(left, right).returncode, 1)


class ValidationTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.root)
        self.tree = mbt_registry.WorkTree(self.root)

    def test_a_quint_file_must_be_named_after_its_spec(self):
        write(self.root, f"{mbt_registry.QUINT_DIR}/other.json", quint_entry("crates/c/specs/s.qnt"))
        with self.assertRaisesRegex(ValueError, "ファイル名"):
            mbt_registry.load_quint(self.tree)

    def test_a_replay_file_must_name_its_spec(self):
        write(self.root, f"{mbt_registry.REPLAYS_DIR}/r.json", {"test": "t"})
        with self.assertRaisesRegex(ValueError, "`spec` がない"):
            mbt_registry.load_replays(self.tree)

    def test_no_replay_registry_fails_the_selection_check(self):
        with self.assertRaisesRegex(ValueError, "登録が無い"):
            mbt_test_selection.load_replays(self.root)

    def test_no_quint_registry_fails_the_manifest(self):
        output = self.root / "manifest.json"
        self.assertEqual(mbt_registry.main(["--root", str(self.root), "quint-manifest", str(output)]), 1)
        write(self.root, mbt_registry.QUINT_FILE, {"specs": [quint_entry("crates/c/specs/s.qnt")]})
        self.assertEqual(mbt_registry.main(["--root", str(self.root), "quint-manifest", str(output)]), 1)
        self.assertFalse(output.exists())

    def test_a_pre_split_file_without_its_list_is_rejected(self):
        repo = Repo(self.root)
        write(self.root, mbt_registry.TARGETS_FILE, {"target": {}})
        write(self.root, mbt_registry.QUINT_FILE, {"spec": []})
        tree = mbt_registry.GitTree(self.root, repo.commit("malformed"))
        with self.assertRaisesRegex(ValueError, "`targets` がない"):
            mbt_registry.load_targets(tree)
        with self.assertRaisesRegex(ValueError, "`specs` がない"):
            mbt_registry.load_quint(tree)

    def test_a_retired_target_is_read_from_its_own_file(self):
        write(self.root, f"{mbt_registry.RETIRED_DIR}/bug-9.json", "#9 の対象を別の run へ移管")
        self.assertEqual(mbt_registry.load_targets(self.tree)["retired"], {"bug-9": "#9 の対象を別の run へ移管"})


class ShardBalancingTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.root)

    def _entry(self, name, timeout_sec, full_timeout_sec):
        return {
            "spec": f"crates/c/specs/{name}.qnt",
            "main": name,
            "invariant": "invariant",
            "max_steps": 5,
            "timeout_sec": timeout_sec,
            "full_max_steps": 8,
            "full_timeout_sec": full_timeout_sec,
        }

    def test_shards_partition_every_spec_once_and_spread_heavy_specs(self):
        entries = [
            self._entry("heavy_a", 300, 900),
            self._entry("heavy_b", 90, 900),
            self._entry("heavy_c", 60, 300),
            self._entry("heavy_d", 60, 180),
            self._entry("light_1", 60, 90),
            self._entry("light_2", 60, 90),
            self._entry("light_3", 60, 90),
            self._entry("light_4", 60, 90),
        ]
        for entry in entries:
            stem = Path(entry["spec"]).stem
            write(self.root, f"{mbt_registry.QUINT_DIR}/{stem}.json", entry)

        seen = []
        heavy_shards = {}
        for shard in range(4):
            out = self.root / f"out/shard-{shard}.json"
            self.assertEqual(
                mbt_registry.main(
                    ["--root", str(self.root), "quint-manifest", str(out), "--shard", str(shard), "--shards", "4"]
                ),
                0,
            )
            specs = [e["spec"] for e in json.loads(out.read_text())["specs"]]
            seen.extend(specs)
            for heavy in ("heavy_a", "heavy_b", "heavy_c", "heavy_d"):
                if f"crates/c/specs/{heavy}.qnt" in specs:
                    heavy_shards[heavy] = shard

        self.assertEqual(sorted(seen), sorted(e["spec"] for e in entries))
        self.assertEqual(len(set(heavy_shards.values())), 4)

    def test_shards_handle_null_timeouts(self):
        entry = self._entry("nullable", 60, 90)
        entry["full_timeout_sec"] = None
        entry["timeout_sec"] = None
        write(self.root, f"{mbt_registry.QUINT_DIR}/nullable.json", entry)
        out = self.root / "out/shard-0.json"
        self.assertEqual(
            mbt_registry.main(["--root", str(self.root), "quint-manifest", str(out), "--shard", "0", "--shards", "4"]),
            0,
        )
        self.assertEqual(json.loads(out.read_text())["specs"], [entry])

    def manifest(self, *extra):
        out = self.root / "out/manifest.json"
        self.assertEqual(mbt_registry.main(["--root", str(self.root), "quint-manifest", str(out), *extra]), 0)
        return {e["spec"]: e for e in json.loads(out.read_text())["specs"]}

    def test_the_cutoff_stops_a_spec_no_sooner_than_it_and_keeps_longer_guidelines(self):
        for stem, timeout in (("fast", 60), ("slow", 300), ("unset", None)):
            entry = self._entry(stem, 60, 90)
            entry["timeout_sec"] = timeout
            write(self.root, f"{mbt_registry.QUINT_DIR}/{stem}.json", entry)
        cut = self.manifest("--cutoff-sec", "120")
        self.assertEqual(
            {spec.split("/")[-1]: e["timeout_sec"] for spec, e in cut.items()},
            {"fast.qnt": 120, "slow.qnt": 300, "unset.qnt": 120},
        )
        registered = self.manifest()
        self.assertEqual(registered["crates/c/specs/fast.qnt"]["timeout_sec"], 60)
        for spec, entry in cut.items():
            self.assertEqual(
                {k: v for k, v in entry.items() if k != "timeout_sec"},
                {k: v for k, v in registered[spec].items() if k != "timeout_sec"},
            )

    def test_the_cutoff_keeps_the_shards(self):
        for index in range(6):
            write(self.root, f"{mbt_registry.QUINT_DIR}/s{index}.json", self._entry(f"s{index}", 60 * (index + 1), 90))
        for shard in range(4):
            extra = ["--shard", str(shard), "--shards", "4"]
            self.assertEqual(sorted(self.manifest(*extra)), sorted(self.manifest(*extra, "--cutoff-sec", "120")))

    def test_a_cutoff_below_one_second_fails(self):
        write(self.root, f"{mbt_registry.QUINT_DIR}/s.json", self._entry("s", 60, 90))
        out = self.root / "out/manifest.json"
        self.assertEqual(
            mbt_registry.main(["--root", str(self.root), "quint-manifest", str(out), "--cutoff-sec", "0"]), 1
        )

    def test_invalid_shard_arguments_fail(self):
        write(self.root, f"{mbt_registry.QUINT_DIR}/s.json", self._entry("s", 60, 90))
        out = self.root / "out/manifest.json"
        for extra in (
            ["--shard", "0"],
            ["--shards", "4"],
            ["--shard", "4", "--shards", "4"],
            ["--shard", "-1", "--shards", "4"],
            ["--shard", "0", "--shards", "0"],
            ["--spec", "crates/c/specs/s.qnt", "--shard", "0", "--shards", "4"],
        ):
            with self.subTest(extra=extra):
                self.assertEqual(mbt_registry.main(["--root", str(self.root), "quint-manifest", str(out), *extra]), 1)
                self.assertFalse(out.exists())


if __name__ == "__main__":
    unittest.main()
