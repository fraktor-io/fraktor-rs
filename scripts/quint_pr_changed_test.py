#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Tests for scripts/quint_pr_changed.py."""

from __future__ import annotations

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import quint_pr_changed  # noqa: E402


def _git(repo: Path, *args: str) -> str:
    return subprocess.run(["git", "-C", str(repo), *args], check=True, capture_output=True, text=True).stdout.strip()


def _write(repo: Path, rel: str, text: str) -> None:
    path = repo / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


def _commit(repo: Path, message: str) -> str:
    _git(repo, "add", "-A")
    _git(repo, "commit", "-m", message)
    return _git(repo, "rev-parse", "HEAD")


def _init_repo(repo: Path) -> str:
    _git(repo, "init")
    _git(repo, "config", "user.email", "test@example.com")
    _git(repo, "config", "user.name", "Test")
    _write(repo, "crates/demo/specs/lib_shared.qnt", "module lib_shared { val x = 1 }\n")
    _write(
        repo,
        "crates/demo/specs/direct.qnt",
        "module direct {\n  var s: int\n  action init = s' = 0\n  action step = s' = s\n}\n",
    )
    _write(
        repo,
        "crates/demo/specs/importer.qnt",
        'module importer {\n  import lib_shared.* from "./lib_shared"\n  var s: int\n  action init = s\' = x\n  action step = s\' = s\n}\n',
    )
    _write(
        repo,
        "quint-verify/direct.json",
        json.dumps(
            {
                "spec": "crates/demo/specs/direct.qnt",
                "invariants": ["inv"],
                "max_steps": 5,
                "timeout_sec": 30,
                "full_max_steps": 10,
                "full_timeout_sec": 120,
            }
        )
        + "\n",
    )
    _write(
        repo,
        "quint-verify/importer.json",
        json.dumps(
            {
                "spec": "crates/demo/specs/importer.qnt",
                "invariants": ["inv"],
                "max_steps": 6,
                "timeout_sec": 180,
                "full_max_steps": 12,
                "full_timeout_sec": 240,
            }
        )
        + "\n",
    )
    return _commit(repo, "base")


class QuintPrChangedTests(unittest.TestCase):
    def test_unrelated_change_selects_nothing(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp) / "repo"
            repo.mkdir()
            base = _init_repo(repo)
            _write(repo, "README.md", "hello\n")
            _commit(repo, "docs")

            out = Path(tmp) / "manifest.json"
            gh_out = Path(tmp) / "github_output.txt"
            rc = quint_pr_changed.main(
                ["--root", str(repo), "--base", base, "--output", str(out), "--github-output", str(gh_out)]
            )
            self.assertEqual(rc, 0)
            self.assertEqual(json.loads(out.read_text(encoding="utf-8")), {"specs": []})
            self.assertEqual(
                gh_out.read_text(encoding="utf-8"),
                f"base={base}\ncount=0\ntotal_shards=0\nshards=[]\nminutes=15\n",
            )

    def test_direct_spec_change_applies_pr_cutoff(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp) / "repo"
            repo.mkdir()
            base = _init_repo(repo)
            _write(
                repo,
                "crates/demo/specs/direct.qnt",
                "module direct {\n  var s: int\n  action init = s' = 1\n  action step = s' = s\n}\n",
            )
            _commit(repo, "edit direct")

            specs = quint_pr_changed.build_pr_manifest(repo, base, cutoff_sec=120)
            self.assertEqual([s["spec"] for s in specs], ["crates/demo/specs/direct.qnt"])
            self.assertEqual(specs[0]["timeout_sec"], 120)
            self.assertEqual(specs[0]["max_steps"], 5)

    def test_library_qnt_change_selects_importing_spec_preserving_larger_timeout(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp) / "repo"
            repo.mkdir()
            base = _init_repo(repo)
            _write(repo, "crates/demo/specs/lib_shared.qnt", "module lib_shared { val x = 2 }\n")
            _commit(repo, "edit shared lib")

            specs = quint_pr_changed.build_pr_manifest(repo, base, cutoff_sec=120)
            self.assertEqual([s["spec"] for s in specs], ["crates/demo/specs/importer.qnt"])
            self.assertEqual(specs[0]["timeout_sec"], 180)

    def test_registration_only_change_selects_spec(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp) / "repo"
            repo.mkdir()
            base = _init_repo(repo)
            _write(
                repo,
                "quint-verify/direct.json",
                json.dumps(
                    {
                        "spec": "crates/demo/specs/direct.qnt",
                        "invariants": ["inv"],
                        "max_steps": 7,
                        "timeout_sec": 45,
                        "full_max_steps": 10,
                        "full_timeout_sec": 120,
                    }
                )
                + "\n",
            )
            _commit(repo, "bump max_steps")

            specs = quint_pr_changed.build_pr_manifest(repo, base, cutoff_sec=120)
            self.assertEqual([s["spec"] for s in specs], ["crates/demo/specs/direct.qnt"])
            self.assertEqual(specs[0]["max_steps"], 7)
            self.assertEqual(specs[0]["timeout_sec"], 120)

    def test_pull_request_merge_rejects_non_merge_checkout(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp) / "repo"
            repo.mkdir()
            _init_repo(repo)
            _write(repo, "README.md", "pr commit 1\n")
            _commit(repo, "pr commit 1")

            with self.assertRaises(subprocess.CalledProcessError):
                quint_pr_changed.resolve_base(repo, None, pull_request_merge=True)

    def test_pull_request_merge_resolves_first_parent_of_merge_commit(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp) / "repo"
            repo.mkdir()
            base = _init_repo(repo)
            _git(repo, "checkout", "-b", "feature")
            _write(
                repo,
                "crates/demo/specs/direct.qnt",
                "module direct {\n  var s: int\n  action init = s' = 2\n  action step = s' = s\n}\n",
            )
            _commit(repo, "feature edit")
            _git(repo, "checkout", "-")
            _git(repo, "merge", "--no-ff", "feature", "-m", "synthetic PR merge")

            resolved = quint_pr_changed.resolve_base(repo, None, pull_request_merge=True)
            self.assertEqual(resolved, base)
            specs = quint_pr_changed.build_pr_manifest(repo, resolved, cutoff_sec=120)
            self.assertEqual([s["spec"] for s in specs], ["crates/demo/specs/direct.qnt"])

    def test_plan_shards_scales_shards_and_timeout_for_large_selections(self) -> None:
        many = [
            {"spec": f"crates/demo/specs/spec_{i:02d}.qnt", "max_steps": 5, "timeout_sec": 300} for i in range(21)
        ]
        total_shards, shard_numbers, minutes = quint_pr_changed.plan_shards(many, max_shards=7)
        self.assertEqual(total_shards, 7)
        self.assertEqual(shard_numbers, [1, 2, 3, 4, 5, 6, 7])
        # 3 specs/shard * 300s = 900s = 15 min + 10 min setup = 25 min.
        self.assertEqual(minutes, 25)

        huge = [
            {"spec": f"crates/demo/specs/spec_{i:03d}.qnt", "max_steps": 5, "timeout_sec": 600} for i in range(70)
        ]
        total_shards, _, minutes = quint_pr_changed.plan_shards(huge, max_shards=7)
        self.assertEqual(total_shards, 7)
        # 10 specs/shard * 600s = 100 min + 10 min setup = 110 min (exceeds fixed 30 min).
        self.assertEqual(minutes, 110)

    def test_shard_cli_partitions_all_selected_specs_without_overlap(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp) / "repo"
            repo.mkdir()
            base = _init_repo(repo)
            _write(repo, "crates/demo/specs/lib_shared.qnt", "module lib_shared { val x = 9 }\n")
            _write(
                repo,
                "crates/demo/specs/direct.qnt",
                "module direct {\n  var s: int\n  action init = s' = 9\n  action step = s' = s\n}\n",
            )
            _commit(repo, "edit both")

            shard0 = Path(tmp) / "s0.json"
            shard1 = Path(tmp) / "s1.json"
            self.assertEqual(
                quint_pr_changed.main(
                    ["--root", str(repo), "--base", base, "--shard", "0", "--shards", "2", "--output", str(shard0)]
                ),
                0,
            )
            self.assertEqual(
                quint_pr_changed.main(
                    ["--root", str(repo), "--base", base, "--shard", "1", "--shards", "2", "--output", str(shard1)]
                ),
                0,
            )
            s0 = [e["spec"] for e in json.loads(shard0.read_text(encoding="utf-8"))["specs"]]
            s1 = [e["spec"] for e in json.loads(shard1.read_text(encoding="utf-8"))["specs"]]
            self.assertEqual(
                sorted(s0 + s1),
                ["crates/demo/specs/direct.qnt", "crates/demo/specs/importer.qnt"],
            )
            self.assertEqual(len(s0), 1)
            self.assertEqual(len(s1), 1)


if __name__ == "__main__":
    unittest.main()
