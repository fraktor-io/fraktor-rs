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
            self.assertEqual(gh_out.read_text(encoding="utf-8"), "count=0\n")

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


if __name__ == "__main__":
    unittest.main()
