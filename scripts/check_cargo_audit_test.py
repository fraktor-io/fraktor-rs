#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Tests and negative controls for `check_cargo_audit.py` (#505)."""

from __future__ import annotations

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
from unittest import mock

SCRIPTS = Path(__file__).resolve().parent
sys.path.insert(0, str(SCRIPTS))

import check_cargo_audit  # noqa: E402

LOCKFILES = ("Cargo.lock", "benchmarks/sample/Cargo.lock", "tools/sample/nested/Cargo.lock")


def report(vulnerabilities: list[dict] | None = None, warnings: dict | None = None) -> dict:
    vulnerabilities = vulnerabilities or []
    return {
        "database": {"advisory-count": 1},
        "lockfile": {"dependency-count": 3},
        "settings": {},
        "vulnerabilities": {"found": bool(vulnerabilities), "count": len(vulnerabilities), "list": vulnerabilities},
        "warnings": warnings or {},
    }


def vulnerability(advisory_id: str, package: str, version: str, title: str) -> dict:
    return {
        "advisory": {"id": advisory_id, "package": package, "title": title},
        "versions": {"patched": [">=9.9.9"]},
        "package": {"name": package, "version": version},
    }


def warning(kind: str, package: str, version: str, advisory: dict | None) -> dict:
    return {"kind": kind, "package": {"name": package, "version": version}, "advisory": advisory}


CLEAN = report()
VULNERABLE = report([vulnerability("RUSTSEC-2099-0001", "serde_json", "1.0.0", "Stack overflow")])
WARNED = report(
    warnings={
        "unmaintained": [
            warning("unmaintained", "chrono", "0.4.45", {"id": "RUSTSEC-2026-0543", "title": "chrono is unmaintained"})
        ],
        "yanked": [warning("yanked", "serde", "1.0.229", None)],
    }
)


class Repo:
    """A temporary git repository whose tracked lockfiles get canned `cargo-audit` reports."""

    def __init__(self, base: Path, lockfiles: tuple[str, ...] = LOCKFILES) -> None:
        self.root = base / "repo"
        self.bin = base / "bin"
        self.calls = base / "calls.txt"
        self.summary = base / "summary.md"
        self.root.mkdir()
        self.bin.mkdir()
        subprocess.run(["git", "init", "-q", str(self.root)], check=True)
        for lockfile in lockfiles:
            path = self.root / lockfile
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text("# lock\n", encoding="utf-8")
        (self.root / "untracked").mkdir()
        (self.root / "untracked" / "Cargo.lock").write_text("# lock\n", encoding="utf-8")
        if lockfiles:
            subprocess.run(["git", "-C", str(self.root), "add", *lockfiles], check=True)
        self.outputs: dict[str, tuple[int, str]] = {}

    def answer(self, lockfile: str, payload: dict | str, returncode: int | None = None) -> None:
        stdout = payload if isinstance(payload, str) else json.dumps(payload)
        if returncode is None:
            returncode = 1 if isinstance(payload, dict) and payload["vulnerabilities"]["list"] else 0
        self.outputs[lockfile] = (returncode, stdout)

    def install_fake_cargo_audit(self) -> None:
        responses = self.bin / "responses.json"
        responses.write_text(json.dumps(self.outputs), encoding="utf-8")
        fake = self.bin / "cargo-audit"
        fake.write_text(
            f"#!{sys.executable}\n"
            "import json, sys\n"
            "args = sys.argv[1:]\n"
            f"open({str(self.calls)!r}, 'a').write(' '.join(args) + '\\n')\n"
            "lockfile = args[args.index('--file') + 1]\n"
            f"rc, out = json.load(open({str(responses)!r}))[lockfile]\n"
            "sys.stdout.write(out)\n"
            "sys.stderr.write('fake stderr for ' + lockfile + '\\n')\n"
            "sys.exit(rc)\n",
            encoding="utf-8",
        )
        fake.chmod(0o755)

    def run(self, *args: str, path: str | None = None) -> tuple[int, str, str]:
        self.install_fake_cargo_audit()
        path = f"{self.bin}{os.pathsep}{os.environ['PATH']}" if path is None else path
        env = {"PATH": path, "GITHUB_STEP_SUMMARY": str(self.summary)}
        out, err = io.StringIO(), io.StringIO()
        with mock.patch.dict(os.environ, env), contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = check_cargo_audit.main(["--root", str(self.root), *args])
        return code, out.getvalue(), err.getvalue()

    def audited(self) -> list[str]:
        if not self.calls.exists():
            return []
        return [line.split("--file ")[1].split(" ")[0] for line in self.calls.read_text().splitlines()]

    def step_summary(self) -> str:
        return self.summary.read_text(encoding="utf-8") if self.summary.exists() else ""


class CheckCargoAuditTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.repo = Repo(Path(self.tmp.name))
        for lockfile in LOCKFILES:
            self.repo.answer(lockfile, CLEAN)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_clean_audit_of_every_tracked_lockfile_passes(self) -> None:
        code, out, _ = self.repo.run()
        self.assertEqual(code, 0)
        self.assertEqual(self.repo.audited(), sorted(LOCKFILES))
        self.assertIn("3/3 Cargo.lock files have no vulnerabilities", out)
        summary = self.repo.step_summary()
        for lockfile in LOCKFILES:
            self.assertIn(f"| `{lockfile}` | 0 |", summary)

    def test_untracked_lockfiles_are_not_audited(self) -> None:
        self.repo.run()
        self.assertNotIn("untracked/Cargo.lock", self.repo.audited())

    def test_each_lockfile_is_audited_as_json(self) -> None:
        self.repo.run()
        calls = self.repo.calls.read_text().splitlines()
        self.assertEqual(calls[0], "audit --file Cargo.lock --json")

    def test_a_vulnerability_in_any_lockfile_fails_closed(self) -> None:
        self.repo.answer("tools/sample/nested/Cargo.lock", VULNERABLE)
        code, _, err = self.repo.run()
        self.assertEqual(code, 1)
        self.assertIn("RUSTSEC-2099-0001", err)
        summary = self.repo.step_summary()
        self.assertIn("| `tools/sample/nested/Cargo.lock` | 1 |", summary)
        self.assertIn("| vulnerability | `serde_json` 1.0.0 | RUSTSEC-2099-0001 | Stack overflow |", summary)

    def test_a_vulnerability_list_with_exit_code_zero_still_fails(self) -> None:
        self.repo.answer("Cargo.lock", VULNERABLE, returncode=0)
        code, _, _ = self.repo.run()
        self.assertEqual(code, 1)

    def test_unmaintained_and_yanked_warnings_pass_and_are_summarized(self) -> None:
        self.repo.answer("Cargo.lock", WARNED)
        code, out, _ = self.repo.run()
        self.assertEqual(code, 0)
        self.assertIn("2 warning(s)", out)
        summary = self.repo.step_summary()
        self.assertIn("| unmaintained | `chrono` 0.4.45 | RUSTSEC-2026-0543 | chrono is unmaintained |", summary)
        self.assertIn("| yanked | `serde` 1.0.229 | - | - |", summary)

    def test_deny_warnings_fails_on_warnings(self) -> None:
        self.repo.answer("Cargo.lock", WARNED)
        code, _, _ = self.repo.run("--deny-warnings")
        self.assertEqual(code, 1)

    def test_markdown_table_cells_are_escaped(self) -> None:
        hostile = "a | b\nc `d`"
        self.repo.answer("Cargo.lock", report([vulnerability("RUSTSEC-2099-0002", "x|y", "1.0.0", hostile)]))
        self.repo.run()
        rows = [line for line in self.repo.step_summary().splitlines() if "RUSTSEC-2099-0002" in line]
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0].count("|") - rows[0].count("\\|"), 6)

    def test_malformed_json_fails_closed(self) -> None:
        self.repo.answer("Cargo.lock", "not json", returncode=0)
        code, _, err = self.repo.run()
        self.assertEqual(code, 1)
        self.assertIn("Cargo.lock", err)
        self.assertIn("fake stderr for Cargo.lock", err)

    def test_report_without_a_vulnerability_list_fails_closed(self) -> None:
        broken = report()
        del broken["vulnerabilities"]["list"]
        self.repo.answer("Cargo.lock", broken, returncode=0)
        code, _, _ = self.repo.run()
        self.assertEqual(code, 1)

    def test_report_without_warnings_fails_closed(self) -> None:
        broken = report()
        del broken["warnings"]
        self.repo.answer("Cargo.lock", broken, returncode=0)
        code, _, _ = self.repo.run()
        self.assertEqual(code, 1)

    def test_tool_error_without_vulnerabilities_fails_closed(self) -> None:
        self.repo.answer("Cargo.lock", CLEAN, returncode=2)
        code, _, err = self.repo.run()
        self.assertEqual(code, 1)
        self.assertIn("fake stderr for Cargo.lock", err)
        self.assertIn("| `Cargo.lock` | error |", self.repo.step_summary())

    def test_missing_cargo_audit_fails_closed(self) -> None:
        git_only = Path(self.tmp.name) / "git-only"
        git_only.mkdir()
        (git_only / "git").symlink_to(shutil.which("git"))
        code, _, err = self.repo.run(path=str(git_only))
        self.assertEqual(code, 2)
        self.assertIn("cargo-audit", err)

    def test_no_tracked_lockfiles_fails_closed(self) -> None:
        with tempfile.TemporaryDirectory() as other:
            empty = Repo(Path(other), lockfiles=())
            code, _, _ = empty.run()
        self.assertEqual(code, 2)


if __name__ == "__main__":
    unittest.main()
