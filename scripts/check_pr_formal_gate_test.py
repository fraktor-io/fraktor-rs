#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Verify that scripts/check_pr.sh runs Quint Verify and Lean Verify after the core gates (#2062, #632).

The core gates (fast gates, Rust, the ci.yml jobs) are stand-ins here, so each test runs only the
formal half."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parent
REPO_ROOT = SCRIPTS.parent
sys.path.insert(0, str(SCRIPTS))

import select_formal_targets  # noqa: E402

RECORD_SH = '#!/bin/sh\nprintf "%s %s\\n" "$(basename "$0")" "$*" >> "$CHECK_PR_FORMAL_LOG"\n'
SELECTOR_STUB = (
    "import json, os, sys\n"
    "kind = sys.argv[sys.argv.index('--kind') + 1]\n"
    "key = 'STUB_QUINT_TARGETS' if kind == 'quint' else 'STUB_LEAN_TARGETS'\n"
    "targets = json.loads(os.environ.get(key, '[]'))\n"
    "print(json.dumps({'kind': kind, 'targets': targets}))\n"
)


def write_executable(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    path.chmod(0o755)


def stub_core_gates(repo: Path, bin_dir: Path) -> None:
    """Stand-ins for everything check_pr.sh runs before the formal gates, with nothing in scope."""
    shutil.copy(SCRIPTS / "syn_check.sh", repo / "scripts" / "syn_check.sh")
    (repo / "crates" / "demo").mkdir(parents=True, exist_ok=True)
    write_executable(repo / "scripts" / "local_rust_pause_guard.py", "pass\n")
    write_executable(repo / "scripts" / "select_rust_scope.py", "print('')\n")
    write_executable(repo / "scripts" / "select_check_pr_jobs.py", "print('')\n")
    write_executable(repo / "scripts" / "check_fast_gates.sh", "#!/bin/sh\nexit 0\n")
    write_executable(bin_dir / "cargo", "#!/bin/sh\nexit 0\n")
    write_executable(bin_dir / "rustup", "#!/bin/sh\necho thumbv7em-none-eabihf\n")


class CheckPrFormalGateTest(unittest.TestCase):
    def setUp(self) -> None:
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.repo = self.root / "repo"
        (self.repo / "scripts").mkdir(parents=True)
        (self.repo / "tools" / "lean" / "scripts").mkdir(parents=True)
        (self.repo / "tools" / "lean" / ".aeneas" / "backends" / "lean").mkdir(parents=True)
        shutil.copy(SCRIPTS / "check_pr.sh", self.repo / "scripts" / "check_pr.sh")
        self.write(self.repo / "scripts" / "select_formal_targets.py", SELECTOR_STUB)
        self.write(
            self.repo / "scripts" / "lean_regenerate_check.py",
            "import os, sys\n"
            "open(os.environ['CHECK_PR_FORMAL_LOG'], 'a').write('lean_regenerate_check ' + ' '.join(sys.argv[1:]) + '\\n')\n"
            "sys.exit(int(os.environ.get('STUB_REGEN_RC', '0')))\n",
        )
        self.bin = self.root / "bin"
        self.bin.mkdir()
        stub_core_gates(self.repo, self.bin)
        self.write(self.bin / "git", "#!/bin/sh\necho deadbeef\n")
        os.symlink(sys.executable, self.bin / "python3")
        self.quint = self.repo / "node_modules" / ".bin" / "quint"
        self.log = self.root / "calls.log"
        self.log.touch()

    write = staticmethod(write_executable)

    def run_check_pr(self, *args: str, **extra: str) -> subprocess.CompletedProcess[str]:
        env = {
            "PATH": f"{self.bin}:/usr/bin:/bin",
            "HOME": str(self.root),
            "CHECK_PR_FORMAL_LOG": str(self.log),
            "FRAKTOR_CHECK_PR_LOG_DIR": str(self.root / "logs"),
            **extra,
        }
        return subprocess.run(
            ["bash", str(self.repo / "scripts" / "check_pr.sh"), "--full", *args],
            cwd=self.repo,
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )

    def test_quint_verify_with_full_steps_then_lean_build_and_axioms(self) -> None:
        self.write(self.quint, RECORD_SH)
        self.write(self.bin / "lake", "#!/bin/sh\n")
        self.write(
            self.repo / "tools" / "lean" / "scripts" / "build.sh",
            '#!/bin/sh\nprintf "build.sh %s\\n" "$*" >> "$CHECK_PR_FORMAL_LOG"\n'
            'if [ "$2" = "env" ]; then echo "\'t\' depends on axioms: [propext, Classical.choice, Quot.sound]"; fi\n',
        )
        quint = [
            {"spec": "crates/a/specs/s.qnt", "main": "s", "invariant": "inv", "max_steps": 5, "full_max_steps": 12}
        ]
        lean = [{"name": "RestartHistory", "axioms_file": "RestartHistory/Axioms.lean", "rust_changed": False}]
        result = self.run_check_pr(STUB_QUINT_TARGETS=json.dumps(quint), STUB_LEAN_TARGETS=json.dumps(lean))
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        calls = self.log.read_text(encoding="utf-8").splitlines()
        self.assertEqual(
            calls,
            [
                "quint verify --main s --invariant inv --max-steps 12 crates/a/specs/s.qnt",
                "build.sh lake build RestartHistory",
                "build.sh lake env lean RestartHistory/Axioms.lean",
            ],
        )

    def test_rust_changed_lean_target_runs_regeneration_and_fails_on_drift(self) -> None:
        self.write(self.bin / "lake", "#!/bin/sh\n")
        self.write(self.repo / "tools" / "lean" / "scripts" / "build.sh", "#!/bin/sh\nexit 0\n")
        lean = [{"name": "FraktorBits", "axioms_file": None, "rust_changed": True}]
        result_ok = self.run_check_pr(STUB_LEAN_TARGETS=json.dumps(lean), STUB_REGEN_RC="0")
        self.assertEqual(result_ok.returncode, 0, result_ok.stdout + result_ok.stderr)
        self.assertIn(
            f"lean_regenerate_check --root {self.repo.resolve()} FraktorBits", self.log.read_text(encoding="utf-8")
        )

        result_drift = self.run_check_pr(STUB_LEAN_TARGETS=json.dumps(lean), STUB_REGEN_RC="1")
        self.assertEqual(result_drift.returncode, 1, result_drift.stdout + result_drift.stderr)

    def test_negative_control_sorry_and_empty_axioms_fail(self) -> None:
        self.write(self.bin / "lake", "#!/bin/sh\n")
        lean = [{"name": "FraktorBits", "axioms_file": None, "rust_changed": False}]
        self.write(
            self.repo / "tools" / "lean" / "scripts" / "build.sh",
            "#!/bin/sh\necho \"warning: declaration uses 'sorry'\"\nexit 0\n",
        )
        result = self.run_check_pr(STUB_LEAN_TARGETS=json.dumps(lean))
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn("uses sorry", result.stdout + result.stderr)

        lean_ax = [{"name": "RestartHistory", "axioms_file": "RestartHistory/Axioms.lean", "rust_changed": False}]
        self.write(
            self.repo / "tools" / "lean" / "scripts" / "build.sh",
            '#!/bin/sh\nif [ "$2" = "env" ]; then echo "\'t\' depends on axioms: [propext, sorryAx]"; fi\n',
        )
        result_ax = self.run_check_pr(STUB_LEAN_TARGETS=json.dumps(lean_ax))
        self.assertEqual(result_ax.returncode, 1, result_ax.stdout + result_ax.stderr)
        self.assertIn("axioms check failed", result_ax.stdout + result_ax.stderr)

        self.write(self.repo / "tools" / "lean" / "scripts" / "build.sh", "#!/bin/sh\nexit 0\n")
        result_empty = self.run_check_pr(STUB_LEAN_TARGETS=json.dumps(lean_ax))
        self.assertEqual(result_empty.returncode, 1, result_empty.stdout + result_empty.stderr)
        self.assertIn("empty axioms output", result_empty.stdout + result_empty.stderr)

    def test_lean_builds_every_target_once_then_audits_each_axioms_file(self) -> None:
        self.write(self.bin / "lake", "#!/bin/sh\n")
        self.write(
            self.repo / "tools" / "lean" / "scripts" / "build.sh",
            '#!/bin/sh\nprintf "build.sh %s\\n" "$*" >> "$CHECK_PR_FORMAL_LOG"\n'
            'if [ "$2" = "env" ]; then echo "\'t\' depends on axioms: [propext]"; fi\n',
        )
        lean = [
            {"name": "RestartHistory", "axioms_file": "RestartHistory/Axioms.lean", "rust_changed": False},
            {"name": "FraktorBits", "axioms_file": None, "rust_changed": False},
            {"name": "RoundUp", "axioms_file": "RoundUp/Axioms.lean", "rust_changed": False},
        ]
        result = self.run_check_pr(STUB_LEAN_TARGETS=json.dumps(lean))
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(
            self.log.read_text(encoding="utf-8").splitlines(),
            [
                "build.sh lake build RestartHistory FraktorBits RoundUp",
                "build.sh lake env lean RestartHistory/Axioms.lean",
                "build.sh lake env lean RoundUp/Axioms.lean",
            ],
        )

    def test_a_failing_lean_build_fails_check_pr(self) -> None:
        self.write(self.bin / "lake", "#!/bin/sh\n")
        self.write(self.repo / "tools" / "lean" / "scripts" / "build.sh", "#!/bin/sh\nexit 3\n")
        lean = [{"name": "FraktorBits", "axioms_file": None, "rust_changed": False}]
        result = self.run_check_pr(STUB_LEAN_TARGETS=json.dumps(lean))
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertNotIn("ALL PASS", result.stdout)

    def test_regeneration_runs_before_the_lean_build(self) -> None:
        self.write(self.bin / "lake", "#!/bin/sh\n")
        self.write(
            self.repo / "tools" / "lean" / "scripts" / "build.sh",
            '#!/bin/sh\nprintf "build.sh %s\\n" "$*" >> "$CHECK_PR_FORMAL_LOG"\n',
        )
        lean = [{"name": "FraktorBits", "axioms_file": None, "rust_changed": True}]
        result = self.run_check_pr(STUB_LEAN_TARGETS=json.dumps(lean))
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(
            self.log.read_text(encoding="utf-8").splitlines(),
            [f"lean_regenerate_check --root {self.repo.resolve()} FraktorBits", "build.sh lake build FraktorBits"],
        )

        shutil.rmtree(self.repo / "tools" / "lean" / ".aeneas")
        result_no_aeneas = self.run_check_pr(STUB_LEAN_TARGETS=json.dumps(lean))
        self.assertEqual(result_no_aeneas.returncode, 2, result_no_aeneas.stdout + result_no_aeneas.stderr)
        self.assertIn(".aeneas", result_no_aeneas.stdout + result_no_aeneas.stderr)

    def test_negative_control_missing_tools_exit_2(self) -> None:
        quint = [{"spec": "crates/a/specs/s.qnt", "main": "s", "invariant": "inv", "max_steps": 5}]
        result_q = self.run_check_pr(STUB_QUINT_TARGETS=json.dumps(quint))
        self.assertEqual(result_q.returncode, 2, result_q.stdout + result_q.stderr)
        self.assertIn("node_modules/.bin/quint", result_q.stdout + result_q.stderr)

        lean = [{"name": "FraktorBits", "axioms_file": None, "rust_changed": False}]
        result_l = self.run_check_pr(STUB_LEAN_TARGETS=json.dumps(lean))
        self.assertEqual(result_l.returncode, 2, result_l.stdout + result_l.stderr)
        self.assertIn("lake", result_l.stdout + result_l.stderr)


class DiffPathNegativeControlTest(unittest.TestCase):
    """End-to-end negative controls through real git diff + select_formal_targets.py."""

    def setUp(self) -> None:
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.repo = self.root / "repo"
        (self.repo / "scripts").mkdir(parents=True)
        (self.repo / "quint-verify").mkdir(parents=True)
        (self.repo / "crates" / "demo" / "specs").mkdir(parents=True)
        (self.repo / "tools" / "lean" / "scripts").mkdir(parents=True)
        (self.repo / "tools" / "lean" / ".aeneas" / "backends" / "lean").mkdir(parents=True)
        for name in (
            "check_pr.sh",
            "select_formal_targets.py",
            "lean_verify_ci.py",
            "mbt_registry.py",
            "mbt_registry_fixture.py",
            "quint_full_frame.py",
        ):
            src = SCRIPTS / name
            if src.is_file():
                shutil.copy(src, self.repo / "scripts" / name)
        (self.repo / "crates" / "demo" / "specs" / "demo.qnt").write_text(
            "module demo {\n  var x: int\n  action init = x' = 0\n  action step = x' = x\n  val invariant = x == 0\n}\n",
            encoding="utf-8",
        )
        (self.repo / "quint-verify" / "demo.json").write_text(
            json.dumps(
                {
                    "spec": "crates/demo/specs/demo.qnt",
                    "main": "demo",
                    "invariant": "invariant",
                    "max_steps": 3,
                    "full_max_steps": 6,
                }
            ),
            encoding="utf-8",
        )
        (self.repo / "tools" / "lean" / "Demo.lean").write_text("theorem ok : True := trivial\n", encoding="utf-8")
        (self.repo / "tools" / "lean" / "targets").mkdir()
        (self.repo / "tools" / "lean" / "targets" / "Demo.json").write_text(
            json.dumps(
                {"rust_paths": [], "lean_paths": ["tools/lean/Demo.lean"], "axioms_file": None, "extract": None}
            ),
            encoding="utf-8",
        )
        self.bin = self.root / "bin"
        self.bin.mkdir()
        stub_core_gates(self.repo, self.bin)
        os.symlink(sys.executable, self.bin / "python3")
        self.git("init", "-b", "main")
        self.git("config", "user.email", "test@example.com")
        self.git("config", "user.name", "Test")
        self.git("add", ".")
        self.git("commit", "-m", "base")

    write = staticmethod(write_executable)

    def git(self, *args: str) -> None:
        subprocess.run(["git", "-C", str(self.repo), *args], check=True, capture_output=True)

    def run_check_pr(self) -> subprocess.CompletedProcess[str]:
        env = {
            "PATH": f"{self.bin}:/usr/bin:/bin",
            "HOME": str(self.root),
            "FRAKTOR_CHECK_PR_LOG_DIR": str(self.root / "logs"),
        }
        return subprocess.run(
            ["bash", str(self.repo / "scripts" / "check_pr.sh"), "--full"],
            cwd=self.repo,
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )

    def test_broken_qnt_in_diff_is_selected_and_fails(self) -> None:
        self.write(
            self.repo / "node_modules" / ".bin" / "quint",
            '#!/bin/sh\nfor a in "$@"; do last="$a"; done\n'
            'if grep -q "BROKEN_INVARIANT" "$last"; then echo "[violation] counterexample" >&2; exit 1; fi\n',
        )
        (self.repo / "crates" / "demo" / "specs" / "demo.qnt").write_text(
            "module demo { /* BROKEN_INVARIANT */ }\n", encoding="utf-8"
        )
        result = self.run_check_pr()
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn("counterexample", result.stdout + result.stderr)

    def test_broken_lean_type_error_in_diff_is_selected_and_fails(self) -> None:
        self.write(self.bin / "lake", "#!/bin/sh\n")
        self.write(
            self.repo / "tools" / "lean" / "scripts" / "build.sh",
            '#!/bin/sh\nif grep -q "TYPE_ERROR" "$PWD/tools/lean/Demo.lean"; then '
            'echo "error: type mismatch" >&2; exit 1; fi\n',
        )
        (self.repo / "tools" / "lean" / "Demo.lean").write_text("theorem bad : Nat := TYPE_ERROR\n", encoding="utf-8")
        result = self.run_check_pr()
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn("type mismatch", result.stdout + result.stderr)


class SelectFormalTargetsTest(unittest.TestCase):
    def test_selects_changed_quint_and_lean_targets(self) -> None:
        q = select_formal_targets.select_quint_targets(
            REPO_ROOT, {"crates/actor-testkit/bundle/specs/interface/dead_letter_warning_subscription_contract.qnt"}, run_all=False
        )
        self.assertTrue(any(item["main"] == "dead_letter_warning_subscription" for item in q))

        l_bits = select_formal_targets.select_lean_targets(
            REPO_ROOT, {"crates/actor/kernel/src/kernel/collections/frequency_sketch/bits.rs"}, run_all=False
        )
        self.assertEqual([(item["name"], item["rust_changed"]) for item in l_bits], [("FraktorBits", True)])

        l_lean_only = select_formal_targets.select_lean_targets(
            REPO_ROOT, {"tools/lean/product/FraktorBits/Proofs.lean"}, run_all=False
        )
        self.assertEqual([(item["name"], item["rust_changed"]) for item in l_lean_only], [("FraktorBits", False)])

        l_model = select_formal_targets.select_lean_targets(REPO_ROOT, {"tools/lean/product/RoundUpModel.lean"}, run_all=False)
        self.assertEqual([item["name"] for item in l_model], ["RoundUpModel"])

        l_core_time = select_formal_targets.select_lean_targets(REPO_ROOT, {"tools/lean/product/CoreTime.lean"}, run_all=False)
        self.assertEqual(
            [(item["name"], item["rust_changed"]) for item in l_core_time],
            [
                ("BoundedPushWait", False),
                ("DnsTtl", False),
                ("JournalFailureRestart", False),
                ("ReceiveTimeout", False),
                ("RestartHistory", False),
                ("RoundUp", False),
                ("TokenBucket", False),
            ],
        )

        l_shared = select_formal_targets.select_lean_targets(REPO_ROOT, {"tools/lean/lakefile.lean"}, run_all=False)
        self.assertGreaterEqual(len(l_shared), 8)
        self.assertEqual(select_formal_targets.select_lean_targets(REPO_ROOT, {"README.md"}, run_all=False), [])


if __name__ == "__main__":
    unittest.main()
