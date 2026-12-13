#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Unit tests and negative controls for scripts/lean_verify_ci.py (#2142, #2426)."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent))
import lean_verify_ci  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent


def git(root: Path, *args: str) -> str:
    return subprocess.run(["git", "-C", str(root), *args], check=True, capture_output=True, text=True).stdout.strip()


def write(root: Path, rel: str, text: str) -> Path:
    path = root / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return path


class TargetSelectionTests(unittest.TestCase):
    def setUp(self) -> None:
        self.targets = lean_verify_ci.load_targets(ROOT)
        self.all_names = [t["name"] for t in self.targets]

    def test_unrelated_files_skip_all_targets(self) -> None:
        selected = lean_verify_ci.select_targets(
            self.targets, {"README.md", "crates/fraktor-actor/src/lib.rs", "docs/notes.md"}, run_all=False
        )
        self.assertEqual(selected, [])

    def test_single_rust_file_selects_matching_target_only(self) -> None:
        selected = lean_verify_ci.select_targets(
            self.targets, {"crates/fraktor-actor-kernel/src/kernel/collections/frequency_sketch/bits.rs"}, run_all=False
        )
        self.assertEqual([t["name"] for t in selected], ["FraktorBits"])

    def test_receive_timeout_rust_change_selects_restart_history_dependents_and_receive_timeout(self) -> None:
        selected = lean_verify_ci.select_targets(
            self.targets,
            {"crates/fraktor-actor-kernel-domain/src/receive_timeout/receive_timeout_state.rs"},
            run_all=False,
        )
        names = [t["name"] for t in selected]
        self.assertIn("RestartHistory", names)
        self.assertIn("ReceiveTimeout", names)
        for dependent in (
            "PermitAcquire",
            "ResizerBounds",
            "LoggerInit",
            "TerminationSettle",
            "FatalDelivery",
            "CallingThreadLock",
            "HookOutcomeResolution",
        ):
            self.assertIn(dependent, names)

    def test_dependency_rust_change_selects_dependent_proofs(self) -> None:
        selected = lean_verify_ci.select_targets(
            self.targets, {"crates/fraktor-actor-kernel-domain/src/executor/permit_acquire_decision.rs"}, run_all=False
        )
        names = [t["name"] for t in selected]
        self.assertIn("RestartHistory", names)
        self.assertIn("PermitAcquire", names)
        self.assertIn("ResizerBounds", names)
        self.assertIn("LoggerInit", names)

    def test_dependent_proof_change_selects_self_and_extracts_dependency(self) -> None:
        selected = lean_verify_ci.select_targets(self.targets, {"tools/lean/PermitAcquire/Proofs.lean"}, run_all=False)
        self.assertEqual([t["name"] for t in selected], ["PermitAcquire"])
        extract_targets = lean_verify_ci.resolve_extract_targets(self.targets, ["PermitAcquire"])
        self.assertEqual([t["name"] for t in extract_targets], ["PermitAcquire", "RestartHistory"])

    def test_target_file_selects_that_target_only(self) -> None:
        selected = lean_verify_ci.select_targets(self.targets, {"tools/lean/targets/TokenBucket.json"}, run_all=False)
        self.assertEqual([t["name"] for t in selected], ["TokenBucket"])

    def test_targets_are_sorted_by_file_name(self) -> None:
        self.assertEqual(self.all_names, sorted(self.all_names))
        self.assertIn("SynCheck", self.all_names)

    def test_shared_lean_path_selects_all_targets(self) -> None:
        for path in ("tools/lean/lakefile.lean", "scripts/lean_verify_ci.py", ".github/workflows/lean-verify.yml"):
            with self.subTest(path=path):
                selected = lean_verify_ci.select_targets(self.targets, {path}, run_all=False)
                self.assertEqual([t["name"] for t in selected], self.all_names)

    def test_run_all_selects_all_targets(self) -> None:
        selected = lean_verify_ci.select_targets(self.targets, set(), run_all=True)
        self.assertEqual([t["name"] for t in selected], self.all_names)

    def test_target_file_naming_itself_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            body = {"rust_paths": [], "lean_paths": ["tools/lean/T/*"], "axioms_file": None, "extract": None}
            write(root, "tools/lean/targets/T.json", json.dumps({**body, "name": "T", "lake_target": "T"}))
            with self.assertRaisesRegex(ValueError, "unknown keys \\['lake_target', 'name'\\]"):
                lean_verify_ci.load_targets(root)
            write(root, "tools/lean/targets/T.json", json.dumps(body))
            self.assertEqual([t["name"] for t in lean_verify_ci.load_targets(root)], ["T"])

    def test_invalid_json_returns_non_zero(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            write(root, "tools/lean/targets/T.json", "{not-json")
            result = subprocess.run(
                [
                    sys.executable,
                    str(ROOT / "scripts/lean_verify_ci.py"),
                    "--root",
                    str(root),
                    "changes",
                    "--event",
                    "schedule",
                ],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("failed to read", result.stderr)


class CommandGenerationTests(unittest.TestCase):
    def setUp(self) -> None:
        self.by_name = {t["name"]: t for t in lean_verify_ci.load_targets(ROOT)}

    def test_charon_and_aeneas_commands_for_receive_timeout(self) -> None:
        target = self.by_name["ReceiveTimeout"]
        charon_cmd = lean_verify_ci.build_charon_command(Path("/bin/charon"), target, Path("/out/ReceiveTimeout.llbc"))
        self.assertIn("--preset=aeneas", charon_cmd)
        self.assertTrue(any(arg.startswith("--start-from=crate::receive_timeout::") for arg in charon_cmd))
        self.assertIn("--rustc-arg=--cap-lints=warn", charon_cmd)
        self.assertEqual(charon_cmd[-4:], ["--dest-file", "/out/ReceiveTimeout.llbc", "--", "--lib"])

        aeneas_cmd = lean_verify_ci.build_aeneas_command(
            Path("/bin/aeneas"), target, Path("/out/ReceiveTimeout.llbc"), Path("/out/gen_ReceiveTimeout")
        )
        self.assertEqual(
            aeneas_cmd,
            [
                "/bin/aeneas",
                "-backend",
                "lean",
                "-no-progress-bar",
                "-split-files",
                "-dest",
                "/out/gen_ReceiveTimeout",
                "/out/ReceiveTimeout.llbc",
            ],
        )

    def test_charon_command_without_start_from_or_cap_lints(self) -> None:
        target = self.by_name["SynCheck"]
        charon_cmd = lean_verify_ci.build_charon_command(Path("/bin/charon"), target, Path("/out/Judge.llbc"))
        self.assertFalse(any(arg.startswith("--start-from=") for arg in charon_cmd))
        self.assertNotIn("--rustc-arg=--cap-lints=warn", charon_cmd)
        aeneas_cmd = lean_verify_ci.build_aeneas_command(
            Path("/bin/aeneas"), target, Path("/out/Judge.llbc"), Path("/out/gen_SynCheck")
        )
        self.assertIn("-all-computable", aeneas_cmd)
        self.assertIn("-loops-to-rec", aeneas_cmd)


class GitEventsTests(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        git(self.root, "init", "-q", "-b", "main")
        git(self.root, "config", "user.email", "test@example.invalid")
        git(self.root, "config", "user.name", "test")
        for name, rust in (("FraktorBits", "bits"), ("RoundUp", "round_up")):
            write(
                self.root,
                f"tools/lean/targets/{name}.json",
                json.dumps(
                    {
                        "rust_paths": [f"crates/k/{rust}.rs"],
                        "lean_paths": [f"tools/lean/{name}/*"],
                        "axioms_file": None,
                        "extract": None,
                    }
                ),
            )
        write(self.root, "crates/k/bits.rs", "fn a() {}\n")
        write(self.root, "README.md", "init\n")
        git(self.root, "add", "-A")
        git(self.root, "commit", "-qm", "base")
        self.stale_base = git(self.root, "rev-parse", "HEAD")
        git(self.root, "checkout", "-q", "-b", "pr")

    def merge_into_moved_main(self) -> str:
        git(self.root, "checkout", "-q", "main")
        write(self.root, "crates/k/bits.rs", "fn a() { /* main moved */ }\n")
        git(self.root, "add", "-A")
        git(self.root, "commit", "-qm", "main changes bits.rs")
        main_sha = git(self.root, "rev-parse", "HEAD")
        git(self.root, "merge", "-q", "--no-ff", "-m", "merge pr", "pr")
        return main_sha

    def run_changes(self, *args: str) -> dict[str, str]:
        with tempfile.TemporaryDirectory() as tmp:
            gh_out = Path(tmp) / "gh_output.txt"
            res = subprocess.run(
                [
                    sys.executable,
                    str(ROOT / "scripts/lean_verify_ci.py"),
                    "--root",
                    str(self.root),
                    "changes",
                    *args,
                    "--github-output",
                    str(gh_out),
                ],
                capture_output=True,
                text=True,
                check=True,
            )
            self.assertEqual(res.returncode, 0)
            return dict(line.split("=", 1) for line in gh_out.read_text(encoding="utf-8").splitlines())

    def test_pr_without_lean_changes_skips_even_when_main_changed_lean(self) -> None:
        write(self.root, "README.md", "pr doc edit\n")
        git(self.root, "add", "-A")
        git(self.root, "commit", "-qm", "pr doc")
        main_sha = self.merge_into_moved_main()
        out = self.run_changes("--event", "pull_request")
        self.assertEqual(out["base"], main_sha)
        self.assertEqual(out["should_run"], "false")
        self.assertEqual(out["targets"], "[]")

    def test_merge_group_uses_base_sha_only(self) -> None:
        write(self.root, "README.md", "pr doc edit\n")
        git(self.root, "add", "-A")
        git(self.root, "commit", "-qm", "pr doc")
        main_sha = self.merge_into_moved_main()
        out_clean = self.run_changes("--event", "merge_group", "--merge-group-base", main_sha)
        self.assertEqual(out_clean["should_run"], "false")
        out_batch = self.run_changes("--event", "merge_group", "--merge-group-base", self.stale_base)
        self.assertEqual(out_batch["should_run"], "true")
        self.assertEqual(json.loads(out_batch["targets"]), ["FraktorBits"])

    def test_pr_adding_a_target_file_selects_only_the_new_target(self) -> None:
        write(
            self.root,
            "tools/lean/targets/TokenBucket.json",
            json.dumps(
                {"rust_paths": [], "lean_paths": ["tools/lean/TokenBucket/*"], "axioms_file": None, "extract": None}
            ),
        )
        git(self.root, "add", "-A")
        git(self.root, "commit", "-qm", "pr adds a target")
        self.merge_into_moved_main()
        out = self.run_changes("--event", "pull_request")
        self.assertEqual(json.loads(out["targets"]), ["TokenBucket"])

    def test_merge_group_missing_base_fails(self) -> None:
        res = subprocess.run(
            [
                sys.executable,
                str(ROOT / "scripts/lean_verify_ci.py"),
                "--root",
                str(self.root),
                "changes",
                "--event",
                "merge_group",
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertNotEqual(res.returncode, 0)


class DiffSyncAxiomsAndGateTests(unittest.TestCase):
    def test_diff_and_sync_skip_templates_and_preserve_mtime(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "repo"
            out_dir = Path(tmp) / "out"
            write(root, "tools/lean/T/Funs.lean", "def f := 1\n")
            write(root, "tools/lean/T/TypesExternal_Template.lean", "old template\n")
            write(out_dir, "gen_T/Funs.lean", "def f := 1\n")
            write(out_dir, "gen_T/TypesExternal_Template.lean", "new template\n")
            target = {
                "name": "T",
                "extract": {
                    "generated_files": [
                        {"generated": "Funs.lean", "committed": "tools/lean/T/Funs.lean"},
                        {
                            "generated": "TypesExternal_Template.lean",
                            "committed": "tools/lean/T/TypesExternal_Template.lean",
                        },
                    ]
                },
            }
            diff_file = out_dir / "generated.diff"
            self.assertTrue(lean_verify_ci.diff_targets(root, [target], out_dir, diff_file))
            self.assertIn("new template", diff_file.read_text(encoding="utf-8"))

            funs = root / "tools/lean/T/Funs.lean"
            before_mtime = funs.stat().st_mtime_ns
            time.sleep(0.01)
            copied = lean_verify_ci.sync_generated(root, [target], out_dir)
            self.assertEqual(copied, [])
            self.assertEqual(funs.stat().st_mtime_ns, before_mtime)
            self.assertEqual(
                (root / "tools/lean/T/TypesExternal_Template.lean").read_text(encoding="utf-8"), "old template\n"
            )

            write(out_dir, "gen_T/Funs.lean", "def f := 2\n")
            copied2 = lean_verify_ci.sync_generated(root, [target], out_dir)
            self.assertEqual(copied2, ["tools/lean/T/Funs.lean"])
            self.assertEqual(funs.read_text(encoding="utf-8"), "def f := 2\n")

    def test_check_axioms_output(self) -> None:
        ok = "'Foo.bar' depends on axioms: [propext, Classical.choice, Quot.sound]\n"
        self.assertEqual(lean_verify_ci.check_axioms_output(ok), [])
        self.assertNotEqual(lean_verify_ci.check_axioms_output(""), [])
        self.assertNotEqual(lean_verify_ci.check_axioms_output("'Foo.bar' depends on axioms: [propext, sorryAx]\n"), [])
        self.assertNotEqual(
            lean_verify_ci.check_axioms_output("'Foo.bar' depends on axioms: [propext, CustomAxiom]\n"), []
        )

    def test_gate_step_semantics(self) -> None:
        wf = yaml.safe_load((ROOT / ".github/workflows/lean-verify.yml").read_text(encoding="utf-8"))
        script = wf["jobs"]["gate"]["steps"][0]["run"]

        def run_gate(
            changes: str,
            should_run: str,
            verify: str,
            *,
            event: str = "pull_request",
            same_repo: str = "true",
            record: str = "success",
            precondition: str = "skipped",
        ) -> int:
            env = {
                **os.environ,
                "EVENT": event,
                "CHANGES_RESULT": changes,
                "SHOULD_RUN": should_run,
                "SAME_REPO": same_repo,
                "VERIFY_RESULT": verify,
                "RECORD_RESULT": record,
                "PRECONDITION_RESULT": precondition,
            }
            return subprocess.run(["bash", "-c", script], env=env, capture_output=True, check=False).returncode

        self.assertEqual(run_gate("success", "false", "skipped", record="skipped"), 0)
        self.assertEqual(run_gate("success", "true", "success", record="success"), 0)
        self.assertEqual(run_gate("success", "true", "success", same_repo="false", record="skipped"), 0)
        self.assertNotEqual(run_gate("success", "true", "success", record="failure"), 0)
        self.assertNotEqual(run_gate("success", "true", "success", record="skipped"), 0)
        self.assertNotEqual(run_gate("success", "true", "failure", record="skipped"), 0)
        self.assertNotEqual(run_gate("success", "true", "cancelled", record="skipped"), 0)
        self.assertNotEqual(run_gate("success", "true", "skipped", record="skipped"), 0)
        self.assertNotEqual(run_gate("failure", "false", "skipped", record="skipped"), 0)
        # merge_group gate semantics (#2718)
        self.assertEqual(
            run_gate("success", "false", "skipped", event="merge_group", record="skipped", precondition="skipped"), 0
        )
        self.assertEqual(
            run_gate("success", "true", "skipped", event="merge_group", record="skipped", precondition="success"), 0
        )
        self.assertNotEqual(
            run_gate("success", "true", "skipped", event="merge_group", record="skipped", precondition="failure"), 0
        )
        self.assertNotEqual(
            run_gate("success", "true", "skipped", event="merge_group", record="skipped", precondition="cancelled"), 0
        )
        self.assertNotEqual(
            run_gate("success", "true", "skipped", event="merge_group", record="skipped", precondition="skipped"), 0
        )
        self.assertNotEqual(
            run_gate("success", "", "skipped", event="merge_group", record="skipped", precondition="skipped"), 0
        )


if __name__ == "__main__":
    unittest.main()
