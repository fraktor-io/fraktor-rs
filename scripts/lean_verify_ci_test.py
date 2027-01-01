#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Unit tests and negative controls for scripts/lean_verify_ci.py (#2142, #2426)."""

from __future__ import annotations

import contextlib
import io
import json
import os
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest import mock

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent))
import lean_verify_ci  # noqa: E402
import lean_verify_ci_parallel  # noqa: E402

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
            self.targets, {"README.md", "crates/actor/bundle/src/lib.rs", "docs/notes.md"}, run_all=False
        )
        self.assertEqual(selected, [])

    def test_single_rust_file_selects_matching_target_only(self) -> None:
        selected = lean_verify_ci.select_targets(
            self.targets, {"crates/actor/kernel/src/kernel/collections/frequency_sketch/bits.rs"}, run_all=False
        )
        self.assertEqual([t["name"] for t in selected], ["FraktorBits"])

    def test_round_up_rust_change_selects_round_up_model_and_correspondence(self) -> None:
        selected = lean_verify_ci.select_targets(
            self.targets, {"crates/actor/kernel/src/kernel/actor/scheduler/round_up.rs"}, run_all=False
        )
        names = [t["name"] for t in selected]
        self.assertEqual(names, ["RoundUp", "RoundUpModel"])
        self.assertTrue(any(name in lean_verify_ci.CORRESPONDENCE_TARGETS for name in names))

    def test_receive_timeout_rust_change_selects_restart_history_dependents_and_receive_timeout(self) -> None:
        selected = lean_verify_ci.select_targets(
            self.targets, {"crates/actor/domain/src/receive_timeout/receive_timeout_state.rs"}, run_all=False
        )
        names = [t["name"] for t in selected]
        self.assertIn("RestartHistory", names)
        self.assertIn("ReceiveTimeout", names)
        for dependent in (
            "PermitAcquire",
            "ResizerBounds",
            "LoggerInit",
            "FatalDelivery",
            "CallingThreadLock",
            "HookOutcomeResolution",
        ):
            self.assertIn(dependent, names)

    def test_dependency_rust_change_selects_dependent_proofs(self) -> None:
        selected = lean_verify_ci.select_targets(
            self.targets, {"crates/actor/domain/src/executor/permit_acquire_decision.rs"}, run_all=False
        )
        names = [t["name"] for t in selected]
        self.assertIn("RestartHistory", names)
        self.assertIn("PermitAcquire", names)
        self.assertIn("ResizerBounds", names)
        self.assertIn("LoggerInit", names)

    def test_dependent_proof_change_selects_self_and_extracts_dependency(self) -> None:
        selected = lean_verify_ci.select_targets(
            self.targets, {"tools/lean/product/PermitAcquire/Proofs.lean"}, run_all=False
        )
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
        for path in (
            "tools/lean/lakefile.lean",
            "scripts/fetch_aeneas_release.py",
            "scripts/lean_verify_ci.py",
            "scripts/lean_verify_ci_parallel.py",
            ".github/workflows/lean-verify.yml",
        ):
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
                {
                    "rust_paths": [],
                    "lean_paths": ["tools/lean/product/TokenBucket/*"],
                    "axioms_file": None,
                    "extract": None,
                }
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
        zero_axioms = "'Foo.pure' does not depend on any axioms\n"
        self.assertEqual(lean_verify_ci.check_axioms_output(zero_axioms), [])
        self.assertNotEqual(lean_verify_ci.check_axioms_output(""), [])
        self.assertNotEqual(lean_verify_ci.check_axioms_output("'Foo.bar' depends on axioms: [propext, sorryAx]\n"), [])
        self.assertNotEqual(
            lean_verify_ci.check_axioms_output("'Foo.bar' depends on axioms: [propext, CustomAxiom]\n"), []
        )

    def test_merge_group_proves_the_selected_targets(self) -> None:
        # Negative control (#576): the verify job used to skip every merge group.
        wf = yaml.safe_load((ROOT / ".github/workflows/lean-verify.yml").read_text(encoding="utf-8"))
        jobs = wf["jobs"]
        # The Draft guard (#640) skips a Draft pull_request only.
        self.assertEqual(
            jobs["verify"]["if"],
            "needs.changes.outputs.should_run == 'true'"
            " && needs.changes.outputs.defer_schedule != 'true'"
            " && !(github.event_name == 'pull_request' && github.event.pull_request.draft)",
        )
        self.assertEqual(jobs["gate"]["needs"], ["changes", "verify"])
        self.assertNotIn("merge-group-precondition", jobs)
        self.assertNotIn("record-precondition", jobs)


OK_AXIOMS = "'T.ok' depends on axioms: [propext]\n"
TIMEOUT = 10


class WorkerCountTests(unittest.TestCase):
    def test_lean_num_threads_sets_the_budget_whatever_the_host_has(self) -> None:
        for raw, expected in (("1", 1), ("4", 4), ("20", 20)):
            with self.subTest(raw=raw):
                self.assertEqual(lean_verify_ci_parallel.thread_budget({"LEAN_NUM_THREADS": raw}, 2), expected)

    def test_without_lean_num_threads_the_budget_is_small(self) -> None:
        for cpus, expected in ((None, 1), (1, 1), (2, 2), (4, 4), (128, 4)):
            with self.subTest(cpus=cpus):
                self.assertEqual(lean_verify_ci_parallel.thread_budget({}, cpus), expected)

    def test_a_value_that_is_no_positive_integer_is_refused(self) -> None:
        for raw in ("", "0", "-1", "+2", "04", "1.5", "four", " 4", "4\n", "\u0664", "1" * 30):
            with self.subTest(raw=raw):
                with self.assertRaisesRegex(ValueError, "LEAN_NUM_THREADS must be a positive integer"):
                    lean_verify_ci_parallel.thread_budget({"LEAN_NUM_THREADS": raw}, 4)
                with self.assertRaisesRegex(ValueError, "--jobs must be a positive integer"):
                    lean_verify_ci_parallel.worker_count(4, raw, 10)

    def test_workers_are_bounded_by_the_targets_and_the_cap(self) -> None:
        cases = (
            (4, None, 220, 4),
            (4, None, 3, 3),
            (4, None, 0, 1),
            (4, "1", 220, 1),
            (4, "8", 220, 8),
            (999_999, None, 220, lean_verify_ci_parallel.MAX_JOBS),
            (4, "999999", 220, lean_verify_ci_parallel.MAX_JOBS),
        )
        for budget, jobs, tasks, expected in cases:
            with self.subTest(budget=budget, jobs=jobs, tasks=tasks):
                self.assertEqual(lean_verify_ci_parallel.worker_count(budget, jobs, tasks), expected)


class IsolatedPathsTests(unittest.TestCase):
    def test_no_two_targets_write_the_same_path(self) -> None:
        # Negative control: several targets share one llbc_name, so one directory for all would collide.
        targets = lean_verify_ci.load_targets(ROOT)
        extracted = [t for t in targets if t.get("extract")]
        llbc_names = [t["extract"]["llbc_name"] for t in extracted]
        self.assertLess(len(set(llbc_names)), len(llbc_names))

        out = Path("/out")
        written = [lean_verify_ci_parallel.llbc_path_for(out, t).parent for t in extracted]
        written += [lean_verify_ci.gen_dir_for(out, t) for t in extracted]
        written += [out / f"{t['name']}_axioms.txt" for t in targets]
        self.assertEqual(len({str(path).casefold() for path in written}), len(written))
        for path in written:
            self.assertEqual(path.parent, out)

    def test_the_llbc_file_keeps_the_name_that_aeneas_reads(self) -> None:
        target = {"name": "T", "extract": {"llbc_name": "Generated.llbc"}}
        self.assertEqual(
            lean_verify_ci_parallel.llbc_path_for(Path("/out"), target), Path("/out/llbc_T/Generated.llbc")
        )


class FakeTools:
    """Stands in for `subprocess.run`: `tool` answers (exit code, output) for a target and a program."""

    def __init__(self, tool) -> None:
        self.tool = tool
        self.lock = threading.Lock()
        self.calls: list[tuple[str, str]] = []
        self.threads: list[str | None] = []
        self.running: dict[str, int] = {}
        self.peak: dict[str, int] = {}

    def run(self, cmd: list[str], *, env=None, **_kwargs) -> subprocess.CompletedProcess:
        if cmd[:2] == ["lake", "build"]:
            program, name = "build", ",".join(cmd[2:])
        elif cmd[:3] == ["lake", "env", "lean"]:
            program, name = "lean", Path(cmd[3]).parent.name
        elif Path(cmd[0]).name == "charon":
            program, name = "charon", Path(cmd[cmd.index("--dest-file") + 1]).parent.name.removeprefix("llbc_")
        else:
            program, name = "aeneas", Path(cmd[-1]).parent.name.removeprefix("llbc_")
        with self.lock:
            self.calls.append((program, name))
            if program == "lean":
                self.threads.append(env["LEAN_NUM_THREADS"])
            self.running[program] = self.running.get(program, 0) + 1
            self.peak[program] = max(self.peak.get(program, 0), self.running[program])
        try:
            code, output = self.tool(program, name)
        finally:
            with self.lock:
                self.running[program] -= 1
        return subprocess.CompletedProcess(cmd, code, output)

    def names(self, program: str) -> list[str]:
        return sorted(name for called, name in self.calls if called == program)


class ParallelRunTests(unittest.TestCase):
    NAMES = ("A", "B", "C", "D", "E")

    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name) / "repo"
        self.out_dir = Path(tmp.name) / "out"
        for name in self.NAMES:
            extract = {"crate_dir": "crates/k", "llbc_name": "Generated.llbc", "cargo_args": ["--lib"]}
            target = {
                "rust_paths": [],
                "lean_paths": [f"tools/lean/{name}/*"],
                "axioms_file": f"{name}/Axioms.lean",
                "extract": {**extract, "generated_files": []},
            }
            write(self.root, f"tools/lean/targets/{name}.json", json.dumps(target))
            write(self.root, f"tools/lean/{name}/Axioms.lean", "")

    def run_command(self, command: str, tool, *, threads: str = "2", names=NAMES, jobs: str | None = None):
        fake = FakeTools(tool)
        argv = ["--root", str(self.root), command, "--targets-json", json.dumps(names), "--out-dir", str(self.out_dir)]
        argv += ["--aeneas-dir", str(self.root / ".aeneas")] if command == "extract" else []
        argv += ["--jobs", jobs] if jobs else []
        out, err = io.StringIO(), io.StringIO()
        with (
            mock.patch.object(subprocess, "run", fake.run),
            mock.patch.dict(os.environ, {"LEAN_NUM_THREADS": threads}),
            mock.patch("check_lean_axioms_isolation.check_all", return_value=[]),
            contextlib.redirect_stdout(out),
            contextlib.redirect_stderr(err),
        ):
            code = lean_verify_ci.main(argv)
        return code, out.getvalue(), err.getvalue(), fake

    def test_every_target_has_its_axioms_checked(self) -> None:
        def tool(program: str, name: str) -> tuple[int, str]:
            return 0, "" if program == "build" else f"'{name}.t' depends on axioms: [propext]\n"

        for threads in ("1", "3", "64"):
            with self.subTest(threads=threads):
                code, out, err, fake = self.run_command("verify-proofs", tool, threads=threads)
                self.assertEqual((code, err), (0, ""))
                self.assertEqual(fake.names("lean"), list(self.NAMES))
                self.assertEqual(out, "".join(f"'{n}.t' depends on axioms: [propext]\n" for n in self.NAMES))
                self.assertLessEqual(fake.peak["lean"], int(threads))
                for name in self.NAMES:
                    saved = (self.out_dir / f"{name}_axioms.txt").read_text(encoding="utf-8")
                    self.assertEqual(saved, f"'{name}.t' depends on axioms: [propext]\n")

    def test_the_axiom_checks_overlap_and_share_the_thread_budget(self) -> None:
        both = threading.Barrier(2)

        def tool(program: str, _name: str) -> tuple[int, str]:
            if program == "lean":
                both.wait(TIMEOUT)
            return 0, OK_AXIOMS

        code, _, err, fake = self.run_command("verify-proofs", tool, threads="8", names=("A", "B"))
        self.assertEqual((code, err), (0, ""))
        self.assertEqual(fake.threads, ["4", "4"])

    def test_failed_axiom_checks_are_all_reported_in_target_order(self) -> None:
        last_failed = threading.Event()

        def tool(program: str, name: str) -> tuple[int, str]:
            if program == "build":
                return 0, ""
            if name == "B":
                self.assertTrue(last_failed.wait(TIMEOUT))
                return 7, "B.lean: unknown constant\n"
            if name == "D":
                return 0, "'D.t' depends on axioms: [sneaky]\n"
            if name == "E":
                last_failed.set()
                return 9, "E.lean: unknown constant\n"
            return 0, OK_AXIOMS

        code, out, err, fake = self.run_command("verify-proofs", tool)
        self.assertEqual(code, 7)
        self.assertEqual(fake.names("lean"), list(self.NAMES))
        self.assertEqual(
            err.splitlines(),
            [
                "::error::B axioms check failed: lean exited with 7",
                "::error::D axioms check failed: D.t: non-standard axiom sneaky",
                "::error::E axioms check failed: lean exited with 9",
            ],
        )
        self.assertLess(out.index("B.lean: unknown constant"), out.index("'D.t' depends on axioms: [sneaky]"))
        self.assertLess(out.index("'D.t' depends on axioms: [sneaky]"), out.index("E.lean: unknown constant"))

    def test_one_target_without_an_axiom_line_fails_the_run(self) -> None:
        for silent in self.NAMES:
            with self.subTest(silent=silent):
                code, _, err, _ = self.run_command(
                    "verify-proofs", lambda _p, n, s=silent: (0, "" if n == s else OK_AXIOMS)
                )
                self.assertEqual(code, 1)
                self.assertEqual(err, f"::error::{silent} axioms check failed: no theorem axiom declarations found\n")

    def test_a_failed_build_checks_no_axioms(self) -> None:
        code, _, _, fake = self.run_command("verify-proofs", lambda _p, _n: (3, "build failed\n"))
        self.assertEqual(code, 3)
        self.assertEqual(fake.names("lean"), [])

    def test_extract_overlaps_aeneas_and_never_charon(self) -> None:
        both = threading.Barrier(2)

        def tool(program: str, _name: str) -> tuple[int, str]:
            if program == "aeneas":
                both.wait(TIMEOUT)
            else:
                time.sleep(0.02)
            return 0, ""

        code, _, err, fake = self.run_command("extract", tool, names=("A", "B", "C", "D"))
        self.assertEqual((code, err), (0, ""))
        self.assertEqual(fake.peak, {"charon": 1, "aeneas": 2})
        self.assertEqual(fake.names("charon"), ["A", "B", "C", "D"])
        self.assertEqual(fake.names("aeneas"), ["A", "B", "C", "D"])

    def test_failed_extractions_are_all_reported_in_target_order(self) -> None:
        last_failed = threading.Event()

        def tool(program: str, name: str) -> tuple[int, str]:
            if (program, name) == ("aeneas", "A"):
                self.assertTrue(last_failed.wait(TIMEOUT))
                return 2, "aeneas A broke\n"
            if (program, name) == ("charon", "C"):
                last_failed.set()
                return 101, "charon C broke\n"
            return 0, f"{program} {name}\n"

        code, out, err, fake = self.run_command("extract", tool)
        self.assertEqual(code, 1)
        self.assertEqual(err.splitlines(), ["::error::A: aeneas exited with 2", "::error::C: charon exited with 101"])
        self.assertEqual(
            out.splitlines(),
            ["charon A", "aeneas A broke", "charon B", "aeneas B", "charon C broke"]
            + ["charon D", "aeneas D", "charon E", "aeneas E"],
        )
        self.assertEqual(fake.names("charon"), list(self.NAMES))
        self.assertEqual(fake.names("aeneas"), ["A", "B", "D", "E"])

    def test_the_script_loads_without_its_sibling_modules(self) -> None:
        # lean-clean-check.yml checks out lean_verify_ci.py without lean_verify_ci_parallel.py.
        script = write(self.root, "alone/lean_verify_ci.py", Path(lean_verify_ci.__file__).read_text(encoding="utf-8"))
        cmd = [sys.executable, str(script), "--root", str(self.root), "changes", "--event", "schedule"]
        result = subprocess.run(cmd, capture_output=True, text=True, check=False)
        self.assertEqual((result.returncode, result.stderr), (0, ""))
        self.assertIn(f"targets={json.dumps(self.NAMES, separators=(',', ':'))}", result.stdout)

    def test_a_missing_program_fails_every_target(self) -> None:
        def tool(_program: str, _name: str) -> tuple[int, str]:
            raise FileNotFoundError("no charon here")

        code, out, err, _ = self.run_command("extract", tool, names=("A", "B"))
        self.assertEqual(code, 1)
        self.assertEqual(out.count("no charon here"), 2)
        self.assertEqual(err, "::error::A: charon exited with 127\n::error::B: charon exited with 127\n")

    def test_bad_settings_stop_before_any_program_runs(self) -> None:
        for command in ("extract", "verify-proofs"):
            for settings in ({"threads": "0"}, {"threads": ""}, {"jobs": "-1"}, {"names": ("A", "A")}):
                with self.subTest(command=command, settings=settings):
                    code, _, err, fake = self.run_command(command, lambda _p, _n: (0, OK_AXIOMS), **settings)
                    self.assertEqual(code, 2)
                    self.assertTrue(err.startswith("error: "), err)
                    self.assertEqual(fake.calls, [])

    def test_leaving_early_starts_no_further_target(self) -> None:
        started: list[str] = []
        release = threading.Event()

        def task(target: dict) -> tuple:
            started.append(target["name"])
            if target["name"] != "A":
                release.wait(TIMEOUT)
            return ()

        targets = [{"name": name} for name in self.NAMES]
        with self.assertRaises(KeyboardInterrupt), lean_verify_ci_parallel.map_targets(task, targets, 1) as results:
            next(results)
            threading.Timer(1, release.set).start()
            raise KeyboardInterrupt
        self.assertNotIn("E", started)


if __name__ == "__main__":
    unittest.main()
