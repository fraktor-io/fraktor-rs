#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Unit tests and negative controls for scripts/lean_clean_check.py (#1998, #2094)."""

from __future__ import annotations

import concurrent.futures
import io
import json
import os
import resource
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest import mock

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent))
import lean_clean_check
import lean_clean_check_runner
import lean_verify_ci

ROOT = Path(__file__).resolve().parent.parent


def _write(root: Path, rel: str, text: str) -> Path:
    path = root / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return path


class AeneasPinsTests(unittest.TestCase):
    def test_loads_pins_from_real_lean_verify_workflow(self) -> None:
        pins = lean_clean_check.load_aeneas_pins(ROOT / lean_clean_check.LEAN_VERIFY_WORKFLOW)
        self.assertEqual(set(pins), set(lean_clean_check.REQUIRED_AENEAS_PINS))
        for key, value in pins.items():
            self.assertTrue(value, f"{key} must be non-empty")

    def test_rejects_missing_pin(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            wf = _write(Path(tmp), "lean-verify.yml", "env:\n  AENEAS_RELEASE_TAG: v1\n")
            with self.assertRaisesRegex(ValueError, "missing or empty env.AENEAS_SHA256"):
                lean_clean_check.load_aeneas_pins(wf)

    def test_rejects_missing_ghcr_pin(self) -> None:
        pins = lean_clean_check.load_aeneas_pins(ROOT / lean_clean_check.LEAN_VERIFY_WORKFLOW)
        for key in ("AENEAS_GHCR_REPO", "AENEAS_GHCR_MANIFEST_DIGEST"):
            with self.subTest(key), tempfile.TemporaryDirectory() as tmp:
                env = {name: value for name, value in pins.items() if name != key}
                wf = _write(Path(tmp), "lean-verify.yml", yaml.safe_dump({"env": env}))
                with self.assertRaisesRegex(ValueError, f"missing or empty env.{key}$"):
                    lean_clean_check.load_aeneas_pins(wf)


class TargetRootCollectionTests(unittest.TestCase):
    def test_collects_all_registered_roots_including_non_default(self) -> None:
        targets = lean_verify_ci.load_targets(ROOT)
        roots = lean_clean_check.collect_root_modules(targets)
        self.assertEqual(roots, sorted(set(roots)))
        self.assertIn("RoundUpModel", roots)
        self.assertIn("BoundedPushWait.Axioms", roots)
        self.assertIn("CatchUpTickBudget.Proofs", roots)
        self.assertGreaterEqual(len(roots), len(targets))

    def test_collects_project_modules_from_repo_and_src_dirs_excluding_external_packages(self) -> None:
        targets = lean_verify_ci.load_targets(ROOT)
        modules = lean_clean_check.collect_project_modules(targets, ROOT / "tools/lean")
        self.assertEqual(modules, sorted(set(modules)))
        self.assertIn("CoreTime", modules)
        self.assertIn("SynCheck.Judge", modules)
        self.assertIn("LedgerDomain.Spec", modules)
        self.assertNotIn("lakefile", modules)
        self.assertFalse(any(m.startswith(("Mathlib", "Aeneas")) for m in modules))
        self.assertFalse(any(m.startswith(("syn-check.", "ledger-domain.")) for m in modules))

    def test_collect_project_modules_includes_shared_helpers_and_skips_hidden_packages(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            lean_dir = Path(tmp) / "tools" / "lean"
            _write(lean_dir, "lakefile.lean", "-- lakefile\n")
            _write(lean_dir, "Alpha.lean", "import Shared.Lemmas\n")
            _write(lean_dir, "Shared/Lemmas.lean", "theorem ok : True := trivial\n")
            _write(lean_dir, "custom-src/CustomLib/Extra.lean", "theorem ok : True := trivial\n")
            _write(lean_dir, ".lake/packages/mathlib/Mathlib/Basic.lean", "-- external\n")
            _write(lean_dir, ".aeneas/backends/lean/Aeneas/Std.lean", "-- external\n")
            targets = [{"name": "Alpha", "roots": ["Alpha"]}, {"name": "CustomLib", "src_dir": "custom-src"}]
            modules = lean_clean_check.collect_project_modules(targets, lean_dir)
            self.assertEqual(modules, ["Alpha", "CustomLib", "CustomLib.Extra", "Shared.Lemmas"])


class ShardPartitionTests(unittest.TestCase):
    def test_parse_shard_accepts_valid_specs(self) -> None:
        for raw, expected_index, expected_total in (("1/1", 1, 1), ("1/6", 1, 6), ("6/6", 6, 6), ("10/12", 10, 12)):
            spec = lean_clean_check.parse_shard(raw)
            self.assertEqual((spec.index, spec.total, spec.label), (expected_index, expected_total, raw))

    def test_parse_shard_rejects_invalid_specs(self) -> None:
        invalid = (
            "",
            "1",
            "1/2/3",
            "0/6",
            "7/6",
            "1/0",
            "0/0",
            "-1/6",
            "1/-6",
            "+1/6",
            "01/6",
            "1/06",
            " 1/6",
            "1/6 ",
            "a/6",
            "1/b",
            "١/٦",
        )
        for raw in invalid:
            with self.subTest(raw=raw), self.assertRaises(ValueError):
                lean_clean_check.parse_shard(raw)

    def test_partitions_real_registered_targets_with_zero_gaps_zero_overlaps_and_balance(self) -> None:
        targets = lean_verify_ci.load_targets(ROOT)
        reversed_targets = list(reversed(targets))
        expected_names = {target["name"] for target in targets}
        for total in (1, 4, 6, 8):
            with self.subTest(total=total):
                seen: set[str] = set()
                sizes: list[int] = []
                for index in range(1, total + 1):
                    spec = lean_clean_check.ShardSpec(index=index, total=total)
                    shard = lean_clean_check.select_shard_targets(targets, spec)
                    rev_shard = lean_clean_check.select_shard_targets(reversed_targets, spec)
                    self.assertEqual([t["name"] for t in shard], [t["name"] for t in rev_shard])
                    shard_names = {t["name"] for t in shard}
                    self.assertEqual(seen & shard_names, set(), f"overlap detected in shard {spec.label}")
                    seen |= shard_names
                    sizes.append(len(shard))
                self.assertEqual(seen, expected_names)
                self.assertEqual(sum(sizes), len(targets))
                self.assertLessEqual(max(sizes) - min(sizes), 1)

    def test_partition_handles_more_shards_than_targets(self) -> None:
        targets = [{"name": "Beta"}, {"name": "Alpha"}]
        shards = [
            lean_clean_check.select_shard_targets(targets, lean_clean_check.ShardSpec(index=i, total=4))
            for i in range(1, 5)
        ]
        self.assertEqual([[t["name"] for t in shard] for shard in shards], [["Alpha"], ["Beta"], [], []])


class CleanBuildDirTests(unittest.TestCase):
    def test_removes_existing_lake_build_dir_and_tolerates_missing(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            lean_dir = Path(tmp) / "tools" / "lean"
            stale = _write(lean_dir, ".lake/build/lib/Foo.olean", "stale")
            self.assertTrue(stale.exists())
            lean_clean_check.ensure_clean_build_dir(lean_dir)
            self.assertFalse((lean_dir / ".lake" / "build").exists())
            lean_clean_check.ensure_clean_build_dir(lean_dir)


class ExitCodeDiagnosticsTests(unittest.TestCase):
    def test_describes_and_normalizes_exit_codes_and_signals(self) -> None:
        self.assertEqual(lean_clean_check.normalize_exit_code(0), 0)
        self.assertEqual(lean_clean_check.describe_exit_code(0), "exit code 0")
        self.assertEqual(lean_clean_check.normalize_exit_code(1), 1)
        self.assertEqual(lean_clean_check.describe_exit_code(1), "exit code 1")
        self.assertEqual(lean_clean_check.normalize_exit_code(139), 139)
        self.assertEqual(lean_clean_check.describe_exit_code(139), "exit code 139 (SIGSEGV)")
        self.assertEqual(lean_clean_check.normalize_exit_code(-signal.SIGSEGV), 139)
        self.assertEqual(lean_clean_check.describe_exit_code(-signal.SIGSEGV), "signal 11 (SIGSEGV, exit code 139)")
        self.assertEqual(lean_clean_check.normalize_exit_code(-signal.SIGKILL), 137)
        self.assertEqual(lean_clean_check.describe_exit_code(-signal.SIGKILL), "signal 9 (SIGKILL, exit code 137)")


class StackLimitTests(unittest.TestCase):
    def test_raises_soft_limit_to_finite_target_when_hard_is_unlimited(self) -> None:
        with (
            mock.patch.object(resource, "getrlimit", return_value=(8 * 1024 * 1024, resource.RLIM_INFINITY)),
            mock.patch.object(resource, "setrlimit") as setrlimit_mock,
        ):
            lean_clean_check.raise_stack_limit(64 * 1024 * 1024)
        setrlimit_mock.assert_called_once_with(resource.RLIMIT_STACK, (64 * 1024 * 1024, resource.RLIM_INFINITY))

    def test_clamps_soft_limit_to_finite_hard_limit(self) -> None:
        with (
            mock.patch.object(resource, "getrlimit", return_value=(8 * 1024 * 1024, 32 * 1024 * 1024)),
            mock.patch.object(resource, "setrlimit") as setrlimit_mock,
        ):
            lean_clean_check.raise_stack_limit(64 * 1024 * 1024)
        setrlimit_mock.assert_called_once_with(resource.RLIMIT_STACK, (32 * 1024 * 1024, 32 * 1024 * 1024))

    def test_keeps_existing_soft_limit_when_already_at_or_above_target(self) -> None:
        for current_soft in (64 * 1024 * 1024, resource.RLIM_INFINITY):
            with (
                mock.patch.object(resource, "getrlimit", return_value=(current_soft, resource.RLIM_INFINITY)),
                mock.patch.object(resource, "setrlimit") as setrlimit_mock,
            ):
                lean_clean_check.raise_stack_limit(64 * 1024 * 1024)
            setrlimit_mock.assert_not_called()

    def test_ignores_oserror_when_setrlimit_is_disallowed(self) -> None:
        with (
            mock.patch.object(resource, "getrlimit", return_value=(8 * 1024 * 1024, resource.RLIM_INFINITY)),
            mock.patch.object(resource, "setrlimit", side_effect=OSError("operation not permitted")),
        ):
            lean_clean_check.raise_stack_limit(64 * 1024 * 1024)


def _make_fake_popen(calls: list[list[str]], queue: list[tuple[int, str | bytes]], audit_configs: list[dict]):
    class FakePopen:
        def __init__(self, cmd: list[str], **kwargs):
            calls.append(cmd)
            if len(cmd) >= 5 and Path(cmd[0]).name == "lean" and cmd[1] == "--run":
                cfg = json.loads(Path(cmd[3]).read_text(encoding="utf-8"))
                audit_configs.append(cfg)
                Path(cmd[4]).write_text(f"{cfg['target']}.ok\n", encoding="utf-8")
            self._rc, payload = queue.pop(0)
            self.returncode = self._rc
            stdout_arg = kwargs.get("stdout")
            if hasattr(stdout_arg, "write") and isinstance(payload, bytes):
                stdout_arg.write(payload)
                self.stdout = None
                self.stderr = io.StringIO("")
            else:
                text = payload.decode("utf-8") if isinstance(payload, bytes) else payload
                self.stdout = io.StringIO(text)
                self.stderr = io.StringIO("")

        def communicate(self) -> tuple[str, str]:
            return (self.stdout.read() if self.stdout else ""), (self.stderr.read() if self.stderr else "")

        def wait(self) -> int:
            return self._rc

        def __enter__(self):
            return self

        def __exit__(self, *args) -> None:
            return None

    return FakePopen


class CleanVerifyFlowTests(unittest.TestCase):
    def _make_repo(self, root: Path) -> None:
        _write(
            root,
            "tools/lean/targets/Alpha.json",
            json.dumps(
                {
                    "rust_paths": [],
                    "lean_paths": ["tools/lean/Alpha/*"],
                    "axioms_file": "Alpha/Axioms.lean",
                    "extract": None,
                }
            ),
        )
        _write(
            root,
            "tools/lean/targets/Beta.json",
            json.dumps(
                {
                    "rust_paths": [],
                    "lean_paths": ["tools/lean/Beta/*"],
                    "axioms_file": None,
                    "roots": ["Beta.Types", "Beta.Proofs"],
                    "extract": None,
                }
            ),
        )
        _write(root, "tools/lean/Shared/Lemmas.lean", "theorem helper : True := trivial\n")
        _write(root, "tools/lean/.lake/packages/mathlib/Mathlib/Basic.lean", "-- external\n")
        _write(root, "tools/lean/.lake/build/lib/Alpha.olean", "stale-cache")

    def _run_with_fake_subproc(
        self, root: Path, responses: list[tuple[int, str | bytes]], extra_args: list[str] | None = None
    ) -> tuple[int, list[list[str]], Path, list[dict], str]:
        calls: list[list[str]] = []
        audit_configs: list[dict] = []
        out_dir = root / "out"
        summary = root / "summary.md"
        stderr_buf = io.StringIO()
        fake_popen = _make_fake_popen(calls, list(responses), audit_configs)
        argv = [
            "--root",
            str(root),
            "clean-verify",
            "--out-dir",
            str(out_dir),
            "--timeout-minutes",
            "120",
            "--jobs",
            "1",
            "--github-step-summary",
            str(summary),
            *(extra_args or []),
        ]
        with (
            mock.patch.object(subprocess, "Popen", side_effect=fake_popen),
            mock.patch.object(lean_clean_check, "raise_stack_limit"),
            mock.patch.object(lean_clean_check_runner, "resolve_lake_env", return_value={"PATH": ""}),
            redirect_stderr(stderr_buf),
        ):
            rc = lean_clean_check.main(argv)
        return rc, calls, summary, audit_configs, stderr_buf.getvalue()

    def test_happy_path_runs_per_target_audit_export_and_all_three_kernels(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._make_repo(root)
            rc, calls, summary, audit_configs, _ = self._run_with_fake_subproc(
                root,
                [
                    (0, "Build completed successfully.\n"),
                    (0, "'Alpha.ok' depends on axioms: [propext, Classical.choice, Quot.sound]\n"),
                    (0, "axiom-audit(Alpha): verified 1 theorems across 2 modules (1 project decls)\n"),
                    (0, b'{"meta":{}}\n'),
                    (0, "Lean default kernel accepts the solution\n"),
                    (0, "con-leche: accepted 42 declarations (--verified)\n"),
                    (0, "con-ron: accepted 42 declarations (--verified)\n"),
                    (0, "axiom-audit(Beta): verified 1 theorems across 2 modules (1 project decls)\n"),
                    (0, b'{"meta":{}}\n'),
                    (0, "Lean default kernel accepts the solution\n"),
                    (0, "con-leche: accepted 18 declarations (--verified)\n"),
                    (0, "con-ron: accepted 18 declarations (--verified)\n"),
                ],
            )
            self.assertEqual(rc, 0)
            self.assertFalse((root / "tools/lean/.lake/build").exists())
            self.assertEqual(list((root / "out").glob("*.ndjson")), [])
            self.assertEqual(calls[0], ["lake", "-R", "build", "Alpha", "Beta"])
            self.assertEqual(calls[1], ["lean", "Alpha/Axioms.lean"])
            self.assertEqual(calls[2][:2], ["lean", "--run"])
            self.assertEqual(calls[3], ["leanexport", "Alpha", "--", "Alpha.ok"])
            self.assertEqual(calls[4][:2], ["leanchecker", "--from-export"])
            self.assertEqual(calls[5][:3], ["con-leche", "--verified", "--jobs=1"])
            self.assertEqual(calls[6][:3], ["con-ron", "--verified", "--jobs=1"])
            self.assertEqual(calls[7][:2], ["lean", "--run"])
            self.assertEqual(calls[8], ["leanexport", "Beta.Types", "Beta.Proofs", "--", "Beta.ok"])
            self.assertEqual(calls[9][:2], ["leanchecker", "--from-export"])
            self.assertEqual(calls[10][:3], ["con-leche", "--verified", "--jobs=1"])
            self.assertEqual(calls[11][:3], ["con-ron", "--verified", "--jobs=1"])
            checker_log = (root / "out/leanchecker.log").read_text(encoding="utf-8")
            self.assertIn("leanchecker --from-export Alpha", checker_log)
            self.assertIn("leanchecker --from-export Beta", checker_log)
            self.assertIn("con-leche --verified Alpha", (root / "out/con_leche.log").read_text(encoding="utf-8"))
            self.assertIn("con-ron --verified Beta", (root / "out/con_ron.log").read_text(encoding="utf-8"))
            self.assertEqual([cfg["target"] for cfg in audit_configs], ["Alpha", "Beta"])
            self.assertIn("Shared.Lemmas", audit_configs[0]["project_modules"])
            self.assertFalse(any("Mathlib" in mod for mod in audit_configs[0]["project_modules"]))
            text = summary.read_text(encoding="utf-8")
            self.assertIn("PASSED", text)
            self.assertIn("Timeout budget**: 120 min", text)

    def test_fails_when_build_reports_sorry(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._make_repo(root)
            rc, calls, summary, _, _ = self._run_with_fake_subproc(root, [(0, "warning: declaration uses 'sorry'\n")])
            self.assertEqual(rc, 1)
            self.assertEqual(len(calls), 1)
            self.assertIn("FAILED (build)", summary.read_text(encoding="utf-8"))

    def test_fails_when_leanchecker_rejects_export_and_cleans_ndjson(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._make_repo(root)
            rc, calls, summary, _, stderr_out = self._run_with_fake_subproc(
                root,
                [
                    (0, "Build completed successfully.\n"),
                    (0, "'Alpha.ok' depends on axioms: [propext]\n"),
                    (0, "axiom-audit(Alpha): ok\n"),
                    (0, b'{"meta":{}}\n'),
                    (1, "Lean default kernel rejects the solution: bad proof\n"),
                ],
            )
            self.assertEqual(rc, 1)
            self.assertEqual(len(calls), 5)
            self.assertEqual(list((root / "out").glob("*.ndjson")), [])
            self.assertIn("leanchecker --from-export (Alpha)", stderr_out)
            self.assertIn("exit code 1", stderr_out)
            checker_log = (root / "out/leanchecker.log").read_text(encoding="utf-8")
            self.assertIn("Lean default kernel rejects the solution", checker_log)
            self.assertIn("FAILED (leanchecker)", summary.read_text(encoding="utf-8"))

    def test_fails_closed_with_sigsegv_exit_139_and_negative_signal_diagnostics(self) -> None:
        for bad_rc, expected_text in ((139, "exit code 139 (SIGSEGV)"), (-signal.SIGSEGV, "signal 11 (SIGSEGV")):
            with tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                self._make_repo(root)
                rc, _, summary, _, stderr_out = self._run_with_fake_subproc(
                    root,
                    [
                        (0, "Build completed successfully.\n"),
                        (0, "'Alpha.ok' depends on axioms: [propext]\n"),
                        (0, "axiom-audit(Alpha): ok\n"),
                        (0, b'{"meta":{}}\n'),
                        (bad_rc, "partial progress\n"),
                    ],
                )
                self.assertEqual(rc, 139)
                self.assertEqual(list((root / "out").glob("*.ndjson")), [])
                self.assertIn(expected_text, stderr_out)
                checker_log = (root / "out/leanchecker.log").read_text(encoding="utf-8")
                self.assertIn("partial progress", checker_log)
                self.assertIn(expected_text, checker_log)
                self.assertIn("FAILED (leanchecker)", summary.read_text(encoding="utf-8"))

    def test_streams_output_before_process_exits(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            log_path = root / "stream.log"
            observed_mid_run: list[str] = []

            class MidRunCheckStream:
                def __init__(self) -> None:
                    self._lines = iter(["line one\n", "line two\n"])

                def __iter__(self):
                    return self

                def __next__(self) -> str:
                    line = next(self._lines)
                    if line == "line two\n":
                        observed_mid_run.append(log_path.read_text(encoding="utf-8"))
                    return line

            class StreamingFakePopen:
                def __init__(self, *args, **kwargs) -> None:
                    self.stdout = MidRunCheckStream()

                def wait(self) -> int:
                    return 0

                def __enter__(self):
                    return self

                def __exit__(self, *args) -> None:
                    return None

            with mock.patch.object(subprocess, "Popen", side_effect=StreamingFakePopen):
                rc, captured, _ = lean_clean_check_runner.run_logged(
                    ["fake"], root, {}, lean_clean_check.LogSink(log_path, header="=== header ===\n")
                )
            self.assertEqual(rc, 0)
            self.assertEqual(captured, "line one\nline two\n")
            self.assertEqual(observed_mid_run, ["=== header ===\nline one\n"])
            self.assertEqual(log_path.read_text(encoding="utf-8"), "=== header ===\nline one\nline two\n")

    def test_parallel_failure_cancels_pending_targets_without_cancelled_error(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            ctx = lean_clean_check.VerifyContext(root, {}, root, [], root / "audit.lean", threading.Lock())
            targets = [{"name": f"T{i}"} for i in range(6)]
            submitted: list[concurrent.futures.Future] = []

            class NotifyingFuture(concurrent.futures.Future):
                def cancel(self) -> bool:
                    cancelled = super().cancel()
                    if cancelled:
                        self.set_running_or_notify_cancel()
                    return cancelled

            class ControlledExecutor:
                def __init__(self, max_workers: int) -> None:
                    self.max_workers = max_workers

                def __enter__(self):
                    return self

                def __exit__(self, exc_type, exc, tb) -> bool:
                    return False

                def submit(self, fn, *args, **kwargs):
                    fut: concurrent.futures.Future = NotifyingFuture()
                    index = args[0]
                    submitted.append(fut)
                    if index == 1:
                        fut.set_result(
                            (
                                1,
                                "con-leche",
                                {
                                    "axioms": 0.1,
                                    "leanexport": 0.1,
                                    "leanchecker": 0.1,
                                    "con-leche": 0.1,
                                    "con-ron": 0.1,
                                    "lean4lean": 0.0,
                                },
                            )
                        )
                    return fut

            with mock.patch.object(lean_clean_check_runner, "ThreadPoolExecutor", ControlledExecutor):
                rc, stage, _ = lean_clean_check_runner.verify_all_targets(targets, ctx, 2)
            self.assertEqual(rc, 1)
            self.assertEqual(stage, "con-leche")
            self.assertEqual(len(submitted), len(targets))
            self.assertTrue(all(fut.cancelled() for fut in submitted[1:]))

    def test_rejects_empty_targets_for_verification(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            ctx = lean_clean_check.VerifyContext(root, {}, root, [], root / "audit.lean", threading.Lock())
            with self.assertRaisesRegex(ValueError, "no registered Lean targets"):
                lean_clean_check_runner.verify_all_targets([], ctx, 1)

    def test_fails_when_leanexport_crashes_with_sigsegv_and_cleans_ndjson(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._make_repo(root)
            rc, calls, summary, _, stderr_out = self._run_with_fake_subproc(
                root,
                [
                    (0, "Build completed successfully.\n"),
                    (0, "'Alpha.ok' depends on axioms: [propext]\n"),
                    (0, "axiom-audit(Alpha): ok\n"),
                    (139, b""),
                ],
            )
            self.assertEqual(rc, 139)
            self.assertEqual(len(calls), 4)
            self.assertEqual(list((root / "out").glob("*.ndjson")), [])
            self.assertIn("leanexport", stderr_out)
            self.assertIn("SIGSEGV", stderr_out)
            self.assertIn("FAILED (leanexport)", summary.read_text(encoding="utf-8"))

    def test_fails_when_independent_kernel_rejects_export_and_cleans_ndjson(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._make_repo(root)
            rc, calls, summary, _, stderr_out = self._run_with_fake_subproc(
                root,
                [
                    (0, "Build completed successfully.\n"),
                    (0, "'Alpha.ok' depends on axioms: [propext]\n"),
                    (0, "axiom-audit(Alpha): ok\n"),
                    (0, b'{"meta":{}}\n'),
                    (0, "Lean default kernel accepts the solution\n"),
                    (1, "kernel type error\n"),
                ],
            )
            self.assertEqual(rc, 1)
            self.assertEqual(len(calls), 6)
            self.assertEqual(list((root / "out").glob("*.ndjson")), [])
            self.assertIn("con-leche", stderr_out)
            self.assertIn("FAILED (con-leche)", summary.read_text(encoding="utf-8"))

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._make_repo(root)
            rc, calls, summary, _, stderr_out = self._run_with_fake_subproc(
                root,
                [
                    (0, "Build completed successfully.\n"),
                    (0, "'Alpha.ok' depends on axioms: [propext]\n"),
                    (0, "axiom-audit(Alpha): ok\n"),
                    (0, b'{"meta":{}}\n'),
                    (0, "Lean default kernel accepts the solution\n"),
                    (0, "con-leche: accepted 42 declarations (--verified)\n"),
                    (1, "con-ron: rejected\n"),
                ],
            )
            self.assertEqual(rc, 1)
            self.assertEqual(len(calls), 7)
            self.assertEqual(list((root / "out").glob("*.ndjson")), [])
            self.assertIn("con-ron", stderr_out)
            self.assertIn("FAILED (con-ron)", summary.read_text(encoding="utf-8"))

    def test_falls_back_to_lean4lean_on_con_leche_fuel_exhaustion(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._make_repo(root)
            rc, calls, summary, _, _ = self._run_with_fake_subproc(
                root,
                [
                    (0, "Build completed successfully.\n"),
                    (0, "'Alpha.ok' depends on axioms: [propext]\n"),
                    (0, "axiom-audit(Alpha): ok\n"),
                    (0, b'{"meta":{}}\n'),
                    (0, "Lean default kernel accepts the solution\n"),
                    (3, "con-leche: internal error: fuel exhausted: whnfCore\n"),
                    (0, "checked 42 declarations\n"),
                    (0, "axiom-audit(Beta): ok\n"),
                    (0, b'{"meta":{}}\n'),
                    (0, "Lean default kernel accepts the solution\n"),
                    (0, "con-leche: accepted 18 declarations (--verified)\n"),
                    (0, "con-ron: accepted 18 declarations (--verified)\n"),
                ],
            )
            self.assertEqual(rc, 0)
            self.assertEqual(calls[5][:3], ["con-leche", "--verified", "--jobs=1"])
            self.assertEqual(calls[6][:2], ["lean4lean", "--import"])
            self.assertIn("PASSED", summary.read_text(encoding="utf-8"))

    def test_does_not_fall_back_on_non_fuel_errors_or_lean4lean_rejection(self) -> None:
        for bad_rc, bad_msg in ((3, "con-leche: usage error\n"), (2, "con-leche: declined\n")):
            with tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                self._make_repo(root)
                rc, calls, summary, _, _ = self._run_with_fake_subproc(
                    root,
                    [
                        (0, "Build completed successfully.\n"),
                        (0, "'Alpha.ok' depends on axioms: [propext]\n"),
                        (0, "axiom-audit(Alpha): ok\n"),
                        (0, b'{"meta":{}}\n'),
                        (0, "Lean default kernel accepts the solution\n"),
                        (bad_rc, bad_msg),
                    ],
                )
                self.assertEqual(rc, bad_rc)
                self.assertEqual(len(calls), 6)
                self.assertIn("FAILED (con-leche)", summary.read_text(encoding="utf-8"))

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._make_repo(root)
            rc, calls, summary, _, stderr_out = self._run_with_fake_subproc(
                root,
                [
                    (0, "Build completed successfully.\n"),
                    (0, "'Alpha.ok' depends on axioms: [propext]\n"),
                    (0, "axiom-audit(Alpha): ok\n"),
                    (0, b'{"meta":{}}\n'),
                    (0, "Lean default kernel accepts the solution\n"),
                    (3, "con-leche: internal error: fuel exhausted: whnfCore\n"),
                    (1, "lean4lean kernel rejection\n"),
                ],
            )
            self.assertEqual(rc, 1)
            self.assertEqual(len(calls), 7)
            self.assertIn("lean4lean", stderr_out)
            self.assertIn("FAILED (lean4lean)", summary.read_text(encoding="utf-8"))

    def test_fails_on_unexpected_axiom_in_axioms_file(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._make_repo(root)
            rc, _, summary, _, _ = self._run_with_fake_subproc(
                root,
                [
                    (0, "Build completed successfully.\n"),
                    (0, "'Alpha.bad' depends on axioms: [propext, CustomBogusAxiom]\n"),
                ],
            )
            self.assertEqual(rc, 1)
            self.assertIn("FAILED (axioms)", summary.read_text(encoding="utf-8"))

    def test_fails_on_per_target_axiom_audit_rejection(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._make_repo(root)
            rc, _, summary, _, _ = self._run_with_fake_subproc(
                root,
                [
                    (0, "Build completed successfully.\n"),
                    (0, "'Alpha.ok' depends on axioms: [propext]\n"),
                    (1, "::error::Alpha: bad: unexpected axiom sorryAx\n"),
                ],
            )
            self.assertEqual(rc, 1)
            self.assertIn("FAILED (axioms)", summary.read_text(encoding="utf-8"))

    def test_clean_verify_shard_runs_only_selected_targets_with_full_project_modules(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._make_repo(root)
            rc, calls, summary, audit_configs, _ = self._run_with_fake_subproc(
                root,
                [
                    (0, "Build completed successfully.\n"),
                    (0, "'Alpha.ok' depends on axioms: [propext, Classical.choice, Quot.sound]\n"),
                    (0, "axiom-audit(Alpha): verified 1 theorems across 2 modules (1 project decls)\n"),
                    (0, b'{"meta":{}}\n'),
                    (0, "Lean default kernel accepts the solution\n"),
                    (0, "con-leche: accepted 42 declarations (--verified)\n"),
                    (0, "con-ron: accepted 42 declarations (--verified)\n"),
                ],
                extra_args=["--shard", "1/2"],
            )
            self.assertEqual(rc, 0)
            self.assertEqual(calls[0], ["lake", "-R", "build", "Alpha"])
            self.assertEqual([cfg["target"] for cfg in audit_configs], ["Alpha"])
            self.assertIn("Beta.Types", audit_configs[0]["project_modules"])
            self.assertIn("Beta.Proofs", audit_configs[0]["project_modules"])
            self.assertIn("Shared.Lemmas", audit_configs[0]["project_modules"])
            summary_text = summary.read_text(encoding="utf-8")
            self.assertIn("**Shard**: 1/2", summary_text)
            self.assertIn("**Shard targets**: 1 of 2 registered", summary_text)

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._make_repo(root)
            rc, calls, summary, audit_configs, _ = self._run_with_fake_subproc(
                root,
                [
                    (0, "Build completed successfully.\n"),
                    (0, "axiom-audit(Beta): verified 1 theorems across 2 modules (1 project decls)\n"),
                    (0, b'{"meta":{}}\n'),
                    (0, "Lean default kernel accepts the solution\n"),
                    (0, "con-leche: accepted 18 declarations (--verified)\n"),
                    (0, "con-ron: accepted 18 declarations (--verified)\n"),
                ],
                extra_args=["--shard", "2/2"],
            )
            self.assertEqual(rc, 0)
            self.assertEqual(calls[0], ["lake", "-R", "build", "Beta"])
            self.assertEqual([cfg["target"] for cfg in audit_configs], ["Beta"])
            self.assertIn("Alpha", audit_configs[0]["project_modules"])
            self.assertIn("Shared.Lemmas", audit_configs[0]["project_modules"])
            summary_text = summary.read_text(encoding="utf-8")
            self.assertIn("**Shard**: 2/2", summary_text)
            self.assertIn("**Shard targets**: 1 of 2 registered", summary_text)

    def test_clean_verify_rejects_invalid_or_empty_shard_before_touching_build_dir(self) -> None:
        for bad_shard, expected_err in (
            ("0/2", "invalid --shard"),
            ("3/2", "exceeds total"),
            ("bad", "invalid --shard"),
            ("3/3", "selected no targets"),
        ):
            with self.subTest(bad_shard=bad_shard), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                self._make_repo(root)
                stale = root / "tools/lean/.lake/build/lib/Alpha.olean"
                rc, calls, _, _, stderr_out = self._run_with_fake_subproc(root, [], extra_args=["--shard", bad_shard])
                self.assertEqual(rc, 2)
                self.assertEqual(calls, [])
                self.assertIn(expected_err, stderr_out)
                self.assertTrue(stale.exists(), "invalid shard must not wipe .lake/build")


class WorkflowContractTests(unittest.TestCase):
    def test_lean_clean_check_workflow_is_scheduled_clean_sharded_and_gated(self) -> None:
        wf_path = ROOT / ".github/workflows/lean-clean-check.yml"
        raw = wf_path.read_text(encoding="utf-8")
        wf = yaml.safe_load(raw)
        on = wf.get(True, wf.get("on"))
        self.assertIn("schedule", on)
        self.assertIn("workflow_dispatch", on)
        for forbidden in ("pull_request", "merge_group", "push"):
            self.assertNotIn(forbidden, on)
        self.assertEqual(wf.get("permissions"), {"contents": "read"})
        self.assertEqual(wf["concurrency"]["cancel-in-progress"], False)
        self.assertNotIn("actions/cache", raw)
        self.assertNotIn("/opt/lean-layer1", raw)

        shard_count = int(wf["env"]["LEAN_CLEAN_SHARDS"])
        self.assertGreaterEqual(shard_count, 2)
        job = wf["jobs"]["clean-kernel-check"]
        self.assertEqual(job["runs-on"], "ubuntu-24.04")
        self.assertIs(job["strategy"]["fail-fast"], False)
        self.assertEqual(job["strategy"]["matrix"]["shard"], list(range(1, shard_count + 1)))
        runs = "\n".join(str(step.get("run", "")) for step in job["steps"])
        self.assertIn("scripts/lean_clean_check.py aeneas-pins", runs)
        self.assertIn("scripts/lean_clean_check.py clean-verify", runs)
        self.assertIn("--shard", runs)
        upload = next(step for step in job["steps"] if str(step.get("uses", "")).startswith("actions/upload-artifact@"))
        self.assertIn("matrix.shard", upload["with"]["name"])

        targets = lean_verify_ci.load_targets(ROOT)
        covered: set[str] = set()
        for shard_index in job["strategy"]["matrix"]["shard"]:
            spec = lean_clean_check.ShardSpec(index=shard_index, total=shard_count)
            shard_targets = lean_clean_check.select_shard_targets(targets, spec)
            self.assertTrue(shard_targets, f"workflow shard {spec.label} must not be empty")
            names = {t["name"] for t in shard_targets}
            self.assertEqual(covered & names, set())
            covered |= names
        self.assertEqual(covered, {t["name"] for t in targets})

        gate = wf["jobs"]["gate"]
        self.assertEqual(gate["runs-on"], "ubuntu-latest")
        self.assertEqual(gate["needs"], ["clean-kernel-check"])
        self.assertIn("!cancelled()", str(gate.get("if", "")))
        checkout_step = gate["steps"][0]
        self.assertRegex(str(checkout_step.get("uses", "")), r"^actions/checkout@[0-9a-f]{40}$")
        self.assertFalse(checkout_step["with"]["persist-credentials"])
        sparse = {line.strip() for line in checkout_step["with"]["sparse-checkout"].splitlines() if line.strip()}
        self.assertEqual(
            sparse, {"scripts/lean_clean_check.py", "scripts/lean_clean_check_runner.py", "scripts/lean_verify_ci.py"}
        )
        gate_step = gate["steps"][-1]
        self.assertEqual(
            gate_step["env"],
            {"SHARDS_RESULT": "${{ needs.clean-kernel-check.result }}", "SHARD_COUNT": "${{ env.LEAN_CLEAN_SHARDS }}"},
        )
        gate_script = gate_step["run"]
        self.assertIn("scripts/lean_clean_check.py gate", gate_script)
        for token in ('"$SHARDS_RESULT"', '"$SHARD_COUNT"', '"$GITHUB_STEP_SUMMARY"'):
            self.assertIn(token, gate_script)
        with tempfile.TemporaryDirectory() as tmp:
            summary_path = Path(tmp) / "summary.md"
            ok = subprocess.run(
                ["bash", "-c", gate_script],
                cwd=ROOT,
                env={
                    **os.environ,
                    "SHARDS_RESULT": "success",
                    "SHARD_COUNT": str(shard_count),
                    "GITHUB_STEP_SUMMARY": str(summary_path),
                },
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(ok.returncode, 0, ok.stderr)
            self.assertIn("success", summary_path.read_text(encoding="utf-8"))
            for bad_result in ("failure", "cancelled", "skipped", ""):
                with self.subTest(bad_result=bad_result):
                    bad = subprocess.run(
                        ["bash", "-c", gate_script],
                        cwd=ROOT,
                        env={
                            **os.environ,
                            "SHARDS_RESULT": bad_result,
                            "SHARD_COUNT": str(shard_count),
                            "GITHUB_STEP_SUMMARY": str(summary_path),
                        },
                        capture_output=True,
                        text=True,
                        check=False,
                    )
                    self.assertNotEqual(bad.returncode, 0)
                    self.assertIn("::error::", bad.stderr)


class GateCommandTests(unittest.TestCase):
    def _run_gate(self, argv: list[str], env: dict[str, str] | None = None) -> tuple[int, str, str]:
        stdout_buf, stderr_buf = io.StringIO(), io.StringIO()
        patch_ctx = (
            mock.patch.dict(os.environ, env, clear=True)
            if env is not None
            else mock.patch.dict(os.environ, {}, clear=False)
        )
        with patch_ctx, redirect_stdout(stdout_buf), redirect_stderr(stderr_buf):
            rc = lean_clean_check.main(["gate", *argv])
        return rc, stdout_buf.getvalue(), stderr_buf.getvalue()

    def test_gate_succeeds_and_writes_summary(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            summary = Path(tmp) / "summary.md"
            rc, out, err = self._run_gate(
                ["--shards-result", "success", "--shard-count", "6", "--github-step-summary", str(summary)]
            )
            self.assertEqual(rc, 0)
            self.assertEqual(err, "")
            self.assertIn("passed across all 6 shards", out)
            text = summary.read_text(encoding="utf-8")
            self.assertIn("- **Shards**: 6", text)
            self.assertIn("- **Matrix result**: `success`", text)

    def test_gate_fails_on_non_success_results(self) -> None:
        for bad_result, expected_display in (
            ("failure", "failure"),
            ("cancelled", "cancelled"),
            ("skipped", "skipped"),
            ("", "<missing>"),
            ("unexpected", "unexpected"),
        ):
            with self.subTest(bad_result=bad_result), tempfile.TemporaryDirectory() as tmp:
                summary = Path(tmp) / "summary.md"
                rc, out, err = self._run_gate(
                    ["--shards-result", bad_result, "--shard-count", "6", "--github-step-summary", str(summary)]
                )
                self.assertEqual(rc, 1)
                self.assertEqual(out, "")
                self.assertIn(f"::error::clean-kernel-check matrix did not succeed (result={expected_display})", err)
                self.assertIn(f"- **Matrix result**: `{expected_display}`", summary.read_text(encoding="utf-8"))

    def test_gate_rejects_invalid_shard_count(self) -> None:
        for bad_count in ("", "0", "-1", "abc", "06", " 6", "6 "):
            with self.subTest(bad_count=bad_count), tempfile.TemporaryDirectory() as tmp:
                summary = Path(tmp) / "summary.md"
                rc, out, err = self._run_gate(
                    ["--shards-result", "success", "--shard-count", bad_count, "--github-step-summary", str(summary)]
                )
                self.assertEqual(rc, 2)
                self.assertEqual(out, "")
                self.assertIn("invalid --shard-count", err)
                self.assertFalse(summary.exists())

    def test_gate_reads_env_fallback_and_handles_empty_summary_path(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            summary = Path(tmp) / "summary.md"
            rc, out, err = self._run_gate(
                [], env={"SHARDS_RESULT": "success", "SHARD_COUNT": "6", "GITHUB_STEP_SUMMARY": str(summary)}
            )
            self.assertEqual(rc, 0)
            self.assertEqual(err, "")
            self.assertIn("passed across all 6 shards", out)
            self.assertIn("`success`", summary.read_text(encoding="utf-8"))

        rc, out, err = self._run_gate(["--shards-result", "success", "--shard-count", "3", "--github-step-summary", ""])
        self.assertEqual(rc, 0)
        self.assertEqual(err, "")
        self.assertIn("passed across all 3 shards", out)

    def test_gate_runs_stdlib_only_from_sparse_checkout_files(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            sparse_root = Path(tmp)
            for rel in (
                "scripts/lean_clean_check.py",
                "scripts/lean_clean_check_runner.py",
                "scripts/lean_verify_ci.py",
            ):
                dst = sparse_root / rel
                dst.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(ROOT / rel, dst)
            summary = sparse_root / "summary.md"
            proc = subprocess.run(
                [
                    sys.executable,
                    "-S",
                    "scripts/lean_clean_check.py",
                    "gate",
                    "--shards-result",
                    "success",
                    "--shard-count",
                    "6",
                    "--github-step-summary",
                    str(summary),
                ],
                cwd=sparse_root,
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assertIn("`success`", summary.read_text(encoding="utf-8"))


if __name__ == "__main__":
    unittest.main()
