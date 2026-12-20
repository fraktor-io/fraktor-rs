#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Unit tests and negative controls for scripts/lean_clean_check.py (#1998)."""

from __future__ import annotations

import io
import json
import resource
import signal
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stderr
from pathlib import Path
from unittest import mock

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent))
import lean_clean_check  # noqa: E402
import lean_verify_ci  # noqa: E402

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
        self.assertFalse(any(m.startswith("Mathlib") or m.startswith("Aeneas") for m in modules))
        self.assertFalse(any(m.startswith("syn-check.") or m.startswith("ledger-domain.") for m in modules))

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


def _make_fake_popen(
    calls: list[list[str]], queue: list[tuple[int, str | bytes]], audit_holder: list[dict]
):
    class FakePopen:
        def __init__(self, cmd: list[str], **kwargs):
            calls.append(cmd)
            if len(cmd) >= 6 and cmd[:4] == ["lake", "env", "lean", "--run"]:
                audit_holder.append(json.loads(Path(cmd[5]).read_text(encoding="utf-8")))
            self._rc, payload = queue.pop(0)
            stdout_arg = kwargs.get("stdout")
            if hasattr(stdout_arg, "write") and isinstance(payload, bytes):
                stdout_arg.write(payload)
                self.stdout = None
                self.stderr = io.StringIO("")
            else:
                text = payload.decode("utf-8") if isinstance(payload, bytes) else payload
                self.stdout = io.StringIO(text)
                self.stderr = None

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
        self, root: Path, responses: list[tuple[int, str | bytes]]
    ) -> tuple[int, list[list[str]], Path, dict | None, str]:
        calls: list[list[str]] = []
        audit_holder: list[dict] = []
        out_dir = root / "out"
        summary = root / "summary.md"
        stderr_buf = io.StringIO()
        fake_popen = _make_fake_popen(calls, list(responses), audit_holder)
        with (
            mock.patch.object(subprocess, "Popen", side_effect=fake_popen),
            mock.patch.object(lean_clean_check, "raise_stack_limit"),
            redirect_stderr(stderr_buf),
        ):
            rc = lean_clean_check.main(
                [
                    "--root",
                    str(root),
                    "clean-verify",
                    "--out-dir",
                    str(out_dir),
                    "--timeout-minutes",
                    "120",
                    "--github-step-summary",
                    str(summary),
                ]
            )
        return rc, calls, summary, (audit_holder[0] if audit_holder else None), stderr_buf.getvalue()

    def test_happy_path_runs_clean_build_export_leanchecker_lean4lean_and_axiom_audits(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._make_repo(root)
            rc, calls, summary, audit_config, _ = self._run_with_fake_subproc(
                root,
                [
                    (0, "Build completed successfully.\n"),
                    (0, b'{"meta":{}}\n'),
                    (0, "Lean default kernel accepts the solution\n"),
                    (0, "checked 42 declarations\n"),
                    (0, "'Alpha.ok' depends on axioms: [propext, Classical.choice, Quot.sound]\n"),
                    (0, "axiom-audit: verified 2 theorems across 2 modules (0 unexpected axioms)\n"),
                ],
            )
            self.assertEqual(rc, 0)
            self.assertFalse((root / "tools/lean/.lake/build").exists())
            self.assertFalse((root / "out/exported.ndjson").exists())
            self.assertEqual(calls[0], ["lake", "-R", "build", "Alpha", "Beta"])
            self.assertEqual(calls[1], ["lake", "env", "leanexport", "Alpha", "Beta.Proofs", "Beta.Types"])
            self.assertEqual(calls[2][:4], ["lake", "env", "leanchecker", "--from-export"])
            self.assertEqual(calls[3][:4], ["lake", "env", "lean4lean", "--import"])
            self.assertEqual(calls[4], ["lake", "env", "lean", "Alpha/Axioms.lean"])
            self.assertEqual(calls[5][:4], ["lake", "env", "lean", "--run"])
            checker_log = (root / "out/leanchecker.log").read_text(encoding="utf-8")
            self.assertIn("leanchecker --from-export (3 roots)", checker_log)
            self.assertIn("Lean default kernel accepts the solution", checker_log)
            self.assertIsNotNone(audit_config)
            self.assertEqual(audit_config["roots"], ["Alpha", "Beta.Proofs", "Beta.Types"])
            self.assertIn("Shared.Lemmas", audit_config["project_modules"])
            self.assertFalse(any("Mathlib" in mod for mod in audit_config["project_modules"]))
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
                    (0, b'{"meta":{}}\n'),
                    (1, "Lean default kernel rejects the solution: bad proof\n"),
                ],
            )
            self.assertEqual(rc, 1)
            self.assertEqual(len(calls), 3)
            self.assertEqual(calls[1], ["lake", "env", "leanexport", "Alpha", "Beta.Proofs", "Beta.Types"])
            self.assertEqual(calls[2][:4], ["lake", "env", "leanchecker", "--from-export"])
            self.assertFalse((root / "out/exported.ndjson").exists())
            self.assertIn("leanchecker --from-export", stderr_out)
            self.assertIn("exit code 1", stderr_out)
            checker_log = (root / "out/leanchecker.log").read_text(encoding="utf-8")
            self.assertIn("Lean default kernel rejects the solution", checker_log)
            self.assertIn("FAILED (leanchecker)", summary.read_text(encoding="utf-8"))

    def test_fails_closed_with_sigsegv_exit_139_diagnostics(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._make_repo(root)
            rc, calls, summary, _, stderr_out = self._run_with_fake_subproc(
                root, [(0, "Build completed successfully.\n"), (0, b'{"meta":{}}\n'), (139, "partial progress\n")]
            )
            self.assertEqual(rc, 139)
            self.assertEqual(len(calls), 3)
            self.assertFalse((root / "out/exported.ndjson").exists())
            self.assertIn("leanchecker --from-export", stderr_out)
            self.assertIn("exit code 139 (SIGSEGV)", stderr_out)
            checker_log = (root / "out/leanchecker.log").read_text(encoding="utf-8")
            self.assertIn("partial progress", checker_log)
            self.assertIn("exit code 139 (SIGSEGV)", checker_log)
            self.assertIn("FAILED (leanchecker)", summary.read_text(encoding="utf-8"))

    def test_fails_closed_with_negative_signal_diagnostics(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._make_repo(root)
            rc, calls, summary, _, stderr_out = self._run_with_fake_subproc(
                root, [(0, "Build completed successfully.\n"), (0, b'{"meta":{}}\n'), (-signal.SIGSEGV, "")]
            )
            self.assertEqual(rc, 139)
            self.assertEqual(len(calls), 3)
            self.assertIn("SIGSEGV", stderr_out)
            self.assertIn("139", stderr_out)
            checker_log = (root / "out/leanchecker.log").read_text(encoding="utf-8")
            self.assertIn("SIGSEGV", checker_log)
            self.assertIn("FAILED (leanchecker)", summary.read_text(encoding="utf-8"))

    def test_streams_output_before_process_exits(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            log_path = root / "stream.log"
            observed_mid_run: list[str] = []

            class MidRunCheckStream:
                def __init__(self) -> None:
                    self._lines = iter(["line one\n", "line two\n"])

                def __iter__(self) -> MidRunCheckStream:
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

                def __enter__(self) -> StreamingFakePopen:
                    return self

                def __exit__(self, *args) -> None:
                    return None

            with mock.patch.object(subprocess, "Popen", side_effect=StreamingFakePopen):
                rc, captured, _ = lean_clean_check._run_logged(
                    ["fake"], root, {}, log_path, header="=== header ===\n"
                )
            self.assertEqual(rc, 0)
            self.assertEqual(captured, "line one\nline two\n")
            self.assertEqual(observed_mid_run, ["=== header ===\nline one\n"])
            self.assertEqual(log_path.read_text(encoding="utf-8"), "=== header ===\nline one\nline two\n")

    def test_rejects_empty_roots_for_export_and_kernels(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            with self.assertRaisesRegex(ValueError, "no target root modules"):
                lean_clean_check._run_export_and_kernels([], root, {}, root)

    def test_fails_when_leanexport_crashes_with_sigsegv_and_cleans_ndjson(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._make_repo(root)
            rc, calls, summary, _, stderr_out = self._run_with_fake_subproc(
                root,
                [
                    (0, "Build completed successfully.\n"),
                    (139, b""),
                ],
            )
            self.assertEqual(rc, 139)
            self.assertEqual(len(calls), 2)
            self.assertFalse((root / "out/exported.ndjson").exists())
            self.assertIn("leanexport", stderr_out)
            self.assertIn("SIGSEGV", stderr_out)
            self.assertIn("FAILED (leanexport)", summary.read_text(encoding="utf-8"))

    def test_fails_when_lean4lean_rejects_export_and_cleans_ndjson(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._make_repo(root)
            rc, calls, summary, _, stderr_out = self._run_with_fake_subproc(
                root,
                [
                    (0, "Build completed successfully.\n"),
                    (0, b'{"meta":{}}\n'),
                    (0, "Lean default kernel accepts the solution\n"),
                    (1, "kernel type error\n"),
                ],
            )
            self.assertEqual(rc, 1)
            self.assertEqual(len(calls), 4)
            self.assertFalse((root / "out/exported.ndjson").exists())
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
                    (0, b'{"meta":{}}\n'),
                    (0, "Lean default kernel accepts the solution\n"),
                    (0, "checked 42 declarations\n"),
                    (0, "'Alpha.bad' depends on axioms: [propext, CustomBogusAxiom]\n"),
                ],
            )
            self.assertEqual(rc, 1)
            self.assertIn("FAILED (axioms)", summary.read_text(encoding="utf-8"))

    def test_fails_on_global_axiom_audit_rejection(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._make_repo(root)
            rc, _, summary, _, _ = self._run_with_fake_subproc(
                root,
                [
                    (0, "Build completed successfully.\n"),
                    (0, b'{"meta":{}}\n'),
                    (0, "Lean default kernel accepts the solution\n"),
                    (0, "checked 42 declarations\n"),
                    (0, "'Alpha.ok' depends on axioms: [propext]\n"),
                    (1, "::error::Beta.Proofs.bad: unexpected axiom sorryAx\n"),
                ],
            )
            self.assertEqual(rc, 1)
            self.assertIn("FAILED (axioms)", summary.read_text(encoding="utf-8"))


class WorkflowContractTests(unittest.TestCase):
    def test_lean_clean_check_workflow_is_scheduled_clean_and_isolated(self) -> None:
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
        job = wf["jobs"]["clean-kernel-check"]
        self.assertEqual(job["runs-on"], "ubuntu-24.04")
        runs = "\n".join(str(step.get("run", "")) for step in job["steps"])
        self.assertIn("scripts/lean_clean_check.py aeneas-pins", runs)
        self.assertIn("scripts/lean_clean_check.py clean-verify", runs)


if __name__ == "__main__":
    unittest.main()
