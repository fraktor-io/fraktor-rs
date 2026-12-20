#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Drive .github/workflows/lean-clean-check.yml for clean-cache Lean rebuilds and kernel re-checks (#1998).

Subcommands:
  aeneas-pins   Read the pinned Aeneas release tag and archive SHA-256 hashes from lean-verify.yml.
  clean-verify  Wipe tools/lean/.lake/build, rebuild all registered targets, run leanchecker and
                lean4lean (independent Apache-2.0 Lean 4 kernel) over the exported environment,
                and verify all theorem axioms against Lean's three standard axioms.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path

try:
    import resource
except ImportError:  # pragma: no cover - non-POSIX fallback
    resource = None

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent))
import lean_verify_ci  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
LEAN_VERIFY_WORKFLOW = Path(".github/workflows/lean-verify.yml")
DEFAULT_STACK_LIMIT_BYTES = 64 * 1024 * 1024
REQUIRED_AENEAS_PINS = (
    "AENEAS_RELEASE_TAG",
    "AENEAS_SHA256",
    "AENEAS_LEAN_BUILD_SHA256",
    "AENEAS_SHA256_ARM64",
    "AENEAS_LEAN_BUILD_SHA256_ARM64",
)
SORRY_RE = re.compile(r"declaration uses .sorry.")

AXIOM_AUDIT_LEAN = """import Lean

open Lean

def allowedAxioms : Array Name := #[`propext, `Classical.choice, `Quot.sound]

def main (args : List String) : IO UInt32 := do
  initSearchPath (← findSysroot)
  let [configPath] := args
    | do
        IO.eprintln "error: expected path to axiom-audit config JSON"
        return 2
  let json ← IO.ofExcept <| Json.parse (← IO.FS.readFile configPath)
  let rootStrs ← IO.ofExcept <| json.getObjValAs? (Array String) "roots"
  let projectStrs ← IO.ofExcept <| json.getObjValAs? (Array String) "project_modules"
  let roots := rootStrs.map String.toName
  if roots.isEmpty then
    IO.eprintln "error: no target root modules provided"
    return 2
  let mut projectMods : Std.HashSet Name := {}
  for modStr in projectStrs do
    projectMods := projectMods.insert modStr.toName
  let imports : Array Import := roots.map fun m => { module := m }
  let env ← importModules imports {}
  let mut targetIdxs : Std.HashSet Nat := {}
  for h : idx in [:env.header.moduleNames.size] do
    let modName := env.header.moduleNames[idx]
    if projectMods.contains modName || roots.any (fun r => r.isPrefixOf modName || r == modName) then
      targetIdxs := targetIdxs.insert idx
  if targetIdxs.isEmpty then
    IO.eprintln "error: no matching target modules loaded"
    return 1
  let mut thmCount : Nat := 0
  let mut errors : Array String := #[]
  for (name, info) in env.constants.map₁.toList do
    if let some modIdx := env.getModuleIdxFor? name then
      if targetIdxs.contains modIdx.toNat then
        match info with
        | .axiomInfo _ =>
          errors := errors.push s!"custom axiom declared in project module: {name}"
        | .thmInfo _ =>
          thmCount := thmCount + 1
          let (axs, _) ← Core.CoreM.toIO (Lean.collectAxioms name) { fileName := "<audit>", fileMap := default } { env := env }
          for ax in axs do
            if !allowedAxioms.contains ax then
              errors := errors.push s!"{name}: unexpected axiom {ax}"
        | _ => pure ()
  if !errors.isEmpty then
    for err in errors do
      IO.eprintln s!"::error::{err}"
    return 1
  IO.println s!"axiom-audit: verified {thmCount} theorems across {targetIdxs.size} modules (0 unexpected axioms)"
  return 0
"""


def load_aeneas_pins(workflow_path: Path) -> dict[str, str]:
    """Read Aeneas release tag and SHA-256 pins from lean-verify.yml."""
    if not workflow_path.is_file():
        raise ValueError(f"missing workflow file: {workflow_path}")
    data = yaml.safe_load(workflow_path.read_text(encoding="utf-8"))
    env = data.get("env") if isinstance(data, dict) else None
    if not isinstance(env, dict):
        raise ValueError(f"{workflow_path}: missing top-level env mapping")
    pins: dict[str, str] = {}
    for key in REQUIRED_AENEAS_PINS:
        value = env.get(key)
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"{workflow_path}: missing or empty env.{key}")
        pins[key] = value.strip()
    return pins


def collect_root_modules(targets: list[dict]) -> list[str]:
    """Return sorted unique root module names across all registered Lean targets."""
    roots = {root for target in targets for root in target.get("roots", [target["name"]])}
    return sorted(roots)


def _iter_lean_source_modules(src_dir: Path, skip_dirs: set[Path], skip_lakefile: bool) -> list[str]:
    if not src_dir.is_dir():
        return []
    found: list[str] = []
    for dirpath, dirnames, filenames in os.walk(src_dir):
        current = Path(dirpath)
        dirnames[:] = [
            name for name in dirnames if not name.startswith(".") and (current / name).resolve() not in skip_dirs
        ]
        for filename in filenames:
            if not filename.endswith(".lean"):
                continue
            rel = (current / filename).relative_to(src_dir)
            if skip_lakefile and rel == Path("lakefile.lean"):
                continue
            found.append(".".join(rel.with_suffix("").parts))
    return found


def collect_project_modules(targets: list[dict], lean_dir: Path) -> list[str]:
    """Return sorted unique project module names from lean_dir and each target src_dir."""
    base_dir = lean_dir.resolve()
    extra_dirs = sorted(
        {
            (base_dir / raw).resolve()
            for target in targets
            for raw in [target.get("src_dir")]
            if isinstance(raw, str) and raw.strip() and (base_dir / raw).resolve() != base_dir
        }
    )
    src_dirs = [base_dir, *extra_dirs]
    modules = set(collect_root_modules(targets))
    for src_dir in src_dirs:
        nested = {other for other in src_dirs if other != src_dir and other.is_relative_to(src_dir)}
        modules.update(_iter_lean_source_modules(src_dir, nested, skip_lakefile=(src_dir == base_dir)))
    return sorted(modules)


def ensure_clean_build_dir(lean_dir: Path) -> None:
    """Remove tools/lean/.lake/build so every target builds from a clean state."""
    build_dir = lean_dir / ".lake" / "build"
    if build_dir.exists():
        shutil.rmtree(build_dir)


def _signal_name(sig_num: int) -> str | None:
    try:
        return signal.Signals(sig_num).name
    except ValueError:
        return None


def normalize_exit_code(returncode: int) -> int:
    """Map negative POSIX signal return codes (`-sig`) to standard `128 + sig` exit status."""
    return 128 + (-returncode) if returncode < 0 else returncode


def describe_exit_code(returncode: int) -> str:
    """Format a subprocess return code with signal diagnostics when terminated by a signal."""
    if returncode < 0:
        sig_num = -returncode
        sig_name = _signal_name(sig_num)
        suffix = f"{sig_name}, exit code {128 + sig_num}" if sig_name else f"exit code {128 + sig_num}"
        return f"signal {sig_num} ({suffix})"
    if returncode > 128 and (sig_name := _signal_name(returncode - 128)):
        return f"exit code {returncode} ({sig_name})"
    return f"exit code {returncode}"


def _report_failure(label: str, returncode: int) -> tuple[int, str]:
    line = f"::error::{label}: {describe_exit_code(returncode)}\n"
    sys.stderr.write(line)
    return normalize_exit_code(returncode), line


def raise_stack_limit(target_bytes: int = DEFAULT_STACK_LIMIT_BYTES) -> None:
    """Raise soft RLIMIT_STACK to a finite cap (avoiding RLIM_INFINITY so glibc pthreads keep larger stacks)."""
    if resource is None:
        return
    try:
        soft, hard = resource.getrlimit(resource.RLIMIT_STACK)
        if soft == resource.RLIM_INFINITY or soft >= target_bytes:
            return
        new_soft = target_bytes if hard == resource.RLIM_INFINITY else min(target_bytes, hard)
        if new_soft > soft:
            resource.setrlimit(resource.RLIMIT_STACK, (new_soft, hard))
    except (OSError, ValueError):
        return


def _run_capture(cmd: list[str], cwd: Path, env: dict[str, str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        cmd, cwd=cwd, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, check=False
    )


def _run_logged(cmd: list[str], cwd: Path, env: dict[str, str], log_path: Path) -> tuple[int, str, float]:
    start = time.monotonic()
    res = _run_capture(cmd, cwd, env)
    log_path.write_text(res.stdout, encoding="utf-8")
    sys.stdout.write(res.stdout)
    return res.returncode, res.stdout, time.monotonic() - start


def _run_leanchecker(roots: list[str], lean_dir: Path, env: dict[str, str], log_path: Path) -> tuple[int, float]:
    """Run leanchecker in an isolated process per root module to avoid cross-module SIGSEGV (#2089)."""
    if not roots:
        raise ValueError("no target root modules to check with leanchecker")
    start, total = time.monotonic(), len(roots)
    with log_path.open("w", encoding="utf-8") as log_handle:
        for index, root in enumerate(roots, start=1):
            header = f"=== [{index}/{total}] leanchecker {root} ===\n"
            log_handle.write(header)
            log_handle.flush()
            sys.stdout.write(header)
            res = _run_capture(["lake", "env", "leanchecker", "--verbose", root], lean_dir, env)
            if res.stdout:
                log_handle.write(res.stdout if res.stdout.endswith("\n") else res.stdout + "\n")
                sys.stdout.write(res.stdout)
            if res.returncode != 0:
                rc, err_line = _report_failure(f"leanchecker failed for root {root} ({index}/{total})", res.returncode)
                log_handle.write(err_line)
                log_handle.flush()
                return rc, time.monotonic() - start
            log_handle.flush()
    return 0, time.monotonic() - start


def _run_export_and_lean4lean(
    roots: list[str], lean_dir: Path, env: dict[str, str], out_dir: Path
) -> tuple[int, str | None, float, float]:
    export_path = out_dir / "exported.ndjson"
    try:
        t0 = time.monotonic()
        with export_path.open("wb") as export_handle:
            exp_res = subprocess.run(
                ["lake", "env", "leanexport", *roots],
                cwd=lean_dir,
                env=env,
                stdout=export_handle,
                stderr=subprocess.PIPE,
                check=False,
            )
        export_sec = time.monotonic() - t0
        exp_err = exp_res.stderr.decode("utf-8", errors="replace")
        (out_dir / "leanexport.stderr.log").write_text(exp_err, encoding="utf-8")
        if exp_err:
            sys.stderr.write(exp_err)
        if exp_res.returncode != 0:
            rc, _ = _report_failure(f"leanexport failed ({len(roots)} roots)", exp_res.returncode)
            return rc, "leanexport", export_sec, 0.0
        rc, _, check_sec = _run_logged(
            ["lake", "env", "lean4lean", "--import", str(export_path)], lean_dir, env, out_dir / "lean4lean.log"
        )
        if rc != 0:
            return _report_failure("lean4lean failed", rc)[0], "lean4lean", export_sec, check_sec
        return 0, None, export_sec, check_sec
    finally:
        export_path.unlink(missing_ok=True)


def _run_axiom_checks(
    targets: list[dict], roots: list[str], lean_dir: Path, env: dict[str, str], out_dir: Path
) -> tuple[int, float]:
    start = time.monotonic()
    for target in targets:
        axioms_file = target.get("axioms_file")
        if not axioms_file:
            continue
        rc, output, _ = _run_logged(
            ["lake", "env", "lean", axioms_file], lean_dir, env, out_dir / f"{target['name']}_axioms.txt"
        )
        if rc != 0:
            norm_rc, _ = _report_failure(f"{target['name']} axioms check failed", rc)
            return norm_rc, time.monotonic() - start
        errors = lean_verify_ci.check_axioms_output(output)
        if errors:
            sys.stderr.write(f"::error::{target['name']} axioms check failed: {'; '.join(errors)}\n")
            return 1, time.monotonic() - start

    project_modules = collect_project_modules(targets, lean_dir)
    with tempfile.NamedTemporaryFile("w", suffix=".lean", encoding="utf-8", delete=False) as handle:
        handle.write(AXIOM_AUDIT_LEAN)
        audit_script = Path(handle.name)
    with tempfile.NamedTemporaryFile("w", suffix=".json", encoding="utf-8", delete=False) as cfg_handle:
        json.dump({"roots": roots, "project_modules": project_modules}, cfg_handle)
        config_path = Path(cfg_handle.name)
    try:
        rc, _, _ = _run_logged(
            ["lake", "env", "lean", "--run", str(audit_script), str(config_path)],
            lean_dir,
            env,
            out_dir / "axiom_audit.log",
        )
        if rc != 0:
            norm_rc, _ = _report_failure("global axiom audit failed", rc)
            return norm_rc, time.monotonic() - start
        return 0, time.monotonic() - start
    finally:
        audit_script.unlink(missing_ok=True)
        config_path.unlink(missing_ok=True)


def format_summary(
    target_count: int, root_count: int, timings: dict[str, float], timeout_minutes: int, status: str
) -> str:
    """Render a concise Markdown summary table for GITHUB_STEP_SUMMARY."""
    total = sum(timings.values())
    rows = [
        "## Lean Clean-Cache Rebuild & Independent Kernel Check",
        "",
        f"- **Status**: {status}",
        f"- **Registered targets**: {target_count} ({root_count} root modules)",
        f"- **Timeout budget**: {timeout_minutes} min",
        "",
        "| Stage | Elapsed (s) |",
        "|---|---:|",
    ]
    for label, seconds in timings.items():
        rows.append(f"| {label} | {seconds:.1f} |")
    rows.append(f"| **Total** | **{total:.1f}** |")
    return "\n".join(rows) + "\n"


def _write_summary(summary_path: Path | None, text: str) -> None:
    if summary_path is not None:
        with summary_path.open("a", encoding="utf-8") as handle:
            handle.write(text)


def cmd_aeneas_pins(args: argparse.Namespace) -> int:
    pins = load_aeneas_pins(args.root / LEAN_VERIFY_WORKFLOW)
    lines = [f"{key}={value}" for key, value in pins.items()]
    print("\n".join(lines))
    if args.github_env:
        with args.github_env.open("a", encoding="utf-8") as handle:
            handle.write("".join(line + "\n" for line in lines))
    return 0


def cmd_clean_verify(args: argparse.Namespace) -> int:
    targets = lean_verify_ci.load_targets(args.root)
    roots = collect_root_modules(targets)
    out_dir = args.out_dir.resolve()
    out_dir.mkdir(parents=True, exist_ok=True)
    lean_dir = args.root / lean_verify_ci.LEAN_DIR
    env = {k: v for k, v in os.environ.items() if k != "CI"}
    timings: dict[str, float] = {}

    def finish(status: str, code: int) -> int:
        _write_summary(
            args.github_step_summary, format_summary(len(targets), len(roots), timings, args.timeout_minutes, status)
        )
        return code

    raise_stack_limit()
    ensure_clean_build_dir(lean_dir)
    rc, build_out, build_sec = _run_logged(
        ["lake", "-R", "build", *[t["name"] for t in targets]], lean_dir, env, out_dir / "lake_build.log"
    )
    timings["Clean `lake -R build`"] = build_sec
    if rc != 0 or SORRY_RE.search(build_out):
        if rc == 0:
            sys.stderr.write("::error::Lean proof uses sorry\n")
            return finish("FAILED (build)", 1)
        norm_rc, _ = _report_failure("lake -R build failed", rc)
        return finish("FAILED (build)", norm_rc)

    rc, checker_sec = _run_leanchecker(roots, lean_dir, env, out_dir / "leanchecker.log")
    timings["`leanchecker` (C++ kernel replay, per-root)"] = checker_sec
    if rc != 0:
        return finish("FAILED (leanchecker)", rc)

    rc, failed_stage, export_sec, l4l_sec = _run_export_and_lean4lean(roots, lean_dir, env, out_dir)
    timings["`leanexport` (NDJSON export)"] = export_sec
    timings["`lean4lean` (independent Lean 4 kernel)"] = l4l_sec
    if rc != 0:
        return finish(f"FAILED ({failed_stage})", rc)

    rc, axiom_sec = _run_axiom_checks(targets, roots, lean_dir, env, out_dir)
    timings["Axiom audit (all targets + theorems)"] = axiom_sec
    return finish("PASSED" if rc == 0 else "FAILED (axioms)", rc)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python3 scripts/lean_clean_check.py", allow_abbrev=False)
    parser.add_argument("--root", type=Path, default=ROOT)
    sub = parser.add_subparsers(dest="command", required=True)

    p_pins = sub.add_parser("aeneas-pins")
    p_pins.add_argument("--github-env", type=Path)
    p_pins.set_defaults(func=cmd_aeneas_pins)

    p_verify = sub.add_parser("clean-verify")
    p_verify.add_argument("--out-dir", type=Path, required=True)
    p_verify.add_argument("--timeout-minutes", type=int, default=120)
    p_verify.add_argument("--github-step-summary", type=Path)
    p_verify.set_defaults(func=cmd_clean_verify)

    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    args.root = args.root.resolve()
    try:
        return args.func(args)
    except ValueError as exc:
        sys.stderr.write(f"error: {exc}\n")
        return 2


if __name__ == "__main__":
    sys.exit(main())
