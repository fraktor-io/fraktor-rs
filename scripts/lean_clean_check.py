#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Drive .github/workflows/lean-clean-check.yml for clean-cache Lean rebuilds and kernel re-checks (#1998).

Subcommands:
  aeneas-pins   Read the pinned Aeneas release tag and archive SHA-256 hashes from lean-verify.yml.
  clean-verify  Wipe tools/lean/.lake/build, rebuild all registered targets, and verify every target
                with an axiom audit, `leanexport`, `leanchecker --from-export` (C++ kernel replay),
                and Lean FRO's formally-verified independent Apache-2.0 kernels (`con-leche` and
                `con-ron` in `--verified` mode).
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import nullcontext
from dataclasses import dataclass
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

try:
    import resource
except ImportError:  # pragma: no cover - non-POSIX fallback
    resource = None

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent))
import lean_verify_ci

ROOT = Path(__file__).resolve().parent.parent
LEAN_VERIFY_WORKFLOW = Path(".github/workflows/lean-verify.yml")
DEFAULT_STACK_LIMIT_BYTES = 64 * 1024 * 1024
DEFAULT_MAX_JOBS = 3
REQUIRED_AENEAS_PINS = (
    "AENEAS_RELEASE_TAG",
    "AENEAS_SHA256",
    "AENEAS_LEAN_BUILD_SHA256",
    "AENEAS_SHA256_ARM64",
    "AENEAS_LEAN_BUILD_SHA256_ARM64",
)
SORRY_RE = re.compile(r"declaration uses .sorry.")
FUEL_EXHAUSTED_RE = re.compile(r"internal error: fuel exhausted:")

AUDIT_AND_COLLECT_LEAN = """import Lean

open Lean

def allowedAxioms : Array Name := #[`propext, `Classical.choice, `Quot.sound]

-- Built-in kernel constants referenced implicitly by Nat/String literals and reductions
-- (matches Lake.Check.primitiveTargets / builtinTargets in Lean 4).
def kernelPrimitives : Array Name := #[
  `Nat, `Nat.add, `Nat.sub, `Nat.mul, `Nat.pow, `Nat.gcd, `Nat.div, `Nat.mod,
  `Nat.beq, `Nat.ble, `Nat.land, `Nat.lor, `Nat.xor, `Nat.shiftLeft, `Nat.shiftRight,
  `String, `String.mk, `String.ofList, `Char, `Char.ofNat, `List,
  `eagerReduce, `optParam, `autoParam, `semiOutParam, `outParam,
  `Quot, `Quot.mk, `Quot.lift, `Quot.ind
]

def main (args : List String) : IO UInt32 := do
  initSearchPath (← findSysroot)
  let [configPath, declsPath] := args
    | do
        IO.eprintln "error: expected <config.json> <decls.txt>"
        return 2
  let json ← IO.ofExcept <| Json.parse (← IO.FS.readFile configPath)
  let targetName ← IO.ofExcept <| json.getObjValAs? String "target"
  let rootStrs ← IO.ofExcept <| json.getObjValAs? (Array String) "roots"
  let projectStrs ← IO.ofExcept <| json.getObjValAs? (Array String) "project_modules"
  let roots := rootStrs.map String.toName
  if roots.isEmpty then
    IO.eprintln s!"error: no root modules provided for {targetName}"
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
    IO.eprintln s!"error: no matching project modules loaded for {targetName}"
    return 1
  let mut thmCount : Nat := 0
  let mut errors : Array String := #[]
  let mut decls : Array String := #[]
  for (name, info) in env.constants.map₁.toList do
    if let some modIdx := env.getModuleIdxFor? name then
      if targetIdxs.contains modIdx.toNat then
        match info with
        | .axiomInfo _ =>
          errors := errors.push s!"{targetName}: custom axiom declared in project module: {name}"
        | .thmInfo _ =>
          thmCount := thmCount + 1
          let (axs, _) ← Core.CoreM.toIO (Lean.collectAxioms name) { fileName := "<audit>", fileMap := default } { env := env }
          for ax in axs do
            if !allowedAxioms.contains ax then
              errors := errors.push s!"{targetName}: {name}: unexpected axiom {ax}"
          let s := name.toString
          if Syntax.decodeNameLit ("`" ++ s) == some name then
            decls := decls.push s
          else
            errors := errors.push s!"{targetName}: theorem name cannot be exported: {name}"
        | .defnInfo _ | .inductInfo _ | .opaqueInfo _ =>
          if !info.isUnsafe && !info.isPartial && !name.isInternal then
            let s := name.toString
            if Syntax.decodeNameLit ("`" ++ s) == some name then
              decls := decls.push s
        | _ => pure ()
  if !errors.isEmpty then
    for err in errors do
      IO.eprintln s!"::error::{err}"
    return 1
  if decls.isEmpty then
    IO.eprintln s!"error: no exportable project declarations found for {targetName}"
    return 1
  -- Emit kernel primitives FIRST so export-order kernels (con-leche, con-ron) define
  -- Nat/String/Char/Quot before any project declaration whose Expr.lit reduction depends on them.
  let mut ordered : Array String := #[]
  let mut seen : Std.HashSet String := {}
  for prim in kernelPrimitives do
    if env.contains prim then
      let s := prim.toString
      if !seen.contains s then
        seen := seen.insert s
        ordered := ordered.push s
  for d in decls.qsort (· < ·) do
    if !seen.contains d then
      seen := seen.insert d
      ordered := ordered.push d
  IO.FS.writeFile declsPath ("\\n".intercalate ordered.toList ++ "\\n")
  IO.println s!"axiom-audit({targetName}): verified {thmCount} theorems across {targetIdxs.size} modules ({decls.size} project decls, 0 unexpected axioms)"
  return 0
"""


@dataclass(frozen=True)
class LogSink:
    path: Path
    header: str | None = None
    append: bool = False
    lock: threading.Lock | None = None


@dataclass(frozen=True)
class VerifyContext:
    lean_dir: Path
    env: dict[str, str]
    out_dir: Path
    project_modules: list[str]
    audit_script: Path
    io_lock: threading.Lock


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


def _report_failure(label: str, returncode: int, lock: threading.Lock | None = None) -> tuple[int, str]:
    line = f"::error::{label}: {describe_exit_code(returncode)}\n"
    with lock or nullcontext():
        sys.stderr.write(line)
        sys.stderr.flush()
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


def _write_line(log_handle, text: str, lock: threading.Lock | None) -> None:
    with lock or nullcontext():
        log_handle.write(text)
        log_handle.flush()
        sys.stdout.write(text)
        sys.stdout.flush()


def _run_logged(cmd: list[str], cwd: Path, env: dict[str, str], sink: LogSink) -> tuple[int, str, float]:
    """Run cmd while streaming merged stdout/stderr incrementally to stdout and sink.path."""
    start = time.monotonic()
    chunks: list[str] = []
    mode = "a" if sink.append else "w"
    with sink.path.open(mode, encoding="utf-8") as log_handle:
        if sink.header:
            _write_line(log_handle, sink.header, sink.lock)
        with subprocess.Popen(
            cmd, cwd=cwd, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, bufsize=1
        ) as proc:
            if proc.stdout is not None:
                for line in proc.stdout:
                    chunks.append(line)
                    _write_line(log_handle, line, sink.lock)
            rc = proc.wait()
    return rc, "".join(chunks), time.monotonic() - start


def _run_export(
    cmd: list[str], cwd: Path, env: dict[str, str], export_path: Path, stderr_sink: LogSink
) -> tuple[int, float]:
    """Run leanexport writing NDJSON to export_path while streaming stderr to stderr_sink."""
    start = time.monotonic()
    mode = "a" if stderr_sink.append else "w"
    with (
        export_path.open("wb") as export_handle,
        stderr_sink.path.open(mode, encoding="utf-8") as err_handle,
        subprocess.Popen(
            cmd, cwd=cwd, env=env, stdout=export_handle, stderr=subprocess.PIPE, text=True, bufsize=1
        ) as proc,
    ):
        if proc.stderr is not None:
            for line in proc.stderr:
                with stderr_sink.lock or nullcontext():
                    err_handle.write(line)
                    err_handle.flush()
                    sys.stderr.write(line)
                    sys.stderr.flush()
        rc = proc.wait()
    return rc, time.monotonic() - start


def _tool_cmd(env: dict[str, str], tool: str, *args: str) -> list[str]:
    resolved = shutil.which(tool, path=env.get("PATH"))
    return [resolved or tool, *args]


def _resolve_lake_env(lean_dir: Path, base_env: dict[str, str]) -> dict[str, str]:
    """Capture the Lake toolchain environment once so per-target commands avoid repeated `lake env` overhead."""
    cmd = ["lake", "env", sys.executable, "-c", "import json, os; print(json.dumps(dict(os.environ)))"]
    with subprocess.Popen(cmd, cwd=lean_dir, env=base_env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as proc:
        stdout, stderr = proc.communicate()
        rc = proc.returncode
    if rc != 0:
        raise ValueError(f"lake env resolution failed ({describe_exit_code(rc)}): {stderr.strip()}")
    try:
        parsed = json.loads(stdout)
    except json.JSONDecodeError as exc:
        raise ValueError(f"lake env returned invalid JSON: {exc}") from exc
    if not isinstance(parsed, dict):
        raise ValueError("lake env returned non-mapping environment")
    return {str(k): str(v) for k, v in parsed.items()}


def _check_axioms_file(target: dict, ctx: VerifyContext) -> tuple[int, float]:
    axioms_file = target.get("axioms_file")
    if not axioms_file:
        return 0, 0.0
    name = target["name"]
    rc, output, elapsed = _run_logged(
        _tool_cmd(ctx.env, "lean", axioms_file),
        ctx.lean_dir,
        ctx.env,
        LogSink(ctx.out_dir / f"{name}_axioms.txt", lock=ctx.io_lock),
    )
    if rc != 0:
        return _report_failure(f"{name} axioms check failed", rc, ctx.io_lock)[0], elapsed
    errors = lean_verify_ci.check_axioms_output(output)
    if errors:
        with ctx.io_lock:
            sys.stderr.write(f"::error::{name} axioms check failed: {'; '.join(errors)}\n")
            sys.stderr.flush()
        return 1, elapsed
    return 0, elapsed


def _audit_and_export_decls(target: dict, target_roots: list[str], ctx: VerifyContext) -> tuple[int, list[str], float]:
    name = target["name"]
    with tempfile.NamedTemporaryFile("w", suffix=".json", encoding="utf-8", delete=False) as cfg_handle:
        json.dump({"target": name, "roots": target_roots, "project_modules": ctx.project_modules}, cfg_handle)
        cfg_path = Path(cfg_handle.name)
    with tempfile.NamedTemporaryFile("w", suffix=".txt", encoding="utf-8", delete=False) as decl_handle:
        decls_path = Path(decl_handle.name)
    try:
        rc, _, elapsed = _run_logged(
            _tool_cmd(ctx.env, "lean", "--run", str(ctx.audit_script), str(cfg_path), str(decls_path)),
            ctx.lean_dir,
            ctx.env,
            LogSink(ctx.out_dir / "axiom_audit.log", append=True, lock=ctx.io_lock),
        )
        if rc != 0:
            return _report_failure(f"{name} axiom audit failed", rc, ctx.io_lock)[0], [], elapsed
        decls = [line.strip() for line in decls_path.read_text(encoding="utf-8").splitlines() if line.strip()]
        if not decls:
            return _report_failure(f"{name} exported declaration list is empty", 1, ctx.io_lock)[0], [], elapsed
        return 0, decls, elapsed
    finally:
        cfg_path.unlink(missing_ok=True)
        decls_path.unlink(missing_ok=True)


def _run_kernel_check(stage: str, cmd: list[str], log_path: Path, header: str, ctx: VerifyContext) -> tuple[int, float]:
    rc, _, elapsed = _run_logged(cmd, ctx.lean_dir, ctx.env, LogSink(log_path, header=header, append=True, lock=ctx.io_lock))
    if rc != 0:
        norm_rc, err_line = _report_failure(f"{stage} failed", rc, ctx.io_lock)
        with ctx.io_lock, log_path.open("a", encoding="utf-8") as handle:
            handle.write(err_line)
            handle.flush()
        return norm_rc, elapsed
    return 0, elapsed


def _run_independent_kernels(
    tag: str, name: str, decl_count: int, export_path: Path, ctx: VerifyContext
) -> tuple[int, str | None, dict[str, float]]:
    """Run con-leche and con-ron (--verified), falling back to lean4lean ONLY on exit-3 fuel exhaustion."""
    times = {"con-leche": 0.0, "con-ron": 0.0, "lean4lean": 0.0}
    fuel_exhausted = False
    for stage, log_name in (("con-leche", "con_leche.log"), ("con-ron", "con_ron.log")):
        cmd = _tool_cmd(ctx.env, stage, "--verified", "--jobs=1", str(export_path))
        log_path = ctx.out_dir / log_name
        header = f"=== [{tag}] {stage} --verified {name} ({decl_count} decls) ===\n"
        rc, output, elapsed = _run_logged(cmd, ctx.lean_dir, ctx.env, LogSink(log_path, header=header, append=True, lock=ctx.io_lock))
        times[stage] = elapsed
        if rc == 0:
            continue
        if rc == 3 and FUEL_EXHAUSTED_RE.search(output):
            fuel_exhausted = True
            break
        norm_rc, err_line = _report_failure(f"{stage} --verified ({name}) failed", rc, ctx.io_lock)
        with ctx.io_lock, log_path.open("a", encoding="utf-8") as handle:
            handle.write(err_line)
            handle.flush()
        return norm_rc, stage, times
    if fuel_exhausted:
        rc, elapsed = _run_kernel_check(
            f"lean4lean --import ({name})",
            _tool_cmd(ctx.env, "lean4lean", "--import", str(export_path)),
            ctx.out_dir / "lean4lean.log",
            f"=== [{tag}] lean4lean --import {name} ({decl_count} decls, fuel fallback) ===\n",
            ctx,
        )
        times["lean4lean"] = elapsed
        if rc != 0:
            return rc, "lean4lean", times
    return 0, None, times


def _replay_target_export(
    tag: str, name: str, target_roots: list[str], decls: list[str], ctx: VerifyContext
) -> tuple[int, str | None, dict[str, float], float]:
    export_path = ctx.out_dir / f".{name}.exported.ndjson"
    times = {"leanexport": 0.0, "leanchecker": 0.0, "con-leche": 0.0, "con-ron": 0.0, "lean4lean": 0.0}
    try:
        rc, exp_sec = _run_export(
            _tool_cmd(ctx.env, "leanexport", *target_roots, "--", *decls),
            ctx.lean_dir,
            ctx.env,
            export_path,
            LogSink(ctx.out_dir / "leanexport.stderr.log", append=True, lock=ctx.io_lock),
        )
        times["leanexport"] = exp_sec
        if rc != 0:
            norm_rc, _ = _report_failure(f"leanexport failed for {name} ({tag})", rc, ctx.io_lock)
            return norm_rc, "leanexport", times, 0.0
        size_mib = export_path.stat().st_size / (1024 * 1024) if export_path.exists() else 0.0

        rc, chk_sec = _run_kernel_check(
            f"leanchecker --from-export ({name})",
            _tool_cmd(ctx.env, "leanchecker", "--from-export", str(export_path)),
            ctx.out_dir / "leanchecker.log",
            f"=== [{tag}] leanchecker --from-export {name} ({len(decls)} decls) ===\n",
            ctx,
        )
        times["leanchecker"] = chk_sec
        if rc != 0:
            return rc, "leanchecker", times, size_mib

        rc, stage, ind_times = _run_independent_kernels(tag, name, len(decls), export_path, ctx)
        times.update(ind_times)
        return rc, stage, times, size_mib
    finally:
        export_path.unlink(missing_ok=True)


def _verify_single_target(
    index: int, total: int, target: dict, ctx: VerifyContext
) -> tuple[int, str | None, dict[str, float]]:
    """Audit axioms, export project decls + transitive closure, and replay via leanchecker and independent kernels.

    Per-target `leanexport <roots> -- <decls>` avoids cross-target Aeneas `FunsExternal` name collisions.
    `leanchecker --from-export` avoids the Lean v4.36.0 `findOLean` root-cache use-after-free SIGSEGV in
    multi-module `.olean` `replayFromImports` (leanprover/lean4#16267, #2089). `con-leche` and `con-ron`
    (Apache-2.0, Lean FRO's bundled `lake check --paranoid` kernels in v4.36.0) replay in export order,
    with `lean4lean --import` (Apache-2.0) verifying targets where `con-leche`/`con-ron` exhaust fixed whnf fuel.
    """
    name, tag = target["name"], f"{index}/{total}"
    target_roots = target.get("roots", [name])
    stage_times = {
        "axioms": 0.0,
        "leanexport": 0.0,
        "leanchecker": 0.0,
        "con-leche": 0.0,
        "con-ron": 0.0,
        "lean4lean": 0.0,
    }

    rc, ax_file_sec = _check_axioms_file(target, ctx)
    stage_times["axioms"] += ax_file_sec
    if rc != 0:
        return rc, "axioms", stage_times

    rc, decls, audit_sec = _audit_and_export_decls(target, target_roots, ctx)
    stage_times["axioms"] += audit_sec
    if rc != 0:
        return rc, "axioms", stage_times

    rc, failed_stage, replay_times, size_mib = _replay_target_export(tag, name, target_roots, decls, ctx)
    stage_times.update(replay_times)
    if rc != 0:
        return rc, failed_stage, stage_times

    l4l_note = f", lean4lean={stage_times['lean4lean']:.1f}s" if stage_times["lean4lean"] > 0.0 else ""
    with ctx.io_lock:
        sys.stdout.write(
            f"[{tag}] {name}: OK (export={size_mib:.1f} MiB/{stage_times['leanexport']:.1f}s, "
            f"leanchecker={stage_times['leanchecker']:.1f}s, con-leche={stage_times['con-leche']:.1f}s, "
            f"con-ron={stage_times['con-ron']:.1f}s{l4l_note}, axioms={stage_times['axioms']:.1f}s)\n"
        )
        sys.stdout.flush()
    return 0, None, stage_times


def _verify_all_targets(
    targets: list[dict], ctx: VerifyContext, jobs: int
) -> tuple[int, str | None, dict[str, float]]:
    if not targets:
        raise ValueError("no registered Lean targets to verify")
    for log_name in ("axiom_audit.log", "leanexport.stderr.log", "leanchecker.log", "con_leche.log", "con_ron.log", "lean4lean.log"):
        (ctx.out_dir / log_name).write_text("", encoding="utf-8")
    total = len(targets)
    totals = {"axioms": 0.0, "leanexport": 0.0, "leanchecker": 0.0, "con-leche": 0.0, "con-ron": 0.0, "lean4lean": 0.0}
    workers = max(1, min(jobs, total))
    failed_rc, failed_stage = 0, None
    t_wall = time.monotonic()

    if workers == 1:
        for index, target in enumerate(targets, start=1):
            rc, stage, times = _verify_single_target(index, total, target, ctx)
            for key, sec in times.items():
                totals[key] += sec
            if rc != 0:
                failed_rc, failed_stage = rc, stage
                break
    else:
        with ThreadPoolExecutor(max_workers=workers) as pool:
            futures = {
                pool.submit(_verify_single_target, index, total, target, ctx): target["name"]
                for index, target in enumerate(targets, start=1)
            }
            for future in as_completed(futures):
                if future.cancelled():
                    continue
                rc, stage, times = future.result()
                for key, sec in times.items():
                    totals[key] += sec
                if rc != 0 and failed_rc == 0:
                    failed_rc, failed_stage = rc, stage
                    for pending in futures:
                        pending.cancel()

    wall = time.monotonic() - t_wall
    timings = {
        f"`leanexport` (NDJSON export, sum across {total} targets)": totals["leanexport"],
        f"`leanchecker` (C++ kernel `--from-export`, sum across {total} targets)": totals["leanchecker"],
        f"`con-leche` (independent verified Lean 4 kernel, sum across {total} targets)": totals["con-leche"],
        f"`con-ron` (independent verified native kernel, sum across {total} targets)": totals["con-ron"],
        f"`lean4lean` (independent Lean 4 kernel fallback on fuel limit, sum)": totals["lean4lean"],
        f"Axiom audit (all {total} targets + theorems, sum)": totals["axioms"],
        f"Verification wall-clock ({workers} worker{'s' if workers != 1 else ''})": wall,
    }
    return failed_rc, failed_stage, timings


def format_summary(
    target_count: int, root_count: int, timings: dict[str, float], timeout_minutes: int, status: str
) -> str:
    """Render a concise Markdown summary table for GITHUB_STEP_SUMMARY."""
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
        ["lake", "-R", "build", *[t["name"] for t in targets]], lean_dir, env, LogSink(out_dir / "lake_build.log")
    )
    timings["Clean `lake -R build`"] = build_sec
    if rc != 0 or SORRY_RE.search(build_out):
        if rc == 0:
            sys.stderr.write("::error::Lean proof uses sorry\n")
            return finish("FAILED (build)", 1)
        norm_rc, _ = _report_failure("lake -R build failed", rc)
        return finish("FAILED (build)", norm_rc)

    lake_env = _resolve_lake_env(lean_dir, env)
    project_modules = collect_project_modules(targets, lean_dir)
    with tempfile.NamedTemporaryFile("w", suffix=".lean", encoding="utf-8", delete=False) as handle:
        handle.write(AUDIT_AND_COLLECT_LEAN)
        audit_script = Path(handle.name)
    try:
        ctx = VerifyContext(lean_dir, lake_env, out_dir, project_modules, audit_script, threading.Lock())
        rc, failed_stage, verify_timings = _verify_all_targets(targets, ctx, args.jobs)
        timings.update(verify_timings)
        return finish("PASSED" if rc == 0 else f"FAILED ({failed_stage})", rc)
    finally:
        audit_script.unlink(missing_ok=True)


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
    p_verify.add_argument("--jobs", type=int, default=min(DEFAULT_MAX_JOBS, os.cpu_count() or 1))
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
