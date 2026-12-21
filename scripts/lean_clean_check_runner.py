#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Subprocess streaming and per-target kernel verification runner for scripts/lean_clean_check.py (#1998, #2089)."""

from __future__ import annotations

import json
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import nullcontext
from dataclasses import dataclass
from pathlib import Path

try:
    import resource
except ImportError:  # pragma: no cover - non-POSIX fallback
    resource = None

sys.path.insert(0, str(Path(__file__).resolve().parent))
import lean_verify_ci

DEFAULT_STACK_LIMIT_BYTES = 64 * 1024 * 1024
FUEL_EXHAUSTED_RE = re.compile(r"internal error: fuel exhausted:")
AUDIT_SCRIPT_PATH = Path(__file__).resolve().parent / "lean_clean_check_audit.lean"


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


def report_failure(label: str, returncode: int, lock: threading.Lock | None = None) -> tuple[int, str]:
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


def run_logged(cmd: list[str], cwd: Path, env: dict[str, str], sink: LogSink) -> tuple[int, str, float]:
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


def resolve_lake_env(lean_dir: Path, base_env: dict[str, str]) -> dict[str, str]:
    """Capture the Lake toolchain environment once so per-target commands avoid repeated `lake env` overhead."""
    cmd = ["lake", "env", sys.executable, "-c", "import json, os; print(json.dumps(dict(os.environ)))"]
    with subprocess.Popen(
        cmd, cwd=lean_dir, env=base_env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True
    ) as proc:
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
    rc, output, elapsed = run_logged(
        _tool_cmd(ctx.env, "lean", axioms_file),
        ctx.lean_dir,
        ctx.env,
        LogSink(ctx.out_dir / f"{name}_axioms.txt", lock=ctx.io_lock),
    )
    if rc != 0:
        return report_failure(f"{name} axioms check failed", rc, ctx.io_lock)[0], elapsed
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
        rc, _, elapsed = run_logged(
            _tool_cmd(ctx.env, "lean", "--run", str(ctx.audit_script), str(cfg_path), str(decls_path)),
            ctx.lean_dir,
            ctx.env,
            LogSink(ctx.out_dir / "axiom_audit.log", append=True, lock=ctx.io_lock),
        )
        if rc != 0:
            return report_failure(f"{name} axiom audit failed", rc, ctx.io_lock)[0], [], elapsed
        decls = [line.strip() for line in decls_path.read_text(encoding="utf-8").splitlines() if line.strip()]
        if not decls:
            return report_failure(f"{name} exported declaration list is empty", 1, ctx.io_lock)[0], [], elapsed
        return 0, decls, elapsed
    finally:
        cfg_path.unlink(missing_ok=True)
        decls_path.unlink(missing_ok=True)


def _run_kernel_check(stage: str, cmd: list[str], log_path: Path, header: str, ctx: VerifyContext) -> tuple[int, float]:
    rc, _, elapsed = run_logged(
        cmd, ctx.lean_dir, ctx.env, LogSink(log_path, header=header, append=True, lock=ctx.io_lock)
    )
    if rc != 0:
        norm_rc, err_line = report_failure(f"{stage} failed", rc, ctx.io_lock)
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
        rc, output, elapsed = run_logged(
            cmd, ctx.lean_dir, ctx.env, LogSink(log_path, header=header, append=True, lock=ctx.io_lock)
        )
        times[stage] = elapsed
        if rc == 0:
            continue
        if rc == 3 and FUEL_EXHAUSTED_RE.search(output):
            fuel_exhausted = True
            break
        norm_rc, err_line = report_failure(f"{stage} --verified ({name}) failed", rc, ctx.io_lock)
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
            norm_rc, _ = report_failure(f"leanexport failed for {name} ({tag})", rc, ctx.io_lock)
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


LOG_FILES = (
    "axiom_audit.log",
    "leanexport.stderr.log",
    "leanchecker.log",
    "con_leche.log",
    "con_ron.log",
    "lean4lean.log",
)


def _empty_times() -> dict[str, float]:
    return {"axioms": 0.0, "leanexport": 0.0, "leanchecker": 0.0, "con-leche": 0.0, "con-ron": 0.0, "lean4lean": 0.0}


def verify_single_target(
    index: int, total: int, target: dict, ctx: VerifyContext
) -> tuple[int, str | None, dict[str, float]]:
    """Audit axioms, export project decls + transitive closure, and replay via leanchecker and independent kernels."""
    name, tag = target["name"], f"{index}/{total}"
    target_roots, stage_times = target.get("roots", [name]), _empty_times()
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


def verify_all_targets(targets: list[dict], ctx: VerifyContext, jobs: int) -> tuple[int, str | None, dict[str, float]]:
    if not targets:
        raise ValueError("no registered Lean targets to verify")
    for log_name in LOG_FILES:
        (ctx.out_dir / log_name).write_text("", encoding="utf-8")
    total, totals = len(targets), _empty_times()
    workers = max(1, min(jobs, total))
    failed_rc, failed_stage = 0, None
    t_wall = time.monotonic()

    if workers == 1:
        for index, target in enumerate(targets, start=1):
            rc, stage, times = verify_single_target(index, total, target, ctx)
            for key, sec in times.items():
                totals[key] += sec
            if rc != 0:
                failed_rc, failed_stage = rc, stage
                break
    else:
        with ThreadPoolExecutor(max_workers=workers) as pool:
            futures = {
                pool.submit(verify_single_target, index, total, target, ctx): target["name"]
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
        "`lean4lean` (independent Lean 4 kernel fallback on fuel limit, sum)": totals["lean4lean"],
        f"Axiom audit (all {total} targets + theorems, sum)": totals["axioms"],
        f"Verification wall-clock ({workers} worker{'s' if workers != 1 else ''})": wall,
    }
    return failed_rc, failed_stage, timings
