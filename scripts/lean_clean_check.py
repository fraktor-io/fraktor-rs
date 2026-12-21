#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Drive .github/workflows/lean-clean-check.yml for clean-cache Lean rebuilds and kernel re-checks (#1998).

Subcommands:
  aeneas-pins   Read the pinned Aeneas release tag and archive SHA-256 hashes from lean-verify.yml.
  clean-verify  Wipe tools/lean/.lake/build, rebuild all registered targets, and verify every target
                with an axiom audit, `leanexport`, `leanchecker --from-export` (C++ kernel replay),
                and Lean FRO's formally-verified independent Apache-2.0 kernels (`con-leche` and
                `con-ron` in `--verified` mode, falling back to `lean4lean --import` only on
                exit-3 fixed-fuel exhaustion).
"""

from __future__ import annotations

import argparse
import os
import re
import shutil
import sys
import threading
from dataclasses import dataclass
from pathlib import Path

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent))
import lean_clean_check_runner as runner
import lean_verify_ci

ROOT = Path(__file__).resolve().parent.parent
LEAN_VERIFY_WORKFLOW = Path(".github/workflows/lean-verify.yml")
DEFAULT_MAX_JOBS = 3
REQUIRED_AENEAS_PINS = (
    "AENEAS_RELEASE_TAG",
    "AENEAS_SHA256",
    "AENEAS_LEAN_BUILD_SHA256",
    "AENEAS_SHA256_ARM64",
    "AENEAS_LEAN_BUILD_SHA256_ARM64",
)
SORRY_RE = re.compile(r"declaration uses .sorry.")
SHARD_SPEC_RE = re.compile(r"^([1-9][0-9]*)/([1-9][0-9]*)$")

AUDIT_SCRIPT_PATH = runner.AUDIT_SCRIPT_PATH
LogSink = runner.LogSink
VerifyContext = runner.VerifyContext
describe_exit_code = runner.describe_exit_code
normalize_exit_code = runner.normalize_exit_code
raise_stack_limit = runner.raise_stack_limit


@dataclass(frozen=True)
class ShardSpec:
    index: int
    total: int

    @property
    def label(self) -> str:
        return f"{self.index}/{self.total}"


@dataclass(frozen=True)
class SummaryReport:
    target_count: int
    total_target_count: int
    root_count: int
    timings: dict[str, float]
    timeout_minutes: int
    status: str
    shard: ShardSpec | None = None


def parse_shard(raw: str) -> ShardSpec:
    """Parse a 1-indexed `<i/N>` shard specifier with `1 <= i <= N`."""
    match = SHARD_SPEC_RE.fullmatch(raw)
    if match is None:
        raise ValueError(
            f"invalid --shard {raw!r}: expected '<index>/<total>' with positive integers (1 <= index <= total)"
        )
    index, total = int(match.group(1)), int(match.group(2))
    if index > total:
        raise ValueError(f"invalid --shard {raw!r}: shard index {index} exceeds total {total}")
    return ShardSpec(index=index, total=total)


def select_shard_targets(targets: list[dict], shard: ShardSpec) -> list[dict]:
    """Deterministically partition targets across `shard.total` shards via round-robin over sorted names."""
    ordered = sorted(targets, key=lambda target: target["name"])
    return ordered[shard.index - 1 :: shard.total]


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


def format_summary(report: SummaryReport) -> str:
    """Render a concise Markdown summary table for GITHUB_STEP_SUMMARY."""
    rows = ["## Lean Clean-Cache Rebuild & Independent Kernel Check", "", f"- **Status**: {report.status}"]
    if report.shard is not None:
        rows.append(f"- **Shard**: {report.shard.label}")
        rows.append(
            f"- **Shard targets**: {report.target_count} of {report.total_target_count} registered "
            f"({report.root_count} root modules)"
        )
    else:
        rows.append(f"- **Registered targets**: {report.target_count} ({report.root_count} root modules)")
    rows.extend([f"- **Timeout budget**: {report.timeout_minutes} min", "", "| Stage | Elapsed (s) |", "|---|---:|"])
    for label, seconds in report.timings.items():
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
    all_targets = lean_verify_ci.load_targets(args.root)
    shard = parse_shard(args.shard) if args.shard is not None else None
    targets = select_shard_targets(all_targets, shard) if shard is not None else all_targets
    if not targets:
        label = shard.label if shard is not None else "all"
        raise ValueError(f"shard {label} selected no targets ({len(all_targets)} registered)")
    roots = collect_root_modules(targets)
    out_dir = args.out_dir.resolve()
    out_dir.mkdir(parents=True, exist_ok=True)
    lean_dir = args.root / lean_verify_ci.LEAN_DIR
    env = {k: v for k, v in os.environ.items() if k != "CI"}
    timings: dict[str, float] = {}

    def finish(status: str, code: int) -> int:
        report = SummaryReport(
            target_count=len(targets),
            total_target_count=len(all_targets),
            root_count=len(roots),
            timings=timings,
            timeout_minutes=args.timeout_minutes,
            status=status,
            shard=shard,
        )
        _write_summary(args.github_step_summary, format_summary(report))
        return code

    raise_stack_limit()
    ensure_clean_build_dir(lean_dir)
    rc, build_out, build_sec = runner.run_logged(
        ["lake", "-R", "build", *[t["name"] for t in targets]], lean_dir, env, LogSink(out_dir / "lake_build.log")
    )
    timings["Clean `lake -R build`"] = build_sec
    if rc != 0 or SORRY_RE.search(build_out):
        if rc == 0:
            sys.stderr.write("::error::Lean proof uses sorry\n")
            return finish("FAILED (build)", 1)
        norm_rc, _ = runner.report_failure("lake -R build failed", rc)
        return finish("FAILED (build)", norm_rc)

    lake_env = runner.resolve_lake_env(lean_dir, env)
    project_modules = collect_project_modules(all_targets, lean_dir)
    if not AUDIT_SCRIPT_PATH.is_file():
        raise ValueError(f"missing audit script: {AUDIT_SCRIPT_PATH}")
    ctx = VerifyContext(lean_dir, lake_env, out_dir, project_modules, AUDIT_SCRIPT_PATH, threading.Lock())
    rc, failed_stage, verify_timings = runner.verify_all_targets(targets, ctx, args.jobs)
    timings.update(verify_timings)
    return finish("PASSED" if rc == 0 else f"FAILED ({failed_stage})", rc)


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
    p_verify.add_argument("--shard", type=str, default=None, help="1-indexed shard spec <i/N> for parallel runs")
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
