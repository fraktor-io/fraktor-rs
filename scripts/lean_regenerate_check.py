#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Re-extract Lean from changed Rust targets with Charon/Aeneas and check diff (#2062)."""

from __future__ import annotations

import argparse
import difflib
import os
import subprocess
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import lean_verify_ci  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent


def find_aeneas_dir(root: Path) -> Path:
    env_dir = os.environ.get("AENEAS_DIR")
    return Path(env_dir) if env_dir else root / "tools" / "lean" / ".aeneas"


def run_step(cmd: list[str], cwd: Path) -> None:
    result = subprocess.run(cmd, cwd=cwd, check=False)
    if result.returncode != 0:
        sys.exit(result.returncode)


def diff_generated(generated: Path, committed: Path) -> str:
    gen_lines = generated.read_text(encoding="utf-8").splitlines(keepends=True)
    com_lines = committed.read_text(encoding="utf-8").splitlines(keepends=True)
    return "".join(difflib.unified_diff(com_lines, gen_lines, fromfile=str(committed), tofile=str(generated)))


def regenerate_target(root: Path, build_sh: Path, target: dict) -> list[str]:
    ext = target.get("extract")
    if not ext:
        return []
    with tempfile.TemporaryDirectory() as tmp:
        out_dir = Path(tmp)
        llbc = out_dir / ext["llbc_name"]
        gen_dir = out_dir / "gen"
        charon_cmd = ["bash", str(build_sh), "charon", "cargo", "--preset=aeneas"]
        if ext.get("start_from"):
            charon_cmd.append(f"--start-from={ext['start_from']}")
        if ext.get("rustc_cap_lints"):
            charon_cmd.append("--rustc-arg=--cap-lints=warn")
        charon_cmd.extend(["--dest-file", str(llbc), "--", *ext.get("cargo_args", [])])
        run_step(charon_cmd, cwd=root / ext["crate_dir"])

        aeneas_cmd = [
            "bash",
            str(build_sh),
            "aeneas",
            "-backend",
            "lean",
            "-no-progress-bar",
            *ext.get("aeneas_flags", []),
            "-dest",
            str(gen_dir),
            str(llbc),
        ]
        run_step(aeneas_cmd, cwd=out_dir)

        drifts: list[str] = []
        for entry in ext.get("generated_files", []):
            gen_file = gen_dir / entry["generated"]
            com_file = root / entry["committed"]
            if not gen_file.is_file():
                drifts.append(f"missing regenerated Lean file: {gen_file}")
                continue
            if not com_file.is_file():
                drifts.append(f"missing committed Lean file: {com_file}")
                continue
            delta = diff_generated(gen_file, com_file)
            if delta:
                drifts.append(delta)
        return drifts


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python3 scripts/lean_regenerate_check.py", allow_abbrev=False)
    parser.add_argument("--root", type=Path, default=ROOT)
    parser.add_argument("targets", nargs="+", help="target names from tools/lean/targets/<Name>.json")
    args = parser.parse_args(argv)

    root = args.root.resolve()
    build_sh = root / "tools" / "lean" / "scripts" / "build.sh"
    aeneas_dir = find_aeneas_dir(root)
    if not build_sh.is_file() or not (aeneas_dir / "charon").is_file() or not (aeneas_dir / "aeneas").is_file():
        sys.stderr.write(
            "error: 'charon' and 'aeneas' under tools/lean/.aeneas (or $AENEAS_DIR) are required "
            "to regenerate Lean for changed Rust targets (#2062).\n"
        )
        return 2

    try:
        targets = lean_verify_ci.resolve_targets(lean_verify_ci.load_targets(root), args.targets)
    except ValueError as exc:
        sys.stderr.write(f"error: {exc}\n")
        return 2
    all_drifts: list[str] = []
    for target in targets:
        all_drifts.extend(regenerate_target(root, build_sh, target))

    if all_drifts:
        sys.stderr.write("error: regenerated Lean differs from committed Lean (#2062):\n")
        for drift in all_drifts:
            sys.stderr.write(drift + "\n")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
