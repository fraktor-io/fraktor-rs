#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Verify fraktor-examples structure and compare each example's stdout against expected/**/*.out.

Usage:
    python3 scripts/check_examples_output.py [--all-features] [--check-structure-only]
"""

from __future__ import annotations

import argparse
import difflib
import subprocess
import sys
from collections.abc import Callable
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
Runner = Callable[[Path, str, bool], tuple[int, str, str]]


def discover_stems(directory: Path, suffix: str) -> list[str]:
    """Return the sorted paths of the `suffix` files below `directory`, relative to it and without the suffix."""
    if not directory.is_dir():
        return []
    return sorted(
        path.relative_to(directory).with_suffix("").as_posix()
        for path in directory.rglob(f"*{suffix}")
        if path.is_file()
    )


def example_name(stem: str) -> str:
    """Return the name Cargo knows the example by: the last part of its relative path."""
    return stem.rsplit("/", 1)[-1]


def has_header_run_command(source: str, example: str) -> bool:
    """True when the leading `//!` doc comment contains the `cargo run` command for `example`."""
    expected_cmd = f"cargo run -p fraktor-examples --example {example}"
    for line in source.splitlines():
        stripped = line.strip()
        if stripped and not stripped.startswith("//"):
            break
        if line.startswith("//!") and expected_cmd in line:
            return True
    return False


def check_structure(examples_dir: Path) -> list[str]:
    """Check 1-to-1 correspondence of examples/**/*.rs and expected/**/*.out plus `//!` headers."""
    errors: list[str] = []
    rs_dir = examples_dir / "examples"
    expected_dir = examples_dir / "expected"
    examples = discover_stems(rs_dir, ".rs")
    expected = discover_stems(expected_dir, ".out")

    if not examples:
        errors.append(f"no runnable examples found under {rs_dir}")
        return errors

    missing_expected = sorted(set(examples) - set(expected))
    orphan_expected = sorted(set(expected) - set(examples))
    for name in missing_expected:
        errors.append(f"example `{name}` is missing expected output file {expected_dir / f'{name}.out'}")
    for name in orphan_expected:
        errors.append(f"expected output `{name}.out` has no matching example under {rs_dir}")

    for stem in examples:
        name = example_name(stem)
        source_path = rs_dir / f"{stem}.rs"
        source = source_path.read_text(encoding="utf-8")
        if not has_header_run_command(source, name):
            errors.append(
                f"{source_path} must document `cargo run -p fraktor-examples --example {name}` in its leading `//!` header"
            )
    return errors


def verify_stdout(example: str, actual: str, expected: str) -> str | None:
    """Return a unified diff when `actual` and `expected` differ (normalized to LF), else None."""
    norm_actual = actual.replace("\r\n", "\n")
    norm_expected = expected.replace("\r\n", "\n")
    if norm_actual == norm_expected:
        return None
    diff = "".join(
        difflib.unified_diff(
            norm_expected.splitlines(keepends=True),
            norm_actual.splitlines(keepends=True),
            fromfile=f"expected/{example}.out",
            tofile=f"actual/{example}.stdout",
        )
    )
    return f"example `{example}` stdout mismatch:\n{diff}"


def run_example(root: Path, example: str, all_features: bool = False) -> tuple[int, str, str]:
    """Run one `fraktor-examples` binary with Cargo and return `(returncode, stdout, stderr)`."""
    command = ["cargo", "run", "--quiet", "--locked", "-p", "fraktor-examples"]
    if all_features:
        command.append("--all-features")
    command.extend(["--example", example])
    completed = subprocess.run(command, cwd=root, capture_output=True, text=True, check=False)
    return completed.returncode, completed.stdout, completed.stderr


def verify_all(
    root: Path,
    examples_dir: Path,
    *,
    all_features: bool = False,
    structure_only: bool = False,
    runner: Runner = run_example,
) -> list[str]:
    """Verify structure and (unless `structure_only`) execute every example against expected/**/*.out."""
    errors = check_structure(examples_dir)
    if errors or structure_only:
        return errors

    examples = discover_stems(examples_dir / "examples", ".rs")
    for stem in examples:
        name = example_name(stem)
        code, stdout, stderr = runner(root, name, all_features)
        if code != 0:
            errors.append(f"example `{name}` exited with {code}\n{stderr}".rstrip())
            continue
        expected = (examples_dir / "expected" / f"{stem}.out").read_text(encoding="utf-8")
        mismatch = verify_stdout(name, stdout, expected)
        if mismatch is not None:
            errors.append(mismatch)
    return errors


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--root", type=Path, default=ROOT)
    parser.add_argument("--examples-dir", type=Path, default=None)
    parser.add_argument("--all-features", action="store_true")
    parser.add_argument("--check-structure-only", action="store_true")
    args = parser.parse_args(argv)

    root = args.root.resolve()
    examples_dir = (args.examples_dir if args.examples_dir is not None else root / "examples").resolve()
    errors = verify_all(root, examples_dir, all_features=args.all_features, structure_only=args.check_structure_only)
    for error in errors:
        print(f"ERROR: {error}", file=sys.stderr)
    count = len(discover_stems(examples_dir / "examples", ".rs"))
    print(f"examples output check: {count} example(s) checked, {len(errors)} error(s)")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
