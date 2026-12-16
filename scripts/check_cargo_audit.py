#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Run `cargo audit` against every tracked Cargo.lock and fail on any RustSec vulnerability (#505).

Warnings (unmaintained, unsound, yanked) are listed in the summary and pass
unless `--deny-warnings` is given. A report that cannot be read, a missing
`cargo-audit`, or a non-zero exit without vulnerabilities fails closed.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from check_cargo_deny_licenses import ROOT, tracked_lockfiles  # noqa: E402


@dataclass(frozen=True)
class Finding:
    kind: str
    package: str
    version: str
    advisory_id: str | None
    title: str | None


@dataclass(frozen=True)
class Audit:
    lockfile: Path
    vulnerabilities: tuple[Finding, ...] = ()
    warnings: tuple[Finding, ...] = ()
    error: str | None = None


def finding(kind: str, entry: dict) -> Finding:
    advisory = entry.get("advisory") or {}
    package = entry["package"]
    return Finding(kind, package["name"], package["version"], advisory.get("id"), advisory.get("title"))


def parse_report(lockfile: Path, returncode: int, stdout: str, stderr: str) -> Audit:
    """Read one `cargo audit --json` run. Anything but a well-formed report is an error."""
    try:
        data = json.loads(stdout)
        listed = data["vulnerabilities"]["list"]
        warned = data["warnings"]
        if not isinstance(listed, list) or not isinstance(warned, dict):
            raise TypeError("unexpected report shape")
        vulnerabilities = tuple(finding("vulnerability", entry) for entry in listed)
        warnings = tuple(finding(kind, entry) for kind, entries in sorted(warned.items()) for entry in entries)
    except (ValueError, KeyError, TypeError) as error:
        return Audit(lockfile, error=f"unreadable cargo-audit report ({error}, exit {returncode})\n{stderr.strip()}")
    if returncode != 0 and not vulnerabilities:
        return Audit(lockfile, error=f"cargo-audit exited {returncode} without vulnerabilities\n{stderr.strip()}")
    return Audit(lockfile, vulnerabilities, warnings)


def audit(binary: str, root: Path, lockfile: Path) -> Audit:
    result = subprocess.run(
        [binary, "audit", "--file", lockfile.as_posix(), "--json"],
        cwd=root,
        capture_output=True,
        text=True,
        check=False,
    )
    return parse_report(lockfile, result.returncode, result.stdout, result.stderr)


def cell(value: str | None) -> str:
    if not value:
        return "-"
    return " ".join(value.split()).replace("|", "\\|")


def render_summary(audits: list[Audit]) -> str:
    lines = [
        "## cargo-audit",
        "",
        f"Cargo.lock files scanned: {len(audits)}",
        "",
        "| Cargo.lock | Vulnerabilities | Warnings |",
        "|---|---|---|",
    ]
    for result in audits:
        if result.error is not None:
            lines.append(f"| `{result.lockfile.as_posix()}` | error | error |")
        else:
            lines.append(f"| `{result.lockfile.as_posix()}` | {len(result.vulnerabilities)} | {len(result.warnings)} |")
    findings = [(result.lockfile, item) for result in audits for item in (*result.vulnerabilities, *result.warnings)]
    if findings:
        lines += ["", "| Cargo.lock | Kind | Package | Advisory | Title |", "|---|---|---|---|---|"]
        for lockfile, item in findings:
            lines.append(
                f"| `{lockfile.as_posix()}` | {item.kind} | `{cell(item.package)}` {cell(item.version)} "
                f"| {cell(item.advisory_id)} | {cell(item.title)} |"
            )
    errors = [result for result in audits if result.error is not None]
    if errors:
        lines += ["", "Errors (fail closed):", ""]
        lines += [f"- `{result.lockfile.as_posix()}`: {cell(result.error)}" for result in errors]
    return "\n".join(lines) + "\n"


def run_checks(root: Path, binary: str, deny_warnings: bool) -> int:
    lockfiles = tracked_lockfiles(root)
    if not lockfiles:
        sys.stderr.write(f"error: no tracked Cargo.lock files found under {root}\n")
        return 2

    audits = [audit(binary, root, lockfile) for lockfile in lockfiles]
    summary_path = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary_path:
        with open(summary_path, "a", encoding="utf-8") as summary:
            summary.write(render_summary(audits))

    failed = False
    for result in audits:
        name = result.lockfile.as_posix()
        if result.error is not None:
            failed = True
            print(f"[ERROR] {name}: {result.error}", file=sys.stderr)
        elif result.vulnerabilities:
            failed = True
            ids = ", ".join(f"{item.advisory_id} ({item.package} {item.version})" for item in result.vulnerabilities)
            print(f"[FAIL] {name}: {ids}", file=sys.stderr)
        elif result.warnings and deny_warnings:
            failed = True
            print(f"[FAIL] {name}: {len(result.warnings)} warning(s) denied", file=sys.stderr)
        elif result.warnings:
            print(f"[WARN] {name}: {len(result.warnings)} warning(s)")
        else:
            print(f"[OK] {name}")

    clean = sum(1 for result in audits if result.error is None and not result.vulnerabilities)
    print(f"cargo-audit: {clean}/{len(audits)} Cargo.lock files have no vulnerabilities")
    return 1 if failed else 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--root", type=Path, default=ROOT, help="repository root")
    parser.add_argument("--deny-warnings", action="store_true", help="fail on unmaintained, unsound or yanked warnings")
    args = parser.parse_args(argv)
    binary = shutil.which("cargo-audit")
    if binary is None:
        sys.stderr.write("error: 'cargo-audit' is not on PATH. Install cargo-audit 0.23.0 and rerun.\n")
        return 2
    return run_checks(args.root.resolve(), binary, args.deny_warnings)


if __name__ == "__main__":
    sys.exit(main())
