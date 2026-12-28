#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Verify the layout of `crates/` and the packaging hygiene of its library crates (#241, #242).

Every `Cargo.toml` under `crates/`, whether or not it is a workspace member, sits
at `crates/<group>/<role>/Cargo.toml`, and the path decides the package name:
`crates/<group>/bundle` holds `fraktor-<group>`, and every other
`crates/<group>/<role>` holds `fraktor-<group>-<role>`. The roles are a closed list:
`domain`, `kernel`, `port`, `testkit`, `bundle` and `adaptor-<name>`. The crates in
`LEGACY_ROLE_CRATES` still have another role, and every run warns about each of them
until it has moved. This script finds the manifests, holds the two tables of
exceptions, and words the messages. The verdicts come from `xtask crate-layout`,
whose rules (`crate-boundary-domain::crate_layout`) are proven in
`tools/lean/tooling/CrateLayout`.

Uses offline Cargo metadata to identify all publishable crates under
`crates/` and checks that each crate:
1. Contains regular (non-symlink) `LICENSE-APACHE` and `NOTICE` files
   byte-identical to the repository root copies (for Windows CI compatibility).
2. Excludes Quint specification files (`**/*.qnt`) in its `Cargo.toml`
   `[package].exclude` array.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import tomllib
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

sys.path.insert(0, str(ROOT / ".github"))
from release_workspace import library_packages, offline_metadata

REQUIRED_ROOT_FILES: tuple[str, ...] = ("LICENSE-APACHE", "NOTICE")
REQUIRED_EXCLUDE_PATTERNS: tuple[str, ...] = ("**/*.qnt",)
CRATE_LAYOUT = "crates/<group>/<role>/Cargo.toml"
BUNDLE_ROLE = "bundle"
ROLES: tuple[str, ...] = ("domain", "kernel", "port", "testkit", "bundle", "adaptor-<name>")
# Permanent public names that follow Pekko's modules (docs/guides/porting-and-design.md:140).
# No other name is accepted at these paths, and the check fails when a path is gone.
PINNED_PACKAGE_NAMES: dict[str, str] = {
    "crates/actor/testkit": "fraktor-testkit",
    "crates/actor/testkit-typed": "fraktor-testkit-typed",
    "crates/stream-typed/kernel": "fraktor-stream-typed",
}
# The rows of `PINNED_PACKAGE_NAMES` that are not permanent, each with the issue whose next change renames the
# crate and deletes both rows. A crate moves under its old name first, because `xtask` finds a moved crate by
# its name. Every run warns about each row.
TEMPORARY_PACKAGE_NAMES: dict[str, str] = {"crates/stream-typed/kernel": "#3426"}
# Crates whose role is not in the closed list yet, with the path that each one moves to. Never add a row, and
# delete the row of a crate in the change that moves it.
LEGACY_ROLE_CRATES: dict[str, str] = {
    "crates/actor/testkit-typed": "crates/actor-typed/testkit",
    "crates/actor/typed": "crates/actor-typed/kernel",
    "crates/persistence/query": "a path that is not decided yet",
    "crates/persistence/typed": "crates/persistence-typed/kernel",
}
# The words for each code of `xtask crate-layout`.
LAYOUT_MESSAGES: dict[str, str] = {
    "crate-layout": (
        "{path}/Cargo.toml (package {name!r}) must be exactly two directories below crates/: "
        f"{CRATE_LAYOUT}, with the bundle crate at crates/<group>/{BUNDLE_ROLE}"
    ),
    "crate-role": (
        f"{{path}}/Cargo.toml (package {{name!r}}): the role must be one of {', '.join(ROLES)}, "
        "and neither the group nor <name> may end in a role"
    ),
    "package-name-mismatch": (
        "{path}/Cargo.toml must hold package {expected!r}, found {name!r}: fraktor-<group> lives at "
        f"crates/<group>/{BUNDLE_ROLE}, fraktor-<group>-<role> at crates/<group>/<role>"
    ),
}
LICENSE_PLACEHOLDER_MARKERS: tuple[bytes, ...] = (b"[yyyy]", b"[name of copyright owner]")
LICENSE_END_MARKER: bytes = b"END OF TERMS AND CONDITIONS"


class LayoutVerdictError(Exception):
    """`xtask crate-layout` gave no verdict."""


@dataclass(frozen=True)
class Violation:
    crate: str
    code: str
    message: str


@dataclass(frozen=True)
class PackagingReport:
    violations: list[Violation]
    freeze_notice: str


def discover_workspace_crates(root: Path) -> tuple[str, ...]:
    manifest_path = root / "Cargo.toml"
    if manifest_path.is_symlink():
        raise ValueError(f"workspace Cargo.toml must be a regular file, not a symlink: {manifest_path}")
    if not manifest_path.is_file():
        raise FileNotFoundError(f"missing workspace Cargo.toml: {manifest_path}")

    metadata = offline_metadata(root)
    workspace = Path(metadata["workspace_root"])
    libraries = library_packages(metadata)
    return tuple(
        sorted(Path(pkg["manifest_path"]).parent.relative_to(workspace).as_posix() for pkg in libraries.values())
    )


def load_root_files(root: Path) -> dict[str, bytes]:
    loaded: dict[str, bytes] = {}
    for filename in REQUIRED_ROOT_FILES:
        path = root / filename
        if path.is_symlink():
            raise ValueError(f"repository root {filename} must be a regular file, not a symlink")
        if not path.is_file():
            raise FileNotFoundError(f"missing repository root {filename}: {path}")
        loaded[filename] = path.read_bytes()
    return loaded


def check_copied_file(root: Path, crate_rel: str, filename: str, expected_bytes: bytes) -> Violation | None:
    target = root / crate_rel / filename
    if target.is_symlink():
        return Violation(
            crate_rel, "symlink-not-allowed", f"{filename} must be a regular file copied from repo root, not a symlink"
        )
    if not target.is_file():
        return Violation(crate_rel, "missing-file", f"missing {filename} in crate root")
    if target.read_bytes() != expected_bytes:
        return Violation(crate_rel, "drifted-file", f"{filename} is not byte-identical to repository root {filename}")
    return None


def read_package(root: Path, crate_rel: str) -> dict | Violation:
    manifest_path = root / crate_rel / "Cargo.toml"
    if manifest_path.is_symlink() or not manifest_path.is_file():
        return Violation(crate_rel, "missing-manifest", "missing Cargo.toml in crate root")

    try:
        manifest = tomllib.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, tomllib.TOMLDecodeError) as exc:
        return Violation(crate_rel, "invalid-manifest", f"failed to parse Cargo.toml: {exc}")

    package = manifest.get("package")
    if not isinstance(package, dict):
        return Violation(crate_rel, "missing-package", "Cargo.toml is missing a [package] table")
    return package


def judge_layout(names: dict[str, object], present: list[str]) -> dict:
    """Ask the proved verdicts of `crate-boundary-domain` for `{crate directory: package name}`, in one call."""
    request = {
        "crates": [{"path": path, "name": name if isinstance(name, str) else None} for path, name in names.items()],
        "present": present,
        "pinned": [{"path": path, "name": name} for path, name in PINNED_PACKAGE_NAMES.items()],
        "frozen": list(LEGACY_ROLE_CRATES),
    }
    command = ["cargo", "run", "--quiet", "--locked", "--manifest-path", str(ROOT / "tools/xtask/Cargo.toml")]
    command += ["-p", "xtask", "--", "crate-layout"]
    completed = subprocess.run(command, input=json.dumps(request), capture_output=True, text=True, check=False)
    if completed.returncode != 0:
        raise LayoutVerdictError(completed.stderr.strip() or f"xtask exited {completed.returncode}")
    try:
        report = json.loads(completed.stdout)
        verdicts = report["verdicts"]
        complete = len(verdicts) == len(names) and all(
            verdict["code"] is None or verdict["code"] in LAYOUT_MESSAGES for verdict in verdicts
        )
        complete = complete and report["freeze_notice"] in ("each-crate", "empty-table")
        complete = complete and all(isinstance(report[key], list) for key in ("stale_pinned", "stale_frozen"))
    except (json.JSONDecodeError, KeyError, TypeError) as exc:
        raise LayoutVerdictError(f"xtask printed no layout report: {exc!r}") from exc
    if not complete:
        raise LayoutVerdictError(f"xtask must print {len(names)} known verdicts, the stale rows and the freeze notice")
    return report


def layout_report(root: Path) -> PackagingReport:
    """Read the file system, so that a crate missing from the workspace members is judged too."""
    violations: list[Violation] = []
    names: dict[str, object] = {}
    present = [path.parent.relative_to(root).as_posix() for path in sorted((root / "crates").rglob("Cargo.toml"))]
    for crate_rel in present:
        package = read_package(root, crate_rel)
        if isinstance(package, Violation):
            violations.append(package)
        else:
            names[crate_rel] = package.get("name")
    report = judge_layout(names, present)
    for (crate_rel, name), verdict in zip(names.items(), report["verdicts"], strict=True):
        code = verdict["code"]
        if code is not None:
            message = LAYOUT_MESSAGES[code].format(path=crate_rel, name=name, expected=verdict["expected"])
            violations.append(Violation(crate_rel, code, message))
    for table, stale in (("PINNED_PACKAGE_NAMES", "stale_pinned"), ("LEGACY_ROLE_CRATES", "stale_frozen")):
        violations.extend(
            Violation(crate_rel, "stale-layout-row", f"no crate is left here; delete its row from {table}")
            for crate_rel in report[stale]
        )
    return PackagingReport(violations, report["freeze_notice"])


def legacy_role_message(crate_rel: str, target: str) -> str:
    return (
        f"{crate_rel}: frozen legacy role; the crate moves to {target}, "
        "and the change that moves it deletes its row from LEGACY_ROLE_CRATES"
    )


def temporary_name_warnings() -> list[tuple[str, str]]:
    return [
        (
            "temporary-package-name",
            (
                f"{crate_rel}: still holds {PINNED_PACKAGE_NAMES[crate_rel]!r}; the change of {issue} that renames it "
                "deletes its rows from PINNED_PACKAGE_NAMES and TEMPORARY_PACKAGE_NAMES"
            ),
        )
        for crate_rel, issue in TEMPORARY_PACKAGE_NAMES.items()
        if crate_rel in PINNED_PACKAGE_NAMES
    ]


def warn_layout_exceptions(freeze_notice: str) -> None:
    """Print one diagnostic per crate on stderr, and its GitHub Actions annotation on stdout."""
    warnings = [("legacy-crate-role", legacy_role_message(*row)) for row in LEGACY_ROLE_CRATES.items()]
    if freeze_notice == "empty-table":
        message = "LEGACY_ROLE_CRATES has 0 rows; delete it and the code that reads it"
        warnings = [("empty-legacy-role-crates", message)]
    warnings += temporary_name_warnings()
    in_actions = os.environ.get("GITHUB_ACTIONS") == "true"
    for rule, message in warnings:
        sys.stderr.write(f"warning[{rule}]: {message}\n")
        if in_actions:
            print(f"::warning file=scripts/check_crate_packaging.py,title={rule}::{message}")


def check_manifest_excludes(root: Path, crate_rel: str) -> list[Violation]:
    package = read_package(root, crate_rel)
    if isinstance(package, Violation):
        return [package]

    if "include" in package:
        return [
            Violation(
                crate_rel,
                "include-overrides-exclude",
                "[package].include must not be set because Cargo ignores [package].exclude when include is present",
            )
        ]

    exclude = package.get("exclude")
    if not isinstance(exclude, list) or not all(isinstance(item, str) for item in exclude):
        return [
            Violation(
                crate_rel,
                "missing-qnt-exclude",
                f"[package].exclude must be a list of strings containing {', '.join(REQUIRED_EXCLUDE_PATTERNS)}",
            )
        ]

    violations: list[Violation] = []
    for entry in exclude:
        if entry.lstrip().startswith("!"):
            violations.append(
                Violation(
                    crate_rel,
                    "negated-exclude-not-allowed",
                    f'[package].exclude must not contain negated pattern "{entry}" (can re-include excluded files)',
                )
            )
    for pattern in REQUIRED_EXCLUDE_PATTERNS:
        if pattern not in exclude:
            violations.append(
                Violation(
                    crate_rel, "missing-qnt-exclude", f'[package].exclude is missing required pattern "{pattern}"'
                )
            )
    return violations


def check_crate(root: Path, crate_rel: str, root_files: dict[str, bytes]) -> list[Violation]:
    crate_dir = root / crate_rel
    if crate_dir.is_symlink() or not crate_dir.is_dir():
        return [Violation(crate_rel, "missing-crate", "covered crate directory does not exist")]

    violations: list[Violation] = []
    for filename, expected_bytes in root_files.items():
        violation = check_copied_file(root, crate_rel, filename, expected_bytes)
        if violation is not None:
            violations.append(violation)
    violations.extend(check_manifest_excludes(root, crate_rel))
    return violations


def check_root_license(root_files: dict[str, bytes]) -> list[Violation]:
    license_bytes = root_files["LICENSE-APACHE"]
    violations: list[Violation] = []
    if LICENSE_END_MARKER not in license_bytes:
        violations.append(
            Violation(
                "LICENSE-APACHE",
                "invalid-root-license",
                "repository root LICENSE-APACHE is missing the Apache-2.0 END OF TERMS AND CONDITIONS marker",
            )
        )
    for marker in LICENSE_PLACEHOLDER_MARKERS:
        if marker in license_bytes:
            violations.append(
                Violation(
                    "LICENSE-APACHE",
                    "placeholder-copyright",
                    f"repository root LICENSE-APACHE still contains template placeholder {marker.decode('ascii')}",
                )
            )
    return violations


def check_all(root: Path, crates: Sequence[str] | None = None) -> list[Violation]:
    return full_report(root, crates).violations


def full_report(root: Path, crates: Sequence[str] | None = None) -> PackagingReport:
    target_crates = discover_workspace_crates(root) if crates is None else crates
    root_files = load_root_files(root)
    layout = layout_report(root)
    violations: list[Violation] = [*check_root_license(root_files), *layout.violations]
    for crate_rel in target_crates:
        violations.extend(check_crate(root, crate_rel, root_files))
    # The layout and the packaging check both report a manifest that cannot be read.
    return PackagingReport(list(dict.fromkeys(violations)), layout.freeze_notice)


def format_violation(violation: Violation) -> str:
    return f"{violation.crate}: [{violation.code}] {violation.message}"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Verify crate packaging hygiene for workspace library crates.")
    parser.add_argument("--root", type=Path, default=ROOT)
    parser.add_argument("crates", nargs="*", help="optional crate paths relative to --root")
    args = parser.parse_args(argv)

    root = args.root.resolve()
    try:
        crates: Sequence[str] = tuple(args.crates) if args.crates else discover_workspace_crates(root)
        report = full_report(root, crates)
    except (FileNotFoundError, TypeError, ValueError, OSError, LayoutVerdictError) as exc:
        sys.stderr.write(f"error: {exc}\n")
        return 2

    warn_layout_exceptions(report.freeze_notice)
    violations = report.violations
    for violation in violations:
        sys.stderr.write(f"{format_violation(violation)}\n")
    print(f"crate packaging: checked {len(crates)} crate(s), {len(violations)} violation(s)")
    return 1 if violations else 0


if __name__ == "__main__":
    sys.exit(main())
