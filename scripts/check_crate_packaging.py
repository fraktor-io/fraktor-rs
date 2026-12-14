#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Verify crate packaging hygiene for workspace library crates (#241, #242).

Dynamically discovers all `crates/*` members from the root `Cargo.toml`
`[workspace].members` array (excluding non-library members such as `examples`
and `tools/*`) and checks that each crate:
1. Contains regular (non-symlink) `LICENSE-APACHE` and `NOTICE` files
   byte-identical to the repository root copies (for Windows CI compatibility).
2. Excludes Quint specification files (`**/*.qnt`) in its `Cargo.toml`
   `[package].exclude` array.
"""

from __future__ import annotations

import argparse
import sys
import tomllib
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path, PurePosixPath

ROOT = Path(__file__).resolve().parent.parent

REQUIRED_ROOT_FILES: tuple[str, ...] = ("LICENSE-APACHE", "NOTICE")
REQUIRED_EXCLUDE_PATTERNS: tuple[str, ...] = ("**/*.qnt",)
LICENSE_PLACEHOLDER_MARKERS: tuple[bytes, ...] = (b"[yyyy]", b"[name of copyright owner]")
LICENSE_END_MARKER: bytes = b"END OF TERMS AND CONDITIONS"


@dataclass(frozen=True)
class Violation:
    crate: str
    code: str
    message: str


def discover_workspace_crates(root: Path) -> tuple[str, ...]:
    manifest_path = root / "Cargo.toml"
    if manifest_path.is_symlink():
        raise ValueError(f"workspace Cargo.toml must be a regular file, not a symlink: {manifest_path}")
    if not manifest_path.is_file():
        raise FileNotFoundError(f"missing workspace Cargo.toml: {manifest_path}")

    manifest = tomllib.loads(manifest_path.read_text(encoding="utf-8"))
    workspace = manifest.get("workspace")
    if not isinstance(workspace, dict):
        raise TypeError("workspace Cargo.toml is missing a [workspace] table")

    members = workspace.get("members")
    if not isinstance(members, list) or not all(isinstance(item, str) for item in members):
        raise ValueError("workspace Cargo.toml is missing a [workspace].members string list")

    discovered: set[str] = set()
    for member in members:
        parts = PurePosixPath(member).parts
        if len(parts) >= 2 and parts[0] == "crates" and ".." not in parts:
            discovered.add("/".join(parts))

    if not discovered:
        raise ValueError("workspace Cargo.toml [workspace].members contains no crates/* entries")
    return tuple(sorted(discovered))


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


def check_manifest_excludes(root: Path, crate_rel: str) -> list[Violation]:
    manifest_path = root / crate_rel / "Cargo.toml"
    if manifest_path.is_symlink() or not manifest_path.is_file():
        return [Violation(crate_rel, "missing-manifest", "missing Cargo.toml in crate root")]

    try:
        manifest = tomllib.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, tomllib.TOMLDecodeError) as exc:
        return [Violation(crate_rel, "invalid-manifest", f"failed to parse Cargo.toml: {exc}")]

    package = manifest.get("package")
    if not isinstance(package, dict):
        return [Violation(crate_rel, "missing-package", "Cargo.toml is missing a [package] table")]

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
    target_crates = discover_workspace_crates(root) if crates is None else crates
    root_files = load_root_files(root)
    violations: list[Violation] = check_root_license(root_files)
    for crate_rel in target_crates:
        violations.extend(check_crate(root, crate_rel, root_files))
    return violations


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
        violations = check_all(root, crates)
    except (FileNotFoundError, TypeError, ValueError, OSError) as exc:
        sys.stderr.write(f"error: {exc}\n")
        return 2

    for violation in violations:
        sys.stderr.write(f"{format_violation(violation)}\n")
    print(f"crate packaging: checked {len(crates)} crate(s), {len(violations)} violation(s)")
    return 1 if violations else 0


if __name__ == "__main__":
    sys.exit(main())
