#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Verify the layout of `crates/` and the packaging hygiene of its library crates (#241, #242).

Every `Cargo.toml` under `crates/`, whether or not it is a workspace member, sits
at `crates/<group>/<role>/Cargo.toml`, and the path decides the package name:
`crates/<group>/bundle` holds `fraktor-<group>`, and every other
`crates/<group>/<role>` holds `fraktor-<group>-<role>`. A pure domain crate has the
role `domain`. The crates in `LEGACY_DOMAIN_CRATES` still have another one, and
every run warns about each of them until it has moved.

Uses offline Cargo metadata to identify all publishable crates under
`crates/` and checks that each crate:
1. Contains regular (non-symlink) `LICENSE-APACHE` and `NOTICE` files
   byte-identical to the repository root copies (for Windows CI compatibility).
2. Excludes Quint specification files (`**/*.qnt`) in its `Cargo.toml`
   `[package].exclude` array.
"""

from __future__ import annotations

import argparse
import os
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
DOMAIN_ROLE = "domain"
# Permanent public names that follow Pekko's modules (docs/guides/porting-and-design.md:140).
# No other name is accepted at these paths, and the check fails when a path is gone.
PINNED_PACKAGE_NAMES: dict[str, str] = {
    "crates/actor/testkit": "fraktor-testkit",
    "crates/actor/testkit-typed": "fraktor-testkit-typed",
}
# Domain crates that still have to move to `crates/<group>/domain`. Never add a row, and delete the
# row of a crate in the change that moves it.
LEGACY_DOMAIN_CRATES: tuple[str, ...] = (
    "crates/actor/kernel-domain",
    "crates/actor/typed-domain",
    "crates/remote/kernel-domain",
    "crates/stream/kernel-domain",
)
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


def expected_package_name(group: str, role: str) -> str:
    return f"fraktor-{group}" if role == BUNDLE_ROLE else f"fraktor-{group}-{role}"


def check_crate_layout(crate_rel: str, package_name: object) -> Violation | None:
    parts = crate_rel.split("/")
    if len(parts) != 3:
        return Violation(
            crate_rel,
            "crate-layout",
            f"{crate_rel}/Cargo.toml (package {package_name!r}) must be exactly two directories below crates/: "
            f"{CRATE_LAYOUT}, with the bundle crate at crates/<group>/{BUNDLE_ROLE}",
        )
    _, group, role = parts
    if crate_rel not in LEGACY_DOMAIN_CRATES and (group.endswith("-domain") or role.endswith("-domain")):
        return Violation(
            crate_rel,
            "domain-role",
            f"{crate_rel}/Cargo.toml (package {package_name!r}): pure domain crates must be "
            f"crates/<group>/{DOMAIN_ROLE} (fraktor-<group>-{DOMAIN_ROLE})",
        )
    expected = PINNED_PACKAGE_NAMES.get(crate_rel) or expected_package_name(group, role)
    if package_name != expected:
        return Violation(
            crate_rel,
            "package-name-mismatch",
            f"{crate_rel}/Cargo.toml must hold package {expected!r}, found {package_name!r}: fraktor-<group> lives at "
            f"crates/<group>/{BUNDLE_ROLE}, fraktor-<group>-<role> at crates/<group>/<role>",
        )
    return None


def check_layout(root: Path) -> list[Violation]:
    """Read the file system, so that a crate missing from the workspace members is judged too."""
    violations: list[Violation] = []
    for manifest_path in sorted((root / "crates").rglob("Cargo.toml")):
        crate_rel = manifest_path.parent.relative_to(root).as_posix()
        package = read_package(root, crate_rel)
        violation = package if isinstance(package, Violation) else check_crate_layout(crate_rel, package.get("name"))
        if violation is not None:
            violations.append(violation)
    for table, listed in (
        ("PINNED_PACKAGE_NAMES", PINNED_PACKAGE_NAMES),
        ("LEGACY_DOMAIN_CRATES", LEGACY_DOMAIN_CRATES),
    ):
        violations.extend(
            Violation(crate_rel, "stale-layout-row", f"no crate is left here; delete its row from {table}")
            for crate_rel in listed
            if not (root / crate_rel / "Cargo.toml").is_file()
        )
    return violations


def legacy_domain_message(crate_rel: str) -> str:
    return (
        f"{crate_rel}: frozen legacy domain crate; pure domain crates belong at crates/<group>/{DOMAIN_ROLE}, "
        "and the change that moves it deletes its row from LEGACY_DOMAIN_CRATES"
    )


def warn_legacy_domain_crates() -> None:
    """Print one diagnostic per crate on stderr, and its GitHub Actions annotation on stdout."""
    warnings = [("empty-legacy-domain-crates", "LEGACY_DOMAIN_CRATES has 0 rows; delete it and the code that reads it")]
    if LEGACY_DOMAIN_CRATES:
        warnings = [
            ("legacy-domain-crate-name", legacy_domain_message(crate_rel)) for crate_rel in LEGACY_DOMAIN_CRATES
        ]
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
    target_crates = discover_workspace_crates(root) if crates is None else crates
    root_files = load_root_files(root)
    violations: list[Violation] = [*check_root_license(root_files), *check_layout(root)]
    for crate_rel in target_crates:
        violations.extend(check_crate(root, crate_rel, root_files))
    # The layout and the packaging check both report a manifest that cannot be read.
    return list(dict.fromkeys(violations))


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

    warn_legacy_domain_crates()
    for violation in violations:
        sys.stderr.write(f"{format_violation(violation)}\n")
    print(f"crate packaging: checked {len(crates)} crate(s), {len(violations)} violation(s)")
    return 1 if violations else 0


if __name__ == "__main__":
    sys.exit(main())
