#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Verify the layout of `crates/` and the packaging hygiene of its library crates (#241, #242).

Every `Cargo.toml` under `crates/`, whether or not it is a workspace member, sits
at `crates/<group>/<role>/Cargo.toml`, and the path decides the package name:
`crates/<group>/bundle` holds `fraktor-<group>`, and every other
`crates/<group>/<role>` holds `fraktor-<group>-<role>`. The roles are a closed list:
`domain`, `kernel`, `port`, `bundle` and `adaptor-<name>`. This script finds the
manifests, holds the table of pinned names, and words the messages. The verdicts
come from `xtask crate-layout`, whose rules (`crate-boundary-domain::crate_layout`)
are proven in `tools/lean/tooling/CrateLayout`.

Uses offline Cargo metadata to identify all publishable crates under
`crates/` and checks that each crate:
1. Contains regular (non-symlink) `LICENSE-APACHE` and `NOTICE` files
   byte-identical to the repository root copies (for Windows CI compatibility).
   The `NOTICE` of a crate in `ORIGINAL_NOTICE_CRATES`, which holds no code derived
   from Apache Pekko, is the first paragraph of the root `NOTICE` instead: the name
   of the project and its copyright holders (#4168). Every Rust file of such a crate
   has a row in `docs/design/original-apache.tsv`.
2. Excludes Quint specification files (`**/*.qnt`) in its `Cargo.toml`
   `[package].exclude` array.
"""

from __future__ import annotations

import argparse
import json
import os
import re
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
# The crates that hold original code only (#4168). Delete a row, and copy the root `NOTICE` into the crate, in the
# change that brings the first file derived from Apache Pekko into it.
ORIGINAL_NOTICE_CRATES: tuple[str, ...] = (
    "crates/actor/adaptor-embassy",
    "crates/edge/adaptor-tokio",
    "crates/edge/bundle",
    "crates/edge/domain",
    "crates/edge/kernel",
    "crates/edge/port",
)
ORIGINAL_EVIDENCE = "docs/design/original-apache.tsv"
REQUIRED_EXCLUDE_PATTERNS: tuple[str, ...] = ("**/*.qnt",)
CRATE_LAYOUT = "crates/<group>/<role>/Cargo.toml"
BUNDLE_ROLE = "bundle"
ROLES: tuple[str, ...] = ("domain", "kernel", "port", "bundle", "adaptor-<name>")
# Permanent public names that follow Pekko's modules (docs/guides/porting-and-design.md:140).
# No other name is accepted at these paths, and the check fails when a path is gone.
PINNED_PACKAGE_NAMES: dict[str, str] = {
    "crates/actor-testkit/bundle": "fraktor-testkit",
    "crates/actor-testkit-typed/bundle": "fraktor-testkit-typed",
}
# The rows of `PINNED_PACKAGE_NAMES` that are not permanent, each with the issue whose next change renames the
# crate and deletes both rows. A crate moves under its old name first, because `xtask` finds a moved crate by
# its name. Every run warns about each row.
TEMPORARY_PACKAGE_NAMES: dict[str, str] = {}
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


def original_notice(root_notice: bytes) -> bytes:
    """The first paragraph of the root `NOTICE`, which names the project and its copyright holders."""
    first = re.split(rb"\r?\n\r?\n", root_notice, maxsplit=1)[0]
    eol = b"\r\n" if b"\r\n" in first else b"\n"
    return first.rstrip(b"\r\n") + eol


def check_original_evidence(root: Path, crate_rel: str) -> list[Violation]:
    """Report the Rust files of an original-only crate that were not reviewed as original."""
    evidence = root / ORIGINAL_EVIDENCE
    rows = evidence.read_text(encoding="utf-8").splitlines() if evidence.is_file() else []
    reviewed = {row.split("\t", 1)[0] for row in rows}
    files = sorted(path.relative_to(root).as_posix() for path in (root / crate_rel).rglob("*.rs"))
    return [
        Violation(
            crate_rel,
            "unreviewed-original",
            f"{path} has no row in {ORIGINAL_EVIDENCE}, but the NOTICE of this crate names no upstream: add the row, "
            "or delete the crate from ORIGINAL_NOTICE_CRATES and copy the root NOTICE",
        )
        for path in files
        if path not in reviewed
    ]


def check_copied_file(
    root: Path, crate_rel: str, filename: str, expected_bytes: bytes, expected_name: str
) -> Violation | None:
    target = root / crate_rel / filename
    if target.is_symlink():
        return Violation(
            crate_rel, "symlink-not-allowed", f"{filename} must be a regular file copied from repo root, not a symlink"
        )
    if not target.is_file():
        return Violation(crate_rel, "missing-file", f"missing {filename} in crate root")
    if target.read_bytes() != expected_bytes:
        return Violation(crate_rel, "drifted-file", f"{filename} is not byte-identical to {expected_name}")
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
        complete = complete and isinstance(report["stale_pinned"], list)
    except (json.JSONDecodeError, KeyError, TypeError) as exc:
        raise LayoutVerdictError(f"xtask printed no layout report: {exc!r}") from exc
    if not complete:
        raise LayoutVerdictError(f"xtask must print {len(names)} known verdicts and the stale rows")
    return report


def layout_violations(root: Path) -> list[Violation]:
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
    violations.extend(
        Violation(crate_rel, "stale-layout-row", "no crate is left here; delete its row from PINNED_PACKAGE_NAMES")
        for crate_rel in report["stale_pinned"]
    )
    return violations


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


def warn_temporary_names() -> None:
    """Print one diagnostic per crate on stderr, and its GitHub Actions annotation on stdout."""
    in_actions = os.environ.get("GITHUB_ACTIONS") == "true"
    for rule, message in temporary_name_warnings():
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
    original_only = crate_rel in ORIGINAL_NOTICE_CRATES
    for filename, expected_bytes in root_files.items():
        expected_name = f"repository root {filename}"
        if original_only and filename == "NOTICE":
            expected_bytes = original_notice(expected_bytes)
            expected_name = f"the first paragraph of {expected_name}"
        violation = check_copied_file(root, crate_rel, filename, expected_bytes, expected_name)
        if violation is not None:
            violations.append(violation)
    if original_only:
        violations.extend(check_original_evidence(root, crate_rel))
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
    violations: list[Violation] = [*check_root_license(root_files), *layout_violations(root)]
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
    except (FileNotFoundError, TypeError, ValueError, OSError, LayoutVerdictError) as exc:
        sys.stderr.write(f"error: {exc}\n")
        return 2

    warn_temporary_names()
    for violation in violations:
        sys.stderr.write(f"{format_violation(violation)}\n")
    print(f"crate packaging: checked {len(crates)} crate(s), {len(violations)} violation(s)")
    return 1 if violations else 0


if __name__ == "__main__":
    sys.exit(main())
