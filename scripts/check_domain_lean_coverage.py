#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Require a Lean 4 proof for every domain file of fraktor-actor-kernel-domain (#2164).

Each implementation file under `crates/fraktor-actor-kernel-domain/src` must be listed by
its exact path in `rust_paths` of a target file `tools/lean/targets/<Name>.json`. Globs there
select Lean CI runs but do not count as registration here. The target's
`tools/lean/<Name>/Proofs.lean` must exist, state at least one theorem, and contain
no `sorry`, `sorryAx`, `admit` or `axiom`. A file whose only items are `mod x;` and `use ...;` is
module wiring and is not checked. Test files (`tests.rs`, `*_test.rs`, `*_tests.rs`, `tests/`) are not checked.
"""

from __future__ import annotations

import argparse
import re
import sys
from dataclasses import dataclass
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import lean_verify_ci  # noqa: E402
from check_mbt_gate_scan import lex_rust  # noqa: E402
from lean_proof_source import AMBIGUOUS_INTERPOLATION, read_lean_proofs  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
DOMAIN_SRC = Path("crates/fraktor-actor-kernel-domain/src")

RUST_WIRING_ITEM_RE = re.compile(
    r"(?:pub(?:\s*\([^)]*\))?\s+)?(?:mod\s+(?:r#)?[A-Za-z_][A-Za-z0-9_]*|use\s+[^;]+|extern\s+crate\s+[^;]+)\s*;"
)


@dataclass(frozen=True)
class Target:
    name: str
    rust_paths: frozenset[str]

    @property
    def proofs_path(self) -> Path:
        return lean_verify_ci.LEAN_DIR / self.name / "Proofs.lean"


def strip_rust_attributes(text: str) -> str:
    """Remove `#[...]` and `#![...]`; call on text whose literals are already emptied."""
    out: list[str] = []
    i = 0
    while i < len(text):
        if text[i] == "#" and re.match(r"#!?\s*\[", text[i:]):
            j = text.index("[", i)
            depth = 0
            while j < len(text):
                if text[j] == "[":
                    depth += 1
                elif text[j] == "]":
                    depth -= 1
                    if depth == 0:
                        break
                j += 1
            i = j + 1
            continue
        out.append(text[i])
        i += 1
    return "".join(out)


def is_module_wiring(text: str) -> bool:
    """True when the file holds only `mod x;`, `use ...;` and attributes; anything else is a domain file."""
    _, masked = lex_rust(text)
    code = strip_rust_attributes(masked)
    code = RUST_WIRING_ITEM_RE.sub(" ", code)
    return not code.strip()


def is_test_file(rel: Path) -> bool:
    return rel.name == "tests.rs" or rel.name.endswith(("_test.rs", "_tests.rs")) or "tests" in rel.parts


def domain_files(root: Path) -> list[str]:
    src = root / DOMAIN_SRC
    files: list[str] = []
    for path in sorted(src.rglob("*.rs")):
        rel = path.relative_to(root)
        if is_test_file(rel.relative_to(DOMAIN_SRC)):
            continue
        if is_module_wiring(path.read_text(encoding="utf-8")):
            continue
        files.append(rel.as_posix())
    return files


def load_targets(root: Path) -> list[Target]:
    return [Target(t["name"], frozenset(t["rust_paths"])) for t in lean_verify_ci.load_targets(root)]


def proof_errors(root: Path, rust_path: str, target: Target) -> list[str]:
    proofs = target.proofs_path.as_posix()
    where = f"{rust_path}: target {target.name!r} in {lean_verify_ci.target_file(target.name)}"
    path = root / target.proofs_path
    if not path.is_file():
        return [
            f"{where} has no Lean proof file {proofs}\n"
            f"  fix: write {proofs} with theorems about {rust_path} and import it from "
            f"tools/lean/{target.name}.lean"
        ]
    lean = read_lean_proofs(path)
    errors: list[str] = []
    if not lean.theorems:
        errors.append(f"{where}: {proofs} states no theorem\n  fix: prove at least one theorem about {rust_path}")
    for word in lean.forbidden:
        fix = (
            "use a supported Lean interpolation or a raw string for literal braces"
            if word == AMBIGUOUS_INTERPOLATION
            else "finish the proof without `sorry`, `sorryAx`, `admit` or custom axioms"
        )
        errors.append(f"{where}: {proofs} contains `{word}`\n  fix: {fix}")
    return errors


def check_all(root: Path) -> list[str]:
    try:
        targets = load_targets(root)
    except (OSError, ValueError, KeyError, TypeError) as exc:
        return [f"{lean_verify_ci.TARGETS_DIR}: cannot read targets: {exc}"]
    if not (root / DOMAIN_SRC).is_dir():
        return [f"{DOMAIN_SRC}: directory not found; update DOMAIN_SRC in scripts/check_domain_lean_coverage.py"]
    errors: list[str] = []
    for rust_path in domain_files(root):
        owners = [t for t in targets if rust_path in t.rust_paths]
        if not owners:
            errors.append(
                f"{rust_path}: no target in {lean_verify_ci.TARGETS_DIR} lists this domain file in rust_paths\n"
                f'  expected: "{rust_path}" in rust_paths of {lean_verify_ci.target_file("<Name>")}, '
                f"with proofs in tools/lean/<Name>/Proofs.lean\n"
                f"  fix: add the exact path (globs do not count) to the target file that proves it, "
                f"or add a new target file {lean_verify_ci.target_file('<Name>')}"
            )
            continue
        for target in owners:
            errors.extend(proof_errors(root, rust_path, target))
    return errors


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python3 scripts/check_domain_lean_coverage.py", allow_abbrev=False)
    parser.add_argument("--root", type=Path, default=ROOT)
    args = parser.parse_args(argv)
    errors = check_all(args.root.resolve())
    for error in errors:
        print(error, file=sys.stderr)
    print(f"domain lean coverage check: {len(errors)} violations")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
