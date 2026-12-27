# SPDX-License-Identifier: Apache-2.0
"""`proof_part_of` rules: a `.qnt` that proves one part of a 1-step induction for its parent (#3212).

Design and violation codes: docs/design/mbt-definition-and-gate.md, section 4.3.
"""

from __future__ import annotations

import re
from collections.abc import Collection, Iterable
from dataclasses import dataclass
from pathlib import Path, PurePosixPath

from check_mbt_gate_scan import ReplayEntry, Violation, fail, qnt_imported_files, strip_comments

FIELD = "proof_part_of"
QNT_VAR_RE = re.compile(r"\bvar\s+([A-Za-z_][A-Za-z0-9_]*)")
QNT_RUN_RE = re.compile(r"\brun\s+([A-Za-z_][A-Za-z0-9_]*)")


@dataclass(frozen=True)
class ProofPart:
    """A `quint-verify/<stem>.json` entry that names a parent that exists."""

    path: str
    spec: str
    parent: str


def parent_error(root: Path, parent: object) -> str | None:
    """Say why `parent` is no path of an existing `.qnt` file in the repository, or return None."""
    if not isinstance(parent, str) or not parent:
        return f"`{FIELD}` must be a non-empty string, got {parent!r}"
    pure = PurePosixPath(parent)
    if pure.is_absolute() or ".." in pure.parts or pure.as_posix() != parent or pure.suffix != ".qnt":
        return f"`{FIELD}` must be a normalized repository-relative `.qnt` path, got {parent!r}"
    file = root / parent
    if not file.is_file() or not file.resolve().is_relative_to(root.resolve()):
        return f"`{FIELD}` names a file that does not exist: {parent!r}"
    return None


def check_one_step(path: str, data: dict, violations: list[Violation]) -> None:
    """Allow one step only, because a part starts from any state that keeps the rules."""
    for field in ("max_steps", "full_max_steps"):
        if field == "full_max_steps" and field not in data:
            continue
        value = data.get(field)
        if type(value) is not int or value != 1:
            fail(violations, "PROOF_PART_NOT_ONE_STEP", path, f"`{field}` must be 1, got {value!r}")


def import_closure(root: Path, start: Path) -> set[Path]:
    """Return `start` and every `.qnt` file it imports, directly or through others."""
    seen: set[Path] = set()
    pending = [start.resolve()]
    while pending:
        current = pending.pop()
        if current not in seen:
            seen.add(current)
            pending.extend(qnt_imported_files(root.resolve(), current))
    return seen


def check_imports(part: ProofPart, root: Path, violations: list[Violation]) -> None:
    """Require a direct import of the parent, and no state from outside what the parent itself imports."""
    spec, parent = (root / part.spec).resolve(), (root / part.parent).resolve()
    if parent not in qnt_imported_files(root, spec):
        fail(violations, "PROOF_PART_PARENT_NOT_IMPORTED", part.spec, f"does not import its parent `{part.parent}`")
    for other in sorted(import_closure(root, spec) - import_closure(root, parent) - {spec}):
        if QNT_VAR_RE.search(strip_comments(other.read_text(encoding="utf-8"))):
            rel = other.relative_to(root.resolve()).as_posix()
            detail = f"imports `{rel}`, which has state variables that the parent does not import"
            fail(violations, "PROOF_PART_DECLARES_STATE", part.spec, detail)


def check_declarations(spec: str, root: Path, violations: list[Violation]) -> None:
    """Reject a state variable or a run of the part's own: both belong to the replayed parent."""
    text = strip_comments((root / spec).read_text(encoding="utf-8"))
    for code, keyword, pattern in (
        ("PROOF_PART_DECLARES_STATE", "var", QNT_VAR_RE),
        ("PROOF_PART_DECLARES_RUN", "run", QNT_RUN_RE),
    ):
        for name in pattern.findall(text):
            fail(violations, code, spec, f"declares `{keyword} {name}`; only the parent may have one")


def check_parent(
    part: ProofPart,
    registered: dict[str, list[dict]],
    valid_replays: Collection[ReplayEntry],
    violations: list[Violation],
) -> None:
    """Require a parent that is verified, is no part itself, and has a valid positive `quint-connect` replay."""
    entries = registered.get(part.parent, [])
    if not entries:
        fail(violations, "PROOF_PART_PARENT_NOT_REGISTERED", part.path, f"`{part.parent}` is not in quint-verify")
    if any(FIELD in data for data in entries):
        fail(violations, "PROOF_PART_CHAINED", part.path, f"parent `{part.parent}` declares `{FIELD}` itself")
    has_replay = any(
        entry.data.get("spec") == part.parent
        and entry.data.get("role") == "positive"
        and entry.data.get("mode") == "quint-connect"
        for entry in valid_replays
    )
    if not has_replay:
        detail = f"parent `{part.parent}` has no valid positive `quint-connect` replay with negative controls"
        fail(violations, "PROOF_PART_PARENT_WITHOUT_REPLAY", part.path, detail)


def check_proof_parts(
    root: Path, quint_entries: Iterable[tuple[str, dict]], valid_replays: Collection[ReplayEntry]
) -> dict[str, list[Violation]]:
    """Return the violations of every spec with `proof_part_of`; a spec without one needs no replay of its own."""
    entries = list(quint_entries)
    registered: dict[str, list[dict]] = {}
    for _, data in entries:
        if isinstance(data.get("spec"), str):
            registered.setdefault(data["spec"], []).append(data)
    results: dict[str, list[Violation]] = {}
    for path, data in entries:
        spec = data.get("spec")
        if FIELD not in data or not isinstance(spec, str) or not (root / spec).is_file():
            continue
        found = results.setdefault(spec, [])
        parent = data[FIELD]
        if error := parent_error(root, parent):
            fail(found, "PROOF_PART_INVALID_PARENT", path, error)
        elif (root / parent).resolve() == (root / spec).resolve():
            fail(found, "PROOF_PART_SELF_REFERENCE", path, f"`{FIELD}` names the spec itself: {spec!r}")
        else:
            part = ProofPart(path, spec, parent)
            check_imports(part, root, found)
            check_parent(part, registered, valid_replays, found)
        check_one_step(path, data, found)
        check_declarations(spec, root, found)
    return results


def replay_exempt_proof_parts(
    root: Path,
    quint_entries: Iterable[tuple[str, dict]],
    valid_replays: Collection[ReplayEntry],
    violations: list[Violation],
    only_prefixes: tuple[str, ...] = (),
) -> set[str]:
    """Return the `proof_part_of` specs that pass every rule, and report the others under `only_prefixes`."""
    exempt: set[str] = set()
    for spec, found in check_proof_parts(root, quint_entries, valid_replays).items():
        if not found:
            exempt.add(spec)
        elif not only_prefixes or spec.startswith(only_prefixes):
            violations.extend(found)
    return exempt
