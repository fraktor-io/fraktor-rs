# SPDX-License-Identifier: Apache-2.0
"""`proof_part_of` rules: a `.qnt` that proves one part of a 1-step induction for its parent (#3212).

Design and violation codes: docs/design/mbt-definition-and-gate.md, section 4.3.
This module reads the registry and the files, and prints the diagnostics. The rules themselves are
`check_domain::proof_part`, proven in `tools/lean/tooling/ProofPart.lean`.
"""

from __future__ import annotations

import json
import re
import subprocess
from collections.abc import Collection, Iterable
from dataclasses import dataclass, field
from pathlib import Path, PurePosixPath

from check_mbt_gate_scan import ReplayEntry, Violation, fail, qnt_imported_files, strip_comments

ROOT = Path(__file__).resolve().parents[1]
FIELD = "proof_part_of"
STEP_FIELDS = ("max_steps", "full_max_steps")
QNT_VAR_RE = re.compile(r"\bvar\s+([A-Za-z_][A-Za-z0-9_]*)")
QNT_RUN_RE = re.compile(r"\brun\s+([A-Za-z_][A-Za-z0-9_]*)")
# The findings of `xtask mbt-proof-part`, with the violation code and the text of each.
DIAGNOSTICS = {
    "parent-not-text": ("PROOF_PART_INVALID_PARENT", "`{field}` must be a non-empty string, got {parent!r}"),
    "parent-not-normalized": (
        "PROOF_PART_INVALID_PARENT",
        "`{field}` must be a normalized repository-relative `.qnt` path, got {parent!r}",
    ),
    "parent-missing": ("PROOF_PART_INVALID_PARENT", "`{field}` names a file that does not exist: {parent!r}"),
    "self-reference": ("PROOF_PART_SELF_REFERENCE", "`{field}` names the spec itself: {spec!r}"),
    "max-steps": ("PROOF_PART_NOT_ONE_STEP", "`max_steps` must be 1, got {max_steps!r}"),
    "full-max-steps": ("PROOF_PART_NOT_ONE_STEP", "`full_max_steps` must be 1, got {full_max_steps!r}"),
    "parent-not-imported": ("PROOF_PART_PARENT_NOT_IMPORTED", "does not import its parent `{parent}`"),
    "foreign-state": (
        "PROOF_PART_DECLARES_STATE",
        "imports `{name}`, which has state variables that the parent does not import",
    ),
    "own-state": ("PROOF_PART_DECLARES_STATE", "declares `var {name}`; only the parent may have one"),
    "own-run": ("PROOF_PART_DECLARES_RUN", "declares `run {name}`; only the parent may have one"),
    "parent-not-registered": ("PROOF_PART_PARENT_NOT_REGISTERED", "`{parent}` is not in quint-verify"),
    "chained": ("PROOF_PART_CHAINED", "parent `{parent}` declares `{field}` itself"),
    "parent-without-replay": (
        "PROOF_PART_PARENT_WITHOUT_REPLAY",
        "parent `{parent}` has no valid positive `quint-connect` replay with negative controls",
    ),
}
ABOUT_SPEC = frozenset({"parent-not-imported", "foreign-state", "own-state", "own-run"})
# A registration, and whether it keeps the schema, layer, file, and negative-control rules.
JudgedReplay = tuple[ReplayEntry, bool]


class ProofPartVerdictError(Exception):
    """`xtask mbt-proof-part` gave no verdict."""


@dataclass
class ProofPart:
    """A `quint-verify/<stem>.json` entry with `proof_part_of`, and the names that its diagnostics show."""

    path: str
    spec: str
    data: dict
    imports: list[str] = field(default_factory=list)
    states: list[str] = field(default_factory=list)
    runs: list[str] = field(default_factory=list)


def parent_facts(root: Path, spec: str, parent: object) -> dict[str, bool]:
    """Say what `proof_part_of` holds, and what the repository has at that path."""
    text = parent if isinstance(parent, str) else ""
    pure = PurePosixPath(text)
    is_file = bool(text) and (root / text).is_file()
    resolved = (root / text).resolve() if is_file else None
    return {
        "text": isinstance(parent, str),
        "empty": not text,
        "absolute": pure.is_absolute(),
        "climbs": ".." in pure.parts,
        "canonical": pure.as_posix() == text,
        "qnt": pure.suffix == ".qnt",
        "file": is_file,
        "in_repository": resolved is not None and resolved.is_relative_to(root.resolve()),
        "own_spec": resolved == (root / spec).resolve(),
    }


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


def import_facts(root: Path, part: ProofPart, parent: Path | None) -> list[dict[str, bool]]:
    """Describe every file that the part imports, and keep the names in the same order."""
    spec = (root / part.spec).resolve()
    of_parent = import_closure(root, parent) if parent else set()
    facts = []
    for file in sorted(import_closure(root, spec)):
        part.imports.append(part.spec if file == spec else file.relative_to(root.resolve()).as_posix())
        has_state = bool(QNT_VAR_RE.search(strip_comments(file.read_text(encoding="utf-8"))))
        facts.append({"own_spec": file == spec, "of_parent": file in of_parent, "has_state": has_state})
    return facts


def collect_facts(
    root: Path, part: ProofPart, registered: dict[str, list[dict]], replays: Iterable[JudgedReplay]
) -> dict[str, object]:
    """Read everything that `check_domain::proof_part::judge` decides from."""
    parent = part.data[FIELD]
    path = parent_facts(root, part.spec, parent)
    parent_file = (root / parent).resolve() if path["file"] and path["in_repository"] else None
    entries = registered.get(parent, []) if path["text"] else []
    text = strip_comments((root / part.spec).read_text(encoding="utf-8"))
    part.states, part.runs = QNT_VAR_RE.findall(text), QNT_RUN_RE.findall(text)
    return {
        "parent": path,
        "steps": {name: part.data[name] for name in STEP_FIELDS if name in part.data},
        "imports_parent": parent_file in qnt_imported_files(root, (root / part.spec).resolve()),
        "imports": import_facts(root, part, parent_file),
        "own_states": len(part.states),
        "own_runs": len(part.runs),
        "parent_registrations": len(entries),
        "parent_parts": sum(FIELD in data for data in entries),
        "replays": [
            {
                "of_parent": entry.data.get("spec") == parent,
                "positive": entry.data.get("role") == "positive",
                "quint_connect": entry.data.get("mode") == "quint-connect",
                "valid": valid,
            }
            for entry, valid in replays
        ],
    }


def judge_facts(facts: list[dict[str, object]]) -> list[dict]:
    """Ask the proved verdict of `check_domain::proof_part` for each part, in one call."""
    if not facts:
        return []
    command = ["cargo", "run", "--quiet", "--locked", "--manifest-path", str(ROOT / "tools/xtask/Cargo.toml")]
    command += ["-p", "xtask", "--", "mbt-proof-part"]
    completed = subprocess.run(command, input=json.dumps(facts), capture_output=True, text=True, check=False)
    if completed.returncode != 0:
        raise ProofPartVerdictError(completed.stderr.strip() or f"xtask exited {completed.returncode}")
    try:
        judged = json.loads(completed.stdout)
    except json.JSONDecodeError as exc:
        raise ProofPartVerdictError(f"xtask printed no JSON: {exc}") from exc
    if not isinstance(judged, list) or len(judged) != len(facts):
        raise ProofPartVerdictError(f"xtask must print {len(facts)} verdicts")
    return judged


def report(part: ProofPart, judged: dict) -> list[Violation]:
    """Turn the findings of one part into violations that name the value or the declaration."""
    names = {
        "foreign-state": [part.imports[position] for position in judged["foreign_states"]],
        "own-state": part.states,
        "own-run": part.runs,
    }
    values = {"field": FIELD, "spec": part.spec, "parent": part.data[FIELD]}
    values |= {name: part.data.get(name) for name in STEP_FIELDS}
    violations: list[Violation] = []
    for finding in judged["findings"]:
        code, detail = DIAGNOSTICS[finding]
        path = part.spec if finding in ABOUT_SPEC else part.path
        for name in names.get(finding, [""]):
            fail(violations, code, path, detail.format(name=name, **values))
    return violations


def replay_exempt_proof_parts(
    root: Path,
    quint_entries: Iterable[tuple[str, dict]],
    replays: Collection[JudgedReplay],
    violations: list[Violation],
    only_prefixes: tuple[str, ...] = (),
) -> set[str]:
    """Return the `proof_part_of` specs that pass every rule, and report the others under `only_prefixes`."""
    registered: dict[str, list[dict]] = {}
    parts: list[ProofPart] = []
    for path, data in quint_entries:
        spec = data.get("spec")
        if isinstance(spec, str):
            registered.setdefault(spec, []).append(data)
            if FIELD in data and (root / spec).is_file():
                parts.append(ProofPart(path, spec, data))
    try:
        verdicts = judge_facts([collect_facts(root, part, registered, replays) for part in parts])
    except ProofPartVerdictError as exc:
        fail(violations, "PROOF_PART_VERDICT_FAILED", "tools/xtask", str(exc))
        return set()
    rejected: set[str] = set()
    for part, judged in zip(parts, verdicts, strict=True):
        if judged["exempt"] is not True:
            rejected.add(part.spec)
            if not only_prefixes or part.spec.startswith(only_prefixes):
                violations.extend(report(part, judged))
    return {part.spec for part in parts} - rejected
