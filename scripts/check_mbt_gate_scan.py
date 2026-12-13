#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Source and `.qnt` structural scanners for scripts/check_mbt_gate.py (#2174)."""

from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path

EXCLUDED_DIRS = frozenset({".git", "node_modules", "target", "pekko", ".aeneas"})

# Verified non-replay tool-input .qnt files: spec path -> companion script that reads it.
TOOL_INPUT_QNT_SPECS = {"crates/fraktor-actor/specs/condition_one_clones.qnt": "scripts/condition_one_coverage.py"}

# `.qnt` files that Apalache does not check, by a recorded decision: spec path -> the
# design document that names the spec and says why (#1743). The exemption holds only
# while that document names the spec.
APALACHE_EXEMPT_QNT_SPECS = {
    "crates/fraktor-actor/specs/actor_termination.qnt": "docs/design/issue-1743-actor-termination-apalache.md",
    "crates/fraktor-actor/specs/actor_termination_tests.qnt": "docs/design/issue-1743-actor-termination-apalache.md",
}

SPEC_LOCATION_RE = re.compile(r"^(?:crates|tools)/[^/]+/specs/.+\.qnt$")
QNT_IMPORT_RE = re.compile(r'\bimport\b[^\n]*\bfrom\s+"([^"]+)"')
QNT_ACTION_OR_RUN_RE = re.compile(r"\b(?:action|run)\s+[A-Za-z_][A-Za-z0-9_]*\b")
TEST_ATTR_RE = re.compile(r"#\[(?:[A-Za-z0-9_:]+::)?test\b")
DRIVER_IMPL_RE = re.compile(r"\bimpl\b[^{]*\bDriver\b")
STEP_LOOP_HEAD_RE = re.compile(r"\b(?:for|while)\s+[^{;]+\{")
STEP_CHECK_RE = re.compile(r"\b(?:assert\w*!|Err\s*\(|panic!|bail!|Diverged\b)|\?;")
RAW_STRING_START = re.compile(r'(?:[bc])?r(#*)"')
CHAR_LITERAL = re.compile(r"'(?:\\(?:x[0-9a-fA-F]{2}|u\{[0-9a-fA-F_]+\}|.)|[^\\'\n])'")
MATCH_HEAD_RE = re.compile(r"\bmatch\s+([^{;]+?)\{")
ACTION_SCRUTINEE_RE = re.compile(r"\b(?:action|action_taken|action_name|step_action|quint_action|step)\b", re.I)
STRING_ARM_RE = re.compile(r'"[^"]+"\s*=>')
SWALLOWED_ARM_RE = re.compile(
    r"(?:^|[|,{\s])_\s*=>\s*"
    r"(?:\{\s*\}|\{\s*(?:Ok\(\s*\(\s*\)\s*\)|continue)\s*;?\s*\}|Ok\(\s*\(\s*\)\s*\)|continue)"
    r"\s*(?:,|\}|$)",
    re.M,
)


@dataclass(frozen=True)
class Violation:
    """One structural or schema violation detected by the MBT gate."""

    code: str
    path: str
    detail: str

    def format(self) -> str:
        return f"[{self.code}] {self.path}: {self.detail}"


@dataclass(frozen=True)
class ReplayEntry:
    """Parsed `mbt-replays/<id>.json` record."""

    replay_id: str
    path: str
    data: dict


def fail(violations: list[Violation], code: str, path: str, detail: str) -> None:
    violations.append(Violation(code, path, detail))


def lex_rust(text: str) -> tuple[str, str]:
    """Return the source without comments, and the same text with literal contents blanked.

    Both keep every offset of `text`, so a range found by scanning the masked text
    can be sliced from the code text to read the literals inside it.
    """
    code, masked = list(text), list(text)

    def blank(chars: list[str], start: int, end: int) -> None:
        for index in range(start, end):
            if chars[index] != "\n":
                chars[index] = " "

    index, length = 0, len(text)
    while index < length:
        after_ident = index > 0 and (text[index - 1].isalnum() or text[index - 1] == "_")
        if text.startswith("//", index):
            end = text.find("\n", index)
            end = length if end == -1 else end
            blank(code, index, end)
            blank(masked, index, end)
        elif text.startswith("/*", index):
            depth, end = 1, index + 2
            while end < length and depth:
                if text.startswith("/*", end):
                    depth, end = depth + 1, end + 2
                elif text.startswith("*/", end):
                    depth, end = depth - 1, end + 2
                else:
                    end += 1
            blank(code, index, end)
            blank(masked, index, end)
        elif not after_ident and (raw := RAW_STRING_START.match(text, index)):
            close = text.find('"' + raw.group(1), raw.end())
            close = length if close == -1 else close
            blank(masked, raw.end(), close)
            end = min(length, close + 1 + len(raw.group(1)))
        elif text[index] == '"':
            end = index + 1
            while end < length and text[end] != '"':
                end += 2 if text[end] == "\\" else 1
            blank(masked, index + 1, min(end, length))
            end += 1
        elif text[index] == "'" and (char := CHAR_LITERAL.match(text, index)):
            blank(masked, index + 1, char.end() - 1)
            end = char.end()
        else:
            end = index + 1
        index = end
    return "".join(code), "".join(masked)


def strip_comments(text: str) -> str:
    """Remove `/* ... */` and `// ...` comments while preserving string, raw-string, and char literals."""
    return lex_rust(text)[0]


def extract_brace_body(text: str, open_end: int) -> str:
    """Return the substring inside `{ ... }` starting after `{`, ignoring braces in string/char/raw-string literals."""
    depth = 1
    cursor = open_end
    length = len(text)
    while cursor < length and depth > 0:
        raw_match = RAW_STRING_START.match(text, cursor)
        if raw_match and (cursor == 0 or not (text[cursor - 1].isalnum() or text[cursor - 1] == "_")):
            end_delim = '"' + raw_match.group(1)
            end_pos = text.find(end_delim, raw_match.end())
            cursor = length if end_pos == -1 else end_pos + len(end_delim)
            continue
        ch = text[cursor]
        if ch == '"':
            cursor += 1
            while cursor < length:
                if text[cursor] == "\\":
                    cursor += 2
                elif text[cursor] == '"':
                    cursor += 1
                    break
                else:
                    cursor += 1
            continue
        if ch == "'" and (char_match := CHAR_LITERAL.match(text, cursor)):
            cursor = char_match.end()
            continue
        if ch == "{":
            depth += 1
        elif ch == "}":
            depth -= 1
        cursor += 1
    return text[open_end : cursor - 1]


def strip_cfg_test(text: str) -> str:
    """Remove inline `#[cfg(test)]` items from Rust source."""
    out: list[str] = []
    pos = 0
    for match in re.finditer(r"#\[cfg\(test\)\]", text):
        if match.start() < pos:
            continue
        out.append(text[pos : match.start()])
        cursor = match.end()
        while cursor < len(text) and text[cursor] not in "{;":
            cursor += 1
        if cursor >= len(text):
            pos = len(text)
            break
        if text[cursor] == ";":
            pos = cursor + 1
            continue
        pos = cursor + 1 + len(extract_brace_body(text, cursor + 1)) + 1
    out.append(text[pos:])
    return "".join(out)


def iter_repo_files(root: Path, suffix: str) -> list[Path]:
    """Walk repository files with `suffix`, skipping symlinks and build/vendor directories."""
    found: list[Path] = []
    stack = [root]
    while stack:
        current = stack.pop()
        for child in sorted(current.iterdir()):
            if child.is_symlink():
                continue
            if child.is_dir():
                if child.name not in EXCLUDED_DIRS:
                    stack.append(child)
            elif child.is_file() and child.name.endswith(suffix):
                found.append(child)
    return sorted(found)


def qnt_imported_files(root: Path, qnt_path: Path) -> list[Path]:
    """Resolve `import ... from "..."` paths inside a `.qnt` file."""
    resolved: list[Path] = []
    text = strip_comments(qnt_path.read_text(encoding="utf-8"))
    for raw in QNT_IMPORT_RE.findall(text):
        candidate = (qnt_path.parent / raw).resolve()
        if candidate.suffix != ".qnt":
            candidate = candidate.with_suffix(".qnt")
        if candidate.is_file() and candidate.is_relative_to(root.resolve()):
            resolved.append(candidate)
    return resolved


def qnt_has_run(root: Path, spec_path: Path, run_name: str) -> bool:
    """Return whether `run <run_name>` is defined in `spec_path` or a directly imported `.qnt`."""
    pattern = re.compile(rf"\brun\s+{re.escape(run_name)}\b")
    for candidate in (spec_path, *qnt_imported_files(root, spec_path)):
        if pattern.search(strip_comments(candidate.read_text(encoding="utf-8"))):
            return True
    return False


def is_verified_tool_input_qnt(root: Path, rel_path: str) -> bool:
    """Return True iff `rel_path` is a documented tool-input `.qnt` whose companion script still reads it."""
    script_rel = TOOL_INPUT_QNT_SPECS.get(rel_path)
    if not script_rel:
        return False
    script_path = root / script_rel
    return script_path.is_file() and rel_path in script_path.read_text(encoding="utf-8")


def is_documented_apalache_exemption(root: Path, rel_path: str) -> bool:
    """Return True iff `rel_path` is exempt from `quint-verify/` and its document still names it."""
    doc_rel = APALACHE_EXEMPT_QNT_SPECS.get(rel_path)
    if not doc_rel:
        return False
    doc_path = root / doc_rel
    return doc_path.is_file() and rel_path in doc_path.read_text(encoding="utf-8")


def check_qnt_files(
    root: Path,
    replay_specs: set[str],
    quint_specs: set[str],
    violations: list[Violation],
    scope: tuple[set[str], tuple[str, ...]] | None = None,
) -> None:
    """Check `.qnt` locations, mechanical library detection, and 1:1 registry registration."""
    qnt_files = iter_repo_files(root, ".qnt")
    resolved_root = root.resolve()
    imported: set[str] = set()
    has_exec: set[str] = set()
    for qnt_path in qnt_files:
        rel = qnt_path.relative_to(root).as_posix()
        text = strip_comments(qnt_path.read_text(encoding="utf-8"))
        if QNT_ACTION_OR_RUN_RE.search(text):
            has_exec.add(rel)
        for target in qnt_imported_files(root, qnt_path):
            imported.add(target.relative_to(resolved_root).as_posix())
    for qnt_path in qnt_files:
        rel = qnt_path.relative_to(root).as_posix()
        if scope is not None and rel not in scope[0] and not rel.startswith(scope[1]):
            continue
        if not SPEC_LOCATION_RE.match(rel):
            fail(violations, "STRAY_QNT_LOCATION", rel, "`.qnt` must live under `crates/*/specs/` or `tools/*/specs/`")
            continue
        if (rel in imported and rel not in has_exec) or is_verified_tool_input_qnt(root, rel):
            continue
        missing = [
            name for name, reg in (("mbt-replays", replay_specs), ("quint-verify", quint_specs)) if rel not in reg
        ]
        if is_documented_apalache_exemption(root, rel):
            missing = [name for name in missing if name != "quint-verify"]
        if missing:
            fail(violations, "UNREGISTERED_QNT", rel, f"executable `.qnt` is missing from {', '.join(missing)}")


def check_unregistered_mbt_files(
    root: Path, registered_sources: set[str], violations: list[Violation], only_prefixes: tuple[str, ...] = ()
) -> None:
    """Detect `*mbt*.rs` and `*_replay_test.rs` test files not registered in `mbt-replays/*.json`."""
    for base_name in ("crates", "tools"):
        base_dir = root / base_name
        if not base_dir.is_dir():
            continue
        for rs_path in iter_repo_files(base_dir, ".rs"):
            rel = rs_path.relative_to(root).as_posix()
            if only_prefixes and not rel.startswith(only_prefixes):
                continue
            if rel.startswith("tools/syn-check/tests/ui/") or rel in registered_sources:
                continue
            name_lower = rs_path.name.lower()
            if "mbt" not in name_lower and not name_lower.endswith("_replay_test.rs"):
                continue
            if TEST_ATTR_RE.search(strip_comments(rs_path.read_text(encoding="utf-8"))):
                fail(
                    violations, "UNREGISTERED_MBT_FILE", rel, "MBT/replay test file is not registered in `mbt-replays/`"
                )


def find_swallowed_action_wildcards(clean_source: str) -> list[str]:
    """Return scrutinees of action/string-dispatch `match` blocks that swallow `_ =>` without failing."""
    hits: list[str] = []
    for match in MATCH_HEAD_RE.finditer(clean_source):
        scrutinee = match.group(1).strip()
        body = extract_brace_body(clean_source, match.end())
        if not (ACTION_SCRUTINEE_RE.search(scrutinee) or STRING_ARM_RE.search(body)):
            continue
        if SWALLOWED_ARM_RE.search(body):
            hits.append(scrutinee)
    return hits


def has_verified_step_loop(clean_source: str) -> bool:
    """Return True if at least one `for`/`while` loop body performs per-step verification."""
    for match in STEP_LOOP_HEAD_RE.finditer(clean_source):
        if STEP_CHECK_RE.search(extract_brace_body(clean_source, match.end())):
            return True
    return False


def imports_target_crate(rel_source: str, target_crate: str | None, clean_source: str) -> bool:
    """Verify `clean_source` imports `target_crate` (or `crate::` when inside `target_crate`)."""
    if not target_crate:
        return bool(re.search(r"\b(?:crate|fraktor_[a-z0-9_]+)::", clean_source))
    crate_ident = target_crate.replace("-", "_")
    if re.search(rf"\b{re.escape(crate_ident)}::", clean_source):
        return True
    in_same_crate = rel_source.startswith(f"crates/{target_crate}/") or rel_source.startswith(f"tools/{target_crate}/")
    return in_same_crate and bool(re.search(r"\bcrate::", clean_source))


def check_mbt_source_quality(root: Path, replays: dict[str, ReplayEntry], violations: list[Violation]) -> None:
    """Verify target-crate import, no swallowed action wildcards, and per-step verification."""
    checked_quality: set[str] = set()
    checked_pairs: set[tuple[str, str]] = set()
    for entry in replays.values():
        rel = entry.data.get("source")
        if not isinstance(rel, str) or not rel:
            continue
        src_path = root / rel
        if not src_path.is_file():
            continue
        clean = strip_comments(src_path.read_text(encoding="utf-8"))
        target_crate = entry.data.get("target_crate") if isinstance(entry.data.get("target_crate"), str) else None
        pair = (rel, target_crate or "")
        if pair not in checked_pairs:
            checked_pairs.add(pair)
            if not imports_target_crate(rel, target_crate, clean):
                fail(
                    violations,
                    "NO_PRODUCTION_CRATE_IMPORT",
                    rel,
                    f"MBT source does not import target crate `{target_crate}`",
                )
        if rel in checked_quality:
            continue
        checked_quality.add(rel)
        for scrutinee in find_swallowed_action_wildcards(clean):
            fail(
                violations,
                "SWALLOWED_ACTION_WILDCARD",
                rel,
                f"action match `{scrutinee}` swallows unknown arm with `_ =>`",
            )
        if not (DRIVER_IMPL_RE.search(clean) or has_verified_step_loop(clean)):
            fail(
                violations,
                "MISSING_STEP_VERIFICATION",
                rel,
                "MBT source has neither `Driver` impl nor per-step check in loop",
            )
