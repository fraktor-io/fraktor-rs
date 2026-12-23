#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Parse Lean module imports, public theorem/lemma declarations, and `#print axioms` scopes (#1997)."""

from __future__ import annotations

import posixpath
import re
import sys
from dataclasses import dataclass
from fnmatch import fnmatchcase
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parent
if str(SCRIPTS) not in sys.path:
    sys.path.insert(0, str(SCRIPTS))

import lean_proof_source  # noqa: E402

LEAN_DIR_REL = Path("tools/lean")
SKIP_DIR_NAMES = frozenset({".lake", ".aeneas"})

IMPORT_RE = re.compile(rf"^[ \t]*(?:(?:public|private|meta)\s+)*import\s+({lean_proof_source.NAME})", re.MULTILINE)
BLOCK_RE = re.compile(
    rf"^[ \t]*(?P<kind>namespace|section|end)(?:[ \t]+(?P<name>{lean_proof_source.NAME}))?[ \t]*$", re.MULTILINE
)
OPEN_RE = re.compile(r"^[ \t]*open[ \t]+([^\n]+)", re.MULTILINE)
DECL_RE = re.compile(
    rf"^[ \t]*(?:@\[[^\]]*\]\s*)*"
    rf"(?P<mods>(?:(?:public|private|protected|noncomputable|nonrec)\s+)*)"
    rf"(?P<kw>theorem|lemma)\s+(?P<name>{lean_proof_source.NAME})",
    re.MULTILINE,
)
PRINT_AXIOMS_RE = re.compile(rf"^[ \t]*#print[ \t]+axioms[ \t]+({lean_proof_source.NAME})", re.MULTILINE)


@dataclass(frozen=True)
class TheoremDecl:
    rel_path: str
    line: int
    kind: str
    short_name: str
    fqn: str


def _line_of(text: str, offset: int) -> int:
    return text.count("\n", 0, offset) + 1


def discover_lean_files(root: Path) -> list[tuple[str, Path]]:
    lean_root = root / LEAN_DIR_REL
    if not lean_root.is_dir():
        return []
    return sorted(
        (path.relative_to(root).as_posix(), path)
        for path in lean_root.rglob("*.lean")
        if path.is_file()
        and not (SKIP_DIR_NAMES & set(path.parts))
        and not path.name.endswith("_Template.lean")
        and path.name != "lakefile.lean"
    )


def source_dir(target: dict) -> str:
    """The repo-relative directory that holds the Lean modules of `target`."""
    return posixpath.normpath(f"{LEAN_DIR_REL.as_posix()}/{target.get('src_dir', '.')}")


def target_root_paths(target: dict) -> set[str]:
    base = source_dir(target)
    return {f"{base}/{module.replace('.', '/')}.lean" for module in target.get("roots", [target["name"]])}


def target_own_files(target: dict, all_lean_files: list[tuple[str, Path]]) -> list[tuple[str, Path]]:
    """The files of `target` itself, without the shared files its `lean_paths` also list.

    Several targets can share one `src_dir`, so a target owns its whole `src_dir` only when it lists it as `<src_dir>/*`.
    """
    base = source_dir(target)
    modules = (target["name"], *target.get("roots", []))
    own_prefixes = tuple(f"{base}/{module.replace('.', '/')}{end}" for module in modules for end in "/.")
    own_patterns = [p for p in target["lean_paths"] if p == f"{base}/*" or p.startswith(own_prefixes)]
    return [(rel, path) for rel, path in all_lean_files if any(fnmatchcase(rel, pat) for pat in own_patterns)]


def build_module_map(root: Path, targets: list[dict]) -> dict[str, tuple[str, ...]]:
    """Map Lean module name -> repo-relative path(s) for all local modules under tools/lean."""
    lean_root = root / LEAN_DIR_REL
    if not lean_root.is_dir():
        return {}
    src_bases: list[Path] = []
    seen_bases: set[Path] = set()
    for target in targets:
        src_dir = posixpath.normpath(target.get("src_dir", "."))
        base = lean_root if src_dir == "." else lean_root / src_dir
        if base not in seen_bases and base.is_dir():
            seen_bases.add(base)
            src_bases.append(base)
    if lean_root not in seen_bases:
        src_bases.append(lean_root)
    # Prefer the most specific src_dir when computing a file's Lean module name.
    src_bases.sort(key=lambda p: len(p.parts), reverse=True)

    grouped: dict[str, list[str]] = {}
    for rel, path in discover_lean_files(root):
        for base in src_bases:
            try:
                rel_from_base = path.relative_to(base)
            except ValueError:
                continue
            mod = ".".join(rel_from_base.with_suffix("").parts)
            grouped.setdefault(mod, []).append(rel)
            break
    return {mod: tuple(rels) for mod, rels in grouped.items()}


def parse_imports(code: str) -> list[tuple[int, str]]:
    return [(_line_of(code, m.start()), m.group(1)) for m in IMPORT_RE.finditer(code)]


def _push_block(stack: list[tuple[str, str]], kind: str, name: str | None) -> None:
    if kind == "namespace" and name:
        for part in name.split("."):
            stack.append(("namespace", part))
    elif kind == "section":
        stack.append(("section", name or ""))


def _pop_block(stack: list[tuple[str, str]], name: str | None) -> None:
    if not stack:
        return
    if name is None or stack[-1] == ("section", name):
        stack.pop()
        return
    for part in reversed(name.split(".")):
        if stack and stack[-1] == ("namespace", part):
            stack.pop()
        else:
            break


def parse_public_theorems(rel_path: str, code: str) -> list[TheoremDecl]:
    events: list[tuple[int, str, object]] = []
    for m in BLOCK_RE.finditer(code):
        events.append((m.start(), "block", (m.group("kind"), m.group("name"))))
    for m in DECL_RE.finditer(code):
        mods = set(m.group("mods").split())
        events.append((m.start(), "decl", (m.group("kw"), m.group("name"), mods, _line_of(code, m.start()))))
    events.sort(key=lambda item: item[0])

    stack: list[tuple[str, str]] = []
    decls: list[TheoremDecl] = []
    for _, etype, val in events:
        if etype == "block":
            kind, name = val  # type: ignore[misc]
            if kind == "end":
                _pop_block(stack, name)
            else:
                _push_block(stack, kind, name)
        else:
            kw, name, mods, line = val  # type: ignore[misc]
            if "private" in mods:
                continue
            ns_parts = [part for kind, part in stack if kind == "namespace"]
            fqn = name.removeprefix("_root_.") if name.startswith("_root_.") else ".".join([*ns_parts, name])
            decls.append(TheoremDecl(rel_path=rel_path, line=line, kind=kw, short_name=name, fqn=fqn))
    return decls


def parse_printed_axioms(code: str) -> set[str]:
    """Return expanded fully-qualified names audited by `#print axioms` in `code`."""
    events: list[tuple[int, str, object]] = []
    for m in BLOCK_RE.finditer(code):
        events.append((m.start(), "block", (m.group("kind"), m.group("name"))))
    for m in OPEN_RE.finditer(code):
        events.append((m.start(), "open", m.group(1)))
    for m in PRINT_AXIOMS_RE.finditer(code):
        events.append((m.start(), "print", m.group(1)))
    events.sort(key=lambda item: item[0])

    stack: list[tuple[str, str]] = []
    opens: list[tuple[int, str]] = []
    printed: set[str] = set()
    for _, etype, val in events:
        if etype == "block":
            kind, name = val  # type: ignore[misc]
            if kind == "end":
                _pop_block(stack, name)
                opens = [(depth, ns) for depth, ns in opens if depth <= len(stack)]
            else:
                _push_block(stack, kind, name)
        elif etype == "open":
            line_text: str = val  # type: ignore[assignment]
            for tok in line_text.split():
                if tok in ("in", "scoped", "hiding", "renaming") or tok.startswith("("):
                    break
                opens.append((len(stack), tok))
        else:
            sym: str = val  # type: ignore[assignment]
            if sym.startswith("_root_."):
                printed.add(sym.removeprefix("_root_."))
                continue
            printed.add(sym)
            ns_parts = [part for kind, part in stack if kind == "namespace"]
            for prefix_len in range(1, len(ns_parts) + 1):
                printed.add(".".join([*ns_parts[:prefix_len], sym]))
            for _, opened in opens:
                printed.add(f"{opened}.{sym}")
    return printed
