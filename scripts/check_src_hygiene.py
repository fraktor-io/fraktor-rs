#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Forbids review-process wording, `let _ =`, and dead/unused `#[allow]` in crates/*/src (#279).

Rules, applied to non-test files under crates/*/src:
  review-comment          `re-review`, `design of #`, `item <N>`, `再レビュー`, or `項目<N>`.
                          Review history belongs in docs/design/ or the PR, not in code.
  let-underscore          `let _ =` or `let _: T =`. Drop with a plain statement, `.ok()`,
                          `drop(..)`, or keep a guard alive with a named binding (`let _guard =`).
  allow-dead-or-unused    Plain `#[allow(...dead_code|unused_imports...)]`. Use
                          `#[expect(..., reason = "...")]` so `cargo clippy -- -D warnings`
                          fails automatically once the item is wired.
  cfg-attr-allow-dead-or-unused
                          `#[cfg_attr(..., allow(...dead_code|unused_imports...))]`.
                          Existing occurrences are capped per file in
                          `scripts/src-hygiene-allow-baseline.json`; adding new ones fails.

Checked files: crates/*/src/**/*.rs, except test files: `tests.rs`,
`*_test.rs`, `*_tests.rs`, and any file under a `tests/` directory. The kernel's
test files are checked for kernel-names-adaptor alone: the kernel's unit tests
use the kernel's own test doubles (#931 S5).

Usage:
    python3 scripts/check_src_hygiene.py [--root DIR] [--baseline FILE] [PATH ...]
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from dataclasses import dataclass
from pathlib import Path

LINE_RULES = (
    ("review-comment", re.compile(r"re-review|design of #|\bitem [0-9]+\b|再レビュー|項目\s*[0-9]+", re.IGNORECASE)),
    ("let-underscore", re.compile(r"\blet\s+_\s*[=:]")),
)

KERNEL_ADAPTOR_RULE = "kernel-names-adaptor"
# The second form is an entry of a grouped import, on its own line or not:
# `use crate::{adaptor::X, ...}`.
KERNEL_ADAPTOR_RE = re.compile(r"\b(?:crate|fraktor_actor)::adaptor\b|(?:^|[{,])\s*adaptor::")

ALLOW_DEAD_OR_UNUSED_RULE = "allow-dead-or-unused"
ATTR_START_RE = re.compile(r"#!?\s*\[")
ALLOW_DEAD_OR_UNUSED_RE = re.compile(r"^#!?\s*\[\s*allow\s*\([^)]*\b(?:dead_code|unused_imports)\b[^)]*\)\s*\]$")

CFG_ATTR_ALLOW_RULE = "cfg-attr-allow-dead-or-unused"
CFG_ATTR_ALLOW_RE = re.compile(
    r"^#!?\s*\[\s*cfg_attr\s*\([^]]*?,\s*allow\s*\([^)]*\b(?:dead_code|unused_imports)\b[^)]*\)[^]]*\)\s*\]$"
)

RULE_HINTS = {
    "review-comment": "Move review/process tracking wording to docs/design/ or the PR description; keep only technical rationale in crates/*/src.",
    "let-underscore": "Replace `let _ =` with a plain statement, `.ok()`, `drop(..)`, or a named guard (`let _guard =`).",
    "allow-dead-or-unused": 'Remove stale #[allow(...)] or use #[expect(dead_code, reason = "...")] / #[expect(unused_imports, reason = "...")] so `cargo clippy -- -D warnings` fails once used.',
    KERNEL_ADAPTOR_RULE: "The kernel does not name the adaptor, not even in a doc link (#931): reach the environment through a port of fraktor-actor-port.",
    CFG_ATTR_ALLOW_RULE: 'Do not add new #[cfg_attr(..., allow(dead_code|unused_imports))]; use #[cfg_attr(..., expect(..., reason = "..."))] or remove dead code. Existing counts are capped in scripts/src-hygiene-allow-baseline.json.',
}

DEFAULT_BASELINE_REL = Path("scripts/src-hygiene-allow-baseline.json")


@dataclass(frozen=True)
class Violation:
    path: str
    line: int
    rule: str
    snippet: str


def is_test_file(relative: Path) -> bool:
    """True for a test file, which the rules do not cover."""
    name = relative.name
    return name == "tests.rs" or name.endswith(("_test.rs", "_tests.rs")) or "tests" in relative.parts[:-1]


def load_cfg_attr_baseline(path: Path) -> dict[str, int]:
    """Loads per-file max allowed counts for cfg_attr(..., allow(dead_code|unused_imports))."""
    if not path.exists():
        return {}
    raw = json.loads(path.read_text(encoding="utf-8"))
    files = raw.get("files", {}) if isinstance(raw, dict) else {}
    return {str(k): int(v["max_count"] if isinstance(v, dict) else v) for k, v in files.items()}


def line_number_at(text: str, offset: int) -> int:
    """Returns the 1-based line number for byte/char `offset` in `text`."""
    return text.count("\n", 0, offset) + 1


def collapse_snippet(raw: str) -> str:
    """Collapses multi-line attribute text into a compact single-line snippet."""
    return " ".join(raw.split())


def skip_quoted_string(text: str, pos: int) -> int:
    """Advances past a standard `"..."` Rust string literal starting at `pos`."""
    index = pos + 1
    length = len(text)
    while index < length:
        ch = text[index]
        if ch == "\\":
            index += 2
            continue
        if ch == '"':
            return index + 1
        index += 1
    return length


def skip_raw_string(text: str, pos: int) -> int | None:
    """If `pos` starts a Rust raw string (`r"..."` or `r#"..."#`), returns end index."""
    if text[pos] != "r":
        return None
    length = len(text)
    hashes = 0
    index = pos + 1
    while index < length and text[index] == "#":
        hashes += 1
        index += 1
    if index >= length or text[index] != '"':
        return None
    closing = '"' + ("#" * hashes)
    end = text.find(closing, index + 1)
    return length if end == -1 else end + len(closing)


def skip_char_literal(text: str, pos: int) -> int | None:
    """If `pos` starts a Rust char literal (`'x'`, `'\\n'`), returns its end; `None` for a lifetime."""
    length = len(text)
    if pos + 1 < length and text[pos + 1] == "\\":
        end = text.find("'", pos + 3)
        return length if end == -1 else end + 1
    if pos + 2 < length and text[pos + 2] == "'":
        return pos + 3
    return None


def skip_comment(text: str, pos: int) -> int | None:
    """If `pos` starts a `//` or (nested) `/* */` comment, returns its end; a line comment ends before the newline."""
    if not text.startswith(("//", "/*"), pos):
        return None
    length = len(text)
    if text[pos + 1] == "/":
        end = text.find("\n", pos)
        return length if end == -1 else end
    depth = 0
    index = pos
    while index < length:
        if text.startswith("/*", index):
            depth += 1
            index += 2
        elif text.startswith("*/", index):
            depth -= 1
            index += 2
            if depth == 0:
                return index
        else:
            index += 1
    return length


def skip_literal(text: str, pos: int) -> int | None:
    """If `pos` starts a Rust string, raw string, or char literal, returns its end."""
    ch = text[pos]
    if ch == '"':
        return skip_quoted_string(text, pos)
    if ch == "r":
        return skip_raw_string(text, pos)
    if ch == "'":
        return skip_char_literal(text, pos)
    return None


def scan_attribute_end(text: str, bracket_pos: int) -> int | None:
    """Finds the matching `]` for `[` at `bracket_pos`, skipping Rust literals and comments."""
    depth = 0
    index = bracket_pos
    length = len(text)
    while index < length:
        skipped = skip_literal(text, index) or skip_comment(text, index)
        if skipped is not None:
            index = skipped
            continue
        ch = text[index]
        if ch == "[":
            depth += 1
        elif ch == "]":
            depth -= 1
            if depth == 0:
                return index + 1
        index += 1
    return None


def strip_literals_and_comments(attr: str) -> str:
    """Replaces Rust string literals inside an attribute with `\"\"` and comments with a space."""
    out: list[str] = []
    index = 0
    length = len(attr)
    while index < length:
        literal_end = skip_literal(attr, index)
        if literal_end is not None:
            out.append('""' if attr[index] != "'" else attr[index:literal_end])
            index = literal_end
            continue
        comment_end = skip_comment(attr, index)
        if comment_end is not None:
            out.append(" ")
            index = comment_end
            continue
        out.append(attr[index])
        index += 1
    return "".join(out)


def iter_attributes(text: str) -> list[tuple[int, str]]:
    """Extracts `(start_offset, raw_attr)` for every balanced `#[...]` / `#![...]` outside literals and comments."""
    attrs: list[tuple[int, str]] = []
    index = 0
    length = len(text)
    while index < length:
        skipped = skip_literal(text, index) or skip_comment(text, index)
        if skipped is not None:
            index = skipped
            continue
        match = ATTR_START_RE.match(text, index)
        if match is None:
            index += 1
            continue
        end = scan_attribute_end(text, match.end() - 1)
        if end is None:
            index = match.end()
            continue
        attrs.append((index, text[index:end]))
        index = end
    return attrs


def is_kernel_file(display_path: str) -> bool:
    """True for a file of the actor kernel, which must not name the adaptor."""
    path = display_path.replace("\\", "/")
    return "/src/kernel/" in path or path.endswith("/src/kernel.rs")


def check_source(display_path: str, text: str, cfg_attr_baseline: dict[str, int] | None = None) -> list[Violation]:
    """Returns the violations of one file's text, in line order."""
    violations: list[Violation] = []
    test_file = is_test_file(Path(display_path))
    for number, line in enumerate(text.splitlines(), start=1):
        if is_kernel_file(display_path) and KERNEL_ADAPTOR_RE.search(line):
            violations.append(Violation(display_path, number, KERNEL_ADAPTOR_RULE, line.strip()))
        if test_file:
            continue
        for rule, pattern in LINE_RULES:
            if pattern.search(line):
                violations.append(Violation(display_path, number, rule, line.strip()))
    if test_file:
        return violations

    cfg_attr_hits: list[tuple[int, str]] = []
    for start, raw_attr in iter_attributes(text):
        stripped = strip_literals_and_comments(raw_attr)
        line_no = line_number_at(text, start)
        if ALLOW_DEAD_OR_UNUSED_RE.match(stripped):
            violations.append(Violation(display_path, line_no, ALLOW_DEAD_OR_UNUSED_RULE, collapse_snippet(raw_attr)))
        elif CFG_ATTR_ALLOW_RE.match(stripped):
            cfg_attr_hits.append((line_no, collapse_snippet(raw_attr)))

    allowed = (cfg_attr_baseline or {}).get(display_path, 0)
    if len(cfg_attr_hits) > allowed:
        for number, snippet in cfg_attr_hits[allowed:]:
            violations.append(
                Violation(
                    display_path,
                    number,
                    CFG_ATTR_ALLOW_RULE,
                    f"{snippet} (count {len(cfg_attr_hits)} exceeds baseline {allowed})",
                )
            )
    return sorted(violations, key=lambda item: (item.line, item.rule))


def discover_targets(root: Path, paths: list[str]) -> list[Path]:
    """The .rs files under `paths` (relative to `root`), or under crates/*/src: the non-test files and the kernel's test files."""
    if paths:
        bases = [root / raw for raw in paths]
        missing = [str(base) for base in bases if not base.exists()]
        if missing:
            raise FileNotFoundError(", ".join(missing))
    else:
        bases = sorted((root / "crates").glob("*/src"))
    files = {file for base in bases for file in ([base] if base.is_file() else base.rglob("*.rs"))}
    return sorted(
        file
        for file in files
        if file.suffix == ".rs"
        and (not is_test_file(file.relative_to(root)) or is_kernel_file(file.relative_to(root).as_posix()))
    )


def format_violation(violation: Violation) -> str:
    hint = RULE_HINTS.get(violation.rule, "")
    suffix = f"\n  hint: {hint}" if hint else ""
    return f"{violation.path}:{violation.line}: [{violation.rule}] {violation.snippet}{suffix}"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Check crates/*/src for hygiene violations.")
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[1], help="repository root")
    parser.add_argument("--baseline", type=Path, default=None, help="JSON baseline file for cfg_attr allow counts")
    parser.add_argument("paths", nargs="*", help="files or directories under the root to check instead of crates/*/src")
    args = parser.parse_args(argv)
    root = args.root.resolve()
    baseline_path = args.baseline.resolve() if args.baseline is not None else (root / DEFAULT_BASELINE_REL)
    try:
        targets = discover_targets(root, args.paths)
        baseline = load_cfg_attr_baseline(baseline_path)
    except (FileNotFoundError, json.JSONDecodeError, KeyError, TypeError, ValueError) as error:
        sys.stderr.write(f"error: {error}\n")
        return 2

    violations = [
        violation
        for target in targets
        for violation in check_source(target.relative_to(root).as_posix(), target.read_text(encoding="utf-8"), baseline)
    ]
    for violation in violations:
        sys.stderr.write(f"{format_violation(violation)}\n")
    sys.stdout.write(f"src hygiene: checked {len(targets)} file(s), {len(violations)} violation(s)\n")
    return 1 if violations else 0


if __name__ == "__main__":
    sys.exit(main())
