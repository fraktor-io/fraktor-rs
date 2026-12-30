#!/usr/bin/env python3
"""Rust source scanning for the ledger case checks (issue #225).

Finds #[test] functions with their preceding comment block, remembers the
section heading (``// --- "Heading" ---``) across blank lines, and follows
mod declarations from ``lib.rs`` to build the module map of a crate.
"""

import re
from pathlib import Path

from ledger_case_names import section_heading

_CHAR = re.compile(r"'(?:\\.|[^\\'])'")
_RAW_STRING = re.compile(r'r(#*)"')
# Where the code of a line can end in a comment or start a literal.
_LEX_START = re.compile(r"""//|/\*|["']""")
_MOD = re.compile(r"(?:pub(?:\([^)]*\))?\s+)?mod\s+(\w+)\s*(;|\{)")
_FN = re.compile(r"(?:pub(?:\([^)]*\))?\s+)?(?:async\s+)?fn\s+(\w+)\s*\(")
_PATH_ATTRIBUTE = re.compile(r'#\s*\[\s*path\s*=\s*"([^"]*)"\s*\]')
_NON_TEST_CFG = re.compile(r"cfg\b.*not\s*\(\s*test\s*\)")
_IGNORE = re.compile(r"ignore\s*(?:=|$)")
_CFG_ATTR = re.compile(r"cfg_attr\s*\((.*)\)\s*$", re.S)


def _top_level_arguments(text):
    """Split an attribute argument list at the commas outside any brackets."""
    parts, depth, current = [], 0, []
    for char in text:
        if char in "([{":
            depth += 1
        elif char in ")]}":
            depth -= 1
        if char == "," and depth == 0:
            parts.append("".join(current).strip())
            current = []
        else:
            current.append(char)
    parts.append("".join(current).strip())
    return parts


def _is_ignore_attribute(inner):
    """`ignore`, `ignore = "..."`, or one of the attributes `cfg_attr(<predicate>, ...)` applies.

    Attributes are read from blanked text, so a reason string never matches, and
    the cfg predicate and the arguments of other attributes are not read.
    """
    inner = inner.strip()
    if _IGNORE.match(inner):
        return True
    match = _CFG_ATTR.match(inner)
    if not match:
        return False
    return any(_is_ignore_attribute(part) for part in _top_level_arguments(match.group(1))[1:])


def _attribute_end(text):
    """The index just past the `]` that closes the attribute `text` starts with, or None.

    Brackets nest, so `[example]` inside `cfg_attr(...)` does not end it. The
    text is blanked, so brackets inside strings are not seen.
    """
    match = re.match(r"#\s*!?\s*\[", text)
    if not match:
        return None
    depth = 0
    for index in range(match.end() - 1, len(text)):
        if text[index] in "([{":
            depth += 1
        elif text[index] in ")]}":
            depth -= 1
            if depth == 0:
                return index + 1
    return None


def _opens_attribute(text):
    """The text starts with an attribute whose closing `]` has not come yet."""
    return re.match(r"#\s*!?\s*\[", text) is not None and _attribute_end(text) is None


def _blank_rust_strings(text):
    """Replace string and char literal contents with spaces, keeping the length."""
    if '"' not in text and "'" not in text:
        return text
    out = []
    i = 0
    while i < len(text):
        ch = text[i]
        if ch == "'":
            match = _CHAR.match(text, i)
            if match:
                out.append(" " * (match.end() - i))
                i = match.end()
                continue
        if ch == "r" and i + 1 < len(text) and text[i + 1] in '#"':
            match = _RAW_STRING.match(text, i)
            if match:
                terminator = '"' + match.group(1)
                end = text.find(terminator, match.end())
                stop = len(text) if end < 0 else end + len(terminator)
                out.append(" " * (stop - i))
                i = stop
                continue
        if ch == '"':
            j = i + 1
            while j < len(text):
                if text[j] == "\\":
                    j += 2
                    continue
                if text[j] == '"':
                    j += 1
                    break
                j += 1
            out.append(" " * (j - i))
            i = j
            continue
        out.append(ch)
        i += 1
    return "".join(out)


def _strip_rust_line(line, block_depth=0):
    """Split a Rust line into (code, blanked code, comment text, block depth).

    Strings and char literals are kept in ``code`` so an attribute value can
    be read from it; ``blanked`` replaces their contents with spaces for the
    structural tests. Block comments nest and may span lines.
    """
    if not block_depth:
        start = _LEX_START.search(line)
        if start is None:
            return line, line, None, 0
        if start[0] == "//":
            code_text = line[: start.start()]
            return code_text, code_text, line[start.end() :], 0
    code = []
    i = 0
    comment = None
    while i < len(line):
        if block_depth:
            if line.startswith("/*", i):
                block_depth += 1
                i += 2
                continue
            if line.startswith("*/", i):
                block_depth -= 1
                i += 2
                continue
            i += 1
            continue
        ch = line[i]
        if line.startswith("//", i):
            comment = line[i + 2 :]
            break
        if line.startswith("/*", i):
            block_depth = 1
            i += 2
            continue
        if ch == "'":
            match = _CHAR.match(line, i)
            if match:
                code.append(line[i : match.end()])
                i = match.end()
                continue
        if ch == "r" and i + 1 < len(line) and line[i + 1] in '#"':
            match = _RAW_STRING.match(line, i)
            if match:
                terminator = '"' + match.group(1)
                end = line.find(terminator, match.end())
                stop = len(line) if end < 0 else end + len(terminator)
                code.append(line[i:stop])
                i = stop
                continue
        if ch == '"':
            j = i + 1
            while j < len(line):
                if line[j] == "\\":
                    j += 2
                    continue
                if line[j] == '"':
                    j += 1
                    break
                j += 1
            code.append(line[i:j])
            i = j
            continue
        code.append(ch)
        i += 1
    code_text = "".join(code)
    return code_text, _blank_rust_strings(code_text), comment, block_depth


class RustTest:
    def __init__(self, name, comments, section_heading=None, ignored=False):
        self.name = name
        self.comments = comments
        self.section_heading = section_heading
        self.ignored = ignored


def _attribute_parts(rest):
    """Strip leading attributes from blanked text; return (parts, rest)."""
    parts = []
    while rest.startswith("#"):
        end = _attribute_end(rest)
        if end is None:
            break
        opening = re.match(r"#\s*!?\s*\[", rest).end()
        parts.append(rest[opening : end - 1].strip())
        rest = rest[end:].lstrip()
    return parts, rest


def parse_rust_tests(path):
    """Return the #[test] functions of a Rust file, module-qualified in-file.

    Comments and string literals never count as attributes. Indented
    functions count. Each function keeps the contiguous comment block that
    directly precedes it (attributes may sit between comment and function).
    A section heading is remembered across blank lines and functions so a
    bare quoted comment is attributed to it.
    """
    try:
        lines = Path(path).read_text(encoding="utf-8").splitlines()
    except (OSError, UnicodeDecodeError):
        return None
    tests = []
    depth = 0
    mods = []  # (name, parent_depth, active)
    pending_comments = []
    pending_test = False
    pending_skip = False
    pending_ignore = False
    section = None
    block_depth = 0
    # The code (strings kept, comments dropped) of an attribute that spans
    # lines. Strings are blanked over the joined text, so a string that spans
    # lines ends where it really ends.
    open_attribute = None
    for raw in lines:
        code, blanked, comment, block_depth = _strip_rust_line(raw, block_depth)
        stripped = blanked.strip()
        if open_attribute is not None:
            open_attribute.append(code)
            joined = _blank_rust_strings(" ".join(open_attribute)).strip()
            if _opens_attribute(joined):
                continue
            stripped, open_attribute = joined, None
        elif _opens_attribute(stripped):
            open_attribute = [code]
            continue
        if not stripped:
            if comment is not None and not raw.strip().startswith("//!"):
                heading = section_heading(comment)
                if heading is not None:
                    section = heading
                else:
                    pending_comments.append(comment)
            elif comment is None:
                pending_comments = []
            continue
        rest = stripped
        while rest.startswith("}"):
            depth -= 1
            while mods and depth <= mods[-1][1]:
                mods.pop()
            rest = rest[1:].lstrip()
        parts, rest = _attribute_parts(rest)
        for inner in parts:
            if re.match(r"test\b", inner):
                pending_test = True
            elif _NON_TEST_CFG.search(inner):
                pending_skip = True
            if _is_ignore_attribute(inner):
                pending_ignore = True
        if not rest:
            continue
        mod_match = _MOD.match(rest)
        fn_match = _FN.search(rest)
        active = not pending_skip and all(entry[2] for entry in mods)
        if fn_match and pending_test and active:
            qualified = "::".join([entry[0] for entry in mods] + [fn_match.group(1)])
            tests.append(RustTest(qualified, list(pending_comments), section, pending_ignore))
        if fn_match or mod_match or not parts:
            pending_comments = []
            pending_test = False
            pending_skip = False
            pending_ignore = False
        if mod_match:
            mods.append((mod_match.group(1), depth, active and not pending_skip))
        depth += rest.count("{") - rest.count("}")
        while mods and depth <= mods[-1][1]:
            mods.pop()
    return tests


def _scan_rust_modules(result, path, prefix, loaded_by_path=False):
    """Record path under prefix and follow its mod declarations.

    A file that `#[path = "..."]` loads looks for its own child modules
    beside itself, as `lib.rs` and `mod.rs` do.
    """
    path = Path(path)
    key = str(path.resolve()) if path.exists() else str(path)
    paths = result.setdefault(key, [])
    if prefix in paths:
        return
    paths.append(prefix)
    try:
        lines = path.read_text(encoding="utf-8").splitlines()
    except (OSError, UnicodeDecodeError):
        return
    depth = 0
    inline = []  # (name, parent_depth, active)
    pending_path = None
    block_depth = 0
    for raw in lines:
        code, blanked, _comment, block_depth = _strip_rust_line(raw, block_depth)
        stripped = blanked.strip()
        if not stripped:
            continue
        rest = stripped
        while rest.startswith("}"):
            depth -= 1
            while inline and depth <= inline[-1][1]:
                inline.pop()
            rest = rest[1:].lstrip()
        parts, rest = _attribute_parts(rest)
        path_match = _PATH_ATTRIBUTE.search(code)
        if path_match:
            pending_path = path_match.group(1)
        skip = any(_NON_TEST_CFG.search(inner) for inner in parts)
        mod_match = _MOD.match(rest)
        if mod_match:
            name, terminator = mod_match.group(1), mod_match.group(2)
            base_prefix = prefix + [entry[0] for entry in inline]
            if terminator == "{":
                inline.append((name, depth, not skip and all(entry[2] for entry in inline)))
                depth += rest.count("{") - rest.count("}")
                while inline and depth <= inline[-1][1]:
                    inline.pop()
                pending_path = None
                continue
            reached = not skip and all(entry[2] for entry in inline)
            if pending_path is not None:
                candidates = [path.parent / pending_path]
            else:
                if loaded_by_path or path.name in ("lib.rs", "mod.rs"):
                    base = path.parent
                else:
                    base = path.parent / path.stem
                base = base.joinpath(*[entry[0] for entry in inline])
                candidates = [base / f"{name}.rs", base / name / "mod.rs"]
            if reached:
                for candidate in candidates:
                    if candidate.is_file():
                        _scan_rust_modules(result, candidate, base_prefix + [name], pending_path is not None)
                        break
            pending_path = None
            continue
        if not parts:
            pending_path = None
        depth += rest.count("{") - rest.count("}")
        while inline and depth <= inline[-1][1]:
            inline.pop()


def build_module_map(crate_src):
    """Map each reachable Rust file under crate_src to its module path.

    Follows mod declarations (external, inline, and #[path = "..."] forms)
    from ``lib.rs``. A file reached by several distinct module paths maps to
    all of them so callers can reject the ambiguity. ``#[cfg(not(test))]``
    scopes are not followed, and a commented-out path attribute is ignored.
    """
    crate_src = Path(crate_src)
    result = {}
    start = crate_src / "lib.rs"
    if start.is_file():
        _scan_rust_modules(result, start, [])
    return result
