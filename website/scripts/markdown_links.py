# SPDX-License-Identifier: Apache-2.0
"""GitHub-native Markdown link rewriting for dual-locale Zensical staging."""

from __future__ import annotations

import re
from pathlib import Path

REF_LINK_DEF_RE = re.compile(
    r'^([ \t]{0,3}\[[^\]]+\]:[ \t]*)(?:<([^\n>#]+?)(#[^\n>]+)?>|([^\s>#]+?)(#[^\s>]+)?)((?:[ \t]+(?:"[^"]*"|\'[^\']*\'|\([^)]*\)))?[ \t]*)$',
    re.MULTILINE,
)
FENCE_RE = re.compile(r"^[ \t]{0,3}(`{3,}|~{3,})")
HEADING_RE = re.compile(r"^[ \t]{0,3}#{1,6}(?:[ \t]|$)")
LIST_ITEM_RE = re.compile(r"^[ \t]{0,3}(?:[-*+]|\d{1,9}[.)])(?:[ \t]+|$)")
LINK_WHITESPACE = " \t\n\r"
INDENTED_CODE_WIDTH = 4


def normalize_rel_path(rel_dir: Path, target: str) -> str:
    """Resolve relative Markdown link segments against `rel_dir`."""
    resolved = (rel_dir / target).as_posix()
    parts: list[str] = []
    for part in resolved.split("/"):
        if part in ("", "."):
            continue
        if part == "..":
            if parts:
                parts.pop()
        else:
            parts.append(part)
    return "/".join(parts)


def _cross_locale_url(stem: str, locale_prefix: str) -> str:
    parts = [part for part in stem.split("/") if part]
    if parts and parts[-1] in ("index", "README"):
        parts.pop()
    if not parts:
        return f"{locale_prefix}/"
    return f"{locale_prefix}/{'/'.join(parts)}/"


def _replace_filename(target: str, new_name: str) -> str:
    slash = target.rfind("/")
    return f"{target[: slash + 1]}{new_name}" if slash >= 0 else new_name


def _rewrite_link_target(target: str, rel_dir: Path, lang: str) -> str | None:
    """Return the rewritten link target for `lang`, or `None` if unchanged."""
    if target.startswith(("http://", "https://", "//", "/", "mailto:")):
        return None
    if not target.endswith(".md"):
        return None

    norm = normalize_rel_path(rel_dir, target)
    if lang == "en":
        if norm.endswith(".ja.md"):
            return _cross_locale_url(norm[:-6], "/ja")
        if norm == "README.md" or norm.endswith("/README.md"):
            return _replace_filename(target, "index.md")
        return None

    if norm.endswith(".ja.md"):
        if norm == "README.ja.md" or norm.endswith("/README.ja.md"):
            return _replace_filename(target, "index.md")
        return f"{target[:-6]}.md"

    return _cross_locale_url(norm[:-3], "")


def _find_matching_bracket(text: str, open_idx: int) -> int | None:
    depth = 0
    idx = open_idx
    length = len(text)
    while idx < length:
        ch = text[idx]
        if ch == "\\" and idx + 1 < length:
            idx += 2
            continue
        if ch == "[":
            depth += 1
        elif ch == "]":
            depth -= 1
            if depth == 0:
                return idx
        idx += 1
    return None


def _skip_optional_title(text: str, pos: int) -> int | None:
    length = len(text)
    while pos < length and text[pos] in LINK_WHITESPACE:
        pos += 1
    if pos >= length:
        return None
    if text[pos] == ")":
        return pos
    opener = text[pos]
    if opener not in ('"', "'", "("):
        return None
    closer = ")" if opener == "(" else opener
    idx = pos + 1
    while idx < length:
        ch = text[idx]
        if ch == "\\" and idx + 1 < length:
            idx += 2
            continue
        if ch == closer:
            idx += 1
            while idx < length and text[idx] in LINK_WHITESPACE:
                idx += 1
            return idx if idx < length and text[idx] == ")" else None
        idx += 1
    return None


def _parse_inline_destination(segment: str, open_paren: int) -> tuple[str, str, str, str, int] | None:
    length = len(segment)
    idx = open_paren + 1
    while idx < length and segment[idx] in LINK_WHITESPACE:
        idx += 1
    if idx >= length:
        return None

    if segment[idx] == "<":
        prefix = segment[open_paren : idx + 1]
        dest_start = idx + 1
        idx = dest_start
        while idx < length:
            ch = segment[idx]
            if ch in ("\n", "\r"):
                return None
            if ch == "\\" and idx + 1 < length:
                idx += 2
                continue
            if ch == ">":
                raw_dest = segment[dest_start:idx]
                close_paren = _skip_optional_title(segment, idx + 1)
                if close_paren is None:
                    return None
                target, sep, frag = raw_dest.partition("#")
                anchor = f"{sep}{frag}" if sep else ""
                suffix = segment[idx : close_paren + 1]
                return prefix, target, anchor, suffix, close_paren + 1
            idx += 1
        return None

    prefix = segment[open_paren:idx]
    dest_start = idx
    paren_depth = 0
    while idx < length:
        ch = segment[idx]
        if ch in (" ", "\t", "\n", "\r"):
            break
        if ch == "\\" and idx + 1 < length:
            idx += 2
            continue
        if ch == "(":
            paren_depth += 1
        elif ch == ")":
            if paren_depth == 0:
                break
            paren_depth -= 1
        idx += 1

    if idx == dest_start or paren_depth != 0:
        return None
    close_paren = _skip_optional_title(segment, idx)
    if close_paren is None:
        return None
    raw_dest = segment[dest_start:idx]
    target, sep, frag = raw_dest.partition("#")
    anchor = f"{sep}{frag}" if sep else ""
    suffix = segment[idx : close_paren + 1]
    return prefix, target, anchor, suffix, close_paren + 1


def _rewrite_inline_links(segment: str, rel_dir: Path, lang: str) -> str:
    out: list[str] = []
    pos = 0
    length = len(segment)
    while pos < length:
        if segment[pos] == "\\" and pos + 1 < length:
            out.append(segment[pos : pos + 2])
            pos += 2
            continue
        if segment[pos] == "[":
            close_idx = _find_matching_bracket(segment, pos)
            if close_idx is not None and close_idx + 1 < length and segment[close_idx + 1] == "(":
                parsed = _parse_inline_destination(segment, close_idx + 1)
                if parsed is not None:
                    prefix, target, anchor, suffix, end_idx = parsed
                    rewritten = _rewrite_link_target(target, rel_dir, lang)
                    label = segment[pos : close_idx + 1]
                    if rewritten is None:
                        out.append(segment[pos:end_idx])
                    else:
                        out.append(f"{label}{prefix}{rewritten}{anchor}{suffix}")
                    pos = end_idx
                    continue
        out.append(segment[pos])
        pos += 1
    return "".join(out)


def _rewrite_prose_segment(segment: str, rel_dir: Path, lang: str) -> str:
    def replace_ref(match: re.Match[str]) -> str:
        prefix, angle_target, angle_anchor, bare_target, bare_anchor, suffix = match.groups()
        if angle_target is not None:
            rewritten = _rewrite_link_target(angle_target, rel_dir, lang)
            if rewritten is None:
                return match.group(0)
            return f"{prefix}<{rewritten}{angle_anchor or ''}>{suffix}"
        rewritten = _rewrite_link_target(bare_target, rel_dir, lang)
        if rewritten is None:
            return match.group(0)
        return f"{prefix}{rewritten}{bare_anchor or ''}{suffix}"

    updated = _rewrite_inline_links(segment, rel_dir, lang)
    return REF_LINK_DEF_RE.sub(replace_ref, updated)


def _mask_inline_code(block: str) -> tuple[str, list[str]]:
    out: list[str] = []
    spans: list[str] = []
    pos = 0
    span_end = 0
    length = len(block)

    while pos < length:
        if block[pos] != "`":
            out.append(block[pos])
            pos += 1
            continue

        backslashes = 0
        while pos - backslashes - 1 >= span_end and block[pos - backslashes - 1] == "\\":
            backslashes += 1
        if backslashes % 2 == 1:
            out.append("`")
            pos += 1
            continue

        run_end = pos
        while run_end < length and block[run_end] == "`":
            run_end += 1
        run_len = run_end - pos

        scan = run_end
        close_start: int | None = None
        while scan < length:
            if block[scan] != "`":
                scan += 1
                continue
            cand_end = scan
            while cand_end < length and block[cand_end] == "`":
                cand_end += 1
            if cand_end - scan == run_len:
                close_start = scan
                break
            scan = cand_end

        if close_start is None:
            out.append(block[pos:run_end])
            pos = run_end
        else:
            token = f"\x00CODE{len(spans)}\x00"
            spans.append(block[pos : close_start + run_len])
            out.append(token)
            pos = close_start + run_len
            span_end = pos

    return "".join(out), spans


def _rewrite_prose_block(block: str, rel_dir: Path, lang: str) -> str:
    masked, spans = _mask_inline_code(block)
    rewritten = _rewrite_prose_segment(masked, rel_dir, lang)
    for idx, original in enumerate(spans):
        rewritten = rewritten.replace(f"\x00CODE{idx}\x00", original)
    return rewritten


def _column_width(text: str) -> int:
    width = 0
    for ch in text:
        width += INDENTED_CODE_WIDTH - width % INDENTED_CODE_WIDTH if ch == "\t" else 1
    return width


def _indent_width(line: str) -> int:
    return _column_width(line[: len(line) - len(line.lstrip(" \t"))])


def _list_code_indent(line: str) -> int | None:
    """Return the indent at which indented code starts inside the list item opened by `line`."""
    match = LIST_ITEM_RE.match(line)
    if match is None:
        return None
    content_indent = _column_width(line[: match.end()])
    return max(content_indent, INDENTED_CODE_WIDTH) + INDENTED_CODE_WIDTH


def rewrite_markdown_links(text: str, rel_dir: Path, lang: str) -> str:
    """Rewrite GitHub-native relative `.md` and `.ja.md` links outside code blocks and inline code."""
    if lang not in ("en", "ja"):
        raise ValueError(f"Unsupported locale: {lang}")

    out_chunks: list[str] = []
    prose_lines: list[str] = []
    fence_char: str | None = None
    fence_len = 0
    in_indented_code = False
    prev_was_blank = True
    list_code_indent: int | None = None

    def flush_prose() -> None:
        if prose_lines:
            out_chunks.append(_rewrite_prose_block("".join(prose_lines), rel_dir, lang))
            prose_lines.clear()

    for line in text.splitlines(keepends=True):
        if fence_char is not None:
            out_chunks.append(line)
            fence_match = FENCE_RE.match(line)
            if (
                fence_match is not None
                and fence_match.group(1)[0] == fence_char
                and len(fence_match.group(1)) >= fence_len
                and line[fence_match.end() :].strip() == ""
            ):
                fence_char = None
                fence_len = 0
            prev_was_blank = False
            continue

        if line.strip() == "":
            flush_prose()
            out_chunks.append(line)
            prev_was_blank = True
            continue

        indent = _indent_width(line)
        code_indent = list_code_indent if list_code_indent is not None else INDENTED_CODE_WIDTH
        if indent >= code_indent and (prev_was_blank or in_indented_code):
            flush_prose()
            in_indented_code = True
            out_chunks.append(line)
            prev_was_blank = False
            continue

        in_indented_code = False
        item_code_indent = _list_code_indent(line)
        if item_code_indent is not None:
            list_code_indent = item_code_indent
        elif prev_was_blank and indent == 0:
            list_code_indent = None
        fence_match = FENCE_RE.match(line)
        if fence_match is not None:
            flush_prose()
            marker = fence_match.group(1)
            fence_char = marker[0]
            fence_len = len(marker)
            out_chunks.append(line)
            prev_was_blank = False
            continue

        if HEADING_RE.match(line) is not None:
            flush_prose()
            prose_lines.append(line)
            flush_prose()
            prev_was_blank = False
            continue

        prose_lines.append(line)
        prev_was_blank = False

    flush_prose()
    return "".join(out_chunks)
