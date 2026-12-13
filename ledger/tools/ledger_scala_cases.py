#!/usr/bin/env python3
"""Scala original case parsing for the ledger checks (issue #225, #1846).

Reads the ``"heading" must|should { ... }`` (including variable and
concatenated headings) and ``"case" in [within(...)] { ... }`` grammar the
ledger covers. A file this parser cannot account for in full is unreadable:
read_scala_cases returns no case set and names the first construct it could
not read, so the caller reports the file instead of comparing a partial or
empty case set (#1846: a file whose every case is ``s"..." in new Setup {``
used to pass as zero cases).
"""

import argparse
import re
from pathlib import Path
from typing import NamedTuple

_SCALA_CASE = re.compile(
    r'^\s*(?:it\s+should\s+)?"([^"]*)"(?:\s+taggedAs\b[^{]*?)?\s+in(?:\s+within\((?:[^(){}]|\([^(){}]*\))*\))?\s*\{'
)
_SCALA_HEADING_TERM = r'(?:"[^"]*"|[A-Za-z_]\w*(?:\.[A-Za-z_]\w*)*)'
_SCALA_HEADING = re.compile(rf"^\s*({_SCALA_HEADING_TERM}(?:\s*\+\s*{_SCALA_HEADING_TERM})*)\s+(must|should)\s*\{{")
_SCALA_BINDING = re.compile(r"^(?:(?:override|protected|private|final|lazy)\s+)*(?:val|var|def)\s+([A-Za-z_]\w*)\b")
_SCALA_STRING_BINDING = re.compile(
    r"^(?:(?:override|protected|private|final|lazy)\s+)*(?:val|def)\s+"
    r'([A-Za-z_]\w*)(?:\s*:\s*String)?\s*=\s*"([^"]*)"\s*$'
)
_SCALA_RESIDUAL = re.compile(r"\b(?:in|ignore|must|should)\s*\{")
# A string literal followed by a case or heading keyword, after the strings are blanked:
# `"..." in <anything>`, `"..." ignore <anything>`, `"..." must|should|when|can {`,
# dot-syntax (`"...".can {`), and single-line concatenations (`"..." + expr in ...`).
# Any prefix (`s"`, `it should "`) and any body (`in new Setup {`, `in pending`) is a
# declaration this finds.
_SCALA_DECL_TAIL = re.compile(
    r"(?:(?:\.\s*)?taggedAs\b[^{;]*?(?:\s+|\.\s*))?(?:(?:in|ignore)\b|(?:must|should|when|can)\s*\{)"
)
_SCALA_DOT_DECL_TAIL = re.compile(r"\.\s*(?:(?:in|ignore)\b|(?:must|should|when|can)\s*\{)")
_SCALA_CONCAT_TERM = re.compile(
    r"\s*\+\s*(?:[^;{},()+.\s]+|\.(?!\s*taggedAs\b)|\((?:[^;{}()]|\([^;{}()]*\))*\)"
    r"|\s+(?![+;{},)\]]|(?:taggedAs|in|ignore)\b|(?:must|should|when|can)\s*\{))+"
)
_SCALA_DECL_SUBJECT_START = re.compile(r'^(?:(?:it\s+should\s+)?(?:[A-Za-z_][\w$]*)?"|(?:\.\s*)?taggedAs\b)')
_SCALA_CONTINUATION_DECL = re.compile(
    r"^(?:\.\s*)?(?:taggedAs\b|(?:in|ignore)(?=\s|\{|\(|$)|(?:must|should|when|can)\s*\{)"
)
_SCALA_HEADING_KW_END = re.compile(r"\b(?:must|should|when|can)$")
_SCALA_HEADING_KW_LINE = re.compile(
    rf"^\s*{_SCALA_HEADING_TERM}(?:\s*\+\s*{_SCALA_HEADING_TERM})*\s+(?:must|should|when|can)$"
)


def _strip_scala_line(line, in_block):
    out, i, n, in_string = [], 0, len(line), False
    while i < n:
        if in_block:
            end = line.find("*/", i)
            if end < 0:
                return "".join(out), True
            i, in_block = end + 2, False
            continue
        ch = line[i]
        if in_string:
            if ch == "\\" and i + 1 < n:
                out.append(line[i : i + 2])
                i += 2
                continue
            in_string = ch != '"'
            out.append(ch)
            i += 1
        elif ch == '"':
            in_string = True
            out.append(ch)
            i += 1
        elif line.startswith("/*", i):
            in_block, i = True, i + 2
        elif line.startswith("//", i):
            break
        else:
            out.append(ch)
            i += 1
    return "".join(out), in_block


def _blank_scala_strings(text):
    out, in_string, i, n = [], False, 0, len(text)
    while i < n:
        ch = text[i]
        if in_string:
            if ch == "\\":
                i += 2
                continue
            if ch == '"':
                in_string = False
                out.append('"')
        elif ch == '"':
            in_string = True
            out.append('"')
        else:
            out.append(ch)
        i += 1
    return "".join(out)


_CHAR_LITERAL = re.compile(r"'(?:\\.|[^'\\\n])'")
_AFTER_TRIPLE = re.compile(r"(?:taggedAs\b|(?:in|ignore)\b|(?:must|should|when|can)\s*\{)")


def _skip_blank_and_comments(text, i):
    """The index of the first character at or after i that is neither white space nor in a comment."""
    while i < len(text):
        if text[i].isspace():
            i += 1
        elif text.startswith("//", i):
            end = text.find("\n", i)
            i = len(text) if end < 0 else end
        elif text.startswith("/*", i):
            end = text.find("*/", i + 2)
            i = len(text) if end < 0 else end + 2
        else:
            break
    return i


def _open_interpolation(text, start, end):
    """Whether an interpolated expression `${` opened in text[start:end] is still open at end
    (`$$` is a literal `$`).

    Then the `\"\"\"` at end is a string inside the expression, not the close of the outer
    string. Braces inside the expression's own string and character literals are not counted.
    """
    i = start
    while True:
        i = text.find("$", i, end)
        if i < 0:
            return False
        if text.startswith("$$", i):
            i += 2
            continue
        if not text.startswith("${", i):
            i += 1
            continue
        depth, j = 0, i + 1
        while j < end:
            if text[j] == '"':
                j = _plain_string_end(text, j, end)
                continue
            char = _CHAR_LITERAL.match(text, j, end)
            if char:
                j = char.end()
                continue
            depth += {"{": 1, "}": -1}.get(text[j], 0)
            j += 1
            if depth == 0:
                break
        if depth > 0:
            return True
        i = j


def _plain_string_end(text, i, end):
    """The index just past the plain string literal that opens at text[i] (bounded by end)."""
    j = i + 1
    while j < end and text[j] not in '"\n':
        j += 2 if text[j] == "\\" else 1
    return min(j + 1, end)


def _blank_triple_quoted(text):
    """Replace each triple-quoted string by an empty one, keeping its line breaks.

    One pass tells comments, character literals, plain strings and triple-quoted
    strings apart, so a triple quote inside a comment or a plain string is not a
    delimiter. Returns (text, triple_lines, None), or (text, set(), reason) when
    a triple-quoted string is not closed or a case or heading keyword follows it,
    comments between them included (the parser does not read such a name).
    """
    out = []
    triple_lines = set()
    i = 0
    while i < len(text):
        if text.startswith("//", i):
            end = text.find("\n", i)
            end = len(text) if end < 0 else end
        elif text.startswith("/*", i):
            end = text.find("*/", i + 2)
            end = len(text) if end < 0 else end + 2
        elif text.startswith('"""', i):
            line_no = text.count(chr(10), 0, i) + 1
            close = text.find('"""', i + 3)
            if close < 0:
                return text, set(), f"line {line_no}: a triple-quoted string that is not closed"
            while text.startswith('"', close + 3):
                close += 1
            interpolated = i > 0 and (text[i - 1].isalnum() or text[i - 1] in "_$")
            if interpolated and _open_interpolation(text, i + 3, close):
                return text, set(), f"line {line_no}: a triple-quoted string inside an interpolated expression"
            if _AFTER_TRIPLE.match(text, _skip_blank_and_comments(text, close + 3)):
                return text, set(), f"line {line_no}: a case or heading named by a triple-quoted string"
            triple_lines.add(line_no)
            out.append('""' + "\n" * text.count("\n", i, close))
            i = close + 3
            continue
        elif text[i] == '"':
            end = _plain_string_end(text, i, len(text))
        elif char := _CHAR_LITERAL.match(text, i):
            end = char.end()
        else:
            end = i + 1
        out.append(text[i:end])
        i = end
    return "".join(out), triple_lines, None


class ScalaCases(NamedTuple):
    """The cases of a Scala original, or why the file cannot be read.

    cases is a set of (heading, name) when unreadable is None, else None.
    """

    cases: set | None
    unreadable: str | None


def _unreadable(reason):
    return ScalaCases(None, reason)


def _resolve_heading(expr, keyword, bindings):
    """Resolve a ``must`` or ``should`` heading expression using in-scope string literal bindings."""
    terms = re.findall(_SCALA_HEADING_TERM, expr)
    resolved = []
    for term in terms:
        if len(term) >= 2 and term[0] == '"' and term[-1] == '"':
            resolved.append(term[1:-1])
        elif bindings.get(term) is not None:
            resolved.append(bindings[term])
        else:
            return f"{' + '.join(terms)} {keyword}"
    return f"{''.join(resolved)} {keyword}"


def _count_scala_declarations(rest):
    """Count ScalaTest declaration sites in a string-blanked line in O(n) time."""
    count, i = 0, 0
    while (q := rest.find('"', i)) >= 0:
        pos, had_plus = q + 1, False
        while m := _SCALA_CONCAT_TERM.match(rest, pos):
            pos, had_plus = m.end(), True
        tail = rest[pos:]
        ws = len(tail) - len(tail.lstrip())
        if had_plus:
            m = _SCALA_DECL_TAIL.match(rest, pos + ws) if (ws or tail.startswith(".")) else None
            count += int(m is not None)
            i = m.end() if m else max(q + 1, pos)
            continue
        m = (
            _SCALA_DECL_TAIL.match(rest, pos + ws)
            if ws
            else (_SCALA_DOT_DECL_TAIL.match(rest, pos) or _SCALA_DECL_TAIL.match(rest, pos))
            if tail.startswith(".")
            else None
        )
        count += int(m is not None)
        i = m.end() if m else q + 1
    return count


def _extract_binding(work, has_triple):
    """Return ``(name, literal_value_or_none)`` for a Scala binding declaration, else ``None``."""
    if not has_triple:
        string_match = _SCALA_STRING_BINDING.match(work)
        if string_match:
            return string_match.group(1), string_match.group(2)
    binding_match = _SCALA_BINDING.match(work)
    if binding_match:
        return binding_match.group(1), None
    return None


def _pop_closed_scopes(depth, stack, bindings):
    while stack and depth <= stack[-1][1]:
        stack.pop()
    while bindings and bindings[-1][2] > depth:
        bindings.pop()


def read_scala_cases(path, *, require_heading=False):
    """Return the ScalaCases of a Scala original.

    heading is "<text> must" or "<text> should" inside a ``"text" must|should {``
    block (including variable headings such as ``name should {`` and concatenated
    ``"prefix" + ident must|should {`` headings, resolved against in-scope string
    literal bindings when available) and None for heading-less cases. The file is
    unreadable when any declaration uses a grammar this parser does not cover
    (triple-quoted or interpolated strings, a heading other than ``must`` or
    ``should``, a case body other than ``in {`` or ``in within(...) {``, multiline
    concatenated declarations, several declarations on one line, helpers with
    ``in {`` or ``should {``, duplicate cases, ...), when no case is declared at
    all (the cases are inherited or generated), and with ``require_heading`` when
    a case lies outside a heading block.
    """
    if Path(path).suffix != ".scala":
        return _unreadable("not a Scala file")
    try:
        text = Path(path).read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as error:
        return _unreadable(f"the file cannot be read: {error}")
    text, triple_lines, triple_unreadable = _blank_triple_quoted(text)
    if triple_unreadable is not None:
        return _unreadable(triple_unreadable)
    found = []
    depth = 0
    stack = []  # (heading, parent_depth)
    bindings = []  # (name, value_or_none, binding_depth)
    in_block = False
    prev_ended_with_plus = False
    prev_can_continue_decl = False
    prev_ended_with_heading_kw = False
    for number, raw in enumerate(text.splitlines(), start=1):
        line, in_block = _strip_scala_line(raw, in_block)
        stripped = line.strip()
        blanked = _blank_scala_strings(line)
        rest = blanked.strip()
        work = stripped
        while rest.startswith("}"):
            depth -= 1
            _pop_closed_scopes(depth, stack, bindings)
            rest = rest[1:].lstrip()
            work = work[1:].lstrip() if work.startswith("}") else work
        heading_match = _SCALA_HEADING.match(work)
        case_match = _SCALA_CASE.match(work)
        matched = heading_match or case_match
        declarations = _count_scala_declarations(rest)
        is_continuation = bool(_SCALA_CONTINUATION_DECL.match(rest))
        if declarations > (1 if matched else 0):
            return _unreadable(f"line {number}: a declaration this parser does not read: {raw.strip()}")
        if (
            (prev_ended_with_plus and (matched or declarations > 0 or is_continuation))
            or (prev_can_continue_decl and is_continuation)
            or (prev_ended_with_heading_kw and rest.startswith("{"))
        ):
            return _unreadable(f"line {number}: a declaration this parser does not read: {raw.strip()}")
        if not matched and re.match(r"it\s+should\s+\"", work):
            return _unreadable(f"line {number}: a declaration this parser does not read: {raw.strip()}")
        residual = _blank_scala_strings(work[matched.end() :]) if matched else rest
        if _SCALA_RESIDUAL.search(residual) or (matched and _count_scala_declarations(residual) > 0):
            return _unreadable(f"line {number}: a declaration this parser does not read: {raw.strip()}")
        binding = _extract_binding(work, number in triple_lines)
        if binding is not None:
            bindings.append((binding[0], binding[1], depth))
        if heading_match:
            if stack:
                return _unreadable(f"line {number}: a nested heading")
            active_bindings = {name: value for name, value, _ in bindings}
            stack.append((_resolve_heading(heading_match.group(1), heading_match.group(2), active_bindings), depth))
        elif case_match:
            heading = stack[-1][0] if stack else None
            if heading is None and require_heading:
                return _unreadable(f"line {number}: a case outside a heading block")
            found.append((heading, case_match.group(1)))
        depth += rest.count("{") - rest.count("}")
        _pop_closed_scopes(depth, stack, bindings)
        if rest:
            was_continuable = prev_can_continue_decl
            has_subject = bool(_SCALA_DECL_SUBJECT_START.match(rest)) or prev_ended_with_plus
            prev_ended_with_plus = binding is None and not matched and rest.endswith("+") and not rest.endswith("++")
            prev_can_continue_decl = not matched and not rest.endswith(("{", "}", ";")) and has_subject
            prev_ended_with_heading_kw = not matched and (
                ((has_subject or was_continuable) and bool(_SCALA_HEADING_KW_END.search(rest)))
                or bool(_SCALA_HEADING_KW_LINE.match(rest))
            )
    if len(set(found)) != len(found):
        return _unreadable("a case declared twice")
    return _counted(found)


def _counted(found):
    """The cases read from a file. A file that declares none is unreadable: its cases are
    inherited (a TCK verification), generated, or it is not a Spec at all."""
    if not found:
        return _unreadable("no case is declared in the file (inherited or generated cases are not counted)")
    return ScalaCases(set(found), None)


def scan_unreadable_specs(pekko_root, node_ids, *, require_heading=False):
    """Return ``[(node_id, reason), ...]`` for every Scala spec that ``read_scala_cases`` cannot read."""
    root = Path(pekko_root)
    unreadable = []
    for node_id in sorted(node_ids):
        if not str(node_id).endswith(".scala"):
            continue
        path = root / str(node_id)
        if not path.is_file():
            unreadable.append((str(node_id), "missing original source"))
            continue
        result = read_scala_cases(path, require_heading=require_heading)
        if result.unreadable is not None:
            unreadable.append((str(node_id), result.unreadable))
    return unreadable


def _ledger_scala_node_ids(ledger_path):
    import yaml

    data = yaml.safe_load(Path(ledger_path).read_text(encoding="utf-8"))
    nodes = data.get("nodes", []) if isinstance(data, dict) else []
    return [
        str(node["id"])
        for node in nodes
        if isinstance(node, dict) and node.get("kind") == "test" and str(node.get("id", "")).endswith(".scala")
    ]


def main(argv=None) -> int:
    """List Scala specs in the ledger that ``read_scala_cases`` cannot account for."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pekko-root", default="pekko", help="Path to the Pekko v2.0.0 checkout")
    parser.add_argument("--ledger", default="ledger/nodes.yaml", help="Path to ledger/nodes.yaml")
    parser.add_argument("--require-heading", action="store_true", help="Require every case to be inside a heading")
    args = parser.parse_args(argv)
    node_ids = _ledger_scala_node_ids(args.ledger)
    unreadable = scan_unreadable_specs(args.pekko_root, node_ids, require_heading=args.require_heading)
    readable_count = len(node_ids) - len(unreadable)
    print(f"readable={readable_count} unreadable={len(unreadable)} total={len(node_ids)}")
    for node_id, reason in unreadable:
        print(f"{node_id}\t{reason}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
