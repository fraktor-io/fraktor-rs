#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Quint (.qnt) の run・不変条件・step の action を抽出するパーサ（#1826・#2093）。"""

from __future__ import annotations

import re
from dataclasses import dataclass, field


@dataclass
class QuintSymbols:
    runs: set[str] = field(default_factory=set)
    invariants: set[str] = field(default_factory=set)
    actions: set[str] = field(default_factory=set)
    definitions: set[str] = field(default_factory=set)
    missing_roots: list[str] = field(default_factory=list)


_RUN = re.compile(r"^\s*run\s+(\w+)\s*=", re.M)
_DEFINITION = re.compile(r"^\s*(?:pure\s+)?(?:val|def|action|run|temporal)\s+(\w+)", re.M)
_ACTION_DEFINITION = re.compile(r"^\s*action\s+(\w+)", re.M)
_COMMENT_OR_STRING = re.compile(r'"(?:\\.|[^"\\])*"|//[^\n]*|/\*.*?\*/', re.S)
_DECL_BOUNDARY = re.compile(r"^\s*(?:pure\s+)?(?:val|def|action|run|temporal|type|var|module|import)\b", re.M)
_IDENT = re.compile(r"^[A-Za-z_]\w*$")
_BINDING_PREFIX = re.compile(r"^\s*(?:nondet|val)\s+\w+\s*=\s*")
_CONT_OPERATOR = re.compile(r"^(?:[.+*/-]|\b(?:and|or|implies)\b)")


def _block_after(text: str, header: re.Pattern) -> str | None:
    """`header` の直後の `{ ... }` の中身（入れ子の括弧を数える）。"""
    found = header.search(text)
    if not found:
        return None
    start = text.index("{", found.end() - 1)
    depth = 0
    for index in range(start, len(text)):
        depth += {"{": 1, "}": -1}.get(text[index], 0)
        if depth == 0:
            return text[start + 1 : index]
    return None


def _strip_comments(text: str) -> str:
    """`//` と `/* */` のコメントを外し、文字列を空の文字列にする。行の数は変えない。"""

    def blank(match: re.Match) -> str:
        found = match.group(0)
        if found.startswith('"'):
            return '""'
        return "\n" * found.count("\n")

    return _COMMENT_OR_STRING.sub(blank, text)


def _split_top_level(body: str, sep: str) -> list[str]:
    """括弧の外にある区切り文字（または単語 `and`）で式を分ける。"""
    terms, depth, start = [], 0, 0
    i, length = 0, len(body)
    word_sep = sep.isalpha()
    while i < length:
        char = body[i]
        depth += {"(": 1, "[": 1, "{": 1, ")": -1, "]": -1, "}": -1}.get(char, 0)
        if depth == 0 and body.startswith(sep, i):
            before_ok = (not word_sep) or i == 0 or not (body[i - 1].isalnum() or body[i - 1] == "_")
            after_pos = i + len(sep)
            after_ok = (
                (not word_sep) or after_pos >= length or not (body[after_pos].isalnum() or body[after_pos] == "_")
            )
            if before_ok and after_ok:
                terms.append(body[start:i])
                i = after_pos
                start = i
                continue
        i += 1
    terms.append(body[start:])
    return terms


def _val_rhs(text: str, name: str) -> str | None:
    """`val <name> = ...` の右辺（次のトップレベル宣言または閉じた波括弧まで）。"""
    declaration = rf"val\s+{re.escape(name)}(?:\s*:\s*bool)?\s*="
    match = re.search(rf"\b{declaration}(?=\s*(?:and|all)\s*\{{)", text)
    if not match:
        match = re.search(rf"^\s*{declaration}", text, re.M)
    if not match:
        return None
    rest = text[match.end() :]
    depth = 0
    for idx, ch in enumerate(rest):
        if ch in "([{":
            depth += 1
        elif ch in ")]}":
            depth -= 1
            if depth < 0:
                return rest[:idx]
        elif ch == "\n" and depth == 0:
            nxt = _DECL_BOUNDARY.match(rest, idx + 1)
            if nxt:
                return rest[:idx]
    return rest


def _raw_conjunction_terms(rhs: str) -> list[str]:
    """`and`/`all` ブロックまたは中置の `and` から頂点の項を並べる。"""
    block = _block_after(rhs, re.compile(r"^\s*(?:and|all)\s*\{"))
    if block is None:
        raw_terms = _split_top_level(rhs, "and")
    else:
        raw_terms = _split_top_level(block, ",")
        _, _, suffix = rhs.partition("{" + block + "}")
        if re.match(r"^\s*and\b", suffix):
            raw_terms.extend(_split_top_level(suffix, "and"))
    return [term.strip() for term in raw_terms if term.strip()]


def _extract_invariants(text: str, root: str, seen: set[str] | None = None) -> set[str] | None:
    """`and`・`all` のブロックまたは中置の `and` から不変条件の名を拾う。"""
    seen = set() if seen is None else seen
    if root in seen:
        return None
    seen.add(root)
    rhs = _val_rhs(text, root)
    if rhs is None:
        return None
    result: set[str] = set()
    has_inline = False
    for term in _raw_conjunction_terms(rhs):
        if _IDENT.fullmatch(term):
            sub_rhs = _val_rhs(text, term)
            sub_terms = _raw_conjunction_terms(sub_rhs) if sub_rhs else []
            if len(sub_terms) > 1 and all(_IDENT.fullmatch(s) for s in sub_terms):
                expanded = _extract_invariants(text, term, seen)
                result |= expanded if expanded else {term}
            else:
                result.add(term)
        else:
            has_inline = True
    if not result and has_inline:
        result.add(root)
    return result


def _strip_bindings(term: str) -> str:
    """項の先頭にある `nondet x = ...` や `val x = ...` の束縛を（同じ行にあっても）取り除く。"""
    s = term.strip()
    while s.startswith("{") and s.endswith("}"):
        inner = s[1:-1].strip()
        if not inner:
            break
        depth = 0
        wrapped = True
        for idx, ch in enumerate(s):
            depth += {"{": 1, "}": -1}.get(ch, 0)
            if depth == 0 and idx < len(s) - 1:
                wrapped = False
                break
        if not wrapped:
            break
        s = inner
    while m := _BINDING_PREFIX.match(s):
        pos, depth = m.end(), 0
        while pos < len(s):
            ch = s[pos]
            if ch in "([{":
                depth += 1
            elif ch in ")]}":
                depth -= 1
                if depth == 0:
                    pos += 1
                    rest = s[pos:].lstrip()
                    if rest and not _CONT_OPERATOR.match(rest):
                        s = rest
                        break
                    continue
            elif ch == "\n" and depth == 0:
                s = s[pos + 1 :].lstrip()
                break
            pos += 1
        else:
            break
    return s


def _action_heads(body: str, action_names: set[str]) -> set[str]:
    """分岐から action の名前を拾う。`all { ... }` ではガードを除く。"""
    heads: set[str] = set()
    for term in _split_top_level(body, ","):
        s = _strip_bindings(term)
        if header := re.match(r"^if\s*\([^)]*\)\s*", s):
            then_part = s[header.end() :]
            for branch in _split_top_level(then_part, "else"):
                heads.update(_action_heads(branch, action_names))
        elif (inner := _block_after(s, re.compile(r"^any\s*\{"))) is not None:
            heads.update(_action_heads(inner, action_names))
        elif (inner := _block_after(s, re.compile(r"^all\s*\{"))) is not None:
            heads.update(_action_heads(inner, action_names) & action_names)
        elif head := re.match(r"(\w+)", s):
            heads.add(head.group(1))
    return heads


def _extract_step_actions(
    text: str, step_action: str, action_names: set[str], seen: set[str] | None = None
) -> set[str] | None:
    """直下の `any`、`{ ... }` や `all { ... }` 内の `any`、委譲先から action を拾う。"""
    seen = set() if seen is None else seen
    if step_action in seen:
        return None
    seen.add(step_action)
    direct = _block_after(
        text, re.compile(rf"\baction\s+{re.escape(step_action)}(?:\([^)]*\))?(?:\s*:\s*bool)?\s*=\s*any\s*\{{")
    )
    if direct is not None:
        return _action_heads(direct, action_names)
    block = _block_after(
        text, re.compile(rf"\baction\s+{re.escape(step_action)}(?:\([^)]*\))?(?:\s*:\s*bool)?\s*=\s*(?:all\s*)?\{{")
    )
    if block is not None:
        inner_any = _block_after(block, re.compile(r"\bany\s*\{"))
        if inner_any is not None:
            return _action_heads(inner_any, action_names)
    delegated = re.search(rf"\baction\s+{re.escape(step_action)}(?:\s*:\s*bool)?\s*=\s*(\w+)\s*\(", text)
    if delegated:
        target = delegated.group(1)
        nested = _extract_step_actions(text, target, action_names, seen)
        if nested is None and target in action_names:
            return {target}
        return nested
    return None


def quint_symbols(text: str, invariant_root: str, step_action: str) -> QuintSymbols:
    """.qnt から run・`invariant_root` の不変条件・`step_action` の any の枝の action を拾う。"""
    text = _strip_comments(text)
    symbols = QuintSymbols(runs=set(_RUN.findall(text)), definitions=set(_DEFINITION.findall(text)))
    invariants = _extract_invariants(text, invariant_root)
    if invariants is not None:
        symbols.invariants = invariants
    else:
        symbols.missing_roots.append(f"val {invariant_root} = and {{ … }}")
    actions = _extract_step_actions(text, step_action, set(_ACTION_DEFINITION.findall(text)))
    if actions is not None:
        symbols.actions = actions
    else:
        symbols.missing_roots.append(f"action {step_action} = any {{ … }}")
    return symbols
