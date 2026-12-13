#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Rust の本番のファイルから、試験だけの部分を外した本文を作る（issue #1263）。

spec_port_gaps.py が、実装の根拠を探す前に使う。`cfg` の条件を読み、`test` が偽のときに
成り立たない項目（試験モジュール・試験だけの型や関数・フィールド・enum の値）を、付いている
ドキュメントコメントと属性ごと外す。かっこはコメントと文字列を読み飛ばして数える。

Rust の構文解析器ではなく、手がかりによる近似である。迷ったら本文を残す側に倒す（外しすぎると
実装の根拠が消え、一覧の不足が黙って消える。残しすぎても、一覧に候補が 1 つ増えるだけで目に見える）。
"""

from __future__ import annotations

import re

# かっこを数えるときに読み飛ばす、コメント・文字列・raw 文字列・文字リテラル。
OPAQUE = re.compile(
    r'//[^\n]*|/\*[\s\S]*?\*/|r(#*)"[\s\S]*?"\1|b?"(?:\\.|[^"\\])*"'
    r"|b?'(?:\\.|[^'\\])'"
)
_ATTR = re.compile(r"#(!?)\s*\[")
_CFG = re.compile(r"\s*cfg\s*\(([\s\S]*)\)\s*$")
_ITEM = re.compile(
    r"\s*(?:pub\s*(?:\([^)]*\))?\s*)?(?:(?:unsafe|async|const|default|extern)\s+)*"
    r"(?:fn|struct|enum|union|trait|type|impl|mod|use|const|static|macro_rules!|extern)\b"
)
_TOKEN = re.compile(r"\s*([A-Za-z_]\w*|[(),=])")
# 3 値の論理。`test` は偽、ほかの条件は不明（どちらにもなりうる）。
FALSE, UNKNOWN, TRUE = 0, 1, 2


def mask(text: str) -> str:
    """コメントと文字列を同じ長さの空白に置き換える（位置を保ったまま、構文の記号だけを残す）。"""
    return OPAQUE.sub(lambda m: re.sub(r"[^\n]", " ", m.group(0)), text)


def comments(text: str) -> list[str]:
    return [m.group(0) for m in OPAQUE.finditer(text) if m.group(0).startswith(("//", "/*"))]


def _parse(tokens: list[str], pos: int) -> tuple[int, int]:
    """`cfg` の条件を 1 つ読み、(値, 次の位置) を返す。"""
    name = tokens[pos]
    pos += 1
    if pos < len(tokens) and tokens[pos] == "=":
        return UNKNOWN, pos + 1
    if pos >= len(tokens) or tokens[pos] != "(":
        return (FALSE if name == "test" else UNKNOWN), pos
    values, pos = [], pos + 1
    while tokens[pos] != ")":
        value, pos = _parse(tokens, pos)
        values.append(value)
        pos += tokens[pos] == ","
    combine = {
        "all": lambda v: min(v, default=TRUE),
        "any": lambda v: max(v, default=FALSE),
        "not": lambda v: TRUE - v[0],
    }.get(name, lambda v: UNKNOWN)
    return combine(values), pos + 1


def is_test_only(condition: str) -> bool:
    """`cfg(...)` の中身が、`test` が偽のときに必ず偽になるか。読めない条件は試験だけとみなさない。"""
    tokens = _TOKEN.findall(condition)
    try:
        value, pos = _parse(tokens, 0)
    except IndexError:
        return False
    return pos == len(tokens) and value == FALSE


def _close(masked: str, open_at: int) -> int:
    """`open_at` の開きかっこに対応する閉じかっこの位置。"""
    depth = 0
    for index in range(open_at, len(masked)):
        depth += {"(": 1, "[": 1, "{": 1, ")": -1, "]": -1, "}": -1}.get(masked[index], 0)
        if depth == 0:
            return index
    return len(masked) - 1


def _member_end(masked: str, start: int) -> int:
    """フィールドや enum の値の終わり。かっこと型引数の外の `,` までか、外側の閉じかっこの手前。"""
    depth = angle = 0
    for index in range(start, len(masked)):
        char = masked[index]
        if char in "([{":
            depth += 1
        elif char in ")]}":
            if depth == 0:
                return index
            depth -= 1
        elif char == "<":
            angle += 1
        elif char == ">" and angle and masked[index - 1] != "-":
            angle -= 1
        elif char == "," and depth == 0 and angle == 0:
            return index + 1
    return len(masked)


def _item_end(masked: str, start: int) -> int:
    """項目の終わり。かっこの外の `;` か、最初の波かっこに対応する閉じかっこまで。"""
    depth = 0
    for index in range(start, len(masked)):
        char = masked[index]
        if char in "([{":
            if char == "{" and depth == 0:
                return _close(masked, index) + 1
            depth += 1
        elif char in ")]}":
            if depth == 0:
                return index
            depth -= 1
        elif char == ";" and depth == 0:
            return index + 1
    return len(masked)


def _attached_start(text: str, start: int) -> int:
    """項目に付いた前の行のドキュメントコメントと属性まで、外す範囲の始まりを戻す。"""
    while True:
        head = text[:start].rstrip()
        line_start = head.rfind("\n") + 1
        line = head[line_start:].lstrip()
        if not line.startswith(("///", "#[", "/**")) or line.startswith("#!"):
            return start
        start = line_start


def _skip_space(masked: str, at: int) -> int:
    return len(masked) - len(masked[at:].lstrip())


def _enclosing_open(masked: str, at: int) -> int | None:
    depth = 0
    for index in range(at - 1, -1, -1):
        char = masked[index]
        if char == "}":
            depth += 1
        elif char == "{":
            if depth == 0:
                return index
            depth -= 1
    return None


def _removal(text: str, masked: str, match: re.Match) -> tuple[int, int] | None:
    """試験だけの属性 `match` が外させる範囲。ファイル全体なら (0, len)、外さないなら None。"""
    close = _close(masked, match.end() - 1)
    condition = _CFG.match(masked[match.end() : close])
    if not condition or not is_test_only(condition.group(1)):
        return None
    if match.group(1):
        enclosing = _enclosing_open(masked, match.start())
        if enclosing is None:
            return 0, len(text)
        return enclosing + 1, _close(masked, enclosing)
    after = close + 1
    while next_attr := _ATTR.match(masked, _skip_space(masked, after)):
        after = _close(masked, next_attr.end() - 1) + 1
    # 外側にブロックが無ければ（ファイルの直下）、何が続いても項目として扱う。マクロの呼び出しも
    # `;` か波かっこの閉じで終わる。フィールドや enum の値の規則は、ブロックの中だけで使う。
    in_block = _enclosing_open(masked, match.start()) is not None
    member = in_block and not _ITEM.match(masked, after)
    end = _member_end(masked, after) if member else _item_end(masked, after)
    return _attached_start(text, match.start()), end


def production_text(text: str) -> str | None:
    """試験だけの項目を外した本文。ファイル全体が試験だけなら None。"""
    while True:
        masked = mask(text)
        for match in _ATTR.finditer(masked):
            span = _removal(text, masked, match)
            if span is not None:
                break
        else:
            return text
        if span == (0, len(text)):
            return None
        text = text[: span[0]] + text[span[1] :]
