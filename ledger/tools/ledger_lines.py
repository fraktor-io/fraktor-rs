#!/usr/bin/env python3
"""台帳（ledger/nodes.yaml）を行単位で書き換える小さな道具（verify_red の mark_green などが使う）。

ノードの範囲は `- id:` から次の `- id:` まで、または `nodes:` の外の最上位の行（`retired:` など）
までである。最上位の欄に入ったら、それ以降の行（退役したノード）は書き換えない。
"""

import json
import re


def _is_empty_reason(line: str) -> bool:
    """`reason:` 行の値が null または空であるかを返す。"""
    value = line.split(":", 1)[1].strip() if ":" in line else ""
    value = re.split(r"\s+#", value, maxsplit=1)[0].strip()
    return value in ("", "null", "~", '""', "''")


def _yaml_scalar(text: str) -> str:
    """triage.reason に書ける 1 行の YAML 値にする。"""
    if re.search(r"[:#]|^\s|\s$", text):
        return json.dumps(text, ensure_ascii=False)
    return text


# 最上位の欄（`retired:` など）。列 0 の注記や空行は欄ではない。
TOP_LEVEL_KEY = re.compile(r"[A-Za-z_][\w-]*\s*:")


def _is_filler(line: str) -> bool:
    """空行か、注記だけの行か（どの位置にあっても、ノードの境界にも欄にもならない）。"""
    return not line.strip() or line.lstrip().startswith("#")


def line_sections(lines: list[str]) -> list[str | None]:
    """各行が属する最上位の欄の名前を返す（`nodes`、`retired` など。最初の欄より前は None）。

    最上位の欄は列 0 の `<名前>:` の行で始まり、次の最上位の欄の行まで続く。列 0 の注記や空行は
    欄を変えない。最上位の欄の順序は問わない（`retired` が `nodes` より前でもよい）。
    """
    sections: list[str | None] = []
    current = None
    for line in lines:
        top = TOP_LEVEL_KEY.match(line)
        if top:
            current = line.split(":", 1)[0].strip()
        sections.append(current)
    return sections


def node_span(lines: list[str], node_id: str) -> tuple[int, int] | None:
    """`nodes` の中で `- id: <node_id>` のノードが占める行の範囲 [start, end) を返す。無ければ None。

    ノードは次の `- id:` か、次の最上位の欄の行で終わる。`nodes` の外（退役したノードなど）は探さない。
    """
    sections = line_sections(lines)
    start = next(
        (
            i
            for i, line in enumerate(lines)
            if sections[i] == "nodes" and line.startswith("- id: ") and line.split(":", 1)[1].strip() == node_id
        ),
        None,
    )
    if start is None:
        return None
    end = next(
        (j for j in range(start + 1, len(lines)) if lines[j].startswith("- id: ") or TOP_LEVEL_KEY.match(lines[j])),
        len(lines),
    )
    return start, end


def _ensure_newline(lines: list[str], index: int) -> list[str]:
    """index の行の直前に差し込む前に、直前の行の改行を保証する。

    改行で終わらない最後の行に差し込むと、2 行が同じ行に連結されて YAML が壊れる。
    """
    if index > 0 and not lines[index - 1].endswith("\n"):
        patched = list(lines)
        patched[index - 1] += "\n"
        return patched
    return lines


def _insert_after_key(lines: list[str], node_id: str, key: str, new_line: str) -> list[str]:
    """対象ノードの key 行の直後に new_line を差し込む（key が無ければ何もしない）。"""
    span = node_span(lines, node_id)
    if span is None:
        return lines
    for i in range(span[0] + 1, span[1]):
        if re.match(rf"\s+{re.escape(key)}\s*$", lines[i]):
            return _ensure_newline(lines, i + 1)[: i + 1] + [new_line] + lines[i + 1 :]
    return lines


def count_key(lines: list[str], node_id: str, key: str) -> int:
    """対象ノードの最上位の key 行の数を返す（二重欄の検出に使う）。"""
    span = node_span(lines, node_id)
    if span is None:
        return 0
    return sum(1 for i in range(span[0] + 1, span[1]) if re.match(rf"  {re.escape(key)}:", lines[i]))


def rename_id(lines: list[str], old_id: str, new_id: str) -> list[str]:
    """`nodes` の中の `- id: old_id` を `- id: new_id` に変える（1 行だけ）。

    探すのは `nodes` の欄の `- id:` 行だけである。`retired` の id や本文は触れない
    （`retired` にしか無い id を渡したら、その行を改名せずに ValueError）。old_id が `nodes` の
    中で一意に見つからなければ ValueError（黙って何もしないで成功しない）。
    """
    sections = line_sections(lines)
    matches = [
        i
        for i, line in enumerate(lines)
        if sections[i] == "nodes" and line.startswith("- id: ") and line.split(":", 1)[1].strip() == old_id
    ]
    if not matches:
        raise ValueError(f"{old_id}: nodes に無い")
    if len(matches) > 1:
        # 先頭だけを改名すると、残りが同じ旧 id のまま台帳に残る。保存する前に拒否する。
        raise ValueError(f"{old_id}: nodes に - id: が {len(matches)} 個ある（一意でない）")
    if node_span(lines, new_id) is not None:
        raise ValueError(f"{new_id}: nodes に既にある")
    index = matches[0]
    return lines[:index] + [f"- id: {new_id}\n"] + lines[index + 1 :]


def set_nested_key(lines: list[str], node_id: str, section: str, key: str, value: str) -> list[str]:
    """対象ノードの `section` の下の `key` 行を value に置き換える（2 段の欄）。

    section は列 2 の `<section>:`、key は列 4 の `<key>:` として探す。どちらかが無ければ
    ValueError（欄を新しく作らない。レイアウトを変えないため）。
    """
    span = node_span(lines, node_id)
    if span is None:
        raise ValueError(f"{node_id}: nodes に無い")
    start, end = span
    section_at = next((i for i in range(start + 1, end) if re.match(rf"  {re.escape(section)}:\s*$", lines[i])), None)
    if section_at is None:
        raise ValueError(f"{node_id}: {section} が無い")
    for i in range(section_at + 1, end):
        # 列 2 の次の欄に入ったら、その section は終わりである。
        if TOP_LEVEL_KEY.match(lines[i]) and not lines[i].startswith(" "):
            break
        if re.match(r"  [A-Za-z_]", lines[i]):
            break
        if re.match(rf"    {re.escape(key)}:", lines[i]):
            return lines[:i] + [f"    {key}: {_yaml_scalar(value)}\n"] + lines[i + 1 :]
    raise ValueError(f"{node_id}: {section}.{key} が無い")


def _set_top_level_key(lines: list[str], node_id: str, key: str, value: str, quote: bool = True) -> list[str]:
    """対象ノードの最上位の key 行を value に置き換える。無ければノードの末尾に足す。

    quote=False は、`name: m:Class` のように YAML の平スカラーとして安全な値を
    既存の書き方（引用符なし）のまま書くときに使う。
    """
    span = node_span(lines, node_id)
    if span is None:
        return lines
    start, end = span
    new_line = f"  {key}: {_yaml_scalar(value) if quote else value}\n"
    for i in range(start + 1, end):
        if re.match(rf"  {re.escape(key)}:", lines[i]):
            return lines[:i] + [new_line] + lines[i + 1 :]
    # ノードの後ろの空行と注記（次の欄や退役の節の見出しの注記）の前に足す。
    while end > start + 1 and _is_filler(lines[end - 1]):
        end -= 1
    return _ensure_newline(lines, end)[:end] + [new_line] + lines[end:]
