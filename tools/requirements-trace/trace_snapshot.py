#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""原典 Pekko のスナップショット（領域ごとの pekko-snapshot.json）を作る・確かめる（#1826）。

スナップショットは、領域が参照する原典のファイルの行数と、Spec のケース（`"..." in {` の行と名前）。
PR ごとの検査はこれと突き合わせるので、ネットワークも原典の checkout も要らない。作るのは領域を
変える PR（手元で原典を読む）、実物と同じかを確かめるのは毎日の定時の検査。
"""

from __future__ import annotations

import json
import re
import subprocess
from pathlib import Path

from trace_model import REQUIREMENTS
from trace_refs import _pekko_refs, source_case_files
from trace_rules import PEKKO_REF, Context, case_wrapper_error

CASE = re.compile(
    r'^[ \t]*s?"((?:[^"\\\n]|\\.)*)"[ \t]+(?:taggedAs\b[^{};]*?\s)?in'
    r"(?:\s+new\s+\w+\s*\{|(?:[ \t]+(?:EventFilter\b[^{\n]*?\.intercept|withAssociation|within\([^\n)]*\)|(?P<wrapper>\w+)))?[ \t]*\{)",
    re.M,
)
ABSTRACT_CLASS = re.compile(r"^\s*abstract\s+class\s+(\w+)\b")
SUBCLASS = re.compile(r'^\s*class\s+(\w+)\b[^\{]*\bextends\s+(\w+)\s*\(\s*"([^"]+)"')


def _class_end(lines: list[str], start_idx: int) -> int:
    """`start_idx` 行から始まるクラス定義の閉じ `}` の行番号（0 始まり）を返す。波括弧の無い本体なしクラスは開始行を返す。"""
    depth, paren, opened = 0, 0, False
    for idx in range(start_idx, len(lines)):
        line = lines[idx]
        if idx > start_idx and not opened and paren == 0:
            stripped = line.lstrip()
            if stripped and not stripped.startswith("{") and not stripped.startswith(("extends", "with")):
                return start_idx
        for ch in line:
            if not opened and ch == "(":
                paren += 1
            elif not opened and ch == ")":
                paren = max(0, paren - 1)
            elif ch == "{":
                depth += 1
                opened = True
            elif ch == "}":
                depth -= 1
                if opened and depth == 0:
                    return idx
    return start_idx if not opened else len(lines) - 1


def spec_cases(text: str, *, case_wrappers: tuple[str, ...] = ()) -> list[dict]:
    """ScalaTest のケースを行番号つきで拾う。補間文字列、改行を挟む `taggedAs`、
    `EventFilter(...).intercept`、`within(...)`、`withAssociation` も扱う。
    領域ごとの pekko.case_wrappers に列挙した名前は in と { の間のラッパーとして扱う。
    同一ファイル内の `abstract class Base` を継承する具象クラス `class Sub extends Base("Suite")` が
    ある場合は、基底クラスのケースを各具象スイート名で展開する。"""
    lines = text.splitlines()
    raw = [
        {"line": text.count("\n", 0, m.start()) + 1, "name": m.group(1)}
        for m in CASE.finditer(text)
        if m["wrapper"] is None or m["wrapper"] in case_wrappers
    ]
    bases: dict[str, tuple[int, int]] = {}
    subs: list[tuple[str, str, int, int]] = []
    for idx, line in enumerate(lines):
        if m := ABSTRACT_CLASS.match(line):
            bases[m.group(1)] = (idx + 1, _class_end(lines, idx) + 1)
        elif (m := SUBCLASS.match(line)) and m.group(2) in bases:
            subs.append((m.group(2), m.group(3), idx + 1, _class_end(lines, idx) + 1))
    if not subs:
        return raw
    expanded: list[dict] = []
    claimed_bases = {b for b, _, _, _ in subs}
    for base_name, suite_name, sub_start, sub_end in subs:
        b_start, b_end = bases[base_name]
        for case in raw:
            if b_start <= case["line"] <= b_end or sub_start <= case["line"] <= sub_end:
                expanded.append({"line": case["line"], "name": f"{suite_name}: {case['name']}"})
    for case in raw:
        in_base = any(bases[b][0] <= case["line"] <= bases[b][1] for b in claimed_bases)
        in_sub = any(s <= case["line"] <= e for _, _, s, e in subs)
        if not in_base and not in_sub:
            expanded.append(case)
    return expanded


def read_pekko(pekko: Path, commit: str, path: str) -> str | None:
    shown = subprocess.run(
        ["git", "-C", str(pekko), "show", f"{commit}:{path}"], capture_output=True, text=True, encoding="utf-8"
    )
    return shown.stdout if shown.returncode == 0 else None


def build(ctx: Context, pekko: Path) -> tuple[dict, list[str]]:
    """領域の参照から作ったスナップショットと、原典に無いファイルの一覧。"""
    links = ctx.domain.links.get("pekko") or {}
    commit, ref = links.get("commit"), links.get("ref")
    paths = {PEKKO_REF.match(r)["path"] for _, r in _pekko_refs(ctx) if PEKKO_REF.match(r)}
    paths |= source_case_files(ctx)
    files, missing = {}, []
    for path in sorted(paths):
        text = read_pekko(pekko, commit, path)
        if text is None:
            missing.append(path)
            continue
        entry = {"lines": len(text.splitlines())}
        if path.endswith(("Spec.scala", "Test.scala")):
            entry["cases"] = spec_cases(text, case_wrappers=tuple(links.get("case_wrappers", ())))
        files[path] = entry
    return {"ref": ref, "commit": commit, "files": files}, missing


def snapshot_path(repo: Path, ctx: Context) -> Path:
    return repo / REQUIREMENTS / ctx.domain.name / "pekko-snapshot.json"


def dump(snapshot: dict) -> str:
    return json.dumps(snapshot, ensure_ascii=False, indent=2, sort_keys=True) + "\n"


def write(repo: Path, targets: list[Context], pekko: Path, out) -> int:
    status = 0
    for ctx in targets:
        if error := case_wrapper_error(ctx):
            out.write(f"{ctx.domain.name}: {error}\n")
            status = 1
            continue
        snapshot, missing = build(ctx, pekko)
        for path in missing:
            out.write(f"{ctx.domain.name}: 原典に {path} が無い。pekko-snapshot.json を書き換えない\n")
            status = 1
        if not missing:
            snapshot_path(repo, ctx).write_text(dump(snapshot), encoding="utf-8")
    return status


def verify(repo: Path, targets: list[Context], pekko: Path, out) -> int:
    """コミットしたスナップショットが原典の実物から作ったものと同じか。"""
    status = 0
    for ctx in targets:
        if error := case_wrapper_error(ctx):
            out.write(f"{ctx.domain.name}: {error}\n")
            status = 1
            continue
        snapshot, missing = build(ctx, pekko)
        committed = snapshot_path(repo, ctx)
        current = committed.read_text(encoding="utf-8") if committed.is_file() else ""
        if missing or dump(snapshot) != current:
            out.write(
                f"{ctx.domain.name}: pekko-snapshot.json が原典 {snapshot['commit']} と違う"
                f"（原典に無いファイル: {missing or 'なし'}）\n"
            )
            status = 1
    return status
