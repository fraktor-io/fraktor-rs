#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""台帳が、差の一覧の一時的なずれを移植済みに数えていないかを検査する。

使い方:
    uv run --with pyyaml python3 scripts/check_pekko_differences.py
    uv run --with pyyaml python3 scripts/check_pekko_differences.py \
      --differences docs/pekko-differences --ledger ledger/nodes.yaml
    uv run --with pyyaml python3 scripts/check_pekko_differences.py --render

`docs/pekko-differences/*.yaml` から、区分が「一時的」で状態が `open` の issue 番号を読む。
旧単一ファイル `docs/pekko-differences.md` が存在する場合は exit 2 で拒否する（#1827）。
台帳（`ledger/nodes.yaml`）のノードのうち、その issue 番号を参照していて（ノードの記述に
`#N` か `issues/N` を含む。値・引用・コメントのどれでもよい）、移植済みのものを一覧に
する。移植済みは `status: green` とする（`docs/decisions/ledger-schema-draft.md` の
「移植済みをもって green とする」）。

1件でも食い違えば一覧を出して exit 1、無ければ exit 0。エントリの形が崩れている、
旧単一ファイルが残っている、または入力を読めない場合は exit 2。台帳は直さない。
"""

from __future__ import annotations

import argparse
import re
import sys
from dataclasses import dataclass
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]

TABLE_COLUMNS = (
    "区分",
    "話題",
    "原典の行（Pekko v2.0.0）",
    "fraktor の今の振る舞い",
    "issue",
    "戻す段・入る PR",
    "状態",
)
ENTRY_FIELDS = ("category", "topic", "pekko_source", "current_behavior", "issue", "resolution_plan", "status")
NON_EMPTY_FIELDS = ("category", "topic", "current_behavior", "issue", "status")
# 残す差のうち、公開 API を通しては誰にも見えないものに `false` で付ける任意のキー。
API_VISIBLE_FIELD = "api_visible"
ENTRY_FILENAME = re.compile(r"^[a-z0-9][a-z0-9-]*\.yaml$")
ALLOWED_README_FILENAMES = frozenset({"README.md", "README.ja.md"})
TEMPORARY_CATEGORY = re.compile(r"^(?:一時的|temporary(?=$|[\s:(（]))", re.IGNORECASE)
CLOSED_STATUS_PREFIX = "closed"
PORTED_STATUS = "green"

ISSUE_CELL = re.compile(r"#(\d+)")
# `#311` と `issues/311`（URL の中も）を受ける。先行の境界は ASCII の英数字と
# アンダースコアだけで見るので、日本語の直後の `直すのは#311` も受ける。`#3110` や
# `#1311` は数えない。
REFERENCE = re.compile(r"(?<![A-Za-z0-9_])#(\d+)(?!\d)|(?<![A-Za-z0-9_])issues/(\d+)(?!\d)")


class InputError(Exception):
    """差の一覧か台帳を読めない、または形式が崩れている。"""


@dataclass(frozen=True)
class DifferenceEntry:
    filename: str
    category: str
    topic: str
    pekko_source: str
    current_behavior: str
    issue: str
    resolution_plan: str
    status: str

    def sort_key(self) -> tuple[int, str]:
        match = ISSUE_CELL.search(self.issue)
        number = int(match.group(1)) if match is not None else sys.maxsize
        return (number, self.filename)


def check_no_legacy_file(differences: Path) -> None:
    """旧単一ファイル `docs/pekko-differences.md` の存在を拒否する。"""
    legacy_path = differences.with_suffix(".md")
    if differences.is_file():
        raise InputError(
            f"単一ファイル `{differences}` は使えない。"
            "`docs/pekko-differences/<issue>-<slug>.yaml` に1件1ファイルで配置してください（#1827）"
        )
    if legacy_path.exists():
        raise InputError(
            f"旧単一ファイル `{legacy_path}` は廃止済みのため置けない。"
            "`docs/pekko-differences/<issue>-<slug>.yaml` に1件1ファイルで書いて削除してください（#1827）"
        )


class _UniqueKeyLoader(yaml.SafeLoader):
    """重複キーを後勝ちで上書きせずエラーにする YAML ローダ。"""


def _construct_unique_mapping(loader: _UniqueKeyLoader, node: yaml.nodes.MappingNode, deep: bool = False) -> dict:
    mapping: dict = {}
    for key_node, value_node in node.value:
        key = loader.construct_object(key_node, deep=deep)
        if not isinstance(key, str):
            raise yaml.constructor.ConstructorError(
                "while constructing a mapping", node.start_mark, f"found non-string key {key!r}", key_node.start_mark
            )
        if key in mapping:
            raise yaml.constructor.ConstructorError(
                "while constructing a mapping", node.start_mark, f"found duplicate key {key!r}", key_node.start_mark
            )
        mapping[key] = loader.construct_object(value_node, deep=deep)
    return mapping


_UniqueKeyLoader.add_constructor(yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG, _construct_unique_mapping)


def load_entry(path: Path) -> DifferenceEntry:
    try:
        raw_text = path.read_text(encoding="utf-8")
    except OSError as error:
        raise InputError(f"差エントリを読めない（{path}）: {error}") from error
    try:
        doc = yaml.load(raw_text, Loader=_UniqueKeyLoader)
    except yaml.YAMLError as error:
        raise InputError(f"差エントリの YAML を読めない（{path}）: {error}") from error
    if not isinstance(doc, dict):
        raise InputError(f"差エントリが YAML マッピングでない: {path}")

    keys = set(doc.keys())
    expected = set(ENTRY_FIELDS)
    missing = sorted(expected - keys)
    extra = sorted(keys - expected - {API_VISIBLE_FIELD})
    if missing or extra:
        raise InputError(f"差エントリのキーが不正（{path}）: 不足={missing}, 余剰={extra}")

    values: dict[str, str] = {}
    for field in ENTRY_FIELDS:
        val = doc[field]
        if not isinstance(val, str):
            raise InputError(f"差エントリの `{field}` は文字列でなければならない（{path}）: {type(val).__name__}")
        values[field] = val.strip()
    for field in NON_EMPTY_FIELDS:
        if not values[field]:
            raise InputError(f"差エントリの `{field}` が空: {path}")
    if values["status"].lower().startswith(CLOSED_STATUS_PREFIX):
        raise InputError(
            f"解消済み（status={values['status']!r}）の差エントリは残せない（{path}）。"
            "履歴は Git に任せ、該当 YAML ファイルを削除してください（#1827）"
        )
    if API_VISIBLE_FIELD in doc and (doc[API_VISIBLE_FIELD] is not False or is_temporary_category(values["category"])):
        raise InputError(
            f"差エントリの `{API_VISIBLE_FIELD}` は、残す差に `false` でだけ付けられる（{path}）。"
            "公開 API から見える差と一時的なずれには、このキーを書かないでください"
        )

    return DifferenceEntry(filename=path.name, **values)


def load_entries(differences: Path) -> list[DifferenceEntry]:
    """ディレクトリから全差エントリを読み、決定的な順序で返す。"""
    check_no_legacy_file(differences)
    if not differences.is_dir():
        raise InputError(f"差の一覧ディレクトリが見つからない: {differences}")

    entries: list[DifferenceEntry] = []
    for child in sorted(differences.iterdir(), key=lambda p: p.name):
        if child.name in ALLOWED_README_FILENAMES and child.is_file():
            continue
        if not child.is_file() or not ENTRY_FILENAME.fullmatch(child.name):
            raise InputError(
                f"差の一覧ディレクトリに不正なファイルまたはディレクトリがある: {child}"
                "（`README.md`、`README.ja.md`、`[a-z0-9][a-z0-9-]*.yaml` のみ許可）"
            )
        entries.append(load_entry(child))

    entries.sort(key=lambda entry: entry.sort_key())
    return entries


def is_temporary_category(category: str) -> bool:
    """区分が一時的なずれ（`一時的...` または英語 `temporary...`）かを判定する。"""
    return TEMPORARY_CATEGORY.match(category) is not None


def parse_temporary_issues(differences: Path) -> list[tuple[int, str]]:
    """差の一覧ディレクトリから、区分が一時的（`一時的` / `temporary`）で状態が `open` の (issue 番号, 話題) を返す。"""
    entries = load_entries(differences)
    temporary: list[tuple[int, str]] = []
    seen_entries: set[tuple[int, str]] = set()
    for entry in entries:
        if not is_temporary_category(entry.category):
            continue
        if not entry.status.startswith("open"):
            raise InputError(
                f"「一時的」のエントリの状態が `open` でない（{entry.filename}, "
                f"状態={entry.status!r}。未解消なら `open` にし、解消済みなら YAML ファイルを削除してください）"
            )
        match = ISSUE_CELL.fullmatch(entry.issue)
        if match is None:
            raise InputError(f"「一時的」のエントリの issue が `#N` 形式でない（{entry.filename}）: {entry.issue!r}")
        issue_number = int(match.group(1))
        key = (issue_number, entry.topic)
        if key in seen_entries:
            raise InputError(
                f"「一時的」の未解決エントリに同じ issue #{issue_number}・話題が重複している（{entry.filename}。"
                "1ファイルに統合するか、解消済みなら該当 YAML ファイルを削除してください）"
            )
        seen_entries.add(key)
        temporary.append(key)
    return temporary


def escape_cell(value: str) -> str:
    return value.replace("\n", " ").replace("|", "\\|")


def render_markdown_table(entries: list[DifferenceEntry]) -> str:
    """全エントリを Markdown の表として決定的な順序で描画する。"""
    lines = ["| " + " | ".join(TABLE_COLUMNS) + " |", "|" + "|".join(":---" for _ in TABLE_COLUMNS) + "|"]
    for entry in entries:
        cells = (
            entry.category,
            entry.topic,
            entry.pekko_source,
            entry.current_behavior,
            entry.issue,
            entry.resolution_plan,
            entry.status,
        )
        lines.append("| " + " | ".join(escape_cell(cell) for cell in cells) + " |")
    return "\n".join(lines) + "\n"


def strings(value) -> list[str]:
    """ノードの値（入れ子の dict と list を含む）から、文字列をすべて集める。"""
    if isinstance(value, str):
        return [value]
    if isinstance(value, dict):
        found: list[str] = []
        for item in value.values():
            found.extend(strings(item))
        return found
    if isinstance(value, list):
        found = []
        for item in value:
            found.extend(strings(item))
        return found
    return []


def referenced_issues(node: dict, block: str) -> set[int]:
    """ノードが参照している issue 番号（`#N` か `issues/N`）の集合を返す。

    YAML では空白の後の `#` から行末までがコメントになるので、値だけを読むと
    `reason: 直すのは #311` の参照が落ちる。ノードの生の行（値・引用・コメント）を読む。
    """
    found: set[int] = set()
    for text in strings(node) + [block]:
        for match in REFERENCE.finditer(text):
            found.add(int(match.group(1) or match.group(2)))
    return found


NODE_START = re.compile(r"^[ \t]*- id:(?:[ \t]+(?P<id>.*))?$")


def yaml_scalar(raw: str) -> str:
    """`- id:` の後ろを YAML のスカラーとして読む（引用符と行内のコメントを落とす）。"""
    try:
        value = yaml.safe_load(raw)
    except yaml.YAMLError:
        value = None
    return value if isinstance(value, str) else raw.strip()


def node_blocks(text: str) -> dict[str, str]:
    """台帳の生の行を、`- id:` で始まるノードごとに分ける。"""
    blocks: dict[str, str] = {}
    current: str | None = None
    lines: list[str] = []
    for line in text.splitlines():
        match = NODE_START.match(line)
        if match:
            if current is not None:
                blocks[current] = "\n".join(lines)
            current = yaml_scalar(match.group("id") or "")
            lines = [line]
        elif current is not None:
            lines.append(line)
    if current is not None:
        blocks[current] = "\n".join(lines)
    return blocks


def load_nodes(path: Path, text: str) -> list[dict]:
    try:
        doc = yaml.safe_load(text) or {}
    except yaml.YAMLError as error:
        raise InputError(f"台帳を読めない: {error}") from error
    nodes = doc.get("nodes") if isinstance(doc, dict) else None
    if not isinstance(nodes, list):
        raise InputError(f"台帳に nodes の一覧が無い: {path}")
    return [node for node in nodes if isinstance(node, dict)]


def find_conflicts(
    temporary: list[tuple[int, str]], nodes: list[dict], blocks: dict[str, str]
) -> list[tuple[int, str, str]]:
    """移植済みのノードが一時的なずれの issue を参照している組を返す。"""
    conflicts: list[tuple[int, str, str]] = []
    for node in nodes:
        if node.get("status") != PORTED_STATUS:
            continue
        node_id = str(node.get("id", ""))
        references = referenced_issues(node, blocks.get(node_id, ""))
        for issue, topic in temporary:
            if issue in references:
                conflicts.append((issue, topic, node_id))
    return sorted(conflicts)


def run(differences: Path, ledger: Path) -> int:
    temporary = parse_temporary_issues(differences)
    try:
        ledger_text = ledger.read_text(encoding="utf-8")
    except OSError as error:
        raise InputError(f"台帳を読めない: {error}") from error
    nodes = load_nodes(ledger, ledger_text)
    ported = sum(1 for node in nodes if node.get("status") == PORTED_STATUS)
    conflicts = find_conflicts(temporary, nodes, node_blocks(ledger_text))

    print(f"差の一覧（{differences}）の一時的なずれ: {len(temporary)} 件")
    print(f"台帳（{ledger}）のノード: {len(nodes)} 件（うち移植済み status: {PORTED_STATUS}: {ported} 件）")
    if not conflicts:
        print("食い違い: 0 件")
        return 0

    print(f"食い違い: {len(conflicts)} 件（移植済みのノードが一時的なずれの issue を参照している）")
    for issue, topic, node_id in conflicts:
        print(f"  - issue #{issue}（{topic}）: {node_id}")
    print(
        "  hint: 差異を解消済みなら該当の docs/pekko-differences/<file>.yaml を削除し、"
        "未解消なら ledger/nodes.yaml の status / 参照を見直してください。"
        "再確認: uv run --with pyyaml python3 scripts/check_pekko_differences.py"
    )
    return 1


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="台帳が差の一覧の一時的なずれを移植済みに数えていないか検査する")
    parser.add_argument("--differences", type=Path, default=ROOT / "docs/pekko-differences")
    parser.add_argument("--ledger", type=Path, default=ROOT / "ledger/nodes.yaml")
    parser.add_argument("--render", action="store_true", help="全件を Markdown 表として標準出力へ描画する")
    args = parser.parse_args(argv)

    try:
        if args.render:
            sys.stdout.write(render_markdown_table(load_entries(args.differences)))
            return 0
        return run(args.differences, args.ledger)
    except InputError as error:
        print(f"ERROR {error}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
