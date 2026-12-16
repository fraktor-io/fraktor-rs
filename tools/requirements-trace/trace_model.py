#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""要求の領域（specs/requirements/<domain>/）を読む（#1826）。

読む先は Tree で包む。作業ツリーとコミット（git show）を同じ形で読めるので、PR ごとの検査は
base と head の両方で同じ規則を当て、差だけを PR の責任にできる。
"""

from __future__ import annotations

import json
import re
import subprocess
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

import yaml
from gherkin.parser import Parser
from gherkin.token_matcher import TokenMatcher
from gherkin.token_scanner import TokenScanner

REQUIREMENTS = "specs/requirements"
EARS_PATTERNS = f"{REQUIREMENTS}/ears-patterns.yaml"
EXCLUSIONS = f"{REQUIREMENTS}/trace-exclusions.yaml"
DOMAIN_FILES = ("srs.yaml", "ears.yaml", "scenarios.feature", "links.yaml", "pekko-snapshot.json")


class Tree:
    """作業ツリーを読む。"""

    def __init__(self, root: Path):
        self.root = root

    def read(self, path: str) -> str | None:
        try:
            return (self.root / path).read_text(encoding="utf-8")
        except (FileNotFoundError, NotADirectoryError):
            return None

    def domains(self) -> list[str]:
        base = self.root / REQUIREMENTS
        if not base.is_dir():
            return []
        return sorted(p.name for p in base.iterdir() if any((p / f).is_file() for f in DOMAIN_FILES))


class GitTree(Tree):
    """コミット `rev` の木を読む（PR ごとの検査の base）。"""

    def __init__(self, root: Path, rev: str):
        super().__init__(root)
        self.rev = rev

    def read(self, path: str) -> str | None:
        shown = subprocess.run(
            ["git", "-C", str(self.root), "show", f"{self.rev}:{path}"],
            capture_output=True,
            text=True,
            encoding="utf-8",
        )
        return shown.stdout if shown.returncode == 0 else None

    def domains(self) -> list[str]:
        listed = subprocess.run(
            ["git", "-C", str(self.root), "ls-tree", "-r", "--name-only", self.rev, "--", REQUIREMENTS],
            capture_output=True,
            text=True,
        ).stdout
        found = {
            p.split("/")[2] for p in listed.splitlines() if p.count("/") == 3 and p.rsplit("/", 1)[1] in DOMAIN_FILES
        }
        return sorted(found)


@dataclass(frozen=True)
class Finding:
    """検証機の指摘。(rule, domain, key, message) が同じものは同じ指摘として base と head で突き合わせる。
    同じ対象の別の切れ目（理由が無い → spec が無い）を、base にある指摘で隠さないため message も含める。"""

    rule: str
    domain: str
    key: str
    message: str

    @property
    def identity(self) -> tuple[str, str, str, str]:
        return (self.rule, self.domain, self.key, self.message)

    def render(self) -> str:
        return f"[{self.rule}] {self.domain}: {self.key}: {self.message}"


@dataclass
class Scenario:
    scenario_id: str | None
    name: str
    line: int
    tags: list[str]
    steps: list[str]

    def tagged(self, prefix: str) -> list[str]:
        return [t[1:] for t in self.tags if t.startswith(f"@{prefix}")]


def _row_text(row: dict) -> str:
    """表の 1 行。セルの中の `\\` と `|` を逃がし、セルの区切りと見分けられるようにする。"""
    cells = (c["value"].replace("\\", "\\\\").replace("|", "\\|") for c in row.get("cells", []))
    return "| " + " | ".join(cells) + " |"


def _step_text(step: dict) -> str:
    """手順の本文と、付いた表と DocString の中身（行番号と parser の ID は含めない）。"""
    parts = [f"{step['keyword'].strip()} {step['text']}"]
    for row in (step.get("dataTable") or {}).get("rows", []):
        parts.append(_row_text(row))
    if step.get("docString"):
        parts.append(step["docString"].get("content", ""))
    return "\n".join(parts)


def _examples_text(node: dict) -> list[str]:
    """シナリオアウトラインの Examples の名前・列名・行の値（行番号と parser の ID は含めない）。"""
    lines = []
    for examples in node.get("examples", []):
        lines.append(f"{examples.get('keyword', '').strip()} {examples.get('name', '')}".strip())
        rows = [examples["tableHeader"]] if examples.get("tableHeader") else []
        for row in [*rows, *examples.get("tableBody", [])]:
            lines.append(_row_text(row))
    return lines


def _scenario_nodes(children: list[dict]) -> Iterator[dict]:
    """機能の直下と、`Rule`（ルール）の下のシナリオ。ルールのタグはシナリオに引き継がない。"""
    for child in children:
        if child.get("scenario"):
            yield child["scenario"]
        elif child.get("rule"):
            yield from _scenario_nodes(child["rule"].get("children", []))


def _explicit_feature_language(text: str) -> str | None:
    """feature 先頭のコメントから Gherkin パーサと同じ規則で明示の `# language:` を取り出す。"""
    for line in text.splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        if not stripped.startswith("#"):
            return None
        if match := TokenMatcher.LANGUAGE_RE.match(line):
            return match.group(1)
    return None


def parse_feature(text: str) -> tuple[list[Scenario], str | None, str | None]:
    """Gherkin を公式の parser で読む。返すのはシナリオ、明示の言語、構文の誤り。"""
    explicit = _explicit_feature_language(text)
    try:
        document = Parser().parse(TokenScanner(text))
    except Exception as error:  # gherkin は誤りの種類ごとに別の例外を投げる
        return [], None, str(error).splitlines()[0]
    feature = document.get("feature") or {}
    scenarios = []
    for node in _scenario_nodes(feature.get("children", [])):
        tags = [t["name"] for t in node.get("tags", [])]
        ids = [t[1:] for t in tags if t.startswith("@SCN-")]
        scenarios.append(
            Scenario(
                ids[0] if len(ids) == 1 else None,
                node["name"],
                node["location"]["line"],
                tags,
                [*(_step_text(s) for s in node.get("steps", [])), *_examples_text(node)],
            )
        )
    parsed_language = feature.get("language")
    return scenarios, (parsed_language if explicit is not None and explicit == parsed_language else None), None


@dataclass
class Domain:
    name: str
    srs: dict
    ears: dict
    links: dict
    feature_text: str | None
    snapshot: dict
    load_errors: list[str]

    @property
    def code(self) -> str:
        return str(self.links.get("domain_code", ""))

    @property
    def quint(self) -> dict:
        return self.links.get("quint") or {}


class UniqueKeyLoader(yaml.SafeLoader):
    """同じ対応表に同じキーが 2 度あれば誤りにする（safe_load は後のものだけを黙って残す）。"""

    def construct_mapping(self, node, deep=False):
        seen = set()
        for key_node, _ in node.value:
            key = self.construct_object(key_node, deep=deep)
            if key in seen:
                raise yaml.constructor.ConstructorError(None, None, f"キー {key!r} が 2 度ある", key_node.start_mark)
            seen.add(key)
        return super().construct_mapping(node, deep=deep)


def _load_yaml(tree: Tree, path: str, errors: list[str]) -> dict:
    text = tree.read(path)
    if text is None:
        errors.append(f"{path} が無い")
        return {}
    try:
        loaded = yaml.load(text, Loader=UniqueKeyLoader)
    except yaml.YAMLError as error:
        errors.append(f"{path} を YAML として読めない: {error}")
        return {}
    if not isinstance(loaded, dict):
        errors.append(f"{path} の最上位が対応表でない")
        return {}
    return loaded


def _keep_mappings(path: str, loaded: dict, key: str, errors: list[str]) -> None:
    """`loaded[key]` の一覧から対応表でない要素を外し、読み込みの誤りとして残す（規則を例外で止めない）。"""
    items = loaded.get(key)
    if items is None:
        return
    if not isinstance(items, list):
        errors.append(f"{path} の {key} が一覧でない")
        loaded[key] = []
        return
    bad = [index for index, item in enumerate(items) if not isinstance(item, dict)]
    if bad:
        errors.append(f"{path} の {key} の {bad} 番目の要素が対応表でない")
        loaded[key] = [item for item in items if isinstance(item, dict)]
    if key in ("requirements", "gaps"):
        no_id = [
            index
            for index, item in enumerate(loaded[key])
            if not (isinstance(item.get("id"), str) and item["id"].strip())
        ]
        if no_id:
            errors.append(f"{path} の {key} の {no_id} 番目の要素の id が空でない文字列でない")
            loaded[key] = [item for index, item in enumerate(loaded[key]) if index not in no_id]


def _keep_mapping_values(path: str, loaded: dict, key: str, errors: list[str]) -> None:
    """`loaded[key]` が対応表で、`scenarios`・`negative_control_runs` では各値も対応表であることを確かめる。"""
    value = loaded.get(key)
    if value is None:
        return
    if not isinstance(value, dict):
        errors.append(f"{path} の {key} が対応表でない")
        loaded[key] = {}
        return
    if key in ("scenarios", "negative_control_runs"):
        bad = sorted(str(k) for k, v in value.items() if not isinstance(v, dict))
        if bad:
            errors.append(f"{path} の {key} の {bad} の値が対応表でない")
            loaded[key] = {k: v for k, v in value.items() if isinstance(v, dict)}


def load_domain(tree: Tree, name: str) -> Domain:
    base = f"{REQUIREMENTS}/{name}"
    errors: list[str] = []
    srs = _load_yaml(tree, f"{base}/srs.yaml", errors)
    ears = _load_yaml(tree, f"{base}/ears.yaml", errors)
    links = _load_yaml(tree, f"{base}/links.yaml", errors)
    for path, loaded, key in (
        (f"{base}/srs.yaml", srs, "requirements"),
        (f"{base}/ears.yaml", ears, "requirements"),
        (f"{base}/links.yaml", links, "gaps"),
        (f"{base}/links.yaml", links, "source_cases"),
    ):
        _keep_mappings(path, loaded, key, errors)
    for key in ("scenarios", "negative_control_runs", "quint", "pekko", "ledger"):
        _keep_mapping_values(f"{base}/links.yaml", links, key, errors)
    snapshot_text = tree.read(f"{base}/pekko-snapshot.json")
    try:
        snapshot = json.loads(snapshot_text) if snapshot_text else {}
    except json.JSONDecodeError as error:
        errors.append(f"{base}/pekko-snapshot.json を JSON として読めない: {error}")
        snapshot = {}
    if not isinstance(snapshot, dict):
        errors.append(f"{base}/pekko-snapshot.json の最上位が対応表でない")
        snapshot = {}
    return Domain(name, srs, ears, links, tree.read(f"{base}/scenarios.feature"), snapshot, errors)


@dataclass(frozen=True)
class PatternCatalog:
    """ears-patterns.yaml から読んだ方言ごとの EARS 定型表と読み込みの誤り。"""

    dialects: tuple[str, ...]
    by_dialect: dict[str, dict[str, dict]]
    errors: tuple[str, ...]


def _parse_catalog_dialects(loaded: dict, errors: list[str]) -> tuple[str | None, list[str]]:
    default_dialect = loaded.get("default_dialect", "ja")
    if not isinstance(default_dialect, str) or not default_dialect.strip():
        errors.append(f"{EARS_PATTERNS} の default_dialect が空でない文字列でない")
        return None, []
    raw_dialects = loaded.get("dialects")
    if raw_dialects is None:
        return default_dialect, [default_dialect]
    if not isinstance(raw_dialects, list) or not raw_dialects:
        errors.append(f"{EARS_PATTERNS} の dialects が空でない一覧でない")
        return default_dialect, []
    dialects: list[str] = []
    for item in raw_dialects:
        if not isinstance(item, str) or not item.strip():
            errors.append(f"{EARS_PATTERNS} の dialects に空でない文字列でない要素がある")
        elif item in dialects:
            errors.append(f"{EARS_PATTERNS} の dialects に {item!r} が重複している")
        else:
            dialects.append(item)
    if default_dialect not in dialects:
        errors.append(f"{EARS_PATTERNS} の default_dialect {default_dialect!r} が dialects に無い")
    return default_dialect, dialects


def _validate_pattern_entry(pid: str, dialect: str, entry: object, errors: list[str]) -> dict | None:
    if not isinstance(entry, dict):
        errors.append(f"{EARS_PATTERNS} の定型 {pid}（{dialect}）が対応表でない")
        return None
    regex = entry.get("regex")
    if not isinstance(regex, str) or not regex.strip():
        errors.append(f"{EARS_PATTERNS} の定型 {pid}（{dialect}）の regex が空でない文字列でない")
        return None
    try:
        re.compile(regex)
    except re.error as error:
        errors.append(f"{EARS_PATTERNS} の定型 {pid}（{dialect}）の regex が不正: {error}")
        return None
    return entry


def load_patterns(tree: Tree) -> PatternCatalog:
    errors: list[str] = []
    loaded = _load_yaml(tree, EARS_PATTERNS, errors)
    if errors:
        return PatternCatalog((), {}, tuple(errors))
    default_dialect, dialects = _parse_catalog_dialects(loaded, errors)
    by_dialect: dict[str, dict[str, dict]] = {d: {} for d in dialects}
    rows = loaded.get("patterns")
    if not isinstance(rows, list) or not rows:
        errors.append(f"{EARS_PATTERNS} の patterns が空でない一覧でない")
        return PatternCatalog(tuple(dialects), by_dialect, tuple(errors))
    seen_ids: set[str] = set()
    for index, row in enumerate(rows):
        if not isinstance(row, dict):
            errors.append(f"{EARS_PATTERNS} の patterns[{index}] が対応表でない")
            continue
        pid = row.get("id")
        if not isinstance(pid, str) or not pid.strip():
            errors.append(f"{EARS_PATTERNS} の patterns[{index}] の id が空でない文字列でない")
            continue
        if pid in seen_ids:
            errors.append(f"{EARS_PATTERNS} の定型 id {pid!r} が重複している")
            continue
        seen_ids.add(pid)
        variants = row.get("dialects")
        if variants is not None and not isinstance(variants, dict):
            errors.append(f"{EARS_PATTERNS} の定型 {pid} の dialects が対応表でない")
            variants = None
        if isinstance(variants, dict):
            for extra in sorted(set(variants) - set(dialects)):
                errors.append(f"{EARS_PATTERNS} の定型 {pid} に未宣言の方言 {extra!r} がある")
        for dialect in dialects:
            if isinstance(variants, dict) and dialect in variants:
                entry = variants[dialect]
            elif dialect == default_dialect:
                entry = row
            else:
                errors.append(f"{EARS_PATTERNS} の定型 {pid} に方言 {dialect!r} の定義が無い")
                continue
            validated = _validate_pattern_entry(pid, dialect, entry, errors)
            if validated is not None:
                by_dialect[dialect][pid] = validated
    return PatternCatalog(tuple(dialects), by_dialect, tuple(errors))


def load_exclusions(tree: Tree) -> list[dict]:
    text = tree.read(EXCLUSIONS)
    loaded = yaml.load(text, Loader=UniqueKeyLoader) if text else None
    return list((loaded or {}).get("exclusions") or [])
