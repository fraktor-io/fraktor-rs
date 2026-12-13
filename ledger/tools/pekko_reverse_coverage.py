#!/usr/bin/env python3
"""原典 Pekko のテストファイルが台帳から漏れていないかを調べる逆方向網羅検査（issue #556）。

pekko_baseline.py の check-ledger / check-coverage から呼ばれる。
PyYAML は台帳ロード時のみ遅延 import するため、単体 import は標準ライブラリだけで動く。
"""

import re
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Callable

# 逆方向網羅検査（原典 → 台帳）の既定対象モジュール（#414 / #556 で全件監査済みの 4 モジュール）。
DEFAULT_COVERAGE_MODULES = ("actor-tests", "testkit", "actor-typed-tests", "actor-testkit-typed")

# 文字列リテラル（三重引用符・二重引用符・文字リテラル）を先にマッチして保持し、
# 文字列内の `/*` や `//` で後続のテスト宣言が消えないようにコメントだけを除去する。
_COMMENT_OR_STRING_RE = re.compile(r'"""[\s\S]*?"""|"(?:\\.|[^"\\])*"|\'(?:\\.|[^\'\\])*\'|/\*[\s\S]*?\*/|//[^\n]*')
_JAVA_TEST_RE = re.compile(r"@(?:Test|ParameterizedTest|RepeatedTest|TestFactory)\b")
# ScalaTest の標準記法（in { / in pending / test(" / property(" / @Test）に加え、
# fixture-context（"name" in new Fixture { ... }）も検出する。
_SCALA_TEST_RE = re.compile(
    r'\bin\s*\{|\bin\s+new\s+[A-Za-z_][\w.$\[\]() ,]*\{|\bin\s+pending\b|\btest\s*\(\s*"|\bproperty\s*\(\s*"|@Test\b'
)


@dataclass(frozen=True)
class BaselineVerifier:
    baseline: object
    verify_source_tag: Callable
    error_cls: type[Exception]


def _strip_comments(text: str) -> str:
    return _COMMENT_OR_STRING_RE.sub(lambda m: "" if m.group(0).startswith(("//", "/*")) else m.group(0), text)


def has_test_cases(text: str, suffix: str) -> bool:
    """原典ソースが 1 件以上のテストケース宣言を持つか判定する（コメント内の記述は除外）。"""
    cleaned = _strip_comments(text)
    if suffix == ".java":
        return bool(_JAVA_TEST_RE.search(cleaned))
    if suffix == ".scala":
        return bool(_SCALA_TEST_RE.search(cleaned))
    return False


def known_ids_from_ledger(path: str, nodes: list[dict]) -> set[str]:
    """現役ノードと退役済みノード（retired）の id 和集合を返す。"""
    import rollup

    retired = rollup.load_retired(path)
    return {item["id"] for item in (*nodes, *retired) if isinstance(item, dict) and isinstance(item.get("id"), str)}


def find_unlisted_source_tests(
    pekko_root: Path,
    known_ids: set[str],
    modules: tuple[str, ...] = DEFAULT_COVERAGE_MODULES,
    require_modules: bool = False,
) -> list[str]:
    """原典の指定モジュール配下 src/test/ にあるテストファイルのうち、台帳未記載の相対パス一覧を返す。"""
    unlisted: list[str] = []
    for mod in modules:
        test_root = pekko_root / mod / "src" / "test"
        if not test_root.is_dir():
            if require_modules:
                raise ValueError(f"{pekko_root}: module test directory not found: {mod}/src/test")
            continue
        for path in sorted(test_root.rglob("*")):
            if not path.is_file() or path.suffix not in (".scala", ".java"):
                continue
            rel = path.relative_to(pekko_root).as_posix()
            if rel in known_ids:
                continue
            text = path.read_text(encoding="utf-8", errors="replace")
            if has_test_cases(text, path.suffix):
                unlisted.append(rel)
    return sorted(unlisted)


def check_reverse_coverage(
    ledger_path: str, nodes: list[dict], pekko_root: Path, verifier: BaselineVerifier, explicit: bool
) -> list[str]:
    """check-ledger 用の逆方向網羅検査。--pekko 省略時は原典検証に成功した場合のみ検査し、不可なら理由を出してスキップする。"""
    if not explicit:
        if not pekko_root.is_dir():
            return []
        try:
            verifier.verify_source_tag(verifier.baseline, pekko_root)
        except verifier.error_cls as error:
            sys.stderr.write(f"reverse_coverage: skipped ({error})\n")
            return []
    unlisted = find_unlisted_source_tests(pekko_root, known_ids_from_ledger(ledger_path, nodes))
    return [f"{rel}: unlisted Pekko test file (missing from ledger)" for rel in unlisted]


def run_check_coverage(
    args, load_baseline: Callable, resolve_source_root: Callable, verify_source_tag: Callable, load_nodes: Callable
) -> int:
    """check-coverage サブコマンドの本体。"""
    baseline = load_baseline()
    pekko_dir = Path(args.pekko) if args.pekko else resolve_source_root()
    verify_source_tag(baseline, pekko_dir)
    try:
        nodes = load_nodes(args.ledger)
        known_ids = known_ids_from_ledger(args.ledger, nodes)
    except Exception as error:  # noqa: BLE001
        sys.stderr.write(f"{args.ledger}: cannot load the ledger: {error}\n")
        return 1
    explicit_modules = bool(args.modules)
    modules = (
        tuple(m.strip() for m in args.modules.split(",") if m.strip()) if args.modules else DEFAULT_COVERAGE_MODULES
    )
    try:
        unlisted = find_unlisted_source_tests(pekko_dir, known_ids, modules, require_modules=explicit_modules)
    except ValueError as error:
        sys.stderr.write(f"{error}\n")
        return 1
    if unlisted:
        sys.stderr.write(f"{baseline.tag} の原典にあるが台帳に未記載のテストファイル ({len(unlisted)} 件):\n")
        for rel in unlisted:
            sys.stderr.write(f"  {rel}\n")
        return 1
    sys.stdout.write(f"reverse_coverage: OK ({baseline.tag}, modules={','.join(modules)})\n")
    return 0
