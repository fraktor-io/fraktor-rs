#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""実装はあるのに原典の Spec の移植が足りないノードを、台帳と原典から一覧にする（issue #1263）。

台帳（ledger/nodes.yaml）は読むだけで書かない。行は台帳のノード（原典の試験ファイル）で、
fraktor に crate がある 4 モジュールだけを見る。

- red と green のノードは、Rust の試験ファイルがあるので実装済みとみなし、
  原典の件数から移植・承認済みの除外・作らないを引いた残りを不足とする
- unported のノードは、Spec の主題（クラス名から Spec・Test を外した名前）を fraktor の
  本番コードに探す。型の名前、ファイル名、原典の `.scala` を挙げたコメントのどれかで
  見つかれば実装済みとし、原典の件数（台帳の test_cases_approx、概数）を不足とする

使い方:
    uv run --with pyyaml python3 ledger/tools/spec_port_gaps.py render   # 一覧を書き直す
    uv run --with pyyaml python3 ledger/tools/spec_port_gaps.py check    # 差を出す（差があれば 1）
"""

from __future__ import annotations

import argparse
import difflib
import re
import sys
from dataclasses import dataclass, replace
from pathlib import Path

import pekko_baseline
import rollup
from spec_port_rust_text import comments, mask, production_text

REPO = Path(__file__).resolve().parents[2]
DEFAULT_LEDGER = REPO / "ledger" / "nodes.yaml"
DEFAULT_OUT = REPO / "docs" / "baseline" / "v2.0.0-spec-port-gaps.md"
DEFAULT_CRATES = REPO / "crates"

# fraktor に crate がある原典のモジュール。ほかのモジュール（stream・remote・cluster など）は実装が無い。
MODULES = ("actor-tests", "testkit", "actor-typed-tests", "actor-testkit-typed")
# 原典のモジュールごとに、その機能を実装する fraktor の crate。根拠はこの crate の本番コードからだけ探す
# （typed の Spec の根拠を classic の kernel に取らない）。
MODULE_CRATES = {
    "actor-tests": (
        "fraktor-actor",
        "fraktor-actor-kernel",
        "fraktor-actor-port",
        "fraktor-actor-adaptor-std",
        "fraktor-actor-adaptor-tokio",
    ),
    "testkit": ("fraktor-testkit",),
    "actor-typed-tests": ("fraktor-actor-typed-kernel",),
    "actor-testkit-typed": ("fraktor-testkit-typed",),
}
# 主題の定義を探す原典の本番コード。
MAIN_SOURCES = ("actor", "actor-typed", "testkit", "actor-testkit-typed")
SKIPPED = ("do_not_port", "not_built")

HIGH, MEDIUM, LOW = "高", "中", "低"
# 原典のパッケージ（org/apache/pekko/ より後ろ）ごとの優先度。全アクターが通る経路を高にする。
PACKAGE_PRIORITY = {
    "actor": HIGH,
    "actor/dungeon": HIGH,
    "actor/dispatch": HIGH,
    "dispatch": HIGH,
    "dispatch/sysmsg": HIGH,
    "event": HIGH,
    "routing": HIGH,
    "actor/typed": HIGH,
    "actor/typed/scaladsl": HIGH,
    "actor/typed/internal": HIGH,
    "util": LOW,
    "io": LOW,
    "serialization": LOW,
    "japi": LOW,
    "config": LOW,
    "dataflow": LOW,
}
PRIORITY_ORDER = (HIGH, MEDIUM, LOW)
PRIORITY_REASON = {
    HIGH: "全アクターが通る経路（生成・監督・配送・停止・ログ・ルーティング・typed の基本）",
    MEDIUM: "使う人が選んで使う機能（pattern・testkit・eventstream・receptionist など）",
    LOW: "補助の部品・Java API・docs のサンプル（util・io・直列化・javadsl など）",
}

# 原典の試験で見つかったはずの既知の漏れ。一覧がこれらを拾うことが負の対照になる。
KNOWN_MISSES = (
    (
        "#1167",
        "deployment の mailbox・dispatcher が生成に使われない",
        "actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/DispatchersSpec.scala",
        "use dispatcher in deployment config",
    ),
    (
        "#1186",
        "Pool の routee に deployment の節を当てない",
        "actor-tests/src/test/scala/org/apache/pekko/routing/ConfiguredLocalRoutingSpec.scala",
        "not get confused when trying to wildcard-configure children",
    ),
    (
        "#1181",
        "debug.lifecycle が監督・起動・再起動・停止完了を記録しない",
        "actor-tests/src/test/scala/org/apache/pekko/event/LoggingReceiveSpec.scala",
        "log LifeCycle events if requested",
    ),
)
# Spec の件数の突き合わせでは見つからない既知の漏れと、その理由。
UNCATCHABLE = (
    (
        "#1230",
        "親の停止と開始の再試行で子に Terminate を送る順（原典は名前の順）",
        "原典の Spec に子の順を観測するケースが無い",
    ),
    (
        "#1222",
        "既定の pre_restart・Suspend・Resume・生き残りの Recreate の子の順",
        "原典の Spec に子の順を観測するケースが無い",
    ),
    (
        "#1211",
        "scheduler の close で TaskRunOnClose が失敗したときの log",
        "原典の SchedulerSpec の「run TaskRunOnClose when Scheduler is closed」は失敗する task を流さず、log を観測しない",
    ),
)

_TYPE_DEF = re.compile(r"\b(?:struct|enum|trait|type)\s+([A-Z]\w*)")
_SCALA_CITE = re.compile(r"\b([A-Z]\w*)\.scala\b")
# 最上位の定義だけを見る（入れ子の小さな型で主題を取り違えない）。
_SCALA_DEF = re.compile(
    r"^(?:(?:private\[\w+\]|final|abstract|sealed|case)\s+)*(?:class|trait|object)\s+([A-Z]\w*)", re.MULTILINE
)


@dataclass(frozen=True)
class Evidence:
    """ノードの主題を fraktor が実装している根拠。`name` が見つかった名前、`path` が Rust の場所。"""

    name: str
    path: str


@dataclass(frozen=True)
class Row:
    node_id: str
    module: str
    spec: str
    status: str
    total: int
    approx: bool
    ported: int
    accounted: int
    evidence: Evidence | None

    @property
    def gap(self) -> int:
        return max(self.total - self.ported - self.accounted, 0)

    @property
    def package(self) -> str:
        head, sep, tail = self.node_id.partition("/org/apache/pekko/")
        return tail.rsplit("/", 1)[0] if sep and "/" in tail else ""

    @property
    def priority(self) -> str:
        if self.node_id.endswith(".java") or "/javadsl" in self.node_id or "/docs/" in self.node_id:
            return LOW
        return PACKAGE_PRIORITY.get(self.package, MEDIUM)


@dataclass(frozen=True)
class Implementation:
    """fraktor の本番コードの索引。`entries` は (段, 名前, crate, Rust のパス) の並び。

    段は 0 が原典の `.scala` を挙げたコメント、1 が型の名前、2 がファイル名。
    `defined_in` は原典の型の名前から、その定義ファイル名（拡張子なし）を引く。
    """

    entries: tuple[tuple[int, str, str, str], ...]
    defined_in: dict[str, str]

    def find(self, subject: str, crates: tuple[str, ...], package: str) -> Evidence | None:
        """主題の根拠を段の順に探す。同じ段では、パスに原典のパッケージの末尾の語を含むものを先にする。"""
        cited = {subject, self.defined_in.get(subject)}
        snake = _snake(subject)
        matches = (
            lambda n: n in cited,
            lambda n: _starts_word(n, subject),
            lambda n: n == snake or n.startswith(snake + "_"),
        )
        hint = f"/{package.rsplit('/', 1)[-1]}/" if package else "\0"
        found = [
            (stage, hint not in path, name, path)
            for stage, name, crate, path in self.entries
            if crate in crates and matches[stage](name)
        ]
        if not found:
            return None
        stage, _, name, path = min(found)
        return Evidence((f"{name}.scala", name, f"{name}.rs")[stage], path)


def _starts_word(name: str, prefix: str) -> bool:
    """`name` が語 `prefix` で始まるか。頭字語の大小（`TestFSMRef` と `TestFsmRef`）は区別しない。"""
    if not name.lower().startswith(prefix.lower()):
        return False
    return len(name) == len(prefix) or name[len(prefix)].isupper()


def _snake(name: str) -> str:
    """頭字語の連続を一語にする（`TestFSMRef` は `test_fsm_ref`）。"""
    return re.sub(r"(?<=[a-z0-9])(?=[A-Z])|(?<=[A-Z])(?=[A-Z][a-z])", "_", name).lower()


def subject_of(spec: str) -> str:
    return re.sub(r"(?:Spec|Tests?)$", "", spec)


def _is_production(path: Path) -> bool:
    return (
        "src" in path.parts
        and "tests" not in path.parts
        and path.name != "tests.rs"
        and not path.name.endswith(("_test.rs", "_tests.rs"))
    )


def index_implementation(crates: Path, pekko: Path) -> Implementation:
    scripts_dir = Path(__file__).resolve().parents[2] / "scripts"
    if str(scripts_dir) not in sys.path:
        sys.path.insert(0, str(scripts_dir))
    from workspace_crates import load_workspace_crates, missing_crates

    ws_root = crates.parent.resolve()
    product_crates = load_workspace_crates(ws_root)
    visited: set[str] = set()
    entries: set[tuple[int, str, str, str]] = set()
    for wc in product_crates:
        crate_dir = ws_root / wc.rel_dir
        src_dir = crate_dir / "src"
        if not src_dir.is_dir():
            continue
        visited.add(wc.name)
        for path in sorted(src_dir.rglob("*.rs")):
            if not _is_production(path.relative_to(crate_dir)):
                continue
            rel = path.relative_to(ws_root).as_posix()
            text = production_text(path.read_text(encoding="utf-8", errors="replace"))
            if text is None:
                continue
            # 引用はコメントからだけ、型の宣言はコメントと文字列を除いたコードからだけ読む。
            entries.update((0, name, wc.name, rel) for c in comments(text) for name in _SCALA_CITE.findall(c))
            entries.update((1, name, wc.name, rel) for name in _TYPE_DEF.findall(mask(text)))
            entries.add((2, path.stem, wc.name, rel))
    missed = missing_crates(product_crates, visited)
    if missed:
        raise RuntimeError(f"missed workspace crate(s): {', '.join(missed)}")
    return Implementation(tuple(sorted(entries)), index_pekko_definitions(pekko))


def index_pekko_definitions(pekko: Path) -> dict[str, str]:
    """原典の本番コードで定義された型の名前から、定義のファイル名（拡張子なし）を引く。"""
    defined: dict[str, str] = {}
    for module in MAIN_SOURCES:
        for path in sorted((pekko / module / "src" / "main").rglob("*.scala")):
            text = path.read_text(encoding="utf-8", errors="replace")
            for name in _SCALA_DEF.findall(text):
                defined.setdefault(name, path.stem)
    return defined


def _int(value) -> int:
    return value if type(value) is int else 0


def build_row(node: dict, impl: Implementation) -> Row | None:
    pekko = node.get("pekko") or {}
    status = node.get("status")
    if pekko.get("module") not in MODULES or status in SKIPPED:
        return None
    cases = node.get("cases") or {}
    spec = pekko.get("class", "")
    counts = rollup.case_counts([node])
    total = cases.get("total")
    # 台帳に数えた件数があればそれを使い、無いとき（未着手や数える前）だけ概数で出す。
    counted = type(total) is int
    row = Row(
        node["id"],
        pekko["module"],
        spec,
        status,
        total if counted else _int(pekko.get("test_cases_approx")),
        not counted,
        _int(cases.get("ported")),
        counts["excluded"] + counts["not_built"],
        None,
    )
    if status == "unported":
        return replace(row, evidence=impl.find(subject_of(spec), MODULE_CRATES[row.module], row.package))
    test_file = (node.get("rust") or {}).get("test_file") or ""
    return replace(row, evidence=Evidence("試験ファイル", test_file))


def build_rows(nodes: list[dict], impl: Implementation) -> list[Row]:
    rows = (build_row(node, impl) for node in nodes)
    return sorted((r for r in rows if r is not None), key=lambda r: r.node_id)


def gaps(rows: list[Row]) -> list[Row]:
    """実装の根拠があり、移植が足りないノード。unported は件数の概数が 0 でも載せる。"""
    found = [r for r in rows if r.evidence is not None and (r.gap > 0 or r.status == "unported")]
    return sorted(found, key=lambda r: (PRIORITY_ORDER.index(r.priority), -r.gap, r.node_id))


def known_miss_errors(rows: list[Row]) -> list[str]:
    """既知の漏れのノードが、移植の不足を残したまま一覧から落ちていれば誤りにする。

    移植が済んで不足が 0 になったノードが一覧から消えるのは正しいので、誤りにしない。
    """
    by_id = {r.node_id: r for r in rows}
    listed = {r.node_id for r in gaps(rows)}
    errors = []
    for bug, _, node_id, _ in KNOWN_MISSES:
        row = by_id.get(node_id)
        if row is None:
            errors.append(f"{bug}: {node_id} が台帳の対象に無い")
        elif row.node_id not in listed and (row.gap > 0 or row.status == "unported"):
            errors.append(f"{bug}: {node_id} が一覧に無い（既知の漏れを拾えていない）")
    return errors


def _short(row: Row) -> str:
    import spec_port_gaps_render

    return spec_port_gaps_render._short(row)


def render_header(tag: str) -> list[str]:
    import spec_port_gaps_render

    return spec_port_gaps_render.render_header(tag, MODULES, PRIORITY_ORDER, PRIORITY_REASON)


def render_summary(found: list[Row]) -> list[str]:
    import spec_port_gaps_render

    return spec_port_gaps_render.render_summary(found, MODULES, PRIORITY_ORDER)


def render_known(rows: list[Row]) -> list[str]:
    import spec_port_gaps_render

    return spec_port_gaps_render.render_known(rows, gaps(rows), KNOWN_MISSES, UNCATCHABLE)


def render_gaps(found: list[Row]) -> list[str]:
    import spec_port_gaps_render

    return spec_port_gaps_render.render_gaps(found)


def render_unmatched(rows: list[Row]) -> list[str]:
    import spec_port_gaps_render

    return spec_port_gaps_render.render_unmatched(rows)


def render(rows: list[Row], tag: str) -> str:
    found = gaps(rows)
    parts = (render_header(tag), render_summary(found), render_known(rows), render_gaps(found), render_unmatched(rows))
    return "\n".join(line for part in parts for line in part).rstrip("\n") + "\n"


def generate(ledger: Path, crates: Path, pekko: Path) -> tuple[str, list[str]]:
    baseline = pekko_baseline.load()
    pekko_baseline.source_tag(baseline, pekko)
    impl = index_implementation(crates, pekko)
    rows = build_rows(rollup.load_nodes(str(ledger)), impl)
    return render(rows, baseline.tag), known_miss_errors(rows)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("command", choices=("render", "check"))
    parser.add_argument("--ledger", type=Path, default=DEFAULT_LEDGER)
    parser.add_argument("--crates", type=Path, default=DEFAULT_CRATES)
    parser.add_argument("--pekko", type=Path, default=None)
    parser.add_argument("--out", type=Path, default=DEFAULT_OUT)
    args = parser.parse_args(argv)
    pekko = args.pekko or pekko_baseline.source_root()
    try:
        text, errors = generate(args.ledger, args.crates, pekko)
    except (pekko_baseline.BaselineError, RuntimeError) as error:
        print(error, file=sys.stderr)
        return 2
    for error in errors:
        print(error, file=sys.stderr)
    if args.command == "render":
        args.out.write_text(text, encoding="utf-8")
        return 1 if errors else 0
    return report_diff(args.out, text) or (1 if errors else 0)


def report_diff(out: Path, text: str) -> int:
    current = out.read_text(encoding="utf-8") if out.is_file() else ""
    if current == text:
        print(f"{out.name}: 差なし")
        return 0
    diff = difflib.unified_diff(
        current.splitlines(), text.splitlines(), f"{out.name}（現在）", f"{out.name}（再生成）", lineterm=""
    )
    print("```diff\n" + "\n".join(diff) + "\n```")
    return 1


if __name__ == "__main__":
    sys.exit(main())
