#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""原典のケースを台帳（ledger/nodes.yaml）の行を親にして結ぶ規則と、領域ごとの数（#1826）。

台帳を2つに割らない（オーナー 2026-12-07）。ケースは (台帳のノードの id, ケースの名前) で名指しし、
requirements の側で別の名前に書き直さない。同じノードに同じ名前のケースが2つ以上あるときは、
source_cases の行に line（スナップショットのケースの行）を書いて1つを名指しできる。台帳はノードごとのケースの数と、オーナーが承認して外した
ケース（cases.excluded）を持つ。ケースの一覧そのものは原典から読むので、領域のスナップショットの
cases を使う。
"""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass

import yaml
from trace_model import Finding, Tree
from trace_rules import Context

LEDGER = "ledger/nodes.yaml"
BINDINGS = ("scenarios", "gaps", "other_domain", "excluded")
DIFFERENCES_PREFIX = "docs/pekko-differences/"


def ledger_nodes(tree: Tree) -> dict[str, dict]:
    """台帳のノードを id で引く表。同じ木は1度だけ読む（1300 ノードある）。"""
    cached = getattr(tree, "ledger_cache", None)
    if cached is None:
        loader = getattr(yaml, "CSafeLoader", yaml.SafeLoader)
        loaded = yaml.load(tree.read(LEDGER) or "", Loader=loader) or {}
        cached = {n["id"]: n for n in loaded.get("nodes") or [] if isinstance(n, dict) and "id" in n}
        tree.ledger_cache = cached
    return cached


def claimed_nodes(ctx: Context) -> list[str]:
    return list((ctx.domain.links.get("ledger") or {}).get("nodes") or [])


def _snapshot_cases(ctx: Context, node: str) -> list[dict]:
    return (((ctx.domain.snapshot or {}).get("files") or {}).get(node) or {}).get("cases") or []


def _bound(ctx: Context) -> dict[tuple, dict]:
    """source_cases を (ノード, 名前) で、line を書いた行は (ノード, 名前, 行) で引く表。"""
    table: dict[tuple, dict] = {}
    for entry in ctx.domain.links.get("source_cases") or []:
        key = (entry.get("node"), entry.get("case"))
        line = entry.get("line")
        table[key if line is None else (*key, line)] = entry
    return table


def _entry_for(bound: dict[tuple, dict], node_id: str, case: dict) -> dict | None:
    return bound.get((node_id, case["name"], case["line"])) or bound.get((node_id, case["name"]))


def _ledger_excluded(node: dict) -> dict[str, dict]:
    return {e.get("name"): e for e in (node.get("cases") or {}).get("excluded") or [] if e.get("approved_by")}


def check_source_cases(ctx: Context) -> Iterator[Finding]:
    nodes = ledger_nodes(ctx.tree)
    entries = ctx.domain.links.get("source_cases") or []
    bound = _bound(ctx)
    for node_id in claimed_nodes(ctx):
        node = nodes.get(node_id)
        if node is None:
            yield ctx.finding("ledger", node_id, "ledger/nodes.yaml にこのノードが無い")
            continue
        cases = _snapshot_cases(ctx, node_id)
        total = (node.get("cases") or {}).get("total")
        if isinstance(total, int) and total != len(cases):
            yield ctx.finding("ledger", node_id, f"台帳のケースの数 {total} が原典のケースの数 {len(cases)} と違う")
        excluded = _ledger_excluded(node)
        for case in cases:
            if _entry_for(bound, node_id, case) is None and case["name"] not in excluded:
                yield ctx.finding(
                    "source-case",
                    f"{node_id}::{case['name']}",
                    f"原典のケース（{case['line']} 行）が EARS にも、外した行にも、GAP にも、ほかの領域にも結ばれていない",
                )
    for entry in entries:
        yield from _check_entry(ctx, entry, nodes)


def _check_entry(ctx: Context, entry: dict, nodes: dict[str, dict]) -> Iterator[Finding]:
    node_id, name, line = entry.get("node"), entry.get("case"), entry.get("line")
    key = f"{node_id}::{name}" + (f"@{line}" if line is not None else "")
    if node_id not in nodes:
        yield ctx.finding("source-case", key, "ノードが ledger/nodes.yaml に無い")
    cases = _snapshot_cases(ctx, node_id)
    if name not in {c["name"] for c in cases}:
        yield ctx.finding("source-case", key, "原典のそのノードにこの名前のケースが無い（スナップショットを見る）")
    elif line is not None and not any(c["name"] == name and c["line"] == line for c in cases):
        yield ctx.finding(
            "source-case", key, f"原典のそのノードの {line} 行にこの名前のケースが無い（スナップショットを見る）"
        )
    if not any(entry.get(b) for b in BINDINGS):
        yield ctx.finding("source-case", key, f"結び（{', '.join(BINDINGS)} のどれか）が無い")
    for scenario_id in entry.get("scenarios") or []:
        if scenario_id not in ctx.scenario_links:
            yield ctx.finding("source-case", key, f"シナリオ {scenario_id} が links.yaml に無い")
    for gap in entry.get("gaps") or []:
        if gap not in ctx.gaps:
            yield ctx.finding("source-case", key, f"GAP {gap} が gaps に無い")
    excluded = entry.get("excluded")
    if excluded and not (
        isinstance(excluded, dict)
        and excluded.get("reason")
        and _approved(ctx, nodes.get(node_id) or {}, name, str(excluded.get("approval", "")))
    ):
        yield ctx.finding(
            "source-case",
            key,
            "外した行に理由が無いか、承認の記録が無い（ledger/nodes.yaml の "
            "cases.excluded に approved_by つきの同じケースの行か、docs/pekko-differences/<id>.yaml に"
            "そのケースの名前を書いた行が要る）",
        )


def _yaml_strings(value: object) -> Iterator[str]:
    if isinstance(value, str):
        yield value
    elif isinstance(value, dict):
        for item in value.values():
            yield from _yaml_strings(item)
    elif isinstance(value, list):
        for item in value:
            yield from _yaml_strings(item)


def _approved(ctx: Context, node: dict, case: str, approval: str) -> bool:
    """承認の場所に、そのケースを承認した記録が実在するか。場所の名前だけでは通さない。"""
    if approval == LEDGER:
        return case in _ledger_excluded(node)
    if approval.startswith(DIFFERENCES_PREFIX) and approval.endswith(".yaml") and ".." not in approval.split("/"):
        raw = ctx.tree.read(approval)
        if raw is None:
            return False
        try:
            doc = yaml.safe_load(raw)
        except yaml.YAMLError:
            return False
        return any(case in text for text in _yaml_strings(doc))
    return False


@dataclass
class CaseCounts:
    """領域が受け持つ台帳のノードのケースの数。穴は Quint に結べていない（GAP だけの）ケース。"""

    total: int = 0
    bound: int = 0
    excluded: int = 0
    other_domain: int = 0
    holes: int = 0

    def render(self) -> str:
        return (
            f"原典のケース {self.total}：結べた {self.bound}、外した {self.excluded}、"
            f"ほかの領域 {self.other_domain}、穴 {self.holes}"
        )


def case_counts(ctx: Context) -> CaseCounts:
    counts = CaseCounts()
    nodes = ledger_nodes(ctx.tree)
    bound = _bound(ctx)
    for node_id in claimed_nodes(ctx):
        excluded = _ledger_excluded(nodes.get(node_id) or {})
        for case in _snapshot_cases(ctx, node_id):
            counts.total += 1
            entry = _entry_for(bound, node_id, case) or {}
            if entry.get("scenarios"):
                counts.bound += 1
            elif case["name"] in excluded or entry.get("excluded"):
                counts.excluded += 1
            elif entry.get("other_domain"):
                counts.other_domain += 1
            else:
                counts.holes += 1
    return counts
