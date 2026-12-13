#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""トレーサビリティの表を Markdown で出す（#1826）。生成物で、リポジトリには置かない。"""

from __future__ import annotations

from trace_ledger import case_counts
from trace_refs import pending_domains
from trace_rules import Context


def _cell(values) -> str:
    return "<br>".join(f"`{v}`" for v in values) or "—"


def _scenarios_by_ears(ctx: Context) -> dict[str, list[str]]:
    found: dict[str, list[str]] = {}
    for scenario in ctx.scenarios:
        for ears_id in scenario.tagged("EARS-"):
            found.setdefault(ears_id, []).append(scenario.scenario_id or f"line {scenario.line}")
    return found


def forward(ctx: Context) -> list[str]:
    rows = ["| SRS | EARS | 定型 | シナリオ | Quint の run | 負の対照か GAP | 状態 |", "|---|---|---|---|---|---|---|"]
    by_ears = _scenarios_by_ears(ctx)
    for ears_id, item in sorted(ctx.ears.items()):
        scenarios = by_ears.get(ears_id, [])
        runs = sorted({r for s in scenarios for r in (ctx.scenario_links.get(s) or {}).get("quint_runs") or []})
        controls = sorted(r for r, c in ctx.negative_controls.items() if ears_id in (c.get("ears_ids") or []))
        controls += sorted(
            f"{g}（{v.get('issue')}）" for g, v in ctx.gaps.items() if ears_id in (v.get("ears_ids") or [])
        )
        rows.append(
            f"| {item.get('parent')} | {ears_id} | {item.get('pattern')} | {_cell(scenarios)} | "
            f"{_cell(runs)} | {_cell(controls)} | {item.get('status')} |"
        )
    return rows


def backward(ctx: Context) -> list[str]:
    """Quint の名前から、結んだシナリオと EARS へさかのぼる。"""
    rows = ["| 種類 | Quint の名前 | シナリオ | EARS |", "|---|---|---|---|"]
    tags = {s.scenario_id: s.tagged("EARS-") for s in ctx.scenarios}
    for kind, names, key in (
        ("run", ctx.symbols.runs, "quint_runs"),
        ("invariant", ctx.symbols.invariants, "quint_invariants"),
        ("action", ctx.symbols.actions, "quint_actions"),
    ):
        for name in sorted(names):
            scenarios = sorted(s for s, link in ctx.scenario_links.items() if name in (link.get(key) or []))
            ears = sorted({e for s in scenarios for e in tags.get(s, [])})
            control = ctx.negative_controls.get(name) if kind == "run" else None
            breaking = [r for r, c in ctx.negative_controls.items() if name in (c.get("breaks") or [])]
            if control:
                ears = sorted(set(ears) | set(control.get("ears_ids") or []))
                scenarios = [*scenarios, "（負の対照）"]
            if breaking:
                scenarios = [*scenarios, *(f"{r} が破る" for r in breaking)]
            rows.append(f"| {kind} | `{name}` | {', '.join(scenarios) or '—'} | {_cell(ears)} |")
    return rows


def cases(ctx: Context) -> list[str]:
    rows = [
        case_counts(ctx).render(),
        "",
        "| 台帳のノード | 原典のケース | シナリオ | GAP | ほかの領域・外した行 |",
        "|---|---|---|---|---|",
    ]
    for entry in ctx.domain.links.get("source_cases") or []:
        other = entry.get("other_domain") or {}
        aside = other.get("domain", "") if isinstance(other, dict) else str(other)
        aside = aside or (entry.get("excluded") or {}).get("reason") or "—"
        gaps = [f"{g}（{(ctx.gaps.get(g) or {}).get('issue')}）" for g in entry.get("gaps") or []]
        node = str(entry.get("node")).rsplit("/", 1)[-1]
        case = entry.get("case") if entry.get("line") is None else f"{entry.get('case')}（{entry.get('line')} 行）"
        rows.append(
            f"| `{node}` | {case} | {_cell(entry.get('scenarios') or [])} | {', '.join(gaps) or '—'} | {aside} |"
        )
    return rows


def render(ctx: Context) -> str:
    pending = ", ".join(sorted(pending_domains(ctx))) or "なし"
    parts = [
        f"# {ctx.domain.name} のトレーサビリティ（生成物）",
        "",
        f"置き場待ちの領域: {pending}",
        "",
        "## 要求から仕様へ",
        "",
        *forward(ctx),
        "",
        "## 仕様から要求へ",
        "",
        *backward(ctx),
        "",
        "## 原典のケースから",
        "",
        *cases(ctx),
    ]
    return "\n".join(parts) + "\n"
