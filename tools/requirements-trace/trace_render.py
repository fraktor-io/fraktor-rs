#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""トレーサビリティの表を Markdown で出す（#1826）。生成物で、リポジトリには置かない。"""

from __future__ import annotations

import re
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

from trace_ledger import case_counts
from trace_refs import pending_domains
from trace_rules import Context

GITHUB_STEP_SUMMARY_LIMIT_BYTES = 1024 * 1024
DEFAULT_SUMMARY_MAX_BYTES = 64 * 1024
DEFAULT_ARTIFACT_NAME = "requirements-trace-tables"
DOMAIN_NAME_PATTERN = re.compile(r"^[a-z0-9][a-z0-9_-]*$")


@dataclass(frozen=True)
class DomainTableStats:
    domain: str
    filename: str
    ears_count: int
    scenarios_count: int
    gaps_count: int
    cases_total: int
    cases_bound: int
    cases_excluded: int
    cases_other_domain: int
    cases_holes: int
    rendered_bytes: int
    rendered_lines: int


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


def _format_kib(size_bytes: int) -> str:
    return f"{size_bytes / 1024:,.1f} KiB"


def _validate_domain_name(name: str) -> None:
    if not DOMAIN_NAME_PATTERN.fullmatch(name):
        raise ValueError(f"invalid domain name for output filename: {name!r}")


def _md_code_cell(value: str) -> str:
    """Format `value` as a Markdown code span safe inside a GFM table cell."""
    cleaned = value.replace("\r", " ").replace("\n", " ").replace("|", r"\|")
    longest = max((len(match.group(0)) for match in re.finditer(r"`+", cleaned)), default=0)
    fence = "`" * (longest + 1)
    if (
        cleaned.startswith("`")
        or cleaned.endswith("`")
        or (cleaned.startswith(" ") and cleaned.endswith(" ") and cleaned.strip())
    ):
        return f"{fence} {cleaned} {fence}"
    return f"{fence}{cleaned}{fence}"


def render_tables_to_dir(ctxs: Sequence[Context], out_dir: Path) -> list[DomainTableStats]:
    """Write every domain's full rendered Markdown table to `out_dir/<domain>.md`."""
    ordered = sorted(ctxs, key=lambda c: c.domain.name)
    for ctx in ordered:
        _validate_domain_name(ctx.domain.name)
    out_dir.mkdir(parents=True, exist_ok=True)
    expected = {f"{ctx.domain.name}.md" for ctx in ordered}
    for existing in out_dir.glob("*.md"):
        if existing.name not in expected and (existing.is_file() or existing.is_symlink()):
            existing.unlink()
    entries: list[DomainTableStats] = []
    for ctx in ordered:
        name = ctx.domain.name
        filename = f"{name}.md"
        text = render(ctx)
        (out_dir / filename).write_text(text, encoding="utf-8")
        counts = case_counts(ctx)
        entries.append(
            DomainTableStats(
                domain=name,
                filename=filename,
                ears_count=len(ctx.ears),
                scenarios_count=len(ctx.scenarios),
                gaps_count=len(ctx.gaps),
                cases_total=counts.total,
                cases_bound=counts.bound,
                cases_excluded=counts.excluded,
                cases_other_domain=counts.other_domain,
                cases_holes=counts.holes,
                rendered_bytes=len(text.encode("utf-8")),
                rendered_lines=len(text.splitlines()),
            )
        )
    return entries


def _summary_row(entry: DomainTableStats) -> str:
    hole_word = "hole" if entry.cases_holes == 1 else "holes"
    cases_cell = f"{entry.cases_bound}/{entry.cases_total} ({entry.cases_holes} {hole_word})"
    size_cell = f"{_format_kib(entry.rendered_bytes)} ({entry.rendered_lines:,} lines)"
    return (
        f"| {_md_code_cell(entry.domain)} | {entry.ears_count} | {entry.scenarios_count} | "
        f"{entry.gaps_count} | {cases_cell} | {_md_code_cell(entry.filename)} | {size_cell} |"
    )


def _truncation_notice(shown: int, total: int, max_bytes: int, artifact_code: str) -> str:
    return (
        f"\n_Truncated: showing {shown} of {total} domains to stay within the "
        f"{max_bytes:,}-byte step summary budget. See workflow artifact {artifact_code} "
        "for all domain tables._\n"
    )


def _minimal_pointer(artifact_code: str) -> str:
    return f"_Truncated: artifact {artifact_code}._\n"


def _short_fallback(artifact_code: str, domain_count: int, max_bytes: int) -> str:
    with_heading = (
        f"## Requirements Traceability Tables\n\n"
        f"_Truncated: see workflow artifact {artifact_code} ({domain_count} domains)._\n"
    )
    if len(with_heading.encode("utf-8")) <= max_bytes:
        return with_heading
    return _minimal_pointer(artifact_code)


def render_summary(
    entries: Sequence[DomainTableStats],
    *,
    artifact_name: str = DEFAULT_ARTIFACT_NAME,
    max_bytes: int = DEFAULT_SUMMARY_MAX_BYTES,
) -> str:
    """Render a compact Markdown summary strictly bounded below GitHub Actions' 1,024 KiB cap."""
    artifact_code = _md_code_cell(artifact_name)
    min_bytes = len(_minimal_pointer(artifact_code).encode("utf-8"))
    if not (min_bytes <= max_bytes < GITHUB_STEP_SUMMARY_LIMIT_BYTES):
        raise ValueError(
            f"max_bytes must be between {min_bytes} and {GITHUB_STEP_SUMMARY_LIMIT_BYTES - 1} "
            f"to preserve artifact pointer {artifact_name!r}, got {max_bytes}"
        )
    ordered = sorted(entries, key=lambda entry: entry.domain)
    total_bytes = sum(entry.rendered_bytes for entry in ordered)
    total_lines = sum(entry.rendered_lines for entry in ordered)
    header = [
        "## Requirements Traceability Tables",
        "",
        (
            f"Full per-domain traceability tables are generated for workflow artifact {artifact_code} "
            f"({len(ordered)} domains, {_format_kib(total_bytes)}, {total_lines:,} lines total)."
        ),
        "",
        "| Domain | EARS | Scenarios | Gaps | Source cases (bound/total, holes) | File | Size |",
        "|---|---:|---:|---:|---|---|---:|",
    ]
    rows = [_summary_row(entry) for entry in ordered]
    full = "\n".join([*header, *rows]) + "\n"
    if len(full.encode("utf-8")) <= max_bytes:
        return full

    prefix = "\n".join(header) + "\n"
    zero_notice = _truncation_notice(0, len(rows), max_bytes, artifact_code)
    if len((prefix + zero_notice).encode("utf-8")) > max_bytes:
        return _short_fallback(artifact_code, len(ordered), max_bytes)

    kept: list[str] = []
    used_bytes = len(prefix.encode("utf-8"))
    for row in rows:
        row_bytes = len((row + "\n").encode("utf-8"))
        notice_bytes = len(_truncation_notice(len(kept) + 1, len(rows), max_bytes, artifact_code).encode("utf-8"))
        if used_bytes + row_bytes + notice_bytes > max_bytes:
            break
        kept.append(row)
        used_bytes += row_bytes
    return "\n".join([*header, *kept]) + "\n" + _truncation_notice(len(kept), len(rows), max_bytes, artifact_code)
