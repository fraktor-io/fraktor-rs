#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""要求の領域から外への参照（MBT・Rust の試験・原典・原典のケース・GAP・ほかの領域・review）の規則（#1826）。

原典の参照は領域ごとの pekko-snapshot.json（原典のファイルの行数とケースの一覧）と突き合わせる。
PR ごとの検査はネットワークも原典の checkout も使わない。スナップショットが原典の実物と同じかは、
毎日の定時の検査（requirements_trace.py verify-snapshot）が確かめる。
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterator

from trace_model import REQUIREMENTS, Finding
from trace_rules import ISSUE, PEKKO_REF, RUST_TEST, STATUSES, Context, review_hash


def _pekko_refs(ctx: Context) -> Iterator[tuple[str, str]]:
    for layer, items in (("srs", ctx.srs), ("ears", ctx.ears)):
        for item_id, item in items.items():
            for ref in item.get("sources") or []:
                yield f"{layer}.{item_id}", ref
    for scenario_id, link in ctx.scenario_links.items():
        for ref in link.get("pekko_sources") or []:
            yield scenario_id, ref
    for run, control in ctx.negative_controls.items():
        for ref in control.get("pekko_sources") or []:
            yield f"negative_control_runs.{run}", ref
    for name, contract in (ctx.domain.links.get("public_contracts") or {}).items():
        if isinstance(contract, dict):
            for ref in contract.get("pekko_sources") or []:
                yield name, ref


def source_case_files(ctx: Context) -> set[str]:
    """原典のケースを読むファイル（台帳のノードの id は原典のパス）。"""
    nodes = set((ctx.domain.links.get("ledger") or {}).get("nodes") or [])
    return nodes | {str(e.get("node")) for e in ctx.domain.links.get("source_cases") or []}


def check_pekko_refs(ctx: Context) -> Iterator[Finding]:
    files = (ctx.domain.snapshot or {}).get("files") or {}
    pekko = ctx.domain.links.get("pekko") or {}
    snapshot_ref = (ctx.domain.snapshot or {}).get("ref")
    if snapshot_ref != pekko.get("ref"):
        yield ctx.finding(
            "pekko-ref",
            "snapshot",
            f"pekko-snapshot.json の ref {snapshot_ref!r} が links の pekko.ref {pekko.get('ref')!r} と違う",
        )
    for where, ref in _pekko_refs(ctx):
        parsed = PEKKO_REF.match(ref)
        if not parsed:
            yield ctx.finding("pekko-ref", f"{where}:{ref}", "原典の参照が <path>:<行> か <path>:<行>-<行> でない")
            continue
        path, start = parsed["path"], int(parsed["start"])
        end = int(parsed["end"] or start)
        lines = (files.get(path) or {}).get("lines")
        if lines is None:
            yield ctx.finding(
                "pekko-ref",
                f"{where}:{ref}",
                f"{path} が pekko-snapshot.json に無い（requirements_trace.py snapshot で作り直す）",
            )
        elif not 1 <= start <= end <= lines:
            yield ctx.finding("pekko-ref", f"{where}:{ref}", f"行が原典の範囲（1-{lines}）に無い")
    referenced = {PEKKO_REF.match(r)["path"] for _, r in _pekko_refs(ctx) if PEKKO_REF.match(r)}
    referenced |= source_case_files(ctx)
    for path in sorted(set(files) - referenced):
        yield ctx.finding("pekko-ref", f"snapshot.{path}", "どこからも参照されないファイルがスナップショットにある")


def check_ears_negative_controls(ctx: Context) -> Iterator[Finding]:
    """EARS ごとに、その要求を破る負の対照の run か、結べない理由の GAP を求める。"""
    controlled = {e for c in ctx.negative_controls.values() for e in c.get("ears_ids") or []}
    gapped = {e for g in ctx.gaps.values() for e in g.get("ears_ids") or []}
    for ears_id in ctx.ears:
        if ears_id not in controlled | gapped:
            yield ctx.finding(
                "ears-negative-control", ears_id, "この EARS を破る負の対照の run も、結べない理由の GAP も無い"
            )


def check_gaps(ctx: Context) -> Iterator[Finding]:
    cited = {g for e in ctx.domain.links.get("source_cases") or [] for g in e.get("gaps") or []}
    for gap_id, gap in ctx.gaps.items():
        if not ISSUE.match(str(gap.get("issue") or "")):
            yield ctx.finding("gap", gap_id, "issue（#N）が無い。GAP は追跡の issue を持つ")
        if gap_id not in cited and not gap.get("ears_ids"):
            yield ctx.finding("gap", gap_id, "どの source_cases からも指されず、ears_ids も無い")
        for ears_id in gap.get("ears_ids") or []:
            if ears_id not in ctx.ears:
                yield ctx.finding("gap", gap_id, f"ears_ids の {ears_id} が ears.yaml に無い")


def other_domains(ctx: Context) -> Iterator[tuple[str, dict]]:
    for entry in ctx.domain.links.get("source_cases") or []:
        other = entry.get("other_domain")
        if other:
            yield f"{entry.get('node')}::{entry.get('case')}", other if isinstance(other, dict) else {"domain": other}


def pending_domains(ctx: Context) -> set[str]:
    """参照しているのに specs/requirements/<domain>/ がまだ無い領域（置き場待ち）。"""
    return {
        o["domain"]
        for _, o in other_domains(ctx)
        if ctx.tree.read(f"{REQUIREMENTS}/{o.get('domain')}/links.yaml") is None
    }


def check_other_domains(ctx: Context) -> Iterator[Finding]:
    """ほかの領域への参照。置き場がまだ無い領域は置き場待ちとして通す（一覧は report が出す）。"""
    for key, other in other_domains(ctx):
        name, spec = str(other.get("domain")), other.get("spec")
        if not re.fullmatch(r"[a-z0-9_]+", name):
            yield ctx.finding("other-domain", key, f"領域の名前 {name!r} が specs/requirements/ の名前の形でない")
        if not other.get("reason"):
            yield ctx.finding("other-domain", key, "ほかの領域に任せる理由（reason）が無い")
        if not spec or ctx.tree.read(str(spec)) is None:
            yield ctx.finding("other-domain", key, f"領域 {name} の spec {spec!r} が無い")
        contract = other.get("contract")
        if "contract" in other and (
            not isinstance(contract, str) or contract not in (ctx.domain.links.get("public_contracts") or {})
        ):
            yield ctx.finding("other-domain", key, f"contract {contract!r} が public_contracts に無い")


def _mentions_run(reason: str, run: str) -> bool:
    """除外理由に run 名が識別子境界つきで含まれるか（部分一致による別 run 誤免除を防ぐ）。"""
    return bool(re.search(rf"(?<![A-Za-z0-9_:]){re.escape(run)}(?![A-Za-z0-9_:])", reason))


def check_mbt_and_rust(ctx: Context) -> Iterator[Finding]:
    replays: dict[str, dict | None] = {}
    for where, link in [*ctx.scenario_links.items(), *ctx.negative_controls.items()]:
        runs = link.get("quint_runs") or ([where] if where in ctx.negative_controls else [])
        reason = str(link.get("mbt_excluded_reason") or "")
        run_specs = {r: ctx.run_specs[r] for r in runs if r in ctx.run_specs}
        allowed_specs = set(run_specs.values()) if run_specs else ctx.spec_paths
        covered_specs: set[str] = set()
        for path in link.get("mbt_replays") or []:
            if path not in replays:
                text = ctx.tree.read(path)
                replays[path] = json.loads(text) if text else None
            replay = replays[path]
            if replay is None:
                yield ctx.finding("mbt", f"{where}.{path}", "MBT の再生の登録が無い")
            elif replay.get("spec") not in allowed_specs:
                expected = ", ".join(sorted(allowed_specs)) or repr(ctx.domain.quint.get("spec"))
                yield ctx.finding("mbt", f"{where}.{path}", f"再生の spec {replay.get('spec')!r} が {expected} に無い")
            else:
                replay_spec = replay.get("spec")
                covered_specs.add(replay_spec)
                excluded = set(replay.get("excluded_runs") or [])
                for run, spec in run_specs.items():
                    if spec != replay_spec:
                        continue
                    bare = run.split("::", 1)[-1]
                    if bare in excluded and not _mentions_run(reason, run):
                        yield ctx.finding(
                            "mbt", f"{where}.{bare}", f"{bare} は {path} の excluded_runs にあり再生されない"
                        )
        if runs and not link.get("mbt_replays") and not reason:
            yield ctx.finding("mbt", where, "mbt_replays も mbt_excluded_reason も無い")
        elif link.get("mbt_replays"):
            for run, spec in run_specs.items():
                if spec not in covered_specs and not _mentions_run(reason, run):
                    yield ctx.finding("mbt", f"{where}.{run}", f"{run} の仕様 {spec!r} に対応する mbt_replays が無い")
        for test in link.get("rust_tests") or []:
            yield from _check_rust_test(ctx, where, test)


def _check_rust_test(ctx: Context, where: str, test: str) -> Iterator[Finding]:
    parsed = RUST_TEST.match(test)
    if not parsed:
        yield ctx.finding("rust-test", f"{where}.{test}", "Rust の試験が <path>.rs::<関数名> の形でない")
        return
    text = ctx.tree.read(parsed["path"])
    if text is None:
        yield ctx.finding("rust-test", f"{where}.{test}", f"{parsed['path']} が無い")
    elif not re.search(rf"\bfn\s+{parsed['name']}\s*[<(]", text):
        yield ctx.finding("rust-test", f"{where}.{test}", f"{parsed['path']} に fn {parsed['name']} が無い")


def _review_items(ctx: Context) -> Iterator[tuple[str, dict, dict | None]]:
    """(鍵、ハッシュする中身、review の記録)。シナリオは本文と links の結びをハッシュする。"""
    for layer, items in (("srs", ctx.srs), ("ears", ctx.ears)):
        for item_id, item in items.items():
            yield f"{layer}.{item_id}", item, item
    by_id = {s.scenario_id: s for s in ctx.scenarios if s.scenario_id}
    for scenario_id, link in ctx.scenario_links.items():
        scenario = by_id.get(scenario_id)
        if scenario is None:
            continue
        status = (scenario.tagged("status:") or ["status:"])[0].removeprefix("status:")
        body = {
            "name": scenario.name,
            "steps": scenario.steps,
            "tags": sorted(t for t in scenario.tags if not t.startswith("@status:")),
            **link,
        }
        yield f"scenario.{scenario_id}", body, {**link, "status": status}


def check_review(ctx: Context) -> Iterator[Finding]:
    for key, body, record in _review_items(ctx):
        status = (record or {}).get("status")
        if status not in STATUSES:
            yield ctx.finding("review", key, f"status {status!r} が reverse-draft でも reviewed でもない")
        elif status == "reviewed":
            if not record.get("reviewed_by") or not record.get("reviewed_at"):
                yield ctx.finding("review", key, "reviewed なのに reviewed_by か reviewed_at が空")
            if record.get("reviewed_hash") != review_hash(body):
                yield ctx.finding(
                    "review",
                    key,
                    "reviewed の後に中身が変わった（reverse-draft に戻して見直しを受ける）"
                    f"。今のハッシュは {review_hash(body)}",
                )
