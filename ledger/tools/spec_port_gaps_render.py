# SPDX-License-Identifier: Apache-2.0
"""Markdown rendering helpers for spec_port_gaps.py."""

from __future__ import annotations


def _short(row) -> str:
    """原典のパッケージより後ろ。scala-2 などの版ごとの置き場所は、区別できるよう括弧で足す。"""
    short = row.node_id.partition("/org/apache/pekko/")[2] or row.node_id
    source_dir = row.node_id.partition("/src/test/")[2].split("/", 1)[0]
    return short if source_dir in ("scala", "java", "") else f"{short}（{source_dir}）"


def _cases(row) -> str:
    return f"約 {row.total}" if row.approx else str(row.total)


def _evidence(row) -> str:
    ev = row.evidence
    return "" if ev is None else f"`{ev.name}`（`{ev.path}`）"


def render_header(tag: str, modules, priority_order, priority_reason) -> list[str]:
    return [
        f"# 原典 {tag} の Spec の移植の不足（実装の根拠が見つかった機能）",
        "",
        "この文書は `ledger/tools/spec_port_gaps.py render` が生成する。手で直さない。"
        "差は `check` で出る（定時の CI が報告する）。",
        "",
        "## 読み方",
        "",
        f"- 行は台帳のノード（原典の試験ファイル）。対象は fraktor に crate がある {', '.join(modules)}。"
        "`do_not_port` と `not_built` のノードは除く",
        "- red と green のノードは、原典の件数から移植・承認済みの除外・作らないを引いた残りを不足とする",
        "- unported のノードは、Spec の主題（クラス名から Spec・Test を外した名前）が fraktor の本番コードに"
        "あるときだけ載せる。根拠は、原典の定義ファイル（`.scala`）を挙げたコメント、名前がその語で始まる型、"
        "その語のファイル名の順に探す。根拠は名前の一致による候補で、実装の確認ではない（型やファイルの"
        "名前が主題の語で始まるだけのものを含む）",
        "- 件数は台帳の `cases`（数えた件数）を使い、数えていないノードだけ `test_cases_approx`（概数、「約」と書く）を使う。"
        "unported でも移植済みの件数が台帳にあれば引く",
        "- 優先度は原典のパッケージで決める: " + "。".join(f"{p} は{priority_reason[p]}" for p in priority_order),
        "",
    ]


def render_summary(found, modules, priority_order) -> list[str]:
    lines = ["## 集計", "", "| モジュール | 優先度 | ノード | 不足のケース |", "|---|---|---|---|"]
    for module in modules:
        for priority in priority_order:
            rows = [r for r in found if r.module == module and r.priority == priority]
            if rows:
                lines.append(f"| {module} | {priority} | {len(rows)} | {sum(r.gap for r in rows)} |")
    total = sum(r.gap for r in found)
    lines += ["", f"合計 {len(found)} ノード、不足 {total} ケース（数えていないノードは概数）。", ""]
    return lines


def render_known(rows, found, known_misses, uncatchable) -> list[str]:
    listed = {r.node_id for r in found}
    by_id = {r.node_id: r for r in rows}
    lines = [
        "## 既知の漏れの検出（負の対照）",
        "",
        "原典の試験を先に移していれば見つかった漏れが、一覧に載ることを確かめる。"
        "移植の不足が残ったまま載らなければ `check` が失敗する（移植が済んで消えるのは正しい）。",
        "",
        "| bug | 漏れ | ノード | 拾えたはずの原典のケース | 一覧での扱い |",
        "|---|---|---|---|---|",
    ]
    for bug, what, node_id, case in known_misses:
        row = by_id.get(node_id)
        if row is None:
            where = "台帳の対象に無い"
        elif row.node_id in listed:
            where = f"{row.priority}・{row.status}・不足 {row.gap}"
        else:
            where = "移植済み（不足 0）" if row.gap == 0 and row.status != "unported" else "載っていない"
        lines.append(f'| {bug} | {what} | `{node_id.rsplit("/", 1)[-1]}` | "{case}" | {where} |')
    lines += [
        "",
        "件数の突き合わせでは見つからない漏れもある。これらは原典の実装との読み合わせで見つかった。",
        "",
        "| bug | 漏れ | 見つからない理由 |",
        "|---|---|---|",
    ]
    lines += [f"| {bug} | {what} | {why} |" for bug, what, why in uncatchable]
    return lines + [""]


def render_gaps(found) -> list[str]:
    lines = [
        "## 一覧（実装の根拠があり、移植が足りないノード。unported の根拠は名前の一致による候補）",
        "",
        "| 優先度 | モジュール | 原典 | 状態 | 原典の件数 | 移植 | 除外・作らない | 不足 | 実装の根拠 |",
        "|---|---|---|---|---|---|---|---|---|",
    ]
    for r in found:
        lines.append(
            f"| {r.priority} | {r.module} | `{_short(r)}` | {r.status} | {_cases(r)} | "
            f"{r.ported} | {r.accounted} | {r.gap} | {_evidence(r)} |"
        )
    return lines + [""]


def render_unmatched(rows) -> list[str]:
    unmatched = [r for r in rows if r.evidence is None]
    lines = [
        "## 実装の根拠が見つからない未移植のノード",
        "",
        "主題が fraktor の本番コードに見つからなかったノード。実装があるのに漏れたものがあれば、"
        "主題の名前と fraktor の名前がずれている。",
        "",
        "| モジュール | 原典 | 原典の件数 |",
        "|---|---|---|",
    ]
    lines += [f"| {r.module} | `{_short(r)}` | {_cases(r)} |" for r in unmatched]
    return lines + [""]
