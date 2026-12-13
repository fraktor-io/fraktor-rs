#!/usr/bin/env python3
"""ゴールの needs 閉性を判定する。

使い方:
    uv run --with pyyaml python3 ledger/tools/check_needs.py \
      --ledger ledger/nodes.yaml --capabilities ledger/capabilities.yaml --goal G0b

goal 欄が指定 ID の各ノードについて、needs.testkit の各能力の provided_by が
(a) 指定 ID 自身、または (b) 所属ノードがすべて green のゴール、なら充足とする。
不足があれば一覧を出して exit 1、全充足なら exit 0。
needs.testkit が null（未抽出）のノードがあれば exit 1。該当ノードが無ければ exit 1。
"""

import argparse
import collections

import yaml
from rollup import REPO_ROOT, is_done, ledger_repo_root, lineage_problems, load_nodes, load_retired


def load_capabilities(path: str) -> dict[str, dict]:
    with open(path, encoding="utf-8") as f:
        doc = yaml.safe_load(f) or {}
    return {c["id"]: c for c in doc.get("capabilities") or []}


def green_goals(nodes: list[dict], lineage: dict | None = None, repo_root=REPO_ROOT) -> set[str]:
    """所属ノードがすべて完了したゴール（rollup の完了判定と同じ意味論）。

    rollup.is_done に加えて、退役と引き継ぎの記録に不足のあるノード（rollup.lineage_problems）を
    持つゴールは完了に数えない（能力の供給元にしない）。
    """
    lineage = lineage or {}
    if "retired" in lineage:
        # retired が配列でなければ rollup はどのゴールも完了にしないので、供給元にも数えない。
        return set()
    by_goal: dict[str, list[dict]] = collections.defaultdict(list)
    for n in nodes:
        if n.get("goal"):
            by_goal[n["goal"]].append(n)
    return {
        g
        for g, members in by_goal.items()
        if all(is_done(m, repo_root) and m.get("id") not in lineage for m in members)
    }


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--ledger", required=True)
    ap.add_argument("--capabilities", required=True)
    ap.add_argument("--goal", required=True)
    args = ap.parse_args()

    nodes = load_nodes(args.ledger)
    capabilities = load_capabilities(args.capabilities)
    done = green_goals(nodes, lineage_problems(nodes, load_retired(args.ledger)), ledger_repo_root(args.ledger)) | {
        args.goal
    }

    members = [n for n in nodes if n.get("goal") == args.goal]
    if not members:
        print(f"ゴール {args.goal}: 該当ノードなし（未発行か ID の誤り）")
        return 1

    unevaluated = [n["id"] for n in members if (n.get("needs") or {}).get("testkit") is None]
    if unevaluated:
        print(f"ゴール {args.goal}: needs.testkit が未抽出のノード {len(unevaluated)} 件:")
        for node_id in unevaluated:
            print(f"  - {node_id}")
        return 1

    shortfalls: list[tuple[str, str, object]] = []
    for n in members:
        for cap_id in n["needs"]["testkit"]:
            provided_by = capabilities.get(cap_id, {}).get("provided_by")
            if provided_by not in done:
                shortfalls.append((n["id"], cap_id, provided_by))

    print(f"ゴール {args.goal}: ノード {len(members)} 件")
    print("  前提フラグ（判定には使わない）:")
    for n in members:
        print(f"    - {n['id'].split('/')[-1]}: {n['needs'].get('premise_flags')}")

    if shortfalls:
        print(f"  未充足 {len(shortfalls)} 件:")
        for node_id, cap_id, provided_by in shortfalls:
            print(f"    - {node_id.split('/')[-1]}: {cap_id} (provided_by={provided_by})")
        return 1

    print(f"ゴール {args.goal}: needs 閉性 OK")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
