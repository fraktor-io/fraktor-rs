#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Surgical draft updates of stream nodes in ledger/nodes.yaml."""

from __future__ import annotations

import collections
import json
import os
import pathlib
import sys

from stream_inventory_specs import (
    SPEC_TEST_RE,
    STREAM_MODULES,
    git_ls_tree,
    git_resolve_commit,
    git_show_text,
    inspect_spec_text,
)


def _locate_stream_block(raw_lines: list[str]) -> tuple[int, int]:
    start_idx = None
    end_idx = None
    for idx, line in enumerate(raw_lines):
        if not line.startswith("- id: "):
            continue
        is_stream = any(line.startswith(f"- id: {m}/") for m in STREAM_MODULES)
        if is_stream and start_idx is None:
            start_idx = idx
        elif not is_stream and start_idx is not None and end_idx is None:
            end_idx = idx
            break
    if start_idx is None:
        raise RuntimeError("No stream nodes found in ledger/nodes.yaml")
    return start_idx, (len(raw_lines) if end_idx is None else end_idx)


def _render_new_node(node: dict) -> list[str]:
    return [
        f"- id: {node['id']}\n",
        f"  name: {node['name']}\n",
        f"  kind: {node['kind']}\n",
        "  pekko:\n",
        f"    module: {node['pekko']['module']}\n",
        f"    class: {node['pekko']['class']}\n",
        f"    test_cases_approx: {node['pekko']['test_cases_approx']}\n",
        f"  status: {node['status']}\n",
        "  triage:\n",
        "    kind: pending\n",
        "    reason: null\n",
        "  needs:\n",
        "    testkit: null\n",
        "    premise_flags: null\n",
        "  depends_on_impl:\n",
        "    modules: []\n",
        "    coverage: approx\n",
        "  cases:\n",
        "    total: null\n",
        "    ported: null\n",
        "    passing: null\n",
        "    excluded: []\n",
        "  rust:\n",
        "    crate: null\n",
        "    test_file: null\n",
        "  goal: null\n",
    ]


def _unverified_reason(info: dict, *, is_new: bool) -> str:
    if is_new:
        if info["lang"] == "java":
            return "v2.0.0 新規 / Java (JUnit)"
        if info["legacy_verified"]:
            return "v2.0.0 新規（ledger_scala_cases 一致）"
        if info["legacy_accounted"] is True and info["case_count"] == 0:
            return "v2.0.0 新規 / 直接宣言 0 件（継承・fixture のため未確認）"
        return "v2.0.0 新規 / ledger_scala_cases accounted=False"
    if info["lang"] == "java":
        return "Java (JUnit)"
    if info["tck_base"] is not None:
        return f"TCK ({info['tck_base']})"
    if info["legacy_accounted"] is True and info["legacy_case_count"] != info["case_count"]:
        return (
            f"ledger_scala_cases 不一致 (legacy={info['legacy_case_count']} vs stream_inventory={info['case_count']})"
        )
    if info["legacy_accounted"] is True and info["case_count"] == 0:
        return "直接宣言 0 件（継承・fixture のため未確認）"
    return "ledger_scala_cases accounted=False"


def _apply_surgical_edits(
    stream_lines: list[str], approx_updates: dict[str, int], added_nodes: list[dict]
) -> list[str]:
    import yaml

    node_chunks: list[tuple[str, str, list[str]]] = []
    cur_id = ""
    cur_mod = ""
    cur_lines: list[str] = []
    for line in stream_lines:
        if line.startswith("- id: "):
            if cur_lines:
                node_chunks.append((cur_id, cur_mod, cur_lines))
            parsed_id = yaml.safe_load(line[len("- id: ") :])
            cur_id = str(parsed_id) if parsed_id is not None else ""
            cur_mod = cur_id.split("/", 1)[0]
            cur_lines = [line]
        else:
            cur_lines.append(line)
    if cur_lines:
        node_chunks.append((cur_id, cur_mod, cur_lines))

    added_by_mod: dict[str, list[dict]] = collections.defaultdict(list)
    for node in added_nodes:
        added_by_mod[node["pekko"]["module"]].append(node)

    last_idx_by_mod = {mod: idx for idx, (_, mod, _) in enumerate(node_chunks)}
    out_lines: list[str] = []
    for idx, (nid, mod, chunk) in enumerate(node_chunks):
        if nid in approx_updates:
            new_val = approx_updates[nid]
            chunk = [
                f"    test_cases_approx: {new_val}\n" if line.startswith("    test_cases_approx:") else line
                for line in chunk
            ]
        out_lines.extend(chunk)
        if last_idx_by_mod.get(mod) == idx and mod in added_by_mod:
            for new_node in added_by_mod.pop(mod):
                out_lines.extend(_render_new_node(new_node))
    for remaining in added_by_mod.values():
        for new_node in remaining:
            out_lines.extend(_render_new_node(new_node))
    return out_lines


def _build_new_node(path: str, info: dict) -> dict:
    return {
        "id": path,
        "name": f"{info['module']}:{info['class']}",
        "kind": "test",
        "pekko": {"module": info["module"], "class": info["class"], "test_cases_approx": info["case_count"]},
        "status": "unported",
    }


def _plan_stream_updates(
    stream_nodes: list[dict], spec_info: dict[str, dict]
) -> tuple[list[dict], list[dict], list[dict], int]:
    existing_by_id = {n["id"]: n for n in stream_nodes}
    updated_approx: list[dict] = []
    unverified_list: list[dict] = []
    preserved_non_unported = 0

    for node in stream_nodes:
        if node.get("status") != "unported":
            preserved_non_unported += 1
            continue
        info = spec_info.get(node["id"])
        if info is None:
            continue
        old_approx = node["pekko"].get("test_cases_approx")
        if info["legacy_verified"]:
            if old_approx != info["case_count"]:
                updated_approx.append({"id": node["id"], "before": old_approx, "after": info["case_count"]})
        else:
            unverified_list.append(
                {
                    "id": node["id"],
                    "module": info["module"],
                    "is_new_v2": False,
                    "reason": _unverified_reason(info, is_new=False),
                    "ledger_approx": old_approx,
                    "stream_inventory_count": info["case_count"],
                    "legacy_accounted": info["legacy_accounted"],
                    "legacy_count": info["legacy_case_count"],
                }
            )

    added_nodes: list[dict] = []
    for path, info in spec_info.items():
        if path in existing_by_id:
            continue
        added_nodes.append(_build_new_node(path, info))
        unverified_list.append(
            {
                "id": path,
                "module": info["module"],
                "is_new_v2": True,
                "reason": _unverified_reason(info, is_new=True),
                "ledger_approx": info["case_count"],
                "stream_inventory_count": info["case_count"],
                "legacy_accounted": info["legacy_accounted"],
                "legacy_count": info["legacy_case_count"],
            }
        )
    return updated_approx, added_nodes, unverified_list, preserved_non_unported


def _paths_refer_to_same_file(first: pathlib.Path, second: pathlib.Path) -> bool:
    if first.exists() and second.exists():
        return os.path.samefile(first, second)
    return first.resolve() == second.resolve()


def cmd_draft_ledger(args) -> int:
    import yaml

    ledger_path = pathlib.Path(args.ledger)
    if args.unverified_json and _paths_refer_to_same_file(ledger_path, pathlib.Path(args.unverified_json)):
        sys.stderr.write("error: --unverified-json must not point to the same file as --ledger\n")
        return 2

    pekko_repo = os.path.expanduser(args.pekko)
    commit = git_resolve_commit(pekko_repo, args.ref)

    all_files = git_ls_tree(pekko_repo, commit, STREAM_MODULES)
    spec_files = sorted(p for p in all_files if "/src/test/" in p and SPEC_TEST_RE.search(p))
    spec_info = {p: inspect_spec_text(p, git_show_text(pekko_repo, commit, p)) for p in spec_files}

    raw_lines = ledger_path.read_text(encoding="utf-8").splitlines(keepends=True)
    start_idx, end_idx = _locate_stream_block(raw_lines)
    stream_nodes = yaml.safe_load("".join(raw_lines[start_idx:end_idx])) or []

    updated_approx, added_nodes, unverified_list, preserved = _plan_stream_updates(stream_nodes, spec_info)
    out_stream = _apply_surgical_edits(
        raw_lines[start_idx:end_idx], {u["id"]: u["after"] for u in updated_approx}, added_nodes
    )
    if not args.dry_run:
        ledger_path.write_text(
            "".join(raw_lines[:start_idx]) + "".join(out_stream) + "".join(raw_lines[end_idx:]), encoding="utf-8"
        )

    summary = {
        "pekko_ref": args.ref,
        "pekko_commit": commit,
        "preserved_non_unported_stream_nodes": preserved,
        "updated_stream_approx_count": len(updated_approx),
        "updated_approx": updated_approx,
        "added_v2_stream_nodes": len(added_nodes),
        "added_ids": [n["id"] for n in added_nodes],
        "unverified_count": len(unverified_list),
        "stream_nodes_after": len(stream_nodes) + len(added_nodes),
        "dry_run": args.dry_run,
    }
    if args.unverified_json:
        pathlib.Path(args.unverified_json).write_text(
            json.dumps(
                {**summary, "unverified_files": sorted(unverified_list, key=lambda x: x["id"])},
                ensure_ascii=False,
                indent=2,
            )
            + "\n",
            encoding="utf-8",
        )
    sys.stdout.write(json.dumps(summary, ensure_ascii=False, indent=2) + "\n")
    return 0
