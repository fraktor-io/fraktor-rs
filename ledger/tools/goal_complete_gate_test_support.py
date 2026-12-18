#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Shared fixtures and runners for the goal_complete_gate.py test suites."""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
import tempfile
import traceback
from collections.abc import Callable, Sequence
from pathlib import Path

TOOLS_DIR = Path(__file__).resolve().parent
if str(TOOLS_DIR) not in sys.path:
    sys.path.insert(0, str(TOOLS_DIR))

GATE = TOOLS_DIR / "goal_complete_gate.py"
ROLLUP = TOOLS_DIR / "rollup.py"
APPROVALS = TOOLS_DIR / "excluded_approvals.py"
REPO = Path(__file__).resolve().parents[2]
GOALS = REPO / "docs" / "goals"
REAL_LEDGER = REPO / "ledger" / "nodes.yaml"

SLUG = "20260101-000000-test-run"
UUID = "11111111-2222-3333-4444-555555555555"
REAL_DOC_SHARD_COUNT = 4


def write(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


def copy_rollup(root: Path) -> None:
    """Copy rollup.py and the modules it imports into a temporary workspace."""
    write(root / "ledger" / "tools" / "rollup.py", ROLLUP.read_text(encoding="utf-8"))
    write(root / "ledger" / "tools" / "excluded_approvals.py", APPROVALS.read_text(encoding="utf-8"))
    for name in (
        "lineage.py",
        "ledger_ignored_cases.py",
        "ledger_case_fields.py",
        "ledger_case_names.py",
        "ledger_case_paths.py",
        "ledger_rust_source.py",
        "conditional_exclusion.py",
    ):
        write(root / "ledger" / "tools" / name, (ROLLUP.parent / name).read_text(encoding="utf-8"))
    write(
        root / "ledger" / "tools" / "pekko_baseline.py",
        (ROLLUP.parent / "pekko_baseline.py").read_text(encoding="utf-8"),
    )
    baseline = ROLLUP.parents[2] / "tools" / "pekko-source" / "pekko-baseline.env"
    write(root / "tools" / "pekko-source" / "pekko-baseline.env", baseline.read_text(encoding="utf-8"))


def node(node_id: str, status: str, goal: str | None) -> str:
    """Build one ledger node YAML block with the fields rollup.py reads."""
    goal_line = "null" if goal is None else goal
    cases = "  cases:\n    total: 0\n    ported: 0\n    passing: 0\n" if status == "green" else ""
    return (
        f"- id: {node_id}\n  kind: test\n  pekko:\n    module: stub\n  status: {status}\n  goal: {goal_line}\n" + cases
    )


def ledger_yaml(nodes: list[tuple[str, str, str | None]]) -> str:
    return "nodes:\n" + "".join(node(*n) for n in nodes)


def goal_doc(goal_id: str, ids: list[str], columns: str = "five") -> str:
    """Build a synthetic goal document with a heading ID and target node table."""
    if columns == "two":
        header = "| id | ケース数（近似） |\n|---|---|\n"
        rows = "".join(f"| `{i}` | 1 |\n" for i in ids)
    elif columns == "five":
        header = "| 処理順 | id | kind | ケース数（近似） | needs.testkit |\n|---|---|---|---|---|\n"
        rows = "".join(f"| 1 | `{i}` | test | 1 | none |\n" for i in ids)
    else:
        raise ValueError(columns)
    return f"# ゴール {goal_id}：テスト用のゴール\n\n本文。\n\n## 対象ノード（{len(ids)}件）\n\n{header}{rows}\n"


def make_run(root: Path, order_text: str, ledger: str, goal_docs: dict[str, str] | None = None) -> Path:
    """Populate a run context with order.md, response.txt, ledger, and rollup."""
    run = root / ".fraktor-state" / "runs" / SLUG
    response = run / "context" / "system-commands" / UUID / "response.txt"
    write(response, "dummy\n")
    write(run / "context" / "task" / "order.md", order_text)
    write(root / "ledger" / "nodes.yaml", ledger)
    copy_rollup(root)
    for name, text in (goal_docs or {}).items():
        write(root / "docs" / "goals" / name, text)
    return response


def make_run_without_order(root: Path, task_text: str, ledger: str, goal_docs: dict[str, str] | None = None) -> Path:
    """Populate a run context with meta.json only (no order.md)."""
    run = root / ".fraktor-state" / "runs" / SLUG
    response = run / "context" / "system-commands" / UUID / "response.txt"
    write(response, "dummy\n")
    write(run / "meta.json", json.dumps({"task": task_text}, ensure_ascii=False))
    write(root / "ledger" / "nodes.yaml", ledger)
    copy_rollup(root)
    for name, text in (goal_docs or {}).items():
        write(root / "docs" / "goals" / name, text)
    return response


def run_gate(root: Path, response: Path | None, set_env: bool = True) -> dict:
    env = {k: v for k, v in os.environ.items() if k != "TAKT_PREVIOUS_RESPONSE_FILE"}
    if set_env and response is not None:
        env["TAKT_PREVIOUS_RESPONSE_FILE"] = str(response)
    proc = subprocess.run(
        [sys.executable, str(GATE)], cwd=str(root), env=env, capture_output=True, text=True, check=False
    )
    assert proc.returncode == 0, (
        f"gate must always exit 0 for takt output: json; got {proc.returncode}\n"
        f"stdout={proc.stdout}\nstderr={proc.stderr}"
    )
    return json.loads(proc.stdout)


def order_with(paths: list[str]) -> str:
    body = "\n".join(f"参照: {p}" for p in paths)
    return f"# タスク\n\nこのゴールを進める。\n\n{body}\n"


def one_goal_doc(goal_id: str, ids: list[str], columns: str = "five") -> dict[str, str]:
    return {f"{goal_id.lower()}-stub.md": goal_doc(goal_id, ids, columns)}


def check_real_goal_documents_shard(shard_index: int, shard_count: int = REAL_DOC_SHARD_COUNT) -> None:
    """Check one deterministic shard of real docs/goals/*.md against ledger/nodes.yaml."""
    import goal_complete_gate
    import rollup

    assert 0 <= shard_index < shard_count, (shard_index, shard_count)
    ledger_nodes = rollup.load_nodes(str(REAL_LEDGER))
    ledger_retired = rollup.load_retired(str(REAL_LEDGER))
    docs = [p for p in sorted(GOALS.glob("*.md")) if not p.name.endswith(".ja.md")]
    assert docs, f"no goal documents under {GOALS}"
    shard_docs = [doc for idx, doc in enumerate(docs) if idx % shard_count == shard_index]
    assert shard_docs, (shard_index, shard_count, len(docs))
    real_ledger_text = REAL_LEDGER.read_text(encoding="utf-8")
    for doc_path in shard_docs:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            docs_dir = root / "docs" / "goals"
            docs_dir.mkdir(parents=True)
            doc_text = doc_path.read_text(encoding="utf-8")
            (docs_dir / doc_path.name).write_text(doc_text, encoding="utf-8")
            (root / "ledger").mkdir(parents=True)
            (root / "ledger" / "nodes.yaml").write_text(real_ledger_text, encoding="utf-8")
            copy_rollup(root)
            (root / "context" / "task").mkdir(parents=True)
            (root / "context" / "task" / "order.md").write_text(
                order_with([f"docs/goals/{doc_path.name}"]), encoding="utf-8"
            )
            (root / "context" / "system-commands" / UUID).mkdir(parents=True)
            (root / "context" / "system-commands" / UUID / "response.txt").write_text("dummy\n", encoding="utf-8")
            response = root / "context" / "system-commands" / UUID / "response.txt"

            first_line = doc_text.splitlines()[0]
            match = re.match(r"^# (?:ゴール|Goal) (G0[a-zA-Z0-9]+)[：:]", first_line)
            assert match, (doc_path.name, first_line)
            goal_id = match.group(1)
            members = sorted(n["id"] for n in ledger_nodes if n.get("goal") == goal_id)
            if not members:
                retired = sorted(r["id"] for r in ledger_retired if r.get("goal") == goal_id)
                assert retired, (doc_path.name, "no ledger member for goal", goal_id)
                table_ids, error = goal_complete_gate.table_ids_from_document(doc_text)
                assert sorted(table_ids or []) == retired, (doc_path.name, table_ids, error, retired)
                result = run_gate(root, response)
                assert result["exit_code"] == 1, (doc_path.name, result)
                assert "退役した" in result.get("output", ""), (doc_path.name, result)
                print(f"15. real doc {doc_path.name} ({goal_id}): retired, exit_code =", result["exit_code"])
                continue

            member_nodes = [n for n in ledger_nodes if n.get("goal") == goal_id]
            complete = all(rollup.is_done(n) for n in member_nodes)
            expected = 0 if complete else 1
            result = run_gate(root, response)
            assert result["exit_code"] == expected, (doc_path.name, complete, result)
            print(
                f"15. real doc {doc_path.name} ({goal_id}): exit_code =",
                result["exit_code"],
                "(complete)" if complete else "(incomplete)",
            )


def run_tests(tests: Sequence[Callable[[], None]]) -> int:
    failures = 0
    for test in tests:
        try:
            test()
        except AssertionError as error:
            failures += 1
            print(f"FAIL {test.__name__}: {error}")
        except Exception:
            failures += 1
            print(f"FAIL {test.__name__}:")
            traceback.print_exc()
        else:
            print(f"ok   {test.__name__}")
    print(f"{len(tests) - failures} passed, {failures} failed")
    return 0 if failures == 0 else 1
