#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Goal document discovery, order/meta resolution, and YAML failure tests (plus real-doc shard 2/4)."""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import tempfile

from goal_complete_gate_test_support import (
    SLUG,
    UUID,
    check_real_goal_documents_shard,
    copy_rollup,
    goal_doc,
    ledger_yaml,
    make_run,
    make_run_without_order,
    one_goal_doc,
    order_with,
    run_gate,
    run_tests,
    write,
)


def test_goal_without_members_is_not_complete():
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        ids = ["a/A.scala"]
        ledger = ledger_yaml([(ids[0], "green", "G0y")])
        response = make_run(root, order_with(["docs/goals/g0z-stub.md"]), ledger, one_goal_doc("G0z", ids))
        result = run_gate(root, response)
        assert result["exit_code"] != 0, result
        print("4. no member for goal: exit_code =", result["exit_code"])


def test_order_without_goal_path_fails():
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        ids = ["a/A.scala"]
        ledger = ledger_yaml([(ids[0], "green", "G0z")])
        response = make_run(root, "# タスク\n\nゴール文書の指定が無い。\n", ledger, one_goal_doc("G0z", ids))
        result = run_gate(root, response)
        assert result["exit_code"] != 0, result
        print("5. no goal path: exit_code =", result["exit_code"])


def test_order_with_multiple_goal_paths_fails():
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        ids = ["a/A.scala"]
        ledger = ledger_yaml([(ids[0], "green", "G0z")])
        docs = {"g0z-stub.md": goal_doc("G0z", ids), "g0w-stub.md": goal_doc("G0w", ids)}
        response = make_run(root, order_with(["docs/goals/g0z-stub.md", "docs/goals/g0w-stub.md"]), ledger, docs)
        result = run_gate(root, response)
        assert result["exit_code"] != 0, result
        print("6. multiple goal paths: exit_code =", result["exit_code"])


def test_missing_goal_document_fails():
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        ids = ["a/A.scala"]
        ledger = ledger_yaml([(ids[0], "green", "G0z")])
        # order は文書を指すが、文書は作らない。
        response = make_run(root, order_with(["docs/goals/g0z-stub.md"]), ledger, {})
        result = run_gate(root, response)
        assert result["exit_code"] != 0, result
        print("7. missing goal document: exit_code =", result["exit_code"])


def test_unreadable_goal_id_fails():
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        ids = ["a/A.scala"]
        ledger = ledger_yaml([(ids[0], "green", "G0z")])
        doc = "先頭行にゴール見出しが無い文書。\n\n" + goal_doc("G0z", ids).split("\n", 1)[1]
        response = make_run(root, order_with(["docs/goals/g0z-stub.md"]), ledger, {"g0z-stub.md": doc})
        result = run_gate(root, response)
        assert result["exit_code"] != 0, result
        print("8. unreadable goal id: exit_code =", result["exit_code"])


def test_missing_environment_variable_fails():
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        ids = ["a/A.scala"]
        ledger = ledger_yaml([(ids[0], "green", "G0z")])
        make_run(root, order_with(["docs/goals/g0z-stub.md"]), ledger, one_goal_doc("G0z", ids))
        result = run_gate(root, None, set_env=False)
        assert result["exit_code"] != 0, result
        print("9. no TAKT_PREVIOUS_RESPONSE_FILE: exit_code =", result["exit_code"])


def test_missing_response_file_fails():
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        ids = ["a/A.scala"]
        ledger = ledger_yaml([(ids[0], "green", "G0z")])
        make_run(root, order_with(["docs/goals/g0z-stub.md"]), ledger, one_goal_doc("G0z", ids))
        missing = root / ".fraktor-state" / "runs" / SLUG / "context" / "system-commands" / UUID / "absent.txt"
        result = run_gate(root, missing)
        assert result["exit_code"] != 0, result
        print("10. missing response file: exit_code =", result["exit_code"])


def test_two_levels_up_does_not_reach_order():
    """3階層上を固定する。2階層上（system-commands）に order.md を置いても見つからない。"""
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        ids = ["a/A.scala"]
        ledger = ledger_yaml([(ids[0], "green", "G0z")])
        response = make_run(root, order_with(["docs/goals/g0z-stub.md"]), ledger, one_goal_doc("G0z", ids))
        run = root / ".fraktor-state" / "runs" / SLUG
        # 正しい位置の order.md を消し、2階層上（system-commands/task/order.md）だけ置く。
        (run / "context" / "task" / "order.md").unlink()
        write(run / "context" / "system-commands" / "task" / "order.md", order_with(["docs/goals/g0z-stub.md"]))
        result = run_gate(root, response)
        assert result["exit_code"] != 0, result
        print("11. order at two levels up is not used: exit_code =", result["exit_code"])


def test_table_ids_must_match_ledger_goal():
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        doc_ids = ["a/A.scala", "a/B.scala"]
        # 台帳は文書の A だけ G0z、B は別ゴール。表と台帳の所属が食い違う。
        ledger = ledger_yaml([(doc_ids[0], "green", "G0z"), (doc_ids[1], "green", "G0y")])
        response = make_run(root, order_with(["docs/goals/g0z-stub.md"]), ledger, one_goal_doc("G0z", doc_ids))
        result = run_gate(root, response)
        assert result["exit_code"] != 0, result
        print("12. table/ledger mismatch: exit_code =", result["exit_code"])


def test_table_without_id_column_fails():
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        ids = ["a/A.scala"]
        ledger = ledger_yaml([(ids[0], "green", "G0z")])
        doc = (
            "# ゴール G0z：テスト用のゴール\n\n"
            "## 対象ノード（1件）\n\n"
            "| 名前 | ケース数 |\n|---|---|\n| `a/A.scala` | 1 |\n"
        )
        response = make_run(root, order_with(["docs/goals/g0z-stub.md"]), ledger, {"g0z-stub.md": doc})
        result = run_gate(root, response)
        assert result["exit_code"] != 0, result
        print("13. table without id column: exit_code =", result["exit_code"])


def test_two_and_five_column_tables_both_pass():
    for columns in ("two", "five"):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            ids = ["a/A.scala", "a/B.scala"]
            ledger = ledger_yaml([(ids[0], "green", "G0z"), (ids[1], "do_not_port", "G0z")])
            response = make_run(root, order_with(["docs/goals/g0z-stub.md"]), ledger, one_goal_doc("G0z", ids, columns))
            result = run_gate(root, response)
            assert result["exit_code"] == 0, (columns, result)
            print(f"14. {columns}-column table: exit_code =", result["exit_code"])


def test_without_order_md_uses_meta_task():
    """`-t` 直渡しの発行（order.md 無し）でも meta.json の task から完了判定できる。"""
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        ids = ["a/A.scala", "a/B.scala"]
        ledger = ledger_yaml([(ids[0], "green", "G0z"), (ids[1], "green", "G0z")])
        response = make_run_without_order(
            root, order_with(["docs/goals/g0z-stub.md"]), ledger, one_goal_doc("G0z", ids)
        )
        result = run_gate(root, response)
        assert result["exit_code"] == 0, result
        print("17. -t path via meta.json: exit_code =", result["exit_code"])


def test_without_order_md_and_without_meta_fails():
    """order.md も meta.json も無ければ判定不能として失敗し、COMPLETE にしない。"""
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        ids = ["a/A.scala"]
        ledger = ledger_yaml([(ids[0], "green", "G0z")])
        run = root / ".fraktor-state" / "runs" / SLUG
        response = run / "context" / "system-commands" / UUID / "response.txt"
        write(response, "dummy\n")
        write(root / "ledger" / "nodes.yaml", ledger)
        copy_rollup(root)
        result = run_gate(root, response)
        assert result["exit_code"] != 0, result
        print("18. neither order.md nor meta.json: exit_code =", result["exit_code"])


def test_invalid_ledger_yaml_yields_json_failure():
    """台帳 YAML が不正でも終了コード 0 で JSON を出し、exit_code 非0 と原因を返す。"""
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        ids = ["a/A.scala"]
        ledger = "nodes: [\n"
        response = make_run(root, order_with(["docs/goals/g0z-stub.md"]), ledger, one_goal_doc("G0z", ids))
        result = run_gate(root, response)
        assert result["exit_code"] != 0, result
        assert result.get("detail"), result
        print("19. invalid ledger yaml: exit_code =", result["exit_code"])


def test_real_goal_documents_match_current_ledger_shard_2():
    check_real_goal_documents_shard(2)


def main() -> int:
    return run_tests(
        [
            test_goal_without_members_is_not_complete,
            test_order_without_goal_path_fails,
            test_order_with_multiple_goal_paths_fails,
            test_missing_goal_document_fails,
            test_unreadable_goal_id_fails,
            test_missing_environment_variable_fails,
            test_missing_response_file_fails,
            test_two_levels_up_does_not_reach_order,
            test_table_ids_must_match_ledger_goal,
            test_table_without_id_column_fails,
            test_two_and_five_column_tables_both_pass,
            test_without_order_md_uses_meta_task,
            test_without_order_md_and_without_meta_fails,
            test_invalid_ledger_yaml_yields_json_failure,
            test_real_goal_documents_match_current_ledger_shard_2,
        ]
    )


if __name__ == "__main__":
    raise SystemExit(main())
