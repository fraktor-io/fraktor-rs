#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Markdown table, English/JA headings, code fence, and --check-docs tests (plus real-doc shard 3/4)."""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import subprocess
import tempfile

from goal_complete_gate_test_support import (
    GATE,
    REPO,
    check_real_goal_documents_shard,
    goal_doc,
    ledger_yaml,
    make_run,
    one_goal_doc,
    order_with,
    run_gate,
    run_tests,
    write,
)


def test_table_after_target_section_is_ignored():
    """`## 対象ノード` 節の後に別の表を足しても、節外の表を id と解釈しない。"""
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        ids = ["a/A.scala", "a/B.scala"]
        ledger = ledger_yaml([(ids[0], "green", "G0z"), (ids[1], "green", "G0z")])
        doc = one_goal_doc("G0z", ids)["g0z-stub.md"]
        doc += "\n## 検証結果\n\n| Check | Result |\n|---|---|\n| x | ok |\n"
        response = make_run(root, order_with(["docs/goals/g0z-stub.md"]), ledger, {"g0z-stub.md": doc})
        result = run_gate(root, response)
        assert result["exit_code"] == 0, result
        print("20. table after target section: exit_code =", result["exit_code"])


def test_second_table_inside_target_section_is_ignored():
    """`## 対象ノード` 節内で対象ノード表の後に別の表が続いても、最初の表だけを読む。

    空行区切りの表と `### ` 小見出し区切りの表の両方を含む1文書で確かめる。
    """
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        ids = ["a/A.scala", "a/B.scala"]
        ledger = ledger_yaml([(ids[0], "green", "G0z"), (ids[1], "green", "G0z")])
        doc = one_goal_doc("G0z", ids)["g0z-stub.md"]
        doc += "\n| 名前 | 備考 |\n|---|---|\n| 補足A | x |\n\n### 補足\n\n| 名前 | 備考 |\n|---|---|\n| 補足B | y |\n"
        response = make_run(root, order_with(["docs/goals/g0z-stub.md"]), ledger, {"g0z-stub.md": doc})
        result = run_gate(root, response)
        assert result["exit_code"] == 0, result
        print("21. second table inside target section: exit_code =", result["exit_code"])


def test_goal_path_with_trailing_subpath_is_not_adopted():
    """`docs/goals/<x>.md/<sub>` の後続部分パスを、ゴール文書パスとして採らない。"""
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        ids = ["a/A.scala"]
        ledger = ledger_yaml([(ids[0], "green", "G0z")])
        response = make_run(
            root, "参照: docs/goals/g0z-stub.md/notes.md を確認する。\n", ledger, one_goal_doc("G0z", ids)
        )
        result = run_gate(root, response)
        assert result["exit_code"] != 0, result
        assert "0 件" in result["detail"], result
        print("22. goal path with trailing subpath: exit_code =", result["exit_code"])


def test_goal_path_with_trailing_extension_is_not_adopted():
    """`docs/goals/<x>.md.<ext>` の後続拡張子を、ゴール文書パスとして採らない。"""
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        ids = ["a/A.scala"]
        ledger = ledger_yaml([(ids[0], "green", "G0z")])
        response = make_run(root, "参照: docs/goals/g0z-stub.md.bak\n", ledger, one_goal_doc("G0z", ids))
        result = run_gate(root, response)
        assert result["exit_code"] != 0, result
        assert "0 件" in result["detail"], result
        print("23. goal path with trailing extension: exit_code =", result["exit_code"])


def test_goal_path_with_sentence_punctuation_is_adopted():
    """整形式のゴール文書パスは、後ろに文の句読点が続いても1件だけ採用される。"""
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        ids = ["a/A.scala", "a/B.scala"]
        ledger = ledger_yaml([(ids[0], "green", "G0z"), (ids[1], "green", "G0z")])
        response = make_run(root, "定義の正は docs/goals/g0z-stub.md。\n", ledger, one_goal_doc("G0z", ids))
        result = run_gate(root, response)
        assert result["exit_code"] == 0, result
        print("24. well-formed goal path in sentence: exit_code =", result["exit_code"])


def test_separator_line_with_three_dashes_is_skipped():
    """`\\|---\\|` の区切り線は区切りとして扱い、id として数えない。"""
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        ids = ["a/A.scala", "a/B.scala"]
        ledger = ledger_yaml([(ids[0], "green", "G0z"), (ids[1], "green", "G0z")])
        response = make_run(root, order_with(["docs/goals/g0z-stub.md"]), ledger, one_goal_doc("G0z", ids))
        result = run_gate(root, response)
        assert result["exit_code"] == 0, result
        print("25. three-dash separator: exit_code =", result["exit_code"])


def test_single_dash_data_row_is_not_treated_as_separator():
    """`\\| - \\| - \\|` の行はデータ行として読み、id 列から読めない失敗にする。"""
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        ids = ["a/A.scala"]
        ledger = ledger_yaml([(ids[0], "green", "G0z")])
        doc = (
            "# ゴール G0z：テスト用のゴール\n\n"
            "## 対象ノード（1件）\n\n"
            "| id | ケース数 |\n|---|---|\n| `a/A.scala` | 1 |\n| - | - |\n"
        )
        response = make_run(root, order_with(["docs/goals/g0z-stub.md"]), ledger, {"g0z-stub.md": doc})
        result = run_gate(root, response)
        assert result["exit_code"] != 0, result
        assert "対象ノードの表に行が無い" not in result["detail"], result
        assert "'-'" in result["detail"], result
        print("26. single-dash data row: exit_code =", result["exit_code"])


def test_row_missing_id_column_fails_with_shape_reason():
    """id 列が欠けた行は、例外名ではなく表の形状を説明する理由で失敗する。"""
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        ids = ["a/A.scala"]
        ledger = ledger_yaml([(ids[0], "green", "G0z")])
        doc = (
            "# ゴール G0z：テスト用のゴール\n\n"
            "## 対象ノード（1件）\n\n"
            "| 処理順 | id | ケース数 |\n|---|---|---|\n"
            "| 1 | `a/A.scala` | 1 |\n| 2 |\n"
        )
        response = make_run(root, order_with(["docs/goals/g0z-stub.md"]), ledger, {"g0z-stub.md": doc})
        result = run_gate(root, response)
        assert result["exit_code"] != 0, result
        assert "id 列が欠けた行" in result["detail"], result
        print("27. row missing id column: exit_code =", result["exit_code"])


def english_goal_doc(goal_id: str, ids: list[str], colon: str = ":", section: str = "## Target Nodes") -> str:
    header = "| Order | id | kind | Cases (approx) | needs.testkit |\n|---|---|---|---|---|\n"
    rows = "".join(f"| 1 | `{i}` | test | 1 | none |\n" for i in ids)
    return f"# Goal {goal_id}{colon} Test goal\n\nBody.\n\n{section} ({len(ids)})\n\n{header}{rows}\n"


def test_english_goal_document_passes():
    for label, colon, section in (
        ("49a. English ASCII colon", ":", "## Target Nodes"),
        ("49b. English fullwidth colon", "：", "## Target Nodes"),
    ):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            ids = ["a/A.scala", "a/B.scala"]
            ledger = ledger_yaml([(ids[0], "green", "G0z"), (ids[1], "green", "G0z")])
            doc = english_goal_doc("G0z", ids, colon=colon, section=section)
            response = make_run(root, order_with(["docs/goals/g0z-stub.md"]), ledger, {"g0z-stub.md": doc})
            result = run_gate(root, response)
            assert result["exit_code"] == 0, (label, result)
            print(f"{label}: exit_code =", result["exit_code"])

    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        ids = ["a/A.scala"]
        ledger = ledger_yaml([(ids[0], "green", "G0z")])
        doc = (
            "# Goal G0z: Test goal\n\n"
            "```markdown\n## Target Nodes\n\n| id |\n|---|\n| `bogus/X.scala` |\n```\n\n"
            "## Target Nodes (1)\n\n| id |\n|---|\n| `a/A.scala` |\n"
        )
        response = make_run(root, order_with(["docs/goals/g0z-stub.md"]), ledger, {"g0z-stub.md": doc})
        result = run_gate(root, response)
        assert result["exit_code"] == 0, ("49c. fenced heading skipped before real heading", result)
        print("49c. fenced heading skipped before real heading: exit_code =", result["exit_code"])


def test_ja_companion_goal_path_is_rejected_and_ignored_in_glob():
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        ids = ["a/A.scala"]
        ledger = ledger_yaml([(ids[0], "green", "G0z")])
        docs = {"g0z-stub.md": english_goal_doc("G0z", ids), "g0z-stub.ja.md": goal_doc("G0z", ids)}
        response = make_run(root, order_with(["docs/goals/g0z-stub.ja.md"]), ledger, docs)
        result = run_gate(root, response)
        assert result["exit_code"] != 0, result
        assert "0 件" in result["detail"], result
        matched = [p.name for p in sorted((root / "docs" / "goals").glob("*.md")) if not p.name.endswith(".ja.md")]
        assert matched == ["g0z-stub.md"], matched
        print("50. *.ja.md rejected by GOAL_PATH and ignored by real-doc glob")


def test_invalid_or_missing_english_headings_fail():
    ids = ["a/A.scala"]
    ledger = ledger_yaml([(ids[0], "green", "G0z")])
    cases = (
        ("51a. missing colon in English H1", english_goal_doc("G0z", ids, colon="")),
        ("51b. wrong English H2 heading", english_goal_doc("G0z", ids, section="## Target Node")),
        ("51c. missing English H2 section", "# Goal G0z: Test goal\n\n| id |\n|---|\n| `a/A.scala` |\n"),
        ("51d. English H2 missing boundary", english_goal_doc("G0z", ids, section="## Target NodesOops")),
        (
            "51e. English H2 only inside backtick fence",
            "# Goal G0z: Test goal\n\n```markdown\n## Target Nodes\n\n| id |\n|---|\n| `a/A.scala` |\n```\n",
        ),
        (
            "51f. English H2 only inside tilde fence",
            "# Goal G0z: Test goal\n\n~~~\n## Target Nodes\n\n| id |\n|---|\n| `a/A.scala` |\n~~~\n",
        ),
        (
            "51g. Japanese H2 only inside fence",
            "# ゴール G0z：テスト\n\n```markdown\n## 対象ノード\n\n| id |\n|---|\n| `a/A.scala` |\n```\n",
        ),
    )
    for label, doc in cases:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            response = make_run(root, order_with(["docs/goals/g0z-stub.md"]), ledger, {"g0z-stub.md": doc})
            result = run_gate(root, response)
            assert result["exit_code"] != 0, (label, result)
            print(f"{label}: exit_code =", result["exit_code"])


def test_four_space_indented_backticks_do_not_open_a_fence():
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        ids = ["a/A.scala"]
        ledger = ledger_yaml([(ids[0], "green", "G0z")])
        doc = "# Goal G0z: Test goal\n\n    ```\n\n## Target Nodes (1)\n\n| id |\n|---|\n| `a/A.scala` |\n"
        response = make_run(root, order_with(["docs/goals/g0z-stub.md"]), ledger, {"g0z-stub.md": doc})
        result = run_gate(root, response)
        assert result["exit_code"] == 0, ("52. four-space-indented backticks are not a fence", result)
        print("52. four-space-indented backticks are not a fence: exit_code =", result["exit_code"])


def test_fence_closer_must_be_one_contiguous_run():
    ids = ["a/A.scala"]
    ledger = ledger_yaml([(ids[0], "green", "G0z")])
    for label, fence in (("53a. tilde fence", "~~~"), ("53b. backtick fence", "```")):
        doc = (
            f"# Goal G0z: Test goal\n\n{fence}\n{fence} {fence}\n"
            "## Target Nodes (1)\n\n| id |\n|---|\n| `a/A.scala` |\n"
        )
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            response = make_run(root, order_with(["docs/goals/g0z-stub.md"]), ledger, {"g0z-stub.md": doc})
            result = run_gate(root, response)
            assert result["exit_code"] != 0, (label, result)
            print(f"{label}: split closer keeps the fence open: exit_code =", result["exit_code"])


def test_check_docs_passes_for_real_repo_and_fails_closed_on_broken_docs():
    """--check-docs validates all real docs/goals/*.md in-process and fails closed on mismatches."""
    proc = subprocess.run(
        [sys.executable, str(GATE), "--check-docs"], cwd=str(REPO), capture_output=True, text=True, timeout=30
    )
    assert proc.returncode == 0, (proc.returncode, proc.stdout, proc.stderr)
    assert "0 error(s)" in proc.stdout, proc.stdout

    # Negative control 1: table id mismatch fails closed.
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        goals_dir = root / "docs" / "goals"
        goals_dir.mkdir(parents=True)
        (goals_dir / "g0z.md").write_text(
            "# Goal G0z: sample\n\n## Target Nodes\n\n| id |\n| --- |\n| `a/Wrong.scala` |\n", encoding="utf-8"
        )
        ledger = root / "ledger" / "nodes.yaml"
        ledger.parent.mkdir(parents=True)
        ledger.write_text(ledger_yaml([("a/Expected.scala", "green", "G0z")]), encoding="utf-8")
        bad_table = subprocess.run(
            [sys.executable, str(GATE), "--check-docs", "--goals-dir", str(goals_dir), "--ledger", str(ledger)],
            cwd=str(root),
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert bad_table.returncode != 0, (bad_table.returncode, bad_table.stdout, bad_table.stderr)
        assert "G0z" in bad_table.stderr, bad_table.stderr

    # Negative control 2: missing goal header fails closed.
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        goals_dir = root / "docs" / "goals"
        goals_dir.mkdir(parents=True)
        (goals_dir / "g0z.md").write_text(
            "# Not a goal header\n\n## Target Nodes\n\n| id |\n| --- |\n| `a/Expected.scala` |\n", encoding="utf-8"
        )
        ledger = root / "ledger" / "nodes.yaml"
        ledger.parent.mkdir(parents=True)
        ledger.write_text(ledger_yaml([("a/Expected.scala", "green", "G0z")]), encoding="utf-8")
        bad_header = subprocess.run(
            [sys.executable, str(GATE), "--check-docs", "--goals-dir", str(goals_dir), "--ledger", str(ledger)],
            cwd=str(root),
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert bad_header.returncode != 0, (bad_header.returncode, bad_header.stdout, bad_header.stderr)


def test_check_docs_validates_tests_not_counted_doc_refs():
    """#469: --check-docs validates docs/ paths in rust.tests_not_counted.reason for nodes and retired."""
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        goals_dir = root / "docs" / "goals"
        goals_dir.mkdir(parents=True)
        (goals_dir / "g0z.md").write_text(
            "# Goal G0z: sample\n\n## Target Nodes\n\n| id |\n| --- |\n| `a/A.scala` |\n| `a/Old.scala` |\n",
            encoding="utf-8",
        )
        active_doc = root / "docs" / "design" / "active-decision.md"
        retired_doc = root / "docs" / "design" / "retired-decision.md"
        write(active_doc, "# active\n")
        write(retired_doc, "# retired\n")
        ledger = root / "ledger" / "nodes.yaml"
        write(
            ledger,
            "nodes:\n"
            "- id: a/A.scala\n"
            "  kind: test\n"
            "  pekko:\n"
            "    module: stub\n"
            "  status: green\n"
            "  goal: G0z\n"
            "  rust:\n"
            "    tests_not_counted:\n"
            "    - test: helper_test\n"
            "      kind: auxiliary\n"
            "      reason: 'documented in docs/design/active-decision.md'\n"
            "retired:\n"
            "- id: a/Old.scala\n"
            "  goal: G0z\n"
            "  rust:\n"
            "    tests_not_counted:\n"
            "    - test: old_helper\n"
            "      kind: auxiliary\n"
            "      reason: 'documented in docs/design/retired-decision.md'\n",
        )

        # Positive control: both referenced docs exist.
        ok = subprocess.run(
            [sys.executable, str(GATE), "--check-docs", "--goals-dir", str(goals_dir), "--ledger", str(ledger)],
            cwd=str(root),
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert ok.returncode == 0, (ok.returncode, ok.stdout, ok.stderr)

        # Negative control 1: deleting a doc referenced by an active node fails closed.
        active_doc.unlink()
        missing_active = subprocess.run(
            [sys.executable, str(GATE), "--check-docs", "--goals-dir", str(goals_dir), "--ledger", str(ledger)],
            cwd=str(root),
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert missing_active.returncode != 0, (missing_active.returncode, missing_active.stdout, missing_active.stderr)
        assert "docs/design/active-decision.md" in missing_active.stderr, missing_active.stderr
        assert "rust.tests_not_counted[0].reason" in missing_active.stderr, missing_active.stderr

        # Restore active doc; delete doc referenced by a retired node.
        write(active_doc, "# active\n")
        retired_doc.unlink()
        missing_retired = subprocess.run(
            [sys.executable, str(GATE), "--check-docs", "--goals-dir", str(goals_dir), "--ledger", str(ledger)],
            cwd=str(root),
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert missing_retired.returncode != 0, (
            missing_retired.returncode,
            missing_retired.stdout,
            missing_retired.stderr,
        )
        assert "docs/design/retired-decision.md" in missing_retired.stderr, missing_retired.stderr

        # Negative control 3: directory reference under docs/ fails closed (matches ledger_case_fields._docs_paths).
        write(retired_doc, "# retired\n")
        write(ledger, ledger.read_text(encoding="utf-8").replace("docs/design/active-decision.md", "docs/design"))
        dir_ref = subprocess.run(
            [sys.executable, str(GATE), "--check-docs", "--goals-dir", str(goals_dir), "--ledger", str(ledger)],
            cwd=str(root),
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert dir_ref.returncode != 0, (dir_ref.returncode, dir_ref.stdout, dir_ref.stderr)
        assert "docs/design" in dir_ref.stderr, dir_ref.stderr


def test_real_goal_documents_match_current_ledger_shard_3():
    check_real_goal_documents_shard(3)


def main() -> int:
    return run_tests(
        [
            test_table_after_target_section_is_ignored,
            test_second_table_inside_target_section_is_ignored,
            test_goal_path_with_trailing_subpath_is_not_adopted,
            test_goal_path_with_trailing_extension_is_not_adopted,
            test_goal_path_with_sentence_punctuation_is_adopted,
            test_separator_line_with_three_dashes_is_skipped,
            test_single_dash_data_row_is_not_treated_as_separator,
            test_row_missing_id_column_fails_with_shape_reason,
            test_english_goal_document_passes,
            test_ja_companion_goal_path_is_rejected_and_ignored_in_glob,
            test_invalid_or_missing_english_headings_fail,
            test_four_space_indented_backticks_do_not_open_a_fence,
            test_fence_closer_must_be_one_contiguous_run,
            test_check_docs_passes_for_real_repo_and_fails_closed_on_broken_docs,
            test_check_docs_validates_tests_not_counted_doc_refs,
            test_real_goal_documents_match_current_ledger_shard_3,
        ]
    )


if __name__ == "__main__":
    raise SystemExit(main())
