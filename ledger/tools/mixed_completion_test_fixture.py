#!/usr/bin/env python3
"""移植したケースと承認済みの区分が混ざる行の完了判定を、verify_green の CLI で確かめる（#271）。

使い方（verify_green_test.py からも呼ばれる）:
    cd ledger/tools && uv run --with pyyaml python3 mixed_completion_test_fixture.py -v

根拠は docs/design/issue-271-terminate-hooks.md の §4 と §5（行 8〜10）である。一時ディレクトリに
依存の無いクレート、基準の原典、台帳、port-test の応答を作り、実物の cargo でゲートと対象テストを
走らせる。syn_checker の `cargo run` だけはスタブにする。

完了した結果に添える欄の名前は、設計が決めていない。このテストは既存の JSON に合わせて
`node`・`source_tag`・`source_commit`・`total`・`ported`・`passing` に固定する。

原典のケース名の別表記の正規化と所属照合は #463 の範囲で、ここでは扱わない。
"""

import copy
import json
import sys
import tempfile
import unittest
from pathlib import Path

import yaml
from mixed_completion_test_workspace import (
    CARRIED_FILE,
    JAVA_NODE,
    MAIN,
    NODE,
    OTHER_TEST,
    RESPONSE,
    SAME_NAME_IN_TWO_MODULES,
    UNFILLED,
    UNRELATED,
    Workspace,
    carried,
    counts,
    excluded,
    java,
    not_built,
    retired,
    row,
    rust_tests,
    scala,
)
from verify_red_test import BASELINE_TAG, OLD_BASELINE_TAG, write


class CompletionTest(unittest.TestCase):
    def workspace(self, **spec):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        return Workspace(Path(temporary.name), **spec)

    def assert_completed(self, workspace, result, verified, node_id=NODE):
        self.assertIs(result["all_pass"], True, result)
        self.assertIs(result.get("ledger_rejected"), False, result)
        expected = {"node": node_id, "source_tag": BASELINE_TAG, "source_commit": workspace.commit, **counts(*verified)}
        self.assertEqual({key: result.get(key) for key in expected}, expected, result)

    def assert_ordinary_failure(self, result):
        """テストの通過が足りない失敗は、台帳の拒否ではない（workflow は develop へ戻す）。"""
        self.assertIs(result["all_pass"], False, result)
        self.assertIs(result.get("ledger_rejected"), False, result)

    def assert_rejected(self, result, *needles, node_id=NODE):
        """静的な矛盾は ledger_rejected で、detail が対象の id と原因を示す。"""
        self.assertIs(result["all_pass"], False, result)
        self.assertIs(result.get("ledger_rejected"), True, result)
        for needle in (node_id, *needles):
            self.assertIn(needle, result["detail"], result)


class AlreadyGreenAndRedCandidates(CompletionTest):
    """§5 行 8。原典 3 件、主 2 件が成功、承認済みの not_built 1 件、保存した 3 件数は null。"""

    def row_eight(self, main):
        return self.workspace(
            nodes=[row("unported", UNFILLED, not_built=[not_built("three")])],
            tests={MAIN: main, "crates/c/tests/unrelated.rs": UNRELATED},
            originals={NODE: scala("one", "two", "three")},
        )

    def already_green(self):
        workspace = self.row_eight(rust_tests("one", "two"))
        classified = workspace.run("verify_red")
        self.assertEqual(classified["classification"], "already_green", classified)
        return workspace

    def developed_red(self, developed):
        """verify_red が red にした行で、開発後のテストが developed になった状態を作る。"""
        workspace = self.row_eight(rust_tests("one", "two", failing=("one", "two")))
        classified = workspace.run("verify_red")
        self.assertEqual(classified["classification"], "expected_assertion", classified)
        self.assertEqual(yaml.safe_load(workspace.ledger.read_text())["nodes"][0]["status"], "red")
        write(workspace.root / MAIN, developed)
        return workspace

    def tamper(self, workspace, key, value):
        saved = workspace.root / ".fraktor-state/already-green-result.json"
        result = json.loads(saved.read_text(encoding="utf-8"))
        self.assertNotEqual(result[key], value)
        result[key] = value
        write(saved, json.dumps(result))

    def test_already_green_row_completes_with_the_verified_counts(self):
        workspace = self.already_green()
        self.assert_completed(workspace, workspace.verify_green(self, *RESPONSE), (3, 2, 2))
        self.assertEqual(yaml.safe_load(workspace.ledger.read_text())["nodes"][0]["cases"]["total"], None)

    def test_developed_red_row_completes_with_the_same_counts(self):
        workspace = self.developed_red(rust_tests("one", "two"))
        self.assert_completed(workspace, workspace.verify_green(self, *RESPONSE), (3, 2, 2))
        self.assertEqual(yaml.safe_load(workspace.ledger.read_text())["nodes"][0]["cases"]["total"], None)

    def test_already_green_result_of_another_row_is_rejected(self):
        workspace = self.already_green()
        self.tamper(workspace, "node", "Other.scala")
        self.assert_rejected(workspace.verify_green(self, *RESPONSE))

    def test_already_green_result_of_another_commit_is_rejected(self):
        workspace = self.already_green()
        self.tamper(workspace, "source_commit", "f" * 40)
        self.assert_rejected(workspace.verify_green(self, *RESPONSE))

    def test_already_green_result_of_another_tag_is_rejected(self):
        workspace = self.already_green()
        self.tamper(workspace, "source_tag", OLD_BASELINE_TAG)
        self.assert_rejected(workspace.verify_green(self, *RESPONSE))

    def test_already_green_with_a_modified_original_is_rejected(self):
        workspace = self.already_green()
        write(workspace.root / "pekko" / NODE, scala("one", "two", "three") + "// edited\n")
        self.assert_rejected(workspace.verify_green(self, *RESPONSE))

    def test_failing_target_test_is_an_ordinary_failure(self):
        workspace = self.developed_red(rust_tests("one", "two", failing=("two",)))
        self.assert_ordinary_failure(workspace.verify_green(self, *RESPONSE))

    def test_ignored_target_test_is_not_passing_evidence(self):
        workspace = self.developed_red(rust_tests("one", "two", ignored=("two",)))
        self.assert_ordinary_failure(workspace.verify_green(self, *RESPONSE))

    def test_saved_already_green_count_does_not_cover_a_test_ignored_since(self):
        """同じ行・同じ基準の保存結果が残っていても、今回の対象テストが通過の証拠になる。"""
        workspace = self.already_green()
        write(workspace.root / MAIN, rust_tests("one", "two", ignored=("two",)))
        result = workspace.verify_green(self, *RESPONSE)
        self.assertIs(result["all_pass"], False, result)

    def test_one_success_does_not_count_for_a_same_named_test_in_another_module(self):
        workspace = self.developed_red(SAME_NAME_IN_TWO_MODULES)
        # 成功する a::same が先に報告される順に固定する。
        env = dict(workspace.env, RUST_TEST_THREADS="1")
        self.assert_ordinary_failure(workspace.verify_green(self, *RESPONSE, env=env))

    def test_should_panic_test_counts_as_passing_evidence(self):
        """#463 C2: #[should_panic] テストの `- should panic ... ok` を成功証拠として数える。"""
        panic_main = rust_tests("one") + '// "two"\n#[test]\n#[should_panic]\nfn two() {\n    panic!("expected");\n}\n'
        workspace = self.developed_red(panic_main)
        self.assert_completed(workspace, workspace.verify_green(self, *RESPONSE), (3, 2, 2))


# §5 行 9 の正例。原典 4 件、主 2 件（うち carried 1 件）、excluded 1 件、not_built 1 件。
STORED = counts(4, 2, 2)
PARTIAL = counts(4, 1, 1)


class CarriedExcludedAndNotBuilt(CompletionTest):
    """§5 行 9。別ファイルのケースが無い混在の行。"""

    def row_nine(self, status, recorded, *, carried_file=MAIN, ignored=(), carried_names=("one",)):
        tests = {MAIN: rust_tests("one", "two")}
        if carried_file != MAIN:
            tests = {MAIN: rust_tests("two"), carried_file: rust_tests("one", ignored=ignored)}
        node = row(
            status,
            recorded,
            excluded=[excluded("three")],
            not_built=[not_built("four")],
            carried=[carried(name, carried_file) for name in carried_names],
        )
        return self.workspace(
            nodes=[node], tests=tests, retired_rows=[retired()], originals={NODE: scala("one", "two", "three", "four")}
        )

    def assert_green_passes(self, workspace):
        result = workspace.verify_green(self, *RESPONSE)
        self.assertIs(result["all_pass"], True, result)
        self.assertIs(result.get("ledger_rejected"), False, result)

    def test_green_row_passes(self):
        self.assert_green_passes(self.row_nine("green", STORED))

    def test_red_row_with_partial_counts_completes(self):
        workspace = self.row_nine("red", PARTIAL)
        self.assert_completed(workspace, workspace.verify_green(self, *RESPONSE), (4, 2, 2))

    def test_green_row_with_a_case_carried_in_another_file_passes(self):
        self.assert_green_passes(self.row_nine("green", STORED, carried_file=CARRIED_FILE))

    def test_red_row_with_a_case_carried_in_another_file_completes(self):
        workspace = self.row_nine("red", PARTIAL, carried_file=CARRIED_FILE)
        self.assert_completed(workspace, workspace.verify_green(self, *RESPONSE), (4, 2, 2))

    def test_green_row_with_an_ignored_carried_test_fails(self):
        workspace = self.row_nine("green", STORED, carried_file=CARRIED_FILE, ignored=("one",))
        result = workspace.verify_green(self, *RESPONSE)
        self.assertIs(result["all_pass"], False, result)

    def test_red_row_with_an_ignored_carried_test_fails(self):
        workspace = self.row_nine("red", PARTIAL, carried_file=CARRIED_FILE, ignored=("one",))
        self.assert_ordinary_failure(workspace.verify_green(self, *RESPONSE))

    def red_row_with_carried_file_text(self, text):
        workspace = self.row_nine("red", PARTIAL, carried_file=CARRIED_FILE)
        write(workspace.root / CARRIED_FILE, text)
        return workspace

    def test_another_success_does_not_stand_in_for_the_carried_test(self):
        """引き継いだテストがビルドから外れ、同じファイルの別のテストだけが成功する。"""
        absent = rust_tests("one").replace("#[test]\n", "#[cfg(any())]\n#[test]\n")
        workspace = self.red_row_with_carried_file_text(absent + OTHER_TEST)
        result = workspace.verify_green(self, *RESPONSE)
        self.assertIs(result["all_pass"], False, result)

    def test_another_success_in_the_carried_file_does_not_block_completion(self):
        """数えるのは引き継いだテストで、ファイル全体の合格本数ではない。"""
        workspace = self.red_row_with_carried_file_text(rust_tests("one") + OTHER_TEST)
        self.assert_completed(workspace, workspace.verify_green(self, *RESPONSE), (4, 2, 2))

    def test_red_row_carrying_the_same_case_twice_is_rejected(self):
        workspace = self.row_nine("red", PARTIAL, carried_names=("one", " one "))
        self.assert_rejected(workspace.verify_green(self, *RESPONSE), "carried")

    def test_two_carried_entries_resolving_to_same_test_are_rejected(self):
        """#463 C1/M2: 2 つの carried が同一 (resolved_file, test) に解決される場合は ledger_rejected=True。"""
        origin = retired()
        origin["cases"]["ported"] = 2
        node = row(
            "red",
            PARTIAL,
            excluded=[excluded("four")],
            carried=[carried("one", CARRIED_FILE), carried("one_alias", CARRIED_FILE)],
        )
        tests = {MAIN: rust_tests("two"), CARRIED_FILE: '// "one"\n#[test]\nfn one_alias() {}\n'}
        workspace = self.workspace(
            nodes=[node], tests=tests, retired_rows=[origin], originals={NODE: scala("one", "one_alias", "two", "four")}
        )
        self.assert_rejected(workspace.verify_green(self, *RESPONSE), "carried")

    def test_carried_file_section_heading_is_attributed(self):
        """Bugbot #558: a carried file's // --- "Heading" --- must reach attribution."""
        origin = retired()
        origin["cases"]["ported"] = 1
        original = (
            'class S extends PekkoSpec {\n  "A" must {\n    "one" in {}\n    "two" in {}\n    "four" in {}\n  }\n}\n'
        )
        node = row("red", counts(3, 1, 1), excluded=[excluded("four")], carried=[carried("A must: one", CARRIED_FILE)])
        tests = {
            MAIN: rust_tests("two"),
            CARRIED_FILE: '// --- "A must" ---\n\n// "one"\n#[test]\nfn carried_one() {}\n',
        }
        workspace = self.workspace(nodes=[node], tests=tests, retired_rows=[origin], originals={NODE: original})
        self.assert_completed(workspace, workspace.verify_green(self, *RESPONSE), (3, 2, 2))


from mixed_completion_test_broken_inputs import BROKEN_INPUTS, EXCLUDED, FOUR, NOT_BUILT, without  # noqa: F401, E402


class BrokenCompletion(CompletionTest):
    """§5 行 10。green の行（保存値 4,2,2）と、完了候補の red の行で拒む。

    red の行は、引き継いだケースの重複を試すときだけ引き継ぎと部分移植の値（4,1,1）を持つ。
    ほかは引き継ぎが無く、保存値が null の行である。
    """

    def reject(self, status, originals, excluded_rows, not_built_rows, needles):
        cross_carried = "one" in needles
        extra, retired_rows, recorded = {}, (), STORED
        if status == "green" or cross_carried:
            extra, retired_rows = {"carried": [carried("one", MAIN)]}, [retired()]
        if status == "red":
            recorded = PARTIAL if cross_carried else UNFILLED
        node = row(
            status, recorded, excluded=copy.deepcopy(excluded_rows), not_built=copy.deepcopy(not_built_rows), **extra
        )
        workspace = self.workspace(
            nodes=[node],
            tests={MAIN: rust_tests("one", "two")},
            originals={NODE: scala(*originals)},
            retired_rows=retired_rows,
        )
        self.assert_rejected(workspace.verify_green(self, *RESPONSE), *needles)

    def test_green_row_with_passing_one_is_rejected(self):
        node = row("green", counts(4, 2, 1), excluded=EXCLUDED, not_built=NOT_BUILT, carried=[carried("one", MAIN)])
        workspace = self.workspace(
            nodes=[node],
            tests={MAIN: rust_tests("one", "two")},
            originals={NODE: scala(*FOUR)},
            retired_rows=[retired()],
        )
        self.assert_rejected(workspace.verify_green(self, *RESPONSE), "passing")

    def test_red_candidate_with_negative_stored_counts_is_rejected(self):
        """#463 C3: 完了候補行の保存済み負数（ported/passing）を静的検査で拒否する。"""
        for label, recorded in (("ported", counts(3, -1, None)), ("passing", counts(3, None, -1))):
            with self.subTest(field=label):
                node = row("red", recorded, not_built=[not_built("three")])
                workspace = self.workspace(
                    nodes=[node], tests={MAIN: rust_tests("one", "two")}, originals={NODE: scala("one", "two", "three")}
                )
                self.assert_rejected(workspace.verify_green(self, *RESPONSE), "negative")


def _add_broken_input_tests():
    for name, broken in BROKEN_INPUTS.items():
        for status in ("green", "red"):

            def test(self, status=status, broken=broken):
                self.reject(status, *broken)

            setattr(BrokenCompletion, f"test_{status}_row_{name}_is_rejected", test)


_add_broken_input_tests()


class OriginalAndScope(CompletionTest):
    """§4。原典を数えられない行は拒む。完了条件を課す行は呼び出しの範囲で決まる。"""

    def mixed(self, status, recorded, originals, **extra):
        node = row(status, recorded, not_built=[not_built("three")])
        return self.workspace(
            nodes=[node, *extra.pop("others", [])],
            tests={MAIN: rust_tests("one", "two"), **extra.pop("tests", {})},
            originals=originals,
            **extra,
        )

    def test_green_row_without_the_original_is_rejected(self):
        workspace = self.mixed("green", counts(3, 2, 2), {})
        self.assert_rejected(workspace.verify_green(self, *RESPONSE))

    def test_red_row_without_the_original_is_rejected(self):
        workspace = self.mixed("red", UNFILLED, {})
        self.assert_rejected(workspace.verify_green(self, *RESPONSE))

    def unsupported(self):
        text = scala("one", "two", "three").replace("{\n", '{\n  "A" should {\n  }\n', 1)
        return {NODE: text}

    def test_green_row_with_an_unsupported_original_is_rejected(self):
        workspace = self.mixed("green", counts(3, 2, 2), self.unsupported())
        self.assert_rejected(workspace.verify_green(self, *RESPONSE))

    def test_red_row_with_an_unsupported_original_is_rejected(self):
        workspace = self.mixed("red", UNFILLED, self.unsupported())
        self.assert_rejected(workspace.verify_green(self, *RESPONSE))

    def java_row(self, original_count):
        node = row("red", UNFILLED, node_id=JAVA_NODE, not_built=[not_built("three")])
        return self.workspace(
            nodes=[node], tests={MAIN: rust_tests("one", "two")}, originals={JAVA_NODE: java(original_count)}
        )

    def test_java_row_completes_with_the_annotated_count(self):
        workspace = self.java_row(3)
        result = workspace.verify_green(self, *RESPONSE)
        self.assert_completed(workspace, result, (3, 2, 2), node_id=JAVA_NODE)

    def test_java_row_with_an_unaccounted_case_is_rejected(self):
        result = self.java_row(4).verify_green(self, *RESPONSE)
        self.assert_rejected(result, "4", node_id=JAVA_NODE)

    def test_ledger_fallback_red_row_with_an_unaccounted_case_is_rejected(self):
        workspace = self.mixed("red", UNFILLED, {NODE: scala("one", "two", "three", "four")})
        env = {key: value for key, value in workspace.env.items() if key != "TAKT_PREVIOUS_RESPONSE_FILE"}
        result = workspace.verify_green(self, env=env)
        self.assertEqual(result.get("crate_source"), "ledger", result)
        self.assert_rejected(result, "4")

    def test_crate_scope_green_row_with_an_unaccounted_case_is_rejected(self):
        workspace = self.mixed("green", counts(3, 2, 2), {NODE: scala("one", "two", "three", "four")})
        self.assert_rejected(workspace.verify_green(self, "--crate", "c"), "4")

    def test_crate_scope_green_row_with_an_ignored_counted_test_fails(self):
        workspace = self.mixed(
            "green",
            counts(3, 2, 2),
            {NODE: scala("one", "two", "three")},
            tests={MAIN: rust_tests("one", "two", ignored=("two",))},
        )
        result = workspace.verify_green(self, "--crate", "c")
        self.assertIs(result["all_pass"], False, result)

    def test_crate_scope_does_not_force_completion_on_a_partial_row(self):
        partial_file = "crates/c/tests/partial.rs"
        partial = row(
            "unported",
            counts(3, 1, 1),
            node_id="P.scala",
            test_file=partial_file,
            carried=[carried("p", partial_file, origin="OldP.scala")],
        )
        workspace = self.mixed(
            "green",
            counts(3, 2, 2),
            {NODE: scala("one", "two", "three")},
            others=[partial],
            tests={partial_file: rust_tests("p")},
            retired_rows=[retired("OldP.scala", "P.scala")],
        )
        result = workspace.verify_green(self, "--crate", "c")
        self.assertIs(result["all_pass"], True, result)
        self.assertIs(result.get("ledger_rejected"), False, result)

    def test_non_list_excluded_or_not_built_on_plain_row_is_rejected(self):
        """#463 C4: 非混在・非 green 行でも excluded/not_built が配列でないときは静的に拒否する。"""
        for field, bad_value in (("excluded", "bad"), ("not_built", 1)):
            with self.subTest(field=field):
                node = row("unported", counts(2, 2, 2), **{field: bad_value})
                workspace = self.workspace(
                    nodes=[node], tests={MAIN: rust_tests("one", "two")}, originals={NODE: scala("one", "two")}
                )
                self.assert_rejected(workspace.verify_green(self, *RESPONSE), field)


def check_mixed_completion():
    suite = unittest.defaultTestLoader.loadTestsFromModule(sys.modules[__name__])
    result = unittest.TextTestRunner().run(suite)
    assert result.wasSuccessful(), "mixed completion contract failed"


if __name__ == "__main__":
    unittest.main()
