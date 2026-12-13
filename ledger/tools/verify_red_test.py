#!/usr/bin/env python3
"""verify_red.py の分類と台帳書き込みを、Isolation した一時ディレクトリで確かめる。

使い方:
    uv run --with pyyaml python3 ledger/tools/verify_red_test.py

verify_red.py は「直前の port-test 応答」から node/crate/test_file を読み、
対象テストを `cargo test` で実行して分類を返す。cargo と Pekko 原典は外部依存
なので、ここでは PATH の先頭にスタブ cargo を置き、PEKKO_ORIGINAL_ROOT に一時の
原典ツリーを用意し、`ledger/nodes.yaml` も一時ディレクトリに作って走らせる。
実リポジトリの台帳は書き換えない。

確かめる契約（計画の完了契約）:
  AG-CLASSIFY  移植が正しく実装が契約を満たす（全件成功 + 原典ケース数と承認済み除外の
               件数の和が通過数に一致）とき classification は already_green になる
  AG-EXCLUDED  台帳の cases.excluded の件数を passed に足して原典件数と突き合わせ、
               green の保存は total=原典件数、ported=passing=passed。除外が無いときは
               従来と同じ結果になる
  AG-NOTBUILT  台帳の cases.not_built の件数も passed に足す（混在の勘定）。同じ
               ケース名の重複（除外との重なりを含む）は数えない。
               要素は name/reason/alternative と人による承認記録を持つときだけ数え、
               未承認の要素が 1 件でもあれば already_green にしない。欄が無いノードは
               0 件として扱い、従来の結果を変えない
  AG-APPROVED  対象ノードの cases.excluded の各要素が、人間が記録する approved_by
               （空白以外の文字列）と approved_at（YYYY-MM-DD。引用なしの YAML 日付も可）を
               持つときだけ件数へ数える。欠落・空欄・null・不正な日付・不正な型が 1 件でも
               あれば count_excluded は None を返し、passed + excluded == original_cases の
               件数式が合っていても already_green にしない（unexpected_pass）。既存の
               name/reason だけの要素は未承認として拒否する（APPROVAL_CASES の表で確認）
               別ノードの引用なし不正日は対象ノードの判定に影響せず、対象の不正日だけが
               fail closed する（共有 SafeLoader は書き換えない）
  AG-COUNT     Scala のタグ付きケースも数え、`it should "..." in {` 形式も既知の書式として数える。
               既知の書式で全件を説明できない原典（WordSpec の `"name" must {` など。対応書式との
               混在を含む）は None にする
  AG-FALLBACK  原典が無い・ケース数不一致・0 件成功・失敗のときは unexpected_pass
               （または従来どおりの分類）で、台帳は green にしない
  AG-LEDGER    already_green のとき台帳は書き換えない（status は unported のまま）。green の
               永続化は record-already-green（record_already_green.py）が行う。cases は増減させない
  AG-REASON    already_green のとき stdout の reason が `already_green: ` で始まる。台帳の
               triage.reason と green の永続化は、verify_green と equivalence-review を通過後に
               record-already-green が呼ぶ mark_green が行う（AG-MARK-GREEN）
  AG-MARK-GREEN mark_green は status: green・cases.total/ported/passing・triage.reason
               （null/空のときだけ `already_green: `）を書き、既存の人間の理由は上書きしない
  AG-RESULT    already_green の判定結果（node/original_cases/passed/excluded/reason）を
               `.takt/already-green-result.json` へ書く（already_green でなければ classification のみ）。
               書込みに失敗したときは前回の結果を削除して終了コード 1 で失敗し、古い結果を
               record-already-green に読ませない
  AG-RECORD    record_already_green.py は result JSON が already_green のときだけ台帳の
               status/cases/triage.reason を書き、それ以外では台帳を変えない
  AG-MARK-RED  expected_* は従来どおり status: red（status 行だけを置換）
  AG-WORKFLOW  workflow の verify_red に already_green → verify_green の分岐があり、
               既存 4 分岐は残る（fallback の when(true) も含む）。verify_green は
               equivalence-review へ進む（already_green が機械ゲートを迂回しない）
  AG-LOOP      loop_monitors の cycle/threshold が変わっていない
  AG-PARSE     parse_passed は先頭の空 test result に引きずられず、対象テストの
               要約（最後の ok 行、または複数行の合計）から通過数を返す。
               失敗・0 件・不明は None
  AG-NONDEGRADE already_green で書いた台帳で rollup.py と check_needs.py が壊れない
"""

import json
import os
import stat
import subprocess
import sys
import tempfile
from datetime import date as datetime_date
from pathlib import Path

TOOLS = Path(__file__).resolve().parent
VERIFY_RED = TOOLS / "verify_red.py"
RECORD_ALREADY_GREEN = TOOLS / "record_already_green.py"
ROLLUP = TOOLS / "rollup.py"
CHECK_NEEDS = TOOLS / "check_needs.py"
REPO = Path(__file__).resolve().parents[2]
WORKFLOW = REPO / ".takt" / "workflows" / "fraktor-port-node.yaml"

NODE_ID = "actor-tests/src/test/java/org/apache/pekko/actor/AddressTest.java"
SCALA_NODE_ID = "actor-tests/src/test/scala/org/apache/pekko/actor/AddressSpec.scala"
CRATE = "fraktor-actor"
TEST_FILE = "crates/fraktor-actor/tests/address_test.rs"


def write(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


def fixture_env(**overrides: str) -> dict[str, str]:
    """一時の crate で cargo を走らせる子の環境。呼び出し元の CARGO_TARGET_DIR は引き継がない。

    一時の crate は作業場ごとに名前も相対パスも同じなので、出力先を共有すると cargo は同じ
    成果物の置き場を使い回す。先に作った作業場の試験には、後から別の作業場で建てた
    試験バイナリが新しいものとして使われてしまう（#1246）。外すと、一時の crate は作業場の
    target に、tools/syn-check は自分の既定の出力先に建つ。
    """
    env = {key: value for key, value in os.environ.items() if key != "CARGO_TARGET_DIR"}
    env.update(overrides)
    return env


APPROVED_BY = "synthetic-human-approver"
APPROVED_AT = "2026-11-20"


def case_block(
    node_id: str,
    total,
    ported,
    passing,
    status: str = "unported",
    excluded: list[str] | None = None,
    not_built: list[str] | None = None,
    not_built_approved: bool = True,
) -> str:
    """台帳の1ノード分の YAML。mark_red / already_green が触る欄だけを持つ。

    除外要素は name/reason に加えて、人による承認記録（approved_by/approved_at）を
    合成値で持つ。承認記録の妥当性は APPROVAL_CASES の表と _approved_item で確かめる。
    """

    def val(x):
        return "null" if x is None else x

    if excluded:
        excluded_yaml = "\n" + "".join(
            f"      - name: {name}\n"
            f"        reason: 承認済みの除外\n"
            f"        approved_by: {APPROVED_BY}\n"
            f"        approved_at: {APPROVED_AT}\n"
            for name in excluded
        )
    else:
        excluded_yaml = " []"

    if not_built:
        approval_yaml = (
            (f"        approved_by: {APPROVED_BY}\n        approved_at: {APPROVED_AT}\n") if not_built_approved else ""
        )
        not_built_yaml = "\n    not_built:" + "".join(
            f"\n      - name: {name}\n"
            f"        reason: 承認済みの作らない区分\n"
            f"        alternative: 型で示す\n"
            f"{approval_yaml}"
            for name in not_built
        )
    else:
        not_built_yaml = ""

    return (
        f"- id: {node_id}\n"
        f"  name: actor-tests:AddressTest\n"
        f"  kind: test\n"
        f"  pekko:\n"
        f"    module: actor-tests\n"
        f"    class: AddressTest\n"
        f"    test_cases_approx: 1\n"
        f"  status: {status}\n"
        f"  triage:\n"
        f"    kind: pending\n"
        f"    reason: null\n"
        f"  needs:\n"
        f"    testkit: []\n"
        f"    premise_flags: []\n"
        f"  depends_on_impl:\n"
        f"    modules: []\n"
        f"    coverage: approx\n"
        f"  cases:\n"
        f"    total: {val(total)}\n"
        f"    ported: {val(ported)}\n"
        f"    passing: {val(passing)}\n"
        f"    excluded:{excluded_yaml}\n"
        f"{not_built_yaml}\n"
        f"  rust:\n"
        f"    crate: {CRATE}\n"
        f"    test_file: {TEST_FILE}\n"
        f"  goal: G0d\n"
    )


OTHER_NODE_ID = "actor-tests/src/test/java/org/apache/pekko/actor/OtherTest.java"


def ledger_yaml(nodes: list[str]) -> str:
    return "nodes:\n" + "".join(nodes)


def java_original(cases: int) -> str:
    """原典テスト。@Test を cases 個だけ持つ。"""
    body = "".join(f"  @Test\n  public void case{i}() {{}}\n" for i in range(cases))
    return f"package org.apache.pekko.actor;\n\nimport org.junit.Test;\n\npublic class AddressTest {{\n{body}}}\n"


def scala_original(in_cases: int, tagged_cases: int = 0, must_case: bool = False) -> str:
    """原典の Scala テスト。`"..." in {` と taggedAs つきの in を持つ。

    must_case のとき、既知のケース書式ではない `"name" must {` のブロックを足す。
    """
    body = "".join(f'  "{name}" in {{\n  }}\n' for name in [f"plain {i}" for i in range(in_cases)])
    body += "".join(
        f'  "{name}" taggedAs TimingTest in {{\n  }}\n' for name in [f"tagged {i}" for i in range(tagged_cases)]
    )
    if must_case:
        body += '  "A suite" must {\n  }\n'
    return (
        "package org.apache.pekko.actor\n\n"
        "import org.apache.pekko.testkit.PekkoSpec\n\n"
        "class AddressSpec extends PekkoSpec {\n"
        f"{body}"
        "}\n"
    )


CARGO_STUB_OK = """#!/bin/sh
# cargo test を模す。標準出力に cargo と同じ要約行を出す。
cat <<'OUT'
running 1 test
test ported_case ... ok

test result: ok. {passed} passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s
OUT
"""

CARGO_STUB_FAILED = """#!/bin/sh
cat <<'OUT'
running 1 test
test ported_case ... FAILED

test result: FAILED. 0 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s
OUT
"""

CARGO_STUB_COMPILE_ERROR = """#!/bin/sh
cat >&2 <<'OUT'
error[E0425]: cannot find value `missing` in this scope
OUT
exit 1
"""

CARGO_STUB_ZERO = """#!/bin/sh
cat <<'OUT'
running 0 tests

test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
OUT
"""

# 実 cargo の対象テスト実行で観測された形。先頭に 0 件の test result（別バイナリの
# 要約）が出て、続いて対象テストの要約が出る。最初の行を採ると None になる。
CARGO_STUB_OK_AFTER_EMPTY_SUMMARY = """#!/bin/sh
cat <<'OUT'
running 0 tests

test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s

running {passed} tests
test ported_case ... ok

test result: ok. {passed} passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s
OUT
"""

# 対象バイナリが複数あるとき、cargo はバイナリごとに test result を出す。
CARGO_STUB_MULTI_SUMMARY = """#!/bin/sh
cat <<'OUT'
running 1 test

test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s

running 2 tests

test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s
OUT
"""

# 最後の要約だけ失敗する形。合計では 0 通過になるので None でなければならない。
CARGO_STUB_LAST_FAILED = """#!/bin/sh
cat <<'OUT'
running 1 test

test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s

running 1 test
test ported_case ... FAILED

test result: FAILED. 0 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s
OUT
"""


def install_cargo(root: Path, body: str, passed: int = 0) -> Path:
    """PATH の先頭に置くスタブ cargo を作り、そのディレクトリを返す。"""
    bindir = root / "stub-bin"
    bindir.mkdir(parents=True, exist_ok=True)
    cargo = bindir / "cargo"
    cargo.write_text(body.format(passed=passed), encoding="utf-8")
    cargo.chmod(cargo.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    return bindir


def make_scenario(
    root: Path,
    *,
    nodes_yaml: str,
    cargo_body: str,
    passed: int,
    original_cases: int | None,
    with_original: bool,
    original_text: str | None = None,
    node_id: str = NODE_ID,
) -> dict:
    """一時ワークスペースを作り、verify_red.py を走らせる準備をする。

    - ledger/nodes.yaml（一時）
    - スタブ cargo（PATH 先頭）
    - PEKKO_ORIGINAL_ROOT/<node id>（原典、with_original のとき）
    - 直前応答ファイル（node/crate/test_file の 3 行）
    """
    write(root / "ledger" / "nodes.yaml", nodes_yaml)
    if not (root / TEST_FILE).exists():
        write(root / TEST_FILE, "\n")
    bindir = install_cargo(root, cargo_body, passed)

    original_root = root / "pekko"
    if with_original and (original_text is not None or original_cases is not None):
        text = original_text if original_text is not None else java_original(original_cases)
        write(original_root / node_id, text)

    response = root / "previous-response.txt"
    write(response, f"node: {node_id}\ncrate: {CRATE}\ntest_file: {TEST_FILE}\n")

    env = {k: v for k, v in os.environ.items() if k != "TAKT_PREVIOUS_RESPONSE_FILE"}
    env["TAKT_PREVIOUS_RESPONSE_FILE"] = str(response)
    env["PEKKO_ORIGINAL_ROOT"] = str(original_root)
    # 原典を変更のない現行の基準 commit にする（verify_red は原典を検査してから数える）
    env["PEKKO_BASELINE_FILE"] = str(prepare_baseline_source(root))
    env["PATH"] = str(bindir) + os.pathsep + env.get("PATH", "")
    # 停止の状態は、動いていない側に固定する（cargo はスタブ）。停止中の止まり方は
    # test_rust_build_pause_stops_before_cargo が確かめる（issue #817）。
    not_paused = root / "rust-build-pause.json"
    write(not_paused, '{"active": false}')
    env["FRAKTOR_LOCAL_RUST_PAUSE_FILE"] = str(not_paused)
    return {"root": root, "env": env}


def run_verify_red(scenario: dict) -> dict:
    proc = subprocess.run(
        [sys.executable, str(VERIFY_RED)],
        cwd=str(scenario["root"]),
        env=scenario["env"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, (
        f"verify_red must always exit 0; got {proc.returncode}\nstdout={proc.stdout}\nstderr={proc.stderr}"
    )
    return json.loads(proc.stdout)


def ledger_doc(root: Path) -> dict:
    import yaml

    return yaml.safe_load((root / "ledger" / "nodes.yaml").read_text(encoding="utf-8"))


def node_entry(root: Path, node_id: str = NODE_ID) -> dict:
    for n in ledger_doc(root).get("nodes", []):
        if n.get("id") == node_id:
            return n
    raise AssertionError(f"node not found: {node_id}")


def test_already_green_when_ported_and_satisfied():
    """全件成功 + 原典ケース数一致 → already_green。台帳は書き換えない（green は ledger-update）。"""
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        scenario = make_scenario(
            root,
            nodes_yaml=ledger_yaml([case_block(NODE_ID, None, None, None)]),
            cargo_body=CARGO_STUB_OK,
            passed=2,
            original_cases=2,
            with_original=True,
        )
        result = run_verify_red(scenario)
        assert result["classification"] == "already_green", result
        assert result["green_recorded"] is False, result
        node = node_entry(root)
        assert node["status"] == "unported", node
        assert node["cases"]["total"] is None, node["cases"]
        assert node["cases"]["ported"] is None, node["cases"]
        assert node["cases"]["passing"] is None, node["cases"]
        print(
            "1. already_green (ported+satisfied):",
            result["classification"],
            "status =",
            node["status"],
            "cases =",
            node["cases"],
        )


def test_already_green_with_approved_not_built():
    """通過 2 + 承認済みの作らない区分 1 = 原典 3 件 → already_green（混在の勘定）。"""
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        scenario = make_scenario(
            root,
            nodes_yaml=ledger_yaml([case_block(NODE_ID, None, None, None, not_built=["someCase"])]),
            cargo_body=CARGO_STUB_OK,
            passed=2,
            original_cases=3,
            with_original=True,
        )
        result = run_verify_red(scenario)
        assert result["classification"] == "already_green", result
        assert result["not_built"] == 1, result
        print("1b. already_green (mixed not_built):", result["classification"], "not_built =", result["not_built"])


def test_unapproved_not_built_is_not_already_green():
    """作らない区分の要素に承認記録が無ければ、件数が合っても already_green にしない。"""
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        scenario = make_scenario(
            root,
            nodes_yaml=ledger_yaml(
                [case_block(NODE_ID, None, None, None, not_built=["someCase"], not_built_approved=False)]
            ),
            cargo_body=CARGO_STUB_OK,
            passed=2,
            original_cases=3,
            with_original=True,
        )
        result = run_verify_red(scenario)
        assert result["classification"] == "unexpected_pass", result
        assert result["not_built"] is None, result
        print("1c. unapproved not_built:", result["classification"])


def test_duplicate_not_built_names_are_not_already_green():
    """作らない区分に同じケース名が 2 件あれば、件数が合っても already_green にしない。"""
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        scenario = make_scenario(
            root,
            nodes_yaml=ledger_yaml([case_block(NODE_ID, None, None, None, not_built=["someCase", "someCase"])]),
            cargo_body=CARGO_STUB_OK,
            passed=1,
            original_cases=3,
            with_original=True,
        )
        result = run_verify_red(scenario)
        assert result["classification"] == "unexpected_pass", result
        assert result["not_built"] is None, result
        print("1d. duplicate not_built names:", result["classification"])


def test_same_name_in_excluded_and_not_built_is_not_already_green():
    """同じケース名が除外と作らない区分の両方にあれば、件数が合っても already_green にしない。"""
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        scenario = make_scenario(
            root,
            nodes_yaml=ledger_yaml(
                [case_block(NODE_ID, None, None, None, excluded=["sharedCase"], not_built=["sharedCase"])]
            ),
            cargo_body=CARGO_STUB_OK,
            passed=1,
            original_cases=3,
            with_original=True,
        )
        result = run_verify_red(scenario)
        assert result["classification"] == "unexpected_pass", result
        assert result["excluded"] == 1 and result["not_built"] == 1, result
        print("1e. cross-list duplicate name:", result["classification"])


def test_already_green_writes_result_file():
    """already_green の判定結果を `.takt/already-green-result.json` へ書く（AG-RESULT）。"""
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        scenario = make_scenario(
            root,
            nodes_yaml=ledger_yaml([case_block(NODE_ID, None, None, None)]),
            cargo_body=CARGO_STUB_OK,
            passed=2,
            original_cases=2,
            with_original=True,
        )
        result = run_verify_red(scenario)
        assert result["classification"] == "already_green", result
        saved = json.loads((root / ".takt" / "already-green-result.json").read_text(encoding="utf-8"))
        assert saved["classification"] == "already_green", saved
        assert saved["node"] == NODE_ID, saved
        assert saved["original_cases"] == 2 and saved["passed"] == 2, saved
        assert saved["excluded"] == 0, saved
        assert saved["reason"].startswith("already_green: "), saved
        print("1a. already_green writes result file:", saved["classification"])


def test_non_already_green_result_file_has_no_reason():
    """already_green でなければ result ファイルに classification だけを書き、record を no-op にする。"""
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        scenario = make_scenario(
            root,
            nodes_yaml=ledger_yaml([case_block(NODE_ID, None, None, None)]),
            cargo_body=CARGO_STUB_FAILED,
            passed=0,
            original_cases=2,
            with_original=True,
        )
        result = run_verify_red(scenario)
        assert result["classification"] == "expected_assertion", result
        saved = json.loads((root / ".takt" / "already-green-result.json").read_text(encoding="utf-8"))
        assert saved["classification"] == "expected_assertion", saved
        assert saved["node"] == NODE_ID, saved
        print("1b. non-already_green result file:", saved["classification"])


def test_unexpected_pass_when_original_missing():
    """原典が無い（移植の正しさを確かめられない）→ unexpected_pass、台帳は green にしない。"""
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        scenario = make_scenario(
            root,
            nodes_yaml=ledger_yaml([case_block(NODE_ID, None, None, None)]),
            cargo_body=CARGO_STUB_OK,
            passed=2,
            original_cases=None,
            with_original=False,
        )
        result = run_verify_red(scenario)
        assert result["classification"] == "unexpected_pass", result
        assert result.get("green_recorded") is False, result
        assert node_entry(root)["status"] == "unported", node_entry(root)
        print("2. unexpected_pass (no original):", result["classification"])


def test_unexpected_pass_when_case_count_mismatch():
    """原典ケース数と通過ケース数が一致しない → unexpected_pass、台帳は green にしない。"""
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        scenario = make_scenario(
            root,
            nodes_yaml=ledger_yaml([case_block(NODE_ID, None, None, None)]),
            cargo_body=CARGO_STUB_OK,
            passed=2,
            original_cases=3,
            with_original=True,
        )
        result = run_verify_red(scenario)
        assert result["classification"] == "unexpected_pass", result
        assert node_entry(root)["status"] == "unported", node_entry(root)
        print("3. unexpected_pass (count mismatch):", result["classification"])


def test_unexpected_pass_when_zero_cases_pass():
    """実行ケースが 0 件成功（契約充足を確かめられない）→ unexpected_pass。"""
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        scenario = make_scenario(
            root,
            nodes_yaml=ledger_yaml([case_block(NODE_ID, None, None, None)]),
            cargo_body=CARGO_STUB_ZERO,
            passed=0,
            original_cases=0,
            with_original=True,
        )
        result = run_verify_red(scenario)
        assert result["classification"] == "unexpected_pass", result
        assert node_entry(root)["status"] == "unported", node_entry(root)
        print("4. unexpected_pass (zero passed):", result["classification"])


def test_expected_compile_error_marks_red():
    """未実装によるコンパイルエラー → expected_compile_error、status: red。"""
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        scenario = make_scenario(
            root,
            nodes_yaml=ledger_yaml([case_block(NODE_ID, None, None, None)]),
            cargo_body=CARGO_STUB_COMPILE_ERROR,
            passed=0,
            original_cases=1,
            with_original=True,
        )
        result = run_verify_red(scenario)
        assert result["classification"] == "expected_compile_error", result
        assert result["red_recorded"] is True, result
        assert node_entry(root)["status"] == "red", node_entry(root)
        print("5. expected_compile_error → red:", result["classification"])


def test_rust_build_pause_stops_before_cargo():
    """停止中は cargo を起動せず、台帳も書かずに rust_build_paused を返す。
    停止を外すと、同じ配置で cargo のスタブに届く（issue #817）。"""
    recording_cargo = CARGO_STUB_COMPILE_ERROR.replace("#!/bin/sh\n", '#!/bin/sh\necho "$*" >> "$PWD/cargo.log"\n', 1)
    for active in (True, False):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            scenario = make_scenario(
                root,
                nodes_yaml=ledger_yaml([case_block(NODE_ID, None, None, None)]),
                cargo_body=recording_cargo,
                passed=0,
                original_cases=1,
                with_original=True,
            )
            pause = root / "pause.json"
            write(pause, json.dumps({"active": active}))
            scenario["env"]["FRAKTOR_LOCAL_RUST_PAUSE_FILE"] = str(pause)
            ledger_before = (root / "ledger" / "nodes.yaml").read_bytes()
            result = run_verify_red(scenario)
            cargo_log = root / "cargo.log"
            if active:
                assert result["classification"] == "rust_build_paused", result
                assert str(pause) in result["detail"], result
                assert not cargo_log.exists(), cargo_log.read_text(encoding="utf-8")
                assert (root / "ledger" / "nodes.yaml").read_bytes() == ledger_before
            else:
                assert result["classification"] == "expected_compile_error", result
                assert cargo_log.read_text(encoding="utf-8").startswith("test -p "), result
    print("5b. paused → rust_build_paused without cargo; not paused → reaches the cargo stub")


def test_workflow_aborts_when_rust_build_is_paused():
    """verify_red と verify_green は、停止中の結果を、ABORT 以外へ進む規則より前で ABORT にする（issue #817）。

    verify_red はいつもある classification で受ける。when() は無い鍵を読むと失敗するため。
    """
    import yaml

    doc = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))
    conditions = {
        "verify_red": 'when(context.verify_red.result.json.classification == "rust_build_paused")',
        "verify_green": "when(context.verify_green.result.json.rust_build_paused == true)",
    }
    for name, condition in conditions.items():
        rules = next(s for s in doc["steps"] if s["name"] == name)["rules"]
        index = next(i for i, r in enumerate(rules) if r["condition"] == condition)
        assert all(r["next"] == "ABORT" for r in rules[: index + 1]), rules
    print("5c. workflow aborts verify_red and verify_green on rust_build_paused")


def test_expected_assertion_marks_red():
    """アサーションで落ちる → expected_assertion、status: red。"""
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        scenario = make_scenario(
            root,
            nodes_yaml=ledger_yaml([case_block(NODE_ID, None, None, None)]),
            cargo_body=CARGO_STUB_FAILED,
            passed=0,
            original_cases=1,
            with_original=True,
        )
        result = run_verify_red(scenario)
        assert result["classification"] == "expected_assertion", result
        assert result["red_recorded"] is True, result
        assert node_entry(root)["status"] == "red", node_entry(root)
        print("6. expected_assertion → red:", result["classification"])


def test_mark_red_only_touches_status_line():
    """mark_red は status 行だけを置換し、cases などの他キーを書き換えない。"""
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        write(root / TEST_FILE, "".join(f"#[test]\nfn case_{i}() {{}}\n" for i in range(3)))
        nodes_yaml = ledger_yaml([case_block(NODE_ID, 3, 3, 3)])
        scenario = make_scenario(
            root,
            nodes_yaml=nodes_yaml,
            cargo_body=CARGO_STUB_COMPILE_ERROR,
            passed=0,
            original_cases=1,
            with_original=True,
        )
        before = (root / "ledger" / "nodes.yaml").read_text(encoding="utf-8").splitlines()
        run_verify_red(scenario)
        after = (root / "ledger" / "nodes.yaml").read_text(encoding="utf-8").splitlines()
        assert len(before) == len(after), (len(before), len(after))
        changed = [(b, a) for b, a in zip(before, after) if b != a]
        assert len(changed) == 1, changed
        old, new = changed[0]
        assert old.strip() == "status: unported", old
        assert new.strip() == "status: red", new
        node = node_entry(root)
        assert node["cases"]["total"] == 3, node["cases"]
        assert node["cases"]["ported"] == 3, node["cases"]
        assert node["cases"]["passing"] == 3, node["cases"]
        print("7. mark_red touches only status line")


def test_already_green_leaves_ledger_untouched():
    """already_green は台帳を書き換えない（byte 不変）。green の永続化は record-already-green。"""
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        scenario = make_scenario(
            root,
            nodes_yaml=ledger_yaml([case_block(NODE_ID, None, None, None)]),
            cargo_body=CARGO_STUB_OK,
            passed=1,
            original_cases=1,
            with_original=True,
        )
        before = (root / "ledger" / "nodes.yaml").read_text(encoding="utf-8")
        result = run_verify_red(scenario)
        assert result["classification"] == "already_green", result
        after = (root / "ledger" / "nodes.yaml").read_text(encoding="utf-8")
        assert before == after
        node = node_entry(root)
        assert node["status"] == "unported", node
        assert set(node["cases"].keys()) == {"total", "ported", "passing", "excluded"}, node["cases"]
        assert set(node["triage"].keys()) == {"kind", "reason"}, node["triage"]
        print("8. already_green leaves ledger untouched:", node["status"])


def test_workflow_has_already_green_branch_to_verify_green():
    """workflow の verify_red に already_green → verify_green の分岐があり、既存分岐も残る。

    already_green が equivalence-review へ直行すると verify_green の機械ゲートを迂回する。
    遷移先は verify_green であり、verify_green は equivalence-review へ進む。
    """
    import yaml

    doc = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))
    verify = next(s for s in doc["steps"] if s["name"] == "verify_red")
    conditions = [r["condition"] for r in verify["rules"]]
    target = [c for c in conditions if "already_green" in c]
    assert target, conditions
    ag_rule = next(r for r in verify["rules"] if "already_green" in r["condition"])
    assert ag_rule.get("next") == "verify_green", ag_rule
    assert ag_rule.get("next") != "equivalence-review", ag_rule
    joined = "\n".join(conditions)
    for expected in ("expected_compile_error", "expected_assertion", "unexpected_pass", "unclassifiable"):
        assert expected in joined, (expected, conditions)
    # fallback の when(true) → ABORT も残す
    assert any(r["condition"] == "when(true)" and r.get("next") == "ABORT" for r in verify["rules"]), verify["rules"]
    # verify_green は all_pass で equivalence-review へ進む（機械ゲートを迂回しない）
    vg = next(s for s in doc["steps"] if s["name"] == "verify_green")
    assert any(r.get("next") == "equivalence-review" for r in vg["rules"]), vg["rules"]
    # equivalence-review の通過後は record-already-green → ledger-update へ進む
    eq = next(s for s in doc["steps"] if s["name"] == "equivalence-review")
    assert any(r.get("next") == "record-already-green" for r in eq["rules"]), eq["rules"]
    rec = next(s for s in doc["steps"] if s["name"] == "record-already-green")
    assert rec.get("kind") == "system", rec
    assert any(r.get("next") == "ledger-update" for r in rec["rules"]), rec["rules"]
    # record-already-green は ledger-update の直前（台帳を緑にしてから完了判定へ渡す）
    names = [s["name"] for s in doc["steps"]]
    assert names.index("record-already-green") + 1 == names.index("ledger-update"), names
    print("9. workflow already_green →", ag_rule["next"], "(record → ledger-update)")


def test_verify_red_loop_monitor_matches_send_back_paths():
    """応答保存と任意の分類を除いて、5 回の red 差し戻しを数える。"""
    import yaml

    doc = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))
    cycles = [m["cycle"] for m in doc["loop_monitors"]]
    assert ["port-test", "verify_red"] in cycles, cycles
    vr = next(m for m in doc["loop_monitors"] if m["cycle"] == ["port-test", "verify_red"])
    assert vr.get("ignore_steps") == ["save-port-test-response", "classify-red"], vr
    assert vr.get("threshold") == 5, vr
    print("10. verify_red loop monitor matches both send-back paths")


def test_already_green_reason_returned_in_output():
    """already_green の理由を stdout の reason で返し、台帳の triage.reason は変えない（AG-REASON）。"""
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        scenario = make_scenario(
            root,
            nodes_yaml=ledger_yaml([case_block(NODE_ID, None, None, None)]),
            cargo_body=CARGO_STUB_OK,
            passed=1,
            original_cases=1,
            with_original=True,
        )
        result = run_verify_red(scenario)
        assert result["classification"] == "already_green", result
        assert result["green_recorded"] is False, result
        reason = result["reason"]
        assert isinstance(reason, str) and reason.strip(), result
        assert reason.startswith("already_green: "), reason
        node = node_entry(root)
        assert node["status"] == "unported", node
        assert node["triage"]["reason"] is None, node["triage"]
        assert set(node.keys()) == {
            "id",
            "name",
            "kind",
            "pekko",
            "status",
            "triage",
            "needs",
            "depends_on_impl",
            "cases",
            "rust",
            "goal",
        }, node.keys()
        print("12. already_green returns reason in stdout:", reason)


def test_existing_non_null_reason_is_preserved():
    """既存の非 null な triage.reason は already_green でも byte 不変（P4）。"""
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        nodes_yaml = ledger_yaml([case_block(NODE_ID, None, None, None)]).replace(
            "    reason: null\n", "    reason: 以前の理由  # do_not_port のとき必須\n"
        )
        scenario = make_scenario(
            root, nodes_yaml=nodes_yaml, cargo_body=CARGO_STUB_OK, passed=1, original_cases=1, with_original=True
        )
        before = (root / "ledger" / "nodes.yaml").read_text(encoding="utf-8").splitlines()
        result = run_verify_red(scenario)
        assert result["classification"] == "already_green", result
        assert result.get("green_recorded") is False, result
        after = (root / "ledger" / "nodes.yaml").read_text(encoding="utf-8").splitlines()
        before_reason = [l for l in before if l.strip().startswith("reason:")]
        after_reason = [l for l in after if l.strip().startswith("reason:")]
        assert before_reason == after_reason, (before_reason, after_reason)
        assert after_reason == ["    reason: 以前の理由  # do_not_port のとき必須"], after_reason
        node = node_entry(root)
        assert node["triage"]["reason"] == "以前の理由", node["triage"]
        assert node["status"] == "unported", node
        print("13. existing non-null reason preserved:", node["triage"]["reason"])


# 合成の基準タグ。record-already-green は、PEKKO_BASELINE_FILE が指す基準ファイルと
# pekko/ の HEAD を突き合わせて、台帳の verified_against に書くタグを決める。
BASELINE_TAG = "vTEST-current"
OLD_BASELINE_TAG = "vTEST-old"


def _git(*args: str, cwd: Path) -> str:
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
    return subprocess.run(
        ["git", "-c", "user.name=takt-test", "-c", "user.email=takt-test@example.invalid", *args],
        cwd=str(cwd),
        env=env,
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()


def prepare_baseline_source(root: Path, *, current: bool = True) -> Path:
    """root/pekko を git repo にし、root/baseline.env に基準を書いてそのパスを返す。

    current=True なら pekko/ の HEAD を現行の基準 commit にする。False なら HEAD を
    過去の基準の commit にし、現行の基準には別の commit を書く。
    """
    pekko = root / "pekko"
    pekko.mkdir(parents=True, exist_ok=True)
    _git("init", "-q", cwd=pekko)
    _git("add", "-A", cwd=pekko)
    _git("commit", "-q", "--allow-empty", "-m", "source", cwd=pekko)
    head = _git("rev-parse", "HEAD", cwd=pekko)
    other = "0" * 40
    current_commit, old_commit = (head, other) if current else (other, head)
    baseline = root / "baseline.env"
    write(
        baseline,
        f"PEKKO_BASELINE_TAG={BASELINE_TAG}\nPEKKO_BASELINE_COMMIT={current_commit}\n"
        f"PEKKO_HISTORICAL_BASELINES={OLD_BASELINE_TAG}:{old_commit}\n",
    )
    return baseline


def _run_mark_green(root: Path, node_id: str, total: int, passed: int, reason: str) -> bool:
    """一時台帳を作り、verify_red の mark_green をサブプロセスで呼ぶ（LEDGER は cwd 相対）。"""
    import importlib

    sys.path.insert(0, str(TOOLS))
    try:
        module = importlib.import_module("verify_red")
    finally:
        sys.path.remove(str(TOOLS))
    cwd = os.getcwd()
    try:
        os.chdir(root)
        return module.mark_green(node_id, total, passed, reason, BASELINE_TAG)
    finally:
        os.chdir(cwd)


def test_mark_green_persists_green_and_reason():
    """ledger-update 用の mark_green は status green・cases 実数・triage.reason を書く（green 記録）。"""
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        write(root / "ledger" / "nodes.yaml", ledger_yaml([case_block(NODE_ID, None, None, None)]))
        reason = "already_green: 原典 Pekko のケース数 2 と通過ケース数 2（承認済みの除外 0 件）が一致"
        assert _run_mark_green(root, NODE_ID, 2, 2, reason) is True
        node = node_entry(root)
        assert node["status"] == "green", node
        assert node["cases"]["total"] == 2 and node["cases"]["ported"] == 2 and node["cases"]["passing"] == 2, node[
            "cases"
        ]
        assert node["triage"]["reason"] == reason, node["triage"]
        assert set(node["triage"].keys()) == {"kind", "reason"}, node["triage"]
        assert node["verified_against"] == BASELINE_TAG, node
        text = (root / "ledger" / "nodes.yaml").read_text(encoding="utf-8")
        assert text.endswith(f"  goal: G0d\n  verified_against: {BASELINE_TAG}\n"), text
        print("13a. mark_green persists green + cases + reason:", node["status"])


def test_mark_green_stops_at_the_retired_section():
    """台帳の末尾の現役ノードを green にしても、最上位の retired の前に書き、退役の記録を壊さない。"""
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        retired = (
            "# 退役したノード\nretired:\n- id: old/A.scala\n  kind: test\n  status: green\n"
            "  verified_against: v2.0.0\n  retired:\n    at: 2026-11-25\n    reason: moved\n"
            "    successor: a/A.scala\n"
        )
        write(root / "ledger" / "nodes.yaml", ledger_yaml([case_block(NODE_ID, None, None, None)]) + retired)
        assert _run_mark_green(root, NODE_ID, 2, 2, "already_green: x") is True
        import yaml

        doc = yaml.safe_load((root / "ledger" / "nodes.yaml").read_text(encoding="utf-8"))
        assert doc["nodes"][-1]["verified_against"] == BASELINE_TAG, doc["nodes"][-1]
        assert doc["retired"][0]["id"] == "old/A.scala" and "verified_against" not in {
            k for k in doc if k != "nodes" and k != "retired"
        }, doc.keys()
        assert (root / "ledger" / "nodes.yaml").read_text(encoding="utf-8").endswith(retired)
        assert _run_mark_green(root, "old/A.scala", 1, 1, "already_green: y") is False
        print("13c. mark_green stops at the retired section and does not touch retired records")


def test_mark_green_preserves_human_reason():
    """mark_green は人間が書いた既存の triage.reason を上書きしない（False を返す）。"""
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        nodes_yaml = ledger_yaml([case_block(NODE_ID, None, None, None)]).replace(
            "    reason: null\n", "    reason: 以前の理由  # do_not_port のとき必須\n"
        )
        write(root / "ledger" / "nodes.yaml", nodes_yaml)
        assert _run_mark_green(root, NODE_ID, 1, 1, "already_green: 新しい理由") is False
        node = node_entry(root)
        assert node["triage"]["reason"] == "以前の理由", node["triage"]
        assert node["status"] == "green", node
        print("13a-2. mark_green preserves human reason:", node["triage"]["reason"])


def _stamp_provenance(root: Path, baseline: Path) -> None:
    """手で書いた判定結果に、用意した原典での verify_red が書く出所を足す。"""
    result_path = root / ".takt" / "already-green-result.json"
    if not result_path.exists():
        return
    values = dict(line.split("=", 1) for line in baseline.read_text(encoding="utf-8").splitlines())
    data = json.loads(result_path.read_text(encoding="utf-8"))
    data.update(
        {
            "source_tag": values["PEKKO_BASELINE_TAG"],
            "source_commit": _git("rev-parse", "HEAD", cwd=root / "pekko"),
            "source_root": str((root / "pekko").resolve()),
        }
    )
    result_path.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")


def _run_record_already_green(
    root: Path,
    *,
    current_source: bool = True,
    prepare: bool = True,
    original_root: Path | None = None,
    stamp: bool = True,
) -> dict:
    """record_already_green.py を cwd=root で実行し、stdout の JSON を返す。

    prepare=True なら root/pekko を基準の原典として用意し直す（current_source=False なら過去の
    基準の原典）。このとき stamp=True なら、手で書いた判定結果に用意した原典の出所を足す
    （その原典で verify_red が走った状態にする。stamp=False は出所の無い旧形式の結果）。
    prepare=False なら既に用意した root/baseline.env と原典、判定結果をそのまま使う（原典を
    変更してから記録させるテスト用）。original_root を渡すと PEKKO_ORIGINAL_ROOT にする。
    """
    env = {k: v for k, v in os.environ.items() if k != "PEKKO_ORIGINAL_ROOT"}
    if not (root / TEST_FILE).exists():
        write(root / TEST_FILE, "\n")
    if prepare:
        baseline = prepare_baseline_source(root, current=current_source)
        env["PEKKO_BASELINE_FILE"] = str(baseline)
        if stamp:
            _stamp_provenance(root, baseline)
    else:
        env["PEKKO_BASELINE_FILE"] = str(root / "baseline.env")
    if original_root is not None:
        env["PEKKO_ORIGINAL_ROOT"] = str(original_root)
    proc = subprocess.run(
        [sys.executable, str(RECORD_ALREADY_GREEN)], cwd=str(root), env=env, capture_output=True, text=True, check=False
    )
    assert proc.returncode == 0, (
        f"record_already_green must always exit 0; got {proc.returncode}\nstdout={proc.stdout}\nstderr={proc.stderr}"
    )
    return json.loads(proc.stdout)


def test_record_already_green_writes_green_and_reason():
    """result JSON が already_green のとき、台帳に status green・cases・triage.reason を書く。"""
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        write(root / "ledger" / "nodes.yaml", ledger_yaml([case_block(NODE_ID, None, None, None)]))
        write(
            root / ".takt" / "already-green-result.json",
            json.dumps(
                {
                    "classification": "already_green",
                    "node": NODE_ID,
                    "original_cases": 2,
                    "passed": 2,
                    "excluded": 0,
                    "reason": "already_green: 原典 Pekko のケース数 2 と通過ケース数 2 が一致",
                },
                ensure_ascii=False,
            ),
        )
        result = _run_record_already_green(root)
        assert result["recorded"] is True and result["already_green"] is True, result
        node = node_entry(root)
        assert node["status"] == "green", node
        assert node["cases"]["total"] == 2 and node["cases"]["ported"] == 2 and node["cases"]["passing"] == 2, node[
            "cases"
        ]
        assert node["triage"]["reason"].startswith("already_green: "), node["triage"]
        assert node["verified_against"] == BASELINE_TAG, node
        print("13d. record-already-green writes green + cases + reason:", node["status"])


def test_record_already_green_keeps_a_column_zero_comment_inside_the_node():
    """ノードの中の列 0 の注記（cases.total と ported の間）でも、記録が同じノードにそろい、台帳が壊れない。

    退役の節がある台帳と無い台帳の両方で、status・件数の 3 欄・照合タグが対象のノードに入り、
    ほかのノードと退役の節は変わらないことを確かめる。
    """
    import yaml

    other = case_block("actor-tests/src/test/java/org/apache/pekko/actor/Other.java", 1, 1, 1, status="green")
    target = case_block(NODE_ID, None, None, None).replace("    total: null\n", "    total: null\n# case counts\n\n", 1)
    assert "# case counts" in target
    retired = (
        "# 退役したノード\nretired:\n- id: old/A.java\n  kind: test\n  status: green\n"
        "  retired:\n    at: 2026-11-25\n    reason: moved\n    successor: x\n"
    )
    for label, tail in (("without retired", ""), ("with retired", retired)):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            original = ledger_yaml([other, target]) + tail
            write(root / "ledger" / "nodes.yaml", original)
            before = yaml.safe_load(original)
            write(
                root / ".takt" / "already-green-result.json",
                json.dumps(
                    {
                        "classification": "already_green",
                        "node": NODE_ID,
                        "original_cases": 2,
                        "passed": 2,
                        "excluded": 0,
                        "reason": "already_green: 原典 Pekko のケース数 2 と通過ケース数 2 が一致",
                    },
                    ensure_ascii=False,
                ),
            )
            result = _run_record_already_green(root)
            assert result["recorded"] is True, (label, result)
            text = (root / "ledger" / "nodes.yaml").read_text(encoding="utf-8")
            after = yaml.safe_load(text)
            node = next(n for n in after["nodes"] if n["id"] == NODE_ID)
            assert node["status"] == "green", (label, node)
            assert (node["cases"]["total"], node["cases"]["ported"], node["cases"]["passing"]) == (2, 2, 2), (
                label,
                node,
            )
            assert node["verified_against"] == BASELINE_TAG, (label, node)
            assert after["nodes"][0] == before["nodes"][0], label
            assert after.get("retired") == before.get("retired"), label
            assert "# case counts" in text, label
            if tail:
                assert text.endswith(tail), label
            print(f"13e. record-already-green with a comment inside the node ({label}): valid and complete")


NO_YAML_LAUNCH = (
    "import importlib.abc, runpy, sys\n"
    "class _NoYaml(importlib.abc.MetaPathFinder):\n"
    "    def find_spec(self, name, path=None, target=None):\n"
    "        if name == 'yaml' or name.startswith('yaml.'):\n"
    "            raise ImportError('yaml is not available in this launch')\n"
    "        return None\n"
    "sys.meta_path.insert(0, _NoYaml())\n"
    "sys.argv = [sys.argv[1]]\n"
    "runpy.run_path(sys.argv[0], run_name='__main__')\n"
)


def _record_both_ways(root: Path) -> dict[str, tuple[dict, str]]:
    """同じ台帳で、PyYAML のある起動（CI 相当）と無い起動（TAKT 相当）の record_already_green を走らせる。"""
    original = (root / "ledger" / "nodes.yaml").read_text(encoding="utf-8")
    if not (root / TEST_FILE).exists():
        write(root / TEST_FILE, "\n")
    baseline = prepare_baseline_source(root, current=True)
    _stamp_provenance(root, baseline)
    result_json = (root / ".takt" / "already-green-result.json").read_text(encoding="utf-8")
    env = {k: v for k, v in os.environ.items() if k != "PEKKO_ORIGINAL_ROOT"}
    env["PEKKO_BASELINE_FILE"] = str(baseline)
    outcomes = {}
    for label, command in (
        ("with yaml", [sys.executable, str(RECORD_ALREADY_GREEN)]),
        ("without yaml", [sys.executable, "-c", NO_YAML_LAUNCH, str(RECORD_ALREADY_GREEN)]),
    ):
        write(root / "ledger" / "nodes.yaml", original)
        write(root / ".takt" / "already-green-result.json", result_json)
        proc = subprocess.run(command, cwd=str(root), env=env, capture_output=True, text=True, check=False)
        assert proc.returncode == 0, (label, proc.stdout, proc.stderr)
        outcomes[label] = (json.loads(proc.stdout), (root / "ledger" / "nodes.yaml").read_text(encoding="utf-8"))
    return outcomes


def _green_result_json(root: Path) -> None:
    write(
        root / ".takt" / "already-green-result.json",
        json.dumps(
            {
                "classification": "already_green",
                "node": NODE_ID,
                "original_cases": 2,
                "passed": 2,
                "excluded": 0,
                "reason": "already_green: 原典 Pekko のケース数 2 と通過ケース数 2 が一致",
            },
            ensure_ascii=False,
        ),
    )


def test_record_already_green_reaches_the_node_when_retired_comes_first_in_both_launches():
    """retired が nodes より先にあっても、注記があっても、両方の起動で現役ノードに記録し、ほかは保つ。"""
    import yaml

    other = case_block("actor-tests/src/test/java/org/apache/pekko/actor/Other.java", 1, 1, 1, status="green")
    target = case_block(NODE_ID, None, None, None).replace("    total: null\n", "    total: null\n# case counts\n", 1)
    retired = (
        "# 退役したノード\nretired:\n- id: old/A.java\n  kind: test\n  status: green\n"
        "  retired:\n    at: 2026-11-25\n    reason: moved\n    successor: x\n"
    )
    nodes_part = ledger_yaml([other, target])
    for label_order, text in (
        ("retired first", "# 台帳\n" + retired + nodes_part),
        ("retired last", nodes_part + retired),
    ):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            write(root / "ledger" / "nodes.yaml", text)
            _green_result_json(root)
            before = yaml.safe_load(text)
            for launch, (result, written) in _record_both_ways(root).items():
                label = f"{label_order}, {launch}"
                assert result["recorded"] is True, (label, result)
                after = yaml.safe_load(written)
                node = next(n for n in after["nodes"] if n["id"] == NODE_ID)
                assert node["status"] == "green" and node["verified_against"] == BASELINE_TAG, (label, node)
                assert (node["cases"]["total"], node["cases"]["ported"], node["cases"]["passing"]) == (2, 2, 2), label
                assert [n["id"] for n in after["nodes"]] == [n["id"] for n in before["nodes"]], label
                assert after["nodes"][0] == before["nodes"][0] and after["retired"] == before["retired"], label
                assert retired in written and "# case counts" in written, label
                print(f"13f. record-already-green ({label}): recorded on the active node, the rest kept")


def test_record_already_green_refuses_a_node_missing_a_count_line_in_both_launches():
    """cases.passing の行が無いノードは、両方の起動で記録せず、台帳をバイト単位で変えない。"""
    target = case_block(NODE_ID, None, None, None).replace("    passing: null\n", "", 1)
    assert "passing:" not in target
    text = ledger_yaml([target]) + "retired:\n- id: old/A.java\n  kind: test\n"
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        write(root / "ledger" / "nodes.yaml", text)
        _green_result_json(root)
        for launch, (result, written) in _record_both_ways(root).items():
            assert result["recorded"] is False, (launch, result)
            assert written == text, launch
            print(f"13g. record-already-green ({launch}): a missing passing line is not recorded, bytes unchanged")


def test_record_already_green_refuses_a_source_that_is_not_the_current_baseline():
    """pekko/ が過去の基準の原典なら green を書かない（旧原典の照合に現行タグを付けない）。"""
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        write(root / "ledger" / "nodes.yaml", ledger_yaml([case_block(NODE_ID, None, None, None)]))
        write(
            root / ".takt" / "already-green-result.json",
            json.dumps(
                {
                    "classification": "already_green",
                    "node": NODE_ID,
                    "original_cases": 2,
                    "passed": 2,
                    "excluded": 0,
                    "reason": "already_green: 原典 Pekko のケース数 2 と通過ケース数 2 が一致",
                },
                ensure_ascii=False,
            ),
        )
        before = (root / "ledger" / "nodes.yaml").read_text(encoding="utf-8")
        result = _run_record_already_green(root, current_source=False)
        assert result["recorded"] is False and result["already_green"] is True, result
        assert OLD_BASELINE_TAG in result["detail"], result
        assert result["source_ok"] is False, result
        assert (root / "ledger" / "nodes.yaml").read_text(encoding="utf-8") == before
        print("13d-2. record-already-green refuses a historical baseline source")


def _dirty_original_scenario(root: Path, *, committed_cases: int, local_cases: int, passed: int) -> dict:
    """原典を committed_cases 件で基準 commit にし、追跡ファイルを local_cases 件の内容に書き換える。

    レビューで示された再現（現行の基準の checkout にある追跡済みテストを、過去の基準の内容に置く）を
    合成の基準で作る。HEAD は基準 commit のままで、変更は作業ツリーにだけある。
    """
    scenario = make_scenario(
        root,
        nodes_yaml=ledger_yaml([case_block(NODE_ID, None, None, None)]),
        cargo_body=CARGO_STUB_OK,
        passed=passed,
        original_cases=committed_cases,
        with_original=True,
    )
    write(root / "pekko" / NODE_ID, java_original(local_cases))
    return scenario


def test_modified_tracked_original_is_rejected_by_verify_red():
    """HEAD が基準 commit でも、追跡ファイルが書き換わった原典では数えない（source_rejected）。

    修正前は書き換えた内容のケース数 1 と通過 1 が一致し、already_green になっていた。
    利用者の変更は消さない。
    """
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        scenario = _dirty_original_scenario(root, committed_cases=2, local_cases=1, passed=1)
        before = (root / "ledger" / "nodes.yaml").read_text(encoding="utf-8")
        result = run_verify_red(scenario)
        assert result["classification"] == "source_rejected", result
        assert NODE_ID in result["detail"] and "local change" in result["detail"], result
        assert (root / "ledger" / "nodes.yaml").read_text(encoding="utf-8") == before
        assert (root / "pekko" / NODE_ID).read_text(encoding="utf-8") == java_original(1), (
            "the user's change to the source must be kept"
        )
        saved = json.loads((root / ".takt" / "already-green-result.json").read_text(encoding="utf-8"))
        assert saved["classification"] == "source_rejected", saved
        record = _run_record_already_green(root, prepare=False)
        assert record["source_ok"] is False and record["recorded"] is False, record
        assert (root / "ledger" / "nodes.yaml").read_text(encoding="utf-8") == before
        print("13h. modified tracked original → source_rejected, recorder refuses, change kept")


def test_untracked_file_in_original_is_rejected_by_verify_red():
    """基準 commit に無いファイルを原典に置いても、そのノードを数えない。"""
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        scenario = make_scenario(
            root,
            nodes_yaml=ledger_yaml([case_block(NODE_ID, None, None, None)]),
            cargo_body=CARGO_STUB_OK,
            passed=1,
            original_cases=None,
            with_original=False,
        )
        write(root / "pekko" / NODE_ID, java_original(1))
        result = run_verify_red(scenario)
        assert result["classification"] == "source_rejected", result
        assert (root / "pekko" / NODE_ID).exists(), "the untracked file must be kept"
        print("13i. untracked file in original → source_rejected")


def test_recorder_rejects_a_source_modified_after_verify_red():
    """verify_red の後に原典が書き換わったら、already_green でも green を書かない。"""
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        scenario = make_scenario(
            root,
            nodes_yaml=ledger_yaml([case_block(NODE_ID, None, None, None)]),
            cargo_body=CARGO_STUB_OK,
            passed=2,
            original_cases=2,
            with_original=True,
        )
        result = run_verify_red(scenario)
        assert result["classification"] == "already_green", result
        assert result["source_tag"] == BASELINE_TAG, result
        assert result["source_root"] == str((root / "pekko").resolve()), result
        write(root / "pekko" / NODE_ID, java_original(1))
        before = (root / "ledger" / "nodes.yaml").read_text(encoding="utf-8")
        record = _run_record_already_green(root, prepare=False)
        assert record["source_ok"] is False and record["recorded"] is False, record
        assert (root / "ledger" / "nodes.yaml").read_text(encoding="utf-8") == before
        print("13j. source modified after verify_red → recorder refuses")


def test_recorder_rejects_a_different_source_root_than_verify_red():
    """verify_red と記録で原典の場所が違えば、どちらも基準でも green を書かない。"""
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        scenario = make_scenario(
            root,
            nodes_yaml=ledger_yaml([case_block(NODE_ID, None, None, None)]),
            cargo_body=CARGO_STUB_OK,
            passed=2,
            original_cases=2,
            with_original=True,
        )
        result = run_verify_red(scenario)
        assert result["classification"] == "already_green", result
        # 同じ commit の別の clone を、記録のステップだけが使う
        other = root / "other-pekko"
        _git("clone", "-q", str(root / "pekko"), str(other), cwd=root)
        before = (root / "ledger" / "nodes.yaml").read_text(encoding="utf-8")
        record = _run_record_already_green(root, prepare=False, original_root=other)
        assert record["source_ok"] is False and record["recorded"] is False, record
        assert "verify_red used" in record["detail"], record
        assert (root / "ledger" / "nodes.yaml").read_text(encoding="utf-8") == before
        print("13k. different source root between verify_red and recorder → refused")


def test_recorder_rejects_an_old_result_without_provenance():
    """出所の無い旧形式の already_green 結果は、同じ場所の原典を現行の基準に置き直しても記録しない。

    旧版の verify_red は出所を書かなかった。その結果が残ったまま pekko/ を現行の基準に
    差し替えると、修正前は記録の時点の原典だけを見て、現行タグで green を書いていた。
    """
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        write(root / "ledger" / "nodes.yaml", ledger_yaml([case_block(NODE_ID, None, None, None)]))
        old_result = {
            "classification": "already_green",
            "node": NODE_ID,
            "original_cases": 1,
            "passed": 1,
            "excluded": 0,
            "reason": "already_green: 旧原典で数えたケース数 1 と通過ケース数 1 が一致",
        }
        write(root / ".takt" / "already-green-result.json", json.dumps(old_result, ensure_ascii=False))
        before = (root / "ledger" / "nodes.yaml").read_text(encoding="utf-8")
        # 同じ root/pekko を、変更のない現行の基準の原典として用意し直す
        record = _run_record_already_green(root, stamp=False)
        assert record["source_ok"] is False and record["recorded"] is False, record
        assert "lacks provenance" in record["detail"] and "re-run verify_red" in record["detail"], record
        assert (root / "ledger" / "nodes.yaml").read_text(encoding="utf-8") == before
        # 出所の値が不正（空や型違い）でも同じく拒否する
        for broken in (
            {"source_tag": "", "source_commit": "x", "source_root": "y"},
            {"source_tag": BASELINE_TAG, "source_commit": 1, "source_root": "y"},
        ):
            write(
                root / ".takt" / "already-green-result.json", json.dumps({**old_result, **broken}, ensure_ascii=False)
            )
            record = _run_record_already_green(root, prepare=False)
            assert record["source_ok"] is False and record["recorded"] is False, (broken, record)
        # 出所が別の commit（同じタグ名）を指す結果も拒否する
        write(
            root / ".takt" / "already-green-result.json",
            json.dumps(
                {
                    **old_result,
                    "source_tag": BASELINE_TAG,
                    "source_commit": "f" * 40,
                    "source_root": str((root / "pekko").resolve()),
                },
                ensure_ascii=False,
            ),
        )
        record = _run_record_already_green(root, prepare=False)
        assert record["source_ok"] is False and "current baseline" in record["detail"], record
        assert (root / "ledger" / "nodes.yaml").read_text(encoding="utf-8") == before
        print("13m. old result without provenance → recorder refuses and asks to re-run verify_red")


def test_workflow_stops_before_ledger_update_when_the_source_is_rejected():
    """source_rejected は verify_red の when(true) で ABORT、source_ok が false なら ledger-update へ進まない。"""
    import yaml

    doc = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))
    steps = {s["name"]: s for s in doc["steps"]}
    verify_rules = steps["verify_red"]["rules"]
    assert not any("source_rejected" in r["condition"] and r.get("next") != "ABORT" for r in verify_rules), verify_rules
    assert verify_rules[-1] == {"condition": "when(true)", "next": "ABORT"}, verify_rules
    rec_rules = steps["record-already-green"]["rules"]
    assert rec_rules == [
        {"condition": "when(context.record-already-green.result.json.ledger_rejected == true)", "next": "ABORT"},
        {"condition": "when(context.record-already-green.result.json.source_ok == true)", "next": "ledger-update"},
        {"condition": "when(true)", "next": "ABORT"},
    ], rec_rules
    # ledger-update へ入る遷移は record-already-green の source_ok だけ
    into_ledger_update = [
        (name, r) for name, step in steps.items() for r in step.get("rules", []) if r.get("next") == "ledger-update"
    ]
    assert [name for name, _ in into_ledger_update] == ["record-already-green"], into_ledger_update
    print("13l. rejected source never reaches ledger-update")


def test_record_already_green_preserves_human_reason():
    """result JSON が already_green でも、人間が書いた既存の triage.reason は上書きしない。"""
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        nodes_yaml = ledger_yaml([case_block(NODE_ID, None, None, None)]).replace(
            "    reason: null\n", "    reason: 以前の理由  # do_not_port のとき必須\n"
        )
        write(root / "ledger" / "nodes.yaml", nodes_yaml)
        write(
            root / ".takt" / "already-green-result.json",
            json.dumps(
                {
                    "classification": "already_green",
                    "node": NODE_ID,
                    "original_cases": 1,
                    "passed": 1,
                    "excluded": 0,
                    "reason": "already_green: 新しい理由",
                },
                ensure_ascii=False,
            ),
        )
        _run_record_already_green(root)
        node = node_entry(root)
        assert node["triage"]["reason"] == "以前の理由", node["triage"]
        assert node["status"] == "green", node
        print("13e. record-already-green preserves human reason:", node["triage"]["reason"])


def test_record_already_green_skips_when_not_already_green():
    """classification が already_green でなければ台帳を書き換えない（AG-RECORD）。"""
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        write(root / "ledger" / "nodes.yaml", ledger_yaml([case_block(NODE_ID, None, None, None)]))
        write(
            root / ".takt" / "already-green-result.json",
            json.dumps({"classification": "expected_assertion", "node": NODE_ID}, ensure_ascii=False),
        )
        before = (root / "ledger" / "nodes.yaml").read_text(encoding="utf-8")
        result = _run_record_already_green(root)
        assert result["already_green"] is False and result["recorded"] is False, result
        after = (root / "ledger" / "nodes.yaml").read_text(encoding="utf-8")
        assert before == after
        print("13f. record-already-green leaves ledger untouched when not already_green")


def test_record_already_green_without_result_file():
    """result JSON が無ければ何も書かず success を返す（未実行の防御）。"""
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        write(root / "ledger" / "nodes.yaml", ledger_yaml([case_block(NODE_ID, None, None, None)]))
        before = (root / "ledger" / "nodes.yaml").read_text(encoding="utf-8")
        result = _run_record_already_green(root)
        assert result["already_green"] is False, result
        assert (root / "ledger" / "nodes.yaml").read_text(encoding="utf-8") == before
        print("13g. record-already-green with no result file is a no-op")


def test_null_reason_stays_null_when_already_green():
    """triage.reason が null のとき、already_green でも台帳には書かない（green は ledger-update）。"""
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        scenario = make_scenario(
            root,
            nodes_yaml=ledger_yaml([case_block(NODE_ID, None, None, None)]),
            cargo_body=CARGO_STUB_OK,
            passed=1,
            original_cases=1,
            with_original=True,
        )
        result = run_verify_red(scenario)
        assert result["classification"] == "already_green", result
        assert result.get("green_recorded") is False, result
        text = (root / "ledger" / "nodes.yaml").read_text(encoding="utf-8")
        reason_lines = [l for l in text.splitlines() if l.strip().startswith("reason:")]
        assert reason_lines == ["    reason: null"], reason_lines
        assert node_entry(root)["triage"]["reason"] is None
        print("13b. null reason stays null:", reason_lines)


def test_empty_reason_stays_empty_when_already_green():
    """triage.reason が空文字列でも、already_green は台帳を書き換えない（境界値）。"""
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        nodes_yaml = ledger_yaml([case_block(NODE_ID, None, None, None)]).replace(
            "    reason: null\n", "    reason: ''\n"
        )
        scenario = make_scenario(
            root, nodes_yaml=nodes_yaml, cargo_body=CARGO_STUB_OK, passed=1, original_cases=1, with_original=True
        )
        before = (root / "ledger" / "nodes.yaml").read_text(encoding="utf-8")
        result = run_verify_red(scenario)
        assert result["classification"] == "already_green", result
        assert result.get("green_recorded") is False, result
        after = (root / "ledger" / "nodes.yaml").read_text(encoding="utf-8")
        assert before == after, (before, after)
        print("13c. empty reason untouched")


def test_already_green_does_not_add_reason_key():
    """triage.reason キーが無い台帳でも、already_green はキーを追加しない。"""
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        nodes_yaml = ledger_yaml([case_block(NODE_ID, None, None, None)]).replace("    reason: null\n", "")
        scenario = make_scenario(
            root, nodes_yaml=nodes_yaml, cargo_body=CARGO_STUB_OK, passed=1, original_cases=1, with_original=True
        )
        before = (root / "ledger" / "nodes.yaml").read_text(encoding="utf-8")
        result = run_verify_red(scenario)
        assert result["classification"] == "already_green", result
        assert result.get("green_recorded") is False, result
        after = (root / "ledger" / "nodes.yaml").read_text(encoding="utf-8")
        assert before == after, (before, after)
        node = node_entry(root)
        assert "reason" not in node["triage"], node["triage"]
        assert node["status"] == "unported", node
        print("14. already_green without reason key untouched:", node["triage"])


def test_parse_passed_skips_leading_empty_summary():
    """先頭に 0 件の test result、続いて対象テストの要約がある出力で通過数を返す（AG-PARSE）。"""
    stub = CARGO_STUB_OK_AFTER_EMPTY_SUMMARY.replace("{passed}", "2")
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        scenario = make_scenario(
            root,
            nodes_yaml=ledger_yaml([case_block(NODE_ID, None, None, None)]),
            cargo_body=stub,
            passed=2,
            original_cases=2,
            with_original=True,
        )
        result = run_verify_red(scenario)
        assert result["passed"] == 2, result
        assert result["classification"] == "already_green", result
        print("15. parse_passed skips leading empty summary:", result["passed"])


def test_parse_passed_sums_multiple_summaries():
    """複数の test result があるとき、最後の1行だけに頼らず合計の通過数を返す（AG-PARSE）。"""
    stub = CARGO_STUB_MULTI_SUMMARY
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        scenario = make_scenario(
            root,
            nodes_yaml=ledger_yaml([case_block(NODE_ID, None, None, None)]),
            cargo_body=stub,
            passed=3,
            original_cases=3,
            with_original=True,
        )
        result = run_verify_red(scenario)
        assert result["passed"] == 3, result
        assert result["classification"] == "already_green", result
        print("16. parse_passed sums summaries:", result["passed"])


def test_parse_passed_fails_when_last_summary_failed():
    """途中の要約が ok でも最後の要約が FAILED なら None で、already_green にしない（AG-PARSE）。"""
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        scenario = make_scenario(
            root,
            nodes_yaml=ledger_yaml([case_block(NODE_ID, None, None, None)]),
            cargo_body=CARGO_STUB_LAST_FAILED,
            passed=0,
            original_cases=1,
            with_original=True,
        )
        result = run_verify_red(scenario)
        assert result["passed"] is None, result
        assert result["classification"] != "already_green", result
        assert node_entry(root)["status"] != "green", node_entry(root)
        print("17. parse_passed returns None when last summary failed:", result["classification"])


def test_rollup_and_check_needs_do_not_break():
    """already_green → record-already-green で書いた台帳で rollup/check_needs が壊れない。"""
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        scenario = make_scenario(
            root,
            nodes_yaml=ledger_yaml([case_block(NODE_ID, None, None, None)]),
            cargo_body=CARGO_STUB_OK,
            passed=1,
            original_cases=1,
            with_original=True,
        )
        result = run_verify_red(scenario)
        assert result["classification"] == "already_green", result
        # verify_red は台帳を書かない。green は equivalence-review 通過後の record-already-green が書く。
        assert node_entry(root)["status"] == "unported"
        recorded = _run_record_already_green(root, prepare=False)
        assert recorded["recorded"] is True, recorded
        assert node_entry(root)["status"] == "green"

        caps = root / "ledger" / "capabilities.yaml"
        write(caps, "capabilities: []\n")

        rollup = subprocess.run(
            [sys.executable, str(ROLLUP), "--ledger", str(root / "ledger" / "nodes.yaml")],
            cwd=str(root),
            capture_output=True,
            text=True,
            check=False,
        )
        assert rollup.returncode == 0, (rollup.returncode, rollup.stdout, rollup.stderr)
        assert "green" in rollup.stdout.lower() or "G0d" in rollup.stdout, rollup.stdout

        needs = subprocess.run(
            [
                sys.executable,
                str(CHECK_NEEDS),
                "--ledger",
                str(root / "ledger" / "nodes.yaml"),
                "--capabilities",
                str(caps),
                "--goal",
                "G0d",
            ],
            cwd=str(root),
            capture_output=True,
            text=True,
            check=False,
        )
        assert needs.returncode == 0, (needs.returncode, needs.stdout, needs.stderr)
        print("11. rollup/check_needs run on already_green ledger (exit 0)")


def test_excluded_cases_count_toward_green():
    """承認済みの除外 1 件 + Rust 1 件成功で、原典 2 件が green になる。

    already_green の条件は passed + len(excluded) == original_cases であり、保存は
    total=原典件数、ported=passing=passed である。
    """
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        scenario = make_scenario(
            root,
            nodes_yaml=ledger_yaml([case_block(NODE_ID, None, None, None, excluded=["excluded case"])]),
            cargo_body=CARGO_STUB_OK,
            passed=1,
            original_cases=2,
            with_original=True,
        )
        before = (root / "ledger" / "nodes.yaml").read_text(encoding="utf-8")
        result = run_verify_red(scenario)
        assert result["classification"] == "already_green", result
        assert result["excluded"] == 1, result
        assert result["original_cases"] == 2, result
        assert result["passed"] == 1, result
        assert result["green_recorded"] is False, result
        after = (root / "ledger" / "nodes.yaml").read_text(encoding="utf-8")
        assert before == after
        node = node_entry(root)
        assert node["status"] == "unported", node
        assert node["cases"]["total"] is None, node["cases"]
        assert node["cases"]["excluded"] == [
            {
                "name": "excluded case",
                "reason": "承認済みの除外",
                "approved_by": APPROVED_BY,
                "approved_at": datetime_date(2026, 11, 20),
            }
        ], node["cases"]
        print(
            "18. excluded counted in result: cases total =", result["original_cases"], "excluded =", result["excluded"]
        )


def test_excluded_without_full_pass_is_not_green():
    """除外 1 件があっても、通過数 + 除外が原典件数に満たなければ already_green にしない。"""
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        scenario = make_scenario(
            root,
            nodes_yaml=ledger_yaml([case_block(NODE_ID, None, None, None, excluded=["excluded case"])]),
            cargo_body=CARGO_STUB_OK,
            passed=1,
            original_cases=3,
            with_original=True,
        )
        result = run_verify_red(scenario)
        assert result["classification"] == "unexpected_pass", result
        assert node_entry(root)["status"] == "unported", node_entry(root)
        print("19. excluded but unaccounted → unexpected_pass:", result["classification"])


def _excluded_node(excluded_yaml: str, node_id: str = NODE_ID) -> str:
    """case_block の除外部分だけを差し替えたノード YAML。

    excluded_yaml は `    excluded:` の値以降（空配列なら " []"、要素があれば先頭改行と
    `- ` 行）。ノードの他の欄は既存 case_block を再利用する。
    """
    node = case_block(node_id, None, None, None).replace("    excluded: []\n", f"    excluded:{excluded_yaml}\n")
    assert f"    excluded:{excluded_yaml}\n" in node, node
    return node


def _count_excluded_for(excluded_yaml: str, node_id: str = NODE_ID) -> int | None:
    """1 ノードの台帳を一時ディレクトリに置き、verify_red.count_excluded を呼ぶ。"""
    return _count_excluded_for_ledger(ledger_yaml([_excluded_node(excluded_yaml, node_id)]), node_id)


def _count_excluded_for_ledger(nodes_yaml: str, node_id: str = NODE_ID) -> int | None:
    """与えた台帳 YAML を一時ディレクトリに置き、verify_red.count_excluded を呼ぶ。"""
    import importlib

    sys.path.insert(0, str(TOOLS))
    try:
        module = importlib.import_module("verify_red")
    finally:
        sys.path.remove(str(TOOLS))
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        write(root / "ledger" / "nodes.yaml", nodes_yaml)
        cwd = os.getcwd()
        try:
            os.chdir(root)
            return module.count_excluded(node_id)
        finally:
            os.chdir(cwd)


def _approved_item(name: str = "a", *, by: str | None = None, at: str | None = None) -> str:
    """承認記録付きの除外要素（合成値）。by/at は YAML の値表記をそのまま渡す。

    引用付きの日付・引用なしの日付・timestamp・ValueError を出す表記を試すときは、
    呼び出し側が at に YAML の表記（引用を含む）をそのまま渡す。
    """
    by = APPROVED_BY if by is None else by
    at = APPROVED_AT if at is None else at
    return (
        f"\n      - name: {name}\n        reason: 承認済みの除外\n        approved_by: {by}\n        approved_at: {at}"
    )


def _unapproved_item(name: str = "excluded case") -> str:
    """承認記録を持たない除外要素（既存の name/reason だけ）。"""
    return f"\n      - name: {name}\n        reason: 承認済みの除外"


# (説明, 除外要素の YAML, 期待する count_excluded, 分類回帰を取るか)
# 分類回帰は passed + excluded == original_cases（原典2・成功1・除外1）で組み立てる。
APPROVAL_CASES = [
    ("name/reason だけ（承認記録なし）", _unapproved_item(), None, True),
    ("approved_at だけ", f"\n      - name: a\n        reason: r\n        approved_at: {APPROVED_AT}", None, True),
    ("approved_by だけ", f"\n      - name: a\n        reason: r\n        approved_by: {APPROVED_BY}", None, True),
    ("approved_by が空文字列", _approved_item(by='""'), None, True),
    ("approved_by が空白のみ", _approved_item(by='"  "'), None, False),
    ("approved_by が null", _approved_item(by="null"), None, False),
    ("approved_at が空文字列", _approved_item(at='""'), None, False),
    ("approved_at が null", _approved_item(at="null"), None, False),
    ("approved_at が不正な月", _approved_item(at='"2026-13-01"'), None, False),
    ("approved_at が不正な日", _approved_item(at='"2026-02-30"'), None, False),
    ("approved_at が日付でない文字列", _approved_item(at="yesterday"), None, False),
    ("approved_at が YYYYMMDD", _approved_item(at='"20261120"'), None, False),
    ("approved_at がゼロ詰めなし", _approved_item(at='"2026-1-05"'), None, False),
    ("approved_at が日時", _approved_item(at='"2026-11-20T00:00:00"'), None, False),
    ("approved_by が数値", _approved_item(by="42"), None, False),
    ("approved_by が bool", _approved_item(by="true"), None, False),
    ("approved_by がリスト", _approved_item(by="[someone]"), None, False),
    ("approved_at が bool", _approved_item(at="true"), None, False),
    ("approved_at が数値", _approved_item(at="42"), None, False),
    ("approved_at がマップ", _approved_item(at="{y: 2026, m: 11, d: 20}"), None, False),
    ("引用付きの承認済み", _approved_item(at='"2026-11-20"'), 1, True),
    ("引用なし（YAML 日付）の承認済み", _approved_item(at=APPROVED_AT), 1, True),
    ("全件承認済み（2 件）", _approved_item("a") + _approved_item("b"), 2, False),
    ("一部だけ未承認（1 件目だけ承認）", _approved_item("a") + _unapproved_item("b"), None, True),
    ("一部だけ未承認（2 件目だけ承認）", _unapproved_item("a") + _approved_item("b"), None, False),
    ("別要素の承認記録を流用しない", _approved_item("other case") + _unapproved_item(), None, False),
]


def test_excluded_approval_table():
    """承認記録の有無・妥当性の表を count_excluded で一括して確かめる（AG-APPROVED）。

    件数式が成り立つ未承認の除外があれば None、全件承認済みなら件数を返す。
    分類回帰が要る行は passed=1・原典2 で unexpected_pass を、承認済み行は already_green を確かめる。
    """
    for label, excluded_yaml, expected, classify in APPROVAL_CASES:
        actual = _count_excluded_for(excluded_yaml)
        assert actual == expected, (label, actual)
        if not classify:
            continue
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            scenario = make_scenario(
                root,
                nodes_yaml=ledger_yaml([_excluded_node(excluded_yaml)]),
                cargo_body=CARGO_STUB_OK,
                passed=1,
                original_cases=2,
                with_original=True,
            )
            result = run_verify_red(scenario)
            want = "already_green" if expected else "unexpected_pass"
            assert result["classification"] == want, (label, result)
            assert result["excluded"] == expected, (label, result)
            assert node_entry(root)["status"] == "unported", node_entry(root)
    print(
        f"27. approval table → {len(APPROVAL_CASES)} cases "
        f"({sum(1 for c in APPROVAL_CASES if c[3])} with classification)"
    )


def test_empty_excluded_is_still_counted_as_zero():
    """除外なし（空配列）は従来どおり 0 件で、承認検査を加えても Green を妨げない（AC2）。"""
    assert _count_excluded_for(" []") == 0
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        scenario = make_scenario(
            root,
            nodes_yaml=ledger_yaml([case_block(NODE_ID, None, None, None)]),
            cargo_body=CARGO_STUB_OK,
            passed=2,
            original_cases=2,
            with_original=True,
        )
        result = run_verify_red(scenario)
        assert result["excluded"] == 0, result
        assert result["classification"] == "already_green", result
        print("34. empty excluded → 0 / already_green:", result["classification"])


def test_count_excluded_rereads_ledger_at_call_time():
    """count_excluded は呼出時点の LEDGER を読む（モジュール読込時のパスを固定しない）。

    承認検査を別モジュールへ移すと、そのモジュールが台帳パスを読込時に取り込む
    実装になりうる。すると 1 回目の呼出しの台帳だけを見続け、cwd で台帳を作り直す
    既存の利用（テスト・隔離 tree）が別の台帳を読む。同じモジュールで cwd を変え、
    2 回目の呼出しが 2 つ目の台帳の承認済み件数を返すことを確かめる。
    """
    import importlib

    sys.path.insert(0, str(TOOLS))
    try:
        module = importlib.import_module("verify_red")
    finally:
        sys.path.remove(str(TOOLS))
    cwd = os.getcwd()
    try:
        with tempfile.TemporaryDirectory() as first, tempfile.TemporaryDirectory() as second:
            write(Path(first) / "ledger" / "nodes.yaml", ledger_yaml([_excluded_node(_approved_item("excluded case"))]))
            write(
                Path(second) / "ledger" / "nodes.yaml",
                ledger_yaml([_excluded_node(_approved_item("a") + _approved_item("b"))]),
            )
            os.chdir(first)
            assert module.count_excluded(NODE_ID) == 1, "first ledger"
            os.chdir(second)
            assert module.count_excluded(NODE_ID) == 2, "second ledger"
    finally:
        os.chdir(cwd)
    print("35b. count_excluded rereads LEDGER at call time")


def test_approval_belongs_only_to_target_node_cases_excluded():
    """承認記録は対象ノードの cases.excluded でのみ有効で、他の場所の記録を流用しない。

    - 別ノードの承認済み除外（対象ノードは先頭と末尾の両方に置く）
    - 同一ノードの cases.excluded の外（トップレベルの excluded と cases の別キー）
    - 除外要素の下位（metadata）に置いた承認欄
    いずれも対象の除外の承認としては流用しない。
    """
    approved = _excluded_node(_approved_item("excluded case"))
    target = _excluded_node(_unapproved_item("excluded case"))
    other = approved.replace(f"- id: {NODE_ID}", f"- id: {OTHER_NODE_ID}")
    assert _count_excluded_for_ledger(ledger_yaml([other, target])) is None
    assert _count_excluded_for_ledger(ledger_yaml([target, other])) is None
    misplaced = target.replace(
        "    excluded:\n",
        "    excluded_allowed:\n"
        f"      - name: excluded case\n        approved_by: {APPROVED_BY}\n"
        f"        approved_at: {APPROVED_AT}\n"
        "    excluded:\n"
        "      - name: excluded case\n"
        "        reason: 承認済みの除外\n",
    )
    assert _count_excluded_for_ledger(ledger_yaml([misplaced])) is None
    # 同一ノードの cases の外（トップレベルの excluded）の承認済み要素は流用しない
    top_level = target.replace(
        f"  cases:\n",
        f"  excluded:\n"
        f"    - name: excluded case\n      approved_by: {APPROVED_BY}\n"
        f"      approved_at: {APPROVED_AT}\n"
        f"  cases:\n",
    )
    assert _count_excluded_for_ledger(ledger_yaml([top_level])) is None
    # 除外要素の下位（metadata）の承認欄は直下の承認として数えない
    nested = _excluded_node(
        "\n      - name: excluded case\n"
        "        reason: 承認済みの除外\n"
        "        metadata:\n"
        f"          approved_by: {APPROVED_BY}\n"
        f"          approved_at: {APPROVED_AT}"
    )
    assert _count_excluded_for_ledger(ledger_yaml([nested])) is None
    print("35. approval scoped to target node cases.excluded")


def test_unquoted_invalid_calendar_date_is_unexpected_pass():
    """引用なしの不正な暦日（YAML が ValueError を出す）でも unexpected_pass に倒す。

    PyYAML は引用なし `2026-02-30` で yaml.YAMLError ではなく ValueError を送出する。
    count_excluded はこれを握って None を返し、分類は unexpected_pass になる。
    """
    excluded_yaml = _approved_item(at="2026-02-30")
    assert _count_excluded_for(excluded_yaml) is None
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        scenario = make_scenario(
            root,
            nodes_yaml=ledger_yaml([_excluded_node(excluded_yaml)]),
            cargo_body=CARGO_STUB_OK,
            passed=1,
            original_cases=2,
            with_original=True,
        )
        result = run_verify_red(scenario)
        assert result["classification"] == "unexpected_pass", result
        assert result["excluded"] is None, result
        assert "\n  status: unported\n" in (root / "ledger" / "nodes.yaml").read_text(encoding="utf-8")
    print("36. unquoted invalid date (ValueError) → unexpected_pass")


def test_excluded_timestamp_is_not_accepted_as_calendar_date():
    """時刻付き timestamp（datetime）は暦日の承認日として受理しない。"""
    excluded_yaml = _approved_item(at="2026-11-20T00:00:00Z")
    assert _count_excluded_for(excluded_yaml) is None
    excluded_yaml2 = _approved_item(at="2026-11-20 00:00:00")
    assert _count_excluded_for(excluded_yaml2) is None
    print("37. timestamp is not accepted as calendar date")


def test_non_target_invalid_date_does_not_affect_target():
    """別ノードの引用なし不正日は対象ノードの承認判定に影響しない。

    台帳全体の `yaml.safe_load` は引用なしの不正暦日（`2026-02-30`）で ValueError を
    送出する。対象ノードの選択前にこれが起きると、対象ノードの承認記録が正しくても
    count_excluded は None を返し、正常な移植が差し戻される。verify_red 専用の
    SafeLoader で timestamp スカラーを文字列として構築し、対象ノードの approved_at
    だけを暦日として検証することで、次の両方を同時に満たす:
      - 対象の不正日は fail closed（None、unexpected_pass）
      - 対象外の不正日は対象判定に影響しない（対象の承認済み件数を返す）
    共有 `yaml.SafeLoader` の状態は変更しない。
    """
    import yaml

    def assert_shared_loader_date_behavior():
        assert yaml.safe_load("approved_at: 2026-11-20")["approved_at"] == datetime_date(2026, 11, 20)
        try:
            yaml.safe_load("approved_at: 2026-02-30")
        except (ValueError, yaml.YAMLError):
            return
        raise AssertionError("shared SafeLoader accepted an invalid calendar date")

    target = _excluded_node(_approved_item("excluded case"))
    other_bad = target.replace(f"- id: {NODE_ID}", f"- id: {OTHER_NODE_ID}").replace(
        f"approved_at: {APPROVED_AT}", "approved_at: 2026-02-30"
    )

    assert_shared_loader_date_behavior()
    # 対象外の不正日があっても、対象の承認済み 1 件を数える（影響しない）
    assert _count_excluded_for_ledger(ledger_yaml([other_bad, target])) == 1, "other-before"
    assert_shared_loader_date_behavior()
    assert _count_excluded_for_ledger(ledger_yaml([target, other_bad])) == 1, "other-after"
    assert_shared_loader_date_behavior()
    # 対象の不正日は fail closed
    target_bad = target.replace(f"approved_at: {APPROVED_AT}", "approved_at: 2026-02-30")
    assert _count_excluded_for_ledger(ledger_yaml([other_bad, target_bad])) is None, "target-bad"
    assert_shared_loader_date_behavior()
    print("37b. non-target invalid date does not affect target; shared loader unchanged")


def test_duplicate_excluded_key_does_not_hide_unapproved_item():
    """重複した `excluded` キーで先の未承認除外を隠して already_green にしない（AC1）。

    YAML のマッピングは後勝ちで重複キーを素通しするため、同じ `cases` に未承認の
    `excluded` を先に、承認済みの `excluded` を後に書くと、先の未承認が隠れて
    passed + excluded == original_cases が成り立ってしまう。専用ローダが重複キーを
    拒否して count_excluded が None を返し、通常の分類経路で unexpected_pass になる。
    """
    unapproved = _unapproved_item("excluded case")
    approved = _approved_item("excluded case", at='"2026-11-20"')
    node = case_block(NODE_ID, None, None, None).replace(
        "    excluded: []\n", f"    excluded:{unapproved}\n    excluded:{approved}\n"
    )
    assert node.count("    excluded:") == 2, node
    assert _count_excluded_for_ledger(ledger_yaml([node])) is None
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        scenario = make_scenario(
            root,
            nodes_yaml=ledger_yaml([node]),
            cargo_body=CARGO_STUB_OK,
            passed=1,
            original_cases=2,
            with_original=True,
        )
        before = (root / "ledger" / "nodes.yaml").read_text(encoding="utf-8")
        result = run_verify_red(scenario)
        assert result["classification"] == "unexpected_pass", result
        assert result["excluded"] is None, result
        after = (root / "ledger" / "nodes.yaml").read_text(encoding="utf-8")
        assert before == after
        assert node_entry(root)["status"] == "unported", node_entry(root)
    print("39. duplicate excluded key → unexpected_pass (unapproved not hidden)")


def test_duplicate_mapping_key_outside_excluded_is_rejected():
    """`excluded` 以外のマッピングでも重複キーを拒否し、正常な台帳は受理する。

    重複拒否は `excluded` だけに限定せず、専用ローダが構築するマッピングに適用する。
    対象ノードの `cases` 内の別キーを重複させても count_excluded は None になり、
    重複のない台帳は承認済み件数を返す（正常系の保存）。
    """
    approved = _excluded_node(_approved_item("excluded case"))
    assert _count_excluded_for_ledger(ledger_yaml([approved])) == 1
    dup_total = approved.replace("    total: null\n", "    total: null\n    total: null\n")
    assert dup_total.count("    total:") == 2, dup_total
    assert _count_excluded_for_ledger(ledger_yaml([dup_total])) is None
    print("40. duplicate mapping key outside excluded → None; unique key → count")


def test_yaml_merge_does_not_import_other_node_approval():
    """YAML merge (`<<`) で他ノードの承認記録を取り込ませない。

    `approval: &approval {approved_by: ..., approved_at: ...}` を他ノードに置き、対象の
    `cases.excluded` 要素へ `<<: *approval` と書くと、共有 SafeLoader の merge 展開では
    他ノードの承認が要素へ流用され、未承認の除外が `already_green` に化ける。専用ローダは
    merge を展開せず読み込みを拒否し、件数は `None`、通常分類は `unexpected_pass` になる。
    この境界は「対象ノード/要素の直下に明示された記録だけを受理する」既存の制約の維持で
    あり、通常の明示承認（merge なし）は従来どおり 1 件として受理する。
    """
    approved = _excluded_node(_approved_item("excluded case"))
    assert _count_excluded_for_ledger(ledger_yaml([approved])) == 1
    anchor = f"  approval: &approval\n    approved_by: {APPROVED_BY}\n    approved_at: {APPROVED_AT}\n"
    merged = approved.replace("    excluded:\n", f"    excluded:\n      - <<: *approval\n").replace(
        f"  status: unported\n", f"  status: unported\n{anchor}", 1
    )
    assert "&approval" in merged and "- <<: *approval" in merged, merged
    assert _count_excluded_for_ledger(ledger_yaml([merged])) is None
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        scenario = make_scenario(
            root,
            nodes_yaml=ledger_yaml([merged]),
            cargo_body=CARGO_STUB_OK,
            passed=1,
            original_cases=2,
            with_original=True,
        )
        result = run_verify_red(scenario)
        assert result["classification"] == "unexpected_pass", result
        assert result["excluded"] is None, result
    print("41. yaml merge key → unexpected_pass (explicit approval still accepted)")


def test_yaml_alias_does_not_import_other_node_approval():
    """YAML alias (`*anchor`) で他ノードの承認記録を対象の除外要素へ流用させない。

    別ノードに `approval: &approved {name/reason/approved_by/approved_at}` の合成マッピングを
    置き、対象の `cases.excluded` 要素から `*approved` を直接参照すると、共有 SafeLoader では
    他ノードの承認記録がそのまま除外要素になり、対象に明示の承認がないのに件数1 /
    already_green に化ける（Codex r4652760105 / CodeRabbit r4652786132 と同原因）。専用ローダは
    alias を構築前に拒否し、件数は `None`、通常分類は `unexpected_pass` になる。この境界は
    「対象ノード/要素の直下に明示された記録だけを受理する」既存の制約の維持であり、通常の
    明示承認（alias なし）は従来どおり 1 件として受理する（正常系の保存）。
    """
    # 明示承認（alias なし）は従来どおり 1 件で受理する（正常系の保存）
    approved = _excluded_node(_approved_item("excluded case"))
    assert _count_excluded_for_ledger(ledger_yaml([approved])) == 1
    # 別ノードに合成の承認マッピングを anchor として置き、対象の除外を *approved だけで構成する
    other = case_block(OTHER_NODE_ID, None, None, None).replace(
        "  status: unported\n",
        f"  status: unported\n"
        f"  approval: &approved\n"
        f"    name: excluded case\n"
        f"    reason: 承認済みの除外\n"
        f"    approved_by: {APPROVED_BY}\n"
        f"    approved_at: {APPROVED_AT}\n",
        1,
    )
    aliased = case_block(NODE_ID, None, None, None).replace("    excluded: []\n", "    excluded:\n      - *approved\n")
    assert "&approved" in other and "- *approved" in aliased, (other, aliased)
    assert _count_excluded_for_ledger(ledger_yaml([other, aliased])) is None
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        scenario = make_scenario(
            root,
            nodes_yaml=ledger_yaml([other, aliased]),
            cargo_body=CARGO_STUB_OK,
            passed=1,
            original_cases=2,
            with_original=True,
        )
        result = run_verify_red(scenario)
        assert result["classification"] == "unexpected_pass", result
        assert result["excluded"] is None, result
    print("42. yaml alias → unexpected_pass (explicit approval still accepted)")


def test_verify_red_imports_without_pyyaml():
    """PyYAML 非依存で verify_red を import して mark_green できる。

    HEAD のワークフローは `uv run python3 ledger/tools/record_already_green.py`
    （--with pyyaml なし）で起動し、そのスクリプトが verify_red を import する。
    count_excluded が呼ばれない限り PyYAML を要求しない（遅延 import）ことを確かめる。
    """
    code = (
        "import sys; sys.path.insert(0, %r);\n"
        "import verify_red;\n"
        "assert 'yaml' not in sys.modules, 'yaml imported eagerly';\n"
        "print('ok')\n" % str(TOOLS)
    )
    proc = subprocess.run([sys.executable, "-S", "-c", code], capture_output=True, text=True, check=False)
    # -S で site-packages を外すと PyYAML は解決できない。それでも import が成功する。
    assert proc.returncode == 0, (proc.returncode, proc.stdout, proc.stderr)
    assert "ok" in proc.stdout, proc.stdout
    print("38. verify_red imports without PyYAML (lazy import)")


def test_tagged_scala_cases_are_counted():
    """taggedAs つきの Scala ケースも数え、Rust が全件通れば already_green になる。"""
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        scenario = make_scenario(
            root,
            nodes_yaml=ledger_yaml([case_block(SCALA_NODE_ID, None, None, None)]),
            cargo_body=CARGO_STUB_OK,
            passed=3,
            original_cases=None,
            with_original=True,
            original_text=scala_original(in_cases=1, tagged_cases=2),
            node_id=SCALA_NODE_ID,
        )
        result = run_verify_red(scenario)
        assert result["original_cases"] == 3, result
        assert result["classification"] == "already_green", result
        assert node_entry(root, SCALA_NODE_ID)["status"] == "unported"
        print("20. taggedAs cases counted:", result["original_cases"])


def test_partially_countable_scala_original_is_not_green():
    """既知の書式で全件を説明できない Scala 原典（`"name" must {`）は None で、green にしない。"""
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        scenario = make_scenario(
            root,
            nodes_yaml=ledger_yaml([case_block(SCALA_NODE_ID, None, None, None)]),
            cargo_body=CARGO_STUB_OK,
            passed=1,
            original_cases=None,
            with_original=True,
            original_text=scala_original(in_cases=1, must_case=True),
            node_id=SCALA_NODE_ID,
        )
        result = run_verify_red(scenario)
        assert result["original_cases"] is None, result
        assert result["classification"] == "unexpected_pass", result
        assert node_entry(root, SCALA_NODE_ID)["status"] == "unported", node_entry(root, SCALA_NODE_ID)
        print("21. unaccountable Scala original → unexpected_pass:", result["classification"])


def test_mixed_supported_and_unsupported_scala_cases_not_partial():
    """対応書式と未対応書式が混在する原典で、対応書式だけの部分件数を総数にしない。

    `"ported" in {` だけを移植して Rust が 1 件通っても、未対応の `"A suite" must {`
    の下に隠れたケースを見落とさないよう total は None になり、green にしない。
    """
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        text = (
            "package org.apache.pekko.actor\n\n"
            "class AddressSpec extends PekkoSpec {\n"
            '  "ported" in {\n  }\n'
            '  "A suite" must {\n    "hidden" in {\n    }\n  }\n'
            "}\n"
        )
        scenario = make_scenario(
            root,
            nodes_yaml=ledger_yaml([case_block(SCALA_NODE_ID, None, None, None)]),
            cargo_body=CARGO_STUB_OK,
            passed=1,
            original_cases=None,
            with_original=True,
            original_text=text,
            node_id=SCALA_NODE_ID,
        )
        result = run_verify_red(scenario)
        assert result["original_cases"] is None, result
        assert result["classification"] == "unexpected_pass", result
        assert node_entry(root, SCALA_NODE_ID)["status"] == "unported"
        print("22. mixed formats not partially counted:", result["classification"])


def test_it_should_in_cases_are_counted():
    """`it should "..." in {` 形式の原典も、名前付きブロックとして数え already_green にできる。

    SCALA_CASE は 1 件と数えるが SCALA_NAMED_PREFIX が 0 件と数えると件数不一致になり、
    この形式だけの原典は常に None になる（Green にできない）。両側で同じ行を数える。
    """
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        text = (
            "package org.apache.pekko.actor\n\n"
            "class AddressSpec extends PekkoSpec {\n"
            '  it should "returns host" in {\n  }\n'
            '  it should "returns port" in {\n  }\n'
            "}\n"
        )
        scenario = make_scenario(
            root,
            nodes_yaml=ledger_yaml([case_block(SCALA_NODE_ID, None, None, None)]),
            cargo_body=CARGO_STUB_OK,
            passed=2,
            original_cases=None,
            with_original=True,
            original_text=text,
            node_id=SCALA_NODE_ID,
        )
        result = run_verify_red(scenario)
        assert result["original_cases"] == 2, result
        assert result["classification"] == "already_green", result
        print("23. it should in { cases counted:", result["original_cases"])


def test_unknown_named_block_alongside_it_should_is_not_green():
    """`it should` 形式と未知の名前付きブロックが混在する原典は、件数不一致で None にする。"""
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        text = (
            "package org.apache.pekko.actor\n\n"
            "class AddressSpec extends PekkoSpec {\n"
            '  it should "returns host" in {\n  }\n'
            '  "A suite" must {\n    "hidden" in {\n    }\n  }\n'
            "}\n"
        )
        scenario = make_scenario(
            root,
            nodes_yaml=ledger_yaml([case_block(SCALA_NODE_ID, None, None, None)]),
            cargo_body=CARGO_STUB_OK,
            passed=1,
            original_cases=None,
            with_original=True,
            original_text=text,
            node_id=SCALA_NODE_ID,
        )
        result = run_verify_red(scenario)
        assert result["original_cases"] is None, result
        assert result["classification"] == "unexpected_pass", result
        print("24. it should + unknown named block → unexpected_pass:", result["classification"])


def test_stale_result_is_removed_when_write_fails():
    """判定結果を書けないとき、前回の already_green 結果を残さず OSError を伝える。

    古い結果が残ると record-already-green がそれを読み、等価性レビューを受けていない
    green を台帳に書いてしまう。書込み失敗時は結果ファイルを削除して失敗させる。
    """
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        scenario = make_scenario(
            root,
            nodes_yaml=ledger_yaml([case_block(NODE_ID, None, None, None)]),
            cargo_body=CARGO_STUB_FAILED,
            passed=0,
            original_cases=1,
            with_original=True,
        )
        result_path = root / ".takt" / "already-green-result.json"
        write(
            result_path,
            json.dumps(
                {
                    "classification": "already_green",
                    "node": NODE_ID,
                    "original_cases": 1,
                    "passed": 1,
                    "excluded": 0,
                    "reason": "already_green: 前回の結果",
                },
                ensure_ascii=False,
            ),
        )
        # 結果の書込みだけを失敗させる（write_result の open("w") で OSError を送出する）。
        # .takt を書込み不可にしても一部のファイルシステムでは通ってしまうため、
        # open を差し替えて書込み失敗を確実に再現する。
        import builtins
        import importlib

        sys.path.insert(0, str(TOOLS))
        try:
            verify_red_module = importlib.import_module("verify_red")
        finally:
            sys.path.remove(str(TOOLS))

        def fail_open(*args, **kwargs):
            raise OSError(28, "No space left on device (simulated)")

        real_open = builtins.open
        builtins.open = fail_open
        cwd = os.getcwd()
        try:
            os.chdir(root)
            verify_red_module.write_result({"classification": "expected_assertion"})
        except OSError as error:
            assert "simulated" in str(error), error
        else:
            raise AssertionError("write_result must propagate OSError")
        finally:
            os.chdir(cwd)
            builtins.open = real_open
        assert not result_path.exists(), result_path.read_text(encoding="utf-8")
        # 以降の実行では書込みを戻し、record-already-green が古い結果ファイルを読まずに
        # no-op（台帳を緑にしない）になることを確かめる
        record = _run_record_already_green(root)
        assert record["already_green"] is False and record["recorded"] is False, record
        assert node_entry(root)["status"] == "unported", node_entry(root)
        print("25. write failure removes stale result and record is a no-op")


def test_main_exits_nonzero_when_result_cannot_be_written():
    """判定結果を書けないとき、main の分類 JSON を返さず終了コード 1 で失敗する。

    workflow の verify_red は分類 JSON が無いと when(true) で ABORT する。0 を返して
    分類を出してしまうと、古い結果に頼った遷移が起きるため、失敗を明示する。
    """
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        scenario = make_scenario(
            root,
            nodes_yaml=ledger_yaml([case_block(NODE_ID, None, None, None)]),
            cargo_body=CARGO_STUB_FAILED,
            passed=0,
            original_cases=1,
            with_original=True,
        )
        # .takt の代わりに同名の通常ファイルを置き、makedirs/open を確実に失敗させる
        (root / ".takt").write_text("not a directory", encoding="utf-8")
        proc = subprocess.run(
            [sys.executable, str(VERIFY_RED)],
            cwd=str(root),
            env=scenario["env"],
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == 1, (proc.returncode, proc.stdout, proc.stderr)
        payload = json.loads(proc.stdout)
        assert "result_write_failed" in payload, payload
        print("26. write failure exits 1 without classification file")


def test_recorder_rechecks_outside_cases():
    from outside_cases_test_fixture import OUTSIDE, workspace

    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        env = workspace(root, "omitted")
        assert run_verify_red({"root": root, "env": env})["classification"] == "already_green"
        ledger = root / "ledger/nodes.yaml"
        before = ledger.read_text().replace("    crate: c", f"    {OUTSIDE}: 2\n    crate: c")
        write(ledger, before)
        result = _run_record_already_green(root, prepare=False, original_root=root / "pekko")
        assert result.get("ledger_rejected") is True and result["recorded"] is False, result
        assert ledger.read_text() == before


def _plain_workspace(root):
    from outside_cases_test_fixture import workspace

    env = workspace(root, "omitted")
    data = ledger_doc(root)
    node = data["nodes"][0]
    node.update(status="unported", verified_against=None)
    node["cases"].update(ported=None, passing=None)
    _save_nodes(root, data)
    return {"root": root, "env": env}


def _save_nodes(root, data):
    import yaml

    write(root / "ledger/nodes.yaml", yaml.safe_dump(data, sort_keys=False))


def _verify_already_green(scenario):
    result = run_verify_red(scenario)
    assert result["classification"] == "already_green", result


def _assert_record_rejected(root):
    ledger = root / "ledger/nodes.yaml"
    before = ledger.read_bytes()
    result = _run_record_already_green(root, prepare=False, original_root=root / "pekko")
    assert result["recorded"] is False and result.get("ledger_rejected") is True, result
    assert ledger.read_bytes() == before


def test_recorder_without_yaml_ignores_other_rows_exceptions():
    from outside_cases_test_fixture import configure_auxiliary, rust_test

    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        scenario = _plain_workspace(root)
        data = ledger_doc(root)
        other_file = "crates/c/tests/other.rs"
        write(root / other_file, rust_test("// Supplementary check", "auxiliary"))
        rust = dict(crate="c", test_file=other_file)
        configure_auxiliary(rust, "auxiliary")
        data["nodes"].append(
            dict(id="Other.scala", status="unported", rust=rust, cases=dict(total=1, ported=0, passing=0))
        )
        _save_nodes(root, data)
        _verify_already_green(scenario)
        proc = subprocess.run(
            ["uv", "run", "python3", "-c", NO_YAML_LAUNCH, str(RECORD_ALREADY_GREEN)],
            cwd=root,
            env=scenario["env"],
            text=True,
            capture_output=True,
            check=True,
        )
        result = json.loads(proc.stdout)
        assert result["recorded"] is True, result
        assert node_entry(root, "S.scala")["status"] == "green"


def test_workflow_installs_pyyaml_for_recorder():
    import yaml

    steps = {step["name"]: step for step in yaml.safe_load(WORKFLOW.read_text())["steps"]}
    (command,) = (
        item["command"] for item in steps["record-already-green"]["system_inputs"] if item.get("as") == "result"
    )
    assert command.split() == ["uv", "run", "--with", "pyyaml", "python3", "ledger/tools/record_already_green.py"], (
        command
    )


def _assert_valid_ledger(scenario):
    proc = subprocess.run(
        [sys.executable, str(TOOLS / "pekko_baseline.py"), "check-ledger"],
        cwd=scenario["root"],
        env=scenario["env"],
        text=True,
        capture_output=True,
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr


def test_recorder_rejects_added_tests_not_counted():
    from outside_cases_test_fixture import MAIN, configure_auxiliary, rust_test

    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        scenario = _plain_workspace(root)
        _verify_already_green(scenario)
        main = root / MAIN
        write(main, main.read_text() + rust_test("// Supplementary check", "auxiliary"))
        data = ledger_doc(root)
        configure_auxiliary(data["nodes"][0]["rust"], "auxiliary")
        _save_nodes(root, data)
        _assert_valid_ledger(scenario)
        _assert_record_rejected(root)


def test_recorder_rejects_added_cases_outside_test_file():
    from outside_cases_test_fixture import MAIN, OUTSIDE, rust_test

    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        scenario = _plain_workspace(root)
        # A6c: an original with cases outside a heading cannot support an
        # outside entry, so this valid-ledger fixture needs headings.
        write(
            root / "pekko" / "S.scala",
            (
                'class S extends PekkoSpec {\n  "A" must {\n'
                + "".join(f'    "{name}" in {{ }}\n' for name in ("one", "two", "three", "four"))
                + "  }\n}\n"
            ),
        )
        prepare_baseline_source(root)
        write(
            root / ".takt" / "already-green-result.json",
            json.dumps(
                {
                    "classification": "already_green",
                    "node": "S.scala",
                    "original_cases": 4,
                    "passed": 4,
                    "excluded": 0,
                    "reason": "already_green: fixture",
                },
                ensure_ascii=False,
            ),
        )
        _stamp_provenance(root, root / "baseline.env")
        moved = rust_test('// "four"', "four")
        main = root / MAIN
        assert moved in main.read_text()
        write(main, main.read_text().replace(moved, ""))
        outside_file = "crates/c/src/four_test.rs"
        write(root / outside_file, moved)
        write(root / "crates/c/src/lib.rs", "#[cfg(test)]\nmod four_test;\n")
        data = ledger_doc(root)
        data["nodes"][0]["rust"][OUTSIDE] = [dict(case="four", file=outside_file, test="four")]
        _save_nodes(root, data)
        _assert_valid_ledger(scenario)
        _assert_record_rejected(root)


def _check_recorder_row_count(count):
    from copy import deepcopy

    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        scenario = _plain_workspace(root)
        _verify_already_green(scenario)
        data = ledger_doc(root)
        (node,) = data["nodes"]
        data["nodes"] = [dict(node, id="Other.scala")] + [deepcopy(node) for _ in range(count)]
        _save_nodes(root, data)
        _assert_record_rejected(root)


def test_recorder_rejects_missing_target():
    _check_recorder_row_count(0)


def test_recorder_rejects_duplicate_target():
    _check_recorder_row_count(2)


def _break_ledger(root):
    ledger = root / "ledger/nodes.yaml"
    write(ledger, ledger.read_text() + "broken: [\n")


def _add_invalid_date(root, fields):
    ledger = root / "ledger/nodes.yaml"
    text = ledger.read_text()
    target = "- id: S.scala\n"
    assert text.count(target) == 1
    write(ledger, text.replace(target, target + fields))


_DUPLICATE_DATE = "  audit_date: 2026-13-45\n  audit_date: null\n"
_ALIASED_DATE = "  audit_date: &date 2026-13-45\n  copied_date: *date\n"


def _check_verify_red_invalid_date(fields):
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        scenario = _plain_workspace(root)
        _add_invalid_date(root, fields)
        result = run_verify_red(scenario)
        assert result["classification"] == "ledger_rejected", result


def test_verify_red_rejects_duplicate_key_with_invalid_date():
    _check_verify_red_invalid_date(_DUPLICATE_DATE)


def test_verify_red_rejects_alias_with_invalid_date():
    _check_verify_red_invalid_date(_ALIASED_DATE)


def test_recorder_rejects_invalid_date_with_duplicate_key_or_alias():
    for fields in (_DUPLICATE_DATE, _ALIASED_DATE):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            scenario = _plain_workspace(root)
            _verify_already_green(scenario)
            _add_invalid_date(root, fields)
            _assert_record_rejected(root)


def test_verify_red_rejects_unreadable_ledger():
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        scenario = _plain_workspace(root)
        _break_ledger(root)
        result = run_verify_red(scenario)
        assert result["classification"] == "ledger_rejected", result["classification"]
        assert not (root / "cargo.log").exists()


def test_recorder_rejects_unreadable_ledger():
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        scenario = _plain_workspace(root)
        _verify_already_green(scenario)
        _break_ledger(root)
        _assert_record_rejected(root)


def test_verify_red_accepts_node_with_unregistered_main_file():
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        scenario = _plain_workspace(root)
        data = ledger_doc(root)
        data["nodes"][0]["rust"]["test_file"] = None
        _save_nodes(root, data)
        _verify_already_green(scenario)


def test_workflow_aborts_on_ledger_rejection():
    import yaml

    steps = {step["name"]: step for step in yaml.safe_load(WORKFLOW.read_text())["steps"]}
    failures = []
    for name in ("verify_green", "record-already-green"):
        first = steps[name]["rules"][0]
        if first != {"condition": f"when(context.{name}.result.json.ledger_rejected == true)", "next": "ABORT"}:
            failures.append((name, first))
    assert not failures, failures


def test_recorder_without_yaml_rejects_column0_alias_and_broken_ledger():
    """#463 B1: PyYAML 無し起動の record_already_green は 0 桁目継続値・alias・壊れた台帳を拒否する。"""
    mutations = {
        "column0_continuation": lambda text: text.replace(
            "  rust:\n",
            '  note: "line1\ncolumn0_continuation"\n  rust:\n'
            "    tests_not_counted:\n      - test: one\n        kind: auxiliary\n        reason: '#225'\n",
            1,
        ),
        "yaml_alias": lambda text: text.replace("- id: S.scala\n", "- id: S.scala\n  anchor: &a []\n  alias: *a\n", 1),
        "broken_yaml": lambda text: text + "broken: [\n",
    }
    for label, mutate in mutations.items():
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            scenario = _plain_workspace(root)
            _verify_already_green(scenario)
            ledger = root / "ledger/nodes.yaml"
            mutated = mutate(ledger.read_text(encoding="utf-8"))
            write(ledger, mutated)
            before = ledger.read_bytes()
            proc = subprocess.run(
                [sys.executable, "-c", NO_YAML_LAUNCH, str(RECORD_ALREADY_GREEN)],
                cwd=root,
                env=scenario["env"],
                text=True,
                capture_output=True,
                check=True,
            )
            result = json.loads(proc.stdout)
            assert result["recorded"] is False and result.get("ledger_rejected") is True, (label, result)
            assert ledger.read_bytes() == before, label


def test_verify_red_without_yaml_rejects_broken_ledger_and_alias():
    """#463 B1/M4c: PyYAML 無し起動の verify_red も壊れた台帳・alias を ledger_rejected にする。"""
    mutations = {
        "broken_yaml": lambda text: text + "broken: [\n",
        "yaml_alias": lambda text: text.replace("- id: S.scala\n", "- id: S.scala\n  anchor: &a []\n  alias: *a\n", 1),
    }
    for label, mutate in mutations.items():
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            scenario = _plain_workspace(root)
            ledger = root / "ledger/nodes.yaml"
            write(ledger, mutate(ledger.read_text(encoding="utf-8")))
            env = dict(scenario["env"], PYTHONPATH=str(TOOLS))
            proc = subprocess.run(
                [sys.executable, "-c", NO_YAML_LAUNCH, str(VERIFY_RED)],
                cwd=root,
                env=env,
                text=True,
                capture_output=True,
                check=False,
            )
            assert proc.returncode == 0, (label, proc.returncode, proc.stdout, proc.stderr)
            result = json.loads(proc.stdout)
            assert result["classification"] == "ledger_rejected", (label, result)


def test_verify_red_and_recorder_reject_target_lineage_violation():
    """#463 A7: 対象ノードの lineage 違反を verify_red と record_already_green の入口で拒否する。"""
    from outside_cases_test_fixture import MAIN

    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        scenario = _plain_workspace(root)
        _verify_already_green(scenario)
        data = ledger_doc(root)
        data["nodes"][0]["cases"]["carried"] = [
            {
                "name": "one",
                "from": "Old.scala",
                "source": "S.scala L1",
                "rust_test": MAIN,
                "verified_against": BASELINE_TAG,
                "evidence": "1 passed",
            }
        ]
        # retired.successor points to Other.scala instead of S.scala -> lineage violation
        data["retired"] = [
            {
                "id": "Old.scala",
                "cases": {"ported": 1},
                "retired": {"at": "2026-11-20", "reason": "moved", "successor": "Other.scala"},
            }
        ]
        _save_nodes(root, data)
        _assert_record_rejected(root)
        result = run_verify_red(scenario)
        assert result["classification"] == "ledger_rejected", result


def test_verify_red_ignores_unrelated_retired_lineage_problem():
    """#463 M1 guard: 無関係な retired の不完全行があっても、対象ノードに違反が無ければ通過する。"""
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        scenario = _plain_workspace(root)
        data = ledger_doc(root)
        data["retired"] = [
            {
                "id": "old/Unrelated.scala",
                "cases": {"ported": 1},
                "retired": {"at": "2026-11-20", "reason": "moved", "successor": "missing.scala"},
            }
        ]
        _save_nodes(root, data)
        _verify_already_green(scenario)


def test_outside_cases():
    from outside_cases_test_fixture import check_outside_cases

    check_outside_cases("verify_red")


def main() -> int:
    tests = [
        test_outside_cases,
        test_recorder_without_yaml_ignores_other_rows_exceptions,
        test_recorder_without_yaml_rejects_column0_alias_and_broken_ledger,
        test_verify_red_without_yaml_rejects_broken_ledger_and_alias,
        test_verify_red_and_recorder_reject_target_lineage_violation,
        test_verify_red_ignores_unrelated_retired_lineage_problem,
        test_workflow_installs_pyyaml_for_recorder,
        test_recorder_rejects_added_tests_not_counted,
        test_recorder_rejects_added_cases_outside_test_file,
        test_recorder_rejects_missing_target,
        test_recorder_rejects_duplicate_target,
        test_verify_red_rejects_duplicate_key_with_invalid_date,
        test_verify_red_rejects_alias_with_invalid_date,
        test_recorder_rejects_invalid_date_with_duplicate_key_or_alias,
        test_verify_red_rejects_unreadable_ledger,
        test_recorder_rejects_unreadable_ledger,
        test_verify_red_accepts_node_with_unregistered_main_file,
        test_recorder_rechecks_outside_cases,
        test_workflow_aborts_on_ledger_rejection,
        test_already_green_when_ported_and_satisfied,
        test_already_green_with_approved_not_built,
        test_unapproved_not_built_is_not_already_green,
        test_duplicate_not_built_names_are_not_already_green,
        test_same_name_in_excluded_and_not_built_is_not_already_green,
        test_already_green_writes_result_file,
        test_non_already_green_result_file_has_no_reason,
        test_unexpected_pass_when_original_missing,
        test_unexpected_pass_when_case_count_mismatch,
        test_unexpected_pass_when_zero_cases_pass,
        test_expected_compile_error_marks_red,
        test_rust_build_pause_stops_before_cargo,
        test_workflow_aborts_when_rust_build_is_paused,
        test_expected_assertion_marks_red,
        test_mark_red_only_touches_status_line,
        test_already_green_leaves_ledger_untouched,
        test_workflow_has_already_green_branch_to_verify_green,
        test_verify_red_loop_monitor_matches_send_back_paths,
        test_already_green_reason_returned_in_output,
        test_existing_non_null_reason_is_preserved,
        test_mark_green_persists_green_and_reason,
        test_mark_green_stops_at_the_retired_section,
        test_mark_green_preserves_human_reason,
        test_record_already_green_writes_green_and_reason,
        test_record_already_green_keeps_a_column_zero_comment_inside_the_node,
        test_record_already_green_reaches_the_node_when_retired_comes_first_in_both_launches,
        test_record_already_green_refuses_a_node_missing_a_count_line_in_both_launches,
        test_record_already_green_refuses_a_source_that_is_not_the_current_baseline,
        test_modified_tracked_original_is_rejected_by_verify_red,
        test_untracked_file_in_original_is_rejected_by_verify_red,
        test_recorder_rejects_a_source_modified_after_verify_red,
        test_recorder_rejects_a_different_source_root_than_verify_red,
        test_recorder_rejects_an_old_result_without_provenance,
        test_workflow_stops_before_ledger_update_when_the_source_is_rejected,
        test_record_already_green_preserves_human_reason,
        test_record_already_green_skips_when_not_already_green,
        test_record_already_green_without_result_file,
        test_null_reason_stays_null_when_already_green,
        test_empty_reason_stays_empty_when_already_green,
        test_already_green_does_not_add_reason_key,
        test_parse_passed_skips_leading_empty_summary,
        test_parse_passed_sums_multiple_summaries,
        test_parse_passed_fails_when_last_summary_failed,
        test_rollup_and_check_needs_do_not_break,
        test_excluded_cases_count_toward_green,
        test_excluded_without_full_pass_is_not_green,
        test_excluded_approval_table,
        test_empty_excluded_is_still_counted_as_zero,
        test_count_excluded_rereads_ledger_at_call_time,
        test_approval_belongs_only_to_target_node_cases_excluded,
        test_unquoted_invalid_calendar_date_is_unexpected_pass,
        test_excluded_timestamp_is_not_accepted_as_calendar_date,
        test_non_target_invalid_date_does_not_affect_target,
        test_duplicate_excluded_key_does_not_hide_unapproved_item,
        test_duplicate_mapping_key_outside_excluded_is_rejected,
        test_yaml_merge_does_not_import_other_node_approval,
        test_yaml_alias_does_not_import_other_node_approval,
        test_verify_red_imports_without_pyyaml,
        test_tagged_scala_cases_are_counted,
        test_partially_countable_scala_original_is_not_green,
        test_mixed_supported_and_unsupported_scala_cases_not_partial,
        test_it_should_in_cases_are_counted,
        test_unknown_named_block_alongside_it_should_is_not_green,
        test_stale_result_is_removed_when_write_fails,
        test_main_exits_nonzero_when_result_cannot_be_written,
    ]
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
            import traceback

            traceback.print_exc()
        else:
            print(f"ok   {test.__name__}")
    print(f"{len(tests) - failures} passed, {failures} failed")
    return 0 if failures == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
