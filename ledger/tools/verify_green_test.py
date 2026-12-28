#!/usr/bin/env python3
"""verify_green.py の syn_checker ゲートを、スタブのワークスペースで確かめる。

使い方:
    python3 ledger/tools/verify_green_test.py

一時ディレクトリに 4 クレートのワークスペースを作り、verify_green.py を 5 通りに走らせる。
  1. 違反の無いクレート        syn_checker が pass で、all_pass が true
  2. 違反のあるクレート        syn_checker だけが fail で、all_pass が false
  3. チェッカーが無い配置      syn_checker が not_installed で、all_pass が true
  4. tests/ に関数内の use     syn_checker が pass（use-placement はテストファイルを見ない）
  5. src/ に関数内の use       syn_checker だけが fail で、use-placement が報告される
cargo と、tools/syn-check のビルドに要る依存の取得ができる環境で走らせること。
"""

import json
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

from verify_red_test import fixture_env

VERIFY_GREEN = Path(__file__).resolve().parent / "verify_green.py"
GUARD = Path(__file__).resolve().parents[2] / "scripts" / "local_rust_pause_guard.py"

# aislop ゲートは `node scripts/aislop-check-bootstrap.mjs check` の終了コードで合否を決める。
# このテストは syn_checker の挙動を見るものなので、aislop は常に通す偽の
# aislop-check-bootstrap.mjs を各ワークスペースに置く（aislop 自体は
# verify_green_test_aislop.py が確かめる）。
PASSING_CHECK_AISLOP = "process.exit(0);\n"

CLEAN_LIB = "pub struct Clean;\n"
# 公開型が 2 つあるので type-per-file に違反する。cargo test、clippy、fmt は通る。
DIRTY_LIB = "pub struct First;\n\npub struct Second;\n"
# 関数の中に use がある。同じ書き方を、テストファイルと lib 側のファイルに置く。
LOCAL_USE_TEST = (
    "#[test]\n"
    "fn ported_case() {\n"
    "    use std::collections::HashMap;\n"
    "\n"
    "    let map: HashMap<u8, u8> = HashMap::new();\n"
    "    assert!(map.is_empty());\n"
    "}\n"
)
LOCAL_USE_LIB = (
    "pub fn count() -> usize {\n"
    "    use std::collections::HashMap;\n"
    "\n"
    "    let map: HashMap<u8, u8> = HashMap::new();\n"
    "    map.len()\n"
    "}\n"
)


def write(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


def make_workspace(root: Path) -> None:
    crates = (
        ("stub-clean", CLEAN_LIB),
        ("stub-dirty", DIRTY_LIB),
        ("stub-test-use", CLEAN_LIB),
        ("stub-lib-use", LOCAL_USE_LIB),
    )
    members = ", ".join(f'"crates/{name}"' for name, _ in crates)
    write(root / "Cargo.toml", f'[workspace]\nmembers = [{members}]\nresolver = "3"\n')
    for name, lib in crates:
        write(
            root / "crates" / name / "Cargo.toml",
            f'[package]\nname = "{name}"\nversion = "0.0.0"\nedition = "2024"\npublish = false\n',
        )
        write(root / "crates" / name / "src" / "lib.rs", lib)
    write(root / "crates" / "stub-test-use" / "tests" / "port.rs", LOCAL_USE_TEST)
    write(root / "scripts" / "aislop-check-bootstrap.mjs", PASSING_CHECK_AISLOP)


def run_verify(script: Path, workspace: Path, crate: str) -> dict:
    response = workspace / "previous-response.txt"
    response.write_text(f"crate: {crate}\n", encoding="utf-8")
    env = fixture_env(TAKT_PREVIOUS_RESPONSE_FILE=str(response))
    proc = subprocess.run(
        [sys.executable, str(script)], cwd=workspace, env=env, capture_output=True, text=True, check=True
    )
    return json.loads(proc.stdout)


def gate_results(result: dict) -> dict:
    return {name: gate["result"] for name, gate in result["gates"].items()}


def test_outside_cases():
    from outside_cases_test_fixture import check_outside_cases

    check_outside_cases("verify_green")


def test_mixed_completion():
    from mixed_completion_test_fixture import check_mixed_completion

    check_mixed_completion()


def test_verify_green_lineage_entry_guard():
    """#463 A7/M1: verify_green の入口で対象ノードの lineage 違反を拒否し、無関係な retired は無視する。"""
    import yaml
    from outside_cases_test_fixture import workspace

    # M1 guard: unrelated broken retired entry does not reject a clean target node
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        env = workspace(root, "omitted")
        ledger = root / "ledger/nodes.yaml"
        data = yaml.safe_load(ledger.read_text(encoding="utf-8"))
        data["retired"] = [
            {
                "id": "old/Unrelated.scala",
                "cases": {"ported": 1},
                "retired": {"at": "2026-11-20", "reason": "moved", "successor": "missing.scala"},
            }
        ]
        write(ledger, yaml.safe_dump(data, sort_keys=False))
        proc = subprocess.run(
            [sys.executable, str(VERIFY_GREEN), "--response", "response"],
            cwd=root,
            env=env,
            capture_output=True,
            text=True,
            check=True,
        )
        result = json.loads(proc.stdout)
        assert result["all_pass"] is True and result.get("ledger_rejected") is False, result

    # A7 RED: target node carrying a case whose retired origin points to another successor must be rejected
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        env = workspace(root, "carried_main")
        ledger = root / "ledger/nodes.yaml"
        data = yaml.safe_load(ledger.read_text(encoding="utf-8"))
        data["retired"][0]["retired"]["successor"] = "Other.scala"
        write(ledger, yaml.safe_dump(data, sort_keys=False))
        proc = subprocess.run(
            [sys.executable, str(VERIFY_GREEN), "--response", "response"],
            cwd=root,
            env=env,
            capture_output=True,
            text=True,
            check=True,
        )
        result = json.loads(proc.stdout)
        assert result["all_pass"] is False and result.get("ledger_rejected") is True, result


KERNEL_RUN = (
    "test --manifest-path tools/kernel-source-tests/Cargo.toml --lib "
    "--no-default-features --features test-support,blocking-api"
)


def _move_first_outside_case(root: Path, file: str) -> None:
    """Move the fixture's first outside case (a_test.rs) to file, in the ledger too."""
    import yaml

    write(root / file, (root / "crates/c/src/a_test.rs").read_text(encoding="utf-8"))
    (root / "crates/c/src/a_test.rs").unlink()
    write(root / "crates/c/src/lib.rs", "#[cfg(test)]\nmod b_test;\n")
    ledger = root / "ledger/nodes.yaml"
    data = yaml.safe_load(ledger.read_text(encoding="utf-8"))
    data["nodes"][0]["rust"]["cases_outside_test_file"][0]["file"] = file
    write(ledger, yaml.safe_dump(data, sort_keys=False))


def _kernel_crate(root: Path) -> None:
    """The kernel crate's shape: lib tests off, run through tools/kernel-source-tests."""
    write(
        root / "crates/actor/kernel/Cargo.toml",
        '[package]\nname = "fraktor-actor-kernel"\nversion = "0.1.0"\nedition = "2021"\n\n[lib]\ntest = false\n',
    )
    write(root / "crates/actor/kernel/src/lib.rs", "pub mod kernel;\n")
    write(root / "crates/actor/kernel/src/kernel.rs", "#[cfg(test)]\nmod a_test;\n")
    _move_first_outside_case(root, "crates/actor/kernel/src/kernel/a_test.rs")
    runner = root / "tools/kernel-source-tests"
    write(
        runner / "Cargo.toml",
        '[package]\nname = "kernel-source-tests"\nversion = "0.0.0"\nedition = "2021"\n\n'
        "[features]\ndefault = []\nblocking-api = []\ntest-support = []\n\n[workspace]\n",
    )
    write(runner / "src/lib.rs", '#[path = "kernel_src"]\nmod kernel_crate {\n  pub mod kernel;\n}\n')
    (runner / "src/kernel_src").symlink_to("../../../crates/actor/kernel/src")


def _crate_without_run(root: Path) -> None:
    """A crate that turns its lib tests off and has no row in the run table."""
    write(
        root / "crates/k/Cargo.toml",
        '[package]\nname = "k"\nversion = "0.1.0"\nedition = "2021"\n\n[lib]\ntest = false\n',
    )
    write(root / "crates/k/src/lib.rs", "#[cfg(test)]\nmod a_test;\n")
    _move_first_outside_case(root, "crates/k/src/a_test.rs")


def test_outside_cases_run_where_their_crate_runs():
    """#950: each outside case runs in the test run of the crate that holds its file.

    (a) a case in the kernel crate runs through tools/kernel-source-tests under
    `kernel_crate::`; (b) a case in a crate no run reaches is rejected; (c) a
    case in the crate under check runs under its own package, as before.
    """
    controls = (
        (
            "kernel_crate",
            _kernel_crate,
            True,
            [
                f"{KERNEL_RUN} -- --list",
                f"{KERNEL_RUN} kernel_crate::kernel::a_test::a_overflow -- --exact",
                "test -p c --lib b_test::b_overflow -- --exact",
            ],
        ),
        ("crate_without_run", _crate_without_run, False, "no test run reaches crates/k/src/a_test.rs"),
        (
            "same_crate",
            lambda root: None,
            True,
            [
                "test -p c --lib -- --list",
                "test -p c --lib a_test::a_overflow -- --exact",
                "test -p c --lib b_test::b_overflow -- --exact",
            ],
        ),
    )
    from outside_cases_test_fixture import workspace

    failed = []
    for name, layout, passes, expected in controls:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            env = workspace(root, "outside")
            layout(root)
            proc = subprocess.run(
                [sys.executable, str(VERIFY_GREEN), "--response", "response"],
                cwd=root,
                env=env,
                capture_output=True,
                text=True,
                check=True,
            )
            result = json.loads(proc.stdout)
            log = root / "cargo.log"
            calls = log.read_text(encoding="utf-8").splitlines() if log.exists() else []
            if passes:
                ok = result["all_pass"] is True and all(calls.count(c) == 1 for c in expected)
            else:
                ok = (
                    result["all_pass"] is False
                    and result.get("ledger_rejected") is True
                    and expected in result.get("detail", "")
                )
            if not ok:
                failed.append((name, result, calls))
    assert not failed, failed


def _interleaved_all_pass(outer: str | None, leak: bool) -> list[bool]:
    """2 つの作業場を先に作り、順に verify_green を走らせて、それぞれの all_pass を返す。

    outer は呼び出し元の CARGO_TARGET_DIR（None なら無し）。leak は子の環境へ outer を
    そのまま渡す、直す前の振る舞い。
    """
    from outside_cases_test_fixture import workspace

    saved = os.environ.pop("CARGO_TARGET_DIR", None)
    if outer is not None:
        os.environ["CARGO_TARGET_DIR"] = outer
    try:
        with tempfile.TemporaryDirectory() as first, tempfile.TemporaryDirectory() as second:
            runs = [
                (Path(first), workspace(Path(first), "all_in_main")),
                (Path(second), workspace(Path(second), "carried_main")),
            ]
            results = []
            for root, env in runs:
                if leak:
                    env["CARGO_TARGET_DIR"] = outer
                proc = subprocess.run(
                    [sys.executable, str(VERIFY_GREEN)], cwd=root, env=env, capture_output=True, text=True, check=True
                )
                results.append(json.loads(proc.stdout)["all_pass"])
            return results
    finally:
        os.environ.pop("CARGO_TARGET_DIR", None)
        if saved is not None:
            os.environ["CARGO_TARGET_DIR"] = saved


def test_fixture_ignores_outer_cargo_target_dir():
    """#1246: 呼び出し元の CARGO_TARGET_DIR の有無に関わらず、一時の crate は自分の試験を走らせる。"""
    with tempfile.TemporaryDirectory() as outer:
        assert _interleaved_all_pass(outer, leak=False) == [True, True]
        assert not any(Path(outer).iterdir()), sorted(Path(outer).iterdir())
    assert _interleaved_all_pass(None, leak=False) == [True, True]
    # 負の対照：外の出力先を子に渡すと、後の作業場のビルドが先の作業場の試験バイナリになる。
    with tempfile.TemporaryDirectory() as outer:
        assert _interleaved_all_pass(outer, leak=True) == [True, False]


def main() -> int:
    with tempfile.TemporaryDirectory() as temporary:
        workspace = Path(temporary) / "workspace"
        make_workspace(workspace)

        clean = run_verify(VERIFY_GREEN, workspace, "stub-clean")
        assert clean["all_pass"] is True, clean
        assert gate_results(clean)["syn_checker"] == "pass", clean
        print("1. clean crate:", gate_results(clean), "all_pass =", clean["all_pass"])

        dirty = run_verify(VERIFY_GREEN, workspace, "stub-dirty")
        results = gate_results(dirty)
        assert dirty["all_pass"] is False, dirty
        assert results["syn_checker"] == "fail", dirty
        assert all(results[gate] == "pass" for gate in ("test", "clippy", "fmt")), dirty
        detail = dirty["gates"]["syn_checker"]["detail"]
        assert "type-per-file" in detail and "crates/stub-dirty/src/lib.rs:3:1" in detail, detail
        print("2. dirty crate:", results, "all_pass =", dirty["all_pass"])
        print("   detail:", detail.splitlines()[0][:110])

        # チェッカーの無い配置：スクリプトだけを別の場所に置くと、tools/syn-check が見つからない。
        lonely = Path(temporary) / "elsewhere" / "ledger" / "tools" / "verify_green.py"
        lonely.parent.mkdir(parents=True)
        shutil.copy(VERIFY_GREEN, lonely)
        for module in ("verify_green_gates.py", "ledger_test_runs.py"):
            shutil.copy(VERIFY_GREEN.with_name(module), lonely.parent)
        write(lonely.parents[2] / "scripts" / "aislop-check-bootstrap.mjs", PASSING_CHECK_AISLOP)
        shutil.copy(GUARD, lonely.parents[2] / "scripts" / GUARD.name)
        absent = run_verify(lonely, workspace, "stub-dirty")
        assert gate_results(absent)["syn_checker"] == "not_installed", absent
        assert absent["all_pass"] is True, absent
        print("3. no checker:", gate_results(absent), "all_pass =", absent["all_pass"])

        test_use = run_verify(VERIFY_GREEN, workspace, "stub-test-use")
        assert test_use["all_pass"] is True, test_use
        assert gate_results(test_use)["syn_checker"] == "pass", test_use
        print("4. use inside a test fn:", gate_results(test_use), "all_pass =", test_use["all_pass"])

        lib_use = run_verify(VERIFY_GREEN, workspace, "stub-lib-use")
        results = gate_results(lib_use)
        assert lib_use["all_pass"] is False, lib_use
        assert results["syn_checker"] == "fail", lib_use
        assert all(results[gate] == "pass" for gate in ("test", "clippy", "fmt")), lib_use
        detail = lib_use["gates"]["syn_checker"]["detail"]
        assert "use-placement" in detail and "crates/stub-lib-use/src/lib.rs:2:5" in detail, detail
        print("5. use inside a lib fn:", results, "all_pass =", lib_use["all_pass"])
        print("   detail:", detail.splitlines()[0][:110])
    test_outside_cases()
    test_mixed_completion()
    test_verify_green_lineage_entry_guard()
    test_outside_cases_run_where_their_crate_runs()
    test_fixture_ignores_outer_cargo_target_dir()
    print("ok")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
