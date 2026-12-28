#!/usr/bin/env python3
"""verify_green.py の aislop ゲートを、スタブのワークスペースで確かめる。

使い方:
    python3 ledger/tools/verify_green_test_aislop.py

aislop の結果は `node scripts/aislop-check-bootstrap.mjs check` が決める。このテストでは
`node` と、`scripts/aislop-check-bootstrap.mjs` が実行する「偽の aislop 実行物」を
一時ワークスペースに置き、確かめられる範囲を固定する:
  1. 検査が成功するツリー      aislop が pass
  2. 検査が失敗するツリー      aislop が fail
  3. aislop-check-bootstrap.mjs が無いツリー      aislop は not_installed ではなく fail
                                        （組み込み未完の状態を合格にしない）
  4. node が無い環境                    aislop は not_installed ではなく fail
                                        （実行物が無い状態を合格にしない）
  5. ローカルの Rust ビルドの停止中      cargo も bootstrap も起動せず、all_pass=false、
                                        rust_build_paused=true、gates 無し（issue #817）
1〜4 では、停止の状態を動いていない側に固定する。
cargo を使わないよう、対象クレートは決め打ちせず、`test`/`clippy`/`fmt` を
走らせない配置（`cargo` を PATH から外す）で aislop ゲートだけを観測する。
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

# 偽の bootstrap: 本物の bootstrap は正本の check-aislop.mjs を取り寄せて起動する。
# ここでは bootstrap 自体も検証しない（正本の契約は、正本の check-aislop.test.mjs が確かめる）。
# verify_green が見るのは、bootstrap の終了コードだけである。
FAKE_CHECK_AISLOP = """#!/usr/bin/env node
process.exit(Number(process.env.FAKE_CHECK_AISLOP_EXIT || "0"));
"""


def write(path: Path, text: str, mode: int | None = None) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    if mode is not None:
        path.chmod(mode)


def make_workspace(root: Path, with_script: bool) -> None:
    """verify_green.py を repo 直下の ledger/tools/ に置いた最小ツリー。

    with_script=False は、node_modules の準備が済んでいない作業ツリー
    （scripts/aislop-check-bootstrap.mjs が無い）を模す。この状態でも aislop は
    not_installed に落とさず fail として報告する。
    """
    write(root / "Cargo.toml", '[workspace]\nmembers = []\nresolver = "3"\n')
    (root / "ledger" / "tools").mkdir(parents=True, exist_ok=True)
    shutil.copy(VERIFY_GREEN, root / "ledger" / "tools" / "verify_green.py")
    for module in ("verify_green_gates.py", "ledger_test_runs.py"):
        shutil.copy(VERIFY_GREEN.with_name(module), root / "ledger" / "tools")
    (root / "scripts").mkdir(exist_ok=True)
    shutil.copy(GUARD, root / "scripts" / GUARD.name)
    if with_script:
        write(root / "scripts" / "aislop-check-bootstrap.mjs", FAKE_CHECK_AISLOP, 0o755)


def run_verify(root: Path, crate: str, check_exit: int, hide: tuple[str, ...] = ("cargo",)) -> dict:
    response = root / "previous-response.txt"
    response.write_text(f"crate: {crate}\n", encoding="utf-8")
    not_paused = root / "rust-build-pause.json"
    write(not_paused, '{"active": false}')
    env = fixture_env(
        TAKT_PREVIOUS_RESPONSE_FILE=str(response),
        FAKE_CHECK_AISLOP_EXIT=str(check_exit),
        FRAKTOR_LOCAL_RUST_PAUSE_FILE=str(not_paused),
    )
    # 隠す実行物だけを外した PATH を作る。実行物のあるディレクトリごと外すと、
    # 同じディレクトリにある別の実行物（例えば /usr/bin の cargo と node）まで
    # 消えてしまうため、残す実行物へのシンボリックリンクだけを置いた専用の
    # ディレクトリを PATH にする。
    bindir = root / "test-bin"
    bindir.mkdir(parents=True, exist_ok=True)
    for name in ("cargo", "node"):
        if name in hide:
            continue
        target = shutil.which(name)
        if target:
            (bindir / name).symlink_to(target)
    env["PATH"] = str(bindir)
    proc = subprocess.run(
        [sys.executable, str(root / "ledger" / "tools" / "verify_green.py")],
        cwd=root,
        env=env,
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 0, proc.stderr
    return json.loads(proc.stdout)


def run_paused(root: Path) -> tuple[dict, Path, Path]:
    """停止中に verify_green.py を走らせる。cargo と bootstrap は、起動されたら記録するスタブにする。"""
    make_workspace(root, with_script=False)
    started = root / "started.log"
    write(
        root / "scripts" / "aislop-check-bootstrap.mjs",
        f'import {{ appendFileSync }} from "node:fs";\nappendFileSync({json.dumps(str(started))}, "bootstrap\\n");\n',
    )
    bindir = root / "test-bin"
    write(bindir / "cargo", f'#!/bin/sh\necho "cargo $*" >> "{started}"\n', 0o755)
    node = shutil.which("node")
    if node:
        (bindir / "node").symlink_to(node)
    pause = root / "rust-build-pause.json"
    write(pause, '{"active": true}')
    response = root / "previous-response.txt"
    write(response, "crate: stub-clean\n")
    env = dict(
        os.environ,
        TAKT_PREVIOUS_RESPONSE_FILE=str(response),
        PATH=str(bindir),
        FRAKTOR_LOCAL_RUST_PAUSE_FILE=str(pause),
    )
    proc = subprocess.run(
        [sys.executable, str(root / "ledger" / "tools" / "verify_green.py")],
        cwd=root,
        env=env,
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 0, proc.stderr
    return json.loads(proc.stdout), pause, started


def gate_results(result: dict) -> dict:
    return {name: gate["result"] for name, gate in result["gates"].items()}


def main() -> int:
    with tempfile.TemporaryDirectory() as temporary:
        temporary = Path(temporary)

        passing = temporary / "passing"
        make_workspace(passing, with_script=True)
        ok = run_verify(passing, "stub-clean", check_exit=0)
        results = gate_results(ok)
        assert results["aislop"] == "pass", ok
        # workflow の when() は無い鍵を読むと失敗するので、ゲートまで進んだ出力も鍵を持つ。
        assert ok["rust_build_paused"] is False, ok
        print("1. check-aislop passes:", results)

        failing = temporary / "failing"
        make_workspace(failing, with_script=True)
        bad = run_verify(failing, "stub-clean", check_exit=1)
        results = gate_results(bad)
        assert results["aislop"] == "fail", bad
        print("2. check-aislop fails:", results)

        missing = temporary / "missing"
        make_workspace(missing, with_script=False)
        absent = run_verify(missing, "stub-clean", check_exit=0)
        results = gate_results(absent)
        assert results["aislop"] != "not_installed", absent
        assert results["aislop"] == "fail", absent
        print("3. unprepared tree (no scripts/aislop-check-bootstrap.mjs):", results)

        # node が無い環境: aislop-check-bootstrap.mjs を実行できないので fail。
        # not_installed で合格にしない。cargo と node の両方を PATH から外す。
        no_node = temporary / "no-node"
        make_workspace(no_node, with_script=True)
        without_node = run_verify(no_node, "stub-clean", check_exit=0, hide=("cargo", "node"))
        results = gate_results(without_node)
        assert results["aislop"] == "fail", without_node
        assert results["aislop"] != "not_installed", without_node
        assert "node" in without_node["gates"]["aislop"]["detail"], without_node["gates"]["aislop"]
        print("4. no node:", results)

        paused, pause, started = run_paused(temporary / "paused")
        assert paused["all_pass"] is False, paused
        assert paused["rust_build_paused"] is True, paused
        assert "gates" not in paused, paused
        assert str(pause) in paused["detail"], paused
        assert not started.exists(), started.read_text(encoding="utf-8")
        print("5. paused:", paused["detail"])
    print("ok")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
