#!/usr/bin/env python3
"""verify_green が走らせる機械ゲート。合否の判定と出力は verify_green.py が持つ。

ゲート:
  test     cargo test -p <crate>（クレート全体。既存テストの退行検出を含む）。lib の試験を
           自分のパッケージで走らせないクレート（ledger_test_runs.TEST_RUNS の行）は、
           その行の実行も続けて走らせ、どちらかが失敗すれば fail
  clippy   cargo clippy -p <crate> --all-targets -- -D warnings
  fmt      cargo fmt --check
  syn_checker  tools/syn-check を対象クレートのディレクトリに対して実行する。
               違反かパース不能のファイルがあれば fail。チェッカーが無い環境
               （tools/syn-check が無い、cargo が無い）では "not_installed" として
               報告し、合否には含めない。
  aislop  node scripts/aislop-check-bootstrap.mjs check をリポジトリルートで実行し、
          その終了コードをそのまま pass/fail に反映する。node や node_modules が無く検査を
          実行できない場合も fail として報告する（not_installed で合格にはしない）。
"""

import json
import os
import shutil
import subprocess
from pathlib import Path

import ledger_test_runs

SYN_CHECK_MANIFEST = Path(__file__).resolve().parents[2] / "tools" / "syn-check" / "Cargo.toml"


def run_gates(crate: str) -> dict:
    """クレートのゲートをすべて走らせ、ゲート名ごとの結果を返す。"""
    return {
        "test": run_tests(crate),
        "clippy": run(["cargo", "clippy", "-p", crate, "--all-targets", "--", "-D", "warnings"]),
        "fmt": run(["cargo", "fmt", "--check"]),
        "syn_checker": run_syn_checker(crate),
        "aislop": run_aislop(),
    }


def run(cmd: list[str], timeout: int = 840) -> dict:
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
        return {"result": "pass" if proc.returncode == 0 else "fail", "detail": (proc.stdout + proc.stderr)[-800:]}
    except Exception as e:  # 起動できない・タイムアウト等は fail として報告する
        return {"result": "fail", "detail": f"{type(e).__name__}: {e}"}


def run_tests(crate: str) -> dict:
    """クレートの試験をすべて走らせる。最初に失敗した実行の結果を返す。"""
    result = {"result": "fail", "detail": "no test command"}
    for command in ledger_test_runs.crate_test_commands(crate, crate_dir(crate)):
        result = run(command)
        if result["result"] != "pass":
            break
    return result


def crate_dir(crate: str) -> str | None:
    """cargo metadata から、パッケージ名に対応するディレクトリを引く。"""
    try:
        proc = subprocess.run(
            ["cargo", "metadata", "--no-deps", "--format-version", "1"], capture_output=True, text=True, timeout=120
        )
        for package in json.loads(proc.stdout).get("packages", []):
            if package.get("name") == crate:
                # チェッカーのパス述語は相対パスで評価する。親ディレクトリの名前に左右されないようにする。
                return os.path.relpath(os.path.dirname(package["manifest_path"]))
    except Exception:
        return None
    return None


def run_syn_checker(crate: str) -> dict:
    if not SYN_CHECK_MANIFEST.exists() or shutil.which("cargo") is None:
        return {"result": "not_installed", "detail": ""}
    target = crate_dir(crate)
    if target is None:
        return {"result": "fail", "detail": f"cannot find the directory of crate {crate}"}
    cmd = [
        "cargo",
        "run",
        "--quiet",
        "--release",
        "--locked",
        "--manifest-path",
        str(SYN_CHECK_MANIFEST),
        "--",
        "--format",
        "json",
        target,
    ]
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=840)
    except Exception as e:
        return {"result": "fail", "detail": f"{type(e).__name__}: {e}"}
    if proc.returncode == 0:
        return {"result": "pass", "detail": ""}
    try:
        report = json.loads(proc.stdout)
    except ValueError:  # チェッカー自体のビルド失敗や使い方の誤り。JSON は出ない
        return {"result": "fail", "detail": (proc.stdout + proc.stderr)[-800:]}
    lines = [
        f"{v['path']}:{v['line']}:{v['column']}: {v['rule']}: {v['message']}" for v in report.get("violations", [])
    ]
    lines += [f"{f['path']}: parse failure: {f['message']}" for f in report.get("parse_failures", [])]
    return {"result": "fail", "detail": "\n".join(lines)[:800]}


def run_aislop() -> dict:
    """aislop-check-bootstrap.mjs check を実行し、終了コードを pass/fail に反映する。

    スクリプトはカレントディレクトリ（呼び出し側のリポジトリルート）から解決する。
    他のゲート（cargo の実行と台帳の読み取り）もカレントディレクトリをリポジトリ
    ルートとして動く前提であり、テストは一時ワークスペースをカレントにして
    スタブの aislop-check-bootstrap.mjs を置ける。
    """
    if shutil.which("node") is None:
        return {"result": "fail", "detail": "node is not installed; cannot run scripts/aislop-check-bootstrap.mjs"}
    root = Path.cwd()
    script = root / "scripts" / "aislop-check-bootstrap.mjs"
    try:
        # 検査の内側の制限時間は、正本（aislop-check-v2）の scan が 600 秒、
        # bootstrap 全体が 660 秒である。外側が先に切れると内側の終了処理
        # （プロセスグループの終了を含む）が終わらないため、外側の 690 秒には
        # 内側の処理が終わるまでの余裕を持たせている。
        proc = subprocess.run(
            ["node", str(script), "check"], capture_output=True, text=True, cwd=str(root), timeout=690
        )
    except Exception as e:
        return {"result": "fail", "detail": f"{type(e).__name__}: {e}"}
    return {"result": "pass" if proc.returncode == 0 else "fail", "detail": (proc.stdout + proc.stderr)[-800:]}
