#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""ローカルの Rust ビルドの停止中に、cargo を起動しうる入口を起動の前に止める（issue #817）。

次の2つの入口は、最初にこのスクリプトを呼ぶ。
  - scripts/check_fast_gates.sh（--skip-aislop の有無によらない。Python の試験の
    一部と aislop が cargo を起動するため。scripts/check_pr.sh もここで止まる）
  - npm run check:aislop（package.json。aislop は中で cargo clippy を走らせる）
同じ判定 pause_reason を、ledger/tools/verify_red.py と verify_green.py は、
最初の cargo の前で使う。

Usage:
    python3 scripts/local_rust_pause_guard.py

終了値が 0 なら進めてよい。停止中のとき、または停止の状態を確かめられない
ときは、理由と代わりのコマンドを標準エラーへ出し、1 で終える。

停止の状態のファイルは JSON で、最上位の active が true なら停止中である。
  - 環境変数 FRAKTOR_LOCAL_RUST_PAUSE_FILE が空でなければ、そのファイルだけを
    読む。ファイルが無い、読めない、中身が不正（JSON のオブジェクトでない、
    真偽値の active が無い）のときは、停止の状態を確かめられないとして止める。
  - 設定されていなければ、$HOME/.orca/bots/*/state/rust-build-pause.json を
    すべて読み、どれか1つでも active が true なら止める。読めないファイルは
    飛ばす。1つも無ければ進める（CI はこの場合にあたる）。
CI や GITHUB_ACTIONS が設定されていても、判定は変えない。
"""

from __future__ import annotations

import json
import os
import sys
from collections.abc import Mapping
from pathlib import Path

PAUSE_FILE_ENV = "FRAKTOR_LOCAL_RUST_PAUSE_FILE"
DEFAULT_PATTERN = ".orca/bots/*/state/rust-build-pause.json"
ALTERNATIVE = """\
代わりに、cargo を呼ばない個別の検査を流せます。
  uv run python3 tools/license-headers/license_headers.py --check --manifest docs/design/issue-206-file-origin.tsv
  uv run python3 scripts/check_src_hygiene.py
  uv run --with pyyaml python3 scripts/check_pekko_differences.py
  uv run --with pyyaml python3 ledger/tools/pekko_baseline.py check-ledger --ledger ledger/nodes.yaml
  uv run python3 ledger/tools/pekko_baseline.py check-refs
  uv run --with pyyaml python3 ledger/tools/relocate_nodes.py check
  uv run --with pyyaml python3 ledger/tools/report_ledger_1to1.py check
  rustfmt --check <変えた .rs ファイル>
fast gates の全体と aislop の結果は、PR の CI で確かめてください。"""


class PauseStateError(Exception):
    """停止の状態のファイルが無い、読めない、または中身が不正。"""


def read_active(path: Path) -> bool:
    """停止の状態のファイルの active を返す。"""
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as error:
        raise PauseStateError(f"{path} を読めません（{error}）") from error
    if not isinstance(data, dict) or not isinstance(data.get("active"), bool):
        raise PauseStateError(f"{path} に真偽値の active がありません")
    return data["active"]


def find_active_pause_file(env: Mapping[str, str]) -> Path | None:
    """停止中を示すファイルを返す。停止中でなければ None。"""
    explicit = env.get(PAUSE_FILE_ENV)
    if explicit:
        path = Path(explicit)
        return path if read_active(path) else None
    home = env.get("HOME")
    if not home:
        return None
    for path in sorted(Path(home).glob(DEFAULT_PATTERN)):
        try:
            if read_active(path):
                return path
        except PauseStateError:
            continue
    return None


def pause_reason(env: Mapping[str, str]) -> str | None:
    """止める理由を返す。進めてよいなら None。"""
    try:
        pause_file = find_active_pause_file(env)
    except PauseStateError as error:
        return f"停止の状態を確かめられません。{PAUSE_FILE_ENV} の指す {error}。"
    if pause_file is None:
        return None
    return f"ローカルの Rust ビルドは停止中です（停止の状態のファイル: {pause_file}、active: true）。"


def main(env: Mapping[str, str]) -> int:
    reason = pause_reason(env)
    if reason is None:
        return 0
    print(
        f"error: {reason}\nfast gates と check:aislop は cargo を起動しうるため、起動の前に止めました。\n{ALTERNATIVE}",
        file=sys.stderr,
    )
    return 1


if __name__ == "__main__":
    sys.exit(main(os.environ))
