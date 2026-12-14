#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""要求のトレーサビリティの毎日の定時の検査（#1826）。.github/workflows/requirements-trace-daily.yml が呼ぶ。

PR ごとの検査が見ない全体を見る：
- すべての領域の切れ目（requirements_trace.py check --all と同じ）
- 領域のスナップショットが原典の実物と同じか（verify-snapshot）
- 一度きりの除外（trace-exclusions.yaml）の PR がもう閉じていないか（消し忘れ）
- GAP の issue が閉じていないか（閉じたら結びを直す）

何か見つかれば、題が ISSUE_TITLE の open の issue を1件だけ起こすか本文を更新する。見つからなければ、
その issue を閉じる。issue の操作は gh で行い、試験では偽の gh に差し替える。

    python3 tools/requirements-trace/trace_daily.py --pekko pekko [--dry-run]
"""

from __future__ import annotations

import argparse
import io
import json
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import requirements_trace as rt  # noqa: E402
import trace_snapshot  # noqa: E402
from trace_model import Tree, load_exclusions  # noqa: E402

ISSUE_TITLE = "要求のトレーサビリティの定時検査に切れ目がある（#1826）"
ISSUE_LABELS = ("bug", "severity:minor", "ci")


class Gh:
    """gh の呼び出し。JSON を返すものだけを使う。"""

    def __call__(self, *args: str) -> str:
        return subprocess.run(["gh", *args], check=True, capture_output=True, text=True).stdout


GH_NOT_FOUND = ("GraphQL: Could not resolve to an issue", "GraphQL: Could not resolve to a PullRequest")


def view_state(gh, kind: str, number: str) -> str | None:
    """issue か PR の状態。リポジトリに無い番号なら None。gh のそれ以外の失敗は検査を止める。"""
    try:
        return json.loads(gh(kind, "view", number, "--json", "state"))["state"]
    except subprocess.CalledProcessError as error:
        if any(marker in (error.stderr or "") for marker in GH_NOT_FOUND):
            return None
        raise


def closed_references(repo: Path, gh) -> list[str]:
    """閉じた PR を名指しする除外と、閉じた issue を指す GAP。どちらも番号がリポジトリに無ければ報告する。"""
    problems = []
    for exclusion in load_exclusions(Tree(repo)):
        number = str(exclusion.get("pr"))
        state = view_state(gh, "pr", number)
        if state is None:
            problems.append(f"trace-exclusions.yaml の PR #{number} はリポジトリに存在しない。除外を直す")
        elif state != "OPEN":
            problems.append(f"trace-exclusions.yaml の PR #{number} は {state}。除外を消す")
    for ctx in rt.contexts(Tree(repo)):
        for gap_id, gap in ctx.gaps.items():
            number = str(gap.get("issue") or "").lstrip("#")
            if not number.isdigit():
                continue
            state = view_state(gh, "issue", number)
            if state is None:
                problems.append(
                    f"{ctx.domain.name} の {gap_id} の issue #{number} はリポジトリに存在しない。今の issue に結び直す"
                )
            elif state != "OPEN":
                problems.append(f"{ctx.domain.name} の {gap_id} の issue #{number} は {state}。結びを直して GAP を外す")
    return problems


def collect(repo: Path, pekko: Path, gh) -> list[str]:
    report = io.StringIO()
    problems = [f.render() for f in rt.findings(Tree(repo))]
    if trace_snapshot.verify(repo, rt.contexts(Tree(repo)), pekko, report):
        problems += report.getvalue().splitlines()
    return problems + closed_references(repo, gh)


def issue_body(problems: list[str], run_url: str) -> str:
    listed = "\n".join(f"- {p}" for p in problems)
    return f"""# 起票のきっかけ
毎日の定時の検査（.github/workflows/requirements-trace-daily.yml、{run_url}）が、要求のトレーサビリティの切れ目を見つけた。この issue は検査が起こし、検査が本文を更新し、切れ目が無くなれば閉じる。

# 再現手順
1. `uv run --with pyyaml --with gherkin-official==43.1.0 python3 tools/requirements-trace/requirements_trace.py check --all`
2. `bash tools/pekko-source/prepare_pekko_source.sh` の後に `... requirements_trace.py verify-snapshot --pekko pekko`

# 期待される動作
切れ目が 0 件。

# 実際の動作
{listed}

# 影響範囲
specs/requirements/ の結びと、それを読む検証機だけ。製品のコードには触れない。

# 受け入れ条件
- [ ] 上の切れ目を、結びを直すか、GAP（issue つき）か、理由つきの対象外にして 0 件にする

# やらないこと
- PR ごとの検査を必須にすること（オーナー判断）

# 検証方法・完了の証拠
- コマンド: 再現手順の 1 と 2 が 0 件

# 制約
- 設計は docs/design/srs-ears-gherkin-pilot.md
"""


def find_issue(gh) -> int | None:
    listed = json.loads(
        gh(
            "issue",
            "list",
            "--state",
            "open",
            "--label",
            "ci",
            "--search",
            f"in:title {ISSUE_TITLE}",
            "--json",
            "number,title",
            "--limit",
            "20",
        )
    )
    matching = sorted(i["number"] for i in listed if i["title"] == ISSUE_TITLE)
    return matching[0] if matching else None


def publish(problems: list[str], gh, run_url: str) -> str:
    number = find_issue(gh)
    if problems:
        body = issue_body(problems, run_url)
        if number is None:
            label_args = [arg for label in ISSUE_LABELS for arg in ("--label", label)]
            return gh("issue", "create", "--title", ISSUE_TITLE, "--body", body, *label_args).strip()
        gh("issue", "edit", str(number), "--body", body)
        return f"#{number} を更新した"
    if number is not None:
        gh("issue", "close", str(number), "--comment", f"切れ目が 0 件になった（{run_url}）。")
        return f"#{number} を閉じた"
    return "切れ目は 0 件"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--pekko", type=Path, required=True)
    parser.add_argument("--run-url", default="手元の実行")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)
    gh = Gh()
    problems = collect(rt.REPO, args.pekko, gh)
    for problem in problems:
        print(f"- {problem}")
    print(f"切れ目 {len(problems)} 件")
    if not args.dry_run:
        print(publish(problems, gh, args.run_url))
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
