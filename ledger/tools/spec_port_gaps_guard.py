#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""原典の Spec の移植の不足の一覧（docs/baseline/v2.0.0-spec-port-gaps.md）を、作り直しの PR だけが変える（#1416）。

一覧は台帳と原典から生成する。ノードを動かす PR がそれぞれ作り直すと、並行の PR が同じ集計の表を書き換えて
毎回競合する。そこで作り直しは定時の workflow（.github/workflows/spec-port-gaps.yml）だけが行い、run ごとに
新しいブランチ（名前は REFRESH_BRANCH_PREFIX で始まる）に push して、その PR（題は REFRESH_TITLE で始める）が
入れる。ほかの PR が一覧を変えたら落とす。

- pull_request の CI：一覧が base から変わっていれば、PR の head がこのリポジトリのブランチで、名前が
  REFRESH_BRANCH_PREFIX で始まること（CI の checkout は浅く、PR のコミットを読めないため、ブランチで見分ける。
  公開のリポジトリなので、fork の同じ名前のブランチは通さない）
- merge group の CI と手元：base から HEAD までに一覧を変えたコミットの題が、どれも REFRESH_TITLE で
  始まること（merge group では PR ごとに squash したコミットの題が PR の題になる）。手元のまだコミット
  していない変更も落とす

使い方（リポジトリのルートで）:
    python3 ledger/tools/spec_port_gaps_guard.py [--base <commit>]

base は、--base、pull_request の CI ではテストのマージコミット（HEAD）の第1親、環境変数 MBT_BASE_SHA（merge
group の base）、origin/main との merge-base の順で決める。pull_request の event の base.sha は第1親より古いことが
あり、その間に main へ入った作り直しを、この PR の変更と取り違えるため。
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
from pathlib import Path

GAPS = "docs/baseline/v2.0.0-spec-port-gaps.md"
REFRESH_BRANCH_PREFIX = "chore/spec-port-gaps-refresh-"
REFRESH_TITLE = "chore(ledger): 原典の Spec の移植の不足の一覧を作り直す"
ZERO_SHA = "0" * 40
REPO = Path(__file__).resolve().parents[2]


def git(repo: Path, *args: str, check: bool = True) -> subprocess.CompletedProcess:
    return subprocess.run(["git", "-C", str(repo), *args], check=check, capture_output=True, text=True)


def first_parent(repo: Path) -> str | None:
    """HEAD のコミットの第1親。浅い checkout でもコミットの見出しから読める。"""
    header = git(repo, "cat-file", "commit", "HEAD", check=False).stdout
    parents = [line.split()[1] for line in header.split("\n\n", 1)[0].splitlines() if line.startswith("parent ")]
    return parents[0] if parents else None


def resolve_base(repo: Path, explicit: str | None, event: str | None) -> str:
    candidates = [explicit, first_parent(repo) if event == "pull_request" else None, os.environ.get("MBT_BASE_SHA")]
    for sha in candidates:
        if sha and sha != ZERO_SHA:
            return ensure_commit(repo, sha)
    for ref in ("refs/remotes/origin/main", "refs/heads/main"):
        found = git(repo, "merge-base", "HEAD", ref, check=False)
        if found.returncode == 0:
            return found.stdout.strip()
    raise SystemExit("base を決められない（--base を渡す）")


def differs(repo: Path, against: str) -> bool:
    """作業ツリーか index の一覧が `against` と違うか。比べられないときは止まる（変更ありと取り違えない）。"""
    found = False
    for cached in ((), ("--cached",)):
        result = git(repo, "diff", "--quiet", *cached, against, "--", GAPS, check=False)
        if result.returncode not in (0, 1):
            raise SystemExit(f"{against[:12]} と比べられない: {result.stderr.strip()}")
        found = found or result.returncode == 1
    return found


def ensure_commit(repo: Path, sha: str) -> str:
    """浅い checkout に base のコミットが無ければ取ってくる。"""
    if git(repo, "cat-file", "-e", f"{sha}^{{commit}}", check=False).returncode != 0:
        git(repo, "fetch", "--no-tags", "--depth=1", "origin", sha, check=False)
    return sha


def pull_request_head(event_path: str | None) -> tuple[str | None, bool]:
    """pull_request の event から、head のブランチ名と、head がこのリポジトリのブランチかを読む。"""
    if not event_path or not Path(event_path).is_file():
        return None, False
    pull = json.loads(Path(event_path).read_text(encoding="utf-8")).get("pull_request") or {}
    head, base = pull.get("head") or {}, pull.get("base") or {}
    head_repo = (head.get("repo") or {}).get("full_name")
    return head.get("ref"), head_repo is not None and head_repo == (base.get("repo") or {}).get("full_name")


def errors(repo: Path, base: str, event: str | None, head_ref: str | None, same_repo: bool) -> list[str]:
    if not differs(repo, base):
        return []
    fix = f"一覧は定時の作り直しの PR だけが変える。{GAPS} を base の版に戻す（git checkout {base[:12]} -- {GAPS}）"
    if event == "pull_request":
        if same_repo and head_ref is not None and head_ref.startswith(REFRESH_BRANCH_PREFIX):
            return []
        where = head_ref if same_repo else f"{head_ref}（fork）"
        return [f"{GAPS} を変えた PR の head が、このリポジトリの {REFRESH_BRANCH_PREFIX}* でない（{where}）。{fix}"]
    found = []
    if differs(repo, "HEAD"):
        found.append(f"{GAPS} にコミットしていない変更がある。{fix}")
    log = git(repo, "log", "--format=%h%x09%s", f"{base}..HEAD", "--", GAPS, check=False)
    if log.returncode != 0:
        return found + [f"{base[:12]}..HEAD の履歴を読めない: {log.stderr.strip()}"]
    for line in log.stdout.splitlines():
        commit, subject = line.split("\t", 1)
        if not subject.startswith(REFRESH_TITLE):
            found.append(f"{commit}「{subject}」が {GAPS} を変えた（題が「{REFRESH_TITLE}」で始まらない）。{fix}")
    return found


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--repo", type=Path, default=REPO)
    parser.add_argument("--base", default=None)
    args = parser.parse_args(argv)
    repo = args.repo.resolve()
    event = os.environ.get("GITHUB_EVENT_NAME")
    base = resolve_base(repo, args.base, event)
    head_ref, same_repo = pull_request_head(os.environ.get("GITHUB_EVENT_PATH"))
    found = errors(repo, base, event, head_ref, same_repo)
    if found:
        print("\n".join(found), file=sys.stderr)
        return 1
    print(f"{GAPS}：base {base[:12]} から作り直しの PR のほかに変えたものは無い")
    return 0


if __name__ == "__main__":
    sys.exit(main())
