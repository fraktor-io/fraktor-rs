#!/usr/bin/env python3
"""対象 PR を Merge Queue に入れ、マージと Closes の対象の閉鎖を確かめる関門。

TAKT の merge workflow（.takt/workflows/merge-review-fix-simple-thread-gate.yaml）の
system step から、固定コマンドで呼ばれる。main は Merge Queue を使うので、PR を直接
マージせず、auto-merge でキューに入れる。完了とみなすのは、PR が MERGED になり、
PR が閉じる issue（closingIssuesReferences）がすべて CLOSED になったときだけである。
fraktor-rs の PR は、完了する issue を必ず Closes で閉じる。Closes の対象が無い PR は
キューに入れず、MERGED になっていても完了にしない。

サブコマンド:
  enqueue  clone の HEAD に対応する PR（状態は問わない）に、`gh pr merge --auto --squash
           --match-head-commit <HEAD>` を入れる。Closes の対象が無い PR は入れない。PR の HEAD が
           同じで、既に auto-merge 中、キューの中、または MERGED なら、gh を呼ばずに投入済みと
           して扱う。gh が失敗したときも、同じ確認をし直す（再実行や再開でも同じ結果になる）。
           終了コード 0 で stdout に {"pr_number", "head_sha", "enqueued": true}。
           投入できなければ終了コード 1 で、理由を stderr に出す。
  status   clone の HEAD に対応する PR（状態は問わない）の、キューと Closes の対象の状態を
           1 回だけ読む。takt の when() は無い鍵を読むと失敗するので、読めなかった場合も
           終了コード 0 で、いつも同じ鍵の JSON を出す。phase の意味は classify() にある。

status は `--repo OWNER/NAME --pr N` を渡せば、clone を読まずにその PR を読む。enqueue は、
照合する HEAD を clone から取るので、clone の中でだけ使う。
"""

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import review_threads_gate as threads  # noqa: E402

STATUS_QUERY = """
query($owner: String!, $name: String!, $number: Int!) {
  repository(owner: $owner, name: $name) {
    pullRequest(number: $number) {
      number
      state
      headRefOid
      autoMergeRequest { enabledAt }
      mergeQueueEntry { state }
      closingIssuesReferences(first: 50) { nodes { number state } }
    }
  }
}
"""

DONE = "done"
WAITING = "waiting"
STOPPED = "stopped"
UNKNOWN = "unknown"


def classify(pull_request: dict) -> dict:
    """GraphQL の pullRequest を、待ちを続けるかどうかの phase に分ける。

    done     MERGED で、Closes の対象が1つ以上あり、すべて CLOSED
    waiting  キューの中、auto-merge がチェックを待っている、または MERGED だが
             Closes の対象の閉鎖がまだ反映されていない
    stopped  OPEN のままキューにも auto-merge にも無い（キューから外れた）、
             マージされずに閉じた、または Closes の対象が無いまま MERGED になった。
             どれも完了にしない
    """
    state = pull_request.get("state")
    queue_entry = pull_request.get("mergeQueueEntry")
    auto_merge = pull_request.get("autoMergeRequest") is not None
    issues = [
        {"number": node["number"], "state": node["state"]}
        for node in (pull_request.get("closingIssuesReferences") or {}).get("nodes") or []
    ]
    open_issues = [issue["number"] for issue in issues if issue["state"] != "CLOSED"]
    if state == "MERGED":
        if not issues:
            phase, reason = STOPPED, "MERGED だが、Closes の対象が無い（PR の本文に Closes #<issue> が要る）"
        elif open_issues:
            phase, reason = WAITING, "MERGED だが、Closes の対象にまだ CLOSED でない issue がある"
        else:
            phase, reason = DONE, "MERGED で、Closes の対象はすべて CLOSED"
    elif state == "OPEN" and queue_entry is not None:
        phase, reason = WAITING, f"マージキューの中（{queue_entry.get('state')}）"
    elif state == "OPEN" and auto_merge:
        phase, reason = WAITING, "auto-merge が必須チェックを待っている"
    elif state == "OPEN":
        phase, reason = STOPPED, "キューにも auto-merge にも無い（キューから外れたか、auto-merge が外れた）"
    elif state == "CLOSED":
        phase, reason = STOPPED, "マージされずに閉じた"
    else:
        phase, reason = UNKNOWN, f"PR の状態を解釈できない: {state!r}"
    return {
        "pr_number": pull_request.get("number"),
        "phase": phase,
        "pr_state": state,
        "auto_merge": auto_merge,
        "queue_state": None if queue_entry is None else queue_entry.get("state"),
        "closing_issues": issues,
        "open_closing_issues": open_issues,
        "reason": reason,
    }


def unknown(pr_number: int | None, reason: str) -> dict:
    return {
        "pr_number": pr_number,
        "phase": UNKNOWN,
        "pr_state": None,
        "auto_merge": False,
        "queue_state": None,
        "closing_issues": [],
        "open_closing_issues": [],
        "reason": reason,
    }


def fetch_pull_request(owner: str, name: str, number: int) -> dict:
    response = threads.run_command(
        [
            "gh",
            "api",
            "graphql",
            "-f",
            f"query={STATUS_QUERY}",
            "-F",
            f"owner={owner}",
            "-F",
            f"name={name}",
            "-F",
            f"number={number}",
        ]
    )
    if response["status"] != 0:
        raise threads.GateError(f"gh api graphql が失敗しました: {response['stderr'].strip()}")
    try:
        payload = json.loads(response["stdout"])
    except ValueError as error:
        raise threads.GateError(f"GraphQL の応答が JSON ではありません: {error}")
    if payload.get("errors"):
        raise threads.GateError(f"GraphQL の errors: {payload['errors']}")
    pull_request = ((payload.get("data") or {}).get("repository") or {}).get("pullRequest")
    if pull_request is None:
        raise threads.GateError("GraphQL の応答に pullRequest がありません")
    return pull_request


def status(argv: list[str]) -> int:
    number = None
    try:
        owner, name, number = threads.resolve_target(argv, state="all")
        result = classify(fetch_pull_request(owner, name, number))
    except threads.GateError as error:
        result = unknown(number, f"状態を取得できませんでした: {error}")
    print(json.dumps(result, ensure_ascii=False))
    return 0


def enqueue_state(pull_request: dict, sha: str) -> dict:
    """投入の前後の PR を、HEAD が sha と同じときだけ classify() で分ける。"""
    if pull_request.get("headRefOid") != sha:
        return unknown(pull_request.get("number"), f"PR の HEAD {pull_request.get('headRefOid')} が {sha} と違う")
    return classify(pull_request)


def enqueue(argv: list[str]) -> int:
    if argv:
        print("enqueue は引数を取らない。照合する HEAD を clone から取るので、clone の中で呼ぶ。", file=sys.stderr)
        return 1
    try:
        owner, name, number = threads.resolve_target(argv, state="all")
        before = fetch_pull_request(owner, name, number)
        sha = threads._git("rev-parse", "HEAD")
    except threads.GateError as error:
        print(f"マージキューに入れる PR を特定できませんでした: {error}", file=sys.stderr)
        return 1
    if before.get("headRefOid") != sha:
        print(
            f"PR #{number} の HEAD {before.get('headRefOid')} が {sha} と違うので、マージキューに入れません。",
            file=sys.stderr,
        )
        return 1
    current = classify(before)
    if not current["closing_issues"]:
        print(
            f"PR #{number} には Closes の対象が無いので、マージキューに入れません。"
            "PR の本文に Closes #<issue> を書いてください。",
            file=sys.stderr,
        )
        return 1
    if current["phase"] not in (WAITING, DONE):
        merge = threads.run_command(
            [
                "gh",
                "pr",
                "merge",
                str(number),
                "--repo",
                f"{owner}/{name}",
                "--auto",
                "--squash",
                "--match-head-commit",
                sha,
            ]
        )
        if merge["status"] != 0:
            try:
                current = enqueue_state(fetch_pull_request(owner, name, number), sha)
            except threads.GateError as error:
                current = unknown(number, str(error))
            if current["phase"] not in (WAITING, DONE):
                print(f"PR #{number} をマージキューに入れられませんでした: {merge['stderr'].strip()}", file=sys.stderr)
                print(f"PR の状態: {current['reason']}", file=sys.stderr)
                return 1
            print(
                f"gh pr merge は失敗したが、PR #{number} は既に{current['reason']}ので投入済みとして扱う: "
                f"{merge['stderr'].strip()}",
                file=sys.stderr,
            )
    print(json.dumps({"pr_number": number, "head_sha": sha, "enqueued": True}))
    return 0


def main(argv: list[str]) -> int:
    if not argv or argv[0] not in ("enqueue", "status"):
        print("使い方: merge_queue_gate.py {enqueue|status} [--repo OWNER/NAME --pr N]", file=sys.stderr)
        return 2
    command, rest = argv[0], argv[1:]
    return enqueue(rest) if command == "enqueue" else status(rest)


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
