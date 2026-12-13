#!/usr/bin/env python3
"""merge_queue_gate.py の判定と投入を、記録した gh の応答で確かめる。

使い方:
    python3 tools/merge-gate/merge_queue_gate_test.py

gh と git の呼び出しはすべて差し替える。本物の PR をキューに入れることはない。
pullRequest の応答は、fraktor-io/fraktor-rs で読み取りだけをして記録したものを元にする。
  - MERGED と Closes の対象の CLOSED: #1003（2026-12-04）
  - キューの中: #1005（2026-12-04、mergeQueueEntry.state = AWAITING_CHECKS）
  - キューにも auto-merge にも無い OPEN: #995（2026-12-04）
"""

import importlib.util
import io
import json
import sys
import traceback
from pathlib import Path

GATE = Path(__file__).resolve().parent / "merge_queue_gate.py"
REPO_URL = "git@github.com:example/owner.git"
HEAD_BRANCH = "takt/goal-branch"
HEAD_SHA = "0b85de8454ff37428f8fc0d9c49efdd294d80a19"


def pull_request(
    number: int,
    state: str,
    auto_merge: bool = False,
    queue: str | None = None,
    issues: tuple[tuple[int, str], ...] = (),
) -> dict:
    return {
        "number": number,
        "state": state,
        "headRefOid": HEAD_SHA,
        "autoMergeRequest": {"enabledAt": "2026-12-04T09:00:00Z"} if auto_merge else None,
        "mergeQueueEntry": None if queue is None else {"state": queue},
        "closingIssuesReferences": {"nodes": [{"number": n, "state": s} for n, s in issues]},
    }


MERGED_AND_CLOSED = pull_request(1003, "MERGED", issues=((987, "CLOSED"), (988, "CLOSED"), (989, "CLOSED")))
IN_QUEUE = pull_request(1005, "OPEN", queue="AWAITING_CHECKS", issues=((979, "OPEN"),))
OUT_OF_QUEUE = pull_request(995, "OPEN")
AUTO_MERGE_WAITING = pull_request(42, "OPEN", auto_merge=True, issues=((7, "OPEN"),))
MERGED_ISSUE_STILL_OPEN = pull_request(42, "MERGED", issues=((7, "CLOSED"), (8, "OPEN")))
CLOSED_UNMERGED = pull_request(42, "CLOSED", issues=((7, "OPEN"),))
MERGED_WITHOUT_CLOSES = pull_request(42, "MERGED")
OPEN_READY = pull_request(42, "OPEN", issues=((7, "OPEN"),))
OPEN_WITHOUT_CLOSES = pull_request(42, "OPEN")


def graphql(pr: dict) -> dict:
    return ok(json.dumps({"data": {"repository": {"pullRequest": pr}}}))


def ok(stdout: str) -> dict:
    return {"status": 0, "stdout": stdout, "stderr": ""}


def fail(stderr: str) -> dict:
    return {"status": 1, "stdout": "", "stderr": stderr}


class Stub:
    """コマンドの先頭の語で応答を返し、呼ばれたコマンドを記録する。"""

    def __init__(self, responses: dict) -> None:
        self.responses = responses
        self.calls: list[list[str]] = []

    def run(self, command: list[str], cwd: str | None = None) -> dict:
        self.calls.append(list(command))
        if command[:2] == ["git", "config"]:
            return ok(REPO_URL + "\n")
        if command[:2] == ["git", "symbolic-ref"]:
            return ok(HEAD_BRANCH + "\n")
        if command[:2] == ["git", "rev-parse"]:
            return ok(HEAD_SHA + "\n")
        for key in (("gh", "pr", "list"), ("gh", "pr", "merge"), ("gh", "api")):
            if tuple(command[: len(key)]) == key:
                response = self.responses[key]
                return response.pop(0) if isinstance(response, list) else response
        raise AssertionError(f"unexpected command: {command}")

    def called(self, prefix: tuple[str, ...]) -> list[list[str]]:
        return [call for call in self.calls if tuple(call[: len(prefix)]) == prefix]


def listing(number: int) -> dict:
    return ok(json.dumps([{"number": number, "headRefOid": HEAD_SHA}]))


def run_gate(stub: Stub, argv: list[str]) -> tuple[int, str, str]:
    spec = importlib.util.spec_from_file_location("merge_queue_gate", GATE)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    module.threads.run_command = stub.run
    out, err = io.StringIO(), io.StringIO()
    saved = sys.stdout, sys.stderr
    sys.stdout, sys.stderr = out, err
    try:
        code = module.main(argv)
    finally:
        sys.stdout, sys.stderr = saved
    return code, out.getvalue(), err.getvalue()


def status_of(pr: dict) -> dict:
    stub = Stub({("gh", "pr", "list"): listing(pr["number"]), ("gh", "api"): graphql(pr)})
    code, out, _ = run_gate(stub, ["status"])
    assert code == 0, f"status must always exit 0, got {code}"
    pr_list = stub.called(("gh", "pr", "list"))[0]
    assert pr_list[pr_list.index("--state") + 1] == "all", "status must find the PR in any state, including MERGED"
    assert not stub.called(("gh", "pr", "merge")), "status must never write to GitHub"
    return json.loads(out)


KEYS = {
    "pr_number",
    "phase",
    "pr_state",
    "auto_merge",
    "queue_state",
    "closing_issues",
    "open_closing_issues",
    "reason",
}


def test_merged_with_every_closes_target_closed_is_done() -> None:
    result = status_of(MERGED_AND_CLOSED)
    assert set(result) == KEYS, result
    assert result["phase"] == "done", result
    assert result["open_closing_issues"] == [], result


def test_in_queue_is_waiting() -> None:
    result = status_of(IN_QUEUE)
    assert result["phase"] == "waiting", result
    assert result["queue_state"] == "AWAITING_CHECKS", result


def test_auto_merge_waiting_for_checks_is_waiting() -> None:
    assert status_of(AUTO_MERGE_WAITING)["phase"] == "waiting"


def test_merged_with_an_open_closes_target_keeps_waiting() -> None:
    result = status_of(MERGED_ISSUE_STILL_OPEN)
    assert result["phase"] == "waiting", result
    assert result["open_closing_issues"] == [8], result


def test_out_of_queue_is_stopped_not_done() -> None:
    assert status_of(OUT_OF_QUEUE)["phase"] == "stopped"


def test_closed_without_merge_is_stopped() -> None:
    assert status_of(CLOSED_UNMERGED)["phase"] == "stopped"


def test_merged_without_closes_targets_is_stopped_not_done() -> None:
    result = status_of(MERGED_WITHOUT_CLOSES)
    assert result["phase"] == "stopped", result
    assert "Closes" in result["reason"], result


def test_unreadable_status_is_unknown_with_every_key() -> None:
    stub = Stub({("gh", "pr", "list"): listing(42), ("gh", "api"): fail("HTTP 502")})
    code, out, _ = run_gate(stub, ["status"])
    result = json.loads(out)
    assert code == 0, code
    assert set(result) == KEYS, result
    assert result["phase"] == "unknown" and result["pr_number"] == 42, result


def test_unidentifiable_pr_is_unknown_with_every_key() -> None:
    stub = Stub({("gh", "pr", "list"): ok("[]")})
    code, out, _ = run_gate(stub, ["status"])
    result = json.loads(out)
    assert code == 0, code
    assert set(result) == KEYS and result["phase"] == "unknown" and result["pr_number"] is None, result


def test_enqueue_uses_auto_squash_and_pins_the_head() -> None:
    stub = Stub({("gh", "pr", "list"): listing(42), ("gh", "pr", "merge"): ok(""), ("gh", "api"): graphql(OPEN_READY)})
    code, out, err = run_gate(stub, ["enqueue"])
    assert code == 0, err
    assert json.loads(out) == {"pr_number": 42, "head_sha": HEAD_SHA, "enqueued": True}
    merge = stub.called(("gh", "pr", "merge"))
    assert len(merge) == 1, merge
    assert {"--auto", "--squash"} <= set(merge[0]), merge
    assert merge[0][merge[0].index("--match-head-commit") + 1] == HEAD_SHA, merge
    assert "--admin" not in merge[0] and "--delete-branch" not in merge[0], merge
    pr_list = stub.called(("gh", "pr", "list"))[0]
    assert pr_list[pr_list.index("--state") + 1] == "all", pr_list


def test_enqueue_again_on_a_queued_pr_succeeds_without_calling_gh() -> None:
    stub = Stub({("gh", "pr", "list"): listing(1005), ("gh", "api"): graphql(IN_QUEUE)})
    code, out, err = run_gate(stub, ["enqueue"])
    assert code == 0, err
    assert json.loads(out)["enqueued"] is True
    assert not stub.called(("gh", "pr", "merge")), stub.calls


def test_enqueue_on_resume_after_the_merge_succeeds() -> None:
    stub = Stub({("gh", "pr", "list"): listing(1003), ("gh", "api"): graphql(MERGED_AND_CLOSED)})
    code, out, err = run_gate(stub, ["enqueue"])
    assert code == 0, err
    assert json.loads(out) == {"pr_number": 1003, "head_sha": HEAD_SHA, "enqueued": True}
    assert not stub.called(("gh", "pr", "merge")), stub.calls


def test_enqueue_rejects_a_queued_pr_with_another_head() -> None:
    moved = dict(IN_QUEUE, headRefOid="f" * 40)
    stub = Stub({("gh", "pr", "list"): listing(1005), ("gh", "api"): graphql(moved)})
    code, out, err = run_gate(stub, ["enqueue"])
    assert code == 1, code
    assert out == "", out
    assert "f" * 40 in err, err
    assert not stub.called(("gh", "pr", "merge")), stub.calls


def test_enqueue_fallback_rejects_a_pr_whose_head_moved_during_the_merge() -> None:
    moved = dict(IN_QUEUE, headRefOid="f" * 40)
    stub = Stub(
        {
            ("gh", "pr", "list"): listing(42),
            ("gh", "pr", "merge"): fail("head commit mismatch"),
            ("gh", "api"): [graphql(OPEN_READY), graphql(moved)],
        }
    )
    code, out, err = run_gate(stub, ["enqueue"])
    assert code == 1, code
    assert "f" * 40 in err, err


def test_enqueue_fallback_accepts_a_pr_queued_meanwhile_and_keeps_the_gh_error() -> None:
    queued = dict(OPEN_READY, mergeQueueEntry={"state": "QUEUED"})
    stub = Stub(
        {
            ("gh", "pr", "list"): listing(42),
            ("gh", "pr", "merge"): fail("pull request is already queued to merge"),
            ("gh", "api"): [graphql(OPEN_READY), graphql(queued)],
        }
    )
    code, out, err = run_gate(stub, ["enqueue"])
    assert code == 0, err
    assert "already queued to merge" in err, err


def test_enqueue_refuses_explicit_repo_and_pr() -> None:
    stub = Stub({})
    code, out, err = run_gate(stub, ["enqueue", "--repo", "fraktor-io/fraktor-rs", "--pr", "1003"])
    assert code == 1 and out == "", (code, out)
    assert not stub.calls, stub.calls


def test_enqueue_refuses_a_closed_pr() -> None:
    stub = Stub(
        {
            ("gh", "pr", "list"): listing(42),
            ("gh", "pr", "merge"): fail("Pull request is closed"),
            ("gh", "api"): [graphql(CLOSED_UNMERGED), graphql(CLOSED_UNMERGED)],
        }
    )
    code, _, err = run_gate(stub, ["enqueue"])
    assert code == 1, err


def test_enqueue_failure_on_an_open_pr_fails() -> None:
    stub = Stub(
        {
            ("gh", "pr", "list"): listing(995),
            ("gh", "pr", "merge"): fail("GraphQL: Pull request is in draft state"),
            ("gh", "api"): [graphql(OPEN_READY), graphql(OPEN_READY)],
        }
    )
    code, out, err = run_gate(stub, ["enqueue"])
    assert code == 1, code
    assert out == "", out
    assert "draft" in err, err


def test_enqueue_never_disables_auto_merge() -> None:
    stub = Stub(
        {
            ("gh", "pr", "list"): listing(995),
            ("gh", "pr", "merge"): fail("boom"),
            ("gh", "api"): [graphql(OPEN_READY), graphql(OPEN_READY)],
        }
    )
    run_gate(stub, ["enqueue"])
    for call in stub.called(("gh", "pr", "merge")):
        assert "--disable-auto" not in call, call


def test_enqueue_refuses_a_pr_without_closes_targets() -> None:
    stub = Stub({("gh", "pr", "list"): listing(42), ("gh", "api"): graphql(OPEN_WITHOUT_CLOSES)})
    code, out, err = run_gate(stub, ["enqueue"])
    assert code == 1, code
    assert out == "", out
    assert "Closes" in err, err
    assert not stub.called(("gh", "pr", "merge")), "a PR without Closes targets must not be queued"


def test_explicit_repo_and_pr_skip_the_clone() -> None:
    stub = Stub({("gh", "api"): graphql(MERGED_AND_CLOSED)})
    code, out, _ = run_gate(stub, ["status", "--repo", "fraktor-io/fraktor-rs", "--pr", "1003"])
    assert code == 0 and json.loads(out)["phase"] == "done"
    assert not [call for call in stub.calls if call[0] == "git"], stub.calls


def test_unknown_subcommand_is_rejected() -> None:
    code, _, err = run_gate(Stub({}), ["merge"])
    assert code == 2 and "使い方" in err


def main() -> int:
    tests = [value for key, value in globals().items() if key.startswith("test_")]
    failures = 0
    for test in tests:
        try:
            test()
        except Exception:
            failures += 1
            print(f"FAIL {test.__name__}:")
            traceback.print_exc()
        else:
            print(f"ok   {test.__name__}")
    print(f"{len(tests) - failures} passed, {failures} failed")
    return 0 if failures == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
