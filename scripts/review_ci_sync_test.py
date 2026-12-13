#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Unit and negative-control tests for review_ci_sync.py (#2082)."""

from __future__ import annotations

import io
import json
import os
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
import review_ci_sync  # noqa: E402
from review_ci_sync import GhApiClient, PrState, WorkflowRun, runs_to_cancel, runs_to_rerun, sync_pr  # noqa: E402

HEAD = "a" * 40
OTHER_HEAD = "b" * 40


def make_pr(
    *,
    number: int = 42,
    state: str = "OPEN",
    head_sha: str = HEAD,
    is_in_merge_queue: bool = False,
    unresolved_threads: int = 1,
    total_threads: int = 1,
) -> PrState:
    return PrState(
        number=number,
        state=state,
        head_sha=head_sha,
        is_in_merge_queue=is_in_merge_queue,
        unresolved_threads=unresolved_threads,
        total_threads=total_threads,
    )


def make_run(
    run_id: int = 100,
    *,
    path: str = ".github/workflows/main-pr-ci.yml",
    event: str = "pull_request",
    head_sha: str = HEAD,
    status: str = "in_progress",
    conclusion: str | None = None,
    run_attempt: int = 1,
) -> WorkflowRun:
    return WorkflowRun(
        id=run_id,
        name=f"run-{run_id}",
        path=path,
        event=event,
        head_sha=head_sha,
        status=status,
        conclusion=conclusion,
        run_attempt=run_attempt,
    )


class FakeGitHub:
    def __init__(self, states: list[PrState], runs: list[WorkflowRun]):
        self._states = list(states)
        self._runs = list(runs)
        self.cancelled: list[int] = []
        self.reran: list[int] = []

    def pr_state(self, pr_number: int) -> PrState:
        if len(self._states) > 1:
            return self._states.pop(0)
        return self._states[0]

    def pr_workflow_runs(self, head_sha: str) -> list[WorkflowRun]:
        return list(self._runs)

    def cancel_run(self, run_id: int) -> None:
        self.cancelled.append(run_id)

    def rerun(self, run_id: int) -> None:
        self.reran.append(run_id)


class CancelSafetyBoundaryTests(unittest.TestCase):
    def test_cancels_in_flight_attempt_one_target_pr_workflows(self):
        pr = make_pr(unresolved_threads=2, total_threads=3)
        runs = [
            make_run(101, path=".github/workflows/main-pr-ci.yml", status="in_progress"),
            make_run(102, path=".github/workflows/quint-verify.yml", status="queued"),
            make_run(103, path=".github/workflows/lean-verify.yml", status="in_progress"),
        ]
        self.assertEqual([r.id for r in runs_to_cancel(pr, runs)], [101, 102, 103])

    def test_negative_controls_never_cancel_unsafe_runs(self):
        pr = make_pr(unresolved_threads=1, total_threads=1)
        unsafe = [
            make_run(201, event="merge_group"),
            make_run(202, event="push"),
            make_run(203, event="schedule"),
            make_run(204, event="workflow_dispatch"),
            make_run(205, head_sha=OTHER_HEAD),
            make_run(206, run_attempt=2),
            make_run(207, run_attempt=3),
            make_run(208, path=".github/workflows/security.yml"),
            make_run(209, path=".github/workflows/bug-pr-mbt.yml"),
            make_run(210, path=".github/workflows/review-thread-resolution.yml"),
            make_run(211, status="completed", conclusion="success"),
            make_run(212, status="completed", conclusion="cancelled"),
        ]
        self.assertEqual(runs_to_cancel(pr, unsafe), [])

    def test_negative_controls_never_cancel_when_pr_state_forbids_it(self):
        run = make_run(301)
        self.assertEqual(runs_to_cancel(make_pr(unresolved_threads=0, total_threads=1), [run]), [])
        self.assertEqual(runs_to_cancel(make_pr(is_in_merge_queue=True), [run]), [])
        self.assertEqual(runs_to_cancel(make_pr(state="CLOSED"), [run]), [])
        self.assertEqual(runs_to_cancel(make_pr(state="MERGED"), [run]), [])

    def test_race_guard_aborts_cancel_when_threads_resolved_before_cancel(self):
        github = FakeGitHub(
            states=[make_pr(unresolved_threads=1, total_threads=1), make_pr(unresolved_threads=0, total_threads=1)],
            runs=[make_run(401)],
        )
        outcome = sync_pr(github, 42, allow_rerun=True)
        self.assertEqual(github.cancelled, [])
        self.assertEqual(outcome.cancelled_ids, ())
        self.assertEqual(outcome.skipped_reason, "PR state changed before cancel")

    def test_race_guard_aborts_cancel_when_head_changes_before_cancel(self):
        github = FakeGitHub(
            states=[make_pr(head_sha=HEAD, unresolved_threads=1), make_pr(head_sha=OTHER_HEAD, unresolved_threads=1)],
            runs=[make_run(402, head_sha=HEAD)],
        )
        outcome = sync_pr(github, 42, allow_rerun=True)
        self.assertEqual(github.cancelled, [])
        self.assertEqual(outcome.cancelled_ids, ())

    def test_race_guard_aborts_cancel_when_pr_enters_merge_queue_before_cancel(self):
        github = FakeGitHub(
            states=[
                make_pr(is_in_merge_queue=False, unresolved_threads=1),
                make_pr(is_in_merge_queue=True, unresolved_threads=1),
            ],
            runs=[make_run(403)],
        )
        outcome = sync_pr(github, 42, allow_rerun=True)
        self.assertEqual(github.cancelled, [])
        self.assertEqual(outcome.cancelled_ids, ())

    def test_race_guard_rechecks_pr_state_before_each_cancel_call(self):
        github = FakeGitHub(
            states=[
                make_pr(unresolved_threads=1, total_threads=1),
                make_pr(unresolved_threads=1, total_threads=1),
                make_pr(unresolved_threads=0, total_threads=1),
            ],
            runs=[
                make_run(404, path=".github/workflows/main-pr-ci.yml"),
                make_run(405, path=".github/workflows/quint-verify.yml"),
            ],
        )
        outcome = sync_pr(github, 42, allow_rerun=True)
        self.assertEqual(github.cancelled, [404])
        self.assertEqual(outcome.cancelled_ids, (404,))
        self.assertEqual(outcome.skipped_reason, "PR state changed during cancel")


class NoChangeResolutionRerunTests(unittest.TestCase):
    def test_a_passing_deadline_cannot_rerun_ci_for_the_next_head(self):
        pr = make_pr(head_sha=OTHER_HEAD, unresolved_threads=0)
        cancelled = make_run(head_sha=OTHER_HEAD, status="completed", conclusion="cancelled")
        github = FakeGitHub([pr], [cancelled])
        outcome = sync_pr(github, 42, allow_rerun=True, expected_head=HEAD)
        self.assertEqual(outcome.skipped_reason, "head changed after evaluation")
        self.assertEqual(github.reran, [])

    def test_reruns_latest_cancelled_attempt_one_per_target_workflow(self):
        pr = make_pr(unresolved_threads=0, total_threads=2)
        runs = [
            make_run(
                501, path=".github/workflows/main-pr-ci.yml", status="completed", conclusion="cancelled", run_attempt=1
            ),
            make_run(
                502, path=".github/workflows/main-pr-ci.yml", status="completed", conclusion="cancelled", run_attempt=1
            ),
            make_run(
                503,
                path=".github/workflows/quint-verify.yml",
                status="completed",
                conclusion="cancelled",
                run_attempt=1,
            ),
            make_run(
                504, path=".github/workflows/lean-verify.yml", status="completed", conclusion="cancelled", run_attempt=1
            ),
        ]
        self.assertEqual([r.id for r in runs_to_rerun(pr, runs)], [502, 503, 504])

    def test_reruns_newer_cancelled_attempt_one_even_after_older_success_or_attempt_two(self):
        pr = make_pr(unresolved_threads=0, total_threads=1)
        runs = [
            make_run(
                510, path=".github/workflows/main-pr-ci.yml", status="completed", conclusion="success", run_attempt=1
            ),
            make_run(
                511, path=".github/workflows/main-pr-ci.yml", status="completed", conclusion="cancelled", run_attempt=1
            ),
            make_run(
                512, path=".github/workflows/quint-verify.yml", status="completed", conclusion="failure", run_attempt=2
            ),
            make_run(
                513,
                path=".github/workflows/quint-verify.yml",
                status="completed",
                conclusion="cancelled",
                run_attempt=1,
            ),
        ]
        self.assertEqual([r.id for r in runs_to_rerun(pr, runs)], [511, 513])

    def test_idempotent_skips_workflow_already_reran_running_or_passed(self):
        pr = make_pr(unresolved_threads=0, total_threads=1)
        runs = [
            make_run(
                601, path=".github/workflows/main-pr-ci.yml", status="completed", conclusion="cancelled", run_attempt=1
            ),
            make_run(602, path=".github/workflows/main-pr-ci.yml", status="in_progress", run_attempt=2),
            make_run(
                603,
                path=".github/workflows/quint-verify.yml",
                status="completed",
                conclusion="cancelled",
                run_attempt=1,
            ),
            make_run(
                604, path=".github/workflows/quint-verify.yml", status="completed", conclusion="success", run_attempt=1
            ),
            make_run(
                605, path=".github/workflows/lean-verify.yml", status="completed", conclusion="failure", run_attempt=2
            ),
        ]
        self.assertEqual(runs_to_rerun(pr, runs), [])

    def test_negative_controls_never_rerun_when_conditions_do_not_match(self):
        pr = make_pr(unresolved_threads=0, total_threads=1)
        non_rerunnable = [
            make_run(701, event="merge_group", status="completed", conclusion="cancelled", run_attempt=1),
            make_run(702, event="push", status="completed", conclusion="cancelled", run_attempt=1),
            make_run(703, head_sha=OTHER_HEAD, status="completed", conclusion="cancelled", run_attempt=1),
            make_run(
                704, path=".github/workflows/security.yml", status="completed", conclusion="cancelled", run_attempt=1
            ),
            make_run(705, status="completed", conclusion="failure", run_attempt=1),
            make_run(706, status="completed", conclusion="cancelled", run_attempt=2),
        ]
        self.assertEqual(runs_to_rerun(pr, non_rerunnable), [])
        cancelled = [make_run(707, status="completed", conclusion="cancelled", run_attempt=1)]
        self.assertEqual(runs_to_rerun(make_pr(unresolved_threads=0, total_threads=0), cancelled), [])
        self.assertEqual(runs_to_rerun(make_pr(unresolved_threads=1, total_threads=1), cancelled), [])
        self.assertEqual(
            runs_to_rerun(make_pr(unresolved_threads=0, total_threads=1, is_in_merge_queue=True), cancelled), []
        )

    def test_allow_rerun_false_does_not_rerun_while_waiting_for_bots(self):
        github = FakeGitHub(
            states=[make_pr(unresolved_threads=0, total_threads=1)],
            runs=[make_run(801, status="completed", conclusion="cancelled", run_attempt=1)],
        )
        outcome = sync_pr(github, 42, allow_rerun=False)
        self.assertEqual(github.reran, [])
        self.assertEqual(outcome.reran_ids, ())

    def test_race_guard_aborts_rerun_when_new_thread_arrives_before_rerun(self):
        github = FakeGitHub(
            states=[make_pr(unresolved_threads=0, total_threads=1), make_pr(unresolved_threads=1, total_threads=2)],
            runs=[make_run(802, status="completed", conclusion="cancelled", run_attempt=1)],
        )
        outcome = sync_pr(github, 42, allow_rerun=True)
        self.assertEqual(github.reran, [])
        self.assertEqual(outcome.reran_ids, ())
        self.assertEqual(outcome.skipped_reason, "PR state changed before rerun")

    def test_records_failed_run_ids_and_continues_remaining_actions(self):
        class PartialFailureGitHub(FakeGitHub):
            def cancel_run(self, run_id: int) -> None:
                if run_id == 811:
                    raise subprocess.CalledProcessError(1, ["gh"], stderr="409 Conflict")
                super().cancel_run(run_id)

            def rerun(self, run_id: int) -> None:
                if run_id == 821:
                    raise subprocess.CalledProcessError(1, ["gh"], stderr="403 Forbidden")
                super().rerun(run_id)

        cancel_gh = PartialFailureGitHub(
            states=[make_pr(unresolved_threads=1, total_threads=1)],
            runs=[
                make_run(811, path=".github/workflows/main-pr-ci.yml"),
                make_run(812, path=".github/workflows/quint-verify.yml"),
            ],
        )
        with redirect_stdout(io.StringIO()):
            cancel_outcome = sync_pr(cancel_gh, 42, allow_rerun=True)
        self.assertEqual(cancel_outcome.cancelled_ids, (812,))
        self.assertEqual(cancel_outcome.failed_ids, (811,))

        rerun_gh = PartialFailureGitHub(
            states=[make_pr(unresolved_threads=0, total_threads=1)],
            runs=[
                make_run(
                    821,
                    path=".github/workflows/main-pr-ci.yml",
                    status="completed",
                    conclusion="cancelled",
                    run_attempt=1,
                ),
                make_run(
                    822,
                    path=".github/workflows/quint-verify.yml",
                    status="completed",
                    conclusion="cancelled",
                    run_attempt=1,
                ),
            ],
        )
        with redirect_stdout(io.StringIO()):
            rerun_outcome = sync_pr(rerun_gh, 42, allow_rerun=True)
        self.assertEqual(rerun_outcome.reran_ids, (822,))
        self.assertEqual(rerun_outcome.failed_ids, (821,))

    def test_preserves_accumulated_reran_ids_when_mid_loop_pr_state_read_fails(self):
        class FlakyStateGitHub(FakeGitHub):
            def __init__(self, states: list[PrState], runs: list[WorkflowRun]):
                super().__init__(states, runs)
                self._calls = 0

            def pr_state(self, pr_number: int) -> PrState:
                self._calls += 1
                if self._calls == 3:
                    raise subprocess.CalledProcessError(1, ["gh"], stderr="502 Bad Gateway")
                return super().pr_state(pr_number)

        github = FlakyStateGitHub(
            states=[make_pr(unresolved_threads=0, total_threads=1)],
            runs=[
                make_run(
                    831,
                    path=".github/workflows/main-pr-ci.yml",
                    status="completed",
                    conclusion="cancelled",
                    run_attempt=1,
                ),
                make_run(
                    832,
                    path=".github/workflows/quint-verify.yml",
                    status="completed",
                    conclusion="cancelled",
                    run_attempt=1,
                ),
            ],
        )
        with redirect_stdout(io.StringIO()):
            outcome = sync_pr(github, 42, allow_rerun=True)
        self.assertEqual(outcome.reran_ids, (831,))
        self.assertEqual(github.reran, [831])
        self.assertEqual(outcome.skipped_reason, "PR state read failed during rerun")


class CliAndApiTests(unittest.TestCase):
    def test_main_writes_reran_output_for_single_pr_and_batch(self):
        with tempfile.TemporaryDirectory() as tmp:
            out_file = Path(tmp) / "github_output"
            fake_single = FakeGitHub(
                states=[make_pr(number=42, unresolved_threads=0, total_threads=1)],
                runs=[make_run(901, status="completed", conclusion="cancelled", run_attempt=1)],
            )
            with (
                mock.patch.object(review_ci_sync, "GhApiClient", return_value=fake_single),
                mock.patch.dict(os.environ, {"GITHUB_OUTPUT": str(out_file)}),
                redirect_stdout(io.StringIO()),
            ):
                rc = review_ci_sync.main(["--repo", "o/r", "--pr", "42", "--allow-rerun"])
            self.assertEqual(rc, 0)
            self.assertEqual(fake_single.reran, [901])
            outputs = dict(line.split("=", 1) for line in out_file.read_text(encoding="utf-8").splitlines())
            self.assertEqual(outputs["pr"], "42")
            self.assertEqual(outputs["reran"], "true")
            self.assertEqual(outputs["reran_count"], "1")
            self.assertEqual(outputs["reran_numbers"], '["42"]')

    def test_main_degrades_gracefully_on_api_error(self):
        class FailingClient:
            def pr_state(self, pr_number: int) -> PrState:
                raise subprocess.CalledProcessError(1, ["gh"], stderr="502 Bad Gateway")

        with tempfile.TemporaryDirectory() as tmp:
            out_file = Path(tmp) / "github_output"
            with (
                mock.patch.object(review_ci_sync, "GhApiClient", return_value=FailingClient()),
                mock.patch.dict(os.environ, {"GITHUB_OUTPUT": str(out_file)}),
                redirect_stdout(io.StringIO()),
            ):
                rc = review_ci_sync.main(["--repo", "o/r", "--pr", "42", "--allow-rerun"])
            self.assertEqual(rc, 0)
            outputs = dict(line.split("=", 1) for line in out_file.read_text(encoding="utf-8").splitlines())
            self.assertEqual(outputs["reran"], "false")
            self.assertEqual(outputs["reran_numbers"], "[]")

    def test_pr_state_paginates_review_threads(self):
        page1 = {
            "data": {
                "repository": {
                    "pullRequest": {
                        "state": "OPEN",
                        "headRefOid": HEAD,
                        "isInMergeQueue": False,
                        "reviewThreads": {
                            "pageInfo": {"hasNextPage": True, "endCursor": "c1"},
                            "nodes": [{"isResolved": True}, {"isResolved": False}],
                        },
                    }
                }
            }
        }
        page2 = {
            "data": {
                "repository": {
                    "pullRequest": {
                        "state": "OPEN",
                        "headRefOid": HEAD,
                        "isInMergeQueue": False,
                        "reviewThreads": {
                            "pageInfo": {"hasNextPage": False, "endCursor": None},
                            "nodes": [{"isResolved": False}],
                        },
                    }
                }
            }
        }
        client = GhApiClient("fraktor-io/fraktor-rs")
        with mock.patch.object(client, "_run", side_effect=[json.dumps(page1), json.dumps(page2)]):
            pr = client.pr_state(42)
        self.assertEqual(pr, make_pr(number=42, unresolved_threads=2, total_threads=3))

    def test_open_resolved_pr_numbers_filters_for_sweep(self):
        payload = {
            "data": {
                "repository": {
                    "pullRequests": {
                        "pageInfo": {"hasNextPage": False, "endCursor": None},
                        "nodes": [
                            {
                                "number": 10,
                                "isInMergeQueue": False,
                                "reviewThreads": {
                                    "totalCount": 2,
                                    "nodes": [{"isResolved": True}, {"isResolved": True}],
                                },
                                "commits": {"nodes": [{"commit": {"statusCheckRollup": {"state": "FAILURE"}}}]},
                            },
                            {
                                "number": 11,
                                "isInMergeQueue": False,
                                "reviewThreads": {"totalCount": 1, "nodes": [{"isResolved": True}]},
                                "commits": {"nodes": [{"commit": {"statusCheckRollup": {"state": "SUCCESS"}}}]},
                            },
                            {
                                "number": 12,
                                "isInMergeQueue": False,
                                "reviewThreads": {"totalCount": 1, "nodes": [{"isResolved": False}]},
                                "commits": {"nodes": [{"commit": {"statusCheckRollup": {"state": "FAILURE"}}}]},
                            },
                            {
                                "number": 13,
                                "isInMergeQueue": True,
                                "reviewThreads": {"totalCount": 1, "nodes": [{"isResolved": True}]},
                                "commits": {"nodes": [{"commit": {"statusCheckRollup": {"state": "FAILURE"}}}]},
                            },
                            {
                                "number": 14,
                                "isInMergeQueue": False,
                                "reviewThreads": {"totalCount": 0, "nodes": []},
                                "commits": {"nodes": [{"commit": {"statusCheckRollup": {"state": "FAILURE"}}}]},
                            },
                            {
                                "number": 15,
                                "isInMergeQueue": False,
                                "reviewThreads": {"totalCount": 1, "nodes": [{"isResolved": True}]},
                                "commits": {
                                    "nodes": [
                                        {
                                            "commit": {
                                                "statusCheckRollup": {"state": "FAILURE"},
                                                "status": {
                                                    "context": {
                                                        "state": "PENDING",
                                                        "description": "Waiting for the review bots until 13:00 UTC",
                                                    }
                                                },
                                            }
                                        }
                                    ]
                                },
                            },
                        ],
                    }
                }
            }
        }
        client = GhApiClient("fraktor-io/fraktor-rs")
        with mock.patch.object(client, "_run", return_value=json.dumps(payload)):
            self.assertEqual(client.open_resolved_pr_numbers(), [10])


if __name__ == "__main__":
    unittest.main()
