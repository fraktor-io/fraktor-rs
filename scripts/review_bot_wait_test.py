#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Controls for review_bot_wait.py (#1958).

The times are the check runs of two heads of 2026-12-07 (UTC):
- #1937 head 788776567: the PR checks started 13:06:40, Cursor Bugbot ran
  13:06:40 to 13:15:57 (neutral), CodeRabbit 13:07:12 to 13:20:32. Check
  unresolved comments was success at 13:06:44, and auto-merge queued the PR at
  13:07; the bots' threads came at 13:15 and 13:20.
- #1926 head 06a3aabda: the PR checks started 13:18:30, CodeRabbit ran
  13:19:12 to 13:34:18, and Cursor Bugbot opened no check run.
- #1924 head 55c524ea8: pushed 13:01:14, queued 13:19:28; CodeRabbit opened
  no check run until 13:36:35 (35 minutes after the push), posted its threads
  at 13:53:21 and completed at 13:53:29 (52 minutes after the push).
"""

from __future__ import annotations

import io
import json
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from datetime import datetime, timedelta
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
import review_bot_wait  # noqa: E402
from review_bot_wait import CheckRun, held_too_long, verdict  # noqa: E402

LIMIT = timedelta(minutes=60)
BOTS = [review_bot_wait.Bot("coderabbitai", LIMIT), review_bot_wait.Bot("cursor", timedelta(minutes=5))]
BEFORE_LIMIT = timedelta(minutes=15)


def at(hms: str) -> datetime:
    return datetime.fromisoformat(f"2026-12-07T{hms}+00:00")


def run(app: str, started: str, completed: bool) -> CheckRun:
    return CheckRun(app, "completed" if completed else "in_progress", at(started))


def head_1937(now: str) -> list[CheckRun]:
    actions = run("github-actions", "13:06:40", True)
    return [actions, run("cursor", "13:06:40", now >= "13:15:57"), run("coderabbitai", "13:07:12", now >= "13:20:32")]


def head_1926(now: str) -> list[CheckRun]:
    return [run("github-actions", "13:18:30", True), run("coderabbitai", "13:19:12", now >= "13:34:18")]


def head_1924(now: str) -> list[CheckRun]:
    runs = [run("github-actions", "13:01:14", True)]
    if now >= "13:36:35":
        runs.append(run("coderabbitai", "13:36:35", now >= "13:53:29"))
    return runs


def waits(runs: list[CheckRun], now: str, limit: timedelta = LIMIT, declined: frozenset = frozenset()) -> bool:
    return verdict(runs, BOTS, limit, at(now), declined).wait


class Timelines(unittest.TestCase):
    def test_1937_waits_until_both_bots_completed(self):
        self.assertTrue(waits(head_1937("13:06:44"), "13:06:44"))
        self.assertTrue(waits(head_1937("13:15:58"), "13:15:58"))
        self.assertFalse(waits(head_1937("13:20:33"), "13:20:33"))

    def test_before_the_status_was_published_before_the_bots_posted(self):
        # The events of #1937 that start an evaluation: the push, Bugbot's
        # completed check run, CodeRabbit's completed check run (and review).
        events = ["13:06:44", "13:15:57", "13:20:32"]

        def published(evaluates):
            return [now for now in events if evaluates(now)]

        before = published(lambda now: True)
        after = published(lambda now: not waits(head_1937(now), now))
        self.assertEqual(before[0], "13:06:44")
        self.assertEqual(after, ["13:20:32"])

    def test_1924_waits_while_coderabbit_has_not_started_and_until_it_completes(self):
        for now in ("13:19:28", "13:36:34", "13:36:35", "13:53:28"):
            self.assertTrue(waits(head_1924(now), now), now)
        # Cursor Bugbot opened no check run within its 5 minutes, so CodeRabbit's completion ends the wait.
        self.assertFalse(waits(head_1924("13:53:29"), "13:53:29"))

    def test_before_a_15_minute_limit_evaluated_1924_before_coderabbit_started(self):
        self.assertFalse(waits(head_1924("13:16:14"), "13:16:14", BEFORE_LIMIT))
        self.assertTrue(waits(head_1924("13:16:14"), "13:16:14"))

    def test_bugbot_skipping_the_head_holds_the_status_for_its_start_window_only(self):
        self.assertTrue(
            waits([run("github-actions", "13:18:30", True), run("coderabbitai", "13:19:12", True)], "13:23:29")
        )
        self.assertFalse(
            waits([run("github-actions", "13:18:30", True), run("coderabbitai", "13:19:12", True)], "13:23:30")
        )
        self.assertFalse(waits(head_1926("13:34:18"), "13:34:18"))

    def test_coderabbit_without_a_check_run_holds_the_status_until_the_limit(self):
        only_bugbot = [run("github-actions", "13:18:30", True), run("cursor", "13:18:31", True)]
        self.assertTrue(waits(only_bugbot, "14:18:29"))
        self.assertFalse(waits(only_bugbot, "14:18:30"))

    def test_a_start_window_is_parsed_from_the_argument(self):
        self.assertEqual(
            review_bot_wait.Bot.parse("cursor=5", LIMIT), review_bot_wait.Bot("cursor", timedelta(minutes=5))
        )
        self.assertEqual(review_bot_wait.Bot.parse("coderabbitai", LIMIT), review_bot_wait.Bot("coderabbitai", LIMIT))

    def test_a_bot_that_never_completes_holds_the_status_until_the_limit(self):
        stuck = [
            run("github-actions", "13:06:40", True),
            run("cursor", "13:06:40", False),
            run("coderabbitai", "13:07:12", True),
        ]
        self.assertTrue(waits(stuck, "14:06:39"))
        self.assertFalse(waits(stuck, "14:06:40"))

    def test_a_bot_that_says_it_will_not_review_is_not_waited_for(self):
        marks = review_bot_wait.parse_marks(
            "coderabbitai\tReview limit reached\ncursor\tBugbot couldn't run - usage limit reached\n"
        )
        said = [
            {
                "user": {"login": "coderabbitai[bot]"},
                "created_at": "2026-12-07T13:02:00Z",
                "body": "> [!WARNING]\n> ## Review limit reached\n",
            }
        ]
        declined = review_bot_wait.declined_bots(said, marks, at("13:01:14"))
        self.assertEqual(declined, frozenset({"coderabbitai"}))
        only_bugbot = [run("github-actions", "13:01:14", True), run("cursor", "13:01:20", True)]
        self.assertFalse(waits(only_bugbot, "13:03:00", declined=declined))
        self.assertTrue(waits(only_bugbot, "13:03:00"))

    def test_a_decline_from_before_the_push_does_not_count(self):
        marks = review_bot_wait.parse_marks("coderabbitai\tReview limit reached")
        old = [
            {
                "user": {"login": "coderabbitai[bot]"},
                "created_at": "2026-12-07T12:00:00Z",
                "body": "Review limit reached",
            }
        ]
        self.assertEqual(review_bot_wait.declined_bots(old, marks, at("13:01:14")), frozenset())

    def test_a_neutral_bot_counts_as_completed(self):
        # Bugbot over its usage limit completes its check run as neutral.
        self.assertFalse(waits(head_1937("13:21:00"), "13:21:00"))

    def test_the_wait_ends_at_the_limit_from_the_first_check_run(self):
        result = verdict(head_1937("13:06:44"), BOTS, LIMIT, at("13:06:44"))
        self.assertEqual(result.until, at("14:06:40"))


class NoCheckRunYet(unittest.TestCase):
    """Right after a push no check run may have started (Cursor Bugbot on #1965)."""

    def test_a_head_without_a_started_check_run_is_held(self):
        result = verdict([], BOTS, LIMIT, at("13:06:41"))
        self.assertTrue(result.wait)
        self.assertEqual(result.until, at("14:06:41"))

    def test_the_hold_dates_the_push_for_the_fallback(self):
        pending = [{"context": review_bot_wait.CONTEXT, "state": "pending", "created_at": "2026-12-07T13:06:41Z"}]
        self.assertFalse(held_too_long(pending, [], LIMIT, at("14:06:40")))
        self.assertTrue(held_too_long(pending, [], LIMIT, at("14:06:41")))


class RepostedHold(unittest.TestCase):
    """CodeRabbit on #1965: posting the hold again on the same head must not move the limit."""

    def test_the_first_of_the_pending_statuses_in_a_row_dates_the_hold(self):
        statuses = [
            {"context": review_bot_wait.CONTEXT, "state": "pending", "created_at": "2026-12-07T13:50:00Z"},
            {"context": "other", "state": "success", "created_at": "2026-12-07T13:40:00Z"},
            {"context": review_bot_wait.CONTEXT, "state": "pending", "created_at": "2026-12-07T13:00:00Z"},
            {"context": review_bot_wait.CONTEXT, "state": "success", "created_at": "2026-12-07T12:00:00Z"},
        ]
        self.assertTrue(held_too_long(statuses, [], LIMIT, at("14:10:00")))
        self.assertFalse(review_bot_wait.held_within_limit(statuses, [], LIMIT, at("14:10:00")))


class Select(unittest.TestCase):
    """CodeRabbit on #1965: every open PR is read, and the matrix limit counts the selected ones."""

    def run_select(self, count, held, bot_held=(), which="held"):
        def fake_gh(*args):
            path = args[-1]
            if "/pulls?" in path:
                prs = [{"number": n, "head": {"sha": f"{n:040x}"}} for n in range(1, count + 1)]
                return json.dumps([prs[i : i + 100] for i in range(0, len(prs), 100)])
            if "/statuses" in path:
                n = int(path.split("/commits/")[1].split("/")[0], 16)
                state = "pending" if n in held else "success"
                description = "Waiting for the review bots until 13:00 UTC" if n in bot_held else ""
                return json.dumps(
                    [
                        {
                            "context": review_bot_wait.CONTEXT,
                            "state": state,
                            "description": description,
                            "created_at": "2026-12-07T12:00:00Z",
                        }
                    ]
                )
            return json.dumps([{"check_runs": []}])

        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "out"
            with (
                mock.patch.object(review_bot_wait, "gh", fake_gh),
                mock.patch.dict("os.environ", {"GITHUB_OUTPUT": str(output)}),
                redirect_stdout(io.StringIO()),
            ):
                args = review_bot_wait.main.__globals__["argparse"].Namespace(repo="o/r", limit_minutes=60, which=which)
                code = review_bot_wait.select(args, at("14:00:00"))
            return code, (output.read_text(encoding="utf-8") if output.exists() else "")

    def test_a_held_pr_past_the_257th_is_selected(self):
        code, written = self.run_select(300, {299})
        self.assertEqual(code, 0)
        self.assertIn('numbers=["299"]', written)

    def test_expired_bot_hold_keeps_its_head_for_the_periodic_deadline_writer(self):
        code, written = self.run_select(2, {1, 2}, bot_held={1})
        self.assertEqual(code, 0)
        self.assertIn('numbers=["2"]', written)
        self.assertIn(f'held_heads=[{{"number":"1","sha":"{1:040x}"}}]', written)

    def test_daily_refresh_leaves_expired_bot_holds_for_the_deadline_writer(self):
        code, written = self.run_select(2, {1, 2}, bot_held={1}, which="unheld")
        self.assertEqual(code, 0)
        self.assertIn('numbers=["2"]', written)


class Fallback(unittest.TestCase):
    pending = [{"context": review_bot_wait.CONTEXT, "state": "pending", "created_at": "2026-12-07T13:20:00Z"}]

    def test_refreshing_every_pr_leaves_out_the_ones_still_held(self):
        # Cursor Bugbot on #1965: the daily refresh published a verdict over a hold.
        self.assertTrue(review_bot_wait.held_within_limit(self.pending, head_1926("13:30:00"), LIMIT, at("13:30:00")))
        self.assertFalse(review_bot_wait.held_within_limit(self.pending, head_1926("13:30:00"), LIMIT, at("14:19:00")))
        settled = [{"context": review_bot_wait.CONTEXT, "state": "success", "created_at": "2026-12-07T13:34:00Z"}]
        self.assertFalse(review_bot_wait.held_within_limit(settled, head_1926("13:40:00"), LIMIT, at("13:40:00")))

    def test_a_pending_status_past_the_limit_is_selected(self):
        self.assertTrue(held_too_long(self.pending, head_1926("13:30:00"), LIMIT, at("14:19:00")))

    def test_a_pending_status_inside_the_limit_or_a_settled_one_is_not(self):
        self.assertFalse(held_too_long(self.pending, head_1926("13:30:00"), LIMIT, at("14:18:00")))
        settled = [{"context": review_bot_wait.CONTEXT, "state": "success"}] + self.pending
        self.assertFalse(held_too_long(settled, head_1926("13:40:00"), LIMIT, at("13:40:00")))


class Decide(unittest.TestCase):
    def run_decide(self, runs, head, post_fails=False, pr="42", sha="a" * 40, read_fails=False):
        calls = []

        def fake_gh(*args):
            calls.append(args)
            path = args[-1] if args[0] == "api" else ""
            if read_fails and "-X" not in args:
                raise subprocess.CalledProcessError(1, "gh", stderr="HTTP 502")
            if "-X" in args:
                if post_fails:
                    raise subprocess.CalledProcessError(1, "gh", stderr="Resource not accessible by integration")
                return "{}"
            pr = {"number": 42, "state": "open", "base": {"ref": "main"}, "head": {"sha": head}}
            if path.endswith("/pulls/42"):
                return json.dumps(pr)
            if path.endswith("/pulls"):
                return json.dumps([pr])
            return json.dumps(
                [
                    {
                        "check_runs": [
                            {
                                "app": {"slug": r.app},
                                "status": r.status,
                                "started_at": r.started_at.isoformat().replace("+00:00", "Z"),
                            }
                            for r in runs
                        ]
                    }
                ]
            )

        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "out"
            with (
                mock.patch.object(review_bot_wait, "gh", fake_gh),
                mock.patch.dict("os.environ", {"GITHUB_OUTPUT": str(output)}),
                redirect_stdout(io.StringIO()),
            ):
                args = review_bot_wait.main.__globals__["argparse"].Namespace(
                    repo="o/r",
                    bots=["coderabbitai=60", "cursor=5"],
                    limit_minutes=60,
                    pr=pr,
                    sha=sha,
                    declined_marks="",
                )
                review_bot_wait.decide(args, at("13:10:00"))
            lines = output.read_text(encoding="utf-8").split()
            return next(line for line in lines if line.startswith("evaluate=")), calls

    def test_waiting_posts_pending_and_skips_the_evaluation(self):
        evaluate, calls = self.run_decide(head_1937("13:10:00"), "a" * 40)
        self.assertEqual(evaluate, "evaluate=false")
        posted = [call for call in calls if "-X" in call]
        self.assertEqual(len(posted), 1)
        self.assertIn("state=pending", posted[0])
        self.assertIn(f"context={review_bot_wait.CONTEXT}", posted[0])

    def test_a_check_run_without_a_pr_finds_the_pr_by_its_head(self):
        # Cursor Bugbot on #1965: a bot's check_run often lists no PR.
        evaluate, calls = self.run_decide(head_1937("13:10:00"), "a" * 40, pr="")
        self.assertEqual(evaluate, "evaluate=false")
        self.assertIn(("api", f"repos/o/r/commits/{'a' * 40}/pulls"), calls)
        self.assertEqual(len([call for call in calls if "-X" in call]), 1)

    def test_the_recheck_holds_the_current_head(self):
        # CodeRabbit on #1965: an evaluation let through for head A can publish on head B.
        evaluate, calls = self.run_decide(head_1937("13:10:00"), "b" * 40, sha="")
        self.assertEqual(evaluate, "evaluate=false")
        posted = [call for call in calls if "-X" in call]
        self.assertEqual([call[3] for call in posted], [f"repos/o/r/statuses/{'b' * 40}"])

    def test_a_failed_read_falls_back_to_evaluating_the_named_pr(self):
        # CodeRabbit on #1965: a failed read must not leave the head without the status.
        self.assertEqual(self.run_decide([], "a" * 40, read_fails=True)[0], "evaluate=true")
        self.assertEqual(self.run_decide([], "a" * 40, read_fails=True, pr="")[0], "evaluate=false")

    def test_an_old_head_is_left_to_its_own_events(self):
        evaluate, calls = self.run_decide(head_1937("13:10:00"), "b" * 40)
        self.assertEqual(evaluate, "evaluate=false")
        self.assertFalse([call for call in calls if "-X" in call])

    def test_a_pending_status_that_cannot_be_posted_falls_back_to_evaluating(self):
        evaluate, _ = self.run_decide(head_1937("13:10:00"), "a" * 40, post_fails=True)
        self.assertEqual(evaluate, "evaluate=true")


class HeldHeadDeadline(unittest.TestCase):
    head = "48d3b3b9e31e3028788c2c01883a95dd653a8862"

    def setUp(self):
        self.current_head = self.head
        self.status = {
            "context": review_bot_wait.CONTEXT,
            "state": "pending",
            "created_at": "2026-12-11T06:31:31Z",
            "description": "Waiting for the review bots until 07:31 UTC (waiting for cursor)",
        }
        self.runs = [
            {"app": {"slug": "github-actions"}, "status": "in_progress", "started_at": "2026-12-11T06:31:25Z"},
            {
                "app": {"slug": "coderabbitai"},
                "status": "completed",
                "conclusion": "skipped",
                "started_at": "2026-12-11T06:31:29Z",
            },
        ]
        self.comments = []
        self.previous_statuses = []
        self.after_sleep = None

    def github(self, *args):
        path = args[-1]
        if path == "repos/o/r/pulls/2396":
            return json.dumps(
                {"number": 2396, "state": "open", "base": {"ref": "main"}, "head": {"sha": self.current_head}}
            )
        if path == f"repos/o/r/commits/{self.head}/statuses?per_page=100":
            return json.dumps([self.status, *self.previous_statuses])
        if path == f"repos/o/r/commits/{self.head}/check-runs?per_page=100":
            return json.dumps([{"check_runs": self.runs}])
        if path == "repos/o/r/issues/2396/comments?per_page=100":
            return json.dumps([self.comments])
        raise AssertionError(f"Unexpected GitHub call: {args}")

    def recheck(self, time, *options):
        now = datetime.fromisoformat(f"2026-12-11T{time}+00:00")
        sleeps = []

        def sleep(seconds):
            nonlocal now
            sleeps.append(seconds)
            now += timedelta(seconds=seconds)
            if self.after_sleep:
                self.after_sleep()

        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "out"
            with (
                mock.patch.object(review_bot_wait, "gh", self.github),
                mock.patch.object(review_bot_wait, "datetime", wraps=datetime) as clock,
                mock.patch.object(review_bot_wait, "sleep", sleep),
                mock.patch.dict("os.environ", {"GITHUB_OUTPUT": str(output)}),
                redirect_stdout(io.StringIO()),
            ):
                clock.now.side_effect = lambda _: now
                result = review_bot_wait.main(
                    [
                        "--repo",
                        "o/r",
                        "--bots",
                        "coderabbitai=60",
                        "cursor=5",
                        "--limit-minutes",
                        "60",
                        "--declined-marks",
                        "coderabbitai\tpaused automatic reviews",
                        "recheck",
                        "--pr",
                        "2396",
                        "--sha",
                        self.head,
                        *options,
                    ]
                )
            self.assertEqual(result, 0)
            return output.read_text(encoding="utf-8").strip(), sleeps

    def test_2396_wakes_when_the_cursor_start_window_ends_without_an_event(self):
        self.assertEqual(self.recheck("06:31:40", "--wait"), ("evaluate=true", [285.0]))

    def test_check_during_the_start_window_keeps_waiting(self):
        self.assertEqual(self.recheck("06:36:24"), ("evaluate=false", []))

    def test_coderabbit_pause_notice_alone_ends_its_wait(self):
        self.runs.pop()
        self.comments = [
            coderabbit("CodeRabbit paused automatic reviews for this PR after reaching the reviewed commit limit.")
        ]
        self.comments[0]["created_at"] = "2026-12-11T06:31:28Z"
        self.assertEqual(self.recheck("06:36:25"), ("evaluate=true", []))

    def test_a_push_while_waiting_cannot_release_the_new_head(self):
        self.after_sleep = lambda: setattr(self, "current_head", "b" * 40)
        self.assertEqual(self.recheck("06:31:40", "--wait"), ("evaluate=false", [285.0]))

    def test_a_temporarily_overwritten_hold_is_evaluated_when_restored(self):
        original_hold = self.status.copy()
        self.previous_statuses = [original_hold]
        self.status = {**self.status, "state": "success", "created_at": "2026-12-11T06:32:00Z"}
        self.after_sleep = lambda: setattr(self, "status", original_hold)
        self.assertEqual(self.recheck("06:32:01", "--wait"), ("evaluate=true", [264.0]))

    def test_a_late_cursor_run_defers_the_locked_recheck_to_the_original_limit(self):
        self.assertEqual(self.recheck("06:36:25", "--wait"), ("evaluate=true", []))
        self.runs.append({"app": {"slug": "cursor"}, "status": "in_progress", "started_at": "2026-12-11T06:36:26Z"})
        self.assertEqual(self.recheck("06:36:27"), ("evaluate=false", []))
        self.runs[-1]["status"] = "completed"
        self.assertEqual(self.recheck("07:31:24", "--wait-until-limit"), ("evaluate=true", [1.0]))

    def test_restored_hold_and_late_check_run_keep_the_first_holds_limit(self):
        self.previous_statuses = [
            {**self.status, "state": "success", "created_at": "2026-12-11T06:32:00Z"},
            self.status,
        ]
        self.status = {**self.status, "created_at": "2026-12-11T06:33:00Z"}
        self.runs = [{"app": {"slug": "coderabbitai"}, "status": "in_progress", "started_at": "2026-12-11T06:32:30Z"}]
        self.assertEqual(self.recheck("07:31:30", "--wait"), ("evaluate=true", [1.0]))

    def test_a_failed_timed_evaluation_is_not_repeated(self):
        self.status["state"] = "failure"
        self.assertEqual(self.recheck("07:31:25"), ("evaluate=false", []))

    def test_a_missing_check_run_does_not_keep_moving_the_limit(self):
        self.runs.clear()
        self.assertEqual(self.recheck("07:31:30", "--wait"), ("evaluate=true", [1.0]))

    def test_a_still_running_bot_reaches_the_hard_deadline(self):
        self.runs[-1]["status"] = "in_progress"
        self.assertEqual(self.recheck("07:31:24", "--wait"), ("evaluate=true", [1.0]))

    def test_a_failed_read_before_the_deadline_can_recover(self):
        github = self.github
        failed = False

        def read(*args):
            nonlocal failed
            if not failed:
                failed = True
                raise subprocess.CalledProcessError(1, ["gh", *args])
            return github(*args)

        self.github = read
        self.assertEqual(self.recheck("06:36:10", "--wait"), ("evaluate=true", [15.0]))

    def test_persistent_read_errors_are_bounded_and_do_not_publish(self):
        def unavailable(*args):
            raise subprocess.CalledProcessError(1, ["gh", *args])

        self.github = unavailable
        self.assertEqual(self.recheck("06:36:10", "--wait"), ("evaluate=false", [15.0, 15.0]))


def coderabbit(body: str, login: str = "coderabbitai[bot]") -> dict:
    return {"user": {"login": login}, "created_at": "2026-12-11T04:49:38Z", "body": body}


# #2401 issuecomment-7610216711, the only comment the gate still counted on that PR.
PAUSED_NOTICE = (
    "<!-- coderabbit-ai-generated:v1 -->\n\n@j5ik2o CodeRabbit paused automatic reviews for this PR after"
    " reaching the reviewed commit limit. Later commits may go unreviewed while reviews are paused. Comment"
    " `@coderabbitai resume` to resume automatic reviews.\n\n<!-- This is an auto-generated comment by CodeRabbit -->"
)


class PausedNotice(unittest.TestCase):
    SINCE = datetime.fromisoformat("2026-12-11T04:43:14+00:00")

    def marked(self, comment: dict) -> bool:
        marks = review_bot_wait.parse_marks("coderabbitai\tpaused automatic reviews")
        return review_bot_wait.declined_bots([comment], marks, self.SINCE) == frozenset({"coderabbitai"})

    def test_the_paused_notice_is_ignored(self):
        self.assertTrue(self.marked(coderabbit(PAUSED_NOTICE)))

    def test_other_coderabbit_comments_are_not_ignored(self):
        # The heads of #2401's review summary (review 6290716859) and walkthrough (issuecomment-7604883495).
        self.assertFalse(
            self.marked(
                coderabbit(
                    "<!-- coderabbit-ai-generated:v1 -->\n\n<!-- actionable-findings-layout:v1 -->\n\n## Actionable comments\n"
                )
            )
        )
        self.assertFalse(
            self.marked(
                coderabbit(
                    "<!-- coderabbit-ai-generated:v1 -->\n\n<!-- This is an auto-generated comment: summarize by coderabbit.ai -->\n"
                )
            )
        )
        self.assertFalse(
            self.marked(coderabbit("_⚠️ Potential issue_ | _🟠 Major_\n\nReviews are paused here on purpose."))
        )

    def test_the_notice_quoted_by_someone_else_is_not_ignored(self):
        self.assertFalse(self.marked(coderabbit(PAUSED_NOTICE, login="j5ik2o")))


if __name__ == "__main__":
    unittest.main()
