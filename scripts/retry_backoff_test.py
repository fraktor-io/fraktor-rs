#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Unit tests for `scripts/retry_backoff.py` and unified Python backoff callers (#2090)."""

from __future__ import annotations

import subprocess
import sys
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))

import check_ignored_tests  # noqa: E402
import merge_group_sweep  # noqa: E402
import merge_line_github  # noqa: E402
import quint_fsm_timing_mutants  # noqa: E402
import quint_time_margin  # noqa: E402
import review_bot_wait  # noqa: E402
from retry_backoff import (  # noqa: E402
    BackoffPolicy,
    BackoffSchedule,
    cap_to_remaining,
    clamp_delay,
    delay_for_attempt,
    next_step_delay,
    plan_wait,
)


class BackoffMathTests(unittest.TestCase):
    def test_clamp_and_remaining_bounds(self) -> None:
        self.assertEqual(clamp_delay(10.0, 250.0), 10.0)
        self.assertEqual(clamp_delay(300.0, 250.0), 250.0)
        self.assertEqual(clamp_delay(-5.0, 250.0), 0.0)
        self.assertEqual(cap_to_remaining(80.0, None), 80.0)
        self.assertEqual(cap_to_remaining(80.0, 30.0), 30.0)
        self.assertEqual(cap_to_remaining(80.0, 0.0), 0.0)

    def test_exponential_doubling_cap_and_monotonicity(self) -> None:
        delays = [delay_for_attempt(0.01, 0.25, 2.0, attempt) for attempt in range(7)]
        self.assertEqual(delays, [0.01, 0.02, 0.04, 0.08, 0.16, 0.25, 0.25])
        for earlier, later in zip(delays, delays[1:]):
            self.assertLessEqual(earlier, later)
        self.assertEqual(next_step_delay(1.0, 2.0, 2.0), 2.0)
        self.assertEqual(next_step_delay(1.5, 2.0, 2.0), 2.0)
        self.assertEqual(delay_for_attempt(1.0, 10.0, 2.0, 10_000), 10.0)
        self.assertEqual(delay_for_attempt(5.0, 20.0, 1.0, 5), 5.0)
        self.assertEqual(delay_for_attempt(5.0, 20.0, 0.5, 5), 5.0)
        self.assertEqual(delay_for_attempt(50.0, 20.0, 2.0, 0), 20.0)
        max_float = sys.float_info.max
        self.assertEqual(next_step_delay(max_float / 3.0, max_float, 3.0), max_float)
        self.assertEqual(delay_for_attempt(max_float / 3.0, max_float, 3.0, 1), max_float)

    def test_plan_wait_and_schedule_respect_attempt_total_and_remaining_caps(self) -> None:
        policy = BackoffPolicy(initial_delay=1.0, max_delay=4.0, multiplier=2.0, max_attempts=4, max_total_wait=3.5)
        self.assertEqual(plan_wait(policy, 0, 0.0), 1.0)
        self.assertEqual(plan_wait(policy, 1, 1.0), 2.0)
        self.assertEqual(plan_wait(policy, 2, 3.0), 0.5)
        self.assertIsNone(plan_wait(policy, 2, 3.5))
        self.assertIsNone(plan_wait(policy, 3, 0.0))

        schedule = BackoffSchedule(policy)
        self.assertEqual(schedule.next_delay(), 1.0)
        self.assertEqual(schedule.next_delay(), 2.0)
        self.assertEqual(schedule.next_delay(), 0.5)
        self.assertIsNone(schedule.next_delay())
        self.assertEqual(schedule.total_waited, 3.5)
        self.assertEqual(schedule.retries_planned, 3)

        schedule.reset()
        self.assertEqual(schedule.total_waited, 0.0)
        self.assertEqual(schedule.retries_planned, 0)
        self.assertEqual(schedule.next_delay(remaining=0.4), 0.4)

    def test_single_attempt_and_validation(self) -> None:
        self.assertIsNone(plan_wait(BackoffPolicy(1.0, 5.0, 2.0, max_attempts=1), 0))
        with self.assertRaises(ValueError):
            BackoffPolicy(-1.0, 5.0)
        with self.assertRaises(ValueError):
            BackoffPolicy(1.0, 5.0, max_attempts=-1)
        with self.assertRaises(ValueError):
            delay_for_attempt(1.0, 5.0, 2.0, -1)


class UnifiedScriptCallerTests(unittest.TestCase):
    def test_merge_line_retrying_uses_bounded_exponential_backoff(self) -> None:
        sleeps: list[float] = []
        calls = 0

        def flaky(_args: list[str]) -> str:
            nonlocal calls
            calls += 1
            if calls < 4:
                raise RuntimeError("gh api: HTTP 503 Service Unavailable")
            return "ok"

        wrapped = merge_line_github.retrying(flaky, tries=4, wait=2.0, max_wait=5.0, sleep=sleeps.append)
        self.assertEqual(wrapped(["api"]), "ok")
        self.assertEqual(sleeps, [2.0, 4.0, 5.0])

    def test_merge_group_sweep_polls_with_bounded_exponential_backoff(self) -> None:
        running = merge_group_sweep.Run(1, "CI", "merge_group", "in_progress", "gh-readonly-queue/a", "a" * 40, "t")
        done = merge_group_sweep.Run(1, "CI", "merge_group", "completed", "gh-readonly-queue/a", "a" * 40, "t", "cancelled")
        states = iter([running, running, running, done])

        class FakeGh:
            def run(self, _run_id: str) -> merge_group_sweep.Run:
                return next(states)

        sleeps: list[float] = []
        poll = merge_group_sweep.PollConfig(attempts=4, interval=1.0, max_interval=3.0, sleep=sleeps.append)
        final = merge_group_sweep.wait_for_completion(FakeGh(), 1, poll)
        self.assertEqual(final.status, "completed")
        self.assertEqual(sleeps, [1.0, 2.0, 3.0])

    def test_quint_time_margin_job_log_backs_off_exponentially(self) -> None:
        sleeps: list[float] = []
        responses = iter([(202, b"", ""), (202, b"", ""), (200, b"log-body", "")])
        with mock.patch.object(quint_time_margin, "_get", side_effect=lambda *_a: next(responses)):
            body = quint_time_margin.job_log("fraktor-io/fraktor-rs", 42, "tok", sleep=sleeps.append)
        self.assertEqual(body, "log-body")
        self.assertEqual(sleeps, [2.0, 4.0])

    def test_quint_fsm_timing_mutants_wait_for_load_backs_off_and_caps(self) -> None:
        sleeps: list[float] = []
        loads = iter([(99.0, 0.0, 0.0), (99.0, 0.0, 0.0), (99.0, 0.0, 0.0), (99.0, 0.0, 0.0), (1.0, 0.0, 0.0)])
        with mock.patch.object(quint_fsm_timing_mutants.os, "getloadavg", side_effect=lambda: next(loads)):
            quint_fsm_timing_mutants.wait_for_load(sleep=sleeps.append)
        self.assertEqual(sleeps, [2.0, 4.0, 8.0, 16.0])

    def test_check_ignored_tests_retried_uses_exponential_backoff(self) -> None:
        sleeps: list[float] = []
        calls = 0

        def flaky() -> str:
            nonlocal calls
            calls += 1
            if calls < 3:
                raise check_ignored_tests.Indeterminate("transient")
            return "ok"

        self.assertEqual(check_ignored_tests.retried(flaky, sleep=sleeps.append), "ok")
        self.assertEqual(sleeps, [10.0, 20.0])

    def test_merge_line_retrying_retries_timeout_expired(self) -> None:
        sleeps: list[float] = []
        calls = 0

        def slow(_args: list[str]) -> str:
            nonlocal calls
            calls += 1
            if calls == 1:
                raise subprocess.TimeoutExpired(["gh"], 120)
            return "done"

        wrapped = merge_line_github.retrying(slow, tries=3, wait=5.0, sleep=sleeps.append)
        self.assertEqual(wrapped(["api"]), "done")
        self.assertEqual(sleeps, [5.0])

    def test_merge_line_retrying_tries_zero_stops_finitely(self) -> None:
        sleeps: list[float] = []
        calls = 0

        def always_transient(_args: list[str]) -> str:
            nonlocal calls
            calls += 1
            raise RuntimeError("gh api: HTTP 503 Service Unavailable")

        wrapped = merge_line_github.retrying(always_transient, tries=0, wait=2.0, sleep=sleeps.append)
        with self.assertRaises(RuntimeError):
            wrapped(["api"])
        self.assertEqual(calls, 1)
        self.assertEqual(sleeps, [])

    def test_positional_sleep_arguments_remain_compatible(self) -> None:
        line_sleeps: list[float] = []
        calls = 0

        def flaky(_args: list[str]) -> str:
            nonlocal calls
            calls += 1
            if calls < 3:
                raise RuntimeError("gh api: HTTP 502 Bad Gateway")
            return "ok"

        wrapped = merge_line_github.retrying(flaky, 3, 2.0, line_sleeps.append)
        self.assertEqual(wrapped(["api"]), "ok")
        self.assertEqual(line_sleeps, [2.0, 4.0])

        running = merge_group_sweep.Run(1, "CI", "merge_group", "in_progress", "gh-readonly-queue/a", "a" * 40, "t")
        done = merge_group_sweep.Run(1, "CI", "merge_group", "completed", "gh-readonly-queue/a", "a" * 40, "t", "cancelled")
        states = iter([running, running, done])

        class FakeGh:
            def run(self, _run_id: str) -> merge_group_sweep.Run:
                return next(states)

        sweep_sleeps: list[float] = []
        poll = merge_group_sweep.PollConfig(3, 1.0, sweep_sleeps.append)
        final = merge_group_sweep.wait_for_completion(FakeGh(), 1, poll)
        self.assertEqual(final.status, "completed")
        self.assertEqual(sweep_sleeps, [1.0, 2.0])

    def test_review_bot_wait_recheck_uses_shared_backoff_for_normal_polling(self) -> None:
        from argparse import Namespace
        from datetime import datetime, timedelta, timezone

        now = datetime(2026, 12, 11, 6, 30, 0, tzinfo=timezone.utc)
        deadline = now + timedelta(seconds=650)
        sleeps: list[float] = []

        def fake_sleep(seconds: float) -> None:
            nonlocal now
            sleeps.append(seconds)
            now += timedelta(seconds=seconds)

        def fake_held_head(_args: Namespace, current: datetime) -> tuple[bool, review_bot_wait.Verdict]:
            waiting = current < deadline
            return True, review_bot_wait.Verdict(waiting, "waiting", deadline, deadline)

        args = Namespace(repo="o/r", pr="42", sha="a" * 40, wait=True, wait_until_limit=False)
        with (
            mock.patch.object(review_bot_wait, "held_head", side_effect=fake_held_head),
            mock.patch.object(review_bot_wait, "sleep", side_effect=fake_sleep),
            mock.patch.object(review_bot_wait, "write_output"),
            mock.patch.object(review_bot_wait, "datetime", wraps=datetime) as clock,
        ):
            clock.now.side_effect = lambda _tz=None: now
            self.assertEqual(review_bot_wait.recheck(args), 0)
        self.assertEqual(sleeps, [300.0, 300.0, 50.0])


if __name__ == "__main__":
    unittest.main()
