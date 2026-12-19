#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Tests of the merge line (#569, #584): the decision and its GitHub adaptor, without network."""

from __future__ import annotations

import contextlib
import datetime as dt
import io as text_io
import json
import sys
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
import merge_line_github as io  # noqa: E402
from merge_line import (
    CONFLICTING,
    FAILURE,
    PARALLEL,
    PENDING,
    SERIAL,
    SUCCESS,
    Action,
    Pull,
    base_candidates,
    decide,
    overlaps,
)  # noqa: E402


def pr(n: int, **kw) -> Pull:
    fields = {"head": f"{n:040d}", "created_at": f"2026-12-15T00:{n:02d}:00Z", "checks": SUCCESS, "current": True}
    fields.update(kw)
    return Pull(number=n, **fields)


def acts(*pulls: Pull, stage: int = SERIAL) -> list[tuple[str, int]]:
    return [(a.kind, a.pr) for a in decide(pulls, stage=stage).actions]


def serial(pulls, queued_outside=()):
    return decide(pulls, queued_outside, stage=SERIAL)


class Order(unittest.TestCase):
    def test_bug_prs_come_first_then_the_oldest_created(self):
        decision = serial([pr(3), pr(1), pr(4, bug=True), pr(2, bug=True)])
        self.assertEqual(decision.order, (2, 4, 1, 3))

    def test_a_larger_change_comes_before_an_older_one_of_the_same_kind(self):
        decision = serial([pr(1, lines=10), pr(2, lines=900), pr(3, lines=900), pr(4, bug=True, lines=1)])
        self.assertEqual(decision.order, (4, 2, 3, 1))

    def test_a_bug_pr_takes_the_head(self):
        self.assertEqual(acts(pr(1), pr(9, bug=True)), [("arm", 9)])


class AutoMerge(unittest.TestCase):
    def test_only_the_head_gets_auto_merge_pinned_to_its_head_commit(self):
        self.assertEqual(serial([pr(1), pr(2), pr(3)]).actions, (Action("arm", 1, f"{1:040d}"),))

    def test_no_auto_merge_while_the_merge_queue_holds_a_pr(self):
        decision = serial([pr(1, in_queue=True), pr(2)])
        self.assertEqual(decision.actions, ())
        self.assertIn("#1", decision.waits[0])

    def test_a_head_that_already_carries_auto_merge_is_not_armed_again(self):
        self.assertEqual(acts(pr(1, auto_merge=True), pr(2)), [])

    def test_a_pr_github_has_not_judged_mergeable_is_passed_over(self):
        decision = serial([pr(1, mergeable="UNKNOWN"), pr(2)])
        self.assertEqual([(a.kind, a.pr) for a in decision.actions], [("arm", 2)])
        self.assertIn("#1 waits: GitHub reports it UNKNOWN/CLEAN", decision.waits)

    def test_a_pr_blocked_by_anything_else_is_passed_over(self):
        decision = serial([pr(1, merge_state="BLOCKED"), pr(2, merge_state="BLOCKED")])
        self.assertEqual(decision.actions, ())
        self.assertIn("#1 waits: GitHub reports it MERGEABLE/BLOCKED", decision.waits)

    def test_an_empty_line_does_nothing(self):
        self.assertEqual(serial([]).actions, ())


class Skips(unittest.TestCase):
    def test_a_pr_with_the_merge_hold_label_is_neither_armed_nor_updated(self):
        self.assertEqual(acts(pr(1, hold=True), pr(2, hold=True, current=False), pr(3)), [("arm", 3)])

    def test_a_pr_with_unresolved_threads_is_skipped(self):
        self.assertEqual(acts(pr(1, unresolved=2), pr(2)), [("arm", 2)])

    def test_a_red_pr_is_skipped(self):
        self.assertEqual(acts(pr(1, checks=FAILURE), pr(2)), [("arm", 2)])

    def test_a_conflicting_pr_is_skipped(self):
        self.assertEqual(acts(pr(1, mergeable=CONFLICTING), pr(2)), [("arm", 2)])

    def test_a_pending_head_is_skipped_and_the_next_green_current_pr_is_armed(self):
        decision = serial([pr(1, checks=PENDING), pr(2)])
        self.assertEqual(decision.actions, (Action("arm", 2, f"{2:040d}"),))
        self.assertIn("#1 skipped: required checks are pending", decision.waits)


class UpdateBranch(unittest.TestCase):
    def test_the_head_and_the_next_behind_main_are_updated_at_most_two(self):
        self.assertEqual(
            acts(pr(1, current=False), pr(2, current=False), pr(3, current=False)),
            [("update_branch", 1), ("update_branch", 2)],
        )

    def test_only_green_prs_behind_main_are_updated(self):
        self.assertEqual(acts(pr(1, current=False), pr(2, checks=PENDING, current=False)), [("update_branch", 1)])

    def test_the_first_two_green_prs_behind_main_are_updated_even_while_another_is_armed(self):
        pulls = [
            pr(1, current=False),
            pr(2, auto_merge=True),
            pr(3, checks=PENDING),
            pr(4, current=False),
            pr(5, current=False),
        ]
        self.assertEqual(acts(*pulls), [("update_branch", 1), ("update_branch", 4)])
        self.assertEqual(
            acts(pr(1, current=False), pr(2), pr(3, current=False)),
            [("arm", 2), ("update_branch", 1), ("update_branch", 3)],
        )

    def test_when_the_first_ready_pr_already_carries_auto_merge_no_other_pr_is_armed(self):
        decision = serial([pr(1, auto_merge=True, armed_at="2026-12-15T07:00:00Z"), pr(2)])
        self.assertEqual(decision.actions, ())
        self.assertIn("#1 already carries auto-merge (since 2026-12-15T07:00:00Z)", decision.waits)

    def test_nothing_is_updated_while_the_merge_queue_holds_a_pr(self):
        self.assertEqual(acts(pr(1, in_queue=True), pr(2, current=False)), [])


class BaseCandidates(unittest.TestCase):
    def test_main_is_compared_only_for_green_prs_no_one_has_to_act_on(self):
        self.assertEqual(
            base_candidates([pr(1, unresolved=1), pr(2), pr(3, checks=PENDING), pr(4, hold=True), pr(5)], stage=SERIAL),
            [2, 5],
        )
        self.assertEqual(base_candidates([pr(1, in_queue=True), pr(2)], stage=SERIAL), [])
        self.assertEqual(base_candidates([pr(1), pr(2, checks=PENDING)], stage=PARALLEL), [])
        self.assertEqual(base_candidates([pr(1), pr(2, checks=PENDING)], stage=PARALLEL, queue_enabled=False), [1])


class Parallel(unittest.TestCase):
    """Stage 2 (#584), the default: the merge group runs the checks, so every ready PR is armed."""

    def test_by_default_every_eligible_pr_is_armed_in_line_order_pinned_to_its_head(self):
        self.assertEqual(
            decide([pr(3), pr(1, lines=50), pr(2, bug=True)]).actions,
            tuple(Action("arm", n, f"{n:040d}") for n in (2, 1, 3)),
        )

    def test_hold_red_pending_conflicting_and_unresolved_prs_are_skipped(self):
        decision = decide(
            [
                pr(1, hold=True),
                pr(2, checks=FAILURE),
                pr(3, checks=PENDING),
                pr(4, mergeable=CONFLICTING),
                pr(5, unresolved=1),
                pr(6),
                pr(7),
            ]
        )
        self.assertEqual([(a.kind, a.pr) for a in decision.actions], [("arm", 6), ("arm", 7), ("comment_conflict", 4)])
        for n in range(1, 6):
            self.assertTrue(any(w.startswith(f"#{n} skipped") for w in decision.waits), n)

    def test_a_green_mergeable_pr_behind_main_is_armed_because_its_merge_group_tests_it_on_main(self):
        self.assertEqual(acts(pr(1, current=False), stage=PARALLEL), [("arm", 1)])

    def test_a_pr_behind_main_is_not_armed_when_the_merge_queue_is_disabled(self):
        decision = decide([pr(1), pr(2, current=False)], queue_enabled=False)
        self.assertEqual([(a.kind, a.pr) for a in decision.actions], [("arm", 1)])
        self.assertIn("#2 skipped: behind main and the merge queue is disabled", decision.waits)
        behind = decide([pr(1, current=False)], queue_enabled=False)
        self.assertEqual(behind.actions, ())
        self.assertIn("#1 skipped: behind main and the merge queue is disabled", behind.waits)

    def test_an_old_ejection_is_not_used_when_the_merge_queue_is_disabled(self):
        pulls = [pr(1, current=False, ejected_at="2026-12-15T08:00:00Z", ejected_label=True)]
        decision = decide(pulls, queue_enabled=False)
        self.assertEqual([(a.kind, a.pr) for a in decision.actions], [("unlabel_ejected", 1)])
        self.assertIn("#1 skipped: behind main and the merge queue is disabled", decision.waits)
        armed = decide([pr(1, ejected_at="2026-12-15T08:00:00Z", ejected_label=True)], queue_enabled=False)
        self.assertEqual([(a.kind, a.pr) for a in armed.actions], [("arm", 1), ("unlabel_ejected", 1)])

    def test_a_pr_not_ready_on_github_is_not_armed(self):
        pulls = [pr(2, mergeable="UNKNOWN"), pr(3, merge_state="BLOCKED"), pr(4)]
        self.assertEqual(acts(*pulls, stage=PARALLEL), [("arm", 4)])

    def test_a_pr_that_already_carries_auto_merge_is_not_armed_again_and_does_not_stop_the_rest(self):
        self.assertEqual(acts(pr(1, auto_merge=True), pr(2), stage=PARALLEL), [("arm", 2)])

    def test_a_non_empty_merge_queue_does_not_stop_the_line(self):
        decision = decide([pr(1, in_queue=True, auto_merge=True), pr(2), pr(3, current=False)], (9,))
        self.assertEqual([(a.kind, a.pr) for a in decision.actions], [("arm", 2), ("arm", 3)])
        self.assertIn("#1 is in the merge queue", decision.waits)

    def test_no_branch_is_updated(self):
        pulls = [pr(1, in_queue=True, current=False), pr(2, current=False), pr(3, current=False, merge_state="BLOCKED")]
        self.assertEqual(acts(*pulls, stage=PARALLEL), [("arm", 2)])

    def test_no_pr_is_compared_with_main(self):
        self.assertEqual(base_candidates([pr(1, in_queue=True), pr(2), pr(3, checks=PENDING)], (9,)), [])

    def test_a_conflicting_pr_is_skipped_and_its_owner_told_once_per_head(self):
        decision = decide([pr(1, mergeable=CONFLICTING, current=False), pr(2)])
        self.assertEqual([(a.kind, a.pr) for a in decision.actions], [("arm", 2), ("comment_conflict", 1)])
        self.assertIn("#1 skipped: conflicts with main", decision.waits)
        self.assertEqual(acts(pr(1, mergeable=CONFLICTING, conflict_noted=True), stage=PARALLEL), [])

    def test_stage_1_neither_comments_on_a_conflict_nor_arms_a_pr_behind_main(self):
        self.assertEqual(acts(pr(1, mergeable=CONFLICTING), pr(2, current=False)), [("update_branch", 2)])


class Overlaps(unittest.TestCase):
    def test_each_pair_of_armed_prs_lists_the_paths_both_touch(self):
        files = {3: ["a.rs", "b.rs"], 1: ["b.rs", "a.rs", "c.rs"], 2: ["d.rs"], 4: ["c.rs"]}
        self.assertEqual(overlaps(files), [(1, 3, ("a.rs", "b.rs")), (1, 4, ("c.rs",))])


class Ejection(unittest.TestCase):
    """Stage 2: a head the merge queue removed with a failure is not armed again until a new push."""

    EJECTED_AT = "2026-12-15T08:00:00Z"

    def test_an_ejected_head_is_skipped_with_its_reason_and_labelled(self):
        decision = decide([pr(1, ejected_at=self.EJECTED_AT), pr(2)])
        self.assertEqual([(a.kind, a.pr) for a in decision.actions], [("arm", 2), ("label_ejected", 1)])
        self.assertIn(
            f"#1 skipped: the merge queue removed this head with a failure at {self.EJECTED_AT}; waits for a new push",
            decision.waits,
        )

    def test_an_ejected_head_that_is_already_labelled_gets_no_action(self):
        self.assertEqual(acts(pr(1, ejected_at=self.EJECTED_AT, ejected_label=True), stage=PARALLEL), [])

    def test_a_new_head_after_an_ejection_is_armed_again_and_loses_the_label(self):
        self.assertEqual(acts(pr(1, ejected_label=True), stage=PARALLEL), [("arm", 1), ("unlabel_ejected", 1)])

    def test_stage_1_is_unaffected(self):
        pulls = [pr(1, ejected_at=self.EJECTED_AT, ejected_label=True), pr(2, ejected_label=True)]
        self.assertEqual(acts(*pulls), [("arm", 1)])
        self.assertEqual(base_candidates(pulls, stage=SERIAL), [1, 2])


class Idempotency(unittest.TestCase):
    def test_the_same_github_state_gives_the_same_decision(self):
        pulls = [pr(1, current=False), pr(2, bug=True, checks=FAILURE), pr(3)]
        self.assertEqual(decide(pulls), decide(list(reversed(pulls))))


REPO = "o/r"


REQUIRED = frozenset({"CI Gate", "Lean Gate"})


def run_check(conclusion="SUCCESS", status="COMPLETED", name="CI Gate"):
    return {"__typename": "CheckRun", "name": name, "status": status, "conclusion": conclusion}


def both_gates(conclusion="SUCCESS", status="COMPLETED"):
    return [
        dict(run_check(conclusion, status), databaseId=1),
        dict(run_check(conclusion, status, name="Lean Gate"), databaseId=2),
    ]


def removed(at, reason="failed_checks"):
    return {"__typename": "RemovedFromMergeQueueEvent", "createdAt": at, "reason": reason}


def committed(oid):
    return {"__typename": "PullRequestCommit", "commit": {"oid": oid}}


def force_pushed(oid):
    return {"__typename": "HeadRefForcePushedEvent", "afterCommit": {"oid": oid}}


def pr_node(n, *, checks=(), labels=(), threads=(), queued=False, auto=False, total=None, timeline=None, ready=()):
    contexts = {
        "totalCount": len(checks) if total is None else total,
        "nodes": [dict(check, id=f"check-{i}") for i, check in enumerate(checks)],
        "pageInfo": {"hasNextPage": False, "endCursor": None},
    }
    return {
        "id": f"PR_{n}",
        "number": n,
        "headRefOid": f"{n:040d}",
        "createdAt": f"2026-12-15T00:{n:02d}:00Z",
        "additions": 30,
        "deletions": 12,
        "mergeable": "MERGEABLE",
        "mergeStateStatus": "CLEAN",
        "isInMergeQueue": queued,
        "autoMergeRequest": {"enabledAt": "2026-12-15T07:00:00Z"} if auto else None,
        "labels": {"totalCount": len(labels), "nodes": [{"name": name} for name in labels]},
        "lastForcePush": {"nodes": []},
        "reviews": {"nodes": []},
        "reviewThreads": {
            "totalCount": len(threads),
            "nodes": [{"id": f"thread-{i}", "isResolved": resolved} for i, resolved in enumerate(threads)],
            "pageInfo": {"hasNextPage": False, "endCursor": None},
        },
        "timelineItems": {"nodes": [committed(f"{n:040d}")] if timeline is None else list(timeline)},
        "ready": {"nodes": list(ready)},
        "commits": {"nodes": [{"commit": {"oid": f"{n:040d}", "statusCheckRollup": {"contexts": contexts}}}]},
    }


def listed(n, draft=False, fork=False, queued=False):
    return {"number": n, "headRefOid": pr(n).head, "isDraft": draft, "isCrossRepository": fork, "isInMergeQueue": queued}


def page(nodes, after=None):
    info = {"hasNextPage": after is not None, "endCursor": after}
    return {"data": {"repository": {"pullRequests": {"pageInfo": info, "nodes": nodes}}}}


class Raw(str):
    """Output that `gh --jq` prints as plain lines, not JSON."""


class FakeGh:
    def __init__(self, routes: dict[str, object]):
        self.routes, self.calls = routes, []

    def __call__(self, args: list[str]) -> str:
        self.calls.append(args)
        line = " ".join(args)
        for key, value in self.routes.items():
            if key in line:
                return value if isinstance(value, Raw) else json.dumps(value)
        return json.dumps({"data": {}})


def status_rule(*contexts):
    checks = [{"context": name, "integration_id": 15368} for name in contexts]
    return {"type": "required_status_checks", "parameters": {"required_status_checks": checks}}


class AdaptorRequiredNames(unittest.TestCase):
    CLASSIC, RULES = f"{REPO}/branches/main", f"{REPO}/rules/branches/main"

    def names(self, classic, rules):
        return io.required_names(FakeGh({self.CLASSIC: classic, self.RULES: rules}), REPO)

    def assert_fails_closed(self, classic, rules):
        with self.assertRaises(RuntimeError):
            self.names(classic, rules)

    def test_classic_protection_alone_names_the_required_checks(self):
        self.assertEqual(self.names(sorted(REQUIRED), [[]]), REQUIRED)

    def test_rulesets_alone_name_the_required_checks(self):
        self.assertEqual(self.names([], [[status_rule(*sorted(REQUIRED))]]), REQUIRED)

    def test_both_sources_count_once_across_rulesets_and_pages(self):
        pages = [
            [{"type": "merge_queue", "parameters": {}}, status_rule("CI Gate", "Lean Gate")],
            [{"type": "pull_request", "parameters": {}}, status_rule("Quint Gate", "CI Gate")],
        ]
        self.assertEqual(self.names(["CI Gate"], pages), {"CI Gate", "Lean Gate", "Quint Gate"})

    def test_no_required_check_in_either_source_fails_closed(self):
        self.assert_fails_closed([], [[]])
        self.assert_fails_closed([], [[{"type": "merge_queue", "parameters": {}}], []])
        self.assert_fails_closed([], [[status_rule()]])

    def test_an_unreadable_source_fails_closed_even_when_the_other_names_checks(self):
        for broken in (self.CLASSIC, self.RULES):
            with self.subTest(broken=broken):
                fake = FakeGh({self.CLASSIC: sorted(REQUIRED), self.RULES: [[status_rule("Quint Gate")]]})

                def run(args, broken=broken, fake=fake):
                    if broken in " ".join(args):
                        raise RuntimeError("gh api: HTTP 403 Resource not accessible by integration")
                    return fake(args)

                with self.assertRaises(RuntimeError):
                    io.required_names(run, REPO)

    def test_a_malformed_answer_fails_closed_instead_of_dropping_checks(self):
        rules = [[status_rule("Quint Gate")]]
        for classic, pages in (
            (None, rules),
            ({"message": "Not Found"}, rules),
            (["CI Gate", 7], rules),
            (["CI Gate"], {"message": "Not Found"}),
            (["CI Gate"], [{"type": "required_status_checks"}]),
            (["CI Gate"], [["required_status_checks"]]),
            (["CI Gate"], [[{"type": "required_status_checks"}]]),
            (["CI Gate"], [[{"type": "required_status_checks", "parameters": {"required_status_checks": "x"}}]]),
            (["CI Gate"], [[status_rule("")]]),
            (["CI Gate"], [[{"type": "required_status_checks", "parameters": {"required_status_checks": [{}]}}]]),
        ):
            with self.subTest(classic=classic, pages=pages):
                self.assert_fails_closed(classic, pages)

    def test_rulesets_are_read_on_every_page(self):
        fake = FakeGh({self.CLASSIC: [], self.RULES: [[status_rule("CI Gate")]]})
        io.required_names(fake, REPO)
        (call,) = [args for args in fake.calls if self.RULES in " ".join(args)]
        self.assertIn("--paginate", call)
        self.assertIn("--slurp", call)


class AdaptorProtectionState(AdaptorRequiredNames):
    def state(self, classic, rules):
        return io.protection_state(FakeGh({self.CLASSIC: classic, self.RULES: rules}), REPO)

    def test_an_active_merge_queue_rule_is_read_alongside_required_checks(self):
        self.assertEqual(
            self.state(["CI Gate"], [[{"type": "merge_queue", "parameters": {}}], [status_rule("Lean Gate")]]),
            ({"CI Gate", "Lean Gate"}, True),
        )
        self.assertEqual(self.state(sorted(REQUIRED), [[]]), (REQUIRED, False))
        self.assertEqual(self.state([], [[status_rule(*sorted(REQUIRED))]]), (REQUIRED, False))

    def test_malformed_rules_still_fail_closed(self):
        with self.assertRaises(RuntimeError):
            self.state(sorted(REQUIRED), [[{"type": "merge_queue"}, "bad"]])


class AdaptorRequiredChecks(unittest.TestCase):
    def test_only_the_required_checks_of_main_count(self):
        checks = [*both_gates(), run_check("FAILURE", name="Optional")]
        self.assertEqual(io.required_checks(checks, REQUIRED), SUCCESS)

    def test_a_failure_wins_over_pending(self):
        checks = [run_check("FAILURE"), run_check(None, "IN_PROGRESS", name="Lean Gate")]
        self.assertEqual(io.required_checks(checks, REQUIRED), FAILURE)

    def test_a_required_check_not_reported_yet_is_pending_even_when_the_others_are_green(self):
        self.assertEqual(io.required_checks([run_check()], REQUIRED), PENDING)

    def test_nothing_reported_or_still_running_is_pending(self):
        self.assertEqual(io.required_checks([], REQUIRED), PENDING)
        self.assertEqual(io.required_checks(both_gates(None, "QUEUED"), REQUIRED), PENDING)
        status = {"__typename": "StatusContext", "context": "Lean Gate", "state": "PENDING"}
        self.assertEqual(io.required_checks([run_check(), status], REQUIRED), PENDING)


def run_at(conclusion, status="COMPLETED", *, started="", completed="", run_id=0):
    check = run_check(conclusion, status)
    check.update(startedAt=started or None, completedAt=completed or None, databaseId=run_id)
    return [check, dict(run_check(name="Lean Gate"), databaseId=3)]


def status_at(state, created):
    return {"__typename": "StatusContext", "context": "CI Gate", "state": state, "createdAt": created}


class AdaptorRerunChecks(unittest.TestCase):
    """After a rerun the rollup keeps the old run next to the new one; only the newest counts."""

    def test_an_old_failure_and_a_new_success_is_success(self):
        old = run_at("FAILURE", started="2026-12-15T06:00:00Z", run_id=1)
        new = run_at("SUCCESS", started="2026-12-15T07:00:00Z", run_id=2)
        self.assertEqual(io.required_checks(new[:1] + old, REQUIRED), SUCCESS)

    def test_an_old_success_and_a_new_failure_is_failure(self):
        old = run_at("SUCCESS", started="2026-12-15T06:00:00Z", run_id=1)
        new = run_at("FAILURE", started="2026-12-15T07:00:00Z", run_id=2)
        self.assertEqual(io.required_checks(old[:1] + new, REQUIRED), FAILURE)

    def test_an_old_cancelled_run_and_a_new_running_one_is_pending(self):
        old = run_at("CANCELLED", started="2026-12-15T06:00:00Z", run_id=1)
        new = run_at(None, "IN_PROGRESS", started="2026-12-15T07:00:00Z", run_id=2)
        self.assertEqual(io.required_checks(new[:1] + old, REQUIRED), PENDING)

    def test_a_queued_rerun_without_any_time_beats_an_old_success_by_its_larger_id(self):
        old = run_at("SUCCESS", started="2026-12-15T06:00:00Z", completed="2026-12-15T06:30:00Z", run_id=1)
        new = run_at(None, "QUEUED", run_id=2)
        self.assertEqual(io.required_checks(old[:1] + new, REQUIRED), PENDING)
        self.assertEqual(io.required_checks(new[:1] + old, REQUIRED), PENDING)

    def test_the_larger_id_decides_and_times_break_a_tie_without_ids(self):
        old = run_at("FAILURE", completed="2026-12-15T06:00:00Z")
        new = run_at("SUCCESS", completed="2026-12-15T07:00:00Z")
        self.assertEqual(io.required_checks(new[:1] + old, REQUIRED), SUCCESS)
        self.assertEqual(
            io.required_checks(run_at("FAILURE", run_id=1)[:1] + run_at("SUCCESS", run_id=2), REQUIRED), SUCCESS
        )
        self.assertEqual(
            io.required_checks(run_at("SUCCESS", run_id=1)[:1] + run_at("FAILURE", run_id=2), REQUIRED), FAILURE
        )

    def test_the_newest_status_context_decides(self):
        lean = run_check(name="Lean Gate")
        old, new = "2026-12-15T06:00:00Z", "2026-12-15T07:00:00Z"
        self.assertEqual(
            io.required_checks([status_at("SUCCESS", new), status_at("FAILURE", old), lean], REQUIRED), SUCCESS
        )
        self.assertEqual(
            io.required_checks([status_at("SUCCESS", old), status_at("ERROR", new), lean], REQUIRED), FAILURE
        )
        self.assertEqual(
            io.required_checks([status_at("PENDING", new), status_at("FAILURE", old), lean], REQUIRED), PENDING
        )



def became_ready(at):
    return {"createdAt": at}


class AdaptorChecksSinceReady(unittest.TestCase):
    """A required check counts only when it started after the PR last became ready (#646).

    A Draft run passes the gates with the heavy checks skipped (#640). The
    ready run's gate is created only when its jobs finish, so until then the
    Draft-time success is the newest check on the head.
    """

    READY = "2026-12-15T07:00:00Z"

    def test_a_draft_time_success_leaves_a_ready_pr_pending(self):
        draft_time = run_at("SUCCESS", started="2026-12-15T06:00:00Z", run_id=1)
        self.assertEqual(io.required_checks(draft_time, REQUIRED, self.READY), PENDING)

    def test_a_gate_started_after_the_pr_became_ready_counts(self):
        def gate(name, started, run_id):
            check = run_check(name=name)
            check.update(startedAt=started, databaseId=run_id)
            return check

        draft_ci, draft_lean = gate("CI Gate", "2026-12-15T06:00:00Z", 1), gate("Lean Gate", "2026-12-15T06:01:00Z", 2)
        ready_ci, ready_lean = gate("CI Gate", "2026-12-15T07:30:00Z", 3), gate("Lean Gate", "2026-12-15T07:31:00Z", 4)
        self.assertEqual(io.required_checks([draft_ci, draft_lean, ready_ci], REQUIRED, self.READY), PENDING)
        self.assertEqual(io.required_checks([draft_ci, draft_lean, ready_ci, ready_lean], REQUIRED, self.READY), SUCCESS)

    def test_a_draft_run_still_going_at_the_ready_event_does_not_count(self):
        # Its gate starts after the ready event, but its suite was created
        # by the Draft-time event, so the skipped-heavy success does not count.
        def gate(name, suite, started, run_id):
            check = run_check(name=name)
            check.update(startedAt=started, databaseId=run_id, checkSuite={"createdAt": suite})
            return check

        late = [
            gate("CI Gate", "2026-12-15T06:50:00Z", "2026-12-15T07:05:00Z", 1),
            gate("Lean Gate", "2026-12-15T06:50:00Z", "2026-12-15T07:06:00Z", 2),
        ]
        self.assertEqual(io.required_checks(late, REQUIRED, self.READY), PENDING)
        ready = [
            gate("CI Gate", "2026-12-15T07:00:01Z", "2026-12-15T07:40:00Z", 3),
            gate("Lean Gate", "2026-12-15T07:00:01Z", "2026-12-15T07:41:00Z", 4),
        ]
        self.assertEqual(io.required_checks(late + ready, REQUIRED, self.READY), SUCCESS)

    def test_a_draft_time_failure_does_not_decide_a_ready_pr(self):
        draft_time = run_at("FAILURE", started="2026-12-15T06:00:00Z", run_id=1)
        self.assertEqual(io.required_checks(draft_time[:1], REQUIRED, self.READY), PENDING)

    def test_a_status_context_from_before_the_ready_event_does_not_count(self):
        lean = run_check(name="Lean Gate")
        lean.update(startedAt="2026-12-15T07:31:00Z")
        old = status_at("SUCCESS", "2026-12-15T06:00:00Z")
        self.assertEqual(io.required_checks([old, lean], REQUIRED, self.READY), PENDING)
        self.assertEqual(
            io.required_checks([status_at("SUCCESS", "2026-12-15T07:10:00Z"), lean], REQUIRED, self.READY), SUCCESS
        )

    def test_a_pr_that_was_never_a_draft_keeps_every_check(self):
        old = run_at("SUCCESS", started="2026-12-15T06:00:00Z", run_id=1)
        self.assertEqual(io.required_checks(old, REQUIRED), SUCCESS)

    def test_the_line_reads_the_ready_time_past_a_hundred_later_timeline_events(self):
        # The ready time has a connection of its own: 150 commits pushed after
        # the PR became ready fill the shared timeline, and the time is still read.
        timeline = [committed(f"{i:040d}") for i in range(150)][-100:]
        checks = run_at("SUCCESS", started="2026-12-15T06:00:00Z", run_id=1)
        p1 = pr_node(1, checks=checks, timeline=timeline, ready=[became_ready(self.READY)])
        fake = FakeGh(
            {
                "pullRequests(states:OPEN": page([listed(1)]),
                "p1:pullRequest": {"data": {"repository": {"p1": p1}}},
                f"{REPO}/branches/main": sorted(REQUIRED),
                f"{REPO}/rules/branches/main": [[]],
            }
        )
        (one,) = io.read_line(fake, REPO).pulls
        self.assertEqual(one.checks, PENDING)
        query = next(" ".join(args) for args in fake.calls if "p1:pullRequest" in " ".join(args))
        self.assertIn("ready:timelineItems(last:1,itemTypes:[READY_FOR_REVIEW_EVENT])", query)
        shared = query[query.index("timelineItems(last:100") :]
        self.assertNotIn("READY_FOR_REVIEW_EVENT", shared[: shared.index("}}}")])


class HeadReview(unittest.TestCase):
    def decision(self, *, at="16:04:59", reviews=(), checks=(), ready=(), threads=()):
        node = pr_node(1, checks=both_gates() + list(checks), threads=threads)
        node["createdAt"] = "2026-12-15T11:16:57Z"
        node["ready"]["nodes"] = [{"createdAt": time} for time in ready]
        node["reviews"]["nodes"] = [
            {"author": {"login": login}, "commit": {"oid": oid}, "submittedAt": "2026-12-15T16:02:00Z"}
            for login, oid in reviews
        ]
        commit = node["commits"]["nodes"][0]["commit"]
        commit["committedDate"] = "2026-12-15T11:07:27Z"
        suite = "2026-12-15T11:16:56Z" if ready else "2026-12-15T16:00:00Z"
        contexts = commit["statusCheckRollup"]["contexts"]["nodes"]
        if ready:
            contexts.append(run_check(name="Draft checks"))
            commit["statusCheckRollup"]["contexts"]["totalCount"] += 1
        contexts[-1 if ready else 0]["checkSuite"] = {"createdAt": suite}
        now = dt.datetime.fromisoformat(f"2026-12-15T{at}+00:00")
        return decide([io.to_pull(node, REQUIRED, now)])

    def test_waits_for_review_even_when_required_checks_pass(self):
        result = self.decision()
        self.assertFalse(result.actions)
        self.assertIn("waiting for CodeRabbit on this head (since 2026-12-15T16:00:00Z)", result.waits[0])

    def test_old_head_and_other_reviewers_do_not_count(self):
        self.assertFalse(self.decision(reviews=[("coderabbitai", "old"), ("other", pr(1).head)]).actions)

    def test_review_of_this_head_allows_arming_but_never_overrides_threads(self):
        reviews = [("coderabbitai", pr(1).head)]
        self.assertEqual(self.decision(reviews=reviews).actions, (Action("arm", 1, pr(1).head),))
        self.assertFalse(self.decision(reviews=reviews, threads=[False]).actions)

    def test_grace_expires_at_fifteen_minutes(self):
        self.assertFalse(self.decision(at="16:14:59").actions)
        self.assertTrue(self.decision(at="16:15:00").actions)

    def test_draft_time_does_not_consume_review_grace(self):
        result = self.decision(ready=["2026-12-15T16:02:46Z"])
        self.assertFalse(result.actions)
        self.assertIn("waiting for CodeRabbit on this head (since 2026-12-15T16:02:46Z)", result.waits[0])

    def check(self, name="CodeRabbit", status="IN_PROGRESS", conclusion=None):
        app = "cursor" if name == "Cursor Bugbot" else "coderabbitai"
        suite = {"app": {"slug": app}, "createdAt": "2026-12-15T16:00:00Z"}
        return dict(run_check(conclusion, status, name), checkSuite=suite)

    def test_active_coderabbit_run_outlasts_grace_even_with_a_review(self):
        for status in ("QUEUED", "IN_PROGRESS"):
            for reviews in ([], [("coderabbitai", pr(1).head)]):
                with self.subTest(status=status, reviews=reviews):
                    result = self.decision(at="16:51:00", checks=[self.check(status=status)], reviews=reviews)
                    self.assertFalse(result.actions)

    def test_hour_cap_arms_and_explains_both_outstanding_checks(self):
        checks = [self.check(), self.check("Cursor Bugbot")]
        self.assertFalse(self.decision(at="16:59:59", checks=checks).actions)
        result = self.decision(at="17:00:00", checks=checks)
        self.assertEqual(result.actions[0].kind, "arm")
        report = io.summary(io.SHADOW, PARALLEL, "", [pr(1)], result, [])
        for reason in ("60-minute", "CodeRabbit", "Cursor Bugbot"):
            self.assertIn(reason, report)
        self.assertFalse(self.decision(at="17:00:00", checks=checks, threads=[False]).actions)

    def test_bugbot_in_progress_blocks_until_any_conclusion(self):
        reviews = [("coderabbitai", pr(1).head)]
        result = self.decision(reviews=reviews, checks=[self.check("Cursor Bugbot")])
        self.assertFalse(result.actions)
        self.assertIn("Cursor Bugbot", result.waits[0])
        done = self.check("Cursor Bugbot", "COMPLETED", "FAILURE")
        self.assertTrue(self.decision(reviews=reviews, checks=[done]).actions)

    def test_absent_bugbot_does_not_block(self):
        self.assertTrue(self.decision(checks=[self.check(status="COMPLETED", conclusion="SUCCESS")]).actions)

    def test_pending_status_rerun_overrides_a_review_on_the_same_commit(self):
        status = {"__typename": "StatusContext", "context": "CodeRabbit", "creator": {"login": "coderabbitai"}}
        reviews = [("coderabbitai", pr(1).head)]
        pending = dict(status, state="PENDING", createdAt="2026-12-15T16:12:00Z")
        done = dict(status, state="SUCCESS", createdAt="2026-12-15T16:36:00Z")
        self.assertFalse(self.decision(at="16:35:00", checks=[pending], reviews=reviews).actions)
        self.assertTrue(self.decision(at="16:37:00", checks=[done, pending], reviews=reviews).actions)

    def test_pending_and_failed_statuses_are_not_absent_after_grace(self):
        status = {"__typename": "StatusContext", "context": "CodeRabbit", "creator": {"login": "coderabbitai"}}
        for state in ("PENDING", "ERROR", "FAILURE"):
            checks = [dict(status, state=state)]
            self.assertFalse(self.decision(at="16:35:00", checks=checks).actions)
            self.assertTrue(self.decision(at="17:00:00", checks=checks).actions)

    def test_force_push_back_to_an_old_head_restarts_both_timers(self):
        for checks in ([], [self.check()]):
            node = pr_node(1, checks=both_gates() + checks)
            node["lastForcePush"]["nodes"] = [{"createdAt": "2026-12-15T18:00:00Z"}]
            now = dt.datetime.fromisoformat("2026-12-15T18:02:00+00:00")
            result = decide([io.to_pull(node, REQUIRED, now)])
            self.assertFalse(result.actions)
            self.assertIn("18:00:00Z", result.waits[0])

    def test_explicit_skip_or_rate_limit_status_counts(self):
        status = {"__typename": "StatusContext", "context": "CodeRabbit", "creator": {"login": "coderabbitai"}}
        for description in ("Review skipped", "Rate limited"):
            self.assertTrue(self.decision(checks=[dict(status, state="ERROR", description=description)]).actions)
        self.assertFalse(self.decision(checks=[dict(status, state="PENDING", description="Review skipped")]).actions)

    def test_completed_check_from_the_app_counts(self):
        check = run_check(name="CodeRabbit")
        check["checkSuite"] = {"app": {"slug": "coderabbitai"}, "createdAt": "2026-12-15T16:00:00Z"}
        for conclusion, title in (("SUCCESS", "Finished"), ("SKIPPED", "Skipped"), ("NEUTRAL", "Rate limited")):
            with self.subTest(title=title):
                self.assertTrue(self.decision(checks=[dict(check, conclusion=conclusion, title=title)]).actions)
        self.assertFalse(self.decision(checks=[dict(check, status="IN_PROGRESS")]).actions)
        self.assertFalse(self.decision(checks=[dict(check, checkSuite=None)]).actions)


class AdaptorReadLine(unittest.TestCase):
    def fake(self, first=None, fork_queued=False):
        nodes = [listed(1), listed(2), listed(3, draft=True), listed(4, fork=True, queued=fork_queued)]
        p1 = first or pr_node(1, checks=both_gates(), labels=["bug"], threads=[True])
        p2 = pr_node(2, checks=both_gates(None, "IN_PROGRESS"), labels=["merge-hold"], auto=True)
        return FakeGh(
            {
                "cursor=c1": page(nodes[2:]),
                "pullRequests(states:OPEN": page(nodes[:2], after="c1"),
                "p1:pullRequest": {"data": {"repository": {"p1": p1, "p2": p2}}},
                f"{REPO}/branches/main": sorted(REQUIRED),
                f"{REPO}/rules/branches/main": [[{"type": "merge_queue", "parameters": {}}]],
                "commits/main": {"sha": "m" * 40},
                "compare/": {"behind_by": 0},
            }
        )

    def bot_line(self, *checks):
        stamp = dt.datetime.now(dt.timezone.utc).isoformat()
        runs = [dict(check, checkSuite={"createdAt": stamp}) for check in checks]
        fake = self.fake(first=pr_node(1, checks=both_gates() + runs))
        for check in runs:
            run_id = check["databaseId"]
            slug = "cursor" if check["name"] == "Cursor Bugbot" else "coderabbitai"
            fake.routes[f"repos/{REPO}/check-runs/{run_id}"] = {
                "id": run_id, "head_sha": pr(1).head, "name": check["name"], "app": {"slug": slug},
            }
        return fake

    def test_restricted_app_selection_is_not_needed_to_arm(self):
        fake = self.bot_line(dict(run_check(name="CodeRabbit"), databaseId=12))

        def restricted(args):
            if "app{" in "".join(" ".join(args).split()):
                raise RuntimeError("organization IP allow list")
            return fake(args)

        self.assertEqual(decide(io.read_line(restricted, REPO).pulls).actions[0].kind, "arm")
        self.assertEqual([a[1] for a in fake.calls if "/check-runs/" in a[1]], ["repos/o/r/check-runs/12"])

    def test_partial_graphql_cannot_apply_even_when_data_looks_complete(self):
        fake = self.fake()
        fake.routes["p1:pullRequest"]["errors"] = [{"message": "organization IP allow list"}]
        with mock.patch.object(io, "gh", fake), mock.patch.object(io, "apply") as apply:
            with self.assertRaises(RuntimeError):
                io.main(["--repo", REPO, "--mode", io.ACT])
            apply.assert_not_called()

    def assert_stops_before_apply(self, fake):
        with mock.patch.object(io, "gh", fake), mock.patch.object(io, "apply") as apply:
            try:
                with self.assertRaises(RuntimeError):
                    io.main(["--repo", REPO, "--mode", io.ACT])
            finally:
                apply.assert_not_called()

    def test_required_rerun_without_id_stops_both_orders(self):
        success = dict(run_check(), databaseId=15)
        rerun = run_check(None, "IN_PROGRESS")
        for pair in ([success, rerun], [rerun, success]):
            with self.subTest(pair=pair):
                self.assert_stops_before_apply(self.fake(first=pr_node(1, checks=pair + both_gates()[1:])))

    def test_conflicting_latest_coderabbit_status_stops_both_orders(self):
        success = dict(status_at("SUCCESS", "2026-12-15T16:00:00Z"), context="CodeRabbit",
                       creator={"login": "coderabbitai"})
        pending = dict(success, state="PENDING")
        for pair in ([success, pending], [pending, success]):
            with self.subTest(pair=pair):
                self.assert_stops_before_apply(self.fake(first=pr_node(1, checks=both_gates() + pair)))

    def test_required_status_tie_stops_both_orders(self):
        success = status_at("SUCCESS", "2026-12-15T16:00:00Z")
        failed = dict(success, state="FAILURE")
        for pair in ([success, failed], [failed, success]):
            with self.subTest(pair=pair):
                self.assert_stops_before_apply(self.fake(first=pr_node(1, checks=pair + both_gates()[1:])))

    def test_coderabbit_error_tie_stops_both_orders(self):
        error = dict(status_at("ERROR", "2026-12-15T16:00:00Z"), context="CodeRabbit",
                     creator={"login": "coderabbitai"}, description="Service unavailable")
        skipped = dict(error, description="Review skipped")
        for pair in ([skipped, error], [error, skipped]):
            with self.subTest(pair=pair):
                self.assert_stops_before_apply(self.fake(first=pr_node(1, checks=both_gates() + pair)))

    def test_newer_success_supersedes_older_required_and_review_conflicts(self):
        success = status_at("SUCCESS", "2026-12-15T16:00:00Z")
        error = dict(success, context="CodeRabbit", creator={"login": "coderabbitai"},
                     state="ERROR", description="Service unavailable")
        older = [success, dict(success, state="FAILURE"), error, dict(error, description="Review skipped")]
        newer = [dict(c, createdAt="2026-12-15T16:01:00Z", state="SUCCESS") for c in (success, error)]
        for checks in (older + newer, newer + older):
            with self.subTest(checks=checks):
                line = io.read_line(self.fake(first=pr_node(1, checks=checks + both_gates()[1:])), REPO)
                self.assertEqual(decide(line.pulls).actions[0].kind, "arm")

    def test_equivalent_latest_descriptions_allow_arming(self):
        skipped = dict(status_at("ERROR", "2026-12-15T16:00:00Z"), context="CodeRabbit",
                       creator={"login": "coderabbitai"}, description="Review skipped")
        checks = both_gates() + [skipped, dict(skipped, description="Rate limited")]
        line = io.read_line(self.fake(first=pr_node(1, checks=checks)), REPO)
        self.assertEqual(decide(line.pulls).actions[0].kind, "arm")

    def test_older_conflict_does_not_override_a_newer_status(self):
        status = dict(status_at("SUCCESS", "2026-12-15T16:00:00Z"), context="CodeRabbit",
                      creator={"login": "coderabbitai"})
        checks = [status, dict(status, state="PENDING"), dict(status, createdAt="2026-12-15T16:01:00Z")]
        line = io.read_line(self.fake(first=pr_node(1, checks=both_gates() + checks)), REPO)
        self.assertEqual(decide(line.pulls).actions[0].kind, "arm")

    def test_null_rollup_on_another_pr_blocks_the_whole_line(self):
        fake = self.fake()
        node = fake.routes["p1:pullRequest"]["data"]["repository"]["p2"]
        node["commits"]["nodes"][0]["commit"]["statusCheckRollup"] = None
        self.assert_stops_before_apply(fake)

    def test_one_identity_lookup_per_review_run_including_older_runs(self):
        fake = self.bot_line(
            dict(run_check(name="CodeRabbit"), databaseId=13),
            dict(run_check(name="Cursor Bugbot"), databaseId=14),
            dict(run_check(name="CodeRabbit"), databaseId=15),
            dict(run_check(name="Cursor Bugbot"), databaseId=16),
        )
        self.assertEqual(decide(io.read_line(fake, REPO).pulls).actions[0].kind, "arm")
        calls = [args[1] for args in fake.calls if "/check-runs/" in args[1]]
        self.assertCountEqual(calls, [f"repos/{REPO}/check-runs/{n}" for n in (13, 14, 15, 16)])

    def test_foreign_review_run_neither_blocks_nor_clears_a_real_review(self):
        for name in ("CodeRabbit", "Cursor Bugbot"):
            other = [dict(run_check(name="CodeRabbit"), databaseId=11)] if name == "Cursor Bugbot" else []
            for foreign_id in (14, 16):
                for running in (True, False):
                    with self.subTest(name=name, foreign_id=foreign_id, running=running):
                        pending = run_check(None, "QUEUED", name)
                        done = run_check(name=name)
                        real = dict(pending if running else done, databaseId=15)
                        foreign = dict(done if running else pending, databaseId=foreign_id)
                        fake = self.bot_line(foreign, real, *other)
                        fake.routes[f"repos/{REPO}/check-runs/{foreign_id}"]["app"] = {"slug": "other-app"}
                        result = decide(io.read_line(fake, REPO).pulls[:1])
                        if running:
                            self.assertFalse(result.actions)
                            self.assertIn(name, result.waits[0])
                        else:
                            self.assertEqual(result.actions[0].kind, "arm")

    def test_missing_or_mismatched_identity_stops_the_whole_line(self):
        for change in (
            {"id": 13}, {"head_sha": pr(2).head}, {"name": "CI Gate"}, {"app": None},
            {"app": {}}, {"app": {"slug": ""}}, {"app": {"slug": " "}}, {"app": {"slug": 3}},
            {"message": "Forbidden"}, {"app": {"slug": "other-app"}, "head_sha": pr(2).head},
        ):
            with self.subTest(change=change):
                fake = self.bot_line(dict(run_check(name="Cursor Bugbot"), databaseId=12))
                fake.routes["repos/o/r/check-runs/12"].update(change)
                self.assert_stops_before_apply(fake)

    def test_missing_run_id_or_suite_time_is_not_absence(self):
        for change in ({"databaseId": None}, {"checkSuite": {}}, {"status": "UNKNOWN"}, {"conclusion": "UNKNOWN"}):
            fake = self.bot_line(dict(run_check(name="Cursor Bugbot"), databaseId=12))
            node = fake.routes["p1:pullRequest"]["data"]["repository"]["p1"]
            node["commits"]["nodes"][0]["commit"]["statusCheckRollup"]["contexts"]["nodes"][-1].update(change)
            with self.subTest(change=change), self.assertRaises(RuntimeError):
                io.read_line(fake, REPO)

    def test_incomplete_or_unknown_check_evidence_stops_actions(self):
        status = dict(status_at("SUCCESS", "2026-12-15T16:00:00Z"), context="CodeRabbit")
        for check in (
            dict(status, creator=None),
            dict(status, creator={"login": "coderabbitai"}, state="UNKNOWN"),
            {"__typename": "Other"},
        ):
            with self.subTest(check=check), self.assertRaises(RuntimeError):
                io.read_line(self.fake(first=pr_node(1, checks=both_gates() + [check])), REPO)
        node = pr_node(1)
        node["commits"]["nodes"][0]["commit"]["statusCheckRollup"] = None
        with self.assertRaises(RuntimeError):
            io.read_line(self.fake(first=node), REPO)

    def test_ambiguous_run_ids_fail_even_with_valid_details(self):
        check = dict(run_check(name="CodeRabbit"), databaseId=12)
        with self.assertRaises(RuntimeError):
            io.read_line(self.bot_line(check, check), REPO)

    def test_newest_verified_run_controls_waiting_for_each_bot(self):
        for name in ("Cursor Bugbot", "CodeRabbit"):
            done = dict(run_check(name=name), databaseId=15)
            running = dict(run_check(None, "QUEUED", name), databaseId=16)
            other = [dict(run_check(name="CodeRabbit"), databaseId=11)] if name == "Cursor Bugbot" else []
            line = io.read_line(self.bot_line(running, done, *other), REPO)
            self.assertIn(name, decide(line.pulls[:1]).waits[0])
            line = io.read_line(self.bot_line(running, dict(done, databaseId=17), *other), REPO)
            self.assertEqual(decide(line.pulls).actions[0].kind, "arm")

    def test_the_line_reads_every_input_of_the_decision_and_skips_drafts_and_forks(self):
        line = io.read_line(self.fake(), REPO, SERIAL)
        (one, two), ids = line.pulls, line.node_ids
        self.assertEqual((one.number, one.bug, one.checks, one.unresolved, one.current), (1, True, SUCCESS, 0, True))
        self.assertEqual((one.mergeable, one.merge_state, one.lines, one.hold), ("MERGEABLE", "CLEAN", 42, False))
        self.assertEqual((two.number, two.checks, two.auto_merge, two.current), (2, PENDING, True, False))
        self.assertEqual((two.armed_at, two.hold), ("2026-12-15T07:00:00Z", True))
        self.assertEqual((ids, line.queued_outside), ({1: "PR_1", 2: "PR_2"}, ()))

    def test_every_page_of_open_prs_is_read_before_filtering(self):
        fake = self.fake()
        io.read_line(fake, REPO)
        lists = [args for args in fake.calls if "pullRequests(states:OPEN" in " ".join(args)]
        self.assertEqual(len(lists), 2)
        self.assertIn("cursor=c1", lists[1])

    def test_a_fork_pr_in_the_merge_queue_stops_the_line_in_stage_1(self):
        fake = self.fake(fork_queued=True)
        line = io.read_line(fake, REPO, SERIAL)
        self.assertEqual(line.queued_outside, (4,))
        self.assertFalse(any("compare/" in " ".join(args) for args in fake.calls))
        decision = decide(line.pulls, line.queued_outside, stage=SERIAL)
        self.assertEqual(decision.actions, ())
        self.assertIn("#4", decision.waits[0])

    def test_a_disabled_merge_queue_reads_main_before_arming(self):
        fake = self.fake()
        fake.routes[f"{REPO}/rules/branches/main"] = [[]]
        fake.routes["compare/"] = {"behind_by": 3}
        line = io.read_line(fake, REPO)
        self.assertFalse(line.queue_enabled)
        self.assertFalse(line.pulls[0].current)
        decision = decide(line.pulls, line.queued_outside, stage=PARALLEL, queue_enabled=line.queue_enabled)
        self.assertEqual(decision.actions, ())
        self.assertIn("#1 skipped: behind main and the merge queue is disabled", decision.waits)
        self.assertTrue(any("compare/" in " ".join(args) for args in fake.calls))

    def test_a_fork_pr_in_the_merge_queue_does_not_stop_the_line_in_stage_2(self):
        fake = self.fake(fork_queued=True)
        line = io.read_line(fake, REPO)
        self.assertEqual(line.queued_outside, (4,))
        self.assertFalse(any("compare/" in " ".join(args) for args in fake.calls))
        self.assertEqual([(a.kind, a.pr) for a in decide(line.pulls, line.queued_outside).actions], [("arm", 1)])

    def test_incomplete_labels_or_review_threads_fail_the_run(self):
        for field in ("labels", "reviewThreads"):
            node = pr_node(1, checks=both_gates())
            node[field]["totalCount"] = 101
            with self.assertRaises(RuntimeError, msg=field):
                io.read_line(self.fake(first=node), REPO)

    def test_every_pr_is_read_in_one_query_and_main_is_compared_only_for_candidates(self):
        fake = self.fake()
        io.read_line(fake, REPO, SERIAL)
        details = [args for args in fake.calls if "p1:pullRequest" in " ".join(args)]
        self.assertEqual(len(details), 1)
        self.assertIn("p2:pullRequest", " ".join(details[0]))
        compares = [args for args in fake.calls if any("compare/" in a for a in args)]
        self.assertEqual(len(compares), 1)
        self.assertIn(f"compare/{'m' * 40}...{1:040d}?per_page=1", compares[0][1])

    def paged_checks(self):
        first = pr_node(1, checks=[run_check(name="Optional")] * 99 + both_gates()[1:], total=108)
        start = first["commits"]["nodes"][0]["commit"]["statusCheckRollup"]["contexts"]
        start["pageInfo"] = {"hasNextPage": True, "endCursor": "next-checks"}
        last = pr_node(1, checks=[run_check(name="Optional")] * 7 + both_gates()[:1], total=108)
        end = last["commits"]["nodes"][0]["commit"]["statusCheckRollup"]["contexts"]
        for i, node in enumerate(end["nodes"], 100):
            node["id"] = f"check-{i}"
        fake = self.fake(first=first)
        fake.routes["cursor=next-checks"] = {"data": {"repository": {"pullRequest": last}}}
        return fake, start, last, end

    def test_all_108_checks_decide_including_last_page_gate_and_rerun(self):
        fake, _, _, end = self.paged_checks()
        self.assertEqual(decide(io.read_line(fake, REPO).pulls).actions[0].kind, "arm")
        end["nodes"][0].update(run_check(None, "IN_PROGRESS"), databaseId=15)
        self.assertFalse(decide(io.read_line(fake, REPO).pulls).actions)

    def test_overall_status_crosses_the_hundred_check_boundary(self):
        first = pr_node(1, checks=both_gates() + [run_check(name="Optional")] * 98)
        start = first["commits"]["nodes"][0]["commit"]["statusCheckRollup"]["contexts"]
        self.assertEqual(decide(io.read_line(self.fake(first=first), REPO).pulls).actions[0].kind, "arm")
        start.update(totalCount=101, pageInfo={"hasNextPage": True, "endCursor": "more-checks"})
        overall = dict(
            status_at("FAILURE", "2026-12-15T16:00:00Z"),
            context="PR readiness",
            id="overall",
            description="#685 Merge conflict, 2 unresolved review threads",
        )
        last = pr_node(1, total=101)
        last["commits"]["nodes"][0]["commit"]["statusCheckRollup"]["contexts"]["nodes"] = [overall]
        first.update(mergeable="CONFLICTING", mergeStateStatus="DIRTY")
        first["reviewThreads"] = pr_node(1, threads=[False, False])["reviewThreads"]
        fake = self.fake(first=first)
        fake.routes["cursor=more-checks"] = {"data": {"repository": {"pullRequest": last}}}
        blocked = io.read_line(fake, REPO).pulls[0]
        self.assertEqual((blocked.checks, blocked.unresolved, blocked.mergeable), (SUCCESS, 2, CONFLICTING))
        self.assertFalse(any(a.kind == "arm" for a in decide([blocked]).actions))
        first.update(mergeable="MERGEABLE", mergeStateStatus="CLEAN")
        first["reviewThreads"] = pr_node(1, threads=[True, True])["reviewThreads"]
        overall.update(state="SUCCESS", description="Ready")
        self.assertEqual(decide(io.read_line(fake, REPO).pulls).actions[0].kind, "arm")
        self.assertEqual(sum("cursor=more-checks" in args for args in fake.calls), 2)

    def paged_threads(self):
        first = pr_node(1, checks=both_gates(), threads=[True] * 100)
        first["reviewThreads"].update(totalCount=101, pageInfo={"hasNextPage": True, "endCursor": "more-threads"})
        last = pr_node(1, threads=[False])
        last["reviewThreads"]["totalCount"] = 101
        last["reviewThreads"]["nodes"][0]["id"] = "thread-100"
        fake = self.fake(first=first)
        fake.routes["cursor=more-threads"] = {"data": {"repository": {"pullRequest": last}}}
        fake.routes["pullRequest(number:1){number headRefOid reviewThreads"] = {
            "data": {"repository": {"pullRequest": first}}
        }
        return fake, last

    def test_reopened_first_thread_and_resolved_last_thread_cannot_appear_clear(self):
        fake, last = self.paged_threads()
        first = fake.routes["p1:pullRequest"]["data"]["repository"]["p1"]
        one = first["reviewThreads"]["nodes"][0]
        final = last["reviewThreads"]["nodes"][0]

        def switch(args):
            if "cursor=more-threads" in args and not final["isResolved"]:
                one["isResolved"] = False
                final["isResolved"] = True
            return fake(args)

        with mock.patch.object(io, "decide", wraps=decide) as choose:
            self.assert_stops_before_apply(switch)
            choose.assert_not_called()
        self.assertEqual(sum("cursor=more-threads" in call for call in fake.calls), 2)
        blocked = io.read_line(fake, REPO)
        self.assertEqual(blocked.pulls[0].unresolved, 1)
        self.assertFalse(decide(blocked.pulls).actions)
        one["isResolved"] = True
        recovered = io.read_line(fake, REPO)
        self.assertEqual(decide(recovered.pulls).actions[0].kind, "arm")

    def test_thread_confirmation_rejects_changed_or_unavailable_evidence(self):
        for problem in ("head", "total", "id", "resolution", "invalid", "partial", "missing"):
            with self.subTest(problem=problem):
                fake, last = self.paged_threads()
                last["reviewThreads"]["nodes"][0]["isResolved"] = True
                calls = 0

                def change(args):
                    nonlocal calls
                    if "cursor=more-threads" in args:
                        calls += 1
                        if calls == 2:
                            threads = last["reviewThreads"]
                            if problem == "head":
                                last["headRefOid"] = pr(2).head
                            elif problem == "total":
                                threads["totalCount"] += 1
                            elif problem == "id":
                                threads["nodes"][0]["id"] = "replacement"
                            elif problem == "resolution":
                                threads["nodes"][0]["isResolved"] = False
                            elif problem == "invalid":
                                threads["nodes"][0]["isResolved"] = 1
                            elif problem == "partial":
                                return json.dumps({"errors": [{"message": "partial"}], "data": {}})
                            else:
                                raise RuntimeError("cannot read confirmation")
                    return fake(args)

                self.assert_stops_before_apply(change)
                self.assertEqual(calls, 2)

    def test_confirmation_checks_middle_pages_and_accepts_reordering(self):
        for changed in (False, True):
            fake, middle = self.paged_threads()
            first = fake.routes["p1:pullRequest"]["data"]["repository"]["p1"]
            first["reviewThreads"]["totalCount"] = 201
            middle["reviewThreads"] = {
                "totalCount": 201,
                "nodes": [{"id": f"thread-{i}", "isResolved": True} for i in range(100, 200)],
                "pageInfo": {"hasNextPage": True, "endCursor": "final-threads"},
            }
            last = pr_node(1, threads=[True])
            last["reviewThreads"]["totalCount"] = 201
            last["reviewThreads"]["nodes"][0]["id"] = "thread-200"
            fake.routes = {"cursor=final-threads": {"data": {"repository": {"pullRequest": last}}}, **fake.routes}

            def reorder(args):
                if "cursor=final-threads" in args:
                    middle["reviewThreads"]["nodes"].reverse()
                    middle["reviewThreads"]["nodes"][0]["isResolved"] = not changed
                return fake(args)

            if changed:
                self.assert_stops_before_apply(reorder)
            else:
                self.assertEqual(decide(io.read_line(reorder, REPO).pulls).actions[0].kind, "arm")
            self.assertEqual(sum("cursor=final-threads" in args for args in fake.calls), 2)

    def test_stable_clear_threads_need_only_one_extra_traversal(self):
        fake, last = self.paged_threads()
        last["reviewThreads"]["nodes"][0]["isResolved"] = True
        result = decide(io.read_line(fake, REPO).pulls)
        self.assertEqual(result.actions[0].kind, "arm")
        self.assertEqual(sum("cursor=more-threads" in call for call in fake.calls), 2)
        self.assertEqual(sum("reviewThreads(" in " ".join(call) for call in fake.calls), 4)

    def test_thread_101_blocks_then_resolves_then_reopens(self):
        fake, last = self.paged_threads()
        for resolved in (False, True, False):
            last["reviewThreads"]["nodes"][0]["isResolved"] = resolved
            line = io.read_line(fake, REPO)
            self.assertEqual(line.pulls[0].unresolved, int(not resolved))
            self.assertEqual(bool(decide(line.pulls).actions), resolved)

    def test_invalid_thread_page_stops_before_apply(self):
        for change in ({"id": "thread-0"}, {"isResolved": None}, {"isResolved": "false"}):
            fake, last = self.paged_threads()
            last["reviewThreads"]["nodes"][0].update(change)
            self.assert_stops_before_apply(fake)
        fake, last = self.paged_threads()
        last["headRefOid"] = pr(2).head
        self.assert_stops_before_apply(fake)

    def test_head_changed_after_listing_stops_before_apply(self):
        fake = self.fake()
        fake.routes["pullRequests(states:OPEN"]["data"]["repository"]["pullRequests"]["nodes"][0]["headRefOid"] = pr(2).head
        self.assert_stops_before_apply(fake)

    def test_incomplete_pages_stop_before_apply(self):
        for change in (
            {"totalCount": 109},
            {"nodes": []},
            {"pageInfo": None},
            {"pageInfo": {"hasNextPage": True, "endCursor": "extra"}},
        ):
            with self.subTest(change=change):
                fake, _, _, end = self.paged_checks()
                end.update(change)
                self.assert_stops_before_apply(fake)

    def test_missing_or_repeated_check_identity_stops_before_apply(self):
        for identity in (None, "check-0", "check-101"):
            fake, _, _, end = self.paged_checks()
            end["nodes"][0]["id"] = identity
            self.assert_stops_before_apply(fake)

    def test_inconsistent_check_continuations_stop_before_apply(self):
        for continuation in (False, True):
            fake, start, _, end = self.paged_checks()
            end["nodes"].pop()
            if continuation:
                end["pageInfo"] = start["pageInfo"]
            self.assert_stops_before_apply(fake)
        for more in (False, True):
            fake, start, _, _ = self.paged_checks()
            start["pageInfo"] = {"hasNextPage": more, "endCursor": None}
            self.assert_stops_before_apply(fake)

    def test_partial_or_stale_next_page_stops_before_apply(self):
        fake, _, _, _ = self.paged_checks()
        fake.routes["cursor=next-checks"]["errors"] = [{"message": "partial"}]
        self.assert_stops_before_apply(fake)
        for change in ({"number": 2}, {"headRefOid": pr(2).head}, {"commits": pr_node(2)["commits"]}):
            fake, _, last, _ = self.paged_checks()
            last.update(change)
            self.assert_stops_before_apply(fake)
        fake, _, last, _ = self.paged_checks()
        last["commits"]["nodes"][0]["commit"]["statusCheckRollup"] = None
        self.assert_stops_before_apply(fake)

    def test_missing_page_info_stops_even_when_count_matches(self):
        first = pr_node(1, checks=both_gates())
        del first["commits"]["nodes"][0]["commit"]["statusCheckRollup"]["contexts"]["pageInfo"]
        self.assert_stops_before_apply(self.fake(first=first))

    def test_no_readable_required_check_fails_the_run(self):
        fake = self.fake()
        fake.routes[f"{REPO}/branches/main"] = None
        with self.assertRaises(RuntimeError):
            io.read_line(fake, REPO)


class AdaptorEjection(unittest.TestCase):
    HEAD, OLD, NEW = f"{1:040d}", "a" * 40, "b" * 40

    def pull(self, **kw):
        return io.to_pull(pr_node(1, checks=both_gates(), **kw), REQUIRED, dt.datetime.now(dt.timezone.utc))

    def test_the_latest_failed_removal_of_the_current_head_marks_it_ejected(self):
        timeline = [
            committed(self.HEAD),
            removed("2026-12-15T04:00:00Z"),
            removed("2026-12-15T06:00:00Z"),
            removed("2026-12-15T07:00:00Z", "manual"),
        ]
        self.assertEqual(self.pull(timeline=timeline).ejected_at, "2026-12-15T06:00:00Z")

    def test_the_same_commit_is_ejected_whatever_ran_on_it_elsewhere_before(self):
        timeline = [committed(self.OLD), force_pushed(self.HEAD), removed("2026-12-15T06:00:00Z")]
        self.assertEqual(self.pull(timeline=timeline).ejected_at, "2026-12-15T06:00:00Z")

    def test_a_new_head_pushed_after_the_removal_clears_it(self):
        for change in (committed(self.HEAD), force_pushed(self.HEAD)):
            timeline = [committed(self.OLD), removed("2026-12-15T06:00:00Z"), change]
            self.assertEqual(self.pull(timeline=timeline).ejected_at, "", change["__typename"])

    def test_a_removal_older_than_every_head_change_in_view_with_another_head_after_it_is_not_this_head(self):
        self.assertEqual(self.pull(timeline=[removed("2026-12-15T06:00:00Z"), committed(self.HEAD)]).ejected_at, "")

    def test_a_removal_with_no_head_change_in_view_ejected_the_current_head(self):
        self.assertEqual(self.pull(timeline=[removed("2026-12-15T06:00:00Z")]).ejected_at, "2026-12-15T06:00:00Z")

    def test_merged_and_manual_removals_are_not_ejections(self):
        timeline = [
            committed(self.HEAD),
            removed("2026-12-15T06:00:00Z", "merged"),
            removed("2026-12-15T06:30:00Z", "manual"),
        ]
        self.assertEqual(self.pull(timeline=timeline).ejected_at, "")

    def test_the_ejected_label_is_read(self):
        self.assertTrue(self.pull(labels=["queue:ejected"]).ejected_label)

    def test_the_label_is_added_and_removed_through_the_issues_api(self):
        fake = FakeGh({})
        io.apply(fake, REPO, {}, (Action("label_ejected", 1, "a" * 40), Action("unlabel_ejected", 2, "b" * 40)))
        add, remove = fake.calls
        self.assertEqual(add[:4], ["api", "-X", "POST", "repos/o/r/issues/1/labels"])
        self.assertIn("labels[]=queue:ejected", add)
        self.assertEqual(remove[:3], ["api", "-X", "DELETE"])
        self.assertEqual(remove[3], "repos/o/r/issues/2/labels/queue:ejected")


class AdaptorConflict(unittest.TestCase):
    def test_every_page_of_comments_is_searched_for_the_marker_of_the_current_head(self):
        head = "c" * 40
        fake = FakeGh({"issues/1/comments": Raw("987\n")})
        self.assertTrue(io.conflict_noted(fake, REPO, 1, head))
        (call,) = fake.calls
        self.assertIn("--paginate", call)
        self.assertIn(f"<!-- merge-line:conflict {head} -->", " ".join(call))
        self.assertFalse(io.conflict_noted(FakeGh({"issues/1/comments": Raw("")}), REPO, 1, head))

    def test_only_conflicting_prs_in_stage_2_have_their_comments_read(self):
        fake = AdaptorReadLine().fake()
        fake.routes["p1:pullRequest"]["data"]["repository"]["p2"]["mergeable"] = "CONFLICTING"
        fake.routes["issues/2/comments"] = Raw("1\n")
        line = io.read_line(fake, REPO)
        self.assertEqual([p.conflict_noted for p in line.pulls], [False, True])
        self.assertEqual(
            [c for c in fake.calls if "comments" in " ".join(c) and "issues/" in " ".join(c)], [fake.calls[-1]]
        )
        serial_fake = AdaptorReadLine().fake()
        serial_fake.routes["p1:pullRequest"]["data"]["repository"]["p2"]["mergeable"] = "CONFLICTING"
        io.read_line(serial_fake, REPO, SERIAL)
        self.assertFalse(any("issues/2/comments" in " ".join(c) for c in serial_fake.calls))

    def test_the_conflict_comment_is_posted_on_the_pr(self):
        fake = FakeGh({})
        io.apply(fake, REPO, {}, (Action("comment_conflict", 1, "a" * 40),))
        (post,) = fake.calls
        self.assertEqual(post[:4], ["api", "-X", "POST", "repos/o/r/issues/1/comments"])
        self.assertIn("body=" + io.conflict_comment("a" * 40), post)


class AdaptorOverlaps(unittest.TestCase):
    def test_the_summary_lists_armed_prs_that_touch_the_same_files(self):
        fake = FakeGh(
            {
                "pullRequests(states:OPEN": page([listed(1), listed(2), listed(3)]),
                "p1:pullRequest": {
                    "data": {
                        "repository": {
                            "p1": pr_node(1, checks=both_gates()),
                            "p2": pr_node(2, checks=both_gates(), auto=True),
                            "p3": pr_node(3, checks=both_gates(), labels=["merge-hold"]),
                        }
                    }
                },
                f"{REPO}/branches/main": sorted(REQUIRED),
                f"{REPO}/rules/branches/main": [[{"type": "merge_queue", "parameters": {}}]],
                "pulls/1/files": Raw("src/a.rs\nsrc/b.rs\n"),
                "pulls/2/files": Raw("src/b.rs\nsrc/c.rs\n"),
                "pulls/3/files": Raw("src/a.rs\n"),
            }
        )
        out = text_io.StringIO()
        with (
            mock.patch.object(io, "gh", fake),
            mock.patch.dict("os.environ", {}, clear=True),
            contextlib.redirect_stdout(out),
        ):
            io.main(["--repo", REPO])
        self.assertIn("- #1 and #2: `src/b.rs`", out.getvalue())
        self.assertNotIn("#3", out.getvalue().split("### Armed PRs touching the same files")[1])
        self.assertFalse(any("pulls/3/files" in " ".join(args) for args in fake.calls))


class AdaptorFiles(unittest.TestCase):
    def test_paths_with_spaces_stay_whole(self):
        fake = FakeGh({"pulls/1/files": Raw("src/a b.rs\n"), "pulls/2/files": Raw("src/a c.rs\n")})
        decision = decide([pr(1), pr(2)])
        files = io.armed_files(fake, REPO, [], decision)
        self.assertEqual(files, {1: ["src/a b.rs"], 2: ["src/a c.rs"]})
        self.assertEqual(overlaps(files), [])


class AdaptorStage(unittest.TestCase):
    def shadow_run(self, *stage: str) -> str:
        fake = AdaptorReadLine().fake(fork_queued=True)
        out = text_io.StringIO()
        with (
            mock.patch.object(io, "gh", fake),
            mock.patch.dict("os.environ", {}, clear=True),
            contextlib.redirect_stdout(out),
        ):
            io.main(["--repo", REPO, *stage])
        return out.getvalue()

    def test_the_stage_flag_selects_the_rule_and_defaults_to_stage_2(self):
        self.assertIn("- arm #1 at", self.shadow_run())
        self.assertIn("stage 2", self.shadow_run())
        stage_1 = self.shadow_run("--stage", "1")
        self.assertNotIn("- arm #1 at", stage_1)
        self.assertIn("merge queue holds #4: nothing moves", stage_1)


class AdaptorApply(unittest.TestCase):
    def test_auto_merge_and_update_branch_pin_the_head_commit(self):
        fake = FakeGh({})
        io.apply(fake, REPO, {1: "PR_1"}, (Action("arm", 1, "a" * 40), Action("update_branch", 2, "b" * 40)))
        arm, update = fake.calls
        self.assertIn("head=" + "a" * 40, arm)
        self.assertIn("mergeMethod:SQUASH", " ".join(arm))
        self.assertEqual(update[:4], ["api", "-X", "PUT", "repos/o/r/pulls/2/update-branch"])
        self.assertIn("expected_head_sha=" + "b" * 40, update)

    def test_a_failed_action_does_not_stop_the_others_and_the_run_still_fails(self):
        calls = []

        def stale_first(args):
            calls.append(args)
            if len(calls) == 1:
                raise RuntimeError("gh api: head commit moved")
            return json.dumps({"data": {}})

        actions = (Action("arm", 1, "a" * 40), Action("arm", 2, "b" * 40), Action("update_branch", 3, "c" * 40))
        with self.assertRaisesRegex(RuntimeError, "arm #1"):
            io.apply(stale_first, REPO, {1: "PR_1", 2: "PR_2"}, actions)
        self.assertEqual(len(calls), 3)


class AdaptorRetry(unittest.TestCase):
    def test_a_network_blip_is_retried_and_any_other_error_raises_at_once(self):
        calls = []

        def flaky(args):
            calls.append(args)
            if len(calls) < 3:
                raise RuntimeError("gh api: error connecting to api.github.com")
            return "ok"

        self.assertEqual(io.retrying(flaky, sleep=lambda _: None)(["api"]), "ok")
        calls.clear()

        def broken(args):
            calls.append(args)
            raise RuntimeError("gh api: HTTP 422 Unprocessable Entity")

        with self.assertRaises(RuntimeError):
            io.retrying(broken, sleep=lambda _: None)(["api"])
        self.assertEqual(len(calls), 1)


if __name__ == "__main__":
    unittest.main()
