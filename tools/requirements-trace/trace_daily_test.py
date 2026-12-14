#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""trace_daily.py の試験（#1826）。gh は偽物に差し替える。

uv run --with pyyaml --with gherkin-official==43.1.0 python3 tools/requirements-trace/trace_daily_test.py
"""

import json
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import trace_daily  # noqa: E402
from requirements_trace_test import Fixture  # noqa: E402


NOT_FOUND_STDERR = {
    "issue": "GraphQL: Could not resolve to an issue or pull request with the number of {}. (repository.issue)\n",
    "pr": "GraphQL: Could not resolve to a PullRequest with the number of {}. (repository.pullRequest)\n",
}


class FakeGh:
    def __init__(self, issues=(), states=None, failures=None):
        self.issues = list(issues)
        self.states = states or {}
        self.failures = failures or {}
        self.calls = []

    def __call__(self, *args):
        self.calls.append(args)
        if args[:2] == ("issue", "list"):
            return json.dumps(self.issues)
        if args[0] in ("issue", "pr") and args[1] == "view":
            stderr = self.failures.get((args[0], args[2]))
            if stderr is not None:
                raise subprocess.CalledProcessError(1, ["gh", *args], output="", stderr=stderr)
            return json.dumps({"state": self.states.get((args[0], args[2]), "OPEN")})
        if args[:2] == ("issue", "create"):
            return "https://github.com/o/r/issues/9\n"
        return ""

    def verbs(self):
        return [c[:2] for c in self.calls]


class PublishTests(unittest.TestCase):
    def test_opens_one_issue_with_the_labels_when_none_is_open(self):
        gh = FakeGh(issues=[{"number": 3, "title": trace_daily.ISSUE_TITLE + "（古い題）"}])
        trace_daily.publish(["[gap] x"], gh, "run")
        create = next(c for c in gh.calls if c[:2] == ("issue", "create"))
        self.assertIn("ci", create)
        self.assertIn("# 起票のきっかけ", create[create.index("--body") + 1])

    def test_updates_the_open_issue_instead_of_opening_another(self):
        gh = FakeGh(issues=[{"number": 7, "title": trace_daily.ISSUE_TITLE}])
        self.assertEqual(trace_daily.publish(["[gap] x"], gh, "run"), "#7 を更新した")
        self.assertNotIn(("issue", "create"), gh.verbs())

    def test_closes_the_issue_when_nothing_is_left(self):
        gh = FakeGh(issues=[{"number": 7, "title": trace_daily.ISSUE_TITLE}])
        self.assertEqual(trace_daily.publish([], gh, "run"), "#7 を閉じた")

    def test_does_nothing_when_clean_and_no_issue(self):
        gh = FakeGh()
        self.assertEqual(trace_daily.publish([], gh, "run"), "切れ目は 0 件")
        self.assertEqual(gh.verbs(), [("issue", "list")])


class ClosedReferenceTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.fx = Fixture(Path(self.tmp))

    def tearDown(self):
        shutil.rmtree(self.tmp)

    def test_a_merged_exclusion_and_a_closed_gap_issue_are_reported(self):
        self.fx.write("specs/requirements/trace-exclusions.yaml", "exclusions:\n  - pr: 42\n    reason: r\n")
        gh = FakeGh(states={("pr", "42"): "MERGED", ("issue", "1"): "CLOSED"})
        problems = trace_daily.closed_references(self.fx.root, gh)
        self.assertEqual(len(problems), 2, problems)

    def test_open_references_are_quiet(self):
        self.fx.write("specs/requirements/trace-exclusions.yaml", "exclusions:\n  - pr: 42\n    reason: r\n")
        self.assertEqual(trace_daily.closed_references(self.fx.root, FakeGh()), [])

    def test_a_gap_issue_missing_from_the_repository_is_reported(self):
        gh = FakeGh(failures={("issue", "1"): NOT_FOUND_STDERR["issue"].format(1)})
        problems = trace_daily.closed_references(self.fx.root, gh)
        self.assertEqual(len(problems), 1, problems)
        self.assertIn("#1", problems[0])
        self.assertIn("存在しない", problems[0])

    def test_an_exclusion_pr_missing_from_the_repository_is_reported(self):
        self.fx.write("specs/requirements/trace-exclusions.yaml", "exclusions:\n  - pr: 42\n    reason: r\n")
        gh = FakeGh(failures={("pr", "42"): NOT_FOUND_STDERR["pr"].format(42)})
        problems = trace_daily.closed_references(self.fx.root, gh)
        self.assertEqual(len(problems), 1, problems)
        self.assertIn("#42", problems[0])
        self.assertIn("存在しない", problems[0])

    def test_a_gh_failure_other_than_not_found_still_stops_the_check(self):
        gh = FakeGh(failures={("issue", "1"): "HTTP 401: Bad credentials (https://api.github.com/graphql)\n"})
        with self.assertRaises(subprocess.CalledProcessError):
            trace_daily.closed_references(self.fx.root, gh)

    def test_view_state_treats_only_a_missing_issue_or_pr_as_a_missing_reference(self):
        gh = FakeGh(
            failures={("issue", "1"): NOT_FOUND_STDERR["issue"].format(1), ("pr", "42"): NOT_FOUND_STDERR["pr"].format(42)}
        )
        self.assertIsNone(trace_daily.view_state(gh, "issue", "1"))
        self.assertIsNone(trace_daily.view_state(gh, "pr", "42"))

    def test_view_state_raises_when_the_repository_cannot_be_resolved(self):
        stderr = "GraphQL: Could not resolve to a Repository with the name 'o/r'. (repository)\n"
        for kind, number in (("issue", "1"), ("pr", "42")):
            gh = FakeGh(failures={(kind, number): stderr})
            with self.subTest(kind=kind), self.assertRaises(subprocess.CalledProcessError):
                trace_daily.view_state(gh, kind, number)

    def test_collect_reports_a_hand_edited_snapshot(self):
        path = self.fx.root / "specs/requirements/mini/pekko-snapshot.json"
        snapshot = json.loads(path.read_text(encoding="utf-8"))
        snapshot["files"]["pekko/MiniSpec.scala"]["lines"] = 99
        path.write_text(json.dumps(snapshot))
        problems = trace_daily.collect(self.fx.root, self.fx.pekko, FakeGh())
        self.assertTrue(any("pekko-snapshot.json" in p for p in problems), problems)


if __name__ == "__main__":
    unittest.main()
