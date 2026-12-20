#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""trace_daily.py の試験（#1826）。gh は偽物に差し替える。

uv run --with pyyaml --with gherkin-official==43.1.0 python3 tools/requirements-trace/trace_daily_test.py
"""

import io
import json
import re
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent))

import requirements_trace as rt  # noqa: E402
import trace_daily  # noqa: E402
import trace_render  # noqa: E402
from requirements_trace_test import Fixture  # noqa: E402
from trace_model import Tree  # noqa: E402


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
            failures={
                ("issue", "1"): NOT_FOUND_STDERR["issue"].format(1),
                ("pr", "42"): NOT_FOUND_STDERR["pr"].format(42),
            }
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


PINNED_UPLOAD_ARTIFACT = re.compile(r"^actions/upload-artifact@[0-9a-f]{40}$")
DAILY_WORKFLOW = rt.REPO / ".github" / "workflows" / "requirements-trace-daily.yml"


def daily_workflow_violations(workflow: dict) -> list[str]:
    """Ensure requirements-trace-daily.yml uploads full tables as an artifact and bounds step summary (#2080)."""
    violations: list[str] = []
    if workflow.get("permissions") != {"contents": "read"}:
        violations.append("top-level permissions widened")
    job = (workflow.get("jobs") or {}).get("daily") or {}
    if job.get("permissions") != {"contents": "read", "issues": "write", "pull-requests": "read"}:
        violations.append("daily job permissions widened")
    steps = job.get("steps") or []
    for step in steps:
        script = str((step or {}).get("run") or "")
        if "render --domain" in script and "GITHUB_STEP_SUMMARY" in script:
            violations.append("appends unbounded per-domain render output to GITHUB_STEP_SUMMARY")
    render_steps = [
        step
        for step in steps
        if "requirements_trace.py" in str((step or {}).get("run") or "")
        and "render-all" in str((step or {}).get("run") or "")
        and "--out-dir" in str((step or {}).get("run") or "")
        and "GITHUB_STEP_SUMMARY" in str((step or {}).get("run") or "")
    ]
    if not render_steps:
        violations.append("missing render-all step writing tables to --out-dir and bounded summary")
    upload_steps = [
        step
        for step in steps
        if PINNED_UPLOAD_ARTIFACT.match(str((step or {}).get("uses") or "").strip())
        and (step.get("with") or {}).get("name") == trace_render.DEFAULT_ARTIFACT_NAME
        and "requirements-trace-tables" in str((step.get("with") or {}).get("path") or "")
    ]
    if not upload_steps:
        violations.append("missing commit-SHA-pinned actions/upload-artifact step for requirements-trace-tables")
    return violations


class DailySummaryAndWorkflowTests(unittest.TestCase):
    def test_all_repo_domains_render_to_files_and_fit_within_summary_budget(self):
        tree = Tree(rt.REPO)
        ctxs = rt.contexts(tree)
        with tempfile.TemporaryDirectory() as tmp:
            out_dir = Path(tmp) / "tables"
            entries = trace_render.render_tables_to_dir(ctxs, out_dir)
            self.assertEqual([entry.domain for entry in entries], sorted(tree.domains()))
            for ctx, entry in zip(sorted(ctxs, key=lambda c: c.domain.name), entries):
                rendered_file = out_dir / entry.filename
                self.assertTrue(rendered_file.is_file(), rendered_file)
                self.assertEqual(rendered_file.read_text(encoding="utf-8"), trace_render.render(ctx))
            summary = trace_render.render_summary(entries)
            summary_bytes = len(summary.encode("utf-8"))
            self.assertGreater(summary_bytes, 0)
            self.assertLessEqual(summary_bytes, trace_render.DEFAULT_SUMMARY_MAX_BYTES)
            self.assertLess(summary_bytes, trace_render.GITHUB_STEP_SUMMARY_LIMIT_BYTES)
            self.assertIn(trace_render.DEFAULT_ARTIFACT_NAME, summary)
            self.assertNotIn("Truncated:", summary)
            for entry in entries:
                self.assertIn(f"`{entry.domain}`", summary)

    def test_oversized_domain_list_is_truncated_within_budget(self):
        entries = [
            trace_render.DomainTableStats(
                domain=f"synthetic_domain_{index:05d}_with_long_name",
                filename=f"synthetic_domain_{index:05d}_with_long_name.md",
                ears_count=10,
                scenarios_count=8,
                gaps_count=1,
                cases_total=12,
                cases_bound=10,
                cases_excluded=1,
                cases_other_domain=0,
                cases_holes=1,
                rendered_bytes=16 * 1024,
                rendered_lines=120,
            )
            for index in range(10000)
        ]
        summary = trace_render.render_summary(entries, max_bytes=trace_render.DEFAULT_SUMMARY_MAX_BYTES)
        summary_bytes = len(summary.encode("utf-8"))
        self.assertLessEqual(summary_bytes, trace_render.DEFAULT_SUMMARY_MAX_BYTES)
        self.assertLess(summary_bytes, trace_render.GITHUB_STEP_SUMMARY_LIMIT_BYTES)
        self.assertIn("Truncated:", summary)
        self.assertIn(trace_render.DEFAULT_ARTIFACT_NAME, summary)

        for tight_budget in (512, 128, 64):
            with self.subTest(max_bytes=tight_budget):
                tight = trace_render.render_summary(entries, artifact_name="要件表-artifact", max_bytes=tight_budget)
                self.assertLessEqual(len(tight.encode("utf-8")), tight_budget)
                self.assertIn("要件表-artifact", tight)
                default_tight = trace_render.render_summary(entries, max_bytes=tight_budget)
                self.assertLessEqual(len(default_tight.encode("utf-8")), tight_budget)
                self.assertIn(trace_render.DEFAULT_ARTIFACT_NAME, default_tight)

    def test_invalid_summary_budget_is_rejected(self):
        for bad_budget in (
            0,
            -1,
            32,
            trace_render.GITHUB_STEP_SUMMARY_LIMIT_BYTES,
            trace_render.GITHUB_STEP_SUMMARY_LIMIT_BYTES + 1,
        ):
            with self.subTest(max_bytes=bad_budget), self.assertRaises(ValueError):
                trace_render.render_summary([], max_bytes=bad_budget)

    def test_render_tables_to_dir_removes_stale_markdown_and_rejects_bad_domain_names(self):
        with tempfile.TemporaryDirectory() as tmp:
            repo_dir = Path(tmp) / "repo"
            repo_dir.mkdir()
            fx = Fixture(repo_dir)
            out_dir = Path(tmp) / "tables"
            out_dir.mkdir()
            stale = out_dir / "obsolete_domain.md"
            stale.write_text("stale\n", encoding="utf-8")
            ctxs = rt.contexts(Tree(fx.root))
            trace_render.render_tables_to_dir(ctxs, out_dir)
            self.assertFalse(stale.exists())
            self.assertTrue((out_dir / "mini.md").is_file())
            for bad_name in ("../escape", "bad|pipe", "bad`tick", "bad\nline", "UpperCase"):
                with self.subTest(name=bad_name), self.assertRaises(ValueError):
                    trace_render._validate_domain_name(bad_name)

    def test_summary_escapes_markdown_metacharacters_in_cells(self):
        entry = trace_render.DomainTableStats(
            domain="a|b`c\nd",
            filename="a|b`c\nd.md",
            ears_count=1,
            scenarios_count=1,
            gaps_count=0,
            cases_total=1,
            cases_bound=1,
            cases_excluded=0,
            cases_other_domain=0,
            cases_holes=0,
            rendered_bytes=100,
            rendered_lines=5,
        )
        summary = trace_render.render_summary([entry], artifact_name="art|name`1\n2")
        self.assertIn("generated for workflow artifact", summary)
        self.assertNotIn("are uploaded as", summary)
        data_rows = [
            line for line in summary.splitlines() if line.startswith("| ") and not line.startswith("| Domain ")
        ]
        self.assertEqual(len(data_rows), 1, data_rows)
        self.assertIn(r"``a\|b`c d``", data_rows[0])
        self.assertIn(r"``art\|name`1 2``", summary)

    def test_render_all_domains_writes_files_and_prints_bounded_summary(self):
        with tempfile.TemporaryDirectory() as tmp:
            repo_dir = Path(tmp) / "repo"
            repo_dir.mkdir()
            fx = Fixture(repo_dir)
            out_dir = Path(tmp) / "tables"
            buf = io.StringIO()
            rc = rt.render_all_domains(fx.root, out_dir, "custom-tables", 4096, buf)
            self.assertEqual(rc, 0)
            self.assertTrue((out_dir / "mini.md").is_file())
            summary = buf.getvalue()
            self.assertIn("custom-tables", summary)
            self.assertIn("`mini`", summary)
            self.assertLessEqual(len(summary.encode("utf-8")), 4096)

    def test_daily_workflow_uploads_tables_as_artifact_and_bounds_summary(self):
        workflow = yaml.safe_load(DAILY_WORKFLOW.read_text(encoding="utf-8"))
        self.assertEqual(daily_workflow_violations(workflow), [])

    def test_daily_workflow_negative_controls_catch_unbounded_summary_and_missing_upload(self):
        unbounded = yaml.safe_load(DAILY_WORKFLOW.read_text(encoding="utf-8"))
        kept = [
            step
            for step in unbounded["jobs"]["daily"]["steps"]
            if "render-all" not in str((step or {}).get("run") or "")
            and not str((step or {}).get("uses") or "").startswith("actions/upload-artifact@")
        ]
        kept.append(
            {
                "name": "Traceability tables",
                "run": 'requirements_trace.py render --domain "$domain" >> "$GITHUB_STEP_SUMMARY"',
            }
        )
        unbounded["jobs"]["daily"]["steps"] = kept
        violations = daily_workflow_violations(unbounded)
        self.assertIn("appends unbounded per-domain render output to GITHUB_STEP_SUMMARY", violations)
        self.assertIn("missing render-all step writing tables to --out-dir and bounded summary", violations)
        self.assertIn(
            "missing commit-SHA-pinned actions/upload-artifact step for requirements-trace-tables", violations
        )


if __name__ == "__main__":
    unittest.main()
