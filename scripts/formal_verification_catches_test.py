#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Fail-First unit tests for formal-verification catch validation, aggregation, and extraction."""

from __future__ import annotations

import io
import json
import re
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from datetime import date
from pathlib import Path
from typing import Any
from unittest import mock

SCRIPTS = Path(__file__).resolve().parent
sys.path.insert(0, str(SCRIPTS))

import formal_verification_catches as fvc  # noqa: E402
import formal_verification_catches_extract as fvc_extract  # noqa: E402
from formal_verification_catches_extract import classify_ci_failure, extract_from_runs  # noqa: E402


def _base_record(**overrides: Any) -> dict[str, Any]:
    record: dict[str, Any] = {
        "id": "2026-12-09-sample-catch",
        "detected_at": "2026-12-09",
        "summary": "sample formal verification catch",
        "detection_stage": "dev",
        "detection_method": "quint-verify",
        "target": "crates/fraktor-actor/specs/sample.qnt",
        "prevented_before_merge": True,
        "is_negative_control": False,
        "issue": 2155,
        "pr": None,
        "evidence": {
            "detail": "quint verify caught an invariant violation",
            "command": "quint verify crates/fraktor-actor/specs/sample.qnt",
        },
    }
    record.update(overrides)
    return record


class LiveLedgerAggregationTests(unittest.TestCase):
    """Consistency checks against the records checked into the repo.

    The live ledger grows with every catch, so these checks never pin a count
    per stage: adding a valid record of any stage must keep them passing. The
    exact N/M arithmetic is checked against a fixed fixture below.
    """

    def test_live_records_validate_and_aggregate_consistently(self) -> None:
        records = fvc.load_records(fvc.DEFAULT_DIR)
        self.assertGreaterEqual(len(records), 4)
        for record in records:
            self.assertEqual(record.detection_stage, record.detection_stage.strip())
            self.assertEqual(record.prevented_before_merge, record.detection_stage != "post-merge")
        ids = {r.id for r in records}
        expected_ids = {
            "2026-12-07-issue-1742-quint-verify-deadlock",
            "2026-12-08-pr-2132-lean-charon-token-bucket-path",
            "2026-12-08-issue-2107-merge-group-mbt-event-stream",
            "2026-12-08-issue-2037-typed-context-log-noop",
        }
        self.assertTrue(expected_ids.issubset(ids), f"missing initial records: {expected_ids - ids}")

        summary = fvc.summarize_records(records)
        m = summary["metrics"]
        self.assertEqual(m["m_total_defects"], len(records))
        self.assertEqual(m["n_formal_prevented"], sum(1 for r in records if r.is_formal_prevented))
        self.assertEqual(m["post_merge_total"], sum(1 for r in records if r.detection_stage == "post-merge"))
        for stage in ("dev", "ci-pr", "ci-merge-group", "post-merge"):
            self.assertEqual(summary["by_stage"][stage]["count"], sum(1 for r in records if r.detection_stage == stage))
        for method in fvc.DETECTION_METHODS:
            self.assertEqual(
                summary["by_method"][method]["count"], sum(1 for r in records if r.detection_method == method)
            )

        markdown = fvc.render_markdown(summary)
        self.assertIn(f"**`{m['n_formal_prevented']}/{m['m_total_defects']}`**", markdown)
        for method in fvc.DETECTION_METHODS:
            self.assertIn(f"| `{method}` |", markdown)

    def test_fixture_records_aggregate_exact_n_over_m(self) -> None:
        raws = [
            _base_record(id="2026-12-01-dev-quint", detected_at="2026-12-01", detection_stage="dev"),
            _base_record(
                id="2026-12-02-ci-pr-lean", detected_at="2026-12-02", detection_stage="ci-pr", detection_method="lean"
            ),
            _base_record(
                id="2026-12-03-merge-group-mbt",
                detected_at="2026-12-03",
                detection_stage="ci-merge-group",
                detection_method="mbt",
            ),
            _base_record(
                id="2026-12-04-post-merge-other",
                detected_at="2026-12-04",
                detection_stage="post-merge",
                detection_method="other",
                prevented_before_merge=False,
            ),
        ]
        records = [fvc.parse_record(raw, str(raw["id"]), f"{raw['id']}.json") for raw in raws]
        summary = fvc.summarize_records(records)
        m = summary["metrics"]
        self.assertEqual(m["m_total_defects"], 4)
        self.assertEqual(m["n_formal_prevented"], 3)
        self.assertEqual(m["ratio"], "3/4")
        self.assertEqual(m["post_merge_total"], 1)
        self.assertEqual(m["pre_merge_other"], 0)
        self.assertEqual(summary["by_stage"]["dev"]["formal_prevented"], 1)
        self.assertEqual(summary["by_stage"]["ci-pr"]["formal_prevented"], 1)
        self.assertEqual(summary["by_stage"]["ci-merge-group"]["formal_prevented"], 1)
        self.assertEqual(summary["by_stage"]["post-merge"]["formal_prevented"], 0)

        markdown = fvc.render_markdown(summary)
        self.assertIn("**`3/4`**", markdown)
        self.assertIn("| `quint-test` | `0/4` | `0/4` |", markdown)
        self.assertIn("| `quint-verify` | `1/4` | `1/4` |", markdown)
        self.assertIn("| `post-merge` | `1/4` | `0/4` |", markdown)

    def test_cli_check_and_report_json_roundtrip(self) -> None:
        out = io.StringIO()
        with redirect_stdout(out):
            rc = fvc.main(["check"])
        self.assertEqual(rc, 0)
        self.assertIn("records valid", out.getvalue())

        json_out = io.StringIO()
        with redirect_stdout(json_out):
            rc = fvc.main(["report", "--format", "json"])
        self.assertEqual(rc, 0)
        payload = json.loads(json_out.getvalue())
        self.assertIn("metrics", payload)
        self.assertEqual(
            payload["metrics"]["ratio"],
            f"{payload['metrics']['n_formal_prevented']}/{payload['metrics']['m_total_defects']}",
        )


class PeriodAndEmptyAggregationTests(unittest.TestCase):
    def test_period_filtering_counts_excluded_and_empty_safely(self) -> None:
        r1 = fvc.parse_record(
            _base_record(id="2026-12-01-early", detected_at="2026-12-01"), "2026-12-01-early", "r1.json"
        )
        r2 = fvc.parse_record(
            _base_record(
                id="2026-12-05-mid-other", detected_at="2026-12-05", detection_stage="ci-pr", detection_method="other"
            ),
            "2026-12-05-mid-other",
            "r2.json",
        )
        r3 = fvc.parse_record(
            _base_record(id="2026-12-09-late", detected_at="2026-12-09"), "2026-12-09-late", "r3.json"
        )

        mid = fvc.summarize_records([r1, r2, r3], since=date(2026, 12, 2), until=date(2026, 12, 8))
        self.assertEqual(mid["metrics"]["ratio"], "0/1")
        self.assertEqual(mid["metrics"]["pre_merge_other"], 1)
        self.assertEqual(mid["metrics"]["excluded_by_period"], 2)

        empty = fvc.summarize_records([r1, r2, r3], since=date(2027, 1, 1), until=date(2027, 1, 31))
        self.assertEqual(empty["metrics"]["ratio"], "0/0")
        self.assertIsNone(empty["metrics"]["rate"])
        self.assertEqual(empty["metrics"]["percent"], "N/A")
        self.assertIn("記録なし (0/0)", fvc.render_markdown(empty))


class SchemaValidationNegativeTests(unittest.TestCase):
    """Fail-First negative tests ensuring invalid records and negative controls are rejected."""

    def test_rejects_negative_control_record(self) -> None:
        raw = _base_record(is_negative_control=True)
        with self.assertRaises(fvc.ValidationError):
            fvc.parse_record(raw, raw["id"], "neg.json")

    def test_rejects_stage_and_prevented_mismatch(self) -> None:
        post_true = _base_record(detection_stage="post-merge", prevented_before_merge=True)
        with self.assertRaises(fvc.ValidationError):
            fvc.parse_record(post_true, post_true["id"], "post_true.json")

        dev_false = _base_record(detection_stage="dev", prevented_before_merge=False)
        with self.assertRaises(fvc.ValidationError):
            fvc.parse_record(dev_false, dev_false["id"], "dev_false.json")

    def test_rejects_invalid_enums_unknown_keys_and_id_mismatch(self) -> None:
        for bad in (
            _base_record(detection_stage="nightly"),
            _base_record(detection_method="miri"),
            _base_record(extra_field="nope"),
            _base_record(detected_at="2026-02-30"),
            _base_record(issue=None, pr=None),
            _base_record(evidence={"detail": "no primary reference"}),
            _base_record(evidence={"detail": "bad sha", "commit": "not-a-sha"}),
            _base_record(evidence={"detail": "bad url", "url": "http://insecure.example"}),
        ):
            with self.subTest(bad=bad):
                with self.assertRaises(fvc.ValidationError):
                    fvc.parse_record(bad, bad["id"], "bad.json")

        mismatch = _base_record(id="2026-12-09-actual-id")
        with self.assertRaises(fvc.ValidationError):
            fvc.parse_record(mismatch, "2026-12-09-different-file", "2026-12-09-different-file.json")

    def test_rejects_legacy_single_file_and_cli_exits_nonzero(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            records_dir = root / "formal-verification-catches"
            records_dir.mkdir()
            (root / fvc.LEGACY_SINGLE_FILE).write_text("[]\n", encoding="utf-8")
            err = io.StringIO()
            with redirect_stderr(err):
                rc = fvc.main(["check", "--dir", str(records_dir)])
            self.assertEqual(rc, 1)
            self.assertIn("使用禁止", err.getvalue())


class CandidateExtractionTests(unittest.TestCase):
    def test_classifies_formal_candidates_and_excludes_timeouts_and_non_formal(self) -> None:
        runs = [
            {
                "databaseId": 48018661195,
                "workflowName": "Main PR CI",
                "name": "Main PR CI merge group",
                "event": "merge_group",
                "headBranch": "gh-readonly-queue/main/pr-2102",
                "headSha": "f78f3c98233a",
                "createdAt": "2026-12-08T08:20:34Z",
                "url": "https://github.com/fraktor-io/fraktor-rs/actions/runs/48018661195",
                "jobs": [{"name": "Run CI / quint (mbt)", "conclusion": "failure"}],
                "log_text": "Specification and implementation states diverge / State invariant failed",
            },
            {
                "databaseId": 48096090789,
                "workflowName": "Lean Verify",
                "name": "Lean Verify",
                "event": "pull_request",
                "headBranch": "j5ik2o/seapen-2",
                "headSha": "c9411fdcf36d",
                "createdAt": "2026-12-08T15:38:43Z",
                "url": "https://github.com/fraktor-io/fraktor-rs/actions/runs/48096090789",
                "jobs": [{"name": "Lean proofs", "conclusion": "failure"}],
                "log_text": "warning: failed to resolve item path",
            },
            {
                "databaseId": 48178753077,
                "workflowName": "Quint Verify",
                "name": "Quint Verify",
                "event": "pull_request",
                "headBranch": "j5ik2o/tang-2",
                "headSha": "e624283a2e88",
                "createdAt": "2026-12-08T22:39:45Z",
                "url": "https://github.com/fraktor-io/fraktor-rs/actions/runs/48178753077",
                "jobs": [{"name": "Quint Verify (Full, changed specs)", "conclusion": "failure"}],
                "log_text": "ERROR: failure_cause.qnt timed out after 120s | 124 | TIMEOUT |",
            },
            {
                "databaseId": 99999999999,
                "workflowName": "Review Thread Resolution",
                "name": "Review Thread Resolution",
                "event": "pull_request",
                "headBranch": "topic",
                "headSha": "abcdef1",
                "createdAt": "2026-12-08T10:00:00Z",
                "url": "https://github.com/fraktor-io/fraktor-rs/actions/runs/99999999999",
                "jobs": [{"name": "Check unresolved comments", "conclusion": "failure"}],
                "log_text": "1 unresolved review thread",
            },
        ]

        report = extract_from_runs(runs)
        self.assertEqual(report["scanned_runs"], 4)
        self.assertEqual(report["candidates_count"], 2)
        self.assertEqual(report["excluded_count"], 1)
        self.assertEqual(report["ignored_non_formal_count"], 1)

        by_id = {c["run_id"]: c for c in report["candidates"]}
        self.assertEqual(by_id[48018661195]["detection_stage"], "ci-merge-group")
        self.assertEqual(by_id[48018661195]["detection_method"], "mbt")
        self.assertEqual(by_id[48096090789]["detection_stage"], "ci-pr")
        self.assertEqual(by_id[48096090789]["detection_method"], "lean")

        self.assertEqual(report["excluded"][0]["run_id"], 48178753077)
        self.assertEqual(report["excluded"][0]["exclusion_reason"], "timeout")

    def test_cli_extract_candidates_from_input_file(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            sample = Path(tmp) / "runs.json"
            sample.write_text(
                json.dumps(
                    [
                        {
                            "databaseId": 12345,
                            "workflowName": "Quint Verify",
                            "event": "pull_request",
                            "headBranch": "fix/spec",
                            "headSha": "deadbeef",
                            "createdAt": "2026-12-09T01:00:00Z",
                            "url": "https://github.com/fraktor-io/fraktor-rs/actions/runs/12345",
                            "log_text": "state invariant 1 violated",
                        }
                    ]
                ),
                encoding="utf-8",
            )
            out = io.StringIO()
            with redirect_stdout(out):
                rc = fvc.main(["extract-candidates", "--input", str(sample), "--format", "markdown"])
            self.assertEqual(rc, 0)
            self.assertIn("`ci-pr` | `quint-verify`", out.getvalue())


def _quint_verify_run(event: str, head_branch: str, *, jobs: list[dict[str, Any]] | None = None) -> dict[str, Any]:
    run: dict[str, Any] = {
        "databaseId": 48178753077,
        "workflowName": "Quint Verify",
        "name": "Quint Verify",
        "event": event,
        "headBranch": head_branch,
        "headSha": "e624283a2e88",
        "createdAt": "2026-12-08T22:39:45Z",
        "url": "https://github.com/fraktor-io/fraktor-rs/actions/runs/48178753077",
    }
    if jobs is not None:
        run["jobs"] = jobs
    return run


class ExclusionAndStageRegressionTests(unittest.TestCase):
    def test_timeout_only_shard_does_not_hide_a_violation_in_another_shard(self) -> None:
        run = _quint_verify_run(
            "pull_request",
            "j5ik2o/tang-2",
            jobs=[
                {"name": "Quint Verify (PR, shard 1/4)", "conclusion": "failure"},
                {"name": "Quint Verify (PR, shard 2/4)", "conclusion": "failure"},
            ],
        )
        log = "\n".join(
            [
                "Quint Verify (PR, shard 1/4)\tquint verify\tTIMEOUT after 600s",
                "Quint Verify (PR, shard 2/4)\tquint verify\terror: an invariant violated: inv_no_lost",
            ]
        )

        report = extract_from_runs([{**run, "log_text": log}])
        self.assertEqual(report["candidates_count"], 1)
        self.assertEqual(report["excluded_count"], 0)
        candidate = report["candidates"][0]
        self.assertFalse(candidate["excluded"])
        self.assertEqual(candidate["excluded_jobs"], ["Quint Verify (PR, shard 1/4)"])
        self.assertEqual(candidate["kept_jobs"], ["Quint Verify (PR, shard 2/4)"])

    def test_violation_shard_before_timeout_shard_is_not_tainted_by_trailing_timeout(self) -> None:
        run = _quint_verify_run(
            "pull_request",
            "j5ik2o/tang-2",
            jobs=[
                {"name": "Quint Verify (PR, shard 1/4)", "conclusion": "failure"},
                {"name": "Quint Verify (PR, shard 2/4)", "conclusion": "failure"},
            ],
        )
        log = "\n".join(
            [
                "Quint Verify (PR, shard 1/4)\tquint verify\terror: an invariant violated: inv_no_lost",
                "Quint Verify (PR, shard 2/4)\tquint verify\tTIMEOUT after 600s",
            ]
        )

        report = extract_from_runs([{**run, "log_text": log}])
        self.assertEqual(report["candidates_count"], 1)
        self.assertEqual(report["excluded_count"], 0)
        candidate = report["candidates"][0]
        self.assertFalse(candidate["excluded"])
        self.assertEqual(candidate["excluded_jobs"], ["Quint Verify (PR, shard 2/4)"])
        self.assertEqual(candidate["kept_jobs"], ["Quint Verify (PR, shard 1/4)"])

    def test_timeout_only_failure_stays_excluded(self) -> None:
        run = _quint_verify_run(
            "pull_request",
            "j5ik2o/tang-2",
            jobs=[{"name": "Quint Verify (Full, changed specs)", "conclusion": "failure"}],
        )
        report = extract_from_runs([{**run, "log_text": "ERROR: failure_cause.qnt timed out after 120s | TIMEOUT |"}])
        self.assertEqual(report["candidates_count"], 0)
        self.assertEqual(report["excluded"][0]["exclusion_reason"], "timeout")
        self.assertEqual(report["excluded"][0]["excluded_jobs"], ["Quint Verify (Full, changed specs)"])

    def test_action_level_timeout_of_a_failed_job_is_excluded(self) -> None:
        run = _quint_verify_run(
            "pull_request", "j5ik2o/tang-2", jobs=[{"name": "Quint Verify (PR, shard 3/4)", "conclusion": "failure"}]
        )
        report = extract_from_runs([{**run, "log_text": "Quint Verify (PR, shard 3/4)\tThe action has timed out."}])
        self.assertEqual(report["candidates_count"], 0)
        self.assertEqual(report["excluded"][0]["exclusion_reason"], "timeout")

    def test_lowercase_timeout_word_is_not_an_infrastructure_failure(self) -> None:
        run = _quint_verify_run("pull_request", "j5ik2o/tang-2")
        log = "error: an invariant violated: ask_timeout_is_idempotent\nassertion about timeout failed"
        report = extract_from_runs([{**run, "log_text": log}])
        self.assertEqual(report["candidates_count"], 1)
        self.assertIsNone(report["candidates"][0]["exclusion_reason"])

    def test_manual_workflow_dispatch_on_main_is_post_merge(self) -> None:
        run = _quint_verify_run("workflow_dispatch", "main")
        candidate = classify_ci_failure(run, "error: invariant violated")
        assert candidate is not None
        self.assertEqual(candidate.detection_stage, "post-merge")

    def test_manual_workflow_dispatch_on_a_pr_branch_is_still_ci_pr(self) -> None:
        run = _quint_verify_run("workflow_dispatch", "j5ik2o/tang-2")
        candidate = classify_ci_failure(run, "error: invariant violated")
        assert candidate is not None
        self.assertEqual(candidate.detection_stage, "ci-pr")

    def test_scheduled_run_on_main_is_post_merge_and_pull_request_is_ci_pr(self) -> None:
        scheduled = classify_ci_failure(_quint_verify_run("schedule", "main"), "error: invariant violated")
        pull = classify_ci_failure(_quint_verify_run("pull_request", "j5ik2o/tang-2"), "error: invariant violated")
        assert scheduled is not None and pull is not None
        self.assertEqual(scheduled.detection_stage, "post-merge")
        self.assertEqual(pull.detection_stage, "ci-pr")

    def test_push_on_feature_branch_is_ci_pr_and_push_on_main_is_post_merge(self) -> None:
        feature_push = classify_ci_failure(_quint_verify_run("push", "j5ik2o/tang-2"), "error: invariant violated")
        main_push = classify_ci_failure(_quint_verify_run("push", "main"), "error: invariant violated")
        assert feature_push is not None and main_push is not None
        self.assertEqual(feature_push.detection_stage, "ci-pr")
        self.assertEqual(main_push.detection_stage, "post-merge")

    def test_pull_request_from_fork_main_branch_is_ci_pr(self) -> None:
        fork_pr = classify_ci_failure(_quint_verify_run("pull_request", "main"), "error: invariant violated")
        assert fork_pr is not None
        self.assertEqual(fork_pr.detection_stage, "ci-pr")

    def test_non_formal_gate_failure_does_not_keep_infra_excluded_formal_job(self) -> None:
        run = {
            "databaseId": 48018661999,
            "workflowName": "Main PR CI",
            "name": "Main PR CI",
            "event": "pull_request",
            "headBranch": "j5ik2o/tang-2",
            "headSha": "f78f3c98233a",
            "createdAt": "2026-12-08T08:20:34Z",
            "url": "https://github.com/fraktor-io/fraktor-rs/actions/runs/48018661999",
            "jobs": [
                {"name": "Run CI / quint (mbt)", "conclusion": "failure"},
                {"name": "Fraktor CI Gate", "conclusion": "failure"},
            ],
        }
        log = "\n".join(
            ["Run CI / quint (mbt)\trun mbt\tNo space left on device", "Fraktor CI Gate\tgate\tupstream job failed"]
        )

        report = extract_from_runs([{**run, "log_text": log}])
        self.assertEqual(report["candidates_count"], 0)
        self.assertEqual(report["excluded_count"], 1)
        self.assertEqual(report["excluded"][0]["exclusion_reason"], "runner-outage")
        self.assertEqual(report["excluded"][0]["excluded_jobs"], ["Run CI / quint (mbt)"])
        self.assertEqual(report["excluded"][0]["kept_jobs"], [])

    def test_known_quint_specs_job_is_kept_even_without_log_keywords(self) -> None:
        run = {
            "databaseId": 48018662000,
            "workflowName": "Main PR CI",
            "name": "Main PR CI",
            "event": "pull_request",
            "headBranch": "j5ik2o/tang-2",
            "headSha": "f78f3c98233a",
            "createdAt": "2026-12-08T08:20:34Z",
            "url": "https://github.com/fraktor-io/fraktor-rs/actions/runs/48018662000",
            "jobs": [
                {"name": "Run CI / quint (mbt)", "conclusion": "failure"},
                {"name": "Run CI / quint (specs)", "conclusion": "failure"},
                {"name": "Fraktor CI Gate", "conclusion": "failure"},
            ],
        }
        log = "\n".join(
            [
                "Run CI / quint (mbt)\trun mbt\tNo space left on device",
                "Run CI / quint (specs)\tquint typecheck, test, and a short run\tstep is never enabled",
                "Fraktor CI Gate\tgate\tupstream job failed",
            ]
        )

        report = extract_from_runs([{**run, "log_text": log}])
        self.assertEqual(report["candidates_count"], 1)
        self.assertEqual(report["excluded_count"], 0)
        candidate = report["candidates"][0]
        self.assertFalse(candidate["excluded"])
        self.assertEqual(candidate["detection_method"], "quint-test")
        self.assertEqual(candidate["excluded_jobs"], ["Run CI / quint (mbt)"])
        self.assertEqual(candidate["kept_jobs"], ["Run CI / quint (specs)"])


class FetchFailedRunsTests(unittest.TestCase):
    def test_fetch_reads_failed_job_names_before_deciding_to_read_the_log(self) -> None:
        run_row = {
            "databaseId": 48018661195,
            "name": "Main PR CI #2102 base=abc head=def",
            "workflowName": "Main PR CI",
            "event": "merge_group",
            "headBranch": "gh-readonly-queue/main/pr-2102",
            "headSha": "f78f3c98233a",
            "createdAt": "2026-12-08T08:20:34Z",
            "url": "https://github.com/fraktor-io/fraktor-rs/actions/runs/48018661195",
        }
        jobs = [{"name": "Run CI", "conclusion": "failure"}, {"name": "Run CI / quint (mbt)", "conclusion": "failure"}]
        calls: list[list[str]] = []

        def fake_run(cmd: list[str], **_: Any) -> subprocess.CompletedProcess[str]:
            calls.append(cmd)
            if "/actions/runs/48018661195/jobs" in cmd[2]:
                return subprocess.CompletedProcess(cmd, 0, json.dumps(jobs), "")
            if cmd[:4] == ["gh", "run", "view", "48018661195"]:
                return subprocess.CompletedProcess(cmd, 0, "Specification and implementation states diverge", "")
            raise AssertionError(f"unexpected command: {cmd}")

        with (
            mock.patch.object(fvc_extract.subprocess, "check_output", return_value=json.dumps([run_row])),
            mock.patch.object(fvc_extract.subprocess, "run", side_effect=fake_run),
        ):
            runs = fvc_extract.fetch_failed_runs("fraktor-io/fraktor-rs", 1, include_logs=True)

        self.assertEqual(runs[0]["jobs"], jobs)
        report = extract_from_runs(runs)
        self.assertEqual(report["candidates_count"], 1)
        self.assertEqual(report["candidates"][0]["detection_method"], "mbt")
        self.assertEqual(report["candidates"][0]["failed_jobs"], ["Run CI", "Run CI / quint (mbt)"])
        self.assertTrue(any(cmd[:4] == ["gh", "run", "view", "48018661195"] for cmd in calls))

    def test_fetch_skips_the_log_when_no_run_or_job_names_a_method(self) -> None:
        run_row = {
            "databaseId": 99999999999,
            "name": "Review Thread Resolution",
            "workflowName": "Review Thread Resolution",
            "event": "pull_request",
            "headBranch": "topic",
            "headSha": "abcdef1",
            "createdAt": "2026-12-08T10:00:00Z",
            "url": "https://github.com/fraktor-io/fraktor-rs/actions/runs/99999999999",
        }
        calls: list[list[str]] = []

        def fake_run(cmd: list[str], **_: Any) -> subprocess.CompletedProcess[str]:
            calls.append(cmd)
            return subprocess.CompletedProcess(
                cmd, 0, json.dumps([{"name": "Check unresolved comments", "conclusion": "failure"}]), ""
            )

        with (
            mock.patch.object(fvc_extract.subprocess, "check_output", return_value=json.dumps([run_row])),
            mock.patch.object(fvc_extract.subprocess, "run", side_effect=fake_run),
        ):
            runs = fvc_extract.fetch_failed_runs("fraktor-io/fraktor-rs", 1, include_logs=True)

        self.assertNotIn("log_text", runs[0])
        self.assertFalse(any(cmd[1:2] == ["run"] for cmd in calls))

    def test_fetch_passes_supported_run_list_fields_as_one_string(self) -> None:
        with mock.patch.object(fvc_extract.subprocess, "check_output", return_value="[]") as check_output:
            fvc_extract.fetch_failed_runs("fraktor-io/fraktor-rs", 1, include_logs=False)
        cmd = check_output.call_args.args[0]
        fields = cmd[cmd.index("--json") + 1]
        self.assertIsInstance(fields, str)
        self.assertEqual(
            fields.split(","),
            ["databaseId", "name", "workflowName", "event", "headBranch", "headSha", "createdAt", "url"],
        )

    def test_method_hint_jobs_matches_unsharded_and_sharded_quint_mbt_jobs(self) -> None:
        for job_name in ("quint (mbt)", "Run CI / quint (mbt)", "quint (mbt 1/3)", "Run CI / quint (mbt 2/3)"):
            with self.subTest(job_name=job_name):
                self.assertIsNotNone(re.search(fvc_extract.METHOD_HINT_JOBS, job_name, re.IGNORECASE))
        self.assertIsNone(re.search(fvc_extract.METHOD_HINT_JOBS, "quint mbt", re.IGNORECASE))


if __name__ == "__main__":
    unittest.main()
