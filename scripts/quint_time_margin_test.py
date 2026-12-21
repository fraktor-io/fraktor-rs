#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Controls for quint_time_margin.py.

The negative controls are lines of real job logs:
- job 145939669032 (#1376, run 47602945922): execution_permit.qnt passed at
  60.56 of its 90 seconds and later timed out on a slower runner (#1569).
- job 146147351184 (#1592): listeners_order.qnt timed out at its full 120
  seconds (#1602).
- job of run 47695112937 (#1631): listeners_order.qnt rewritten, 38.49 of 120.
"""

from __future__ import annotations

import io
import sys
import tempfile
import unittest
from unittest import mock
from contextlib import redirect_stdout
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import quint_time_margin  # noqa: E402
from quint_empty_shards import SHARDS  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent

EXECUTION_PERMIT_59 = """\
2026-12-06T03:53:54.2200888Z ==> Verifying crates/fraktor-actor/specs/execution_permit.qnt (invariant=invariant, max_steps=4, timeout=90s, port=46041)
2026-12-06T03:55:08.6160301Z ==> Verifying crates/fraktor-actor/specs/escalate_supervision.qnt (invariant=invariant, max_steps=3, timeout=90s, port=57653)
2026-12-06T03:56:30.6850000Z Quint Verify Summary:
2026-12-06T03:56:30.6868317Z | crates/fraktor-actor/specs/execution_permit.qnt                   | invariant               | 4         | 60.56        | 0         | PASS   |
2026-12-06T03:56:30.6870564Z | crates/fraktor-actor/specs/escalate_supervision.qnt               | invariant               | 3         | 30.01        | 0         | PASS   |
"""

LISTENERS_ORDER_TIMEOUT = """\
2026-12-06T16:01:38.3613709Z ==> Verifying crates/fraktor-actor/specs/listeners_order.qnt (invariant=invariant, max_steps=8, timeout=120s, port=60589)
2026-12-06T16:03:38.3622777Z ERROR: crates/fraktor-actor/specs/listeners_order.qnt timed out after 120s; terminating process group 269
2026-12-06T16:03:38.3808700Z | crates/fraktor-actor/specs/listeners_order.qnt | invariant | 8         | 120.02       | 124       | TIMEOUT |
"""

LISTENERS_ORDER_REWRITTEN = """\
2026-12-06T20:04:29.0424374Z ==> Verifying crates/fraktor-actor/specs/listeners_order.qnt (invariant=invariant, max_steps=8, timeout=120s, port=50717)
2026-12-06T20:05:07.5364933Z | crates/fraktor-actor/specs/listeners_order.qnt       | invariant | 8         | 38.49        | 0         | PASS   |
"""


def warned(log, guidelines=None):
    return [t.spec for t in quint_time_margin.timings(log, guidelines) if t.close_to_time()]


class PastLogTests(unittest.TestCase):
    def test_execution_permit_at_59_of_90_seconds_warns(self):
        self.assertEqual(warned(EXECUTION_PERMIT_59), ["crates/fraktor-actor/specs/execution_permit.qnt"])

    def test_a_spec_at_a_third_of_its_limit_does_not_warn(self):
        found = {t.spec: t for t in quint_time_margin.timings(EXECUTION_PERMIT_59)}
        self.assertFalse(found["crates/fraktor-actor/specs/escalate_supervision.qnt"].close_to_time())

    def test_listeners_order_timed_out_at_its_full_limit_warns(self):
        found = quint_time_margin.timings(LISTENERS_ORDER_TIMEOUT)
        self.assertEqual(
            [(t.spec, t.timeout_sec, t.status) for t in found],
            [("crates/fraktor-actor/specs/listeners_order.qnt", 120, "TIMEOUT")],
        )
        self.assertTrue(found[0].close_to_time())

    def test_listeners_order_after_the_rewrite_does_not_warn(self):
        self.assertEqual(warned(LISTENERS_ORDER_REWRITTEN), [])

    def test_the_warning_names_the_spec_time_and_limit(self):
        lines = quint_time_margin.report("Quint Verify (PR)", quint_time_margin.timings(EXECUTION_PERMIT_59))
        self.assertEqual(len(lines), 1)
        self.assertTrue(lines[0].startswith("::warning title="))
        for part in ("execution_permit.qnt", "60.56 秒", "打ち切り 90 秒", "67%"):
            self.assertIn(part, lines[0])


class RuleTests(unittest.TestCase):
    def timing(self, elapsed, limit):
        return quint_time_margin.Timing("a.qnt", 5, elapsed, limit, "PASS")

    def test_exactly_half_does_not_warn(self):
        self.assertFalse(self.timing(30.0, 60).close_to_time())

    def test_just_past_half_warns(self):
        self.assertTrue(self.timing(30.01, 60).close_to_time())

    def test_a_row_without_its_limit_is_skipped(self):
        self.assertEqual(quint_time_margin.timings("| a.qnt | invariant | 5 | 50.00 | 0 | PASS |\n"), [])

    def test_a_lowered_limit_warns(self):
        # 上限を小さくした登録の形：同じ 30.01 秒が上限 90 秒では出ず、50 秒では出る。
        log = EXECUTION_PERMIT_59.replace(
            "escalate_supervision.qnt (invariant=invariant, max_steps=3, timeout=90s",
            "escalate_supervision.qnt (invariant=invariant, max_steps=3, timeout=50s",
        )
        self.assertIn("crates/fraktor-actor/specs/escalate_supervision.qnt", warned(log))


STASH_BUFFER_CUT = """\
2026-12-07T13:00:00.0000000Z ==> Verifying crates/fraktor-actor-typed/specs/stash_buffer.qnt (invariant=invariant, max_steps=4, timeout=120s, port=40001)
2026-12-07T13:01:00.0400000Z | crates/fraktor-actor-typed/specs/stash_buffer.qnt | invariant | 4         | 60.04        | 0         | PASS   |
"""
STASH = "crates/fraktor-actor-typed/specs/stash_buffer.qnt"


class GuidelineTests(unittest.TestCase):
    """Quint Verify (PR) stops a spec at 120 seconds and warns past 80% of its 60-second guideline (#1936)."""

    def timing(self, elapsed):
        return quint_time_margin.Timing(STASH, 4, elapsed, 120, "PASS", 60)

    def test_48_seconds_does_not_warn_and_just_past_it_does(self):
        self.assertFalse(self.timing(48.0).close_to_time())
        self.assertTrue(self.timing(48.01).close_to_time())

    def test_the_run_cut_at_60_seconds_passes_under_the_cutoff_and_warns(self):
        found = quint_time_margin.timings(STASH_BUFFER_CUT, {STASH: 60})
        self.assertEqual([(t.timeout_sec, t.guideline_sec, t.status) for t in found], [(120, 60, "PASS")])
        self.assertEqual(warned(STASH_BUFFER_CUT, {STASH: 60}), [STASH])
        line = quint_time_margin.report("Quint Verify (PR, shard 2/4)", found)[0]
        for part in ("60.04 秒", "目安 60 秒の 100%", "打ち切り 120 秒"):
            self.assertIn(part, line)

    def test_before_half_of_the_cutoff_missed_a_spec_past_its_guideline(self):
        log = STASH_BUFFER_CUT.replace("60.04", "55.00")
        self.assertEqual(warned(log), [])
        self.assertEqual(warned(log, {STASH: 60}), [STASH])

    def test_the_47_6_second_run_of_the_next_group_does_not_warn(self):
        self.assertEqual(warned(STASH_BUFFER_CUT.replace("60.04", "47.60"), {STASH: 60}), [])

    def test_the_pr_job_reads_the_guidelines_of_the_checkout(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "quint-verify").mkdir()
            (root / "quint-verify/stash_buffer.json").write_text(
                '{"spec": "%s", "main": "stash_buffer", "invariant": "invariant", "max_steps": 4, "timeout_sec": 60}'
                % STASH,
                encoding="utf-8",
            )
            log = root / "Quint Verify (PR, shard 2_4).log"
            log.write_text(STASH_BUFFER_CUT, encoding="utf-8")
            summary = root / "s.md"
            out = io.StringIO()
            with redirect_stdout(out):
                code = quint_time_margin.main(["--log", str(log), "--summary", str(summary), "--root", str(root)])
            self.assertEqual(code, 0)
            self.assertIn("目安 60 秒の 100%", out.getvalue())
            self.assertIn(f"| `{STASH}` | 4 | 60.04 | 60 | 120 | 100% | PASS |", summary.read_text(encoding="utf-8"))

    def test_the_pr_cutoff_is_wired_and_never_below_the_guideline(self):
        workflow = (ROOT / ".github/workflows/quint-verify.yml").read_text(encoding="utf-8")
        self.assertIn(f'--shard "$((SHARD - 1))" --shards {SHARDS} --cutoff-sec 120', workflow)
        cut = quint_time_margin.mbt_registry.with_cutoff(
            [{"spec": STASH, "timeout_sec": 60}, {"spec": "b", "timeout_sec": 300}], 120
        )
        self.assertEqual([e["timeout_sec"] for e in cut], [120, 300])


class SavedLogModeTests(unittest.TestCase):
    """A saved log is judged by --mode, never by its file name (CodeRabbit on #1944)."""

    def run_main(self, name, *mode):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "quint-verify").mkdir()
            (root / "quint-verify/stash_buffer.json").write_text(
                '{"spec": "%s", "main": "stash_buffer", "invariant": "invariant", "max_steps": 4, "timeout_sec": 60}'
                % STASH,
                encoding="utf-8",
            )
            log = root / name
            log.write_text(STASH_BUFFER_CUT.replace("60.04", "55.00"), encoding="utf-8")
            out = io.StringIO()
            with redirect_stdout(out):
                quint_time_margin.main(["--log", str(log), *mode, "--summary", str(root / "s.md"), "--root", str(root)])
            return out.getvalue().count("::warning title=Quint の時間が目安に近い")

    def test_the_file_name_does_not_choose_the_rule(self):
        self.assertEqual(self.run_main("full.log"), self.run_main("Quint Verify (Full).log"))
        self.assertEqual(
            self.run_main("full.log", "--mode", "full"), self.run_main("Quint Verify (Full).log", "--mode", "full")
        )

    def test_the_mode_chooses_the_rule(self):
        self.assertEqual(self.run_main("x.log", "--mode", "pr"), 1)
        self.assertEqual(self.run_main("x.log", "--mode", "full"), 0)


class CliTests(unittest.TestCase):
    def test_writes_warnings_and_the_summary(self):
        with tempfile.TemporaryDirectory() as directory:
            log = Path(directory) / "Quint Verify (Full).log"
            log.write_text(EXECUTION_PERMIT_59 + LISTENERS_ORDER_REWRITTEN, encoding="utf-8")
            summary = Path(directory) / "summary.md"
            out = io.StringIO()
            with redirect_stdout(out):
                code = quint_time_margin.main(["--log", str(log), "--mode", "full", "--summary", str(summary)])
            self.assertEqual(code, 0)
            self.assertEqual(out.getvalue().count("::warning"), 1)
            self.assertIn(
                "| `crates/fraktor-actor/specs/execution_permit.qnt` | 4 | 60.56 | — | 90 | 67% | PASS |",
                summary.read_text(encoding="utf-8"),
            )

    def test_an_unreadable_log_only_warns_and_keeps_the_other_logs(self):
        with tempfile.TemporaryDirectory() as directory:
            log = Path(directory) / "Quint Verify (Full).log"
            log.write_text(EXECUTION_PERMIT_59, encoding="utf-8")
            summary = Path(directory) / "summary.md"
            out = io.StringIO()
            with redirect_stdout(out):
                code = quint_time_margin.main(
                    [
                        "--log",
                        str(Path(directory) / "missing.log"),
                        "--log",
                        str(log),
                        "--mode",
                        "full",
                        "--summary",
                        str(summary),
                    ]
                )
            self.assertEqual(code, 0)
            self.assertIn("::warning title=Quint の時間を読めなかった::missing.log", out.getvalue())
            self.assertIn("::warning title=Quint の時間が目安に近い::Quint Verify (Full).log", out.getvalue())
            written = summary.read_text(encoding="utf-8")
            self.assertIn("- missing.log", written)
            self.assertIn("execution_permit.qnt", written)
            self.assertNotIn("どれも目安に近くない", written)


class FormatTests(unittest.TestCase):
    def test_a_log_whose_table_no_longer_pairs_warns(self):
        with tempfile.TemporaryDirectory() as directory:
            log = Path(directory) / "Quint Verify (Full).log"
            log.write_text(EXECUTION_PERMIT_59.replace("| crates/", "|| crates/"), encoding="utf-8")
            out = io.StringIO()
            with redirect_stdout(out):
                code = quint_time_margin.main(
                    ["--log", str(log), "--mode", "full", "--summary", str(Path(directory) / "s.md")]
                )
            self.assertEqual(code, 0)
            self.assertIn("::warning title=Quint の時間を読めなかった::Quint Verify (Full).log", out.getvalue())
            written = (Path(directory) / "s.md").read_text(encoding="utf-8")
            self.assertIn("判定できなかったジョブ", written)
            self.assertNotIn("どれも目安に近くない", written)


class PartialTests(unittest.TestCase):
    def run_main(self, text):
        with tempfile.TemporaryDirectory() as directory:
            log = Path(directory) / "Quint Verify (Full).log"
            log.write_text(text, encoding="utf-8")
            summary = Path(directory) / "s.md"
            out = io.StringIO()
            with redirect_stdout(out):
                code = quint_time_margin.main(["--log", str(log), "--mode", "full", "--summary", str(summary)])
            return code, out.getvalue(), summary.read_text(encoding="utf-8")

    def test_a_spec_missing_from_the_table_is_not_counted_within_half(self):
        lines = [line for line in EXECUTION_PERMIT_59.splitlines() if "60.56" not in line]
        code, out, written = self.run_main("\n".join(lines) + "\n")
        self.assertEqual(code, 0)
        self.assertIn("上限と対にならない仕様: crates/fraktor-actor/specs/execution_permit.qnt", out)
        self.assertIn("判定できなかったジョブ", written)
        self.assertNotIn("どれも目安に近くない", written)

    def test_a_malformed_row_is_not_parsed(self):
        code, out, written = self.run_main(EXECUTION_PERMIT_59.replace("60.56", "6.0.56"))
        self.assertEqual(code, 0)
        self.assertIn("上限と対にならない仕様: crates/fraktor-actor/specs/execution_permit.qnt", out)
        self.assertNotIn("どれも目安に近くない", written)


class WorkflowTests(unittest.TestCase):
    def test_the_check_reads_every_quint_verify_job_and_never_fails(self):
        workflow = (ROOT / ".github/workflows/quint-verify.yml").read_text(encoding="utf-8")
        job = workflow[workflow.index("  quint-time-margin:") :]
        job = job[: job.index("\n\n  ")] if "\n\n  " in job else job
        self.assertIn("needs: [quint-verify-pr, quint-verify-full-changed, quint-verify-full]", job)
        self.assertIn("python3 scripts/quint_time_margin.py", job)
        self.assertIn("continue-on-error: true", job)
        self.assertIn("actions: read", job)
        self.assertIn('contains(fromJSON(\'["success", "failure"]\'), needs.quint-verify-pr.result)', job)
        # The routing table keeps this log reader on GitHub's runners (#1319).
        self.assertIn("runs-on: ubuntu-latest", job)

    def test_pr_workflow_enforces_guideline_budget(self):
        workflow = (ROOT / ".github/workflows/quint-verify-pr.yml").read_text(encoding="utf-8")
        self.assertIn("scripts/quint_time_margin.py", workflow)
        job = workflow[workflow.index("  quint-time-margin:") :]
        self.assertIn("needs: [select, verify-changed]", job)
        self.assertIn("actions: read", job)
        self.assertIn("runs-on: ubuntu-latest", job)
        fetch_idx = job.index("- name: Fetch finished Quint Verify job logs")
        checkout_idx = job.index("- uses: actions/checkout@")
        enforce_idx = job.index("- name: Enforce registered Quint timeout_sec guidelines on changed specs")
        self.assertLess(fetch_idx, checkout_idx)
        self.assertLess(checkout_idx, enforce_idx)
        checkout_step = job[checkout_idx:enforce_idx]
        self.assertIn("persist-credentials: false", checkout_step)
        enforce_step = job[enforce_idx:]
        self.assertIn("python3 scripts/quint_time_margin.py --enforce-guideline --mode pr", enforce_step)
        self.assertNotIn("GITHUB_TOKEN", enforce_step)
        self.assertNotIn("GH_TOKEN", enforce_step)


DRAFT_READY_PR_2116 = """\
2026-12-21T08:27:21.1765009Z ==> Verifying tools/xtask/specs/draft_ready.qnt (invariant=safe, max_steps=5, timeout=120s, port=53285)
2026-12-21T08:28:31.1785008Z | tools/xtask/specs/draft_ready.qnt | safe      | 5         | 70.00        | 0         | PASS   |
"""
DRAFT_READY = "tools/xtask/specs/draft_ready.qnt"


class EnforceGuidelineTests(unittest.TestCase):
    """Negative control for #2123: PR #2116 ran draft_ready.qnt in 70.00s vs 30s guideline."""

    def run_case(self, elapsed: str, *extra_args: str) -> tuple[int, str]:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "quint-verify").mkdir()
            (root / "quint-verify/draft_ready.json").write_text(
                '{"spec": "%s", "main": "draft_ready", "invariant": "safe", "max_steps": 5, "timeout_sec": 30}'
                % DRAFT_READY,
                encoding="utf-8",
            )
            log = root / "Quint Verify (Changed PR Specs 1_1).log"
            log.write_text(DRAFT_READY_PR_2116.replace("70.00", elapsed), encoding="utf-8")
            out = io.StringIO()
            with redirect_stdout(out):
                code = quint_time_margin.main(
                    ["--log", str(log), "--mode", "pr", "--root", str(root), *extra_args]
                )
            return code, out.getvalue()

    def test_enforce_guideline_fails_on_pr_2116_overrun(self):
        code, out = self.run_case("70.00", "--enforce-guideline")
        self.assertEqual(code, 1)
        self.assertIn("::error title=Quint の時間が目安を超えた::", out)
        self.assertIn("tools/xtask/specs/draft_ready.qnt", out)
        self.assertIn("70.00 秒", out)

    def test_enforce_guideline_boundary_at_100_percent(self):
        code_at, out_at = self.run_case("30.00", "--enforce-guideline")
        self.assertEqual(code_at, 0)
        self.assertIn("::warning title=Quint の時間が目安に近い::", out_at)
        self.assertNotIn("::error", out_at)
        for elapsed in ("30.01", "31.00"):
            with self.subTest(elapsed=elapsed):
                code, out = self.run_case(elapsed, "--enforce-guideline")
                self.assertEqual(code, 1)
                self.assertIn("::error title=Quint の時間が目安を超えた::", out)
                self.assertIn(f"{elapsed} 秒", out)

    def test_enforce_guideline_warns_only_between_80_and_100_percent(self):
        code, out = self.run_case("25.00", "--enforce-guideline")
        self.assertEqual(code, 0)
        self.assertIn("::warning title=Quint の時間が目安に近い::", out)
        self.assertNotIn("::error", out)

    def test_enforce_guideline_passes_when_within_budget(self):
        code, out = self.run_case("12.00", "--enforce-guideline")
        self.assertEqual(code, 0)
        self.assertNotIn("::warning", out)
        self.assertNotIn("::error", out)

    def test_default_mode_without_flag_keeps_warning_only(self):
        code, out = self.run_case("70.00")
        self.assertEqual(code, 0)
        self.assertIn("::warning title=Quint の時間が目安に近い::", out)
        self.assertNotIn("::error", out)

    def test_enforce_guideline_fails_closed_when_log_is_unreadable(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "quint-verify").mkdir()
            missing_log = root / "missing.log"
            out = io.StringIO()
            with redirect_stdout(out):
                code = quint_time_margin.main(
                    ["--log", str(missing_log), "--mode", "pr", "--root", str(root), "--enforce-guideline"]
                )
            self.assertEqual(code, 1)
            self.assertIn("判定できなかったジョブ: 1", out.getvalue())

    def test_enforce_guideline_fails_closed_when_guidelines_are_unreadable(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "quint-verify").mkdir()
            (root / "quint-verify/broken.json").write_text("{not-json", encoding="utf-8")
            log = root / "Quint Verify (Changed PR Specs 1_1).log"
            log.write_text(DRAFT_READY_PR_2116.replace("70.00", "12.00"), encoding="utf-8")
            out = io.StringIO()
            with redirect_stdout(out):
                code = quint_time_margin.main(
                    ["--log", str(log), "--mode", "pr", "--root", str(root), "--enforce-guideline"]
                )
            self.assertEqual(code, 1)
            self.assertIn("判定できなかったジョブ: 1", out.getvalue())

    def test_enforce_guideline_fails_closed_when_job_list_is_unreadable(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "quint-verify").mkdir()
            out = io.StringIO()
            with mock.patch.object(quint_time_margin, "sources", side_effect=RuntimeError("api down")):
                with redirect_stdout(out):
                    code = quint_time_margin.main(["--root", str(root), "--enforce-guideline"])
            self.assertEqual(code, 1)
            self.assertIn("判定できなかったジョブ: 1", out.getvalue())

    def test_enforce_guideline_fails_closed_when_log_has_no_recognized_verification_output(self):
        cases = {
            "empty": "",
            "truncated_setup": "2026-12-21T08:27:00Z Setting up Java...\n",
            "row_without_verifying_marker": (
                "| tools/xtask/specs/draft_ready.qnt | safe | 5 | 70.00 | 0 | PASS |\n"
            ),
        }
        for label, content in cases.items():
            with self.subTest(label=label), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                (root / "quint-verify").mkdir()
                (root / "quint-verify/draft_ready.json").write_text(
                    '{"spec": "%s", "main": "draft_ready", "invariant": "safe", "max_steps": 5, "timeout_sec": 30}'
                    % DRAFT_READY,
                    encoding="utf-8",
                )
                log = root / "Quint Verify (Changed PR Specs 1_1).log"
                log.write_text(content, encoding="utf-8")
                out = io.StringIO()
                with redirect_stdout(out):
                    code = quint_time_margin.main(
                        ["--log", str(log), "--mode", "pr", "--root", str(root), "--enforce-guideline"]
                    )
                self.assertEqual(code, 1)
                self.assertIn("検証結果の行が見つからない", out.getvalue())
                self.assertIn("判定できなかったジョブ: 1", out.getvalue())

    def test_enforce_guideline_fails_closed_when_no_verify_jobs_found(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "quint-verify").mkdir()
            out = io.StringIO()
            with mock.patch.object(quint_time_margin, "sources", return_value=[]):
                with redirect_stdout(out):
                    code = quint_time_margin.main(["--root", str(root), "--enforce-guideline"])
            self.assertEqual(code, 1)
            self.assertIn("測定対象の Quint Verify ジョブが見つからない", out.getvalue())
            self.assertIn("判定できなかったジョブ: 1", out.getvalue())

    def test_enforce_guideline_fails_closed_when_spec_guideline_is_missing(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "quint-verify").mkdir()
            log = root / "Quint Verify (Changed PR Specs 1_1).log"
            log.write_text(DRAFT_READY_PR_2116.replace("70.00", "12.00"), encoding="utf-8")
            out = io.StringIO()
            with redirect_stdout(out):
                code = quint_time_margin.main(
                    ["--log", str(log), "--mode", "pr", "--root", str(root), "--enforce-guideline"]
                )
            self.assertEqual(code, 1)
            self.assertIn("目安が登録されていない仕様: tools/xtask/specs/draft_ready.qnt", out.getvalue())
            self.assertIn("判定できなかったジョブ: 1", out.getvalue())

    def test_default_mode_passes_when_log_is_empty(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "quint-verify").mkdir()
            log = root / "Quint Verify (PR, shard 1_7).log"
            log.write_text("", encoding="utf-8")
            out = io.StringIO()
            with redirect_stdout(out):
                code = quint_time_margin.main(["--log", str(log), "--mode", "pr", "--root", str(root)])
            self.assertEqual(code, 0)
            self.assertIn("判定できなかったジョブ: 0", out.getvalue())


HEAVY_DISPATCH = "tools/xtask/specs/heavy_dispatch.qnt"
COLD_CACHE_PREFETCH_PR_2139 = """\
2026-12-21T17:58:41.6327532Z ==> Verifying quint_verify_prefetch.qnt (invariant=inv, max_steps=1, timeout=300s, port=56365)
2026-12-21T17:58:49.0863147Z quint-verify prefetch: apalache-version=0.62.4 status=downloaded should-save=true
2026-12-21T17:58:50.0513378Z ==> Verifying tools/xtask/specs/heavy_dispatch.qnt (invariant=safe, max_steps=12, timeout=180s, port=41355)
2026-12-21T17:59:19.8532669Z Quint Verify Summary:
2026-12-21T17:59:19.8535712Z | tools/xtask/specs/heavy_dispatch.qnt | safe      | 12        | 29.80        | 0         | PASS   |
"""


class ColdCachePrefetchTests(unittest.TestCase):
    """Regression and negative controls for #2140 (PR #2139 run 50863708989 cold-cache prefetch)."""

    def run_enforce(self, log_text: str) -> tuple[int, str]:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "quint-verify").mkdir()
            (root / "quint-verify/heavy_dispatch.json").write_text(
                '{"spec": "%s", "main": "heavy_dispatch", "invariant": "safe", "max_steps": 12, "timeout_sec": 180}'
                % HEAVY_DISPATCH,
                encoding="utf-8",
            )
            log = root / "Quint_Verify_Changed_PR_Specs_1_5_156992251120.log"
            log.write_text(log_text, encoding="utf-8")
            out = io.StringIO()
            with redirect_stdout(out):
                code = quint_time_margin.main(
                    ["--log", str(log), "--mode", "pr", "--root", str(root), "--enforce-guideline"]
                )
            return code, out.getvalue()

    def test_cold_cache_prefetch_header_is_ignored_under_enforce_guideline(self):
        code, out = self.run_enforce(COLD_CACHE_PREFETCH_PR_2139)
        self.assertEqual(code, 0)
        self.assertIn("目安に近い本: 0、判定できなかったジョブ: 0", out)
        self.assertNotIn("::warning", out)
        self.assertNotIn("::error", out)

    def test_cold_cache_prefetch_still_fails_when_real_spec_exceeds_guideline(self):
        code, out = self.run_enforce(COLD_CACHE_PREFETCH_PR_2139.replace("29.80", "185.00"))
        self.assertEqual(code, 1)
        self.assertIn("::error title=Quint の時間が目安を超えた::", out)
        self.assertIn(HEAVY_DISPATCH, out)
        self.assertIn("185.00 秒", out)
        self.assertIn("目安に近い本: 1、判定できなかったジョブ: 0", out)

    def test_real_unmatched_spec_including_prefetch_basename_still_fails_closed(self):
        for unmatched_spec in (
            "tools/xtask/specs/real_missing.qnt",
            "tools/xtask/specs/quint_verify_prefetch.qnt",
        ):
            with self.subTest(unmatched_spec=unmatched_spec):
                extra_header = (
                    f"2026-12-21T17:58:51.0000000Z ==> Verifying {unmatched_spec} "
                    "(invariant=safe, max_steps=4, timeout=120s, port=41356)\n"
                )
                code, out = self.run_enforce(COLD_CACHE_PREFETCH_PR_2139 + extra_header)
                self.assertEqual(code, 1)
                self.assertIn(f"上限と対にならない仕様: {unmatched_spec}", out)
                self.assertIn("判定できなかったジョブ: 1", out)

    def test_prefetch_only_log_without_real_spec_still_fails_closed(self):
        prefetch_only = (
            "2026-12-21T17:58:41.6327532Z ==> Verifying quint_verify_prefetch.qnt "
            "(invariant=inv, max_steps=1, timeout=300s, port=56365)\n"
            "2026-12-21T17:58:49.0863147Z quint-verify prefetch: "
            "apalache-version=0.62.4 status=downloaded should-save=true\n"
        )
        code, out = self.run_enforce(prefetch_only)
        self.assertEqual(code, 1)
        self.assertIn("検証結果の行が見つからない", out)
        self.assertIn("判定できなかったジョブ: 1", out)


if __name__ == "__main__":
    unittest.main()
