#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Controls for bug_pr_shift_left.py on commits of a temporary repository and a fake GitHub.

The negative controls are the bodies of PRs that closed bugs of
the table of docs/design/bug-shift-left.md before the heading existed.
"""

import contextlib
import io
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import bug_pr_shift_left  # noqa: E402
from bug_pr_mbt_test import FakeGitHub, Repository, issue, pull_request  # noqa: E402

REPO = "owner/repo"
CHECK = "tools/syn-check/src/rules/lock_callback.rs"

# PR #916 closed four bugs of the table (#863 #864 #866 #867) with no shift-left section.
PR_916 = """## Why

testkit の dead letter 警告を Pekko v2.0.0 の `TestEventListener.scala:569–580` に合わせる。

## Verification

- MBT 対象外：#877 の C 区分。既存の配送とフィルタ照合を通る文面・値の修正と出力で、購読や照合の状態遷移は変わらない。

Closes #863
Closes #864
Closes #866
Closes #867
"""

# PR #1320 closed #1282, found by the lock-callback rule, also with no section.
PR_1320 = """## 変更の理由

`Switch` が action を再入できないロックの中で呼ぶので、action から同じ `Switch` を操作すると止まる。

## 影響範囲

`switch_value.rs` の action の呼び出し。

Closes #1282
"""

HEADING = "## 未然に防げなかった理由（シフトレフト）"


def section(*lines):
    return "\n".join([HEADING, "", *lines, "", "## 検証", "", "- 段 #9: 設計"]) + "\n"


class ShiftLeftTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.repo = Repository(Path(directory.name))
        self.repo.write("README.md", "base\n")
        self.base = self.repo.commit("base")
        self.repo.checkout(self.base, "topic")

    def run_pr(self, body, issues, number=10, enforce=True, since=None, created_at="2026-12-07T00:00:00Z"):
        head = self.repo.commit("pr")
        pull = {**pull_request(number, body, [issue(n) for n in issues], head), "createdAt": created_at}
        github = FakeGitHub({number: pull})
        output, errors = io.StringIO(), io.StringIO()
        options = [*(["--enforce"] if enforce else []), *(["--since", since] if since else []), "--annotate"]
        argv = [
            "--root",
            str(self.repo.root),
            "--repo",
            REPO,
            *options,
            "pr",
            "--number",
            str(number),
            "--base",
            self.base,
            "--expect-head",
            head,
        ]
        with contextlib.redirect_stdout(output), contextlib.redirect_stderr(errors):
            code = bug_pr_shift_left.main(argv, graphql=github)
        return code, output.getvalue(), errors.getvalue()

    def statuses(self, body, issues, changes=()):
        for path in changes:
            self.repo.write(path, "changed\n")
        head = self.repo.commit("pr")
        verdict = bug_pr_shift_left.judge(
            10, tuple(issues), body, bug_pr_shift_left.changed_paths(self.repo.root, self.base, head)
        )
        return {item.issue: (item.status, item.details) for item in verdict.issues}

    def test_the_bodies_of_past_bug_prs_fail(self):
        code, output, errors = self.run_pr(PR_916, (863, 864, 866, 867))
        self.assertEqual(code, 1)
        self.assertIn("見出し「未然に防げなかった理由（シフトレフト）」がない", output)
        self.assertEqual(errors.count("::error"), 4)
        self.assertEqual(self.run_pr(PR_1320, (1282,))[0], 1)

    def test_a_check_in_this_diff_passes(self):
        body = PR_1320 + section("- 段 #1282: 静的検査", f"- 足す検査 #1282: `{CHECK}`")
        [(status, details)] = self.statuses(body, (1282,), changes=(CHECK,)).values()
        self.assertEqual(status, "ok", details)

    def test_a_directory_does_not_count(self):
        for directory in ("tools/syn-check/", "tools/syn-check", "crates/"):
            with self.subTest(directory=directory):
                body = PR_1320 + section("- 段 #1282: 静的検査", f"- 足す検査 #1282: `{directory}`")
                self.assertEqual(self.statuses(body, (1282,), changes=(CHECK,))[1282][0], "missing")

    def test_a_path_outside_this_diff_fails(self):
        body = PR_1320 + section("- 段 #1282: 静的検査", f"- 足す検査 #1282: `{CHECK}`")
        status, details = self.statuses(body, (1282,))[1282]
        self.assertEqual(status, "missing")
        self.assertIn("この PR の差分にない", details[0])

    def test_another_issue_passes_and_the_bug_itself_does_not(self):
        self.assertEqual(
            self.statuses(
                PR_1320 + section("- 段 #1282: 静的検査", "- 足す検査 #1282: lock-callback を既定で有効にする #1287"),
                (1282,),
            )[1282][0],
            "ok",
        )
        self.assertEqual(
            self.statuses(PR_1320 + section("- 段 #1282: 静的検査", "- 足す検査 #1282: #1282 で直す"), (1282,))[1282][
                0
            ],
            "missing",
        )

    def test_nothing_fails(self):
        for value in ("", "なし", "（なし）", "特になし", "N/A", "-"):
            with self.subTest(value=value):
                status, details = self.statuses(
                    PR_1320 + section("- 段 #1282: 設計", f"- 足す検査 #1282: {value}"), (1282,)
                )[1282]
                self.assertEqual(status, "missing")
                self.assertIn("空か「なし」だけ", details[0])

    def test_a_reason_passes_for_a_human_to_confirm(self):
        body = PR_1320 + section(
            "- 段 #1282: レビュー", "- 足さない理由 #1282: 原典の Spec に観測するケースが無く、型でも表せない"
        )
        status, _ = self.statuses(body, (1282,))[1282]
        self.assertEqual(status, "reason")
        code, _, errors = self.run_pr(body, (1282,))
        self.assertEqual(code, 0)
        self.assertIn("::notice", errors)

    def test_an_empty_reason_or_both_fields_fail(self):
        self.assertEqual(
            self.statuses(PR_1320 + section("- 段 #1282: 設計", "- 足さない理由 #1282: なし"), (1282,))[1282][0],
            "missing",
        )
        both = section("- 段 #1282: 設計", "- 足す検査 #1282: #1287", "- 足さない理由 #1282: 型で表せない")
        self.assertIn("両方", self.statuses(PR_1320 + both, (1282,))[1282][1][0])

    def test_the_stage_is_required_and_one_of_the_list(self):
        self.assertIn(
            "`段 #1282:` がない", self.statuses(PR_1320 + section("- 足す検査 #1282: #1287"), (1282,))[1282][1][0]
        )
        self.assertIn(
            "どれでもない",
            self.statuses(PR_1320 + section("- 段 #1282: 運", "- 足す検査 #1282: #1287"), (1282,))[1282][1][0],
        )

    def test_one_stage_per_bug(self):
        body = PR_1320 + section("- 段 #1282: 設計", "- 段 #1282: CI・運用", "- 足す検査 #1282: #1287")
        status, details = self.statuses(body, (1282,))[1282]
        self.assertEqual(status, "missing")
        self.assertIn("2 行ある", details[0])

    def test_every_closed_bug_is_judged_on_its_own(self):
        lines = [f"- 段 #{n}: 設計" for n in (863, 864, 866, 867)] + [
            f"- 足す検査 #{n}: #2000" for n in (863, 864, 866)
        ]
        statuses = self.statuses(PR_916 + section(*lines), (863, 864, 866, 867))
        self.assertEqual([statuses[n][0] for n in (863, 864, 866, 867)], ["ok", "ok", "ok", "missing"])

    def test_lines_outside_the_section_and_in_code_blocks_do_not_count(self):
        outside = (
            PR_1320
            + "- 段 #1282: 設計\n- 足す検査 #1282: #1287\n"
            + section("```", "- 段 #1282: 設計", "- 足す検査 #1282: #1287", "```")
        )
        status, details = self.statuses(outside, (1282,))[1282]
        self.assertEqual(status, "missing")
        self.assertIn("`段 #1282:` がない", details[0])

    def test_a_deeper_heading_stays_in_the_section(self):
        body = PR_1320 + section("### 根拠", "- 段 #1282: 静的検査", "- 足す検査 #1282: #1287")
        self.assertEqual(self.statuses(body, (1282,))[1282][0], "ok")

    def test_an_entry_for_an_issue_the_pr_does_not_close_is_noted(self):
        body = PR_1320 + section("- 段 #1282: 静的検査", "- 足す検査 #1282: #1287", "- 段 #7: 設計")
        verdict = bug_pr_shift_left.judge(10, (1282,), body, frozenset())
        self.assertEqual(verdict.notes, ("#7 の記載があるが、この PR が閉じる bug issue ではない",))

    def test_a_pr_without_bug_issues_is_out_of_scope(self):
        code, output, _ = self.run_pr("本文", ())
        self.assertEqual(code, 0)
        self.assertIn("対象外", output)

    def test_prs_created_before_the_check_came_in_are_out_of_scope(self):
        since = "2026-12-06T12:00:00Z"
        code, output, _ = self.run_pr(PR_1320, (1282,), since=since, created_at="2026-12-06T11:59:59Z")
        self.assertEqual(code, 0)
        self.assertIn("より前に作られた PR で、検査の対象外", output)
        self.assertEqual(self.run_pr(PR_1320, (1282,), since=since, created_at="2026-12-06T12:00:00Z")[0], 1)
        code, output, errors = self.run_pr(PR_1320, (1282,), since=since, created_at=None)
        self.assertEqual(code, 0)
        self.assertIn("判定不能", output)
        self.assertIn("::warning", errors)

    def test_the_cutoff_needs_a_time_zone(self):
        with self.assertRaises(SystemExit), contextlib.redirect_stderr(io.StringIO()):
            self.run_pr(PR_1320, (1282,), since="2026-12-06T12:00:00")

    def test_report_mode_succeeds(self):
        self.assertEqual(self.run_pr(PR_1320, (1282,), enforce=False)[0], 0)

    def test_the_failure_names_the_fix(self):
        _, output, _ = self.run_pr(PR_1320, (1282,))
        self.assertIn("最新の run を再実行するか、新しい head を push する", output)

    def test_english_shift_left_section_passes_for_check_and_reason(self):
        en_check = (
            "## Why This Was Not Caught Earlier (Shift-Left)\n\n"
            "- Stage #1282: Static Check\n"
            f"- Check #1282: `{CHECK}`\n"
        )
        [(status, details)] = self.statuses(en_check, (1282,), changes=(CHECK,)).values()
        self.assertEqual(status, "ok", details)

        en_reason = (
            "## Why This Was Not Caught Earlier (Shift-Left)\n\n"
            "- Stage #1282: Review\n"
            "- No-check reason #1282: One-off wording fix with no state transition.\n"
        )
        [(status, details)] = self.statuses(en_reason, (1282,)).values()
        self.assertEqual(status, "reason", details)

    def test_english_shift_left_section_rejects_unknown_stage_and_empty_check(self):
        bad_stage = (
            "## Why This Was Not Caught Earlier (Shift-Left)\n\n"
            "- Stage #1282: UnknownStage\n"
            f"- Check #1282: `{CHECK}`\n"
        )
        self.assertEqual(self.statuses(bad_stage, (1282,), changes=(CHECK,))[1282][0], "missing")

        empty_check = "## Why This Was Not Caught Earlier (Shift-Left)\n\n- Stage #1282: Design\n- Check #1282: none\n"
        self.assertEqual(self.statuses(empty_check, (1282,))[1282][0], "missing")

    def test_english_headings_stages_and_formatting_pass(self):
        self.repo.write(CHECK, "changed\n")
        head = self.repo.commit("pr")
        changed = bug_pr_shift_left.changed_paths(self.repo.root, self.base, head)

        for heading in (
            "## Shift-Left Analysis",
            "## Why This Was Not Prevented Earlier",
            "## shift-left analysis",
            "## WHY THIS WAS NOT PREVENTED EARLIER",
        ):
            with self.subTest(heading=heading):
                body = f"{heading}\n\n- Stage #1282: Static Analysis\n- Added Check #1282: `{CHECK}`\n"
                verdict = bug_pr_shift_left.judge(10, (1282,), body, changed)
                self.assertTrue(verdict.passed, verdict)
                self.assertEqual(verdict.issues[0].status, "ok")

        for stage in (
            "Design",
            "Spec",
            "Quint",
            "Static Analysis",
            "Test Strength",
            "Review",
            "CI/Ops",
            "static analysis",
            "ci/ops",
        ):
            with self.subTest(stage=stage):
                body = f"## Shift-Left Analysis\n\n- Stage #1282: {stage}\n- Added Check #1282: #1287\n"
                verdict = bug_pr_shift_left.judge(10, (1282,), body, changed)
                self.assertTrue(verdict.passed, verdict)
                self.assertEqual(verdict.issues[0].status, "ok")

        for lines in (
            ("- **Stage #1282**: Static Analysis", f"- **Added Check #1282**: `{CHECK}`"),
            ("- **Stage #1282:** Design", "- **Added Check #1282:** #1287"),
            ("- **Stage** #1282: Test Strength", "- **Added Check** #1282: #1287"),
            ("- stage #1282: review", "- added check #1282: #1287"),
        ):
            with self.subTest(lines=lines):
                body = "## Shift-Left Analysis\n\n" + "\n".join(lines) + "\n"
                verdict = bug_pr_shift_left.judge(10, (1282,), body, changed)
                self.assertTrue(verdict.passed, verdict)
                self.assertEqual(verdict.issues[0].status, "ok")

    def test_english_reason_not_added_passes_for_human_confirmation(self):
        body = (
            "## Why This Was Not Prevented Earlier\n\n"
            "- **Stage #1282**: Review\n"
            "- **Reason Not Added #1282**: Edge case is external to static rules\n"
        )
        status, _ = self.statuses(body, (1282,))[1282]
        self.assertEqual(status, "reason")
        code, _, errors = self.run_pr(body, (1282,))
        self.assertEqual(code, 0)
        self.assertIn("::notice", errors)

    def test_english_strict_validation_rejects_invalid_inputs(self):
        for value in ("", "N/A", "n/a", "none", "None", "-"):
            with self.subTest(kind="added_check", value=value):
                body = f"## Shift-Left Analysis\n\n- Stage #1282: Design\n- Added Check #1282: {value}\n"
                status, details = self.statuses(body, (1282,))[1282]
                self.assertEqual(status, "missing")
                self.assertIn("空か「なし」だけ", details[0])
            with self.subTest(kind="reason_not_added", value=value):
                body = f"## Shift-Left Analysis\n\n- Stage #1282: Design\n- Reason Not Added #1282: {value}\n"
                status, details = self.statuses(body, (1282,))[1282]
                self.assertEqual(status, "missing")
                self.assertIn("空か「なし」だけ", details[0])

        for bad_stage in ("Testing", "Ops", "Lint", "Unknown"):
            with self.subTest(bad_stage=bad_stage):
                body = f"## Shift-Left Analysis\n\n- Stage #1282: {bad_stage}\n- Added Check #1282: #1287\n"
                status, details = self.statuses(body, (1282,))[1282]
                self.assertEqual(status, "missing")
                self.assertIn("どれでもない", details[0])

        for dup_body in (
            "## Shift-Left Analysis\n\n- Stage #1282: Design\n- Stage #1282: CI/Ops\n- Added Check #1282: #1287\n",
            "## Shift-Left Analysis\n\n- 段 #1282: 設計\n- Stage #1282: Design\n- Added Check #1282: #1287\n",
        ):
            with self.subTest(dup_body=dup_body):
                status, details = self.statuses(dup_body, (1282,))[1282]
                self.assertEqual(status, "missing")
                self.assertIn("2 行ある", details[0])

        for both_body in (
            "## Shift-Left Analysis\n\n- Stage #1282: Design\n- Added Check #1282: #1287\n- Reason Not Added #1282: Not representable\n",
            "## Shift-Left Analysis\n\n- Stage #1282: Design\n- Added Check #1282: #1287\n- 足さない理由 #1282: 型で表せない\n",
        ):
            with self.subTest(both_body=both_body):
                status, details = self.statuses(both_body, (1282,))[1282]
                self.assertEqual(status, "missing")
                self.assertIn("両方", details[0])

        outside_diff = f"## Shift-Left Analysis\n\n- Stage #1282: Static Analysis\n- Added Check #1282: `{CHECK}`\n"
        self.assertEqual(self.statuses(outside_diff, (1282,))[1282][0], "missing")
        self_ref = "## Shift-Left Analysis\n\n- Stage #1282: Static Analysis\n- Added Check #1282: #1282\n"
        self.assertEqual(self.statuses(self_ref, (1282,))[1282][0], "missing")
        in_fence = "## Shift-Left Analysis\n\n```\n- Stage #1282: Design\n- Added Check #1282: #1287\n```\n"
        self.assertEqual(self.statuses(in_fence, (1282,))[1282][0], "missing")

    def test_bold_closing_markers_do_not_bypass_reason_validation(self):
        for body in (
            "## Shift-Left Analysis\n\n- Stage #1282: Design\n- **Reason Not Added #1282: N/A**\n",
            "## Shift-Left Analysis\n\n- Stage #1282: Design\n- **Reason Not Added #1282: **\n",
            "## Shift-Left Analysis\n\n- Stage #1282: Design\n- **Reason Not Added #1282**: **N/A**\n",
            "## Shift-Left Analysis\n\n- Stage #1282: Design\n- **Reason Not Added #1282**: **\n",
            "## Shift-Left Analysis\n\n- Stage #1282: Design\n- **Reason Not Added #1282: unclosed\n",
        ):
            with self.subTest(body=body):
                status, _ = self.statuses(body, (1282,))[1282]
                self.assertEqual(status, "missing")

        valid = (
            "## Shift-Left Analysis\n\n- **Stage #1282: Design**\n- **Reason Not Added #1282: External invariant**\n"
        )
        status, details = self.statuses(valid, (1282,))[1282]
        self.assertEqual(status, "reason")
        self.assertIn("External invariant", details[1])
        self.assertNotIn("**", details[1])

    def test_multi_commit_rebase_merge_group_uses_full_pr_span(self):
        self.repo.write(CHECK, "changed in commit 1\n")
        self.repo.commit("pr 21 commit 1")
        self.repo.write("README.md", "commit 2\n")
        pr21_head = self.repo.commit("pr 21 commit 2")
        self.repo.write("README.md", "pr 22 commit 1\n")
        pr22_head = self.repo.commit("pr 22 commit 1")

        body21 = PR_1320 + section("- 段 #1282: 静的検査", f"- 足す検査 #1282: `{CHECK}`")
        body22 = PR_1320 + section("- 段 #1282: 静的検査", f"- 足す検査 #1282: `{CHECK}`")
        github = FakeGitHub(
            {
                21: {**pull_request(21, body21, [issue(1282)], "pr21"), "createdAt": "2026-12-07T00:00:00Z"},
                22: {**pull_request(22, body22, [issue(1282)], "pr22"), "createdAt": "2026-12-07T00:00:00Z"},
            },
            [
                {
                    "baseCommit": {"oid": self.base},
                    "headCommit": {"oid": pr21_head},
                    "pullRequest": {"number": 21, "commits": {"totalCount": 2}},
                },
                {
                    "baseCommit": {"oid": pr21_head},
                    "headCommit": {"oid": pr22_head},
                    "pullRequest": {"number": 22, "commits": {"totalCount": 1}},
                },
            ],
        )
        head_ref = f"refs/heads/gh-readonly-queue/main/pr-22-{self.base}"
        verdicts = bug_pr_shift_left.evaluate_merge_group(
            self.repo.root, github, REPO, self.base, pr22_head, head_ref
        )
        self.assertEqual(
            [(v.number, v.passed, v.indeterminate) for v in verdicts],
            [(21, True, None), (22, False, None)],
        )

    def test_a_merge_group_behind_an_unsynthesized_entry_is_judged(self):
        self.repo.write(CHECK, "changed\n")
        head = self.repo.commit("pr 21")
        body = PR_1320 + section("- 段 #1282: 静的検査", f"- 足す検査 #1282: `{CHECK}`")
        pulls = {21: {**pull_request(21, body, [issue(1282)], "pr21"), "createdAt": "2026-12-07T00:00:00Z"}}
        for state in ("UNMERGEABLE", "QUEUED"):
            with self.subTest(state=state):
                queue = [
                    {
                        "state": state,
                        "baseCommit": {"oid": self.base},
                        "headCommit": None,
                        "pullRequest": {"number": 30, "commits": {"totalCount": 1}},
                    },
                    {
                        "state": "AWAITING_CHECKS",
                        "baseCommit": {"oid": self.base},
                        "headCommit": {"oid": head},
                        "pullRequest": {"number": 21, "commits": {"totalCount": 1}},
                    },
                ]
                head_ref = f"refs/heads/gh-readonly-queue/main/pr-21-{self.base}"
                [verdict] = bug_pr_shift_left.evaluate_merge_group(
                    self.repo.root, FakeGitHub(pulls, queue), REPO, self.base, head, head_ref
                )
                self.assertEqual((verdict.number, verdict.passed, verdict.indeterminate), (21, True, None))


if __name__ == "__main__":
    unittest.main()
