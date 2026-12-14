#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""check_thread_fix_commits が #1340 と #1321 の形を落とし、直しの入った head を通すことを確かめる。"""

from __future__ import annotations

import os
import pathlib
import subprocess
import sys
import tempfile
import unittest
from datetime import datetime, timezone

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))

import check_thread_fix_commits as check  # noqa: E402

SINCE = datetime(2026, 12, 6, tzinfo=timezone.utc)


def git(*args: str) -> str:
    return subprocess.run(["git", *args], check=True, capture_output=True, text=True).stdout.strip()


def commit(path: str, text: str, message: str) -> str:
    pathlib.Path(path).write_text(text, encoding="utf-8")
    git("add", path)
    git("commit", "-q", "-m", message)
    return git("rev-parse", "HEAD")


def thread(body: str, resolved: bool = True, created: str = "2026-12-06T01:00:00Z", author: str = "User") -> dict:
    return {
        "isResolved": resolved,
        "comments": {
            "nodes": [
                {"body": "remove_key が複製の前に削除を公開する", "url": "u0", "createdAt": created},
                {"author": {"__typename": author}, "body": body, "url": "u1", "createdAt": created},
            ]
        },
    }


class CheckThreadFixCommitsTest(unittest.TestCase):
    """PR #1298 の形：old が キューの squash した head（b23c676f8）、fix が返信の引く直し（1f667e72d）。"""

    def setUp(self) -> None:
        self.cwd = os.getcwd()
        self.dir = tempfile.TemporaryDirectory()
        os.chdir(self.dir.name)
        git("init", "-q", "-b", "main")
        git("config", "user.email", "t@example.com")
        git("config", "user.name", "t")
        git("config", "commit.gpgsign", "false")
        self.base = commit("a.txt", "base\n", "base")
        git("switch", "-q", "-c", "pr")
        self.old = commit("b.txt", "old\n", "change")
        self.fix = commit("c.txt", "fix\n", "fix")
        git("switch", "-q", "-c", "rebased", "main")
        commit("d.txt", "main moved\n", "main moved")
        git("cherry-pick", self.old, self.fix)
        self.rebased = git("rev-parse", "HEAD")

    def tearDown(self) -> None:
        os.chdir(self.cwd)
        self.dir.cleanup()

    def run_check(
        self, threads: list[dict], head: str, force_pushes: list[tuple[str, str]] = ()
    ) -> list[check.Violation]:
        history = check.PushedHistory.up_to(head, list(force_pushes), None)
        return check.violations(threads, history, check.FIX_WORDS, require_sha_since=SINCE)

    def test_pr_1298_queued_at_the_old_head_is_rejected(self) -> None:
        threads = [thread(f"対応済み：remove_key は write の中で値を複製してから（{self.fix[:9]}）。")]
        self.assertEqual(self.run_check(threads, self.old), [check.Violation("u1", self.fix[:9])])

    def test_the_head_that_contains_the_fix_passes(self) -> None:
        threads = [thread(f"対応済み：（{self.fix[:9]}）")]
        self.assertEqual(self.run_check(threads, self.fix), [])

    def test_a_fix_rebased_by_a_force_push_passes(self) -> None:
        threads = [thread(f"対応済み：（{self.fix[:9]}）")]
        self.assertEqual(self.run_check(threads, self.rebased, [(self.fix, self.rebased)]), [])
        self.assertEqual(self.run_check(threads, self.rebased), [check.Violation("u1", self.fix[:9])])

    def test_a_fix_squashed_and_then_changed_again_passes_through_the_chain_of_force_pushes(self) -> None:
        git("switch", "-q", "-c", "squashed", self.base)
        git("merge", "-q", "--squash", self.fix)
        git("commit", "-q", "-m", "squashed")
        squashed = git("rev-parse", "HEAD")
        git("switch", "-q", "-c", "rewritten", self.base)
        rewritten = commit("c.txt", "rewritten\n", "rewritten")
        threads = [thread(f"対応済み：（{self.fix[:9]}）")]
        pushes = [(self.fix, squashed), (squashed, rewritten)]
        self.assertEqual(self.run_check(threads, rewritten, pushes), [])

    def test_a_force_push_off_the_path_to_the_head_does_not_count(self) -> None:
        threads = [thread(f"対応済み：（{self.fix[:9]}）")]
        self.assertEqual(
            self.run_check(threads, self.old, [(self.fix, self.rebased)]), [check.Violation("u1", self.fix[:9])]
        )

    def test_a_commit_that_was_never_pushed_is_rejected(self) -> None:
        threads = [thread("修正しました（abcdef123）")]
        self.assertEqual(self.run_check(threads, self.fix), [check.Violation("u1", "abcdef123")])

    def test_pr_1321_a_fix_claim_without_a_sha_is_rejected_after_the_cutoff(self) -> None:
        threads = [thread("対応済み：UNWRAPPERS に unwrap_or を足した。")]
        self.assertEqual(self.run_check(threads, self.fix), [check.Violation("u1", None)])

    def test_a_fix_claim_without_a_sha_before_the_cutoff_passes(self) -> None:
        threads = [thread("対応済み：UNWRAPPERS に unwrap_or を足した。", created="2026-12-05T23:59:59Z")]
        self.assertEqual(self.run_check(threads, self.fix), [])

    def test_the_comment_that_opens_a_thread_is_not_a_reply(self) -> None:
        opened = thread("確認しました（直さない）：理由。")
        opened["comments"]["nodes"][0]["body"] = "修正済みの箇所でも同じ問題が起きる。"
        self.assertEqual(self.run_check([opened], self.fix), [])

    def test_a_thread_with_more_replies_than_one_page_fails(self) -> None:
        long = thread("確認しました（直さない）：理由。")
        long["comments"]["totalCount"] = 101
        self.assertEqual(self.run_check([long], self.fix), [check.UnreadReplies("u0", 101)])

    def test_a_bot_reply_that_claims_a_fix_without_a_sha_is_not_read(self) -> None:
        threads = [thread("修正済み：ありがとうございます。", author="Bot")]
        self.assertEqual(self.run_check(threads, self.fix), [])

    def test_an_all_digit_sha_counts_only_when_it_names_a_commit(self) -> None:
        git("switch", "-q", "-c", "digits", self.old)
        for attempt in range(10_000):
            sha = commit("e.txt", f"{attempt}\n", f"digits {attempt}")
            if sha[:7].isdigit():
                break
        else:
            self.fail("no commit with an all-digit abbreviation")
        self.assertEqual(self.run_check([thread(f"対応済み：（{sha[:7]}）")], sha), [])
        self.assertEqual(
            self.run_check([thread(f"対応済み：（{sha[:7]}）")], self.old), [check.Violation("u1", sha[:7])]
        )
        self.assertEqual(
            self.run_check([thread("対応済み：run 47595341765 で確かめた。")], self.old), [check.Violation("u1", None)]
        )

    def test_explanations_unresolved_threads_and_words_inside_text_are_ignored(self) -> None:
        threads = [
            thread("確認しました（直さない）：原典も同じ順で、1f667e72d とは関係しない。"),
            thread("確認しました（別 issue）：#1340 に切り出した。"),
            thread("対応済み：（abcdef123）", resolved=False),
            thread(f"Workflow succeeded on {self.fix[:9]}; 対応済み"),
        ]
        self.assertEqual(self.run_check(threads, self.old), [])

    def test_pr_1948_a_hash_of_another_repository_after_the_first_sentence_is_not_a_fix(self) -> None:
        threads = [
            thread(
                f"対応済み（{self.fix[:9]}）。reactive-streams/reactive-streams-jvm v1.0.4"
                "（944163a4b2477a2bebaaada86b0ba910b6302f2f）の4つの検証クラスから、移した試験を選んだ。"
            )
        ]
        self.assertEqual(self.run_check(threads, self.fix), [])

    def test_an_unpushed_fix_in_the_first_sentence_is_still_rejected(self) -> None:
        threads = [thread("対応済み（abcdef123）。原典は 944163a4b2477a2bebaaada86b0ba910b6302f2f。")]
        self.assertEqual(self.run_check(threads, self.fix), [check.Violation("u1", "abcdef123")])

    def test_a_commit_of_this_repository_after_the_first_sentence_still_counts(self) -> None:
        git("switch", "-q", "-c", "elsewhere", self.base)
        other = commit("f.txt", "elsewhere\n", "not on the PR")
        threads = [thread(f"対応済み（{self.fix[:9]}）。あわせて {other[:9]} も直した。")]
        self.assertEqual(self.run_check(threads, self.fix), [check.Violation("u1", other[:9])])

    def test_a_reply_whose_only_hashes_are_of_other_repositories_cites_no_fix(self) -> None:
        threads = [thread("対応済み：原典に合わせた。原典は 944163a4b2477a2bebaaada86b0ba910b6302f2f。")]
        self.assertEqual(self.run_check(threads, self.fix), [check.Violation("u1", None)])

    def test_a_hash_in_the_first_sentence_is_read_as_the_fix(self) -> None:
        threads = [thread(f"対応済み：944163a4b2477a2bebaaada86b0ba910b6302f2f に合わせた（{self.fix[:9]}）。")]
        self.assertEqual(
            self.run_check(threads, self.fix), [check.Violation("u1", "944163a4b2477a2bebaaada86b0ba910b6302f2f")]
        )

    def test_english_fix_keywords_require_pushed_sha_case_insensitively(self) -> None:
        for reply in (
            f"Fixed in {self.fix[:9]}.",
            f"FIXED: moved clone inside write ({self.fix[:9]}).",
            f"resolved ({self.fix[:9]})",
            f"Addressed in {self.fix[:9]}",
            f"Updated: {self.fix[:9]}",
            f"Implemented in {self.fix[:9]}.",
            f"Applied in {self.fix[:9]}.",
        ):
            with self.subTest(reply=reply):
                self.assertEqual(self.run_check([thread(reply)], self.fix), [])
                self.assertEqual(self.run_check([thread(reply)], self.old), [check.Violation("u1", self.fix[:9])])

    def test_english_fix_keywords_without_sha_are_rejected_after_cutoff(self) -> None:
        for reply in (
            "Fixed: moved clone inside write.",
            "Resolved: updated the guard.",
            "Addressed.",
            "Updated the doc comment.",
            "Implemented the missing check.",
            "Applied the suggestion.",
        ):
            with self.subTest(reply=reply):
                self.assertEqual(self.run_check([thread(reply)], self.fix), [check.Violation("u1", None)])

    def test_english_first_sentence_boundary_handles_filenames_and_external_hashes(self) -> None:
        passing = [
            thread(f"Fixed in {self.fix[:9]}. Upstream Pekko is at 944163a4b2477a2bebaaada86b0ba910b6302f2f."),
            thread(f"Fixed foo.rs in {self.fix[:9]}. Upstream is 944163a4b2477a2bebaaada86b0ba910b6302f2f."),
            thread(f"Fixed in {self.fix[:9]}! Upstream is 944163a4b2477a2bebaaada86b0ba910b6302f2f."),
            thread(f"Fixed in {self.fix[:9]}? Upstream is 944163a4b2477a2bebaaada86b0ba910b6302f2f."),
        ]
        self.assertEqual(self.run_check(passing, self.fix), [])
        failing = [thread("Fixed foo.rs in abcdef123. Upstream is 944163a4b2477a2bebaaada86b0ba910b6302f2f.")]
        self.assertEqual(self.run_check(failing, self.fix), [check.Violation("u1", "abcdef123")])

    def test_english_explanations_and_non_boundary_prefixes_are_ignored(self) -> None:
        threads = [
            thread("Acknowledged: matches upstream Pekko, keeping as-is."),
            thread("Confirmed: 1f667e72d is unrelated to this change."),
            thread("Verified: unreachable under the current invariant."),
            thread("Explained: intentional for no_std compatibility."),
            thread("Kept as-is: required by Pekko v2.0.0 semantics."),
            thread("No change: already fixed in upstream."),
            thread("Out of scope: tracked in #1340."),
            thread("Deferred to follow-up PR."),
            thread("Fixed-width integers are intentional here."),
            thread("Fixedly ordered by design."),
            thread("Addressing this in a separate issue."),
            thread("Updatedness is guaranteed by the caller."),
            thread("See above; fixed in upstream."),
        ]
        self.assertEqual(self.run_check(threads, self.old), [])

    def test_english_later_sentence_explicit_fix_claim_is_still_checked(self) -> None:
        self.assertEqual(
            self.run_check([thread(f"Fixed in {self.fix[:9]}! Also fixed in abcdef123.")], self.fix),
            [check.Violation("u1", "abcdef123")],
        )
        self.assertEqual(
            self.run_check([thread(f"Fixed in {self.fix[:9]}. Also resolved in abcdef123.")], self.fix),
            [check.Violation("u1", "abcdef123")],
        )
        self.assertEqual(
            self.run_check(
                [
                    thread(
                        f"Fixed in {self.fix[:9]}! Unfixed upstream issue 944163a4b2477a2bebaaada86b0ba910b6302f2f."
                    ),
                    thread(
                        f"Fixed in {self.fix[:9]}. Upstream fixed this in 944163a4b2477a2bebaaada86b0ba910b6302f2f."
                    ),
                    thread(
                        f"Fixed in {self.fix[:9]}. Applied the upstream pattern from 944163a4b2477a2bebaaada86b0ba910b6302f2f."
                    ),
                    thread(
                        f"Fixed in {self.fix[:9]}. The test was updated for 944163a4b2477a2bebaaada86b0ba910b6302f2f."
                    ),
                ],
                self.fix,
            ),
            [],
        )


if __name__ == "__main__":
    unittest.main()
