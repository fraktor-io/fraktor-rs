#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Tests for scripts/check_ignored_tests.py (#1557).

The replayed tree is crates/actor/bundle/tests/ask_spec.rs as #1328 left it
(41f159ea9): six tests ignored for #1299, #1300 and #1301. #1346 closed the
three issues and removed the six ignores; the tree before it, read against
the issues it closes, is the negative control of the `pr` rule.

The second replayed change is #1770 (3fa0910b0) as it added
crates/actor-testkit-typed/bundle/tests/stash_spec.rs:583, an ignore for
#1713 that #1806 had closed hours before the merge (#1923). Read against
#1713 as CLOSED it fails the `pr` and `merge-group` rules; as OPEN it passes.
"""

from __future__ import annotations

import contextlib
import io
import re
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import check_ignored_tests as checker  # noqa: E402

REPO = "fraktor-io/fraktor-rs"
ASK_SPEC_1328 = """\
#[test]
#[ignore = "#1299: an ask to a terminated recipient waits for its deadline instead of failing at once"]
fn ask_to_terminated_recipient_fails_at_once() {}

#[test]
#[ignore = "#1300: a zero timeout ends in AskTimedOut instead of failing as an illegal argument"]
fn zero_timeout_is_an_illegal_argument() {}

#[test]
#[ignore = "#1301: the ask timeout message names no target, deadline or message type"]
fn timeout_message_names_the_target() {}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn replay_matches_quint() {}
"""
ASK_SPEC_1346 = re.sub(r'#\[ignore = "#\d+: [^"]*"\]\n', "", ASK_SPEC_1328)


STASH_SPEC_BEFORE_1770 = """\
#[test]
fn unstashing_must_signal_post_stop_to_the_new_behavior_on_failure() {}
"""
STASH_SPEC_1770 = (
    STASH_SPEC_BEFORE_1770
    + """
#[test]
#[ignore = "https://github.com/fraktor-io/fraktor-rs/issues/1713"]
fn unstashing_must_signal_post_stop_to_the_latest_unstashed_behavior_on_failure() {
  let kit = ActorTestKit::new("StashSpec");
}
"""
)
STASH_SPEC = "crates/actor-testkit-typed/bundle/tests/stash_spec.rs"


def reasons(text: str) -> list[str | None]:
    return [ignore.reason for ignore in checker.scan_text("a.rs", text)]


class ScanTests(unittest.TestCase):
    def test_reads_the_reason_of_each_form(self):
        text = (
            '#[ignore = "plain"]\nfn a() {}\n'
            '  #[ignore =\n      "split over lines"]\nfn b() {}\n'
            '#[ignore = r#"raw "quoted""#]\nfn c() {}\n'
            '#[cfg_attr(miri, ignore = "slow under miri")]\nfn d() {}\n'
        )
        self.assertEqual(reasons(text), ["plain", "split over lines", 'raw "quoted"', "slow under miri"])

    def test_an_ignore_without_a_reason_is_a_violation(self):
        text = '#[ignore]\nfn a() {}\n#[ignore = ""]\nfn b() {}\n#[ignore = "  "]\nfn c() {}\n#[cfg_attr(miri, ignore)]\nfn d() {}\n'
        violations = checker.missing_reasons(checker.scan_text("a.rs", text))
        self.assertEqual([violation.ignore.line for violation in violations], [1, 3, 5, 7])

    def test_text_in_comments_strings_and_other_attributes_does_not_count(self):
        text = (
            "// #[ignore]\n"
            'let fixture = "#[ignore]";\n'
            "#[ignore_this_attribute]\n"
            '#[cfg_attr(feature = "ignore", test)]\n'
            "/// #[ignore]\n"
            'let raw = r#"\n#[ignore]\n"#;\n'
            "/* outer /* inner */\n#[ignore]\n*/\n"
            "let quote = '\"'; let lifetime: &'static str = \"\";\n"
        )
        self.assertEqual(reasons(text), [])

    def test_an_ignore_after_another_attribute_on_the_same_line_counts(self):
        ignores = checker.scan_text(
            "a.rs", 'fn x() {}\n#[test] #[ignore] fn skipped() {}\n#[test] #[ignore = "why"] fn other() {}\n'
        )
        self.assertEqual([(ignore.line, ignore.reason) for ignore in ignores], [(2, None), (3, "why")])

    def test_a_nested_cfg_attr_is_read(self):
        text = '#[cfg_attr(unix, cfg_attr(test, ignore))]\nfn a() {}\n#[cfg_attr(unix, cfg_attr(test, ignore = "#5"))]\nfn b() {}\n'
        self.assertEqual(reasons(text), [None, "#5"])

    def test_comments_around_the_equals_sign_are_skipped(self):
        self.assertEqual(reasons('#[ignore /* a */ = /* b */ "requires quint"]\nfn a() {}\n'), ["requires quint"])

    def test_escapes_of_a_plain_string_are_decoded_and_a_raw_string_is_kept(self):
        ignores = checker.scan_text(
            "a.rs", '#[ignore = "\\t"]\nfn a() {}\n#[ignore = "\\x231300"]\nfn b() {}\n#[ignore = r"\\t"]\nfn c() {}\n'
        )
        self.assertEqual([ignore.reason for ignore in ignores], ["\t", "#1300", "\\t"])
        self.assertEqual([violation.ignore.line for violation in checker.missing_reasons(ignores)], [1])
        self.assertEqual(ignores[1].issues(REPO), (1300,))

    def test_only_an_ignore_in_the_attribute_list_of_cfg_attr_counts(self):
        text = (
            "#[cfg_attr(test, doc = stringify!(ignore))]\nfn a() {}\n"
            "#[cfg_attr(not(ignore), inline)]\nfn b() {}\n"
            '#[cfg_attr(miri, inline, ignore = "slow")]\nfn c() {}\n'
        )
        self.assertEqual(reasons(text), ["slow"])

    def test_an_attribute_split_over_lines_is_read(self):
        with tempfile.TemporaryDirectory() as tmp:
            repo = GitRepo(Path(tmp))
            repo.commit("#[test]\n#[\n    ignore\n]\nfn skipped() {}\n", "split")
            code, out = run(["--root", tmp])
        self.assertEqual(code, 1, out)
        self.assertIn("ask_spec.rs:2: #[ignore] に理由が無い", out)

    def test_a_raw_identifier_is_the_same_attribute(self):
        text = '#[r#ignore = "#1300"]\nfn a() {}\n#[cfg_attr(test, r#ignore)]\nfn b() {}\n#[r#cfg_attr(test, ignore = "x")]\nfn c() {}\n'
        self.assertEqual(reasons(text), ["#1300", None, "x"])

    def test_issue_references(self):
        ignore = checker.Ignore(
            "a.rs",
            1,
            "#1299, https://github.com/fraktor-io/fraktor-rs/issues/1300 and https://github.com/fraktor-io/fraktor-rs/pull/1301,"
            " not https://github.com/apache/pekko/issues/1302, abc#7 or &#8",
        )
        self.assertEqual(ignore.issues(REPO), (1299, 1300, 1301))
        self.assertEqual(
            checker.Ignore("a.rs", 1, "https://GitHub.com/fraktor-io/fraktor-rs/issues/1713").issues(REPO), (1713,)
        )
        self.assertEqual(checker.Ignore("a.rs", 1, None).issues(REPO), ())


class GitRepo:
    def __init__(self, root: Path):
        self.root = root
        self.git("init", "-q", "-b", "main")
        self.git("config", "user.email", "t@example.com")
        self.git("config", "user.name", "t")

    def git(self, *args: str) -> str:
        return subprocess.run(
            ["git", "-C", str(self.root), *args], check=True, capture_output=True, text=True
        ).stdout.strip()

    def commit(self, text: str, message: str, path: str = "crates/actor/bundle/tests/ask_spec.rs") -> str:
        path = self.root / path
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")
        self.git("add", "-A")
        self.git("commit", "-q", "-m", message)
        return self.git("rev-parse", "HEAD")


def pull_request(number: int, closing: list[int], head: str = "0" * 40) -> dict:
    nodes = [
        {
            "number": issue,
            "repository": {"nameWithOwner": REPO},
            "labels": {"totalCount": 1, "nodes": [{"name": "bug"}]},
        }
        for issue in closing
    ]
    return {
        "repository": {
            "nameWithOwner": REPO,
            "defaultBranchRef": {"name": "main"},
            "pullRequest": {
                "number": number,
                "body": "",
                "createdAt": "2026-12-06T00:00:00Z",
                "baseRefName": "main",
                "headRefOid": head,
                "closingIssuesReferences": {
                    "totalCount": len(nodes),
                    "pageInfo": {"hasNextPage": False, "endCursor": None},
                    "nodes": nodes,
                },
            },
        }
    }


def run(argv: list[str], graphql=None, graphql_response=None) -> tuple[int, str]:
    out = io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
        code = checker.main(argv, graphql=graphql, graphql_response=graphql_response)
    return code, out.getvalue()


class PullRequestRuleTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.repo = GitRepo(Path(self.tmp.name))

    def tearDown(self):
        self.tmp.cleanup()

    def test_1346_without_removing_the_ignores_fails_and_as_merged_passes(self):
        self.repo.commit(ASK_SPEC_1346, "base")
        before = self.repo.commit(ASK_SPEC_1328, "#1328")
        after = self.repo.commit(ASK_SPEC_1346, "#1346")

        def graphql(query, variables):
            self.assertIn("excludeUserLinked: false", query)
            self.assertEqual(variables["number"], 1346)
            return pull_request(1346, [1299, 1300, 1301])

        def graphql_response(_query, _variables):
            return {
                "data": {
                    "repository": {"n1299": {"state": "OPEN"}, "n1300": {"state": "OPEN"}, "n1301": {"state": "OPEN"}}
                }
            }

        code, out = run(
            ["--root", self.tmp.name, "--tree", before, "pr", "--repo", REPO, "--number", "1346"],
            graphql=graphql,
            graphql_response=graphql_response,
        )
        self.assertEqual(code, 1, out)
        self.assertEqual(out.count("この PR（#1346）が閉じる"), 3, out)
        code, out = run(
            ["--root", self.tmp.name, "--tree", after, "pr", "--repo", REPO, "--number", "1346"],
            graphql=graphql,
            graphql_response=graphql_response,
        )
        self.assertEqual(code, 0, out)

    def test_an_ignore_for_an_issue_the_pr_does_not_close_passes(self):
        self.repo.commit(ASK_SPEC_1346, "base")
        self.repo.commit(ASK_SPEC_1328, "#1328")
        code, out = run(
            ["--root", self.tmp.name, "pr", "--repo", REPO, "--number", "1328"],
            graphql=lambda _q, _v: pull_request(1328, [1271]),
            graphql_response=lambda _q, _v: {
                "data": {
                    "repository": {"n1299": {"state": "OPEN"}, "n1300": {"state": "OPEN"}, "n1301": {"state": "OPEN"}}
                }
            },
        )
        self.assertEqual(code, 0, out)

    def test_a_merge_group_takes_the_closing_issues_of_every_pr_in_it(self):
        base = self.repo.commit(ASK_SPEC_1328, "base")
        first = self.repo.commit(ASK_SPEC_1328 + "\n// first\n", "pr 20")
        head = self.repo.commit(ASK_SPEC_1328 + "\n// first\n// second\n", "pr 21")
        entries = {
            "repository": {
                "mergeQueue": {
                    "entries": {
                        "totalCount": 2,
                        "pageInfo": {"hasNextPage": False, "endCursor": None},
                        "nodes": [
                            {
                                "baseCommit": {"oid": base},
                                "headCommit": {"oid": first},
                                "pullRequest": {"number": 20, "commits": {"totalCount": 1}},
                            },
                            {
                                "baseCommit": {"oid": first},
                                "headCommit": {"oid": head},
                                "pullRequest": {"number": 21, "commits": {"totalCount": 1}},
                            },
                        ],
                    }
                }
            }
        }

        def graphql(query, variables):
            if "mergeQueue" in query:
                return entries
            return pull_request(variables["number"], [1300] if variables["number"] == 20 else [])

        code, out = run(
            [
                "--root",
                self.tmp.name,
                "merge-group",
                "--repo",
                REPO,
                "--base",
                base,
                "--head",
                head,
                "--head-ref",
                f"refs/heads/gh-readonly-queue/main/pr-21-{head}",
            ],
            graphql=graphql,
        )
        self.assertEqual(code, 1, out)
        self.assertIn("ask_spec.rs:6: このマージグループの PR が閉じる #1300", out)

    def test_a_multi_commit_rebase_merge_group_collects_closing_issues_across_all_prs(self):
        base = self.repo.commit(ASK_SPEC_1328, "base")
        self.repo.commit(ASK_SPEC_1328 + "\n// pr 20 commit 1\n", "pr 20 (1/2)")
        pr20_head = self.repo.commit(ASK_SPEC_1328 + "\n// pr 20 commit 2\n", "pr 20 (2/2)")
        self.repo.commit(ASK_SPEC_1328 + "\n// pr 21 commit 1\n", "pr 21 (1/2)")
        pr21_head = self.repo.commit(ASK_SPEC_1328 + "\n// pr 21 commit 2\n", "pr 21 (2/2)")
        entries = {
            "repository": {
                "mergeQueue": {
                    "entries": {
                        "totalCount": 2,
                        "pageInfo": {"hasNextPage": False, "endCursor": None},
                        "nodes": [
                            {
                                "baseCommit": {"oid": base},
                                "headCommit": {"oid": pr20_head},
                                "pullRequest": {"number": 20, "commits": {"totalCount": 2}},
                            },
                            {
                                "baseCommit": {"oid": pr20_head},
                                "headCommit": {"oid": pr21_head},
                                "pullRequest": {"number": 21, "commits": {"totalCount": 2}},
                            },
                        ],
                    }
                }
            }
        }

        def graphql(query, variables):
            if "mergeQueue" in query:
                return entries
            return pull_request(variables["number"], [1300] if variables["number"] == 20 else [])

        code, out = run(
            [
                "--root",
                self.tmp.name,
                "merge-group",
                "--repo",
                REPO,
                "--base",
                base,
                "--head",
                pr21_head,
                "--head-ref",
                f"refs/heads/gh-readonly-queue/main/pr-21-{pr21_head}",
            ],
            graphql=graphql,
        )
        self.assertEqual(code, 1, out)
        self.assertIn("ask_spec.rs:6: このマージグループの PR が閉じる #1300", out)

    def run_behind_a_null_head(self, state: str) -> tuple[int, str]:
        """Run PR #21's merge group behind PR #30, for which GitHub built no headCommit."""
        base = self.repo.commit(ASK_SPEC_1328, "base")
        head = self.repo.commit(ASK_SPEC_1328 + "\n// pr 21\n", "pr 21")
        nodes = [
            {
                "state": state,
                "baseCommit": {"oid": base},
                "headCommit": None,
                "pullRequest": {"number": 30, "commits": {"totalCount": 1}},
            },
            {
                "state": "AWAITING_CHECKS",
                "baseCommit": {"oid": base},
                "headCommit": {"oid": head},
                "pullRequest": {"number": 21, "commits": {"totalCount": 1}},
            },
        ]
        page = {"totalCount": len(nodes), "pageInfo": {"hasNextPage": False, "endCursor": None}, "nodes": nodes}

        def graphql(query, variables):
            if "mergeQueue" in query:
                return {"repository": {"mergeQueue": {"entries": page}}}
            self.assertEqual(variables["number"], 21)
            return pull_request(21, [1300])

        head_ref = f"refs/heads/gh-readonly-queue/main/pr-21-{base}"
        group = ["merge-group", "--repo", REPO, "--base", base, "--head", head, "--head-ref", head_ref]
        return run(["--root", self.tmp.name, *group], graphql=graphql)

    def test_a_merge_group_behind_an_unsynthesized_entry_reads_only_its_own_prs(self):
        for state in ("UNMERGEABLE", "QUEUED"):
            with self.subTest(state=state):
                code, out = self.run_behind_a_null_head(state)
                self.assertEqual(code, 1, out)
                self.assertIn("ask_spec.rs:6: このマージグループの PR が閉じる #1300", out)

    def test_a_merge_group_behind_an_active_entry_without_a_head_commit_is_status_2(self):
        checker.ATTEMPTS, attempts = 1, checker.ATTEMPTS
        try:
            code, out = self.run_behind_a_null_head("AWAITING_CHECKS")
        finally:
            checker.ATTEMPTS = attempts
        self.assertEqual(code, 2, out)
        self.assertIn("headCommit または pullRequest.number がない", out)

    def test_an_unreadable_pr_is_status_2(self):
        self.repo.commit(ASK_SPEC_1328, "#1328")

        def graphql(_query, _variables):
            raise checker.Indeterminate("HTTP 502")

        checker.ATTEMPTS, attempts = 1, checker.ATTEMPTS
        try:
            code, out = run(["--root", self.tmp.name, "pr", "--repo", REPO, "--number", "1"], graphql=graphql)
        finally:
            checker.ATTEMPTS = attempts
        self.assertEqual(code, 2, out)


class ClosedIssueInChangeTests(unittest.TestCase):
    """#1923: an ignore the change adds names an issue that is already closed."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.repo = GitRepo(Path(self.tmp.name))
        self.repo.commit(ASK_SPEC_1328, "main")
        self.base = self.repo.commit(STASH_SPEC_BEFORE_1770, "before #1770", STASH_SPEC)
        self.head = self.repo.commit(STASH_SPEC_1770, "#1770", STASH_SPEC)
        self.queried: list[str] = []

    def tearDown(self):
        self.tmp.cleanup()

    def states(self, state_1713: str):
        def graphql_response(query, _variables):
            self.queried.append(query)
            return {"data": {"repository": {"n1713": {"state": state_1713}}}}

        return graphql_response

    def run_pr(self, state_1713: str) -> tuple[int, str]:
        return run(
            ["--root", self.tmp.name, "pr", "--repo", REPO, "--number", "1770"],
            graphql=lambda _q, _v: pull_request(1770, [1395]),
            graphql_response=self.states(state_1713),
        )

    def test_the_ignore_1770_added_for_the_closed_1713_fails_the_pr(self):
        code, out = self.run_pr("CLOSED")
        self.assertEqual(code, 1, out)
        self.assertIn("stash_spec.rs:5: #1713 は閉じている（CLOSED）", out)

    def test_the_same_ignore_for_an_open_issue_passes(self):
        code, out = self.run_pr("OPEN")
        self.assertEqual(code, 0, out)

    def test_ignores_the_change_does_not_add_are_not_read(self):
        # ask_spec.rs cites #1299-#1301 but is untouched: GitHub is read for #1713 alone.
        self.run_pr("OPEN")
        self.assertEqual(len(self.queried), 1)
        self.assertIn("n1713:", self.queried[0])
        self.assertNotIn("n1299:", self.queried[0])

    def test_a_change_that_adds_no_cited_ignore_reads_no_state(self):
        self.repo.commit(STASH_SPEC_1770 + "\n// unrelated\n", "later", STASH_SPEC)

        def graphql_response(_query, _variables):
            raise AssertionError("no added ignore names an issue")

        code, out = run(
            ["--root", self.tmp.name, "pr", "--repo", REPO, "--number", "1"],
            graphql=lambda _q, _v: pull_request(1, []),
            graphql_response=graphql_response,
        )
        self.assertEqual(code, 0, out)

    def test_the_merge_group_reads_the_change_from_its_base(self):
        entries = {
            "repository": {
                "mergeQueue": {
                    "entries": {
                        "totalCount": 1,
                        "pageInfo": {"hasNextPage": False, "endCursor": None},
                        "nodes": [
                            {
                                "baseCommit": {"oid": self.base},
                                "headCommit": {"oid": self.head},
                                "pullRequest": {"number": 1770, "commits": {"totalCount": 1}},
                            }
                        ],
                    }
                }
            }
        }

        def graphql(query, variables):
            return entries if "mergeQueue" in query else pull_request(variables["number"], [1395])

        code, out = run(
            [
                "--root",
                self.tmp.name,
                "merge-group",
                "--repo",
                REPO,
                "--base",
                self.base,
                "--head",
                self.head,
                "--head-ref",
                f"refs/heads/gh-readonly-queue/main/pr-1770-{self.head}",
            ],
            graphql=graphql,
            graphql_response=self.states("CLOSED"),
        )
        self.assertEqual(code, 1, out)
        self.assertIn("stash_spec.rs:5: #1713 は閉じている（CLOSED）", out)

    def test_an_added_line_that_looks_like_a_file_header_keeps_the_file(self):
        # A raw string line `++ marker` shows as `+++ marker` in the diff body.
        text = 'const MARKER: &str = r"\n++ marker\n";\n' + STASH_SPEC_1770
        self.repo.commit(text, "header-like body line", STASH_SPEC)
        code, out = run(
            ["--root", self.tmp.name, "pr", "--repo", REPO, "--number", "1", "--diff-base", self.base],
            graphql=lambda _q, _v: pull_request(1, []),
            graphql_response=self.states("CLOSED"),
        )
        self.assertEqual(code, 1, out)
        self.assertIn("#1713 は閉じている（CLOSED）", out)

    def test_an_ignore_added_inside_a_multi_line_cfg_attr_is_read(self):
        before = STASH_SPEC_BEFORE_1770 + '\n#[test]\n#[cfg_attr(\n  miri,\n  ignore = "miri is slow"\n)]\nfn a() {}\n'
        after = before.replace('  ignore = "miri is slow"\n', '  ignore = "miri is slow",\n  ignore = "#1713"\n')
        base = self.repo.commit(before, "cfg_attr", STASH_SPEC)
        self.repo.commit(after, "cfg_attr ignore", STASH_SPEC)
        code, out = run(
            ["--root", self.tmp.name, "pr", "--repo", REPO, "--number", "1", "--diff-base", base],
            graphql=lambda _q, _v: pull_request(1, []),
            graphql_response=self.states("CLOSED"),
        )
        self.assertEqual(code, 1, out)
        self.assertIn("stash_spec.rs:5: #1713 は閉じている（CLOSED）", out)

    def test_a_line_added_elsewhere_in_a_cfg_attr_leaves_its_old_ignore_alone(self):
        before = STASH_SPEC_BEFORE_1770 + '\n#[test]\n#[cfg_attr(\n  miri,\n  ignore = "#1713"\n)]\nfn a() {}\n'
        after = before.replace("  miri,\n", "  miri,\n  // slow under miri\n")
        base = self.repo.commit(before, "cfg_attr", STASH_SPEC)
        self.repo.commit(after, "comment in cfg_attr", STASH_SPEC)

        def graphql_response(_query, _variables):
            raise AssertionError("the ignore for #1713 was there before the change")

        code, out = run(
            ["--root", self.tmp.name, "pr", "--repo", REPO, "--number", "1", "--diff-base", base],
            graphql=lambda _q, _v: pull_request(1, []),
            graphql_response=graphql_response,
        )
        self.assertEqual(code, 0, out)

    def test_a_comment_added_inside_a_multi_line_ignore_leaves_it_alone(self):
        before = STASH_SPEC_BEFORE_1770 + '\n#[test]\n#[\n  ignore = "#1713"\n]\nfn a() {}\n'
        after = before.replace("#[\n", "#[\n  // waits for the fix\n")
        base = self.repo.commit(before, "multi-line ignore", STASH_SPEC)
        self.repo.commit(after, "comment in ignore", STASH_SPEC)

        def graphql_response(_query, _variables):
            raise AssertionError("the ignore for #1713 was there before the change")

        code, out = run(
            ["--root", self.tmp.name, "pr", "--repo", REPO, "--number", "1", "--diff-base", base],
            graphql=lambda _q, _v: pull_request(1, []),
            graphql_response=graphql_response,
        )
        self.assertEqual(code, 0, out)

    def test_a_conditional_ignore_turned_unconditional_is_new(self):
        before = STASH_SPEC_BEFORE_1770 + '\n#[test]\n#[cfg_attr(\n  miri,\n  ignore = "#1713"\n)]\nfn a() {}\n'
        after = before.replace('#[cfg_attr(\n  miri,\n  ignore = "#1713"\n)]', '#[\n  ignore = "#1713"\n]')
        base = self.repo.commit(before, "conditional", STASH_SPEC)
        self.repo.commit(after, "unconditional", STASH_SPEC)
        code, out = run(
            ["--root", self.tmp.name, "pr", "--repo", REPO, "--number", "1", "--diff-base", base],
            graphql=lambda _q, _v: pull_request(1, []),
            graphql_response=self.states("CLOSED"),
        )
        self.assertEqual(code, 1, out)
        self.assertIn("stash_spec.rs:5: #1713 は閉じている（CLOSED）", out)

    def test_a_moved_ignore_is_not_new(self):
        moved = "// moved below a comment\n" + STASH_SPEC_1770
        base = self.repo.git("rev-parse", "HEAD")
        self.repo.commit(moved, "move", STASH_SPEC)

        def graphql_response(_query, _variables):
            raise AssertionError("the ignore for #1713 was there before the change")

        code, out = run(
            ["--root", self.tmp.name, "pr", "--repo", REPO, "--number", "1", "--diff-base", base],
            graphql=lambda _q, _v: pull_request(1, []),
            graphql_response=graphql_response,
        )
        self.assertEqual(code, 0, out)

    def test_without_a_tree_the_change_runs_to_the_working_tree(self):
        self.repo.commit(STASH_SPEC_BEFORE_1770, "back to before", STASH_SPEC)
        base = self.repo.git("rev-parse", "HEAD")
        (Path(self.tmp.name) / STASH_SPEC).write_text(STASH_SPEC_1770, encoding="utf-8")
        (Path(self.tmp.name) / "crates" / "new_spec.rs").write_text(
            '#[test]\n#[ignore = "#1713"]\nfn b() {}\n', encoding="utf-8"
        )
        code, out = run(
            ["--root", self.tmp.name, "pr", "--repo", REPO, "--number", "1", "--diff-base", base],
            graphql=lambda _q, _v: pull_request(1, []),
            graphql_response=self.states("CLOSED"),
        )
        self.assertEqual(code, 1, out)
        self.assertIn("stash_spec.rs:5: #1713 は閉じている（CLOSED）", out)
        self.assertIn("new_spec.rs:2: #1713 は閉じている（CLOSED）", out)

    def test_an_unreadable_diff_base_is_status_2(self):
        code, out = run(
            ["--root", self.tmp.name, "pr", "--repo", REPO, "--number", "1770", "--diff-base", "0" * 40],
            graphql=lambda _q, _v: pull_request(1770, []),
        )
        self.assertEqual(code, 2, out)


class OfflineRuleTests(unittest.TestCase):
    def test_an_untracked_file_is_read(self):
        with tempfile.TemporaryDirectory() as tmp:
            repo = GitRepo(Path(tmp))
            repo.commit(ASK_SPEC_1346, "#1346")
            (Path(tmp) / "new_test.rs").write_text("#[test]\n#[ignore]\nfn a() {}\n", encoding="utf-8")
            code, out = run(["--root", tmp])
        self.assertEqual(code, 1, out)
        self.assertIn("new_test.rs:2: #[ignore] に理由が無い", out)


class ClosedRuleTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.repo = GitRepo(Path(self.tmp.name))

    def tearDown(self):
        self.tmp.cleanup()

    def test_closed_and_missing_numbers_fail_and_open_ones_pass(self):
        self.repo.commit(ASK_SPEC_1328, "#1328")

        def graphql_response(query, _variables):
            self.assertIn("n1299:", query)
            return {
                "data": {"repository": {"n1299": {"state": "CLOSED"}, "n1300": {"state": "OPEN"}, "n1301": None}},
                "errors": [{"type": "NOT_FOUND", "path": ["repository", "n1301"]}],
            }

        code, out = run(["--root", self.tmp.name, "closed", "--repo", REPO], graphql_response=graphql_response)
        self.assertEqual(code, 1, out)
        self.assertIn("ask_spec.rs:2: #1299 は閉じている（CLOSED）", out)
        self.assertIn("ask_spec.rs:10: #1301 は issue にも PR にも無い", out)
        self.assertNotIn("#1300", out.split("ignored tests:")[0])

    def test_another_graphql_error_is_status_2(self):
        self.repo.commit(ASK_SPEC_1328, "#1328")
        checker.ATTEMPTS, attempts = 1, checker.ATTEMPTS
        try:
            code, out = run(
                ["--root", self.tmp.name, "closed", "--repo", REPO],
                graphql_response=lambda _q, _v: {"data": None, "errors": [{"type": "RATE_LIMITED"}]},
            )
        finally:
            checker.ATTEMPTS = attempts
        self.assertEqual(code, 2, out)

    def test_without_issue_references_github_is_not_read(self):
        self.repo.commit(ASK_SPEC_1346, "#1346")

        def graphql_response(_query, _variables):
            raise AssertionError("no issue to read")

        code, out = run(["--root", self.tmp.name, "closed", "--repo", REPO], graphql_response=graphql_response)
        self.assertEqual(code, 0, out)


if __name__ == "__main__":
    unittest.main()
