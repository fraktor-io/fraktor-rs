#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Controls for bug_pr_mbt.py on commits of a temporary repository and a fake GitHub."""

import contextlib
import io
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))

import bug_pr_mbt  # noqa: E402
import bug_pr_mbt_github  # noqa: E402
import bug_pr_mbt_routes  # noqa: E402
import mbt_registry  # noqa: E402
from mbt_registry_fixture import READERS, write_registry  # noqa: E402

REPO = "owner/repo"
SPEC = "crates/demo/specs/demo.qnt"
OTHER_SPEC = "crates/demo/specs/other.qnt"
FIXTURE = "crates/demo/tests/demo_traces.json"
SOURCE = "crates/demo/tests/demo_replay_test.rs"

QNT = """module demo {
  var state: int
  action init = state' = 0
  action step = state' = state + 1
  // aTest checks one step
  run aTest = init.then(step)
  run bTest = init.then(step).then(step)
  run cTest = init
  run dTest = init.then(step)
}
"""

RUST = """#[test]
fn a_replay() {
    replay("aTest");
}

#[test]
fn b_replay() {
    replay("bTest");
}

#[test]
fn shared_replay() {
    for run in ["cTest", "dTest"] { replay(run); }
}
"""

FIXTURES = {"aTest": [0, 1], "bTest": [0, 1, 2], "cTest": [0], "dTest": [0, 1]}


def target(issue, run, replay):
    return {"issue": issue, "behavior": run, "spec": SPEC, "module": "demo", "run": run, "replay": replay}


TARGETS = {
    "targets": {
        "bug-1": target(1, "aTest", "a"),
        "bug-2": target(2, "bTest", "b"),
        "bug-3": target(3, "cTest", "shared"),
        "bug-4": target(4, "dTest", "shared"),
    },
    "retired": {},
}


def replay(test):
    return {
        "source": SOURCE,
        "package": "demo",
        "target": "demo_replay_test",
        "test": test,
        "job": "check",
        "step": "cargo test",
        "fixture": FIXTURE,
    }


REPLAYS = {SPEC: {"a": replay("a_replay"), "b": replay("b_replay"), "shared": replay("shared_replay")}}


class Repository:
    def __init__(self, root):
        self.root = root
        self.git("init", "-q", "-b", "main")
        self.git("config", "user.email", "test@example.invalid")
        self.git("config", "user.name", "test")

    def git(self, *args):
        return subprocess.check_output(["git", "-C", str(self.root), *args], text=True).strip()

    def write(self, path, text):
        if path in READERS:
            write_registry(self.root, path, text)
            return
        destination = self.root / path
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_text(text if isinstance(text, str) else json.dumps(text, indent=2), encoding="utf-8")

    def edit(self, path, old, new):
        text = (self.root / path).read_text(encoding="utf-8")
        assert old in text, old
        self.write(path, text.replace(old, new, 1))

    def commit(self, message="change"):
        self.git("add", "-A")
        self.git("commit", "-q", "--allow-empty", "-m", message)
        return self.git("rev-parse", "HEAD")

    def checkout(self, ref, branch=None):
        self.git("checkout", "-q", *(("-b", branch) if branch else ()), ref)


def pull_request(number, body, issues, head="h", base_ref="main"):
    return {"number": number, "body": body, "baseRefName": base_ref, "headRefOid": head, "issues": issues}


def issue(number, labels=("bug",), repository=REPO):
    return {
        "number": number,
        "repository": {"nameWithOwner": repository},
        "labels": {"totalCount": len(labels), "nodes": [{"name": label} for label in labels]},
    }


class FakeGitHub:
    """Answers the two queries the checker sends, page by page."""

    def __init__(self, pulls, queue=(), page_size=50):
        self.pulls = pulls
        self.queue = list(queue)
        self.page_size = page_size
        self.calls = 0
        self.on_call = None

    def __call__(self, query, variables):
        self.calls += 1
        if self.on_call:
            self.on_call(self)
        if "mergeQueue" in query:
            return {
                "repository": {
                    "mergeQueue": {
                        "entries": {
                            "totalCount": len(self.queue),
                            "pageInfo": {"hasNextPage": False, "endCursor": None},
                            "nodes": self.queue,
                        }
                    }
                }
            }
        pull = self.pulls.get(variables["number"])
        if pull is None:
            return {"repository": {"nameWithOwner": REPO, "defaultBranchRef": {"name": "main"}, "pullRequest": None}}
        if "closingIssuesReferences" not in query:
            labels = pull.get("labels", [])
            return {
                "repository": {
                    "pullRequest": {
                        "labels": {
                            "totalCount": pull.get("labelCount", len(labels)),
                            "nodes": [{"name": label} for label in labels],
                        }
                    }
                }
            }
        start = int(variables.get("after") or 0)
        issues = pull["issues"]
        page = issues[start : start + self.page_size]
        has_next = start + self.page_size < len(issues)
        closing = {
            "totalCount": pull.get("totalCount", len(issues)),
            "pageInfo": {"hasNextPage": has_next, "endCursor": str(start + self.page_size) if has_next else None},
            "nodes": page,
        }
        fields = {
            key: value for key, value in pull.items() if key not in ("issues", "totalCount", "labels", "labelCount")
        }
        return {
            "repository": {
                "nameWithOwner": REPO,
                "defaultBranchRef": {"name": "main"},
                "pullRequest": {**fields, "closingIssuesReferences": closing},
            }
        }


class BugPullRequestTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.repo = Repository(Path(directory.name))
        self.repo.write(mbt_registry.TARGETS_FILE, TARGETS)
        self.repo.write(mbt_registry.REPLAYS_FILE, REPLAYS)
        self.repo.write(SPEC, QNT)
        self.repo.write(OTHER_SPEC, "module other {\n  val x = 1\n}\n")
        self.repo.write(FIXTURE, FIXTURES)
        self.repo.write(SOURCE, RUST)
        self.base = self.repo.commit("base")
        self.repo.checkout(self.base, "topic")

    def run_pr(self, body, issues, number=10, enforce=False, base_ref="main", github=None):
        head = self.repo.commit("pr")
        github = github or FakeGitHub({number: pull_request(number, body, issues, head, base_ref)})
        output = io.StringIO()
        argv = [
            "--root",
            str(self.repo.root),
            "--repo",
            REPO,
            *(["--enforce"] if enforce else []),
            "pr",
            "--number",
            str(number),
            "--base",
            self.base,
            "--expect-head",
            head,
        ]
        with contextlib.redirect_stdout(output):
            code = bug_pr_mbt.main(argv, graphql=github)
        return code, output.getvalue()

    def verdict(self, body, issues=(1,)):
        head = self.repo.commit("pr")
        github = FakeGitHub({10: pull_request(10, body, [issue(number) for number in issues], head)})
        [verdict] = bug_pr_mbt.evaluate_pull_request(self.repo.root, github, REPO, 10, self.base, head)
        return verdict

    def assert_missing(self, verdict, text):
        self.assertIsNone(verdict.indeterminate)
        self.assertFalse(verdict.passed, verdict)
        self.assertIn(text, "\n".join(detail for issue in verdict.issues for detail in issue.details))

    # --- routes -----------------------------------------------------------

    def test_a_change_to_another_route_of_the_same_files_does_not_satisfy(self):
        self.repo.edit(
            SPEC, "run bTest = init.then(step).then(step)", "run bTest = init.then(step).then(step).then(step)"
        )
        self.repo.write(FIXTURE, {**FIXTURES, "bTest": [0, 1, 2, 3]})
        self.repo.edit(SOURCE, 'replay("bTest");', 'replay("bTest"); replay("bTest");')
        self.assert_missing(self.verdict("MBT #1: bug-1"), "経路の内容の追加・変更がない")

    def test_a_change_to_the_named_run_satisfies(self):
        self.repo.edit(SPEC, "run aTest = init.then(step)", "run aTest = init.then(step).then(step)")
        verdict = self.verdict("MBT #1: bug-1")
        self.assertTrue(verdict.passed, verdict)
        self.assertIn(f"`{SPEC}` の `demo::aTest`", verdict.issues[0].details[0])

    def test_the_run_and_test_names_resolve_to_the_target(self):
        self.repo.write(FIXTURE, {**FIXTURES, "aTest": [0, 1, 1]})
        for body in (
            "MBT #1: aTest",
            "- MBT #1：`a_replay`",
            "MBT #1 a_replay。",
            "MBT #1：bug-1（`aTest`、再生 `a_replay`、負の対照 `a_mutant`）",
            "MBT #1：`demo::aTest`（再生 `a`）と負の対照",
            "MBT #1：a・other-mutant（`a_replay`）",
            "MBT #1：`crates/demo/specs/demo.qnt` の `aTest`。登録は `ledger/mbt-targets/bug-1.json`。",
        ):
            with self.subTest(body=body):
                self.assertTrue(self.verdict(body).passed, body)

    def test_prose_without_a_matching_target_still_fails(self):
        self.repo.write(FIXTURE, {**FIXTURES, "aTest": [0, 1, 1]})
        self.assert_missing(self.verdict("MBT #1：日本語の説明だけで対象がない"), "対象一覧にない")
        self.assert_missing(self.verdict("MBT #1：bug-2（別の issue の対象）"), "#2 の対象で #1 の対象ではない")

    def test_shared_replay_id_does_not_fail_when_sibling_target_is_unchanged(self):
        sibling = dict(TARGETS["targets"]["bug-1"], run="bTest", fixture_key="bTest")
        self.repo.write(f"{mbt_registry.TARGETS_DIR}/bug-1-sibling.json", sibling)
        self.base = self.repo.commit("add sibling target sharing replay a")
        self.repo.write(FIXTURE, {**FIXTURES, "aTest": [0, 1, 1]})
        for body in ("MBT #1：bug-1（`aTest`、再生 `a`）", "MBT #1：a"):
            with self.subTest(body=body):
                self.assertTrue(self.verdict(body).passed, body)
        self.assert_missing(self.verdict("MBT #1：bug-1-sibling（再生 `a`）"), "経路の内容の追加・変更がない")

    def test_separate_broad_names_for_the_same_issue_are_each_checked(self):
        self.repo.write(f"{mbt_registry.TARGETS_DIR}/bug-1-b.json", dict(TARGETS["targets"]["bug-2"], issue=1))
        self.base = self.repo.commit("add second target for issue 1 with replay b")
        self.repo.write(FIXTURE, {**FIXTURES, "aTest": [0, 1, 1]})
        for body in ("MBT #1：a_replay b_replay", "MBT #1：bug-1 b_replay"):
            with self.subTest(body=body):
                self.assert_missing(self.verdict(body), "経路の内容の追加・変更がない")

    def test_a_comment_only_change_does_not_satisfy(self):
        self.repo.edit(SPEC, "run aTest = init.then(step)", "run aTest = /* checked */ init.then(step) // one step")
        self.repo.edit(SOURCE, 'replay("aTest");', 'replay("aTest"); // aTest')
        self.assert_missing(self.verdict("MBT #1: bug-1"), "経路の内容の追加・変更がない")

    def test_removing_a_nested_rust_comment_does_not_satisfy(self):
        self.repo.write(SOURCE, "/* outer /* inner */ { */\n" + RUST)
        self.base = self.repo.commit("add a nested block comment")
        self.repo.write(SOURCE, RUST)
        self.assert_missing(self.verdict("MBT #1: bug-1"), "経路の内容の追加・変更がない")

        self.repo.edit(SOURCE, 'replay("aTest");', 'replay("aTest"); check();')
        verdict = self.verdict("MBT #1: bug-1")
        self.assertTrue(verdict.passed, verdict)
        self.assertIn(f"`{SOURCE}` の `a_replay`", verdict.issues[0].details[0])

    def test_removing_a_raw_c_string_outside_the_replay_does_not_satisfy(self):
        self.repo.write(SOURCE, 'const UNUSED: &core::ffi::CStr = cr#"a" { "b"#;\n' + RUST)
        self.base = self.repo.commit("raw C string before the replay")
        self.repo.write(SOURCE, RUST)
        self.assert_missing(self.verdict("MBT #1: bug-1"), "経路の内容の追加・変更がない")

        self.repo.edit(SOURCE, 'replay("aTest");', 'replay("aTest"); check();')
        verdict = self.verdict("MBT #1: bug-1")
        self.assertTrue(verdict.passed, verdict)
        self.assertIn(f"`{SOURCE}` の `a_replay`", verdict.issues[0].details[0])

    def test_an_unrelated_spec_does_not_satisfy(self):
        self.repo.write(OTHER_SPEC, "module other {\n  val x = 2\n}\n")
        self.assert_missing(self.verdict("MBT #1: bug-1"), "経路の内容の追加・変更がない")

    def test_a_move_with_the_row_updated_does_not_satisfy(self):
        moved = "crates/demo/specs/moved.qnt"
        self.repo.git("mv", SPEC, moved)
        targets = json.loads(json.dumps(TARGETS))
        for row in targets["targets"].values():
            row["spec"] = moved
        self.repo.write(mbt_registry.TARGETS_FILE, targets)
        self.repo.write(mbt_registry.REPLAYS_FILE, {moved: REPLAYS[SPEC]})
        self.assert_missing(self.verdict("MBT #1: bug-1"), "経路の内容の追加・変更がない")

    def test_a_move_under_a_new_row_does_not_satisfy(self):
        moved = "crates/demo/specs/moved.qnt"
        self.repo.git("mv", SPEC, moved)
        targets = json.loads(json.dumps(TARGETS))
        for row in targets["targets"].values():
            row["spec"] = moved
        targets["targets"]["bug-5"] = {**targets["targets"]["bug-1"], "issue": 5}
        self.repo.write(mbt_registry.TARGETS_FILE, targets)
        self.repo.write(mbt_registry.REPLAYS_FILE, {moved: REPLAYS[SPEC]})
        self.assert_missing(self.verdict("MBT #5: bug-5", issues=(5,)), "経路の内容の追加・変更がない")

    def test_a_removal_does_not_satisfy(self):
        self.repo.git("rm", "-q", SPEC)
        self.assert_missing(self.verdict("MBT #1: bug-1"), f"head に `{SPEC}` の `demo::aTest` がない")

    def test_the_fixture_entry_alone_satisfies(self):
        self.repo.write(FIXTURE, {**FIXTURES, "aTest": [0, 1, 1]})
        verdict = self.verdict("MBT #1: bug-1")
        self.assertTrue(verdict.passed, verdict)
        self.assertIn(f"`{FIXTURE}` の `aTest`", verdict.issues[0].details[0])

    def test_retargeting_the_row_to_an_unchanged_run_does_not_satisfy(self):
        targets = json.loads(json.dumps(TARGETS))
        targets["targets"]["bug-1"]["run"] = "bTest"
        self.repo.write(mbt_registry.TARGETS_FILE, targets)
        self.assert_missing(self.verdict("MBT #1: bug-1"), "経路の内容の追加・変更がない")
        self.repo.edit(SPEC, "run bTest = init.then(step).then(step)", "run bTest = init")
        verdict = self.verdict("MBT #1: bug-1")
        self.assertTrue(verdict.passed, verdict)
        self.assertIn(f"`{SPEC}` の `demo::bTest`", verdict.issues[0].details[0])

    def test_retargeting_the_replay_to_an_unchanged_test_does_not_satisfy(self):
        targets = json.loads(json.dumps(TARGETS))
        del targets["targets"]["bug-1"]["run"]
        self.repo.write(mbt_registry.TARGETS_FILE, targets)
        self.repo.write(mbt_registry.REPLAYS_FILE, {SPEC: {**REPLAYS[SPEC], "e": replay("e_replay")}})
        self.repo.edit(
            SOURCE, "#[test]\nfn b_replay", '#[test]\nfn e_replay() {\n    replay("random");\n}\n\n#[test]\nfn b_replay'
        )
        self.repo.commit("random replay row with a spare test")
        self.base = self.repo.git("rev-parse", "HEAD")
        targets["targets"]["bug-1"]["replay"] = "e"
        self.repo.write(mbt_registry.TARGETS_FILE, targets)
        self.assert_missing(self.verdict("MBT #1: bug-1"), "経路の内容の追加・変更がない")

    def test_a_moved_and_rewritten_file_is_traced_through_the_base_row(self):
        moved = "crates/demo/specs/moved.qnt"
        self.repo.git("rm", "-q", SPEC)
        self.repo.write(
            moved,
            "module demo {\n  var state: int\n  action init = state' = 0\n  action step = state' = state + 1\n  run aTest = init.then(step)\n}\n",
        )
        targets = json.loads(json.dumps(TARGETS))
        for row in targets["targets"].values():
            row["spec"] = moved
        self.repo.write(mbt_registry.TARGETS_FILE, targets)
        self.repo.write(mbt_registry.REPLAYS_FILE, {moved: REPLAYS[SPEC]})
        self.assert_missing(self.verdict("MBT #1: bug-1"), "経路の内容の追加・変更がない")

    def test_a_same_named_function_in_another_mod_does_not_satisfy(self):
        nested = RUST + '\nmod other {\n    #[test]\n    fn a_replay() {\n        replay("aTest");\n    }\n}\n'
        targets = json.loads(json.dumps(TARGETS))
        del targets["targets"]["bug-1"]["run"]
        self.repo.write(mbt_registry.TARGETS_FILE, targets)
        self.repo.write(SOURCE, nested)
        self.repo.commit("a same-named test in another mod")
        self.base = self.repo.git("rev-parse", "HEAD")
        self.repo.edit(
            SOURCE,
            '    fn a_replay() {\n        replay("aTest");',
            '    fn a_replay() {\n        replay("aTest"); check();',
        )
        self.assert_missing(self.verdict("MBT #1: bug-1"), "経路の内容の追加・変更がない")
        self.repo.edit(
            SOURCE, 'fn a_replay() {\n    replay("aTest");', 'fn a_replay() {\n    replay("aTest"); check();'
        )
        self.assertTrue(self.verdict("MBT #1: bug-1").passed)

    def test_a_full_test_name_resolves_through_the_mods_of_the_file(self):
        nested = RUST.replace("fn a_replay", "fn a_top") + "".join(
            f'\nmod {name} {{\n    #[test]\n    fn a_replay() {{\n        replay("aTest");\n    }}\n}}\n'
            for name in ("other", "another")
        )
        targets = json.loads(json.dumps(TARGETS))
        del targets["targets"]["bug-1"]["run"]
        self.repo.write(mbt_registry.TARGETS_FILE, targets)
        self.repo.write(
            mbt_registry.REPLAYS_FILE, {SPEC: {**REPLAYS[SPEC], "a": replay("kernel::demo::other::a_replay")}}
        )
        self.repo.write(SOURCE, nested)
        self.repo.commit("the replay is a nested test")
        self.base = self.repo.git("rev-parse", "HEAD")
        self.repo.edit(
            SOURCE,
            'mod another {\n    #[test]\n    fn a_replay() {\n        replay("aTest");',
            'mod another {\n    #[test]\n    fn a_replay() {\n        replay("aTest"); check();',
        )
        self.assert_missing(self.verdict("MBT #1: bug-1"), "経路の内容の追加・変更がない")
        self.repo.edit(
            SOURCE,
            'mod other {\n    #[test]\n    fn a_replay() {\n        replay("aTest");',
            'mod other {\n    #[test]\n    fn a_replay() {\n        replay("aTest"); check();',
        )
        for body in ("MBT #1: kernel::demo::other::a_replay", "MBT #1: other::a_replay", "MBT #1: a_replay"):
            with self.subTest(body=body):
                verdict = self.verdict(body)
                self.assertTrue(verdict.passed, verdict)
                self.assertIn(f"`{SOURCE}` の `kernel::demo::other::a_replay`", verdict.issues[0].details[0])
        self.repo.edit(SOURCE, "fn a_top", "fn a_replay")
        self.assert_missing(self.verdict("MBT #1: bug-1"), "に合う関数が複数ある: a_replay, other::a_replay")
        targets["targets"]["bug-1"]["run"] = "aTest"
        self.repo.write(mbt_registry.TARGETS_FILE, targets)
        self.repo.write(FIXTURE, {**FIXTURES, "aTest": [0, 1, 1]})
        verdict = self.verdict("MBT #1: bug-1")
        self.assertTrue(verdict.passed, verdict)
        self.assertNotIn("`kernel::demo::other::a_replay`", verdict.issues[0].details[0])

    def test_a_rust_replay_counts_only_when_no_other_target_shares_it(self):
        self.repo.edit(SOURCE, 'replay("aTest");', 'replay("aTest"); check();')
        self.repo.edit(SOURCE, "{ replay(run); }", "{ replay(run); check(); }")
        self.assertTrue(self.verdict("MBT #1: bug-1").passed)
        self.assert_missing(self.verdict("MBT #3: bug-3", issues=(3,)), "経路の内容の追加・変更がない")

    def test_a_rust_replay_can_use_raw_identifiers(self):
        targets = json.loads(json.dumps(TARGETS))
        del targets["targets"]["bug-1"]["run"]
        self.repo.write(mbt_registry.TARGETS_FILE, targets)
        self.repo.write(SOURCE, 'mod r#type { #[test] fn r#match() { replay("aTest"); } }\n' + RUST)
        self.base = self.repo.commit("replay in a module with a raw identifier")
        self.repo.edit(SOURCE, 'replay("aTest");', 'replay("aTest"); check();')
        for test in ("type::match", "r#type::r#match"):
            with self.subTest(test=test):
                self.repo.write(mbt_registry.REPLAYS_FILE, {SPEC: {**REPLAYS[SPEC], "a": replay(test)}})
                verdict = self.verdict(f"MBT #1: {test}")
                self.assertTrue(verdict.passed, verdict)
                self.assertIn(f"`{SOURCE}` の `{test}`", verdict.issues[0].details[0])

    def test_a_rust_replay_can_use_unicode_identifiers(self):
        test = "日本語::café"
        self.repo.write(mbt_registry.REPLAYS_FILE, {SPEC: {**REPLAYS[SPEC], "a": replay(test)}})
        self.repo.write(SOURCE, 'mod 日本語 { #[test] fn cafe\u0301() { replay("aTest"); } }\n')
        self.base = self.repo.commit("replay with Unicode identifiers")
        self.repo.edit(SOURCE, 'replay("aTest");', 'replay("aTest"); check();')
        for name in (test, "日本語::cafe\u0301"):
            with self.subTest(name=name):
                verdict = self.verdict(f"MBT #1: {name}")
                self.assertTrue(verdict.passed, verdict)
                self.assertIn(f"`{SOURCE}` の `{test}`", verdict.issues[0].details[0])

    def test_a_rust_replay_is_shared_across_raw_identifier_spellings(self):
        replays = {**REPLAYS[SPEC], "a": replay("type::a_replay"), "b": replay("r#type::a_replay")}
        self.repo.write(mbt_registry.REPLAYS_FILE, {SPEC: replays})
        self.repo.write(SOURCE, 'mod r#type { #[test] fn a_replay() { replay("aTest"); } }\n')
        self.base = self.repo.commit("two targets sharing one test under different spellings")
        self.repo.edit(SOURCE, 'replay("aTest");', 'replay("aTest"); check();')
        for number in (1, 2):
            with self.subTest(issue=number):
                self.assert_missing(
                    self.verdict(f"MBT #{number}: bug-{number}", issues=(number,)), "経路の内容の追加・変更がない"
                )

    def test_a_rust_replay_is_shared_across_module_path_prefixes(self):
        replays = {**REPLAYS[SPEC], "a": replay("other::a_replay"), "b": replay("kernel::demo::other::a_replay")}
        self.repo.write(mbt_registry.REPLAYS_FILE, {SPEC: replays})
        self.repo.write(
            SOURCE,
            'mod other { #[test] fn a_replay() { replay("aTest"); } }\n'
            'mod separate { #[test] fn a_replay() { replay("bTest"); } }\n',
        )
        self.base = self.repo.commit("two test names resolving to one replay function")
        self.repo.edit(SOURCE, 'replay("aTest");', 'replay("aTest"); check();')
        for number in (1, 2):
            with self.subTest(issue=number):
                self.assert_missing(
                    self.verdict(f"MBT #{number}: bug-{number}", issues=(number,)), "経路の内容の追加・変更がない"
                )

        self.repo.write(mbt_registry.REPLAYS_FILE, {SPEC: {**replays, "b": replay("kernel::demo::separate::a_replay")}})
        self.assertTrue(self.verdict("MBT #1: bug-1").passed)

    def test_a_row_without_run_is_satisfied_by_its_own_rust_replay_only(self):
        targets = json.loads(json.dumps(TARGETS))
        del targets["targets"]["bug-1"]["run"]
        self.repo.write(mbt_registry.TARGETS_FILE, targets)
        self.repo.commit("random replay row")
        self.base = self.repo.git("rev-parse", "HEAD")
        self.repo.edit(SPEC, "run aTest = init.then(step)", "run aTest = init")
        self.repo.write(FIXTURE, {**FIXTURES, "aTest": [0]})
        self.assert_missing(self.verdict("MBT #1: bug-1"), "経路の内容の追加・変更がない")
        self.repo.edit(SOURCE, 'replay("aTest");', 'replay("aTest"); check();')
        verdict = self.verdict("MBT #1: a_replay")
        self.assertTrue(verdict.passed, verdict)
        self.assertIn(f"`{SOURCE}` の `a_replay`", verdict.issues[0].details[0])
        self.repo.edit(SPEC, "module demo {", "module renamed {")
        self.assert_missing(self.verdict("MBT #1: bug-1"), f"head に `{SPEC}` の `demo` がない")

    def test_a_target_of_another_issue_does_not_satisfy(self):
        self.repo.edit(SPEC, "run bTest = init.then(step).then(step)", "run bTest = init")
        self.assert_missing(self.verdict("MBT #1: bug-2"), "#2 の対象で #1 の対象ではない")
        self.assert_missing(self.verdict("MBT #1: nothing"), "対象一覧にない")

    def test_a_new_bug_adds_its_row_and_run_in_the_same_diff(self):
        self.repo.edit(SPEC, "  run dTest", "  run eTest = init.then(step).then(init)\n  run dTest")
        targets = json.loads(json.dumps(TARGETS))
        targets["targets"]["bug-5"] = target(5, "eTest", "a")
        self.repo.write(mbt_registry.TARGETS_FILE, targets)
        self.assertTrue(self.verdict("MBT #5: bug-5", issues=(5,)).passed)

    def test_every_issue_is_judged_on_its_own(self):
        self.repo.edit(SPEC, "run aTest = init.then(step)", "run aTest = init")
        verdict = self.verdict("MBT #1: bug-1\nMBT #2: bug-2", issues=(1, 2))
        self.assertEqual([(entry.issue, entry.status) for entry in verdict.issues], [(1, "ok"), (2, "missing")])
        self.assertFalse(verdict.passed)

    def test_every_named_route_must_change(self):
        self.repo.edit(SPEC, "run aTest = init.then(step)", "run aTest = init")
        targets = json.loads(json.dumps(TARGETS))
        targets["targets"]["bug-2"]["issue"] = 1
        self.repo.write(mbt_registry.TARGETS_FILE, targets)
        self.assert_missing(self.verdict("MBT #1: bug-1 bug-2"), "`bug-2`: この PR の差分に")

    # --- the body -----------------------------------------------------------

    def test_an_exemption_needs_a_reason_and_its_issue(self):
        verdict = self.verdict("MBT 対象外 #1：状態を持たない値の直し（#877 の C 区分）")
        self.assertEqual(verdict.issues[0].status, "exempt")
        self.assertIn("理由: 状態を持たない値の直し", verdict.issues[0].details[0])
        self.assert_missing(self.verdict("MBT 対象外 #1："), "理由がない")
        verdict = self.verdict("MBT 対象外：状態を持たない")
        self.assertFalse(verdict.passed)
        self.assertIn("issue の参照がない", verdict.notes[0])
        self.assert_missing(self.verdict("MBT #1: bug-1\nMBT 対象外 #1: 理由"), "両方がある")

    def test_english_exemption_needs_a_reason_and_its_issue(self):
        for body in (
            "MBT Exempt #1: Stateless documentation fix",
            "- mbt exempt #1: no runtime state transition",
            "- **MBT Exempt #1**: pure value fix",
            "- **MBT Exempt #1:** pure value fix",
            "- **MBT Exempt #1: pure value fix**",
        ):
            with self.subTest(body=body):
                verdict = self.verdict(body)
                self.assertEqual(verdict.issues[0].status, "exempt", verdict)
                self.assertTrue(verdict.passed, verdict)
                self.assertNotIn("**", verdict.issues[0].details[0])
        for empty in (
            "MBT Exempt #1:",
            "MBT Exempt #1:   ",
            "- **MBT Exempt #1**:",
            "- **MBT Exempt #1: **",
            "- **MBT Exempt #1**: **",
        ):
            with self.subTest(empty=empty):
                self.assert_missing(self.verdict(empty), "理由がない")
        self.assert_missing(self.verdict("- **MBT Exempt #1: unclosed"), "もない")
        for unnumbered in (
            "MBT Exempt: no state transition",
            "- mbt exempt: missing number",
            "- **MBT Exempt**: reason",
        ):
            with self.subTest(unnumbered=unnumbered):
                verdict = self.verdict(unnumbered)
                self.assertFalse(verdict.passed)
                self.assertIn("issue の参照がない", verdict.notes[0])
        self.assert_missing(self.verdict("MBT #1: bug-1\nMBT Exempt #1: reason"), "両方がある")
        self.repo.edit(SPEC, "run aTest = init.then(step)", "run aTest = init")
        fenced = "<!-- MBT Exempt #1: example -->\n```\nMBT Exempt #1: example\n```\nMBT #1: bug-1"
        self.assertEqual(self.verdict(fenced).issues[0].status, "ok")

    def test_examples_in_comments_and_code_blocks_are_ignored(self):
        self.repo.edit(SPEC, "run aTest = init.then(step)", "run aTest = init")
        body = "<!-- MBT 対象外 #1: 例 -->\n```\nMBT 対象外 #1: 例\n```\nMBT #1: bug-1"
        self.assertEqual(self.verdict(body).issues[0].status, "ok")

    def test_a_fence_closes_only_on_its_own_character_and_length(self):
        self.repo.edit(SPEC, "run aTest = init.then(step)", "run aTest = init")
        for fence, inner in (("````", "```"), ("~~~", "```"), ("```", "```text"), ("```", "~~~~")):
            with self.subTest(fence=fence, inner=inner):
                body = f"{fence}markdown\n{inner}\nMBT 対象外 #1: 例\n{fence}\nMBT #1: bug-1"
                verdict = self.verdict(body)
                self.assertEqual(verdict.issues[0].status, "ok", verdict)
        verdict = self.verdict("````\nMBT 対象外 #1: 例\n`````\nMBT #1: bug-1")
        self.assertEqual(verdict.issues[0].status, "ok", verdict)

    def test_a_fence_requires_at_most_three_leading_spaces(self):
        self.repo.edit(SPEC, "run aTest = init.then(step)", "run aTest = init")
        for indent in ("    ", "\t"):
            with self.subTest(indent=indent):
                body = f"  ```text\n{indent}```\nMBT 対象外 #1: 例\n   ````\t \nMBT #1: bug-1"
                self.assertEqual(self.verdict(body).issues[0].status, "ok")
                body = f"{indent}```\n{indent}MBT 対象外 #1: 例\nMBT #1: bug-1"
                self.assertEqual(self.verdict(body).issues[0].status, "ok")

    def test_a_declaration_for_an_issue_the_pr_does_not_close_is_noted(self):
        verdict = self.verdict("MBT 対象外 #9: 理由", issues=())
        self.assertTrue(verdict.passed)
        self.assertIn("#9 の記載があるが", verdict.notes[0])

    def test_a_pr_without_bug_issues_is_out_of_scope(self):
        code, output = self.run_pr(
            "", [issue(7, labels=("enhancement",)), issue(8, repository="other/repo")], enforce=True
        )
        self.assertEqual(code, 0)
        self.assertIn("対象外（bug issue を閉じない）", output)

    def test_a_pr_to_another_branch_is_out_of_scope(self):
        code, output = self.run_pr("", [issue(1)], enforce=True, base_ref="release")
        self.assertEqual(code, 0)
        self.assertIn("デフォルトブランチ向けではない", output)

    # --- exit codes ---------------------------------------------------------

    def test_report_mode_succeeds_and_enforce_mode_fails(self):
        code, output = self.run_pr("", [issue(1)])
        self.assertEqual(code, 0)
        self.assertIn("## PR #10: 未充足", output)
        code, _ = self.run_pr("", [issue(1)], enforce=True)
        self.assertEqual(code, 1)
        self.repo.edit(SPEC, "run aTest = init.then(step)", "run aTest = init")
        code, output = self.run_pr("MBT #1: bug-1", [issue(1)], enforce=True)
        self.assertEqual(code, 0, output)
        self.assertIn("## PR #10: 充足", output)

    # --- incomplete reads -----------------------------------------------------

    def indeterminate(self, github, expect_head=True):
        head = self.repo.commit("pr")
        for pull in github.pulls.values():
            pull["headRefOid"] = pull["headRefOid"] or head
        [verdict] = bug_pr_mbt.evaluate_pull_request(
            self.repo.root, github, REPO, 10, self.base, head if expect_head else None
        )
        return verdict

    def test_closing_issues_are_read_across_pages(self):
        self.repo.edit(SPEC, "run aTest = init.then(step)", "run aTest = init")
        issues = [issue(number, labels=("documentation",)) for number in range(20, 24)] + [issue(1)]
        github = FakeGitHub({10: pull_request(10, "MBT #1: bug-1", issues, None)}, page_size=2)
        verdict = self.indeterminate(github)
        self.assertEqual(verdict.bug_issues, (1,))
        self.assertTrue(verdict.passed, verdict)

    def test_a_short_read_of_closing_issues_is_indeterminate(self):
        github = FakeGitHub({10: {**pull_request(10, "", [issue(2)], None), "totalCount": 2}})
        self.assertIn("close 先が 2 件中 1 件", self.indeterminate(github).indeterminate)

    def test_a_short_read_of_labels_is_indeterminate(self):
        partial = issue(1, labels=("severity:minor",))
        partial["labels"]["totalCount"] = 2
        github = FakeGitHub({10: pull_request(10, "", [partial], None)})
        self.assertIn("ラベルを全件取れない", self.indeterminate(github).indeterminate)

    def test_bot_summary_edit_during_the_run_still_succeeds(self):
        github = FakeGitHub({10: pull_request(10, "MBT 対象外 #1: 理由", [issue(1)], None)})

        def append_bot_summary(fake):
            if fake.calls == 2:
                fake.pulls[10]["body"] += "\n\n<!-- coderabbit -->\n## Summary by CodeRabbit"

        github.on_call = append_bot_summary
        verdict = self.indeterminate(github)
        self.assertIsNone(verdict.indeterminate)
        self.assertTrue(verdict.passed, verdict)
        self.assertEqual(github.calls, 2)

    def test_a_transient_label_change_during_the_run_is_rejudged(self):
        github = FakeGitHub({10: pull_request(10, "MBT 対象外 #1: 理由", [issue(1, labels=())], None)})

        def add_bug_label(fake):
            if fake.calls == 2:
                fake.pulls[10]["issues"] = [issue(1)]

        github.on_call = add_bug_label
        verdict = self.indeterminate(github)
        self.assertIsNone(verdict.indeterminate)
        self.assertTrue(verdict.passed, verdict)
        self.assertEqual(verdict.bug_issues, (1,))

    def test_a_continuously_changing_label_is_indeterminate(self):
        github = FakeGitHub({10: pull_request(10, "MBT 対象外 #1: 理由", [issue(1, labels=())], None)})

        def flip_bug_label(fake):
            fake.pulls[10]["issues"] = [issue(1)] if fake.calls % 2 == 0 else [issue(1, labels=())]

        github.on_call = flip_bug_label
        self.assertIn("判定の途中で変わった", self.indeterminate(github).indeterminate)

    def test_a_newer_head_is_left_to_its_own_run(self):
        github = FakeGitHub({10: pull_request(10, "", [issue(1)], "0" * 40)})
        self.assertIn("head が", self.indeterminate(github).indeterminate)

    def test_an_unreadable_catalog_is_indeterminate(self):
        self.repo.write(f"{mbt_registry.TARGETS_DIR}/bug-1.json", "{")
        code, output = self.run_pr("MBT #1: bug-1", [issue(1)])
        self.assertEqual(code, 0)
        self.assertIn("を読めない", output)
        self.repo.write(mbt_registry.TARGETS_FILE, {"targets": {"bug-1": {"issue": 1}}})
        code, output = self.run_pr("MBT #1: bug-1", [issue(1)], enforce=True)
        self.assertEqual(code, 2)

    def test_a_checker_fault_is_reported_and_fails_only_in_enforce_mode(self):
        def broken(query, variables):
            raise RuntimeError("boom")

        with contextlib.redirect_stderr(io.StringIO()):
            code, output = self.run_pr("", [], github=broken)
            self.assertEqual(code, 0)
            self.assertIn("判定の途中のエラー: RuntimeError('boom')", output)
            self.assertEqual(self.run_pr("", [], enforce=True, github=broken)[0], 2)

    def test_a_head_pushed_between_the_reads_is_indeterminate(self):
        head = self.repo.commit("pr")
        github = FakeGitHub({10: pull_request(10, "MBT 対象外 #1: 理由", [issue(1)], head)})

        def push(fake):
            if fake.calls == 2:
                fake.pulls[10]["headRefOid"] = "0" * 40

        github.on_call = push
        for expected in (head, None):
            github.calls = 0
            github.pulls[10]["headRefOid"] = head
            with self.subTest(expected_head=expected):
                [verdict] = bug_pr_mbt.evaluate_pull_request(self.repo.root, github, REPO, 10, self.base, expected)
                self.assertIn("head が", verdict.indeterminate or "")

    def test_graphql_errors_are_indeterminate(self):
        responses = [
            mock.Mock(
                returncode=0,
                stdout=json.dumps({"data": {"repository": None}, "errors": [{"message": "rate limited"}]}),
                stderr="",
            ),
            mock.Mock(returncode=1, stdout="", stderr="HTTP 502"),
        ]
        for response in responses:
            with (
                self.subTest(response=response.stdout or response.stderr),
                mock.patch.object(bug_pr_mbt_github.subprocess, "run", return_value=response),
            ):
                with self.assertRaises(bug_pr_mbt_github.Indeterminate):
                    bug_pr_mbt_github.gh_graphql(
                        bug_pr_mbt_github.PR_QUERY, {"owner": "o", "name": "n", "number": 1, "after": None}
                    )

    def test_indeterminate_fails_only_in_enforce_mode(self):
        github = FakeGitHub({})
        self.assertEqual(self.run_pr("", [], github=github)[0], 0)
        code, output = self.run_pr("", [], enforce=True, github=github)
        self.assertEqual(code, 2)
        self.assertIn("判定不能", output)

    # --- merge groups -------------------------------------------------------

    def merge_group(self, pulls, queue_from_commits, head_ref_number=None, base_override=None):
        commits = []
        parent = self.repo.git("rev-parse", self.base)
        for number, edit in pulls:
            edits = edit if isinstance(edit, (list, tuple)) else (edit,)
            span_base = parent
            for idx, step in enumerate(edits, start=1):
                step()
                commit = self.repo.commit(f"#{number} ({idx}/{len(edits)})")
                parent = commit
            commits.append((number, span_base, parent, len(edits)))
        queue = queue_from_commits(commits)
        github = FakeGitHub(
            {
                number: pull_request(number, body, [issue(issue_number) for issue_number in issues], f"pr{number}")
                for number, (body, issues) in self.bodies.items()
            },
            queue,
        )
        number = head_ref_number or commits[-1][0]
        base_arg = base_override if base_override is not None else self.base
        head_ref = f"refs/heads/gh-readonly-queue/main/pr-{number}-{base_arg}"
        return bug_pr_mbt.evaluate_merge_group(self.repo.root, github, REPO, base_arg, parent, head_ref)

    @staticmethod
    def queue_entry(number, base_commit, head_commit, commit_count, **state):
        return {
            "baseCommit": {"oid": base_commit} if base_commit is not None else None,
            "headCommit": {"oid": head_commit} if head_commit is not None else None,
            "pullRequest": {"number": number, "commits": {"totalCount": commit_count}},
            **state,
        }

    @classmethod
    def chained(cls, commits):
        return [
            cls.queue_entry(number, span_base, commit, count)
            for number, span_base, commit, count in commits
        ]

    def test_another_queued_pr_does_not_satisfy_a_bug_pr(self):
        self.bodies = {21: ("MBT #2: bug-2", (2,)), 22: ("MBT #1: bug-1", (1,))}

        def first():
            self.repo.edit(SPEC, "run aTest = init.then(step)", "run aTest = init")
            self.repo.edit(SPEC, "run bTest = init.then(step).then(step)", "run bTest = init")

        def second():
            self.repo.write(OTHER_SPEC, "module other {\n  val x = 3\n}\n")

        verdicts = self.merge_group([(21, first), (22, second)], self.chained)
        self.assertEqual([(verdict.number, verdict.passed) for verdict in verdicts], [(21, True), (22, False)])
        self.assertIn("経路の内容の追加・変更がない", verdicts[1].issues[0].details[0])

    def test_single_commit_squash_or_rebase_pr_passes(self):
        self.bodies = {21: ("MBT #1: bug-1", (1,))}

        def change():
            self.repo.edit(SPEC, "run aTest = init.then(step)", "run aTest = init")

        [verdict] = self.merge_group([(21, change)], self.chained)
        self.assertIsNone(verdict.indeterminate)
        self.assertEqual((verdict.number, verdict.passed), (21, True))

    def test_single_multi_commit_rebase_pr_evaluates_full_commit_span(self):
        self.bodies = {21: ("MBT #1: bug-1", (1,))}

        def commit_1_bug_fix():
            self.repo.write(OTHER_SPEC, "module other {\n  val x = 10\n}\n")

        def commit_2_mbt_spec():
            self.repo.edit(SPEC, "run aTest = init.then(step)", "run aTest = init")

        def commit_3_followup_docs():
            self.repo.write("docs/note.md", "follow-up\n")

        # MBT change is in commit 2 (not the tip commit 3); full span base..commit_3 must satisfy.
        [verdict] = self.merge_group(
            [(21, [commit_1_bug_fix, commit_2_mbt_spec, commit_3_followup_docs])],
            self.chained,
        )
        self.assertIsNone(verdict.indeterminate)
        self.assertEqual((verdict.number, verdict.passed), (21, True))

    def test_single_multi_commit_rebase_pr_with_mbt_in_last_commit_passes(self):
        self.bodies = {21: ("MBT #1: bug-1", (1,))}

        def commit_1_bug_fix():
            self.repo.write(OTHER_SPEC, "module other {\n  val x = 11\n}\n")

        def commit_2_refactor():
            self.repo.write(OTHER_SPEC, "module other {\n  val x = 12\n}\n")

        def commit_3_mbt():
            self.repo.edit(SPEC, "run aTest = init.then(step)", "run aTest = init")

        [verdict] = self.merge_group(
            [(21, [commit_1_bug_fix, commit_2_refactor, commit_3_mbt])],
            self.chained,
        )
        self.assertIsNone(verdict.indeterminate)
        self.assertEqual((verdict.number, verdict.passed), (21, True))

    def test_multi_commit_rebase_pr_with_dropped_empty_commit_passes(self):
        self.bodies = {21: ("MBT #1: bug-1", (1,))}

        def commit_1():
            self.repo.edit(SPEC, "run aTest = init.then(step)", "run aTest = init")

        def commit_2():
            self.repo.write(OTHER_SPEC, "module other {\n  val x = 13\n}\n")

        # PR had 3 commits before rebase, 1 empty commit was dropped leaving span_len=2 <= totalCount=3.
        [verdict] = self.merge_group(
            [(21, [commit_1, commit_2])],
            lambda commits: [self.queue_entry(21, commits[0][1], commits[0][2], 3)],
        )
        self.assertIsNone(verdict.indeterminate)
        self.assertEqual((verdict.number, verdict.passed), (21, True))

    def test_stacked_multi_commit_rebase_merge_group_isolates_each_pr_span(self):
        self.bodies = {21: ("MBT #1: bug-1", (1,)), 22: ("MBT #2: bug-2", (2,))}

        def pr21_c1():
            self.repo.edit(SPEC, "run aTest = init.then(step)", "run aTest = init")

        def pr21_c2():
            self.repo.write(OTHER_SPEC, "module other {\n  val x = 21\n}\n")

        def pr22_c1():
            self.repo.edit(SPEC, "run bTest = init.then(step).then(step)", "run bTest = init")

        def pr22_c2():
            self.repo.write(OTHER_SPEC, "module other {\n  val x = 22\n}\n")

        verdicts = self.merge_group([(21, [pr21_c1, pr21_c2]), (22, [pr22_c1, pr22_c2])], self.chained)
        self.assertEqual(
            [(verdict.number, verdict.passed, verdict.indeterminate) for verdict in verdicts],
            [(21, True, None), (22, True, None)],
        )

    def test_stacked_second_entry_with_base_equal_to_first_entry_head_passes(self):
        # Live GitHub merge queue (maximumEntriesToBuild=2): base_sha = PR1.headCommit while
        # mergeQueue.entries still lists [PR1, PR2].
        for pr2_edits in (
            [lambda: self.repo.edit(SPEC, "run bTest = init.then(step).then(step)", "run bTest = init")],
            [
                lambda: self.repo.write(OTHER_SPEC, "module other {\n  val x = 25\n}\n"),
                lambda: self.repo.edit(SPEC, "run bTest = init.then(step).then(step)", "run bTest = init"),
            ],
        ):
            with self.subTest(pr2_commit_count=len(pr2_edits)):
                self.setUp()
                self.bodies = {21: ("MBT #1: bug-1", (1,)), 22: ("MBT #2: bug-2", (2,))}
                self.repo.edit(SPEC, "run aTest = init.then(step)", "run aTest = init")
                p1 = self.repo.commit("pr 21")
                p2_head = p1
                for idx, edit in enumerate(pr2_edits, start=1):
                    edit()
                    p2_head = self.repo.commit(f"pr 22 ({idx}/{len(pr2_edits)})")
                queue = [
                    self.queue_entry(21, self.base, p1, 1),
                    self.queue_entry(22, p1, p2_head, len(pr2_edits)),
                ]
                github = FakeGitHub(
                    {
                        21: pull_request(21, "MBT #1: bug-1", [issue(1)], "pr21"),
                        22: pull_request(22, "MBT #2: bug-2", [issue(2)], "pr22"),
                    },
                    queue,
                )
                head_ref = f"refs/heads/gh-readonly-queue/main/pr-22-{p1}"
                [verdict] = bug_pr_mbt.evaluate_merge_group(self.repo.root, github, REPO, p1, p2_head, head_ref)
                self.assertIsNone(verdict.indeterminate)
                self.assertEqual((verdict.number, verdict.passed), (22, True))

    def test_stacked_multi_commit_rebase_does_not_credit_earlier_pr_change_to_later_pr(self):
        self.bodies = {21: ("MBT #2: bug-2", (2,)), 22: ("MBT #1: bug-1", (1,))}

        def pr21_c1():
            self.repo.edit(SPEC, "run aTest = init.then(step)", "run aTest = init")

        def pr21_c2():
            self.repo.edit(SPEC, "run bTest = init.then(step).then(step)", "run bTest = init")

        def pr22_c1():
            self.repo.write(OTHER_SPEC, "module other {\n  val x = 31\n}\n")

        def pr22_c2():
            self.repo.write(OTHER_SPEC, "module other {\n  val x = 32\n}\n")

        verdicts = self.merge_group([(21, [pr21_c1, pr21_c2]), (22, [pr22_c1, pr22_c2])], self.chained)
        self.assertEqual([(verdict.number, verdict.passed) for verdict in verdicts], [(21, True), (22, False)])
        self.assertIn("経路の内容の追加・変更がない", verdicts[1].issues[0].details[0])

    def test_later_parallel_queue_entry_after_head_is_ignored(self):
        self.bodies = {21: ("MBT #1: bug-1", (1,))}

        def pr21_c1():
            self.repo.edit(SPEC, "run aTest = init.then(step)", "run aTest = init")

        def pr21_c2():
            self.repo.write(OTHER_SPEC, "module other {\n  val x = 40\n}\n")

        def with_later_entry(commits):
            return self.chained(commits) + [
                self.queue_entry(22, commits[0][2], "f" * 40, 1),
                self.queue_entry(23, None, None, 1),
            ]

        [verdict] = self.merge_group([(21, [pr21_c1, pr21_c2])], with_later_entry)
        self.assertIsNone(verdict.indeterminate)
        self.assertEqual((verdict.number, verdict.passed), (21, True))

    def test_an_abbreviated_base_is_resolved(self):
        self.bodies = {21: ("", ())}
        self.base = self.base[:10]
        [verdict] = self.merge_group([(21, lambda: None)], self.chained)
        self.assertIsNone(verdict.indeterminate)

    def test_unregistered_leading_commit_is_indeterminate(self):
        # Missing leading PR entry: baseCommit=c1 != base fails closed.
        self.bodies = {21: ("", ()), 22: ("", ())}
        verdicts = self.merge_group([(21, lambda: None), (22, lambda: None)], lambda commits: self.chained(commits[1:]))
        self.assertIn("baseCommit", verdicts[0].indeterminate)

        # Even if baseCommit is forged to match base, span_len (2) > commits.totalCount (1) fails closed.
        self.setUp()
        self.bodies = {21: ("", ()), 22: ("", ())}
        verdicts = self.merge_group(
            [(21, lambda: None), (22, lambda: None)],
            lambda commits: [self.queue_entry(22, self.base, commits[1][2], 1)],
        )
        self.assertIn("差分コミット数", verdicts[0].indeterminate)

    def test_a_trailing_unregistered_commit_after_last_entry_is_indeterminate(self):
        self.bodies = {21: ("", ()), 22: ("", ())}
        verdicts = self.merge_group([(21, lambda: None), (22, lambda: None)], lambda commits: self.chained(commits[:-1]))
        self.assertIn("マージキューの項目に", verdicts[0].indeterminate)

    def test_a_missing_entry_head_commit_not_in_range_is_indeterminate(self):
        self.bodies = {21: ("", ()), 22: ("", ())}

        def missing_first(commits):
            return [
                self.queue_entry(21, self.base, "a" * 40, 1),
                self.queue_entry(22, commits[1][1], commits[1][2], 1),
            ]

        verdicts = self.merge_group([(21, lambda: None), (22, lambda: None)], missing_first)
        self.assertIn("にない", verdicts[0].indeterminate)

        self.setUp()
        self.bodies = {21: ("", ()), 22: ("", ())}

        def missing_head_commit_field(commits):
            return [
                self.queue_entry(21, self.base, None, 1),
                self.queue_entry(22, commits[1][1], commits[1][2], 1),
            ]

        verdicts = self.merge_group([(21, lambda: None), (22, lambda: None)], missing_head_commit_field)
        self.assertIn("headCommit", verdicts[0].indeterminate)

    def test_the_queue_query_reads_the_entry_state(self):
        nodes = bug_pr_mbt_github.QUEUE_QUERY.split("nodes {", 1)[1]
        self.assertIn("state", nodes.split())

    def group_behind_a_null_head(self, *null_heads):
        """Judge PR #22, the only PR with commits in the range, behind entries without a headCommit."""
        self.setUp()
        self.bodies = {22: ("", ())}
        [verdict] = self.merge_group([(22, lambda: None)], lambda commits: [*null_heads, *self.chained(commits)])
        return verdict

    def test_unsynthesized_entries_before_the_head_are_skipped(self):
        for states in (("UNMERGEABLE",), ("QUEUED",), ("UNMERGEABLE", "QUEUED")):
            with self.subTest(states=states):
                skipped = [
                    self.queue_entry(number, self.base, None, 1, state=state)
                    for number, state in enumerate(states, start=30)
                ]
                verdict = self.group_behind_a_null_head(*skipped)
                self.assertIsNone(verdict.indeterminate)
                self.assertEqual((verdict.number, verdict.passed), (22, True))

    def test_an_unsynthesized_entry_between_grouped_prs_keeps_their_spans(self):
        for state in ("UNMERGEABLE", "QUEUED"):
            with self.subTest(state=state):
                self.setUp()
                first = self.repo.commit("pr 21")
                self.repo.commit("pr 22 (1/2)")
                second = self.repo.commit("pr 22 (2/2)")
                entries = [
                    self.queue_entry(21, self.base, first, 1, state="AWAITING_CHECKS"),
                    self.queue_entry(30, None, None, 1, state=state),
                    self.queue_entry(22, first, second, 2, state="AWAITING_CHECKS"),
                ]
                group = bug_pr_mbt_github.group_pull_requests(self.repo.root, entries, self.base, second, 22)
                self.assertEqual(group, [(21, self.base, first), (22, first, second)])

    def test_unsynthesized_entries_around_a_stacked_range_are_skipped(self):
        for state in ("UNMERGEABLE", "QUEUED"):
            with self.subTest(state=state):
                self.setUp()
                first = self.repo.commit("pr 21")
                second = self.repo.commit("pr 22")
                before = self.queue_entry(30, None, None, 1, state=state)
                between = self.queue_entry(31, None, None, 1, state=state)
                after = self.queue_entry(32, None, None, 1, state=state)
                pr21 = self.queue_entry(21, self.base, first, 1, state="AWAITING_CHECKS")
                pr22 = self.queue_entry(22, first, second, 1, state="AWAITING_CHECKS")
                for entries in ([before, pr21, pr22, after], [before, pr21, between, pr22, after]):
                    group = bug_pr_mbt_github.group_pull_requests(self.repo.root, entries, first, second, 22)
                    self.assertEqual(group, [(22, first, second)])

    def test_a_null_head_commit_of_any_other_state_is_indeterminate(self):
        states = ({"state": state} for state in ("AWAITING_CHECKS", "MERGEABLE", "LOCKED", "FUTURE_STATE", None))
        for state in ({}, *states):
            with self.subTest(state=state):
                verdict = self.group_behind_a_null_head(self.queue_entry(21, self.base, None, 1, **state))
                self.assertIn("headCommit または pullRequest.number がない", verdict.indeterminate)

    def test_an_unsynthesized_entry_without_a_pr_number_is_indeterminate(self):
        for state in ("UNMERGEABLE", "QUEUED"):
            unnumbered = self.queue_entry(None, self.base, None, 1, state=state)
            for entry in (unnumbered, {**unnumbered, "pullRequest": None}):
                with self.subTest(entry=entry):
                    verdict = self.group_behind_a_null_head(entry)
                    self.assertIn("headCommit または pullRequest.number がない", verdict.indeterminate)

    def test_a_skippable_state_with_a_head_commit_is_still_checked(self):
        for state in ("UNMERGEABLE", "QUEUED"):
            with self.subTest(state=state):
                verdict = self.group_behind_a_null_head(self.queue_entry(21, self.base, "a" * 40, 1, state=state))
                self.assertIn("にない", verdict.indeterminate)

    def test_skipping_an_entry_does_not_hand_its_commits_to_the_next_pr(self):
        skipped_head = self.repo.commit("pr 21")
        head = self.repo.commit("pr 22")
        for next_base, message in ((skipped_head, "baseCommit"), (self.base, "差分コミット数")):
            for state in ("UNMERGEABLE", "QUEUED"):
                entries = [
                    self.queue_entry(21, self.base, None, 1, state=state),
                    self.queue_entry(22, next_base, head, 1, state="AWAITING_CHECKS"),
                ]
                with (
                    self.subTest(state=state, message=message),
                    self.assertRaisesRegex(bug_pr_mbt_github.Indeterminate, message),
                ):
                    bug_pr_mbt_github.group_pull_requests(self.repo.root, entries, self.base, head, 22)

    def test_an_unsynthesized_entry_still_counts_as_a_duplicate_pr(self):
        for state in ("UNMERGEABLE", "QUEUED"):
            with self.subTest(state=state):
                verdict = self.group_behind_a_null_head(self.queue_entry(22, self.base, None, 1, state=state))
                self.assertIn("重複した PR #22", verdict.indeterminate)

    def test_a_group_whose_own_entry_is_unsynthesized_is_indeterminate(self):
        head = self.repo.commit("pr 22")
        for state in ("UNMERGEABLE", "QUEUED"):
            entries = [self.queue_entry(22, self.base, None, 1, state=state)]
            with (
                self.subTest(state=state),
                self.assertRaisesRegex(bug_pr_mbt_github.Indeterminate, f"マージキューの項目に {head} がない"),
            ):
                bug_pr_mbt_github.group_pull_requests(self.repo.root, entries, self.base, head, 22)

    def test_out_of_order_queue_entries_are_indeterminate(self):
        self.bodies = {21: ("", ()), 22: ("", ())}
        verdicts = self.merge_group(
            [(21, [lambda: None, lambda: None]), (22, [lambda: None, lambda: None])],
            lambda commits: list(reversed(self.chained(commits))),
        )
        self.assertIsNotNone(verdicts[0].indeterminate)

        self.setUp()
        self.bodies = {21: ("", ()), 22: ("", ()), 23: ("", ())}
        verdicts = self.merge_group(
            [(21, lambda: None), (22, lambda: None), (23, lambda: None)],
            lambda commits: [
                self.queue_entry(22, self.base, commits[1][2], 2),
                self.queue_entry(21, self.base, commits[0][2], 1),
                self.queue_entry(23, commits[1][2], commits[2][2], 1),
            ],
        )
        self.assertIn("順序が", verdicts[0].indeterminate)

    def test_duplicate_head_commit_in_queue_entries_is_indeterminate(self):
        self.bodies = {21: ("", ()), 22: ("", ())}

        def duplicate(commits):
            head = commits[-1][2]
            return [
                self.queue_entry(21, self.base, head, 2),
                self.queue_entry(22, self.base, head, 2),
            ]

        verdicts = self.merge_group([(21, lambda: None), (22, lambda: None)], duplicate)
        self.assertIn("重複した headCommit", verdicts[0].indeterminate)

    def test_duplicate_pr_number_across_queue_entries_is_indeterminate(self):
        self.bodies = {21: ("", ())}

        def duplicate_pr(commits):
            return [
                self.queue_entry(21, commits[0][1], commits[0][2], 1),
                self.queue_entry(21, commits[1][1], commits[1][2], 1),
            ]

        verdicts = self.merge_group([(21, lambda: None), (21, lambda: None)], duplicate_pr)
        self.assertIn("重複した PR #21", verdicts[0].indeterminate)

    def test_non_linear_merge_commit_inside_base_to_head_is_indeterminate(self):
        self.bodies = {21: ("", ())}
        self.repo.checkout(self.base, "side")
        self.repo.write("side.txt", "side\n")
        side_commit = self.repo.commit("side")
        self.repo.checkout("topic")
        self.repo.write("topic.txt", "topic\n")
        self.repo.commit("topic")
        self.repo.git("merge", "--no-ff", "-m", "merge side", side_commit)
        merge_head = self.repo.git("rev-parse", "HEAD")

        github = FakeGitHub(
            {21: pull_request(21, "", [], "pr21")},
            [self.queue_entry(21, self.base, merge_head, 2)],
        )
        head_ref = f"refs/heads/gh-readonly-queue/main/pr-21-{self.base}"
        verdicts = bug_pr_mbt.evaluate_merge_group(self.repo.root, github, REPO, self.base, merge_head, head_ref)
        self.assertIn("線形コミットではない", verdicts[0].indeterminate)

    def test_a_queue_ref_for_another_pr_is_indeterminate(self):
        self.bodies = {21: ("", ())}
        verdicts = self.merge_group([(21, lambda: None)], self.chained, head_ref_number=99)
        self.assertIn("ref の PR #99", verdicts[0].indeterminate)


class TriageTests(unittest.TestCase):
    """The triage before the full checkout: only a PR with no bug label, no bug issue and no MBT line skips the judgement (#1453)."""

    def triage(self, body="Closes #1", issues=(), labels=(), expect_head="h", **pull):
        github = FakeGitHub({10: {**pull_request(10, body, list(issues)), "labels": list(labels), **pull}})
        with tempfile.TemporaryDirectory() as directory:
            output_file = Path(directory) / "output"
            with contextlib.redirect_stdout(io.StringIO()) as printed:
                code = bug_pr_mbt.main(
                    [
                        "--repo",
                        REPO,
                        "triage",
                        "--number",
                        "10",
                        "--expect-head",
                        expect_head,
                        "--github-output",
                        str(output_file),
                    ],
                    graphql=github,
                )
            return code, output_file.read_text(encoding="utf-8"), printed.getvalue()

    def test_a_pr_with_no_bug_and_no_mbt_line_skips(self):
        code, output, printed = self.triage(issues=[issue(1, labels=("enhancement",))])
        self.assertEqual((code, output), (0, "judge=false\n"))
        self.assertIn("対象外（bug issue を閉じない）", printed)

    def test_a_closed_bug_issue_without_the_pr_label_is_judged(self):
        self.assertEqual(self.triage(issues=[issue(1)])[1], "judge=true\n")

    def test_the_pr_label_without_a_bug_issue_is_judged(self):
        self.assertEqual(self.triage(labels=("bug",))[1], "judge=true\n")

    def test_an_mbt_line_for_an_issue_without_the_label_is_judged(self):
        for body in (
            "MBT #1: aTest",
            "MBT 対象外 #1: 文面だけ",
            "MBT 対象外: 番号なし",
            "MBT Exempt #1: docs only",
            "- mbt exempt #1: lowercase",
            "MBT Exempt: unnumbered",
        ):
            with self.subTest(body=body):
                self.assertEqual(self.triage(body=body, issues=[issue(1, labels=())])[1], "judge=true\n")

    def test_a_superseded_head_is_judged(self):
        self.assertEqual(self.triage(expect_head="old")[1], "judge=true\n")

    def test_a_bug_issue_of_another_repository_skips(self):
        self.assertEqual(self.triage(issues=[issue(1, repository="other/repo")])[1], "judge=false\n")

    def test_an_incomplete_read_is_judged(self):
        self.assertEqual(self.triage(labelCount=101)[1], "judge=true\n")
        self.assertEqual(self.triage(issues=[issue(1, labels=())], totalCount=2)[1], "judge=true\n")

    def test_a_fault_is_judged(self):
        def broken(query, variables):
            raise RuntimeError("boom")

        with (
            tempfile.TemporaryDirectory() as directory,
            contextlib.redirect_stdout(io.StringIO()),
            contextlib.redirect_stderr(io.StringIO()),
        ):
            output_file = Path(directory) / "output"
            bug_pr_mbt.main(
                ["--repo", REPO, "triage", "--number", "10", "--github-output", str(output_file)], graphql=broken
            )
            self.assertEqual(output_file.read_text(encoding="utf-8"), "judge=true\n")

    def test_looking_at_the_pr_label_alone_misses_a_bug_issue(self):
        def label_only(graphql, repository, number, expected_head=None):
            return (
                "label" if "bug" in bug_pr_mbt_github.fetch_pull_request_labels(graphql, repository, number) else None
            )

        with mock.patch.object(bug_pr_mbt, "triage_reason", label_only):
            self.assertEqual(self.triage(issues=[issue(1)])[1], "judge=false\n")
        self.assertEqual(self.triage(issues=[issue(1)])[1], "judge=true\n")


class RouteContentTests(unittest.TestCase):
    def test_a_run_ends_at_the_next_declaration_or_the_module(self):
        self.assertEqual(
            bug_pr_mbt_routes.quint_run(QNT, "demo", "aTest"),
            ["run", "aTest", "=", "init", ".", "then", "(", "step", ")"],
        )
        self.assertEqual(bug_pr_mbt_routes.quint_run(QNT, "demo", "dTest")[-1], ")")
        self.assertIsNone(bug_pr_mbt_routes.quint_run(QNT, "other", "aTest"))
        self.assertIsNone(bug_pr_mbt_routes.quint_run(QNT, "demo", "zTest"))

    def test_a_rust_test_is_found_by_its_mods_in_the_file(self):
        source = "fn top() { a(); }\nmod inner { fn t() { b(); } impl X { fn t() { c(); } } }\nfn f() { fn t() { d(); } }\nmod decl;"
        self.assertIn("a", bug_pr_mbt_routes.rust_test(source, "crate_path::top").body)
        self.assertIn("b", bug_pr_mbt_routes.rust_test(source, "inner::t").body)
        self.assertIn("b", bug_pr_mbt_routes.rust_test(source, "path::to::inner::t").body)
        self.assertIsNone(bug_pr_mbt_routes.rust_test(source, "t"))
        self.assertIsNone(bug_pr_mbt_routes.rust_test(source, "other::t"))
        with self.assertRaises(bug_pr_mbt_routes.AmbiguousTest):
            bug_pr_mbt_routes.rust_test("fn t() {}\nmod tests { fn t() { b(); } }", "a::tests::t")

    def test_rust_bodies_keep_strings_and_drop_comments(self):
        source = 'fn a() { let s = "/* }"; // }\n let r = r#"{ */"#; let c = \'}\'; }\nfn a_b() {}'
        body = bug_pr_mbt_routes.rust_test(source, "a").body
        self.assertEqual(body[-1], "}")
        self.assertIn('"/* }"', body)
        self.assertIn('r#"{ */"#', body)
        self.assertNotIn("// }", body)
        self.assertIsNone(bug_pr_mbt_routes.rust_test(source, "missing"))


if __name__ == "__main__":
    unittest.main()
