#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""spec_port_gaps_guard.py の試験（#1416）。

python3 ledger/tools/spec_port_gaps_guard_test.py
"""

import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))

import spec_port_gaps_guard as guard  # noqa: E402

GIT_ENV = {**os.environ, "GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_NOSYSTEM": "1"}
SUMMARY = "合計 41 ノード、不足 486 ケース\n"


def git(repo, *args, check=True):
    command = ["git", "-C", str(repo), "-c", "user.name=t", "-c", "user.email=t@example.invalid", *args]
    return subprocess.run(command, capture_output=True, text=True, env=GIT_ENV, check=check)


class GuardTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.repo = Path(self.tmp.name)
        git(self.repo, "init", "-q", "-b", "main")
        self.write(guard.GAPS, SUMMARY)
        self.write("ledger/nodes.yaml", "nodes:\n- id: a\n")
        self.base = self.commit("base")

    def tearDown(self):
        self.tmp.cleanup()

    def write(self, path, text):
        target = self.repo / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text, encoding="utf-8")

    def commit(self, subject):
        git(self.repo, "add", "-A")
        git(self.repo, "commit", "-q", "-m", subject)
        return git(self.repo, "rev-parse", "HEAD").stdout.strip()

    def errors(self, event=None, head_ref=None, same_repo=True):
        return guard.errors(self.repo, self.base, event, head_ref, same_repo)

    def branch(self, name, node, render):
        git(self.repo, "checkout", "-q", "-b", name, self.base)
        self.write(f"crates/{node}_spec.rs", "#[test]\nfn ported() {}\n")
        if render:
            self.write(guard.GAPS, SUMMARY.replace("41", f"41 と {node}"))
        return self.commit(f"feat: {node} を移す")

    def test_a_change_elsewhere_passes(self):
        self.write("ledger/nodes.yaml", "nodes:\n- id: b\n")
        self.commit("feat: b を移す")
        self.assertEqual(self.errors(), [])
        self.assertEqual(self.errors("pull_request", "feature"), [])

    def test_a_normal_commit_that_rewrites_the_list_fails(self):
        self.write(guard.GAPS, SUMMARY.replace("41", "42"))
        self.commit("feat: c を移す")
        found = self.errors()
        self.assertEqual(len(found), 1)
        self.assertIn("feat: c を移す", found[0])

    def test_the_refresh_commit_passes(self):
        self.write(guard.GAPS, SUMMARY.replace("41", "42"))
        self.commit(f"{guard.REFRESH_TITLE} (#9)")
        self.assertEqual(self.errors(), [])

    def test_a_merge_group_with_the_refresh_and_a_normal_rewrite_fails(self):
        self.write(guard.GAPS, SUMMARY.replace("41", "42"))
        self.commit(f"{guard.REFRESH_TITLE} (#9)")
        self.write(guard.GAPS, SUMMARY.replace("41", "43"))
        self.commit("feat: d を移す (#10)")
        found = self.errors()
        self.assertEqual(len(found), 1)
        self.assertIn("feat: d を移す (#10)", found[0])

    def test_an_uncommitted_rewrite_fails(self):
        self.write(guard.GAPS, SUMMARY.replace("41", "42"))
        self.assertIn("コミットしていない変更", self.errors()[0])

    def test_a_pull_request_is_told_apart_by_its_branch(self):
        self.write(guard.GAPS, SUMMARY.replace("41", "42"))
        self.commit("anything")
        refresh = guard.REFRESH_BRANCH_PREFIX + "123"
        self.assertEqual(self.errors("pull_request", refresh), [])
        self.assertIn("feature", self.errors("pull_request", "feature")[0])
        self.assertIn("fork", self.errors("pull_request", refresh, same_repo=False)[0])

    def test_a_staged_rewrite_fails_even_when_the_working_tree_is_restored(self):
        self.write(guard.GAPS, SUMMARY.replace("41", "42"))
        git(self.repo, "add", guard.GAPS)
        self.write(guard.GAPS, SUMMARY)
        self.assertIn("コミットしていない変更", self.errors()[0])
        self.assertTrue(self.errors("pull_request", "feature"))

    def test_the_head_is_read_from_the_pull_request_event(self):
        def event(head_repo):
            path = self.repo / f"event-{head_repo.replace('/', '-')}.json"
            path.write_text(
                json.dumps(
                    {
                        "pull_request": {
                            "head": {"ref": guard.REFRESH_BRANCH_PREFIX + "1", "repo": {"full_name": head_repo}},
                            "base": {"ref": "main", "repo": {"full_name": "fraktor-io/fraktor-rs"}},
                        }
                    }
                ),
                encoding="utf-8",
            )
            return str(path)

        self.assertEqual(
            guard.pull_request_head(event("fraktor-io/fraktor-rs")), (guard.REFRESH_BRANCH_PREFIX + "1", True)
        )
        self.assertEqual(guard.pull_request_head(event("someone/fraktor-rs"))[1], False)
        self.assertEqual(guard.pull_request_head(None), (None, False))

    def test_two_pull_requests_that_leave_the_list_alone_merge_cleanly(self):
        left = self.branch("left", "b", render=False)
        right = self.branch("right", "c", render=False)
        merged = git(self.repo, "merge-tree", "--write-tree", left, right, check=False)
        self.assertEqual(merged.returncode, 0, merged.stdout)

    def test_two_pull_requests_that_render_the_list_conflict_on_it(self):
        left = self.branch("left", "b", render=True)
        right = self.branch("right", "c", render=True)
        merged = git(self.repo, "merge-tree", "--write-tree", left, right, check=False)
        self.assertEqual(merged.returncode, 1, merged.stdout)
        self.assertIn(guard.GAPS, merged.stdout)

    def test_a_pull_request_is_compared_with_the_first_parent_of_the_test_merge(self):
        git(self.repo, "checkout", "-q", "-b", "feature", self.base)
        self.write("crates/x.rs", "fn x() {}\n")
        feature = self.commit("feat: x を移す")
        git(self.repo, "checkout", "-q", "main")
        self.write(guard.GAPS, SUMMARY.replace("41", "42"))
        main = self.commit(f"{guard.REFRESH_TITLE} (#9)")
        git(self.repo, "merge", "-q", "--no-ff", "-m", "Merge feature into main", feature)
        self.assertEqual(guard.first_parent(self.repo), main)
        self.assertEqual(guard.resolve_base(self.repo, None, "pull_request"), main)
        self.assertEqual(guard.errors(self.repo, main, "pull_request", "feature", True), [])
        self.assertTrue(guard.errors(self.repo, self.base, "pull_request", "feature", True))

    def test_a_base_that_cannot_be_read_stops_instead_of_reporting_a_change(self):
        with self.assertRaises(SystemExit):
            guard.errors(self.repo, "1" * 40, "pull_request", "feature", True)

    def test_the_command_exits_non_zero_on_a_rewrite(self):
        self.write(guard.GAPS, SUMMARY.replace("41", "42"))
        self.commit("feat: e を移す")
        env = {
            key: value
            for key, value in os.environ.items()
            if key not in ("GITHUB_EVENT_NAME", "GITHUB_EVENT_PATH", "MBT_BASE_SHA")
        }
        result = subprocess.run(
            [sys.executable, guard.__file__, "--repo", str(self.repo), "--base", self.base],
            capture_output=True,
            text=True,
            env=env,
        )
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)


class ShallowHistoryTests(unittest.TestCase):
    """main の CI と同じ順（HEAD を浅く、次に base を depth 1）で取得した、本物の浅いリポジトリで判定する。"""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.origin = Path(self.tmp.name) / "origin"
        self.repo = Path(self.tmp.name) / "checkout"
        for repo in (self.origin, self.repo):
            repo.mkdir()
            git(repo, "init", "-q", "-b", "main")
        git(self.origin, "config", "uploadpack.allowAnySHA1InWant", "true")
        git(self.repo, "remote", "add", "origin", self.origin.as_uri())
        self.cases = 486
        (self.origin / guard.GAPS).parent.mkdir(parents=True)
        self.commit("chore: before the base")
        self.base = self.commit("chore: base")

    def commit(self, subject, rewrite=True):
        if rewrite:
            self.cases -= 1
            (self.origin / guard.GAPS).write_text(f"不足 {self.cases} ケース\n", encoding="utf-8")
        git(self.origin, "add", "-A")
        git(self.origin, "commit", "-q", "--allow-empty", "-m", subject)
        return git(self.origin, "rev-parse", "HEAD").stdout.strip()

    def refresh(self):
        return self.commit(f"{guard.REFRESH_TITLE} (#9)")

    def checkout(self, boundary, depth=2):
        head = git(self.origin, "rev-parse", "HEAD").stdout.strip()
        git(self.repo, "fetch", "-q", "--no-tags", f"--depth={depth}", "origin", head)
        git(self.repo, "checkout", "-q", "--detach", head)
        git(self.repo, "fetch", "-q", "--no-tags", "--depth=1", "origin", self.base)
        shallow = (self.repo / ".git/shallow").read_text(encoding="utf-8").split()
        self.assertEqual(sorted(shallow), sorted([boundary, self.base]))

    def errors(self):
        return guard.errors(self.repo, self.base, "push", None, False)

    def test_a_boundary_commit_that_left_the_list_alone_is_not_blamed(self):
        boundary = self.commit("feat: a を移す (#8)", rewrite=False)
        self.refresh()
        self.checkout(boundary)
        self.assertEqual(self.errors(), [])

    def test_a_boundary_commit_that_rewrote_the_list_fails(self):
        boundary = self.commit("feat: a を移す (#8)")
        self.refresh()
        self.checkout(boundary)
        found = self.errors()
        self.assertEqual(len(found), 1, found)
        self.assertIn("feat: a を移す (#8)", found[0])

    def test_a_rewrite_hidden_behind_the_boundary_fails(self):
        self.commit("feat: a を移す (#8)")
        boundary = self.refresh()
        self.commit("feat: b を移す (#10)", rewrite=False)
        self.checkout(boundary)
        found = self.errors()
        self.assertEqual(len(found), 1, found)
        self.assertIn("feat: a を移す (#8)", found[0])

    def test_a_range_longer_than_one_deepening_is_read_to_the_base(self):
        self.commit("feat: a を移す (#8)")
        commits = [self.refresh() for _ in range(6)]
        self.checkout(commits[-3], depth=3)
        with mock.patch.object(guard, "DEEPEN_COMMITS", 2):
            found = self.errors()
        self.assertEqual(len(found), 1, found)
        self.assertIn("feat: a を移す (#8)", found[0])

    def test_history_that_cannot_be_fetched_fails_as_incomplete(self):
        self.commit("feat: a を移す (#8)")
        boundary = self.refresh()
        self.commit("feat: b を移す (#10)", rewrite=False)
        self.checkout(boundary)
        git(self.repo, "remote", "set-url", "origin", (self.origin / "missing").as_uri())
        with mock.patch.object(guard, "DEEPEN_RETRY_SECONDS", 0):
            found = self.errors()
        self.assertEqual(len(found), 1, found)
        self.assertIn("history is incomplete", found[0])
        self.assertIn(boundary[:12], found[0])

    def test_a_shallow_lock_held_by_a_parallel_gate_is_waited_for(self):
        boundary = self.commit("feat: a を移す (#8)", rewrite=False)
        self.refresh()
        self.checkout(boundary)
        lock = self.repo / ".git/shallow.lock"
        lock.touch()
        releases = []

        def release(_seconds):
            releases.append(lock.exists())
            lock.unlink(missing_ok=True)

        with mock.patch.object(guard.time, "sleep", release):
            self.assertEqual(self.errors(), [])
        self.assertEqual(releases, [True])


if __name__ == "__main__":
    unittest.main()
