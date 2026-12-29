#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Controls for quint_full_frame.py.

The negative control is #1275: it changed test_actor_auto_receive.qnt,
the PR Quint Verify checked it with 5 steps only, and the weekly full run
found the deadlock at 8 steps after the merge (#1462). The selection must
pick that spec for that change.

The second is #1592 (#1603): main changed listeners_order.qnt after the
event's base.sha, the diff against that base counted it as the PR's, and the
full run of a spec the PR did not change timed out.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import mbt_registry  # noqa: E402
import quint_full_frame  # noqa: E402
from mbt_registry_fixture import write_registry  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
AUTO_RECEIVE = "crates/actor-testkit/bundle/specs/interface/test_actor_auto_receive_contract.qnt"


def entry(spec, **budget):
    return {
        "spec": spec,
        "main": Path(spec).stem,
        "invariant": "invariant",
        "max_steps": 5,
        "timeout_sec": 60,
        "full_max_steps": 8,
        "full_timeout_sec": 90,
        **budget,
    }


def git(root, *args):
    return subprocess.run(["git", "-C", str(root), *args], check=True, capture_output=True, text=True).stdout


class SelectTests(unittest.TestCase):
    QUEUE = "specs/queue.qnt"
    MAILBOX = "specs/mailbox.qnt"
    OTHER = "specs/other.qnt"

    def setUp(self):
        self.files = {
            self.QUEUE: "module queue { val q = 1 }\n",
            self.MAILBOX: 'module mailbox {\n  import queue as q from "./queue"\n}\n',
            self.OTHER: 'module other {\n  // import queue as q from "./queue"\n}\n',
        }
        self.base = [entry(self.QUEUE), entry(self.MAILBOX), entry(self.OTHER)]

    def picked(self, changed, head=None):
        chosen = quint_full_frame.select(self.base, head or self.base, set(changed), self.files.get)
        return [item["spec"] for item in chosen]

    def test_no_change_picks_nothing(self):
        self.assertEqual(self.picked([]), [])

    def test_a_changed_spec_and_its_importer_are_picked(self):
        self.assertEqual(self.picked([self.QUEUE]), [self.QUEUE, self.MAILBOX])

    def test_an_import_in_a_comment_does_not_count(self):
        self.assertNotIn(self.OTHER, self.picked([self.QUEUE]))

    def test_an_importer_alone_does_not_pick_what_it_imports(self):
        self.assertEqual(self.picked([self.MAILBOX]), [self.MAILBOX])

    def test_a_changed_registration_is_picked(self):
        head = [entry(self.QUEUE), entry(self.MAILBOX), entry(self.OTHER, full_timeout_sec=240)]
        self.assertEqual(self.picked([], head), [self.OTHER])

    def test_a_new_registration_is_picked(self):
        head = [*self.base, entry("specs/new.qnt")]
        self.assertEqual(self.picked([], head), ["specs/new.qnt"])

    def test_an_import_over_lines_counts(self):
        self.files[self.OTHER] = 'module other {\n  import queue as q\n    from "./queue"\n}\n'
        self.assertIn(self.OTHER, self.picked([self.QUEUE]))

    def test_an_import_with_arguments_counts(self):
        self.files[self.OTHER] = 'module other {\n  import queue(C = false).* from "./queue"\n}\n'
        self.assertIn(self.OTHER, self.picked([self.QUEUE]))

    def test_an_import_with_a_string_argument_counts(self):
        self.files[self.OTHER] = 'module other {\n  import queue(Bug = "none").* from "./queue"\n}\n'
        self.assertIn(self.OTHER, self.picked([self.QUEUE]))

    def test_the_imports_of_the_repository_specs_resolve_to_files(self):
        for spec in (
            "crates/actor/kernel/specs/impl/frequency_sketch_test_impl.qnt",
            "crates/actor/kernel/specs/impl/double_linked_list_test_impl.qnt",
        ):
            text = (ROOT / spec).read_text(encoding="utf-8")
            with self.subTest(spec=spec):
                found = quint_full_frame.imported(spec, text)
                self.assertTrue(found)
                self.assertTrue(all((ROOT / path).is_file() for path in found), found)

    def test_an_unregistered_file_in_between_is_followed(self):
        self.files[self.OTHER] = 'module other {\n  import helper.* from "./helper"\n}\n'
        self.files["specs/helper.qnt"] = 'module helper {\n  import queue.* from "./queue"\n}\n'
        self.assertIn(self.OTHER, self.picked([self.QUEUE]))

    def test_an_import_cycle_ends(self):
        self.files[self.QUEUE] = 'module queue {\n  import mailbox.* from "./mailbox"\n}\n'
        self.assertEqual(self.picked(["specs/unrelated.qnt"]), [])

    def test_the_job_limit_covers_each_full_timeout(self):
        self.assertEqual(quint_full_frame.job_minutes([entry("a.qnt", full_timeout_sec=600)]), 15)
        self.assertEqual(quint_full_frame.job_minutes([entry("a.qnt"), entry("b.qnt")]), 13)
        self.assertEqual(quint_full_frame.job_minutes([entry("a.qnt", full_timeout_sec=None, timeout_sec=300)]), 10)
        self.assertEqual(quint_full_frame.job_minutes([entry("a.qnt", full_timeout_sec=None, timeout_sec=None)]), 9)

    def test_other_files_pick_nothing(self):
        self.assertEqual(self.picked(["crates/a/src/lib.rs", "specs/notes.md"]), [])


class PastBugTests(unittest.TestCase):
    def test_pr_1275_picks_the_spec_that_deadlocks_at_full_depth(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            git(root, "init", "-q", "-b", "main")
            git(root, "config", "user.email", "test@example.invalid")
            git(root, "config", "user.name", "test")
            git(root, "config", "commit.gpgsign", "false")
            other = "crates/actor/bundle/specs/other.qnt"
            for path, body in (
                (AUTO_RECEIVE, "module test_actor_auto_receive {\n  val step = 1\n}\n"),
                (other, "module other {\n  val step = 1\n}\n"),
            ):
                target = root / path
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_text(body, encoding="utf-8")
            write_registry(
                root,
                mbt_registry.QUINT_FILE,
                {"specs": [entry(AUTO_RECEIVE, max_steps=5, full_max_steps=8), entry(other)]},
            )
            git(root, "add", "-A")
            git(root, "commit", "-qm", "base before #1275")
            base = git(root, "rev-parse", "HEAD").strip()

            (root / AUTO_RECEIVE).write_text("module test_actor_auto_receive {\n  val step = 2\n}\n", encoding="utf-8")
            git(root, "commit", "-qam", "PR #1275 modifies test_actor_auto_receive.qnt")
            head = git(root, "rev-parse", "HEAD").strip()

            changed = set(git(root, "diff", "--no-renames", "--name-only", base, head).split())
            tree = mbt_registry.GitTree(root, head)
            chosen = quint_full_frame.select(
                mbt_registry.load_quint(mbt_registry.GitTree(root, base))["specs"],
                mbt_registry.load_quint(tree)["specs"],
                changed,
                tree.read,
            )
            self.assertEqual([(item["spec"], item["full_max_steps"]) for item in chosen], [(AUTO_RECEIVE, 8)])


class WorkflowTests(unittest.TestCase):
    def _selection_base(self, event: str, merge_group_base: str) -> str:
        """The --base the full-budget selection step passes, run with a stub python3."""
        workflow = (ROOT / ".github/workflows/quint-verify.yml").read_text(encoding="utf-8")
        step = workflow[workflow.index("      - name: Select the specs to check with their full budget") :]
        step = step[: step.index("\n\n")] if "\n\n" in step else step
        self.assertNotIn("pull_request.base.sha", step)
        self.assertIn("MERGE_GROUP_BASE: ${{ github.event.merge_group.base_sha }}", step)
        script = "\n".join(line.removeprefix("          ") for line in step[step.index("run: |\n") + 8 :].splitlines())
        with tempfile.TemporaryDirectory() as tmp:
            stub = Path(tmp) / "python3"
            stub.write_text('#!/usr/bin/env bash\nprintf "%s\\n" "$@" > "$ARGS_FILE"\n', encoding="utf-8")
            stub.chmod(0o755)
            args_file = Path(tmp) / "args"
            env = {
                **os.environ,
                "PATH": f"{tmp}:{os.environ['PATH']}",
                "ARGS_FILE": str(args_file),
                "GITHUB_EVENT_NAME": event,
                "MERGE_GROUP_BASE": merge_group_base,
                "RUNNER_TEMP": tmp,
                "GITHUB_OUTPUT": str(Path(tmp) / "out"),
                "GITHUB_STEP_SUMMARY": str(Path(tmp) / "summary"),
            }
            subprocess.run(["bash", "-e", "-c", script], env=env, check=True, capture_output=True)
            args = args_file.read_text(encoding="utf-8").splitlines()
        return args[args.index("--base") + 1]

    def test_the_selection_diffs_against_the_parent_of_the_merge_commit(self):
        """A stale pull_request.base.sha selected the specs other PRs changed on main (#1590)."""
        self.assertEqual(self._selection_base("pull_request", ""), "HEAD^1")
        self.assertEqual(self._selection_base("pull_request", "a" * 40), "HEAD^1")

    def test_a_merge_group_diffs_against_its_base_sha(self):
        """A merge group selects the specs its whole group changes (#576)."""
        self.assertEqual(self._selection_base("merge_group", "b" * 40), "b" * 40)


class MainMovedTests(unittest.TestCase):
    """A PR run checks out the merge of the PR head into a main that moved after the event's base.sha."""

    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        root = self.root = Path(self.directory.name)
        git(root, "init", "-q", "-b", "main")
        git(root, "config", "user.email", "test@example.invalid")
        git(root, "config", "user.name", "test")
        (root / "specs").mkdir()
        for name in ("pr", "main", "registered"):
            (root / f"specs/{name}.qnt").write_text(f"module {name} {{}}\n", encoding="utf-8")
        self.register(entry("specs/pr.qnt"), entry("specs/main.qnt"), entry("specs/registered.qnt"))
        git(root, "add", "-A")
        git(root, "commit", "-qm", "base")
        self.stale_base = git(root, "rev-parse", "HEAD").strip()
        git(root, "checkout", "-q", "-b", "pr")
        (root / "specs/pr.qnt").write_text("module pr { val x = 1 }\n", encoding="utf-8")
        git(root, "commit", "-qam", "the PR changes its spec")
        git(root, "checkout", "-q", "main")
        (root / "specs/main.qnt").write_text("module main { val x = 1 }\n", encoding="utf-8")
        self.register(
            entry("specs/pr.qnt"), entry("specs/main.qnt"), entry("specs/registered.qnt", full_timeout_sec=240)
        )
        git(root, "commit", "-qam", "main changes another spec and a registration")
        git(root, "merge", "-q", "--no-ff", "-m", "the merge a PR run checks out", "pr")

    def register(self, *specs):
        write_registry(self.root, mbt_registry.QUINT_FILE, {"specs": list(specs)})

    def picked(self, base):
        manifest = self.root / "m.json"
        with open(self.root / "stdout.txt", "w") as stdout:
            saved, sys.stdout = sys.stdout, stdout
            try:
                quint_full_frame.main(["--root", str(self.root), "--base", base, "--output", str(manifest)])
            finally:
                sys.stdout = saved
        return [item["spec"] for item in json.loads(manifest.read_text(encoding="utf-8"))["specs"]]

    def test_only_the_specs_the_pr_changes_are_picked(self):
        # The workflow passes the first parent of the merge (WorkflowTests).
        self.assertEqual(self.picked("HEAD^1"), ["specs/pr.qnt"])

    def test_the_stale_base_picks_what_only_main_changed(self):
        # 負の対照：#1603 の前の数え方（event の base.sha と merge の HEAD を比べる）。
        self.assertEqual(
            sorted(self.picked(self.stale_base)), ["specs/main.qnt", "specs/pr.qnt", "specs/registered.qnt"]
        )


class CliTests(unittest.TestCase):
    def test_outputs_count_minutes_and_manifest(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            git(root, "init", "-q")
            git(root, "config", "user.email", "test@example.invalid")
            git(root, "config", "user.name", "test")
            write_registry(root, mbt_registry.QUINT_FILE, {"specs": [entry("specs/a.qnt")]})
            (root / "specs").mkdir()
            (root / "specs/a.qnt").write_text("module a {}\n", encoding="utf-8")
            git(root, "add", "-A")
            git(root, "commit", "-qm", "base")
            (root / "specs/a.qnt").write_text("module a { val x = 1 }\n", encoding="utf-8")
            git(root, "commit", "-qam", "change")
            output = root / "out.txt"
            with open(root / "stdout.txt", "w") as stdout:
                saved, sys.stdout = sys.stdout, stdout
                try:
                    code = quint_full_frame.main(
                        [
                            "--root",
                            str(root),
                            "--base",
                            "HEAD^",
                            "--output",
                            str(root / "m.json"),
                            "--github-output",
                            str(output),
                        ]
                    )
                finally:
                    sys.stdout = saved
            self.assertEqual(code, 0)
            lines = dict(line.split("=", 1) for line in output.read_text(encoding="utf-8").splitlines())
            self.assertEqual((lines["count"], lines["minutes"]), ("1", "9"))  # 90 秒の full 枠は 4 分で数える
            self.assertEqual([item["spec"] for item in json.loads(lines["manifest"])["specs"]], ["specs/a.qnt"])


if __name__ == "__main__":
    unittest.main()
