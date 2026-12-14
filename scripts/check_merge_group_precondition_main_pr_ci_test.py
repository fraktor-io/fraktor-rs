#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Fail-Closed unit tests for Main PR CI merge_group precondition (#273)."""

from __future__ import annotations

import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from typing import Any

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent))
import check_merge_group_precondition as mgp  # noqa: E402
from check_merge_group_precondition_test import (  # noqa: E402
    FORK_REPO,
    REPO,
    FakeGitHubClient,
    TempGitRepo,
    make_run,
    make_zip,
)

MAIN_PR_CI_WF = ".github/workflows/main-pr-ci.yml"


def _make_tree_repo(root: Path) -> tuple[TempGitRepo, str, str, str]:
    """Create a minimal git repo with base -> pr_commit and merge_group commit sharing PR tree."""
    repo = TempGitRepo(root)
    repo.write("README.md", "base\n")
    repo.write("crates/demo/lib.rs", "pub fn v() -> u32 { 1 }\n")
    base_sha = repo.commit("base")

    repo.write("crates/demo/lib.rs", "pub fn v() -> u32 { 2 }\n")
    pr_sha = repo.commit("feat: change (#101)")
    return repo, base_sha, pr_sha, repo.git("rev-parse", "--verify", f"{pr_sha}^{{tree}}")


def _build_main_pr_ci_artifact(
    root: Path, pr_number: int, pr_head_sha: str, ref: str = "HEAD"
) -> tuple[str, dict[str, Any]]:
    snap = mgp.snapshot_inputs(root, "main-pr-ci", ref)
    record = mgp.build_record(snap, REPO, pr_number, pr_head_sha)
    return mgp.artifact_name("main-pr-ci", pr_number, pr_head_sha), record


def _req(
    root: Path,
    base_sha: str,
    head_sha: str,
    *,
    head_ref: str = "refs/heads/gh-readonly-queue/main/pr-101-deadbeef",
    ref: str = "HEAD",
) -> mgp.VerifyRequest:
    return mgp.VerifyRequest(
        root=root,
        kind="main-pr-ci",
        repo=REPO,
        workflow_file=MAIN_PR_CI_WF,
        merge_group_head_ref=head_ref,
        merge_group_base_sha=base_sha,
        merge_group_head_sha=head_sha,
        ref=ref,
    )


class MainPrCiPreconditionTests(unittest.TestCase):
    def test_hash_and_record_use_exact_head_tree(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _, _, pr_sha, expected_tree = _make_tree_repo(root)
            snap = mgp.snapshot_inputs(root, "main-pr-ci", "HEAD")
            self.assertEqual(snap.input_tree_hash, expected_tree)
            self.assertEqual(snap.files, {})

            out = root / "precondition.json"
            rc = mgp.main(
                [
                    "--root",
                    str(root),
                    "record",
                    "--kind",
                    "main-pr-ci",
                    "--repo",
                    REPO,
                    "--pr-number",
                    "101",
                    "--pr-head-sha",
                    pr_sha,
                    "--output",
                    str(out),
                ]
            )
            self.assertEqual(rc, 0)
            self.assertIn(expected_tree, out.read_text(encoding="utf-8"))

    def test_exact_tree_match_passes(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _, base_sha, pr_sha, expected_tree = _make_tree_repo(root)
            art_name, record = _build_main_pr_ci_artifact(root, 101, pr_sha)
            client = FakeGitHubClient()
            client.register_pr(101, pr_sha, commit_shas=[pr_sha])
            client.register_runs(MAIN_PR_CI_WF, pr_sha, [make_run(5001, pr_sha, MAIN_PR_CI_WF)])
            client.register_artifact(5001, art_name, make_zip("precondition.json", record))

            passed, report = mgp.verify_merge_group(client, _req(root, base_sha, pr_sha))
            self.assertTrue(passed, report)
            self.assertIn(f"tree_hash={expected_tree}", report)

    def test_main_advanced_tree_mismatch_fails_closed(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            repo, base_sha, pr_sha, _ = _make_tree_repo(root)
            art_name, record = _build_main_pr_ci_artifact(root, 101, pr_sha, ref=pr_sha)

            # Simulate main advancing with a 1-byte change in merge_group HEAD.
            repo.write("README.md", "base+\n")
            mg_head = repo.commit("merge group after main advanced (#101)")

            client = FakeGitHubClient()
            client.register_pr(101, pr_sha, commit_shas=[pr_sha, mg_head])
            client.register_runs(MAIN_PR_CI_WF, pr_sha, [make_run(5002, pr_sha, MAIN_PR_CI_WF)])
            client.register_artifact(5002, art_name, make_zip("precondition.json", record))

            passed, report = mgp.verify_merge_group(client, _req(root, base_sha, mg_head))
            self.assertFalse(passed)
            self.assertIn("input_tree_hash mismatch", report)
            self.assertIn(mgp.REMEDIATION_MESSAGE, report)

    def test_multi_pr_batch_mismatch_fails_closed(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            repo, base_sha, pr1_sha, _ = _make_tree_repo(root)
            art1_name, rec1 = _build_main_pr_ci_artifact(root, 101, pr1_sha, ref=pr1_sha)

            # Second PR modifies another file in the same merge_group batch.
            repo.write("README.md", "pr2 change\n")
            pr2_sha = repo.commit("docs: pr2 (#102)")
            # PR #102 was verified against base + README only, not PR #101's tree.
            art2_name = mgp.artifact_name("main-pr-ci", 102, pr2_sha)
            rec2 = dict(rec1, pr_number=102, pr_head_sha=pr2_sha, input_tree_hash="1" * 40)

            client = FakeGitHubClient()
            client.register_pr(101, pr1_sha, commit_shas=[pr1_sha])
            client.register_pr(102, pr2_sha, commit_shas=[pr2_sha])
            client.register_runs(MAIN_PR_CI_WF, pr1_sha, [make_run(5011, pr1_sha, MAIN_PR_CI_WF)])
            client.register_runs(MAIN_PR_CI_WF, pr2_sha, [make_run(5012, pr2_sha, MAIN_PR_CI_WF)])
            client.register_artifact(5011, art1_name, make_zip("precondition.json", rec1))
            client.register_artifact(5012, art2_name, make_zip("precondition.json", rec2))

            passed, report = mgp.verify_merge_group(client, _req(root, base_sha, pr2_sha))
            self.assertFalse(passed)
            self.assertIn("#101", report)
            self.assertIn("#102", report)

    def test_missing_artifact_and_fork_pr_fail_closed(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _, base_sha, pr_sha, _ = _make_tree_repo(root)

            # Missing official run/artifact
            client_missing = FakeGitHubClient()
            client_missing.register_pr(101, pr_sha, commit_shas=[pr_sha])
            client_missing.register_runs(MAIN_PR_CI_WF, pr_sha, [])
            passed, report = mgp.verify_merge_group(client_missing, _req(root, base_sha, pr_sha))
            self.assertFalse(passed)
            self.assertIn("no official successful pull_request run", report)

            # Fork PR without same-repo artifact
            client_fork = FakeGitHubClient()
            client_fork.register_pr(101, pr_sha, head_repo=FORK_REPO, commit_shas=[pr_sha])
            passed_fork, report_fork = mgp.verify_merge_group(client_fork, _req(root, base_sha, pr_sha))
            self.assertFalse(passed_fork)
            self.assertIn("fork PR", report_fork)

    def test_malformed_git_state_and_api_errors_fail_closed(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            repo, base_sha, pr_sha, _ = _make_tree_repo(root)
            client = FakeGitHubClient()

            # Missing base/head SHAs
            with self.assertRaises(mgp.PreconditionError):
                mgp.verify_merge_group(client, _req(root, "", pr_sha))

            # Checkout HEAD != merge_group_head_sha
            with self.assertRaises(mgp.PreconditionError):
                mgp.verify_merge_group(client, _req(root, base_sha, base_sha))

            # Base SHA not on first-parent chain
            with self.assertRaises(mgp.PreconditionError):
                mgp.verify_merge_group(client, _req(root, "f" * 40, pr_sha))

            # GitHub API error raises PreconditionError (CLI exits 1)
            client.fail_path = "/pulls"
            with self.assertRaises(mgp.PreconditionError):
                mgp.verify_merge_group(client, _req(root, base_sha, pr_sha))

            # Missing GITHUB_TOKEN exits 1 via CLI
            old_token = os.environ.pop("GITHUB_TOKEN", None)
            try:
                rc = mgp.main(
                    [
                        "--root",
                        str(root),
                        "verify",
                        "--kind",
                        "main-pr-ci",
                        "--repo",
                        REPO,
                        "--merge-group-base-sha",
                        base_sha,
                        "--merge-group-head-sha",
                        pr_sha,
                    ]
                )
                self.assertEqual(rc, 1)
            finally:
                if old_token is not None:
                    os.environ["GITHUB_TOKEN"] = old_token

            # Keep repo reference used
            self.assertTrue((repo.root / "README.md").exists())

    def test_tampered_artifact_payload_fails_closed(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _, base_sha, pr_sha, _ = _make_tree_repo(root)
            art_name, valid_rec = _build_main_pr_ci_artifact(root, 101, pr_sha)
            for label, mutator in (
                ("verified_false", lambda r: {**r, "verified": False}),
                ("wrong_kind", lambda r: {**r, "workflow_kind": "quint"}),
                ("wrong_sha", lambda r: {**r, "pr_head_sha": "0" * 40}),
                ("bad_hash", lambda r: {**r, "input_tree_hash": "not-a-hex-hash"}),
            ):
                with self.subTest(case=label):
                    client = FakeGitHubClient()
                    client.register_pr(101, pr_sha, commit_shas=[pr_sha])
                    client.register_runs(MAIN_PR_CI_WF, pr_sha, [make_run(5020, pr_sha, MAIN_PR_CI_WF)])
                    client.register_artifact(5020, art_name, make_zip("precondition.json", mutator(valid_rec)))
                    passed, _ = mgp.verify_merge_group(client, _req(root, base_sha, pr_sha))
                    self.assertFalse(passed)


class MainPrCiWorkflowStructureTests(unittest.TestCase):
    def setUp(self) -> None:
        self.wf = yaml.safe_load((mgp.ROOT / MAIN_PR_CI_WF).read_text(encoding="utf-8"))
        self.gate_script = self.wf["jobs"]["gate"]["steps"][0]["run"]

    def _run_gate(self, overrides: dict[str, str]) -> int:
        env = {
            **os.environ,
            "EVENT": "pull_request",
            "CI_RESULT": "success",
            "CHECK_RESULT": "success",
            "FAST_GATES_RESULT": "success",
            "FULL_CHECK": "true",
            "QUINT_SPECS": "false",
            "QUINT_RAN": "true",
            "DOCS_ONLY": "",
            "DOCS_CHECK_RESULT": "",
            "SAME_REPO": "true",
            "RECORD_RESULT": "success",
            "PRECONDITION_RESULT": "skipped",
            **overrides,
        }
        return subprocess.run(["bash", "-e", "-c", self.gate_script], env=env, capture_output=True).returncode

    def test_merge_group_never_invokes_ci_or_self_hosted_runners(self) -> None:
        jobs = self.wf["jobs"]
        self.assertEqual(jobs["ci"]["if"], "${{ github.event_name != 'merge_group' }}")
        self.assertEqual(jobs["merge-group-precondition"]["runs-on"], "ubuntu-latest")
        self.assertEqual(jobs["record-precondition"]["runs-on"], "ubuntu-latest")
        self.assertEqual(jobs["gate"]["runs-on"], "ubuntu-latest")
        self.assertEqual(jobs["gate"]["if"], "${{ always() && !cancelled() }}")
        verify_steps = "\n".join(str(s.get("run", "")) for s in jobs["merge-group-precondition"]["steps"])
        self.assertIn("--kind main-pr-ci", verify_steps)
        self.assertNotIn("--decision-output", verify_steps)
        self.assertNotIn("fallback", verify_steps)

    def test_gate_merge_group_is_strictly_fail_closed(self) -> None:
        self.assertEqual(
            self._run_gate({"EVENT": "merge_group", "CI_RESULT": "skipped", "PRECONDITION_RESULT": "success"}), 0
        )
        for bad in ("failure", "cancelled", "skipped", ""):
            with self.subTest(precondition=bad):
                self.assertNotEqual(
                    self._run_gate({"EVENT": "merge_group", "CI_RESULT": "skipped", "PRECONDITION_RESULT": bad}), 0
                )

    def test_gate_pull_request_same_repo_fork_and_docs_only(self) -> None:
        self.assertEqual(self._run_gate({}), 0)
        self.assertNotEqual(self._run_gate({"RECORD_RESULT": "failure"}), 0)
        self.assertNotEqual(self._run_gate({"RECORD_RESULT": "skipped"}), 0)
        # Fork PR skips record-precondition and passes when CI passes
        self.assertEqual(self._run_gate({"SAME_REPO": "false", "RECORD_RESULT": "skipped"}), 0)
        # Docs-only PR (compatible with PR #253)
        docs_env = {
            "DOCS_ONLY": "true",
            "DOCS_CHECK_RESULT": "success",
            "CHECK_RESULT": "",
            "FAST_GATES_RESULT": "",
            "FULL_CHECK": "",
            "QUINT_SPECS": "",
            "QUINT_RAN": "",
        }
        self.assertEqual(self._run_gate(docs_env), 0)
        self.assertNotEqual(self._run_gate({**docs_env, "RECORD_RESULT": "skipped"}), 0)
        self.assertEqual(self._run_gate({**docs_env, "SAME_REPO": "false", "RECORD_RESULT": "skipped"}), 0)
        # Unexpected event fails closed
        self.assertNotEqual(self._run_gate({"EVENT": "push"}), 0)


if __name__ == "__main__":
    unittest.main()
