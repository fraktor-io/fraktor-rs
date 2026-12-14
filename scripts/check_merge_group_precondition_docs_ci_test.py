#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Fail-Closed unit tests for Docs CI merge_group precondition (#249)."""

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
import check_merge_group_precondition as mgp
from check_merge_group_precondition_test import FORK_REPO, REPO, FakeGitHubClient, TempGitRepo, make_run, make_zip

DOCS_CI_WF = ".github/workflows/docs-ci.yml"


def _make_docs_repo(root: Path) -> tuple[TempGitRepo, str, str]:
    """Create a minimal git repo covering every Docs CI input category."""
    repo = TempGitRepo(root)
    repo.write("README.md", "# fraktor-rs\n")
    repo.write("docs/guide.md", "# Guide\n")
    repo.write("website/zensical.toml", 'site_name = "fraktor"\n')
    repo.write("website/docs/index.md", "# Home\n")
    repo.write("tools/doc-semantic-verify/schema/doc_semantics.yaml", "id: test\n")
    repo.write("scripts/check_public_hygiene.py", "# hygiene\n")
    repo.write("scripts/public-hygiene-baseline.json", '{"files": {}}\n')
    repo.write("scripts/detect_docs_ci_changes.py", "# detect\n")
    repo.write("scripts/check_merge_group_precondition.py", "# verify\n")
    repo.write("scripts/merge_group_precondition_hash.py", "# hash\n")
    repo.write(DOCS_CI_WF, "name: Docs CI\n")
    repo.write("crates/demo/src/lib.rs", "pub fn v() -> u32 { 1 }\n")
    base_sha = repo.commit("base")

    repo.write("docs/guide.md", "# Guide v2\n")
    pr_sha = repo.commit("docs: update guide (#253)")
    return repo, base_sha, pr_sha


def _build_docs_ci_artifact(
    root: Path, pr_number: int, pr_head_sha: str, ref: str = "HEAD"
) -> tuple[str, dict[str, Any]]:
    snap = mgp.snapshot_inputs(root, "docs-ci", ref)
    record = mgp.build_record(snap, REPO, pr_number, pr_head_sha)
    return mgp.artifact_name("docs-ci", pr_number, pr_head_sha), record


def _req(
    root: Path,
    base_sha: str,
    head_sha: str,
    *,
    head_ref: str = "refs/heads/gh-readonly-queue/main/pr-253-deadbeef",
    ref: str = "HEAD",
) -> mgp.VerifyRequest:
    return mgp.VerifyRequest(
        root=root,
        kind="docs-ci",
        repo=REPO,
        workflow_file=DOCS_CI_WF,
        merge_group_head_ref=head_ref,
        merge_group_base_sha=base_sha,
        merge_group_head_sha=head_sha,
        ref=ref,
    )


class DocsCiPreconditionTests(unittest.TestCase):
    def test_hash_and_record_cover_closed_docs_ci_input_set(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _, _, pr_sha = _make_docs_repo(root)
            snap = mgp.snapshot_inputs(root, "docs-ci", "HEAD")
            self.assertEqual(snap.kind, "docs-ci")
            self.assertEqual(len(snap.input_tree_hash), 64)
            self.assertEqual(
                set(snap.files),
                {
                    "README.md",
                    "docs/guide.md",
                    "website/zensical.toml",
                    "website/docs/index.md",
                    "tools/doc-semantic-verify/schema/doc_semantics.yaml",
                    "scripts/check_public_hygiene.py",
                    "scripts/public-hygiene-baseline.json",
                    "scripts/detect_docs_ci_changes.py",
                    "scripts/check_merge_group_precondition.py",
                    "scripts/merge_group_precondition_hash.py",
                    DOCS_CI_WF,
                },
            )
            self.assertNotIn("crates/demo/src/lib.rs", snap.files)

            out = root / "precondition.json"
            rc = mgp.main(
                [
                    "--root",
                    str(root),
                    "record",
                    "--kind",
                    "docs-ci",
                    "--repo",
                    REPO,
                    "--pr-number",
                    "253",
                    "--pr-head-sha",
                    pr_sha,
                    "--output",
                    str(out),
                ]
            )
            self.assertEqual(rc, 0)
            self.assertIn(snap.input_tree_hash, out.read_text(encoding="utf-8"))

    def test_symlink_policy_for_docs_ci_inputs(self) -> None:
        # Closed root markdown alias (like CLAUDE.md -> README.md) is allowed because target is hashed too.
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            repo, _, _ = _make_docs_repo(root)
            (root / "CLAUDE.md").symlink_to("README.md")
            repo.git("add", "CLAUDE.md")
            repo.commit("docs: add closed root markdown symlink")
            snap = mgp.snapshot_inputs(root, "docs-ci", "HEAD")
            self.assertIn("CLAUDE.md", snap.files)
            self.assertIn("README.md", snap.files)

        # Symlink pointing outside docs-ci input set fails closed.
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            repo, _, _ = _make_docs_repo(root)
            (root / "docs" / "leak.md").symlink_to("../crates/demo/src/lib.rs")
            repo.git("add", "docs/leak.md")
            repo.commit("docs: add symlink outside docs-ci inputs")
            with self.assertRaises(mgp.PreconditionError):
                mgp.snapshot_inputs(root, "docs-ci", "HEAD")

        # Symlink under website/ fails closed even when target is in website/.
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            repo, _, _ = _make_docs_repo(root)
            (root / "website" / "docs" / "alias.md").symlink_to("index.md")
            repo.git("add", "website/docs/alias.md")
            repo.commit("docs: add website symlink")
            with self.assertRaises(mgp.PreconditionError):
                mgp.snapshot_inputs(root, "docs-ci", "HEAD")

    def test_exact_match_and_unrelated_rust_advance_pass(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            repo, base_sha, pr_sha = _make_docs_repo(root)
            art_name, record = _build_docs_ci_artifact(root, 253, pr_sha, ref=pr_sha)

            # Exact match passes.
            client = FakeGitHubClient()
            client.register_pr(253, pr_sha, commit_shas=[pr_sha])
            client.register_runs(DOCS_CI_WF, pr_sha, [make_run(6001, pr_sha, DOCS_CI_WF)])
            client.register_artifact(6001, art_name, make_zip("precondition.json", record))
            passed, report = mgp.verify_merge_group(client, _req(root, base_sha, pr_sha))
            self.assertTrue(passed, report)
            self.assertIn("input_tree_hash=", report)

            # Unrelated Rust-only commit on main keeps docs-ci fingerprint identical and passes.
            repo.write("crates/demo/src/lib.rs", "pub fn v() -> u32 { 2 }\n")
            mg_head = repo.commit("feat: unrelated rust change (#253)")
            client.register_pr(253, pr_sha, commit_shas=[pr_sha, mg_head])
            passed_rust, report_rust = mgp.verify_merge_group(client, _req(root, base_sha, mg_head))
            self.assertTrue(passed_rust, report_rust)

    def test_any_docs_ci_input_mutation_fails_closed(self) -> None:
        cases = (
            ("docs_md", "docs/guide.md", "# Guide v3\n"),
            ("root_md", "README.md", "# fraktor-rs updated\n"),
            ("website", "website/zensical.toml", 'site_name = "fraktor2"\n'),
            ("semantic_verify", "tools/doc-semantic-verify/schema/doc_semantics.yaml", "id: changed\n"),
            ("hygiene_script", "scripts/check_public_hygiene.py", "# hygiene v2\n"),
            ("hygiene_baseline", "scripts/public-hygiene-baseline.json", '{"files": {"a": {}}}\n'),
            ("detect_script", "scripts/detect_docs_ci_changes.py", "# detect v2\n"),
            ("workflow", DOCS_CI_WF, "name: Docs CI v2\n"),
        )
        for label, rel_path, new_content in cases:
            with self.subTest(case=label), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                repo, base_sha, pr_sha = _make_docs_repo(root)
                art_name, record = _build_docs_ci_artifact(root, 253, pr_sha, ref=pr_sha)

                repo.write(rel_path, new_content)
                mg_head = repo.commit(f"mutate {label} (#253)")

                client = FakeGitHubClient()
                client.register_pr(253, pr_sha, commit_shas=[pr_sha, mg_head])
                client.register_runs(DOCS_CI_WF, pr_sha, [make_run(6010, pr_sha, DOCS_CI_WF)])
                client.register_artifact(6010, art_name, make_zip("precondition.json", record))

                passed, report = mgp.verify_merge_group(client, _req(root, base_sha, mg_head))
                self.assertFalse(passed, report)
                self.assertIn("input_tree_hash mismatch", report)
                self.assertIn(rel_path, report)
                self.assertIn(mgp.REMEDIATION_MESSAGE, report)

    def test_missing_run_failed_run_fork_and_tampered_artifact_fail_closed(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _, base_sha, pr_sha = _make_docs_repo(root)
            art_name, valid_rec = _build_docs_ci_artifact(root, 253, pr_sha)

            # Missing official run
            client_missing = FakeGitHubClient()
            client_missing.register_pr(253, pr_sha, commit_shas=[pr_sha])
            client_missing.register_runs(DOCS_CI_WF, pr_sha, [])
            passed, report = mgp.verify_merge_group(client_missing, _req(root, base_sha, pr_sha))
            self.assertFalse(passed)
            self.assertIn("no official successful pull_request run", report)

            # Failed official run
            client_failed = FakeGitHubClient()
            client_failed.register_pr(253, pr_sha, commit_shas=[pr_sha])
            client_failed.register_runs(DOCS_CI_WF, pr_sha, [make_run(6020, pr_sha, DOCS_CI_WF, conclusion="failure")])
            passed_fail, _ = mgp.verify_merge_group(client_failed, _req(root, base_sha, pr_sha))
            self.assertFalse(passed_fail)

            # Fork PR
            client_fork = FakeGitHubClient()
            client_fork.register_pr(253, pr_sha, head_repo=FORK_REPO, commit_shas=[pr_sha])
            passed_fork, report_fork = mgp.verify_merge_group(client_fork, _req(root, base_sha, pr_sha))
            self.assertFalse(passed_fork)
            self.assertIn("fork PR", report_fork)

            # Tampered artifact payloads
            for label, mutator in (
                ("verified_false", lambda r: {**r, "verified": False}),
                ("wrong_kind", lambda r: {**r, "workflow_kind": "main-pr-ci"}),
                ("wrong_sha", lambda r: {**r, "pr_head_sha": "0" * 40}),
                ("bad_hash", lambda r: {**r, "input_tree_hash": "not-hex"}),
            ):
                with self.subTest(case=label):
                    client = FakeGitHubClient()
                    client.register_pr(253, pr_sha, commit_shas=[pr_sha])
                    client.register_runs(DOCS_CI_WF, pr_sha, [make_run(6021, pr_sha, DOCS_CI_WF)])
                    client.register_artifact(6021, art_name, make_zip("precondition.json", mutator(valid_rec)))
                    passed_bad, _ = mgp.verify_merge_group(client, _req(root, base_sha, pr_sha))
                    self.assertFalse(passed_bad)

    def test_malformed_git_state_and_api_errors_fail_closed(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _, base_sha, pr_sha = _make_docs_repo(root)
            client = FakeGitHubClient()

            with self.assertRaises(mgp.PreconditionError):
                mgp.verify_merge_group(client, _req(root, "", pr_sha))
            with self.assertRaises(mgp.PreconditionError):
                mgp.verify_merge_group(client, _req(root, base_sha, base_sha))
            with self.assertRaises(mgp.PreconditionError):
                mgp.verify_merge_group(client, _req(root, "f" * 40, pr_sha))

            client.fail_path = "/pulls"
            with self.assertRaises(mgp.PreconditionError):
                mgp.verify_merge_group(client, _req(root, base_sha, pr_sha))

            old_token = os.environ.pop("GITHUB_TOKEN", None)
            try:
                rc = mgp.main(
                    [
                        "--root",
                        str(root),
                        "verify",
                        "--kind",
                        "docs-ci",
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


class DocsCiWorkflowPreconditionStructureTests(unittest.TestCase):
    def setUp(self) -> None:
        self.wf = yaml.safe_load((mgp.ROOT / DOCS_CI_WF).read_text(encoding="utf-8"))
        self.gate_script = self.wf["jobs"]["gate"]["steps"][0]["run"]

    def _run_gate(self, overrides: dict[str, str]) -> int:
        env = {
            **os.environ,
            "EVENT": "pull_request",
            "SAME_REPO": "true",
            "DETECT_RESULT": "success",
            "RUN_HYGIENE": "false",
            "HYGIENE_RESULT": "skipped",
            "RUN_WEBSITE": "false",
            "WEBSITE_RESULT": "skipped",
            "RUN_SEMANTIC_VERIFY": "false",
            "SEMANTIC_RESULT": "skipped",
            "RECORD_RESULT": "success",
            "PRECONDITION_RESULT": "skipped",
            **overrides,
        }
        return subprocess.run(
            ["bash", "-e", "-c", self.gate_script], check=False, env=env, capture_output=True
        ).returncode

    def test_merge_group_skips_docs_jobs_and_runs_only_precondition_and_gate(self) -> None:
        jobs = self.wf["jobs"]
        for job_name in ("detect-doc-changes", "docs-hygiene", "website-check", "doc-semantic-verify"):
            self.assertIn("github.event_name != 'merge_group'", str(jobs[job_name].get("if", "")), job_name)

        pre = jobs["merge-group-precondition"]
        self.assertEqual(pre["if"], "${{ github.event_name == 'merge_group' }}")
        self.assertEqual(pre["runs-on"], "ubuntu-latest")
        self.assertEqual(pre["permissions"], {"contents": "read", "actions": "read", "pull-requests": "read"})
        verify_steps = "\n".join(str(s.get("run", "")) for s in pre["steps"])
        self.assertIn("--kind docs-ci", verify_steps)
        self.assertIn("--workflow-file .github/workflows/docs-ci.yml", verify_steps)

        rec = jobs["record-precondition"]
        self.assertEqual(rec["runs-on"], "ubuntu-latest")
        self.assertIn("github.event_name == 'pull_request'", str(rec.get("if", "")))
        rec_steps = "\n".join(str(s.get("run", "")) for s in rec["steps"])
        self.assertIn("--kind docs-ci", rec_steps)

        gate = jobs["gate"]
        self.assertEqual(gate["name"], "Docs CI Gate")
        self.assertEqual(gate["runs-on"], "ubuntu-latest")
        self.assertEqual(gate["permissions"], {})
        self.assertEqual(gate["if"], "${{ always() && !cancelled() }}")
        self.assertIn("merge-group-precondition", gate["needs"])
        self.assertIn("record-precondition", gate["needs"])

    def test_gate_merge_group_is_strictly_fail_closed(self) -> None:
        self.assertEqual(
            self._run_gate(
                {
                    "EVENT": "merge_group",
                    "SAME_REPO": "false",
                    "DETECT_RESULT": "skipped",
                    "RECORD_RESULT": "skipped",
                    "PRECONDITION_RESULT": "success",
                }
            ),
            0,
        )
        for bad in ("failure", "cancelled", "skipped", ""):
            with self.subTest(precondition=bad):
                self.assertNotEqual(
                    self._run_gate(
                        {
                            "EVENT": "merge_group",
                            "SAME_REPO": "false",
                            "DETECT_RESULT": "skipped",
                            "RECORD_RESULT": "skipped",
                            "PRECONDITION_RESULT": bad,
                        }
                    ),
                    0,
                )

    def test_gate_pull_request_and_push_safety_net(self) -> None:
        # Same-repo PR passes only when record-precondition succeeds.
        self.assertEqual(self._run_gate({}), 0)
        self.assertNotEqual(self._run_gate({"RECORD_RESULT": "failure"}), 0)
        self.assertNotEqual(self._run_gate({"RECORD_RESULT": "skipped"}), 0)
        # Fork PR skips record-precondition and passes when docs checks pass.
        self.assertEqual(self._run_gate({"SAME_REPO": "false", "RECORD_RESULT": "skipped"}), 0)
        # Push to main runs full safety-net checks without precondition recording.
        self.assertEqual(
            self._run_gate(
                {
                    "EVENT": "push",
                    "SAME_REPO": "false",
                    "RUN_HYGIENE": "true",
                    "HYGIENE_RESULT": "success",
                    "RUN_WEBSITE": "true",
                    "WEBSITE_RESULT": "success",
                    "RUN_SEMANTIC_VERIFY": "true",
                    "SEMANTIC_RESULT": "success",
                    "RECORD_RESULT": "skipped",
                    "PRECONDITION_RESULT": "skipped",
                }
            ),
            0,
        )
        self.assertNotEqual(
            self._run_gate(
                {
                    "EVENT": "push",
                    "SAME_REPO": "false",
                    "RUN_WEBSITE": "true",
                    "WEBSITE_RESULT": "failure",
                    "RECORD_RESULT": "skipped",
                }
            ),
            0,
        )
        # Unexpected event fails closed.
        self.assertNotEqual(self._run_gate({"EVENT": "schedule"}), 0)


if __name__ == "__main__":
    unittest.main()
