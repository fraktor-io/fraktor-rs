#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Unit tests for scripts/detect_docs_ci_changes.py and .github/workflows/docs-ci.yml (#249)."""

from __future__ import annotations

import io
import json
import os
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent))

import detect_docs_ci_changes as mod
import gha_expr

WORKFLOWS = mod.ROOT / ".github" / "workflows"


def _create_targets(root: Path, *, website: bool = True, semantic_verify: bool = True) -> None:
    if website:
        target = root / mod.WEBSITE_ENTRYPOINT
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text("#!/usr/bin/env python3\n", encoding="utf-8")
    if semantic_verify:
        target = root / mod.SEMANTIC_VERIFY_ENTRYPOINT
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text("#!/usr/bin/env bash\n", encoding="utf-8")


def _run_git(repo: Path, *args: str) -> str:
    return subprocess.run(["git", "-C", str(repo), *args], check=True, capture_output=True, text=True).stdout.strip()


class DetectDocsCiChangesTests(unittest.TestCase):
    def test_rust_only_pr_and_merge_group_skip_all_jobs(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _create_targets(root)
            for event in ("pull_request", "merge_group"):
                result = mod.detect_docs_ci_changes(event, ["crates/actor/bundle/src/lib.rs"], repo_root=root)
                self.assertEqual(
                    result,
                    {
                        "run-website": False,
                        "run-semantic-verify": False,
                        "run_docs_hygiene": False,
                        "docs-changed": False,
                    },
                    event,
                )

    def test_website_non_docs_change_runs_website_and_hygiene(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _create_targets(root)
            result = mod.detect_docs_ci_changes("pull_request", ["website/zensical.toml"], repo_root=root)
            self.assertEqual(
                result,
                {"run-website": True, "run-semantic-verify": False, "run_docs_hygiene": True, "docs-changed": True},
            )

    def test_website_docs_change_runs_website_semantic_verify_and_hygiene(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _create_targets(root)
            result = mod.detect_docs_ci_changes("pull_request", ["website/docs/index.md"], repo_root=root)
            self.assertEqual(
                result,
                {"run-website": True, "run-semantic-verify": True, "run_docs_hygiene": True, "docs-changed": True},
            )

    def test_semantic_verify_change_runs_semantic_verify_and_hygiene(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _create_targets(root)
            result = mod.detect_docs_ci_changes(
                "merge_group", ["tools/doc-semantic-verify/claims.yaml"], repo_root=root
            )
            self.assertEqual(
                result,
                {"run-website": False, "run-semantic-verify": True, "run_docs_hygiene": True, "docs-changed": True},
            )

    def test_github_non_executable_docs_and_metadata_run_docs_hygiene(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _create_targets(root)
            for path in (
                ".github/CODEOWNERS",
                ".github/ISSUE_TEMPLATE/config.yml",
                ".github/ISSUE_TEMPLATE/bug_report.md",
                ".github/workflows/README.md",
            ):
                with self.subTest(path=path):
                    result = mod.detect_docs_ci_changes("pull_request", [path], repo_root=root)
                    self.assertEqual(
                        result,
                        {
                            "run-website": False,
                            "run-semantic-verify": False,
                            "run_docs_hygiene": True,
                            "docs-changed": True,
                        },
                    )

    def test_only_the_exact_ledger_file_runs_docs_hygiene(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _create_targets(root)
            for event in ("pull_request", "merge_group"):
                for path, hygiene in (
                    ("ledger/nodes.yaml", True),
                    ("ledger/other.yaml", False),
                    ("ledger/tools/pekko_baseline.py", False),
                ):
                    with self.subTest(event=event, path=path):
                        self.assertEqual(
                            mod.detect_docs_ci_changes(event, [path], repo_root=root),
                            {
                                "run-website": False,
                                "run-semantic-verify": False,
                                "run_docs_hygiene": hygiene,
                                "docs-changed": hygiene,
                            },
                        )

    def test_png_change_runs_docs_hygiene_and_other_images_do_not(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _create_targets(root)
            for path, hygiene in (
                ("docs/assets/logo.png", True),
                ("benchmarks/chart.png", True),
                ("benchmarks/chart.PNG", False),
                ("benchmarks/chart.jpg", False),
            ):
                with self.subTest(path=path):
                    result = mod.detect_docs_ci_changes("pull_request", [path], repo_root=root)
                    self.assertEqual(
                        result,
                        {
                            "run-website": False,
                            "run-semantic-verify": False,
                            "run_docs_hygiene": hygiene,
                            "docs-changed": hygiene,
                        },
                    )

    def test_meta_paths_run_all_jobs_when_targets_exist(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _create_targets(root)
            for path in (".github/workflows/docs-ci.yml", "scripts/detect_docs_ci_changes.py"):
                result = mod.detect_docs_ci_changes("pull_request", [path], repo_root=root)
                self.assertEqual(
                    result,
                    {"run-website": True, "run-semantic-verify": True, "run_docs_hygiene": True, "docs-changed": True},
                    path,
                )

    def test_missing_target_entrypoints_still_run_docs_hygiene_for_docs_changes(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for event in ("pull_request", "merge_group", "push", "workflow_dispatch"):
                result = mod.detect_docs_ci_changes(
                    event, ["website/docs/index.md", "tools/doc-semantic-verify/claims.yaml"], repo_root=root
                )
                self.assertEqual(
                    result,
                    {
                        "run-website": False,
                        "run-semantic-verify": False,
                        "run_docs_hygiene": True,
                        "docs-changed": True,
                    },
                    event,
                )

    def test_docs_hygiene_on_push_for_readme_docs_rust_and_missing_sha(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            # Without website/semantic entrypoints, README.md and docs/foo.md pushes still run docs-hygiene.
            for path in ("README.md", "docs/foo.md"):
                self.assertEqual(
                    mod.detect_docs_ci_changes("push", [path], repo_root=root),
                    {
                        "run-website": False,
                        "run-semantic-verify": False,
                        "run_docs_hygiene": True,
                        "docs-changed": True,
                    },
                    path,
                )
            # Pure Rust push skips docs-hygiene.
            self.assertEqual(
                mod.detect_docs_ci_changes("push", ["crates/actor/bundle/src/lib.rs"], repo_root=root),
                {"run-website": False, "run-semantic-verify": False, "run_docs_hygiene": False, "docs-changed": False},
            )
            # Missing SHA / diff failure fails closed to run_docs_hygiene=True.
            self.assertEqual(
                mod.detect_docs_ci_changes("push", None, repo_root=root),
                {"run-website": False, "run-semantic-verify": False, "run_docs_hygiene": True, "docs-changed": True},
            )

    def test_push_and_workflow_dispatch_run_all_present_targets(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _create_targets(root)
            self.assertEqual(
                mod.detect_docs_ci_changes("push", ["crates/actor/bundle/src/lib.rs"], repo_root=root),
                {"run-website": True, "run-semantic-verify": True, "run_docs_hygiene": False, "docs-changed": True},
            )
            self.assertEqual(
                mod.detect_docs_ci_changes("workflow_dispatch", ["crates/actor/bundle/src/lib.rs"], repo_root=root),
                {"run-website": True, "run-semantic-verify": True, "run_docs_hygiene": True, "docs-changed": True},
            )

    def test_diff_error_or_invalid_path_fails_closed_when_targets_exist(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _create_targets(root)
            expected = {
                "run-website": True,
                "run-semantic-verify": True,
                "run_docs_hygiene": True,
                "docs-changed": True,
            }
            for event in ("pull_request", "merge_group", "push", "unknown_event"):
                self.assertEqual(mod.detect_docs_ci_changes(event, None, repo_root=root), expected, event)
            for bad_path in ("../escape.md", "/abs/path.md", ""):
                self.assertEqual(
                    mod.detect_docs_ci_changes("pull_request", [bad_path], repo_root=root), expected, bad_path
                )

    def test_cli_writes_github_output_and_handles_git_diff_and_errors(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp)
            _run_git(repo, "init", "-q", "-b", "main")
            _run_git(repo, "config", "user.email", "test@example.com")
            _run_git(repo, "config", "user.name", "Test User")
            _create_targets(repo)
            _run_git(repo, "add", ".")
            _run_git(repo, "commit", "-q", "-m", "init")
            base_sha = _run_git(repo, "rev-parse", "HEAD")

            (repo / "website" / "zensical.toml").write_text("title = 'fraktor'\n", encoding="utf-8")
            _run_git(repo, "add", "website/zensical.toml")
            _run_git(repo, "commit", "-q", "-m", "update website config")
            head_sha = _run_git(repo, "rev-parse", "HEAD")

            out_file = repo / "github_output.txt"
            buf = io.StringIO()
            with redirect_stdout(buf):
                rc = mod.main(
                    [
                        "--event",
                        "pull_request",
                        "--base",
                        base_sha,
                        "--head",
                        head_sha,
                        "--repo-root",
                        str(repo),
                        "--github-output",
                        str(out_file),
                    ]
                )
            self.assertEqual(rc, 0)
            self.assertEqual(
                json.loads(buf.getvalue()),
                {"run-website": True, "run-semantic-verify": False, "run_docs_hygiene": True, "docs-changed": True},
            )
            self.assertEqual(
                out_file.read_text(encoding="utf-8").splitlines(),
                ["run-website=true", "run-semantic-verify=false", "run_docs_hygiene=true", "docs-changed=true"],
            )

            # Missing base fails closed when targets exist.
            buf = io.StringIO()
            with redirect_stdout(buf):
                rc = mod.main(
                    ["--event", "merge_group", "--base", mod.ZERO_SHA, "--head", head_sha, "--repo-root", str(repo)]
                )
            self.assertEqual(rc, 0)
            self.assertEqual(
                json.loads(buf.getvalue()),
                {"run-website": True, "run-semantic-verify": True, "run_docs_hygiene": True, "docs-changed": True},
            )


class DocsCiWorkflowTests(unittest.TestCase):
    def setUp(self) -> None:
        self.workflow = yaml.safe_load((WORKFLOWS / "docs-ci.yml").read_text(encoding="utf-8"))
        self.on = self.workflow[True]
        self.jobs = self.workflow["jobs"]

    def test_triggers_permissions_and_runners(self) -> None:
        self.assertEqual(self.workflow["permissions"], {"contents": "read"})
        self.assertIn("pull_request", self.on)
        self.assertIn("merge_group", self.on)
        self.assertIn("push", self.on)
        self.assertIn("workflow_dispatch", self.on)
        self.assertNotIn("pull_request_target", self.on)
        for trigger in ("pull_request", "push"):
            self.assertNotIn("paths", self.on[trigger] or {}, trigger)
        self.assertNotIn("edited", (self.on["pull_request"] or {}).get("types", []))

        for name, job in self.jobs.items():
            if name in ("detect-doc-changes", "docs-hygiene", "gate"):
                # Only a merge group leaves GitHub's runners (#3094).
                condition, pool, hosted = job["runs-on"].split("\n")
                self.assertEqual(condition, "${{ github.event_name == 'merge_group'", name)
                self.assertIn('"fraktor-light"', pool, name)
                self.assertEqual(hosted.strip(), "|| 'ubuntu-latest' }}", name)
            else:
                self.assertEqual(job["runs-on"], "ubuntu-latest", name)
            self.assertIsInstance(job.get("timeout-minutes"), int, name)
            self.assertGreater(job["timeout-minutes"], 0, name)
            for step in job.get("steps", []):
                if str(step.get("uses", "")).startswith("actions/checkout@"):
                    self.assertIs(step.get("with", {}).get("persist-credentials"), False, name)

        build_step = next(
            step for step in self.jobs["website-check"]["steps"] if step.get("name") == "Build and verify website"
        )
        self.assertIn("python3 website/scripts/build_site.py --out website/.build/site", build_step["run"])
        self.assertIn("python3 website/scripts/verify_site.py website/.build/site", build_step["run"])

    def test_concurrency_groups_for_all_events(self) -> None:
        group = self.workflow["concurrency"]["group"]
        pr_ctx = {
            "github": {
                "event_name": "pull_request",
                "run_attempt": "1",
                "run_id": "10",
                "event": {"pull_request": {"number": 42}},
            }
        }
        mg_ctx = {
            "github": {
                "event_name": "merge_group",
                "run_attempt": "1",
                "run_id": "11",
                "event": {"merge_group": {"head_sha": "abc"}},
            }
        }
        push_ctx = {
            "github": {
                "event_name": "push",
                "ref": "refs/heads/main",
                "run_attempt": "1",
                "run_id": "12",
                "sha": "f" * 40,
                "event": {},
            }
        }
        self.assertEqual(gha_expr.evaluate(group, pr_ctx), "docs-ci-pr-42")
        self.assertEqual(gha_expr.evaluate(group, mg_ctx), "docs-ci-merge-group-abc")
        self.assertEqual(gha_expr.evaluate(group, push_ctx), "docs-ci-push-main-" + "f" * 40)

    def test_docs_ci_gate_accepts_expected_states_and_rejects_failures(self) -> None:
        gate = self.jobs["gate"]
        self.assertEqual(gate["name"], "Docs CI Gate")
        self.assertEqual(gate["needs"], ["detect-doc-changes", "docs-hygiene", "website-check", "doc-semantic-verify"])
        script = gate["steps"][0]["run"]

        def run_gate(**env_overrides: str) -> int:
            env = {
                **os.environ,
                "EVENT": "pull_request",
                "DETECT_RESULT": "success",
                "RUN_HYGIENE": "false",
                "HYGIENE_RESULT": "skipped",
                "RUN_WEBSITE": "false",
                "WEBSITE_RESULT": "skipped",
                "RUN_SEMANTIC_VERIFY": "false",
                "SEMANTIC_RESULT": "skipped",
                **env_overrides,
            }
            return subprocess.run(["bash", "-e", "-c", script], check=False, env=env, capture_output=True).returncode

        # Rust-only PR: all downstream jobs skipped.
        self.assertEqual(run_gate(), 0)
        # Docs hygiene only (e.g., README.md / docs/foo.md when website/semantic targets are absent).
        self.assertEqual(run_gate(RUN_HYGIENE="true", HYGIENE_RESULT="success"), 0)
        # Website only.
        self.assertEqual(run_gate(RUN_WEBSITE="true", WEBSITE_RESULT="success"), 0)
        # Semantic verify only.
        self.assertEqual(run_gate(RUN_SEMANTIC_VERIFY="true", SEMANTIC_RESULT="success"), 0)
        # All ran and succeeded.
        self.assertEqual(
            run_gate(
                RUN_HYGIENE="true",
                HYGIENE_RESULT="success",
                RUN_WEBSITE="true",
                WEBSITE_RESULT="success",
                RUN_SEMANTIC_VERIFY="true",
                SEMANTIC_RESULT="success",
            ),
            0,
        )
        # Negative controls: detect failed, required job skipped/failed, or missing output.
        self.assertEqual(run_gate(DETECT_RESULT="failure"), 1)
        self.assertEqual(run_gate(RUN_HYGIENE="true", HYGIENE_RESULT="skipped"), 1)
        self.assertEqual(run_gate(RUN_HYGIENE="true", HYGIENE_RESULT="failure"), 1)
        self.assertEqual(run_gate(RUN_HYGIENE=""), 1)
        self.assertEqual(run_gate(RUN_WEBSITE="true", WEBSITE_RESULT="skipped"), 1)
        self.assertEqual(run_gate(RUN_WEBSITE="true", WEBSITE_RESULT="failure"), 1)
        self.assertEqual(run_gate(RUN_SEMANTIC_VERIFY="true", SEMANTIC_RESULT="skipped"), 1)
        self.assertEqual(run_gate(RUN_SEMANTIC_VERIFY="true", SEMANTIC_RESULT="failure"), 1)
        self.assertEqual(run_gate(RUN_WEBSITE=""), 1)
        self.assertEqual(run_gate(RUN_SEMANTIC_VERIFY=""), 1)


if __name__ == "__main__":
    unittest.main()
