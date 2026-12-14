#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Fail-First unit tests for scripts/check_merge_group_precondition.py (#2718).

Covers the 5 required verification scenarios plus Lean dynamic target parsing,
corrupt artifact handling, and fail-closed API error paths:
  (1) Exact input_tree_hash match + official pull_request success run -> PASS (exit 0)
  (2) 1-byte modification, addition, or deletion in input set -> FAIL (exit 1)
  (3) No success run / failure / cancelled / wrong workflow / fork PR -> FAIL (exit 1)
  (4) Forged precondition JSON committed inside the PR repository -> ignored -> FAIL (exit 1)
  (5) Multi-PR batch: unrelated file addition -> PASS; conflicting input-set changes -> FAIL (exit 1)
"""

from __future__ import annotations

import io
import json
import os
import subprocess
import sys
import tempfile
import unittest
import urllib.parse
import urllib.request
import zipfile
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))
import check_merge_group_precondition as mgp  # noqa: E402

REPO = "fraktor-io/fraktor-rs"
FORK_REPO = "external-fork/fraktor-rs"


def make_zip(filename: str, payload: dict[str, Any] | str) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        data = payload if isinstance(payload, str) else json.dumps(payload)
        zf.writestr(filename, data)
    return buf.getvalue()


class FakeGitHubClient:
    """In-memory GitHub REST API stub for deterministic merge_group precondition tests."""

    def __init__(self) -> None:
        self.json_routes: dict[str, Any] = {}
        self.downloads: dict[str, bytes] = {}
        self.fail_path: str | None = None
        self.not_found_paths: set[str] = set()

    def get_json(self, path_or_url: str) -> Any:
        if self.fail_path and self.fail_path in path_or_url:
            raise mgp.PreconditionError(f"simulated API failure for {path_or_url}")
        if path_or_url in self.not_found_paths:
            raise mgp.GitHubNotFoundError(f"simulated 404 for {path_or_url}")
        if path_or_url in self.json_routes:
            return self.json_routes[path_or_url]
        # Default empty list for commits/<sha>/pulls when not explicitly populated.
        if "/commits/" in path_or_url and path_or_url.endswith("/pulls"):
            return []
        raise mgp.PreconditionError(f"unexpected API request: {path_or_url}")

    def download_bytes(self, url: str) -> bytes:
        if url not in self.downloads:
            raise mgp.PreconditionError(f"unexpected artifact download: {url}")
        return self.downloads[url]

    def register_pr(
        self, pr_number: int, head_sha: str, *, head_repo: str = REPO, commit_shas: list[str] | None = None
    ) -> None:
        pr_obj = {
            "number": pr_number,
            "head": {"sha": head_sha, "repo": {"full_name": head_repo} if head_repo else None},
        }
        self.json_routes[f"/repos/{REPO}/pulls/{pr_number}"] = pr_obj
        for sha in commit_shas or []:
            self.json_routes[f"/repos/{REPO}/commits/{sha}/pulls"] = [pr_obj]

    def register_runs(self, workflow_file: str, head_sha: str, runs: list[dict[str, Any]]) -> None:
        wf_name = Path(workflow_file).name
        route = (
            f"/repos/{REPO}/actions/workflows/{wf_name}/runs"
            f"?event=pull_request&head_sha={head_sha}&per_page=30"
        )
        self.json_routes[route] = {"workflow_runs": runs}

    def register_artifact(self, run_id: int, name: str, zip_bytes: bytes, *, expired: bool = False) -> None:
        url = f"https://api.github.com/repos/{REPO}/actions/artifacts/{run_id}/zip"
        self.json_routes[f"/repos/{REPO}/actions/runs/{run_id}/artifacts?per_page=100"] = {
            "artifacts": [{"id": run_id, "name": name, "expired": expired, "archive_download_url": url}]
        }
        self.downloads[url] = zip_bytes


def make_run(
    run_id: int,
    head_sha: str,
    workflow_file: str,
    *,
    event: str = "pull_request",
    status: str = "completed",
    conclusion: str | None = "success",
    repo: str = REPO,
    head_repo: str = REPO,
) -> dict[str, Any]:
    return {
        "id": run_id,
        "event": event,
        "status": status,
        "conclusion": conclusion,
        "path": workflow_file,
        "head_sha": head_sha,
        "repository": {"full_name": repo},
        "head_repository": {"full_name": head_repo},
    }


class TempGitRepo:
    """Helper to build minimal realistic git repositories for Quint and Lean tests."""

    def __init__(self, path: Path) -> None:
        self.root = path
        self.git("init", "-q", "-b", "main")
        self.write_base_files()
        self.base_sha = self.commit("initial base")

    def git(self, *args: str) -> str:
        proc = subprocess.run(
            ["git", "-C", str(self.root), "-c", "user.name=test", "-c", "user.email=test@example.com", *args],
            check=True,
            capture_output=True,
            text=True,
        )
        return proc.stdout.strip()

    def write(self, rel: str, content: str) -> None:
        full = self.root / rel
        full.parent.mkdir(parents=True, exist_ok=True)
        full.write_text(content, encoding="utf-8")

    def delete(self, rel: str) -> None:
        (self.root / rel).unlink()

    def commit(self, message: str) -> str:
        self.git("add", "-A")
        self.git("commit", "-q", "-m", message)
        return self.git("rev-parse", "HEAD")

    def write_base_files(self) -> None:
        self.write("README.md", "# test repo\n")
        self.write("Cargo.toml", '[workspace]\nmembers = ["crates/demo-domain"]\n')
        self.write("Cargo.lock", "# lock\n")
        self.write("rust-toolchain.toml", '[toolchain]\nchannel = "1.85.0"\n')
        self.write("crates/demo/specs/alpha.qnt", "module alpha { var x: int }\n")
        self.write("quint-verify.json", '{"specs": []}\n')
        self.write("quint-verify/alpha.json", '{"spec": "alpha"}\n')
        self.write("scripts/quint_changes.py", "# quint changes\n")
        self.write("scripts/mbt_registry.py", "# mbt registry\n")
        self.write("scripts/lean_verify_ci.py", "# lean ci\n")
        self.write("scripts/check_merge_group_precondition.py", "# precondition\n")
        self.write(".github/workflows/quint-verify.yml", "name: Quint Verify\n")
        self.write(".github/workflows/lean-verify.yml", "name: Lean Verify\n")
        self.write("crates/demo-domain/src/lib.rs", "pub fn val() -> u32 { 1 }\n")
        self.write("tools/lean/lakefile.lean", "-- lakefile\n")
        self.write("tools/lean/Demo.lean", "import Demo.Proof\n")
        self.write(
            "tools/lean/targets/Demo.json",
            json.dumps(
                {
                    "rust_paths": ["crates/demo-domain/src/lib.rs"],
                    "lean_paths": ["tools/lean/Demo.lean"],
                    "extract": {"crate_dir": "crates/demo-domain"},
                }
            )
            + "\n",
        )


class MergeGroupPreconditionTests(unittest.TestCase):
    """Verify all 5 required Fail-First scenarios and fail-closed edge cases."""

    def _verify(
        self, repo: TempGitRepo, client: FakeGitHubClient, kind: str, head_ref: str, base_sha: str, head_sha: str
    ) -> tuple[bool, str]:
        req = mgp.VerifyRequest(
            root=repo.root,
            kind=kind,
            repo=REPO,
            workflow_file=mgp.WORKFLOW_FILES[kind],
            merge_group_head_ref=head_ref,
            merge_group_base_sha=base_sha,
            merge_group_head_sha=head_sha,
        )
        return mgp.verify_merge_group(client, req)

    # (1) Exact input_tree_hash match + official pull_request success run -> PASS
    def test_scenario1_exact_match_passes_for_quint_and_lean(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = TempGitRepo(Path(tmp))
            repo.git("checkout", "-q", "-b", "pr-101")
            repo.write("crates/demo/specs/alpha.qnt", "module alpha { var x: int; var y: int }\n")
            repo.write("crates/demo-domain/src/lib.rs", "pub fn val() -> u32 { 2 }\n")
            pr_head = repo.commit("update quint and lean inputs")

            for kind in ("quint", "lean"):
                with self.subTest(kind=kind):
                    snap = mgp.snapshot_inputs(repo.root, kind, "HEAD")
                    record = mgp.build_record(snap, REPO, 101, pr_head)
                    client = FakeGitHubClient()
                    client.register_pr(101, pr_head, commit_shas=[pr_head])
                    wf = mgp.WORKFLOW_FILES[kind]
                    client.register_runs(wf, pr_head, [make_run(5001, pr_head, wf)])
                    client.register_artifact(
                        5001, mgp.artifact_name(kind, 101, pr_head), make_zip("precondition.json", record)
                    )
                    passed, report = self._verify(
                        repo,
                        client,
                        kind,
                        f"refs/heads/gh-readonly-queue/main/pr-101-{pr_head}",
                        repo.base_sha,
                        pr_head,
                    )
                    self.assertTrue(passed, report)
                    self.assertIn("PASSED", report)
                    self.assertIn(snap.input_tree_hash, report)

    # (2) 1-byte modification, addition, or deletion -> FAIL
    def test_scenario2_one_byte_change_addition_and_deletion_fail(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = TempGitRepo(Path(tmp))
            repo.git("checkout", "-q", "-b", "pr-202")
            repo.write("crates/demo/specs/alpha.qnt", "module alpha { var x: int; var base_pr: int }\n")
            pr_head = repo.commit("pr base")
            pr_quint_snap = mgp.snapshot_inputs(repo.root, "quint", "HEAD")
            pr_lean_snap = mgp.snapshot_inputs(repo.root, "lean", "HEAD")

            mutations = [
                (
                    "quint",
                    "one-byte-modify",
                    lambda: repo.write("crates/demo/specs/alpha.qnt", "module alpha { var z: int }\n"),
                ),
                ("quint", "add-qnt", lambda: repo.write("crates/demo/specs/beta.qnt", "module beta {}\n")),
                ("quint", "delete-qnt", lambda: repo.delete("crates/demo/specs/alpha.qnt")),
                (
                    "lean",
                    "one-byte-modify-rust",
                    lambda: repo.write("crates/demo-domain/src/lib.rs", "pub fn val() -> u32 { 9 }\n"),
                ),
                (
                    "lean",
                    "add-crate-file",
                    lambda: repo.write("crates/demo-domain/src/extra.rs", "pub fn extra() {}\n"),
                ),
                ("lean", "delete-lean-file", lambda: repo.delete("tools/lean/Demo.lean")),
            ]
            for kind, label, mutate in mutations:
                with self.subTest(kind=kind, mutation=label):
                    repo.git("checkout", "-q", "-B", f"mg-{label}", pr_head)
                    mutate()
                    mg_head = repo.commit(f"mutate {label}")
                    pr_snap = pr_quint_snap if kind == "quint" else pr_lean_snap
                    record = mgp.build_record(pr_snap, REPO, 202, pr_head)
                    client = FakeGitHubClient()
                    client.register_pr(202, pr_head, commit_shas=[pr_head])
                    wf = mgp.WORKFLOW_FILES[kind]
                    client.register_runs(wf, pr_head, [make_run(6001, pr_head, wf)])
                    client.register_artifact(
                        6001, mgp.artifact_name(kind, 202, pr_head), make_zip("precondition.json", record)
                    )
                    passed, report = self._verify(
                        repo,
                        client,
                        kind,
                        f"refs/heads/gh-readonly-queue/main/pr-202-{mg_head}",
                        repo.base_sha,
                        mg_head,
                    )
                    self.assertFalse(passed, report)
                    self.assertIn("input_tree_hash mismatch", report)
                    self.assertIn(mgp.REMEDIATION_MESSAGE, report)

    # (3) No success run / failure / cancelled / wrong workflow / fork PR -> FAIL
    def test_scenario3_unqualified_runs_and_fork_pr_fail_closed(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = TempGitRepo(Path(tmp))
            repo.git("checkout", "-q", "-b", "pr-303")
            repo.write("crates/demo/specs/alpha.qnt", "module alpha { var a: int }\n")
            pr_head = repo.commit("pr 303")
            snap = mgp.snapshot_inputs(repo.root, "quint", "HEAD")
            record = mgp.build_record(snap, REPO, 303, pr_head)
            wf = mgp.WORKFLOW_FILES["quint"]

            cases = [
                ("no-runs", REPO, []),
                ("failure-run", REPO, [make_run(7001, pr_head, wf, conclusion="failure")]),
                ("cancelled-run", REPO, [make_run(7002, pr_head, wf, conclusion="cancelled")]),
                ("wrong-workflow-path", REPO, [make_run(7003, pr_head, ".github/workflows/other.yml")]),
                ("wrong-event-workflow-dispatch", REPO, [make_run(7004, pr_head, wf, event="workflow_dispatch")]),
                ("fork-pr-head-repo", FORK_REPO, [make_run(7005, pr_head, wf, head_repo=FORK_REPO)]),
                ("fork-run-head-repo", REPO, [make_run(7006, pr_head, wf, head_repo=FORK_REPO)]),
            ]
            for label, pr_head_repo, runs in cases:
                with self.subTest(case=label):
                    client = FakeGitHubClient()
                    client.register_pr(303, pr_head, head_repo=pr_head_repo, commit_shas=[pr_head])
                    client.register_runs(wf, pr_head, runs)
                    for run in runs:
                        client.register_artifact(
                            run["id"], mgp.artifact_name("quint", 303, pr_head), make_zip("precondition.json", record)
                        )
                    passed, report = self._verify(
                        repo,
                        client,
                        "quint",
                        f"refs/heads/gh-readonly-queue/main/pr-303-{pr_head}",
                        repo.base_sha,
                        pr_head,
                    )
                    self.assertFalse(passed, f"{label}: unexpectedly passed: {report}")
                    self.assertIn(mgp.REMEDIATION_MESSAGE, report)

    # (4) Forged JSON inside the PR repository is completely ignored -> FAIL
    def test_scenario4_forged_json_in_repo_is_ignored_and_fails(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = TempGitRepo(Path(tmp))
            repo.git("checkout", "-q", "-b", "pr-404")
            repo.write("crates/demo/specs/alpha.qnt", "module alpha { var forged: int }\n")
            pre_snap = mgp.snapshot_inputs(repo.root, "quint", "HEAD")
            forged = mgp.build_record(pre_snap, REPO, 404, "f" * 40)
            # Attacker places forged JSON files in working tree and commits them.
            repo.write("precondition.json", json.dumps(forged) + "\n")
            repo.write(".github/precondition.json", json.dumps(forged) + "\n")
            repo.write(f"{mgp.artifact_name('quint', 404, 'f' * 40)}.json", json.dumps(forged) + "\n")
            pr_head = repo.commit("add forged precondition json")

            client = FakeGitHubClient()
            client.register_pr(404, pr_head, commit_shas=[pr_head])
            client.register_runs(mgp.WORKFLOW_FILES["quint"], pr_head, [])
            passed, report = self._verify(
                repo, client, "quint", f"refs/heads/gh-readonly-queue/main/pr-404-{pr_head}", repo.base_sha, pr_head
            )
            self.assertFalse(passed, report)
            self.assertIn("no official successful pull_request run", report)

    # (5) Multi-PR batch: unrelated file addition -> PASS; conflicting input changes -> FAIL
    def test_scenario5_multi_pr_batch_unrelated_passes_and_conflict_fails(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = TempGitRepo(Path(tmp))
            # PR A modifies alpha.qnt
            repo.git("checkout", "-q", "-b", "pr-501", "main")
            repo.write("crates/demo/specs/alpha.qnt", "module alpha { var pr_a: int }\n")
            pr_a_head = repo.commit("PR A modifies alpha.qnt (#501)")
            pr_a_snap = mgp.snapshot_inputs(repo.root, "quint", "HEAD")

            # PR B only adds an unrelated README/doc file
            repo.git("checkout", "-q", "-b", "pr-502", "main")
            repo.write("docs/notes.md", "unrelated doc\n")
            pr_b_head = repo.commit("PR B adds unrelated doc (#502)")

            # Merge group batches PR A + PR B
            repo.git("checkout", "-q", "-b", "mg-batch-pass", "main")
            repo.git("merge", "-q", "--no-ff", "-m", "Merge pull request #501 from pr-501", "pr-501")
            mg_pass_head = repo.git("merge", "-q", "--no-ff", "-m", "Merge pull request #502 from pr-502", "pr-502")
            mg_pass_head = repo.git("rev-parse", "HEAD")

            wf = mgp.WORKFLOW_FILES["quint"]
            client = FakeGitHubClient()
            client.register_pr(501, pr_a_head, commit_shas=[pr_a_head])
            client.register_pr(502, pr_b_head, commit_shas=[pr_b_head])
            client.register_runs(wf, pr_a_head, [make_run(8001, pr_a_head, wf)])
            client.register_artifact(
                8001,
                mgp.artifact_name("quint", 501, pr_a_head),
                make_zip("precondition.json", mgp.build_record(pr_a_snap, REPO, 501, pr_a_head)),
            )
            client.register_runs(wf, pr_b_head, [])

            passed, report = self._verify(
                repo,
                client,
                "quint",
                f"refs/heads/gh-readonly-queue/main/pr-502-{mg_pass_head}",
                repo.base_sha,
                mg_pass_head,
            )
            self.assertTrue(passed, report)
            self.assertIn("PR #501", report)

            # Now PR C also modifies a Quint file (beta.qnt) -> batch PR A + PR C must FAIL!
            repo.git("checkout", "-q", "-b", "pr-503", "main")
            repo.write("crates/demo/specs/beta.qnt", "module beta { var pr_c: int }\n")
            pr_c_head = repo.commit("PR C adds beta.qnt (#503)")
            pr_c_snap = mgp.snapshot_inputs(repo.root, "quint", "HEAD")

            repo.git("checkout", "-q", "-b", "mg-batch-conflict", "main")
            repo.git("merge", "-q", "--no-ff", "-m", "Merge pull request #501 from pr-501", "pr-501")
            repo.git("merge", "-q", "--no-ff", "-m", "Merge pull request #503 from pr-503", "pr-503")
            mg_conflict_head = repo.git("rev-parse", "HEAD")

            conflict_client = FakeGitHubClient()
            conflict_client.register_pr(501, pr_a_head, commit_shas=[pr_a_head])
            conflict_client.register_pr(503, pr_c_head, commit_shas=[pr_c_head])
            conflict_client.register_runs(wf, pr_a_head, [make_run(8011, pr_a_head, wf)])
            conflict_client.register_artifact(
                8011,
                mgp.artifact_name("quint", 501, pr_a_head),
                make_zip("precondition.json", mgp.build_record(pr_a_snap, REPO, 501, pr_a_head)),
            )
            conflict_client.register_runs(wf, pr_c_head, [make_run(8012, pr_c_head, wf)])
            conflict_client.register_artifact(
                8012,
                mgp.artifact_name("quint", 503, pr_c_head),
                make_zip("precondition.json", mgp.build_record(pr_c_snap, REPO, 503, pr_c_head)),
            )

            passed_conflict, conflict_report = self._verify(
                repo,
                conflict_client,
                "quint",
                f"refs/heads/gh-readonly-queue/main/pr-503-{mg_conflict_head}",
                repo.base_sha,
                mg_conflict_head,
            )
            self.assertFalse(passed_conflict, conflict_report)
            self.assertIn("input_tree_hash mismatch", conflict_report)
            self.assertIn("alpha.qnt", conflict_report)

    def test_lean_malformed_target_json_fails_closed(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = TempGitRepo(Path(tmp))
            repo.write("tools/lean/targets/Broken.json", "{not valid json")
            repo.commit("broken lean target")
            with self.assertRaises(mgp.PreconditionError):
                mgp.snapshot_inputs(repo.root, "lean", "HEAD")

        with tempfile.TemporaryDirectory() as tmp:
            repo = TempGitRepo(Path(tmp))
            repo.write("tools/lean/targets/Unknown.json", json.dumps({"unexpected_key": 123}))
            repo.commit("unknown key lean target")
            with self.assertRaises(mgp.PreconditionError):
                mgp.snapshot_inputs(repo.root, "lean", "HEAD")

    def test_corrupt_artifact_and_api_error_fail_closed(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = TempGitRepo(Path(tmp))
            pr_head = repo.base_sha
            wf = mgp.WORKFLOW_FILES["quint"]

            # Corrupt zip
            client = FakeGitHubClient()
            client.register_pr(601, pr_head, commit_shas=[pr_head])
            client.register_runs(wf, pr_head, [make_run(9001, pr_head, wf)])
            client.register_artifact(9001, mgp.artifact_name("quint", 601, pr_head), b"not-a-zip")
            passed, report = self._verify(repo, client, "quint", f"pr-601-{pr_head}", "", pr_head)
            self.assertFalse(passed, report)
            self.assertIn("corrupt artifact zip", report)

            # API error raises PreconditionError (CLI exits 1)
            api_client = FakeGitHubClient()
            api_client.fail_path = "/pulls/"
            with self.assertRaises(mgp.PreconditionError):
                self._verify(repo, api_client, "quint", f"pr-601-{pr_head}", "", pr_head)

    def test_cli_record_and_missing_token_exit_codes(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = TempGitRepo(Path(tmp))
            out_json = Path(tmp) / "out" / "precondition.json"
            rc = mgp.main(
                [
                    "--root",
                    str(repo.root),
                    "record",
                    "--kind",
                    "quint",
                    "--repo",
                    REPO,
                    "--pr-number",
                    "777",
                    "--pr-head-sha",
                    repo.base_sha,
                    "--output",
                    str(out_json),
                ]
            )
            self.assertEqual(rc, 0)
            data = json.loads(out_json.read_text(encoding="utf-8"))
            self.assertEqual(data["schema_version"], 1)
            self.assertEqual(data["workflow_kind"], "quint")
            self.assertEqual(data["pr_number"], 777)
            self.assertTrue(data["verified"])

            # Verify without GITHUB_TOKEN fails closed with exit 1
            env_without_token = {k: v for k, v in os.environ.items() if k != "GITHUB_TOKEN"}
            proc = subprocess.run(
                [
                    sys.executable,
                    str(Path(__file__).resolve().parent / "check_merge_group_precondition.py"),
                    "--root",
                    str(repo.root),
                    "verify",
                    "--kind",
                    "quint",
                    "--repo",
                    REPO,
                    "--merge-group-head-ref",
                    f"refs/heads/gh-readonly-queue/main/pr-777-{repo.base_sha}",
                ],
                env=env_without_token,
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(proc.returncode, 1)
            self.assertIn("GITHUB_TOKEN is empty", proc.stderr)

    def test_cross_host_redirect_strips_authorization_header(self) -> None:
        handler = mgp._StripAuthOnCrossHostRedirect()
        req = urllib.request.Request(
            "https://api.github.com/repos/a/b/actions/artifacts/1/zip", headers={"Authorization": "Bearer secret"}
        )
        redirected = handler.redirect_request(
            req, None, 302, "Found", {}, "https://pipelines.actions.githubusercontent.com/blob/123"
        )
        self.assertIsNotNone(redirected)
        self.assertFalse(redirected.has_header("Authorization"))

    def test_lean_transitive_path_dependencies_affect_hash_and_ignore_dirty_tree(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = TempGitRepo(Path(tmp))
            repo.write(
                "Cargo.toml",
                '[workspace]\nmembers = ["crates/demo-domain", "crates/dep-a", "crates/dep-b"]\n'
                '[workspace.dependencies]\ndep-b = { path = "crates/dep-b" }\n',
            )
            repo.write(
                "crates/demo-domain/Cargo.toml",
                '[package]\nname = "demo-domain"\nversion = "0.1.0"\n[dependencies]\ndep-a = { path = "../dep-a" }\n',
            )
            repo.write(
                "crates/dep-a/Cargo.toml",
                '[package]\nname = "dep-a"\nversion = "0.1.0"\n[dependencies]\ndep-b = { workspace = true }\n',
            )
            repo.write("crates/dep-a/src/lib.rs", "pub fn a() -> u32 { 1 }\n")
            repo.write("crates/dep-b/Cargo.toml", '[package]\nname = "dep-b"\nversion = "0.1.0"\n')
            repo.write("crates/dep-b/src/lib.rs", "pub fn b() -> u32 { 10 }\n")
            base_commit = repo.commit("add transitive path deps")

            snap1 = mgp.snapshot_inputs(repo.root, "lean", "HEAD")
            self.assertIn("crates/dep-a/src/lib.rs", snap1.files)
            self.assertIn("crates/dep-b/src/lib.rs", snap1.files)

            # Dirty working-tree edit must NOT affect HEAD hash.
            repo.write("crates/dep-b/src/lib.rs", "pub fn b() -> u32 { 99 }\n")
            snap_dirty = mgp.snapshot_inputs(repo.root, "lean", "HEAD")
            self.assertEqual(snap1.input_tree_hash, snap_dirty.input_tree_hash)

            # Committed 1-byte change in transitive dep-b must change hash and fail verify.
            mg_head = repo.commit("modify transitive dep-b")
            snap2 = mgp.snapshot_inputs(repo.root, "lean", "HEAD")
            self.assertNotEqual(snap1.input_tree_hash, snap2.input_tree_hash)

            wf = mgp.WORKFLOW_FILES["lean"]
            client = FakeGitHubClient()
            client.register_pr(808, base_commit, commit_shas=[base_commit])
            client.register_runs(wf, base_commit, [make_run(8801, base_commit, wf)])
            client.register_artifact(
                8801,
                mgp.artifact_name("lean", 808, base_commit),
                make_zip("precondition.json", mgp.build_record(snap1, REPO, 808, base_commit)),
            )
            passed, report = self._verify(
                repo, client, "lean", f"refs/heads/gh-readonly-queue/main/pr-808-{mg_head}", repo.base_sha, mg_head
            )
            self.assertFalse(passed, report)
            self.assertIn("crates/dep-b/src/lib.rs", report)

    def test_issue_number_404_is_skipped_when_valid_pr_exists_and_fails_when_none(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = TempGitRepo(Path(tmp))
            repo.git("checkout", "-q", "-b", "pr-2722")
            repo.write("crates/demo/specs/alpha.qnt", "module alpha { var issue_ref: int }\n")
            pr_head = repo.commit("ci: fix precondition (#2718)")
            snap = mgp.snapshot_inputs(repo.root, "quint", "HEAD")
            wf = mgp.WORKFLOW_FILES["quint"]

            # Mixed case: commit subject mentions Issue #2718 (404), head_ref names PR #2722 (200) -> PASS
            client = FakeGitHubClient()
            client.not_found_paths.add(f"/repos/{REPO}/pulls/2718")
            client.register_pr(2722, pr_head, commit_shas=[])
            client.register_runs(wf, pr_head, [make_run(9201, pr_head, wf)])
            client.register_artifact(
                9201,
                mgp.artifact_name("quint", 2722, pr_head),
                make_zip("precondition.json", mgp.build_record(snap, REPO, 2722, pr_head)),
            )
            passed, report = self._verify(
                repo, client, "quint", f"refs/heads/gh-readonly-queue/main/pr-2722-{pr_head}", repo.base_sha, pr_head
            )
            self.assertTrue(passed, report)
            self.assertIn("PR #2722", report)

            # Issue-only case: only #2718 (404) discovered, 0 valid PRs -> Fail-Closed (False)
            only_issue_client = FakeGitHubClient()
            only_issue_client.not_found_paths.add(f"/repos/{REPO}/pulls/2718")
            passed_none, report_none = self._verify(
                repo, only_issue_client, "quint", "refs/heads/gh-readonly-queue/main/no-pr-ref", repo.base_sha, pr_head
            )
            self.assertFalse(passed_none, report_none)
            self.assertIn("could not identify any PR", report_none)

    def test_symlinks_rejected_only_inside_selected_inputs(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = TempGitRepo(Path(tmp))
            # Out-of-scope symlink (e.g. CLAUDE.md -> README.md) must be allowed.
            os.symlink("README.md", repo.root / "CLAUDE.md")
            repo.commit("add out-of-scope symlink CLAUDE.md")
            self.assertTrue(mgp.snapshot_inputs(repo.root, "quint", "HEAD").input_tree_hash)
            self.assertTrue(mgp.snapshot_inputs(repo.root, "lean", "HEAD").input_tree_hash)

            # Symlink inside Quint input set must fail closed.
            os.symlink("alpha.qnt", repo.root / "crates/demo/specs/link.qnt")
            repo.commit("add quint input symlink")
            with self.assertRaisesRegex(mgp.PreconditionError, "120000"):
                mgp.snapshot_inputs(repo.root, "quint", "HEAD")
            self.assertTrue(mgp.snapshot_inputs(repo.root, "lean", "HEAD").input_tree_hash)

            # Symlink inside Lean input set must fail closed.
            os.symlink("lib.rs", repo.root / "crates/demo-domain/src/link.rs")
            repo.commit("add lean input symlink")
            with self.assertRaisesRegex(mgp.PreconditionError, "120000"):
                mgp.snapshot_inputs(repo.root, "lean", "HEAD")


class StatusIndexLagClient(FakeGitHubClient):
    """Models the #328 omission: a runs query carrying ``status`` returns no runs."""

    def __init__(self, workflow_file: str, runs: list[dict[str, Any]]) -> None:
        super().__init__()
        self.runs_path = f"/repos/{REPO}/actions/workflows/{Path(workflow_file).name}/runs"
        self.runs = runs
        self.run_queries: list[dict[str, list[str]]] = []

    def get_json(self, path_or_url: str) -> Any:
        parts = urllib.parse.urlsplit(path_or_url)
        if parts.path != self.runs_path:
            return super().get_json(path_or_url)
        query = urllib.parse.parse_qs(parts.query)
        self.run_queries.append(query)
        return {"workflow_runs": [] if "status" in query else self.runs}


class QualifyingRunsQueryTests(unittest.TestCase):
    """Runs lookup must not filter by status server-side and must filter strictly client-side (#328)."""

    HEAD = "a" * 40
    WF = mgp.WORKFLOW_FILES["quint"]

    def _qualifying_ids(self, client: StatusIndexLagClient) -> list[int]:
        req = mgp.VerifyRequest(
            root=Path("."),
            kind="quint",
            repo=REPO,
            workflow_file=self.WF,
            merge_group_head_ref="refs/heads/gh-readonly-queue/main/pr-328",
            merge_group_base_sha="b" * 40,
            merge_group_head_sha=self.HEAD,
        )
        pr = mgp.PullRequestInfo(number=328, head_sha=self.HEAD, head_repo_full_name=REPO)
        return [run["id"] for run in mgp._qualifying_runs(client, req, pr)]

    def test_runs_query_omits_status_parameter(self) -> None:
        client = StatusIndexLagClient(self.WF, [make_run(8001, self.HEAD, self.WF)])
        self.assertEqual([8001], self._qualifying_ids(client))
        self.assertEqual(1, len(client.run_queries))
        query = client.run_queries[0]
        self.assertNotIn("status", query)
        self.assertEqual({"event": ["pull_request"], "head_sha": [self.HEAD], "per_page": ["30"]}, query)

    def test_only_completed_success_runs_qualify_from_mixed_response(self) -> None:
        runs = [
            make_run(8101, self.HEAD, self.WF, status="in_progress", conclusion=None),
            make_run(8102, self.HEAD, self.WF, status="queued", conclusion=None),
            make_run(8103, self.HEAD, self.WF, conclusion="failure"),
            make_run(8104, self.HEAD, self.WF, conclusion="cancelled"),
            make_run(8105, self.HEAD, self.WF, status="in_progress", conclusion="success"),
            make_run(8106, self.HEAD, self.WF),
        ]
        self.assertEqual([8106], self._qualifying_ids(StatusIndexLagClient(self.WF, runs)))


class WorkflowGateIntegrationTests(unittest.TestCase):
    """Verify quint-verify.yml and lean-verify.yml gate scripts and SHA-pinned upload-artifact."""

    def _run_quint_gate(self, env_overrides: dict[str, str]) -> int:
        import yaml

        wf = yaml.safe_load((mgp.ROOT / ".github/workflows/quint-verify.yml").read_text(encoding="utf-8"))
        script = wf["jobs"]["gate"]["steps"][0]["run"]
        env = {
            **os.environ,
            "EVENT": "pull_request",
            "CHANGES_RESULT": "success",
            "SHOULD_RUN": "true",
            "FULL_COUNT": "0",
            "SAME_REPO": "true",
            "VERIFY_RESULT": "success",
            "FULL_RESULT": "skipped",
            "RECORD_RESULT": "success",
            "PRECONDITION_RESULT": "skipped",
            **env_overrides,
        }
        return subprocess.run(["bash", "-c", script], env=env, capture_output=True, check=False).returncode

    def test_quint_gate_semantics_for_pull_request_and_merge_group(self) -> None:
        self.assertEqual(self._run_quint_gate({}), 0)
        self.assertEqual(
            self._run_quint_gate({"SHOULD_RUN": "false", "VERIFY_RESULT": "skipped", "RECORD_RESULT": "skipped"}), 0
        )
        self.assertNotEqual(self._run_quint_gate({"RECORD_RESULT": "failure"}), 0)
        self.assertNotEqual(self._run_quint_gate({"RECORD_RESULT": "skipped"}), 0)
        # Fork PR skips record-precondition and still passes
        self.assertEqual(self._run_quint_gate({"SAME_REPO": "false", "RECORD_RESULT": "skipped"}), 0)
        # merge_group paths
        self.assertEqual(
            self._run_quint_gate(
                {
                    "EVENT": "merge_group",
                    "SHOULD_RUN": "true",
                    "VERIFY_RESULT": "skipped",
                    "RECORD_RESULT": "skipped",
                    "PRECONDITION_RESULT": "success",
                }
            ),
            0,
        )
        self.assertEqual(
            self._run_quint_gate(
                {
                    "EVENT": "merge_group",
                    "SHOULD_RUN": "false",
                    "VERIFY_RESULT": "skipped",
                    "RECORD_RESULT": "skipped",
                    "PRECONDITION_RESULT": "skipped",
                }
            ),
            0,
        )
        for bad in ("failure", "cancelled", "skipped", ""):
            with self.subTest(precondition=bad):
                self.assertNotEqual(
                    self._run_quint_gate(
                        {
                            "EVENT": "merge_group",
                            "SHOULD_RUN": "true",
                            "VERIFY_RESULT": "skipped",
                            "RECORD_RESULT": "skipped",
                            "PRECONDITION_RESULT": bad,
                        }
                    ),
                    0,
                )

    def test_precondition_upload_artifact_is_commit_sha_pinned(self) -> None:
        import re

        import yaml

        sha_pin = re.compile(r"^actions/upload-artifact@[0-9a-f]{40}$")
        for wf_name in ("quint-verify.yml", "lean-verify.yml", "main-pr-ci.yml"):
            wf = yaml.safe_load((mgp.ROOT / ".github/workflows" / wf_name).read_text(encoding="utf-8"))
            self.assertIn("record-precondition", wf["jobs"], f"{wf_name} must isolate record-precondition job")
            rec_job = wf["jobs"]["record-precondition"]
            self.assertEqual(rec_job["runs-on"], "ubuntu-latest")
            uploads = [s for s in rec_job["steps"] if "precondition" in str(s.get("name", "")).lower() and "uses" in s]
            self.assertEqual(len(uploads), 1, f"{wf_name}:record-precondition missing precondition upload step")
            self.assertRegex(
                uploads[0]["uses"], sha_pin, f"{wf_name}:record-precondition must pin upload-artifact to a 40-char SHA"
            )
            self.assertIs(
                (uploads[0].get("with") or {}).get("overwrite"),
                True,
                f"{wf_name}: upload-artifact must set overwrite: true",
            )
        # Ensure Lean verify job itself does not record/upload precondition artifacts (prevents PR code tampering).
        lean_wf = yaml.safe_load((mgp.ROOT / ".github/workflows/lean-verify.yml").read_text(encoding="utf-8"))
        verify_steps_text = "\n".join(
            str(s.get("name", "")) + str(s.get("run", "")) for s in lean_wf["jobs"]["verify"]["steps"]
        )
        self.assertNotIn("check_merge_group_precondition.py", verify_steps_text)


if __name__ == "__main__":
    unittest.main()
