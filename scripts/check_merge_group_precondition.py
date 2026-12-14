#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Verify that a merge_group matches an official pull_request verification precondition (#2718).

Subcommands:
  hash    Print the deterministic input_tree_hash for a workflow kind at a git ref.
  record  Write a precondition JSON artifact on pull_request after verification succeeds.
  verify  Check on merge_group that at least one included PR has an official successful
          pull_request workflow run whose artifact input_tree_hash matches HEAD exactly.
          Any mismatch, missing run/artifact, fork PR, corrupt JSON, or API error fails
          closed with exit code 1.
"""

from __future__ import annotations

import argparse
import json
import os
import posixpath
import re
import sys
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parent))

from merge_group_precondition_hash import (  # noqa: E402
    ARTIFACT_PREFIXES,  # noqa: F401
    SCHEMA_VERSION,  # noqa: F401
    WORKFLOW_FILES,
    WORKFLOW_KINDS,
    PreconditionError,
    TreeSnapshot,
    artifact_name,
    build_record,
    compute_tree_hash,  # noqa: F401
    diff_file_maps,
    extract_json_from_zip,
    list_tree_entries,  # noqa: F401
    run_git_bytes,
    select_input_files,  # noqa: F401
    snapshot_inputs,
    validate_artifact_record,
    verify_merge_group_parents,
)

ROOT = Path(__file__).resolve().parent.parent
PR_REF_RE = re.compile(r"(?:^|/)pr-(\d+)(?:-|$)")
MERGE_PR_RE = re.compile(r"\bMerge pull request #(\d+)\b")
SUBJECT_PR_RE = re.compile(r"\(#(\d+)\)\s*$")
API_BASE = "https://api.github.com"
HTTP_TIMEOUT_SEC = 30
MAX_LOG_COMMITS = 100
REMEDIATION_MESSAGE = "Please update your branch with the latest main and re-run PR CI."


class GitHubNotFoundError(PreconditionError):
    """Raised when a GitHub API resource returns HTTP 404."""


@dataclass(frozen=True)
class PullRequestInfo:
    """Minimal authoritative metadata for a pull request."""

    number: int
    head_sha: str
    head_repo_full_name: str | None


@dataclass(frozen=True)
class VerifyRequest:
    """Inputs required to verify a merge_group against official PR artifacts."""

    root: Path
    kind: str
    repo: str
    workflow_file: str
    merge_group_head_ref: str
    merge_group_base_sha: str
    merge_group_head_sha: str
    ref: str = "HEAD"


class GitHubClient(Protocol):
    """Minimal GitHub REST API interface (real HTTP or test double)."""

    def get_json(self, path_or_url: str) -> Any: ...

    def download_bytes(self, url: str) -> bytes: ...


class _StripAuthOnCrossHostRedirect(urllib.request.HTTPRedirectHandler):
    """Strip Authorization when GitHub redirects artifact downloads to blob storage."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        redirected = super().redirect_request(req, fp, code, msg, headers, newurl)
        if redirected is None:
            return None
        if urllib.parse.urlparse(req.full_url).hostname != urllib.parse.urlparse(newurl).hostname:
            redirected.remove_header("Authorization")
            redirected.remove_header("authorization")
        return redirected


class HttpGitHubClient:
    """GitHub REST API client using urllib and GITHUB_TOKEN."""

    def __init__(self, token: str, api_base: str = API_BASE) -> None:
        if not token:
            raise PreconditionError("GITHUB_TOKEN is empty; cannot verify merge_group precondition")
        self._token = token
        self._api_base = api_base.rstrip("/")
        self._opener = urllib.request.build_opener(_StripAuthOnCrossHostRedirect())

    def _headers(self) -> dict[str, str]:
        return {
            "Accept": "application/vnd.github+json",
            "Authorization": f"Bearer {self._token}",
            "X-GitHub-Api-Version": "2022-11-28",
            "User-Agent": "fraktor-merge-group-precondition",
        }

    def get_json(self, path_or_url: str) -> Any:
        url = path_or_url if path_or_url.startswith("http") else f"{self._api_base}{path_or_url}"
        req = urllib.request.Request(url, headers=self._headers())
        try:
            with self._opener.open(req, timeout=HTTP_TIMEOUT_SEC) as resp:
                raw = resp.read()
        except urllib.error.HTTPError as exc:
            if exc.code == 404:
                raise GitHubNotFoundError(f"GitHub API 404 for {url}: {exc}") from exc
            raise PreconditionError(f"GitHub API HTTP {exc.code} for {url}: {exc}") from exc
        except (urllib.error.URLError, OSError, TimeoutError) as exc:
            raise PreconditionError(f"GitHub API request failed for {url}: {exc}") from exc
        try:
            return json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise PreconditionError(f"invalid JSON from GitHub API for {url}: {exc}") from exc

    def download_bytes(self, url: str) -> bytes:
        req = urllib.request.Request(url, headers=self._headers())
        try:
            with self._opener.open(req, timeout=HTTP_TIMEOUT_SEC) as resp:
                return resp.read()
        except (urllib.error.URLError, OSError, TimeoutError) as exc:
            raise PreconditionError(f"artifact download failed for {url}: {exc}") from exc


def _discover_pr_numbers_from_git(
    root: Path, head_ref: str, base_sha: str, head_sha: str
) -> tuple[list[int], list[str]]:
    pr_numbers: list[int] = []
    commit_shas: list[str] = []

    def add_pr(num: int) -> None:
        if num > 0 and num not in pr_numbers:
            pr_numbers.append(num)

    def add_commit(sha: str) -> None:
        if sha and sha not in commit_shas:
            commit_shas.append(sha)

    if ref_match := PR_REF_RE.search(head_ref or ""):
        add_pr(int(ref_match.group(1)))

    if base_sha and head_sha:
        log_bytes = run_git_bytes(
            root, "log", f"--max-count={MAX_LOG_COMMITS}", "--format=%H%x1f%P%x1f%s", f"{base_sha}..{head_sha}"
        )
        for line in log_bytes.decode("utf-8", errors="replace").splitlines():
            parts = line.split("\x1f", 2)
            if len(parts) != 3:
                continue
            sha, parents_raw, subject = parts
            add_commit(sha)
            for extra_parent in parents_raw.split()[1:]:
                add_commit(extra_parent)
            for match in MERGE_PR_RE.finditer(subject):
                add_pr(int(match.group(1)))
            if subj_match := SUBJECT_PR_RE.search(subject):
                add_pr(int(subj_match.group(1)))
    elif head_sha:
        add_commit(head_sha)
    return pr_numbers, commit_shas


def _pr_info_from_dict(pr: dict[str, Any], number: int) -> PullRequestInfo | None:
    head = pr.get("head") or {}
    head_sha = head.get("sha")
    head_repo = (head.get("repo") or {}).get("full_name") if isinstance(head.get("repo"), dict) else None
    if not isinstance(head_sha, str) or not head_sha:
        return None
    return PullRequestInfo(number=number, head_sha=head_sha, head_repo_full_name=head_repo)


def discover_merge_group_prs(client: GitHubClient, req: VerifyRequest) -> list[PullRequestInfo]:
    """Discover all PRs included in the merge_group from ref, git history, and GitHub API."""
    ordered_numbers, commit_shas = _discover_pr_numbers_from_git(
        req.root, req.merge_group_head_ref, req.merge_group_base_sha, req.merge_group_head_sha
    )
    pr_map: dict[int, PullRequestInfo] = {}
    for sha in commit_shas:
        pulls = client.get_json(f"/repos/{req.repo}/commits/{sha}/pulls")
        if not isinstance(pulls, list):
            raise PreconditionError(f"unexpected response from commits/{sha}/pulls")
        for pr in pulls:
            if isinstance(pr, dict) and isinstance(pr.get("number"), int):
                num = pr["number"]
                if num not in ordered_numbers:
                    ordered_numbers.append(num)
                if info := _pr_info_from_dict(pr, num):
                    pr_map[num] = info

    result: list[PullRequestInfo] = []
    for num in ordered_numbers:
        if num not in pr_map:
            try:
                pr = client.get_json(f"/repos/{req.repo}/pulls/{num}")
            except GitHubNotFoundError:
                # Commit subjects may reference Issue numbers like `(#2718)`; skip 404s.
                continue
            if not isinstance(pr, dict):
                raise PreconditionError(f"unexpected response from pulls/{num}")
            info = _pr_info_from_dict(pr, num)
            if info is None:
                raise PreconditionError(f"PR #{num} missing head.sha")
            pr_map[num] = info
        result.append(pr_map[num])
    return result


def _qualifying_runs(client: GitHubClient, req: VerifyRequest, pr: PullRequestInfo) -> list[dict[str, Any]]:
    wf_filename = posixpath.basename(req.workflow_file)
    # No server-side `status` filter: GitHub can omit completed runs from status-filtered queries (#328).
    query = urllib.parse.urlencode({"event": "pull_request", "head_sha": pr.head_sha, "per_page": 30})
    data = client.get_json(f"/repos/{req.repo}/actions/workflows/{wf_filename}/runs?{query}")
    runs = data.get("workflow_runs") if isinstance(data, dict) else None
    if not isinstance(runs, list):
        raise PreconditionError(f"unexpected workflow runs response for {wf_filename}")
    return [
        run
        for run in runs
        if isinstance(run, dict)
        and run.get("event") == "pull_request"
        and run.get("status") == "completed"
        and run.get("conclusion") == "success"
        and run.get("path") == req.workflow_file
        and run.get("head_sha") == pr.head_sha
        and (run.get("repository") or {}).get("full_name") == req.repo
        and (run.get("head_repository") or {}).get("full_name") == req.repo
    ]


def _check_pr_artifacts(
    client: GitHubClient, req: VerifyRequest, pr: PullRequestInfo, snapshot: TreeSnapshot
) -> tuple[dict[str, Any] | None, list[str], dict[str, str] | None]:
    if pr.head_repo_full_name != req.repo:
        return None, [f"PR #{pr.number}: fork PR ({pr.head_repo_full_name!r} != {req.repo!r}) is not eligible"], None
    runs = _qualifying_runs(client, req, pr)
    if not runs:
        return (
            None,
            [f"PR #{pr.number} ({pr.head_sha[:12]}): no official successful pull_request run for {req.workflow_file}"],
            None,
        )
    expected_name = artifact_name(req.kind, pr.number, pr.head_sha)
    diagnostics: list[str] = []
    mismatch_files: dict[str, str] | None = None
    for run in runs:
        run_id = run.get("id")
        art_resp = client.get_json(f"/repos/{req.repo}/actions/runs/{run_id}/artifacts?per_page=100")
        artifacts = art_resp.get("artifacts") if isinstance(art_resp, dict) else None
        if not isinstance(artifacts, list):
            raise PreconditionError(f"unexpected artifacts response for run {run_id}")
        matching = [
            a
            for a in artifacts
            if isinstance(a, dict) and a.get("name") == expected_name and not a.get("expired", False)
        ]
        if not matching:
            diagnostics.append(f"PR #{pr.number} run {run_id}: artifact {expected_name!r} not found")
            continue
        for art in matching:
            url = art.get("archive_download_url")
            if not isinstance(url, str) or not url:
                diagnostics.append(f"PR #{pr.number} run {run_id}: artifact missing archive_download_url")
                continue
            try:
                record = validate_artifact_record(
                    extract_json_from_zip(client.download_bytes(url)),
                    kind=req.kind,
                    repo=req.repo,
                    pr_number=pr.number,
                    pr_head_sha=pr.head_sha,
                )
            except PreconditionError as exc:
                diagnostics.append(f"PR #{pr.number} run {run_id}: invalid artifact ({exc})")
                continue
            if record["input_tree_hash"] == snapshot.input_tree_hash:
                return (
                    {"pr": pr.number, "run_id": run_id, "artifact": expected_name, "record": record},
                    diagnostics,
                    None,
                )
            diagnostics.append(
                f"PR #{pr.number} run {run_id}: input_tree_hash mismatch "
                f"(pr={record['input_tree_hash'][:16]} != merge_group={snapshot.input_tree_hash[:16]})"
            )
            if mismatch_files is None and isinstance(record.get("files"), dict):
                mismatch_files = record["files"]
    return None, diagnostics, mismatch_files


def verify_merge_group(client: GitHubClient, req: VerifyRequest) -> tuple[bool, str]:
    """Verify merge_group precondition; return (passed, human_readable_report)."""
    if req.kind in ("main-pr-ci", "docs-ci"):
        verify_merge_group_parents(req.root, req.ref, req.merge_group_base_sha, req.merge_group_head_sha, kind=req.kind)
    snapshot = snapshot_inputs(req.root, req.kind, req.ref)
    prs = discover_merge_group_prs(client, req)
    if not prs:
        return False, (
            f"merge_group precondition FAILED ({req.kind}): could not identify any PR in merge_group "
            f"(head_ref={req.merge_group_head_ref!r}).\n{REMEDIATION_MESSAGE}"
        )
    all_diagnostics: list[str] = []
    sample_mismatch_files: dict[str, str] | None = None
    hash_desc = snapshot.hash_desc()
    for pr in prs:
        matched, diags, mismatch_files = _check_pr_artifacts(client, req, pr, snapshot)
        all_diagnostics.extend(diags)
        if sample_mismatch_files is None and mismatch_files is not None:
            sample_mismatch_files = mismatch_files
        if matched is not None:
            return True, (
                f"merge_group precondition PASSED ({req.kind}): PR #{matched['pr']} official run {matched['run_id']} "
                f"({matched['artifact']}) matches {hash_desc}"
            )
    lines = [
        f"merge_group precondition FAILED ({req.kind}): no PR in merge_group matched {hash_desc}",
        f"Discovered PRs: {', '.join(f'#{pr.number}({pr.head_sha[:12]})' for pr in prs)}",
        *(f"  - {diag}" for diag in all_diagnostics),
    ]
    if sample_mismatch_files is not None and snapshot.files:
        diff = diff_file_maps(sample_mismatch_files, snapshot.files)
        for label in ("added", "removed", "modified"):
            if diff[label]:
                lines.append(f"  diff {label} ({len(diff[label])}): {', '.join(diff[label][:20])}")
    lines.append(REMEDIATION_MESSAGE)
    return False, "\n".join(lines)


def _cmd_hash(args: argparse.Namespace) -> int:
    s = snapshot_inputs(args.root, args.kind, args.ref)
    out = json.dumps(
        {"kind": s.kind, "ref": s.ref, "input_tree_hash": s.input_tree_hash, "file_count": len(s.files)}, indent=2
    )
    print(out if args.json else s.input_tree_hash)
    return 0


def _cmd_record(args: argparse.Namespace) -> int:
    s = snapshot_inputs(args.root, args.kind, args.ref)
    record = build_record(s, args.repo, args.pr_number, args.pr_head_sha)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(record, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(f"recorded {args.kind} precondition for {args.repo}#{args.pr_number} ({s.hash_desc()})")
    return 0


def _cmd_verify(args: argparse.Namespace) -> int:
    client = HttpGitHubClient(token=os.environ.get("GITHUB_TOKEN", ""), api_base=args.api_base)
    req = VerifyRequest(
        root=args.root,
        kind=args.kind,
        repo=args.repo,
        workflow_file=args.workflow_file or WORKFLOW_FILES[args.kind],
        merge_group_head_ref=args.merge_group_head_ref,
        merge_group_base_sha=args.merge_group_base_sha,
        merge_group_head_sha=args.merge_group_head_sha,
        ref=args.ref,
    )
    passed, report = verify_merge_group(client, req)
    print(report, file=sys.stdout if passed else sys.stderr)
    return 0 if passed else 1


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python3 scripts/check_merge_group_precondition.py", allow_abbrev=False)
    parser.add_argument("--root", type=Path, default=ROOT)
    sub = parser.add_subparsers(dest="command", required=True)
    p_hash = sub.add_parser("hash")
    p_hash.add_argument("--kind", required=True, choices=WORKFLOW_KINDS)
    p_hash.add_argument("--ref", default="HEAD")
    p_hash.add_argument("--json", action="store_true")
    p_hash.set_defaults(func=_cmd_hash)
    p_rec = sub.add_parser("record")
    p_rec.add_argument("--kind", required=True, choices=WORKFLOW_KINDS)
    p_rec.add_argument("--repo", required=True)
    p_rec.add_argument("--pr-number", type=int, required=True)
    p_rec.add_argument("--pr-head-sha", required=True)
    p_rec.add_argument("--output", type=Path, required=True)
    p_rec.add_argument("--ref", default="HEAD")
    p_rec.set_defaults(func=_cmd_record)
    p_ver = sub.add_parser("verify")
    p_ver.add_argument("--kind", required=True, choices=WORKFLOW_KINDS)
    p_ver.add_argument("--repo", required=True)
    p_ver.add_argument("--merge-group-head-ref", default="")
    p_ver.add_argument("--merge-group-base-sha", default="")
    p_ver.add_argument("--merge-group-head-sha", default="")
    p_ver.add_argument("--workflow-file", default="")
    p_ver.add_argument("--ref", default="HEAD")
    p_ver.add_argument("--api-base", default=API_BASE)
    p_ver.set_defaults(func=_cmd_verify)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    args.root = args.root.resolve()
    try:
        return args.func(args)
    except PreconditionError as exc:
        print(f"merge_group precondition ERROR (fail-closed): {exc}\n{REMEDIATION_MESSAGE}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
