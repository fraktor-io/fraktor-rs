#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""List the Quint pass records to save for one finished Quint Verify run (#597).

Quint Result Record runs this from the default branch on `workflow_run`. It
never checks out or runs the tested tree; it reads it as git objects. A key is
listed only when every condition holds:

- the run is a `pull_request` run of `quint-verify.yml` from this repository
  (merge groups and fork pull requests are never recorded);
- the pull request head changes no file the run executes, measured from its
  merge base with main, so the run's jobs and evidence come from reviewed code;
- the tested commit is the merge of the run's head into a commit on main's
  first-parent chain, and that merge changes no file the run executes
  (`.github/`, `scripts/`, dotfiles, npm package files);
- the Actions API reports the job that uploaded the evidence as successful;
- the entry is the registered one, and the key recomputed from the tested
  commit equals the key in the evidence.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
from pathlib import Path, PurePosixPath

sys.path.insert(0, str(Path(__file__).resolve().parent))

import mbt_registry
import quint_result_cache as cache

EXECUTED_DIRS = (".github/", "scripts/")
COMMIT = re.compile(r"[0-9a-f]{40}")
# One save job per key; the rest stay unrecorded and run again.
MAX_RECORDS = 256
PACKAGE_FILES = frozenset({"package.json", "package-lock.json", "npm-shrinkwrap.json"})


def runs_code(path: str) -> bool:
    """Whether a Quint Verify run may execute `path` or let it change what runs."""
    parts = PurePosixPath(path).parts
    return path.startswith(EXECUTED_DIRS) or any(p.startswith(".") for p in parts) or parts[-1] in PACKAGE_FILES


def rejection(run: dict, repository: str) -> str | None:
    """Why the triggering run cannot be recorded, or None."""
    if run.get("event") != "pull_request":
        return f"only pull_request runs are recorded, not {run.get('event')}"
    if run.get("path") != cache.WORKFLOW:
        return f"the run is from {run.get('path')}, not {cache.WORKFLOW}"
    if (run.get("repository") or {}).get("full_name") != repository:
        return "the run belongs to another repository"
    if (run.get("head_repository") or {}).get("full_name") != repository:
        return "the pull request comes from a fork"
    return None


def git(root: Path, *args: str) -> str:
    return subprocess.run(["git", "-C", str(root), *args], check=True, capture_output=True, text=True).stdout


def fetched(root: Path, commit: str) -> str:
    """`commit`, fetched as objects when the checkout of main lacks it."""
    if not COMMIT.fullmatch(commit or ""):
        raise ValueError(f"not a commit SHA: {commit!r}")
    if subprocess.run(["git", "-C", str(root), "cat-file", "-e", f"{commit}^{{commit}}"], check=False).returncode:
        git(root, "fetch", "--no-tags", "origin", commit)
    return commit


def executed_changes(root: Path, base: str, commit: str) -> list[str]:
    changed = git(root, "diff", "--name-only", "--no-renames", "-z", base, commit).split("\0")
    return sorted(path for path in changed if path and runs_code(path))


def head_rejection(root: Path, head_sha: str) -> str | None:
    """Why the pull request head may have run code main has not reviewed, or None.

    The run executes the head's workflow and scripts, so when the head changes
    them its evidence, its tested commit included, proves nothing.
    """
    base = git(root, "merge-base", "HEAD", fetched(root, head_sha)).strip()
    executed = executed_changes(root, base, head_sha)
    return f"the pull request changes files the run executes: {executed}" if executed else None


def tested_rejection(root: Path, tested: str, head_sha: str) -> str | None:
    """Why the tested commit cannot be trusted as the merge of `head_sha` into main, or None."""
    fetched(root, tested)
    commits = git(root, "rev-list", "--parents", "-n", "1", tested).split()
    if len(commits) != 3 or commits[2] != head_sha:
        return f"{tested} is not a merge of the pull request head {head_sha}"
    if commits[1] not in git(root, "rev-list", "--first-parent", "HEAD").split():
        return f"the first parent of {tested} is not on main's first-parent chain"
    executed = executed_changes(root, commits[1], tested)
    return f"the merge changes files the run executes: {executed}" if executed else None


def job_conclusions(repository: str, run_id: int, get) -> dict[str, str]:
    jobs = get(f"/repos/{repository}/actions/runs/{run_id}/jobs?per_page=100")["jobs"]
    return {job["name"]: job["conclusion"] for job in jobs}


def artifact_job(name: str) -> str | None:
    """The job that uploads the artifact `name`."""
    if name == "quint-pass-full":
        return cache.FULL_JOB
    shard = name.removeprefix("quint-pass-pr-")
    return cache.pr_job(int(shard)) if shard.isdigit() and 1 <= int(shard) <= cache.SHARDS else None


def registered_entry(entry: dict, registry: dict[str, dict], mode: str) -> bool:
    registered = registry.get(entry.get("spec"))
    if registered is None:
        return False
    expected = mbt_registry.with_cutoff([registered], cache.CUTOFF_SEC)[0] if mode == "pr" else registered
    return entry == expected


def regular_blobs(tree: mbt_registry.GitTree):
    """A read of the tested commit that raises Symlinked for a symlink, as the reader's regular_files does."""

    def read(path: str) -> str | None:
        listed = tree.git("ls-tree", tree.commit, "--", path).split()
        if listed and listed[0] == "120000":
            raise cache.Symlinked(path)
        return tree.read(path) if listed and listed[0] in ("100644", "100755") else None

    return read


def verified_keys(proof: dict, root: Path, parse) -> list[str]:
    """The keys in one evidence file that the tested commit reproduces."""
    tree = mbt_registry.GitTree(root, proof["tested"])
    versions = cache.workflow_versions(tree.read(cache.WORKFLOW))
    registry = {entry["spec"]: entry for entry in mbt_registry.load_quint(tree)["specs"]}
    keys = []
    for item in proof["specs"]:
        entry, key = item["entry"], item["key"]
        if not registered_entry(entry, registry, proof["mode"]):
            print(f"Not recording {entry.get('spec')}: the entry is not the registered one")
        elif cache.spec_key(entry, proof["mode"], versions, regular_blobs(tree), parse) != key:
            print(f"Not recording {entry['spec']}: the tested commit does not reproduce {key}")
        else:
            keys.append(key)
    return keys


UNREADABLE = (OSError, ValueError, KeyError, TypeError, AttributeError, subprocess.CalledProcessError)


def artifact_keys(folder: Path, conclusions: dict[str, str], root: Path, head_sha: str, parse) -> list[str]:
    job = artifact_job(folder.name)
    if job is None or conclusions.get(job) != "success":
        print(f"Not recording {folder.name}: job {job} concluded {conclusions.get(job)}")
        return []
    proof = json.loads((folder / "evidence.json").read_text(encoding="utf-8"))
    reason = tested_rejection(root, proof["tested"], head_sha)
    if reason:
        print(f"Not recording {folder.name}: {reason}")
        return []
    return verified_keys(proof, root, parse)


def checked_artifact(folder: Path, conclusions: dict[str, str], root: Path, head_sha: str, parse):
    """`(keys, None)` for a readable artifact, or `([], problem)` when it cannot be read or checked."""
    try:
        return artifact_keys(folder, conclusions, root, head_sha, parse), None
    except UNREADABLE as error:
        return [], f"unreadable evidence: {error}"


def record_keys(root: Path, run: dict, repository: str, artifacts: Path, parse, get=cache.api_get) -> list[str]:
    try:
        reason = rejection(run, repository) or head_rejection(root, run["head_sha"])
        conclusions = {} if reason else job_conclusions(repository, run["id"], get)
    except UNREADABLE as error:
        reason = str(error)
    if reason:
        print(f"Recording nothing: {reason}")
        return []
    keys: list[str] = []
    for folder in sorted(path for path in artifacts.iterdir() if path.is_dir()):
        found, problem = checked_artifact(folder, conclusions, root, run["head_sha"], parse)
        if problem:
            print(f"Not recording {folder.name}: {problem}")
        keys += found
    return sorted(set(keys))


def capped(keys: list[str], summary: Path | None) -> list[str]:
    """The first MAX_RECORDS keys, one per save job; the job summary counts the rest, which run again."""
    if len(keys) > MAX_RECORDS and summary:
        with summary.open("a", encoding="utf-8") as output:
            output.write(f"{len(keys) - MAX_RECORDS} of {len(keys)} Quint pass records were left unrecorded: ")
            output.write(f"one save job runs per key, and a matrix holds at most {MAX_RECORDS}.\n")
    return keys[:MAX_RECORDS]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--root", type=Path, default=Path.cwd())
    parser.add_argument("--event", type=Path, default=Path(os.environ.get("GITHUB_EVENT_PATH", "")))
    parser.add_argument("--repository", default=os.environ.get("GITHUB_REPOSITORY", ""))
    parser.add_argument("--artifacts", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--summary", type=Path, default=os.environ.get("GITHUB_STEP_SUMMARY") or None)
    args = parser.parse_args(argv)
    selector = cache.load_selector(args.root / cache.SELECTOR)
    run = json.loads(args.event.read_text(encoding="utf-8"))["workflow_run"]
    keys = (
        []
        if selector is None
        else record_keys(args.root, run, args.repository, args.artifacts, selector["parse_qnt_imports"])
    )
    keys = capped(keys, args.summary)
    args.output.write_text(json.dumps(keys) + "\n", encoding="utf-8")
    print(f"Pass records to save: {len(keys)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
