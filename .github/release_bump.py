# SPDX-License-Identifier: Apache-2.0
"""Create a version branch once and reconcile the matching approval PR."""

import json
import os
import re
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import quote

from release_gate_manifest import (
    GateError,
    capture_version_sources,
    locate_version,
    parse,
    set_version,
    verify_lockfile_delta,
    version_members,
)
from release_workspace import offline_metadata

REPOSITORY = "fraktor-io/fraktor-rs"


def git(*args: str) -> str:
    return subprocess.check_output(["git", *args], text=True)


def api(path: str, data: dict | None = None, *, pages: bool = False):
    cmd = ["gh", "api", "--hostname", "github.com", f"repos/{REPOSITORY}/{path}"]
    if pages:
        cmd.extend(["--paginate", "--slurp"])
    if data is not None:
        cmd.extend(["--method", "POST", "--input", "-"])
    body = json.dumps(data) if data is not None else None
    return json.loads(subprocess.check_output(cmd, input=body, text=True, timeout=45))


def oid(value: str) -> str:
    if not isinstance(value, str) or not re.fullmatch("[0-9a-f]{40}", value) or value == "0" * 40:
        raise GateError("invalid Git object ID")
    return value


@dataclass(frozen=True)
class Bump:
    version: str
    base: str
    tree: str
    draft: bool

    @property
    def branch(self) -> str:
        return f"release/v{self.version}"

    def tip(self) -> str | None:
        main = api("git/ref/heads/main")
        if main["ref"] != "refs/heads/main" or main["object"]["sha"] != self.base:
            raise GateError("main moved since dispatch")
        rows = api(f"git/matching-refs/heads/{self.branch}")
        if not isinstance(rows, list):
            raise GateError("unknown branch state")
        matches = [row for row in rows if row["ref"] == f"refs/heads/{self.branch}"]
        if not matches:
            return None
        if len(matches) != 1 or matches[0]["object"]["type"] != "commit":
            raise GateError("ambiguous version branch")
        return oid(matches[0]["object"]["sha"])

    def verify(self, sha: str) -> None:
        commit = api(f"git/commits/{sha}")
        if (
            commit["sha"] != sha
            or [parent["sha"] for parent in commit["parents"]] != [self.base]
            or commit["tree"]["sha"] != self.tree
        ):
            raise GateError("version branch parent or full tree differs from the prepared bump")

    def pulls(self) -> list:
        head = quote(f"{REPOSITORY.split('/')[0]}:{self.branch}", safe="")
        pages = api(f"pulls?state=all&head={head}&per_page=100", pages=True)
        if not isinstance(pages, list) or not pages or not all(isinstance(page, list) for page in pages):
            raise GateError("incomplete pull request lookup")
        return [pr for page in pages for pr in page]

    def check_pr(self, pr: dict, sha: str) -> int:
        number = pr["number"]
        if (
            type(number) is not int
            or number <= 0
            or pr["state"] != "open"
            or pr["draft"] is not self.draft
            or pr["head"]["repo"]["full_name"] != REPOSITORY
            or pr["base"]["repo"]["full_name"] != REPOSITORY
            or pr["head"]["ref"] != self.branch
            or pr["head"]["sha"] != sha
            or pr["base"]["ref"] != "main"
            or pr["base"]["sha"] != self.base
        ):
            raise GateError("approval PR state, repository, draft, branch or SHA differs")
        return number

    def reconcile(self, sha: str, expected: int | None = None) -> str:
        for delay in (0, 2, 4, 8):
            if delay:
                time.sleep(delay)
            rows = self.pulls()
            if not rows:
                continue
            if len(rows) != 1:
                raise GateError("multiple approval PRs")
            number = self.check_pr(rows[0], sha)
            if expected is not None and number != expected:
                raise GateError("approval PR number changed")
            if self.check_pr(api(f"pulls/{number}"), sha) != number or self.tip() != sha:
                raise GateError("approval PR or branch changed during reconciliation")
            return f"https://github.com/{REPOSITORY}/pull/{number}"
        raise GateError("branch exists but no approval PR is visible; inspect manually before any further write")

    def create_branch(self, entries: list) -> str:
        tree = api("git/trees", {"base_tree": git("rev-parse", "HEAD^{tree}").strip(), "tree": entries})
        if tree["sha"] != self.tree:
            raise GateError("remote tree differs from staged bump")
        commit = api(
            "git/commits",
            {
                "message": f"chore(release): bump lockstep version to v{self.version}",
                "tree": self.tree,
                "parents": [self.base],
            },
        )
        sha = oid(commit["sha"])
        ref = f"refs/heads/{self.branch}"
        # Create only. A competing creator loses here and cannot update the ref or submit a PR.
        created = api("git/refs", {"ref": ref, "sha": sha})
        if created["ref"] != ref or created["object"]["sha"] != sha:
            raise GateError("unknown branch creation outcome")
        return sha

    def submit(self, entries: list, first_attempt: bool) -> str:
        sha = self.tip()
        if sha is not None:
            self.verify(sha)
            return self.reconcile(sha)
        if not first_attempt or self.pulls():
            raise GateError("branch missing on retry or prior approval PR exists")
        sha = self.create_branch(entries)
        self.verify(sha)
        if self.tip() != sha:
            raise GateError("branch changed before PR creation")
        rows = self.pulls()
        if rows:
            if len(rows) != 1:
                raise GateError("multiple approval PRs")
            return self.reconcile(sha, self.check_pr(rows[0], sha))
        body = {
            "head": self.branch,
            "base": "main",
            "draft": self.draft,
            "title": f"chore(release): release v{self.version}",
            "body": f"Lockstep version bump to `v{self.version}` generated by `.github/workflows/lib-bump-version.yml`.",
        }
        try:
            response = api("pulls", body)
        except (subprocess.SubprocessError, json.JSONDecodeError):
            # The request may have succeeded. Never repeat the POST.
            return self.reconcile(sha)
        return self.reconcile(sha, self.check_pr(response, sha))


def staged_metadata(tree: str) -> dict:
    """Read Cargo and member declarations from the exact tree submitted for approval."""
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory) / "checkout"
        root.mkdir()
        env = {**os.environ, "GIT_INDEX_FILE": str(Path(directory) / "index")}
        subprocess.run(["git", "read-tree", tree], env=env, check=True)
        subprocess.run(["git", "checkout-index", "-a", f"--prefix={root}{os.sep}"], env=env, check=True)
        return capture_version_sources(offline_metadata(root))


def main() -> str:
    version = os.environ["TARGET_VERSION"]
    base = oid(os.environ["GITHUB_SHA"])
    draft = os.environ["REHEARSAL"]
    if os.environ["GITHUB_REPOSITORY"] != REPOSITORY or draft not in ("true", "false") or not parse(version):
        raise GateError("unexpected repository, rehearsal mode or version")
    if git("rev-parse", "HEAD").strip() != base:
        raise GateError("checkout differs from dispatch")
    tree = oid(git("write-tree").strip())
    paths = git("diff", "--name-only", base, tree).splitlines()
    if set(paths) not in ({"Cargo.toml"}, {"Cargo.toml", "Cargo.lock"}):
        raise GateError("unexpected staged bump paths")
    original = git("show", f"{base}:Cargo.toml")
    metadata = staged_metadata(tree)
    members = version_members(metadata, version)
    if git("show", f"{tree}:Cargo.toml") != set_version(original, version, members):
        raise GateError("staged manifest differs from requested version bump")
    verify_lockfile_delta(
        git("show", f"{base}:Cargo.lock"),
        git("show", f"{tree}:Cargo.lock"),
        locate_version(original).version,
        version,
        members,
    )
    entries = [
        {"path": path, "mode": "100644", "type": "blob", "content": git("show", f"{tree}:{path}")} for path in paths
    ]
    bump = Bump(version, base, tree, draft == "true")
    return bump.submit(entries, os.environ.get("GITHUB_RUN_ATTEMPT") == "1")


if __name__ == "__main__":
    try:
        print(main())
    except (GateError, subprocess.SubprocessError, ValueError, KeyError, TypeError) as error:
        print(
            f"::error::Cannot establish approval PR state ({error}). Inspect the branch and PRs before retrying.",
            file=sys.stderr,
        )
        sys.exit(1)
