#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Checks the reasons of the ignored Rust tests (#1557).

A test is left out of `cargo test` only with a reason, and a reason that
names an issue stops being one when the issue is closed. Three rules, each
for the run that can judge it without stopping unrelated PRs:

``offline`` (fast gates, every CI check): every `#[ignore]`, and every
`ignore` inside a `#[cfg_attr(...)]`, gives a non-empty reason string.

``pr`` and ``merge-group`` (ci.yml's check): no ignore names an issue that
the PR closes, by a closing keyword or a link made in the PR's sidebar. A PR that fixes the bug an ignore waits for removes the ignore
in the same PR, so the test sees the fix. The issues are the PR's closing
issues as GitHub reads them now; a merge group takes those of every PR in it.
An ignore the change adds must also name an open issue, by the ``closed``
rule: another PR may close the issue between this PR's run and its merge
(#1770 added an ignore for #1713, closed hours before, #1923). Only ignores
the changed files did not have at the base are judged, so an issue closed by
hand stops no unrelated PR, and GitHub is read for states only when such an
ignore names an issue. The change is ``--diff-base``..the checked tree
(``pr``: the tree's first parent, the base of the PR's test merge) or
``--base``..``--head`` (``merge-group``).

``closed`` (the nightly run): no ignore names an issue or PR that is closed,
or a number that does not exist. Issues close outside PRs too, so this rule
sees the whole tree, and it is not a required check: an issue closed by hand
would otherwise stop every PR at once.

Attributes are found after comments and string literals are blanked out, so
`#[ignore]` written in either does not count, and one after `#[test]` on the
same line does. An issue is a reason's `#N`, or a link to an issue or PR of
the checked repository. Exit status: 0 passes, 1 found violations, 2 could
not read GitHub.

    python3 scripts/check_ignored_tests.py
    python3 scripts/check_ignored_tests.py --tree 1c05eca02^ closed --repo fraktor-io/fraktor-rs
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
from collections import Counter
from dataclasses import dataclass
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from bug_pr_mbt import group_pull_requests  # noqa: E402
from bug_pr_mbt_github import Indeterminate, connection_nodes, fetch_queue_entries, gh_graphql, parse_queue_ref  # noqa: E402
from ignored_tests_scan import DEFAULT_REPOSITORY, Ignore, scan_text  # noqa: E402
from retry_backoff import BackoffPolicy, BackoffSchedule  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
STATE_QUERY_CHUNK = 50
ATTEMPTS = 3

CLOSING_QUERY = """
query($owner: String!, $name: String!, $number: Int!, $after: String) {
  repository(owner: $owner, name: $name) {
    nameWithOwner
    pullRequest(number: $number) {
      closingIssuesReferences(first: 100, after: $after, excludeUserLinked: false) {
        totalCount
        pageInfo { hasNextPage endCursor }
        nodes { number repository { nameWithOwner } }
      }
    }
  }
}
"""


@dataclass(frozen=True)
class Violation:
    ignore: Ignore
    message: str

    def render(self, annotate: bool) -> str:
        where = f"{self.ignore.path}:{self.ignore.line}"
        if annotate:
            return f"::error file={self.ignore.path},line={self.ignore.line}::{self.message}"
        return f"{where}: {self.message}"


def git(root: Path, *args: str) -> str:
    return subprocess.run(["git", "-C", str(root), *args], check=True, capture_output=True, text=True).stdout


def candidate_paths(root: Path, tree: str | None) -> list[str]:
    """Files with the word `ignore` anywhere, so an attribute split over lines is read too."""
    args = ["grep", "-l", "-w", "-e", "ignore", *([tree] if tree else ["--untracked"])]
    try:
        out = git(root, *args, "--", "*.rs")
    except subprocess.CalledProcessError as error:
        if error.returncode == 1:
            return []
        raise
    paths = [line for line in out.splitlines() if line]
    return [path.split(":", 1)[1] for path in paths] if tree else paths


def scan(root: Path, tree: str | None = None) -> list[Ignore]:
    found = []
    for path in candidate_paths(root, tree):
        text = git(root, "show", f"{tree}:{path}") if tree else (root / path).read_text(encoding="utf-8")
        found += scan_text(path, text)
    return found


def missing_reasons(ignores: list[Ignore]) -> list[Violation]:
    return [
        Violation(ignore, '#[ignore] に理由が無い。`#[ignore = "<外す理由。issue なら #N>"]` と書く')
        for ignore in ignores
        if ignore.reason is None or not ignore.reason.strip()
    ]


def cited(ignores: list[Ignore], repository: str, issues: set[int], message: str) -> list[Violation]:
    return [
        Violation(ignore, message.format(issue=issue))
        for ignore in ignores
        for issue in ignore.issues(repository)
        if issue in issues
    ]


def retried(call, *args, sleep=time.sleep):
    schedule = BackoffSchedule(BackoffPolicy(initial_delay=10.0, max_delay=40.0, multiplier=2.0, max_attempts=ATTEMPTS))
    while True:
        try:
            return call(*args)
        except Indeterminate:
            delay = schedule.next_delay()
            if delay is None:
                raise
            sleep(delay)


def fetch_closing_issues(graphql, repository: str, number: int) -> set[int]:
    owner, name = repository.split("/", 1)
    nodes, after = [], None
    while True:
        data = graphql(CLOSING_QUERY, {"owner": owner, "name": name, "number": number, "after": after})
        pull_request = data["repository"]["pullRequest"]
        if pull_request is None:
            raise Indeterminate(f"PR #{number} を取得できない")
        closing = pull_request["closingIssuesReferences"]
        nodes += connection_nodes(closing, "closingIssuesReferences")
        if not closing["pageInfo"]["hasNextPage"]:
            break
        after = closing["pageInfo"]["endCursor"]
    if len(nodes) != closing["totalCount"]:
        raise Indeterminate(f"PR #{number} の close 先が {closing['totalCount']} 件中 {len(nodes)} 件しか取れない")
    own = data["repository"]["nameWithOwner"].lower()
    return {issue["number"] for issue in nodes if issue["repository"]["nameWithOwner"].lower() == own}


def pull_request_closing(graphql, repository: str, number: int) -> set[int]:
    return retried(fetch_closing_issues, graphql, repository, number)


def merge_group_closing(root: Path, graphql, repository: str, base: str, head: str, head_ref: str) -> set[int]:
    branch, last_number = parse_queue_ref(head_ref)
    entries = retried(fetch_queue_entries, graphql, repository, branch)
    issues = set()
    for number, _parent, _commit in group_pull_requests(str(root), entries, base, head, last_number):
        issues |= pull_request_closing(graphql, repository, number)
    return issues


def changed_paths(root: Path, base: str, head: str | None) -> list[str]:
    """The `.rs` files the change from `base` to `head` adds or modifies.

    Without `head` the change runs to the working tree the scan reads, with
    its untracked files, so the two see the same files.
    """
    try:
        paths = git(
            root,
            "diff",
            "--name-only",
            "--diff-filter=AMR",
            "--no-renames",
            base,
            *([head] if head else []),
            "--",
            "*.rs",
        )
        untracked = "" if head else git(root, "ls-files", "--others", "--exclude-standard", "--", "*.rs")
    except subprocess.CalledProcessError as error:
        raise Indeterminate(
            f"{base}..{head or '作業ツリー'} の差分を読めない: {error.stderr.strip() if error.stderr else error}"
        ) from error
    return sorted(set(paths.splitlines()) | set(untracked.splitlines()))


def base_ignores(root: Path, base: str, path: str) -> list[Ignore]:
    try:
        return scan_text(path, git(root, "show", f"{base}:{path}"))
    except subprocess.CalledProcessError:
        return []


def new_ignores(ignores: list[Ignore], root: Path, base: str, head: str | None) -> list[Ignore]:
    """The ignores of the changed files that `base` did not have.

    An ignore is its reason and whether a `cfg_attr` applies it. One moved,
    reformatted or with comments added beside it is the same ignore; one
    with a new reason, or turned from conditional to unconditional, is new.
    """
    found = []
    for path in changed_paths(root, base, head):
        before = Counter(ignore.key() for ignore in base_ignores(root, base, path))
        for ignore in (ignore for ignore in ignores if ignore.path == path):
            if before[ignore.key()]:
                before[ignore.key()] -= 1
            else:
                found.append(ignore)
    return found


def closed_in_change(ignores: list[Ignore], repository: str, graphql_response) -> list[Violation]:
    numbers = {issue for ignore in ignores for issue in ignore.issues(repository)}
    if not numbers:
        return []
    return closed_references(ignores, repository, issue_states(graphql_response, repository, numbers))


def gh_graphql_response(query, variables):
    """Return the whole GraphQL response: a number with no issue or PR is a NOT_FOUND error beside the data."""
    command = ["gh", "api", "graphql", "-f", f"query={query}"]
    for key, value in variables.items():
        command += ["-f", f"{key}={value}"]
    result = subprocess.run(command, capture_output=True, text=True)
    try:
        return json.loads(result.stdout)
    except json.JSONDecodeError as error:
        raise Indeterminate(f"GraphQL の応答を読めない: {result.stderr.strip() or error}") from error


def states_of_chunk(graphql_response, owner: str, name: str, chunk: list[int]) -> dict[int, str | None]:
    fields = " ".join(
        f"n{number}: issueOrPullRequest(number: {number}) {{ ... on Issue {{ state }} ... on PullRequest {{ state }} }}"
        for number in chunk
    )
    query = f"query($owner: String!, $name: String!) {{ repository(owner: $owner, name: $name) {{ {fields} }} }}"
    response = graphql_response(query, {"owner": owner, "name": name})
    errors = [error for error in response.get("errors") or [] if error.get("type") != "NOT_FOUND"]
    repository = (response.get("data") or {}).get("repository")
    if errors or repository is None:
        raise Indeterminate(f"GraphQL のエラー: {errors or response}")
    return {number: (repository.get(f"n{number}") or {}).get("state") for number in chunk}


def issue_states(graphql_response, repository: str, numbers: set[int]) -> dict[int, str | None]:
    owner, name = repository.split("/", 1)
    ordered = sorted(numbers)
    states: dict[int, str | None] = {}
    for index in range(0, len(ordered), STATE_QUERY_CHUNK):
        states |= retried(states_of_chunk, graphql_response, owner, name, ordered[index : index + STATE_QUERY_CHUNK])
    return states


def closed_references(ignores: list[Ignore], repository: str, states: dict[int, str | None]) -> list[Violation]:
    violations = []
    for ignore in ignores:
        for issue in ignore.issues(repository):
            state = states.get(issue)
            if state is None:
                violations.append(Violation(ignore, f"#{issue} は issue にも PR にも無い。理由の番号を直す"))
            elif state != "OPEN":
                violations.append(
                    Violation(
                        ignore,
                        f"#{issue} は閉じている（{state}）。試験が通るなら #[ignore] を外し、まだ落ちるなら開いている issue を名指しする",
                    )
                )
    return violations


def main(argv: list[str] | None = None, graphql=gh_graphql, graphql_response=gh_graphql_response) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--root", type=Path, default=ROOT)
    parser.add_argument("--tree", help="read the files of this commit instead of the working tree")
    parser.add_argument("--annotate", action="store_true", help="print GitHub Actions error annotations")
    commands = parser.add_subparsers(dest="command")
    commands.add_parser("offline")
    pr = commands.add_parser("pr")
    pr.add_argument("--repo", required=True)
    pr.add_argument("--number", type=int, required=True)
    pr.add_argument(
        "--diff-base", help="the commit the change is read from (default: the first parent of the checked tree)"
    )
    group = commands.add_parser("merge-group")
    group.add_argument("--repo", required=True)
    group.add_argument("--base", required=True)
    group.add_argument("--head", required=True)
    group.add_argument("--head-ref", required=True)
    closed = commands.add_parser("closed")
    closed.add_argument("--repo", required=True)
    args = parser.parse_args(argv)

    ignores = scan(args.root, args.tree)
    violations = missing_reasons(ignores)
    try:
        if args.command == "pr":
            issues = pull_request_closing(graphql, args.repo, args.number)
            violations += cited(
                ignores,
                args.repo,
                issues,
                f"この PR（#{args.number}）が閉じる #{{issue}} を理由にしている。直したなら #[ignore] を外す",
            )
            base = args.diff_base or f"{args.tree or 'HEAD'}^1"
            violations += closed_in_change(
                new_ignores(ignores, args.root, base, args.tree), args.repo, graphql_response
            )
        elif args.command == "merge-group":
            issues = merge_group_closing(args.root, graphql, args.repo, args.base, args.head, args.head_ref)
            violations += cited(
                ignores,
                args.repo,
                issues,
                "このマージグループの PR が閉じる #{issue} を理由にしている。直したなら #[ignore] を外す",
            )
            violations += closed_in_change(
                new_ignores(ignores, args.root, args.base, args.head), args.repo, graphql_response
            )
        elif args.command == "closed":
            numbers = {issue for ignore in ignores for issue in ignore.issues(args.repo)}
            violations += closed_references(ignores, args.repo, issue_states(graphql_response, args.repo, numbers))
    except Indeterminate as error:
        print(f"GitHub を読めない: {error}", file=sys.stderr)
        return 2

    for violation in violations:
        print(violation.render(args.annotate))
    cited_count = sum(1 for ignore in ignores if ignore.issues(getattr(args, "repo", DEFAULT_REPOSITORY)))
    print(f"ignored tests: {len(ignores)} found, {cited_count} name an issue, {len(violations)} violation(s)")
    return 1 if violations else 0


if __name__ == "__main__":
    sys.exit(main())
