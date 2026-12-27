#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Read a PR's body, closing bug issues and merge queue entries from GitHub (#924).

Every read is paginated to the end and checked against `totalCount`; a short
read, a GraphQL error or a change between pages raises Indeterminate.
"""

import json
import re
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import mbt_registry  # noqa: E402

BUG_LABEL = "bug"

PR_QUERY = """
query($owner: String!, $name: String!, $number: Int!, $after: String) {
  repository(owner: $owner, name: $name) {
    nameWithOwner
    defaultBranchRef { name }
    pullRequest(number: $number) {
      number
      body
      createdAt
      baseRefName
      headRefOid
      closingIssuesReferences(first: 50, after: $after, excludeUserLinked: true) {
        totalCount
        pageInfo { hasNextPage endCursor }
        nodes {
          number
          repository { nameWithOwner }
          labels(first: 100) { totalCount nodes { name } }
        }
      }
    }
  }
}
"""

LABELS_QUERY = """
query($owner: String!, $name: String!, $number: Int!) {
  repository(owner: $owner, name: $name) {
    pullRequest(number: $number) {
      labels(first: 100) { totalCount nodes { name } }
    }
  }
}
"""

QUEUE_QUERY = """
query($owner: String!, $name: String!, $branch: String!, $after: String) {
  repository(owner: $owner, name: $name) {
    mergeQueue(branch: $branch) {
      entries(first: 100, after: $after) {
        totalCount
        pageInfo { hasNextPage endCursor }
        nodes {
          state
          baseCommit { oid }
          headCommit { oid }
          pullRequest {
            number
            commits { totalCount }
          }
        }
      }
    }
  }
}
"""

# GitHub builds no headCommit for an entry in these states, so the entry is in no merge group.
_SKIPPABLE_NULL_HEAD_STATES = frozenset({"UNMERGEABLE", "QUEUED"})


class Indeterminate(Exception):
    """The inputs could not be read completely, so no verdict is given."""


def gh_graphql(query, variables):
    command = ["gh", "api", "graphql", "-f", f"query={query}"]
    for key, value in variables.items():
        if value is not None:
            command += ["-F" if isinstance(value, int) else "-f", f"{key}={value}"]
    result = subprocess.run(command, capture_output=True, text=True)
    try:
        response = json.loads(result.stdout)
    except json.JSONDecodeError as error:
        raise Indeterminate(f"GraphQL の応答を読めない: {result.stderr.strip() or error}") from error
    if result.returncode != 0 or response.get("errors"):
        raise Indeterminate(f"GraphQL のエラー: {response.get('errors') or result.stderr.strip()}")
    return response["data"]


def connection_nodes(connection, what):
    if connection is None:
        raise Indeterminate(f"{what} を取得できない")
    return connection["nodes"]


@dataclass(frozen=True)
class PullRequestFacts:
    number: int
    body: str
    head: str
    targets_default_branch: bool
    bug_issues: tuple
    created_at: str | None = None


def fetch_pull_request(graphql, repository, number):
    owner, name = repository.split("/", 1)
    nodes, after, first = [], None, None
    while True:
        data = graphql(PR_QUERY, {"owner": owner, "name": name, "number": number, "after": after})
        pull_request = data["repository"]["pullRequest"]
        if pull_request is None:
            raise Indeterminate(f"PR #{number} を取得できない")
        first = first or (data["repository"], pull_request)
        if pull_request["headRefOid"] != first[1]["headRefOid"] or pull_request["body"] != first[1]["body"]:
            raise Indeterminate(f"PR #{number} の head か本文が取得の途中で変わった")
        closing = pull_request["closingIssuesReferences"]
        nodes += connection_nodes(closing, "closingIssuesReferences")
        if not closing["pageInfo"]["hasNextPage"]:
            break
        after = closing["pageInfo"]["endCursor"]
    if len(nodes) != closing["totalCount"]:
        raise Indeterminate(f"PR #{number} の close 先が {closing['totalCount']} 件中 {len(nodes)} 件しか取れない")
    repository_data, pull_request = first
    bug_issues = []
    for issue in nodes:
        labels = connection_nodes(issue["labels"], f"#{issue['number']} のラベル")
        if len(labels) != issue["labels"]["totalCount"]:
            raise Indeterminate(f"#{issue['number']} のラベルを全件取れない")
        if issue["repository"]["nameWithOwner"] == repository_data["nameWithOwner"] and any(
            label["name"] == BUG_LABEL for label in labels
        ):
            bug_issues.append(issue["number"])
    default_branch = (repository_data.get("defaultBranchRef") or {}).get("name")
    return PullRequestFacts(
        number=pull_request["number"],
        body=pull_request["body"] or "",
        head=pull_request["headRefOid"],
        targets_default_branch=default_branch is not None and pull_request["baseRefName"] == default_branch,
        bug_issues=tuple(sorted(set(bug_issues))),
        created_at=pull_request.get("createdAt"),
    )


def fetch_pull_request_labels(graphql, repository, number):
    """Return the label names of PR `number` as they are now, not as the event that started the run saw them."""
    owner, name = repository.split("/", 1)
    pull_request = graphql(LABELS_QUERY, {"owner": owner, "name": name, "number": number})["repository"]["pullRequest"]
    if pull_request is None:
        raise Indeterminate(f"PR #{number} を取得できない")
    labels = connection_nodes(pull_request["labels"], f"PR #{number} のラベル")
    if len(labels) != pull_request["labels"]["totalCount"]:
        raise Indeterminate(f"PR #{number} のラベルを全件取れない")
    return frozenset(label["name"] for label in labels)


def fetch_queue_entries(graphql, repository, branch):
    owner, name = repository.split("/", 1)
    nodes, after = [], None
    while True:
        queue = graphql(QUEUE_QUERY, {"owner": owner, "name": name, "branch": branch, "after": after})["repository"][
            "mergeQueue"
        ]
        entries = connection_nodes(None if queue is None else queue["entries"], "マージキュー")
        nodes += entries
        if not queue["entries"]["pageInfo"]["hasNextPage"]:
            break
        after = queue["entries"]["pageInfo"]["endCursor"]
    if len(nodes) != queue["entries"]["totalCount"]:
        raise Indeterminate("マージキューの項目を全件取れない")
    return nodes


def parse_queue_ref(head_ref):
    """Return the base branch and PR number in `refs/heads/gh-readonly-queue/<branch>/pr-<N>-<sha>`."""
    match = re.fullmatch(r"refs/heads/gh-readonly-queue/(.+)/pr-(\d+)-[0-9a-f]+", head_ref or "")
    if match is None:
        raise Indeterminate(f"マージキューの ref を読めない: {head_ref}")
    return match[1], int(match[2])


def git(root, *args):
    result = subprocess.run(["git", "-C", str(root), *args], capture_output=True, text=True)
    if result.returncode != 0:
        raise Indeterminate(f"git {' '.join(args)}: {result.stderr.strip()}")
    return result.stdout


@dataclass(frozen=True)
class Snapshot:
    root: Path
    commit: str

    def read(self, path):
        listed = git(self.root, "ls-tree", self.commit, "--", path).split()
        if len(listed) < 2 or listed[1] != "blob":
            return None
        return git(self.root, "show", f"{self.commit}:{path}")

    def names(self, directory):
        return mbt_registry.json_blob_names(git(self.root, "ls-tree", "-z", self.commit, "--", f"{directory}/"))


def renamed_paths(base, head):
    """Map each path that base..head renames to its path in base."""
    fields = git(head.root, "diff", "--name-status", "-M", "-z", base.commit, head.commit).split("\0")
    renames, index = {}, 0
    while index + 1 < len(fields):
        if fields[index].startswith("R"):
            renames[fields[index + 2]] = fields[index + 1]
            index += 3
        else:
            index += 2
    return renames


def commit_id(root, ref):
    return git(root, "rev-parse", "--verify", "--end-of-options", f"{ref}^{{commit}}").strip()


def linear_commits(root, base_sha, head_sha):
    """Return the linear single-parent commits of `base_sha..head_sha` in chronological order."""
    lines = git(root, "rev-list", "--first-parent", "--reverse", "--parents", f"{base_sha}..{head_sha}").splitlines()
    if not lines:
        raise Indeterminate(f"{base_sha}..{head_sha} にコミットがない")
    commits = []
    expected_parent = base_sha
    for line in lines:
        parts = line.split()
        commit, parents = parts[0], parts[1:]
        if len(parents) != 1:
            raise Indeterminate(f"{commit} は線形コミットではない（親が {len(parents)} 件）")
        if parents[0] != expected_parent:
            raise Indeterminate(f"{commit} の親が {expected_parent} ではない")
        commits.append(commit)
        expected_parent = commit
    if commits[-1] != head_sha:
        raise Indeterminate(f"{base_sha}..{head_sha} の末尾が {head_sha} ではない")
    return commits


@dataclass(frozen=True)
class _QueueRange:
    base: str
    head: str
    base_sha: str
    commit_index: dict


def _queue_start_index(entries, queue_range):
    seen_heads, seen_prs, base_entry_index = set(), set(), None
    for entry_index, entry in enumerate(entries):
        head_oid = (entry.get("headCommit") or {}).get("oid")
        pr_number = (entry.get("pullRequest") or {}).get("number")
        if head_oid is not None:
            if head_oid in seen_heads:
                raise Indeterminate(f"マージキューの項目に重複した headCommit {head_oid} がある")
            seen_heads.add(head_oid)
            if head_oid == queue_range.base_sha:
                base_entry_index = entry_index
        if pr_number is not None:
            if pr_number in seen_prs:
                raise Indeterminate(f"マージキューの項目に重複した PR #{pr_number} がある")
            seen_prs.add(pr_number)
    # Stacked merge-queue entry: GitHub may set base_sha to an earlier queued PR's headCommit.
    start_index = 0 if base_entry_index is None else base_entry_index + 1
    for prior in entries[:start_index]:
        prior_oid = (prior.get("headCommit") or {}).get("oid")
        if prior_oid in queue_range.commit_index:
            prior_pr = (prior.get("pullRequest") or {}).get("number")
            raise Indeterminate(
                f"マージキューの項目 PR #{prior_pr} ({prior_oid}) の順序が {queue_range.base}..{queue_range.head} と合わない"
            )
    return start_index


def _parse_queue_entry(entry, queue_range, prev_index, prev_boundary, has_group):
    base_oid = (entry.get("baseCommit") or {}).get("oid")
    head_oid = (entry.get("headCommit") or {}).get("oid")
    pr_data = entry.get("pullRequest") or {}
    pr_number = pr_data.get("number")
    commit_count = (pr_data.get("commits") or {}).get("totalCount")
    if not head_oid or pr_number is None:
        raise Indeterminate("マージキューの項目に headCommit または pullRequest.number がない")
    if not base_oid:
        raise Indeterminate(f"マージキューの項目 PR #{pr_number} に baseCommit がない")
    if type(commit_count) is not int or commit_count <= 0:
        raise Indeterminate(f"マージキューの項目 PR #{pr_number} の commits.totalCount が不正（{commit_count!r}）")
    index = queue_range.commit_index.get(head_oid)
    if index is None:
        raise Indeterminate(
            f"マージキューの項目 PR #{pr_number} の headCommit {head_oid} が {queue_range.base}..{queue_range.head} にない"
        )
    if index <= prev_index:
        raise Indeterminate(
            f"マージキューの項目 PR #{pr_number} ({head_oid}) の順序が {queue_range.base}..{queue_range.head} と合わない"
        )
    allowed_bases = (prev_boundary, queue_range.base_sha) if has_group else (queue_range.base_sha,)
    if base_oid not in allowed_bases:
        raise Indeterminate(
            f"マージキューの項目 PR #{pr_number} の baseCommit {base_oid} が期待する境界 {prev_boundary} と合わない"
        )
    span_len = index - prev_index
    if span_len > commit_count:
        raise Indeterminate(
            f"マージキューの項目 PR #{pr_number} の差分コミット数（{span_len}）が PR のコミット数（{commit_count}）を超える"
        )
    return pr_number, head_oid, index


def _is_unsynthesized(entry):
    head_oid = (entry.get("headCommit") or {}).get("oid")
    pr_number = (entry.get("pullRequest") or {}).get("number")
    return head_oid is None and pr_number is not None and entry.get("state") in _SKIPPABLE_NULL_HEAD_STATES


def group_pull_requests(root, entries, base, head, last_number):
    """Map each queued PR of the merge group to its linear commit span `(pr_number, prev_boundary, head_commit)`."""
    base_sha = commit_id(root, base)
    head_sha = commit_id(root, head)
    commits = linear_commits(root, base_sha, head_sha)
    commit_index = {commit: index for index, commit in enumerate(commits)}
    queue_range = _QueueRange(base, head, base_sha, commit_index)
    start_index = _queue_start_index(entries, queue_range)

    group, prev_boundary, prev_index, reached_head_at = [], base_sha, -1, None
    for entry_index, entry in enumerate(entries[start_index:], start=start_index):
        if _is_unsynthesized(entry):
            continue
        pr_number, head_oid, index = _parse_queue_entry(entry, queue_range, prev_index, prev_boundary, bool(group))
        group.append((pr_number, prev_boundary, head_oid))
        prev_boundary, prev_index = head_oid, index
        if head_oid == head_sha:
            reached_head_at = entry_index
            break

    if reached_head_at is None or prev_boundary != head_sha:
        raise Indeterminate(f"マージキューの項目に {head_sha} がない")

    for later in entries[reached_head_at + 1 :]:
        later_oid = (later.get("headCommit") or {}).get("oid")
        if later_oid in commit_index:
            later_pr = (later.get("pullRequest") or {}).get("number")
            raise Indeterminate(f"マージキューの項目 PR #{later_pr} ({later_oid}) の順序が {base}..{head} と合わない")

    if group[-1][0] != last_number:
        raise Indeterminate(f"ref の PR #{last_number} とグループの最後の PR #{group[-1][0]} が合わない")
    return group
