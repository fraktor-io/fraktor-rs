#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Read a PR's body, closing bug issues and merge queue entries from GitHub (#924).

Every read is paginated to the end and checked against `totalCount`; a short
read, a GraphQL error or a change between pages raises Indeterminate.
"""

import json
import re
import subprocess
from dataclasses import dataclass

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
          headCommit { oid }
          pullRequest { number }
        }
      }
    }
  }
}
"""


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
