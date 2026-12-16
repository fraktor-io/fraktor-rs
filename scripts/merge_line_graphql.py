# SPDX-License-Identifier: Apache-2.0
"""Read merge-line PR snapshots and complete check connections from GitHub."""

from __future__ import annotations

import json
from collections.abc import Callable

Runner = Callable[[list[str]], str]


THREAD_FIELDS = (
    "reviewThreads(first:100,after:$cursor){totalCount pageInfo{hasNextPage endCursor} nodes{id isResolved}}"
)

CHECK_FIELDS = """ commits(last:1){nodes{commit{oid committedDate statusCheckRollup{
 contexts(first:100,after:$cursor){totalCount pageInfo{hasNextPage endCursor} nodes{__typename
  ... on CheckRun{id name status conclusion startedAt completedAt databaseId title checkSuite{createdAt}}
  ... on StatusContext{id context state createdAt description creator{login}}}}}}}}"""

LIST_QUERY = """query($owner:String!,$name:String!,$cursor:String){repository(owner:$owner,name:$name){
 pullRequests(states:OPEN,baseRefName:"main",first:100,after:$cursor,orderBy:{field:CREATED_AT,direction:ASC}){
  pageInfo{hasNextPage endCursor} nodes{number headRefOid isDraft isCrossRepository isInMergeQueue}}}}"""

PR_FIELDS = (
    """id number headRefOid createdAt additions deletions mergeable mergeStateStatus isInMergeQueue
 autoMergeRequest{enabledAt}
 ready:timelineItems(last:1,itemTypes:[READY_FOR_REVIEW_EVENT]){nodes{... on ReadyForReviewEvent{createdAt}}}
 lastForcePush:timelineItems(last:1,itemTypes:[HEAD_REF_FORCE_PUSHED_EVENT]){nodes{... on HeadRefForcePushedEvent{createdAt}}}
 reviews(last:100){nodes{author{login} commit{oid} submittedAt}}
 labels(first:100){totalCount nodes{name}}
 timelineItems(last:100,itemTypes:[REMOVED_FROM_MERGE_QUEUE_EVENT,HEAD_REF_FORCE_PUSHED_EVENT,PULL_REQUEST_COMMIT]){nodes{
  __typename ... on RemovedFromMergeQueueEvent{createdAt reason} ... on HeadRefForcePushedEvent{afterCommit{oid}}
  ... on PullRequestCommit{commit{oid}}}}
"""
    + THREAD_FIELDS
    + CHECK_FIELDS
)


def graphql(run: Runner, query: str, **variables: str) -> dict:
    args = ["api", "graphql", "-f", f"query={query}"]
    for key, value in variables.items():
        args += ["-f", f"{key}={value}"]
    response = json.loads(run(args))
    if response.get("errors") or not isinstance(response.get("data"), dict):
        raise RuntimeError("incomplete GraphQL response")
    return response["data"]


def list_open(run: Runner, owner: str, name: str) -> list[dict]:
    """Every open PR to main, all pages."""
    nodes, cursor = [], None
    while True:
        variables = {"owner": owner, "name": name} | ({"cursor": cursor} if cursor else {})
        page = graphql(run, LIST_QUERY, **variables)["repository"]["pullRequests"]
        nodes += page["nodes"]
        if not page["pageInfo"]["hasNextPage"]:
            return nodes
        cursor = page["pageInfo"]["endCursor"]


def _connection(pr: dict, number: int, head: str, fields: str) -> dict:
    if not head or pr.get("number") != number or pr.get("headRefOid") != head:
        raise RuntimeError(f"#{number} head changed while reading pages")
    if fields == THREAD_FIELDS:
        page = pr.get("reviewThreads")
    else:
        commits = (pr.get("commits") or {}).get("nodes") or []
        commit = commits[0]["commit"] if len(commits) == 1 else {}
        if commit.get("oid") != head:
            raise RuntimeError(f"#{number} commit changed while reading checks")
        page = (commit.get("statusCheckRollup") or {}).get("contexts")
    if not page or type(page.get("totalCount")) is not int or not isinstance(page.get("nodes"), list):
        raise RuntimeError(f"#{number} incomplete connection")
    return page


def _collect(first: dict, fetch: Callable[[str], dict], label: str) -> None:
    """Combine pages only if the reported total, identities and continuation flags agree."""
    page = first
    total = first["totalCount"]
    nodes, ids, cursors = [], set(), set()
    while True:
        info = page.get("pageInfo") or {}
        more = info.get("hasNextPage")
        if page["totalCount"] != total or type(more) is not bool or (total and not page["nodes"]):
            raise RuntimeError(f"{label} inconsistent page")
        for node in page["nodes"]:
            key = node.get("id") if isinstance(node, dict) else None
            if not isinstance(key, str) or not key or key in ids:
                raise RuntimeError(f"{label} missing or repeated identity")
            ids.add(key)
            nodes.append(node)
        if len(nodes) > total or more != (len(nodes) < total):
            raise RuntimeError(f"{label} expected {total}, read {len(nodes)}")
        if not more:
            first.update(nodes=nodes, pageInfo=info)
            return
        cursor = info.get("endCursor")
        if not isinstance(cursor, str) or not cursor or cursor in cursors:
            raise RuntimeError(f"{label} missing or repeated cursor")
        cursors.add(cursor)
        page = fetch(cursor)


def _details(run: Runner, owner: str, name: str, fields: str, cursor: str | None = None) -> dict:
    query = f"query($owner:String!,$name:String!,$cursor:String){{repository(owner:$owner,name:$name){{{fields}}}}}"
    variables = {"cursor": cursor} if cursor else {}
    return graphql(run, query, owner=owner, name=name, **variables)["repository"]


def _complete(run: Runner, repo: str, pr: dict, number: int, head: str, fields: str) -> None:
    owner, name = repo.split("/")
    selection = f"pullRequest(number:{number}){{number headRefOid {fields}}}"

    def fetch(cursor: str | None) -> dict:
        raw = _details(run, owner, name, selection, cursor)
        return _connection(raw.get("pullRequest") or {}, number, head, fields)

    first = _connection(pr, number, head, fields)
    kind = "review threads" if fields == THREAD_FIELDS else "check contexts"
    paged = first["totalCount"] > len(first["nodes"])
    _collect(first, fetch, f"#{number} {kind}")
    if fields != THREAD_FIELDS:
        return
    states = _resolutions(first, number)
    if paged and all(states.values()):
        # One extra traversal (one request per page) narrows the race but cannot give an atomic snapshot.
        fresh = fetch(None)
        _collect(fresh, fetch, f"#{number} {kind}")
        if fresh["totalCount"] != first["totalCount"] or _resolutions(fresh, number) != states:
            raise RuntimeError(f"#{number} review threads changed during pagination")


def _resolutions(page: dict, number: int) -> dict[str, bool]:
    if any(type(node.get("isResolved")) is not bool for node in page["nodes"]):
        raise RuntimeError(f"#{number} unknown thread resolution")
    return {node["id"]: node["isResolved"] for node in page["nodes"]}


def read_details(run: Runner, repo: str, heads: dict[int, str]) -> dict:
    fields = " ".join(f"p{n}:pullRequest(number:{n}){{{PR_FIELDS}}}" for n in heads)
    owner, name = repo.split("/")
    raw = _details(run, owner, name, fields)
    for n, head in heads.items():
        pr = raw.get(f"p{n}") or {}
        _complete(run, repo, pr, n, head, CHECK_FIELDS)
        _complete(run, repo, pr, n, head, THREAD_FIELDS)
    return raw
