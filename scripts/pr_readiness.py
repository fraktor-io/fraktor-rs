#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Reconcile one commit status per SHA and one summary row per open PR to main."""

from __future__ import annotations

import hashlib
import json
import os
import re
import subprocess
from collections import defaultdict
from dataclasses import dataclass

CONTEXT = "PR readiness"
FIELDS = """number state headRefOid baseRefName baseRef{target{oid}} mergeable
 reviewThreads(first:100,after:$cursor){totalCount pageInfo{hasNextPage endCursor} nodes{id isResolved}}
 commits(last:1){nodes{commit{oid status{contexts{context state description}}}}}"""
READ_ERRORS = (AttributeError, KeyError, ValueError, TypeError, IndexError, subprocess.SubprocessError)
UNKNOWN = ("error", "Readiness unknown, unresolved count unavailable")


@dataclass(frozen=True)
class View:
    head: str
    base: str
    result: tuple[str, str]
    published: tuple[str, str] | None = None


def gh(*args):
    return json.loads(subprocess.check_output(["gh", "api", *args], text=True, timeout=30))


def oid(value):
    if not isinstance(value, str) or not re.fullmatch("[a-f0-9]{40}", value):
        raise ValueError("Invalid Git object ID")
    return value


def verdict(mergeable, count):
    if count is None:
        return "error", ("Merge conflict, " if mergeable == "CONFLICTING" else "") + "unresolved count unknown"
    reviews = f"{count} unresolved review thread" + ("" if count == 1 else "s")
    if mergeable == "CONFLICTING":
        return "failure", f"Merge conflict, {reviews}"
    if mergeable != "MERGEABLE":
        return "error", f"Mergeability unknown, {reviews}"
    return ("failure" if count else "success"), f"No conflict, {reviews}"


def page(repo, numbers, api, cursor=None):
    owner, name = repo.split("/")
    fields = " ".join(f"p{n}:pullRequest(number:{n}){{{FIELDS}}}" for n in numbers)
    query = ('query($owner:String!,$name:String!,$cursor:String){repository(owner:$owner,name:$name){'
             'main:ref(qualifiedName:"refs/heads/main"){target{oid}} ' + fields + '}}')
    extra = [] if cursor is None else ["-f", "cursor=" + cursor]
    response = api("graphql", "-f", "query=" + query, "-f", "owner=" + owner, "-f", "name=" + name, *extra)
    if response.get("errors"):
        raise ValueError("GraphQL returned errors")
    return response["data"]["repository"]


def checked_pull(data, number, head, base):
    pr = data[f"p{number}"]
    if pr["number"] != number or pr["state"] != "OPEN" or pr["baseRefName"] != "main":
        raise ValueError("Unexpected PR")
    if data["main"]["target"]["oid"] != base or pr["baseRef"]["target"]["oid"] != base:
        raise ValueError("Stale main")
    [node] = pr["commits"]["nodes"]
    if pr["headRefOid"] != head or node["commit"]["oid"] != head:
        raise ValueError("Stale PR head")
    return pr


def thread_states(pr, base, repo, api):
    total = pr["reviewThreads"]["totalCount"]
    if type(total) is not int or total < 0:
        raise ValueError("Invalid thread count")
    states = {}
    cursors = set()
    current = pr
    while True:
        threads = current["reviewThreads"]
        nodes = threads["nodes"]
        if type(threads["totalCount"]) is not int or threads["totalCount"] != total or not isinstance(nodes, list):
            raise ValueError("Inconsistent review pages")
        for thread in nodes:
            identity = thread["id"]
            if not isinstance(identity, str) or not identity or identity in states or type(thread["isResolved"]) is not bool:
                raise ValueError("Invalid or duplicate review thread")
            states[identity] = thread["isResolved"]
        info = threads["pageInfo"]
        if info["hasNextPage"] is False and len(states) == total:
            return states
        cursor = info["endCursor"]
        if info["hasNextPage"] is not True or not nodes or len(states) >= total:
            raise ValueError("Incomplete review pages")
        if not isinstance(cursor, str) or not cursor or cursor in cursors:
            raise ValueError("Invalid review cursor")
        cursors.add(cursor)
        data = page(repo, [pr["number"]], api, cursor)
        current = checked_pull(data, pr["number"], pr["headRefOid"], base)
        if current["mergeable"] != pr["mergeable"]:
            raise ValueError("Mergeability changed while paging")


def unresolved(pr, base, repo, api):
    states = thread_states(pr, base, repo, api)
    count = sum(not resolved for resolved in states.values())
    if count or pr.get("mergeable") != "MERGEABLE" or not pr["reviewThreads"]["pageInfo"]["hasNextPage"]:
        return count

    # A reopen on an earlier page can coincide with a resolution on a later one.
    data = page(repo, [pr["number"]], api)
    fresh = checked_pull(data, pr["number"], pr["headRefOid"], base)
    if fresh["mergeable"] != pr["mergeable"] or thread_states(fresh, base, repo, api) != states:
        raise ValueError("Review evidence changed between reads")
    return count


def snapshot(data, number, head, repo, api):
    try:
        base = oid(data["main"]["target"]["oid"])
        pr = checked_pull(data, number, head, base)
        status = pr["commits"]["nodes"][0]["commit"]["status"]
        contexts = [] if status is None else status["contexts"]
        previous = next(((c["state"].lower(), c["description"]) for c in contexts
                         if c["context"] == CONTEXT), None)
    except READ_ERRORS as error:
        print(f"#{number} incomplete snapshot: {error}")
        return View(head, "", UNKNOWN)
    try:
        count = unresolved(pr, base, repo, api)
    except READ_ERRORS as error:
        print(f"#{number} incomplete review: {error}")
        count = None
    return View(head, base, verdict(pr.get("mergeable"), count), previous)


def list_heads(repo, api):
    pages = api("--paginate", "--slurp", f"repos/{repo}/pulls?base=main&state=open&per_page=100")
    if not isinstance(pages, list) or not pages or not all(isinstance(page, list) for page in pages):
        raise ValueError("Incomplete PR listing")
    heads = {}
    for listing in pages:
        for pr in listing:
            number = int(pr["number"])
            if number in heads:
                raise ValueError("PR listing changed during pagination")
            heads[number] = oid(pr["head"]["sha"])
    return heads, len(pages) > 1 or len(heads) == 100


def confirmed_heads(repo, api):
    heads, paged = list_heads(repo, api)
    if not paged:
        return heads

    # Closing a PR on an earlier offset page can skip a later PR without a duplicate.
    for _ in range(2):
        fresh, _paged = list_heads(repo, api)
        if fresh == heads:
            return fresh
        heads = fresh
    raise RuntimeError("Open PR listing did not stabilize")


def collect(repo, api):
    heads = confirmed_heads(repo, api)
    views = defaultdict(dict)
    numbers = sorted(heads)
    for start in range(0, len(numbers), 20):
        batch = numbers[start:start + 20]
        try:
            data = page(repo, batch, api)
        except READ_ERRORS as error:
            print(f"Failed to read PRs: {error}")
            data = {}
        for number in batch:
            head = heads[number]
            views[head][number] = snapshot(data, number, head, repo, api)
    return views


def aggregate(group):
    if len({v.base for v in group.values()}) != 1:
        return UNKNOWN
    priority = {"error": 0, "failure": 1, "success": 2}
    rows = sorted((priority[v.result[0]], n, v.result) for n, v in group.items())
    _, number, (state, reason) = rows[0]
    description = f"#{number} {reason}"
    if len(rows) > 1:
        details = " | ".join(f"#{n} {message}" for _, n, (_, message) in rows)
        if len(details) <= 140:
            description = details
        else:
            fingerprint = hashlib.sha256(json.dumps(rows).encode()).hexdigest()[:12]
            description += f" ({len(rows)} PRs, {fingerprint})"
    return state, description


def publish(repo, head, result, api):
    state, description = result
    target = f"https://github.com/{repo}/actions/runs/{os.environ.get('GITHUB_RUN_ID', '')}"
    api(f"repos/{repo}/statuses/{head}", "-f", "context=" + CONTEXT,
        "-f", "state=" + state, "-f", "description=" + description, "-f", "target_url=" + target)


def changes(groups, written):
    pending = {}
    for head, group in groups.items():
        result = aggregate(group)
        if head in written:
            if result != written[head]:
                pending[head] = result
        elif any(v.published != result for v in group.values()):
            pending[head] = result
    return pending


def reconcile(repo, api, summary):
    groups = collect(repo, api)
    written = {}
    failed = set()
    if changes(groups, written):
        # Re-list membership before publishing. A PR can close or move to a
        # different SHA while another PR still points to its old commit.
        groups = collect(repo, api)
        for attempt in range(4):
            pending = changes(groups, written)
            if not pending.keys() - failed:
                break
            for head, result in pending.items():
                if head in failed:
                    continue
                try:
                    result = UNKNOWN if attempt == 3 else result
                    publish(repo, head, result, api)
                    written[head] = result
                except READ_ERRORS as error:
                    print(f"{head} status write failed: {error}")
                    failed.add(head)
            if attempt < 3:
                groups = collect(repo, api)
    print("## PR readiness", file=summary)
    for head, group in groups.items():
        for number, view in group.items():
            print(f"- #{number} `{head}` {view.result[0]} / {view.result[1]}", file=summary)
    if failed:
        raise RuntimeError(f"Failed to publish PR readiness for {sorted(failed)}")


if __name__ == "__main__":
    with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as output:
        reconcile(os.environ["GITHUB_REPOSITORY"], gh, output)
