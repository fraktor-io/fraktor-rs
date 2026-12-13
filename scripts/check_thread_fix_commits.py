#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Fail when a resolved review thread claims a fix that was not pushed before the tested PR head (#1340).

A reply that claims a fix starts with a fix word (English: Fixed, Resolved,
Addressed, Updated, Implemented, Applied; or legacy Japanese equivalents) and
cites the fixing commit: "Fixed in 1f667e72d." A reply that only explains (no
change, split into another issue) starts with an explanation word instead
(Acknowledged, Confirmed, Verified, Explained, Kept as-is, No change, Out of
scope, Deferred, or legacy Japanese "確認しました"). If a thread is resolved
before the fix is pushed, the merge queue squashes the old head and the fix
never reaches main (#1340, #1321).

In a resolved thread, every reply that starts with a fix word fails when
- a commit it cites is not in the history of the head: not an ancestor of the
  head, nor of a head that a force push leading to the head replaced, or
- it cites no commit, and it was written at or after --require-sha-since.

Which hexadecimal words a reply cites as the fix (#2021): every one in its
first sentence (up to the first "。" or line break), where the fix word and the
fixing commit go ("対応済み（256db6244）。"), and every one after it that names a
commit of this repository. A word after the first sentence that names no commit
of this repository is a hash of something else (a commit of another
repository, of Pekko, a digest) and is not read: #1948 was dropped from the
queue for "…v1.0.4（944163a4b…）" after its fix. A fix cited only after the
first sentence and never pushed anywhere is not read either, so the reply fails
for citing no fix.

The comment that opens a thread is the finding, not a reply, and is not read.
Replies written by a bot are not read either. A resolved thread with more
replies than one page (100) fails, since the rest is not read. An all-digit SHA counts as a citation
only when it names a commit.

A force push (a rebase or a squash of the branch) rewrites the SHA, so the
heads it replaced count as history. A commit that later commits of the PR
changed again still counts: the check asks whether the fix was pushed before
the head, not whether its lines survive.

Usage:
  python3 scripts/check_thread_fix_commits.py --repo OWNER/NAME --pr N [--head SHA] \
      [--fix-words REGEX] [--explain-word WORD] [--require-sha-since ISO8601]

After resolving threads, run the check locally before queueing the PR.
The --head option defaults to the current PR head.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime

ENGLISH_FIX_WORDS = r"(?<![0-9A-Za-z_-])(?:fixed|resolved|addressed|updated|implemented|applied)(?![0-9A-Za-z_-])"
JAPANESE_FIX_WORDS = "対応済み|対応しました|対処しました|修正済み|修正しました|直しました"
FIX_WORDS = f"{ENGLISH_FIX_WORDS}|{JAPANESE_FIX_WORDS}"
EXPLAIN_WORDS = (
    "Acknowledged",
    "Confirmed",
    "Verified",
    "Explained",
    "Kept as-is",
    "No change",
    "Out of scope",
    "Deferred",
)
EXPLAIN_WORD = "Acknowledged"
REQUIRE_SHA_SINCE = "2026-12-07T00:00:00Z"

SHA = re.compile(r"(?<![0-9A-Za-z])(?=[0-9]*[a-f])[0-9a-f]{7,40}(?![0-9A-Za-z])")
DIGITS = re.compile(r"(?<![0-9A-Za-z])[0-9]{7,40}(?![0-9A-Za-z])")

THREADS_QUERY = """
query($owner: String!, $name: String!, $number: Int!, $cursor: String) {
  repository(owner: $owner, name: $name) {
    pullRequest(number: $number) {
      items: reviewThreads(first: 100, after: $cursor) {
        pageInfo { hasNextPage endCursor }
        nodes { isResolved comments(first: 100) { totalCount nodes { author { __typename } body url createdAt } } }
      }
    }
  }
}
"""

FORCE_PUSHES_QUERY = """
query($owner: String!, $name: String!, $number: Int!, $cursor: String) {
  repository(owner: $owner, name: $name) {
    pullRequest(number: $number) {
      items: timelineItems(first: 100, after: $cursor, itemTypes: [HEAD_REF_FORCE_PUSHED_EVENT]) {
        pageInfo { hasNextPage endCursor }
        nodes { ... on HeadRefForcePushedEvent { beforeCommit { oid } afterCommit { oid } } }
      }
    }
  }
}
"""


@dataclass(frozen=True)
class Violation:
    url: str
    sha: str | None

    def message(self, head: str, explain_word: str) -> str:
        if self.sha is None:
            return (
                f"error: resolved thread reply claims a fix but cites no commit SHA ({self.url}). "
                f"Cite the pushed commit SHA if fixed, or start with '{explain_word}' if only explaining."
            )
        return (
            f"error: resolved thread reply cites fix {self.sha}, which was not pushed by {head[:9]} ({self.url}). "
            "Push the fix first, then reply and resolve (fix -> check -> push -> reply & resolve)."
        )


@dataclass(frozen=True)
class UnreadReplies:
    """A resolved thread with more replies than one page; the check does not pass what it did not read."""

    url: str
    total: int

    def message(self, head: str, explain_word: str) -> str:
        return (
            f"error: resolved thread has {self.total} replies, exceeding the 100-reply page limit ({self.url}). "
            "Verify manually before merging."
        )


def run(*args: str) -> subprocess.CompletedProcess:
    return subprocess.run(list(args), capture_output=True, text=True)


def fetch_all(query: str, repo: str, number: int) -> list[dict]:
    owner, name = repo.split("/")
    nodes: list[dict] = []
    cursor: str | None = None
    while True:
        args = [
            "gh",
            "api",
            "graphql",
            "-f",
            f"query={query}",
            "-F",
            f"owner={owner}",
            "-F",
            f"name={name}",
            "-F",
            f"number={number}",
        ]
        if cursor:
            args += ["-F", f"cursor={cursor}"]
        out = run(*args)
        if out.returncode != 0:
            raise RuntimeError(f"gh api graphql failed: {out.stderr.strip()}")
        page = json.loads(out.stdout)["data"]["repository"]["pullRequest"]["items"]
        nodes.extend(page["nodes"])
        if not page["pageInfo"]["hasNextPage"]:
            return nodes
        cursor = page["pageInfo"]["endCursor"]


def parse_time(text: str) -> datetime:
    return datetime.fromisoformat(text.replace("Z", "+00:00"))


FIRST_SENTENCE_END = re.compile(r"[。\n]|[.!?](?:\s|$)")


EXTERNAL_ORIGIN = re.compile(r"(?:\b(?:upstream|pekko|akka|reactive-streams)\b|原典)", re.IGNORECASE)


def cited_commits(body: str, exists: Callable[[str], bool], fix_words: str = FIX_WORDS) -> list[str]:
    """The SHAs the body cites as the fix: those in its first sentence, those in any later sentence
    that starts with an explicit local fix claim (without referencing an upstream/external origin),
    and those elsewhere that name a commit of this repository (see the module docstring). An
    all-digit one counts only when it names a commit, since run and issue numbers are digits too."""
    later_fix_claim = re.compile(rf"^\s*(?:(?:also|and)\s+)?(?:{fix_words})", re.IGNORECASE)
    sentences = FIRST_SENTENCE_END.split(body)
    in_fix_sentences = set(SHA.findall(sentences[0]))
    for sentence in sentences[1:]:
        if later_fix_claim.match(sentence) and not EXTERNAL_ORIGIN.search(sentence):
            in_fix_sentences.update(SHA.findall(sentence))
    return [sha for sha in SHA.findall(body) if sha in in_fix_sentences or exists(sha)] + [
        digits for digits in DIGITS.findall(body) if exists(digits)
    ]


def violations(
    threads: list[dict], history: "PushedHistory", fix_words: str, require_sha_since: datetime | None = None
) -> list[Violation | UnreadReplies]:
    fix_reply = re.compile(rf"^\s*(?:{fix_words})", re.IGNORECASE)
    found: list[Violation | UnreadReplies] = []
    for thread in threads:
        if not thread["isResolved"]:
            continue
        comments = thread["comments"]
        if comments.get("totalCount", len(comments["nodes"])) > len(comments["nodes"]):
            found.append(UnreadReplies(comments["nodes"][0].get("url", ""), comments["totalCount"]))
        for comment in thread["comments"]["nodes"][1:]:
            body = comment["body"]
            if (comment.get("author") or {}).get("__typename") == "Bot" or not fix_reply.match(body):
                continue
            url = comment.get("url", "")
            shas = cited_commits(body, history.exists, fix_words)
            found.extend(Violation(url, sha) for sha in shas if not history.pushed(sha))
            if not shas and require_sha_since is not None and parse_time(comment["createdAt"]) >= require_sha_since:
                found.append(Violation(url, None))
    return found


def has_commit(rev: str, repo: str | None) -> bool:
    """Whether the commit is in the clone, after fetching it from GitHub when `repo` is given."""
    if run("git", "cat-file", "-e", f"{rev}^{{commit}}").returncode == 0:
        return True
    if repo is None:
        return False
    found = run("gh", "api", f"repos/{repo}/commits/{rev}", "--jq", ".sha")
    if found.returncode != 0:
        return False
    full = found.stdout.strip()
    run("git", "fetch", "--quiet", "--no-tags", "--filter=blob:none", "origin", full)
    return run("git", "cat-file", "-e", f"{full}^{{commit}}").returncode == 0


def is_ancestor(rev: str, of: str) -> bool:
    return run("git", "merge-base", "--is-ancestor", rev, of).returncode == 0


def history_heads(head: str, force_pushes: list[tuple[str, str]], repo: str | None) -> list[str]:
    """The head and every head that a force push leading to it replaced."""
    heads = [head]
    pending = [(before, after) for before, after in force_pushes if has_commit(after, repo)]
    grew = True
    while grew:
        grew = False
        for before, after in list(pending):
            if any(is_ancestor(after, known) for known in heads) and has_commit(before, repo):
                heads.append(before)
                pending.remove((before, after))
                grew = True
    return heads


@dataclass(frozen=True)
class PushedHistory:
    """The commits pushed to the PR up to `head`."""

    heads: list[str]
    repo: str | None

    @classmethod
    def up_to(cls, head: str, force_pushes: list[tuple[str, str]], repo: str | None) -> "PushedHistory":
        return cls(history_heads(head, force_pushes, repo), repo)

    def exists(self, sha: str) -> bool:
        return has_commit(sha, self.repo)

    def pushed(self, sha: str) -> bool:
        return self.exists(sha) and any(is_ancestor(sha, known) for known in self.heads)


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--repo", default=os.environ.get("GITHUB_REPOSITORY"), required=not os.environ.get("GITHUB_REPOSITORY")
    )
    parser.add_argument("--pr", type=int, required=True)
    parser.add_argument("--head", help="the head to check against (default: the PR head)")
    parser.add_argument("--fix-words", default=FIX_WORDS, help="regex of the words that start a reply claiming a fix")
    parser.add_argument("--explain-word", default=EXPLAIN_WORD, help="the word that starts a reply that only explains")
    parser.add_argument("--require-sha-since", type=parse_time, default=parse_time(REQUIRE_SHA_SINCE))
    args = parser.parse_args(argv)
    if args.head is None:
        out = run("gh", "pr", "view", str(args.pr), "--repo", args.repo, "--json", "headRefOid", "--jq", ".headRefOid")
        if out.returncode != 0:
            print(f"error: failed to fetch head for PR #{args.pr}: {out.stderr.strip()}", file=sys.stderr)
            return 2
        args.head = out.stdout.strip()
    if not has_commit(args.head, args.repo):
        print(f"error: head {args.head} could not be fetched from GitHub", file=sys.stderr)
        return 2
    threads = fetch_all(THREADS_QUERY, args.repo, args.pr)
    force_pushes = [
        (node["beforeCommit"]["oid"], node["afterCommit"]["oid"])
        for node in fetch_all(FORCE_PUSHES_QUERY, args.repo, args.pr)
        if node.get("beforeCommit") and node.get("afterCommit")
    ]
    history = PushedHistory.up_to(args.head, force_pushes, args.repo)
    found = violations(threads, history, args.fix_words, args.require_sha_since)
    for violation in found:
        print(violation.message(args.head, args.explain_word), file=sys.stderr)
    print(
        f"PR #{args.pr} at {args.head[:9]}: resolved threads {sum(t['isResolved'] for t in threads)}, violations {len(found)}"
    )
    return 1 if found else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
