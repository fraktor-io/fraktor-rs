#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Check that a PR closing a bug issue changes the MBT route named for it (#924).

A PR to the default branch that closes a same-repository issue labelled `bug`
names, per issue, either `MBT #<issue>: <target ID, run or test name>` or
`MBT 対象外 #<issue>: <reason>` in its body. A named route is satisfied only
when the PR's own diff changes that route's content: the `run` declaration in
the module of its `.qnt`, the fixture entry keyed by the `run`, or the body of
the replay's Rust test when no other target shares that test. The run, key and
test are the ones the head row names, read in base at the files' base paths.
Other runs and comments in the same files, unrelated specs, and moves or
removals do not count. A `run` whose helper definitions changed but whose declaration did not
shows no evidence in the `.qnt`; its regenerated fixture entry does.

The PR's diff is the merge base against the head for `pr`, and each merge
group commit against its first parent for `merge-group`, so another queued
PR's change never counts. The body, closing issues and labels are read from
GitHub at evaluation time. An incomplete read makes the result indeterminate.
"""

import argparse
import re
import subprocess
import sys
import traceback
from collections import Counter
from dataclasses import dataclass
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import mbt_registry  # noqa: E402
from bug_pr_mbt_github import (  # noqa: E402
    BUG_LABEL,
    Indeterminate,
    fetch_pull_request,
    fetch_pull_request_labels,
    fetch_queue_entries,
    gh_graphql,
    parse_queue_ref,
)
from bug_pr_mbt_routes import (  # noqa: E402
    base_route_of,
    catalog_routes,
    collect_claim_matches,
    replay_key,
    route_evidence,
    rust_test_path,
)

LIST_MARKER = r"^ {0,3}(?:[-*+]\s+|\d+\.\s+)?"
BOLD_PREFIX = re.compile(r"^( {0,3}(?:[-*+]\s+|\d+\.\s+)?)\*\*((?:(?!\*\*).)+)\*\*(.*)$")
EXEMPTION = re.compile(LIST_MARKER + r"MBT\s*(?:対象外|Exempt\b)\s*#(\d+)\b\s*[:：]?\s*(.*)$", re.IGNORECASE)
UNNUMBERED_EXEMPTION = re.compile(LIST_MARKER + r"MBT\s*(?:対象外|Exempt\b)(?!\s*#\d)", re.IGNORECASE)
CLAIM = re.compile(LIST_MARKER + r"MBT\s*#(\d+)\b\s*[:：]?\s*(.*)$", re.IGNORECASE)
HTML_COMMENT = re.compile(r"<!--[\s\S]*?-->")
OPENING_FENCE = re.compile(r"^ {0,3}(`{3,}(?=[^`]*$)|~{3,})")
CLOSING_FENCE = re.compile(r" {0,3}(`{3,}|~{3,})[ \t]*")
NAME_SEPARATORS = re.compile(r"[\s,、。・/()（）\[\]「」`'\"<>]+")


@dataclass(frozen=True)
class Declarations:
    claims: dict
    exemptions: dict
    problems: tuple


def body_lines(body):
    """Yield the lines outside HTML comments and top-level fenced code blocks."""
    fence = None
    for line in HTML_COMMENT.sub("", body or "").splitlines():
        if fence is not None:
            match = CLOSING_FENCE.fullmatch(line)
            if match and match[1].startswith(fence):
                fence = None
        elif match := OPENING_FENCE.match(line):
            fence = match[1]
        else:
            yield line


def parse_body(body):
    """Collect `MBT #N: names` and `MBT 対象外 #N: reason` lines per issue."""
    claims, exemptions, problems = {}, {}, []
    for line in body_lines(body):
        normalized = BOLD_PREFIX.sub(r"\1\2\3", line)
        if match := EXEMPTION.match(normalized):
            exemptions.setdefault(int(match[1]), []).append(match[2].strip())
        elif UNNUMBERED_EXEMPTION.match(normalized):
            problems.append(f"issue の参照がない `MBT 対象外` / `MBT Exempt` の行: {line.strip()}")
        elif match := CLAIM.match(normalized):
            names = [name.strip("`'\"。.：:") for name in NAME_SEPARATORS.split(match[2].strip())]
            claims.setdefault(int(match[1]), []).extend(name for name in names if name)
    return Declarations(claims, exemptions, tuple(problems))


@dataclass(frozen=True)
class IssueVerdict:
    issue: int
    status: str
    details: tuple

    @property
    def passed(self):
        return self.status in ("ok", "exempt")


@dataclass(frozen=True)
class PullRequestVerdict:
    number: int
    bug_issues: tuple
    issues: tuple = ()
    notes: tuple = ()
    indeterminate: str | None = None

    @property
    def passed(self):
        return self.indeterminate is None and all(verdict.passed for verdict in self.issues)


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


def judge_claim(issue, names, base, head, routes, base_routes):
    renames = renamed_paths(base, head)
    test_paths = {route.target: rust_test_path(route.test) for route in routes.values() if route.test}
    source_counts = Counter(route.source for route in routes.values() if route.source and route.test)
    shared_sources = {path: head.read(path) for path, count in source_counts.items() if count > 1}
    replay_keys = {route.target: replay_key(shared_sources.get(route.source), route) for route in routes.values()}
    shared_tests = Counter(key for key in replay_keys.values() if key is not None)
    specific_routes, uncovered_groups, other_issues = collect_claim_matches(issue, names, routes, test_paths)
    if not specific_routes and not uncovered_groups:
        label = " ".join(names[:3]) + (" ..." if len(names) > 3 else "")
        if other_issues:
            where = f"{'・'.join(sorted(other_issues))} の対象で #{issue} の対象ではない"
        else:
            where = "対象一覧にない"
        return IssueVerdict(issue, "missing", (f"`{label}` は{where}",))
    checked = {}

    def eval_route(route):
        if route.target not in checked:
            shared = shared_tests[replay_keys[route.target]] > 1
            base_route = base_route_of(route, base_routes.get(route.target), renames, base)
            evidence, problem = route_evidence(base, head, route, base_route, shared)
            if problem or not evidence:
                checked[route.target] = (
                    False,
                    f"`{route.target}`: {problem or 'この PR の差分に経路の内容の追加・変更がない'}",
                )
            else:
                checked[route.target] = (True, f"`{route.target}`: {'、'.join(evidence)} を変更")
        return checked[route.target]

    details, failed = [], False
    seen_details = set()

    def record(ok, text):
        if text not in seen_details:
            seen_details.add(text)
            details.append(text)
        return ok

    for route in specific_routes:
        if not record(*eval_route(route)):
            failed = True
    for group in uncovered_groups:
        results = [eval_route(route) for route in group]
        passed = [text for ok, text in results if ok]
        if passed:
            for text in passed:
                record(True, text)
        else:
            failed = True
            for _, text in results:
                record(False, text)
    return IssueVerdict(issue, "missing" if failed else "ok", tuple(details))


def judge(number, bug_issues, body, base, head):
    """Judge one PR from its body and the base and head snapshots of its own diff."""
    declarations = parse_body(body)
    notes = list(declarations.problems)
    for issue in sorted((declarations.claims.keys() | declarations.exemptions.keys()) - set(bug_issues)):
        notes.append(f"#{issue} の記載があるが、この PR が閉じる bug issue ではない")
    if not bug_issues:
        return PullRequestVerdict(number, (), (), tuple(notes))
    try:
        routes, base_routes = catalog_routes(head), catalog_routes(base)
    except ValueError as error:
        raise Indeterminate(str(error)) from error
    verdicts = []
    for issue in bug_issues:
        names = declarations.claims.get(issue, [])
        reasons = declarations.exemptions.get(issue, [])
        if names and reasons:
            verdicts.append(IssueVerdict(issue, "missing", ("`MBT #` と `MBT 対象外 #` の両方がある",)))
        elif reasons:
            if all(reason.strip("* ") for reason in reasons):
                verdicts.append(IssueVerdict(issue, "exempt", tuple(f"理由: {reason}" for reason in reasons)))
            else:
                verdicts.append(IssueVerdict(issue, "missing", ("`MBT 対象外` に理由がない",)))
        elif names:
            verdicts.append(judge_claim(issue, names, base, head, routes, base_routes))
        else:
            verdicts.append(
                IssueVerdict(issue, "missing", (f"本文に `MBT #{issue}:` も `MBT 対象外 #{issue}:` もない",))
            )
    return PullRequestVerdict(number, tuple(bug_issues), tuple(verdicts), tuple(notes))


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


def commit_id(root, ref):
    return git(root, "rev-parse", "--verify", "--end-of-options", f"{ref}^{{commit}}").strip()


def group_pull_requests(root, entries, base, head, last_number):
    """Map each first-parent commit of the merge group to the queued PR it applies."""
    commits = git(root, "rev-list", "--first-parent", "--reverse", f"{base}..{head}").split()
    if not commits:
        raise Indeterminate(f"{base}..{head} にコミットがない")
    by_head = {entry["headCommit"]["oid"]: entry for entry in entries if entry.get("headCommit")}
    group, parent = [], commit_id(root, base)
    for commit in commits:
        entry = by_head.get(commit)
        if entry is None:
            raise Indeterminate(f"マージキューの項目に {commit} がない")
        if commit_id(root, f"{commit}^") != parent:
            raise Indeterminate(f"{commit} の親が {parent} ではない")
        group.append((entry["pullRequest"]["number"], parent, commit))
        parent = commit
    if group[-1][0] != last_number:
        raise Indeterminate(f"ref の PR #{last_number} とグループの最後の PR #{group[-1][0]} が合わない")
    return group


def semantic_facts(facts):
    """Project PR facts to the fields that affect the MBT judgement, ignoring bot summary edits."""
    return (facts.head, facts.targets_default_branch, facts.bug_issues, parse_body(facts.body))


def evaluate(root, graphql, repository, number, base_commit, head_commit, pr_head=None):
    """Judge PR `number` on the diff `base_commit..head_commit`, re-reading to verify stability.

    `pr_head` is the PR head the diff was taken from; a PR whose head is no longer it is not judged.
    Edits to the PR body outside MBT declarations (such as review bot summaries) are ignored, and
    a transient label or MBT-line update on the same head is re-judged up to twice before reporting
    the PR as indeterminate.
    """
    facts = fetch_pull_request(graphql, repository, number)
    for _ in range(3):
        if pr_head is not None and facts.head != pr_head:
            raise Indeterminate(f"PR #{number} の head が {facts.head} に変わった。新しい head の実行が判定する")
        if not facts.targets_default_branch:
            return PullRequestVerdict(number, (), (), ("デフォルトブランチ向けではない",))
        verdict = judge(number, facts.bug_issues, facts.body, Snapshot(root, base_commit), Snapshot(root, head_commit))
        after = fetch_pull_request(graphql, repository, number)
        if pr_head is not None and after.head != pr_head:
            raise Indeterminate(f"PR #{number} の head が {after.head} に変わった。新しい head の実行が判定する")
        if after.head != facts.head:
            raise Indeterminate(f"PR #{number} の head が {after.head} に変わった。新しい head の実行が判定する")
        if semantic_facts(after) == semantic_facts(facts):
            return verdict
        facts = after
    raise Indeterminate(f"PR #{number} の本文・ラベル・head が判定の途中で変わった")


def evaluate_pull_request(root, graphql, repository, number, base, expected_head):
    try:
        head = expected_head or fetch_pull_request(graphql, repository, number).head
        merge_base = git(root, "merge-base", commit_id(root, base), commit_id(root, head)).strip()
        return [evaluate(root, graphql, repository, number, merge_base, head, pr_head=head)]
    except Indeterminate as error:
        return [PullRequestVerdict(number, (), indeterminate=str(error))]


def evaluate_merge_group(root, graphql, repository, base, head, head_ref):
    try:
        branch, last_number = parse_queue_ref(head_ref)
        group = group_pull_requests(root, fetch_queue_entries(graphql, repository, branch), base, head, last_number)
    except Indeterminate as error:
        return [PullRequestVerdict(0, (), indeterminate=str(error))]
    verdicts = []
    for number, parent, commit in group:
        try:
            verdicts.append(evaluate(root, graphql, repository, number, parent, commit))
        except Indeterminate as error:
            verdicts.append(PullRequestVerdict(number, (), indeterminate=str(error)))
    return verdicts


def triage_reason(graphql, repository, number, expected_head=None):
    """Return why PR `number` needs the judgement that reads the history, or None when it does not (#1453).

    A PR needs it when the PR carries the `bug` label, closes a `bug` issue, or
    names an MBT route or exemption in its body, so a PR whose bug label was
    forgotten on one side is still judged. Nothing here reads git, so the
    workflow asks before the full checkout. An incomplete read needs it, and
    so does a PR whose head is no longer `expected_head`: the judgement
    reports that run as indeterminate instead of skipping a superseded head.
    """
    try:
        if BUG_LABEL in fetch_pull_request_labels(graphql, repository, number):
            return f"PR に `{BUG_LABEL}` ラベルがある"
        facts = fetch_pull_request(graphql, repository, number)
    except Indeterminate as error:
        return f"判定に要る値を読めない: {error}"
    if expected_head is not None and facts.head != expected_head:
        return f"PR の head が {facts.head} に変わった"
    if facts.bug_issues:
        return "bug issue を閉じる: " + "、".join(f"#{issue}" for issue in facts.bug_issues)
    declarations = parse_body(facts.body)
    if declarations.claims or declarations.exemptions or declarations.problems:
        return "本文に MBT の記載がある"
    return None


def triage(graphql, repository, number, expected_head=None, github_output=None):
    """Print the triage of PR `number` and record `judge=true|false` in `github_output`."""
    try:
        reason = triage_reason(graphql, repository, number, expected_head)
    except Exception as error:  # noqa: BLE001 - a fault in the triage falls back to the full judgement
        traceback.print_exc()
        reason = f"振り分けの途中のエラー: {error!r}"
    if reason is None:
        text = render([PullRequestVerdict(number, ())], f"PR #{number}、全履歴を読む前の振り分け")
    else:
        text = f"PR #{number} は全履歴を読んで判定する（{reason}）"
    sys.stdout.write(text + "\n")
    if github_output is not None:
        with open(github_output, "a", encoding="utf-8") as output:
            output.write(f"judge={'false' if reason is None else 'true'}\n")
    return 0


STATUS_LABELS = {"ok": "経路の変更あり", "exempt": "MBT 対象外", "missing": "未充足"}


def render(verdicts, context):
    lines = ["# bug を閉じる PR の MBT 照合", "", context, ""]
    for verdict in verdicts:
        title = f"PR #{verdict.number}" if verdict.number else "マージグループ"
        if verdict.indeterminate:
            lines += [f"## {title}: 判定不能", "", f"- {verdict.indeterminate}", ""]
            continue
        if not verdict.bug_issues:
            lines += [f"## {title}: 対象外（bug issue を閉じない）", ""]
        else:
            lines += [f"## {title}: {'充足' if verdict.passed else '未充足'}", ""]
            for issue in verdict.issues:
                lines.append(f"- #{issue.issue} {STATUS_LABELS[issue.status]}")
                lines += [f"  - {detail}" for detail in issue.details]
            lines.append("")
        if verdict.notes:
            lines += ["注記:", "", *(f"- {note}" for note in verdict.notes), ""]
    return "\n".join(lines)


def exit_code(verdicts, enforce):
    if not enforce:
        return 0
    if any(verdict.indeterminate for verdict in verdicts):
        return 2
    return 0 if all(verdict.passed for verdict in verdicts) else 1


def main(argv=None, graphql=gh_graphql):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--root", type=Path, default=Path.cwd())
    parser.add_argument("--repo", required=True, help="OWNER/NAME")
    parser.add_argument("--enforce", action="store_true", help="exit 1 when unsatisfied and 2 when indeterminate")
    commands = parser.add_subparsers(dest="command", required=True)
    pr = commands.add_parser("pr", help="judge one PR against the merge base with --base")
    pr.add_argument("--number", type=int, required=True)
    pr.add_argument("--base", required=True, help="commit or ref of the base branch")
    pr.add_argument("--expect-head", help="the head SHA this run was started for")
    sort = commands.add_parser("triage", help="decide, without git, whether a PR needs the judgement")
    sort.add_argument("--number", type=int, required=True)
    sort.add_argument("--expect-head", help="the head SHA this run was started for")
    sort.add_argument("--github-output", help="file to append judge=true|false to")
    group = commands.add_parser("merge-group", help="judge each PR of a merge group by its own commit")
    group.add_argument("--base", required=True)
    group.add_argument("--head", required=True)
    group.add_argument("--head-ref", required=True)
    args = parser.parse_args(argv)
    if args.command == "triage":
        return triage(graphql, args.repo, args.number, args.expect_head, args.github_output)
    if args.command == "pr":
        context = f"PR #{args.number}、比較の基線 `{args.base}` との merge base"
    else:
        context = f"マージグループ `{args.head_ref}`（`{args.base}`..`{args.head}`）"
    try:
        if args.command == "pr":
            verdicts = evaluate_pull_request(args.root, graphql, args.repo, args.number, args.base, args.expect_head)
        else:
            verdicts = evaluate_merge_group(args.root, graphql, args.repo, args.base, args.head, args.head_ref)
    except Exception as error:  # noqa: BLE001 - a checker fault is reported as indeterminate, not as a red check
        traceback.print_exc()
        verdicts = [PullRequestVerdict(getattr(args, "number", 0), (), indeterminate=f"判定の途中のエラー: {error!r}")]
    sys.stdout.write(render(verdicts, context) + "\n")
    return exit_code(verdicts, args.enforce)


if __name__ == "__main__":
    sys.exit(main())
