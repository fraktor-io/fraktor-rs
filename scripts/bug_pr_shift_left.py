#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Check that a PR closing a bug issue says how the bug is shifted left.

The body of a PR to the default branch that closes a same-repository issue
labelled `bug` has the heading `未然に防げなかった理由（シフトレフト）`. Under
it, per closed bug issue `#N`:

- `段 #N: <stage>` names the earliest stage that could have caught the bug,
  one of STAGES (docs/design/bug-shift-left.md).
- `足す検査 #N: <check>` names the check that catches the same kind of bug
  there, by the path of a file this PR's own diff changes, written in
  backquotes (a directory does not count), or by
  another issue's number. Or `足さない理由 #N: <reason>` says why no check is
  added; it passes and is listed for a human to confirm.

An empty value or one that only says `なし` fails. The body, closing issues
and labels are read from GitHub at evaluation time; the diff is the merge base
against the head for `pr`, and each merge group commit against its first
parent for `merge-group`, as in bug_pr_mbt.py. A PR created before `--since`
is out of scope, so that the PRs open when the check came in are not stopped.
"""

import argparse
import re
import sys
import traceback
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from bug_pr_mbt import BOLD_PREFIX, body_lines, commit_id, git, group_pull_requests  # noqa: E402
from bug_pr_mbt_github import Indeterminate, fetch_pull_request, fetch_queue_entries, gh_graphql, parse_queue_ref  # noqa: E402

HEADING_TEXT = "未然に防げなかった理由（シフトレフト）"
ENGLISH_HEADING_TEXTS = (
    "Shift-Left Analysis",
    "Why This Was Not Prevented Earlier",
    "Why This Was Not Caught Earlier (Shift-Left)",
)
HEADING_TEXTS_FOLDED = frozenset(text.casefold() for text in (HEADING_TEXT, *ENGLISH_HEADING_TEXTS))
STAGES = ("設計", "Spec", "Quint", "静的検査", "試験の強さ", "レビュー", "CI・運用")
ENGLISH_STAGES = ("Design", "Spec", "Quint", "Static Analysis", "Test Strength", "Review", "CI/Ops")
STAGE_ALIASES = {
    **{stage.casefold(): stage for stage in STAGES},
    "design": "設計",
    "static analysis": "静的検査",
    "static check": "静的検査",
    "test strength": "試験の強さ",
    "review": "レビュー",
    "ci/ops": "CI・運用",
    "ci & ops": "CI・運用",
}
STAGE_LABELS = ("段", "stage")
CHECK_LABELS = ("足す検査", "check", "added check", "check to add")
REASON_LABELS = ("足さない理由", "reason", "reason not added", "no-check reason", "reason for no check")
HEADING = re.compile(r"^ {0,3}(#{1,6})\s+(.*?)\s*#*\s*$")
LIST_MARKER = r"^ {0,3}(?:[-*+]\s+|\d+\.\s+)?"
ENTRY = re.compile(
    LIST_MARKER
    + r"(段|足す検査|足さない理由|stage|added\s+check|check\s+to\s+add|check|reason\s+not\s+added|no-check\s+reason|reason\s+for\s+no\s+check|reason)\s*#(\d+)\b\s*[:：]?\s*(.*)$",
    re.IGNORECASE,
)
NOTHING = re.compile(r"^[\s（(「]*(?:特に)?(?:なし|無し|ない|N/?A|none|nothing|-+)[\s）)」。.]*$", re.IGNORECASE)
ISSUE_REF = re.compile(r"(?<![\w/])#(\d+)\b")
CODE_SPAN = re.compile(r"`([^`]+)`")


def section_lines(body):
    """Yield the lines under the shift-left heading, or None when the body has no such heading."""
    level, lines = None, None
    for line in body_lines(body):
        if match := HEADING.match(line):
            if level is not None and len(match[1]) <= level:
                break
            if level is None and match[2].casefold() in HEADING_TEXTS_FOLDED:
                level, lines = len(match[1]), []
                continue
        if lines is not None:
            lines.append(line)
    return lines


@dataclass(frozen=True)
class Entries:
    stages: dict
    checks: dict
    reasons: dict


def _canonical_entry_kind(raw_label: str) -> str:
    normalized = " ".join(raw_label.casefold().split())
    if normalized in STAGE_LABELS:
        return "段"
    if normalized in CHECK_LABELS:
        return "足す検査"
    return "足さない理由"


def parse_section(lines):
    found = {"段": {}, "足す検査": {}, "足さない理由": {}}
    for line in lines:
        if match := ENTRY.match(BOLD_PREFIX.sub(r"\1\2\3", line)):
            found[_canonical_entry_kind(match[1])].setdefault(int(match[2]), []).append(match[3].strip())
    return Entries(found["段"], found["足す検査"], found["足さない理由"])


def strip_outer_bold(text):
    while len(text) >= 4 and text.startswith("**") and text.endswith("**"):
        text = text[2:-2].strip()
    return text


def is_nothing(text):
    cleaned = strip_outer_bold(text.strip())
    return not cleaned or not cleaned.strip("*") or NOTHING.match(cleaned) is not None


@dataclass(frozen=True)
class IssueVerdict:
    issue: int
    status: str
    details: tuple

    @property
    def passed(self):
        return self.status in ("ok", "reason")


def judge_stage(issue, values):
    if not values:
        return f"`段 #{issue}:` がない"
    if len(values) > 1:
        return f"`段 #{issue}:` が {len(values)} 行ある。いちばん早い段を1つだけ書く"
    unknown = [value for value in values if value.casefold() not in STAGE_ALIASES]
    if unknown:
        return f"段 `{'・'.join(unknown)}` は {'・'.join(STAGES)} のどれでもない"
    return None


def judge_check(issue, text, changed):
    """Return the evidence named by one `足す検査` value, or the problem with it."""
    if is_nothing(text):
        return None, "`足す検査` が空か「なし」だけ"
    issues = sorted({int(number) for number in ISSUE_REF.findall(text)} - {issue})
    paths = [span.strip() for span in CODE_SPAN.findall(text)]
    in_diff = [path for path in paths if path in changed]
    evidence = [f"`{path}` をこの PR で変更" for path in in_diff] + [f"#{number}" for number in issues]
    if evidence:
        return evidence, None
    outside = [path for path in paths if path not in in_diff]
    if outside:
        return (
            None,
            f"{'・'.join(f'`{path}`' for path in outside)} はこの PR の差分にない。issue の番号（#{issue} 以外）か差分のパスを書く",
        )
    return None, f"`足す検査` に、この PR の差分のパス（`` ` `` で囲む）も issue の番号（#{issue} 以外）もない"


def judge_issue(issue, entries, changed):
    problems, details = [], []
    if stage_problem := judge_stage(issue, entries.stages.get(issue, [])):
        problems.append(stage_problem)
    else:
        details.append(f"段: {'・'.join(entries.stages[issue])}")
    checks, reasons = entries.checks.get(issue, []), entries.reasons.get(issue, [])
    if checks and reasons:
        problems.append("`足す検査` と `足さない理由` の両方がある")
    elif reasons:
        if any(is_nothing(reason) for reason in reasons):
            problems.append("`足さない理由` が空か「なし」だけ")
        else:
            details += [f"足さない理由（人が確かめる）: {reason}" for reason in reasons]
    elif checks:
        for text in checks:
            evidence, problem = judge_check(issue, text, changed)
            if problem:
                problems.append(problem)
            else:
                details.append(f"足す検査: {'、'.join(evidence)}")
    else:
        problems.append(f"`足す検査 #{issue}:` も `足さない理由 #{issue}:` もない")
    if problems:
        return IssueVerdict(issue, "missing", tuple(problems))
    return IssueVerdict(issue, "reason" if reasons else "ok", tuple(details))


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


def judge(number, bug_issues, body, changed):
    """Judge one PR from its body and the paths its own diff changes."""
    if not bug_issues:
        return PullRequestVerdict(number, ())
    lines = section_lines(body)
    if lines is None:
        missing = tuple(IssueVerdict(issue, "missing", (f"見出し「{HEADING_TEXT}」がない",)) for issue in bug_issues)
        return PullRequestVerdict(number, tuple(bug_issues), missing)
    entries = parse_section(lines)
    named = entries.stages.keys() | entries.checks.keys() | entries.reasons.keys()
    notes = tuple(
        f"#{issue} の記載があるが、この PR が閉じる bug issue ではない" for issue in sorted(named - set(bug_issues))
    )
    return PullRequestVerdict(
        number, tuple(bug_issues), tuple(judge_issue(issue, entries, changed) for issue in bug_issues), notes
    )


def changed_paths(root, base, head):
    return frozenset(
        path for path in git(root, "diff", "--name-only", "-z", "--no-renames", base, head).split("\0") if path
    )


def aware_time(text):
    moment = datetime.fromisoformat(text)
    if moment.tzinfo is None:
        raise argparse.ArgumentTypeError(f"時差の無い時刻: {text}（末尾に Z か +09:00 などを付ける）")
    return moment


def created_before(facts, since):
    if since is None:
        return False
    if facts.created_at is None:
        raise Indeterminate(f"PR #{facts.number} の作成時刻を取得できない")
    return datetime.fromisoformat(facts.created_at) < since


def evaluate(root, graphql, repository, number, base_commit, head_commit, pr_head=None, since=None):
    facts = fetch_pull_request(graphql, repository, number)
    if pr_head is not None and facts.head != pr_head:
        raise Indeterminate(f"PR #{number} の head が {facts.head} に変わった。新しい head の実行が判定する")
    if not facts.targets_default_branch:
        return PullRequestVerdict(number, (), (), ("デフォルトブランチ向けではない",))
    if created_before(facts, since):
        return PullRequestVerdict(number, (), (), (f"{since.isoformat()} より前に作られた PR で、検査の対象外",))
    verdict = judge(number, facts.bug_issues, facts.body, changed_paths(root, base_commit, head_commit))
    if fetch_pull_request(graphql, repository, number) != facts:
        raise Indeterminate(f"PR #{number} の本文・ラベル・head が判定の途中で変わった")
    return verdict


def evaluate_pull_request(root, graphql, repository, number, base, expected_head, since=None):
    try:
        head = expected_head or fetch_pull_request(graphql, repository, number).head
        merge_base = git(root, "merge-base", commit_id(root, base), commit_id(root, head)).strip()
        return [evaluate(root, graphql, repository, number, merge_base, head, pr_head=head, since=since)]
    except Indeterminate as error:
        return [PullRequestVerdict(number, (), indeterminate=str(error))]


def evaluate_merge_group(root, graphql, repository, base, head, head_ref, since=None):
    try:
        branch, last_number = parse_queue_ref(head_ref)
        group = group_pull_requests(root, fetch_queue_entries(graphql, repository, branch), base, head, last_number)
    except Indeterminate as error:
        return [PullRequestVerdict(0, (), indeterminate=str(error))]
    verdicts = []
    for number, parent, commit in group:
        try:
            verdicts.append(evaluate(root, graphql, repository, number, parent, commit, since=since))
        except Indeterminate as error:
            verdicts.append(PullRequestVerdict(number, (), indeterminate=str(error)))
    return verdicts


STATUS_LABELS = {"ok": "検査あり", "reason": "足さない理由あり（人が確かめる）", "missing": "未充足"}
FIX_HINT = (
    f"直し方: PR 本文の見出し「{HEADING_TEXT}」の下に、閉じる bug ごとに `段 #N: <段>` と、"
    "`足す検査 #N: <差分のパスか issue 番号>` か `足さない理由 #N: <理由>` を書く。"
    "本文の編集ではこの検査は再び走らないので、書いたあとで最新の run を再実行するか、新しい head を push する。"
)


def render(verdicts, context):
    lines = ["# bug を閉じる PR のシフトレフト", "", context, ""]
    for verdict in verdicts:
        title = f"PR #{verdict.number}" if verdict.number else "マージグループ"
        if verdict.indeterminate:
            lines += [f"## {title}: 判定不能", "", f"- {verdict.indeterminate}", ""]
            continue
        if not verdict.bug_issues:
            lines += [f"## {title}: 対象外", "", *([] if verdict.notes else ["- bug issue を閉じない", ""])]
        else:
            lines += [f"## {title}: {'充足' if verdict.passed else '未充足'}", ""]
            for issue in verdict.issues:
                lines.append(f"- #{issue.issue} {STATUS_LABELS[issue.status]}")
                lines += [f"  - {detail}" for detail in issue.details]
            lines.append("")
            if not verdict.passed:
                lines += [FIX_HINT, ""]
        if verdict.notes:
            lines += ["注記:", "", *(f"- {note}" for note in verdict.notes), ""]
    return "\n".join(lines)


def annotations(verdicts):
    """GitHub workflow commands that put the issues a human must confirm, and failures, on the run."""
    lines = []
    for verdict in verdicts:
        if verdict.indeterminate:
            lines.append(f"::warning title=シフトレフト::PR #{verdict.number} を判定できない: {verdict.indeterminate}")
        for issue in verdict.issues:
            if issue.status == "reason":
                lines.append(
                    f"::notice title=シフトレフト::PR #{verdict.number} の #{issue.issue} は検査を足さない。理由を人が確かめる"
                )
            elif issue.status == "missing":
                lines.append(
                    f"::error title=シフトレフト::PR #{verdict.number} の #{issue.issue}: {' / '.join(issue.details)}"
                )
    return lines


def exit_code(verdicts, enforce):
    """Fail only on a definite miss. An unreadable PR is reported, not failed: a newer run judges it."""
    if not enforce:
        return 0
    return 1 if any(verdict.indeterminate is None and not verdict.passed for verdict in verdicts) else 0


def main(argv=None, graphql=gh_graphql):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--root", type=Path, default=Path.cwd())
    parser.add_argument("--repo", required=True, help="OWNER/NAME")
    parser.add_argument("--enforce", action="store_true", help="exit 1 when a closed bug is unsatisfied")
    parser.add_argument("--annotate", action="store_true", help="print GitHub workflow commands to stderr")
    parser.add_argument("--since", type=aware_time, help="judge only PRs created at or after this ISO 8601 time")
    commands = parser.add_subparsers(dest="command", required=True)
    pr = commands.add_parser("pr", help="judge one PR against the merge base with --base")
    pr.add_argument("--number", type=int, required=True)
    pr.add_argument("--base", required=True, help="commit or ref of the base branch")
    pr.add_argument("--expect-head", help="the head SHA this run was started for")
    group = commands.add_parser("merge-group", help="judge each PR of a merge group by its own commit")
    group.add_argument("--base", required=True)
    group.add_argument("--head", required=True)
    group.add_argument("--head-ref", required=True)
    args = parser.parse_args(argv)
    if args.command == "pr":
        context = f"PR #{args.number}、比較の基線 `{args.base}` との merge base"
    else:
        context = f"マージグループ `{args.head_ref}`（`{args.base}`..`{args.head}`）"
    try:
        if args.command == "pr":
            verdicts = evaluate_pull_request(
                args.root, graphql, args.repo, args.number, args.base, args.expect_head, args.since
            )
        else:
            verdicts = evaluate_merge_group(
                args.root, graphql, args.repo, args.base, args.head, args.head_ref, args.since
            )
    except Exception as error:  # noqa: BLE001 - a checker fault is reported as indeterminate
        traceback.print_exc()
        verdicts = [PullRequestVerdict(getattr(args, "number", 0), (), indeterminate=f"判定の途中のエラー: {error!r}")]
    sys.stdout.write(render(verdicts, context) + "\n")
    if args.annotate:
        sys.stderr.write("".join(line + "\n" for line in annotations(verdicts)))
    return exit_code(verdicts, args.enforce)


if __name__ == "__main__":
    sys.exit(main())
