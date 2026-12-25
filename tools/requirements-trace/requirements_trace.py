#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""SRS・EARS・Gherkin・Quint・MBT・Rust の試験・原典のトレーサビリティの検証機（#1826）。

設計は docs/design/srs-ears-gherkin-pilot.md。

    # PR ごと：base と head の指摘の差（この変更が足した切れ目）だけで落とす
    uv run --with pyyaml --with gherkin-official==43.1.0 python3 tools/requirements-trace/requirements_trace.py check
    # 全体：すべての領域の切れ目を出す（毎日の定時の検査）
    ... requirements_trace.py check --all
    # 原典のスナップショットを作る・確かめる（原典の checkout が要る）
    ... requirements_trace.py snapshot --pekko <dir> [--domain death_watch]
    ... requirements_trace.py verify-snapshot --pekko <dir>
    # トレーサビリティの表（生成物。リポジトリには置かない）
    ... requirements_trace.py render --domain death_watch
    ... requirements_trace.py render-all --out-dir <dir>
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "ledger" / "tools"))

import trace_contracts  # noqa: E402
import trace_ledger  # noqa: E402
import trace_refs  # noqa: E402
import trace_render  # noqa: E402
import trace_rules  # noqa: E402
from spec_port_gaps_guard import ensure_commit, first_parent, git  # noqa: E402
from trace_model import Finding, GitTree, Tree, load_domain, load_exclusions, load_patterns  # noqa: E402

REPO = Path(__file__).resolve().parents[2]
RULES = (
    trace_rules.check_load,
    trace_rules.check_ids,
    trace_rules.check_ears,
    trace_rules.check_feature,
    trace_rules.check_scenario_links,
    trace_rules.check_quint,
    trace_refs.check_pekko_refs,
    trace_ledger.check_source_cases,
    trace_refs.check_ears_negative_controls,
    trace_refs.check_gaps,
    trace_refs.check_other_domains,
    trace_contracts.check_public_contracts,
    trace_refs.check_mbt_and_rust,
    trace_refs.check_review,
)
QUEUE_REF = re.compile(r"gh-readonly-queue/[^/]+/pr-(\d+)-")
ZERO_SHA = "0" * 40


def contexts(tree: Tree) -> list[trace_rules.Context]:
    patterns = load_patterns(tree)
    return [trace_rules.Context(tree, load_domain(tree, name), patterns) for name in tree.domains()]


def findings(tree: Tree) -> list[Finding]:
    found = [f for ctx in contexts(tree) for rule in RULES for f in _run_rule(rule, ctx)]
    codes: dict[str, list[str]] = {}
    for ctx in contexts(tree):
        codes.setdefault(ctx.domain.code, []).append(ctx.domain.name)
    for code, names in codes.items():
        if len(names) > 1:
            found += [Finding("domain-code", n, code, f"domain_code {code} を {names} が使う") for n in names]
    return sorted(set(found), key=lambda f: f.identity)


def _run_rule(rule, ctx: trace_rules.Context) -> list[Finding]:
    """規則が想定外の形の入力で例外を出しても、検査全体（日次の issue の更新まで）を止めず、指摘にする。"""
    try:
        return list(rule(ctx))
    except Exception as error:  # 入力の形は人が書く YAML なので、どの規則も何を投げるかを決めきれない
        return [
            ctx.finding(
                "internal",
                rule.__name__,
                f"規則が {type(error).__name__} で止まった: {error}"
                "（入力の形を直すか、検証機に読み込みの誤りとして足す）",
            )
        ]


def _merge_group_base_from_event(event_path: str | None) -> str | None:
    if not event_path or not Path(event_path).is_file():
        return None
    try:
        payload = json.loads(Path(event_path).read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None
    if not isinstance(payload, dict):
        return None
    group = payload.get("merge_group")
    if not isinstance(group, dict):
        return None
    base_sha = group.get("base_sha")
    if isinstance(base_sha, str) and base_sha and base_sha != ZERO_SHA:
        return base_sha
    return None


def _ensure_reachable_commit(repo: Path, sha: str) -> str:
    resolved = ensure_commit(repo, sha)
    if git(repo, "cat-file", "-e", f"{resolved}^{{commit}}", check=False).returncode != 0:
        raise SystemExit(f"merge_group の base コミット {resolved} を取得できない")
    return resolved


def resolve_base(explicit: str | None, repo: Path = REPO) -> str:
    """PR ごとの検査の base。CI では pull_request は第1親、merge_group は merge_group.base_sha。"""
    if explicit:
        return ensure_commit(repo, explicit)
    event = os.environ.get("GITHUB_EVENT_NAME")
    if event == "merge_group":
        base_sha = _merge_group_base_from_event(os.environ.get("GITHUB_EVENT_PATH")) or os.environ.get("MBT_BASE_SHA")
        if not base_sha or base_sha == ZERO_SHA:
            raise SystemExit(
                "merge_group の base SHA を取得できない（GITHUB_EVENT_PATH の merge_group.base_sha または MBT_BASE_SHA が必要）"
            )
        return _ensure_reachable_commit(repo, base_sha)
    if event == "pull_request":
        parent = first_parent(repo)
        if parent:
            return ensure_commit(repo, parent)
    for ref in ("refs/remotes/origin/main", "refs/heads/main"):
        found = git(repo, "merge-base", "HEAD", ref, check=False)
        if found.returncode == 0:
            return found.stdout.strip()
    raise SystemExit("base を決められない（--base を渡す）")


def pr_number() -> int | None:
    """この run が見る PR の番号（pull_request の番号、merge group の head_ref から）。"""
    if os.environ.get("PR_NUMBER", "").isdigit():
        return int(os.environ["PR_NUMBER"])
    queued = QUEUE_REF.search(os.environ.get("MERGE_GROUP_HEAD_REF", ""))
    return int(queued.group(1)) if queued else None


def check_changed(repo: Path, base: str, out) -> int:
    head = findings(Tree(repo))
    known = {f.identity for f in findings(GitTree(repo, base))}
    added = [f for f in head if f.identity not in known]
    number = pr_number()
    excluded = next((e for e in load_exclusions(Tree(repo)) if e.get("pr") == number), None)
    print(f"base {base[:12]}：head の指摘 {len(head)} 件、うちこの変更が足したもの {len(added)} 件", file=out)
    for finding in added:
        print(f"  {finding.render()}", file=out)
    if added and excluded:
        print(f"PR #{number} は一度きりの除外（{excluded.get('reason')}）。落とさない。", file=out)
        return 0
    return 1 if added else 0


def check_all(repo: Path, out) -> int:
    found = findings(Tree(repo))
    for finding in found:
        print(finding.render(), file=out)
    tree = Tree(repo)
    for ctx in contexts(tree):
        print(f"{ctx.domain.name}: {trace_ledger.case_counts(ctx).render()}", file=out)
    pending = sorted({d for ctx in contexts(tree) for d in trace_refs.pending_domains(ctx)})
    print(f"指摘 {len(found)} 件。置き場待ちの領域: {', '.join(pending) or 'なし'}", file=out)
    return 1 if found else 0


def render_all_domains(repo: Path, out_dir: Path, artifact_name: str, max_summary_bytes: int, out) -> int:
    entries = trace_render.render_tables_to_dir(contexts(Tree(repo)), out_dir)
    out.write(trace_render.render_summary(entries, artifact_name=artifact_name, max_bytes=max_summary_bytes))
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    check = sub.add_parser("check")
    check.add_argument("--all", action="store_true")
    check.add_argument("--base")
    for name in ("snapshot", "verify-snapshot"):
        snap = sub.add_parser(name)
        snap.add_argument("--pekko", type=Path, required=True)
        snap.add_argument("--domain")
    render = sub.add_parser("render")
    render.add_argument("--domain", required=True)
    render_all = sub.add_parser("render-all")
    render_all.add_argument("--out-dir", type=Path, required=True)
    render_all.add_argument("--artifact-name", default=trace_render.DEFAULT_ARTIFACT_NAME)
    render_all.add_argument("--max-summary-bytes", type=int, default=trace_render.DEFAULT_SUMMARY_MAX_BYTES)
    args = parser.parse_args(argv)
    if args.command == "check":
        return check_all(REPO, sys.stdout) if args.all else check_changed(REPO, resolve_base(args.base), sys.stdout)
    import trace_snapshot

    if args.command == "render":
        print(trace_render.render(contexts_by_name(args.domain)))
        return 0
    if args.command == "render-all":
        return render_all_domains(REPO, args.out_dir, args.artifact_name, args.max_summary_bytes, sys.stdout)
    targets = [c for c in contexts(Tree(REPO)) if args.domain in (None, c.domain.name)]
    if args.command == "snapshot":
        return trace_snapshot.write(REPO, targets, args.pekko, sys.stdout)
    return trace_snapshot.verify(REPO, targets, args.pekko, sys.stdout)


def contexts_by_name(name: str) -> trace_rules.Context:
    found = [c for c in contexts(Tree(REPO)) if c.domain.name == name]
    if not found:
        raise SystemExit(f"領域 {name} が specs/requirements/ に無い")
    return found[0]


if __name__ == "__main__":
    sys.exit(main())
