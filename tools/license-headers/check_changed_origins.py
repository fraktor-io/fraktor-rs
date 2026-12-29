#!/usr/bin/env python3
"""#1220・#1416：変えた crates の .rs ごとに、原典の帰属を base の版と比べて確かめる。

まとめた一覧（docs/design/issue-206-file-origin.tsv）を PR ごとに作り直して比べると、並行の
PR が同じ一覧を書き換えて毎回食い違う（#1416）。そこで、base から変わった .rs だけを見る。

- 既存のファイル（変えた・移した）：base のヘッダーにあった原典の表示を、消したり替えたり
  しない。表示を足すのはよい（base の表示の行が、そのままの順で残っていればよい）。
  ただし、base の表示が既定の Pekko の表示だけで、docs/design/original-apache.tsv に今の内容の証跡が
  ある自作のファイルは、自作のヘッダーへ直してよい（オーナー決定、#3532）。
- 自作のファイル：base にあったプロジェクトのヘッダー（IDEO PLUS LLC / The Fraktor Project Authors）を
  消したり、原典の表示へ替えたりしない（original-header-lost、#3532）。
- 新しいファイル：分類スクリプトが Pekko 由来と判定し、第三者の表示を求めるなら、ヘッダーに
  その表示があること（C6 の notice-missing と同じ確かめ）。ヘッダーそのものと SPDX は
  `license_headers.py --check --manifest` が見る。

- 一覧そのもの：base の一覧に無い path の行を足さない（manifest-row-added）。新しいファイルは上の
  確かめで足りるので、一覧に行は要らない。行を足すと、並行の PR が同じ一覧の同じあたりを書き換えて
  競合する（#1416）。ただし、中身を変えずに `git mv` したファイルの行（#1077）、またはクレートごと
  ディレクトリを移したファイル（`Cargo.toml` の `[package].name` とクレート内相対パスが同じもの、
  #2184）の行は、path だけを新しい path に書き換えてよい（他の列はそのまま）。

帰属の判定の規則は分類スクリプト（案 B の引き継ぎ）と同じものを使う。上の証跡のほかに例外の仕組みは無い。
落ちたら直すか、表示を替える正当な理由があるならレビュー担当経由でオーナーに上げて決めてもらう。

使い方（リポジトリのルートで）:
    uv run --with pyyaml python3 tools/license-headers/check_changed_origins.py [--base <commit>]

base は、--base、pull_request の CI ではテストのマージコミット（HEAD）の第1親、環境変数 MBT_BASE_SHA
（merge group の base）、origin/main との merge-base の順で決める。pull_request の event の base.sha は第1親より
古いことがあり、その間に main へ入った変更を、この PR の変更と取り違えるため。原典は PEKKO_REPO か <repo>/pekko（新しいファイルがあるときだけ読む）。
"""

import argparse
import csv
import io
import os
import subprocess
import sys
from pathlib import Path

sys.path.append(str(Path(__file__).resolve().parents[2] / "scripts"))

from baseline_renames import crate_move_map, moved_crate_source, pure_renames  # noqa: E402
from header_check import _check_c6  # noqa: E402
from header_core import (  # noqa: E402
    DEFAULT_PEKKO_NOTICE_LINES,
    EXTERNAL_EXPRESSIONS,
    SPDX_APACHE,
    HeaderError,
    header_notice_lines,
    parse_header,
)
from origin_decisions import DECISIONS_DEFAULT, load_decisions  # noqa: E402
from original_apache import has_project_header, original_apache, read_evidence  # noqa: E402

ZERO_SHA = "0" * 40
MANIFEST = "docs/design/issue-206-file-origin.tsv"
ESCALATE = (
    "直すには、消した・替えた原典の表示をヘッダーへ戻すか、新しいファイルに求められた第三者の表示を足すか、"
    "一覧に足した行を消す（main の版に戻す）。\n"
    "表示を替える正当な理由（原典の付け替えなど）があるときは、例外を足さず、レビュー担当経由でオーナーに上げて決めてもらう。"
)


def git(repo, *args, check=True):
    return subprocess.run(["git", "-C", str(repo), *args], check=check, capture_output=True, text=True)


def first_parent(repo):
    """HEAD のコミットの第1親。浅い checkout でもコミットの見出しから読める。"""
    header = git(repo, "cat-file", "commit", "HEAD", check=False).stdout
    parents = [line.split()[1] for line in header.split("\n\n", 1)[0].splitlines() if line.startswith("parent ")]
    return parents[0] if parents else None


def resolve_base(repo, explicit):
    pull_request = os.environ.get("GITHUB_EVENT_NAME") == "pull_request"
    candidates = [explicit, first_parent(repo) if pull_request else None, os.environ.get("MBT_BASE_SHA")]
    for sha in candidates:
        if sha and sha != ZERO_SHA:
            if git(repo, "cat-file", "-e", f"{sha}^{{commit}}", check=False).returncode != 0:
                git(repo, "fetch", "--no-tags", "--depth=1", "origin", sha, check=False)
            return sha
    for ref in ("refs/remotes/origin/main", "refs/heads/main"):
        found = git(repo, "merge-base", "HEAD", ref, check=False)
        if found.returncode == 0:
            return found.stdout.strip()
    # 浅い checkout（CI の手動実行など）では main を取ってきて、その先端と比べる。
    if git(repo, "fetch", "--no-tags", "--depth=1", "origin", "main", check=False).returncode == 0:
        return git(repo, "rev-parse", "FETCH_HEAD").stdout.strip()
    raise SystemExit("base を決められない（--base を渡す）")


def changed_rust_files(repo, base):
    """base から作業ツリーまでに足した・変えた・移した crates の .rs を (状態, base のパス, 今のパス) で返す。"""
    out = git(repo, "diff", "--name-status", "-z", "-M", base, "--", "crates").stdout.split("\0")
    changes = []
    i = 0
    while i < len(out) and out[i]:
        status = out[i]
        if status[0] in "RC":
            old, new = out[i + 1], out[i + 2]
            i += 3
        else:
            old = new = out[i + 1]
            i += 2
        if not new.endswith(".rs") or status[0] == "D":
            continue
        changes.append((status[0], old if status[0] != "A" else None, new))
    new_to_old_dir = crate_move_map(repo, base)
    if not new_to_old_dir:
        return changes
    resolved = []
    for status, old, new in changes:
        if old is None:
            candidate = moved_crate_source(new, new_to_old_dir)
            if (
                candidate is not None
                and not os.path.lexists(repo / candidate)
                and git(repo, "cat-file", "-e", f"{base}:{candidate}", check=False).returncode == 0
            ):
                resolved.append(("R", candidate, new))
                continue
        resolved.append((status, old, new))
    return resolved


def notice_lines(text):
    try:
        parsed = parse_header(text, allowed_external=EXTERNAL_EXPRESSIONS)
    except HeaderError:
        return None
    if parsed.state not in ("APACHE", "EXTERNAL"):
        return None
    return header_notice_lines(parsed)


def keeps_lines(before, after):
    """before の行が、after にそのままの順で残っているか（足した行は許す）。"""
    remaining = iter(after or ())
    return all(any(line == other for other in remaining) for line in before)


def is_reviewed_original(text, digest):
    """original-apache.tsv に今の内容の証跡がある自作のファイルか。"""
    try:
        return original_apache(text, digest) == text
    except HeaderError:
        return False


def lost_notice_errors(repo, base, changes):
    new_to_old_dir = crate_move_map(repo, base)
    evidence = read_evidence(repo, load_decisions(repo / DECISIONS_DEFAULT))
    errors = []
    for status, old, new in changes:
        predecessors = []
        if old is not None:
            predecessors.append(old)
        if new_to_old_dir:
            candidate = moved_crate_source(new, new_to_old_dir)
            if (
                candidate is not None
                and candidate != old
                and not os.path.lexists(repo / candidate)
                and git(repo, "cat-file", "-e", f"{base}:{candidate}", check=False).returncode == 0
            ):
                predecessors.append(candidate)
        if not predecessors:
            continue
        current = (repo / new).read_text(encoding="utf-8", errors="replace")
        after = notice_lines(current)
        for pred in predecessors:
            shown = git(repo, "show", f"{base}:{pred}", check=False)
            if shown.returncode != 0:
                continue
            moved = "" if pred == new else f"（base では {pred}）"
            if has_project_header(shown.stdout) and not has_project_header(current):
                errors.append(f"original-header-lost {new}{moved}: base にあった自作のヘッダーを消したか替えた")
            before = notice_lines(shown.stdout)
            if not before or keeps_lines(before, after):
                continue
            if before == DEFAULT_PEKKO_NOTICE_LINES and is_reviewed_original(current, evidence.get(new)):
                continue
            errors.append(f"notice-lost {new}{moved}: base のヘッダーにあった原典の表示を消したか替えた")
    return errors


def manifest_rows(text):
    rows = csv.DictReader(io.StringIO(text), delimiter="\t", quoting=csv.QUOTE_NONE)
    return {row["path"]: row for row in rows if row.get("path")}


def added_row_errors(repo, base):
    """base の一覧に無い path の行を、今の一覧に足していないか（#1416）。中身を変えない `git mv`（#1077）と同一クレートの移動（#2184）の行の付け替えは許す。"""
    current = repo / MANIFEST
    shown = git(repo, "show", f"{base}:{MANIFEST}", check=False)
    if not current.is_file() or shown.returncode != 0:
        return []
    now = manifest_rows(current.read_text(encoding="utf-8"))
    before = manifest_rows(shown.stdout)
    added = now.keys() - before.keys()
    moves = pure_renames(repo, base, added, before.keys() - now.keys())
    return [
        f"manifest-row-added {path}: {MANIFEST} に行を足さない（新しいファイルはヘッダーと上の確かめで足りる。#1416。"
        "中身を変えずに git mv したファイル、または同じパッケージ名のクレートごと移動したファイルなら、元の行の path だけを書き換える。#1077・#2184）"
        for path in sorted(added)
        if path not in moves or {**now[path], "path": moves[path]} != before[moves[path]]
    ]


def third_party_errors(repo, new_files, pekko_repo):
    """新しいファイルに、分類スクリプトが求める第三者の表示があるか。"""
    if not new_files:
        return []
    from classify_file_origin import inherit_notices, ledger_index
    from header_core import strip_header_for_scan
    from origin_evidence import classify, evidence_path
    from origin_pekko import open_pekko, source_files, third_party_evidence

    errors = []
    ledger = ledger_index(repo)
    with open_pekko(pekko_repo) as pekko:

        def labels_for(rel):
            text = strip_header_for_scan((repo / rel).read_text(encoding="utf-8", errors="replace"))
            verdict, kind, snippet, _flag, _reason = classify(rel, text, "crates", ledger, pekko)
            if verdict != "Pekko 由来":
                return []
            hinted = [p for p in (evidence_path(snippet), snippet if kind == "原典同名" else None) if p]
            sources = source_files(text, ledger.get(rel), hinted, pekko)
            return third_party_evidence(text, sources, pekko.notices)

        for rel in new_files:
            labels = labels_for(rel)
            root = str(Path(rel).parent) + ".rs"
            if (repo / root).is_file():
                labels = inherit_notices(labels, labels_for(root))
            if not labels:
                continue
            try:
                parsed = parse_header((repo / rel).read_text(encoding="utf-8"), allowed_external=EXTERNAL_EXPRESSIONS)
            except HeaderError:
                continue
            if parsed.state == "UNRECOGNIZED" and parsed.spdx == SPDX_APACHE:
                errors.append(f"origin-conflict {rel}: original-apache requires {', '.join(labels)}")
                continue
            if parsed.state not in ("APACHE", "EXTERNAL"):
                continue
            for code, label in _check_c6(parsed, "", labels):
                errors.append(f"{code} {rel}: 第三者の表示 {label} がヘッダーに無い")
    return errors


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    repo_default = Path(__file__).resolve().parents[2]
    parser.add_argument("--repo", type=Path, default=repo_default)
    parser.add_argument(
        "--base",
        default=None,
        help="比べる base のコミット（既定は MBT_BASE_SHA、無ければ origin/main との merge-base）",
    )
    parser.add_argument("--pekko", type=Path, default=Path(os.environ.get("PEKKO_REPO") or repo_default / "pekko"))
    args = parser.parse_args(argv)
    repo = args.repo.resolve()
    base = resolve_base(repo, args.base)
    changes = changed_rust_files(repo, base)
    new_files = [new for status, old, new in changes if old is None]
    errors = (
        lost_notice_errors(repo, base, changes)
        + third_party_errors(repo, new_files, args.pekko.resolve())
        + added_row_errors(repo, base)
    )
    if errors:
        print(
            f"原典の帰属：base {base[:12]} から変えた .rs {len(changes)} 件のうち {len(errors)} 件が食い違う",
            file=sys.stderr,
        )
        print("\n".join(errors), file=sys.stderr)
        print(ESCALATE, file=sys.stderr)
        return 1
    print(
        f"原典の帰属：base {base[:12]} から変えた .rs {len(changes)} 件（新しいファイル {len(new_files)} 件）で食い違いは無い"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
