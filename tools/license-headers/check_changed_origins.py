#!/usr/bin/env python3
"""#1220・#1416：変えた crates の .rs ごとに、原典の帰属を base の版と比べて確かめる。

まとめた一覧（docs/design/issue-206-file-origin.tsv）を PR ごとに作り直して比べると、並行の
PR が同じ一覧を書き換えて毎回食い違う（#1416）。そこで、base から変わった .rs だけを見る。

- 既存のファイル（変えた・移した）：base のヘッダーにあった原典の表示を、消したり替えたり
  しない。表示を足すのはよい（base の表示の行が、そのままの順で残っていればよい）。
  ただし、docs/design/original-apache.tsv に今の内容の証跡がある自作のファイルは、自作のヘッダーへ直して
  よい（オーナー決定、#3532）。base の表示の著作権者が Lightbend だけで、base にも今にも、本文・台帳・モジュールの
  根に Pekko の根拠が無いときに限る。既定の表示でも、別の年の表示でも同じ（#4168）。base の一覧に行があれば、
  自作で Apache-2.0 の行のときだけ認める。
  また、本文が指す原典のどれにも Lightbend の表示が無ければ、その原典の ASF だけの表示へ直してよい（#4168）。
  base の版は、base での path とモジュールの根、base の台帳（ledger/nodes.yaml）と一覧で判定する。同じ変更で
  台帳や一覧の行を消しても、替えても、base の根拠は残る。原典を名指ししないファイルは、
  同じ名前の原典すべてと、根の原典も見る。
- Lightbend の表示を新しく付けたファイル：本文が Pekko を名指しするか、台帳に行があるか、移植元が確かな
  モジュールの根があること（unproven-notice、#4168）。「upstream」などの語や、原典と同じ名前だけでは足りない。
  base から Lightbend の表示があったファイルは見ない。
- Lightbend の表示を残すファイル：base にあった Pekko の根拠を弱めない（provenance-lost、#4168）。根拠を先の PR で
  消し、表示を次の PR で消す、という 2 段の変更を止める。名指し・台帳の行・移植マーカーのある根を、推測だけにも、無しにも
  しない。推測や一覧の行も、それだけが根拠なら消さない。Lightbend の表示を持つ原典につながっていたなら、そのつながりも残す。
  .rs を変えずに、台帳・一覧の行やモジュールの根だけを変えたときも見る。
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

根拠は分類スクリプト（案 B の引き継ぎ）と同じ規則で集め、Lightbend の表示を付けてよいか・直してよいかは
`xtask license-origin` が判定する（origin_verdict.py）。上に書いたもののほかに例外の仕組みは無い。
落ちたら直すか、表示を替える正当な理由があるならレビュー担当経由でオーナーに上げて決めてもらう。

使い方（リポジトリのルートで）:
    uv run --with pyyaml python3 tools/license-headers/check_changed_origins.py [--base <commit>]

base は、--base、pull_request の CI ではテストのマージコミット（HEAD）の第1親、環境変数 MBT_BASE_SHA
（merge group の base）、origin/main との merge-base の順で決める。pull_request の event の base.sha は第1親より
古いことがあり、その間に main へ入った変更を、この PR の変更と取り違えるため。原典は PEKKO_REPO か <repo>/pekko
（新しいファイルか、Lightbend の表示のあるファイルに関わる変更があるときだけ読む）。
"""

import argparse
import os
import subprocess
import sys
from functools import lru_cache, partial
from pathlib import Path

sys.path.append(str(Path(__file__).resolve().parents[2] / "scripts"))

from baseline_renames import crate_move_map, moved_crate_source, pure_renames  # noqa: E402
from header_check import _check_c6  # noqa: E402
from header_core import EXTERNAL_EXPRESSIONS, SPDX_APACHE, HeaderError, header_notice_lines, parse_header  # noqa: E402
from origin_decisions import DECISIONS_DEFAULT, load_decisions  # noqa: E402
from original_apache import has_project_header, original_apache, read_evidence  # noqa: E402
from provenance import Provenance, module_root  # noqa: E402
from source_tree import LEDGER, MANIFEST, Tree, Version, manifest_rows  # noqa: E402

ZERO_SHA = "0" * 40
ESCALATE = (
    "直すには、消した・替えた原典の表示をヘッダーへ戻すか、新しいファイルに求められた第三者の表示を足すか、"
    "一覧に足した行を消す（main の版に戻す）。\n"
    "unproven-notice は、自作なら docs/design/original-apache.tsv に証跡を足して `--kind original-apache` のヘッダーに替え、"
    "移植なら本文に原典のパスを書く（例：`//! Ported from Pekko `<原典のパス>`.`）。\n"
    "provenance-lost は、本文に原典のパスを書くか、消した台帳・一覧の行やモジュールの根の移植マーカーを戻す。\n"
    "表示を替える・根拠を消す正当な理由（原典の付け替えなど）があるときは、例外を足さず、レビュー担当経由でオーナーに上げて決めてもらう。"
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


def base_text(repo, base, rel):
    """base の版の本文。base に無い path なら None。"""
    shown = git(repo, "show", f"{base}:{rel}", check=False)
    return shown.stdout if shown.returncode == 0 else None


@lru_cache(maxsize=None)
def tree_of(repo, base):
    """base のコミットの Tree。"""
    return Tree(partial(base_text, repo, base))


def base_versions(repo, base, changes):
    """変えたファイルごとに (今のパス, 今の本文, [(base のパス, base の本文)]) を返す。"""
    new_to_old_dir = crate_move_map(repo, base)
    for _status, old, new in changes:
        predecessors = [] if old is None else [old]
        candidate = moved_crate_source(new, new_to_old_dir) if new_to_old_dir else None
        if candidate not in (None, old) and not os.path.lexists(repo / candidate):
            predecessors.append(candidate)
        shown = [(pred, base_text(repo, base, pred)) for pred in predecessors]
        versions = [(pred, text) for pred, text in shown if text is not None]
        yield new, (repo / new).read_text(encoding="utf-8", errors="replace"), versions


def lost_notice_errors(repo, base, changes, provenance):
    evidence = read_evidence(repo, load_decisions(repo / DECISIONS_DEFAULT))
    base_tree = tree_of(repo, base)
    errors = []
    for new, current, versions in base_versions(repo, base, changes):
        after = notice_lines(current)
        for pred, shown in versions:
            moved = "" if pred == new else f"（base では {pred}）"
            if has_project_header(shown) and not has_project_header(current):
                errors.append(f"original-header-lost {new}{moved}: base にあった自作のヘッダーを消したか替えた")
            before = notice_lines(shown)
            if not before or keeps_lines(before, after):
                continue
            reason = ""
            both = [Version(pred, shown, base_tree), provenance.working(new, current)]
            if is_reviewed_original(current, evidence.get(new)):
                if provenance.may_leave_pekko(both, before):
                    continue
            else:
                refusal = provenance.lightbend_refusal(both, before, after)
                if refusal is None:
                    continue
                reason = f"（{refusal}）"
            errors.append(f"notice-lost {new}{moved}: base のヘッダーにあった原典の表示を消したか替えた{reason}")
    return errors


def changed_records(before, now):
    """台帳か一覧の行が base と今で違うファイルのパス。"""
    pairs = [(before.manifest, now.manifest)]
    if before.read(LEDGER) != now.read(LEDGER):
        pairs.append((before.ledger, now.ledger))
    return {rel for old, new in pairs for rel in old.keys() | new.keys() if old.get(rel) != new.get(rel)}


def untouched_files(repo, base, changes, working_tree):
    """.rs は変えていないが、台帳・一覧の行か、モジュールの根の根拠が変わりうるファイルを、変更の形で返す。"""
    diff = git(repo, "diff", "--name-only", "--no-renames", "-z", base, "--", "crates").stdout.split("\0")
    affected = {*diff, *changed_records(tree_of(repo, base), working_tree)}
    parts = {
        str(path.relative_to(repo))
        for rel in affected
        if rel.endswith(".rs")
        for path in (repo / rel).with_suffix("").glob("*.rs")
    }
    found = affected | {part for part in parts if module_root(part)}
    found -= {new for _status, _old, new in changes}
    return [
        ("M", rel, rel)
        for rel in sorted(found)
        if rel.startswith("crates/") and rel.endswith(".rs") and (repo / rel).is_file()
    ]


def lost_provenance_errors(repo, base, changes, provenance):
    """Lightbend の表示を残すファイルから、Pekko の根拠だけを消していないか（#4168）。"""
    errors = []
    judged = [*changes, *untouched_files(repo, base, changes, provenance.working_tree)]
    for new, current, versions in base_versions(repo, base, judged):
        after = notice_lines(current)
        for pred, shown in versions:
            old = Version(pred, shown, tree_of(repo, base))
            refusal = provenance.keep_refusal(old, provenance.working(new, current), notice_lines(shown), after)
            if refusal is not None:
                moved = "" if pred == new else f"（base では {pred}）"
                errors.append(f"provenance-lost {new}{moved}: 表示を残して Pekko の根拠を消した（{refusal}）")
    return errors


def unproven_notice_errors(repo, base, changes, provenance):
    """base に無かった Lightbend の表示を、Pekko の根拠の無いファイルへ付けていないか（#4168）。"""
    errors = []
    for new, current, versions in base_versions(repo, base, changes):
        after = notice_lines(current)
        shown = [notice_lines(text) or () for _pred, text in versions]
        if not after or after in shown:
            continue
        verdict = provenance.gain_verdict(provenance.working(new, current), after, sum(shown, ()))
        if verdict != "accepted":
            errors.append(f"unproven-notice {new}: Pekko の根拠が無いファイルに Lightbend の表示を付けた")
    return errors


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


def third_party_errors(repo, new_files, provenance):
    """新しいファイルに、分類スクリプトが求める第三者の表示があるか。"""
    errors = []
    for rel in new_files:
        labels = provenance.third_party_labels(rel, (repo / rel).read_text(encoding="utf-8", errors="replace"))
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
    with Provenance(repo, args.pekko.resolve()) as provenance:
        errors = (
            lost_notice_errors(repo, base, changes, provenance)
            + lost_provenance_errors(repo, base, changes, provenance)
            + unproven_notice_errors(repo, base, changes, provenance)
            + third_party_errors(repo, new_files, provenance)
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
