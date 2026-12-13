# SPDX-License-Identifier: Apache-2.0
"""Markdown rendering helpers for ledger/tools/recount_supplement.py."""

import collections

from recount_supplement_data import CAPABILITIES, JAVA_SERIALIZATION, MODULE_MATRIX, STREAM_TESTKIT


def _append_table(out, headers, body):
    out.append("| " + " | ".join(headers) + " |")
    out.append("|" + "---|" * len(headers))
    for row in body:
        out.append("| " + " | ".join(str(cell) for cell in row) + " |")
    out.append("")


def render_markdown(rows, tier_tally, tier_scopes) -> str:
    def files_and_hits(name, scope=rows):
        hit = [r for r in scope if name in r["has"]]
        return len(hit), sum(r["occ"][name] for r in hit)

    out: list[str] = []
    ledger_total = sum(r["ledger"] for r in rows)
    tagged_total = sum(r["tagged"] for r in rows)
    tagged_rows = [r for r in rows if r["tagged"]]
    zero = [r for r in rows if r["ledger"] == 0]
    zero_tagged = [r for r in zero if r["tagged"]]
    zero_abstract = [r for r in zero if not r["tagged"] and r["abstract"]]
    modules = list(dict.fromkeys(r["mod"] for r in rows))

    out.append("## 要点\n")
    out.append(
        f"- 台帳のケース数は、{len(rows):,} ファイル中 {sum(1 for r in rows if r['ledger'] == r['recount']):,} ファイルで再現できた。"
    )
    out.append(
        f"- 台帳は `taggedAs` つきのケースを数えていない。該当は {len(tagged_rows)} ファイル、{tagged_total} ケースである。"
        f"台帳の合計 {ledger_total:,} に足すと {ledger_total + tagged_total:,} になる。"
    )
    out.append(
        f"- 台帳でケース数が 0 の {len(zero)} ファイルのうち、{len(zero_tagged)} ファイルは `taggedAs` つきのケースだけを持つ"
        f"（{sum(r['tagged'] for r in zero_tagged)} ケース）。"
    )
    for label, name in [
        ("`EventFilter` 系", "EventFilter"),
        ("typed の `expectMessage` 系", "expectMessage 系 (typed)"),
        ("stream の testkit 系", STREAM_TESTKIT),
    ]:
        files, hits = files_and_hits(name)
        out.append(f"- {label}は baseline の TestKit 一覧に無い。{files} ファイルに {hits:,} 箇所ある。")
    out.append("")

    out.append("## 1. ケース数\n")
    out.append("### モジュール別\n")
    out.append("`taggedAs` つきのケースを持つモジュールだけを挙げる。合計の行は全モジュールの値である。\n")
    body = []
    for mod in modules:
        rs = [r for r in rows if r["mod"] == mod]
        tagged = sum(r["tagged"] for r in rs)
        if tagged:
            ledger = sum(r["ledger"] for r in rs)
            body.append((f"`{mod}`", f"{ledger:,}", tagged, f"{ledger + tagged:,}"))
    body.sort(key=lambda row: -row[2])
    body.append(("合計", f"{ledger_total:,}", tagged_total, f"{ledger_total + tagged_total:,}"))
    _append_table(out, ["モジュール", "台帳のケース数", "`taggedAs` つき", "和"], body)

    out.append("### タグ別\n")
    out.append("1 つのケースに複数のタグが付く場合は、タグごとに数える。\n")
    _append_table(
        out, ["タグ", "ケース数"], collections.Counter(name for r in rows for name in r["tags"]).most_common()
    )

    out.append("### `taggedAs` つきのケースを持つファイル\n")
    _append_table(
        out,
        ["ファイル", "台帳のケース数", "`taggedAs` つき"],
        [
            (f"`{r['file']}`", r["ledger"], r["tagged"])
            for r in sorted(tagged_rows, key=lambda r: (-r["tagged"], r["file"]))
        ],
    )

    out.append("### 台帳でケース数が 0 のファイルの内訳\n")
    _append_table(
        out,
        ["内訳", "ファイル数"],
        [
            ("`taggedAs` つきのケースだけを持つ", len(zero_tagged)),
            ("abstract class か trait だけを宣言する", len(zero_abstract)),
            ("その他", len(zero) - len(zero_tagged) - len(zero_abstract)),
            ("合計", len(zero)),
        ],
    )
    out.append(
        "abstract class か trait だけを宣言するファイルは次のとおりである。`fixture` の候補だが、種別を変えるには人間の承認が要る。\n"
    )
    for r in sorted(zero_abstract, key=lambda r: r["file"]):
        out.append(f"- `{r['file']}`")
    out.append("")

    _append_capabilities(out, rows, modules, files_and_hits, tier_tally, tier_scopes)
    return "\n".join(out) + "\n"


def _append_capabilities(out, rows, modules, files_and_hits, tier_tally, tier_scopes):
    out.append("## 2. TestKit の能力\n")
    out.append("### 能力ごとの出現\n")
    out.append(
        "ファイル数は、その正規表現に 1 回以上一致したファイルの数である。"
        "「baseline の一覧」は、baseline の TestKit 一覧（11 項目）にその能力があるかどうかを示す。\n"
    )
    _append_table(
        out,
        ["分類", "能力", "正規表現", "ファイル数", "出現回数", "baseline の一覧"],
        [
            (
                c.group,
                c.name,
                "`" + c.pattern.replace("|", "\\|") + "`",
                *(f"{n:,}" for n in files_and_hits(c.name)),
                "あり" if c.in_baseline else "なし",
            )
            for c in CAPABILITIES
        ],
    )

    out.append("### モジュール別のファイル数\n")
    out.append("値は、その能力に 1 回以上一致したファイルの数である。\n")
    _append_table(
        out,
        ["モジュール", "ファイル数"] + [label for label, _ in MODULE_MATRIX],
        [
            (
                f"`{mod}`",
                sum(1 for r in rows if r["mod"] == mod),
                *(files_and_hits(name, [r for r in rows if r["mod"] == mod])[0] for _, name in MODULE_MATRIX),
            )
            for mod in modules
        ],
    )

    out.append("## 3. テスト基盤の層\n")
    out.append(
        "層は classic の TestKit の能力だけで定義する。層の番号は、ファイルが参照する能力のうち最も高い層である。\n"
    )
    out.append(
        "- 層なしは、ActorSystem、TestKit、TestProbe、ActorTestKit、StreamSpec などを 1 つも参照しないファイルである。"
    )
    for tier in (1, 2, 3):
        out.append(
            f"- 層 {tier} の能力は、" + "、".join(f"`{c.name}`" for c in CAPABILITIES if c.tier == tier) + " である。"
        )
    out.append("")
    body = []
    for label, pick in tier_scopes[:-1]:
        rs = [r for r in rows if pick(r)]
        tally = tier_tally(rs)
        body.append((label, len(rs), *(f"{tally[k][0]}（{tally[k][1]:,}）" for k in ("none", "1", "2", "3"))))
    _append_table(out, ["対象", "ファイル数", "層なし", "層 1", "層 2", "層 3"], body)
    none_files, none_cases = tier_tally([r for r in rows if r["mod"] != "docs"])["none"]
    out.append(
        f"括弧の中は台帳のケース数である。docs 以外の全体では、層なしは {none_files} ファイル（{none_cases:,} ケース）である。\n"
    )

    out.append("## 4. Java 直列化を参照するファイル\n")
    _append_table(
        out,
        ["ファイル", "出現回数"],
        [
            (f"`{r['file']}`", r["occ"][JAVA_SERIALIZATION])
            for r in sorted(rows, key=lambda r: r["file"])
            if JAVA_SERIALIZATION in r["has"]
        ],
    )
