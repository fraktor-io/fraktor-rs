"""#206 の線引きの作り直しで、原典の帰属を引き継ぐ（#1220、#1232 のオーナー裁定 B）。

作り直しは、原典の帰属を機械の判定で消したり替えたりしない。前の一覧の判定と、ファイルの
今のヘッダーにある表示を引き継ぐ（docs/design/issue-206-license-policy.md）。
"""

from header_core import header_notice_hash


def keep_pekko_verdicts(rows, previous):
    """前の一覧で Pekko 由来だった行は、機械の判定が自分で書いたでも、前の行の判定を
    引き継ぐ（#1220、#1232 のオーナー裁定 B）。帰属を機械の判定で消さない。自分で書いたに
    戻すのは、事実として自筆と確かめた行を人が直すときだけである。"""
    kept = []
    for row in rows:
        before = previous.get(row[0])
        if row[2] == "自分で書いた" and before and before.get("判定") == "Pekko 由来":
            row = (row[0], row[1]) + tuple(
                before[c] for c in ("判定", "根拠の種類", "根拠の中身", "要確認", "要確認の理由")
            )
        kept.append(row)
    return kept


def keep_header_notices(repo, rows, origins, hashes, previous, render):
    """今のヘッダーにある原典の表示を引き継ぐ（#1220、#1232 のオーナー裁定 B）。

    表示のハッシュを出す行で、ファイルに表示つきのヘッダーがあれば、ハッシュはそのヘッダーの
    ものにする。`原典ファイル` と `第三者の表示` は、前の行があれば前の行のまま残す。前の行が
    無ければ、機械の判定がそのヘッダーの表示になるときだけ機械の判定を使い、ならなければ
    `原典ファイル` を空にする（ハッシュが同じになる別の原典を当てて、誰も決めていない帰属を
    書かない）。機械の判定で表示を消したり替えたりしない。
    """
    for rel, scope, *_rest in rows:
        if scope != "crates" or not hashes[rel]:
            continue
        actual = header_notice_hash((repo / rel).read_text(encoding="utf-8", errors="replace"))
        if actual is None:
            continue
        before = previous.get(rel)
        if before:
            origins[rel] = (split_cell(before["原典ファイル"]), split_cell(before["第三者の表示"]))
        elif hashes[rel] != actual:
            origins[rel] = ([], origins[rel][1])
        hashes[rel] = actual
    return origins, hashes


def split_cell(value):
    return [item for item in value.split(";") if item]
