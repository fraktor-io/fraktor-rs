#!/usr/bin/env python3
"""台帳 `cases.excluded` と `cases.not_built` の承認記録の読み込みと件数計算（verify_red から利用する）。

台帳の除外と作らない区分は「人間が承認した」ものだけを already_green の件数式へ加える。
このモジュールは、その承認記録の読み込み（重複・merge を拒否する厳格な SafeLoader）、
要素ごとの承認判定、対象ノードの件数計算を持つ。呼出し側の `verify_red` は
`count_excluded(node_id)` と `count_not_built(node_id)` の入口を保ち、呼出し時点の台帳パスを渡す。

PyYAML は読み込み処理の内部で import する。`record_already_green.py` は PyYAML なしの
`uv run python3` から起動され `verify_red` を import するため、このモジュールの
import だけでは PyYAML を要求しない。
"""

import datetime
import os
import re

# 台帳の除外要素が直下に持つ承認記録の形（approved_at は YYYY-MM-DD の暦日）。
APPROVED_AT = re.compile(r"\d{4}-\d{2}-\d{2}")


def ledger_loader():
    """台帳を読む専用の SafeLoader。timestamp を文字列にし、重複キーと merge を拒否する。

    既定の `yaml.SafeLoader` は `approved_at: 2026-02-30` のような引用なしの不正な暦日で
    ValueError を送出し、台帳全体の読み込みが失敗する。対象ノードの選択前に起きると、
    別ノードの誤記だけで対象ノードの承認済み除外を数えられなくなる。専用ローダでは
    timestamp を文字列として返し、暦日の妥当性は対象ノードの `approved_at` だけを
    `is_approved_by_human` で検証する（対象の不正日は fail closed、対象外は判定に影響しない）。
    共有の `yaml.SafeLoader` は変更しない。

    マッピングの重複キーは後勝ちで先の値を失わせるため、同じ `cases` に未承認の
    `excluded` を先、承認済みを後に書くと未承認が隠れる。merge キー (`<<`) は他ノードの
    承認記録を要素へ取り込む。alias (`*anchor`) は他ノードの承認済みマッピングを対象の
    除外要素としてそのまま複製する。いずれも「対象ノード/要素の直下に明示された記録だけを
    受理する」境界を破るので、読み込み境界で拒否する。標準の `construct_mapping` を
    小さく上書きし、(1) `flatten_mapping` の前に生の `node.value` のキーが merge タグなら
    拒否し、(2) `super().construct_mapping(node, deep=deep)` の結果キー数が元の項目数より
    少なければ（後勝ちの上書きが起きた）重複として拒否する。`compose_node` を上書きし、
    alias を構築する前に `AliasEvent` を拒否する（anchor の解決を待たずに落とす）。明示キー
    のみの通常マッピングは PyYAML 標準の構築をそのまま使い、キー数が一致するため受理する。
    拒否は既存の `yaml.YAMLError` 捕捉対象へ伝える。
    """
    import yaml

    class LedgerLoader(yaml.SafeLoader):
        def compose_node(self, parent, index):
            if self.check_event(yaml.AliasEvent):
                event = self.get_event()
                raise yaml.constructor.ConstructorError(
                    None, None, "found alias '*%s' (approval records must be explicit)" % event.anchor, event.start_mark
                )
            return super().compose_node(parent, index)

        def construct_mapping(self, node, deep=False):
            if isinstance(node, yaml.MappingNode):
                for key_node, _ in node.value:
                    if key_node.tag == "tag:yaml.org,2002:merge":
                        raise yaml.constructor.ConstructorError(
                            "while constructing a mapping",
                            node.start_mark,
                            "found merge key '<<' (approval records must be explicit)",
                            key_node.start_mark,
                        )
                entries = len(node.value)
            mapping = super().construct_mapping(node, deep=deep)
            if isinstance(node, yaml.MappingNode) and len(mapping) < entries:
                raise yaml.constructor.ConstructorError(
                    "while constructing a mapping",
                    node.start_mark,
                    "found duplicate key (%d entries collapsed to %d)" % (entries, len(mapping)),
                )
            return mapping

    LedgerLoader.add_constructor("tag:yaml.org,2002:timestamp", lambda loader, node: loader.construct_scalar(node))
    return LedgerLoader


def _find_node(ledger_path: str, node_id: str) -> dict | None:
    """台帳から対象ノードを返す。台帳が無い・読めない・ノードが無いときは None。"""
    if not os.path.exists(ledger_path):
        return None
    import yaml

    try:
        doc = yaml.load(open(ledger_path, encoding="utf-8").read(), Loader=ledger_loader())
    except (yaml.YAMLError, ValueError, OSError, UnicodeDecodeError):
        return None
    nodes = doc.get("nodes") if isinstance(doc, dict) else None
    if not isinstance(nodes, list):
        return None
    return next((n for n in nodes if isinstance(n, dict) and n.get("id") == node_id), None)


def _record_names(records: list) -> list[str]:
    """記録のケース名（前後の空白を除いたもの）を返す。名前が文字列でない要素は含まない。"""
    return [
        item["name"].strip()
        for item in records
        if isinstance(item, dict) and isinstance(item.get("name"), str) and item["name"].strip()
    ]


def _has_duplicate_names(records: list) -> bool:
    """同じケース名の記録が 2 件以上あるかを返す。"""
    names = _record_names(records)
    return len(names) != len(set(names))


def case_names_overlap(ledger_path: str, node_id: str) -> bool:
    """対象ノードの cases.excluded と cases.not_built に同じケース名があるかを返す。

    同じ原典ケースを除外と作らないの両方に記録すると、件数式が二重に数えて
    未移植のケースを見落とす。台帳が読めない・ノードが無いときは False を返す
    （その場合は count_excluded と count_not_built が None を返し、already_green
    にはならない）。
    """
    node = _find_node(ledger_path, node_id)
    if node is None:
        return False
    cases = node.get("cases")
    if not isinstance(cases, dict):
        return False
    excluded = cases.get("excluded")
    not_built = cases.get("not_built")
    if not isinstance(excluded, list) or not isinstance(not_built, list):
        return False
    return bool(set(_record_names(excluded)) & set(_record_names(not_built)))


def count_excluded(ledger_path: str, node_id: str) -> int | None:
    """台帳の対象ノードの cases.excluded の件数を返す。読めないときは None。

    excluded は人間が承認した除外の一覧である。要素は `name`・`reason` に加えて、
    人による承認記録 `approved_by`（空白以外の文字列）と `approved_at`
    （YYYY-MM-DD の暦日。引用なしの表記は `ledger_loader` が文字列として読む）を直下に持つ。
    承認記録が欠落・空欄・null・不正な日付・不正な型の要素が 1 件でもあれば None を返し、
    件数式（passed + excluded == original_cases）が成り立っても already_green にしない
    （既存の name/reason だけの要素も未承認として扱う）。要素の判定は is_valid_case_record
    で、reason の無い要素と、name の前後に空白のある要素も None にする。同じケース名の要素が
    重複していれば None を返す（同じケースを二重に数えない）。

    台帳を YAML として読み、対象ノードの `cases.excluded` だけを検査する。同じノードの
    `cases` の外にある `excluded` や、除外要素の下位（metadata など）にある承認欄は
    流用しない。`excluded:` が空配列・null なら 0。台帳が YAML として読めない、
    `cases` が無い、要素がマッピングでない、または `excluded` がリストでないときは None
    （除外の件数を確かめられないと判断する）。台帳が無い・ノードが無いときも None。
    重複したマッピングキーや merge キー (`<<`) を含む台帳も、専用ローダが読み込みを
    拒否するため None となる（先の未承認除外を隠す入力や、他ノードの承認記録の流用を
    件数に反映しない）。
    """
    node = _find_node(ledger_path, node_id)
    if node is None:
        return None
    cases = node.get("cases")
    if not isinstance(cases, dict) or "excluded" not in cases:
        return None
    excluded = cases["excluded"]
    if excluded is None:
        return 0
    if not isinstance(excluded, list):
        return None
    if not excluded:
        return 0
    if not all(is_valid_case_record(item, "excluded") for item in excluded):
        return None
    if _has_duplicate_names(excluded):
        return None
    return len(excluded)


def count_not_built(ledger_path: str, node_id: str) -> int | None:
    """台帳の対象ノードの cases.not_built の件数を返す。読めないときは None。

    作らない区分は、人間が承認した要素の一覧である。要素は `name`・`reason`・
    `alternative`（どれも空白以外の文字列）に加えて、除外と同じ人による承認記録
    （`approved_by` と `approved_at`）を直下に持つ。承認記録が欠落・不正な要素、
    文字列欄が欠けた要素が 1 件でもあれば None を返し、件数式
    （passed + excluded + not_built == original_cases）が成り立っても already_green に
    しない（未承認の作らない区分を green の根拠にしない）。要素の判定は is_valid_case_record
    で、name の前後に空白のある要素も None にする。同じケース名の要素が
    重複していれば None を返す（同じケースを二重に数えない）。

    `count_excluded` との違いは、欄そのものが無いノードの扱いだけである。作らない区分の
    欄は後から足されたため、欄が無い・null のノードは 0 件として扱う（除外の欄は全ノードに
    あるため、欠落は None のまま）。台帳が読めない・ノードが無い・`cases` がマッピングでない・
    `not_built` がリストでないときは None。
    """
    node = _find_node(ledger_path, node_id)
    if node is None:
        return None
    cases = node.get("cases")
    if not isinstance(cases, dict):
        return None
    not_built = cases.get("not_built")
    if not_built is None:
        return 0
    if not isinstance(not_built, list):
        return None
    if not all(is_valid_case_record(item, "not_built") for item in not_built):
        return None
    if _has_duplicate_names(not_built):
        return None
    return len(not_built)


def is_approved_by_human(item: dict) -> bool:
    """除外要素が人による承認記録（approved_by と approved_at）を直下に持つかを返す。

    `approved_at` は暦日だけを受理する。台帳は `ledger_loader` で読むため timestamp は
    文字列で届き、`\\d{4}-\\d{2}-\\d{2}` の暦日だけを受理する（時刻を含む timestamp や
    不正な暦日は文字列のまま一致せず拒否する）。
    """
    by = item.get("approved_by")
    if not isinstance(by, str) or not by.strip():
        return False
    at = item.get("approved_at")
    if not isinstance(at, str) or not APPROVED_AT.fullmatch(at):
        return False
    try:
        datetime.date.fromisoformat(at)
    except ValueError:
        return False
    return True


# 除外と作らないの要素が、name のほかに空白以外の文字列で持つ欄。
CASE_RECORD_TEXT_KEYS = {"excluded": ("reason",), "not_built": ("reason", "alternative")}


def is_case_name(value) -> bool:
    """ケース名は空白以外の文字列で、前後に空白を持たない（重複の判定をすり抜けさせない）。"""
    return isinstance(value, str) and bool(value.strip()) and value == value.strip()


def is_valid_case_record(item, kind: str) -> bool:
    """除外（kind="excluded"）か作らない（kind="not_built"）の1要素が記録の要件を満たすか（#1611）。

    要件は、マッピングで、name が is_case_name を満たし、CASE_RECORD_TEXT_KEYS の欄
    （除外は reason、作らないは reason と alternative）が空白以外の文字列で、人による
    承認記録（is_approved_by_human）を持つこと。ゴールの関門（rollup）、台帳の検査
    （ledger_case_fields._approved_names）、already_green の件数（count_excluded と
    count_not_built）、引き継ぎの検査（lineage）は、どれもこの関数で要素を判定する。
    """
    return (
        isinstance(item, dict)
        and is_case_name(item.get("name"))
        and all(isinstance(item.get(k), str) and bool(item[k].strip()) for k in CASE_RECORD_TEXT_KEYS[kind])
        and is_approved_by_human(item)
    )
