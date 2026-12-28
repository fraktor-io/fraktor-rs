#!/usr/bin/env python3
"""verify-green の機械ゲート（TAKT の system step から固定コマンドで呼ばれる）。

対象クレートは次の順で解決する（`resolve_crate`）:
  1. `--crate <name>` 引数
  2. `--response <path>` が指す応答ファイルの `crate:` 行
  3. 環境変数 TAKT_PREVIOUS_RESPONSE_FILE が指す応答ファイルの `crate:` 行
  4. 台帳 `ledger/nodes.yaml` のノード。crate は、`rust.crate` を持つ
     `status: red` ノードが 1 件のときだけ採用する。2 件以上は曖昧なので
     選ばずに失敗し、理由に候補の一覧を載せる。

`--response` が明示されているときは 2 で確定するか、そこでの失敗で打ち切る
（台帳へはフォールバックしない）。応答ファイルが無い・読み込みで例外になる
（ディレクトリ、権限、UTF-8 でない）・`crate:` 行が無い場合は、指定されたパスを
理由に含めて失敗させる。後続の 3・4 を通るのは
`--crate` と `--response` のどちらも指定されていない場合だけである。
`--crate` の値欠落も 2 以降へ進まずに失敗する。

`--response` のファイルが今回のノードの応答であることは、呼ぶ側が保証する。
verify_green は、ファイルがいつ、どのノードについて書かれたかを確かめない。

選ばれた crate の解決元は、JSON の `crate_source` に
`crate`／`response`／previous_response／ledger のいずれかで載る。応答由来か
台帳由来かを出力から判別できるようにするためである。

ローカルの Rust ビルドの停止中（scripts/local_rust_pause_guard.py、#817）は、最初の cargo の前で
all_pass=false・rust_build_paused=true と理由を出して止める（gates 無し）。ゲートと完了判定まで
進んだ出力も rust_build_paused=false を持つ。workflow の when() は無い鍵を読むと失敗するため。

機械ゲートをすべて実行して結果を JSON で出す。
終了コードは常に 0 で、合否は JSON の all_pass が持つ。

ゲートの一覧と中身は verify_green_gates.py にある。
"""

import json
import os
import re
import sys
from pathlib import Path

import verify_green_gates

REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT / "scripts"))
from local_rust_pause_guard import pause_reason  # noqa: E402


def crate_from_response(path: str, notes: list[str]) -> str | None:
    """応答ファイルの `crate:` 行を返す。読めない・無い場合は notes に理由を積む。"""
    if not path:
        notes.append("no response file to read a crate line")
        return None
    if not os.path.exists(path):
        notes.append(f"response file not found: {path}")
        return None
    try:
        text = open(path, encoding="utf-8").read()
    except (OSError, UnicodeDecodeError) as e:
        notes.append(f"cannot read response file: {path}: {type(e).__name__}: {e}")
        return None
    m = re.search(r"^crate:\s*(\S+)\s*$", text, re.MULTILINE)
    if not m:
        notes.append(f"response lacks a crate line: {path}")
        return None
    return m.group(1)


def crate_from_ledger(notes: list[str]) -> str | None:
    """台帳の red ノードの rust.crate を返す。

    `rust.crate` を持つ `status: red` ノードが 1 件のときだけ採用する。2 件以上は
    別ゴールや中断した実行の red と区別できず、選ぶと別クレートを検証してしまうため、
    候補の一覧を理由に積んで失敗させる。
    """
    ledger = "ledger/nodes.yaml"
    if not os.path.exists(ledger):
        notes.append(f"ledger not found: {ledger}")
        return None
    try:
        import yaml

        data = yaml.safe_load(open(ledger, encoding="utf-8"))
    except Exception as e:
        notes.append(f"ledger fallback failed: {type(e).__name__}: {e}")
        return None
    candidates = []
    for node in data.get("nodes", []):
        if node.get("status") == "red":
            crate = (node.get("rust") or {}).get("crate")
            if crate:
                candidates.append((node.get("id"), crate))
    if not candidates:
        notes.append("ledger has no red node with rust.crate")
        return None
    if len(candidates) > 1:
        listing = ", ".join(f"{node_id}={crate}" for node_id, crate in candidates)
        notes.append(f"ambiguous: {len(candidates)} red nodes with rust.crate ({listing}); pass --crate")
        return None
    return candidates[0][1]


def parse_args(argv: list[str]) -> tuple[str | None, str | None, list[str]]:
    """`--crate` と `--response` を取り出す。値の無い `--crate` は不正として理由を積む。"""
    crate: str | None = None
    response: str | None = None
    notes: list[str] = []
    i = 0
    while i < len(argv):
        arg = argv[i]
        if arg == "--crate":
            if i + 1 >= len(argv) or argv[i + 1].startswith("--"):
                notes.append("--crate requires a crate name")
            else:
                crate = argv[i + 1]
                i += 1
        elif arg == "--response":
            if i + 1 >= len(argv) or argv[i + 1].startswith("--"):
                notes.append("--response requires a file path")
            else:
                response = argv[i + 1]
                i += 1
        i += 1
    return crate, response, notes


CRATE_SOURCES = ("crate", "response", "previous_response", "ledger")


def resolve_crate(argv: list[str]) -> tuple[str | None, str, str | None]:
    """対象クレート名、特定できなかった場合の理由、解決元を返す。

    `--crate` は明示指定として最優先。値の無い `--crate` と、値のある
    `--response` で crate を確定できない場合は、そこで Fail Fast にして
    台帳フォールバックへ無言で戻らない。`--response` 未指定のときだけ
    TAKT_PREVIOUS_RESPONSE_FILE と台帳へ進む。
    """
    explicit, response, notes = parse_args(argv)
    if explicit:
        return explicit, "; ".join(notes), "crate"
    if "--crate requires a crate name" in notes:
        return None, "; ".join(notes), None
    if response:
        crate = crate_from_response(response, notes)
        return crate, "; ".join(notes), ("response" if crate else None)
    crate = crate_from_response(os.environ.get("TAKT_PREVIOUS_RESPONSE_FILE", ""), notes)
    if crate:
        return crate, "; ".join(notes), "previous_response"
    crate = crate_from_ledger(notes)
    return crate, "; ".join(notes), ("ledger" if crate else None)


def _response_info(argv: list[str], crate_source: str | None) -> dict:
    """Node/crate/test_file lines of the response that decided the crate."""
    _explicit, response, _notes = parse_args(argv)
    path = response
    if not path and crate_source == "previous_response":
        path = os.environ.get("TAKT_PREVIOUS_RESPONSE_FILE", "")
    info = {}
    if path and os.path.exists(path):
        try:
            text = open(path, encoding="utf-8").read()
        except (OSError, UnicodeDecodeError):
            return info
        for key in ("node", "crate", "test_file"):
            m = re.search(rf"^{key}:\s*(\S+)\s*$", text, re.MULTILINE)
            if m:
                info[key] = m.group(1)
    return info


def _is_mixed_row(node: dict) -> bool:
    """A row mixing ported cases with approved categories or carried cases.

    The mixed completion conditions apply to these rows only; a plain
    row keeps the legacy gate-only behaviour.
    """
    cases = node.get("cases") if isinstance(node.get("cases"), dict) else {}
    return any(isinstance(cases.get(key), list) and bool(cases[key]) for key in ("excluded", "not_built", "carried"))


def _static_targets(argv: list[str], crate: str, crate_source: str | None):
    """Resolve the ledger rows in scope and run the shared static check.

    Returns (ledger_rejected, detail, target_nodes). Scope follows the
    design: a response node selects its single row, the ledger fallback
    selects its red row, and an explicit crate (or a crate-only response)
    selects every registered row of that crate. A missing ledger file
    keeps the legacy gate-only behaviour of minimal workspaces.
    """
    ledger = Path("ledger/nodes.yaml")
    if not ledger.is_file():
        return False, "", [], set(), False
    try:
        import ledger_case_check
    except ImportError:
        return False, "", [], set(), False
    nodes, error = ledger_case_check.load_ledger(str(ledger))
    if error is not None:
        return True, error, [], set(), False
    info = _response_info(argv, crate_source)
    # An explicit --crate wins: a --response row must not narrow the check to
    # one row of the same crate (issue #463 A8).
    response_node = None if crate_source == "crate" else info.get("node")
    if response_node:
        matches = ledger_case_check.find_node(nodes, response_node)
        if len(matches) != 1:
            return True, f"{response_node}: the ledger has {len(matches)} rows with this id", [], set(), False
        target = matches[0]
        rust = target.get("rust") if isinstance(target.get("rust"), dict) else {}
        if rust.get("crate") is not None and rust.get("crate") != crate:
            return (
                True,
                (f"{response_node}: response crate {crate} does not match the ledger crate {rust.get('crate')}"),
                [],
                set(),
                False,
            )
        if info.get("test_file") and rust.get("test_file") is not None and rust.get("test_file") != info["test_file"]:
            return (
                True,
                (
                    f"{response_node}: response test_file {info['test_file']} does not "
                    f"match the ledger test_file {rust.get('test_file')}"
                ),
                [],
                set(),
                False,
            )
        targets = [target]
    elif crate_source == "ledger":
        targets = [
            n
            for n in nodes
            if isinstance(n, dict)
            and n.get("status") == "red"
            and isinstance(n.get("rust"), dict)
            and n["rust"].get("crate") == crate
        ]
        if len(targets) != 1:
            return True, f"ledger fallback row for crate {crate} is not unique", [], set(), False
    else:
        targets = [
            n
            for n in nodes
            if isinstance(n, dict) and isinstance(n.get("rust"), dict) and n["rust"].get("crate") == crate
        ]
    import pekko_baseline

    single = bool(response_node) or crate_source == "ledger"
    if single:
        completion_ids = {targets[0].get("id")} if targets and _is_mixed_row(targets[0]) else set()
    else:
        # A crate-wide check completes only the rows already saved as
        # green; a partial row of the same crate is not forced to
        # complete.
        completion_ids = {n.get("id") for n in targets if n.get("status") == "green" and _is_mixed_row(n)}
    errors = ledger_case_check.check_nodes(
        targets, Path.cwd(), pekko_baseline.source_root(), completion_ids=completion_ids
    )
    errors.extend(
        ledger_case_check.lineage_errors_for_nodes(
            str(ledger), nodes, [n.get("id") for n in targets if isinstance(n, dict)]
        )
    )
    if errors:
        return True, "; ".join(errors), targets, completion_ids, single
    return False, "", targets, completion_ids, single


def _outside_evidence(targets: list[dict]) -> tuple[bool, bool, str]:
    """Delegate to outside_evidence (kept in its own module for size)."""
    try:
        import outside_evidence
    except ImportError:
        return True, False, ""
    return outside_evidence.check(targets)


def _completion_for_single(crate: str, target: dict):
    """Delegate to mixed_completion (kept in its own module for size)."""
    import mixed_completion

    return mixed_completion.completion_for_single(crate, target)


def _emit(**payload: object) -> int:
    print(json.dumps(payload, ensure_ascii=False))
    return 0


def main(argv: list[str] | None = None) -> int:
    argv = sys.argv[1:] if argv is None else argv
    crate, notes, crate_source = resolve_crate(argv)
    if not crate:
        print(json.dumps({"all_pass": False, "detail": "cannot determine target crate: " + notes}))
        return 0
    common = {"crate": crate, "crate_source": crate_source}
    if (paused := pause_reason(os.environ)) is not None:
        return _emit(all_pass=False, rust_build_paused=True, ledger_rejected=False, detail=paused, **common)

    ledger_rejected, static_detail, targets, _completion_ids, single = _static_targets(argv, crate, crate_source)
    if ledger_rejected:
        return _emit(all_pass=False, ledger_rejected=True, detail=static_detail, **common)
    evidence_ok, evidence_rejected, evidence_detail = _outside_evidence(targets)
    if evidence_rejected:
        return _emit(all_pass=False, ledger_rejected=True, detail=evidence_detail, **common)
    completion = None
    judged = [t for t in targets if t.get("id") in _completion_ids]
    if single and len(targets) != 1:
        judged = []
    for target in judged[:1] if single else judged:
        kind, payload = _completion_for_single(crate, target)
        if kind != "ok":
            return _emit(
                all_pass=False, ledger_rejected=kind == "rejected", rust_build_paused=False, detail=payload, **common
            )
        completion = completion or payload
    gates = verify_green_gates.run_gates(crate)
    all_pass = evidence_ok and all(g["result"] in ("pass", "not_installed") for g in gates.values())
    result = {"all_pass": all_pass, **common, "ledger_rejected": False, "rust_build_paused": False, "gates": gates}
    if completion is not None:
        result.update(completion)
    if not evidence_ok:
        result["detail"] = evidence_detail
    return _emit(**result)


if __name__ == "__main__":
    raise SystemExit(main())
