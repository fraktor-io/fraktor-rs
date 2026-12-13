#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Validate and aggregate formal-verification defect catches (N/M) (#2155).

Records live as one JSON file per defect under
``ledger/formal-verification-catches/<id>.json`` so concurrent PRs never
conflict on a single append-only ledger.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any

from formal_verification_catches_extract import (
    extract_from_runs,
    fetch_failed_runs,
    load_runs_from_file,
    render_candidates_markdown,
)

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_DIR = ROOT / "ledger" / "formal-verification-catches"
LEGACY_SINGLE_FILE = "formal-verification-catches.json"

PRE_MERGE_STAGES = ("dev", "ci-pr", "ci-merge-group")
DETECTION_STAGES = (*PRE_MERGE_STAGES, "post-merge")
FORMAL_METHODS = ("quint-test", "quint-run", "quint-verify", "mbt", "lean")
DETECTION_METHODS = (*FORMAL_METHODS, "other")

REQUIRED_KEYS = frozenset(
    {
        "id",
        "detected_at",
        "summary",
        "detection_stage",
        "detection_method",
        "target",
        "prevented_before_merge",
        "is_negative_control",
        "evidence",
    }
)
ALLOWED_KEYS = REQUIRED_KEYS | frozenset({"issue", "pr"})
PRIMARY_EVIDENCE_KEYS = ("commit", "fix_commit", "url", "command", "test", "log_excerpt")
ALLOWED_EVIDENCE_KEYS = frozenset({"detail", *PRIMARY_EVIDENCE_KEYS})

ID_RE = re.compile(r"^[a-z0-9][a-z0-9-]{2,95}$")
SHA_RE = re.compile(r"^[0-9a-f]{7,40}$")


class ValidationError(ValueError):
    """Raised when a catch record or directory violates the schema."""


@dataclass(frozen=True)
class CatchRecord:
    """Validated formal-verification defect catch record."""

    id: str
    detected_at: date
    summary: str
    detection_stage: str
    detection_method: str
    target: str
    prevented_before_merge: bool
    issue: int | None
    pr: int | None
    evidence: dict[str, str]
    source_path: str

    @property
    def is_formal_prevented(self) -> bool:
        return (
            self.prevented_before_merge
            and self.detection_stage in PRE_MERGE_STAGES
            and self.detection_method in FORMAL_METHODS
        )


def _require_non_empty_str(mapping: dict[str, Any], key: str, source: str) -> str:
    value = mapping.get(key)
    if not isinstance(value, str) or not value.strip():
        raise ValidationError(f"`{source}`: `{key}` は空でない文字列である必要があります")
    return value.strip()


def _parse_optional_pos_int(mapping: dict[str, Any], key: str, source: str) -> int | None:
    value = mapping.get(key)
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise ValidationError(f"`{source}`: `{key}` は正の整数または null である必要があります")
    return value


def _parse_iso_date(raw: str, key: str, source: str) -> date:
    if len(raw) != 10:
        raise ValidationError(f"`{source}`: `{key}` は YYYY-MM-DD 形式である必要があります: {raw!r}")
    try:
        return date.fromisoformat(raw)
    except ValueError as exc:
        raise ValidationError(f"`{source}`: `{key}` の日付が不正です: {raw!r}") from exc


def _parse_evidence(raw: Any, source: str) -> dict[str, str]:
    if not isinstance(raw, dict):
        raise ValidationError(f"`{source}`: `evidence` はオブジェクトである必要があります")
    unknown = sorted(set(raw) - ALLOWED_EVIDENCE_KEYS)
    if unknown:
        raise ValidationError(f"`{source}`: `evidence` に未定義キーがあります: {', '.join(unknown)}")
    parsed: dict[str, str] = {"detail": _require_non_empty_str(raw, "detail", source)}
    has_primary = False
    for key in PRIMARY_EVIDENCE_KEYS:
        if key not in raw or raw[key] is None:
            continue
        text = _require_non_empty_str(raw, key, source)
        if key in ("commit", "fix_commit") and not SHA_RE.match(text):
            raise ValidationError(f"`{source}`: `evidence.{key}` は 7〜40 桁の小文字 16 進 SHA である必要があります")
        if key == "url" and not text.startswith("https://"):
            raise ValidationError(f"`{source}`: `evidence.url` は https:// で始まる必要があります")
        parsed[key] = text
        has_primary = True
    if not has_primary:
        raise ValidationError(
            f"`{source}`: `evidence` には一次証拠（{', '.join(PRIMARY_EVIDENCE_KEYS)} のいずれか）が必須です"
        )
    return parsed


def parse_record(raw: Any, expected_id: str, source: str) -> CatchRecord:
    """Validate raw JSON data against the #2155 schema and return a CatchRecord."""
    if not isinstance(raw, dict):
        raise ValidationError(f"`{source}`: ルートは JSON オブジェクトである必要があります")
    missing = sorted(REQUIRED_KEYS - set(raw))
    if missing:
        raise ValidationError(f"`{source}`: 必須キーが不足しています: {', '.join(missing)}")
    unknown = sorted(set(raw) - ALLOWED_KEYS)
    if unknown:
        raise ValidationError(f"`{source}`: 未定義キーがあります: {', '.join(unknown)}")

    record_id = _require_non_empty_str(raw, "id", source)
    if not ID_RE.match(record_id):
        raise ValidationError(f"`{source}`: `id` の形式が不正です: {record_id!r}")
    if record_id != expected_id:
        raise ValidationError(f"`{source}`: ファイル名 `{expected_id}.json` と `id` (`{record_id}`) が一致しません")

    is_negative = raw["is_negative_control"]
    if not isinstance(is_negative, bool):
        raise ValidationError(f"`{source}`: `is_negative_control` は真偽値である必要があります")
    if is_negative:
        raise ValidationError(f"`{source}`: 負の対照テスト（is_negative_control: true）は記録できません")

    stage = _require_non_empty_str(raw, "detection_stage", source)
    if stage not in DETECTION_STAGES:
        raise ValidationError(f"`{source}`: `detection_stage` が不正です: {stage!r}")

    method = _require_non_empty_str(raw, "detection_method", source)
    if method not in DETECTION_METHODS:
        raise ValidationError(f"`{source}`: `detection_method` が不正です: {method!r}")

    prevented = raw["prevented_before_merge"]
    if not isinstance(prevented, bool):
        raise ValidationError(f"`{source}`: `prevented_before_merge` は真偽値である必要があります")
    expected_prevented = stage != "post-merge"
    if prevented is not expected_prevented:
        raise ValidationError(
            f"`{source}`: `detection_stage={stage}` のとき `prevented_before_merge` は {expected_prevented} である必要があります"
        )

    issue = _parse_optional_pos_int(raw, "issue", source)
    pr = _parse_optional_pos_int(raw, "pr", source)
    if issue is None and pr is None:
        raise ValidationError(f"`{source}`: `issue` または `pr` のいずれかは必須です")

    detected_at = _parse_iso_date(_require_non_empty_str(raw, "detected_at", source), "detected_at", source)
    return CatchRecord(
        id=record_id,
        detected_at=detected_at,
        summary=_require_non_empty_str(raw, "summary", source),
        detection_stage=stage,
        detection_method=method,
        target=_require_non_empty_str(raw, "target", source),
        prevented_before_merge=prevented,
        issue=issue,
        pr=pr,
        evidence=_parse_evidence(raw["evidence"], source),
        source_path=source,
    )


def load_records(directory: Path = DEFAULT_DIR) -> list[CatchRecord]:
    """Load and validate every `*.json` record under `directory`."""
    legacy_path = directory.parent / LEGACY_SINGLE_FILE
    if legacy_path.exists():
        raise ValidationError(
            f"`{legacy_path}` は使用禁止です。1 件 1 ファイルで `{directory}/<id>.json` に配置してください"
        )
    if not directory.is_dir():
        raise ValidationError(f"記録ディレクトリが存在しません: `{directory}`")
    records: list[CatchRecord] = []
    for path in sorted(directory.glob("*.json")):
        if not path.is_file():
            continue
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
        except json.JSONDecodeError as exc:
            raise ValidationError(f"`{path}` を JSON として読めません: {exc}") from exc
        records.append(parse_record(raw, path.stem, str(path)))
    return records


def _format_ratio(numerator: int, denominator: int) -> str:
    return f"{numerator}/{denominator}"


def _format_percent(numerator: int, denominator: int) -> str:
    if denominator == 0:
        return "N/A"
    return f"{(numerator / denominator) * 100:.1f}%"


def summarize_records(
    records: list[CatchRecord], since: date | None = None, until: date | None = None
) -> dict[str, Any]:
    """Aggregate N/M metrics and breakdowns over `records` within `[since, until]`."""
    in_period: list[CatchRecord] = []
    excluded_by_period = 0
    for record in records:
        if since is not None and record.detected_at < since:
            excluded_by_period += 1
            continue
        if until is not None and record.detected_at > until:
            excluded_by_period += 1
            continue
        in_period.append(record)
    in_period.sort(key=lambda r: (r.detected_at, r.id))

    total_m = len(in_period)
    prevented_n = sum(1 for r in in_period if r.is_formal_prevented)
    pre_merge_other = sum(1 for r in in_period if r.prevented_before_merge and r.detection_method == "other")
    post_merge_total = sum(1 for r in in_period if r.detection_stage == "post-merge")

    by_stage = {
        stage: {
            "count": sum(1 for r in in_period if r.detection_stage == stage),
            "formal_prevented": sum(1 for r in in_period if r.detection_stage == stage and r.is_formal_prevented),
            "ratio_of_m": _format_ratio(sum(1 for r in in_period if r.detection_stage == stage), total_m),
        }
        for stage in DETECTION_STAGES
    }
    by_method = {
        method: {
            "count": sum(1 for r in in_period if r.detection_method == method),
            "prevented_before_merge": sum(
                1 for r in in_period if r.detection_method == method and r.prevented_before_merge
            ),
            "ratio_of_m": _format_ratio(sum(1 for r in in_period if r.detection_method == method), total_m),
        }
        for method in DETECTION_METHODS
    }

    return {
        "period": {"since": since.isoformat() if since else None, "until": until.isoformat() if until else None},
        "metrics": {
            "n_formal_prevented": prevented_n,
            "m_total_defects": total_m,
            "ratio": _format_ratio(prevented_n, total_m),
            "rate": (prevented_n / total_m) if total_m > 0 else None,
            "percent": _format_percent(prevented_n, total_m),
            "pre_merge_other": pre_merge_other,
            "post_merge_total": post_merge_total,
            "excluded_by_period": excluded_by_period,
        },
        "definitions": {
            "numerator_n": "マージ前（dev / ci-pr / ci-merge-group）に形式検証（quint-test / quint-run / quint-verify / mbt / lean）で捕捉した欠陥件数",
            "denominator_m": "対象期間内に記録された有効な欠陥総数（負の対照・タイムアウト・ランナー障害・単なる構文整形ミスを除く）",
        },
        "by_stage": by_stage,
        "by_method": by_method,
        "records": [
            {
                "id": r.id,
                "detected_at": r.detected_at.isoformat(),
                "issue": r.issue,
                "pr": r.pr,
                "detection_stage": r.detection_stage,
                "detection_method": r.detection_method,
                "prevented_before_merge": r.prevented_before_merge,
                "is_formal_prevented": r.is_formal_prevented,
                "target": r.target,
                "summary": r.summary,
                "evidence": r.evidence,
            }
            for r in in_period
        ],
    }


def render_markdown(summary: dict[str, Any]) -> str:
    """Render the N/M summary as a human-readable Markdown table."""
    m = summary["metrics"]
    total_m = m["m_total_defects"]
    period = summary["period"]
    period_label = f"{period['since'] or '*'} 〜 {period['until'] or '*'}"
    lines = [
        "## 形式検証による未然防止件数（N/M）サマリ",
        "",
        f"- 対象期間: `{period_label}`（期間外除外: `{m['excluded_by_period']}` 件）",
        f"- **主指標 `N/M`**: **`{m['ratio']}`**（`{m['percent']}`）",
        f"- 内訳補助: マージ前 `other` 捕捉 `{m['pre_merge_other']}/{total_m}` 件 / マージ後発覚 `{m['post_merge_total']}/{total_m}` 件",
        f"- 分子 `N` 定義: {summary['definitions']['numerator_n']}",
        f"- 分母 `M` 定義: {summary['definitions']['denominator_m']}",
        "",
        "### 検出段階別内訳",
        "",
        "| 検出段階 | 件数 (k/M) | うち形式検証による未然防止 (n/M) |",
        "|---|---|---|",
    ]
    for stage in DETECTION_STAGES:
        row = summary["by_stage"][stage]
        lines.append(f"| `{stage}` | `{row['ratio_of_m']}` | `{row['formal_prevented']}/{total_m}` |")
    lines.extend(["", "### 検出手段別内訳", "", "| 検出手段 | 件数 (k/M) | うちマージ前捕捉 (n/M) |", "|---|---|---|"])
    for method in DETECTION_METHODS:
        row = summary["by_method"][method]
        lines.append(f"| `{method}` | `{row['ratio_of_m']}` | `{row['prevented_before_merge']}/{total_m}` |")
    lines.extend(
        [
            "",
            "### 記録一覧（一次証拠）",
            "",
            "| 日付 | ID | 段階 | 手段 | N計上 | 関連 | 一次証拠 |",
            "|---|---|---|---|---|---|---|",
        ]
    )
    for rec in summary["records"]:
        refs = " ".join(
            part
            for part in (f"#{rec['issue']}" if rec["issue"] else "", f"PR #{rec['pr']}" if rec["pr"] else "")
            if part
        )
        ev = rec["evidence"]
        primary = (
            ev.get("url") or ev.get("fix_commit") or ev.get("commit") or ev.get("test") or ev.get("command") or "-"
        )
        n_mark = "YES" if rec["is_formal_prevented"] else "NO"
        lines.append(
            f"| {rec['detected_at']} | `{rec['id']}` | `{rec['detection_stage']}` | `{rec['detection_method']}` "
            f"| `{n_mark}` | {refs} | {primary} |"
        )
    if not summary["records"]:
        lines.append("| - | - | - | - | - | - | 記録なし (0/0) |")
    return "\n".join(lines) + "\n"


def _cmd_check(args: argparse.Namespace) -> int:
    records = load_records(args.dir)
    sys.stdout.write(f"formal-verification-catches: {len(records)} records valid\n")
    return 0


def _cmd_report(args: argparse.Namespace) -> int:
    records = load_records(args.dir)
    since = _parse_iso_date(args.since, "--since", "cli") if args.since else None
    until = _parse_iso_date(args.until, "--until", "cli") if args.until else None
    summary = summarize_records(records, since=since, until=until)
    if args.format in ("markdown", "both"):
        sys.stdout.write(render_markdown(summary))
    if args.format == "both":
        sys.stdout.write("\n")
    if args.format in ("json", "both"):
        sys.stdout.write(json.dumps(summary, ensure_ascii=False, indent=2) + "\n")
    return 0


def _cmd_extract(args: argparse.Namespace) -> int:
    if args.input is not None:
        runs = load_runs_from_file(args.input)
    else:
        runs = fetch_failed_runs(args.repo, args.limit, include_logs=not args.no_logs)
    report = extract_from_runs(runs)
    if args.format == "json":
        sys.stdout.write(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
    else:
        sys.stdout.write(render_candidates_markdown(report))
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Validate and aggregate formal-verification defect catches (N/M).")
    sub = parser.add_subparsers(dest="command", required=True)

    check_p = sub.add_parser("check", help="Validate all catch records under the ledger directory.")
    check_p.add_argument("--dir", type=Path, default=DEFAULT_DIR)
    check_p.set_defaults(func=_cmd_check)

    report_p = sub.add_parser("report", help="Compute N/M summary tables in Markdown and/or JSON.")
    report_p.add_argument("--dir", type=Path, default=DEFAULT_DIR)
    report_p.add_argument("--format", choices=("markdown", "json", "both"), default="markdown")
    report_p.add_argument("--since", type=str, default=None, help="Start date inclusive (YYYY-MM-DD).")
    report_p.add_argument("--until", type=str, default=None, help="End date inclusive (YYYY-MM-DD).")
    report_p.set_defaults(func=_cmd_report)

    ext_p = sub.add_parser("extract-candidates", help="Extract formal-verification catch candidates from CI failures.")
    ext_p.add_argument("--input", type=Path, default=None, help="Path to local JSON array of failed run objects.")
    ext_p.add_argument("--repo", type=str, default="fraktor-io/fraktor-rs")
    ext_p.add_argument("--limit", type=int, default=30)
    ext_p.add_argument("--no-logs", action="store_true", help="Skip fetching failed job logs via gh run view.")
    ext_p.add_argument("--format", choices=("markdown", "json"), default="markdown")
    ext_p.set_defaults(func=_cmd_extract)
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        return args.func(args)
    except ValidationError as exc:
        sys.stderr.write(f"error: {exc}\n")
        return 1


if __name__ == "__main__":
    sys.exit(main())
