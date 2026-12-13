#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Counts direct `spin::Mutex` uses per non-test file in `fraktor-actor-kernel` (#1979).

Fails when a file exceeds its per-file baseline (0 for any file not listed),
when the baseline is raised above the base commit, or when the exclusion list
contains any entry not approved by the owner.

Usage:
    python3 scripts/check_direct_spin_mutex.py [--root DIR] [--base REF] [--update]
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import subprocess
import sys
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from direct_spin_mutex_scan import (  # noqa: E402
    Occurrence,
    SpinImports,
    count_direct_spin_mutex,
    is_test_file,
    parse_spin_imports,
    strip_comments_and_literals,
)

ROOT = Path(__file__).resolve().parents[1]
KERNEL_SRC_REL = Path("crates/fraktor-actor-kernel/src")
DEFAULT_BASELINE_REL = Path("scripts/direct-spin-mutex-baseline.json")
DEFAULT_EXCLUSIONS_REL = Path("scripts/direct-spin-mutex-exclusions.json")
REQUIRED_NOTICE = "この一覧に足すにはオーナーの許可が要る"
FIX_HINT = (
    'LockCell を使う（`LockCell::new(factory.new_lock(), "<型>::<フィールド>", value)` で作り、'
    "`with` の閉区間で取る）。"
)

APPROVED_EXCLUSION_DIGESTS = frozenset(
    {
        "1b8ef506546654da81651ab9c36707da8be41897190035e890cfca093bbc96f4",  # kernel-sync-lock
        "cabcb0ebb6ad29433a9ea63b05d17220082d7cbf17b56aeebcf988bd6e235e22",  # spin-raw-lock
        "bcc541bb746849cb366a541a91aba0f813d58befe9ce02e95cb4213a9e9629c6",  # gated-executor-permit
    }
)

__all__ = [
    "APPROVED_EXCLUSION_DIGESTS",
    "DEFAULT_BASELINE_REL",
    "DEFAULT_EXCLUSIONS_REL",
    "FIX_HINT",
    "Occurrence",
    "REQUIRED_NOTICE",
    "SpinImports",
    "check_repository",
    "count_direct_spin_mutex",
    "detect_base_ref",
    "discover_kernel_files",
    "entry_digest",
    "is_test_file",
    "load_and_validate_exclusions",
    "load_baseline",
    "parse_spin_imports",
    "strip_comments_and_literals",
    "update_baseline_lower_only",
]


def entry_digest(entry: dict[str, object]) -> str:
    locations = entry.get("locations")
    if not isinstance(locations, list):
        raise ValueError("exclusion entry missing locations list")
    normalized = []
    for loc in locations:
        if not isinstance(loc, dict) or not isinstance(loc.get("path"), str) or not isinstance(loc.get("lines"), list):
            raise ValueError("exclusion location must have path and lines")
        normalized.append({"path": loc["path"], "lines": [str(line).strip() for line in loc["lines"]]})
    payload = {"id": str(entry.get("id", "")), "locations": normalized}
    raw = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def load_baseline(path: Path) -> dict[str, int]:
    raw = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(raw, dict) or not isinstance(raw.get("files"), dict):
        raise ValueError(f"{path}: expected JSON object with 'files' mapping")
    result: dict[str, int] = {}
    for file_path, count in raw["files"].items():
        if not isinstance(file_path, str) or not isinstance(count, int) or isinstance(count, bool) or count < 0:
            raise ValueError(f"{path}: invalid baseline entry for {file_path!r}")
        result[file_path] = count
    return result


def load_and_validate_exclusions(
    path: Path, approved_digests: frozenset[str] = APPROVED_EXCLUSION_DIGESTS
) -> tuple[dict[str, Counter[str]], list[str]]:
    raw = json.loads(path.read_text(encoding="utf-8"))
    errors: list[str] = []
    if not isinstance(raw, dict):
        return {}, [f"{path}: expected JSON object"]
    notice = raw.get("notice")
    if not isinstance(notice, str) or REQUIRED_NOTICE not in notice:
        errors.append(f"{path}: 先頭の notice に「{REQUIRED_NOTICE}」が必要です")
    entries = raw.get("entries")
    if not isinstance(entries, list):
        return {}, errors + [f"{path}: entries list is missing"]

    by_file: dict[str, Counter[str]] = {}
    seen_ids: set[str] = set()
    for entry in entries:
        if not isinstance(entry, dict):
            errors.append(f"{path}: entry must be an object")
            continue
        eid = str(entry.get("id", "<missing>"))
        if eid in seen_ids:
            errors.append(f"{path}: duplicate exclusion id {eid!r}")
        seen_ids.add(eid)
        try:
            digest = entry_digest(entry)
        except ValueError as err:
            errors.append(f"{path}: invalid entry {eid!r}: {err}")
            continue
        if digest not in approved_digests:
            errors.append(f"{path}: 未承認の除外項目 {eid!r}（digest {digest[:12]}）。{REQUIRED_NOTICE}。")
            continue
        for loc in entry["locations"]:
            by_file.setdefault(loc["path"], Counter()).update(line.strip() for line in loc["lines"])
    return by_file, errors


def discover_kernel_files(root: Path) -> list[Path]:
    base = root / KERNEL_SRC_REL
    if not base.exists():
        return []
    return sorted(path for path in base.rglob("*.rs") if not is_test_file(path.relative_to(base)))


def _git_output(root: Path, *args: str) -> str | None:
    result = subprocess.run(["git", "-C", str(root), *args], capture_output=True, text=True)
    return result.stdout if result.returncode == 0 else None


def detect_base_ref(root: Path, explicit_base: str | None) -> str | None:
    if explicit_base:
        return explicit_base
    if os.environ.get("GITHUB_EVENT_NAME") == "pull_request":
        parent = _git_output(root, "rev-parse", "--verify", "HEAD^1")
        if parent:
            return parent.strip()
    mbt_base = os.environ.get("MBT_BASE_SHA")
    if mbt_base:
        return mbt_base
    for ref in ("refs/remotes/origin/main", "refs/heads/main"):
        merged = _git_output(root, "merge-base", "HEAD", ref)
        if merged:
            return merged.strip()
    return None


def _git_show_text(root: Path, rev: str, rel_path: str) -> str | None:
    return _git_output(root, "show", f"{rev}:{rel_path}")


def load_base_baseline(root: Path, base_ref: str | None, baseline_rel: str) -> dict[str, int] | None:
    if not base_ref:
        return None
    raw_text = _git_show_text(root, base_ref, baseline_rel)
    if raw_text is None:
        return None
    raw = json.loads(raw_text)
    files = raw.get("files", {}) if isinstance(raw, dict) else {}
    return {str(k): int(v) for k, v in files.items()}


def _effective_limit(
    root: Path,
    rel: str,
    baseline_limit: int,
    base_ref: str | None,
    base_baseline: dict[str, int] | None,
    file_exclusions: Counter[str] | None,
) -> int:
    if baseline_limit == 0:
        return 0
    if not base_ref or base_baseline is None:
        return baseline_limit
    base_text = _git_show_text(root, base_ref, rel)
    if base_text is None:
        return 0
    base_occ, _ = count_direct_spin_mutex(base_text, file_exclusions)
    return min(baseline_limit, len(base_occ))


def check_repository(
    root: Path,
    baseline_path: Path,
    exclusions_path: Path,
    base_ref: str | None = None,
    approved_digests: frozenset[str] = APPROVED_EXCLUSION_DIGESTS,
) -> tuple[list[str], list[str], dict[str, int]]:
    errors: list[str] = []
    notices: list[str] = []

    baseline = load_baseline(baseline_path)
    exclusions, excl_errors = load_and_validate_exclusions(exclusions_path, approved_digests)
    errors.extend(excl_errors)

    try:
        baseline_rel = baseline_path.relative_to(root).as_posix()
    except ValueError:
        baseline_rel = DEFAULT_BASELINE_REL.as_posix()
    base_baseline = load_base_baseline(root, base_ref, baseline_rel)

    if base_baseline is not None:
        for file_path, count in sorted(baseline.items()):
            base_count = base_baseline.get(file_path, 0)
            if count > base_count:
                errors.append(
                    f"{baseline_rel}: {file_path} の基準を {base_count} から {count} に上げられません（基準は下げるだけ）。"
                )

    counts: dict[str, int] = {}
    checked_paths: set[str] = set()
    for target in discover_kernel_files(root):
        rel = target.relative_to(root).as_posix()
        checked_paths.add(rel)
        text = target.read_text(encoding="utf-8")
        occurrences, unmatched = count_direct_spin_mutex(text, exclusions.get(rel))
        counts[rel] = len(occurrences)
        for line, missing_count in sorted(unmatched.items()):
            errors.append(f"{exclusions_path.name}: {rel} に除外行が見つかりません（不足 {missing_count} 件）: {line}")

        baseline_limit = baseline.get(rel, 0)
        limit = _effective_limit(root, rel, baseline_limit, base_ref, base_baseline, exclusions.get(rel))
        if len(occurrences) > limit:
            line_list = ", ".join(str(occ.line) for occ in occurrences)
            errors.append(
                f"{rel}: 直の spin::Mutex が {len(occurrences)} 件（基準 {limit} 件、行: {line_list}）。{FIX_HINT}"
            )
        elif len(occurrences) < baseline_limit:
            notices.append(
                f"{rel}: 直の spin::Mutex が {len(occurrences)} 件へ減少（基準 {baseline_limit} 件）。"
                f"{baseline_rel} の基準を引き下げてください（python3 scripts/check_direct_spin_mutex.py --update）。"
            )

    for rel, limit in sorted(baseline.items()):
        if rel not in checked_paths and limit > 0:
            notices.append(f"{rel}: ファイルが存在しません（基準 {limit} 件）。{baseline_rel} から削除してください。")
    for rel in sorted(exclusions):
        if rel not in checked_paths:
            errors.append(f"{exclusions_path.name}: 除外対象ファイルが存在しません: {rel}")

    return errors, notices, counts


def update_baseline_lower_only(baseline_path: Path, counts: dict[str, int]) -> bool:
    baseline = load_baseline(baseline_path)
    updated: dict[str, int] = {}
    changed = False
    for path, limit in sorted(baseline.items()):
        actual = counts.get(path, 0)
        new_limit = min(limit, actual)
        if new_limit != limit:
            changed = True
        if new_limit > 0:
            updated[path] = new_limit
    if changed:
        baseline_path.write_text(json.dumps({"files": updated}, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    return changed


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--root", type=Path, default=ROOT)
    parser.add_argument("--baseline", type=Path, default=None)
    parser.add_argument("--exclusions", type=Path, default=None)
    parser.add_argument("--base", default=None, help="base git ref for baseline-raise check")
    parser.add_argument("--no-base", action="store_true", help="skip git base comparison")
    parser.add_argument("--update", action="store_true", help="lower baseline entries that decreased")
    args = parser.parse_args(argv)

    root = args.root.resolve()
    baseline_path = args.baseline.resolve() if args.baseline else (root / DEFAULT_BASELINE_REL)
    exclusions_path = args.exclusions.resolve() if args.exclusions else (root / DEFAULT_EXCLUSIONS_REL)
    base_ref = None if args.no_base else detect_base_ref(root, args.base)

    try:
        errors, notices, counts = check_repository(root, baseline_path, exclusions_path, base_ref)
    except (OSError, json.JSONDecodeError, ValueError) as err:
        print(f"error: {err}", file=sys.stderr)
        return 2

    if args.update and not errors:
        if update_baseline_lower_only(baseline_path, counts):
            print(f"updated {baseline_path}")
        else:
            print("baseline already up to date")
        return 0

    for notice in notices:
        print(f"notice: {notice}")
    for error in errors:
        print(f"error: {error}", file=sys.stderr)

    nonzero = sum(1 for count in counts.values() if count > 0)
    total = sum(counts.values())
    print(
        f"direct spin::Mutex: checked {len(counts)} file(s), {total} occurrence(s) in {nonzero} file(s), "
        f"{len(errors)} error(s)"
    )
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
