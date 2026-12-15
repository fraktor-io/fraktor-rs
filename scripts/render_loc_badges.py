#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Render Shields.io endpoint badges from `tokei --output json` (#502).

Usage: render_loc_badges.py <tokei.json> <output-dir>

Writes `loc.json` (Total.code) and `loc-rust.json` (Rust.code) into an existing
directory. Any malformed input exits non-zero before either file is written.
"""

from __future__ import annotations

import json
import sys
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Badge:
    file_name: str
    language: str
    label: str
    color: str


BADGES = (
    Badge("loc.json", "Total", "lines of code", "blue"),
    Badge("loc-rust.json", "Rust", "Rust lines of code", "orange"),
)


class InputError(Exception):
    pass


def format_count(count: int) -> str:
    """Round down so a badge never overstates the count."""
    if count < 1_000:
        return str(count)
    if count < 1_000_000:
        return f"{count // 1_000}k"
    tenths = count // 100_000
    whole, fraction = divmod(tenths, 10)
    return f"{whole}M" if fraction == 0 else f"{whole}.{fraction}M"


def code_count(report: object, language: str) -> int:
    entry = report.get(language) if isinstance(report, dict) else None
    if not isinstance(entry, dict):
        raise InputError(f"tokei report has no {language} object")
    count = entry.get("code")
    if isinstance(count, bool) or not isinstance(count, int) or count < 0:
        raise InputError(f"{language}.code must be a non-negative integer, got {count!r}")
    return count


def render(source: Path, out_dir: Path) -> None:
    if not out_dir.is_dir():
        raise InputError(f"{out_dir} is not a directory")
    try:
        text = source.read_text(encoding="utf-8")
    except OSError as err:
        raise InputError(f"cannot read {source}: {err.strerror}") from err
    except UnicodeDecodeError as err:
        raise InputError(f"{source} is not UTF-8: {err.reason}") from err
    try:
        report = json.loads(text)
    except json.JSONDecodeError as err:
        raise InputError(f"{source} is not valid JSON: {err}") from err
    if not isinstance(report, dict):
        raise InputError("tokei report top level must be an object")
    counts = [(badge, code_count(report, badge.language)) for badge in BADGES]
    for badge, count in counts:
        body = {"schemaVersion": 1, "label": badge.label, "message": format_count(count), "color": badge.color}
        (out_dir / badge.file_name).write_text(json.dumps(body, sort_keys=True) + "\n", encoding="utf-8")


def main(argv: list[str]) -> int:
    if len(argv) != 2:
        print("usage: render_loc_badges.py <tokei.json> <output-dir>", file=sys.stderr)
        return 2
    try:
        render(Path(argv[0]), Path(argv[1]))
    except InputError as err:
        print(f"render_loc_badges: {err}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
