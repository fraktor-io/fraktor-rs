#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Collect complexity and development metrics into Prometheus Exposition Format.

Uses only the Python standard library and the repository's `tools/syn-check`
binary. Optionally pushes the rendered `.prom` payload to a Prometheus
Pushgateway when `--pushgateway` is provided.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import urllib.error
import urllib.request
from collections import Counter
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
EXCLUDED_DIRS = frozenset({".git", "target", "node_modules", "pekko"})
PRE_MERGE_STAGES = frozenset({"dev", "ci-pr", "ci-merge-group"})
FORMAL_METHODS = frozenset({"quint-test", "quint-run", "quint-verify", "mbt", "lean"})


@dataclass(frozen=True)
class RepoMetrics:
    """Repository-level formal verification and porting progress metrics."""

    quint_specs_total: int
    quint_verify_targets_total: int
    mbt_replays_total: int
    lean_targets_total: int
    formal_catches_prevented: int
    formal_catches_total: int
    ledger_nodes_by_status: dict[str, int]
    ledger_cases_by_kind: dict[str, int]


def escape_label(raw: str) -> str:
    """Escape a Prometheus label value per the text exposition format."""
    return raw.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")


def count_qnt_specs(repo_root: Path) -> int:
    """Count `.qnt` specification files under `repo_root`, skipping build/vendor dirs."""
    count = 0
    for dirpath, dirnames, filenames in os.walk(repo_root):
        dirnames[:] = [d for d in dirnames if d not in EXCLUDED_DIRS and not d.startswith(".")]
        count += sum(1 for name in filenames if name.endswith(".qnt"))
    return count


def count_json_files(directory: Path) -> int:
    """Count top-level `*.json` files inside `directory`."""
    if not directory.is_dir():
        return 0
    return sum(1 for entry in directory.iterdir() if entry.is_file() and entry.suffix == ".json")


def count_formal_verification_catches(catches_dir: Path) -> tuple[int, int]:
    """Return `(prevented_n, total_m)` from `ledger/formal-verification-catches/*.json`."""
    if not catches_dir.is_dir():
        return 0, 0
    prevented = 0
    total = 0
    for path in sorted(catches_dir.glob("*.json")):
        if not path.is_file():
            continue
        record = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(record, dict) or record.get("is_negative_control") is True:
            continue
        total += 1
        if (
            record.get("prevented_before_merge") is True
            and record.get("detection_stage") in PRE_MERGE_STAGES
            and record.get("detection_method") in FORMAL_METHODS
        ):
            prevented += 1
    return prevented, total


def summarize_ledger_nodes(nodes_yaml: Path) -> tuple[dict[str, int], dict[str, int]]:
    """Lightweight stdlib-only parser for node statuses and case totals in `ledger/nodes.yaml`."""
    statuses: Counter[str] = Counter()
    cases: dict[str, int] = {"total": 0, "ported": 0, "passing": 0, "excluded": 0}
    if not nodes_yaml.is_file():
        return {}, cases

    in_cases = False
    in_excluded = False
    with nodes_yaml.open(encoding="utf-8") as handle:
        for raw_line in handle:
            line = raw_line.rstrip("\r\n")
            if line.startswith("- id:"):
                in_cases = False
                in_excluded = False
                continue
            if line.startswith("  status:"):
                status = line.split(":", 1)[1].strip().strip("'\"")
                if status:
                    statuses[status] += 1
                in_cases = False
                in_excluded = False
                continue
            if line == "  cases:":
                in_cases = True
                in_excluded = False
                continue
            if not in_cases:
                continue
            if not line.startswith("    "):
                in_cases = False
                in_excluded = False
                continue
            _accumulate_case_line(line, cases, in_excluded)
            if line.startswith("    excluded:"):
                in_excluded = not line.endswith("[]")
            elif not (line.startswith("    - ") or line.startswith("      ")):
                in_excluded = False

    return dict(sorted(statuses.items())), cases


def _accumulate_case_line(line: str, cases: dict[str, int], in_excluded: bool) -> None:
    if in_excluded and line.startswith("    - "):
        cases["excluded"] += 1
        return
    for key in ("total", "ported", "passing"):
        prefix = f"    {key}:"
        if line.startswith(prefix):
            raw = line[len(prefix) :].strip()
            if raw.isdigit():
                cases[key] += int(raw)
            return


def collect_repo_metrics(repo_root: Path) -> RepoMetrics:
    """Collect all repository-level metrics without external dependencies."""
    prevented, total = count_formal_verification_catches(repo_root / "ledger" / "formal-verification-catches")
    nodes_by_status, cases_by_kind = summarize_ledger_nodes(repo_root / "ledger" / "nodes.yaml")
    return RepoMetrics(
        quint_specs_total=count_qnt_specs(repo_root),
        quint_verify_targets_total=count_json_files(repo_root / "quint-verify"),
        mbt_replays_total=count_json_files(repo_root / "mbt-replays"),
        lean_targets_total=count_json_files(repo_root / "tools" / "lean" / "targets"),
        formal_catches_prevented=prevented,
        formal_catches_total=total,
        ledger_nodes_by_status=nodes_by_status,
        ledger_cases_by_kind=cases_by_kind,
    )


def render_repo_prometheus(metrics: RepoMetrics, repo: str = "fraktor-rs") -> str:
    """Render `RepoMetrics` into Prometheus Exposition Format."""
    label = escape_label(repo)
    lines = [
        "# HELP quint_specs_total Total number of Quint specification (.qnt) files in the repository.",
        "# TYPE quint_specs_total gauge",
        f'quint_specs_total{{repo="{label}"}} {metrics.quint_specs_total}',
        "# HELP quint_verify_targets_total Total number of Quint verify target definitions.",
        "# TYPE quint_verify_targets_total gauge",
        f'quint_verify_targets_total{{repo="{label}"}} {metrics.quint_verify_targets_total}',
        "# HELP mbt_replays_total Total number of MBT replay definitions.",
        "# TYPE mbt_replays_total gauge",
        f'mbt_replays_total{{repo="{label}"}} {metrics.mbt_replays_total}',
        "# HELP lean_targets_total Total number of Lean 4 verification targets.",
        "# TYPE lean_targets_total gauge",
        f'lean_targets_total{{repo="{label}"}} {metrics.lean_targets_total}',
        "# HELP formal_verification_catches_prevented Pre-merge defects prevented by formal verification (N).",
        "# TYPE formal_verification_catches_prevented gauge",
        f'formal_verification_catches_prevented{{repo="{label}"}} {metrics.formal_catches_prevented}',
        "# HELP formal_verification_catches_total Total recorded formal-verification defect catches (M).",
        "# TYPE formal_verification_catches_total gauge",
        f'formal_verification_catches_total{{repo="{label}"}} {metrics.formal_catches_total}',
        "# HELP ledger_nodes_total Number of porting ledger nodes grouped by status.",
        "# TYPE ledger_nodes_total gauge",
    ]
    for status, count in sorted(metrics.ledger_nodes_by_status.items()):
        lines.append(f'ledger_nodes_total{{repo="{label}",status="{escape_label(status)}"}} {count}')
    lines.extend(
        [
            "# HELP ledger_cases_total Porting ledger test cases grouped by accounting kind.",
            "# TYPE ledger_cases_total gauge",
        ]
    )
    for kind in ("total", "ported", "passing", "excluded"):
        lines.append(f'ledger_cases_total{{repo="{label}",kind="{kind}"}} {metrics.ledger_cases_by_kind.get(kind, 0)}')
    return "\n".join(lines) + "\n"


def run_syn_check_metrics(
    repo_root: Path, paths: list[str], output_format: str, repo: str, top: int, syn_check_bin: Path | None = None
) -> str:
    """Invoke `syn-check metrics` and return its stdout."""
    resolved_root = repo_root.resolve()
    if syn_check_bin is not None:
        cmd = [str(syn_check_bin.resolve())]
    else:
        manifest = resolved_root / "tools" / "syn-check" / "Cargo.toml"
        cmd = ["cargo", "run", "--quiet", "--locked", "--manifest-path", str(manifest), "--"]
    cmd.extend(["metrics", "--format", output_format, "--repo", repo, "--top", str(top), *paths])
    result = subprocess.run(cmd, cwd=resolved_root, check=True, capture_output=True, text=True)
    return result.stdout


def push_to_pushgateway(url: str, payload: str, timeout: float = 15.0) -> int:
    """Push Prometheus text exposition payload to a Pushgateway URL via HTTP PUT."""
    request = urllib.request.Request(
        url,
        data=payload.encode("utf-8"),
        headers={"Content-Type": "text/plain; version=0.0.4; charset=utf-8"},
        method="PUT",
    )
    with urllib.request.urlopen(request, timeout=timeout) as response:
        return int(response.status)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Collect complexity and development metrics in Prometheus Exposition Format."
    )
    parser.add_argument("--repo-root", type=Path, default=ROOT, help="Repository root directory.")
    parser.add_argument("--repo", type=str, default="fraktor-rs", help="Prometheus `repo` label value.")
    parser.add_argument("--paths", nargs="+", default=["crates"], help="Paths passed to `syn-check metrics`.")
    parser.add_argument("--top", type=int, default=20, help="Worst functions count for `--worst-json`.")
    parser.add_argument("--syn-check-bin", type=Path, default=None, help="Prebuilt syn-check binary path.")
    parser.add_argument("--skip-complexity", action="store_true", help="Skip running syn-check complexity metrics.")
    parser.add_argument("--output", type=Path, default=None, help="Write combined `.prom` output to this file.")
    parser.add_argument("--worst-json", type=Path, default=None, help="Write complexity JSON report to this file.")
    parser.add_argument("--pushgateway", type=str, default=None, help="Optional Prometheus Pushgateway URL.")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    sections: list[str] = []

    if not args.skip_complexity:
        complexity_prom = run_syn_check_metrics(
            args.repo_root, args.paths, "prometheus", args.repo, args.top, args.syn_check_bin
        )
        sections.append(complexity_prom.rstrip("\n") + "\n")
        if args.worst_json is not None:
            complexity_json = run_syn_check_metrics(
                args.repo_root, args.paths, "json", args.repo, args.top, args.syn_check_bin
            )
            args.worst_json.parent.mkdir(parents=True, exist_ok=True)
            args.worst_json.write_text(complexity_json, encoding="utf-8")

    repo_metrics = collect_repo_metrics(args.repo_root)
    sections.append(render_repo_prometheus(repo_metrics, repo=args.repo))
    payload = "".join(sections)

    if args.output is not None:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(payload, encoding="utf-8")
    elif args.pushgateway is None:
        sys.stdout.write(payload)

    if args.pushgateway is not None:
        try:
            status = push_to_pushgateway(args.pushgateway, payload)
        except urllib.error.URLError as exc:
            sys.stderr.write(f"error: failed to push metrics to {args.pushgateway}: {exc}\n")
            return 1
        sys.stderr.write(f"pushed metrics to {args.pushgateway} (HTTP {status})\n")

    return 0


if __name__ == "__main__":
    sys.exit(main())
