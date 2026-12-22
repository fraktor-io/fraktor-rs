#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Select registered Quint specs affected by a pull request for PR-budget Apalache verification.

Delegates the content-aware selection decision to `quint-pr-specs --select-registered`
(powered by `quint_pr_specs_domain::verdict`) so that `ci.yml` and `quint-verify-pr.yml`
share one Rust decision rule:
- specs whose non-comment content or transitive imports changed are selected,
- specs whose `quint-verify/<stem>.json` registration changed in anything other than `spec` are selected,
- specs that moved or changed only in comments (including matching transitive imports) are skipped here,
- specs that cannot be read or compared fail closed and are selected.

Each selected entry gets the PR cutoff (`max(timeout_sec, cutoff_sec)`) via
`mbt_registry.with_cutoff`, matching `quint-verify.yml`'s PR budget. Large
selections are split into balanced shards (up to `--max-shards`) and given a
dynamic job timeout derived from the heaviest shard's cutoff sum plus setup time.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import mbt_registry  # noqa: E402
import quint_changes  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
DEFAULT_CUTOFF_SEC = 120
DEFAULT_MAX_SHARDS = 7
SETUP_MINUTES = 10
MIN_JOB_MINUTES = 15
MAX_JOB_MINUTES = 360


def resolve_base(root: Path, base: str | None, pull_request_merge: bool) -> str:
    """Resolve the base commit, requiring a real merge commit (`HEAD^2`) in PR mode."""
    if pull_request_merge:
        return quint_changes.base_commit(root, "pull_request", "")
    if not base:
        raise ValueError("Specify either --base or --pull-request-merge")
    return base


def select_registered_specs(root: Path, base: str) -> set[str]:
    """Ask the Rust `quint-pr-specs` binary which registered specs require a full check."""
    bin_path = os.environ.get("FRAKTOR_QUINT_PR_SPECS_BIN")
    if bin_path:
        cmd = [bin_path, "--root", str(root), "--base", base, "--select-registered"]
    else:
        manifest = ROOT / "tools" / "xtask" / "Cargo.toml"
        cmd = [
            "cargo",
            "run",
            "--quiet",
            "--locked",
            "--manifest-path",
            str(manifest),
            "--bin",
            "quint-pr-specs",
            "--",
            "--root",
            str(root),
            "--base",
            base,
            "--select-registered",
        ]
    result = subprocess.run(cmd, check=True, stdout=subprocess.PIPE, text=True)
    payload = json.loads(result.stdout)
    if not isinstance(payload, dict):
        raise ValueError("quint-pr-specs output must be a JSON object")
    full = payload["full"]
    if not isinstance(full, list) or not all(isinstance(item, str) for item in full):
        raise ValueError("quint-pr-specs 'full' field must be a list of strings")
    return set(full)


def build_pr_manifest(root: Path, base: str, cutoff_sec: int = DEFAULT_CUTOFF_SEC) -> list[dict]:
    """Return the PR-budget manifest entries for specs affected between `base` and `HEAD`."""
    tree = mbt_registry.WorkTree(root)
    head_specs = mbt_registry.load_quint(tree)["specs"]
    selected_paths = select_registered_specs(root, base)
    head_paths = {entry["spec"] for entry in head_specs}
    unknown = sorted(selected_paths - head_paths)
    if unknown:
        raise ValueError(f"quint-pr-specs selected spec(s) not in loaded registrations: {unknown}")
    selected = [entry for entry in head_specs if entry["spec"] in selected_paths]
    return mbt_registry.with_cutoff(selected, cutoff_sec)


def plan_shards(specs: list[dict], max_shards: int = DEFAULT_MAX_SHARDS) -> tuple[int, list[int], int]:
    """Return `(total_shards, shard_numbers, job_minutes)` for `specs`."""
    if max_shards < 1:
        raise ValueError("--max-shards must be >= 1")
    if not specs:
        return 0, [], MIN_JOB_MINUTES
    total_shards = min(len(specs), max_shards)
    buckets = [mbt_registry.shard_quint_specs(specs, idx, total_shards) for idx in range(total_shards)]
    heaviest_sec = max(sum(int(entry["timeout_sec"]) for entry in bucket) for bucket in buckets)
    minutes = min(MAX_JOB_MINUTES, max(MIN_JOB_MINUTES, -(-heaviest_sec // 60) + SETUP_MINUTES))
    return total_shards, list(range(1, total_shards + 1)), minutes


def format_summary(specs: list[dict], total_shards: int = 0, job_minutes: int = 0) -> list[str]:
    """Format human-readable lines summarizing the selected specs."""
    if not specs:
        return ["No registered Quint specs affected by this PR; skipping Apalache verification."]
    lines = [
        f"Verify (PR budget): {entry['spec']} (max_steps={entry['max_steps']}, timeout_sec={entry['timeout_sec']})"
        for entry in specs
    ]
    if total_shards > 0:
        lines.append(
            f"Selected {len(specs)} registered Quint spec(s) across {total_shards} shard(s) "
            f"(timeout-minutes={job_minutes})."
        )
    else:
        lines.append(f"Selected {len(specs)} registered Quint spec(s) for PR verification.")
    return lines


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--root", type=Path, default=ROOT)
    parser.add_argument("--base", help="commit of the base branch")
    parser.add_argument(
        "--pull-request-merge",
        action="store_true",
        help="resolve base as HEAD^1 after verifying HEAD^2 exists (fails closed on conflicted checkouts)",
    )
    parser.add_argument(
        "--manifest",
        type=Path,
        help="pre-selected manifest JSON produced by the select job (used with --shard/--shards to avoid re-running Rust selection)",
    )
    parser.add_argument("--cutoff-sec", type=int, default=DEFAULT_CUTOFF_SEC)
    parser.add_argument("--max-shards", type=int, default=DEFAULT_MAX_SHARDS)
    parser.add_argument("--shard", type=int, help="0-based shard index to write to --output")
    parser.add_argument("--shards", type=int, help="total number of shards when --shard is set")
    parser.add_argument("--output", type=Path)
    parser.add_argument("--github-output", type=Path)
    args = parser.parse_args(argv)

    if (args.shard is None) != (args.shards is None):
        parser.error("--shard and --shards must be specified together")

    if args.manifest is not None:
        if args.base or args.pull_request_merge:
            parser.error("--manifest cannot be combined with --base or --pull-request-merge")
        specs = json.loads(args.manifest.read_text(encoding="utf-8"))["specs"]
        base = ""
    else:
        base = resolve_base(args.root, args.base, args.pull_request_merge)
        specs = build_pr_manifest(args.root, base, args.cutoff_sec)

    if args.shard is not None:
        shard_specs = mbt_registry.shard_quint_specs(specs, args.shard, args.shards) if specs else []
        if args.output:
            mbt_registry.write_json(args.output, {"specs": shard_specs})
        for line in format_summary(shard_specs):
            print(line)
        return 0

    total_shards, shard_numbers, minutes = plan_shards(specs, args.max_shards)
    if args.output:
        mbt_registry.write_json(args.output, {"specs": specs})
    for line in format_summary(specs, total_shards, minutes):
        print(line)
    if args.github_output:
        with args.github_output.open("a", encoding="utf-8") as output:
            output.write(f"base={base}\n")
            output.write(f"count={len(specs)}\n")
            output.write(f"total_shards={total_shards}\n")
            output.write(f"shards={json.dumps(shard_numbers)}\n")
            output.write(f"minutes={minutes}\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
