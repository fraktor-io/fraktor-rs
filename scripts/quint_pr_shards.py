#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Agree on a single allocation before any of the PR shard jobs runs."""

import argparse
import hashlib
import json
from pathlib import Path

import mbt_registry as registry
import quint_changes
from quint_empty_shards import SHARDS


def checks_all(changed):
    # Registry changes clear base-ref. The pinned action also selects all
    # on changes to this workflow. Leave import resolution to the action.
    return bool(changed and (quint_changes.classify(changed)[1] or ".github/workflows/quint-verify.yml" in changed))


def partition(specs, all_specs, cutoff_sec=120):
    # The split is the registered-weight split in every run, so the empty-shard
    # check of a base can tell which shards hold a spec.
    groups = [registry.shard_quint_specs(specs, i, SHARDS) for i in range(SHARDS)]
    paths = [row["spec"] for group in groups for row in group]
    if not paths or len(set(paths)) != len(paths) or sorted(paths) != sorted(row["spec"] for row in specs):
        raise ValueError("Quint の分割に重複または欠落があります")
    return [registry.with_cutoff(group, cutoff_sec) for group in groups]


def fingerprint(groups, all_specs):
    data = json.dumps([all_specs, groups], sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(data.encode()).hexdigest()


def validate(groups, all_specs, plan):
    if fingerprint(groups, all_specs) != plan:
        raise ValueError("Quint の全件判定または分割が検出ジョブと一致しません")


def planned(group, shard, run_plan):
    """The entries of `group` that the recorded-pass plan of change detection runs (#597)."""
    if not run_plan:
        return group
    names = {item["spec"] for item in json.loads(run_plan)[str(shard + 1)]}
    if not names <= {entry["spec"] for entry in group}:
        raise ValueError(f"The run plan names specs outside shard {shard + 1}: {sorted(names)}")
    return [entry for entry in group if entry["spec"] in names]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base", required=True)
    parser.add_argument("--shard", type=int, choices=range(SHARDS))
    parser.add_argument("--shards", type=int, choices=[SHARDS], required=True)
    parser.add_argument("--cutoff-sec", type=int, required=True)
    parser.add_argument("--plan")
    parser.add_argument("--run-plan", default="", help="pr_run of change detection; empty runs the whole shard")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    tree = registry.WorkTree(Path.cwd())
    registry.require(tree, registry.QUINT_FILE, registry.QUINT_DIR)
    all_specs = checks_all(quint_changes.changed_files(tree.root, args.base)) if args.base else False
    groups = partition(registry.load_quint(tree)["specs"], all_specs, args.cutoff_sec)
    if args.shard is None:
        print("plan=" + fingerprint(groups, all_specs))
    else:
        validate(groups, all_specs, args.plan)
        registry.write_json(args.output, {"specs": planned(groups[args.shard], args.shard, args.run_plan)})


if __name__ == "__main__":
    main()
