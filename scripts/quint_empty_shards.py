#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""List the 1-based PR shards whose Quint Verify action would select no specs."""

import argparse
import json
import runpy
import sys
from pathlib import Path

import mbt_registry

SHARDS = 7


def empty_shards(specs: list[dict], selected: set[str]) -> list[int]:
    registered = {spec["spec"] for spec in specs}
    if not selected <= registered:
        raise ValueError(f"Unregistered Quint specs selected: {selected - registered}")
    if selected == registered:
        return []  # Includes the action's fallback on uncertain imports or a workflow change.

    result = []
    for index in range(SHARDS):
        shard = mbt_registry.shard_quint_specs(specs, index, SHARDS)
        if selected.isdisjoint(spec["spec"] for spec in shard):
            result.append(index + 1)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", required=True, type=Path)
    parser.add_argument("--base", required=True)
    args = parser.parse_args()
    root = Path.cwd()
    selector = root / ".quint-verify-ci/actions/quint-verify/run_verify.py"
    try:
        if not selector.is_file() or selector.resolve(strict=True) != selector:
            raise OSError(f"Expected a regular file without symlinks at {selector}")
        run_verify = runpy.run_path(str(selector))
    except OSError as error:
        print(f"Cannot load the pinned Quint selector: {error}. Keeping all shards.", file=sys.stderr)
        print("empty_shards=[]")
        return

    specs = mbt_registry.load_quint(mbt_registry.WorkTree(root))["specs"]
    entries = run_verify["load_manifest"](args.manifest)
    if [entry.spec for entry in entries] != [spec["spec"] for spec in specs]:
        raise ValueError("The Quint manifest does not match the registry")
    selection = run_verify["select_entries"](entries, "pr", root, args.manifest, args.base)
    empty = empty_shards(specs, {entry.spec for entry in selection.entries})
    print(f"Quint Verify: {selection.reason}. Empty shards: {empty}", file=sys.stderr)
    print(f"empty_shards={json.dumps(empty)}")


if __name__ == "__main__":
    main()
