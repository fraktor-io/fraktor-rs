#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Read the MBT and Quint registries, one entry per file (#1341).

Each registry is a directory with one JSON file per entry, so two PRs that
add different entries add different files and never conflict:

- ``ledger/mbt-targets/<target ID>.json``: the target row.
- ``ledger/mbt-targets/retired/<target ID>.json``: the reason a target was removed.
- ``mbt-replays/<replay ID>.json``: the replay row and the ``spec`` it replays.
- ``quint-verify/<spec file stem>.json``: the Quint verify entry of that spec.

The file name is the ID, so two PRs that add the same ID still collide in git.
The single files that held every entry (``ledger/mbt-targets.json``,
``mbt-replays.json``, ``quint-verify.json``) were split into the directories
(#1417). In the working tree a single file is an error, so an entry appended to
one, or a file restored while resolving a conflict, fails the fast gates. A
commit is still read from its single files and its directories together, with
an ID found twice an error, because the base and head of a PR branched before
the split have the single files. Each reader returns the shape the single file
had, so the tools above it do not change.

    python3 scripts/mbt_registry.py dump [--commit REF]   # registries as JSON
    python3 scripts/mbt_registry.py quint-manifest OUT    # manifest for the quint-verify action
    python3 scripts/mbt_registry.py check                 # validate the current registrations

Design: docs/design/issue-1341-registry-split.md.
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path, PurePosixPath

ROOT = Path(__file__).resolve().parents[1]
TARGETS_FILE = "ledger/mbt-targets.json"
TARGETS_DIR = "ledger/mbt-targets"
RETIRED_DIR = "ledger/mbt-targets/retired"
REPLAYS_FILE = "mbt-replays.json"
REPLAYS_DIR = "mbt-replays"
QUINT_FILE = "quint-verify.json"
QUINT_DIR = "quint-verify"
# An evidence `url` names where its result can be read again: a CI job, or a
# file pinned to a commit (docs/design/qnt-gap-check.md). An issue or a PR page
# shows no result, yet `report_qnt_gaps.py` counts any non-empty URL as recorded
# (bug-1564 and bug-1754 in review, bug-1565 on main).
# Each path segment starts with a letter, a digit, `_`, `-` or one `.` before
# one of those, so `.`, `..`, empty segments and percent-escapes such as
# `%2e%2e` cannot walk a browser's normalized URL off the pinned commit.
PINNED_PATH_SEGMENT = r"\.?[A-Za-z0-9_-][A-Za-z0-9_.-]*"
EVIDENCE_URL = re.compile(
    r"https://github\.com/fraktor-io/fraktor-rs/(?:actions/runs/\d+/job/\d+"
    rf"|blob/[0-9a-f]{{40}}/{PINNED_PATH_SEGMENT}(?:/{PINNED_PATH_SEGMENT})*)"
)
REGISTRIES = ((TARGETS_FILE, TARGETS_DIR, RETIRED_DIR), (REPLAYS_FILE, REPLAYS_DIR), (QUINT_FILE, QUINT_DIR))


@dataclass(frozen=True)
class WorkTree:
    """The registries as checked out under ``root``."""

    root: Path

    def read(self, path):
        file = self.root / path
        return file.read_text(encoding="utf-8") if file.is_file() else None

    def names(self, directory):
        folder = self.root / directory
        return sorted(p.name for p in folder.glob("*.json") if p.is_file()) if folder.is_dir() else []


@dataclass(frozen=True)
class GitTree:
    """The registries in ``commit`` of the repository at ``root``."""

    root: Path
    commit: str

    def git(self, *args):
        return subprocess.check_output(["git", "-C", str(self.root), *args], text=True)

    def read(self, path):
        listed = self.git("ls-tree", self.commit, "--", path).split()
        return self.git("show", f"{self.commit}:{path}") if len(listed) > 1 and listed[1] == "blob" else None

    def names(self, directory):
        return json_blob_names(self.git("ls-tree", "-z", self.commit, "--", f"{directory}/"))


def json_blob_names(listing):
    """The `*.json` blob names in the output of `git ls-tree -z <commit> -- <directory>/`."""
    rows = [line.split("\t", 1) for line in listing.split("\0") if line]
    return sorted(
        PurePosixPath(path).name for meta, path in rows if meta.split()[1] == "blob" and path.endswith(".json")
    )


def json_document(text, path, strict=True):
    """The JSON value of ``text``. When ``strict``, a key that an object repeats
    is rejected: ``json.loads`` keeps the last value, so the earlier one is
    silently not read. A past commit is read as ``json.loads`` reads it, so a
    registration written before the check still compares."""

    def unique_keys(pairs):
        seen = {}
        for key, value in pairs:
            if key in seen:
                raise ValueError(f"`{path}` のオブジェクトがキー `{key}` を2回持つ（前の値は読まれない）")
            seen[key] = value
        return seen

    try:
        return json.loads(text, object_pairs_hook=unique_keys if strict else None)
    except json.JSONDecodeError as error:
        raise ValueError(f"`{path}` を JSON として読めない: {error}") from error


def entry_files(tree, directory):
    """Yield (ID, path, value) for each entry file directly under ``directory``."""
    for name in tree.names(directory):
        path = f"{directory}/{name}"
        yield name.removesuffix(".json"), path, json_document(tree.read(path), path, isinstance(tree, WorkTree))


def legacy(tree, path, empty, directory):
    """The single file at ``path`` of a commit, or ``empty``. The working tree must not have one."""
    text = tree.read(path)
    if text is None:
        return empty
    if isinstance(tree, WorkTree):
        raise ValueError(
            f"`{path}` は使わない。登録は `{directory}/<ID>.json` に1件1ファイルで書く"
            "（docs/design/issue-1341-registry-split.md）"
        )
    return json_document(text, path, strict=False)


def add_entry(merged, key, value, path, origin):
    if key in merged:
        raise ValueError(f"`{key}` が `{origin}` と `{path}` の両方にある")
    merged[key] = value


def require_object(value, path):
    if not isinstance(value, dict):
        raise ValueError(f"`{path}` は JSON のオブジェクトでなければならない")
    return value


def exists(tree, single_file, *directories):
    return tree.read(single_file) is not None or any(tree.names(directory) for directory in directories)


def require(tree, single_file, *directories):
    if not exists(tree, single_file, *directories):
        raise ValueError(f"`{directories[0]}/` の登録が無い")


def required_key(document, key, kind, path):
    if key not in document:
        raise ValueError(f"`{path}` に `{key}` がない")
    if not isinstance(document[key], kind):
        raise ValueError(f"`{path}` の `{key}` の形が違う")
    return document[key]


def load_targets(tree):
    """The targets and retired targets, as ``{"targets": ..., "retired": ...}``."""
    document = require_object(legacy(tree, TARGETS_FILE, {"targets": {}}, TARGETS_DIR), TARGETS_FILE)
    targets = required_key(document, "targets", dict, TARGETS_FILE)
    merged = {"targets": dict(targets), "retired": dict(document.get("retired", {}))}
    for section, directory in (("targets", TARGETS_DIR), ("retired", RETIRED_DIR)):
        for key, path, value in entry_files(tree, directory):
            if section == "targets":
                require_object(value, path)
            add_entry(merged[section], key, value, path, TARGETS_FILE)
    return merged


def load_replays(tree):
    """The replays, as ``{spec: {replay ID: row}}``."""
    replays = {
        spec: dict(rows)
        for spec, rows in require_object(legacy(tree, REPLAYS_FILE, {}, REPLAYS_DIR), REPLAYS_FILE).items()
    }
    origin = {replay: REPLAYS_FILE for rows in replays.values() for replay in rows}
    for key, path, value in entry_files(tree, REPLAYS_DIR):
        row = dict(require_object(value, path))
        spec = row.pop("spec", None)
        if not isinstance(spec, str) or not spec:
            raise ValueError(f"`{path}` に `spec` がない")
        add_entry(origin, key, path, path, origin.get(key, ""))
        replays.setdefault(spec, {})[key] = row
    return replays


DEFAULT_TIMEOUT_SEC = 60


def load_quint(tree):
    """The Quint verify manifest, as ``{"specs": [...]}``. Each spec appears once."""
    document = require_object(legacy(tree, QUINT_FILE, {"specs": []}, QUINT_DIR), QUINT_FILE)
    specs = list(required_key(document, "specs", list, QUINT_FILE))
    origin = {entry["spec"]: QUINT_FILE for entry in specs}
    for key, path, value in entry_files(tree, QUINT_DIR):
        entry = require_object(value, path)
        spec = entry.get("spec")
        if not isinstance(spec, str) or PurePosixPath(spec).stem != key:
            raise ValueError(f"`{path}` の名前は `spec` のファイル名（拡張子なし）と同じでなければならない")
        add_entry(origin, spec, path, path, origin.get(spec, ""))
        specs.append(entry)
    return {"specs": specs}


def _spec_weight(entry):
    """Heuristic weight for balancing Quint verify shards by expected runtime."""
    timeout = entry.get("timeout_sec")
    full_timeout = entry.get("full_timeout_sec")
    return int(DEFAULT_TIMEOUT_SEC if timeout is None else timeout) * 10 + int(
        90 if full_timeout is None else full_timeout
    )


def with_cutoff(specs, cutoff_sec):
    """The specs with each run stopped no sooner than ``cutoff_sec`` (#1936).

    A spec's registered ``timeout_sec`` is the guideline its author keeps under;
    the cutoff is when a run is stopped. A busy runner can push a spec past its
    guideline, so PR and merge group runs stop it at the larger of the two. The
    specs, invariants and steps are unchanged.
    """
    if cutoff_sec < 1:
        raise ValueError("`--cutoff-sec` は 1 以上でなければならない")
    return [
        {**entry, "timeout_sec": max(int(entry.get("timeout_sec") or DEFAULT_TIMEOUT_SEC), cutoff_sec)}
        for entry in specs
    ]


def shard_quint_specs(specs, shard_index, total_shards):
    """Partition ``specs`` into ``total_shards`` balanced buckets (LPT greedy) and return bucket ``shard_index``."""
    if total_shards < 1:
        raise ValueError("`--shards` は 1 以上でなければならない")
    if shard_index < 0 or shard_index >= total_shards:
        raise ValueError(f"`--shard` は 0 以上 {total_shards} 未満でなければならない")
    ordered = sorted(specs, key=lambda entry: (-_spec_weight(entry), entry["spec"]))
    totals = [0] * total_shards
    buckets = [[] for _ in range(total_shards)]
    for entry in ordered:
        target = min(range(total_shards), key=lambda idx: (totals[idx], len(buckets[idx]), idx))
        buckets[target].append(entry)
        totals[target] += _spec_weight(entry)
    return sorted(buckets[shard_index], key=lambda entry: entry["spec"])


def evidence_url_errors(targets):
    """One message per evidence record whose `url` is not a CI job or a pinned file."""
    errors = []
    for name, target in sorted(targets.items()):
        evidence = target.get("evidence", {})
        for kind, record in sorted(evidence.items()):
            if not isinstance(record, dict) or kind == "pending" or "url" not in record:
                continue
            if not (isinstance(record["url"], str) and EVIDENCE_URL.fullmatch(record["url"])):
                errors.append(
                    f"`{TARGETS_DIR}/{name}.json` の `evidence.{kind}.url`（{record['url']!r}）は結果を読める記録でない。"
                    "CI の job（https://github.com/fraktor-io/fraktor-rs/actions/runs/<run>/job/<job>）か、"
                    "コミットに固定したファイル（.../blob/<40 桁の SHA>/<path>）にする。"
                    f"まだ無いなら `url` を消し、`evidence.pending.{kind}` に理由を書く（docs/design/qnt-gap-check.md）"
                )
    return errors


def full_budget_errors(specs):
    errors = []
    for entry in specs:
        path = f"{QUINT_DIR}/{PurePosixPath(entry['spec']).stem}.json"
        for field in ("full_max_steps", "full_timeout_sec"):
            value = entry.get(field)
            if type(value) is not int or value <= 0:
                errors.append(f"`{path}` に `{field}` を正の整数で指定してください")
    return errors


def dump(tree):
    """All three registries in one canonical document, for comparing two layouts."""
    quint = sorted(load_quint(tree)["specs"], key=lambda entry: entry["spec"])
    return {"targets": load_targets(tree), "replays": load_replays(tree), "quint": quint}


def write_json(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--root", type=Path, default=ROOT)
    commands = parser.add_subparsers(dest="command", required=True)
    dump_parser = commands.add_parser("dump")
    dump_parser.add_argument("--commit")
    manifest_parser = commands.add_parser("quint-manifest")
    manifest_parser.add_argument("output", type=Path)
    manifest_parser.add_argument("--spec", help="keep only this spec, for one job of a per-spec matrix")
    manifest_parser.add_argument("--shard", type=int, help="0-based shard index for balanced PR verification")
    manifest_parser.add_argument("--shards", type=int, help="total number of shards for balanced PR verification")
    manifest_parser.add_argument(
        "--cutoff-sec", type=int, help="stop each spec no sooner than this; its timeout_sec stays the guideline (#1936)"
    )
    commands.add_parser("check")
    args = parser.parse_args(argv)
    try:
        if args.command == "dump":
            tree = GitTree(args.root, args.commit) if args.commit else WorkTree(args.root)
            print(json.dumps(dump(tree), ensure_ascii=False, indent=2, sort_keys=True))
        elif args.command == "quint-manifest":
            tree = WorkTree(args.root)
            require(tree, QUINT_FILE, QUINT_DIR)
            manifest = load_quint(tree)
            if not manifest["specs"]:
                raise ValueError("Quint の検査の登録が1件も無い")
            if args.spec is not None and (args.shard is not None or args.shards is not None):
                raise ValueError("`--spec` と `--shard`/`--shards` は同時に指定できない")
            if (args.shard is None) != (args.shards is None):
                raise ValueError("`--shard` と `--shards` は両方指定しなければならない")
            if args.spec is not None:
                manifest["specs"] = [entry for entry in manifest["specs"] if entry["spec"] == args.spec]
                if not manifest["specs"]:
                    raise ValueError(f"`{args.spec}` は Quint の検査に登録されていない")
            elif args.shard is not None:
                manifest["specs"] = shard_quint_specs(manifest["specs"], args.shard, args.shards)
            if args.cutoff_sec is not None:
                manifest["specs"] = with_cutoff(manifest["specs"], args.cutoff_sec)
            write_json(args.output, manifest)
        else:
            tree = WorkTree(args.root)
            for registry in REGISTRIES:
                require(tree, *registry)
            registries = dump(tree)
            errors = evidence_url_errors(registries["targets"]["targets"])
            errors.extend(full_budget_errors(registries["quint"]))
            if errors:
                raise ValueError("\n".join(errors))
    except ValueError as error:
        print(f"error: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
