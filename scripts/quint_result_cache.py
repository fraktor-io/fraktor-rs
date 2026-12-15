#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Skip the Quint specs whose exact inputs already passed, and record new passes (#597).

A pass record is an Actions cache entry named `quint-pass-v1-<sha256>` in the
`refs/heads/main` scope. Its key hashes everything one verification reads: the
manifest entry the action receives, the mode, the Quint and Apalache versions
and the action's commit from `quint-verify.yml`, and the path and content of
the spec and of every `.qnt` it imports, directly or through other files.

`lookup` runs in Quint Verify's change detection. It lists the records in the
main scope only, so a pull request cannot plant one in its own scope and read
it back, and plans the specs each job still has to run. `evidence` runs after
a verify step succeeds and names the specs that step ran. `record` runs in
Quint Result Record, a `workflow_run` workflow from the default branch: it
accepts only a same-repository pull_request run whose tested merge changes no
code the run executes, keeps the specs of jobs the Actions API reports as
successful, and recomputes every key from the tested commit before it lists the
key for saving. Any error leaves a spec unrecorded, so it runs again.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import posixpath
import re
import runpy
import subprocess
import sys
import tempfile
import urllib.request
from pathlib import Path, PurePosixPath

sys.path.insert(0, str(Path(__file__).resolve().parent))

import mbt_registry
import quint_full_frame
import quint_pr_shards
from quint_empty_shards import SHARDS

KEY_PREFIX = "quint-pass-v1-"
MAIN_REF = "refs/heads/main"
WORKFLOW = ".github/workflows/quint-verify.yml"
SELECTOR = ".quint-verify-ci/actions/quint-verify/run_verify.py"
CUTOFF_SEC = 120
FULL_JOB = "Quint Verify (Full, changed specs)"
ENV_VERSION = re.compile(r"^  (QUINT_VERSION|APALACHE_VERSION): \"([^\"]+)\"$", re.MULTILINE)
ACTION_USE = re.compile(r"uses: j5ik2o/ci/actions/quint-verify@(\S+)")


def pr_job(shard: int) -> str:
    return f"Quint Verify (PR, shard {shard}/{SHARDS})"


def workflow_versions(text: str) -> dict:
    """The versions a key depends on, read from the text of quint-verify.yml."""
    found = dict(ENV_VERSION.findall(text))
    actions = set(ACTION_USE.findall(text))
    if set(found) != {"QUINT_VERSION", "APALACHE_VERSION"} or len(actions) != 1:
        raise ValueError(f"{WORKFLOW} must pin one action commit and set QUINT_VERSION and APALACHE_VERSION")
    return {"quint": found["QUINT_VERSION"], "apalache": found["APALACHE_VERSION"], "action": actions.pop()}


def load_selector(path: Path) -> dict | None:
    """The pinned action's run_verify.py, or None when the checkout is missing."""
    try:
        if not path.is_file() or path.resolve(strict=True) != path.absolute():
            raise OSError(f"Expected a regular file without symlinks at {path}")
        return runpy.run_path(str(path))
    except OSError as error:
        print(f"Cannot load the pinned Quint selector: {error}. Recorded passes are not used.", file=sys.stderr)
        return None


def resolve(importer: str, target: str, read) -> str | None:
    """The repository path the action opens for `target`, as its resolve_import_path picks it."""
    folder = PurePosixPath(importer).parent
    candidates = [target] if target.endswith(".qnt") else [f"{target}.qnt", target]
    for candidate in candidates:
        path = posixpath.normpath(str(folder / candidate))
        if path.startswith(("../", "/")) or path == "..":
            return None
        if read(path) is not None:
            return path
    return None


class Symlinked(Exception):
    """A spec or import path goes through a symlink, so the spec gets no key."""


def regular_files(root: Path):
    """A read of the working tree that raises Symlinked for any path through a symlink.

    The action resolves a symlinked spec to its target and reads the imports
    beside the target, and it picks a symlinked import candidate before an
    extensionless sibling, so neither may be hashed in place of the target.
    """

    def read(path: str) -> str | None:
        parts = PurePosixPath(path).parts
        if any(root.joinpath(*parts[: i + 1]).is_symlink() for i in range(len(parts))):
            raise Symlinked(path)
        file = root / path
        return file.read_text(encoding="utf-8") if file.is_file() else None

    return read


def closure(spec: str, read, parse) -> list[list[str]] | None:
    """`[path, sha256]` for the spec and every file it imports, or None when an import is uncertain."""
    hashes: dict[str, str] = {}
    pending = [spec]
    while pending:
        path = pending.pop()
        if path in hashes:
            continue
        text = read(path)
        if text is None:
            return None
        hashes[path] = hashlib.sha256(text.encode("utf-8")).hexdigest()
        parsed = parse(text)
        if parsed.uncertain:
            return None
        for target in parsed.targets:
            found = resolve(path, target, read)
            if found is None:
                return None
            pending.append(found)
    return [[path, digest] for path, digest in sorted(hashes.items())]


def spec_key(entry: dict, mode: str, versions: dict, read, parse) -> str | None:
    try:
        files = closure(entry["spec"], read, parse)
    except Symlinked:
        return None
    if files is None:
        return None
    material = {"schema": 1, "mode": mode, "entry": entry, "versions": versions, "files": files}
    data = json.dumps(material, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return KEY_PREFIX + hashlib.sha256(data.encode("utf-8")).hexdigest()


def api_get(path: str):
    request = urllib.request.Request(
        os.environ.get("GITHUB_API_URL", "https://api.github.com") + path,
        headers={
            "Accept": "application/vnd.github+json",
            "Authorization": f"Bearer {os.environ['GH_TOKEN']}",
            "X-GitHub-Api-Version": "2022-11-28",
        },
    )
    with urllib.request.urlopen(request, timeout=30) as response:
        return json.load(response)


def recorded_keys(repository: str, get=api_get) -> set[str]:
    """The pass records in the main scope. An unreadable list counts as no record."""
    keys: set[str] = set()
    try:
        for page in range(1, 101):
            listed = get(f"/repos/{repository}/actions/caches?ref={MAIN_REF}&key={KEY_PREFIX}&per_page=100&page={page}")
            entries = listed["actions_caches"]
            keys |= {
                entry["key"]
                for entry in entries
                if entry.get("ref") == MAIN_REF and str(entry.get("key", "")).startswith(KEY_PREFIX)
            }
            if len(entries) < 100:
                return keys
    except (OSError, ValueError, KeyError, TypeError, AttributeError) as error:
        print(f"Cannot list the recorded Quint passes: {error}. Running every spec.", file=sys.stderr)
        return set()
    return keys


def unrecorded(entries: list[dict], mode: str, key_of, recorded: set[str]) -> list[dict]:
    """`{spec, key}` for the entries to run; the specs with a recorded pass are named and left out."""
    run = []
    for entry in entries:
        key = key_of(entry, mode)
        if key is not None and key in recorded:
            print(f"Skipping {entry['spec']} ({mode}): recorded pass {key}")
            continue
        run.append({"spec": entry["spec"], "key": key})
    return run


def plan_pr(groups: list[list[dict]], selected: set[str], key_of, recorded: set[str]) -> dict[str, list[dict]]:
    """The specs each 1-based PR shard runs: those the action selects, less the recorded passes."""
    return {
        str(index + 1): unrecorded([e for e in group if e["spec"] in selected], "pr", key_of, recorded)
        for index, group in enumerate(groups)
    }


def select_specs(selector: dict, root: Path, entries: list[dict], base_ref: str) -> set[str]:
    """The specs the pinned action selects from `entries` with `base_ref`, as it would in one manifest."""
    with tempfile.TemporaryDirectory() as work:
        manifest = Path(work) / "quint-verify.json"
        manifest.write_text(json.dumps({"specs": entries}), encoding="utf-8")
        loaded = selector["load_manifest"](manifest)
        selection = selector["select_entries"](loaded, "pr", root, manifest, base_ref or None)
    print(f"Quint Verify selection: {selection.reason}")
    return {entry.spec for entry in selection.entries}


def write_outputs(path: Path | None, values: dict[str, str]) -> None:
    text = "".join(f"{name}={value}\n" for name, value in values.items())
    print(text, end="")
    if path:
        with path.open("a", encoding="utf-8") as output:
            output.write(text)


def lookup(args) -> int:
    selector = load_selector(args.root / SELECTOR)
    if selector is None:
        return 0
    tree = mbt_registry.WorkTree(args.root)
    versions = workflow_versions(tree.read(WORKFLOW))
    parse = selector["parse_qnt_imports"]

    def key_of(entry, mode):
        return spec_key(entry, mode, versions, regular_files(args.root), parse)

    recorded = recorded_keys(args.repository, api_get)
    values = {}
    if args.pr:
        groups = quint_pr_shards.partition(mbt_registry.load_quint(tree)["specs"], False, CUTOFF_SEC)
        selected = select_specs(selector, args.root, [e for g in groups for e in g], args.base_ref)
        plan = plan_pr(groups, selected, key_of, recorded)
        values["pr_run"] = json.dumps(plan, separators=(",", ":"))
        values["empty_shards"] = json.dumps([int(shard) for shard, run in plan.items() if not run])
        values["pr_shards"] = json.dumps([int(shard) for shard, run in plan.items() if run])
    if args.full_manifest:
        entries = json.loads(args.full_manifest.read_text(encoding="utf-8"))["specs"]
        run = unrecorded(entries, "full", key_of, recorded)
        kept = [entry for entry in entries if entry["spec"] in {item["spec"] for item in run}]
        values["full_run"] = json.dumps(run, separators=(",", ":"))
        values["full_count"] = str(len(kept))
        values["full_minutes"] = str(quint_full_frame.job_minutes(kept))
        values["full_manifest"] = json.dumps({"specs": kept}, ensure_ascii=False)
    write_outputs(args.github_output, values)
    return 0


def evidence(args) -> int:
    """The specs one successful verify step ran, with the keys change detection computed for them."""
    entries = json.loads(args.manifest.read_text(encoding="utf-8"))["specs"]
    plan = json.loads(args.plan)
    planned = {item["spec"]: item["key"] for item in (plan[str(args.shard)] if args.shard else plan)}
    if sorted(planned) != sorted(entry["spec"] for entry in entries):
        raise SystemExit("The verified manifest does not match the planned specs")
    tested = subprocess.check_output(["git", "-C", str(args.root), "rev-parse", "HEAD"], text=True).strip()
    specs = [{"entry": e, "key": planned[e["spec"]]} for e in entries if planned[e["spec"]] is not None]
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps({"mode": args.mode, "tested": tested, "specs": specs}) + "\n", encoding="utf-8")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--root", type=Path, default=Path.cwd())
    commands = parser.add_subparsers(dest="command", required=True)
    find = commands.add_parser("lookup", help="plan the specs to run, leaving out the recorded passes")
    find.add_argument("--repository", default=os.environ.get("GITHUB_REPOSITORY", ""))
    find.add_argument("--pr", action="store_true", help="plan the seven PR shards")
    find.add_argument("--base-ref", default="", help="the base-ref the action would select with; empty selects all")
    find.add_argument("--full-manifest", type=Path, help="the manifest of the specs to check with their full budget")
    find.add_argument("--github-output", type=Path)
    proof = commands.add_parser("evidence", help="name the specs a successful verify step ran")
    proof.add_argument("--mode", choices=("pr", "full"), required=True)
    proof.add_argument("--manifest", type=Path, required=True)
    proof.add_argument("--plan", required=True, help="the `{spec, key}` list planned for this job, or pr_run")
    proof.add_argument("--shard", type=int, help="the 1-based shard whose list in pr_run to use")
    proof.add_argument("--output", type=Path, required=True)
    args = parser.parse_args(argv)
    args.root = args.root.resolve()
    return lookup(args) if args.command == "lookup" else evidence(args)


if __name__ == "__main__":
    sys.exit(main())
