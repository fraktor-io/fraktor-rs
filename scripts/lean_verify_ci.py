#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Drive .github/workflows/lean-verify.yml from tools/lean/targets/<Name>.json (#2142, #2426).

Subcommands:
  changes        Detect changed Lean targets for pull_request/merge_group/push/schedule/workflow_dispatch.
  extract        Run Charon and Aeneas for selected targets.
  diff           Compare committed Lean files with regenerated Lean files.
  sync-generated Copy regenerated non-template Lean files into tools/lean/ if changed.
  verify-proofs  Run `lake build` and axiom checks for selected targets.

`extract` and `verify-proofs` work on several targets at a time, at most LEAN_NUM_THREADS. Every
target runs even after another one failed, and the output keeps the order of the targets.
"""

from __future__ import annotations

import argparse
import difflib
import json
import os
import re
import shutil
import subprocess
import sys
from fnmatch import fnmatchcase
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
TARGETS_DIR = Path("tools/lean/targets")
LEAN_DIR = Path("tools/lean")
SHARED_LEAN_PATHS = ("tools/lean/lakefile.lean", "tools/lean/lean-toolchain", "tools/lean/lake-manifest.json")
WORKFLOW_SHARED_PATHS = (
    ".github/workflows/lean-verify.yml",
    "scripts/fetch_aeneas_release.py",
    "scripts/lean_verify_ci.py",
    "scripts/lean_verify_ci_parallel.py",
)
TARGET_KEYS = frozenset(
    {"rust_paths", "lean_paths", "axioms_file", "depends_on", "extract", "src_dir", "roots", "default_target", "group"}
)
ALLOWED_AXIOMS = frozenset({"propext", "Classical.choice", "Quot.sound"})
CORRESPONDENCE_TARGETS = frozenset({"RoundUp", "RoundUpModel"})
AXIOM_LINE_RE = re.compile(r"'([^']+)' depends on axioms: \[([^\]]*)\]")
NO_AXIOM_LINE_RE = re.compile(r"'([^']+)' does not depend on any axioms")


def target_file(name: str) -> str:
    """The file under tools/lean/targets/ that declares target `name` (#2426)."""
    return f"{TARGETS_DIR.as_posix()}/{name}.json"


def load_targets(root: Path) -> list[dict]:
    """Load every tools/lean/targets/<Name>.json, sorted by name, each with its `name` set from the file name."""
    directory = root / TARGETS_DIR
    if not directory.is_dir():
        raise ValueError(f"missing {directory}")
    targets: list[dict] = []
    for path in sorted(directory.glob("*.json")):
        try:
            target = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise ValueError(f"failed to read {path}: {exc}") from exc
        if not isinstance(target, dict):
            raise ValueError(f"{path}: root must be a JSON object")
        unknown = sorted(set(target) - TARGET_KEYS)
        if unknown:
            raise ValueError(f"{path}: unknown keys {unknown}; the target name is the file name")
        name = path.stem
        for key, default in (("rust_paths", None), ("lean_paths", None), ("depends_on", []), ("roots", [name])):
            val = target.get(key, default)
            if (
                not isinstance(val, list)
                or not all(isinstance(p, str) and p for p in val)
                or (key == "roots" and not val)
            ):
                raise ValueError(f"{path}: {key} must be a list of non-empty strings")
        if not isinstance(target.get("src_dir", ""), str) or not isinstance(target.get("default_target", True), bool):
            raise ValueError(f"{path}: src_dir must be a string and default_target a boolean")
        targets.append({"name": name, **target})
    if not targets:
        raise ValueError(f"{directory}: no target files")
    names = {target["name"] for target in targets}
    for target in targets:
        for dep in target.get("depends_on", []):
            if dep == target["name"] or dep not in names:
                raise ValueError(f"{target_file(target['name'])}: invalid depends_on {dep!r}")
    return targets


def target_patterns(target: dict) -> tuple[str, ...]:
    """Paths whose change selects `target`: its Rust and Lean paths and its own target file."""
    return (*target["rust_paths"], *target["lean_paths"], target_file(target["name"]))


def git(root: Path, *args: str) -> str:
    return subprocess.run(["git", "-C", str(root), *args], check=True, capture_output=True, text=True).stdout


def _commit_exists(root: Path, rev: str) -> bool:
    return (
        subprocess.run(
            ["git", "-C", str(root), "cat-file", "-e", f"{rev}^{{commit}}"], capture_output=True, check=False
        ).returncode
        == 0
    )


def base_commit(root: Path, event: str, merge_group_base: str = "", push_before: str = "") -> str | None:
    """Return the base commit to diff HEAD against, or None when all targets must run."""
    if event in ("workflow_dispatch", "schedule"):
        return None
    if event == "merge_group":
        if not merge_group_base:
            raise SystemExit("merge_group.base_sha is empty")
        if not _commit_exists(root, merge_group_base):
            git(root, "fetch", "--no-tags", "--depth=1", "origin", merge_group_base)
        return merge_group_base
    if event == "pull_request":
        git(root, "rev-parse", "--verify", "HEAD^2")
        return git(root, "rev-parse", "--verify", "HEAD^1").strip()
    if event == "push":
        if push_before and push_before != "0" * 40 and _commit_exists(root, push_before):
            return push_before
        parent = subprocess.run(
            ["git", "-C", str(root), "rev-parse", "--verify", "HEAD^1"], capture_output=True, text=True, check=False
        )
        return parent.stdout.strip() if parent.returncode == 0 else None
    raise SystemExit(f"unsupported event: {event}")


def changed_files(root: Path, base: str) -> set[str]:
    listed = git(root, "-c", "core.quotepath=false", "diff", "--name-only", "--no-renames", "-z", base, "HEAD")
    return {path for path in listed.split("\0") if path}


def select_targets(targets: list[dict], changed: set[str], *, run_all: bool) -> list[dict]:
    """Select targets affected by `changed` paths (or all targets when `run_all` is True)."""
    if run_all:
        return list(targets)
    if not changed:
        return []
    shared_patterns = (*WORKFLOW_SHARED_PATHS, *SHARED_LEAN_PATHS)
    if any(fnmatchcase(path, pattern) for path in changed for pattern in shared_patterns):
        return list(targets)
    selected_names: set[str] = set()
    for target in targets:
        if any(fnmatchcase(path, pattern) for path in changed for pattern in target_patterns(target)):
            selected_names.add(target["name"])
    changed_flag = True
    while changed_flag:
        changed_flag = False
        for target in targets:
            name = target["name"]
            if name not in selected_names and any(dep in selected_names for dep in target.get("depends_on", [])):
                selected_names.add(name)
                changed_flag = True
    return [target for target in targets if target["name"] in selected_names]


def resolve_targets(targets: list[dict], names: list[str]) -> list[dict]:
    by_name = {target["name"]: target for target in targets}
    resolved: list[dict] = []
    for name in names:
        target = by_name.get(name)
        if target is None:
            raise ValueError(f"unknown Lean target {name!r}: no {target_file(name)}")
        resolved.append(target)
    return resolved


def resolve_extract_targets(targets: list[dict], names: list[str]) -> list[dict]:
    """Resolve `names` plus all transitive `depends_on` targets in name order."""
    by_name = {target["name"]: target for target in targets}
    needed: set[str] = set()
    stack = [target["name"] for target in resolve_targets(targets, names)]
    while stack:
        current = stack.pop()
        if current in needed:
            continue
        needed.add(current)
        stack.extend(by_name[current].get("depends_on", []))
    return [target for target in targets if target["name"] in needed]


def parse_target_names(targets_json: str) -> list[str]:
    try:
        names = json.loads(targets_json)
    except json.JSONDecodeError as exc:
        raise ValueError(f"invalid --targets-json: {exc}") from exc
    if not isinstance(names, list) or not all(isinstance(name, str) for name in names):
        raise ValueError("--targets-json must be a JSON array of target names")
    if len(set(names)) != len(names):
        raise ValueError("--targets-json names a target twice")
    return names


def build_charon_command(charon: Path, target: dict, llbc_path: Path) -> list[str]:
    ext = target["extract"]
    cmd = [str(charon), "cargo", "--preset=aeneas"]
    if ext.get("start_from"):
        cmd.append(f"--start-from={ext['start_from']}")
    if ext.get("rustc_cap_lints"):
        cmd.append("--rustc-arg=--cap-lints=warn")
    cmd.extend(["--dest-file", str(llbc_path), "--", *ext.get("cargo_args", [])])
    return cmd


def build_aeneas_command(aeneas: Path, target: dict, llbc_path: Path, gen_dir: Path) -> list[str]:
    flags = target["extract"].get("aeneas_flags", [])
    return [str(aeneas), "-backend", "lean", "-no-progress-bar", *flags, "-dest", str(gen_dir), str(llbc_path)]


def check_axioms_output(text: str) -> list[str]:
    """Validate `lake env lean <Axioms.lean>` output against Lean's three standard axioms."""
    errors: list[str] = []
    if "sorryAx" in text:
        errors.append("proof depends on sorryAx")
    found = AXIOM_LINE_RE.findall(text)
    no_axioms = NO_AXIOM_LINE_RE.findall(text)
    if not found and not no_axioms:
        errors.append("no theorem axiom declarations found")
        return errors
    for name, raw_axioms in found:
        for axiom in raw_axioms.split(","):
            cleaned = axiom.strip()
            if cleaned and cleaned not in ALLOWED_AXIOMS:
                errors.append(f"{name}: non-standard axiom {cleaned}")
    return errors


def gen_dir_for(out_dir: Path, target: dict) -> Path:
    return out_dir / f"gen_{target['name']}"


def cmd_changes(args: argparse.Namespace) -> int:
    all_targets = load_targets(args.root)
    base = base_commit(args.root, args.event, args.merge_group_base, args.push_before)
    selected = select_targets(
        all_targets, set() if base is None else changed_files(args.root, base), run_all=base is None
    )
    names = [target["name"] for target in selected]
    run_correspondence = base is None or any(name in CORRESPONDENCE_TARGETS for name in names)
    lines = [
        f"base={base or ''}",
        f"should_run={str(bool(names)).lower()}",
        f"targets={json.dumps(names, separators=(',', ':'))}",
        f"run_correspondence={str(run_correspondence).lower()}",
    ]
    print("\n".join(lines))
    if args.github_output:
        with args.github_output.open("a", encoding="utf-8") as handle:
            handle.write("".join(line + "\n" for line in lines))
    return 0


def cmd_extract(args: argparse.Namespace) -> int:
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    import lean_verify_ci_parallel  # noqa: PLC0415

    budget = lean_verify_ci_parallel.thread_budget(os.environ, os.cpu_count())
    all_targets = load_targets(args.root)
    resolved = resolve_extract_targets(all_targets, parse_target_names(args.targets_json))
    targets = [target for target in resolved if target.get("extract")]
    workers = lean_verify_ci_parallel.worker_count(budget, args.jobs, len(targets))
    out_dir = args.out_dir.resolve()
    out_dir.mkdir(parents=True, exist_ok=True)
    return lean_verify_ci_parallel.extract_targets(args.root, args.aeneas_dir.resolve(), out_dir, targets, workers)


def diff_targets(root: Path, targets: list[dict], out_dir: Path, diff_file: Path) -> bool:
    diffs: list[str] = []
    has_drift = False
    for target in targets:
        ext = target.get("extract")
        if not ext:
            continue
        gen_dir = gen_dir_for(out_dir, target)
        for entry in ext.get("generated_files", []):
            committed = root / entry["committed"]
            generated = gen_dir / entry["generated"]
            if not generated.is_file():
                diffs.append(f"missing regenerated Lean file: {generated}\n")
                has_drift = True
                continue
            if not committed.is_file():
                diffs.append(f"missing committed Lean file: {committed}\n")
                has_drift = True
                continue
            com_lines = committed.read_text(encoding="utf-8").splitlines(keepends=True)
            gen_lines = generated.read_text(encoding="utf-8").splitlines(keepends=True)
            delta = "".join(
                difflib.unified_diff(com_lines, gen_lines, fromfile=entry["committed"], tofile=str(generated))
            )
            if delta:
                diffs.append(delta)
                has_drift = True
    diff_file.parent.mkdir(parents=True, exist_ok=True)
    content = "".join(diffs)
    diff_file.write_text(content, encoding="utf-8")
    if content:
        sys.stdout.write(content)
    return has_drift


def cmd_diff(args: argparse.Namespace) -> int:
    all_targets = load_targets(args.root)
    targets = resolve_extract_targets(all_targets, parse_target_names(args.targets_json))
    has_drift = diff_targets(args.root, targets, args.out_dir.resolve(), args.diff_file.resolve())
    return 1 if has_drift else 0


def sync_generated(root: Path, targets: list[dict], out_dir: Path) -> list[str]:
    copied: list[str] = []
    for target in targets:
        ext = target.get("extract")
        if not ext:
            continue
        gen_dir = gen_dir_for(out_dir, target)
        for entry in ext.get("generated_files", []):
            if entry["generated"].endswith("_Template.lean"):
                continue
            src = gen_dir / entry["generated"]
            dst = root / entry["committed"]
            if not dst.is_file() or src.read_bytes() != dst.read_bytes():
                shutil.copyfile(src, dst)
                copied.append(entry["committed"])
    return copied


def cmd_sync_generated(args: argparse.Namespace) -> int:
    all_targets = load_targets(args.root)
    targets = resolve_extract_targets(all_targets, parse_target_names(args.targets_json))
    sync_generated(args.root, targets, args.out_dir.resolve())
    return 0


def cmd_verify_proofs(args: argparse.Namespace) -> int:
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    import check_lean_axioms_isolation  # noqa: PLC0415
    import lean_verify_ci_parallel  # noqa: PLC0415

    budget = lean_verify_ci_parallel.thread_budget(os.environ, os.cpu_count())
    all_targets = load_targets(args.root)
    targets = resolve_targets(all_targets, parse_target_names(args.targets_json))
    if not targets:
        return 0
    checked = [target for target in targets if target.get("axioms_file")]
    workers = lean_verify_ci_parallel.worker_count(budget, args.jobs, len(checked))
    if violations := check_lean_axioms_isolation.check_all(args.root, selected_names={t["name"] for t in targets}):
        sys.stderr.writelines(f"::error::{v.format()}\n" for v in violations)
        return 1
    out_dir = args.out_dir.resolve()
    out_dir.mkdir(parents=True, exist_ok=True)
    lean_dir = args.root / LEAN_DIR
    env = {k: v for k, v in os.environ.items() if k != "CI"}

    lake_targets = [target["name"] for target in targets]
    build_res = subprocess.run(
        ["lake", "build", *lake_targets],
        cwd=lean_dir,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        check=False,
    )
    (out_dir / "lake_build.log").write_text(build_res.stdout, encoding="utf-8")
    sys.stdout.write(build_res.stdout)
    if build_res.returncode != 0:
        return build_res.returncode
    if re.search(r"declaration uses .sorry.", build_res.stdout):
        sys.stderr.write("::error::Lean proof uses sorry\n")
        return 1

    # The workers together keep to the thread budget of the single `lake build` above.
    axiom_env = {**env, "LEAN_NUM_THREADS": str(max(1, budget // workers))}
    return lean_verify_ci_parallel.verify_axioms(checked, lean_dir, out_dir, axiom_env, workers)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python3 scripts/lean_verify_ci.py", allow_abbrev=False)
    parser.add_argument("--root", type=Path, default=ROOT)
    sub = parser.add_subparsers(dest="command", required=True)

    p_changes = sub.add_parser("changes")
    p_changes.add_argument(
        "--event", required=True, choices=("pull_request", "merge_group", "push", "workflow_dispatch", "schedule")
    )
    p_changes.add_argument("--merge-group-base", default="")
    p_changes.add_argument("--push-before", default="")
    p_changes.add_argument("--github-output", type=Path)
    p_changes.set_defaults(func=cmd_changes)

    for name, func, extra in (
        ("extract", cmd_extract, "--aeneas-dir"),
        ("diff", cmd_diff, "--diff-file"),
        ("sync-generated", cmd_sync_generated, None),
        ("verify-proofs", cmd_verify_proofs, None),
    ):
        p = sub.add_parser(name)
        p.add_argument("--targets-json", required=True)
        p.add_argument("--out-dir", type=Path, required=True)
        if extra is not None:
            p.add_argument(extra, type=Path, required=True)
        if func in (cmd_extract, cmd_verify_proofs):
            p.add_argument("--jobs", help="targets at a time (default: LEAN_NUM_THREADS)")
        p.set_defaults(func=func)

    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    args.root = args.root.resolve()
    try:
        return args.func(args)
    except ValueError as exc:
        sys.stderr.write(f"error: {exc}\n")
        return 2


if __name__ == "__main__":
    sys.exit(main())
