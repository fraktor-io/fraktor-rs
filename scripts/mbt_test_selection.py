#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Checks that CI selects the Rust MBT replays that the MBT registry requires (#922).

A replay row names the CI job and step that run it, the package (or the
manifest of a crate outside the workspace), the test target and the test's
full libtest name. Two commands connect the row to what CI really runs:

``run`` wraps a ``cargo test`` command of a CI step. Before it runs the
command, it builds the same targets with the same arguments
(``--no-run --message-format=json``), and asks each test binary, with the
same libtest filters, for its tests (``--list``) and its ignored tests
(``--list --ignored``). It writes what the command selects to a list file
and then runs the command unchanged::

    python3 scripts/mbt_test_selection.py run --step "cargo test" -- cargo test --workspace

``check`` reads the list files of the job and fails, naming the replay ID,
the targets of the MBT registry that use it and the step to look at,
when a required replay is not selected: the step left no list, a list could
not be taken, the step builds no such target, or the test is not compiled,
is ignored, or is filtered out. Every command of the step that builds the
row's target must select the test. A row with ``selection_tracking_issue``
is a known gap: it is reported with its issue and does not fail::

    python3 scripts/mbt_test_selection.py check --job check

The job defaults to ``$GITHUB_JOB`` and the list directory to
``$RUNNER_TEMP/mbt-test-lists``. Design: docs/design/qnt-gap-check.md (1).
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import tempfile
import tomllib
from dataclasses import dataclass
from pathlib import Path

import mbt_registry
from mbt_test_sharding import owned_by_shard, parse_shard, parse_unit_owners, shard_items
from mbt_test_sharding import sharded_command as build_sharded_command

ROOT = Path(__file__).resolve().parents[1]
COLLECTING_JOBS = ("check", "quint", "no-std-reentry", "kernel-no-std")
ISSUES = "https://github.com/fraktor-io/fraktor-rs/issues"
MODE_FLAGS = {"--ignored": "ignored", "--include-ignored": "include-ignored"}
LIST_ONLY_DROPPED = {"--quiet", "-q"}
CARGO_VALUE_OPTIONS = {
    "-p",
    "--package",
    "--exclude",
    "--manifest-path",
    "-F",
    "--features",
    "--target",
    "--target-dir",
    "--artifact-dir",
    "-j",
    "--jobs",
    "--bin",
    "--test",
    "--bench",
    "--example",
    "--profile",
    "--color",
    "--message-format",
    "--config",
    "-Z",
    "--lockfile-path",
}


@dataclass(frozen=True)
class Replay:
    replay_id: str
    spec: str
    job: str
    step: str
    target: str
    test: str
    package: str | None
    manifest: str | None
    tracking_issue: int | None

    @staticmethod
    def parse(spec, replay_id, row):
        missing = [key for key in ("job", "step", "target", "test") if not isinstance(row.get(key), str)]
        if ("package" in row) == ("manifest" in row):
            missing.append("package か manifest のどちらか一方")
        if missing:
            raise ValueError(f"再生の登録の `{spec}` / `{replay_id}` に {', '.join(missing)} がない")
        return Replay(
            replay_id,
            spec,
            row["job"],
            row["step"],
            row["target"],
            row["test"],
            row.get("package"),
            row.get("manifest"),
            row.get("selection_tracking_issue"),
        )

    def unit(self):
        return f"package `{self.package}`" if self.package else f"manifest `{self.manifest}`"

    def builds(self, binary):
        if binary["target"] != self.target:
            return False
        return binary["package"] == self.package if self.package else binary["manifest"] == self.manifest


def load_replays(root):
    tree = mbt_registry.WorkTree(root)
    mbt_registry.require(tree, mbt_registry.REPLAYS_FILE, mbt_registry.REPLAYS_DIR)
    rows = mbt_registry.load_replays(tree)
    replays = [
        Replay.parse(spec, rid, row) for spec, entries in sorted(rows.items()) for rid, row in sorted(entries.items())
    ]
    stray = [r for r in replays if r.job not in COLLECTING_JOBS]
    if stray:
        names = ", ".join(f"`{r.replay_id}` (job `{r.job}`)" for r in stray)
        raise ValueError(f"一覧を集める job ({', '.join(COLLECTING_JOBS)}) にない job を指す再生がある: {names}")
    return replays


def targets_by_replay(root):
    by_replay = {}
    for name, target in mbt_registry.load_targets(mbt_registry.WorkTree(root))["targets"].items():
        by_replay.setdefault(target["replay"], []).append(name)
        evidence = target.get("evidence", {})
        mutant = evidence.get("rust", {})
        if mutant.get("target") == name and mutant.get("replay") and mutant["replay"] != target["replay"]:
            by_replay.setdefault(mutant["replay"], []).append(name)
    return by_replay


def read_lists(directory, job):
    lists = []
    for path in sorted(Path(directory).glob("*.json")) if Path(directory).is_dir() else ():
        record = json.loads(path.read_text(encoding="utf-8"))
        if record["job"] == job:
            lists.append(record)
    return lists


def command_text(record):
    return " ".join(record["command"])


def binary_gap(replay, binary):
    if not binary["listed"]:
        return "テストバイナリが libtest ではなく一覧を取れない"
    if replay.test in binary["selected"]:
        return None
    if replay.test not in binary["compiled"]:
        return "テストがビルドに含まれない（cfg・feature で外れたか、名前の違い）"
    ignored = replay.test in binary["ignored"]
    if binary["mode"] == "normal" and ignored:
        return "#[ignore] で通常の実行から外れる"
    if binary["mode"] == "ignored" and not ignored:
        return "--ignored の実行で #[ignore] が付いていない"
    return "libtest のフィルタで外れる"


def replay_gaps(replay, lists):
    in_step = [record for record in lists if record["step"] == replay.step]
    if not in_step:
        return [f"step `{replay.step}` の一覧がない（step が流れなかったか、step 名の違い）"]
    gaps = [f"`{command_text(r)}` の一覧を取れなかった: {r['error']}" for r in in_step if r["error"]]
    builds = [(record, binary) for record in in_step for binary in record["binaries"] if replay.builds(binary)]
    if not builds and not gaps:
        gaps.append(f"step `{replay.step}` のどのコマンドも {replay.unit()} の target `{replay.target}` を組まない")
    for record, binary in builds:
        gap = binary_gap(replay, binary)
        if gap is not None:
            gaps.append(f"`{command_text(record)}`: {gap}")
    return gaps


def check(root, job, directory, packages=None, shard=None, unit_owners=None):
    """The replays of `job`, or of those of its replays whose package is in `packages` and the ones run by manifest."""
    lists = read_lists(directory, job)
    owners = unit_owners or {}
    replays = [
        r
        for r in load_replays(root)
        if r.job == job
        and (packages is None or r.package is None or r.package in packages)
        and (shard is None or owned_by_shard(r, lists, shard, owners))
    ]
    users = targets_by_replay(root)
    failures, known, selected = [], [], []
    for replay in replays:
        where = (
            f"job `{replay.job}` / step `{replay.step}` / {replay.unit()} / target `{replay.target}` / `{replay.test}`"
        )
        used_by = "、".join(f"`{name}`" for name in users.get(replay.replay_id, [])) or "なし"
        head = f"再生 `{replay.replay_id}`（対象 {used_by}、`{replay.spec}`）{where}"
        gaps = replay_gaps(replay, lists)
        if not gaps:
            selected.append(head)
            if replay.tracking_issue is not None:
                known.append(f"{head}。選ばれたので selection_tracking_issue #{replay.tracking_issue} を外せる")
        elif replay.tracking_issue is not None:
            known.append(
                f"{head}。{'。'.join(gaps)}。追跡 [#{replay.tracking_issue}]({ISSUES}/{replay.tracking_issue})"
            )
        else:
            failures.append(f"{head}。{'。'.join(gaps)}")
    return failures, known, selected


def render(job, failures, known, selected):
    lines = [f"# MBT の再生の選択（job `{job}`）", ""]
    for title, items in (("選ばれない必須の再生", failures), ("既知の未充足", known), ("選ばれた再生", selected)):
        lines.extend((f"## {title} ({len(items)})", ""))
        lines.extend(f"- {item}" for item in items)
        if items:
            lines.append("")
    return "\n".join(lines) + "\n"


def test_name(cargo_args):
    """Cargo's positional TESTNAME, which cargo passes to each binary as its first filter."""
    arguments = iter(cargo_args)
    for argument in arguments:
        if argument in CARGO_VALUE_OPTIONS:
            next(arguments, None)
        elif not argument.startswith("-"):
            return argument
    return None


def sharded_command(command, selected):
    cargo_args, libtest_args = split_command(command)
    return build_sharded_command(cargo_args, libtest_args, selected, CARGO_VALUE_OPTIONS)


def split_command(command):
    if command[:2] != ["cargo", "test"]:
        raise ValueError("run は `cargo test ...` の形のコマンドだけを包む")
    rest = command[2:]
    cargo_args, libtest_args = (rest[: rest.index("--")], rest[rest.index("--") + 1 :]) if "--" in rest else (rest, [])
    name = test_name(cargo_args)
    return cargo_args, ([name] if name is not None else []) + libtest_args


def harness_disabled(manifest, target):
    package = tomllib.loads(Path(manifest).read_text(encoding="utf-8"))
    sections = [package.get("lib", {})] + [
        t for key in ("bin", "test", "bench", "example") for t in package.get(key, [])
    ]
    return any(
        section.get("name", "").replace("-", "_") == target.replace("-", "_") and section.get("harness") is False
        for section in sections
    )


def package_name(manifest):
    return tomllib.loads(Path(manifest).read_text(encoding="utf-8"))["package"]["name"]


def report_build_failure(stdout, stderr):
    limit = 20
    diagnostic_count = 0
    errors = []
    others = []
    for line in stdout.splitlines():
        try:
            event = json.loads(line)
        except json.JSONDecodeError:
            event = None
        if isinstance(event, dict) and event.get("reason") == "compiler-message":
            diagnostic_count += 1
            message = event.get("message")
            level = None
            if isinstance(message, dict):
                level = message.get("level", "diagnostic")
                line = message.get("rendered") or f"{level}: {message.get('message', line)}"
            group = errors if level == "error" else others
            if len(group) < limit:
                group.append(line.rstrip())
        elif "error" in line.lower() or "warning" in line.lower():
            print(line, file=sys.stderr)
    for diagnostic in (errors + others)[:limit]:
        print(diagnostic, file=sys.stderr)
    if diagnostic_count > limit:
        print(f"... {diagnostic_count - limit} more diagnostics omitted", file=sys.stderr)
    lines = stderr.splitlines()
    for line in lines[:-50]:
        if "error" in line.lower() or "warning" in line.lower():
            print(line, file=sys.stderr)
    for line in lines[-50:]:
        print(line, file=sys.stderr)


def test_binaries(cargo_args):
    build = subprocess.run(
        ["cargo", "test", *cargo_args, "--no-run", "--message-format=json"],
        capture_output=True,
        text=True,
        errors="replace",
    )
    if build.returncode:
        report_build_failure(build.stdout, build.stderr)
        build.check_returncode()
    binaries = []
    for line in build.stdout.splitlines():
        message = json.loads(line) if line.startswith("{") else {}
        if message.get("reason") == "compiler-artifact" and message["profile"]["test"] and message.get("executable"):
            binaries.append(message)
    return binaries


def listed(executable, cwd, *args):
    output = subprocess.run(
        [executable, *args, "--list", "--format", "terse"], check=True, cwd=cwd, stdout=subprocess.PIPE, text=True
    ).stdout
    return sorted(line[: -len(": test")] for line in output.splitlines() if line.endswith(": test"))


def list_binary(message, libtest_args, root, shard=None):
    manifest = Path(message["manifest_path"])
    target = message["target"]["name"]
    try:
        relative = manifest.resolve().relative_to(root.resolve()).as_posix()
    except ValueError:
        relative = manifest.as_posix()
    binary = {
        "package": package_name(manifest),
        "manifest": relative,
        "target": target,
        "kinds": message["target"]["kind"],
    }
    if harness_disabled(manifest, target):
        return {**binary, "listed": False}
    mode = next((MODE_FLAGS[arg] for arg in libtest_args if arg in MODE_FLAGS), "normal")
    filters = [arg for arg in libtest_args if arg not in MODE_FLAGS and arg not in LIST_ONLY_DROPPED]
    executable, cwd = message["executable"], manifest.parent
    filtered = listed(executable, cwd, *filters)
    ignored = listed(executable, cwd, "--ignored")
    if mode == "normal":
        selected = sorted(set(filtered) - set(ignored))
    elif mode == "ignored":
        selected = sorted(set(filtered) & set(ignored))
    else:
        selected = filtered
    entry = {
        **binary,
        "listed": True,
        "mode": mode,
        "compiled": listed(executable, cwd),
        "ignored": ignored,
        "selected": selected,
    }
    if shard is not None:
        entry["shard"] = list(shard)
        entry["shard_pool"] = selected
        entry["selected"] = shard_items(selected, shard)
    return entry


def collect(command, root, shard=None):
    cargo_args, libtest_args = split_command(command)
    try:
        try:
            artifacts = test_binaries(cargo_args)
        except subprocess.CalledProcessError as error:
            return [], f"CalledProcessError: {error}", error.returncode
        return [list_binary(message, libtest_args, root, shard=shard) for message in artifacts], None, 0
    except (OSError, ValueError, KeyError, subprocess.CalledProcessError, tomllib.TOMLDecodeError) as error:
        return [], f"{type(error).__name__}: {error}", 0


def run(job, step, directory, command, root, shard=None, unit_owners=None):
    binaries, error, build_status = collect(command, root, shard=shard)
    if error:
        print(
            f"::error::MBT test selection: the list of `{' '.join(command)}` in step `{step}` failed: {error}",
            file=sys.stderr,
        )
    Path(directory).mkdir(parents=True, exist_ok=True)
    record = {"job": job, "step": step, "command": command, "error": error, "binaries": binaries}
    if shard is not None:
        record["shard"] = list(shard)
    if unit_owners:
        record["unit_owners"] = dict(unit_owners)
    handle, path = tempfile.mkstemp(dir=directory, suffix=".json")
    with os.fdopen(handle, "w", encoding="utf-8") as file:
        json.dump(record, file)
    sys.stdout.flush()
    if shard is not None and not error:
        selected = sorted({test for binary in binaries if binary.get("listed") for test in binary["selected"]})
        if not selected:
            return 0
        return subprocess.run(sharded_command(command, selected)).returncode
    return subprocess.run(command).returncode or build_status


def default_directory():
    runner_temp = os.environ.get("RUNNER_TEMP")
    return Path(runner_temp) / "mbt-test-lists" if runner_temp else None


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--root", type=Path, default=ROOT)
    parser.add_argument("--lists", type=Path, default=default_directory(), help="directory of the list files")
    parser.add_argument("--job", default=os.environ.get("GITHUB_JOB"), help="CI job (default $GITHUB_JOB)")
    commands = parser.add_subparsers(dest="action", required=True)
    run_parser = commands.add_parser("run", help="list what a cargo test command selects, then run it")
    run_parser.add_argument("--step", required=True, help="name of the CI step")
    run_parser.add_argument("--shard", help="run only shard K/N of the selected tests")
    run_parser.add_argument(
        "--unit-owner",
        action="append",
        dest="unit_owners",
        help="record unsharded unit ownership as UNIT=SHARD in the list file (repeatable)",
    )
    run_parser.add_argument("command", nargs=argparse.REMAINDER, help="-- cargo test ...")
    check_parser = commands.add_parser("check", help="fail when a required replay of the job is not selected")
    check_parser.add_argument(
        "--package",
        action="append",
        dest="packages",
        help="check only the replays of this package (repeatable); scripts/check_pr.sh tests only the changed crates",
    )
    check_parser.add_argument("--shard", help="check only the replays owned by shard K/N")
    check_parser.add_argument(
        "--unit-owner",
        action="append",
        dest="unit_owners",
        help="assign an unsharded package or manifest to a shard as UNIT=SHARD (repeatable)",
    )
    args = parser.parse_args(argv)
    if not args.job or args.lists is None:
        parser.error("--job and --lists are required outside GitHub Actions")
    try:
        shard = parse_shard(args.shard) if args.shard else None
        unit_owners = parse_unit_owners(getattr(args, "unit_owners", None))
    except ValueError as error:
        parser.error(str(error))
    if args.action == "run":
        command = args.command[1:] if args.command[:1] == ["--"] else args.command
        return run(args.job, args.step, args.lists, command, args.root, shard=shard, unit_owners=unit_owners)
    try:
        failures, known, selected = check(
            args.root, args.job, args.lists, args.packages, shard=shard, unit_owners=unit_owners
        )
    except (OSError, ValueError, KeyError, json.JSONDecodeError) as error:
        print(f"::error::MBT test selection: {error}", file=sys.stderr)
        return 2
    report = render(args.job, failures, known, selected)
    sys.stdout.write(report)
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a", encoding="utf-8") as file:
            file.write(report)
    for failure in failures:
        print(f"::error::MBT test selection: {failure}", file=sys.stderr)
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
