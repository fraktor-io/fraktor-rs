#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Match ci.yml's jobs against scripts/check_pr.sh (#1956, #1960, #2043).

`python3 scripts/check_workflows_check_pr.py --merge-group-only '<command>'`
exits 0 when the command is in MERGE_GROUP_ONLY; check_pr.sh emits a
`::warning::` when a machine runs such a command, so its entry can be removed
once a machine can run it without failing unrelated PRs.
"""

from __future__ import annotations

import argparse
import os
import shlex
import shutil
import subprocess
import sys
import tempfile
from collections.abc import Iterable
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import select_check_pr_jobs  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
CHECK_PR = ROOT / "scripts" / "check_pr.sh"
# Commands of the jobs check_pr.sh runs that it does not run itself, with the reason. A human approves each entry.
MERGE_GROUP_ONLY: dict[str, str] = {
    "cargo test --manifest-path scripts/issue-263/irq-model/Cargo.toml --target armv5te-unknown-linux-gnueabi": (
        "Spark の image に qemu-user と armv5te のリンカが無い（j5ik2o/heavy-queue#15、運用承認 2026-12-08）。"
        "host の試験は 64 bit の atomic がある target で組むので、armv5te だけが組む critical-section の版の"
        "カウンタ（割り込みが区間の中で起きても次の値を区間の後で返すこと）は host では確かめられない。"
        "image に道具が入ると check_pr.sh が流し、この行が残っていると ::warning:: を出す"
    )
}
from check_workflows_check_pr_data import (  # noqa: F401, E402
    CARGO,
    GIT,
    IGNORED_FLAGS,
    JOB_SELECTION,
    JQ,
    MBT_SELECTION,
    NO_FORMAL_TARGETS,
    NOT_LISTED,
    RECORD,
    RECORD_SHELL,
    RUSTUP,
    SCOPE,
    STUBBED_SCRIPTS,
    TOOLS,
)

Command = tuple[str, tuple[str, ...]]


def normalize(words: Iterable[str]) -> tuple[str, ...]:
    out: list[str] = []
    skip_next = False
    for word in words:
        if skip_next:
            skip_next = False
        elif word == "-j":
            skip_next = True
        elif not (word.startswith("-j") and word[2:].isdigit()) and word not in IGNORED_FLAGS:
            out.append(word)
    return tuple(out)


def check_pr_calls(check_pr: Path, *args: str, scope: str = "", jobs: str = "") -> list[Command]:
    """Run check_pr.sh with a stand-in cargo and return the cargo calls it makes."""
    return check_pr_run(check_pr, *args, scope=scope, jobs=jobs)[0]


def check_pr_run(check_pr: Path, *args: str, scope: str = "", jobs: str = "") -> tuple[list[Command], list[str]]:
    """Run check_pr.sh with a stand-in cargo; return the cargo calls and the stubbed python scripts it runs."""
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        repo = root / "repo"
        scripts = repo / "scripts"
        scripts.mkdir(parents=True)
        shutil.copy(check_pr, scripts / "check_pr.sh")
        shutil.copy(ROOT / "scripts" / "syn_check.sh", scripts / "syn_check.sh")
        stubs = {
            **{name: RECORD if name.endswith(".py") else RECORD_SHELL for name in STUBBED_SCRIPTS},
            "scripts/select_rust_scope.py": SCOPE,
            "scripts/select_check_pr_jobs.py": JOB_SELECTION,
            "scripts/mbt_test_selection.py": MBT_SELECTION,
            "scripts/check_workflows_check_pr.py": NOT_LISTED,
            "scripts/select_formal_targets.py": NO_FORMAL_TARGETS,
        }
        for name, text in stubs.items():
            (repo / name).parent.mkdir(parents=True, exist_ok=True)
            write(repo / name, text)
        for crate in scope.split() or ["fraktor-actor"]:
            (root / "repo" / "crates" / crate).mkdir(parents=True, exist_ok=True)
        bin_dir = root / "bin"
        bin_dir.mkdir()
        write(bin_dir / "cargo", CARGO)
        write(bin_dir / "git", GIT)
        write(bin_dir / "jq", JQ)
        write(bin_dir / "rustup", RUSTUP)
        for tool in TOOLS:
            write(bin_dir / tool, "#!/bin/sh\n")
        os.symlink(sys.executable, bin_dir / "python3")
        log = root / "cargo.log"
        log.touch()
        script_log = root / "scripts.log"
        script_log.touch()
        env = {
            "PATH": f"{bin_dir}:/usr/bin:/bin",
            "HOME": temporary,
            "FRAKTOR_CHECK_PR_LOG_DIR": str(root / "logs"),
            "CHECK_PR_CARGO_LOG": str(log),
            "CHECK_PR_SCOPE": scope,
            "CHECK_PR_ALL_JOBS": " ".join(select_check_pr_jobs.JOBS),
            "CHECK_PR_JOBS": jobs,
            "CHECK_PR_SCRIPT_LOG": str(script_log),
        }
        result = subprocess.run(
            ["bash", str(scripts / "check_pr.sh"), "--full", *args],
            cwd=root / "repo",
            env=env,
            capture_output=True,
            text=True,
            timeout=60,
            check=False,
        )
        if result.returncode != 0:
            raise RuntimeError(
                f"check_pr.sh under the stand-in cargo exited {result.returncode}:\n{result.stdout}{result.stderr}"
            )
        calls = []
        for line in log.read_text(encoding="utf-8").splitlines():
            rustflags, _, argv = line.partition("\t")
            calls.append((rustflags, normalize(["cargo", *argv.split()])))
        return calls, script_log.read_text(encoding="utf-8").splitlines()


def write(path: Path, text: str) -> None:
    path.write_text(text, encoding="utf-8")
    path.chmod(0o755)


def main() -> int:
    parser = argparse.ArgumentParser(prog="python3 scripts/check_workflows_check_pr.py", allow_abbrev=False)
    parser.add_argument(
        "--merge-group-only",
        required=True,
        metavar="COMMAND",
        help="exit 0 when the command is in MERGE_GROUP_ONLY, 1 otherwise",
    )
    command = " ".join(normalize(shlex.split(parser.parse_args().merge_group_only)))
    return 0 if command in MERGE_GROUP_ONLY else 1


if __name__ == "__main__":
    sys.exit(main())
