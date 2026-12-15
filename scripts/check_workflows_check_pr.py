#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Match ci.yml's jobs against scripts/check_pr.sh (#1956, #1960, #2043).

Since #2043 a PR to main runs the full workspace check and secondary matrix
(heavy Linux jobs on self-hosted `fraktor-pr`, OS-specific jobs on GitHub
runners), while merge_group runs only the core jobs (`check`, `fast-gates`,
`quint-parts`, `quint`, `Fraktor CI Gate`) on self-hosted `fraktor` runners. Keeping
check_pr.sh aligned with ci.yml still catches failures before the push.

check_pr.sh runs under a stand-in cargo that records each call and the
RUSTFLAGS it got. Every cargo command of the check job, with the RUSTFLAGS of
its step, has to be among the calls `check_pr.sh --all` makes. `-j`,
`--locked` and `--quiet` do not change what is built, and a `$` word of
ci.yml matches any word. A command only merge_group runs is listed in
MERGE_GROUP_ONLY with the reason, which a human approves.

Every step of the check and fast-gates jobs that runs a script is in STEPS,
as one check_pr.sh runs too or as one only CI runs, with the reason. The two
jobs are the halves of the one check job before #2704. A step added to either
job without an entry fails, and so does an entry left after its step is gone
from both.

Every job of ci.yml, each row of a fixed `os` matrix on its own, is in JOBS,
which says where it runs before merge_group (#1960): in check_pr.sh, or only
in merge_group or on a manual run, with the reason. A job added to ci.yml
without an entry fails, and so does an entry left after its job is gone. The
cargo commands of the other jobs check_pr.sh runs are matched as the check
job's are, and each script such a job runs with python3 has to be in
check_pr.sh.

`python3 scripts/check_workflows_check_pr.py --merge-group-only '<command>'`
exits 0 when the command is in MERGE_GROUP_ONLY; check_pr.sh emits a
`::warning::` when a machine runs such a command, so its entry can be removed
once a machine can run it without failing unrelated PRs.
"""

from __future__ import annotations

import argparse
import os
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
from collections.abc import Callable, Iterable
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import select_check_pr_jobs  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
CHECK_PR = ROOT / "scripts" / "check_pr.sh"
CHECK_JOB = "check"
# The jobs whose steps STEPS lists: check's Rust steps, fast-gates (#2704), and docs-check (#249).
STEP_JOBS = (CHECK_JOB, "fast-gates", "docs-check")
# Commands of the jobs check_pr.sh runs that it does not run itself, with the reason. A human approves each entry.
MERGE_GROUP_ONLY: dict[str, str] = {
    "cargo test --manifest-path scripts/issue-263/irq-model/Cargo.toml --target armv5te-unknown-linux-gnueabi": (
        "Spark の image に qemu-user と armv5te のリンカが無い（j5ik2o/heavy-queue#15、運用承認 2026-12-08）。"
        "host の試験は 64 bit の atomic がある target で組むので、armv5te だけが組む critical-section の版の"
        "カウンタ（割り込みが区間の中で起きても次の値を区間の後で返すこと）は host では確かめられない。"
        "image に道具が入ると check_pr.sh が流し、この行が残っていると ::warning:: を出す"
    )
}
# Where each job of ci.yml runs before merge_group (#1960). LOCAL: check_pr.sh
# runs it (its cargo commands are matched); MERGE_GROUP: only merge_group runs
from check_workflows_check_pr_data import (  # noqa: F401, E402
    CARGO,
    CI_ONLY,
    DISPATCH,
    EQUIVALENT,
    GIT,
    IGNORED_FLAGS,
    JOB_SELECTION,
    JOBS,
    JQ,
    LOCAL,
    MBT_SELECTION,
    MERGE_GROUP,
    NO_FORMAL_TARGETS,
    NOT_LISTED,
    RECORD,
    RECORD_SHELL,
    RUSTUP,
    SCOPE,
    STEPS,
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


def cargo_commands(script: str) -> list[tuple[str | None, tuple[str, ...]]]:
    """The cargo commands of a `run` script, each cut at the first shell operator.

    Each comes with the RUSTFLAGS assigned right before it, or None.
    """
    found = []
    for line in script.replace("\\\n", " ").splitlines():
        lexer = shlex.shlex(line, posix=True, punctuation_chars=True)
        lexer.whitespace_split = True
        lexer.commenters = "#"
        try:
            words = list(lexer)
        except ValueError:
            continue
        for start, word in enumerate(words):
            if word != "cargo":
                continue
            end = next((i for i in range(start, len(words)) if set(words[i]) <= set("();<>|&")), len(words))
            found.append((assigned_rustflags(words[:start]), normalize(words[start:end])))
    return found


def assigned_rustflags(before: list[str]) -> str | None:
    """The value of a `RUSTFLAGS=...` among the assignments that directly precede a command."""
    rustflags = None
    for word in reversed(before):
        name, equals, value = word.partition("=")
        if not equals or not name.isidentifier():
            break
        if name == "RUSTFLAGS" and rustflags is None:
            rustflags = value
    return rustflags


def run_steps(workflow: dict, job_id: str = CHECK_JOB) -> list[dict]:
    job = ((workflow.get("jobs") or {}).get(job_id)) or {}
    return [step for step in job.get("steps") or [] if isinstance(step.get("run"), str)]


def job_rows(workflow: dict) -> dict[str, str]:
    """Each job of the workflow by its row in JOBS (`job (os)` for a fixed `os` matrix), mapped to its job id."""
    rows = {}
    for job_id, job in (workflow.get("jobs") or {}).items():
        oses = (((job or {}).get("strategy") or {}).get("matrix") or {}).get("os")
        if isinstance(oses, list):
            rows.update({f"{job_id} ({os_name})": job_id for os_name in oses})
        else:
            rows[job_id] = job_id
    return rows


def local_jobs(workflow: dict) -> list[str]:
    """The ids of the jobs check_pr.sh runs, a job with a matrix counting when one of its rows does."""
    return list(dict.fromkeys(job_id for row, job_id in job_rows(workflow).items() if JOBS.get(row, ("",))[0] == LOCAL))


def env_rustflags(scopes: Iterable[dict]) -> str:
    """RUSTFLAGS as the workflow, the job and the step set it, the later one winning (an empty value too)."""
    rustflags = ""
    for scope in scopes:
        env = scope.get("env") or {}
        if "RUSTFLAGS" in env:
            rustflags = str(env["RUSTFLAGS"] if env["RUSTFLAGS"] is not None else "")
    return rustflags


def ci_commands(workflow: dict, job_id: str = CHECK_JOB) -> list[Command]:
    job = ((workflow.get("jobs") or {}).get(job_id)) or {}
    return [
        (env_rustflags((workflow, job, step)) if rustflags is None else rustflags, command)
        for step in run_steps(workflow, job_id)
        for rustflags, command in cargo_commands(step["run"])
    ]


def job_messages(workflow: dict) -> list[str]:
    rows = job_rows(workflow)
    unlisted = [
        f"ci.yml の job `{row}` が scripts/check_workflows_check_pr.py の JOBS に無い。PR を出す前にどこで流れるかを書く"
        "（check_pr.sh に足すか、merge group だけ・手動だけの理由を書いて人の承認を取る）"
        for row in rows
        if row not in JOBS
    ]
    stale = [f"JOBS の `{row}` に当たる job が ci.yml に無い。消すか名前を合わせる" for row in JOBS if row not in rows]
    return unlisted + stale


PYTHON_SCRIPT = re.compile(r"python3\s+((?:scripts|tools)/\S+\.py)")
# Scripts of those jobs check_pr.sh does not run, with the reason.
REPORT_ONLY = {
    "scripts/report_qnt_gaps.py": "the step `Report candidate MBT replay selection` reports with continue-on-error and fails nothing"
}


def script_messages(workflow: dict, ran: list[str]) -> list[str]:
    """Each python3 script a job outside STEP_JOBS runs, when check_pr.sh runs the job, has to run in check_pr.sh --all."""
    return [
        f"job `{job_id}` の `{script}` を scripts/check_pr.sh が流さない。JOBS では check_pr.sh で流すことになっている"
        for job_id in local_jobs(workflow)
        if job_id not in STEP_JOBS
        for step in run_steps(workflow, job_id)
        for script in dict.fromkeys(PYTHON_SCRIPT.findall(step["run"]))
        if script not in REPORT_ONLY and script not in ran
    ]


def step_messages(workflow: dict) -> list[str]:
    steps = [(job_id, str(step.get("name"))) for job_id in STEP_JOBS for step in run_steps(workflow, job_id)]
    names = {name for _, name in steps}
    jobs = "・".join(f"`{job_id}`" for job_id in STEP_JOBS)
    unlisted = [
        f"job `{job_id}` の step `{name}` が scripts/check_workflows_check_pr.py の STEPS に無い。"
        "check_pr.sh でも流すか（LOCAL）、CI だけで流す理由（CI_ONLY、人の承認が要る）を書く"
        for job_id, name in steps
        if name not in STEPS
    ]
    stale = [
        f"STEPS の `{name}` に当たる step が job {jobs} のどちらにも無い。消すか名前を合わせる"
        for name in STEPS
        if name not in names
    ]
    return unlisted + stale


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
            ["bash", str(scripts / "check_pr.sh"), *args],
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


def matches(expected: tuple[str, ...], call: tuple[str, ...]) -> bool:
    return len(expected) == len(call) and all("$" in want or want == got for want, got in zip(expected, call))


def missing_commands(workflow: dict, calls: list[Command]) -> list[tuple[str, str, tuple[str, ...]]]:
    """The (job, RUSTFLAGS, command) of each cargo command of a job check_pr.sh runs that it does not run."""
    missing = []
    for job_id, (rustflags, command) in ((j, c) for j in local_jobs(workflow) for c in ci_commands(workflow, j)):
        text = " ".join(command)
        if text in MERGE_GROUP_ONLY:
            continue
        wanted = tuple(EQUIVALENT[text].split()) if text in EQUIVALENT else command
        if not any(flags == rustflags and matches(wanted, call) for flags, call in calls):
            missing.append((job_id, rustflags, command))
    return missing


def check_pr_violations(
    path: str, workflow: dict, make: Callable[[str, str], object], check_pr: Path | None = None
) -> list:
    """Violations (built by `make(rule, message)`) for each job without a row and each command check_pr.sh --all does not run."""
    if Path(path).name != "ci.yml":
        return []
    if CHECK_JOB not in (workflow.get("jobs") or {}):
        # The steps, commands and scripts are matched against the check job; the table of jobs still holds.
        return [make("check-pr", message) for message in job_messages(workflow)]
    calls, ran = check_pr_run(check_pr or CHECK_PR, "--all")
    messages = job_messages(workflow) + step_messages(workflow) + script_messages(workflow, ran)
    return [make("check-pr", message) for message in messages] + [
        make(
            "check-pr",
            (
                f"job `{job_id}` の `{'RUSTFLAGS=' + repr(flags) + ' ' if flags else ''}{' '.join(command)}` を "
                "scripts/check_pr.sh が --all で流さない。merge group で初めて落ちる。check_pr.sh に同じコマンドを足す"
                "（merge group だけで流すなら、理由を付けて scripts/check_workflows_check_pr.py の MERGE_GROUP_ONLY に載せ、人の承認を取る）"
            ),
        )
        for job_id, flags, command in missing_commands(workflow, calls)
    ]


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
