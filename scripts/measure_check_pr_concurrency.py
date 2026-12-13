#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Start N scripts/check_pr.sh runs at once and time them until the last ends (#1317).

Each run gets its own detached worktree of REF and its own cold target/ (one
shared target/ would measure cargo's build-directory lock instead of the
machine), with the same one-line change appended to --touch so that the
scoped check_pr.sh has something to check. node_modules/ and pekko/ are linked
from this checkout and kept out of the change. Prints one JSON object: every run's
end time and exit status, the time until the last run ended, and the
1-minute load average sampled every 10 seconds. The worktrees are removed at the
end, after every process of a run still going (when the measurement is
interrupted by SIGINT or SIGTERM, which only set a flag checked between steps
and are ignored during the teardown of at most 60 seconds per run) has ended;
the process group of a run already reaped is never signalled, since its ID may
have been reused. Each run builds into its own worktree's default target
directories and goes through the queue whatever the caller's environment. The logs stay.
The JSON names the --env keys, not their values.

Usage:
    python3 scripts/measure_check_pr_concurrency.py --runs 10 --ref origin/main \\
        --touch crates/fraktor-actor-typed/src/lib.rs [--env FRAKTOR_CHECK_PR_SLOTS=3]
"""

from __future__ import annotations

import argparse
import json
import os
import signal
import subprocess
import sys
import tempfile
import threading
import time
import tomllib
from pathlib import Path, PurePosixPath

REPO = Path(__file__).resolve().parent.parent
# Prepared once per checkout and only read by the gates, so every run links them.
SHARED = ("node_modules", "pekko")
# Each run builds into its worktree's default target directories (setting one
# would move the tools' CARGO_TARGET_TMPDIR under the ignored /target/), and
# every run goes through the queue, so these never reach a run.
RESERVED_ENV = ("CARGO_TARGET_DIR", "CARGO_BUILD_TARGET_DIR", "FRAKTOR_CHECK_PR_QUEUED")


def git(*args: str) -> str:
    return subprocess.run(["git", "-C", str(REPO), *args], check=True, capture_output=True, text=True).stdout


def sample_load(samples: list[tuple[float, float]], started: float, stop: threading.Event) -> None:
    while not stop.is_set():
        samples.append((round(time.monotonic() - started, 1), os.getloadavg()[0]))
        stop.wait(10)


def cargo_configs_setting_target_dir(directory: Path, cargo_home: Path) -> list[Path]:
    """Cargo config files a run in directory reads that set build.target-dir."""
    homes = {cargo_home, *(parent / ".cargo" for parent in (directory, *directory.parents))}
    # In one directory Cargo reads `config` and ignores `config.toml` beside it.
    candidates = sorted(cargo / "config" if (cargo / "config").is_file() else cargo / "config.toml" for cargo in homes)
    return [
        path
        for path in candidates
        if path.is_file() and "target-dir" in tomllib.loads(path.read_text("utf-8")).get("build", {})
    ]


def prepare_worktree(worktree: Path, commit: str, touch: PurePosixPath, env: dict[str, str]) -> None:
    """Check out commit at worktree, append the measured change and link the shared inputs."""
    git("worktree", "add", "--detach", "-q", str(worktree), commit)
    # As Cargo does: an empty CARGO_HOME means the default, a relative one is from the run's cwd.
    cargo_home = worktree / (env.get("CARGO_HOME") or Path(env.get("HOME") or Path.home()) / ".cargo")
    if shared := cargo_configs_setting_target_dir(worktree, cargo_home):
        listed = "、".join(map(str, shared))
        raise SystemExit(
            f"error: build.target-dir を設定した Cargo の設定があり、全実行が同じ target を使います: {listed}"
        )
    target = (worktree / touch).resolve()
    if not target.is_file() or not target.is_relative_to(worktree.resolve()):
        raise SystemExit(f"error: --touch {touch} は作業ツリーの中のファイルではありません")
    with target.open("a", encoding="utf-8") as touched:
        touched.write("// check_pr concurrency measurement\n")
    for shared in SHARED:
        if (REPO / shared).exists():
            (worktree / shared).symlink_to(REPO / shared)


def leader_exited(process: subprocess.Popen) -> bool:
    """Whether the run's leader exited, without reaping it."""
    return os.waitid(os.P_PID, process.pid, os.WEXITED | os.WNOHANG | os.WNOWAIT) is not None


def stop_group(process: subprocess.Popen) -> None:
    """End an unreaped run's whole process group: SIGTERM, then SIGKILL.

    SIGKILL follows once the leader exits, or after 60 seconds. The leader is
    reaped only after the last signal, so the group ID cannot be reused by an
    unrelated group while it is being signalled.
    """
    signal_group(process, signal.SIGTERM)
    deadline = time.monotonic() + 60
    while not leader_exited(process) and time.monotonic() < deadline:
        time.sleep(0.5)
    signal_group(process, signal.SIGKILL)
    process.wait()


def signal_group(process: subprocess.Popen, signum: int) -> bool:
    """Signal the run's group; False when only its exited leader is left.

    macOS answers EPERM for a group whose only member is an unreaped zombie.
    """
    try:
        os.killpg(process.pid, signum)
    except (ProcessLookupError, PermissionError):
        return False
    return True


def _parse_args() -> tuple[argparse.Namespace, PurePosixPath, dict[str, str]]:
    parser = argparse.ArgumentParser(prog="python3 scripts/measure_check_pr_concurrency.py")
    parser.add_argument("--runs", type=int, required=True)
    parser.add_argument("--ref", required=True)
    parser.add_argument("--touch", required=True, help=".rs file each run appends one // comment line to")
    parser.add_argument("--env", action="append", default=[], help="KEY=VALUE for every run")
    parser.add_argument("--dir", default=tempfile.gettempdir(), help="where the worktrees go")
    parser.add_argument("--logs", help="directory for each run's output (default: logs/ beside the worktrees)")
    args = parser.parse_args()
    touch = PurePosixPath(args.touch)
    if touch.is_absolute() or ".." in touch.parts or touch.suffix != ".rs":
        parser.error("--touch は作業ツリーの中の .rs ファイルの相対パスにしてください")
    overrides = dict(item.split("=", 1) for item in args.env)
    if reserved := sorted(set(overrides) & set(RESERVED_ENV)):
        parser.error(f"--env では {'、'.join(reserved)} を指定できません（各実行の target と順番待ちを保つため）")
    return args, touch, overrides


def main() -> int:
    args, touch, overrides = _parse_args()
    commit = git("rev-parse", "--verify", f"{args.ref}^{{commit}}").strip()
    base = Path(tempfile.mkdtemp(prefix="check-pr-measure-", dir=args.dir)).resolve()
    logs = Path(args.logs).resolve() if args.logs else base / "logs"
    logs.mkdir(parents=True, exist_ok=True)
    env = {key: value for key, value in os.environ.items() if key not in RESERVED_ENV}
    env.update(overrides)
    excludes = base / "excludes"
    excludes.write_text("".join(f"/{shared}\n" for shared in SHARED), encoding="utf-8")
    env.update(GIT_CONFIG_COUNT="1", GIT_CONFIG_KEY_0="core.excludesFile", GIT_CONFIG_VALUE_0=str(excludes))
    worktrees = [base / f"run-{index}" for index in range(args.runs)]
    processes: list[tuple[subprocess.Popen, object]] = []
    interrupted = threading.Event()
    for signum in (signal.SIGINT, signal.SIGTERM):
        signal.signal(signum, lambda _signum, _frame: interrupted.set())

    def stop_if_interrupted() -> None:
        if interrupted.is_set():
            raise SystemExit("interrupted: stopping the runs and removing the worktrees")

    try:
        for worktree in worktrees:
            stop_if_interrupted()
            prepare_worktree(worktree, commit, touch, env)
        samples: list[tuple[float, float]] = []
        stop = threading.Event()
        started = time.monotonic()
        sampler = threading.Thread(target=sample_load, args=(samples, started, stop), daemon=True)
        sampler.start()
        for index, worktree in enumerate(worktrees):
            output = (logs / f"run-{index}.log").open("w", encoding="utf-8")
            proc = subprocess.Popen(
                ["bash", "scripts/check_pr.sh"],
                cwd=worktree,
                env=env,
                stdout=output,
                stderr=subprocess.STDOUT,
                start_new_session=True,
            )
            processes.append((proc, output))
            stop_if_interrupted()
        runs = [None] * len(processes)
        while None in runs:
            stop_if_interrupted()
            for index, (process, _output) in enumerate(processes):
                if runs[index] is None and process.poll() is not None:
                    runs[index] = {
                        "pid": process.pid,
                        "exit": process.returncode,
                        "ended_s": round(time.monotonic() - started, 1),
                    }
            time.sleep(1)
        stop.set()
        sampler.join()
        summary = {
            "ref": args.ref,
            "commit": commit,
            "runs": args.runs,
            "touch": args.touch,
            "env": [item.split("=", 1)[0] for item in args.env],
            "total_s": max(run["ended_s"] for run in runs),
            "per_run": runs,
            "load_1m": samples,
            "logs": str(logs),
        }
        print(json.dumps(summary, ensure_ascii=False, indent=1))
        return 0 if all(run["exit"] == 0 for run in runs) else 1
    finally:
        signal.signal(signal.SIGINT, signal.SIG_IGN)
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        for process, output in processes:
            if process.returncode is None:
                stop_group(process)
            output.close()
        for worktree in worktrees:
            if worktree.exists():
                subprocess.run(["git", "-C", str(REPO), "worktree", "remove", "--force", str(worktree)], check=False)


if __name__ == "__main__":
    sys.exit(main())
