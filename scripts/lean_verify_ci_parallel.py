# SPDX-License-Identifier: Apache-2.0
"""Run the programs of scripts/lean_verify_ci.py for several Lean targets at a time.

lean_verify_ci.py imports this module only inside `extract` and `verify-proofs`, because
lean-clean-check.yml checks that file out without it.
"""

from __future__ import annotations

import functools
import re
import subprocess
import sys
import threading
from collections.abc import Callable, Iterator, Mapping
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path

import lean_verify_ci

POSITIVE_INT_RE = re.compile(r"[1-9][0-9]{0,5}")
# Without a quota in LEAN_NUM_THREADS, the cores of the host say nothing about what this process may
# use, so the default is the one of tools/lean/scripts/build.sh.
DEFAULT_THREADS = 4
# Each Lean process maps Mathlib, so the number of processes stays bounded on any host.
MAX_JOBS = 16


def positive_int(source: str, raw: str) -> int:
    if not POSITIVE_INT_RE.fullmatch(raw):
        raise ValueError(f"{source} must be a positive integer, not {raw!r}")
    return int(raw)


def thread_budget(env: Mapping[str, str], cpu_count: int | None) -> int:
    """The threads this process may use: LEAN_NUM_THREADS, or a small default when it is unset."""
    raw = env.get("LEAN_NUM_THREADS")
    return min(cpu_count or 1, DEFAULT_THREADS) if raw is None else positive_int("LEAN_NUM_THREADS", raw)


def worker_count(budget: int, jobs: str | None, tasks: int) -> int:
    """How many targets run at a time: `--jobs`, or the thread budget, and never more than there are."""
    wanted = budget if jobs is None else positive_int("--jobs", jobs)
    return max(1, min(wanted, tasks, MAX_JOBS))


@contextmanager
def map_targets(task: Callable[[dict], tuple], targets: list[dict], workers: int) -> Iterator[Iterator[tuple]]:
    """Run `task` for every target, `workers` at a time, and give the results in the order of `targets`.

    Leaving the block early, as an interrupt does, starts no further target.
    """
    pool = ThreadPoolExecutor(max_workers=workers)
    try:
        yield zip(targets, pool.map(task, targets), strict=True)
    finally:
        pool.shutdown(cancel_futures=True)


def run_captured(cmd: list[str], cwd: Path, env: Mapping[str, str] | None = None) -> tuple[int, str]:
    """Run `cmd` and return its exit code and its output, so that parallel runs do not mix their lines."""
    try:
        done = subprocess.run(
            cmd,
            cwd=cwd,
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            encoding="utf-8",
            errors="replace",
            check=False,
        )
    except OSError as exc:
        return 127, f"{cmd[0]}: {exc}\n"
    return done.returncode, done.stdout


def report(output: str, errors: list[str]) -> None:
    sys.stdout.write(output)
    sys.stdout.flush()
    sys.stderr.writelines(f"::error::{error}\n" for error in errors)
    sys.stderr.flush()


def llbc_path_for(out_dir: Path, target: dict) -> Path:
    """The .llbc file of `target`, in a directory of its own.

    Several targets share one `llbc_name`. The file name stays, since Aeneas takes the name of the
    Lean module from it.
    """
    return out_dir / f"llbc_{target['name']}" / target["extract"]["llbc_name"]


def extract_target(
    root: Path, aeneas_dir: Path, out_dir: Path, charon_lock: threading.Lock, target: dict
) -> tuple[str, list[str]]:
    """Run Charon and then Aeneas for `target`, and return their output and the errors."""
    llbc_path = llbc_path_for(out_dir, target)
    llbc_path.parent.mkdir(parents=True, exist_ok=True)
    charon_cmd = lean_verify_ci.build_charon_command(aeneas_dir / "charon", target, llbc_path)
    with charon_lock:
        code, output = run_captured(charon_cmd, root / target["extract"]["crate_dir"])
    if code != 0:
        return output, [f"{target['name']}: charon exited with {code}"]
    aeneas_cmd = lean_verify_ci.build_aeneas_command(
        aeneas_dir / "aeneas", target, llbc_path, lean_verify_ci.gen_dir_for(out_dir, target)
    )
    code, aeneas_output = run_captured(aeneas_cmd, llbc_path.parent)
    return output + aeneas_output, [f"{target['name']}: aeneas exited with {code}"] if code != 0 else []


def extract_targets(root: Path, aeneas_dir: Path, out_dir: Path, targets: list[dict], workers: int) -> int:
    """Extract every target and return 1 when one of them failed.

    Charon drives Cargo, and the crates of a workspace share one target directory. One Charon at a
    time keeps every build as it is in a serial run. Aeneas, which takes most of the time, reads and
    writes only the directories of its own target.
    """
    task = functools.partial(extract_target, root, aeneas_dir, out_dir, threading.Lock())
    failed = False
    with map_targets(task, targets, workers) as results:
        for _, (output, errors) in results:
            report(output, errors)
            failed = failed or bool(errors)
    return 1 if failed else 0


def check_target_axioms(lean_dir: Path, env: Mapping[str, str], target: dict) -> tuple[int, str, list[str]]:
    """Run the `#print axioms` file of `target`, and return the exit code, the output and the errors."""
    code, output = run_captured(["lake", "env", "lean", target["axioms_file"]], lean_dir, env)
    if code != 0:
        return code, output, [f"{target['name']} axioms check failed: lean exited with {code}"]
    if errors := lean_verify_ci.check_axioms_output(output):
        return 1, output, [f"{target['name']} axioms check failed: {'; '.join(errors)}"]
    return 0, output, []


def verify_axioms(targets: list[dict], lean_dir: Path, out_dir: Path, env: Mapping[str, str], workers: int) -> int:
    """Check the axioms of every target and return the exit code of the first one that failed.

    `lake build` has just written the configuration and the .olean files. `lake env` therefore only
    takes the shared lock on the configuration, and `lean` without `-o` writes nothing.
    """
    first_failure = 0
    task = functools.partial(check_target_axioms, lean_dir, env)
    with map_targets(task, targets, workers) as results:
        for target, (code, output, errors) in results:
            (out_dir / f"{target['name']}_axioms.txt").write_text(output, encoding="utf-8")
            report(output, errors)
            first_failure = first_failure or code
    return first_failure
