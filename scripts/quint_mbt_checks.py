#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Runs one shard of ci.yml's quint (mbt) job and verifies its replay selection.

On ubuntu-latest, running all 171 kernel MBT tests plus testkit and
ActorSelection replays in one job exceeded the 15-minute (900 s) timeout.
This runner splits the kernel MBT suite across SHARDS jobs via deterministic
round-robin sharding in scripts/mbt_test_selection.py and assigns the smaller
unsharded suites to specific shards:
  - Shard 1: kernel-source-tests 1/6 + fraktor-testkit + fraktor-testkit-typed + fraktor-persistence-adaptor-std + fraktor-actor-adaptor-embassy + fraktor-persistence-typed
  - Shard 2: kernel-source-tests 2/6 + fraktor-actor-adaptor-std + fraktor-edge-adaptor-tokio
  - Shard 3: kernel-source-tests 3/6 + fraktor-edge-kernel + fraktor-persistence-adaptor-tokio + fraktor-persistence + fraktor-actor-kernel (lend_cell_mbt_test)
  - Shard 4: kernel-source-tests 4/6 + fraktor-stream-kernel + fraktor-actor (actor_selection_ask_mbt, auto_receive, balancing_team_pool_mbt, dispatcher_after_drop_mbt, mailbox_contract, outside_watch_threads_mbt_test, custom_guardian_mbt_test, thread_names_mbt_test, scheduler_thread_mbt_test)
  - Shard 5: kernel-source-tests 5/6 + fraktor-persistence-kernel
  - Shard 6: kernel-source-tests 6/6 + fraktor-remote-kernel

QUINT_SHARD and QUINT_SHARDS select the shard (matching scripts/ci_quint_parts.py).
With --check-selection, the script runs scripts/mbt_test_selection.py check for
the same shard and unit ownership table so every required replay is verified by
exactly one shard.
"""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SHARDS = 6
UNIT_OWNERS: dict[str, int] = {
    "fraktor-testkit": 1,
    "fraktor-persistence-adaptor-std": 1,
    "fraktor-stream-kernel": 4,
    "fraktor-actor-adaptor-embassy": 1,
    "fraktor-actor-adaptor-std": 2,
    "fraktor-edge-adaptor-tokio": 2,
    "fraktor-edge-kernel": 3,
    "fraktor-persistence-adaptor-tokio": 3,
    "fraktor-persistence": 3,
    "fraktor-persistence-kernel": 5,
    "fraktor-persistence-typed": 1,
    "fraktor-remote-kernel": 6,
    "fraktor-actor": 4,
    "fraktor-actor-kernel": 3,
}

KERNEL_STEP = "quint-connect MBT"
KERNEL_CARGO_CMD: tuple[str, ...] = (
    "cargo",
    "test",
    "--locked",
    "--manifest-path",
    "tools/kernel-source-tests/Cargo.toml",
    "--lib",
    "--no-default-features",
    "--features",
    "test-support,blocking-api",
    "_mbt_test::",
    "--",
    "--ignored",
)

UNSHARDED_SUITES: tuple[tuple[int, str, tuple[str, ...]], ...] = (
    (1, "quint-connect MBT", ("cargo", "test", "-p", "fraktor-testkit", "--lib", "_mbt_test::", "--", "--ignored")),
    (
        1,
        "Typed actor MBT",
        ("cargo", "test", "-p", "fraktor-testkit-typed", "--test", "quint_replays", "--", "--ignored"),
    ),
    (
        1,
        "Persistence std driver MBT",
        ("cargo", "test", "-p", "fraktor-persistence-adaptor-std", "--test", "quint_replays", "--", "--ignored"),
    ),
    (
        4,
        "Stream kernel MBT",
        ("cargo", "test", "-p", "fraktor-stream-kernel", "--test", "quint_replays", "--", "--ignored"),
    ),
    (
        3,
        "Edge session and gateway proxy MBT",
        ("cargo", "test", "-p", "fraktor-edge-kernel", "--test", "edge_kernel", "_mbt_test::", "--", "--ignored"),
    ),
    (
        6,
        "Remote kernel MBT",
        (
            "cargo",
            "test",
            "-p",
            "fraktor-remote-kernel",
            "--test",
            "remote_compression_advertise_mbt_test",
            "--test",
            "remote_compression_drop_mbt_test",
            "--test",
            "remote_compression_wire_mbt_test",
            "--test",
            "remote_inbound_deserialization_mbt_test",
            "--test",
            "remote_instruments_mbt_test",
            "--test",
            "remote_quarantine_notice_mbt_test",
            "--test",
            "remote_subscriptions_mbt_test",
            "--test",
            "remote_system_message_mbt_test",
            "--test",
            "remote_watcher_mbt_test",
            "--",
            "--ignored",
        ),
    ),
    (
        1,
        "Embassy host signal MBT",
        (
            "cargo",
            "test",
            "-p",
            "fraktor-actor-adaptor-embassy",
            "--test",
            "embassy_host_signal_mbt",
            "--",
            "--ignored",
        ),
    ),
    (
        2,
        "Std adaptor MBT",
        (
            "cargo",
            "test",
            "-p",
            "fraktor-actor-adaptor-std",
            "--features",
            "tracing",
            "--lib",
            "--test",
            "runnable_mbt_test",
            "--test",
            "std_fork_join_executor_mbt_test",
            "--test",
            "std_thread_pool_mbt_test",
            "--test",
            "std_thread_pool_factory_mbt_test",
            "--",
            "--ignored",
        ),
    ),
    (
        3,
        "Persistence Tokio driver MBT",
        (
            "cargo",
            "test",
            "-p",
            "fraktor-persistence-adaptor-tokio",
            "--test",
            "persistence_tokio_driver_mbt_test",
            "--test",
            "failed_snapshot_save",
            "--test",
            "runtime_stop",
            "--test",
            "supervised_overlap",
            "--",
            "--ignored",
        ),
    ),
    (
        3,
        "Persistence Tokio bundle cancel MBT",
        (
            "cargo",
            "test",
            "-p",
            "fraktor-persistence",
            "--features",
            "tokio",
            "--test",
            "tokio_persistence_bundle_cancel_mbt_test",
            "--test",
            "operation_timeouts",
            "--",
            "--ignored",
        ),
    ),
    (
        5,
        "Persistence kernel MBT",
        ("cargo", "test", "-p", "fraktor-persistence-kernel", "--test", "quint_replays", "--", "--ignored"),
    ),
    (
        1,
        "Persistence typed effector MBT",
        ("cargo", "test", "-p", "fraktor-persistence-typed", "--test", "effector", "--", "--ignored"),
    ),
    (
        2,
        "Edge TCP gateway MBT",
        (
            "cargo",
            "test",
            "-p",
            "fraktor-edge-adaptor-tokio",
            "--test",
            "tcp_gateway",
            "_mbt_test::",
            "--",
            "--ignored",
        ),
    ),
    (
        3,
        "Lend cell MBT",
        ("cargo", "test", "-p", "fraktor-actor-kernel", "--test", "lend_cell_mbt_test", "--", "--ignored"),
    ),
    (
        4,
        "Actor bundle MBT",
        (
            "cargo",
            "test",
            "-p",
            "fraktor-actor",
            "--test",
            "actor_selection_ask_mbt",
            "--test",
            "auto_receive",
            "--test",
            "balancing_team_pool_mbt",
            "--test",
            "dispatcher_after_drop_mbt",
            "--test",
            "mailbox_contract",
            "--test",
            "outside_watch_threads_mbt_test",
            "--test",
            "custom_guardian_mbt_test",
            "--test",
            "thread_names_mbt_test",
            "--test",
            "scheduler_thread_mbt_test",
            "--",
            "--ignored",
        ),
    ),
)


def shard_from_env(env: dict[str, str]) -> int:
    shard, shards = env.get("QUINT_SHARD", ""), env.get("QUINT_SHARDS", "")
    if shards != str(SHARDS) or shard not in {str(n) for n in range(1, SHARDS + 1)}:
        raise SystemExit(
            f"QUINT_SHARD and QUINT_SHARDS must name one of the {SHARDS} shards (got '{shard}' and '{shards}')"
        )
    return int(shard)


def run_commands_of(shard: int) -> list[tuple[str, ...]]:
    kernel_cmd = [
        "scripts/mbt_test_selection.py",
        "--job",
        "quint",
        "run",
        "--step",
        KERNEL_STEP,
        "--shard",
        f"{shard}/{SHARDS}",
    ]
    for unit, owner in sorted(UNIT_OWNERS.items()):
        kernel_cmd.extend(("--unit-owner", f"{unit}={owner}"))
    kernel_cmd.extend(("--", *KERNEL_CARGO_CMD))
    commands: list[tuple[str, ...]] = [tuple(kernel_cmd)]
    for owner, step, cargo_cmd in UNSHARDED_SUITES:
        if owner == shard:
            commands.append(
                ("scripts/mbt_test_selection.py", "--job", "quint", "run", "--step", step, "--", *cargo_cmd)
            )
    return commands


def check_selection_command(shard: int) -> tuple[str, ...]:
    command = ["scripts/mbt_test_selection.py", "--job", "quint", "check", "--shard", f"{shard}/{SHARDS}"]
    for unit, owner in sorted(UNIT_OWNERS.items()):
        command.extend(("--unit-owner", f"{unit}={owner}"))
    return tuple(command)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--check-selection",
        action="store_true",
        help="verify that every required replay owned by this shard was selected",
    )
    args = parser.parse_args(argv)
    shard = shard_from_env(dict(os.environ))
    if args.check_selection:
        command = check_selection_command(shard)
        return subprocess.run([sys.executable, *command], cwd=ROOT, check=False).returncode
    for command in run_commands_of(shard):
        line = " ".join(command)
        print(f"::group::{line}", flush=True)
        started = time.monotonic()
        status = subprocess.run([sys.executable, *command], cwd=ROOT, check=False).returncode
        print(f"{line} took {time.monotonic() - started:.0f}s", flush=True)
        print("::endgroup::", flush=True)
        if status != 0:
            return status
    return 0


if __name__ == "__main__":
    sys.exit(main())
