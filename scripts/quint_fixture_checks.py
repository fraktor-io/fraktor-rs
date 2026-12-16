#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Runs one shard of the fixture checks of ci.yml's quint (fixtures) part (#2541).

Each check regenerates a fixture or trace file from its Quint spec and fails
when the checked-in file differs. One job ran them all in 14.4 to 17.4 of its
25 minutes on ubuntu-latest, so the part runs as SHARDS jobs and this table
gives each check to one of them. quint_run_fixtures.py, the slowest, is split
by fixture with its --shard option. With two shards, the second took up to
1161 s of the 1500 on ubuntu-latest (2026-12-13), and the mutants that name
the invariant they break (#2627) add two quint runs each, so the part runs as
three (#2691). Which shard the slow fixtures land in moves with every fixture
added, so the other checks are spread by their time on ubuntu-latest: the
third shard runs fsm_timing_traces.py (166 s), the second the next six
(137 s), and the first the rest (54 s). QUINT_SHARD and QUINT_SHARDS name the
shard, as for scripts/quint-check-specs.sh; QUINT_SHARDS must equal SHARDS,
which scripts/ci_quint_parts.py gives the matrix. Every check runs even after
one fails, and each prints the seconds it took.
"""

from __future__ import annotations

import os
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SHARDS = 3

# (shard, command) in the order each shard runs them.
CHECKS: tuple[tuple[int, tuple[str, ...]], ...] = (
    # The fixture that tools/no-std-reentry-verify replays (#689) is the output of execution_permit.qnt's runs.
    (1, ("scripts/execution_permit_traces.py", "--check")),
    # The bounds that condition-one-coverage measures against (#1158).
    (1, ("scripts/condition_one_clones_sections.py", "--check")),
    # The integration tests replay named runs from fixtures these write (#739).
    (1, ("scripts/quint_run_fixtures.py", "--check", "--shard=1/3")),
    (2, ("scripts/quint_run_fixtures.py", "--check", "--shard=2/3")),
    (3, ("scripts/quint_run_fixtures.py", "--check", "--shard=3/3")),
    (1, ("scripts/child_terminated_siblings_traces.py", "--check")),
    (1, ("scripts/guardian_delivery_traces.py", "--check")),
    (2, ("scripts/test_actor_ref_held_fixtures.py", "--check")),
    (1, ("scripts/test_actor_ref_traces.py", "--check")),
    (2, ("scripts/mailbox_selection_fixtures.py", "--check")),
    (1, ("scripts/boundary_close_traces.py", "--check")),
    (1, ("scripts/bounded_death_watch_traces.py", "--check")),
    (2, ("scripts/executor_timer_deadline_traces.py", "--check")),
    (1, ("scripts/terminate_from_receive_traces.py", "--check")),
    (1, ("scripts/actor_system_close_traces.py", "--check")),
    (2, ("scripts/fatal_delivery_traces.py", "--check")),
    (1, ("scripts/termination_callback_end_traces.py", "--check")),
    (1, ("scripts/test_fsm_ref_decision_fixtures.py", "--check")),
    (1, ("scripts/test_fsm_ref_receive_traces.py", "--check")),
    (3, ("scripts/fsm_timing_traces.py", "--check")),
    (3, ("tools/xtask/draft-ready/generate.sh", "--check")),
    (2, ("scripts/fsm_timer_boundary_traces.py", "--check")),
    (2, ("scripts/test_fsm_ref_traces.py", "--check")),
)


def shard_from_env(env: dict[str, str]) -> int:
    shard, shards = env.get("QUINT_SHARD", ""), env.get("QUINT_SHARDS", "")
    if shards != str(SHARDS) or shard not in {str(n) for n in range(1, SHARDS + 1)}:
        raise SystemExit(
            f"QUINT_SHARD and QUINT_SHARDS must name one of the {SHARDS} shards (got '{shard}' and '{shards}')"
        )
    return int(shard)


def commands_of(shard: int) -> list[tuple[str, ...]]:
    return [command for owner, command in CHECKS if owner == shard]


def main() -> int:
    shard = shard_from_env(dict(os.environ))
    failed = []
    for command in commands_of(shard):
        line = " ".join(command)
        print(f"::group::{line}", flush=True)
        started = time.monotonic()
        runner = "bash" if command[0].endswith(".sh") else sys.executable
        status = subprocess.run([runner, *command], cwd=ROOT, check=False).returncode
        print(f"{line} took {time.monotonic() - started:.0f}s", flush=True)
        print("::endgroup::", flush=True)
        if status != 0:
            failed.append(line)
    for line in failed:
        print(f"::error::{line} failed", flush=True)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
