#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Checks that crates/actor/kernel/specs/impl/condition_one_clones_impl.qnt rejects its mutants.

Each mutant is a one-place text change applied to a copy in a temporary
directory. `quint run --invariant=invariant` with a fixed seed must report a
violation for every mutant, and none for the spec as it is.

Run from the repository root after `npm ci`:

    python3 scripts/quint_condition_one_mutants.py
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

SPEC = Path("crates/actor/kernel/specs/impl/condition_one_clones_impl.qnt")
CONTRACT = Path("crates/actor/kernel/specs/interface/message_sender_contract.qnt")
MAIN = "condition_one_clones_impl"
QUINT = "./node_modules/.bin/quint"
SEED = "0x1"

# name: (the text in the spec, its replacement, what the change breaks)
MUTANTS = {
    "transient-clone": (
        "| Queued => [clone(held(origin)), release(held(origin))]",
        "| Queued => [clone(held(origin) + 1), release(held(origin) + 1)]",
        "the tell clones the recipient and drops it with the message",
    ),
    "retained-recipient": (
        "| Queued => [clone(held(origin)), release(held(origin))]",
        "| Queued => [clone(held(origin) + 1), release(held(origin))]",
        "the queued envelope also holds its recipient, and keeps it",
    ),
    "second-walk-back": (
        "| Wins => [clone(held(origin)), clone(1), WALK_BACK, release(held(origin)), release(1)]",
        "| Wins => [clone(held(origin)), clone(1), { ...NOTHING, upgrades: 2 }, release(held(origin)), release(1)]",
        "the winning send walks back to the dispatcher twice",
    ),
    "pooled-walk-back": (
        "clone(held(origin)), clone(1), clone(1), release(1),",
        "clone(held(origin)), clone(1), { ...clone(1), upgrades: 1 }, release(1),",
        "the send to a pool walks back to the dispatcher for its executor (#101)",
    ),
    "pooled-run-clones-the-link": (
        "        release(held(origin)), release(1),\n",
        "        clone(1), release(held(origin)), release(1), release(1),\n",
        "the thread that runs the mailbox clones its link to the executor (#2480)",
    ),
    "eager-dead-letters": (
        "pure def held(origin: contract::Origin): int = if (origin == contract::Nobody) 0 else 1",
        "pure def held(origin: contract::Origin): int = 1",
        "the envelope of a message without a sender holds the dead letters (#101)",
    ),
}


def broken_copy(work: Path, text: str, replacement: str) -> Path:
    """Writes the spec with `replacement` for `text` below `work`, where its import finds the contract."""
    interface = work / "interface"
    interface.mkdir(exist_ok=True)
    shutil.copy(CONTRACT, interface)
    copy = work / "impl" / SPEC.name
    copy.parent.mkdir(exist_ok=True)
    copy.write_text(SPEC.read_text().replace(text, replacement))
    return copy


def violates(spec: Path) -> bool:
    env = {key: value for key, value in os.environ.items() if key != "FORCE_COLOR"}
    env["NO_COLOR"] = "1"
    result = subprocess.run(
        [
            QUINT,
            "run",
            f"--main={MAIN}",
            "--invariant=invariant",
            "--max-steps=20",
            "--max-samples=10000",
            f"--seed={SEED}",
            str(spec),
        ],
        capture_output=True,
        text=True,
        env=env,
    )
    output = result.stdout + result.stderr
    if "[violation]" in output:
        return True
    if result.returncode == 0 and "[ok]" in output:
        return False
    sys.exit(f"quint run on {spec} gave no result:\n{output}")


def main() -> int:
    source = SPEC.read_text()
    failed = []
    if violates(SPEC):
        failed.append("the spec as it is violates its invariant")
    with tempfile.TemporaryDirectory() as work:
        for name, (text, replacement, breaks) in MUTANTS.items():
            if source.count(text) != 1:
                sys.exit(f"mutant {name}: {text!r} is not in the spec exactly once")
            copy = broken_copy(Path(work), text, replacement)
            killed = violates(copy)
            print(f"{name} ({breaks}): {'violation found' if killed else 'NOT KILLED'}")
            if not killed:
                failed.append(f"mutant {name} is not killed")
    for failure in failed:
        print(f"::error::{failure}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
