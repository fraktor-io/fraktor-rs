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
import subprocess
import sys
import tempfile
from pathlib import Path

SPEC = Path("crates/actor/kernel/specs/impl/condition_one_clones_impl.qnt")
QUINT = "./node_modules/.bin/quint"
SEED = "0x1"

# name: (the text in the spec, its replacement, what the change breaks)
MUTANTS = {
    "transient-clone": (
        "pure val tell: List[Step] = [clone(2)]",
        "pure val tell: List[Step] = [clone(2), clone(1), release(1)]",
        "the tell clones the recipient and drops it in the same call",
    ),
    "retained-recipient": (
        "| Queued => tell.concat([release(2)])",
        "| Queued => tell.concat([clone(2), release(2)])",
        "the queued envelope also holds its recipient, and keeps it",
    ),
    "second-walk-back": (
        "| Wins => tell.concat([clone(1), walkBack, release(2), release(1)])",
        "| Wins => tell.concat([clone(1), walkBack, walkBack, release(2), release(1)])",
        "the winning send walks back to the dispatcher twice",
    ),
}


def violates(spec: Path) -> bool:
    env = {key: value for key, value in os.environ.items() if key != "FORCE_COLOR"}
    env["NO_COLOR"] = "1"
    result = subprocess.run(
        [QUINT, "run", "--invariant=invariant", "--max-steps=20", "--max-samples=10000", f"--seed={SEED}", str(spec)],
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
            copy = Path(work) / SPEC.name
            copy.write_text(source.replace(text, replacement))
            killed = violates(copy)
            print(f"{name} ({breaks}): {'violation found' if killed else 'NOT KILLED'}")
            if not killed:
                failed.append(f"mutant {name} is not killed")
    for failure in failed:
        print(f"::error::{failure}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
