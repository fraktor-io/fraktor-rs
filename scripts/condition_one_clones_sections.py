#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Writes the clones and walks back of each path of condition_one_clones_impl.qnt (#1158).

`quint run` with a fixed seed walks sections of every path of
crates/actor/kernel/specs/impl/condition_one_clones_impl.qnt, one step of a section at a
time. The state just before each `nextSection` is a finished section; its
`clones` and `upgrades` are what one message of that path costs. `<path>` is a
message with a sender and `<path>FromNobody` one without. Every finished
section of a path must agree, and the trace must finish a section of each
path. The same is done for each mutant of scripts/quint_condition_one_mutants.py.

scripts/condition_one_coverage.py reads the result: the clones and atomic
operations per message that it measures on the Rust side must equal the
spec's, and must differ from each mutant's on a path the mutant changes.

Run from the repository root after `npm ci`:

    python3 scripts/condition_one_clones_sections.py          # write the fixture
    python3 scripts/condition_one_clones_sections.py --check  # compare it
"""

from __future__ import annotations

import json
import subprocess
import sys
import tempfile
from pathlib import Path

from quint_condition_one_mutants import MAIN, MUTANTS, QUINT, SPEC, broken_copy

ROOT = Path(__file__).resolve().parent.parent
FIXTURE = ROOT / "crates/actor/bundle/tests/condition_one_clones_sections.json"
SEED = "0x1"
STEPS = 200
PATHS = (
    "Queued",
    "Wins",
    "Pooled",
    "Refused",
    "QueuedFromNobody",
    "WinsFromNobody",
    "PooledFromNobody",
    "RefusedFromNobody",
)


def number(value: object) -> int:
    return int(value["#bigint"]) if isinstance(value, dict) else int(value)


def sections(spec: Path) -> dict[str, dict[str, int]]:
    """The clones and walks back of a finished section of each path of `spec`."""
    with tempfile.TemporaryDirectory() as out:
        trace = Path(out, "trace.itf.json")
        subprocess.run(
            [
                QUINT,
                "run",
                f"--main={MAIN}",
                f"--seed={SEED}",
                f"--max-steps={STEPS}",
                "--max-samples=1",
                f"--out-itf={trace}",
                "--verbosity=0",
                str(spec),
            ],
            cwd=ROOT,
            check=True,
            stdout=subprocess.DEVNULL,
        )
        states = [state["state"] for state in json.loads(trace.read_text())["states"]]
    found: dict[str, dict[str, int]] = {}
    for before, after in zip(states, states[1:]):
        if number(after["sections"]) <= number(before["sections"]):
            continue
        path = before["path"]["tag"] + ("FromNobody" if before["seen"]["origin"]["tag"] == "Nobody" else "")
        totals = {key: number(before[key]) for key in ("clones", "upgrades", "live")}
        if found.setdefault(path, totals) != totals:
            sys.exit(f"{spec}: two finished {path} sections differ: {found[path]} and {totals}")
    missing = [path for path in PATHS if path not in found]
    if missing:
        sys.exit(f"{spec}: seed {SEED} with {STEPS} steps finishes no section of {', '.join(missing)}")
    return {path: found[path] for path in PATHS}


def generate() -> str:
    source = (ROOT / SPEC).read_text()
    spec = sections(ROOT / SPEC)
    kept = [path for path, totals in spec.items() if totals["live"] != 0]
    if kept:
        sys.exit(f"{SPEC}: a finished section of {', '.join(kept)} keeps clones")
    result = {"spec": spec, "mutants": {}}
    with tempfile.TemporaryDirectory() as work:
        for name, (text, replacement, breaks) in MUTANTS.items():
            if source.count(text) != 1:
                sys.exit(f"mutant {name}: {text!r} is not in the spec exactly once")
            copy = broken_copy(Path(work), text, replacement)
            result["mutants"][name] = {"breaks": breaks, "paths": sections(copy)}
    return json.dumps(result, indent=2) + "\n"


def main(argv: list[str]) -> int:
    text = generate()
    if "--check" in argv:
        if not FIXTURE.exists() or FIXTURE.read_text() != text:
            print(
                f"{FIXTURE.relative_to(ROOT)} differs from {SPEC}; rerun scripts/condition_one_clones_sections.py",
                file=sys.stderr,
            )
            return 1
        return 0
    FIXTURE.write_text(text)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
