"""Regenerates crates/actor/bundle/tests/boundary_close_traces.json (#635).

Spec: crates/actor/bundle/specs/interface/boundary_close_contract.qnt, runs every `run` whose
name ends in Test, with seed 0x635 and the quint pinned in package-lock.json.
The fixture maps each run to its states, keeping only the fields its replay in
crates/actor/bundle/tests/boundary_close_replay_test.rs reads. Every field is
a string, a boolean or a list of strings, so the fixture is plain JSON.

    python3 scripts/boundary_close_traces.py          # rewrite the fixtures
    python3 scripts/boundary_close_traces.py --check  # fail if one differs

A mutant (#854) is a copy of the spec with one change. The runs it names go
to boundary_close_<mutant>_traces.json, for the negative controls of the
replay; they fail their own `expect`, and their states are written all the
same.
"""

from __future__ import annotations

import json
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SPEC = "crates/actor/bundle/specs/interface/boundary_close_contract.qnt"
FIXTURE = ROOT / "crates/actor/bundle/tests/boundary_close_traces.json"
SEED = "0x635"
FIELDS = (
    "input",
    "catches",
    "closeFails",
    "closeAttempts",
    "callerUnwound",
    "completed",
    "callbackRuns",
    "errors",
    "held",
    "released",
)
RUNS = (
    "closeReturnsTest",
    "caughtFailureTest",
    "uncaughtFailureTest",
    "droppedUncaughtFailureTest",
    "droppedCaughtFailureTest",
)
MUTANTS = {
    # A catcher lets the close's panic reach the caller of `terminate`.
    "catcher_unwinds": (
        "val unwinds = closeFails and not(catches)",
        "val unwinds = closeFails",
        ("caughtFailureTest",),
    ),
    # A close failure that the catcher took is not logged.
    "failure_unlogged": (
        'errors\' = if (closeFails and catches) ["closeFailed"] else [],',
        "errors' = [],",
        ("caughtFailureTest",),
    ),
    # The end does not run the callback it took.
    "callback_skipped": (
        'callbackRuns\' = if (hasCallback and not(unwinds)) ["callback"] else [],',
        "callbackRuns' = [],",
        ("closeReturnsTest",),
    ),
}


def generate(runs: tuple[str, ...] = RUNS, source: str | None = None) -> str:
    """The fixture of `runs`; `source`, when given, replaces the spec's text."""
    with tempfile.TemporaryDirectory() as out:
        spec = SPEC
        if source is not None:
            spec = str(Path(out, Path(SPEC).name))
            Path(spec).write_text(source)
        subprocess.run(
            [
                str(ROOT / "node_modules/.bin/quint"),
                "test",
                f"--seed={SEED}",
                f"--out-itf={out}/{{test}}.itf.json",
                spec,
            ],
            cwd=ROOT,
            check=source is None,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL if source is not None else None,
        )
        traces = {}
        for run in runs:
            states = json.loads(Path(out, f"{run}.itf.json").read_text())["states"]
            traces[run] = [{field: state[field] for field in FIELDS} for state in states]
    lines = [f"{json.dumps(run)}:{json.dumps(states, separators=(',', ':'))}" for run, states in traces.items()]
    return "{\n" + ",\n".join(lines) + "\n}\n"


def main() -> int:
    args = sys.argv[1:]
    if args not in ([], ["--check"]):
        print("usage: python3 scripts/boundary_close_traces.py [--check]", file=sys.stderr)
        return 2
    outputs = {FIXTURE: generate()}
    source = (ROOT / SPEC).read_text()
    for mutant, (before, after, runs) in MUTANTS.items():
        if source.count(before) != 1:
            print(f"mutant {mutant} must match {SPEC} exactly once", file=sys.stderr)
            return 1
        fixture = FIXTURE.with_name(f"boundary_close_{mutant}_traces.json")
        outputs[fixture] = generate(runs, source.replace(before, after, 1))
    for fixture, generated in outputs.items():
        if args:
            if not fixture.exists() or fixture.read_text() != generated:
                print(
                    f"{fixture.relative_to(ROOT)} differs from {SPEC}; rerun scripts/boundary_close_traces.py",
                    file=sys.stderr,
                )
                return 1
        else:
            fixture.write_text(generated)
    return 0


if __name__ == "__main__":
    sys.exit(main())
