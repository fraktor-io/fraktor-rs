"""Regenerates crates/actor/bundle/tests/terminate_from_receive_traces.json (#708).

Spec: crates/actor/kernel/specs/interface/terminate_from_receive_contract.qnt, runs
terminateFromReceiveTest, with seed 0x708 and the quint pinned in
package-lock.json. The fixture pairs each named action with the
log it produces for terminate_from_receive_replay_test.rs.

    python3 scripts/terminate_from_receive_traces.py          # rewrite the fixtures
    python3 scripts/terminate_from_receive_traces.py --check  # fail if one differs

A mutant (#858) is a copy of the spec with one change. Its runs go to
terminate_from_receive_<mutant>_traces.json, for the negative controls of the
replay; they fail their own `expect`, and their states are written all the
same.
"""

from __future__ import annotations

import json
import subprocess
import sys
import tempfile
from pathlib import Path

from quint_run_fixtures import actions

ROOT = Path(__file__).resolve().parent.parent
SPEC = "crates/actor/kernel/specs/interface/terminate_from_receive_contract.qnt"
FIXTURE = ROOT / "crates/actor/bundle/tests/terminate_from_receive_traces.json"
SEED = "0x708"
RUNS = ("terminateFromReceiveTest",)
MUTANTS = {
    # `terminate()` called from `receive` has already ended the system.
    "terminate_completes_at_once": (
        'log\' = log.append(if (completed) "terminate:completed" else "terminate:pending"),',
        'log\' = log.append("terminate:completed"),',
    ),
    # The actor stops without its `postStop`.
    "no_post_stop": ("postStops' = 1, log' = log.append(\"postStop\"),", "postStops' = 1, log' = log,"),
    # `whenTerminated` completes twice.
    "completes_twice": (
        "completed' = true, log' = log.append(\"terminated\"),",
        'completed\' = true, log\' = log.append("terminated").append("terminated"),',
    ),
}


def generate(source: str | None = None) -> str:
    """The fixture of the runs; `source`, when given, replaces the spec's text."""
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
        for run in RUNS:
            states = json.loads(Path(out, f"{run}.itf.json").read_text())["states"]
            steps = actions(source if source is not None else (ROOT / SPEC).read_text(), run)
            traces[run] = [{"action": action, "log": state["log"]} for action, state in zip(steps, states, strict=True)]
    lines = [f"{json.dumps(run)}:{json.dumps(states, separators=(',', ':'))}" for run, states in traces.items()]
    return "{\n" + ",\n".join(lines) + "\n}\n"


def main() -> int:
    args = sys.argv[1:]
    if args not in ([], ["--check"]):
        print("usage: python3 scripts/terminate_from_receive_traces.py [--check]", file=sys.stderr)
        return 2
    outputs = {FIXTURE: generate()}
    source = (ROOT / SPEC).read_text()
    for mutant, (before, after) in MUTANTS.items():
        if source.count(before) != 1:
            print(f"mutant {mutant} must match {SPEC} exactly once", file=sys.stderr)
            return 1
        outputs[FIXTURE.with_name(f"terminate_from_receive_{mutant}_traces.json")] = generate(
            source.replace(before, after, 1)
        )
    for fixture, generated in outputs.items():
        if args:
            if not fixture.exists() or fixture.read_text() != generated:
                print(
                    f"{fixture.relative_to(ROOT)} differs from {SPEC}; rerun scripts/terminate_from_receive_traces.py",
                    file=sys.stderr,
                )
                return 1
        else:
            fixture.write_text(generated)
    return 0


if __name__ == "__main__":
    sys.exit(main())
