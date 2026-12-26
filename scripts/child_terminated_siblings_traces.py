"""Regenerates crates/actor/bundle/tests/child_terminated_siblings_traces.json (#709).

Spec: crates/actor/kernel/specs/interface/child_terminated_siblings_contract.qnt, runs
runningSiblingTest and queuedSiblingTest, with seed 0x709 and the quint pinned
in package-lock.json. The fixture maps each run to its states, keeping only the
fields its replay in crates/actor/bundle/tests/child_terminated_siblings_test.rs
reads, in ITF encoding.

    python3 scripts/child_terminated_siblings_traces.py          # rewrite the fixtures
    python3 scripts/child_terminated_siblings_traces.py --check  # fail if one differs

A mutant (#856) is a copy of the spec with one change. Its runs go to
child_terminated_siblings_<mutant>_traces.json, for the negative controls of
the replay; they fail their own `expect`, and their states are written all the
same.
"""

from __future__ import annotations

import json
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SPEC = "crates/actor/kernel/specs/interface/child_terminated_siblings_contract.qnt"
FIXTURE = ROOT / "crates/actor/bundle/tests/child_terminated_siblings_traces.json"
SEED = "0x709"
FIELDS = ("input", "target", "calls")
RUNS = ("runningSiblingTest", "queuedSiblingTest")
MUTANTS = {
    # A child that is running a message is left out of the hook's children.
    "running_sibling_left_out": (
        "val handled = handleAll(state.container, state.notices, state.calls)",
        "val handled = handleAll(state.container.exclude(state.running), state.notices, state.calls)",
    ),
    # A stopped child whose notice is still queued is left out of them.
    "queued_sibling_left_out": (
        "(rest, acc._2.append({ child: child, siblings: rest }))",
        "(rest, acc._2.append({ child: child, siblings: rest.exclude(notices.foldl(Set(), (s, c) => s.union(Set(c)))) }))",
    ),
    # The hook gets the child that terminated among its children.
    "terminated_child_kept": (
        "(rest, acc._2.append({ child: child, siblings: rest }))",
        "(rest, acc._2.append({ child: child, siblings: acc._1 }))",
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
            traces[run] = [{field: state["state"][field] for field in FIELDS} for state in states]
    lines = [f"{json.dumps(run)}:{json.dumps(states, separators=(',', ':'))}" for run, states in traces.items()]
    return "{\n" + ",\n".join(lines) + "\n}\n"


def main() -> int:
    args = sys.argv[1:]
    if args not in ([], ["--check"]):
        print("usage: python3 scripts/child_terminated_siblings_traces.py [--check]", file=sys.stderr)
        return 2
    outputs = {FIXTURE: generate()}
    source = (ROOT / SPEC).read_text()
    for mutant, (before, after) in MUTANTS.items():
        if source.count(before) != 1:
            print(f"mutant {mutant} must match {SPEC} exactly once", file=sys.stderr)
            return 1
        outputs[FIXTURE.with_name(f"child_terminated_siblings_{mutant}_traces.json")] = generate(
            source.replace(before, after, 1)
        )
    for fixture, generated in outputs.items():
        if args:
            if not fixture.exists() or fixture.read_text() != generated:
                print(
                    f"{fixture.relative_to(ROOT)} differs from {SPEC}; rerun scripts/child_terminated_siblings_traces.py",
                    file=sys.stderr,
                )
                return 1
        else:
            fixture.write_text(generated)
    return 0


if __name__ == "__main__":
    sys.exit(main())
