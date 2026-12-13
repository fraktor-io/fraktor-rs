"""Generate or check the FSM boundary replay from the passing and broken Quint runs."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from fsm_timing_traces import ROOT, UNUSED, big, named_run, require_divergence

SPEC = Path("crates/fraktor-actor/specs/fsm_timer_boundaries.qnt")
FIXTURE = ROOT / "crates/fraktor-actor/tests/fsm_timer_boundary_traces.json"
RUNS = {
    "singleDeliveryTest": ("bugSingleStaysInTableTest", "bugSingleFiresTwiceTest", "bugNamedInheritsSenderTest"),
    "repeatDeliveryTest": ("bugRepeatLeavesTableTest",),
    "longNamedDelayTest": ("bugLongNamedArmsTest",),
    "stateDelayAfterTransitionTest": ("bugStateDelayCheckedEarlyTest",),
    "stateDelayAtLimitTest": (),
    "stopBeforeDeadlinesTest": ("bugStopLeavesNamedDeadlineTest", "bugStopLeavesStateDeadlineTest"),
}


def steps(states: list[dict]) -> list[dict]:
    trace = []
    for state in states:
        op = state["op"]
        picks = dict(UNUSED)
        if op in {"start:new", "startFromRequest", "startTimedPoisonPill", "cancel:present"}:
            picks.update(name="a", repeat=op == "start:new")
        elif op in {"ordinary", "setStateTimed"}:
            # These are the inputs, even when the mutant doesn't move.
            picks.update(kind="Goto", target=1, ov="OverrideAfter" if op == "setStateTimed" else "NoOverride")
        elif op == "acceptNamed":
            picks.update(kind="Stay", ov="NoOverride")
        seen = state["seen"]
        comparison = {
            **seen,
            "state": big(seen["state"]),
            "boundary": {
                "scheduled": seen["scheduled"],
                "noticed": [big(n) for n in seen["noticed"]],
                "stoppedFires": big(seen["stoppedFires"]),
            },
        }
        for key in ("scheduled", "noticed", "stoppedFires"):
            del comparison[key]
        trace.append(
            {"step": op, "time": big(state["at"]), "delay": big(state["delay"]), "picks": picks, "compare": comparison}
        )
    return trace


def fixture() -> str:
    source = (ROOT / SPEC).read_text()
    tick_ms = int(source.split("pure val TickMs = ", 1)[1].splitlines()[0])
    cases = {}
    for run, controls in RUNS.items():
        positive = steps(named_run(source, run, expected_exit=0, spec_path=SPEC))
        mutants = []
        for name in controls:
            broken = steps(named_run(source, name, expected_exit=0, spec_path=SPEC))
            require_divergence(run, name, positive, broken)
            mutants.append({"ident": name, "steps": broken})
        cases[run] = {"run": run, "tick_ms": tick_ms, "steps": positive, "mutants": mutants}
    return json.dumps(cases, ensure_ascii=False, separators=(",", ":")) + "\n"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true", help="fail if the committed fixture differs")
    args = parser.parse_args()
    content = fixture()
    if args.check:
        if FIXTURE.read_text() != content:
            raise SystemExit(f"{FIXTURE.name} differs from the named Quint runs")
    else:
        FIXTURE.write_text(content)


if __name__ == "__main__":
    main()
