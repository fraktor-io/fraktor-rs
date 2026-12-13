"""The named runs of crates/fraktor-actor/specs/fsm_timing.qnt for the fixes
#356, #424, #361 and #369, for scripts/fsm_timing_traces.py (#1419).

Each run is written with the passing run and the mutants of
scripts/quint_fsm_timing_cases.py that stand for the code before a fix and
fail it (FIX_RUNS):

- prior_state_mark (G1 for #356, M06 for #424): a prior instance's state mark
  accepted after a restart. The replay cannot run the model's steps one by
  one, since the real mark must be in the mailbox before the restart, so it
  queues the failure and the ordinary message (`crashQueued`,
  `ordinaryQueued`, which it does not compare) and runs at the mark's
  deadline at `receiveStateMark`. A mutant makes the same calls; only the
  state it expects differs.
- stop_slot (M13 for #361): the replay reads the slot after the stop
  through an `FsmHandle` of its own, as `TestFsmRef` refuses to.
- named_dispatch (M31, M32 for #369): the timer is started by a request from
  a requester (`startFromRequest`), and the compared state adds the
  deliveries of the accepted payload (`dispatch`).
"""

from __future__ import annotations

from fsm_timing_clock_plan import DEFAULT_MS, plan, tag
from fsm_timing_traces import (
    ROOT,
    SPEC,
    UNUSED,
    compared,
    fixed_picks,
    fixture_steps,
    named_run,
    picks,
    require_divergence,
)
from quint_fsm_timing_cases import MUTANTS
from quint_fsm_timing_mutants import apply_edits

# label: (run, the mutants that fail it). The mutants are those of
# scripts/quint_fsm_timing_cases.py that stand for the code before a fix.
FIX_RUNS = {
    "prior_state_mark": ("restartAcceptsPriorStateMarkInUnarmedStateTest", ("G1", "M06")),
    "stop_slot": ("stopKeepsStateTimerSlotTest", ("M13",)),
    "named_dispatch": ("namedPayloadOnlyAtMachineTest", ("M31", "M32")),
}


def prior_state_mark_steps(states: list[dict]) -> list[dict]:
    """The steps of a run in which a prior instance's state mark waits in the
    mailbox behind the failure: the restart and the ordinary message after it
    are queued, and the run happens at the mark's deadline."""
    steps = []
    restarted = False
    for state in states:
        action = state["lastAction"]
        if action == "restart":
            restarted, action = True, "crashQueued"
        elif action == "ordinary" and restarted:
            action = "ordinaryQueued"
        elif action == "acceptState":
            if tag(state["lastOverride"]) != "OverrideInfinite":
                raise SystemExit("the accepted mark's answer must arm nothing, so no later deadline matters")
            action = "receiveStateMark"
        steps.append(
            {
                "step": action,
                "picks": fixed_picks(state) if action in ("ordinary", "ordinaryQueued", "receiveStateMark") else UNUSED,
                # The mark comes from the default timeout armed at 0.
                "time": DEFAULT_MS if action == "receiveStateMark" else 0,
                "delay": 0,
                "compare": compared(state),
            }
        )
    return steps


def dispatch_compare(state: dict) -> dict:
    deliveries = [[pair["#tup"][0]["tag"], pair["#tup"][1]["tag"]] for pair in state["namedDispatch"]]
    return {**compared(state), "dispatch": deliveries}


def fix_steps(label: str, states: list[dict]) -> list[dict]:
    if label == "prior_state_mark":
        return prior_state_mark_steps(states)
    # A step the run expects to fail leaves a state with no variables.
    states = [state for state in states if "alive" in state]
    planned = plan(states, picks)
    if planned is None:
        raise SystemExit(f"{label}: cannot plan the clock")
    steps = fixture_steps(states, planned)
    if label == "named_dispatch":
        for step, state in zip(steps, states):
            step["compare"] = dispatch_compare(state)
            if step["step"] == "start:new":
                step["step"] = "startFromRequest"
    return steps


def fix_traces() -> dict:
    source = (ROOT / SPEC).read_text()
    cases = {mutant.ident: mutant for mutant in MUTANTS}
    traces = {}
    for label, (run, idents) in FIX_RUNS.items():
        positive = fix_steps(label, named_run(source, run, expected_exit=0))
        traces[label] = positive
        for ident in idents:
            broken = named_run(apply_edits(source, cases[ident].edits), run, expected_exit=1)
            if label == "prior_state_mark":
                # The mutant drops the mark where the run accepts it: the
                # replay makes the run's calls and expects the mutant's state.
                mutant = [{**step, "compare": compared(state)} for step, state in zip(positive, broken)]
            else:
                mutant = fix_steps(label, broken)
            require_divergence(run, ident, positive, mutant)
            traces[ident.lower()] = mutant
    return traces
