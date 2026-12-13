"""Plans the replay of crates/fraktor-actor/specs/test_fsm_ref.qnt on a real TestFsmRef (#739, item 21).

The Rust replay is crates/fraktor-testkit/tests/test_fsm_ref_mbt_test.rs.

    python3 scripts/test_fsm_ref_traces.py             # print the selection
    python3 scripts/test_fsm_ref_traces.py --write     # rewrite the fixture
    python3 scripts/test_fsm_ref_traces.py --check     # fail if the fixture differs

Traces: `quint run --mbt` of the spec with the quint pinned in package-lock.json,
seed SEED, SAMPLES traces of at most STEPS steps.

The plan follows scripts/fsm_timing_traces.py: a timer fires late, at the step
that receives its mark and accepts it, where the replay sets the clock to its
deadline and runs until idle; a timer whose mark is not accepted gets a
deadline past the end. Here the marks are sets in the model, so the order in
which they were issued is read from the steps (`timerDue`, `stateTimerDue`).
Named timers are started from outside through the `TestFsmRef` (their delay is
the replay's choice). Only `set_state` arms the state timer: with an explicit
finite timeout (the replay's choice) or, for a synchronous call that leaves the
timeout out, the default of state 2 (a fixed DEFAULT_MS in the machine).

Excluded traces (each counted by reason; the first reason that applies):

- single_issued_twice, repeat_issued_twice: a named registration (`eid`) is
  issued more than once (as in fsm_timing, #769).
- not_fifo: a received mark is not the oldest mark issued and not received.
- prior_instance_mark: `acceptState` takes a mark from before a restart (the
  spec's generation-only check, `restart` sets `generation` back to 0). The
  replay fires a timer at the step that receives its mark, and the restart has
  cancelled that timer.
- missing_state_cleanup: a `set_state` (any route) names a state without a
  state function while a named timer or the state timer is live. The machine
  then runs Pekko's `terminate`, which cancels them; the spec leaves that
  cleanup to the Rust tests (its `applySetState` and
  docs/design/issue-375-sync-state-timeout.md) and keeps them.
- unplannable: with the deadlines above, a live real timer would pass its
  deadline at a step that does not accept its mark (a timer whose mark is
  issued and not yet received is live too), or a timer armed with the default
  would have to fire before the clock reading of the step before.

The fixture holds the traces in `traces`, one per line. Per step: the step
the model took (`step`, its `lastAction`), every pick (with "", 0, or false
where the step uses none), the clock reading (`time`), the delay the step uses
(`delay`: of the named timer it starts, or of an explicit finite timeout; 0
otherwise), and the state the replay compares (`snapState`, `snapData`,
`stActive`, the names in the named timer table, and whether a synchronous
`set_state` panicked).

For the negative control the fixture also holds, under each name of MUTANTS,
the traces of that mutant of the spec that the replay can take and that depart
from the spec's trace of the same seed in the compared state. Each entry records
the first differing step index and the unmutated state expected there.

Under `runs` it holds the named runs of NAMED_RUNS, with their steps read from
the run's chain (`step` is the call the replay makes: a bug action of the spec
stands for the real call the caller made). A run that `follows` must replay; a
run that `rejects` (a bug action's run, or a run of a mutant of the spec) must
depart from the machine, which has the fix.
"""

from __future__ import annotations

import collections
import json
import re
import subprocess
import sys
import tempfile
from pathlib import Path

from fsm_timing_traces import ROOT, big, generate_spec, plain
from quint_run_fixtures import chain, run_body

SPEC = "crates/fraktor-actor/specs/test_fsm_ref.qnt"
FIXTURE = ROOT / "crates/fraktor-testkit/tests/test_fsm_ref_traces.json"
SEED = "0x181"
SAMPLES = 40
STEPS = 20
# As in fsm_timing_traces.py: readings and delays are multiples of the 10 ms
# tick, and every delay stays under FSM_TIMER_MAX_DELAY.
STEP_MS = 10
DEFAULT_MS = 10**9
FIRST_JUMP_MS = 1000
FAR_MS = 10**10

SET_STATE = ("route", "useName", "target", "useData", "nextData", "arg")
NEEDED = {
    "sendEvent": ("target", "nextData"),
    "setState": SET_STATE,
    "publicQueue": SET_STATE,
    "publicDirect": SET_STATE,
    "startTimer": ("name", "repeat"),
    "cancelTimer": ("name",),
    "acceptNamed": ("target", "nextData"),
    "acceptState": ("target", "nextData"),
}
RECEIVES = ("acceptNamed", "dropNamed", "acceptState", "dropState")
REGISTERED = (1, 2, 3)


def marks(state: dict, kind: str) -> set:
    field = "namedMarks" if kind == "named" else "stateMarks"
    keys = ("name", "gen", "eid") if kind == "named" else ("gen", "sid")
    return {(kind,) + tuple(big(mark[key]) for key in keys) for mark in state[field]["#set"]}


def all_marks(state: dict) -> set:
    return marks(state, "named") | marks(state, "state")


# Every step carries every pick, with these values where the step uses none.
UNUSED = {
    "target": 0,
    "nextData": 0,
    "name": "",
    "repeat": False,
    "route": "",
    "useName": False,
    "useData": False,
    "arg": "",
}


def picks(state: dict) -> dict:
    chosen = state["mbt::nondetPicks"]
    return {**UNUSED, **{name: plain(chosen[name]["value"]) for name in NEEDED.get(state["lastAction"], ())}}


def classify(states: list[dict]) -> str | None:
    queue: collections.deque = collections.deque()
    issued: collections.Counter = collections.Counter()
    for prev, now in zip(states, states[1:]):
        last = now["lastAction"]
        if last in ("setState", "publicQueue", "publicDirect"):
            chosen = now["mbt::nondetPicks"]
            named = plain(chosen["useName"]["value"]) and plain(chosen["target"]["value"]) not in REGISTERED
            if named and (prev["timers"]["#map"] or prev["stActive"]):
                return "missing_state_cleanup"
        if last == "timerDue":
            name = plain(now["mbt::nondetPicks"]["name"]["value"])
            row = dict((key, value) for key, value in prev["timers"]["#map"])[name]
            eid = big(row["eid"])
            issued[eid] += 1
            if issued[eid] > 1:
                return "repeat_issued_twice" if row["repeat"] else "single_issued_twice"
            queue.append(("named", name, big(row["gen"]), eid))
        elif last == "stateTimerDue":
            (mark,) = all_marks(now) - all_marks(prev)
            queue.append(mark)
        elif last in RECEIVES:
            (mark,) = all_marks(prev) - all_marks(now)
            if not queue or queue[0] != mark:
                return "not_fifo"
            queue.popleft()
            if last == "acceptState" and mark[2] < big(prev["instanceStartSid"]):
                return "prior_instance_mark"
    return None


def arming(prev: dict, now: dict) -> tuple[int, bool] | None:
    """The sid a `set_state` step armed, and whether it took the default."""
    if now["lastAction"] not in ("setState", "publicQueue", "publicDirect"):
        return None
    if big(now["nextSid"]) == big(prev["nextSid"]):
        return None
    return big(prev["nextSid"]), plain(now["mbt::nondetPicks"]["arg"]["value"]) != "Finite"


def plan(states: list[dict]) -> dict | None:
    times = [0]
    jump = FIRST_JUMP_MS
    started_at: dict[int, int] = {}
    armed_at: dict[int, tuple[int, bool]] = {}
    fire_at: dict[tuple, int] = {}
    for k, (prev, now) in enumerate(zip(states, states[1:]), start=1):
        last = now["lastAction"]
        for _, row in now["timers"]["#map"]:
            started_at.setdefault(big(row["eid"]), k)
        armed = arming(prev, now)
        if armed is not None:
            armed_at[armed[0]] = (k, armed[1])
        if last == "acceptNamed":
            (mark,) = all_marks(prev) - all_marks(now)
            times.append(times[-1] + jump)
            jump *= 3
            fire_at[("named", mark[3])] = k
        elif last == "acceptState":
            (mark,) = all_marks(prev) - all_marks(now)
            armed_step, by_default = armed_at[mark[2]]
            if by_default:
                if times[armed_step] + DEFAULT_MS <= times[-1]:
                    return None
                times.append(times[armed_step] + DEFAULT_MS)
            else:
                times.append(times[-1] + jump)
                jump *= 3
            fire_at[("state", mark[2])] = k
        else:
            times.append(times[-1] + STEP_MS)
    delays, deadlines = {}, {}
    for eid, start in started_at.items():
        firing = fire_at.get(("named", eid))
        delays[f"named:{eid}"] = times[firing] - times[start] if firing else FAR_MS
        deadlines[("named", eid)] = times[start] + delays[f"named:{eid}"]
    for sid, (armed_step, by_default) in armed_at.items():
        firing = fire_at.get(("state", sid))
        delays[f"state:{sid}"] = DEFAULT_MS if by_default else (times[firing] - times[armed_step] if firing else FAR_MS)
        deadlines[("state", sid)] = times[armed_step] + delays[f"state:{sid}"]
    step_delay = [0] * len(states)
    for eid, start in started_at.items():
        step_delay[start] = delays[f"named:{eid}"]
    for sid, (armed_step, by_default) in armed_at.items():
        if not by_default:
            step_delay[armed_step] = delays[f"state:{sid}"]
    # An explicit finite timeout that the model does not arm (into a state
    # without a state function) still reaches the machine; it must not fire.
    for k, state in enumerate(states):
        if state["lastAction"] in ("setState", "publicQueue", "publicDirect") and step_delay[k] == 0:
            if plain(state["mbt::nondetPicks"]["arg"]["value"]) == "Finite":
                step_delay[k] = FAR_MS

    def next_deadline(timer: tuple, k: int) -> int:
        # A repeating named timer accepted at step r is armed again one period
        # after it fired (a fixed delay counts from the firing), so after r its
        # next deadline is the firing time plus the period.
        fired = fire_at.get(timer)
        if timer[0] == "named" and fired is not None and k > fired:
            return times[fired] + delays[f"named:{timer[1]}"]
        return deadlines[timer]

    for k, (prev, now) in enumerate(zip(states, states[1:]), start=1):
        live = [("named", big(row["eid"])) for _, row in prev["timers"]["#map"]]
        live += [("state", big(sid)) for sid in prev["eligible"]["#set"]]
        # A state timer whose mark the model has issued but not received is
        # still armed in the system, which fires it at the receiving step.
        live += [
            ("state", big(mark["sid"]))
            for mark in prev["stateMarks"]["#set"]
            if big(mark["sid"]) >= big(prev["firstLiveSid"]) and ("state", big(mark["sid"])) not in live
        ]
        for timer in live:
            if times[k - 1] < next_deadline(timer, k) <= times[k] and fire_at.get(timer) != k:
                return None
    return {"times": times, "delays": delays, "step_delay": step_delay}


def compared(state: dict) -> dict:
    return {
        "snapState": big(state["snapState"]),
        "snapData": big(state["snapData"]),
        "stActive": state["stActive"],
        "timers": sorted(name for name, _ in state["timers"]["#map"]),
        "panicked": state["lastAction"] == "setState" and state["lastCall"] == "moved-panicked",
    }


# Mutants for the negative control: changes of the spec, each a list of
# (before, after) edits, whose defect shows in the state the replay compares.
MUTANTS = {
    "cancel_keeps": (("timers' = without(timers, name),", "timers' = timers,"),),
    "named_any_generation": (
        (
            "if (timers.keys().contains(m.name) and timers.get(m.name).gen == m.gen) acceptNamed(m, target, nextData)",
            "if (timers.keys().contains(m.name)) acceptNamed(m, target, nextData)",
        ),
    ),
    "state_any_generation": (
        (
            "if (m.gen == generation) acceptState(m, target, nextData) else dropState(m)",
            "if (true) acceptState(m, target, nextData) else dropState(m)",
        ),
    ),
    "restart_keeps_timers": (
        ("    timers' = Map(),\n    timerGen' = timerGen,", "    timers' = timers,\n    timerGen' = timerGen,"),
    ),
    "default_ignored": (
        (
            "if (target == 2) Finite else if (target == 3) OverLimit else Omitted",
            "if (target == 3) OverLimit else Omitted",
        ),
    ),
    # The code before #370 (fixed in #505): a synchronous `set_state` first
    # cancels the state timer and advances the generation, as the queued
    # route does, so the old reservation does not outlive the call.
    "set_state_cancels_first": (
        ("val retained = if (route == Sync) eligible else Set()", "val retained = Set()"),
        ("stActive' = (arms or (route == Sync and stActive)),", "stActive' = arms,"),
        ("generation' = if (route == Sync) generation else generation + 1,", "generation' = generation + 1,"),
        ("firstLiveSid' = if (route == Sync) firstLiveSid else nextSid,", "firstLiveSid' = nextSid,"),
    ),
}

# The code before #380 (fixed in #474): the timer the transition handler of a
# `set_state` starts waits in the machine's pending timer operations until the
# next message, so the table does not hold it when the call returns.
TRANSITION_TIMER_DEFERRED = (
    (
        "    timers' = if (started == NoName) timers\n"
        "      else timers.put(started, { gen: timerGen + 1, repeat: false, eid: nextEid }),",
        "    timers' = timers,",
    ),
)

# label: (run, mutant edits or (), what the machine does with it).
NAMED_RUNS = {
    # #380.
    "transition_timer": ("setStateReservesTransitionTimerTest", (), "follows"),
    "transition_timer_deferred": ("setStateReservesTransitionTimerTest", TRANSITION_TIMER_DEFERRED, "rejects"),
    "same_state_transition_timer": ("setStateIntoTheSameStateReservesTransitionTimerTest", (), "follows"),
    # #390: the fixed call moves at once and panics after the move; the
    # shape before the fix decides from the snapshot while the move waits.
    "set_state_from_missing_state": ("setStateFromAStateWithoutFunctionTest", (), "follows"),
    "bug_queued_set_state": ("bugQueuedSetStateTest", (), "rejects"),
    # #448: an event in a state without a state function fails (the
    # supervisor restarts the machine); before the fix it moved.
    "bug_unhandled_in_missing_state": ("bugUnhandledInMissingStateTest", (), "rejects"),
}

# How the replay makes each call of a named run: the step it takes, and the
# names of the call's arguments.
CALLS = {
    "initAt": ("init", ("target",)),
    "sendEvent": ("sendEvent", ("target", "nextData")),
    "bugUnhandledInMissingState": ("sendEvent", ("target", "nextData")),
    "setState": ("setState", ("useName", "target", "useData", "nextData", "withTimeout")),
    "setStateWith": ("setState", ("useName", "target", "useData", "nextData", "withTimeout", "over")),
    "bugQueueSetState": ("setState", ("useName", "target", "useData", "nextData", "withTimeout", "over")),
    "bugProcessSetState": ("settle", ()),
    "setStateStartingTimer": ("setStateStartingTimer", ("name", "target")),
}
MUTANT_TRACES = 3


def fixture_steps(states: list[dict], planned: dict) -> list[dict]:
    return [
        {
            "step": state["lastAction"],
            "picks": picks(state),
            "time": planned["times"][k],
            "delay": planned["step_delay"][k],
            "compare": compared(state),
        }
        for k, state in enumerate(states)
    ]


def first_difference(spec: list[dict], mutant: list[dict]) -> tuple[int, dict] | None:
    """Return the first difference's index and unmutated state for matching actions and picks."""
    for index, (left, right) in enumerate(zip(spec, mutant)):
        if (
            left["mbt::actionTaken"] != right["mbt::actionTaken"]
            or left["mbt::nondetPicks"] != right["mbt::nondetPicks"]
        ):
            return None
        unmutated = compared(left)
        if unmutated != compared(right):
            return index, unmutated
    return None


def mutated(source: str, name: str, edits: tuple[tuple[str, str], ...]) -> str:
    for before, after in edits:
        if source.count(before) != 1:
            raise SystemExit(f"mutant {name}: `{before}` is not one place in the spec")
        source = source.replace(before, after)
    return source


def mutant_sets(spec_traces: list[list[dict]]) -> dict[str, list[dict]]:
    """For each mutant, the first MUTANT_TRACES traces that the replay can take
    and that depart from the spec's trace of the same seed."""
    source = (ROOT / SPEC).read_text()
    sets = {}
    with tempfile.TemporaryDirectory() as tmp:
        for name, edits in MUTANTS.items():
            path = Path(tmp, name, "test_fsm_ref.qnt")
            path.parent.mkdir()
            path.write_text(mutated(source, name, edits))
            out = Path(tmp, name, "out")
            out.mkdir()
            chosen = []
            for spec_states, states in zip(spec_traces, generate_spec(str(path), SEED, SAMPLES, STEPS, str(out))):
                if classify(states) is not None or not (planned := plan(states)):
                    continue
                if (difference := first_difference(spec_states, states)) is not None:
                    index, unmutated = difference
                    chosen.append(
                        {"steps": fixture_steps(states, planned), "divergence_index": index, "unmutated": unmutated}
                    )
            sets[name] = chosen[:MUTANT_TRACES]
    return sets


def call_picks(call: str) -> tuple[str, dict]:
    """The replay's step and picks for one call of a named run's chain."""
    match = re.fullmatch(r"(\w+)(?:\((.*)\))?", call)
    if match is None or match.group(1) not in CALLS:
        raise SystemExit(f"a named run calls `{call}`, which the replay does not make")
    step, names = CALLS[match.group(1)]
    values = [value.strip() for value in (match.group(2) or "").split(",") if value.strip()]
    if len(values) != len(names):
        raise SystemExit(f"`{call}` does not take {names}")
    args = {name: json.loads(value) for name, value in zip(names, values)}
    chosen = {**UNUSED, **{key: args[key] for key in UNUSED if key in args}}
    if step == "setState":
        if args["withTimeout"] and not args.get("over", False):
            raise SystemExit(f"`{call}`: a named run plans no finite timeout")
        chosen["route"] = "Sync"
        chosen["arg"] = "OverLimit" if args["withTimeout"] else "Omitted"
    elif step == "setStateStartingTimer":
        chosen["useName"] = True
    return step, chosen


def named_compare(call: str, state: dict) -> dict:
    """The compared state after one call; `panicked` is the caller's panic:
    for a queued call (#390 before the fix), the one it decided at once."""
    compare = compared(state)
    if call.startswith("bugQueueSetState"):
        compare["panicked"] = state["pending"][-1]["decided"]
    elif call.startswith("bugProcessSetState"):
        compare["panicked"] = False
    return compare


def named_run(label: str, run: str, edits: tuple[tuple[str, str], ...]) -> list[dict]:
    source = mutated((ROOT / SPEC).read_text(), label, edits)
    calls = chain(run_body(source, run), run)
    with tempfile.TemporaryDirectory() as out:
        spec = Path(out, Path(SPEC).name)
        spec.write_text(source)
        trace = Path(out, "trace.itf.json")
        result = subprocess.run(
            [
                str(ROOT / "node_modules/.bin/quint"),
                "test",
                str(spec),
                "--seed",
                SEED,
                "--match",
                f"^{run}$",
                "--out-itf",
                str(trace),
            ],
            cwd=ROOT,
            capture_output=True,
            text=True,
        )
        # A mutant's run fails at its expectation, after the steps.
        if result.returncode != (1 if edits else 0) or not trace.exists():
            raise SystemExit(f"{label}: {run} gave exit {result.returncode}\n{result.stdout}{result.stderr}")
        states = json.loads(trace.read_text())["states"]
    if len(states) != len(calls):
        raise SystemExit(f"{label}: {len(calls)} calls but {len(states)} states")
    steps = []
    for call, state in zip(calls, states):
        step, chosen = call_picks(call)
        delay = FAR_MS if step == "setStateStartingTimer" else 0
        steps.append({"step": step, "picks": chosen, "time": 0, "delay": delay, "compare": named_compare(call, state)})
    return steps


def named_runs() -> list[dict]:
    runs = []
    for label, (run, edits, outcome) in NAMED_RUNS.items():
        runs.append({"label": label, "run": run, "outcome": outcome, "steps": named_run(label, run, edits)})
    # A mutant of a run must take the run's steps and differ in a compared state.
    for entry in runs:
        if not NAMED_RUNS[entry["label"]][1]:
            continue
        positive = next(other for other in runs if other["run"] == entry["run"] and other["outcome"] == "follows")
        if [step["step"] for step in positive["steps"]] != [step["step"] for step in entry["steps"]] or positive[
            "steps"
        ] == entry["steps"]:
            raise SystemExit(f"{entry['label']}: must take the steps of {positive['label']} and differ")
    return runs


def main() -> int:
    with tempfile.TemporaryDirectory() as out:
        traces = generate_spec(SPEC, SEED, SAMPLES, STEPS, out)
    reasons: collections.Counter = collections.Counter()
    covered: collections.Counter = collections.Counter()
    lines = []
    for index, states in enumerate(traces):
        reason = classify(states)
        planned = None if reason else plan(states)
        if reason is None and planned is None:
            reason = "unplannable"
        reasons[reason or "replayed"] += 1
        if reason is not None:
            continue
        covered.update({state["lastAction"] for state in states})
        lines.append(json.dumps(fixture_steps(states, planned), sort_keys=True, separators=(",", ":")))
    for reason, count in sorted(reasons.items()):
        print(f"{reason}: {count}")
    print(
        "replayed traces that take each step:", ", ".join(f"{step} {count}" for step, count in sorted(covered.items()))
    )
    mutants = mutant_sets(traces)
    for name, chosen in mutants.items():
        print(f"mutant {name}: {len(chosen)} traces for the negative control")
    compact = lambda value: json.dumps(value, sort_keys=True, separators=(",", ":"))
    parts = ['"traces":[\n' + ",\n".join(lines) + "\n]"] + [
        f'"{name}":{compact(chosen)}' for name, chosen in mutants.items()
    ]
    parts.append('"runs":[\n' + ",\n".join(compact(entry) for entry in named_runs()) + "\n]")
    fixture = "{" + ",\n".join(parts) + "}\n"
    if sys.argv[1:] == ["--write"]:
        FIXTURE.write_text(fixture)
    elif sys.argv[1:] == ["--check"]:
        if not FIXTURE.exists() or FIXTURE.read_text() != fixture:
            print(f"{FIXTURE.relative_to(ROOT)} differs; rerun scripts/test_fsm_ref_traces.py --write", file=sys.stderr)
            return 1
    elif sys.argv[1:]:
        print("usage: python3 scripts/test_fsm_ref_traces.py [--write | --check]", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
