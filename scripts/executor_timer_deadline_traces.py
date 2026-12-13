"""Regenerates crates/fraktor-actor/tests/executor_timer_deadline_traces.json (#739).

Spec: crates/fraktor-actor/specs/executor_timer_deadline.qnt. The pinned Quint
generates sampled traces with `quint run --mbt` and named runs with
`quint test --out-itf` for the spec and a one-rule copy for each mutant.

    python3 scripts/executor_timer_deadline_traces.py          # rewrite the fixture
    python3 scripts/executor_timer_deadline_traces.py --check  # fail if it differs

The sampled mutants must violate the invariant. A named mutant must fail its
run's expectation, which leaves the counterexample for Rust to replay. The
replay below selects sampled traces that expose a delivery mismatch.

The observation rule (the Rust replay, tests/executor_timer_deadline_mbt_test.rs):
the real system runs at `poll` (drive the scheduler, then run until idle) and
at `reservePair`, which arms the receive timeout through the actor's mailbox;
a trace that reserves while something is due is left out (see `realizable`).
There, a member of the pair that has not fired yet fires exactly when its
deadline is at or before `now`, and the deliveries of the short timer since it
was armed equal `sent`. After the last step the clock moves 1 ms at a time, and
each member that has not fired, and the next delivery of a timer still armed,
must happen at max(deadline, now).

The fixture keeps every realizable sample of the spec, the first
MUTANT_TRACES delivery mismatches per sampled mutant, and the named runs.
Per step, `a` is the action, `p` is its input, and `n` is the clock reading.
`s` and `r` are the admitted scheduler and receive deadlines, and `d` and
`c` are the short timer's deadline and delivery count. An absent deadline
or delivery count is -1. The tick that overlaps a clock switch records
whether it fired the scheduler task in `switched_tick_fired`.
"""

from __future__ import annotations

import json
import subprocess
import sys
import tempfile
from pathlib import Path

from quint_run_fixtures import actions

ROOT = Path(__file__).resolve().parent.parent
SPEC = "crates/fraktor-actor/specs/executor_timer_deadline.qnt"
FIXTURE = ROOT / "crates/fraktor-actor/tests/executor_timer_deadline_traces.json"
SEED = "0x777"
SAMPLES = 60
MUTANT_SAMPLES = 240
STEPS = 12
QUINT = str(ROOT / "node_modules/.bin/quint")
TICK = 10
PROBE_MS = 200
MUTANT_TRACES = 4

# Each mutant breaks one rule the spec states and the replay observes.
MUTANTS = {
    # The receive timeout takes its own phase instead of the wheel's.
    "receive_own_phase": (
        "val receiveAt = wheelDeadline(origin, s.now, delay, s.tick)",
        "val receiveAt = wheelDeadline(s.now, s.now, delay, s.tick)",
    ),
    # A short timer may deliver again at the reading it delivered at.
    "same_reading_again": (
        "val deadline = s.now + maxInt(expected - s.now, 1)",
        "val deadline = s.now + maxInt(expected - s.now, 0)",
    ),
    # The next occurrence drifts with the reading instead of the nominal grid.
    "drifting_occurrence": ("val expected = timer.nextExpected + timer.period", "val expected = s.now + timer.period"),
    "unrounded_receive_timeout": (
        "val receiveAt = wheelDeadline(origin, s.now, delay, s.tick)",
        "val receiveAt = s.now + delay",
    ),
    "stale_clock_reading": ("val tickReading = at", "val tickReading = s.now"),
    "unbounded_receive_timeout": (
        "val receive = if (fitsOnWheel(delay, s.tick)) Accepted(receiveAt) else Refused",
        "val receive = Accepted(receiveAt)",
    ),
    # Arming a timer leaves the floor of the deadlines where it was, so the
    # executor's look at the deadline finds nothing (#2322).
    "stale_floor": ("      }), floor: minInt(s.floor, deadline) },", "      }) },"),
    "default_tick_limit": (
        "pure def fitsOnWheel(delay: int, tick: int): bool = (delay + tick - 1) / tick <= MaxTicks",
        "pure def fitsOnWheel(delay: int, tick: int): bool = (delay + DefaultTick - 1) / DefaultTick <= MaxTicks",
    ),
}

MUTANT_RUNS = {
    "unrounded_receive_timeout": "roundsReceiveTimeoutTest",
    "stale_clock_reading": "clockSwitchDuringTickTest",
    "unbounded_receive_timeout": "rejectsAboveConfiguredLimitTest",
    "default_tick_limit": "acceptsConfiguredLimitTest",
}


def big(value):
    return int(value["#bigint"])


def quint_run(spec: str, out: str | None, *extra: str, samples: int = SAMPLES) -> subprocess.CompletedProcess:
    args = [QUINT, "run", spec, "--seed", SEED, "--max-samples", str(samples), "--max-steps", str(STEPS), *extra]
    if out is not None:
        args += ["--mbt", "--verbosity", "0", "--n-traces", str(samples), "--out-itf", f"{out}/run_{{seq}}.itf.json"]
    return subprocess.run(args, cwd=ROOT, capture_output=True, text=True)


def traces(spec: str, samples: int = SAMPLES) -> list[list[dict]]:
    with tempfile.TemporaryDirectory() as out:
        result = quint_run(spec, out, samples=samples)
        if result.returncode != 0:
            raise SystemExit(f"quint run failed for {spec}:\n{result.stdout}{result.stderr}")
        return [json.loads(Path(out, f"run_{i}.itf.json").read_text())["states"] for i in range(samples)]


def project(model: dict, action: str, pick: int) -> dict:
    pair = model["pair"].get("value", {})
    repeat = model["repeat"]
    armed = repeat["tag"] == "Armed"
    step = {
        "a": action,
        "p": pick,
        "n": big(model["now"]),
        "s": deadline(pair, "schedulerAt"),
        "r": deadline(pair, "receiveAt"),
        "d": big(repeat["value"]["deadline"]) if armed else -1,
        "c": big(repeat["value"]["sent"]) if armed else -1,
    }
    if action == "switchClockDuringTick":
        step["switched_tick_fired"] = model["switchedTickFired"]
    return step


def deadline(pair: dict, field: str) -> int:
    reservation = pair.get(field)
    return big(reservation["value"]) if reservation and reservation["tag"] == "Accepted" else -1


def sampled_step(state: dict) -> dict:
    picks = state["mbt::nondetPicks"]
    pick = next((big(value["value"]) for value in picks.values() if value["tag"] == "Some"), 0)
    return project(state["s"], state["mbt::actionTaken"], pick)


def named_step(call: str, model: dict) -> dict:
    action, _, argument = call.partition("(")
    if action == "reservePair":
        pick = big(model["pair"]["value"]["delay"])
    else:
        pick = int(argument.removesuffix(")")) if argument else 0
    return project(model, action, pick)


def named_traces(spec: Path, runs: tuple[str, ...], *, mutant: bool = False) -> list[list[dict]]:
    source = spec.read_text()
    with tempfile.TemporaryDirectory() as out:
        result = subprocess.run(
            [
                QUINT,
                "test",
                str(spec),
                "--seed",
                SEED,
                f"--match=^({'|'.join(runs)})$",
                f"--out-itf={out}/{{test}}.itf.json",
            ],
            cwd=ROOT,
            capture_output=True,
            text=True,
        )
        if result.returncode != int(mutant):
            raise SystemExit(f"unexpected Quint result for {spec}:\n{result.stdout}{result.stderr}")
        print(result.stdout.strip())
        traces = []
        for run in runs:
            states = json.loads(Path(out, f"{run}.itf.json").read_text())["states"]
            traces.append(
                [named_step(call, state["s"]) for call, state in zip(actions(source, run), states, strict=True)]
            )
        return traces


# ---- The unmutated spec's transitions, standing in for the implementation. ----


def rounded(delay: int) -> int:
    return (delay + TICK - 1) // TICK * TICK


def wheel(origin: int, at: int, delay: int) -> int:
    return origin + rounded(at - origin) + rounded(delay)


ACTIONS = {
    "init": "begin",
    "startWheel": "start_wheel",
    "reservePair": "reserve_pair",
    "armShort": "arm_short",
    "cancel": "cancel",
    "advance": "advance",
    "replaceClock": "replace_clock",
    "switchClockDuringTick": "switch_clock_during_tick",
    "poll": "poll",
}


class Real:
    def __init__(self):
        self.now, self.origin = 0, None
        self.pair = None  # [schedulerAt, receiveAt]
        self.fired = [False, False]
        self.timer = None  # {period, next, deadline}
        self.delivered = 0

    def apply(self, action: str, pick: int):
        getattr(self, ACTIONS[action])(pick)

    def started_origin(self) -> int:
        if self.origin is None:
            self.origin = self.now
        return self.origin

    def begin(self, _pick: int):
        """`init`: the system starts at 0 with nothing reserved or armed."""

    def start_wheel(self, _pick: int):
        self.started_origin()

    def reserve_pair(self, delay: int):
        self.pair = [wheel(self.started_origin(), self.now, delay)] * 2
        self.fired = [False, False]

    def arm_short(self, period: int):
        deadline = wheel(self.started_origin(), self.now, period)
        self.timer = {"period": period, "next": self.now + period, "deadline": deadline}
        self.delivered = 0

    def cancel(self, _pick: int):
        self.timer = None

    def advance(self, by: int):
        self.now += by

    def replace_clock(self, at: int):
        shift = at - self.now
        if self.origin is not None:
            self.origin += shift
        if self.pair:
            self.pair = [at + max(deadline - self.now, 0) for deadline in self.pair]
        if self.timer:
            self.timer["next"] += shift
            self.timer["deadline"] = at + max(self.timer["deadline"] - self.now, 0)
        self.now = at

    def switch_clock_during_tick(self, at: int):
        self.replace_clock(at)
        self.started_origin()

    def poll(self, _pick: int):
        self.run()

    def run(self):
        fired_now = []
        if self.pair:
            for i, deadline in enumerate(self.pair):
                if not self.fired[i] and deadline <= self.now:
                    self.fired[i] = True
                    fired_now.append(i)
        if self.timer and self.timer["deadline"] <= self.now:
            expected = self.timer["next"] + self.timer["period"]
            self.timer["next"] = expected
            self.timer["deadline"] = self.now + max(expected - self.now, 1)
            self.delivered += 1
        return fired_now


def realizable(states: list[dict]) -> bool:
    """Whether nothing is due when the pair is reserved or when a tick
    overlaps a clock switch. The replay arms the receive timeout through
    the actor's mailbox and runs one scheduler tick on the overlapping
    switch, so it runs the system there, and a run delivers whatever is
    due, which the model counts at a later `poll`."""
    real = Real()
    for model in states:
        if model["a"] in ("reservePair", "switchClockDuringTick"):
            timer_due = real.timer is not None and real.timer["deadline"] <= real.now
            pair_due = real.pair is not None and any(
                not fired and deadline <= real.now for fired, deadline in zip(real.fired, real.pair)
            )
            if timer_due or pair_due:
                return False
        real.apply(model["a"], model["p"])
    return True


def replay(states: list[dict]) -> str | None:
    real = Real()
    for k, model in enumerate(states):
        real.apply(model["a"], model["p"])
        if model["a"] == "switchClockDuringTick":
            if real.fired[0] != model["switched_tick_fired"]:
                return f"step {k}: clock switch tick fired={real.fired[0]}, the model expected {model['switched_tick_fired']}"
        if model["a"] != "poll":
            continue
        if model["c"] >= 0 and real.delivered != model["c"]:
            return f"step {k}: {real.delivered} deliveries, the model sent {model['c']}"
        if model["s"] >= 0:
            for i, key in enumerate(("s", "r")):
                if real.fired[i] != (model[key] <= model["n"]):
                    return f"step {k}: {key} fired={real.fired[i]} at {model['n']}, the model's deadline {model[key]}"
    last = states[-1]
    now0 = last["n"]
    expected = {}
    if last["s"] >= 0:
        for i, key in enumerate(("s", "r")):
            if not real.fired[i]:
                expected[key] = max(last[key], now0)
    if last["d"] >= 0:
        expected["delivery"] = max(last["d"], now0)
    seen = {}
    before = real.delivered
    for t in range(now0, now0 + PROBE_MS + 1):
        real.now = t
        for i in real.run():
            seen.setdefault(("s", "r")[i], t)
        if real.delivered > before:
            seen.setdefault("delivery", t)
    for key, at in expected.items():
        if seen.get(key) != at:
            return f"probe: {key} at {seen.get(key)}, the model's {at}"
    return None


def main() -> int:
    source = (ROOT / SPEC).read_text()
    clean = quint_run(SPEC, None, "--invariant", "invariant")
    if clean.returncode != 0:
        raise SystemExit(clean.stdout + clean.stderr)
    print("spec: quint run found no invariant violation")
    sets = {"spec": sampled_traces(SPEC)}
    named = {"spec": named_traces(ROOT / SPEC, tuple(MUTANT_RUNS.values()))}
    with tempfile.TemporaryDirectory() as tmp:
        for name, (before, after) in MUTANTS.items():
            if source.count(before) != 1:
                raise SystemExit(f"mutant {name}: `{before}` is not one place in the spec")
            path = Path(tmp, name, "executor_timer_deadline.qnt")
            path.parent.mkdir()
            path.write_text(source.replace(before, after))
            if name in MUTANT_RUNS:
                print(f"mutant {name}:")
                named[name] = named_traces(path, (MUTANT_RUNS[name],), mutant=True)
            else:
                violated = quint_run(str(path), None, "--invariant", "invariant", samples=MUTANT_SAMPLES)
                if violated.returncode != 1:
                    raise SystemExit(f"{name} must violate the invariant:\n{violated.stdout}{violated.stderr}")
                print(f"mutant {name}: quint run found an invariant violation")
                sets[name] = sampled_traces(str(path), samples=MUTANT_SAMPLES)
    sets = {**select_samples(sets), **{name: runs for name, runs in named.items() if name != "spec"}}
    sets["spec"] += named["spec"]
    covered = {step["a"] for trace in sets["spec"] for step in trace}
    missing = (ACTIONS.keys() | {"initWithTick", "switchClockDuringTick"}) - covered
    if missing:
        raise SystemExit(f"spec replay misses actions: {sorted(missing)}")
    print(f"spec replay covers: {', '.join(sorted(covered))}")
    lines = [f'"{name}":{json.dumps(runs, sort_keys=True, separators=(",", ":"))}' for name, runs in sets.items()]
    return write_fixture("{\n" + ",\n".join(lines) + "\n}\n")


def sampled_traces(spec: str, samples: int = SAMPLES) -> list[list[dict]]:
    return [[sampled_step(state) for state in trace] for trace in traces(spec, samples=samples)]


def select_samples(sets: dict[str, list[list[dict]]]) -> dict[str, list[list[dict]]]:
    selected = {}
    for name, runs in sets.items():
        kept = [trace for trace in runs if realizable(trace)]
        failures = [(index, reason) for index, trace in enumerate(kept) if (reason := replay(trace))]
        first = f", first trace {failures[0][0]}: {failures[0][1]}" if failures else ""
        print(
            f"{name}: {len(runs) - len(kept)} of {len(runs)} traces reserve while something is due;"
            f" the replay rule rejects {len(failures)} of the other {len(kept)}{first}"
        )
        if name == "spec":
            if failures:
                raise SystemExit("the replay rule must accept the spec samples")
            selected[name] = kept
        else:
            if not failures:
                raise SystemExit(f"the replay rule must reject a sample of {name}")
            selected[name] = [kept[index] for index, _ in failures[:MUTANT_TRACES]]
    return selected


def write_fixture(fixture: str) -> int:
    if sys.argv[1:] == ["--check"]:
        if not FIXTURE.exists() or FIXTURE.read_text() != fixture:
            print(
                f"{FIXTURE.relative_to(ROOT)} differs; rerun scripts/executor_timer_deadline_traces.py", file=sys.stderr
            )
            return 1
        return 0
    if sys.argv[1:]:
        print("usage: python3 scripts/executor_timer_deadline_traces.py [--check]", file=sys.stderr)
        return 2
    FIXTURE.write_text(fixture)
    return 0


if __name__ == "__main__":
    sys.exit(main())
