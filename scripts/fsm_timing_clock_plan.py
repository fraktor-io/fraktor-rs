"""Choose clock readings and deadlines for the FSM timing fixture."""

from __future__ import annotations

import collections
from collections.abc import Callable

# Every reading and delay is a multiple of the 10 ms tick, so that the
# executor's rounding to the tick (#777) leaves the planned deadlines as they
# are, and every delay stays under FSM_TIMER_MAX_DELAY (21474835 s).
STEP_MS = 10
DEFAULT_MS = 10**9
FIRST_JUMP_MS = 1000
FAR_MS = 10**10


def big(value):
    return int(value["#bigint"]) if isinstance(value, dict) and "#bigint" in value else value


def tag(value):
    return value["tag"]


def timer_rows(state: dict) -> list[tuple[str, dict]]:
    """Named timer rows from the flat scalar slots (`tA*`, `tB*`)."""
    rows = []
    if state["tAOn"]:
        rows.append(("a", {"gen": state["tAGen"], "repeat": state["tARepeat"], "eid": state["tAEid"]}))
    if state["tBOn"]:
        rows.append(("b", {"gen": state["tBGen"], "repeat": state["tBRepeat"], "eid": state["tBEid"]}))
    return rows


def mark_key(kind: str, mark: dict) -> tuple:
    if kind == "named":
        return ("named", big(mark["inst"]), mark["name"], big(mark["gen"]), big(mark["eid"]))
    return ("state", big(mark["inst"]), big(mark["gen"]), big(mark["sid"]))


def received(prev: dict, now: dict) -> tuple | None:
    """The mark a receive step took from the queue of `prev`, as (kind, mark)."""
    action = now.get("mbt::actionTaken")
    if action is None and now["lastAction"] == "acceptNamed":
        [mark] = prev["namedMarks"]
        return ("named", mark)
    if action is None and now["lastAction"] == "acceptState":
        [mark] = prev["stateMarks"]
        return ("state", mark)
    if action not in ("receiveNamedMark", "receiveStateMark"):
        return None
    index = big(now["mbt::nondetPicks"]["i"]["value"])
    if action == "receiveNamedMark":
        return ("named", prev["namedMarks"][index])
    return ("state", prev["stateMarks"][index])


def classify(states: list[dict]) -> str | None:
    queue: collections.deque = collections.deque()
    issued: collections.Counter = collections.Counter()
    for prev, now in zip(states, states[1:]):
        last = now["lastAction"]
        if last == "namedDue":
            mark = now["namedMarks"][-1]
            eid = big(mark["eid"])
            issued[eid] += 1
            if issued[eid] > 1:
                repeat = any(row["repeat"] for _, row in timer_rows(prev) if big(row["eid"]) == eid)
                return "repeat_issued_twice" if repeat else "single_issued_twice"
            queue.append(mark_key("named", mark))
        elif last == "stateDue":
            queue.append(mark_key("state", now["stateMarks"][-1]))
        taken = received(prev, now)
        if taken is not None:
            if not queue or queue[0] != mark_key(*taken):
                return "not_fifo"
            queue.popleft()
            if last == "acceptState" and big(now["lastAcceptedStateInst"]) != big(now["curInst"]):
                return "prior_instance_state_mark"
    return None


def plan(states: list[dict], picks: Callable[[dict], dict]) -> dict | None:
    """Clock times per step and the delay of each registration and arming, or
    None when a live timer would fire at a step that does not accept it."""
    times = [0]
    jump = FIRST_JUMP_MS
    started_at: dict[int, int] = {}
    armed_at: dict[int, tuple[int, bool]] = {}
    fire_at: dict[tuple, int] = {}
    init_sid = big(states[0]["stSid"])
    if init_sid != -1:
        armed_at[init_sid] = (0, tag(states[0]["lastOverride"]) == "NoOverride")
    for k, (prev, now) in enumerate(zip(states, states[1:]), start=1):
        last = now["lastAction"]
        for _, row in timer_rows(now):
            started_at.setdefault(big(row["eid"]), k)
        sid = big(now["stSid"])
        if sid != -1 and sid not in armed_at:
            armed_at[sid] = (k, tag(now["lastOverride"]) == "NoOverride")
        taken = received(prev, now)
        if last == "acceptNamed":
            times.append(times[-1] + jump)
            jump *= 3
            fire_at[("named", big(taken[1]["eid"]))] = k
        elif last == "acceptState":
            arming, by_default = armed_at[big(taken[1]["sid"])]
            if by_default:
                times.append(times[arming] + DEFAULT_MS)
            else:
                times.append(times[-1] + jump)
                jump *= 3
            fire_at[("state", big(taken[1]["sid"]))] = k
        else:
            times.append(times[-1] + STEP_MS)
    delays = {}
    for eid, start in started_at.items():
        firing = fire_at.get(("named", eid))
        delays[f"named:{eid}"] = times[firing] - times[start] if firing else FAR_MS
    for sid, (arming, by_default) in armed_at.items():
        firing = fire_at.get(("state", sid))
        delays[f"state:{sid}"] = DEFAULT_MS if by_default else (times[firing] - times[arming] if firing else FAR_MS)
    deadlines = {}
    for eid, start in started_at.items():
        deadlines[("named", eid)] = times[start] + delays[f"named:{eid}"]
    for sid, (arming, _) in armed_at.items():
        deadlines[("state", sid)] = times[arming] + delays[f"state:{sid}"]

    def next_deadline(timer: tuple, k: int) -> int:
        # A repeating named timer accepted at step r is armed again one period
        # after it fired (a fixed delay counts from the firing), so after r its
        # next deadline is the firing time plus the period.
        fired = fire_at.get(timer)
        if timer[0] == "named" and fired is not None and k > fired:
            return times[fired] + delays[f"named:{timer[1]}"]
        return deadlines[timer]

    for k, (prev, now) in enumerate(zip(states, states[1:]), start=1):
        live = [("named", big(row["eid"])) for _, row in timer_rows(prev)]
        if big(prev["liveSid"]) != -1:
            live.append(("state", big(prev["liveSid"])))
        for timer in live:
            if times[k - 1] < next_deadline(timer, k) <= times[k] and fire_at.get(timer) != k:
                return None
    step_delay = [0] * len(states)
    for eid, start in started_at.items():
        step_delay[start] = delays[f"named:{eid}"]
    for sid, (arming, by_default) in armed_at.items():
        if not by_default:
            step_delay[arming] = delays[f"state:{sid}"]
    # A `forMax(After)` that the model does not arm still reaches the machine,
    # which must not arm a timer that fires within the trace (a zero delay
    # would fire at once, and the machine would arm it again forever).
    for k, state in enumerate(states):
        if step_delay[k] == 0 and picks(state)["ov"] == "OverrideAfter":
            step_delay[k] = FAR_MS
    return {"times": times, "delays": delays, "step_delay": step_delay}
