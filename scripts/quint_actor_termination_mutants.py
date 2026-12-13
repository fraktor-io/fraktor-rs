#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Checks that crates/fraktor-actor/specs/actor_termination.qnt rejects its broken copies.

The broken copies are the ones of scripts/quint_actor_termination_evidence.py
that must break an invariant. Each is applied to a copy in a temporary
directory, and `quint run` of that invariant with a fixed seed must report a
violation, and its counterexample must contain the step that departs from the
spec: the action the copy changed, showing the change the copy makes (EXPECTED
below). A violation without that step does not kill the copy. The runs of the
spec as it is must show no such step, so each pair of an action and a change
names a step that only the copy takes.
Apalache does not check this spec (#1743,
docs/design/issue-1743-actor-termination-apalache.md), so these runs, the runs
of quint test and the Rust replays are its checks.

Run from the repository root after `npm ci`:

    python3 scripts/quint_actor_termination_mutants.py
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Callable

from quint_actor_termination_evidence import MODEL, MUTANTS, edited

QUINT = "./node_modules/.bin/quint"
SEED = "0x739"
SPEC_RUNS = 100


Actors = dict[str, dict]
Check = Callable[[Actors, Actors, str], bool]


def plain(value):
    """An ITF value with its tags taken off: ints, sorted lists for sets, the tag of a variant."""
    if isinstance(value, dict):
        if "#bigint" in value:
            return int(value["#bigint"])
        if "#set" in value:
            return sorted(plain(item) for item in value["#set"])
        if "#map" in value:
            return {plain(key): plain(item) for key, item in value["#map"]}
        if "tag" in value and "value" in value:
            return value["tag"]
        return {key: plain(item) for key, item in value.items()}
    if isinstance(value, list):
        return [plain(item) for item in value]
    return value


def released_but_held(pre: Actors, post: Actors, n: str) -> bool:
    return any(
        post[c]["phase"] == "Free" and pre[c]["phase"] != "Free" and c in post[q]["children"]
        for q in post
        for c in post
    )


# (invariant, what the copy breaks) -> (the action of the step that departs from the spec,
# what that step shows). `n` is the actor the step picked; the check reads the actors before and
# after the step. With the action, it holds for no step of the spec as it is (spec_takes_none).
EXPECTED: dict[tuple[str, str], tuple[str, str, Check]] = {
    ("heldNamesHaveActors", "releaseName frees the slot but keeps the name in the parent's table"): (
        "runSysMode",
        "a child becomes Free and stays in its parent's children",
        released_but_held,
    ),
    ("noReceiveWithoutInstance", "receive drops its guard a.suspend == 0"): (
        "receiveMode",
        "a suspended actor takes a message from its queue",
        lambda pre, post, n: pre[n]["suspend"] > 0 and len(post[n]["queue"]) < len(pre[n]["queue"]),
    ),
    ("noReceiveWhileWaiting", "a Terminate that waits for children adds no suspend"): (
        "runSysMode",
        "the actor starts waiting for its children's termination and suspend does not grow",
        lambda pre, post, n: (
            pre[n]["wait"] != "WTermination" == post[n]["wait"] and post[n]["suspend"] == pre[n]["suspend"]
        ),
    ),
    ("fatalExcludesFailed", "handleTerminate overwrites FailedFatally with FailedRef(self) (#490)"): (
        "runSysMode",
        "a fatally failed actor starts waiting for termination with failed set to itself",
        lambda pre, post, n: (
            pre[n]["fatal"] and post[n]["wait"] == "WTermination" and post[n]["failed"] == n != pre[n]["failed"]
        ),
    ),
    ("terminatingMarksSelfFailed", "handleTerminate keeps a prior FailedRef instead of overwriting with self (#490)"): (
        "runSysMode",
        "the actor starts waiting for termination and keeps a child's FailedRef",
        lambda pre, post, n: (
            pre[n]["wait"] != "WTermination" == post[n]["wait"] and post[n]["failed"] == pre[n]["failed"] not in ("", n)
        ),
    ),
    ("failedStartStaysSuspended", "failActorWith adds no suspend for a failed start"): (
        "runSysMode",
        "the start fails and suspend does not grow",
        lambda pre, post, n: (
            post[n]["phase"] == "StartFailed" != pre[n]["phase"] and post[n]["suspend"] == pre[n]["suspend"]
        ),
    ),
    ("stashOnlyWhileSuspended", "unstashIfDown never gives back what the run kept aside"): (
        "runSysMode",
        "suspend falls to 0 and the stash is kept",
        lambda pre, post, n: pre[n]["suspend"] > 0 == post[n]["suspend"] and post[n]["stash"] == pre[n]["stash"] != [],
    ),
    ("undoneStopStaysSuspended", "finishCreate undoes every suspend of an actor whose stop it undid (#348)"): (
        "runSysMode",
        "an actor whose stop was undone drops more than one suspend in one step",
        lambda pre, post, n: pre[n]["undone"] > 0 and pre[n]["suspend"] - post[n]["suspend"] > 1,
    ),
    ("postStopOnce", "both guards of a closed mailbox go (sendSys and runSys)"): (
        "stopMode",
        "a system message is queued in a closed mailbox",
        lambda pre, post, n: pre[n]["phase"] == "Closed" and len(post[n]["sys"]) > len(pre[n]["sys"]),
    ),
}


def counterexample(spec: Path, invariant: str, steps: int, samples: int, itf: Path) -> list[dict] | None:
    """The states of the violating run, or None when quint run finds no violation."""
    env = {key: value for key, value in os.environ.items() if key != "FORCE_COLOR"}
    env["NO_COLOR"] = "1"
    result = subprocess.run(
        [
            QUINT,
            "run",
            str(spec),
            "--main=actor_termination_model",
            f"--invariant={invariant}",
            f"--max-steps={steps}",
            f"--max-samples={samples}",
            f"--seed={SEED}",
            "--mbt",
            f"--out-itf={itf}",
        ],
        capture_output=True,
        text=True,
        env=env,
    )
    output = result.stdout + result.stderr
    if "[violation]" in output:
        return json.loads(itf.read_text(encoding="utf-8"))["states"]
    if result.returncode == 0 and "[ok]" in output:
        return None
    sys.exit(f"quint run on {spec} gave no result:\n{output}")


def departing_step(states: list[dict], action: str, check: Check) -> int | None:
    """The index of the first step that is `action` and shows the change, or None."""
    for index in range(1, len(states)):
        step = states[index]
        n = step["mbt::nondetPicks"]["n"]["value"]
        if step["mbt::actionTaken"] != action or not isinstance(n, str):
            continue
        if check(plain(states[index - 1]["w"]["actors"]), plain(step["w"]["actors"]), n):
            return index
    return None


def spec_takes_none(work: Path) -> list[str]:
    """The pairs of EXPECTED that a sampled run of the spec as it is takes."""
    env = {key: value for key, value in os.environ.items() if key != "FORCE_COLOR"}
    env["NO_COLOR"] = "1"
    traces = Path(work) / "spec"
    traces.mkdir()
    subprocess.run(
        [
            QUINT,
            "run",
            str(MODEL),
            "--main=actor_termination_model",
            "--invariant=true",
            "--max-steps=40",
            f"--max-samples={SPEC_RUNS}",
            f"--n-traces={SPEC_RUNS}",
            f"--seed={SEED}",
            "--mbt",
            f"--out-itf={traces / 'run{}.itf.json'}",
        ],
        capture_output=True,
        text=True,
        env=env,
        check=True,
    )
    runs = sorted(traces.glob("*.itf.json"))
    if len(runs) != SPEC_RUNS:
        sys.exit(f"quint run of the spec as it is wrote {len(runs)} of {SPEC_RUNS} runs")
    taken = []
    for run in runs:
        states = json.loads(run.read_text(encoding="utf-8"))["states"]
        for (invariant, breaks), (action, change, check) in EXPECTED.items():
            index = departing_step(states, action, check)
            if index is not None:
                taken.append(f"{invariant} ({breaks}): {run.name} step {index} {action}: {change}")
    return taken


def main() -> int:
    source = MODEL.read_text(encoding="utf-8")
    failed = []
    with tempfile.TemporaryDirectory() as work:
        copy = Path(work) / MODEL.name
        itf = Path(work) / "trace.itf.json"
        expected_keys = {(invariant, breaks) for invariant, breaks, *_, must_break in MUTANTS if must_break}
        if expected_keys != set(EXPECTED):
            sys.exit(f"EXPECTED and the copies that must break differ: {sorted(expected_keys ^ set(EXPECTED))}")
        for invariant, breaks, edits, steps, samples, must_break in MUTANTS:
            if not must_break:
                continue
            action, change, check = EXPECTED[(invariant, breaks)]
            copy.write_text(edited(source, edits), encoding="utf-8")
            states = counterexample(copy, invariant, steps, samples, itf)
            index = None if states is None else departing_step(states, action, check)
            if states is None:
                mismatch = "no violation"
            elif index is None:
                mismatch = f"no step of the {len(states) - 1} is {action} showing the change"
            else:
                mismatch = None
            verdict = f"killed at step {index} {action}: {change}" if mismatch is None else f"NOT KILLED ({mismatch})"
            print(f"{invariant} ({breaks}): {verdict}", flush=True)
            if mismatch is not None:
                failed.append(f"the copy where {breaks} does not break {invariant} at {action}: {mismatch}")
        taken = spec_takes_none(Path(work))
        print(
            f"the spec as it is: {len(taken)} steps of {SPEC_RUNS} runs that EXPECTED reserves for a copy", flush=True
        )
        failed.extend(f"the spec as it is takes {step}" for step in taken)
    for failure in failed:
        print(f"::error::{failure}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
