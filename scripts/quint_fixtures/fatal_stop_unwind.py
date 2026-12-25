"""The fixture of crates/actor/kernel/specs/impl/fatal_stop_unwind_impl.qnt (#983, #1265).

The two runs that keep the invariant. The mutant is the behavior before #983:
the unwind leaves the fatal mark clear. Its run ends at the unwind, the first
step after the drive where the system is idle again and the replay compares.
"""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

RUNS = ("endsWithoutPanicTest", "dropPanicEndsAtTheNextDriveTest")

# The part of the state the replay compares; the lock and the phase are the model's.
OBSERVED = ("phase", "fatal", "routesClosed", "cellDropped", "boundaryClosed", "completed")

FIXTURE = actor_fixture(
    "fatal_stop_unwind",
    runs=RUNS,
    fields=("state",),
    project=lambda field, value: {key: value[key] for key in OBSERVED},
    mutants=(
        # endIsReachable: the stop of a drive has no guard, so the unwind leaves the mark clear.
        Mutant(
            "unwind_leaves_fatal_clear",
            (
                (
                    "state' = { ...state, phase: Idle, fatal: true, dropPanics: false },",
                    "state' = { ...state, phase: Idle, dropPanics: false },",
                ),
                (
                    ".then(unwind).expect(state.fatal and state.routesClosed and not(state.boundaryClosed) and invariant)\n"
                    "      .then(drive).then(release).then(dropCell).then(closeBoundary)\n"
                    "      .then(complete).expect(state.completed and invariant)",
                    ".then(unwind)",
                ),
            ),
            ("dropPanicEndsAtTheNextDriveTest",),
        ),
    ),
)
