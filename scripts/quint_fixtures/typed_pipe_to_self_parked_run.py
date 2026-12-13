"""The ParkedRun fixture of crates/fraktor-actor-typed/specs/typed_pipe_to_self.qnt (#2468).

Replays the two close/park orderings (`delayedRunParkedBeforeCloseTest` and
`delayedRunRefusedAfterCloseTest`) against `ParkedRun` and rejects a mutant
that parks a delayed run after `ParkedRun::close`.
"""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant


def project(field: str, value: object) -> object:
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    return value


FIXTURE = Fixture(
    spec="crates/fraktor-actor-typed/specs/typed_pipe_to_self.qnt",
    out="crates/fraktor-actor-typed/tests/typed_pipe_to_self_parked_run_traces.json",
    runs=("delayedRunParkedBeforeCloseTest", "delayedRunRefusedAfterCloseTest"),
    fields=("live", "parkedClosed", "parkedRuns"),
    project=project,
    mutants=(
        # A delayed run arriving after `ParkedRun::close` is parked instead of
        # refused, leaving a `ParkedRun -> PipedRun -> PipePoller` cycle.
        Mutant(
            "parks_run_after_close",
            (("    if (closed) { held: held, refused: true }", "    if (closed) { held: 1, refused: false }"),),
            runs=("delayedRunRefusedAfterCloseTest",),
            violates=("closedParkedHoldsNoRun", "parkDelayedRun"),
        ),
    ),
)
