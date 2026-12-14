"""The fallback-poll fixture of crates/fraktor-actor-typed/specs/typed_pipe_to_self.qnt (#342).

Replays `deferredReadyPipeFallsBackWhenPollerCreationFailsTest` against
`PipeToSelfRequest::defer` with no poller keeping the pipe, and rejects a
mutant that releases the deferred pipe without its fallback poll.
"""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant


def project(field: str, value: object) -> object:
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    return value


FIXTURE = Fixture(
    spec="crates/fraktor-actor-typed/specs/typed_pipe_to_self.qnt",
    out="crates/fraktor-actor-typed/tests/typed_pipe_to_self_fallback_traces.json",
    runs=("deferredReadyPipeFallsBackWhenPollerCreationFailsTest",),
    fields=("polls", "live", "mapRuns"),
    project=project,
    mutants=(
        # Skipping the fallback poll when no poller keeps a deferred pipe
        # releases a future that was already complete with its result unsent.
        Mutant(
            "skips_fallback_poll",
            (("    val fallbackPolls = true", "    val fallbackPolls = false"),),
            violates=("completedNeverDropped", "pollerCreationFails"),
        ),
    ),
)
