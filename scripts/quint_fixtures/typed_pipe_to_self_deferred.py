# SPDX-License-Identifier: Apache-2.0
"""The deferred-pipe fixture of crates/fraktor-actor-typed/specs/typed_pipe_to_self.qnt (#150, #378, #420).

Replays the deferred-poller-creation runs on the no-wait host in
`tools/no-std-reentry-verify` and rejects mutants that drop the deferred
wakeup guarantee, drop deferred pipes on actor restart, or release a
deferred pipe at a system stop without its first poll.
"""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant
from quint_fixtures.typed_pipe_to_self import project

FIXTURE = Fixture(
    spec="crates/fraktor-actor-typed/specs/typed_pipe_to_self.qnt",
    out="tools/no-std-reentry-verify/tests/typed_pipe_to_self_deferred_traces.json",
    runs=(
        "deferredPipeDeliversWithoutUnrelatedMessagesTest",
        "deferredPipeSurvivesRestartTest",
        "systemStopReleasesDeferredPipeTest",
        "deferredPipeAfterActorStopIsDeadLetteredTest",
        "deferredReadyPipeDeliversWhenPollerCreationCompletesTest",
        "systemStopDeliversTheDeferredReadyPipeTest",
        "systemStopDeadLettersDeferredReadyPipeTest",
    ),
    fields=("status", "starts", "handled", "signals", "polls", "live", "mapRuns", "deadLettered"),
    project=project,
    mutants=(
        # Dropping the wakeup guarantee leaves a deferred pipe unpolled after
        # the poller extension finishes creating, so its result is never delivered.
        Mutant(
            "drops_deferred_wakeup",
            (("    val wakesDeferred = true", "    val wakesDeferred = false"),),
            runs=("deferredPipeDeliversWithoutUnrelatedMessagesTest",),
            violates=("readyPollerDrainsDeferred", "pollerCreationCompletes"),
        ),
        # Dropping deferred pipes on actor restart loses queued pipes across
        # ActorAdapterState recreation.
        Mutant(
            "drops_deferred_on_restart",
            (("    val keepsDeferred = true", "    val keepsDeferred = false"),),
            runs=("deferredPipeSurvivesRestartTest",),
            violates=("deferredSurvivesRestart", "restartActor"),
        ),
        # Releasing a deferred pipe at a system stop without its first poll
        # is the model that disagreed with `PipeToSelfRequest::defer` (#378).
        Mutant(
            "skips_first_poll_at_system_stop",
            (("    val firstPolls = if (drive == Deferred) 1 else 0", "    val firstPolls = 0"),),
            runs=("systemStopReleasesDeferredPipeTest",),
        ),
        # Ignoring actor termination in the `DeferredReady` + `stopSystem` race
        # delivers the result to a running actor instead of dead-lettering it (#420).
        Mutant(
            "delivers_behind_system_stop",
            (("    val stopsBeforeDelivery = true", "    val stopsBeforeDelivery = false"),),
            runs=("systemStopDeadLettersDeferredReadyPipeTest",),
        ),
    ),
)
