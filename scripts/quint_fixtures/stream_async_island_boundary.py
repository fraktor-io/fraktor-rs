# SPDX-License-Identifier: Apache-2.0
"""Fixtures for stream island wiring and shutdown."""

from quint_fixtures import Mutant, stream_fixture

FIXTURE = stream_fixture(
    "async_island_boundary",
    runs=(
        "islandNestingAndWiringLocalityTest",
        "subfusedShellShortCircuitAndBatchTest",
        "abruptStopShutdownAndDetacherTest",
    ),
    fields=(
        "globalOffset",
        "inChildIsland",
        "parentSkipped",
        "parentLocalSlots",
        "childBaseOffset",
        "childLocalSlots",
        "lastWireFused",
        "wiredCount",
        "islandActorStarted",
        "activeShells",
        "newShells",
        "actorStopped",
        "abruptStop",
        "abortedShells",
        "currentLimit",
        "shortCircuitLen",
        "resumePending",
        "batchBuffered",
        "batchDemand",
        "batchFailed",
        "matShutdown",
        "matRejected",
        "detacherHolding",
        "detacherUpstreamDone",
        "detacherCompleted",
    ),
    mutants=(
        Mutant(
            name="forget_skipped_slots",
            edits=(
                (
                    "    parentSkipped' = parentSkipped + (globalOffset - childBaseOffset),",
                    "    parentSkipped' = parentSkipped,",
                ),
            ),
            runs=("islandNestingAndWiringLocalityTest",),
            violates=("localSlotMonotonicPerIsland", "exitIsland"),
        ),
    ),
)
