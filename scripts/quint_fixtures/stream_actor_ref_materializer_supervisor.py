# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/fraktor-stream-kernel/specs/actor_ref_materializer_supervisor.qnt` (stage references on the stream supervisor, #1898)."""

from __future__ import annotations

from quint_fixtures import Mutant, stream_fixture

STOP_ENDS = "    owner == Stopping,\n    owner' = Stopped,\n"
SYSTEM_ENDS = "    owner != Stopped,\n    owner' = Stopped,\n"
RELEASES = "    materialization' = Released,\n"
KEEPS_OTHERS = "    materializerOpen' = materializerOpen,\n    registrations' = registrations,\n"
RECLAIMS = "    reclaimed' = registrations,"
KEEPS = "    reclaimed' = reclaimed,"
STOP_MATERIALIZATION = "    materialization' = materialization,\n"

FIXTURE = stream_fixture(
    "actor_ref_materializer_supervisor",
    runs=(
        "registrationWhileStoppingTest",
        "stopThenRegisterTest",
        "registrationBeforeStopTest",
        "stopDuringMaterializationTest",
        "stoppingOwnerFinishesTraversalTest",
        "releaseBeforeStopTest",
        "systemEndBeforeRegistrationTest",
        "systemEndAfterRegistrationTest",
        "systemEndDuringMaterializationTest",
        "shutdownDuringMaterializationTest",
    ),
    fields=("owner", "materialization", "materializerOpen", "registrations", "reclaimed"),
    mutants=(
        Mutant(
            name="refuse_while_stopping",
            edits=(
                (
                    "    materialization' = if (owner != Stopped) Registered else Rejected,",
                    "    materialization' = if (owner == Open) Registered else Rejected,",
                ),
                (
                    "    registrations' = if (owner != Stopped) 1 else 0,",
                    "    registrations' = if (owner == Open) 1 else 0,",
                ),
            ),
            runs=("registrationWhileStoppingTest",),
        ),
        Mutant(
            name="finish_after_owner_stopped",
            edits=(
                (
                    "    materialization' = if (owner == Stopped or not(materializerOpen)) Rejected else Finished,",
                    "    materialization' = if (not(materializerOpen)) Rejected else Finished,",
                ),
            ),
            runs=("stopDuringMaterializationTest", "systemEndDuringMaterializationTest"),
        ),
        Mutant(
            name="keep_ref_after_stop",
            edits=(
                (
                    STOP_ENDS + STOP_MATERIALIZATION + KEEPS_OTHERS + RECLAIMS,
                    STOP_ENDS + STOP_MATERIALIZATION + KEEPS_OTHERS + KEEPS,
                ),
            ),
            runs=("registrationBeforeStopTest",),
            violates=("stoppedOwnerKeepsNoReference", "endStop"),
        ),
        Mutant(
            name="keep_ref_after_system_end",
            edits=(
                (
                    SYSTEM_ENDS + STOP_MATERIALIZATION + KEEPS_OTHERS + RECLAIMS,
                    SYSTEM_ENDS + STOP_MATERIALIZATION + KEEPS_OTHERS + KEEPS,
                ),
            ),
            runs=("systemEndAfterRegistrationTest",),
            violates=("stoppedOwnerKeepsNoReference", "endSystem"),
        ),
        Mutant(
            name="keep_ref_in_dropped_stage",
            edits=(
                (
                    "    reclaimed' = if (owner == Stopped or not(materializerOpen)) registrations else reclaimed,",
                    "    reclaimed' = if (owner == Stopped) registrations else reclaimed,",
                ),
            ),
            runs=("shutdownDuringMaterializationTest",),
            violates=("rejectedTraversalKeepsNoReference", "returnTraversal"),
        ),
        Mutant(
            name="keep_ref_after_release",
            edits=((RELEASES + KEEPS_OTHERS + RECLAIMS, RELEASES + KEEPS_OTHERS + KEEPS),),
            runs=("releaseBeforeStopTest",),
            violates=("releasedStageKeepsNoReference", "releaseStage"),
        ),
    ),
)
