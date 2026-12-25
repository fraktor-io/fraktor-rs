# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/stream/kernel/specs/interface/supervisor_interpreter_abort_contract.qnt` (#1898)."""

from __future__ import annotations

from quint_fixtures import Mutant, stream_fixture

FIXTURE = stream_fixture(
    "supervisor_interpreter_abort",
    runs=(
        "supervisorStopWithRecoverAbortsBoundaryTest",
        "supervisorStopWithoutRefAbortsBoundaryTest",
        "completedGraphIgnoresLateSupervisorStopTest",
        "supervisorStoppedBeforeInitAbortsOnDrainTest",
    ),
    fields=(
        "supervisorStopped",
        "graphHasActorRef",
        "hasRecoverStage",
        "interpreterState",
        "hookRegistered",
        "abortQueued",
        "sourcePostStopCount",
        "recoverPostStopCount",
        "recoverSawFailure",
        "boundaryTerminal",
        "boundaryAbruptCount",
        "lastAction",
    ),
    mutants=(
        Mutant(
            name="recover_swallows_abort",
            edits=(
                (
                    "      recoverSawFailure' = recoverSawFailure,\n"
                    '      boundaryTerminal\' = if (boundaryTerminal == "None") "Abrupt" else boundaryTerminal,\n'
                    '      boundaryAbruptCount\' = if (boundaryTerminal == "None") boundaryAbruptCount + 1 else boundaryAbruptCount,',
                    "      recoverSawFailure' = if (hasRecoverStage) true else recoverSawFailure,\n"
                    '      boundaryTerminal\' = if (boundaryTerminal == "None") (if (hasRecoverStage) "Complete" else "Abrupt") else boundaryTerminal,\n'
                    '      boundaryAbruptCount\' = if (boundaryTerminal == "None" and not(hasRecoverStage)) boundaryAbruptCount + 1 else boundaryAbruptCount,',
                ),
            ),
            runs=("supervisorStopWithRecoverAbortsBoundaryTest",),
        ),
    ),
)
