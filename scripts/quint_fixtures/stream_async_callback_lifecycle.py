# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/stream/kernel/specs/interface/async_callback_lifecycle_contract.qnt`.

The handler failure and the stop with queued inputs are replayed on the real interpreter. The
mutants leave the failing handler's feedback waiting, and drop the queued inputs without failing
their feedbacks.
"""

from __future__ import annotations

from quint_fixtures import Mutant, stream_fixture

FIXTURE = stream_fixture(
    "async_callback_lifecycle",
    runs=("handlerFailureFailsFeedbackAndStageTest", "stopWithQueuedInputsTest"),
    fields=(
        "phase",
        "invoked",
        "queued",
        "pending",
        "done",
        "failed",
        "handlerRuns",
        "ranAfterStop",
        "stageFailed",
        "reentriesRejected",
        "reentryAccepted",
    ),
    mutants=(
        Mutant(
            name="revive_callback",
            edits=(
                (
                    "    phase == 1,\n    invoked < MAX_INVOKED,\n    phase' = phase,",
                    "    phase == 1,\n    invoked < MAX_INVOKED,\n    phase' = 0,",
                ),
            ),
            runs=("stopWithQueuedInputsTest",),
        ),
        Mutant(
            name="failure_leaves_feedback",
            edits=(
                (
                    "    pending' = 0,\n    done' = done,\n    failed' = failed + pending,\n    handlerRuns' = handlerRuns + 1,",
                    "    pending' = pending,\n    done' = done,\n    failed' = failed,\n    handlerRuns' = handlerRuns + 1,",
                ),
            ),
            runs=("handlerFailureFailsFeedbackAndStageTest",),
            violates=("stoppedSettlesEverything", "runFails"),
        ),
        Mutant(
            name="silent_discard",
            edits=(
                (
                    "    failed' = failed + pending,\n    handlerRuns' = handlerRuns,\n",
                    "    failed' = failed,\n    handlerRuns' = handlerRuns,\n",
                ),
            ),
            runs=("stopWithQueuedInputsTest",),
            violates=("feedbackConserved", "stopWithQueued"),
        ),
    ),
)
