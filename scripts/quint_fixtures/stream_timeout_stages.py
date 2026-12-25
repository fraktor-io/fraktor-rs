# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/stream/kernel/specs/interface/stream_timeout_stages_contract.qnt` (#1272).

Every positive run of the spec. Each mutant breaks one stage's timer decision and keeps the
run of that stage, where the break changes what the replay sees.
"""

from __future__ import annotations

from quint_fixtures import Mutant, stream_fixture

FIXTURE = stream_fixture(
    "stream_timeout_stages",
    runs=(
        "initialTimeoutFailsWithoutFirstElementTest",
        "initialTimeoutPassesAfterFirstElementTest",
        "completionTimeoutFailsWhileElementsFlowTest",
        "completionBeforeTimeoutTest",
        "idleTimeoutResetByElementTest",
        "backpressureTimeoutWithoutDemandTest",
        "backpressureDemandKeepsStreamTest",
        "initialDelayHoldsDemandTest",
    ),
    fields=("stage", "now", "emitted", "failedAt", "completed", "upstreamPulled"),
    mutants=(
        # Initial fails one tick before its timeout.
        Mutant(
            name="initial_early",
            edits=(
                (
                    "s == 0 and t == TIMEOUT_TICKS and not(passed),",
                    "s == 0 and t == TIMEOUT_TICKS - 1 and not(passed),",
                ),
            ),
            runs=("initialTimeoutFailsWithoutFirstElementTest",),
            violates=("initialFailsOnlyWithoutElementAtTimeout", "tick"),
        ),
        # Completion fails one tick before its timeout.
        Mutant(
            name="completion_early",
            edits=(("s == 1 and t == TIMEOUT_TICKS,", "s == 1 and t == TIMEOUT_TICKS - 1,"),),
            runs=("completionTimeoutFailsWhileElementsFlowTest",),
            violates=("completionFailsAtTimeout", "tick"),
        ),
        # Idle fails on its deadline instead of after it.
        Mutant(
            name="idle_at_deadline",
            edits=(("s == 2 and t > deadline,", "s == 2 and t >= deadline,"),),
            runs=("idleTimeoutResetByElementTest",),
            violates=("idleFailsOnlyPastDeadline", "tick"),
        ),
        # BackpressureTimeout keeps waiting for demand after downstream pulled.
        Mutant(
            name="backpressure_ignores_pull",
            edits=(("waitingDemand' = if (stage == 3) false else waitingDemand,", "waitingDemand' = waitingDemand,"),),
            runs=("backpressureDemandKeepsStreamTest",),
        ),
        # DelayInitial pulls upstream before its delay passed.
        Mutant(
            name="delay_opens_early",
            edits=(("upstreamPulled' = (upstreamPulled or stage != 4 or open),", "upstreamPulled' = true,"),),
            runs=("initialDelayHoldsDemandTest",),
            violates=("delayHoldsUpstreamUntilOpen", "downstreamPull"),
        ),
    ),
)
