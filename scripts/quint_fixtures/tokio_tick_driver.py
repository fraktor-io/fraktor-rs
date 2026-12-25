# SPDX-License-Identifier: Apache-2.0
"""TokioTickDriver lifecycle, concurrent shutdown, and panic propagation."""

from quint_fixtures import Fixture


def observed_state(_field, state):
    return {
        "driverPhase": state["driverPhase"]["tag"],
        "taskOutcome": state["taskOutcome"]["tag"],
        "taskSlot": state["taskSlot"]["tag"],
        "schedulerClosed": state["schedulerClosed"],
        "dropped": state["dropped"],
        "stepPanicked": state["stepPanicked"],
        "joinHandleLost": state["joinHandleLost"],
        "shutdownWaitFailed": state["shutdownWaitFailed"],
        "stepsCompleted": state["stepsCompleted"],
        "activeShutdowns": state["activeShutdowns"],
        "shutdownOkCount": state["shutdownOkCount"],
        "shutdownPanicCount": state["shutdownPanicCount"],
    }


FIXTURE = Fixture(
    spec="crates/actor/adaptor-tokio/specs/interface/tokio_tick_driver_contract.qnt",
    out="crates/actor/adaptor-tokio/tests/tokio_tick_driver_traces.json",
    runs=(
        "advanceSleepAndShutdownIdempotentTest",
        "concurrentShutdownBothCompleteTest",
        "concurrentAndCancelledShutdownRetryTest",
        "panicPropagatesIdempotentlyTest",
        "dropClosesSleepingDriverTest",
        "reentrantCloseEndsTheDriverTest",
        "loseJoinOnCancelControlTest",
        "swallowPanicControlTest",
        "mutateCachedOutcomeControlTest",
        "dropKeepsOpenControlTest",
        "stepAfterReentrantCloseControlTest",
    ),
    fields=("s",),
    project=observed_state,
)
