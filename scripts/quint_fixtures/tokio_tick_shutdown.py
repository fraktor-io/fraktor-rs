"""Tokio scheduler shutdown and actor system driver cancellation."""

from quint_fixtures import Fixture


def observed_state(_field, state):
    return {
        "phase": state["phase"]["tag"],
        "returned": state["returned"],
        "callbackOnWorker": state["callbackOnWorker"],
    }


FIXTURE = Fixture(
    spec="crates/fraktor-actor-adaptor-tokio/specs/tokio_tick_shutdown.qnt",
    out="crates/fraktor-actor/tests/tokio_tick_shutdown_traces.json",
    runs=(
        "shutdownDuringStepTest",
        "shutdownDuringSleepTest",
        "shutdownBeforeStepTest",
        "returnsBeforeJoinTest",
        "losesWakeTest",
        "abortIdleDriveTest",
        "inlineDropBlocksReplyTest",
    ),
    fields=("s",),
    project=observed_state,
)
