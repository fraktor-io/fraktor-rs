"""Tokio scheduler shutdown and actor system driver cancellation."""

from quint_fixtures import actor_fixture


def observed_state(_field, state):
    return {
        "phase": state["phase"]["tag"],
        "returned": state["returned"],
        "callbackOnWorker": state["callbackOnWorker"],
    }


FIXTURE = actor_fixture(
    "tokio_tick_shutdown",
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
