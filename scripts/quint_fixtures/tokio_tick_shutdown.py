"""Tokio scheduler shutdown and actor system driver cancellation."""

from quint_fixtures import Fixture


def observed_state(_field, state):
    return {
        "phase": state["phase"]["tag"],
        "returned": state["returned"],
        "callbackOnWorker": state["callbackOnWorker"],
    }


FIXTURE = Fixture(
    spec="crates/actor/adaptor-tokio/specs/interface/tokio_tick_shutdown_contract.qnt",
    out="crates/actor/bundle/tests/tokio_tick_shutdown_traces.json",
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
