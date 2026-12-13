"""Fixtures for repeating message delivery to a stopped actor."""

from quint_fixtures import Mutant, actor_fixture

DROPPED_HANDLE_RUNS = ("fixedDelayDroppedHandleTest", "fixedRateDroppedHandleTest")

FIXTURE = actor_fixture(
    "repeating_message_scheduler",
    runs=(*DROPPED_HANDLE_RUNS, "retainedHandleTest", "explicitCancellationTest"),
    fields=("s",),
    # The replay compares only when the round is over; the round's inner phases are the model's.
    project=lambda _, state: {
        "rate": state["rate"],
        "deliveries": state["deliveries"],
        "idle": state["phase"]["tag"] == "Idle",
    },
    # The behavior before #1175: a detected stop ends the repetition only through the held handle.
    mutants=(
        Mutant(
            "requires_retained_handle",
            (("pending: s.pending and not(s.detected)", "pending: s.pending and not(s.detected and s.retained)"),),
            runs=DROPPED_HANDLE_RUNS,
        ),
    ),
)
