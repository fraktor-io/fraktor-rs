"""The fixture of crates/actor-typed/kernel/specs/interface/typed_receive_timeout_contract.qnt (#2625)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant

FIXTURE = Fixture(
    spec="crates/actor-typed/kernel/specs/interface/typed_receive_timeout_contract.qnt",
    out="crates/actor-testkit-typed/bundle/tests/typed_receive_timeout_traces.json",
    runs=(
        "setThenDeadlineTest",
        "repeatsAfterEachPeriodTest",
        "otherMessageThenDeadlineTest",
        "setAgainReplacesMessageTest",
        "cancelThenNothingTest",
        "staleAfterCancelTest",
        "staleWithoutTimeoutTest",
        "cancelRacingDeadlineTest",
        "setRacingDeadlineTest",
        "pingRacingDeadlineTest",
        "stopRacingDeadlineTest",
        "cancelFromHandlerTest",
    ),
    fields=("alive", "delivered"),
    mutants=(
        Mutant(
            "cancel_keeps_message",
            (('else if (cmd == "cancel") "none"', 'else if (cmd == "cancel") message'),),
            ("cancelRacingDeadlineTest",),
            violates=("cancelledDeliversNothing", "deadlineRacing"),
        ),
        Mutant(
            "reads_message_at_firing",
            (
                (
                    "else stepWith(cmd, updated, handed(updated), true),",
                    "else stepWith(cmd, updated, handed(kept), true),",
                ),
            ),
            ("setRacingDeadlineTest",),
            violates=("handsTheMessageKeptWhenHandled", "deadlineRacing"),
        ),
        Mutant(
            "stopped_takes_queued",
            (
                (
                    'if (cmd == "stop") stepWith(cmd, updated, List(), false)',
                    'if (cmd == "stop") stepWith(cmd, updated, handed(updated), false)',
                ),
            ),
            ("stopRacingDeadlineTest",),
            violates=("stoppedDeliversNothing", "deadlineRacing"),
        ),
        Mutant(
            "handler_cancel_ignored",
            (('if (cancels and message != "none") "none" else message', "message"),),
            ("cancelFromHandlerTest",),
            violates=("cancelFromHandlerKeepsNothing", "staleTimeout"),
        ),
    ),
)
