"""The fixture of crates/actor/kernel/specs/interface/mailbox_dead_letter_routing_contract.qnt."""

from __future__ import annotations

from quint_fixtures import actor_fixture

FIXTURE = actor_fixture(
    "mailbox_dead_letter_routing",
    runs=(
        "overflowAndRecoveryTest",
        "suppressedOverflowAndRecoveryTest",
        "tellAfterStopTest",
        "suppressedTellAfterStopTest",
        "droppedOverflowTest",
        "deferredStoppedTellTest",
    ),
    fields=("s",),
)
