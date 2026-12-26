"""The fixture of crates/actor/kernel/specs/interface/closed_mailbox_routing_contract.qnt."""

from __future__ import annotations

from quint_fixtures import actor_fixture

FIXTURE = actor_fixture(
    "closed_mailbox_routing", runs=("closedChildTest", "droppedClosedWatchTest", "droppedResentStopTest"), fields=("s",)
)
