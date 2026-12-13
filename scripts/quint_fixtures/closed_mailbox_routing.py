"""The fixture of crates/fraktor-actor/specs/closed_mailbox_routing.qnt."""

from __future__ import annotations

from quint_fixtures import actor_fixture

FIXTURE = actor_fixture(
    "closed_mailbox_routing", runs=("closedChildTest", "droppedClosedWatchTest", "droppedResentStopTest"), fields=("s",)
)
