"""The fixture of crates/fraktor-actor/specs/mailbox_close_drain.qnt."""

from __future__ import annotations

from quint_fixtures import actor_fixture

# currentOrderTest is the model's own record of the order before #323; the
# replay must reject it.
FIXTURE = actor_fixture(
    "mailbox_close_drain",
    runs=("sameDrainTest", "twoListsAndClosedSendTest", "nonFatalHookTest", "childWaitTest", "currentOrderTest"),
    fields=("s",),
)
