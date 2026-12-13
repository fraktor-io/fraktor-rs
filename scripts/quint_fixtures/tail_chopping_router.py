"""The fixture of crates/fraktor-actor/specs/tail_chopping_router.qnt."""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

FIXTURE = actor_fixture(
    "tail_chopping_router",
    runs=(
        "fastFirstReplyCancelsTimersTest",
        "backupRequestOnIntervalTest",
        "withinTimeoutAfterExhaustionTest",
        "lateReplyIgnoredTest",
    ),
    fields=("req",),
    mutants=(
        Mutant("duplicate_delivery", (), ("bugDuplicateDeliveryTest",)),
        Mutant("sends_after_complete", (), ("bugSendsAfterCompleteTest",)),
    ),
)
