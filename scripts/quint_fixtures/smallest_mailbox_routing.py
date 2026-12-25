"""The fixture of crates/actor/bundle/specs/interface/smallest_mailbox_routing_contract.qnt (#2671)."""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

FIXTURE = actor_fixture(
    "smallest_mailbox_routing",
    runs=(
        "idleActorTest",
        "idleOverProcessingTest",
        "idleHeadOverProcessingTest",
        "fewestQueuedTest",
        "emptyPoolTest",
        "terminatedFirstTest",
        "allTerminatedTest",
        "killedFirstTest",
    ),
    fields=("loads", "deadLetters", "lastPick"),
    mutants=(
        Mutant(
            "suspended_first",
            (('proposal(loads, "none")', 'proposal(loads, "suspendedFirst")'),),
            ("killedFirstTest",),
            violates=("zeroFirst", "send"),
        ),
        Mutant(
            "closed_as_suspended",
            (('proposal(loads, "none")', 'proposal(loads, "closedAsSuspended")'),),
            ("terminatedFirstTest",),
            violates=("zeroFirst", "send"),
        ),
        Mutant(
            "skips_head",
            (('proposal(loads, "none")', 'proposal(loads, "skipsHead")'),),
            ("idleHeadOverProcessingTest",),
            violates=("zeroFirst", "send"),
        ),
        Mutant(
            "shallow_only",
            (('proposal(loads, "none")', 'proposal(loads, "shallowOnly")'),),
            ("fewestQueuedTest",),
            violates=("lowestScore", "send"),
        ),
    ),
)
