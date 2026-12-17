# SPDX-License-Identifier: Apache-2.0
"""CircuitBreaker weak-handle ownership and cancel-drop reentrancy traces (#908)."""

from quint_fixtures import Mutant, actor_fixture

FIXTURE = actor_fixture(
    "circuit_breaker_drop_reentrancy",
    runs=(
        "weakUpgradeExpiresAfterLastDropTest",
        "syncCancelReleasesJudgmentBeforeReturnTest",
        "syncCancelRetainsUntilSchedulerDropsTest",
        "retainedTaskDroppedAfterLastOwnerSkipsReentrantFailTest",
    ),
    fields=("state",),
    mutants=(
        Mutant(
            "upgrade_after_last_drop",
            (("weakLive: nextOwners > 0,", "weakLive: true,"),),
            ("weakUpgradeExpiresAfterLastDropTest",),
            violates=("expiredWeakNeverUpgrades", "dropStrongOwner"),
        ),
        Mutant(
            "defer_drop_on_cancel_release",
            (("judgmentDrops: state.judgmentDrops + 1,", "judgmentDrops: state.judgmentDrops,"),),
            ("syncCancelReleasesJudgmentBeforeReturnTest",),
            violates=("cancelReleaseDropsBeforeReturn", "syncCallCancelReleasesTask"),
        ),
    ),
)
