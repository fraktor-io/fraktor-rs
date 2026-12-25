"""The fixture of crates/actor/bundle/specs/interface/router_management_contract.qnt."""

from quint_fixtures import Mutant, actor_fixture

FIXTURE = actor_fixture(
    "router_management",
    runs=(
        "duplicateChildShrinkTest",
        "singleDuplicatedChildShrinkTest",
        "duplicateExternalShrinkTest",
        "shrinkClampToOneTest",
        "emptyPoolZeroChangeTest",
        "emptyPoolNegativeChangeTest",
    ),
    fields=("pool",),
    mutants=(
        Mutant("positional_keep_prefix", (), ("positionalKeepPrefixTest",)),
        Mutant("stop_external_routee", (), ("stopExternalRouteeTest",)),
        Mutant("skip_empty_pool_growth", (), ("skipEmptyPoolGrowthTest",)),
        Mutant("immediate_stop", (), ("immediateStopTest",)),
    ),
)
