"""The fixture of crates/fraktor-actor/specs/router_management.qnt."""

from quint_fixtures import Mutant, actor_fixture

FIXTURE = actor_fixture(
    "router_management",
    runs=(
        "duplicateChildShrinkTest",
        "singleDuplicatedChildShrinkTest",
        "duplicateExternalShrinkTest",
        "shrinkClampToOneTest",
    ),
    fields=("pool",),
    mutants=(
        Mutant("positional_keep_prefix", (), ("positionalKeepPrefixTest",)),
        Mutant("stop_external_routee", (), ("stopExternalRouteeTest",)),
    ),
)
