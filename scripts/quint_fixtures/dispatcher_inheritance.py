"""The fixture of crates/actor/bundle/specs/interface/dispatcher_inheritance_contract.qnt."""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

FIXTURE = actor_fixture(
    "dispatcher_inheritance",
    runs=(
        "builtinInternalAndBlockingTest",
        "transitiveParentInheritanceTest",
        "deploySameAsParentOverridesPropsTest",
        "deployWithoutDispatcherLeavesPropsSameAsParentUnexpandedTest",
        "userGuardianSameAsParentUsesDefaultTest",
        "missingDispatcherRejectedTest",
    ),
    fields=("state",),
    mutants=(
        Mutant("missing_builtins", (), ("bugMissingBuiltinsTest",)),
        Mutant("wrong_blocking_throughput", (), ("bugWrongBlockingThroughputTest",)),
        Mutant("ignores_parent_inheritance", (), ("bugIgnoresParentInheritanceTest",)),
        Mutant("deploy_same_as_parent_ignored", (), ("bugDeploySameAsParentIgnoredTest",)),
    ),
)
