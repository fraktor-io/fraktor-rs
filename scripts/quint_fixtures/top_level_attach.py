"""The fixture of crates/actor/kernel/specs/interface/top_level_attach_contract.qnt."""

from quint_fixtures import Mutant, actor_fixture

FIXTURE = actor_fixture(
    "top_level_attach",
    runs=(
        "startsInTheGuardianTurnTest",
        "queueFailureReturnsTheHandleTest",
        "queueIsBuiltInTheGuardianTurnTest",
        "queueFailureFailsInitializationTest",
        "poolStartsInTheGuardianTurnTest",
        "routeeRefusalReturnsTheHandleTest",
        "routeeRefusalFailsTheGuardianTest",
        "systemStartsInTheGuardianTurnTest",
        "systemQueueFailureReturnsTheHandleTest",
        "systemQueueFailureFailsInitializationTest",
        "systemRouteeRefusalFailsTheGuardianTest",
    ),
    fields=("obs",),
    mutants=(
        Mutant(
            "refuse_queue",
            (("attachUsing(fails, Fixed)", "attachUsing(fails, RefuseQueue)"),),
            ("queueFailureReturnsTheHandleTest",),
        ),
        Mutant(
            "refuse_pool",
            (("attachPoolUsing(refused, Fixed)", "attachPoolUsing(refused, RefusePool)"),),
            ("routeeRefusalReturnsTheHandleTest",),
        ),
        Mutant(
            "refuse_system_queue",
            (("attachSystemUsing(fails, Fixed)", "attachSystemUsing(fails, RefuseQueue)"),),
            ("systemQueueFailureReturnsTheHandleTest",),
        ),
        Mutant(
            "build_at_attach",
            (
                (
                    "attachWith(fails: bool): bool = attachUsing(fails, Fixed)",
                    "attachWith(fails: bool): bool = attachUsing(fails, BuildAtAttach)",
                ),
            ),
            ("queueIsBuiltInTheGuardianTurnTest",),
        ),
    ),
)
