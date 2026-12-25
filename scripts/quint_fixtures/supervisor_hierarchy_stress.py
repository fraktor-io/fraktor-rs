"""The fixture of crates/actor/bundle/specs/interface/supervisor_hierarchy_stress_contract.qnt."""

from quint_fixtures import Mutant, actor_fixture

FIXTURE = actor_fixture(
    "supervisor_hierarchy_stress",
    runs=(
        "escalatedRestartCascadesToSurvivingChildrenTest",
        "stopKidsExcludesStoppedChildFromCascadeTest",
        "localResumeAndStopDecidedOnceTest",
    ),
    fields=("s",),
    mutants=(
        Mutant(
            "skips_child_cascade",
            (
                (
                    "c2: if (node == NC2) recreated else s.c2,",
                    "c2: if (node == NC2) { ...target, suspended: false, pendingRecreate: false, restartedWithParent: false } else s.c2,",
                ),
            ),
            ("escalatedRestartCascadesToSurvivingChildrenTest",),
            violates=("survivorsRestartWithParent", "childRecreate"),
        ),
    ),
)
