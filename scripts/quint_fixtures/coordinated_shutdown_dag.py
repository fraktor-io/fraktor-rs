"""The fixture of crates/fraktor-actor/specs/coordinated_shutdown_dag.qnt (#2097)."""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

FIXTURE = actor_fixture(
    "coordinated_shutdown_dag",
    runs=(
        "topologicalSortDiamondTest",
        "detectSelfCycleTest",
        "detectTwoCycleTest",
        "detectThreeCycleTest",
        "defaultPhasesAndConfigTest",
        "defaultExitCodeNoneTest",
        "clusterDowningExitCodeTest",
    ),
    fields=("dag",),
    mutants=(
        Mutant(
            "negative",
            (),
            (
                "allowCycleBreaksInvariantTest",
                "reverseTopoOrderBreaksInvariantTest",
                "missingDefaultPhaseBreaksInvariantTest",
                "wrongConfigDefaultsBreaksInvariantTest",
                "wrongExitCodeBreaksInvariantTest",
            ),
        ),
    ),
)
