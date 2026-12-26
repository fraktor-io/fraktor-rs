"""The fixture of crates/actor/kernel/specs/interface/hot_swap_contract.qnt (#1539).

The runs the replay takes are the positive runs: the `bug*Test` runs show a
defect through a `bug` argument the replay has no call for. Each mutant takes
one defect's branch on the steps the spec runs with `"none"`, and keeps the
runs whose later dispatch shows it.
"""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

RUNS = (
    "becomeInConstructorTest",
    "becomeMultipleTimesInConstructorTest",
    "becomeWithStackingInConstructorTest",
    "becomeWithStackingMultipleTimesInConstructorTest",
    "hotswapWithBecomeTest",
    "revertWithUnbecomeTest",
    "revertToInitialOnRestartTest",
    "clearStackedBehaviorOnRestartTest",
    "multiOpWithinSingleReceiveTest",
    "replaceKeepsLowerFramesTest",
    "resumePreservesStackTest",
    "allActionsReachableTest",
)


def project(field: str, value: object) -> object:
    """Integers as numbers; the phase as is."""
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    return value


def taken(defect: str) -> tuple[str, str]:
    """The edit that takes the branch of `defect` on every step."""
    return (f'bug == "{defect}"', f'(bug == "none" or bug == "{defect}")')


FIXTURE = actor_fixture(
    "hot_swap",
    runs=RUNS,
    fields=("phase", "incarnation", "lastDispatched"),
    project=project,
    mutants=(
        # `become(b, discardOld = true)` drops every frame below the head.
        Mutant("discard_drops_all", (taken("discard_drops_all"),), ("replaceKeepsLowerFramesTest",)),
        # `become(b, discardOld = false)` replaces the head instead of pushing.
        Mutant(
            "push_replaces_top", (taken("push_replaces_top"),), ("becomeWithStackingMultipleTimesInConstructorTest",)
        ),
        # Finishing the constructor puts the initial behavior above a `become`
        # the constructor made.
        Mutant(
            "ctor_always_pushes_init",
            (taken("ctor_always_pushes_init"),),
            ("becomeInConstructorTest", "becomeMultipleTimesInConstructorTest"),
        ),
        # A restart keeps the old incarnation's stack.
        Mutant(
            "restart_keeps_stack",
            (taken("restart_keeps_stack"),),
            ("revertToInitialOnRestartTest", "clearStackedBehaviorOnRestartTest"),
        ),
        # A message goes to the initial behavior instead of the head.
        Mutant("dispatch_uses_init", (taken("dispatch_uses_init"),), ("hotswapWithBecomeTest",)),
        # A resume drops the stack back to the initial behavior.
        Mutant("resume_resets_stack", (taken("resume_resets_stack"),), ("resumePreservesStackTest",)),
    ),
)
