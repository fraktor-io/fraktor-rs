"""The fixture of crates/actor/kernel/specs/interface/resizable_pool_contract.qnt (#1357).

The runs the replay takes are the positive runs. Each mutant starts the
positive runs in one of the broken modes, so the replay of the run it names
sees the routees or the head the broken pool would have.
"""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

RUNS = (
    "resizeEveryOtherMessageTest",
    "coalescedResizesTest",
    "clampAdjustPoolSizeTest",
    "notTerminateWhenEmptyTest",
    "allActionsReachableTest",
    "sectionPoolStartsAtLowerBoundTest",
    "refusedResizeLeavesTheFlagTest",
    "refusedInitialResizeTest",
    "resizerThrowingAtStartTest",
    "heldMessageAtStartReachesRouteeTest",
)


def started_in(mode: str) -> tuple[str, str]:
    """The edit that starts every positive run in `mode`."""
    return ("action init = initWith(Fixed)", f"action init = initWith({mode})")


FIXTURE = actor_fixture(
    "resizable_pool",
    runs=RUNS,
    fields=("pool",),
    mutants=(
        # A management message takes a message counter.
        Mutant("management_counts", (started_in("ManagementCounts"),), ("resizeEveryOtherMessageTest",)),
        # Handling Resize leaves the flag set, so no later resize starts.
        Mutant("flag_never_cleared", (started_in("FlagNeverCleared"),), ("coalescedResizesTest",)),
        # AdjustPoolSize ignores the resizer's bounds.
        Mutant("no_clamp", (started_in("NoClamp"),), ("clampAdjustPoolSizeTest",)),
        # The head stops when its routees are gone.
        Mutant("stops_when_empty", (started_in("StopsWhenEmpty"),), ("notTerminateWhenEmptyTest",)),
        # The pool starts without the initial resize.
        Mutant("no_initial_resize", (started_in("NoInitialResize"),), ("resizeEveryOtherMessageTest",)),
        # A pool made from a deployment section loses the section's resizer (#1771).
        Mutant(
            "section_resizer_dropped",
            (
                (
                    "action initFromSection = initSectionWith(Fixed)",
                    "action initFromSection = initSectionWith(SectionResizerDropped)",
                ),
            ),
            ("sectionPoolStartsAtLowerBoundTest",),
        ),
        # A Resize the head's full mailbox refuses clears the flag.
        Mutant("clears_refused_flag", (started_in("ClearsRefusedFlag"),), ("refusedResizeLeavesTheFlagTest",)),
        # A pool whose initial resize is refused runs with the routees it made.
        Mutant(
            "keeps_refused_pool",
            (
                (
                    "action initRefusedAtStart = initRefusedWith(Fixed)",
                    "action initRefusedAtStart = initRefusedWith(KeepsRefusedPool)",
                ),
            ),
            ("refusedInitialResizeTest", "resizerThrowingAtStartTest"),
        ),
        # A normal message sent during the initial resize is routed before the routees exist.
        Mutant(
            "routes_while_starting",
            (
                (
                    "action initSendingAtStart = initSendingAtStartWith(Fixed)",
                    "action initSendingAtStart = initSendingAtStartWith(RoutesWhileStarting)",
                ),
            ),
            ("heldMessageAtStartReachesRouteeTest",),
        ),
    ),
)
