"""The fixture of crates/fraktor-actor/specs/actor_termination.qnt."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant

RUNS = (
    "aWatchingParentLearnsOfItsChildFirstTest",
    "anEscalatedStartFailureIsRetriedAfterTheParentRestartTest",
    "aParentsRestartRecreatesTheChildrenItKeepsTest",
    "aResumeAnswersThePerpetratorsFailureTest",
    "aKilledGuardianStopsEveryActorTest",
    "aFailingGuardianDeciderStopsTheGuardianTest",
    "noTopLevelActorStartsUnderADownGuardianTest",
    "aPanickingPreRestartStillRestartsTest",
    "aTopLevelActorTellsTheGuardianWhenItsDeciderFailsTest",
    "aPanickingPreRestartDoesNotSkipTheNextPreRestartTest",
    # These leave system messages pending before an input, so the replay
    # steps the actors one run at a time (#347, #348).
    "aChildStoppedFromOutsideIsNotWaitedForTest",
    "aChildStoppedByADecisionIsWaitedForTest",
    "aFailedStartStoppedFromOutsideIsCreatedAgainTest",
    "aStuckParentStoppedAgainEndsTest",
    "aStaleFailedEnvelopeSkipsTheOldChildsSuspendTest",
    "aStaleFailedEnvelopeSkipsSuspendAndRecreatesUnsuspendedTest",
    "enteringTerminationSetsFailedSelfAndOverwritesPriorFailedRefTest",
    "aResumeAnswersOnlyTheFailedChildTest",
    # These end with sends pending, so the replay steps the actors and sees
    # the order of a parent's sends to its children (#1222, #1230).
    "childSuspendAndRecreateGoByNameTest",
    "childTerminateGoesByNameTest",
    "childTerminateOfARetriedStartGoesByNameTest",
    # #1542: SupervisorTreeSpec's middle restart and SupervisorMiscSpec's
    # child created again under its old name.
    "threeLevelMiddleKillRestartsChildChainTest",
    "recreateSameNameChildInHandleChildTerminatedTest",
    "respawnSameNameDuringChildTerminatedTest",
    # ChildrenContainer.scala:205-206: a terminating parent refuses the name in the hook.
    "respawnRefusedWhileTheParentTerminatesTest",
    # #1542: ActorLifeCycleSpec's postStop that throws.
    "postStopFailureLogsErrorAndCompletesTerminateTest",
)
INIT = "action initWith(md: Mode, afo: bool): bool = initWithRoot(md, afo, false)"
ACTOR_FIELDS = (
    "phase",
    "inc",
    "inst",
    "instance",
    "postStops",
    "restarts",
    "preRestarts",
    "children",
    "sys",
    "stash",
    "suspend",
    "failed",
    "fatal",
)


def project_world(world: dict) -> dict:
    """The parts of `w` the replay of actor_termination reads."""
    actors = [[name, {field: actor[field] for field in ACTOR_FIELDS}] for name, actor in world["actors"]["#map"]]
    kept = {field: world[field] for field in ("rootChildren", "guardianDown", "fnRoot")}
    # The notices are keyed by a record, which a Rust map cannot take as a key.
    notices = [{"#tup": [ref["name"], ref["inc"], count]} for ref, count in world["notices"]["#map"]]
    failures = {field: world["g"][field] for field in ("postStopFailures", "postStopErrorsLogged")}
    return {"actors": {"#map": actors}, "notices": notices, "childSends": world["g"]["childSends"], **kept, **failures}


# The runs from `init` that the replay drives on an actor tree: by running
# the system until idle between inputs, or, for the runs that leave system
# messages pending before an input, by stepping its actors.
FIXTURE = Fixture(
    spec="crates/fraktor-actor/specs/actor_termination_tests.qnt",
    out="crates/fraktor-actor/tests/actor_termination_traces.json",
    runs=RUNS,
    fields=("w",),
    project=lambda field, value: project_world(value),
    mutants=tuple(
        Mutant(name, ((INIT, INIT.replace("initWithRoot(md,", f"initWithRoot({mode},")),), runs)
        for name, mode, runs in (
            (
                "notify_before_post_stop",
                "NotifyBeforePostStop",
                ("aWatchingParentLearnsOfItsChildFirstTest", "aFailingGuardianDeciderStopsTheGuardianTest"),
            ),
            (
                "notify_twice",
                "NotifyTwice",
                (
                    "aWatchingParentLearnsOfItsChildFirstTest",
                    "aKilledGuardianStopsEveryActorTest",
                    "aFailingGuardianDeciderStopsTheGuardianTest",
                ),
            ),
            (
                "ignore_undecided_recreate",
                "IgnoreUndecidedRecreate",
                ("anEscalatedStartFailureIsRetriedAfterTheParentRestartTest",),
            ),
            (
                "no_survivor_recreate",
                "NoSurvivorRecreate",
                (
                    "aParentsRestartRecreatesTheChildrenItKeepsTest",
                    "anEscalatedStartFailureIsRetriedAfterTheParentRestartTest",
                    "threeLevelMiddleKillRestartsChildChainTest",
                ),
            ),
            ("guardian_keeps_spawning", "GuardianKeepsSpawning", ("noTopLevelActorStartsUnderADownGuardianTest",)),
            ("guardian_ignores_failure", "GuardianIgnoresFailure", ("aFailingGuardianDeciderStopsTheGuardianTest",)),
            ("pre_restart_panic_aborts", "PreRestartPanicAborts", ("aPanickingPreRestartStillRestartsTest",)),
            (
                "pre_restart_panic_fatal",
                "PreRestartPanicFatal",
                ("aPanickingPreRestartDoesNotSkipTheNextPreRestartTest",),
            ),
            ("untold_escalation", "UntoldEscalation", ("untoldEscalationLeavesTheParentSuspendedTest",)),
            ("stash_while_terminating", "StashWhileTerminating", ("aFailedStartStoppedFromOutsideIsCreatedAgainTest",)),
            ("mark_any_stop", "MarkAnyStop", ("markAnyStopWaitsForAChildStoppedFromOutsideTest",)),
            (
                "unmarked_stop_decision",
                "UnmarkedStopDecision",
                ("unmarkedStopDecisionRestartsBeforeTheStoppedChildHasGoneTest",),
            ),
            (
                "restart_while_terminating",
                "RestartWhileTerminating",
                ("restartWhileTerminatingRestartsAStoppingChildTest",),
            ),
            (
                "no_restop_while_terminating",
                "NoRestopWhileTerminating",
                ("noRestopWhileTerminatingLeavesTheStuckParentTest",),
            ),
            (
                "ignore_stale_failed_envelope",
                "IgnoreStaleFailedEnvelope",
                ("aStaleFailedEnvelopeSkipsTheOldChildsSuspendTest",),
            ),
            ("no_set_failed_on_terminate", "NoSetFailedOnTerminate", ("noSetFailedOnTerminateLeavesFailedUnsetTest",)),
            ("resume_siblings", "ResumeSiblings", ("resumeSiblingsWakesASiblingThatWaitsForItsDecisionTest",)),
            ("creation_order_children", "CreationOrderChildren", ("childSuspendAndRecreateGoByNameTest",)),
            (
                "creation_order_terminate",
                "CreationOrderTerminate",
                ("childTerminateGoesByNameTest", "childTerminateOfARetriedStartGoesByNameTest"),
            ),
            # #1542 (SupervisorMiscSpec L143): a terminating parent spawns a child.
            (
                "release_name_after_child_term_hook",
                "ReleaseNameAfterChildTermHook",
                ("respawnSameNameDuringChildTerminatedTest",),
            ),
            ("spawn_while_terminating", "SpawnWhileTerminating", ("spawnWhileTerminatingViolatesInvariantTest",)),
            # #1542 (ActorLifeCycleSpec L132): a postStop that throws is not
            # logged, or leaves the actor open.
            (
                "post_stop_failure_unlogged",
                "PostStopFailureUnlogged",
                ("postStopFailureLogsErrorAndCompletesTerminateTest",),
            ),
            (
                "post_stop_failure_aborts_terminate",
                "PostStopFailureAbortsTerminate",
                ("postStopFailureLogsErrorAndCompletesTerminateTest",),
            ),
        )
    )
    + (
        # fraktor before #1150 (#1278): the bug actions that `step` does not
        # take, after c1's run throws at the assert of faultRecreate.
        Mutant("assert_bug_goes_on_restarting", (), ("assertBugGoesOnRestartingTest",)),
        Mutant("unwind_bug_ends_the_process", (), ("unwindBugEndsTheProcessTest",)),
    ),
)
