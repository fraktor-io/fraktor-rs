"""The fixture of crates/actor/kernel/specs/impl/actor_termination_impl.qnt."""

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
    # #28: SupervisorSpec case 18 — decider failure during Failed processing
    # must not lose subsequent system messages.
    "noSystemMessageLostOnDeciderFailureTest",
)
INIT = "action initWith(md: Mode, afo: bool): bool = initWithRoot(md, afo, false)"
SIM_INIT = "    initWithRoot(Fixed, afo, fnRoot)\n  }"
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
    spec="crates/actor/kernel/specs/impl/actor_termination_tests_impl.qnt",
    out="crates/actor/bundle/tests/actor_termination_traces.json",
    runs=RUNS,
    fields=("w",),
    project=lambda field, value: project_world(value),
    mutants=tuple(
        Mutant(
            name,
            (
                (INIT, INIT.replace("initWithRoot(md,", f"initWithRoot({mode},")),
                (SIM_INIT, SIM_INIT.replace("Fixed", mode)),
            ),
            runs,
            violates=violates,
        )
        for name, mode, runs, violates in (
            (
                "notify_before_post_stop",
                "NotifyBeforePostStop",
                ("aWatchingParentLearnsOfItsChildFirstTest", "aFailingGuardianDeciderStopsTheGuardianTest"),
                ("noticesOnce", "tellRestMode"),
            ),
            (
                "notify_twice",
                "NotifyTwice",
                (
                    "aWatchingParentLearnsOfItsChildFirstTest",
                    "aKilledGuardianStopsEveryActorTest",
                    "aFailingGuardianDeciderStopsTheGuardianTest",
                ),
                ("noticesOnce", "tellRestMode"),
            ),
            (
                "ignore_undecided_recreate",
                "IgnoreUndecidedRecreate",
                ("anEscalatedStartFailureIsRetriedAfterTheParentRestartTest",),
                ("settledMeansResumed", "runSysMode"),
            ),
            (
                "no_survivor_recreate",
                "NoSurvivorRecreate",
                (
                    "aParentsRestartRecreatesTheChildrenItKeepsTest",
                    "anEscalatedStartFailureIsRetriedAfterTheParentRestartTest",
                    "threeLevelMiddleKillRestartsChildChainTest",
                ),
                ("settledMeansResumed", "runSysMode"),
            ),
            (
                "guardian_keeps_spawning",
                "GuardianKeepsSpawning",
                ("noTopLevelActorStartsUnderADownGuardianTest",),
                ("aDownGuardianLeavesNoActor", "runSysMode"),
            ),
            (
                "guardian_ignores_failure",
                "GuardianIgnoresFailure",
                ("aFailingGuardianDeciderStopsTheGuardianTest",),
                ("aDownGuardianLeavesNoActor", "runSysMode"),
            ),
            (
                "pre_restart_panic_aborts",
                "PreRestartPanicAborts",
                ("aPanickingPreRestartStillRestartsTest",),
                ("settledMeansResumed", "runSysMode"),
            ),
            (
                "pre_restart_panic_fatal",
                "PreRestartPanicFatal",
                ("aPanickingPreRestartDoesNotSkipTheNextPreRestartTest",),
                ("preRestartPanicIsNotFatal", "runSysMode"),
            ),
            (
                "stash_while_terminating",
                "StashWhileTerminating",
                ("aFailedStartStoppedFromOutsideIsCreatedAgainTest",),
                ("terminationKeepsOnlyFailed", "runSysMode"),
            ),
            (
                "mark_any_stop",
                "MarkAnyStop",
                ("markAnyStopWaitsForAChildStoppedFromOutsideTest",),
                ("restartWaitsForWhatTheParentStopped", "stopMode"),
            ),
            (
                "unmarked_stop_decision",
                "UnmarkedStopDecision",
                ("unmarkedStopDecisionRestartsBeforeTheStoppedChildHasGoneTest",),
                ("restartWaitsForWhatTheParentStopped", "runSysMode"),
            ),
            (
                "restart_while_terminating",
                "RestartWhileTerminating",
                ("restartWhileTerminatingRestartsAStoppingChildTest",),
                ("noRestartWhileTerminating", "runSysMode"),
            ),
            # No violation within 20 steps / 10,000 samples (seed 0x739);
            # covered by quint test and Rust MBT negative-control replay.
            (
                "no_restop_while_terminating",
                "NoRestopWhileTerminating",
                ("noRestopWhileTerminatingLeavesTheStuckParentTest",),
                None,
            ),
            # No violation within 20 steps / 10,000 samples (seed 0x739);
            # covered by quint test and Rust MBT negative-control replay.
            (
                "ignore_stale_failed_envelope",
                "IgnoreStaleFailedEnvelope",
                ("aStaleFailedEnvelopeSkipsTheOldChildsSuspendTest",),
                None,
            ),
            (
                "no_set_failed_on_terminate",
                "NoSetFailedOnTerminate",
                ("noSetFailedOnTerminateLeavesFailedUnsetTest",),
                ("terminatingMarksSelfFailed", "runSysMode"),
            ),
            # No violation within 20 steps / 10,000 samples (seed 0x739);
            # covered by quint test and Rust MBT negative-control replay.
            ("resume_siblings", "ResumeSiblings", ("resumeSiblingsWakesASiblingThatWaitsForItsDecisionTest",), None),
            (
                "creation_order_children",
                "CreationOrderChildren",
                ("childSuspendAndRecreateGoByNameTest",),
                ("childSendsGoByName", "runSysMode"),
            ),
            (
                "creation_order_terminate",
                "CreationOrderTerminate",
                ("childTerminateGoesByNameTest", "childTerminateOfARetriedStartGoesByNameTest"),
                ("childSendsGoByName", "runSysMode"),
            ),
            # runChildTermWithRespawn is outside `step` by design; covered by
            # quint test and Rust MBT negative-control replay.
            (
                "release_name_after_child_term_hook",
                "ReleaseNameAfterChildTermHook",
                ("respawnSameNameDuringChildTerminatedTest",),
                None,
            ),
            (
                "spawn_while_terminating",
                "SpawnWhileTerminating",
                ("spawnWhileTerminatingViolatesInvariantTest",),
                ("noSpawnWhileTerminating", "spawnMode"),
            ),
            # A postStop that throws is not logged, or leaves the actor open.
            (
                "post_stop_failure_unlogged",
                "PostStopFailureUnlogged",
                ("postStopFailureLogsErrorAndCompletesTerminateTest",),
                ("postStopFailuresAreLogged", "runSysPostStopFailMode"),
            ),
            (
                "post_stop_failure_aborts_terminate",
                "PostStopFailureAbortsTerminate",
                ("postStopFailureLogsErrorAndCompletesTerminateTest",),
                ("postStopFailureStillTerminates", "runSysPostStopFailMode"),
            ),
        )
    )
    + (
        # In UntoldEscalation, p never tells the guardian when its decider fails
        # on c1's Failed, so noSystemMessageLostOnDeciderFailureTest halts right
        # after that failed decision; truncate the mutant copy there so ITF
        # captures the diverging state without taking disabled follow-up steps.
        Mutant(
            "untold_escalation",
            (
                (INIT, INIT.replace("initWithRoot(md,", "initWithRoot(UntoldEscalation,")),
                (SIM_INIT, SIM_INIT.replace("Fixed", "UntoldEscalation")),
                (
                    '      .then(runSys("p", true, DEscalate, DRestart, false))\n'
                    '      .then(runSys("p", true, DRestart, DRestart, true))\n'
                    '      .expect(act(w, "p").wait == WRecreation and act(w, "c1").sys == [Terminate] and invariant)\n'
                    '      .then(sysStep("c1", true)).then(tellRest("c1"))\n'
                    '      .then(sysStep("p", true))\n'
                    "      .expect(and {\n"
                    "        w.g.deadLettered == 1,\n"
                    '        act(w, "p").restarts == 1,\n'
                    '        act(w, "p").wait == WNone,\n'
                    '        act(w, "p").suspend == 0,\n'
                    '        phaseOf("c1") == Free,\n'
                    '        act(w, "p").queue == [TermOf({ name: "c1", inc: 1 })],\n'
                    "        noSystemMessageLostOnDeciderFailure,\n"
                    "        invariant,\n"
                    "      })\n"
                    '      .then(spawn("c1")).then(sysStep("c1", true))\n'
                    '      .then(receive("p", false, DRestart))\n'
                    "      .expect(and {\n"
                    "        settled,\n"
                    '        act(w, "c1").inc == 2,\n'
                    '        phaseOf("c1") == Alive,\n'
                    '        act(w, "p").queue == [],\n'
                    "        noSystemMessageLostOnDeciderFailure,\n"
                    "        invariant,\n"
                    "      })",
                    '      .then(runSys("p", true, DEscalate, DRestart, false))',
                ),
            ),
            ("untoldEscalationLeavesTheParentSuspendedTest", "noSystemMessageLostOnDeciderFailureTest"),
            violates=("settledMeansResumed", "runSysMode"),
        ),
        # Bug actions are outside `step` by design; covered by quint test and
        # Rust MBT negative-control replay in actor_termination_mbt_test.rs.
        Mutant("assert_bug_goes_on_restarting", (), ("assertBugGoesOnRestartingTest",)),
        Mutant("unwind_bug_ends_the_process", (), ("unwindBugEndsTheProcessTest",)),
    ),
)
