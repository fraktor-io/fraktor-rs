"""Mutation cases, invariants, and witnesses for the FSM timing model."""

from __future__ import annotations

from dataclasses import dataclass, field

INVARIANTS = [
    "armedMatchesSelection",
    "infiniteNeverArms",
    "staleStateNeverFires",
    "matchingStateMarkIsAccepted",
    "currentGenStateMarkIsLive",
    "staleNamedNeverFires",
    "stoppedNeverArms",
    "stoppedNeverFires",
    "stateTimerFiresOnce",
    "singleLeavesTable",
    "singleFiresOnce",
    "repeatStaysInTable",
    "namedDispatchMatches",
    "repliesMatchTransition",
    "unhandledMatchesInstalledHandler",
]


@dataclass
class Mutant:
    ident: str
    summary: str
    # (anchor, old, new): `old` must occur exactly once inside the definition
    # named `anchor`, and nowhere is anything else changed.
    edits: list[tuple[str, str, str]]
    # Invariant names or run names (ending in Test) that must kill it.
    killers: set[str] = field(default_factory=set)
    equivalent: bool = False


MUTANTS = [
    Mutant(
        "M01",
        "NoOverride never arms the default",
        [("selectionShouldArm", "| NoOverride => defaultHasTimeout(targetState)", "| NoOverride => false")],
        {"armedMatchesSelection", "defaultTimeoutOnEnterAndStayTest"},
    ),
    Mutant(
        "M02",
        "forMax(Infinite) arms",
        [("selectionShouldArm", "| OverrideInfinite => false", "| OverrideInfinite => true")],
        {"armedMatchesSelection", "infiniteNeverArms", "forMaxInfiniteDisablesDefaultTimeoutTest"},
    ),
    Mutant(
        "M03",
        "forMax(After) does not arm",
        [("selectionShouldArm", "| OverrideAfter => true", "| OverrideAfter => false")],
        {"armedMatchesSelection", "forMaxAfterOverridesNoDefaultTest"},
    ),
    Mutant(
        "M04",
        "an ordinary message does not advance stateGen",
        [
            (
                "receiveOrdinary",
                "receiveOrdinaryWith(stateGen + 1, kind, target, ov,",
                "receiveOrdinaryWith(stateGen, kind, target, ov,",
            )
        ],
        {"staleStateNeverFires", "currentGenStateMarkIsLive", "defaultTimeoutOnEnterAndStayTest"},
    ),
    Mutant(
        "M05",
        "an accepted named mark does not advance stateGen (#341, case 8)",
        [
            (
                "receiveNamedMark",
                "acceptNamedWith(stateGen + 1, m, kind, target, ov)",
                "acceptNamedWith(stateGen, m, kind, target, ov)",
            )
        ],
        {"currentGenStateMarkIsLive", "namedMarkRearmDropsOldStateMarkTest", "namedTimerMarkCancelsStateTimerTest"},
    ),
    Mutant(
        "G1",
        "the guard on the slot that #356 removes from production (fsm.rs:965 before #356, stActive "
        "for state_timer_armed), alone; drops matching-gen state marks across restart (#424) and hides "
        "bugNamedMarkKeepsGenerationTest",
        [("receiveStateMark", "if (m.gen == stateGen)", "if (stActive and m.gen == stateGen)")],
        {
            "matchingStateMarkIsAccepted",
            "restartDropsOldNamedMarkAndAcceptsMatchingStateMarkTest",
            "restartAcceptsPriorStateMarkInUnarmedStateTest",
        },
    ),
    Mutant(
        "G1M05",
        "the guard #356 removes, with M05: the guard drops the stale mark, and both case 8 runs "
        "still fail through their invariant expectations",
        [
            ("receiveStateMark", "if (m.gen == stateGen)", "if (stActive and m.gen == stateGen)"),
            (
                "receiveNamedMark",
                "acceptNamedWith(stateGen + 1, m, kind, target, ov)",
                "acceptNamedWith(stateGen, m, kind, target, ov)",
            ),
        ],
        {
            "currentGenStateMarkIsLive",
            "namedMarkRearmDropsOldStateMarkTest",
            "namedTimerMarkCancelsStateTimerTest",
            "restartDropsOldNamedMarkAndAcceptsMatchingStateMarkTest",
        },
    ),
    Mutant(
        "M06",
        "a state mark of an earlier instance is dropped even when generation matches (#424 regression)",
        [("receiveStateMark", "if (m.gen == stateGen)", "if (m.inst == curInst and m.gen == stateGen)")],
        {
            "matchingStateMarkIsAccepted",
            "restartDropsOldNamedMarkAndAcceptsMatchingStateMarkTest",
            "restartAcceptsPriorStateMarkInUnarmedStateTest",
        },
    ),
    Mutant(
        "M07",
        "a named mark of an older generation is accepted",
        [("namedMarkMatches", " and table.get(m.name).gen == m.gen", "")],
        {"staleNamedNeverFires", "cancelledTimerQueuedMarkDroppedTest"},
    ),
    Mutant(
        "M08",
        "a named mark of an earlier instance is accepted",
        [("namedMarkMatches", "m.inst == inst and ", "")],
        {"staleNamedNeverFires", "restartDropsOldNamedMarkAndAcceptsMatchingStateMarkTest"},
    ),
    Mutant(
        "M09",
        "cancel leaves the timer in the table",
        [("cancelNamedTimerWith", "timers' = without(timers, name),", "timers' = timers,")],
        {"staleNamedNeverFires", "repeatedTimerKeepsFiringUntilCancelledTest"},
    ),
    Mutant(
        "M10",
        "replacing a timer keeps the old generation",
        [
            (
                "startNamedTimerWith",
                "gen: namedGen + 1,",
                "gen: if (timers.keys().contains(name)) timers.get(name).gen else namedGen + 1,",
            )
        ],
        {"staleNamedNeverFires"},
    ),
    Mutant(
        "M11",
        "stop leaves the named timers",
        [("stopWithTiming", "timers' = if (canTerminate) Map() else timers,", "timers' = timers,")],
        {"stoppedNeverArms", "stoppedNeverFires", "stopClearsAllTimersTest"},
    ),
    Mutant(
        "M12",
        "stop leaves the executor's state timer row",
        [
            (
                "stopWithTiming",
                "liveSid' = if (fromOrdinary or canTerminate) -1 else liveSid,",
                "liveSid' = if (fromOrdinary) -1 else liveSid,",
            )
        ],
        {"stoppedNeverArms", "stoppedNeverFires", "stopClearsAllTimersTest"},
    ),
    Mutant(
        "M13",
        "stop clears the slot (the stronger rule before #361)",
        [("stopWithTiming", "stActive' = if (fromOrdinary) false else stActive,", "stActive' = false,")],
        {"stopKeepsStateTimerSlotTest"},
    ),
    Mutant(
        "M14",
        "an accepted Single stays in the table",
        [("acceptNamedWith", "else if (single) without(timers, m.name) else timers,", "else timers,")],
        {"singleLeavesTable", "singleFiresOnce", "staleNamedNeverFires", "singleRestartedUnderSameNameFiresOnceTest"},
    ),
    Mutant(
        "M15",
        "a repeating timer leaves the table at its first mark (#343)",
        [
            (
                "acceptNamedWith",
                "without(timers, m.name) else timers,",
                "without(timers, m.name) else without(timers, m.name),",
            )
        ],
        {"repeatStaysInTable", "repeatedTimerKeepsFiringUntilCancelledTest"},
    ),
    Mutant(
        "M16",
        "goto into a nonexistent state keeps the named timers",
        [
            (
                "receiveOrdinaryWith",
                "timers' = if (clearsOnMissingState(kind, target)) Map() else timers,",
                "timers' = timers,",
            )
        ],
        {"staleNamedNeverFires", "gotoNonExistentClearsTimersTest"},
    ),
    Mutant(
        "M17",
        "arming registers no executor deadline",
        [
            (
                "applyTransitionWith",
                "liveSid' = if (arms) keptNextSid else (if (keepsLiveDeadline) keptLiveSid else -1),",
                "liveSid' = -1,",
            )
        ],
        {"stateTimerFiresOnceTest", "stateTimeoutRearmsWhenTargetHasDefaultTest"},
    ),
    Mutant(
        "M19",
        "a state timeout mark never keeps the slot",
        [("applyTransitionWith", "(if (keepsSlot) keptActive else false)", "false")],
        {"armedMatchesSelection", "forMaxAfterOverridesNoDefaultTest"},
    ),
    Mutant(
        "M20",
        "restart keeps the instance id",
        [("restartActor", "restartWith(nextInst, nextInst + 1)", "restartWith(curInst, nextInst)")],
        {"staleNamedNeverFires", "restartDropsOldNamedMarkAndAcceptsMatchingStateMarkTest"},
    ),
    Mutant(
        "M21",
        "the executor fires one arming twice (#342)",
        [("stateTimerDue", "stateTimerDueWith(true)", "stateTimerDueWith(false)")],
        {"stateTimerFiresOnce", "currentGenStateMarkIsLive", "staleStateNeverFires", "stateTimerFiresOnceTest"},
    ),
    Mutant(
        "M22",
        "restart keeps the named timers",
        [("restartWith", "timers' = Map(),", "timers' = timers,")],
        {"staleNamedNeverFires"},
    ),
    Mutant(
        "M24",
        "a dropped named mark stays in the mailbox",
        [("dropNamed", "namedMarks' = dropFirst(namedMarks, m),", "namedMarks' = namedMarks,")],
        {"gotoNonExistentClearsTimersTest", "cancelledTimerQueuedMarkDroppedTest"},
    ),
    Mutant(
        "M25",
        "a state timeout into a nonexistent state clears the slot (the earlier model, #344)",
        [
            (
                "applyTransitionWith",
                "val keepsSlot = fromStateTimeout and not(valid and needsDeadline)",
                "val keepsSlot = fromStateTimeout and valid and not(needsDeadline)",
            )
        ],
        {"stateTimeoutToNonExistentKeepsSlotTest"},
    ),
    Mutant(
        "M26",
        "a dropped state mark stays in the mailbox",
        [("dropState", "stateMarks' = dropFirst(stateMarks, m),", "stateMarks' = stateMarks,")],
        {"namedMarkRearmDropsOldStateMarkTest"},
    ),
    Mutant(
        "M27",
        "an accepted state mark stays in the mailbox",
        [("acceptState", "stateMarks' = dropFirst(stateMarks, m),", "stateMarks' = stateMarks,")],
        {"currentGenStateMarkIsLive", "staleStateNeverFires", "forMaxAfterOverridesNoDefaultTest"},
    ),
    Mutant(
        "M28",
        "a fresh arming is born already fired",
        [("applyTransitionWith", "stIssued' = if (arms) false else keptIssued,", "stIssued' = keptIssued,")],
        {"stateTimeoutRearmsWhenTargetHasDefaultTest"},
    ),
    Mutant(
        "M29",
        "a goto into a nonexistent state arms under forMax(After)",
        [("applyTransitionWith", "val arms = valid and actualArm", "val arms = actualArm")],
        {"armedMatchesSelection", "gotoNonExistentUnderForMaxAfterArmsNothingTest"},
    ),
    Mutant(
        "M30",
        "stop sets the slot (#361)",
        [("stopWithTiming", "stActive' = if (fromOrdinary) false else stActive,", "stActive' = true,")],
        {"stopAfterUnarmedMessageKeepsEmptySlotTest"},
    ),
    Mutant(
        "M31",
        "a named mark inherits the starter as sender (#369)",
        [("namedTimerDue", "sender: DeadLetters,", "sender: Starter,")],
        {"namedDispatchMatches", "namedPayloadOnlyAtMachineTest"},
    ),
    Mutant(
        "M32",
        "an accepted payload is also sent to the starter (#369)",
        [("acceptNamedWith", "[(Machine, m.sender)]", "[(Machine, m.sender), (Starter, Machine)]")],
        {"namedDispatchMatches", "namedPayloadOnlyAtMachineTest"},
    ),
    Mutant(
        "M33",
        "terminate runs with a recorded stop reason (#357)",
        [("canTerminate", "stopReason == NoStopReason", "true")],
        {"recordedReasonKeepsTimerUntilItFiresTest", "stopWithRecordedReasonLeavesDeadlineTest"},
    ),
    Mutant(
        "M34",
        "stop() drops its Normal reason (#368)",
        [("receiveStop", "receiveStopWith(Normal)", "receiveStopWith(NoStopReason)")],
        {"fsmStateStopRecordsNormalTest"},
    ),
    Mutant(
        "M35",
        "a receive panic leaves the cancellation pending at the deadline (#378, #450)",
        [
            (
                "cancelInFailingHandler",
                "val deadlines = without(timing.reservations, name)",
                "val deadlines = if (site == ReceiveHandler) timing.reservations else without(timing.reservations, name)",
            )
        ],
        {"cancelBeforePanicDoesNotDeliverTest"},
    ),
    Mutant(
        "M36",
        "a test transition panic leaves the cancellation pending at the deadline (#450)",
        [
            (
                "cancelInFailingHandler",
                "val deadlines = without(timing.reservations, name)",
                "val deadlines = if (site == TestTransition) timing.reservations else without(timing.reservations, name)",
            )
        ],
        {"cancelFromFailingTestTransitionDoesNotDeliverTest"},
    ),
    Mutant(
        "M37",
        "zero-period replacement fails with the old reservation still armed (#376)",
        [
            (
                "startZeroRepeat",
                "val cancelled = without(timing.reservations, name)",
                "val cancelled = timing.reservations",
            )
        ],
        {"zeroFixedDelayCancelsOldReservationTest", "zeroFixedRateCancelsOldReservationTest"},
    ),
    Mutant(
        "M38",
        "out-of-range delays are accepted without a useful deadline (#362)",
        [("timerDelayAccepted", "delayMs <= delayLimitMs(tickMs)", "true")],
        {
            "defaultTickNamedDelayLimitTest",
            "configuredTickNamedDelayLimitTest",
            "stateDeadlineCheckedAfterTransitionTest",
        },
    ),
    Mutant(
        "M39",
        "the delay limit is computed with a fixed 10 ms tick (#389)",
        [("timerDelayAccepted", "delayLimitMs(tickMs)", "delayLimitMs(DefaultTickMs)")],
        {"configuredTickNamedDelayLimitTest", "stateDeadlineCheckedAfterTransitionTest"},
    ),
    Mutant(
        "M40",
        "initialize() drops the initial state's default timeout (#1890)",
        [
            (
                "initWithState",
                "initWithStateWith(initialState, ov, selectionShouldArm(initialState, ov))",
                "initWithStateWith(initialState, ov, false)",
            )
        ],
        {"initializeArmsDefaultTimeoutTest", "initializeOverrideAfterArmsOnNoDefaultTest"},
    ),
    Mutant(
        "M41",
        "replying delivers replies in prepended (reversed) order (#1890)",
        [
            (
                "receiveOrdinaryReplying",
                "val delivered = if (ValidStates.contains(effTarget)) reqReplies else []",
                "val delivered = if (ValidStates.contains(effTarget)) reverseList(reqReplies) else []",
            )
        ],
        {"repliesMatchTransition", "replyingDeliversInRegistrationOrderTest"},
    ),
    Mutant(
        "M42",
        "goto(SNonExistent).replying(...) still sends replies (#1890)",
        [
            (
                "receiveOrdinaryReplying",
                "val delivered = if (ValidStates.contains(effTarget)) reqReplies else []",
                "val delivered = reqReplies",
            )
        ],
        {"repliesMatchTransition", "replyingOnMissingStateDeliversNothingTest"},
    ),
    Mutant(
        "M43",
        "stop().replying(...) drops replies before terminate (#1890)",
        [
            (
                "receiveStopReplying",
                "receiveStopReplyingWith(reason, replies, replies)",
                "receiveStopReplyingWith(reason, replies, [])",
            )
        ],
        {"replyingOnStopDeliversBeforeTerminateTest"},
    ),
    Mutant(
        "M44",
        "whenUnhandled ignores installed custom handler (#1890)",
        [
            (
                "receiveUnhandled",
                'receiveUnhandledWith(ev, "customA", Goto, SWithTimeoutA)',
                'receiveUnhandledWith(ev, "default", Unhandled, state)',
            )
        ],
        {"unhandledMatchesInstalledHandler", "whenUnhandledReplacementOverwritesPreviousTest"},
    ),
]
