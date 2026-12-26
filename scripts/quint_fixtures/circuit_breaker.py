"""The fixture of crates/actor/kernel/specs/interface/circuit_breaker_contract.qnt (#1775).

Every positive run of the spec. Each mutant is one of the spec's own bug
modes: its run breaks the invariant it names, and the Rust replay must reject it.
"""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture


def omit_empty_reset_notes(_field: str, value: dict) -> dict:
    if not value["resetNotes"]:
        del value["resetNotes"]
    return value


def control(name: str, mode: str, initial: str, choices: str, term: str, action: str) -> Mutant:
    # Limit the copy to the witness operations. Failure and timeout reentry
    # and inline reset ordering are run-only in the production step relation.
    return Mutant(
        name,
        (
            ("action init = initMode(Fixed)", f"action init = {initial}"),
            ("action step = {", f"action step = any {{ {choices} }}\n  action unrestrictedStep = {{"),
        ),
        (f"bug{mode}Test",),
        violates=(term, action),
    )


FIXTURE = actor_fixture(
    "circuit_breaker",
    runs=(
        "laterOverflowTest",
        "timeoutListenerTest",
        "panicHoldsProbeTest",
        "expiredOpenTest",
        "tripsAtMaxFailuresTest",
        "successResetsCountTest",
        "definedVerdictTest",
        "zeroCallTimeoutIgnoresDefinitionTest",
        "halfOpenSingleProbeTest",
        "halfOpenProbeFailureReopensTest",
        "callTimeoutCountsFailureTest",
        "staleClosedFailureWhileOpenTest",
        "droppedProbeTimesOutTest",
        "staleProbeClosesLaterEpochTest",
        "backoffGrowsBelowMaxTest",
        "reentrantFailBeforeSuccessTest",
        "reentrantFailInClosedTest",
        "refusedCallTimerSkipsBodyTest",
        "refusedResetStaysOpenTest",
        "laterResetRefusedTest",
        "backoffOverflowKeepsResetTest",
        "reentrantSucceedAfterTimedFailureTest",
        "reentrantSucceedBeforeUntimedFailureTest",
        "stalledOpeningTest",
        "inlineResetBeforeOpenNotificationTest",
        "delayedResetAfterOpenNotificationTest",
    ),
    fields=("cb",),
    project=omit_empty_reset_notes,
    mutants=(
        control(
            "probe_twice",
            "ProbeTwice",
            "initWith(1, true, false, 5, 1, ProbeTwice)",
            "manualFail, resetTimerFires, invoke",
            "singleProbe",
            "invoke",
        ),
        control(
            "keep_count_on_close",
            "KeepCountOnClose",
            "initWith(1, true, false, 5, 1, KeepCountOnClose)",
            "manualFail, resetTimerFires, invoke, complete(0, false, false)",
            "closedBelowMax",
            "complete",
        ),
        control(
            "double_settle",
            "DoubleSettle",
            "initWith(2, true, false, 5, 1, DoubleSettle)",
            "invoke, timeout(0, true), complete(0, true, true)",
            "settledOnce",
            "complete",
        ),
        control(
            "drop_cancels_timer",
            "DropCancelsTimer",
            "initWith(1, true, false, 5, 1, DropCancelsTimer)",
            "manualFail, resetTimerFires, invoke, dropCall(0)",
            "probeResolvable",
            "dropCall",
        ),
        control(
            "arms_refused_reset",
            "ArmsRefusedReset",
            "initWith(1, false, false, 0, 1, ArmsRefusedReset)",
            "manualFail",
            "resetTimerIffOpen",
            "manualFail",
        ),
        control(
            "notifies_quiet_open",
            "NotifiesQuietOpen",
            "initWith(1, false, false, 0, 2, NotifiesQuietOpen)",
            "manualFail",
            "transitionAccounting",
            "manualFail",
        ),
        control(
            "notifies_failure_first",
            "NotifiesFailureFirst",
            "initWith(2, true, false, 5, 1, NotifiesFailureFirst)",
            "manualFail, invoke, completeFailReentrant(0, true)",
            "failureNotedAfterJudgment",
            "completeFailReentrant",
        ),
        control(
            "stamps_before_transition",
            "StampsBeforeTransition",
            "initWith(1, false, false, 5, 2, StampsBeforeTransition)",
            "manualFailStalled(1)",
            "openedAtMatchesReset",
            "manualFailStalled",
        ),
        control(
            "notifies_open_before_reset",
            "NotifiesOpenBeforeReset",
            "initResetOrdering(0, NotifiesOpenBeforeReset)",
            "failWithResetListener",
            "inlineOrder",
            "failWithResetListener",
        ),
        control(
            "notifies_timeout_first",
            "NotifiesTimeoutFirst",
            "initWith(2, true, false, 5, 1, NotifiesTimeoutFirst)",
            "manualFail, invoke, timeoutReentrant(0)",
            "timeoutJudgedFirst",
            "timeoutReentrant",
        ),
    ),
)
