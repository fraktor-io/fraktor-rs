"""The fixture of crates/fraktor-testkit/specs/explicitly_triggered_scheduler.qnt (#1548, #573)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant, project_stream_value

FIXTURE = Fixture(
    spec="crates/fraktor-testkit/specs/explicitly_triggered_scheduler.qnt",
    out="crates/fraktor-testkit/tests/explicitly_triggered_scheduler_traces.json",
    runs=(
        "executeScheduledTaskTest",
        "executeScheduledTaskWithInitialDelayTest",
        "executeScheduledTaskOnlyOnceTest",
        "executeScheduledTaskAtItsDeadlineTest",
        "scheduleMultipleIdenticalTasksTest",
        "cancelScheduledTaskTest",
        "cancelOneOutOfManyScheduledTasksTest",
        "notExecuteTaskIfCancelledImmediatelyTest",
        "allowToMoveInTimeManyTimesTest",
        "cancelInCallbackStopsRescheduleTest",
        "panicInCallbackUnwindsCleanlyTest",
        "reentrantTimePassesRejectedTest",
        "dropSchedulerCancelReturnsFalseTest",
        "stopInCallbackRetiresTaskTest",
        "stopOnImmediateRunTest",
        "cancelMarksHandleWhateverItReturnsTest",
    ),
    fields=(
        "schedulerAlive",
        "fired",
        "lastCancelResult",
        "reentrantRejected",
        "inFlightCancelled",
        "callbackPanics",
        "lastIsCancelled",
    ),
    project=project_stream_value,
    mutants=(
        # Negative control 1: cancelled task still fires when time advances.
        Mutant(
            "cancelled_task_fires",
            (
                (
                    "      setSlot(id, if (canCancel) { ...slot, active: false, flagged: true } else { ...slot, flagged: true }),",
                    "      setSlot(id, slot),",
                ),
            ),
            runs=("cancelScheduledTaskTest", "notExecuteTaskIfCancelledImmediatelyTest"),
        ),
        # Negative control 2: cancelling one of many identical tasks cancels all of them.
        Mutant(
            "cancel_one_cancels_all",
            (
                (
                    "      setSlot(id, if (canCancel) { ...slot, active: false, flagged: true } else { ...slot, flagged: true }),",
                    "      s1' = if (canCancel) { ...s1, active: false } else s1,\n"
                    "      s2' = if (canCancel) { ...s2, active: false } else s2,\n"
                    "      s3' = if (canCancel) { ...s3, active: false } else s3,",
                ),
            ),
            runs=("cancelOneOutOfManyScheduledTasksTest",),
        ),
        # A completed one-shot task is scheduled for the next advance.
        Mutant(
            "once_repeats",
            (
                (
                    "      { ...slot, active: false, slotRuns: slot.slotRuns + firesInWindow(slot, target) }",
                    "      { ...slot, nextDue: target + 5, slotRuns: slot.slotRuns + firesInWindow(slot, target) }",
                ),
            ),
            runs=("executeScheduledTaskOnlyOnceTest",),
        ),
        # Negative control 4: in-flight self-cancel still reschedules the repeating task.
        Mutant(
            "in_flight_cancel_reschedules",
            (
                (
                    "      setSlot(id, { ...slot, active: false, slotRuns: slot.slotRuns + 1 }),\n"
                    "      fired' = fired + 1,\n"
                    "      lastCancelResult' = true,\n"
                    "      inFlightCancelled' = inFlightCancelled + 1,",
                    "      setSlot(id, { ...slot, active: true, nextDue: target + 5, slotRuns: slot.slotRuns + 1 }),\n"
                    "      fired' = fired + 1,\n"
                    "      lastCancelResult' = true,\n"
                    "      inFlightCancelled' = inFlightCancelled + 1,",
                ),
            ),
            runs=("cancelInCallbackStopsRescheduleTest",),
        ),
        # #573: a trait task that returns RepeatControl::Stop is still rescheduled.
        Mutant(
            "stop_reschedules",
            (
                (
                    "      setSlot(id, { ...slot, active: false, slotRuns: slot.slotRuns + 1 }),\n"
                    "      fired' = fired + 1,\n"
                    "      schedulerAlive' = schedulerAlive,",
                    "      setSlot(id, { ...slot, active: true, nextDue: target + 5, slotRuns: slot.slotRuns + 1 }),\n"
                    "      fired' = fired + 1,\n"
                    "      schedulerAlive' = schedulerAlive,",
                ),
            ),
            runs=("stopInCallbackRetiresTaskTest",),
        ),
        # #573: cancel marks the handle only when it removed a registration.
        Mutant(
            "cancel_marks_only_success",
            (
                (
                    "      setSlot(id, if (canCancel) { ...slot, active: false, flagged: true } else { ...slot, flagged: true }),",
                    "      setSlot(id, if (canCancel) { ...slot, active: false, flagged: true } else slot),",
                ),
            ),
            runs=("cancelMarksHandleWhateverItReturnsTest",),
        ),
    ),
)
