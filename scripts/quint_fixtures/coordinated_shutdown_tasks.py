"""The fixture of crates/actor/bundle/specs/interface/coordinated_shutdown_tasks_contract.qnt (#727, #1229).

Every run of the spec. Each mutant breaks one invariant and keeps one run whose
steps stay enabled: its run ends at the step that tells the mutant from the spec.
"""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

RUNS = (
    "runOrderedPhasesTest",
    "cancelShutdownTasksTest",
    "cancelAcrossThreadsBeforePhaseOpensTest",
    "cancelAcrossThreadsAfterPhaseOpensTest",
    "registerAndCancelWhileRunningTest",
    "runFromPhaseOnceTest",
    "startFromUnknownPhaseTest",
    "continueAfterTimeoutOrFailureTest",
    "abortAtDeadlineTest",
    "abortOnFailureTest",
    "lateStartTimesOutTest",
    "skipDisabledPhaseTest",
    "wakeQueuesWithoutPollingTest",
)

# The part of the state the replay compares; the rest is the phase bookkeeping.
OBSERVED = ("tasks", "reason", "active", "result", "cancelled", "now")

FIXTURE = actor_fixture(
    "coordinated_shutdown_tasks",
    runs=RUNS,
    fields=("state",),
    project=lambda field, value: {key: value[key] for key in OBSERVED},
    mutants=(
        # cancelIsFinal: a phase that opens also starts its cancelled tasks.
        Mutant(
            "cancelled_task_runs",
            (
                (
                    "ids.filter(id => phaseOf(id) == phase and acc.tasks.get(id).status == Pending)",
                    "ids.filter(id => phaseOf(id) == phase and acc.tasks.get(id).status != Unregistered\n"
                    "          and acc.tasks.get(id).status != Running)",
                ),
                (
                    ".then(start(1, 1)).then(drive).expect(state.tasks.get(1).status == Running and state.tasks.get(2).status == Cancelled)\n"
                    "      .then(complete(1, true)).then(drive).expect(state.result == Done and invariant)",
                    ".then(start(1, 1)).then(drive)",
                ),
                (
                    ".then(drive).expect(state.active == 1 and executionCount(state.tasks.get(1)) == 1 and executionCount(state.tasks.get(2)) == 0 and invariant)\n"
                    "      .then(complete(1, true)).then(drive).expect(state.result == Done and invariant)",
                    ".then(drive)",
                ),
            ),
            ("cancelShutdownTasksTest", "cancelAcrossThreadsBeforePhaseOpensTest"),
            violates=("cancelIsFinal", "drive"),
        ),
        Mutant(
            "cancel_reports_success_after_start",
            (
                ("cancelled: wins,", "cancelled: true,"),
                (
                    ".then(cancelAcrossThreads(2)).expect(not(state.cancelled) and state.tasks.get(2).status == Running and invariant)\n"
                    "      .then(complete(1, true)).then(drive).expect(state.active == 1 and invariant)\n"
                    "      .then(complete(2, true)).then(drive).expect(state.result == Done and invariant)",
                    ".then(cancelAcrossThreads(2))",
                ),
            ),
            ("cancelAcrossThreadsAfterPhaseOpensTest",),
            violates=("cancelReportsTheWinner", "cancelAcrossThreads"),
        ),
        Mutant(
            "task_runs_twice",
            (
                (
                    "{ ...acc.tasks.get(id), status: Running }",
                    "{ ...acc.tasks.get(id), status: if (id == 2) RanTwice else Running }",
                ),
                (
                    ".then(drive).expect(state.active == 1 and executionCount(state.tasks.get(2)) == 1 and invariant)\n"
                    "      .then(cancelAcrossThreads(2)).expect(not(state.cancelled) and state.tasks.get(2).status == Running and invariant)\n"
                    "      .then(complete(1, true)).then(drive).expect(state.active == 1 and invariant)\n"
                    "      .then(complete(2, true)).then(drive).expect(state.result == Done and invariant)",
                    ".then(drive)",
                ),
            ),
            ("cancelAcrossThreadsAfterPhaseOpensTest",),
            violates=("taskExecutesAtMostOnce", "drive"),
        ),
        # runsOnlyWhenItsPhaseOpens: a task added to the running phase joins it.
        Mutant(
            "late_registration_joins_phase",
            (
                (
                    "transition({ ...state, tasks: state.tasks.set(id, { status: Pending, outcome: Incomplete }) }),",
                    "transition(if (phaseOf(id) == state.active)\n"
                    "      { ...state, batch: state.batch.union(Set(id)), tasks: state.tasks.set(id, { status: Running, outcome: Incomplete }) }\n"
                    "    else { ...state, tasks: state.tasks.set(id, { status: Pending, outcome: Incomplete }) }),",
                ),
                (
                    ".then(register(3)).then(register(2))\n"
                    "      .then(cancel(4)).expect(state.cancelled and state.active == 1)\n"
                    "      .then(complete(1, true)).then(drive).expect(state.active == 2 and state.batch == Set(3))\n"
                    "      .then(register(5)).expect(state.tasks.get(5).status == Pending)\n"
                    "      .then(complete(3, true)).then(drive)\n"
                    "      .then(complete(5, true)).then(drive).expect(state.result == Done and state.tasks.get(2).status == Pending and invariant)",
                    ".then(register(3)).then(register(2))",
                ),
            ),
            ("registerAndCancelWhileRunningTest",),
            violates=("runsOnlyWhenItsPhaseOpens", "register"),
        ),
        # phaseEndsWhenSettled: a phase that does not recover goes on at its deadline.
        Mutant(
            "timeout_ignores_recover",
            (
                (
                    "if (recovers(polled, active)) openPhases(closePhase(polled))",
                    "if (true) openPhases(closePhase(polled))",
                ),
                (
                    ".then(tick).then(tick).then(drive).expect(state.result == TimedOut and state.tasks.get(5).status == Pending)\n"
                    "      .then(complete(3, true)).then(drive).expect(state.result == TimedOut and invariant)",
                    ".then(tick).then(tick).then(drive)",
                ),
            ),
            ("abortAtDeadlineTest",),
            violates=("phaseEndsWhenSettled", "drive"),
        ),
        # phaseEndsWhenSettled: the next phase opens when the first task of a phase completes.
        Mutant(
            "next_phase_after_first_completion",
            (
                (
                    "and polled.batch.forall(id => polled.tasks.get(id).outcome != Incomplete)",
                    "and polled.batch.exists(id => polled.tasks.get(id).outcome != Incomplete)",
                ),
                (
                    ".then(complete(3, true)).then(drive).expect(state.active == 2 and state.tasks.get(5).status == Pending)\n"
                    "      .then(complete(4, true)).then(drive).expect(state.active == 3)\n"
                    "      .then(complete(5, true)).then(drive).expect(state.result == Done and invariant)",
                    ".then(complete(3, true)).then(drive)",
                ),
            ),
            ("runOrderedPhasesTest",),
            violates=("phaseEndsWhenSettled", "drive"),
        ),
        # reasonIsKept: a second run while the first is open starts over with its reason.
        Mutant(
            "second_run_restarts",
            (
                ("transition(if (state.reason != 0) state", "transition(if (state.result != Open) state"),
                (
                    ".then(start(1, 1)).expect(state.reason == 2 and state.active == 2)\n"
                    "      .then(complete(3, true)).then(drive)\n"
                    "      .then(complete(5, true)).then(drive).expect(state.result == Done and state.reason == 2 and invariant)\n"
                    "      .then(start(1, 1)).expect(state.result == Done and state.tasks.get(1).status == Pending)",
                    ".then(start(1, 1))",
                ),
            ),
            ("runFromPhaseOnceTest",),
            violates=("reasonIsKept", "start"),
        ),
        # wakeDoesNotPoll (#1229): waking a task polls and advances the phase inline.
        Mutant(
            "wake_polls_inline",
            (
                (
                    "transitionComplete({\n"
                    "        ...state,\n"
                    "        pendingOutcomes: state.pendingOutcomes.set(id, if (succeeded) Succeeded else Failed),\n"
                    "      }),",
                    "transitionComplete({\n"
                    "        val recorded = { ...state, tasks: state.tasks.set(id, { ...task, outcome: if (succeeded) Succeeded else Failed }) }\n"
                    "        val counts = state.result == Open and state.active == phaseOf(id) and state.batch.contains(id)\n"
                    "        val settled = recorded.batch.forall(other => recorded.tasks.get(other).outcome != Incomplete)\n"
                    "        if (not(counts)) recorded\n"
                    "        else if (not(succeeded) and not(recovers(state, state.active))) { ...closePhase(recorded), result: TaskFailed }\n"
                    "        else if (settled) openPhases(closePhase(recorded))\n"
                    "        else recorded\n"
                    "      }),",
                ),
                (
                    ".then(complete(1, true))\n"
                    "      .expect(state.tasks.get(1).outcome == Incomplete and state.active == 1 and state.tasks.get(3).status == Pending and invariant)\n"
                    "      .then(drive)\n"
                    "      .expect(state.tasks.get(1).outcome == Succeeded and state.active == 2 and state.tasks.get(3).status == Running and invariant)\n"
                    "      .then(complete(3, true))\n"
                    "      .expect(state.tasks.get(3).outcome == Incomplete and state.result == Open and invariant)\n"
                    "      .then(drive).expect(state.result == Done and invariant)",
                    ".then(complete(1, true))",
                ),
            ),
            ("wakeQueuesWithoutPollingTest",),
            violates=("wakeDoesNotPoll", "complete"),
        ),
    ),
)
