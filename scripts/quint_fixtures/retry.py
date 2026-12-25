"""The fixture of crates/actor/bundle/specs/interface/retry_contract.qnt (#1159).

Every run of the spec. Each mutant breaks one invariant and keeps one run
whose steps stay enabled: its run ends at the step that tells the mutant from
the spec.
"""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

RUNS = (
    "retryWaitsUntilDeadlineTest",
    "lastFailureAtExhaustionTest",
    "zeroBudgetTest",
    "cancelBeforeFirstPollTest",
    "cancelAttemptTest",
    "cancelWaitTest",
)

FIXTURE = actor_fixture(
    "retry",
    runs=RUNS,
    fields=("state",),
    mutants=(
        # withinBudget: a rejected attempt waits for one more attempt than the budget allows.
        Mutant(
            "one_attempt_too_many",
            (
                (
                    "if (result < 0 and number <= s.additionalAttempts)",
                    "if (result < 0 and number <= s.additionalAttempts + 1)",
                ),
                (
                    "initWith(0).then(start).then(reject)\n"
                    "      .expect(state.phase == Completed(-1) and state.waits == List())\n"
                    "      .then(step).fail()",
                    "initWith(0).then(start).then(reject)",
                ),
            ),
            ("zeroBudgetTest",),
        ),
        # noEarlyRetries: the next attempt starts one tick before the deadline.
        Mutant(
            "retry_before_the_deadline",
            (
                ("if (now == wait.deadline)", "if (now + 1 == wait.deadline)"),
                (
                    ".then(tick).expect(waiting and state.startedAt == List(0))\n"
                    "      .then(tick).expect(startedAfterWait and state.startedAt == List(0, 2))\n"
                    "      .then(accept).expect(state.phase == Completed(2))\n"
                    "      .then(step).fail()",
                    ".then(tick)",
                ),
            ),
            ("retryWaitsUntilDeadlineTest",),
        ),
        # Dropping the future while it waits leaves it waiting.
        Mutant(
            "cancel_keeps_waiting",
            (
                (
                    "state' = { ...state, phase: Dropped },",
                    "state' = if (state.phase == Waiting) state else { ...state, phase: Dropped },",
                ),
                (
                    "initWith(2).then(start).then(reject).then(tick).then(cancel)\n"
                    "      .expect(dropped and state.startedAt == List(0))\n"
                    "      .then(step).fail()",
                    "initWith(2).then(start).then(reject).then(tick).then(cancel)",
                ),
            ),
            ("cancelWaitTest",),
        ),
    ),
)
