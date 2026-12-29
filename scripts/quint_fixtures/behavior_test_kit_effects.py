"""The fixture of crates/actor-typed-testkit/bundle/specs/interface/behavior_test_kit_effects_contract.qnt (#1301)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant, project_stream_value

FIXTURE = Fixture(
    spec="crates/actor-typed-testkit/bundle/specs/interface/behavior_test_kit_effects_contract.qnt",
    out="crates/actor-typed-testkit/bundle/tests/behavior_test_kit_effects_traces.json",
    runs=("childEffectsTest", "receiveTimeoutAndScheduleTest", "timerRestartAndCancelTest", "cancelAllTimersTest"),
    fields=("emitted", "lastKind", "lastName", "overriding"),
    project=project_stream_value,
    mutants=(
        # Cancelling a key that is not active records a TimerCancelled.
        Mutant(
            "cancel_inactive_records",
            (
                ("    emitted' = if (timers.contains(key)) 1 else 0,", "    emitted' = 1,"),
                (
                    '    lastKind\' = if (timers.contains(key)) "TimerCancelled" else "none",',
                    '    lastKind\' = "TimerCancelled",',
                ),
                ('    lastName\' = if (timers.contains(key)) key else "",', "    lastName' = key,"),
            ),
            runs=("timerRestartAndCancelTest",),
        ),
        # A restarted timer does not say that it overrides the active one.
        Mutant(
            "restart_not_overriding",
            (
                (
                    'record("TimerScheduled", key, timers.contains(key), children, timers.union(Set(key)))',
                    'record("TimerScheduled", key, false, children, timers.union(Set(key)))',
                ),
            ),
            runs=("timerRestartAndCancelTest",),
        ),
        # cancelAll records one TimerCancelled however many keys are active.
        Mutant(
            "cancel_all_records_one",
            (("    emitted' = timers.size(),", "    emitted' = if (timers.size() > 0) 1 else 0,"),),
            runs=("cancelAllTimersTest",),
        ),
    ),
)
