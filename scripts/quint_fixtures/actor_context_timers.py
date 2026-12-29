"""The fixture of crates/actor-typed/kernel/specs/interface/actor_context_timers_contract.qnt (#1335, #1989)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant


def project(_field: str, value: object) -> object:
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    if isinstance(value, list):
        return [project(_field, item) for item in value]
    return value


FIXTURE = Fixture(
    spec="crates/actor-typed/kernel/specs/interface/actor_context_timers_contract.qnt",
    out="crates/actor-testkit-typed/bundle/tests/actor_context_timers_traces.json",
    runs=(
        "singleTimerDeactivatesOnSendTest",
        "periodicTimerStaysActiveAndOverridesTest",
        "cancelInactiveIsNoopTest",
        "cancelAllAndScheduleOnceTest",
        "timersCarryOverTheTakeOverTest",
    ),
    fields=("phase", "k1Mode", "k2Mode", "activeCount", "deliveredCount", "effects", "lastKey", "lastMode"),
    project=project,
    mutants=(
        # A broken sendTimer that leaves a SingleMode timer active after firing.
        Mutant(
            "single_timer_stays_active",
            (("val deactivates = m == 1", "val deactivates = false"),),
            runs=("singleTimerDeactivatesOnSendTest",),
        ),
        # A broken cancelTimer that emits TimerCancelled even when inactive.
        Mutant(
            "cancel_inactive_emits_effect",
            (
                (
                    'effects\' = if (wasActive) effects.append(if (key == "k1") "TimerCancelled:k1" else "TimerCancelled:k2") else effects,',
                    'effects\' = effects.append(if (key == "k1") "TimerCancelled:k1" else "TimerCancelled:k2"),',
                ),
            ),
            runs=("cancelInactiveIsNoopTest",),
            violates=("effectsCountMatchesOperations", "cancelTimer"),
        ),
        # A broken takeOver that hands the test kit an empty active timer table
        # (#1989: `into_typed` reset the child's active timers).
        Mutant(
            "take_over_resets_active_timers",
            (
                (
                    "    phase' = 1,\n    k1Live' = k1Live,\n    k2Live' = k2Live,\n    k1Mode' = k1Mode,\n    k2Mode' = k2Mode,\n    activeCount' = activeCount,",
                    "    phase' = 1,\n    k1Live' = k1Live,\n    k2Live' = k2Live,\n    k1Mode' = 0,\n    k2Mode' = 0,\n    activeCount' = 0,",
                ),
            ),
            runs=("timersCarryOverTheTakeOverTest",),
            violates=("activeTableKeepsLiveTimers", "takeOver"),
        ),
        # A broken record that loses what the scheduler taken at the start
        # records after the take-over (#1989: `into_typed` moved the records
        # into a new queue the scheduler did not know).
        Mutant(
            "start_scheduler_loses_records_after_take_over",
            (
                (
                    "      effects' = effects.append(schedTag(key, mode, wasActive)),",
                    "      effects' = if (phase == 1) effects else effects.append(schedTag(key, mode, wasActive)),",
                ),
            ),
            runs=("timersCarryOverTheTakeOverTest",),
            violates=("effectsCountMatchesOperations", "startTimer"),
        ),
    ),
)
