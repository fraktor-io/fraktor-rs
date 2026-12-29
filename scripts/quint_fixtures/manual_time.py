"""The fixture of crates/actor-typed-testkit/bundle/specs/interface/manual_time_contract.qnt (#574)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant, project_stream_value

FIXTURE = Fixture(
    spec="crates/actor-typed-testkit/bundle/specs/interface/manual_time_contract.qnt",
    out="crates/actor-typed-testkit/bundle/tests/manual_time_traces.json",
    runs=(
        "nonRepeatedTicksTest",
        "repeatedTicksTest",
        "delayedMessageIsDetectedTest",
        "timePassesFromActorTest",
        "selfPingUntilStopTest",
    ),
    fields=("delivered", "lastNoMessage", "pingPending", "stopQueued"),
    project=project_stream_value,
    mutants=(
        Mutant(
            "deadline_left_due",
            (("deadline' = (if (fires > 0)", "deadline' = (if (checksNoMessage) target else if (fires > 0)"),),
            runs=("repeatedTicksTest",),
            violates=("firingsNotAhead", "expectNoMessageFor"),
        ),
        Mutant(
            "pending_delivers",
            (("spawned' = true,\n    delivered' = delivered,", "spawned' = true,\n    delivered' = 1,"),),
            runs=("nonRepeatedTicksTest",),
            violates=("pendingRegistersNothing", "spawnTicker"),
        ),
        Mutant(
            "single_fires_twice",
            (
                (
                    "(if (pingPending) 0 else fires)",
                    "(if (pingPending) 0 else if (checksNoMessage) 2 * fires else fires)",
                ),
            ),
            runs=("delayedMessageIsDetectedTest",),
            violates=("singleFiresOnce", "expectNoMessageFor"),
        ),
        # The clock moves before the waiting start is delivered, so the timer
        # is registered after the advance it should have fired in.
        Mutant(
            "advance_before_drain",
            (
                (
                    "    val due = if (pending) now + delay else deadline",
                    "    val due = if (pending) now + amount + delay else deadline",
                ),
            ),
            runs=("nonRepeatedTicksTest", "repeatedTicksTest", "selfPingUntilStopTest"),
        ),
        # expectNoMessageFor checks the probe before the tick the advance
        # enqueued is delivered.
        Mutant(
            "checks_before_delivery",
            (
                (
                    "      lastNoMessage' = (if (checksNoMessage) fires == 0 else lastNoMessage),",
                    "      lastNoMessage' = (if (checksNoMessage) true else lastNoMessage),",
                ),
            ),
            runs=("delayedMessageIsDetectedTest",),
        ),
    ),
)
