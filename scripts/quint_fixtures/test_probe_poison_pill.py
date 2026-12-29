"""The fixture of crates/actor-testkit/bundle/specs/interface/test_probe_poison_pill_contract.qnt (#1166, #1191)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant


def project(_field: str, value: object) -> object:
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    return value


FIXTURE = Fixture(
    spec="crates/actor-testkit/bundle/specs/interface/test_probe_poison_pill_contract.qnt",
    out="crates/actor-testkit/bundle/tests/test_probe_poison_pill_traces.json",
    runs=(
        "poisonPillStopsTheWatchedProbeTest",
        "poisonPillStopsAnUnwatchedProbeTest",
        "poisonPillFromAnotherThreadStopsTheWatchedProbeTest",
    ),
    fields=("running", "watched", "queued", "pillQueued", "terminated", "senderFailed"),
    project=project,
    mutants=(
        # The behavior before #1166: the pill is queued as a message and the probe keeps running.
        Mutant(
            "pill_is_a_message",
            (
                ("running' = false,", "running' = running,"),
                ("terminated' = if (running and watched) terminated + 1 else terminated,", "terminated' = terminated,"),
                ("pillQueued' = pillQueued,\n", "pillQueued' = (pillQueued or running),\n"),
            ),
            runs=("poisonPillStopsTheWatchedProbeTest", "poisonPillStopsAnUnwatchedProbeTest"),
        ),
        # The behavior before #1191: a sender that does not drive the system enters it while
        # another thread drives it, fails, and leaves the probe running.
        Mutant(
            "sender_enters_the_system",
            (
                (
                    "action sendPoisonPillFromAnotherThread = all { stopByPill, senderFailed' = senderFailed }",
                    "action sendPoisonPillFromAnotherThread = all {\n"
                    "    pills < 2,\n"
                    "    pills' = pills + 1,\n"
                    "    senderFailed' = true,\n"
                    "    running' = running, watched' = watched, queued' = queued, pillQueued' = pillQueued,\n"
                    "    terminated' = terminated,\n"
                    "  }",
                ),
            ),
            runs=("poisonPillFromAnotherThreadStopsTheWatchedProbeTest",),
        ),
    ),
)
