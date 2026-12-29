"""Traces for typed IgnoreActorRef singleton, tell, ask, watch, and classic round-trip."""

from quint_fixtures import Fixture, Mutant


def project(field: str, value: object) -> object:
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    return value


FIXTURE = Fixture(
    spec="crates/actor-typed/kernel/specs/interface/typed_actor_ref_ignore_contract.qnt",
    out="crates/actor-testkit-typed/bundle/tests/typed_actor_ref_ignore_traces.json",
    fields=(
        "singletonCount",
        "counter",
        "probeReceived",
        "deadLetters",
        "askTimedOut",
        "watcherWatching",
        "watcherAlive",
        "watcherTerminatedSignals",
        "watcherForwarded",
        "roundTripped",
    ),
    project=project,
    runs=("ignoreMessagesTest", "askTimeoutTest", "watchAndForwardTest", "singletonAndRoundTripTest"),
    mutants=(
        Mutant(
            "fresh_instance_per_call",
            (
                (
                    "action acquireOtherType = acquireOtherTypeAs(false)",
                    "action acquireOtherType = acquireOtherTypeAs(true)",
                ),
            ),
            ("singletonAndRoundTripTest",),
        ),
        Mutant(
            "tell_to_dead_letters",
            (("action tellToIgnore = tellToIgnoreAs(false)", "action tellToIgnore = tellToIgnoreAs(true)"),),
            ("ignoreMessagesTest",),
        ),
        Mutant(
            "watch_emits_terminated",
            (("action watchIgnore = watchIgnoreAs(false)", "action watchIgnore = watchIgnoreAs(true)"),),
            ("watchAndForwardTest",),
        ),
    ),
)
