"""The fixture of crates/actor-typed/kernel/specs/interface/stash_buffer_contract.qnt (#1200)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant


def project(_field: str, value: object) -> object:
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    if isinstance(value, list):
        return [project(_field, item) for item in value]
    return value


FIXTURE = Fixture(
    spec="crates/actor-typed/kernel/specs/interface/stash_buffer_contract.qnt",
    out="crates/actor-typed-testkit/bundle/tests/stash_buffer_traces.json",
    runs=(
        "stashWhileUnstashingTest",
        "unstashAtMostTest",
        "clearWhileUnstashingTest",
        "stashAfterClearInCallTest",
        "enforceCapacityTest",
        "processInOrderTest",
        "unstashSomeTest",
    ),
    fields=("buffer", "delivered", "overflows", "requested", "reactions"),
    project=project,
    mutants=(
        # A call that keeps taking while the buffer is not empty, so it also
        # takes what the behavior stashed during the call.
        Mutant(
            "takes_what_it_stashed",
            (
                (
                    "val start = { store: current, delivered: delivered, remaining: count, taken: 0 }",
                    "val start = { store: current, delivered: delivered, remaining: MaxSteps, taken: 0 }",
                ),
                (
                    "val callStart = { store: current, delivered: delivered, remaining: count, taken: 0 }",
                    "val callStart = { store: current, delivered: delivered, remaining: MaxSteps, taken: 0 }",
                ),
            ),
            runs=("stashWhileUnstashingTest",),
        ),
        # A clear during a call that does not stop the call from taking the
        # messages that were cleared.
        Mutant(
            "clear_misses_the_call",
            (
                (
                    'else if (reaction == "clear" or reaction == "clearThenStash") empty(store)',
                    'else if (reaction == "clear" or reaction == "clearThenStash") { ...empty(store), buffer: store.buffer }',
                ),
            ),
            runs=("clearWhileUnstashingTest", "stashAfterClearInCallTest"),
        ),
        # A full buffer that drops the message without an overflow (#1805).
        Mutant(
            "drops_the_overflow",
            (
                (
                    "{ ...store, overflows: store.overflows + 1, nextId: store.nextId + 1 }",
                    "{ ...store, nextId: store.nextId + 1 }",
                ),
            ),
            runs=("enforceCapacityTest",),
        ),
        Mutant(
            "replaces_the_oldest_on_overflow",
            (
                (
                    "{ ...store, overflows: store.overflows + 1, nextId: store.nextId + 1 }",
                    "{ ...store, buffer: store.buffer.tail().append(store.nextId), "
                    "overflows: store.overflows + 1, nextId: store.nextId + 1 }",
                ),
            ),
            runs=("enforceCapacityTest",),
            violates=("overflowPreservesContents", "stash"),
        ),
        # A call that takes a message without delivering it (#1805).
        Mutant(
            "loses_what_it_takes",
            (("delivered: call.delivered.append(first),", "delivered: call.delivered,"),),
            runs=("unstashSomeTest",),
        ),
        # A call that delivers the next message instead of the head (#1805).
        Mutant(
            "delivers_the_next",
            (
                (
                    "delivered: call.delivered.append(first),",
                    "delivered: call.delivered.append(if (call.store.buffer.length() > 1) call.store.buffer[1] else first),",
                ),
            ),
            runs=("unstashSomeTest",),
        ),
    ),
)
