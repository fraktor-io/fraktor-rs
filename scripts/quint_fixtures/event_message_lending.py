"""The fixture of crates/actor-typed/kernel/specs/impl/event_message_lending_impl.qnt (#2476)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant


def number(value: object) -> int:
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    if isinstance(value, bool):
        return int(value)
    return int(value)  # type: ignore[arg-type]


def by_key(value: object) -> list[int]:
    entries = sorted((number(key), number(item)) for key, item in value["#map"])  # type: ignore[index]
    return [item for _, item in entries]


def project(field: str, value: object) -> object:
    if field == "empty":
        return number(value)
    if field == "holder":
        # The replay sees whether an envelope is lent out, not by whom.
        return [int(holder != 0) for holder in by_key(value)]
    return by_key(value)


FIXTURE = Fixture(
    spec="crates/actor-typed/kernel/specs/impl/event_message_lending_impl.qnt",
    out="crates/actor-typed/kernel/tests/event_message_lending_traces.json",
    runs=(
        "secondReaderWaitsTest",
        "secondReaderStartsTest",
        "readerPanicsTest",
        "readerPanicsAloneTest",
        "otherTypeWhileLentTest",
        "comparisonPanicsTest",
        "comparisonPanicsAloneTest",
        "emptyEnvelopeTest",
        "crossedComparisonsTest",
        "crossedComparisonsFinishTest",
    ),
    fields=("empty", "holder", "phase", "held"),
    project=project,
    mutants=(
        # Before #2476: a reader that finds the message lent out reads nothing.
        Mutant(
            "reads_nothing_while_lent",
            (
                (
                    "else if (holder.get(0) == Nobody) Reading else Waiting",
                    "else if (holder.get(0) == Nobody) Reading else ReadNone",
                ),
            ),
            runs=("secondReaderStartsTest",),
            violates=("readsWhileLent", "start"),
        ),
        # A reader whose closure panics keeps the message out of the envelope.
        Mutant(
            "keeps_the_message_on_panic",
            (
                (
                    "    phase' = phase.set(r, Aborted),\n    holder' = holder.set(0, Nobody),",
                    "    phase' = phase.set(r, Aborted),\n    holder' = holder,",
                ),
            ),
            runs=("readerPanicsAloneTest",),
            violates=("readerHoldsWhileReading", "abort"),
        ),
        # A reader that asks for another type waits for the lent message
        # instead of reading nothing.
        Mutant(
            "waits_for_another_type",
            (
                (
                    "    phase' = phase.set(r, OtherType),",
                    "    phase' = phase.set(r, if (holder.get(0) == Nobody) OtherType else Waiting),",
                ),
            ),
            runs=("otherTypeWhileLentTest",),
        ),
        # A comparison whose `PartialEq` panics puts only one envelope back.
        Mutant(
            "returns_one_on_compare_panic",
            (
                (
                    "    holder' = Envelopes.mapBy(e => if (holder.get(e) == c) Nobody else holder.get(e)),\n    held' = held.set(c, CompareAborted),",
                    "    holder' = Envelopes.mapBy(e => if (holder.get(e) == c and e != lendOrder(c)[0]) Nobody else holder.get(e)),\n    held' = held.set(c, CompareAborted),",
                ),
            ),
            runs=("comparisonPanicsAloneTest",),
            violates=("doneComparisonHoldsNothing", "compareAbort"),
        ),
        # A comparison that lends its own envelope first, so `1 == 0` takes
        # envelope 1 while it waits for envelope 0.
        Mutant(
            "lends_self_first",
            (
                (
                    "if (selfOf(c) < otherOf(c)) [selfOf(c), otherOf(c)] else [otherOf(c), selfOf(c)]",
                    "[selfOf(c), otherOf(c)]",
                ),
            ),
            runs=("crossedComparisonsTest",),
            violates=("noCrossedComparisons", "lendNext"),
        ),
    ),
)
