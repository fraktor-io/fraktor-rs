"""The fixture of crates/actor-typed/kernel/specs/interface/stash_buffer_lending_contract.qnt (#1312)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant


def number(value: object) -> object:
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    return value


def project(field: str, value: object) -> object:
    if isinstance(value, list):
        ids = [number(item) for item in value]
        return [item for item in ids if item != 0] if field == "entries" else ids
    return number(value)


FIXTURE = Fixture(
    spec="crates/actor-typed/kernel/specs/interface/stash_buffer_lending_contract.qnt",
    out="crates/actor-typed-testkit/bundle/tests/stash_buffer_lending_traces.json",
    runs=("takeLentHeadTest", "lendAgainTest", "nestedReadsTest", "clearWhileLentTest", "takeHeadWhileLaterLentTest"),
    fields=("entries", "loans", "delivered", "failures"),
    project=project,
    mutants=(
        # Taking a lent head removes it before it fails, so the message is
        # dropped when its read returns.
        Mutant(
            "takes_the_lent_head",
            (
                ("entries' = if (lent) entries else withoutHead,", "entries' = withoutHead,"),
                (
                    "    },\n    markedLent' = markedLent,\n    loans' = loans,",
                    "    },\n    markedLent' = markedLent.exclude(Set(entries[0])),\n    loans' = loans,",
                ),
            ),
            runs=("takeLentHeadTest",),
        ),
        # A read that does not mark the message lent, so the same message can
        # be read twice at once.
        Mutant(
            "reads_without_marking",
            (("markedLent' = if (blocked) markedLent else markedLent.union(Set(id)),", "markedLent' = markedLent,"),),
            runs=("lendAgainTest",),
        ),
        # Taking a lent head delivers it while the read still holds it.
        Mutant(
            "delivers_the_lent_head",
            (
                (
                    "entries' = if (lent) entries else withoutHead,\n"
                    "      delivered' = if (lent) delivered else delivered.append(id),\n"
                    "      failures' = if (lent) failures + 1 else failures,",
                    "entries' = withoutHead,\n      delivered' = delivered.append(id),\n      failures' = failures,",
                ),
                (
                    "    },\n    markedLent' = markedLent,\n    loans' = loans,",
                    "    },\n    markedLent' = markedLent.exclude(Set(entries[0])),\n    loans' = loans,",
                ),
            ),
            runs=("takeLentHeadTest",),
        ),
    ),
)
