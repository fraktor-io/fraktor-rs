"""The fixture of crates/actor-typed-testkit/bundle/specs/interface/logging_test_kit_contract.qnt (#1395)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant


def number(value: object) -> object:
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    return value


def project(field: str, value: object) -> object:
    # A map becomes its entries, sorted by key.
    entries = [[number(key), number(item)] for key, item in value["#map"]]
    return sorted(entries, key=lambda entry: entry[0])


FIXTURE = Fixture(
    spec="crates/actor-typed-testkit/bundle/specs/interface/logging_test_kit_contract.qnt",
    out="crates/actor-typed-testkit/bundle/tests/logging_test_kit_traces.json",
    runs=(
        "defaultOnceTest",
        "missingTest",
        "excessTest",
        "noCheckExcessTest",
        "zeroOccurrencesTest",
        "nestedSameLoggerTest",
        "nestedLoggersTest",
        "otherLoggerTest",
        "removedFilterTest",
        "typeFilterCountsDirectFailureTest",
        "typeFilterSkipsWrappedFailureTest",
        "typeAndMessageFiltersTest",
    ),
    fields=("counted", "verdicts"),
    project=project,
    mutants=(
        # Every filter that accepts an event counts it, as if the appender
        # did not stop at its first match.
        Mutant(
            "counts_every_filter",
            (
                (
                    'counted\' = offer(filters, counted, source, hit, "none"),',
                    "counted' = filters.foldl(counted, (counts, armedFilter) =>\n"
                    '      if (hit and not(armedFilter.byType) and (armedFilter.logger == "" or armedFilter.logger == source))\n'
                    "        countOne(counts, armedFilter.id) else counts),",
                ),
            ),
            runs=("nestedSameLoggerTest",),
        ),
        # An excess event does not fail the expect.
        Mutant(
            "ignores_excess",
            (('else if (armedFilter.checkExcess) "excess"\n    else "ok"', 'else "ok"'),),
            runs=("excessTest",),
        ),
        # The filter of a finished expect stays armed and counts later events.
        Mutant(
            "keeps_finished_filters",
            (("filters' = filters.slice(1, filters.length()),", "filters' = filters,"),),
            runs=("removedFilterTest",),
        ),
        # A type filter accepts a failure wrapped in ActorInitializationException
        # by the type of the failure it wraps (#1397).
        Mutant(
            "type_filter_matches_wrapped",
            (
                (
                    'pure def typeFilterAccepts(cause: str): bool = cause == "direct"',
                    'pure def typeFilterAccepts(cause: str): bool = cause != "none"',
                ),
            ),
            runs=("typeFilterSkipsWrappedFailureTest",),
            violates=("typeFilterSkipsWrapped", "publishFailure"),
        ),
    ),
)
