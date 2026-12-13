"""The fixture of crates/fraktor-testkit-typed/specs/failure_description.qnt (#1796)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant

FIXTURE = Fixture(
    spec="crates/fraktor-testkit-typed/specs/failure_description.qnt",
    out="crates/fraktor-testkit-typed/tests/failure_description_traces.json",
    runs=("testExceptionTest", "unlistedTest", "setupListsTest"),
    fields=("setupLists", "kinds", "described"),
    mutants=(
        # Before #1796: the kit's system was built without a setup, so it
        # listed no type, and a TestException kept no text.
        Mutant(
            "kit_lists_no_test_exception",
            (
                (
                    'kind == "text" or kind == "boxedError" or kind == "testException" or (kind == "listed" and lists)',
                    'kind == "text" or kind == "boxedError" or (kind == "listed" and lists)',
                ),
            ),
            runs=("testExceptionTest",),
        ),
    ),
)
