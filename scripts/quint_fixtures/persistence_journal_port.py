# SPDX-License-Identifier: Apache-2.0
"""Journal operations observed through typed calls and registry lookup."""

from quint_fixtures import Fixture, Mutant, project_stream_value

FIXTURE = Fixture(
    spec="crates/fraktor-persistence-port/specs/persistence_journal_port.qnt",
    out="crates/fraktor-persistence-kernel/tests/persistence_journal_port_traces.json",
    runs=("writeTest", "metadataTest", "pagesTest", "zeroTest", "emptyFailureTest", "prefixTest"),
    fields=("offset", "limit", "fault", "rawRows", "prefix", "batchResults", "status"),
    project=project_stream_value,
    mutants=(
        Mutant(
            "BugLostPrefix",
            (("else page(start, after)", "else []"),),
            ("prefixTest",),
            violates=("preservesPrefix", "read"),
        ),
        Mutant(
            "BugSkippedTie",
            (("page(start, count) else []", "page(if (start == 2) 3 else start, count) else []"),),
            ("pagesTest",),
            violates=("preservesTie", "read"),
        ),
        Mutant(
            "BugLostRejection",
            (("""batchResults' = ["ok", "rejected", "ok", "ok"]""", """batchResults' = ["ok", "ok", "ok"]"""),),
            ("writeTest",),
            violates=("orderedDecisions", "write"),
        ),
    ),
)
