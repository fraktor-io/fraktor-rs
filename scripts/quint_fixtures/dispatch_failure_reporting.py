"""The fixture of crates/actor/bundle/specs/interface/dispatch_failure_reporting_contract.qnt."""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

FIXTURE = actor_fixture(
    "dispatch_failure_reporting",
    runs=("nestedReportGoesToStandardOutTest", "panicReleasesTheGuardTest", "concurrentReportsKeepTheirOwnGuardTest"),
    fields=("log",),
    mutants=(
        # A guard shared by every context diverts a concurrent report too.
        Mutant(
            "shared_flag",
            (("if (reporting.contains(c)) all {", "if (reporting.size() > 0) all {"),),
            runs=("concurrentReportsKeepTheirOwnGuardTest",),
        ),
        # A guard left behind by a panicking subscriber diverts the next report.
        Mutant(
            "unwind_keeps_the_mark",
            (("reporting' = reporting.filter(o => o != c),", "reporting' = reporting,"),),
            runs=("panicReleasesTheGuardTest",),
        ),
    ),
)
