"""The fixture of tools/xtask/specs/forward_trace.qnt (#1002)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant

FIXTURE = Fixture(
    spec="tools/xtask/specs/forward_trace.qnt",
    out="tools/xtask/tests/forward_trace_traces.json",
    runs=("emptyAndCleanTest", "statusRulesTest", "linkRulesTest", "refRulesTest"),
    fields=("featureTags", "links", "violations", "passes"),
    mutants=(
        # Accepting reverse-draft in forward specs breaks reverseDraftRejected.
        Mutant(
            "reverse_draft_allowed",
            (
                (
                    'else if (tags[0] == "reverse-draft") "status-reverse-draft"',
                    'else if (tags[0] == "reverse-draft") ""',
                ),
            ),
            runs=("statusRulesTest",),
            violates=("reverseDraftRejected", "setFeature"),
        ),
        # Accepting unpinned upstream references breaks refsWellFormed.
        Mutant(
            "unpinned_ref_allowed",
            (('else if (r == REF_UNPINNED) "ref-unpinned"', 'else if (r == REF_UNPINNED) ""'),),
            runs=("refRulesTest",),
            violates=("refsWellFormed", "setLinks"),
        ),
    ),
)
