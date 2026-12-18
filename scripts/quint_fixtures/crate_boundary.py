"""The fixture of tools/xtask/specs/crate_boundary.qnt (#1000)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant

FIXTURE = Fixture(
    spec="tools/xtask/specs/crate_boundary.qnt",
    out="tools/xtask/tests/crate_boundary_traces.json",
    runs=("cleanTest", "outboundTest", "externalTest", "inboundTest", "facadeTest"),
    fields=("edges", "violations", "passes"),
    mutants=(
        # A facade that may take config in any table: its optional build dependency passes.
        Mutant(
            "facade_any_kind",
            (('(if (e.kind == "normal" and e.optional) "allowed"', '(if (e.optional) "allowed"'),),
            runs=("facadeTest",),
            violates=("facadeOptionalOnly", "step"),
        ),
        # A config crate that may take crates from outside the workspace.
        Mutant(
            "external_allowed",
            (('else if (not(e.path)) "external-crate" else', 'else if (not(e.path)) "allowed" else'),),
            runs=("externalTest",),
            violates=("externalCratesRejected", "step"),
        ),
    ),
)
