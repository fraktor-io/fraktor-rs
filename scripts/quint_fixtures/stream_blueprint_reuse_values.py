# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/stream/kernel/specs/interface/blueprint_reuse_values_contract.qnt` (#107)."""

from quint_fixtures import Mutant, stream_fixture

FIXTURE = stream_fixture(
    "blueprint_reuse_values",
    runs=("discardedBranchTest", "runIsolationTest"),
    fields=("st",),
    mutants=(
        Mutant(
            name="branch_runs_root_only",
            edits=(("      sideRan: true,", "      sideRan: false,"),),
            runs=("discardedBranchTest",),
            violates=("discardedBranchRuns", "createDownstream"),
        ),
        Mutant(
            name="run_isolation_shared_slots",
            edits=(("      rootB: st.nextId,", "      rootB: st.rootA,"),),
            runs=("runIsolationTest",),
            violates=("distinctRoots", "materializeRunB"),
        ),
        Mutant(
            name="run_isolation_fixed_env",
            edits=(("      regEnvB: 2,", "      regEnvB: 1,"),),
            runs=("runIsolationTest",),
            violates=("registeredInOwnEnv", "materializeRunB"),
        ),
    ),
)
