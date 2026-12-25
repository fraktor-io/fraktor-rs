# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/stream/kernel/specs/interface/blueprint_reuse_runs_contract.qnt` (#107)."""

from quint_fixtures import Mutant, stream_fixture

FIXTURE = stream_fixture(
    "blueprint_reuse_runs",
    runs=(
        "twoThrottleRunsIndependentTest",
        "sharedUserFnCountsAcrossRunsTest",
        "sharedKillSwitchUnstartedAndStartedTest",
    ),
    fields=("st",),
    mutants=(
        Mutant(
            name="shared_logic_state",
            edits=(("    st' = { ...st, run1Done: true, out1: 1 },", "    st' = { ...st, run1Done: true, out1: 0 },"),),
            runs=("twoThrottleRunsIndependentTest",),
            violates=("independentThrottleRuns", "throttleRun1Emit"),
        ),
        Mutant(
            name="copied_user_fn",
            edits=(
                (
                    "    st' = { ...st, fnCalls: st.fnCalls + 1, val1: st.fnCalls + 1 },",
                    "    st' = { ...st, fnCalls: st.fnCalls + 1, val1: 1 },",
                ),
            ),
            runs=("sharedUserFnCountsAcrossRunsTest",),
            violates=("sharedUserFnMonotonic", "sharedFnRun1"),
        ),
        Mutant(
            name="registered_at_creation",
            edits=(
                (
                    "    st' = { ...st, unstartedAlive: true, registered: st.registered },",
                    "    st' = { ...st, unstartedAlive: true, registered: st.registered + 1 },",
                ),
            ),
            runs=("sharedKillSwitchUnstartedAndStartedTest",),
            violates=("registeredMatchesStarted", "createUnstartedKillSwitch"),
        ),
    ),
)
