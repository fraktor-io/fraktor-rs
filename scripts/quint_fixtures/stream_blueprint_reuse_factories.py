# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/stream/kernel/specs/interface/blueprint_reuse_factories_contract.qnt` (#107)."""

from quint_fixtures import Mutant, stream_fixture

FIXTURE = stream_fixture(
    "blueprint_reuse_factories",
    runs=(
        "ioFactoryRunsOnPreStartTest",
        "ioUnstartedNeverCallsFactoryTest",
        "recoverFactoryRunsOnSwitchTest",
        "iterFactoryResumeCompletesTest",
        "iterFactoryRestartRetryFailsTest",
        "iterNextRepeatedPanicBoundedTest",
    ),
    fields=("st",),
    mutants=(
        Mutant(
            name="io_factory_called_at_creation",
            edits=(
                ("    st' = { ...st, ioCreated: true },", "    st' = { ...st, ioCreated: true, ioFactoryCalls: 1 },"),
            ),
            runs=("ioUnstartedNeverCallsFactoryTest",),
            violates=("ioFactoryOnlyOnPreStart", "ioCreate"),
        ),
        Mutant(
            name="recover_factory_called_before_failure",
            edits=(
                (
                    "    st' = { ...st, recCreated: true, recStarted: true },",
                    "    st' = { ...st, recCreated: true, recStarted: true, recFactoryCalls: 1 },",
                ),
            ),
            runs=("recoverFactoryRunsOnSwitchTest",),
            violates=("recoverFactoryOnlyOnSwitch", "recCreateAndStart"),
        ),
        Mutant(
            name="iter_factory_resume_fails",
            edits=(
                (
                    "    st' = { ...st, iterPhase: 2, iterFactoryCalls: 1, iterRetries: 0 },",
                    "    st' = { ...st, iterPhase: 2, iterFactoryCalls: 2, iterRetries: 0 },",
                ),
            ),
            runs=("iterFactoryResumeCompletesTest",),
            violates=("iterResumeFactoryCompletes", "iterFactoryResumeComplete"),
        ),
        Mutant(
            name="iter_next_repeated_panic_retries_forever",
            edits=(
                (
                    "    st' = { ...st, iterPhase: 3, iterFactoryCalls: 1, iterRetries: 1 },",
                    "    st' = { ...st, iterPhase: 3, iterFactoryCalls: 1, iterRetries: 2 },",
                ),
            ),
            runs=("iterNextRepeatedPanicBoundedTest",),
            violates=("iterRetryBounded", "iterNextRepeatedPanicFail"),
        ),
    ),
)
