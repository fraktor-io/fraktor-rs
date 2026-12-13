# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/fraktor-stream-kernel/specs/blueprint_reuse_factories.qnt` (#107)."""

from quint_fixtures import Mutant, stream_fixture

FIXTURE = stream_fixture(
    "blueprint_reuse_factories",
    runs=("ioFactoryRunsOnPreStartTest", "ioUnstartedNeverCallsFactoryTest", "recoverFactoryRunsOnSwitchTest"),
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
    ),
)
