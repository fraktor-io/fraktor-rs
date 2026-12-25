# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/remote/kernel/specs/interface/remote_restart_counter_contract.qnt` (#550)."""

from __future__ import annotations

from quint_fixtures import Fixture

FIXTURE = Fixture(
    spec="crates/remote/kernel/specs/interface/remote_restart_counter_contract.qnt",
    out="crates/remote/kernel/tests/remote_restart_counter_traces.json",
    runs=(
        "countMaxRestartsWithinDurationTest",
        "allowSporadicRestartsTest",
        "resetCountAfterTimeoutTest",
        "exactDeadlineExpiryResetsTest",
        "zeroMaxRestartsAlwaysDeniesTest",
        "bugNoResetOnExpiryTest",
        "bugResetToZeroTest",
        "bugStrictLimitTest",
    ),
    fields=("now", "count", "allowed"),
)
