# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/fraktor-remote-kernel/specs/remote_restart_counter.qnt` (#550)."""

from __future__ import annotations

from quint_fixtures import Fixture

FIXTURE = Fixture(
    spec="crates/fraktor-remote-kernel/specs/remote_restart_counter.qnt",
    out="crates/fraktor-remote-kernel/tests/remote_restart_counter_traces.json",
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
