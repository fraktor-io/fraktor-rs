# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/fraktor-remote-kernel/specs/remote_restart_counter.qnt` (#550)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant

FIXTURE = Fixture(
    spec="crates/fraktor-remote-kernel/specs/remote_restart_counter.qnt",
    out="crates/fraktor-remote-kernel/tests/remote_restart_counter_traces.json",
    runs=(
        "countMaxRestartsWithinDurationTest",
        "allowSporadicRestartsTest",
        "resetCountAfterTimeoutTest",
        "exactDeadlineExpiryResetsTest",
        "zeroMaxRestartsAlwaysDeniesTest",
    ),
    fields=("now", "count", "allowed"),
    mutants=(
        Mutant(name="bug_runs", edits=(), runs=("bugNoResetOnExpiryTest", "bugResetToZeroTest", "bugStrictLimitTest")),
    ),
)
