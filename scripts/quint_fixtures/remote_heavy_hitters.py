# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/fraktor-remote-kernel/specs/remote_heavy_hitters.qnt` (#451)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant

FIXTURE = Fixture(
    spec="crates/fraktor-remote-kernel/specs/remote_heavy_hitters.qnt",
    out="crates/fraktor-remote-kernel/tests/remote_heavy_hitters_traces.json",
    runs=(
        "evictLowestAndRejectSmallTest",
        "weightDecreaseBubblesUpTest",
        "discardZeroWeightTest",
        "disabledMaxZeroTest",
        "sketchMonotonicityTest",
    ),
    fields=(
        "lowestWeight",
        "lastAdmitted",
        "sketchSize",
        "lastEstimate",
    ),
    mutants=(
        Mutant(
            name="admit_zero_weight",
            edits=(("updateWith(elem, count, false, true)", "updateWith(elem, count, true, true)"),),
            runs=("discardZeroWeightTest",),
            violates=("admittedPositive", "update"),
        ),
        Mutant(
            name="stale_lowest_weight",
            edits=(("updateWith(elem, count, false, true)", "updateWith(elem, count, false, false)"),),
            runs=("weightDecreaseBubblesUpTest",),
            violates=("lowestWeightAccurate", "update"),
        ),
    ),
)
