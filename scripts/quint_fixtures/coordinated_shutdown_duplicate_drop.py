# SPDX-License-Identifier: Apache-2.0
"""The fixture of crates/actor/kernel/specs/interface/coordinated_shutdown_duplicate_drop_contract.qnt (#867)."""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

FIXTURE = actor_fixture(
    "coordinated_shutdown_duplicate_drop",
    runs=(
        "duplicateCandidateRaceCancelsLoserHookTest",
        "duplicateCandidateRacePreservesUserHookTest",
        "dropPublishedWithoutTerminationCancelsOnlySystemHookTest",
        "hooksDisabledSkipsSystemHookRegistrationTest",
        "runByHookOffSkipsSystemHookRegistrationTest",
    ),
    fields=("state",),
    mutants=(
        Mutant(
            "no_drop_cleanup",
            (
                (
                    "winnerSystemHookRegistered: reg,\n      loserSystemHookRegistered: false,",
                    "winnerSystemHookRegistered: reg,\n      loserSystemHookRegistered: reg,",
                ),
                (
                    "systemHooksRemoved: state.systemHooksRemoved + (if (reg) 1 else 0),",
                    "systemHooksRemoved: state.systemHooksRemoved,",
                ),
            ),
            ("duplicateCandidateRaceCancelsLoserHookTest", "duplicateCandidateRacePreservesUserHookTest"),
            violates=("droppedLoserNeverRetainsSystemHook", "racePublish"),
        ),
    ),
)
