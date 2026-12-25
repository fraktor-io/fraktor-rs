# SPDX-License-Identifier: Apache-2.0
"""Replay `tcp-magic` settings through `AdvancedSettings::from_tcp_magic_strings`."""

from quint_fixtures import Fixture, Mutant

BUILD = "action build = buildWith(true, true, true)"

FIXTURE = Fixture(
    spec="crates/remote/kernel/specs/interface/remote_tcp_magic_settings_contract.qnt",
    out="crates/remote/kernel/tests/remote_tcp_magic_settings_traces.json",
    runs=(
        "configurationOrderAndDuplicatesTest",
        "truncationBeforeDeduplicationTest",
        "threeDistinctValuesTest",
        "rejectionTest",
    ),
    fields=("settings", "outcome"),
    mutants=(
        Mutant(
            name="keep_duplicates",
            edits=((BUILD, "action build = buildWith(false, true, true)"),),
            runs=("bugKeepDuplicatesTest",),
            violates=("acceptedIsDistinct", "build"),
        ),
        Mutant(
            name="accept_short",
            edits=((BUILD, "action build = buildWith(true, false, true)"),),
            runs=("bugAcceptShortTest",),
            violates=("acceptedSettingsAreLongEnough", "build"),
        ),
        Mutant(
            name="swap_order",
            edits=((BUILD, "action build = buildWith(true, true, false)"),),
            runs=("bugSwapOrderTest",),
            violates=("acceptedInFirstOccurrenceOrder", "build"),
        ),
    ),
)
