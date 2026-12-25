# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/remote/kernel/specs/interface/remote_compression_contract.qnt` (#2404).

`dictionaryRoundTripTest` and `bucketBoundsTest` have no actions; `compression_table_spec.rs`
and the domain tests cover them.
"""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant, project_stream_value

FIXTURE = Fixture(
    spec="crates/remote/kernel/specs/interface/remote_compression_contract.qnt",
    out="crates/remote/kernel/tests/remote_compression_traces.json",
    runs=(
        "advertiseAndReadNewTableTest",
        "retainedTablesAndWrapTest",
        "advertisementRetryTest",
        "installSnapshotTest",
        "newPeerClearsTablesTest",
    ),
    fields=("compression",),
    mutants=(
        Mutant(
            name="unknown_as_missing",
            edits=(
                (
                    "query.index >= table.entries.length())) Unknown(query)",
                    "query.index >= table.entries.length())) Missing(query)",
                ),
            ),
            runs=("retainedTablesAndWrapTest",),
            violates=("failureMatchesQuery", "readFrame"),
        ),
        # The bug runs themselves: each takes the broken step, which the kernel refuses.
        Mutant(name="bug_decode_unknown_index", edits=(), runs=("bugDecodeUnknownIndexTest",)),
        Mutant(name="bug_keep_tables_when_peer_changes", edits=(), runs=("bugKeepTablesWhenPeerChangesTest",)),
        Mutant(
            name="keep_fourth_table",
            edits=(("confirmWith(version, retain, true)", "confirmWith(version, retain + 1, true)"),),
            runs=("retainedTablesAndWrapTest",),
            violates=("tableWindow", "acknowledge"),
        ),
        Mutant(
            name="skip_wrap",
            edits=(("confirmWith(version, retain, true)", "confirmWith(version, retain, false)"),),
            runs=("retainedTablesAndWrapTest",),
            violates=("cyclicVersions", "acknowledge"),
        ),
        Mutant(
            name="decode_without_promoting",
            edits=(("readWith(query, true, true, true)", "readWith(query, true, true, false)"),),
            runs=("advertiseAndReadNewTableTest",),
            violates=("lookupMatchesTable", "readFrame"),
        ),
        Mutant(
            name="decode_old_uid",
            edits=(("readWith(query, true, true, true)", "readWith(query, false, true, true)"),),
            runs=("newPeerClearsTablesTest",),
            violates=("failureMatchesQuery", "readFrame"),
        ),
        Mutant(
            name="mix_version_and_dictionary",
            edits=(("writeWith(symbol, true)", "writeWith(symbol, false)"),),
            runs=("installSnapshotTest",),
            violates=("outboundSnapshot", "writeFrame"),
        ),
    ),
    project=project_stream_value,
)
