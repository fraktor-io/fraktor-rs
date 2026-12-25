# SPDX-License-Identifier: Apache-2.0
"""StdBlockingByteSource fixture declaration. Port target for #1226."""

from quint_fixtures import Fixture, Mutant, project_stream_value

FIXTURE = Fixture(
    spec="crates/stream/adaptor-std/specs/interface/std_blocking_byte_source_contract.qnt",
    out="crates/stream/adaptor-std/tests/std_blocking_byte_source_traces.json",
    runs=("readTest", "earlyCloseTest"),
    fields=("s",),
    project=project_stream_value,
    mutants=(
        Mutant("full", (('result: "2"', 'result: "3"'),), runs=("readTest",)),
        Mutant("other", (("PermissionDenied: denied", "Other: denied"),), runs=("readTest",)),
        Mutant("retained", (("drops: 1,", "drops: 0,"),), runs=("earlyCloseTest",)),
    ),
)
