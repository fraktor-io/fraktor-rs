# SPDX-License-Identifier: Apache-2.0
"""Inbound serializer dispatch fixture. Port target for #1226."""

from quint_fixtures import Fixture, Mutant, project_stream_value

FIXTURE = Fixture(
    spec="crates/remote/kernel/specs/remote_inbound_deserialization.qnt",
    out="crates/remote/kernel/tests/remote_inbound_deserialization_traces.json",
    runs=("inboundDeliveryTest", "compressedDeliveryTest"),
    fields=("observation",),
    mutants=(Mutant(name="mutants", edits=(), runs=("duplicateTest", "dispatchFailedTest")),),
    project=project_stream_value,
)
