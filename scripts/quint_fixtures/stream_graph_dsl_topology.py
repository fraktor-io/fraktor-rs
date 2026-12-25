# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/stream/kernel/specs/interface/graph_dsl_topology_contract.qnt` (#1891).

The `SourceSink` subscription-timeout runs (`sourceSinkWarnThenSubscribeTest`,
`sourceSinkCancelTimeoutTest`, `bugSourceSinkTimeoutAfterSubscribeTest`) need the sub-source
outlet and timers of stage 5B-2 and stay out of the fixture until then (#1891).
"""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant


def project(_field: str, value: object) -> object:
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    return value


FIXTURE = Fixture(
    spec="crates/stream/kernel/specs/interface/graph_dsl_topology_contract.qnt",
    out="crates/stream/kernel/tests/graph_dsl_topology_traces.json",
    runs=("wireAndBuildPartialGraphTest", "autoAllocAndExhaustionRejectsTest", "duplicateWireAndPortOpsAttrRejectTest"),
    fields=("in0Wired", "in1Wired", "out0Wired", "out1Wired", "buildStatus", "portOpsAttrRejected"),
    mutants=(
        Mutant(
            name="bug_runs",
            edits=(),
            runs=("bugAllowUnwiredInternalPortTest", "bugDoubleWireAcceptedTest", "bugAutoAllocReusesWiredPortTest"),
        ),
        Mutant(
            name="duplicate_accepted",
            edits=(
                (
                    "    out0Wired or in0Wired,\n    in0Wired' = in0Wired,\n    in1Wired' = in1Wired,\n    out0Wired' = out0Wired,\n"
                    "    out1Wired' = out1Wired,\n    in1Exposed' = in1Exposed,\n    out1Exposed' = out1Exposed,\n"
                    "    buildStatus' = 2,",
                    "    out0Wired or in0Wired,\n    in0Wired' = in0Wired,\n    in1Wired' = in1Wired,\n    out0Wired' = out0Wired,\n"
                    "    out1Wired' = out1Wired,\n    in1Exposed' = in1Exposed,\n    out1Exposed' = out1Exposed,\n"
                    "    buildStatus' = 0,",
                ),
            ),
            runs=("duplicateWireAndPortOpsAttrRejectTest",),
        ),
    ),
    project=project,
)
