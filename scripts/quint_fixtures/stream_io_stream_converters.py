# SPDX-License-Identifier: Apache-2.0
"""Blocking resource lifecycles (SCN-SSC-004) in io_stream_converters.qnt."""

from quint_fixtures import Fixture, Mutant, project_stream_value


def resources(field, state):
    return project_stream_value(field, {k: v for k, v in state.items() if k.startswith(("iss", "oss"))})


FIXTURE = Fixture(
    spec="crates/stream/kernel/specs/interface/io_stream_converters_contract.qnt",
    out="crates/stream/kernel/tests/io_stream_converters_traces.json",
    fields=("st",),
    project=resources,
    runs=(
        "inputStreamSourceLifecycleTest",
        "inputStreamSourceFailuresTest",
        "inputStreamSourceCancelTest",
        "inputStreamSourceAbruptStopTest",
    ),
    mutants=(
        Mutant(name="double_close", edits=(), runs=("bugCloseStreamTwiceTest",)),
        Mutant(name="overwrite_failure", edits=(), runs=("bugPostStopOverridesFailureTest",)),
    ),
)
