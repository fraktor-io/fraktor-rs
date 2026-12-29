# SPDX-License-Identifier: Apache-2.0
"""Replay phase release and both demand/input tie breaks in ScriptedTest."""

from quint_fixtures import Fixture, Mutant, project_stream_value

FIXTURE = Fixture(
    spec="crates/stream-testkit/bundle/specs/interface/script_runner_contract.qnt",
    out="crates/stream-testkit/bundle/tests/script_runner_traces.json",
    runs=("phaseTest", "inputFirstTest", "requestFirstTest"),
    fields=("s",),
    project=project_stream_value,
    mutants=(
        Mutant(
            "early_release",
            (('with("ins", 1).with("outs", 0)', 'with("ins", 1).with("outs", 1)'),),
            runs=("phaseTest",),
        ),
        Mutant(
            "keep_demand", (('with("demand", s.demand - 1)', 'with("demand", s.demand)'),), runs=("requestFirstTest",)
        ),
        Mutant("clamp_completion", (('with("outs", -1)', 'with("outs", 0)'),), runs=("inputFirstTest",)),
    ),
)
