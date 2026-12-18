# SPDX-License-Identifier: Apache-2.0
"""Replay the boundary probe events of GraphInterpreterSpecKit's one-bounded setup and GraphDsl probes."""

from quint_fixtures import Fixture, Mutant, project_stream_value

FIXTURE = Fixture(
    spec="crates/fraktor-stream-testkit/specs/graph_interpreter_spec_kit.qnt",
    out="crates/fraktor-stream-testkit/tests/graph_interpreter_spec_kit_traces.json",
    runs=("pushThenCompleteTest", "completeWithoutDemandTest", "failWhilePulledTest", "cancelWhilePulledTest"),
    fields=("events", "pulled", "upstream", "downstream"),
    project=project_stream_value,
    mutants=(
        Mutant(
            "failure_as_completion",
            (('upstream\' = "failed"', 'upstream\' = "completed"'),),
            runs=("failWhilePulledTest",),
        ),
        Mutant(
            "silent_request",
            (('events\' = [ev("RequestOne", "upstream", NO_VALUE)],', "events' = [],"),),
            runs=("pushThenCompleteTest",),
        ),
        Mutant(
            "complete_as_error",
            (
                (
                    'events\' = [ev("OnComplete", "downstream", NO_VALUE)],',
                    'events\' = [ev("OnError", "downstream", NO_VALUE)],',
                ),
            ),
            runs=("completeWithoutDemandTest",),
        ),
        Mutant(
            "cancel_downstream_label",
            (('ev("Cancel", "upstream", NO_VALUE)', 'ev("Cancel", "downstream", NO_VALUE)'),),
            runs=("cancelWhilePulledTest",),
        ),
    ),
)
