# SPDX-License-Identifier: Apache-2.0
"""Callback observations inside the stream driver's boundary and shutdown turns."""

from quint_fixtures import Fixture, Mutant, project_stream_value

FIXTURE = Fixture(
    spec="crates/stream/kernel/specs/interface/actor_graph_interpreter_driver_contract.qnt",
    main="driver_lifecycle_replay",
    out="crates/stream/kernel/tests/driver_lifecycle_traces.json",
    project=project_stream_value,
    runs=("lateCancelTest", "completeTimerTest", "abortTimerTest"),
    fields=("cancelled", "errors", "notifications", "queued", "aborted", "stopped"),
    mutants=(
        Mutant(
            name="skip_terminal_cancel",
            edits=(("if (cancelled) notifications", "if (cancelled and errors == 0) notifications"),),
            runs=("lateCancelTest",),
            violates=("lateCancelDelivered", "installHooks"),
        ),
        Mutant(
            name="clear_before_stop",
            edits=(("queued' = queued + 1", "queued' = 0 + 1"), ("    queued' = 0,", "    queued' = queued,")),
            runs=("completeTimerTest", "abortTimerTest"),
            violates=("noTimerAfterShutdown", "shutdown"),
        ),
    ),
)
