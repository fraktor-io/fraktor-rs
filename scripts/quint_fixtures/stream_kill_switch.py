# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/fraktor-stream-kernel/specs/kill_switch.qnt` (#1896, stage 8B).

The replay observes the switch and two materialized flows from outside. `lockHeld` and
`inCallback` are the phases inside one `shutdown` call and one delivered callback; the Rust
call returns only after both end, so they are dropped. Which listener is registered is not
visible per flow, so `reg0` and `reg1` become their count, the number of listeners the
`TerminationSignal` holds.
"""

from quint_fixtures import Fixture, Mutant, project_stream_value

HIDDEN = ("lockHeld", "inCallback", "reg0", "reg1")


def project(field: str, value: object) -> object:
    state = project_stream_value(field, value)
    registered = int(state["reg0"]) + int(state["reg1"])
    kept = {key: item for key, item in state.items() if key not in HIDDEN}
    return {**kept, "registered": registered}


FIXTURE = Fixture(
    spec="crates/fraktor-stream-kernel/specs/kill_switch.qnt",
    out="crates/fraktor-stream-kernel/tests/kill_switch_traces.json",
    project=project,
    runs=(
        "uniqueShutdownCompletesFlowTest",
        "uniqueAbortFailsFlowTest",
        "sharedShutdownStopsAllFlowsTest",
        "sharedAbortFailsAllFlowsTest",
        "lateMaterializationTerminatesImmediatelyTest",
        "finishedFlowIgnoresSignalTest",
        "queuedNotificationDroppedOnStopTest",
        "unstartedFlowUnregistersOnDropTest",
        "unstartedFlowStartedAfterShutdownTerminatesTest",
        "reentrantSignalInCallbackIgnoredTest",
    ),
    fields=("st",),
    mutants=(
        Mutant(
            name="late_materialize_runs",
            edits=(
                (
                    "  action materialize0: bool = all {\n"
                    "    st.f0 == 0, not(st.lockHeld),\n"
                    "    st' = if (st.signal == 0) { ...st, f0: 1, reg0: true }\n"
                    "          else { ...st, f0: terminalFor(st.signal), term0: st.term0 + 1 },\n"
                    "  }",
                    "  action materialize0: bool = all {\n"
                    "    st.f0 == 0, not(st.lockHeld),\n"
                    "    st' = { ...st, f0: 1, reg0: true },\n"
                    "  }",
                ),
            ),
            runs=("lateMaterializationTerminatesImmediatelyTest",),
            violates=("signaledRunningFlowIsNotified", "materialize0"),
        ),
        Mutant(
            name="abort_completes",
            edits=(
                (
                    "    st' = { ...st, pend0: false, inCallback: true, f0: terminalFor(st.signal), term0: st.term0 + 1 },\n  }\n\n  action deliver1",
                    "    st' = { ...st, pend0: false, inCallback: true, f0: 2, term0: st.term0 + 1 },\n  }\n\n  action deliver1",
                ),
            ),
            runs=("uniqueAbortFailsFlowTest",),
            violates=("terminationMatchesSignal", "deliver0"),
        ),
        Mutant(
            name="snapshot_misses_listener",
            edits=(
                (
                    "      pend0: st.reg0 and st.f0 == 1, pend1: st.reg1, reg0: false, reg1: false,",
                    "      pend0: st.reg0 and st.f0 == 1, pend1: false, reg0: false, reg1: false,",
                ),
            ),
            runs=("finishedFlowIgnoresSignalTest",),
            skips=(("finishedFlowIgnoresSignalTest", ("deliver1", "exitCallback")),),
            violates=("signaledRunningFlowIsNotified", "triggerShutdown"),
        ),
        Mutant(
            name="keep_dropped_notification",
            edits=(
                (
                    "    st' = { ...st, f0: 4, reg0: false, pend0: false, term0: st.term0 + 1 },",
                    "    st' = { ...st, f0: 4, reg0: false, term0: st.term0 + 1 },",
                ),
            ),
            runs=("queuedNotificationDroppedOnStopTest",),
        ),
        Mutant(
            name="keep_unstarted_listener",
            edits=(
                ("    st' = { ...st, f0: 5, reg0: false },", "    st' = { ...st, f0: 5, reg0: true },"),
                ("    st' = { ...st, f0: 0, reg0: false },", "    st' = { ...st, f0: 0 },"),
            ),
            runs=("unstartedFlowUnregistersOnDropTest",),
            violates=("registeredListenerHasStage", "createUnstarted0"),
        ),
        Mutant(
            name="start_unstarted_ignores_signal",
            edits=(
                (
                    "  action startUnstarted0: bool = all {\n"
                    "    st.f0 == 5, not(st.lockHeld),\n"
                    "    st' = if (st.signal == 0) { ...st, f0: 1, reg0: true }\n"
                    "          else { ...st, f0: terminalFor(st.signal), term0: st.term0 + 1 },\n"
                    "  }",
                    "  action startUnstarted0: bool = all {\n"
                    "    st.f0 == 5, not(st.lockHeld),\n"
                    "    st' = { ...st, f0: 1, reg0: true },\n"
                    "  }",
                ),
            ),
            runs=("unstartedFlowStartedAfterShutdownTerminatesTest",),
            violates=("signaledRunningFlowIsNotified", "startUnstarted0"),
        ),
    ),
)
