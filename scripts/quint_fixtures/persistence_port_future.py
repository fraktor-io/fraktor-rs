# SPDX-License-Identifier: Apache-2.0
"""Synchronous persistence operation traces for concrete futures."""

from quint_fixtures import Fixture, Mutant, project_stream_value

FIXTURE = Fixture(
    spec="crates/fraktor-persistence-kernel/specs/persistence_port_future.qnt",
    out="crates/fraktor-persistence-kernel/tests/persistence_port_future_traces.json",
    runs=("immediateTest", "wakeBeforeWaitTest", "delayedWakeTest", "shutdownTest", "timeoutTest"),
    fields=("phase", "polls", "waits", "notified", "terminalCount"),
    project=project_stream_value,
    mutants=(
        Mutant(
            "BugWakeCompletes",
            (
                (
                    "notified' = true, terminalCount' = terminalCount,",
                    "notified' = true, terminalCount' = 1 + terminalCount,",
                ),
            ),
            ("wakeBeforeWaitTest",),
            violates=("onlyTerminalCompletes", "wake"),
        ),
        Mutant(
            "BugSkippedWait",
            (("waits' = waits + 1", "waits' = waits"),),
            ("delayedWakeTest",),
            violates=("oneWaitPerPending", "wait"),
        ),
        Mutant(
            "BugStickyWake",
            (
                (
                    "notified' = false, terminalCount' = terminalCount,",
                    "notified' = true, terminalCount' = terminalCount,",
                ),
            ),
            ("wakeBeforeWaitTest",),
            violates=("resumeConsumesWake", "resume"),
        ),
    ),
)
