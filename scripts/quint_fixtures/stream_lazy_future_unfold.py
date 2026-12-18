# SPDX-License-Identifier: Apache-2.0
"""Lazy creation, eager future sinks, async resource reads, restart and close, and boundary flushes."""

from quint_fixtures import Mutant, stream_fixture

FIXTURE = stream_fixture(
    "lazy_future_unfold",
    runs=("lazyTriggerAndResourceLifecycleTest", "lazyCancelBeforeTriggerTest"),
    fields=(
        "lazyPhase",
        "triggerReceived",
        "factoryCalls",
        "eagerMaterialized",
        "resPhase",
        "resCreateCount",
        "closeCallsInGen",
        "totalCloseCalls",
        "closedWhileReading",
        "closedWithoutCreate",
        "closeElemEmitted",
        "boundaryFlushes",
    ),
    mutants=(
        Mutant(
            name="defects",
            edits=(),
            runs=(
                "bugEagerCreateInLazySourceTest",
                "bugFactoryCalledAfterNeverMatTest",
                "bugDoubleCloseResourceTest",
                "bugCloseDuringPendingReadTest",
                "bugCloseWithoutCreateTest",
            ),
        ),
    ),
)
