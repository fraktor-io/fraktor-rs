# SPDX-License-Identifier: Apache-2.0
"""The fixture of crates/stream/kernel/specs/interface/connection_snapshot_contract.qnt.

Every positive run of the spec. Each mutant starts the spec as one of the
broken snapshots its `bug*Test` runs check, and keeps the run in which the
broken snapshot changes what the replay sees.
"""

from __future__ import annotations

from quint_fixtures import Mutant, stream_fixture


def broken(bug: str, run: str, violates: tuple[str, str]) -> Mutant:
    """The spec run as the broken snapshot `bug` instead of `Fixed`."""
    return Mutant(bug, (('pure val BUG: str = "Fixed"', f'pure val BUG: str = "{bug}"'),), (run,), violates=violates)


FIXTURE = stream_fixture(
    "connection_snapshot",
    runs=("pullPushThenCompleteTest", "cancelWhilePullingTest", "completeWhilePushingTest"),
    fields=("phase", "inClosed", "outClosed", "snapshot"),
    mutants=(
        broken("BugClosedShowsPhase", "cancelWhilePullingTest", ("closedConnectionShowsClosed", "cancelIn")),
        broken("BugPushingShouldPush", "completeWhilePushingTest", ("openConnectionShowsItsNextActor", "pushOut")),
        broken("BugPullingShouldPull", "pullPushThenCompleteTest", ("openConnectionShowsItsNextActor", "pullIn")),
    ),
)
