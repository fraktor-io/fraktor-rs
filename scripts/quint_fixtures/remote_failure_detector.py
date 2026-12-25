# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/remote/kernel/specs/interface/remote_failure_detector_contract.qnt` (#266).

Covers the Stage 3a failure-detector runs and their five detector-level mutants.
RemoteWatcher-specific runs (`firstResponseGraceAndSyntheticHeartbeatTest`,
`inFlightDoesNotResetElapsedTest`, `registryResetAndStopCleanupTest`,
`terminationCallbackDefersWatchChangesTest`) remain tracked for Stage 3b (`#179`).
"""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant, project_stream_value


def project_detector(field: str, value: object) -> object:
    decoded = project_stream_value(field, value)
    if field == "watcher" and isinstance(decoded, dict):
        return {"detector": decoded["detector"], "observation": decoded["observation"]}
    return decoded


FIXTURE = Fixture(
    spec="crates/remote/kernel/specs/interface/remote_failure_detector_contract.qnt",
    out="crates/remote/kernel/tests/remote_failure_detector_traces.json",
    runs=(
        "bootstrappedHistoryAndBoundedFifoTest",
        "strictCutoffWithPauseAndDeviationFloorTest",
        "lateHeartbeatRecoversWithoutTrainingOnOutageTest",
    ),
    fields=("watcher",),
    mutants=(
        Mutant(name="bug_record_outage", edits=(), runs=("bugRecordOutageInHistoryTest",)),
        Mutant(name="bug_evict_newest", edits=(), runs=("bugEvictNewestSampleTest",)),
        Mutant(name="bug_accept_at_threshold", edits=(), runs=("bugAcceptAtThresholdTest",)),
        Mutant(name="bug_ignore_min_deviation", edits=(), runs=("bugIgnoreMinDeviationTest",)),
        Mutant(name="bug_ignore_acceptable_pause", edits=(), runs=("bugIgnoreAcceptablePauseTest",)),
    ),
    project=project_detector,
)
