# SPDX-License-Identifier: Apache-2.0
"""The fixture of crates/fraktor-actor/specs/backoff_supervisor.qnt (#1748).

Every run projects the supervisor's and the child's liveness, the child's
generation, the restart count and the last reply. Each mutant breaks one rule
of the back-off and keeps the run in which the replay sees it.
"""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture


def project(_field: str, value: object) -> object:
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    return value


FIXTURE = actor_fixture(
    "backoff_supervisor",
    runs=(
        "onStopAutoResetTest",
        "onStopRetryLimitTest",
        "onStopManualResetTest",
        "onStopFinalStopWhileStoppedTest",
        "onFailureAutoResetTest",
        "onFailureRetryLimitTest",
        "onFailureChildStopsTest",
    ),
    fields=("supervisorAlive", "childAlive", "childGen", "restartCount", "lastReply"),
    project=project,
    mutants=(
        # On stop, the limit lets one more restart through.
        Mutant(
            "stop_limit_off_by_one",
            (("maxRetries == -1 or restartCount + 1 <= maxRetries", "maxRetries == -1 or restartCount <= maxRetries"),),
            ("onStopRetryLimitTest",),
            violates=("invRestartCountBounded", "childStops"),
        ),
        # Reset leaves the restart count as it was.
        Mutant(
            "reset_keeps_count",
            (
                (
                    "    childGen' = childGen,\n    restartCount' = 0,",
                    "    childGen' = childGen,\n    restartCount' = restartCount,",
                ),
            ),
            ("onStopManualResetTest",),
        ),
        # A message sent while the child is stopped is answered as if it ran.
        Mutant(
            "stopped_answers_as_child",
            (('lastReply\' = if (childAlive) "child" else "stopped_reply"', 'lastReply\' = "child"'),),
            ("onStopAutoResetTest",),
        ),
        # On failure, the limit lets one more restart through.
        Mutant(
            "failure_limit_off_by_one",
            (("maxRetries >= 0 and restartCount + 1 > maxRetries", "maxRetries >= 0 and restartCount > maxRetries"),),
            ("onFailureRetryLimitTest",),
            violates=("invRestartCountBounded", "childFailsRestart"),
        ),
    ),
)
