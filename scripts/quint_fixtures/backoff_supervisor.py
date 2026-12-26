# SPDX-License-Identifier: Apache-2.0
"""The fixture of crates/actor/kernel/specs/interface/backoff_supervisor_contract.qnt (#1748).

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
        "onStopHandlerWhileStoppedAndParentTest",
        "onStopCustomResumeStrategyTest",
        "onFailureHandlerWhileStoppedAndParentTest",
        "onFailureCustomStoppingStrategyTest",
        "onFailureCustomResumeStrategyTest",
        "onStopDefaultStrategyRetryLimitTest",
    ),
    fields=("supervisorAlive", "childAlive", "childGen", "restartCount", "lastReply"),
    project=project,
    mutants=(
        # On stop, the limit lets one more restart through.
        Mutant(
            "stop_limit_off_by_one",
            (
                (
                    "\n      } else if (maxRetries == -1 or restartCount + 1 <= maxRetries) all {",
                    "\n      } else if (maxRetries == -1 or restartCount <= maxRetries) all {",
                ),
            ),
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
            (
                (
                    'lastReply\' = if (childAlive) "child" else if (stoppedHandling == "handler") "handler_reply" else "stopped_reply"',
                    'lastReply\' = "child"',
                ),
            ),
            ("onStopAutoResetTest",),
        ),
        # On failure, the limit lets one more restart through.
        Mutant(
            "failure_limit_off_by_one",
            (("maxRetries >= 0 and restartCount + 1 > maxRetries", "maxRetries >= 0 and restartCount > maxRetries"),),
            ("onFailureRetryLimitTest",),
            violates=("invRestartCountBounded", "childFailsRestart"),
        ),
        # Handler-while-stopped forwarding is ignored and falls back to static reply.
        Mutant(
            "handler_while_stopped_ignored",
            (('else if (stoppedHandling == "handler") "handler_reply" else "stopped_reply"', 'else "stopped_reply"'),),
            ("onStopHandlerWhileStoppedAndParentTest", "onFailureHandlerWhileStoppedAndParentTest"),
            violates=("invStoppedHandlingReplyConsistent", "sendUserMessage"),
        ),
        # On failure with custom stopping strategy wrongly schedules a backoff restart.
        Mutant(
            "on_failure_stopping_restarts",
            (
                (
                    '      if (strategy == "stopping") all {\n'
                    "        supervisorAlive' = false,\n"
                    "        childAlive' = false,\n"
                    "        childGen' = childGen,\n"
                    "        restartCount' = restartCount,\n"
                    "        strategyRestartCount' = 0,\n"
                    "        pendingStartChild' = false,\n"
                    "      }",
                    '      if (strategy == "stopping") all {\n'
                    "        supervisorAlive' = true,\n"
                    "        childAlive' = false,\n"
                    "        childGen' = childGen,\n"
                    "        restartCount' = restartCount + 1,\n"
                    "        strategyRestartCount' = 0,\n"
                    "        pendingStartChild' = true,\n"
                    "      }",
                ),
            ),
            ("onFailureCustomStoppingStrategyTest",),
        ),
        # Custom resume strategy wrongly stops the child instead of resuming in place.
        Mutant(
            "resume_strategy_stops_child",
            (
                (
                    '    if (strategy == "resume") all {\n'
                    "      supervisorAlive' = true,\n"
                    "      childAlive' = true,\n"
                    "      childGen' = childGen,\n"
                    "      restartCount' = restartCount,\n"
                    "      strategyRestartCount' = strategyRestartCount,\n"
                    "      pendingStartChild' = false,\n"
                    "    }",
                    '    if (strategy == "resume") all {\n'
                    "      supervisorAlive' = true,\n"
                    "      childAlive' = false,\n"
                    "      childGen' = childGen,\n"
                    "      restartCount' = restartCount,\n"
                    "      strategyRestartCount' = 0,\n"
                    "      pendingStartChild' = true,\n"
                    "    }",
                ),
            ),
            ("onStopCustomResumeStrategyTest", "onFailureCustomResumeStrategyTest"),
        ),
        # Child-to-parent forwarding reports wrong sender/target.
        Mutant(
            "child_parent_forward_wrong",
            (
                (
                    '    lastReply\' = "parent_from_supervisor",\n    lastAction\' = "childSendsToParent",',
                    '    lastReply\' = "child",\n    lastAction\' = "childSendsToParent",',
                ),
            ),
            ("onStopHandlerWhileStoppedAndParentTest", "onFailureHandlerWhileStoppedAndParentTest"),
            violates=("invChildToParentRequiresAlive", "childSendsToParent"),
        ),
        # Auto-reset leaves the restart count unchanged.
        Mutant(
            "auto_reset_keeps_count",
            (
                (
                    "restartCount' = if (pendingResetCount == restartCount and restartCount > 0) 0 else restartCount,",
                    "restartCount' = restartCount,",
                ),
            ),
            ("onStopAutoResetTest",),
        ),
        # On stop with default strategy, the strategy restart limit lets one more in-place restart through.
        Mutant(
            "strategy_limit_off_by_one",
            (
                (
                    "maxRetries >= 0 and strategyRestartCount + 1 > maxRetries",
                    "maxRetries >= 0 and strategyRestartCount > maxRetries",
                ),
            ),
            ("onStopDefaultStrategyRetryLimitTest",),
            skips=(("onStopDefaultStrategyRetryLimitTest", ("fireStartChild",)),),
            violates=("invStrategyRestartCountBounded", "childFailsRestart"),
        ),
    ),
)
