"""The fixture of crates/fraktor-actor/specs/dispatcher_execution_context.qnt (#1913)."""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

FIXTURE = actor_fixture(
    "dispatcher_execution_context",
    runs=(
        "poolExecutesOffCallerAndCatchesPanicTest",
        "retryOnceAcceptsAndDoubleRejectionPanicsTest",
        "shutdownRecreatesExecutorTest",
        "inlineModeRunsAndCatchesPanicTest",
        "missingAndEmptyMessagesStayApartTest",
        "causeMessageStaysWithCauseTest",
    ),
    fields=(
        "executorMode",
        "shutDown",
        "pendingRejections",
        "callerBlocked",
        "callerPanicked",
        "lastLogSource",
        "lastLogMessage",
        "lastLogMessageMissing",
        "lastLogHasCause",
        "lastLogCauseMessage",
        "lastLogCauseMessageMissing",
        "lastRanOffCaller",
        "lastOutcome",
        "executors",
        "lastRanOn",
    ),
    mutants=(
        # Pre-#1913 bug: task panic propagates to caller without TaskInvocation Error.
        Mutant(
            "panic_propagates_to_caller",
            (
                (
                    '      callerPanicked\' = false,\n      lastLogSource\' = if (panics) "TaskInvocation" else "",',
                    "      callerPanicked' = panics,\n      lastLogSource' = \"\",",
                ),
            ),
            runs=("poolExecutesOffCallerAndCatchesPanicTest",),
        ),
        # Pre-#1913 bug: report_failure uses pekko.actor.default-dispatcher instead of Dispatcher class name.
        Mutant(
            "report_failure_uses_dispatcher_id",
            (
                (
                    "    lastLogSource' = \"org.apache.pekko.dispatch.Dispatcher\",\n    lastLogMessage' = text,",
                    "    lastLogSource' = \"pekko.actor.default-dispatcher\",\n    lastLogMessage' = text,",
                ),
            ),
            runs=("poolExecutesOffCallerAndCatchesPanicTest",),
        ),
        # Pre-#1913 bug: pool mode runs task inline on caller thread.
        Mutant(
            "pool_runs_inline_on_caller",
            (('      lastRanOffCaller\' = executorMode == "pool",', "      lastRanOffCaller' = false,"),),
            runs=("poolExecutesOffCallerAndCatchesPanicTest",),
        ),
        # Before #1408: a report or a task panic without a message logs empty text.
        Mutant(
            "missing_message_logged_empty",
            (
                ("    lastLogMessageMissing' = withoutMessage,", "    lastLogMessageMissing' = false,"),
                (
                    "      lastLogMessageMissing' = (panics and withoutMessage),",
                    "      lastLogMessageMissing' = false,",
                ),
            ),
            runs=("missingAndEmptyMessagesStayApartTest",),
        ),
        # Regression: report_failure_with_cause drops cause_message while keeping message.
        Mutant(
            "report_cause_message_dropped",
            (
                (
                    '    lastLogCauseMessage\' = if (withCause) text else "",\n'
                    "    lastLogCauseMessageMissing' = (not(withCause) or withoutMessage),",
                    "    lastLogCauseMessage' = \"\",\n    lastLogCauseMessageMissing' = true,",
                ),
            ),
            runs=("causeMessageStaysWithCauseTest",),
            violates=("causeMessageMatchesCause", "reportFailureWithCauseEmptyMessage"),
        ),
        # Regression: executeTask panic drops cause_message while keeping message.
        Mutant(
            "panic_cause_message_dropped",
            (
                (
                    '      lastLogCauseMessage\' = if (panics and not(withoutMessage)) "task-panic" else "",\n'
                    "      lastLogCauseMessageMissing' = (panics and withoutMessage),",
                    "      lastLogCauseMessage' = \"\",\n      lastLogCauseMessageMissing' = panics,",
                ),
            ),
            runs=("poolExecutesOffCallerAndCatchesPanicTest",),
            violates=("causeMessageMatchesCause", "executeTask"),
        ),
        # Before #1408: a report or a task panic without a message logs empty text.
        Mutant(
            "missing_message_logged_empty",
            (
                ("    lastLogMessageMissing' = withoutMessage,", "    lastLogMessageMissing' = false,"),
                (
                    "      lastLogMessageMissing' = (panics and withoutMessage),",
                    "      lastLogMessageMissing' = false,",
                ),
            ),
            runs=("missingAndEmptyMessagesStayApartTest",),
        ),
        # Regression: report_failure_with_cause drops cause_message while keeping message.
        Mutant(
            "report_cause_message_dropped",
            (
                (
                    '    lastLogCauseMessage\' = if (withCause) text else "",\n'
                    "    lastLogCauseMessageMissing' = (not(withCause) or withoutMessage),",
                    "    lastLogCauseMessage' = \"\",\n    lastLogCauseMessageMissing' = true,",
                ),
            ),
            runs=("causeMessageStaysWithCauseTest",),
            violates=("causeMessageMatchesCause", "reportFailureWithCauseEmptyMessage"),
        ),
        # Regression: executeTask panic drops cause_message while keeping message.
        Mutant(
            "panic_cause_message_dropped",
            (
                (
                    '      lastLogCauseMessage\' = if (panics and not(withoutMessage)) "task-panic" else "",\n'
                    "      lastLogCauseMessageMissing' = (panics and withoutMessage),",
                    "      lastLogCauseMessage' = \"\",\n      lastLogCauseMessageMissing' = panics,",
                ),
            ),
            runs=("poolExecutesOffCallerAndCatchesPanicTest",),
            violates=("causeMessageMatchesCause", "executeTask"),
        ),
        # Before #1513: the executor the system shut down keeps serving tasks.
        Mutant(
            "shutdown_keeps_executor",
            (
                (
                    "    lastOutcome' = \"shutdown\",\n    executorLive' = false,",
                    "    lastOutcome' = \"shutdown\",\n    executorLive' = executorLive,",
                ),
                (
                    '      executorLive\' = (executorMode == "pool" and not(shutDown)),',
                    '      executorLive\' = (executorMode == "pool"),',
                ),
            ),
            runs=("shutdownRecreatesExecutorTest",),
            violates=("noTaskOnRetiredExecutor", "executeTask"),
        ),
    ),
)
