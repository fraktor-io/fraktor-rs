// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Default dispatcher execution context (#1913;
// crates/actor/kernel/src/kernel/executor/dispatcher_execution_context.rs),
// read from Pekko v2.0.0:
// - `ActorSystem.executionContext` (`actor-typed/.../ActorSystem.scala:111`)
// - `Dispatcher.executeTask` (`actor/.../dispatch/Dispatcher.scala:103-113`)
// - `Dispatcher.registerForExecution` (`actor/.../dispatch/Dispatcher.scala:146-171`), whose
//   exception the cell of the receiver catches (`actor/.../actor/dungeon/Dispatch.scala:136-149`)
// - `TaskInvocation.run` (`actor/.../dispatch/AbstractDispatcher.scala:58-64`)
// - `MessageDispatcher.reportFailure` (`actor/.../dispatch/AbstractDispatcher.scala:220-224`)
//
// In `pool` mode (a boundary with threads), `executeTask` hands work to the
// default dispatcher's executor without blocking the caller, retries once on
// `RejectedExecution`, reports `org.apache.pekko.dispatch.Dispatcher` with
// `"executeTask was rejected twice!"`, and lets a second rejection reach the caller
// (`callerPanicked`: `executeTask` throws it, `execute` returns it as an `Err`).
// A task panic is caught by `TaskInvocation.run` and reported with log source
// `"TaskInvocation"` without unwinding to the caller. Explicit `reportFailure`
// reports with log source `"org.apache.pekko.dispatch.Dispatcher"`.
// In `inline` mode (`no_std` boundary without threads), tasks run inline while
// still catching panics and reporting `"TaskInvocation"`.
// After the system shut the executor down, a task makes it again, as
// `Dispatcher.shutdown` swaps in a fresh `LazyExecutorServiceDelegate`
// (`Dispatcher.scala:52-56, 146-150`, #1513); the shutdown that follows the
// task is `dispatcher_lifecycle.qnt`'s. `executors` counts the executors that
// ran a task of the run, in the order they first did, and `lastRanOn` names
// the one that ran the last task: before the shutdown one executor serves
// every task, and after it each task gets a new one, which shuts down once
// the task ends (the system's scheduler then refuses its timer).
// A report or a task panic without a message logs an Error whose message is
// missing, as `getMessage` is `null` (#1408): `lastLogMessageMissing` keeps it
// apart from a message that is empty text. `lastLogCauseMessage` and
// `lastLogCauseMessageMissing` track the cause's own message the same way. For a
// refusal they track why the executor refused. A task that is refused twice reports
// the exception of the first attempt (`Dispatcher.scala:112`), and the run of a
// mailbox that of the second one (`Dispatcher.scala:163`).
// An executor may keep a task and still fail, because it gets no thread for it.
// `executeTask` catches a `RejectedExecutionException` only (`Dispatcher.scala:103-113`), so
// this failure reaches the caller at once and nobody logs it. The task leaves the inhabitants
// (`AbstractDispatcher.scala:208-218`) and runs on the next thread that the executor gets.
// `kept` counts the tasks that a live executor kept so, and `keptRan` those of them that ran.
// `lastRetired` says that the executor of the last task was shut down after it, which the
// dispatcher does once the system has ended and no inhabitant is left.
module dispatcher_execution_context {
  var executorMode: str
  var shutDown: bool
  var pendingRejections: int
  var callerBlocked: bool
  var callerPanicked: bool
  var lastLogSource: str
  var lastLogMessage: str
  var lastLogMessageMissing: bool
  var lastLogHasCause: bool
  var lastLogCauseMessage: str
  var lastLogCauseMessageMissing: bool
  var lastRanOffCaller: bool
  var lastOutcome: str
  var executorLive: bool
  var executors: int
  var lastRanOn: int
  // The executors up to this one were shut down.
  var retired: int
  // What `execute` returned: "" for a task it took, "rejected" or "no-thread".
  var lastFailure: str
  var kept: int
  var keptRan: int
  var lastRetired: bool
  var bug: str

  action initWith(modeBug: str): bool = all {
    executorMode' = "pool",
    shutDown' = false,
    pendingRejections' = 0,
    callerBlocked' = false,
    callerPanicked' = false,
    lastLogSource' = "",
    lastLogMessage' = "",
    lastLogMessageMissing' = false,
    lastLogHasCause' = false,
    lastLogCauseMessage' = "",
    lastLogCauseMessageMissing' = false,
    lastRanOffCaller' = false,
    lastOutcome' = "",
    executorLive' = false,
    executors' = 0,
    lastRanOn' = 0,
    retired' = 0,
    lastFailure' = "",
    kept' = 0,
    keptRan' = 0,
    lastRetired' = false,
    bug' = modeBug,
  }

  action init = initWith("none")
  action initBugNoRejectionCause = initWith("no-rejection-cause")
  action initBugRepeatingUsesDispatcher = initWith("repeating-uses-dispatcher")
  action initBugReportUsesDispatcherId = initWith("report-uses-dispatcher-id")

  action initBugTaskReportsSecondRefusal = initWith("task-reports-second-refusal")
  action initBugRunReportsFirstRefusal = initWith("run-reports-first-refusal")

  action initBugNoThreadIsLogged = initWith("no-thread-is-logged")
  action initBugNoThreadIsARejection = initWith("no-thread-is-a-rejection")
  action initBugNoThreadKeepsInhabitant = initWith("no-thread-keeps-inhabitant")
  action initBugKeptTaskIsLost = initWith("kept-task-is-lost")

  action setMode(mode: str): bool = all {
    lastOutcome == "",
    mode == "pool" or mode == "inline",
    executorMode' = mode,
    shutDown' = shutDown,
    pendingRejections' = 0,
    callerBlocked' = false,
    callerPanicked' = false,
    lastLogSource' = "",
    lastLogMessage' = "",
    lastLogMessageMissing' = false,
    lastLogHasCause' = false,
    lastLogCauseMessage' = "",
    lastLogCauseMessageMissing' = false,
    lastRanOffCaller' = false,
    lastOutcome' = "",
    executorLive' = executorLive,
    executors' = executors,
    lastRanOn' = lastRanOn,
    retired' = retired,
    lastFailure' = "",
    kept' = kept,
    keptRan' = keptRan,
    lastRetired' = false,
    bug' = bug,
  }

  action setModeInline: bool = setMode("inline")

  action armRejections(count: int): bool = all {
    executorMode == "pool",
    not(shutDown),
    count >= 0 and count <= 2,
    executorMode' = executorMode,
    shutDown' = shutDown,
    pendingRejections' = count,
    callerBlocked' = callerBlocked,
    callerPanicked' = callerPanicked,
    lastLogSource' = lastLogSource,
    lastLogMessage' = lastLogMessage,
    lastLogMessageMissing' = lastLogMessageMissing,
    lastLogHasCause' = lastLogHasCause,
    lastLogCauseMessage' = lastLogCauseMessage,
    lastLogCauseMessageMissing' = lastLogCauseMessageMissing,
    lastRanOffCaller' = lastRanOffCaller,
    lastOutcome' = lastOutcome,
    executorLive' = executorLive,
    executors' = executors,
    lastRanOn' = lastRanOn,
    retired' = retired,
    lastFailure' = lastFailure,
    kept' = kept,
    keptRan' = keptRan,
    lastRetired' = lastRetired,
    bug' = bug,
  }

  action armOneRejection: bool = armRejections(1)
  action armTwoRejections: bool = armRejections(2)

  // A thread of the live executor runs the kept tasks first.
  val keptRanWithThread: int = if (bug == "kept-task-is-lost") keptRan else kept

  // The executor a task runs on: the live one, or a new one.
  pure def runsOn(live: bool, count: int): int = if (live) count else count + 1

  action executeTask(panics: bool): bool = runTask(panics, false)
  action executeTaskOk: bool = executeTask(false)
  action executeTaskPanicking: bool = executeTask(true)

  // A repeating scheduled task on `ActorSystem::execution_context()` that
  // panics (`dispatch/AbstractDispatcher.scala:55-64`, #2595).
  action executeRepeatingTaskPanicking: bool = all {
    not(shutDown),
    pendingRejections == 0,
    executorMode' = executorMode,
    shutDown' = shutDown,
    pendingRejections' = 0,
    callerBlocked' = false,
    callerPanicked' = false,
    lastLogSource' = if (bug == "repeating-uses-dispatcher") "org.apache.pekko.dispatch.Dispatcher" else "TaskInvocation",
    lastLogMessage' = "task-panic",
    lastLogMessageMissing' = false,
    lastLogHasCause' = true,
    lastLogCauseMessage' = "task-panic",
    lastLogCauseMessageMissing' = false,
    lastRanOffCaller' = executorMode == "pool",
    lastOutcome' = "task-panic",
    executorLive' = (executorMode == "pool" and not(shutDown)),
    executors' = if (executorMode == "pool") runsOn(executorLive, executors) else executors,
    lastRanOn' = if (executorMode == "pool") runsOn(executorLive, executors) else lastRanOn,
    retired' = retired,
    lastFailure' = "",
    kept' = kept,
    keptRan' = if (executorMode == "pool") keptRanWithThread else keptRan,
    lastRetired' = false,
    bug' = bug,
  }

  // A task that panics with a value that has no text, as a `Throwable` whose
  // `getMessage` is `null` (`AbstractDispatcher.scala:62`).
  action executeTaskPanickingWithoutMessage: bool = runTask(true, true)

  action runTask(panics: bool, withoutMessage: bool): bool = {
    val effectiveRejections = if (executorMode == "inline") 0 else pendingRejections
    if (effectiveRejections >= 2) all {
      executorMode' = executorMode,
      shutDown' = shutDown,
      pendingRejections' = pendingRejections - 2,
      callerBlocked' = false,
      callerPanicked' = true,
      lastLogSource' = "org.apache.pekko.dispatch.Dispatcher",
      lastLogMessage' = "executeTask was rejected twice!",
      lastLogMessageMissing' = false,
      lastLogHasCause' = bug != "no-rejection-cause",
      lastLogCauseMessage' = if (bug == "no-rejection-cause") ""
        else if (bug == "task-reports-second-refusal") "second refusal"
        else "first refusal",
      lastLogCauseMessageMissing' = bug == "no-rejection-cause",
      lastRanOffCaller' = false,
      lastOutcome' = "rejected-twice",
      executorLive' = executorLive,
      executors' = executors,
      lastRanOn' = lastRanOn,
      retired' = retired,
      lastFailure' = "rejected",
      kept' = kept,
      keptRan' = keptRan,
      lastRetired' = false,
      bug' = bug,
    } else all {
      executorMode' = executorMode,
      shutDown' = shutDown,
      pendingRejections' = 0,
      callerBlocked' = false,
      callerPanicked' = false,
      lastLogSource' = if (panics) "TaskInvocation" else "",
      lastLogMessage' = if (panics and not(withoutMessage)) "task-panic" else "",
      lastLogMessageMissing' = (panics and withoutMessage),
      lastLogHasCause' = panics,
      lastLogCauseMessage' = if (panics and not(withoutMessage)) "task-panic" else "",
      lastLogCauseMessageMissing' = (panics and withoutMessage),
      lastRanOffCaller' = executorMode == "pool",
      lastOutcome' = if (panics) "task-panic" else "ok",
      executorLive' = (executorMode == "pool" and not(shutDown)),
      executors' = if (executorMode == "pool") runsOn(executorLive, executors) else executors,
      lastRanOn' = if (executorMode == "pool") runsOn(executorLive, executors) else lastRanOn,
      retired' = retired,
      lastFailure' = "",
      kept' = kept,
      keptRan' = if (executorMode == "pool") keptRanWithThread else keptRan,
      lastRetired' = (executorMode == "pool" and shutDown),
      bug' = bug,
    }
  }

  // A task that the executor keeps without a thread, also when the executor refused it once
  // before. The model says nothing of such a task once the system has ended: the executor
  // is shut down with it.
  action executeTaskWithoutThread: bool = all {
    executorMode == "pool",
    pendingRejections <= 1,
    executorMode' = executorMode,
    shutDown' = shutDown,
    pendingRejections' = 0,
    callerBlocked' = false,
    callerPanicked' = true,
    lastLogSource' = if (bug == "no-thread-is-logged") "org.apache.pekko.dispatch.Dispatcher" else "",
    lastLogMessage' = "",
    lastLogMessageMissing' = false,
    lastLogHasCause' = false,
    lastLogCauseMessage' = "",
    lastLogCauseMessageMissing' = false,
    lastRanOffCaller' = false,
    lastOutcome' = "no-thread",
    executorLive' = executorLive,
    executors' = executors,
    lastRanOn' = lastRanOn,
    retired' = retired,
    lastFailure' = if (bug == "no-thread-is-a-rejection") "rejected" else "no-thread",
    kept' = if (shutDown) kept else kept + 1,
    keptRan' = keptRan,
    lastRetired' = (shutDown and bug != "no-thread-keeps-inhabitant"),
    bug' = bug,
  }

  // A message to an idle actor of the default dispatcher whose run is refused twice.
  // The sender goes on.
  action sendRefusedTwice: bool = all {
    executorMode == "pool",
    pendingRejections == 2,
    executorMode' = executorMode,
    shutDown' = shutDown,
    pendingRejections' = 0,
    callerBlocked' = false,
    callerPanicked' = false,
    lastLogSource' = "org.apache.pekko.dispatch.Dispatcher",
    lastLogMessage' = "registerForExecution was rejected twice!",
    lastLogMessageMissing' = false,
    lastLogHasCause' = true,
    lastLogCauseMessage' = if (bug == "run-reports-first-refusal") "first refusal" else "second refusal",
    lastLogCauseMessageMissing' = false,
    lastRanOffCaller' = false,
    lastOutcome' = "run-rejected-twice",
    executorLive' = executorLive,
    executors' = executors,
    lastRanOn' = lastRanOn,
    retired' = retired,
    lastFailure' = "",
    kept' = kept,
    keptRan' = keptRan,
    lastRetired' = false,
    bug' = bug,
  }

  action reportFailure: bool = report("report-failure", false, false)

  // `reportFailure(t)` with `t.getMessage` empty text or `null`
  // (`AbstractDispatcher.scala:223`).
  action reportFailureWithEmptyMessage: bool = report("", false, false)
  action reportFailureWithoutMessage: bool = report("", true, false)
  action reportFailureWithCause: bool = report("report-failure", false, true)
  action reportFailureWithCauseEmptyMessage: bool = report("", false, true)
  action reportFailureWithCauseWithoutMessage: bool = report("", true, true)

  action report(text: str, withoutMessage: bool, withCause: bool): bool = all {
    executorMode' = executorMode,
    shutDown' = shutDown,
    pendingRejections' = pendingRejections,
    callerBlocked' = false,
    callerPanicked' = false,
    lastLogSource' = if (bug == "report-uses-dispatcher-id") "pekko.actor.default-dispatcher" else "org.apache.pekko.dispatch.Dispatcher",
    lastLogMessage' = text,
    lastLogMessageMissing' = withoutMessage,
    lastLogHasCause' = withCause,
    lastLogCauseMessage' = if (withCause) text else "",
    lastLogCauseMessageMissing' = (not(withCause) or withoutMessage),
    lastRanOffCaller' = lastRanOffCaller,
    lastOutcome' = "report-failure",
    executorLive' = executorLive,
    executors' = executors,
    lastRanOn' = lastRanOn,
    retired' = retired,
    lastFailure' = "",
    kept' = kept,
    keptRan' = keptRan,
    lastRetired' = false,
    bug' = bug,
  }

  // The end of the system hands the last runs of its actors to the executor, so the
  // kept tasks get their thread.
  action shutdown: bool = all {
    executorMode' = executorMode,
    shutDown' = true,
    pendingRejections' = 0,
    callerBlocked' = false,
    callerPanicked' = false,
    lastLogSource' = "",
    lastLogMessage' = "",
    lastLogMessageMissing' = false,
    lastLogHasCause' = false,
    lastLogCauseMessage' = "",
    lastLogCauseMessageMissing' = false,
    lastRanOffCaller' = lastRanOffCaller,
    lastOutcome' = "shutdown",
    executorLive' = false,
    executors' = executors,
    lastRanOn' = lastRanOn,
    retired' = if (executorLive) executors else retired,
    lastFailure' = "",
    kept' = kept,
    keptRan' = keptRanWithThread,
    lastRetired' = false,
    bug' = bug,
  }

  action step = any {
    setModeInline,
    armOneRejection,
    armTwoRejections,
    executeTaskOk,
    executeTaskPanicking,
    executeTaskPanickingWithoutMessage,
    executeRepeatingTaskPanicking,
    executeTaskWithoutThread,
    sendRefusedTwice,
    reportFailure,
    reportFailureWithEmptyMessage,
    reportFailureWithoutMessage,
    reportFailureWithCause,
    reportFailureWithCauseEmptyMessage,
    reportFailureWithCauseWithoutMessage,
    shutdown,
  }

  // A task never runs on an executor the system shut down.
  val noTaskOnRetiredExecutor: bool =
    (executorMode == "pool" and (lastOutcome == "ok" or lastOutcome == "task-panic")) implies lastRanOn > retired

  // A missing message is logged as missing, never as text.
  val missingMessageIsNotText: bool = lastLogMessageMissing implies all {
    lastLogMessage == "",
    lastOutcome == "report-failure" or lastOutcome == "task-panic",
  }

  // A missing cause message is logged as missing, never as text.
  val missingCauseMessageIsNotText: bool = lastLogCauseMessageMissing implies all {
    lastLogCauseMessage == "",
    lastOutcome == "report-failure" or lastOutcome == "task-panic",
  }

  // When a logged Error carries a cause, its cause message agrees with the
  // event message (present with the same text, or both missing); without a
  // cause, a logged Error carries no cause message.
  val causeMessageMatchesCause: bool = all {
    lastOutcome == "task-panic" implies all {
      lastLogHasCause,
      lastLogCauseMessageMissing == lastLogMessageMissing,
      lastLogCauseMessage == lastLogMessage,
    },
    lastOutcome == "rejected-twice" implies all {
      lastLogHasCause,
      not(lastLogCauseMessageMissing),
      lastLogCauseMessage == "first refusal",
    },
    lastOutcome == "run-rejected-twice" implies all {
      lastLogHasCause,
      not(lastLogCauseMessageMissing),
      lastLogCauseMessage == "second refusal",
    },
    lastOutcome == "report-failure" implies (
      if (lastLogHasCause) all {
        lastLogCauseMessageMissing == lastLogMessageMissing,
        lastLogCauseMessage == lastLogMessage,
      } else all {
        lastLogCauseMessageMissing,
        lastLogCauseMessage == "",
      }
    ),
  }

  // A task that is kept without a thread fails for the caller alone, and leaves the inhabitants.
  val threadlessTaskFailsUnlogged: bool = lastOutcome == "no-thread" implies all {
    callerPanicked,
    lastFailure == "no-thread",
    lastLogSource == "",
    not(lastLogHasCause),
    lastRetired == shutDown,
  }

  // No kept task still waits once a thread has run a later one, or the system has ended.
  val keptTasksRunWithNextThread: bool = all {
    keptRan <= kept,
    (executorMode == "pool" and (lastOutcome == "ok" or lastOutcome == "task-panic" or lastOutcome == "shutdown"))
      implies keptRan == kept,
  }

  val invariant = all {
    threadlessTaskFailsUnlogged,
    keptTasksRunWithNextThread,
    callerPanicked == (lastFailure != ""),
    noTaskOnRetiredExecutor,
    not(callerBlocked),
    lastOutcome == "ok" implies all {
      not(callerPanicked),
      lastLogSource == "",
      executorMode == "pool" implies lastRanOffCaller,
    },
    lastOutcome == "task-panic" implies all {
      not(callerPanicked),
      lastLogSource == "TaskInvocation",
      executorMode == "pool" implies lastRanOffCaller,
    },
    lastOutcome == "rejected-twice" implies all {
      callerPanicked,
      lastLogSource == "org.apache.pekko.dispatch.Dispatcher",
      lastLogMessage == "executeTask was rejected twice!",
    },
    lastOutcome == "run-rejected-twice" implies all {
      not(callerPanicked),
      lastLogSource == "org.apache.pekko.dispatch.Dispatcher",
      lastLogMessage == "registerForExecution was rejected twice!",
    },
    lastRanOn <= executors,
    lastOutcome == "report-failure" implies all {
      not(callerPanicked),
      lastLogSource == "org.apache.pekko.dispatch.Dispatcher",
    },
    missingMessageIsNotText,
    missingCauseMessageIsNotText,
    causeMessageMatchesCause,
  }

  run poolExecutesOffCallerAndCatchesPanicTest = init
    .then(executeTask(false))
    .then(executeTask(true))
    .then(reportFailure)
    .expect(invariant and lastLogSource == "org.apache.pekko.dispatch.Dispatcher")

  run retryOnceAcceptsAndDoubleRejectionPanicsTest = init
    .then(armRejections(1))
    .then(executeTask(false))
    .then(armRejections(2))
    .then(executeTask(false))
    .expect(
      invariant
        and callerPanicked
        and lastLogSource == "org.apache.pekko.dispatch.Dispatcher"
        and lastLogHasCause
        and lastLogCauseMessage == "first refusal"
    )

  run refusedRunReportsTheSecondRefusalTest = init
    .then(armRejections(2))
    .then(sendRefusedTwice)
    .expect(invariant and not(callerPanicked) and lastLogCauseMessage == "second refusal")

  run taskReportsSecondRefusalViolatesTest = initBugTaskReportsSecondRefusal
    .then(armRejections(2))
    .then(executeTask(false))
    .expect(not(causeMessageMatchesCause))

  run runReportsFirstRefusalViolatesTest = initBugRunReportsFirstRefusal
    .then(armRejections(2))
    .then(sendRefusedTwice)
    .expect(not(causeMessageMatchesCause))

  run threadlessTaskReachesTheCallerAndRunsLaterTest = init
    .then(executeTaskWithoutThread)
    .expect(invariant and callerPanicked and lastFailure == "no-thread" and lastLogSource == "" and keptRan == 0)
    .then(armRejections(1))
    .then(executeTaskWithoutThread)
    .expect(invariant and lastFailure == "no-thread" and lastLogSource == "" and kept == 2 and keptRan == 0)
    .then(executeTask(false))
    .expect(invariant and not(callerPanicked) and keptRan == 2)

  run endOfTheSystemRunsKeptTasksTest = init
    .then(executeTaskWithoutThread)
    .then(shutdown)
    .expect(invariant and keptRan == 1)
    .then(executeTaskWithoutThread)
    .expect(invariant and lastRetired and kept == 1)

  run noThreadIsLoggedViolatesTest = initBugNoThreadIsLogged
    .then(executeTaskWithoutThread)
    .expect(not(threadlessTaskFailsUnlogged))

  run noThreadIsARejectionViolatesTest = initBugNoThreadIsARejection
    .then(executeTaskWithoutThread)
    .expect(not(threadlessTaskFailsUnlogged))

  run noThreadKeepsInhabitantViolatesTest = initBugNoThreadKeepsInhabitant
    .then(shutdown)
    .then(executeTaskWithoutThread)
    .expect(not(threadlessTaskFailsUnlogged))

  run keptTaskIsLostViolatesTest = initBugKeptTaskIsLost
    .then(executeTaskWithoutThread)
    .then(executeTask(false))
    .expect(not(keptTasksRunWithNextThread))

  run repeatingTaskPanicUsesTaskInvocationTest = init
    .then(executeRepeatingTaskPanicking)
    .expect(invariant and not(callerPanicked) and lastLogSource == "TaskInvocation" and lastLogHasCause)

  run shutdownRecreatesExecutorTest = init
    .then(executeTask(false))
    .then(shutdown)
    .then(executeTask(false))
    .expect(invariant and not(callerPanicked) and lastOutcome == "ok" and lastRanOffCaller and lastRanOn == 2)

  run inlineModeRunsAndCatchesPanicTest = init
    .then(setMode("inline"))
    .then(executeTask(false))
    .then(executeTask(true))
    .expect(invariant and not(lastRanOffCaller) and lastLogSource == "TaskInvocation")

  run missingAndEmptyMessagesStayApartTest = init
    .then(reportFailureWithoutMessage)
    .expect(invariant and lastLogMessageMissing and lastLogMessage == "")
    .then(reportFailureWithEmptyMessage)
    .expect(invariant and not(lastLogMessageMissing) and lastLogMessage == "")
    .then(executeTaskPanickingWithoutMessage)
    .expect(invariant and lastLogMessageMissing and lastLogSource == "TaskInvocation")
    .then(executeTask(true))
    .expect(invariant and not(lastLogMessageMissing) and lastLogMessage == "task-panic")

  run causeMessageStaysWithCauseTest = init
    .then(reportFailureWithCause)
    .expect(invariant and not(lastLogCauseMessageMissing) and lastLogCauseMessage == "report-failure")
    .then(reportFailureWithCauseEmptyMessage)
    .expect(invariant and not(lastLogCauseMessageMissing) and lastLogCauseMessage == "")
    .then(reportFailureWithCauseWithoutMessage)
    .expect(invariant and lastLogCauseMessageMissing and lastLogCauseMessage == "")
    .then(executeTask(true))
    .expect(invariant and not(lastLogCauseMessageMissing) and lastLogCauseMessage == "task-panic")
    .then(executeTaskPanickingWithoutMessage)
    .expect(invariant and lastLogCauseMessageMissing and lastLogCauseMessage == "")
}
