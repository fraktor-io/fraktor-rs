// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// Interpreter-level `tryAbort` on `StreamSupervisor` stop (`ActorGraphInterpreter.scala:887-942,1074-1079`).
//
// Models:
// 1. Interpreter-level abort hook registration regardless of whether any stage owns a `FunctionRef`.
// 2. `tryAbort` runs `postStop` on started internal stages without propagating `onUpstreamFailure`,
//    so an intermediate `RecoverStage` cannot swallow `AbruptTerminationError`. The graphs here have
//    no input boundary; `graph_interpreter_abort.qnt` has the abort of a graph with one.
// 3. Output boundary receives `AbruptTerminationError` at most once and never after normal
//    completion, normal failure, or downstream cancellation.
// 4. Hook release on normal completion, finish, or drop prevents hook leaks.

module supervisor_interpreter_abort {
  var supervisorStopped: bool
  var graphHasActorRef: bool
  var hasRecoverStage: bool
  var interpreterState: str
  var hookRegistered: bool
  var abortQueued: bool
  var sourcePostStopCount: int
  var recoverPostStopCount: int
  var recoverSawFailure: bool
  var boundaryTerminal: str
  var boundaryAbruptCount: int
  var lastAction: str

  action initWith(withRef: bool, withRecover: bool): bool = all {
    supervisorStopped' = false,
    graphHasActorRef' = withRef,
    hasRecoverStage' = withRecover,
    interpreterState' = "Created",
    hookRegistered' = true,
    abortQueued' = false,
    sourcePostStopCount' = 0,
    recoverPostStopCount' = 0,
    recoverSawFailure' = false,
    boundaryTerminal' = "None",
    boundaryAbruptCount' = 0,
    lastAction' = "initWith",
  }

  action init = any {
    initWith(true, true),
    initWith(true, false),
    initWith(false, true),
    initWith(false, false),
  }

  action startInterpreter = all {
    interpreterState == "Created",
    interpreterState' = "Running",
    supervisorStopped' = supervisorStopped,
    graphHasActorRef' = graphHasActorRef,
    hasRecoverStage' = hasRecoverStage,
    hookRegistered' = hookRegistered,
    abortQueued' = abortQueued,
    sourcePostStopCount' = sourcePostStopCount,
    recoverPostStopCount' = recoverPostStopCount,
    recoverSawFailure' = recoverSawFailure,
    boundaryTerminal' = boundaryTerminal,
    boundaryAbruptCount' = boundaryAbruptCount,
    lastAction' = "startInterpreter",
  }

  action stopSupervisor = all {
    not(supervisorStopped),
    supervisorStopped' = true,
    hookRegistered' = false,
    abortQueued' = if (hookRegistered) true else abortQueued,
    graphHasActorRef' = graphHasActorRef,
    hasRecoverStage' = hasRecoverStage,
    interpreterState' = interpreterState,
    sourcePostStopCount' = sourcePostStopCount,
    recoverPostStopCount' = recoverPostStopCount,
    recoverSawFailure' = recoverSawFailure,
    boundaryTerminal' = boundaryTerminal,
    boundaryAbruptCount' = boundaryAbruptCount,
    lastAction' = "stopSupervisor",
  }

  action deliverAbort = all {
    abortQueued,
    abortQueued' = false,
    if (interpreterState == "Completed" or interpreterState == "Finished") all {
      interpreterState' = interpreterState,
      hookRegistered' = hookRegistered,
      sourcePostStopCount' = sourcePostStopCount,
      recoverPostStopCount' = recoverPostStopCount,
      recoverSawFailure' = recoverSawFailure,
      boundaryTerminal' = boundaryTerminal,
      boundaryAbruptCount' = boundaryAbruptCount,
    } else all {
      interpreterState' = "Finished",
      hookRegistered' = false,
      sourcePostStopCount' = if (interpreterState == "Running") sourcePostStopCount + 1 else sourcePostStopCount,
      recoverPostStopCount' = if (interpreterState == "Running" and hasRecoverStage) recoverPostStopCount + 1 else recoverPostStopCount,
      recoverSawFailure' = recoverSawFailure,
      boundaryTerminal' = if (boundaryTerminal == "None") "Abrupt" else boundaryTerminal,
      boundaryAbruptCount' = if (boundaryTerminal == "None") boundaryAbruptCount + 1 else boundaryAbruptCount,
    },
    supervisorStopped' = supervisorStopped,
    graphHasActorRef' = graphHasActorRef,
    hasRecoverStage' = hasRecoverStage,
    lastAction' = "deliverAbort",
  }

  action completeNormally = all {
    interpreterState == "Running",
    interpreterState' = "Completed",
    hookRegistered' = false,
    sourcePostStopCount' = sourcePostStopCount + 1,
    recoverPostStopCount' = if (hasRecoverStage) recoverPostStopCount + 1 else recoverPostStopCount,
    boundaryTerminal' = "Complete",
    supervisorStopped' = supervisorStopped,
    graphHasActorRef' = graphHasActorRef,
    hasRecoverStage' = hasRecoverStage,
    abortQueued' = abortQueued,
    recoverSawFailure' = recoverSawFailure,
    boundaryAbruptCount' = boundaryAbruptCount,
    lastAction' = "completeNormally",
  }

  action failNormally = all {
    interpreterState == "Running",
    interpreterState' = "Completed",
    hookRegistered' = false,
    sourcePostStopCount' = sourcePostStopCount + 1,
    recoverPostStopCount' = if (hasRecoverStage) recoverPostStopCount + 1 else recoverPostStopCount,
    recoverSawFailure' = if (hasRecoverStage) true else recoverSawFailure,
    boundaryTerminal' = if (hasRecoverStage) "Complete" else "NormalFailure",
    supervisorStopped' = supervisorStopped,
    graphHasActorRef' = graphHasActorRef,
    hasRecoverStage' = hasRecoverStage,
    abortQueued' = abortQueued,
    boundaryAbruptCount' = boundaryAbruptCount,
    lastAction' = "failNormally",
  }

  action cancelDownstream = all {
    interpreterState == "Running",
    interpreterState' = "Completed",
    hookRegistered' = false,
    sourcePostStopCount' = sourcePostStopCount + 1,
    recoverPostStopCount' = if (hasRecoverStage) recoverPostStopCount + 1 else recoverPostStopCount,
    boundaryTerminal' = "Cancelled",
    supervisorStopped' = supervisorStopped,
    graphHasActorRef' = graphHasActorRef,
    hasRecoverStage' = hasRecoverStage,
    abortQueued' = abortQueued,
    recoverSawFailure' = recoverSawFailure,
    boundaryAbruptCount' = boundaryAbruptCount,
    lastAction' = "cancelDownstream",
  }

  action dropInterpreter = all {
    interpreterState != "Finished",
    interpreterState' = "Finished",
    hookRegistered' = false,
    abortQueued' = false,
    supervisorStopped' = supervisorStopped,
    graphHasActorRef' = graphHasActorRef,
    hasRecoverStage' = hasRecoverStage,
    sourcePostStopCount' = sourcePostStopCount,
    recoverPostStopCount' = recoverPostStopCount,
    recoverSawFailure' = recoverSawFailure,
    boundaryTerminal' = boundaryTerminal,
    boundaryAbruptCount' = boundaryAbruptCount,
    lastAction' = "dropInterpreter",
  }

  action idle = all {
    supervisorStopped,
    not(abortQueued),
    interpreterState == "Finished",
    supervisorStopped' = supervisorStopped,
    graphHasActorRef' = graphHasActorRef,
    hasRecoverStage' = hasRecoverStage,
    interpreterState' = interpreterState,
    hookRegistered' = hookRegistered,
    abortQueued' = abortQueued,
    sourcePostStopCount' = sourcePostStopCount,
    recoverPostStopCount' = recoverPostStopCount,
    recoverSawFailure' = recoverSawFailure,
    boundaryTerminal' = boundaryTerminal,
    boundaryAbruptCount' = boundaryAbruptCount,
    lastAction' = "idle",
  }

  action step = any {
    startInterpreter,
    stopSupervisor,
    deliverAbort,
    completeNormally,
    failNormally,
    cancelDownstream,
    dropInterpreter,
    idle,
  }

  val postStopAtMostOnce =
    sourcePostStopCount <= 1 and recoverPostStopCount <= 1

  val abruptAtMostOnce =
    boundaryAbruptCount <= 1

  val terminalExcludesAbrupt =
    (boundaryTerminal == "Complete" or boundaryTerminal == "NormalFailure" or boundaryTerminal == "Cancelled")
      implies boundaryAbruptCount == 0

  val abruptNeverSwallowedByRecover =
    boundaryTerminal == "Abrupt" implies not(recoverSawFailure)

  val noHookLeakAfterTerminal =
    (interpreterState == "Completed" or interpreterState == "Finished") implies not(hookRegistered)

  val invariant = all {
    postStopAtMostOnce,
    abruptAtMostOnce,
    terminalExcludesAbrupt,
    abruptNeverSwallowedByRecover,
    noHookLeakAfterTerminal,
  }

  run supervisorStopWithRecoverAbortsBoundaryTest =
    initWith(true, true)
      .then(startInterpreter)
      .then(stopSupervisor)
      .then(deliverAbort)
      .then(all {
        assert(boundaryTerminal == "Abrupt"),
        assert(boundaryAbruptCount == 1),
        assert(not(recoverSawFailure)),
        assert(sourcePostStopCount == 1),
        assert(recoverPostStopCount == 1),
        assert(not(hookRegistered)),
        supervisorStopped' = supervisorStopped,
        graphHasActorRef' = graphHasActorRef,
        hasRecoverStage' = hasRecoverStage,
        interpreterState' = interpreterState,
        hookRegistered' = hookRegistered,
        abortQueued' = abortQueued,
        sourcePostStopCount' = sourcePostStopCount,
        recoverPostStopCount' = recoverPostStopCount,
        recoverSawFailure' = recoverSawFailure,
        boundaryTerminal' = boundaryTerminal,
        boundaryAbruptCount' = boundaryAbruptCount,
        lastAction' = lastAction,
      })

  run supervisorStopWithoutRefAbortsBoundaryTest =
    initWith(false, false)
      .then(startInterpreter)
      .then(stopSupervisor)
      .then(deliverAbort)
      .then(all {
        assert(boundaryTerminal == "Abrupt"),
        assert(boundaryAbruptCount == 1),
        assert(sourcePostStopCount == 1),
        assert(not(hookRegistered)),
        supervisorStopped' = supervisorStopped,
        graphHasActorRef' = graphHasActorRef,
        hasRecoverStage' = hasRecoverStage,
        interpreterState' = interpreterState,
        hookRegistered' = hookRegistered,
        abortQueued' = abortQueued,
        sourcePostStopCount' = sourcePostStopCount,
        recoverPostStopCount' = recoverPostStopCount,
        recoverSawFailure' = recoverSawFailure,
        boundaryTerminal' = boundaryTerminal,
        boundaryAbruptCount' = boundaryAbruptCount,
        lastAction' = lastAction,
      })

  run completedGraphIgnoresLateSupervisorStopTest =
    initWith(true, false)
      .then(startInterpreter)
      .then(completeNormally)
      .then(stopSupervisor)
      .then(all {
        assert(boundaryTerminal == "Complete"),
        assert(boundaryAbruptCount == 0),
        assert(not(abortQueued)),
        assert(not(hookRegistered)),
        supervisorStopped' = supervisorStopped,
        graphHasActorRef' = graphHasActorRef,
        hasRecoverStage' = hasRecoverStage,
        interpreterState' = interpreterState,
        hookRegistered' = hookRegistered,
        abortQueued' = abortQueued,
        sourcePostStopCount' = sourcePostStopCount,
        recoverPostStopCount' = recoverPostStopCount,
        recoverSawFailure' = recoverSawFailure,
        boundaryTerminal' = boundaryTerminal,
        boundaryAbruptCount' = boundaryAbruptCount,
        lastAction' = lastAction,
      })

  run supervisorStoppedBeforeInitAbortsOnDrainTest =
    initWith(false, true)
      .then(stopSupervisor)
      .then(deliverAbort)
      .then(all {
        assert(boundaryTerminal == "Abrupt"),
        assert(boundaryAbruptCount == 1),
        assert(sourcePostStopCount == 0),
        assert(recoverPostStopCount == 0),
        assert(not(hookRegistered)),
        supervisorStopped' = supervisorStopped,
        graphHasActorRef' = graphHasActorRef,
        hasRecoverStage' = hasRecoverStage,
        interpreterState' = interpreterState,
        hookRegistered' = hookRegistered,
        abortQueued' = abortQueued,
        sourcePostStopCount' = sourcePostStopCount,
        recoverPostStopCount' = recoverPostStopCount,
        recoverSawFailure' = recoverSawFailure,
        boundaryTerminal' = boundaryTerminal,
        boundaryAbruptCount' = boundaryAbruptCount,
        lastAction' = lastAction,
      })
}
