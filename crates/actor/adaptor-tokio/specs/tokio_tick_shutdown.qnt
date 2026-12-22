// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// The runtime stays alive and each step can return. A scheduler shutdown
// wakes the driver and joins its last step. Cancelling an idle actor driver
// lets another task on the runtime reply to a termination callback.
//
// In Pekko v2.0.0 `terminate()` returns at once (`ActorSystem.scala:1120-1134`)
// and the termination callbacks run on the dispatcher, chained by `andThen`
// (`ActorSystem.scala:1335-1363`), not on the caller's thread. Dropping the
// driver's Future on a tokio worker has no counterpart there: the drop of the
// Future drops the system, and the drop starts the termination and its
// callbacks. `cancelIdleDrive` is that drop. `handOffTermination` runs the
// termination off the worker, as the dispatcher does; `awaitReply` is the
// callback waiting for a reply from another task of the same runtime.
//
// Before #1142 the drop ran the termination in place, on the worker, and the
// callback waited inside the drop, so the replying task could never run.
// `dropBugTerminatesInline` is that drop; it is not in `step`.
module tokio_tick_shutdown {
  type Phase = Ready | InStep | Sleeping | Finished | ActorIdle | Dropped | CallbackRunning | AwaitingReply | CallbackReplied
  type Mode = JoinAndWake | ReturnEarly | LoseWake
  type State = {
    phase: Phase,
    mode: Mode,
    requested: bool,
    notified: bool,
    returned: bool,
    callbackOnWorker: bool,
    log: List[str],
  }

  var s: State

  action initWith(mode: Mode): bool = s' = {
    phase: Ready, mode: mode, requested: false,
    notified: false, returned: false, callbackOnWorker: false, log: List(),
  }

  action init = initWith(JoinAndWake)
  action initReturnEarly = initWith(ReturnEarly)
  action initLoseWake = initWith(LoseWake)

  action beginStep = all {
    s.phase == Ready, not(s.requested),
    s' = { ...s, phase: InStep, log: s.log.append("beginStep") },
  }

  action stepSleeps = all {
    s.phase == InStep,
    s' = { ...s, phase: Sleeping, log: s.log.append("stepSleeps") },
  }

  action sleepElapsed = all {
    s.phase == Sleeping, not(s.requested),
    s' = { ...s, phase: Ready },
  }

  action requestShutdown = all {
    not(s.requested),
    Set(Ready, InStep, Sleeping).contains(s.phase),
    s' = { ...s, requested: true, notified: s.mode != LoseWake, log: s.log.append("requestShutdown") },
  }

  action stopReady = all {
    s.phase == Ready, s.requested,
    s' = { ...s, phase: Finished, log: s.log.append("stopReady") },
  }

  action wakeSleeper = all {
    s.phase == Sleeping, s.requested, s.notified,
    s' = { ...s, phase: Finished, notified: false, log: s.log.append("wakeSleeper") },
  }

  action returnShutdown = all {
    s.requested, not(s.returned), s.phase == Finished or s.mode == ReturnEarly,
    s' = { ...s, returned: true, log: s.log.append("returnShutdown") },
  }

  action actorDriveIdles = all {
    s.phase == Ready, not(s.requested),
    s' = { ...s, phase: ActorIdle },
  }

  action cancelIdleDrive = all {
    s.phase == ActorIdle,
    s' = { ...s, phase: Dropped },
  }

  action handOffTermination = all {
    s.phase == Dropped,
    s' = { ...s, phase: CallbackRunning, callbackOnWorker: false },
  }

  // Before #1142: the drop terminates the system on the worker that dropped the Future.
  action dropBugTerminatesInline = all {
    s.phase == Dropped,
    s' = { ...s, phase: CallbackRunning, callbackOnWorker: true },
  }

  action awaitReply = all {
    s.phase == CallbackRunning,
    s' = { ...s, phase: AwaitingReply },
  }

  // The replying task runs on the worker, so it runs only while the worker is free.
  action replyToCallback = all {
    s.phase == AwaitingReply, not(s.callbackOnWorker),
    s' = { ...s, phase: CallbackReplied },
  }

  action finishCallback = all {
    s.phase == CallbackReplied,
    s' = { ...s, phase: Finished },
  }

  action step = any {
    beginStep, stepSleeps, sleepElapsed, requestShutdown, stopReady,
    wakeSleeper, returnShutdown, actorDriveIdles, cancelIdleDrive, handOffTermination, awaitReply,
    replyToCallback, finishCallback,
    all { s.phase == Finished, s.returned or not(s.requested), s' = s },
  }

  val joined = s.returned implies s.phase == Finished
  val closeWakesSleep = (s.phase == Sleeping and s.requested) implies s.notified
  // While the callback waits, the task that replies can run, so the termination completes.
  val cancellationKeepsWorkerFree = s.phase == AwaitingReply implies not(s.callbackOnWorker)
  val invariant = joined and closeWakesSleep and cancellationKeepsWorkerFree

  def has(event: str): bool = s.log.indices().exists(i => s.log[i] == event)
  val readyClose = has("stopReady")
  val sleepClose = has("wakeSleeper")
  val completedClose = has("returnShutdown")

  run shutdownDuringStepTest =
    init.then(beginStep).then(requestShutdown).then(stepSleeps).then(wakeSleeper).then(returnShutdown)
      .expect(joined and closeWakesSleep and completedClose)

  run shutdownDuringSleepTest =
    init.then(beginStep).then(stepSleeps).then(requestShutdown).then(wakeSleeper).then(returnShutdown)
      .expect(joined and closeWakesSleep and completedClose)

  run shutdownBeforeStepTest =
    init.then(requestShutdown).then(stopReady).then(returnShutdown).expect(joined and readyClose)

  run returnsBeforeJoinTest =
    initReturnEarly.then(beginStep).then(requestShutdown).then(returnShutdown)
      .expect(not(joined) and s.phase == InStep)

  run losesWakeTest =
    initLoseWake.then(beginStep).then(stepSleeps).then(requestShutdown)
      .expect(not(closeWakesSleep) and s.phase == Sleeping)

  run abortIdleDriveTest =
    init.then(actorDriveIdles).then(cancelIdleDrive).then(handOffTermination).then(awaitReply)
      .then(replyToCallback).then(finishCallback)
      .expect(invariant and s.phase == Finished)

  run inlineDropBlocksReplyTest =
    init.then(actorDriveIdles).then(cancelIdleDrive).then(dropBugTerminatesInline).then(awaitReply)
      .expect(not(cancellationKeepsWorkerFree) and not(invariant))
}
