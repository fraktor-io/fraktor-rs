// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What the executor on a given execution context does when the context fails to take a task (#3040).
//
// - The outermost `execute` of a caller answers for its own task. It returns a refusal with the task,
//   and the dispatcher tries it again. When the context has no thread, it keeps the task and the call
//   says so.
// - A task that the caller submits from inside another one waits for the outermost call, so its own
//   call has returned when the context gets it. The executor then does what the dispatcher would do:
//   it tries a refused task once more, and has the context report the second refusal.
// - A waiting task without a thread is reported at once and never tried again, because the context has
//   it. It runs when the context finds a thread.
// - However the tasks end, the tasks behind them get their turn, and a caller that is back is no longer
//   listed.
//
// One caller is enough, because no caller leaves a task to another one
// (`given_execution_context_contract.qnt`). A context that unwinds is outside the model.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:146-171, actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:610-622, actor/src/main/scala/org/apache/pekko/dispatch/BatchingExecutor.scala:67-148
// spec: actor-tests/src/test/scala/org/apache/pekko/dispatch/DispatchFailureReportingSpec.scala:62-95
// Differences: Pekko throws the second refusal of `ec.execute` to whoever submits the task. A task that
// waits here, as in the batch of a thread, has nobody left to throw to, so its failure is only reported.
// Pekko leaves open what becomes of a batch whose submission fails (BatchingExecutor.scala:80).
module execution_context_refusal_rules {
  // Where the caller is: outside of `execute`, asking the context to take a task, or inside of a task.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:618
  type Place = Outside | Asked | Inside

  // What the last outermost call gave its caller. `Open` says that it has not returned.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:153-170
  type Outcome = NotCalled | Open | Taken | Refused | Threadless

  // The tasks have the numbers in which they were submitted, and `running` is the one that the caller is
  // inside of. `offers` counts the `execute` calls of the context, `gone` the tasks that were dropped
  // before they ran, and `kept` those that the context holds without a thread. `outermost`, `again`,
  // `returned`, `firstRefusals` and `lateKept` are ghosts: the task at hand is that of the outermost
  // call, the context is asked for it again, the refusals that a call returned, the first refusals of
  // waiting tasks, and the waiting tasks that the context kept.
  // fraktor-added: one record for the caller, its tasks and the context.
  type Contract = {
    place: Place, outcome: Outcome, isListed: bool, running: int, waiting: int, submitted: int, offers: int,
    ran: int, gone: int, kept: int, rejectedReports: int, threadlessReports: int,
    outermost: bool, again: bool, returned: int, firstRefusals: int, lateKept: int
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:618
  pure def everyTaskIsSomewhere(c: Contract): bool =
    c.submitted == c.ran + c.gone + c.kept + c.waiting + (if (c.place == Asked) 1 else 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:153-170
  pure def everyFailureIsTold(c: Contract): bool = and {
    c.gone == c.returned + c.rejectedReports,
    c.lateKept == c.threadlessReports,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:153-170
  pure def retriedOnceAfterARefusal(c: Contract): bool = and {
    c.offers == c.submitted - c.waiting + c.firstRefusals,
    c.rejectedReports <= c.firstRefusals,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:618
  pure def theCallAnswersForItsOwnTask(c: Contract): bool = and {
    c.outcome.in(Set(Refused, Threadless)) implies c.outermost,
    c.again implies not(c.outermost),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/BatchingExecutor.scala:75-84
  pure def aCallerThatIsBackLeavesNothing(c: Contract): bool = and {
    c.isListed iff c.place != Outside,
    c.outcome == Open iff c.place != Outside,
    c.place == Outside implies c.waiting == 0,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/BatchingExecutor.scala:138-148
  pure def tasksRunInTheirOrder(c: Contract): bool =
    c.running == (if (c.place == Inside) c.submitted - c.waiting else 0)

  // fraktor-added: every rule of the contract.
  pure def contractHolds(c: Contract): bool = and {
    everyTaskIsSomewhere(c),
    everyFailureIsTold(c),
    retriedOnceAfterARefusal(c),
    theCallAnswersForItsOwnTask(c),
    aCallerThatIsBackLeavesNothing(c),
    tasksRunInTheirOrder(c),
  }
}

module execution_context_refusal_boundary {
  import execution_context_refusal_rules.*

  // fraktor-added: a bound on the tasks of one walk.
  pure val MAX_TASKS: int = 3

  // fraktor-added: the state of the contract. The replay compares it without the ghosts.
  type State = {
    place: Place, outcome: Outcome, isListed: bool, running: int, waiting: int, submitted: int, offers: int,
    ran: int, gone: int, kept: int, rejectedReports: int, threadlessReports: int,
    outermost: bool, again: bool, returned: int, firstRefusals: int, lateKept: int
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: a caller before its first call.
  pure val initial: State = {
    place: Outside, outcome: NotCalled, isListed: false, running: 0, waiting: 0, submitted: 0, offers: 0,
    ran: 0, gone: 0, kept: 0, rejectedReports: 0, threadlessReports: 0,
    outermost: false, again: false, returned: 0, firstRefusals: 0, lateKept: 0,
  }

  // The task at hand is over. The context gets the one that waits longest, or the outermost call returns.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/BatchingExecutor.scala:138-148
  pure def passedOn(s: State): State =
    if (s.waiting > 0) {
      ...s, place: Asked, running: 0, waiting: s.waiting - 1, offers: s.offers + 1, outermost: false, again: false,
    }
    else { ...s, place: Outside, outcome: Taken, isListed: false, running: 0, again: false }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:153-170
  pure def refused(s: State): State =
    if (s.outermost) { ...passedOn(s), outcome: Refused, gone: s.gone + 1, returned: s.returned + 1 }
    else if (s.again) { ...passedOn(s), gone: s.gone + 1, rejectedReports: s.rejectedReports + 1 }
    else { ...s, again: true, offers: s.offers + 1, firstRefusals: s.firstRefusals + 1 }

  // Only a `RejectedExecutionException` is caught. The error of a thread that does not start is not.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:153-170
  pure def keptAside(s: State): State =
    if (s.outermost) { ...passedOn(s), outcome: Threadless, kept: s.kept + 1 }
    else {
      ...passedOn(s), kept: s.kept + 1, threadlessReports: s.threadlessReports + 1, lateKept: s.lateKept + 1,
    }

  // fraktor-added: every walk starts outside of `execute`.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:618
  action callFromOutside: bool = all {
    state.place == Outside,
    state.submitted < MAX_TASKS,
    state' = {
      ...state, place: Asked, outcome: Open, isListed: true, submitted: state.submitted + 1,
      offers: state.offers + 1, outermost: true,
    },
  }

  // The context runs the task on the stack of the caller.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:618
  action takeTask: bool = all {
    state.place == Asked,
    state' = { ...state, place: Inside, running: state.submitted - state.waiting, ran: state.ran + 1 },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/BatchingExecutor.scala:138-148
  action submitFromInside: bool = all {
    state.place == Inside,
    state.submitted < MAX_TASKS,
    state' = { ...state, submitted: state.submitted + 1, waiting: state.waiting + 1 },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/BatchingExecutor.scala:138-148
  action leaveTask: bool = all { state.place == Inside, state' = passedOn(state) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:153-170
  action refuse: bool = all { state.place == Asked, state' = refused(state) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:153-170
  action keepWithoutThread: bool = all { state.place == Asked, state' = keptAside(state) }

  // The context has a thread for the task that it has kept longest.
  // fraktor-added: an executor that keeps a task may find a thread for it later.
  action runKept: bool = all { state.kept > 0, state' = { ...state, kept: state.kept - 1, ran: state.ran + 1 } }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    callFromOutside, takeTask, submitFromInside, leaveTask, refuse, keepWithoutThread, runKept,
  }

  // fraktor-added: a mutant answers for a task that waited with another state.
  action mutantWaiting(when: bool, after: State): bool = all {
    state.place == Asked,
    not(state.outermost),
    when,
    state' = after,
  }

  // fraktor-added: negative control, a waiting task that is lost at its first refusal.
  action mutantWaitingRefusalIsNotRetried: bool = mutantWaiting(not(state.again),
    passedOn({
      ...state, gone: state.gone + 1, rejectedReports: state.rejectedReports + 1,
      firstRefusals: state.firstRefusals + 1,
    }))

  // fraktor-added: negative control, a second refusal that nobody hears of.
  action mutantWaitingRefusalIsHidden: bool = mutantWaiting(state.again,
    { ...refused(state), rejectedReports: state.rejectedReports })

  // fraktor-added: negative control, a late refusal that the outermost call returns for its own task.
  action mutantLateRefusalIsReturned: bool = mutantWaiting(state.again and state.waiting == 0,
    { ...refused(state), outcome: Refused })

  // fraktor-added: negative control, a kept task that the context gets once more.
  action mutantKeptTaskIsRetried: bool = mutantWaiting(not(state.again),
    { ...state, again: true, offers: state.offers + 1 })

  // fraktor-added: negative control, a waiting task without a thread that nobody hears of.
  action mutantKeptTaskIsHidden: bool = mutantWaiting(true,
    { ...keptAside(state), threadlessReports: state.threadlessReports })

  // fraktor-added: negative control, a kept task that never runs.
  action mutantKeptTaskIsDropped: bool = mutantWaiting(true, { ...keptAside(state), kept: state.kept })

  // fraktor-added: negative control, a caller that stays listed behind a late failure.
  action mutantCallerStaysListed: bool = mutantWaiting(state.again and state.waiting == 0,
    { ...refused(state), isListed: true })

  // fraktor-added: negative control, a refusal of the outermost task that the executor does not return.
  action mutantOwnRefusalIsRetried: bool = all {
    state.place == Asked,
    state.outermost,
    state' = { ...state, again: true, offers: state.offers + 1, firstRefusals: state.firstRefusals + 1 },
  }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepWaitingRefusalIsNotRetried: bool = any { step, mutantWaitingRefusalIsNotRetried }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepWaitingRefusalIsHidden: bool = any { step, mutantWaitingRefusalIsHidden }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepLateRefusalIsReturned: bool = any { step, mutantLateRefusalIsReturned }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepKeptTaskIsRetried: bool = any { step, mutantKeptTaskIsRetried }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepKeptTaskIsHidden: bool = any { step, mutantKeptTaskIsHidden }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepKeptTaskIsDropped: bool = any { step, mutantKeptTaskIsDropped }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepCallerStaysListed: bool = any { step, mutantCallerStaysListed }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepOwnRefusalIsRetried: bool = any { step, mutantOwnRefusalIsRetried }

  // fraktor-added: every rule of the contract.
  val invariant: bool = contractHolds(state)

  // The dispatcher gets the task back and hands it over again.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:153-170
  run aRefusalComesBackWithTheTaskTest = init
    .then(callFromOutside).then(refuse)
    .expect(invariant and state.outcome == Refused and state.gone == 1 and state.rejectedReports == 0)
    .then(callFromOutside).then(takeTask).then(leaveTask)
    .expect(invariant and state.outcome == Taken and state.offers == 2)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:153-170
  run aWaitingTaskIsTriedOnceMoreTest = init
    .then(callFromOutside).then(takeTask).then(submitFromInside).then(leaveTask)
    .then(refuse).expect(invariant and state.place == Asked and state.offers == 3 and state.gone == 0)
    .then(takeTask).then(leaveTask)
    .expect(invariant and state.ran == 2 and state.rejectedReports == 0 and not(state.isListed))

  // The task behind the refused one gets its turn.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:153-170
  run aWaitingTaskIsReportedOnceTest = init
    .then(callFromOutside).then(takeTask).then(submitFromInside).then(submitFromInside).then(leaveTask)
    .then(refuse).then(refuse).expect(invariant and state.rejectedReports == 1 and state.place == Asked)
    .then(takeTask).expect(state.running == 3)
    .then(leaveTask).expect(invariant and state.outcome == Taken and state.ran == 2 and state.gone == 1)

  // fraktor-added: a context that keeps the task of the outermost call runs it later.
  run aKeptTaskRunsLaterTest = init
    .then(callFromOutside).then(keepWithoutThread)
    .expect(invariant and state.outcome == Threadless and state.threadlessReports == 0)
    .then(runKept).expect(invariant and state.ran == 1 and state.kept == 0)

  // fraktor-added: a context that keeps a waiting task is not asked again.
  run aKeptWaitingTaskIsReportedTest = init
    .then(callFromOutside).then(takeTask).then(submitFromInside).then(leaveTask)
    .then(keepWithoutThread)
    .expect(invariant and state.outcome == Taken and state.threadlessReports == 1 and state.offers == 2)
    .then(runKept).expect(invariant and state.ran == 2 and state.gone == 0)

  // fraktor-added: a refused task can still be kept at the second try.
  run aRefusedTaskIsKeptAtTheSecondTryTest = init
    .then(callFromOutside).then(takeTask).then(submitFromInside).then(leaveTask)
    .then(refuse).then(keepWithoutThread)
    .expect(invariant and state.threadlessReports == 1 and state.rejectedReports == 0 and state.kept == 1)

  // fraktor-added: the negative control breaks the contract.
  run mutantWaitingRefusalIsNotRetriedTest = init
    .then(callFromOutside).then(takeTask).then(submitFromInside).then(leaveTask)
    .then(mutantWaitingRefusalIsNotRetried).expect(not(retriedOnceAfterARefusal(state)))

  // fraktor-added: the negative control breaks the contract.
  run mutantWaitingRefusalIsHiddenTest = init
    .then(callFromOutside).then(takeTask).then(submitFromInside).then(leaveTask).then(refuse)
    .then(mutantWaitingRefusalIsHidden).expect(not(everyFailureIsTold(state)))

  // fraktor-added: the negative control breaks the contract.
  run mutantLateRefusalIsReturnedTest = init
    .then(callFromOutside).then(takeTask).then(submitFromInside).then(leaveTask).then(refuse)
    .then(mutantLateRefusalIsReturned).expect(not(theCallAnswersForItsOwnTask(state)))

  // fraktor-added: the negative control breaks the contract.
  run mutantKeptTaskIsRetriedTest = init
    .then(callFromOutside).then(takeTask).then(submitFromInside).then(leaveTask)
    .then(mutantKeptTaskIsRetried).expect(not(retriedOnceAfterARefusal(state)))

  // fraktor-added: the negative control breaks the contract.
  run mutantKeptTaskIsHiddenTest = init
    .then(callFromOutside).then(takeTask).then(submitFromInside).then(leaveTask)
    .then(mutantKeptTaskIsHidden).expect(not(everyFailureIsTold(state)))

  // fraktor-added: the negative control breaks the contract.
  run mutantKeptTaskIsDroppedTest = init
    .then(callFromOutside).then(takeTask).then(submitFromInside).then(leaveTask)
    .then(mutantKeptTaskIsDropped).expect(not(everyTaskIsSomewhere(state)))

  // fraktor-added: the negative control breaks the contract.
  run mutantCallerStaysListedTest = init
    .then(callFromOutside).then(takeTask).then(submitFromInside).then(leaveTask).then(refuse)
    .then(mutantCallerStaysListed).expect(not(aCallerThatIsBackLeavesNothing(state)))

  // fraktor-added: the negative control breaks the contract.
  run mutantOwnRefusalIsRetriedTest = init.then(callFromOutside)
    .then(mutantOwnRefusalIsRetried).expect(not(theCallAnswersForItsOwnTask(state)))
}
