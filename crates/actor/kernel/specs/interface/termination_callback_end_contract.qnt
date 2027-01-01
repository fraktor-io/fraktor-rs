// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What a user sees of the callbacks around the end of a system (#707, #836, #1860, #578, #2446, #3999).
//
// `registerOnTermination`: the callbacks run at the end, the last registered first, and the scheduler stops behind
// them, because Pekko registers `stopScheduler()` before every other callback. What one of them throws goes to the
// log, and the others still run. When the log handler throws at that report, `whenTerminated` fails with what the
// handler threw. Each `andThen` of the chain hands on the failure of the one before it unless its own report fails as
// well, so the last failed report decides.
//
// `WeakActorSystem::on_termination` is an addition of fraktor: notices run one at a time on the stopping thread, and
// those that arrive while one runs wait until it returns. `when_terminated` does not wait for them (#2446). The
// system of this model has no threads of its own, so a drive of the caller ends it.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1093
// impl: actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1335-1363
// impl: actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:91-102
// impl: actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:220-224
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala:215-289
// Differences: none.
module termination_callback_end_contract {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1093
  pure val SCHEDULER = "scheduler"

  // fraktor-added: the callbacks of the model that throw.
  pure val FAILING: Set[str] = Set("cbFail", "cbFail2")

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:91-102
  type Handler = Quiet | Panicking

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1335-1363
  type Outcome =
    | Pending
    | Completed
    // What the log handler threw at the report of this callback, or of the scheduler.
    | HandlerPanic(str)
    // What this callback threw. Only a mutant gets there.
    | CallbackPanic(str)

  // fraktor-added: one record for what a caller does and sees.
  type State = {
    handler: Handler,
    schedulerFails: bool,
    // The caller is inside the notice of `first`.
    inCallback: bool,
    // The caller has started the end.
    endStarted: bool,
    stopped: List[str],
    notified: List[str],
    registered: List[str],
    ranCallbacks: List[str],
    rejected: List[str],
    reports: int,
    outcome: Outcome,
    wakes: int,
    escaped: bool,
  }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Ready
    | StopFirst
    | StopSecond
    | StopUser
    | Terminate
    | NestedRun
    | Register({ name: str })
    | RegisterAfterEnd({ name: str })
    | CallbackReturns
    | Drive

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // fraktor-added: whether the list has the name.
  pure def has(names: List[str], name: str): bool = names.indices().exists(i => names[i] == name)

  // fraktor-added: the references that still live.
  pure def unstopped(names: List[str]): List[str] = ["first", "second"].select(r => not(has(names, r)))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala:232-234
  pure def reversed(names: List[str]): List[str] = names.foldl([], (done, name) => [name].concat(done))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1351
  pure def failing(names: List[str]): List[str] = names.select(name => name.in(FAILING))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:220-224
  pure def reportsAt(s: State): int = failing(s.registered).length() + (if (s.schedulerFails) 1 else 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1335-1363
  pure def outcomeAfter(s: State, ran: List[str]): Outcome = {
    val failed = failing(ran)
    if (s.handler == Quiet) Completed
    else if (s.schedulerFails) HandlerPanic(SCHEDULER)
    else if (failed == []) Completed
    else HandlerPanic(failed[failed.length() - 1])
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1335-1363
  pure def ended(s: State): State = {
    val ran = reversed(s.registered)
    {
      ...s,
      stopped: s.stopped.concat(unstopped(s.stopped)),
      ranCallbacks: ran,
      reports: reportsAt(s),
      outcome: outcomeAfter(s, ran),
      wakes: s.wakes + 1,
    }
  }

  // fraktor-added: what a drive from outside leaves, which runs every waiting notice.
  pure def driven(s: State): State =
    if (s.endStarted and s.outcome == Pending) {
      val end = ended(s)
      { ...end, notified: end.stopped }
    } else s

  // fraktor-added: a system whose log handler and whose scheduler are chosen.
  action initWith(handler: Handler, schedulerFails: bool): bool = all {
    state' = {
      handler: handler,
      schedulerFails: schedulerFails,
      inCallback: false,
      endStarted: false,
      stopped: [],
      notified: [],
      registered: [],
      ranCallbacks: [],
      rejected: [],
      reports: 0,
      outcome: Pending,
      wakes: 0,
      escaped: false,
    },
    lastAction' = Ready,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala:254-256
  action init: bool = {
    nondet handler = Set(Quiet, Panicking).oneOf()
    nondet schedulerFails = Bool.oneOf()
    initWith(handler, schedulerFails)
  }

  // fraktor-added: from outside, the stop of `first` runs its notice at once.
  action stopFirst: bool = all {
    state.outcome == Pending,
    not(state.inCallback),
    not(has(state.stopped, "first")),
    state' = {
      ...state,
      inCallback: true,
      stopped: state.stopped.append("first"),
      notified: state.notified.append("first"),
    },
    lastAction' = StopFirst,
  }

  // fraktor-added: in the notice of `first`, the one of `second` waits.
  action stopSecond: bool = all {
    state.inCallback,
    not(has(state.stopped, "second")),
    state' = { ...state, stopped: state.stopped.append("second") },
    lastAction' = StopSecond,
  }

  // fraktor-added: in the notice, the stop of `/user` starts the end of the system without a drive.
  action stopUser: bool = all {
    state.inCallback,
    not(state.endStarted),
    state.outcome == Pending,
    state' = { ...state, endStarted: true },
    lastAction' = StopUser,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1120-1135
  action terminate: bool = all {
    state.inCallback,
    not(state.endStarted),
    state.outcome == Pending,
    state' = { ...state, endStarted: true },
    lastAction' = Terminate,
  }

  // fraktor-added: in the notice, a nested drive ends the system, and the waiting notices keep waiting (#2446).
  action nestedRun: bool = all {
    state.inCallback,
    state.endStarted,
    state.outcome == Pending,
    state' = ended(state),
    lastAction' = NestedRun,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1349-1356
  action registerCallback(name: str): bool = all {
    state.outcome == Pending,
    not(has(state.registered, name)),
    state' = { ...state, registered: state.registered.append(name) },
    lastAction' = Register({ name: name }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala:221-227
  action registerCb1: bool = registerCallback("cb1")

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala:221-227
  action registerCb2: bool = all {
    has(state.registered, "cb1"),
    registerCallback("cb2"),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1351
  action registerCbFail: bool = registerCallback("cbFail")

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1351
  action registerCbFail2: bool = all {
    has(state.registered, "cbFail"),
    registerCallback("cbFail2"),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala:266-273
  action registerAfterEnd: bool = all {
    state.outcome != Pending,
    not(state.inCallback),
    not(has(state.rejected, "cbLate")),
    state' = { ...state, rejected: state.rejected.append("cbLate") },
    lastAction' = RegisterAfterEnd({ name: "cbLate" }),
  }

  // fraktor-added: the notice of `first` returns, and the waiting ones run.
  action callbackReturns: bool = all {
    state.inCallback,
    state' = { ...state, inCallback: false, notified: state.stopped },
    lastAction' = CallbackReturns,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1335-1363
  action drive: bool = all {
    not(state.inCallback),
    state' = driven(state),
    lastAction' = Drive,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    stopFirst,
    stopSecond,
    stopUser,
    terminate,
    nestedRun,
    callbackReturns,
    drive,
    registerCb1,
    registerCb2,
    registerCbFail,
    registerCbFail2,
    registerAfterEnd,
  }

  // fraktor-added: negative control, `terminate` ends the system at once.
  action bugTerminateCompletesWithoutDrive: bool = all {
    state.inCallback,
    not(state.endStarted),
    state' = ended({ ...state, endStarted: true }),
    lastAction' = Terminate,
  }

  // fraktor-added: negative control, the failure of a callback is not reported.
  action bugDriveUnreported: bool = all {
    state' = { ...driven(state), reports: 0 },
    lastAction' = Drive,
  }

  // fraktor-added: negative control, the failure of a callback reaches the caller of the drive.
  action bugDriveRethrow: bool = all {
    state' = { ...driven(state), escaped: true },
    lastAction' = Drive,
  }

  // fraktor-added: negative control, the callbacks run in the order of their registration.
  action bugDriveFifoOrder: bool = all {
    state' = { ...driven(state), ranCallbacks: state.registered },
    lastAction' = Drive,
  }

  // fraktor-added: negative control, what the handler threw is lost, which is how the port ended before #3999.
  action bugDriveLosesHandlerPanic: bool = all {
    state' = { ...driven(state), outcome: Completed },
    lastAction' = Drive,
  }

  // fraktor-added: negative control, the system fails with the error of the callback and not with the one of the handler.
  action bugDriveFailsWithCallback: bool = all {
    state' = { ...driven(state), outcome: CallbackPanic("cbFail") },
    lastAction' = Drive,
  }

  // fraktor-added: negative control, the callbacks behind a failed report do not run.
  action bugDriveStopsAtHandlerPanic: bool = all {
    state' = { ...driven(state), ranCallbacks: ["cbFail"] },
    lastAction' = Drive,
  }

  // fraktor-added: negative control, the first failed report decides and not the last one.
  action bugDriveKeepsFirstHandlerPanic: bool = all {
    state' = { ...driven(state), outcome: HandlerPanic("cbFail2") },
    lastAction' = Drive,
  }

  // fraktor-added: negative control, a registration behind the end is accepted.
  action bugRegisterAfterEndAccepts: bool = all {
    state.outcome != Pending,
    state' = { ...state, registered: state.registered.append("cbLate") },
    lastAction' = RegisterAfterEnd({ name: "cbLate" }),
  }

  // fraktor-added: every stopped reference has had its notice once the caller is outside.
  val everyAcceptedNoticeRuns: bool =
    (state.outcome == Pending or state.inCallback)
      or state.stopped.indices().forall(i => has(state.notified, state.stopped[i]))

  // fraktor-added: no notice runs twice.
  val noticesRunOnce: bool =
    state.notified.indices().forall(i =>
      state.notified.indices().forall(j => i == j or state.notified[i] != state.notified[j]))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1339-1342
  val wokenOnce: bool = state.wakes == (if (state.outcome == Pending) 0 else 1)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala:237-251
  val registeredCallbacksRunOnlyOnEnd: bool = state.outcome != Pending or state.ranCallbacks == []

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala:215-235
  val registeredCallbacksRunInReverseOrder: bool =
    state.outcome == Pending or state.ranCallbacks == reversed(state.registered)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala:266-289
  val postTerminationRegistrationRejected: bool = and {
    state.outcome != Pending or state.rejected == [],
    state.rejected.indices().forall(i =>
      not(has(state.registered, state.rejected[i])) and not(has(state.ranCallbacks, state.rejected[i]))),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:220-224
  val callbackFailureReportedOnceAndReturns: bool = and {
    not(state.escaped),
    state.reports == (if (state.outcome == Pending) 0 else reportsAt(state)),
  }

  // fraktor-added: a system without threads ends in a drive only.
  val terminateDoesNotCompleteWithoutDrive: bool = lastAction == Terminate implies state.outcome == Pending

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1335-1363
  val onlyHandlerPanicFailsTheEnd: bool = {
    val failed = failing(state.registered)
    match state.outcome {
      | Pending => true
      | Completed => state.handler == Quiet or (not(state.schedulerFails) and failed == [])
      // The first registered callback runs last, and the scheduler behind it.
      | HandlerPanic(at) => state.handler == Panicking and at == (if (state.schedulerFails) SCHEDULER else failed[0])
      | CallbackPanic(_) => false
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1335-1363
  val invariant: bool = and {
    everyAcceptedNoticeRuns,
    noticesRunOnce,
    wokenOnce,
    registeredCallbacksRunOnlyOnEnd,
    registeredCallbacksRunInReverseOrder,
    postTerminationRegistrationRejected,
    callbackFailureReportedOnceAndReturns,
    terminateDoesNotCompleteWithoutDrive,
    onlyHandlerPanicFailsTheEnd,
  }

  // fraktor-added: the end comes from a nested drive in the notice.
  run endFromACallbackTest = initWith(Quiet, false)
    .then(stopFirst)
    .then(stopSecond)
    .then(stopUser)
    .then(nestedRun)
    .expect(state.outcome == Completed and state.wakes == 1 and invariant)
    .then(callbackReturns)
    .expect(state.notified == ["first", "second"] and invariant)
    .then(drive)
    .expect(state.notified == ["first", "second"] and state.outcome == Completed and state.wakes == 1 and invariant)

  // fraktor-added: the end itself stops `second`.
  run endFromACallbackWithoutASiblingTest = initWith(Quiet, false)
    .then(stopFirst)
    .then(stopUser)
    .then(nestedRun)
    .expect(state.outcome == Completed and state.wakes == 1 and invariant)
    .then(callbackReturns)
    .expect(state.notified == ["first", "second"] and invariant)
    .then(drive)
    .expect(state.notified == ["first", "second"] and state.outcome == Completed and state.wakes == 1 and invariant)

  // fraktor-added: without a nested drive the end waits for the next one.
  run endOnTheNextDriveTest = initWith(Quiet, false)
    .then(stopFirst)
    .then(stopSecond)
    .then(stopUser)
    .then(callbackReturns)
    .expect(state.notified == ["first", "second"] and state.outcome == Pending and invariant)
    .then(drive)
    .expect(state.outcome == Completed and state.wakes == 1 and invariant)

  // fraktor-added: nobody ends the system.
  run noEndTest = initWith(Quiet, false)
    .then(stopFirst)
    .then(stopSecond)
    .then(callbackReturns)
    .expect(state.notified == ["first", "second"] and state.outcome == Pending and state.wakes == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1120-1135
  run terminateFromACallbackTest = initWith(Quiet, false)
    .then(stopFirst)
    .then(stopSecond)
    .then(terminate)
    .expect(state.outcome == Pending and state.wakes == 0 and invariant)
    .then(callbackReturns)
    .expect(state.outcome == Pending and state.wakes == 0 and invariant)
    .then(drive)
    .expect(state.notified == ["first", "second"] and state.outcome == Completed and state.wakes == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1120-1135
  run terminateFromACallbackWithoutASiblingTest = initWith(Quiet, false)
    .then(stopFirst)
    .then(terminate)
    .expect(state.outcome == Pending and state.wakes == 0 and invariant)
    .then(callbackReturns)
    .expect(state.outcome == Pending and state.wakes == 0 and invariant)
    .then(drive)
    .expect(state.notified == ["first", "second"] and state.outcome == Completed and state.wakes == 1 and invariant)

  // fraktor-added: the notice goes on after `terminate`.
  run terminateThenGoOnTest = initWith(Quiet, false)
    .then(stopFirst)
    .then(terminate)
    .then(stopSecond)
    .then(nestedRun)
    .expect(state.outcome == Completed and state.wakes == 1 and invariant)
    .then(callbackReturns)
    .expect(state.notified == ["first", "second"] and invariant)
    .then(drive)
    .expect(state.notified == ["first", "second"] and state.outcome == Completed and state.wakes == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala:215-235
  run registerOnTerminationReverseOrderTest = initWith(Quiet, false)
    .then(registerCb1)
    .then(registerCb2)
    .then(stopFirst)
    .then(terminate)
    .expect(state.ranCallbacks == [] and state.outcome == Pending and invariant)
    .then(callbackReturns)
    .expect(state.ranCallbacks == [] and state.outcome == Pending and state.wakes == 0 and invariant)
    .then(drive)
    .expect(state.ranCallbacks == ["cb2", "cb1"] and state.outcome == Completed and state.wakes == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala:266-273
  run registerOnTerminationRejectedAfterEndTest = initWith(Quiet, false)
    .then(registerCb1)
    .then(registerCb2)
    .then(stopFirst)
    .then(terminate)
    .then(callbackReturns)
    .then(drive)
    .expect(state.ranCallbacks == ["cb2", "cb1"] and state.outcome == Completed and invariant)
    .then(registerAfterEnd)
    .expect(state.rejected == ["cbLate"] and state.ranCallbacks == ["cb2", "cb1"] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala:275-289
  run registerOnTerminationDuringShutdownTest = initWith(Quiet, false)
    .then(stopFirst)
    .then(terminate)
    .then(registerCb1)
    .expect(state.registered == ["cb1"] and state.ranCallbacks == [] and state.outcome == Pending and invariant)
    .then(callbackReturns)
    .then(drive)
    .expect(state.ranCallbacks == ["cb1"] and state.outcome == Completed and invariant)
    .then(registerAfterEnd)
    .expect(state.rejected == ["cbLate"] and state.ranCallbacks == ["cb1"] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:220-224
  run registerOnTerminationFailureReportedTest = initWith(Quiet, false)
    .then(registerCb1)
    .then(registerCbFail)
    .then(stopFirst)
    .then(terminate)
    .then(callbackReturns)
    .then(drive)
    .expect(state.ranCallbacks == ["cbFail", "cb1"] and state.reports == 1 and state.outcome == Completed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1093
  run schedulerFailureReportedTest = initWith(Quiet, true)
    .then(registerCb1)
    .then(stopFirst)
    .then(terminate)
    .then(callbackReturns)
    .then(drive)
    .expect(state.ranCallbacks == ["cb1"] and state.reports == 1 and state.outcome == Completed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:91-102
  run handlerWithoutAReportTest = initWith(Panicking, false)
    .then(registerCb1)
    .then(stopFirst)
    .then(terminate)
    .then(callbackReturns)
    .then(drive)
    .expect(state.ranCallbacks == ["cb1"] and state.reports == 0 and state.outcome == Completed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1335-1363
  run handlerPanicFailsTheEndTest = initWith(Panicking, false)
    .then(registerCb1)
    .then(registerCbFail)
    .then(registerCb2)
    .then(stopFirst)
    .then(terminate)
    .then(callbackReturns)
    .then(drive)
    .expect(state.ranCallbacks == ["cb2", "cbFail", "cb1"] and state.reports == 1 and invariant)
    .expect(state.outcome == HandlerPanic("cbFail") and state.wakes == 1)
    .then(registerAfterEnd)
    .expect(state.rejected == ["cbLate"] and state.outcome == HandlerPanic("cbFail") and invariant)

  // fraktor-added: the same in a nested drive inside the notice.
  run handlerPanicInANestedRunTest = initWith(Panicking, false)
    .then(registerCb1)
    .then(registerCbFail)
    .then(stopFirst)
    .then(terminate)
    .then(nestedRun)
    .expect(state.ranCallbacks == ["cbFail", "cb1"] and state.outcome == HandlerPanic("cbFail") and invariant)
    .then(callbackReturns)
    .expect(state.notified == ["first", "second"] and state.outcome == HandlerPanic("cbFail") and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1351
  run lastHandlerPanicFailsTheEndTest = initWith(Panicking, false)
    .then(registerCbFail)
    .then(registerCbFail2)
    .then(stopFirst)
    .then(terminate)
    .then(callbackReturns)
    .then(drive)
    .expect(state.ranCallbacks == ["cbFail2", "cbFail"] and state.reports == 2 and invariant)
    .expect(state.outcome == HandlerPanic("cbFail"))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1093
  run handlerPanicAtSchedulerFailsTheEndTest = initWith(Panicking, true)
    .then(registerCb1)
    .then(stopFirst)
    .then(terminate)
    .then(callbackReturns)
    .then(drive)
    .expect(state.ranCallbacks == ["cb1"] and state.reports == 1 and state.outcome == HandlerPanic(SCHEDULER))
    .expect(invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1093
  run handlerPanicAtSchedulerComesLastTest = initWith(Panicking, true)
    .then(registerCbFail)
    .then(stopFirst)
    .then(terminate)
    .then(callbackReturns)
    .then(drive)
    .expect(state.ranCallbacks == ["cbFail"] and state.reports == 2 and state.outcome == HandlerPanic(SCHEDULER))
    .expect(invariant)

  // fraktor-added: the negative control breaks its invariant.
  run bugTerminateCompletesWithoutDriveTest = initWith(Quiet, false)
    .then(stopFirst)
    .then(stopSecond)
    .then(bugTerminateCompletesWithoutDrive)
    .expect(not(terminateDoesNotCompleteWithoutDrive) and not(invariant))

  // fraktor-added: the negative control breaks its invariant.
  run bugRegisterOnTerminationFailureUnreportedTest = initWith(Quiet, false)
    .then(registerCbFail)
    .then(stopFirst)
    .then(terminate)
    .then(callbackReturns)
    .then(bugDriveUnreported)
    .expect(state.reports == 0 and not(callbackFailureReportedOnceAndReturns) and not(invariant))

  // fraktor-added: the negative control breaks its invariant.
  run bugRegisterOnTerminationFailureRethrownTest = initWith(Quiet, false)
    .then(registerCbFail)
    .then(stopFirst)
    .then(terminate)
    .then(callbackReturns)
    .then(bugDriveRethrow)
    .expect(state.escaped and not(callbackFailureReportedOnceAndReturns) and not(invariant))

  // fraktor-added: the negative control breaks its invariant.
  run bugRegisterOnTerminationFifoOrderTest = initWith(Quiet, false)
    .then(registerCb1)
    .then(registerCb2)
    .then(stopFirst)
    .then(terminate)
    .then(callbackReturns)
    .then(bugDriveFifoOrder)
    .expect(state.ranCallbacks == ["cb1", "cb2"] and not(registeredCallbacksRunInReverseOrder) and not(invariant))

  // fraktor-added: the negative control breaks its invariant.
  run bugRegisterAfterTerminationAcceptedTest = initWith(Quiet, false)
    .then(registerCb1)
    .then(stopFirst)
    .then(terminate)
    .then(callbackReturns)
    .then(drive)
    .expect(state.outcome == Completed and invariant)
    .then(bugRegisterAfterEndAccepts)
    .expect(not(registeredCallbacksRunInReverseOrder) and not(invariant))

  // fraktor-added: the negative control breaks its invariant.
  run bugHandlerPanicLostTest = initWith(Panicking, false)
    .then(registerCbFail)
    .then(stopFirst)
    .then(terminate)
    .then(callbackReturns)
    .then(bugDriveLosesHandlerPanic)
    .expect(state.outcome == Completed and not(onlyHandlerPanicFailsTheEnd) and not(invariant))

  // fraktor-added: the same for the report of the scheduler, which has a path of its own in the port.
  run bugHandlerPanicAtSchedulerLostTest = initWith(Panicking, true)
    .then(stopFirst)
    .then(terminate)
    .then(callbackReturns)
    .then(bugDriveLosesHandlerPanic)
    .expect(state.outcome == Completed and not(onlyHandlerPanicFailsTheEnd) and not(invariant))

  // fraktor-added: the negative control breaks its invariant.
  run bugCallbackPanicFailsTheEndTest = initWith(Panicking, false)
    .then(registerCbFail)
    .then(stopFirst)
    .then(terminate)
    .then(callbackReturns)
    .then(bugDriveFailsWithCallback)
    .expect(not(onlyHandlerPanicFailsTheEnd) and not(invariant))

  // fraktor-added: the negative control breaks its invariant.
  run bugHandlerPanicStopsTheCallbacksTest = initWith(Panicking, false)
    .then(registerCb1)
    .then(registerCbFail)
    .then(stopFirst)
    .then(terminate)
    .then(callbackReturns)
    .then(bugDriveStopsAtHandlerPanic)
    .expect(state.ranCallbacks == ["cbFail"] and not(registeredCallbacksRunInReverseOrder) and not(invariant))

  // fraktor-added: the negative control breaks its invariant.
  run bugFirstHandlerPanicFailsTheEndTest = initWith(Panicking, false)
    .then(registerCbFail)
    .then(registerCbFail2)
    .then(stopFirst)
    .then(terminate)
    .then(callbackReturns)
    .then(bugDriveKeepsFirstHandlerPanic)
    .expect(state.outcome == HandlerPanic("cbFail2") and not(onlyHandlerPanicFailsTheEnd) and not(invariant))
}
