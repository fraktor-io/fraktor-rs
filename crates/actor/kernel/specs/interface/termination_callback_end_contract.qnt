// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// #707, #836, #1860, #578, #2446: `WeakActorSystem::on_termination` notice
// queuing and `ActorSystem::register_on_termination` LIFO execution,
// post-termination rejection, and failure reporting.
//
// Pekko v2.0.0 completes `whenTerminated` only after registered
// `registerOnTermination` callbacks have run in LIFO order
// (`ActorSystem.scala:1335-1363`, `ActorSystemSpec.scala:215`). A callback
// that throws is handed to the dispatcher's `reportFailure`
// (`AbstractDispatcher.scala:220-224`) and does not prevent earlier-registered
// callbacks from running or escape to the caller. Post-termination
// registrations are rejected with `RejectedExecutionException`
// (`ActorSystemSpec.scala:266,275`).
//
// The port delivers `WeakActorSystem::on_termination` notices one at a time on
// the stopping thread and queues notices that arrive while one runs so they
// still run when the outer callback returns. Under #2446, `when_terminated`
// does not wait for `WeakActorSystem::on_termination` callbacks: an explicit
// nested `run_until_idle` after stopping `/user` or calling `terminate` drives
// guardians to completion immediately, while `terminate` alone on a
// hand-driven system only starts termination and completes on the next `drive`.
module termination_callback_end {
  type Input =
    | Ready
    | StopFirst
    | StopSecond
    | StopUser
    | Terminate
    | NestedRun
    | Register
    | RegisterAfterEnd
    | CallbackReturns
    | Drive

  type State = {
    input: str,
    notified: List[str],
    completed: bool,
    wakes: int,
    registered: List[str],
    ranCallbacks: List[str],
    rejected: List[str],
    reports: int,
    escaped: bool,
  }

  var input: Input
  var now: State
  var stopped: List[str]
  var queue: List[str]
  var inCallback: bool
  var endingStarted: bool
  var failingRegistered: bool

  pure def has(l: List[str], x: str): bool = l.indices().exists(i => l[i] == x)
  pure def unstopped(l: List[str]): List[str] = ["first", "second"].select(r => not(has(l, r)))
  pure def reverseList(l: List[str]): List[str] = l.foldl([], (acc, x) => [x].concat(acc))

  action init = all {
    input' = Ready,
    now' = {
      input: "ready",
      notified: [],
      completed: false,
      wakes: 0,
      registered: [],
      ranCallbacks: [],
      rejected: [],
      reports: 0,
      escaped: false,
    },
    stopped' = [],
    queue' = [],
    inCallback' = false,
    endingStarted' = false,
    failingRegistered' = false,
  }

  // From outside: stopping `first` runs its callback immediately.
  action stopFirst = all {
    not(now.completed), not(has(stopped, "first")), not(inCallback),
    input' = StopFirst,
    now' = { ...now, input: "stop_first", notified: now.notified.append("first") },
    stopped' = stopped.append("first"),
    queue' = queue,
    inCallback' = true,
    endingStarted' = endingStarted,
    failingRegistered' = failingRegistered,
  }

  // In the callback: stopping `second` queues its notice until `first` returns.
  action stopSecond = all {
    inCallback, not(has(stopped, "second")),
    input' = StopSecond,
    now' = { ...now, input: "stop_second" },
    stopped' = stopped.append("second"),
    queue' = queue.append("second"),
    inCallback' = inCallback,
    endingStarted' = endingStarted,
    failingRegistered' = failingRegistered,
  }

  // In the callback: stopping `/user` starts system termination without driving.
  action stopUser = all {
    inCallback, not(endingStarted), not(now.completed),
    input' = StopUser,
    now' = { ...now, input: "stop_user" },
    stopped' = stopped,
    queue' = queue,
    inCallback' = inCallback,
    endingStarted' = true,
    failingRegistered' = failingRegistered,
  }

  // In the callback: `terminate` starts system termination without driving (#836).
  action terminate = all {
    inCallback, not(endingStarted), not(now.completed),
    input' = Terminate,
    now' = { ...now, input: "terminate" },
    stopped' = stopped,
    queue' = queue,
    inCallback' = inCallback,
    endingStarted' = true,
    failingRegistered' = failingRegistered,
  }

  // In the callback: a nested `run_until_idle` drives guardians to completion
  // immediately while preserving queued `on_termination` notices for when the
  // callback returns (#2446).
  action nestedRun = all {
    inCallback, endingStarted, not(now.completed),
    val extra = unstopped(stopped)
    all {
      input' = NestedRun,
      now' = {
        ...now,
        input: "run",
        completed: true,
        wakes: now.wakes + 1,
        ranCallbacks: reverseList(now.registered),
        reports: if (failingRegistered) now.reports + 1 else now.reports,
      },
      stopped' = stopped.concat(extra),
      queue' = queue.concat(extra),
      inCallback' = inCallback,
      endingStarted' = endingStarted,
      failingRegistered' = failingRegistered,
    },
  }

  // Registers a `registerOnTermination` callback before completion.
  action registerCallbackWith(cb: str, fails: bool): bool = all {
    not(now.completed),
    not(has(now.registered, cb)),
    input' = Register,
    now' = { ...now, input: "register", registered: now.registered.append(cb) },
    stopped' = stopped,
    queue' = queue,
    inCallback' = inCallback,
    endingStarted' = endingStarted,
    failingRegistered' = (failingRegistered or fails),
  }

  action registerCb1 = registerCallbackWith("cb1", false)
  action registerCb2 = all {
    has(now.registered, "cb1"),
    registerCallbackWith("cb2", false),
  }
  action registerCbFail = registerCallbackWith("cbFail", true)

  // After completion, `registerOnTermination` is rejected (`ActorSystemSpec.scala:266`).
  action registerAfterEnd = all {
    now.completed,
    not(inCallback),
    not(has(now.rejected, "cbLate")),
    input' = RegisterAfterEnd,
    now' = { ...now, input: "register_after_end", rejected: now.rejected.append("cbLate") },
    stopped' = stopped,
    queue' = queue,
    inCallback' = inCallback,
    endingStarted' = endingStarted,
    failingRegistered' = failingRegistered,
  }

  // The callback of `first` returns and drains all queued notices.
  action callbackReturns = all {
    inCallback,
    input' = CallbackReturns,
    now' = { ...now, input: "return", notified: now.notified.concat(queue) },
    stopped' = stopped,
    queue' = [],
    inCallback' = false,
    endingStarted' = endingStarted,
    failingRegistered' = failingRegistered,
  }

  // From outside: a drive completes any started termination, runs registered
  // callbacks in LIFO order, and reports any callback panic once.
  action driveWith(reportFailure: bool, returns: bool, fifo: bool): bool = all {
    not(inCallback),
    val finishing = endingStarted and not(now.completed)
    val extra = if (finishing) unstopped(stopped) else []
    all {
      input' = Drive,
      now' = {
        ...now,
        input: "drive",
        notified: now.notified.concat(extra),
        completed: now.completed or finishing,
        wakes: if (finishing) now.wakes + 1 else now.wakes,
        ranCallbacks: if (finishing) (if (fifo) now.registered else reverseList(now.registered)) else now.ranCallbacks,
        reports: if (finishing and failingRegistered and reportFailure) now.reports + 1 else now.reports,
        escaped: now.escaped or (finishing and failingRegistered and not(returns)),
      },
      stopped' = stopped.concat(extra),
      queue' = queue,
      inCallback' = false,
      endingStarted' = endingStarted,
      failingRegistered' = failingRegistered,
    },
  }

  action drive = driveWith(true, true, false)

  // Defect actions for negative-control runs.
  action terminateBugCompletesWithoutDrive = all {
    inCallback, not(endingStarted), not(now.completed),
    val extra = unstopped(stopped)
    all {
      input' = Terminate,
      now' = {
        ...now,
        input: "terminate",
        completed: true,
        wakes: now.wakes + 1,
        ranCallbacks: reverseList(now.registered),
        reports: if (failingRegistered) now.reports + 1 else now.reports,
      },
      stopped' = stopped.concat(extra),
      queue' = queue.concat(extra),
      inCallback' = inCallback,
      endingStarted' = true,
      failingRegistered' = failingRegistered,
    },
  }

  action driveBugUnreported = driveWith(false, true, false)
  action driveBugRethrow = driveWith(true, false, false)
  action driveBugFifoOrder = driveWith(true, true, true)

  action registerAfterEndBugAccepts = all {
    now.completed,
    not(inCallback),
    not(has(now.registered, "cbLate")),
    input' = RegisterAfterEnd,
    now' = { ...now, input: "register_after_end", registered: now.registered.append("cbLate") },
    stopped' = stopped,
    queue' = queue,
    inCallback' = inCallback,
    endingStarted' = endingStarted,
    failingRegistered' = failingRegistered,
  }

  action step = any {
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
    registerAfterEnd,
  }

  // Every reference stopped before the end has its notice run once the callback returns.
  val everyAcceptedNoticeRuns =
    (not(now.completed) or inCallback) or stopped.indices().forall(i => has(now.notified, stopped[i]))
  val noticesRunOnce =
    now.notified.indices().forall(i => now.notified.indices().forall(j => i == j or now.notified[i] != now.notified[j]))
  val wokenOnce = now.wakes <= 1
  val registeredCallbacksRunOnlyOnEnd = now.completed or now.ranCallbacks == []
  val registeredCallbacksRunInReverseOrder = not(now.completed) or now.ranCallbacks == reverseList(now.registered)
  val postTerminationRegistrationRejected = all {
    now.completed or now.rejected == [],
    now.rejected.indices().forall(i =>
      not(has(now.registered, now.rejected[i])) and not(has(now.ranCallbacks, now.rejected[i]))),
  }
  val callbackFailureReportedOnceAndReturns = all {
    not(now.escaped),
    now.reports == (if (now.completed and failingRegistered) 1 else 0),
  }
  val terminateDoesNotCompleteWithoutDrive =
    (now.input == "terminate") implies not(now.completed)

  val invariant = all {
    everyAcceptedNoticeRuns,
    noticesRunOnce,
    wokenOnce,
    registeredCallbacksRunOnlyOnEnd,
    registeredCallbacksRunInReverseOrder,
    postTerminationRegistrationRejected,
    callbackFailureReportedOnceAndReturns,
    terminateDoesNotCompleteWithoutDrive,
  }

  run endFromACallbackTest = init
    .then(stopFirst)
    .then(stopSecond)
    .then(stopUser)
    .then(nestedRun)
    .expect(now.completed and now.wakes == 1 and invariant)
    .then(callbackReturns)
    .expect(now.notified == ["first", "second"] and now.completed and now.wakes == 1 and invariant)
    .then(drive)
    .expect(now.notified == ["first", "second"] and now.completed and now.wakes == 1 and invariant)

  run endFromACallbackWithoutASiblingTest = init
    .then(stopFirst)
    .then(stopUser)
    .then(nestedRun)
    .expect(now.completed and now.wakes == 1 and invariant)
    .then(callbackReturns)
    .expect(now.notified == ["first", "second"] and now.completed and now.wakes == 1 and invariant)
    .then(drive)
    .expect(now.notified == ["first", "second"] and now.completed and now.wakes == 1 and invariant)

  run endOnTheNextDriveTest = init
    .then(stopFirst)
    .then(stopSecond)
    .then(stopUser)
    .then(callbackReturns)
    .expect(now.notified == ["first", "second"] and not(now.completed) and invariant)
    .then(drive)
    .expect(now.completed and now.wakes == 1 and invariant)

  run noEndTest = init
    .then(stopFirst)
    .then(stopSecond)
    .then(callbackReturns)
    .expect(now.notified == ["first", "second"] and not(now.completed) and now.wakes == 0 and invariant)

  run terminateFromACallbackTest = init
    .then(stopFirst)
    .then(stopSecond)
    .then(terminate)
    .expect(not(now.completed) and now.wakes == 0 and invariant)
    .then(callbackReturns)
    .expect(not(now.completed) and now.wakes == 0 and invariant)
    .then(drive)
    .expect(now.notified == ["first", "second"] and now.completed and now.wakes == 1 and invariant)

  run terminateFromACallbackWithoutASiblingTest = init
    .then(stopFirst)
    .then(terminate)
    .expect(not(now.completed) and now.wakes == 0 and invariant)
    .then(callbackReturns)
    .expect(not(now.completed) and now.wakes == 0 and invariant)
    .then(drive)
    .expect(now.notified == ["first", "second"] and now.completed and now.wakes == 1 and invariant)

  run terminateThenGoOnTest = init
    .then(stopFirst)
    .then(terminate)
    .then(stopSecond)
    .then(nestedRun)
    .expect(now.completed and now.wakes == 1 and invariant)
    .then(callbackReturns)
    .expect(now.notified == ["first", "second"] and now.completed and now.wakes == 1 and invariant)
    .then(drive)
    .expect(now.notified == ["first", "second"] and now.completed and now.wakes == 1 and invariant)

  run registerOnTerminationReverseOrderTest = init
    .then(registerCb1)
    .then(registerCb2)
    .then(stopFirst)
    .then(terminate)
    .expect(now.ranCallbacks == [] and not(now.completed) and invariant)
    .then(callbackReturns)
    .expect(now.ranCallbacks == [] and not(now.completed) and now.wakes == 0 and invariant)
    .then(drive)
    .expect(now.ranCallbacks == ["cb2", "cb1"] and now.completed and now.wakes == 1 and invariant)

  run registerOnTerminationRejectedAfterEndTest = init
    .then(registerCb1)
    .then(registerCb2)
    .then(stopFirst)
    .then(terminate)
    .then(callbackReturns)
    .then(drive)
    .expect(now.ranCallbacks == ["cb2", "cb1"] and now.completed and invariant)
    .then(registerAfterEnd)
    .expect(now.rejected == ["cbLate"] and now.ranCallbacks == ["cb2", "cb1"] and now.completed and invariant)

  run registerOnTerminationDuringShutdownTest = init
    .then(stopFirst)
    .then(terminate)
    .then(registerCb1)
    .expect(now.registered == ["cb1"] and now.ranCallbacks == [] and not(now.completed) and invariant)
    .then(callbackReturns)
    .then(drive)
    .expect(now.ranCallbacks == ["cb1"] and now.completed and invariant)
    .then(registerAfterEnd)
    .expect(now.rejected == ["cbLate"] and now.ranCallbacks == ["cb1"] and now.completed and invariant)

  run registerOnTerminationFailureReportedTest = init
    .then(registerCb1)
    .then(registerCbFail)
    .then(stopFirst)
    .then(terminate)
    .then(callbackReturns)
    .then(drive)
    .expect(now.ranCallbacks == ["cbFail", "cb1"] and now.reports == 1 and not(now.escaped) and now.completed and invariant)

  // Negative controls: each breaks one rule of the invariant.
  run bugTerminateCompletesWithoutDriveTest = init
    .then(stopFirst)
    .then(stopSecond)
    .then(terminateBugCompletesWithoutDrive)
    .expect(not(terminateDoesNotCompleteWithoutDrive) and not(invariant))

  run bugRegisterOnTerminationFailureUnreportedTest = init
    .then(registerCbFail)
    .then(stopFirst)
    .then(terminate)
    .then(callbackReturns)
    .then(driveBugUnreported)
    .expect(now.completed and now.reports == 0 and not(callbackFailureReportedOnceAndReturns) and not(invariant))

  run bugRegisterOnTerminationFailureRethrownTest = init
    .then(registerCbFail)
    .then(stopFirst)
    .then(terminate)
    .then(callbackReturns)
    .then(driveBugRethrow)
    .expect(now.completed and now.escaped and not(callbackFailureReportedOnceAndReturns) and not(invariant))

  run bugRegisterOnTerminationFifoOrderTest = init
    .then(registerCb1)
    .then(registerCb2)
    .then(stopFirst)
    .then(terminate)
    .then(callbackReturns)
    .then(driveBugFifoOrder)
    .expect(now.ranCallbacks == ["cb1", "cb2"] and not(registeredCallbacksRunInReverseOrder) and not(invariant))

  run bugRegisterAfterTerminationAcceptedTest = init
    .then(registerCb1)
    .then(stopFirst)
    .then(terminate)
    .then(callbackReturns)
    .then(drive)
    .expect(now.completed and invariant)
    .then(registerAfterEndBugAccepts)
    .expect(not(registeredCallbacksRunInReverseOrder) and not(invariant))
}
