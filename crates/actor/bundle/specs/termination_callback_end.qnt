// spec-kind: interface
// #707: an end of the system that a termination callback starts waits for
// that callback, and keeps the notices the callback queued.
//
// Pekko v2.0.0 completes `whenTerminated` only after the registered
// termination callbacks have run: `TerminationCallbacks` chains each callback
// after the previous one and completes `terminationFuture` once the last has
// returned (`ActorSystem.scala:1335-1363`). A reference that was stopped
// before the end has had its termination told: `sendTerminated` hands the
// notice to each watcher at the stop (`ActorRef.scala:899-927`), and nothing
// takes it back when the system ends.
//
// The port tells the stop of every reference to its termination callbacks
// (`WeakActorSystem::on_termination`). The callbacks run one notice at a
// time; a notice that arrives while one runs waits in a queue, and the
// callback driver runs it once the running callback returns. A callback may
// call back into the system on the same thread. Here the callback of `first`
// stops `second`, stops `/user` while an ordinary top-level actor still runs,
// and drives the system (`run`), which reserves the end once that actor has
// stopped. The reserved end is taken only where no callback is running, by a
// drive outside it: the system's own work after the callback returns, which
// Pekko's dispatcher does (item 2226, S4).
//
// #836: the callback may instead call `terminate` on the system it shares.
// Pekko's `terminate()` only starts the end (`ActorSystem.scala:1120-1148`),
// so the call reserves the end as a stop of `/user` does, and the callback may
// go on calling into the system before it returns. A run starts the end one
// way or the other, not both: after a stop of `/user` the stops of the
// top-level actors wait in the queue, and the driver leaves a reserved end
// to the next drive while work is queued, which the model does not track.
//
// #1860: `registerOnTermination` runs registered callbacks in reverse
// registration order (LIFO) before `whenTerminated` completes
// (`ActorSystem.scala:1335-1363`, `ActorSystemSpec.scala:215`), and rejects
// registrations after termination with `RejectedExecutionException`
// (`ActorSystemSpec.scala:266,275`).
//
// #578: a `registerOnTermination` callback that throws does not stop the
// others, and the call that drives the end returns: `Future.andThen` hands
// what a callback throws to the dispatcher's `reportFailure`
// (`ActorSystem.scala:1335-1363`), which publishes one `Error`
// (`AbstractDispatcher.scala:220-224`). `cbFail` is such a callback; the end
// reports it once (`reports`) and returns (`escaped` stays false). The
// replay does not drive `registerOnTermination`; the Rust test
// `issue578_a_panicking_system_termination_callback_is_reported_and_the_end_returns`
// in `tests/system_termination_test.rs` covers this path.
//
// `input` names what the replay does at each step. Every collection is a list
// of strings so the fixture the replay reads stays plain JSON.
module termination_callback_end {
  var input: str
  var stopped: List[str]
  var notified: List[str]
  var queue: List[str]
  var inCallback: bool
  var userStopping: bool
  var reserved: bool
  var completed: bool
  var wakes: List[str]
  var registered: List[str]
  var ranCallbacks: List[str]
  var rejected: List[str]
  var acceptedAfterEnd: bool
  var failingRegistered: bool
  var reports: int
  var escaped: bool

  pure def has(l: List[str], x: str): bool = l.indices().exists(i => l[i] == x)
  // The end of the system stops every reference still running, and their
  // callbacks run as part of the end, before it completes.
  pure def unstopped(l: List[str]): List[str] = ["first", "second"].select(r => not(has(l, r)))
  pure def reverseList(l: List[str]): List[str] = l.foldl([], (acc, x) => [x].concat(acc))

  action init = all {
    input' = "ready",
    stopped' = [],
    notified' = [],
    queue' = [],
    inCallback' = false,
    userStopping' = false,
    reserved' = false,
    completed' = false,
    wakes' = [],
    registered' = [],
    ranCallbacks' = [],
    rejected' = [],
    acceptedAfterEnd' = false,
    failingRegistered' = false,
    reports' = 0,
    escaped' = false,
  }

  // The system ends: every queued notice has run by now, and the end
  // completes the future once, waking the one waiter.
  action keepEnd = all {
    completed' = completed,
    wakes' = wakes,
  }

  action keepFailure = all {
    failingRegistered' = failingRegistered,
    reports' = reports,
    escaped' = escaped,
  }

  action keepCallbacks = all {
    registered' = registered,
    ranCallbacks' = ranCallbacks,
    rejected' = rejected,
    acceptedAfterEnd' = acceptedAfterEnd,
    keepFailure,
  }

  // From outside: stopping `first` runs its callback at once, which is where
  // the next inputs happen.
  action stopFirst = all {
    not(completed), not(has(stopped, "first")), not(inCallback),
    input' = "stop_first",
    stopped' = stopped.append("first"),
    notified' = notified.append("first"),
    queue' = queue,
    inCallback' = true,
    userStopping' = userStopping,
    reserved' = reserved,
    keepEnd,
    keepCallbacks,
  }

  // In the callback: stopping `second` queues its notice.
  action stopSecond = all {
    inCallback, not(has(stopped, "second")),
    input' = "stop_second",
    stopped' = stopped.append("second"),
    notified' = notified,
    queue' = queue.append("second"),
    inCallback' = inCallback,
    userStopping' = userStopping,
    reserved' = reserved,
    keepEnd,
    keepCallbacks,
  }

  // In the callback: stopping `/user` asks the top-level actor to stop.
  action stopUser = all {
    inCallback, not(userStopping), not(reserved),
    input' = "stop_user",
    stopped' = stopped,
    notified' = notified,
    queue' = queue,
    inCallback' = inCallback,
    userStopping' = true,
    reserved' = reserved,
    keepEnd,
    keepCallbacks,
  }

  // In the callback: a nested drive stops the top-level actor, and the end is
  // reserved. A callback is still running, so the end waits. A drive after
  // `terminate` leaves the reserved end as it is.
  action nestedRun = all {
    inCallback, userStopping or reserved,
    input' = "run",
    stopped' = stopped,
    notified' = notified,
    queue' = queue,
    inCallback' = inCallback,
    userStopping' = userStopping,
    reserved' = true,
    keepEnd,
    keepCallbacks,
  }

  // The defect of #707: the nested drive takes the reserved end while the
  // callback is still running. The end drops the queued notices and
  // completes the future before the callback returns.
  action nestedRunBugEnds = all {
    inCallback, userStopping, not(reserved),
    input' = "run",
    stopped' = stopped.concat(unstopped(stopped)),
    notified' = notified,
    queue' = [],
    inCallback' = inCallback,
    userStopping' = userStopping,
    reserved' = false,
    completed' = true,
    wakes' = wakes.append("wake"),
    keepCallbacks,
  }

  // In the callback: `terminate` reserves the end. A callback is still
  // running, so the end waits (#836).
  action terminate = all {
    inCallback, not(completed), not(reserved), not(userStopping),
    input' = "terminate",
    stopped' = stopped,
    notified' = notified,
    queue' = queue,
    inCallback' = inCallback,
    userStopping' = userStopping,
    reserved' = true,
    keepEnd,
    keepCallbacks,
  }

  // The defect of #836: `terminate` ends the system at once while the
  // callback is still running. The end drops the queued notices and
  // completes the future before the callback returns.
  action terminateBugEnds = all {
    inCallback, not(completed), not(reserved), not(userStopping),
    input' = "terminate",
    stopped' = stopped.concat(unstopped(stopped)),
    notified' = notified,
    queue' = [],
    inCallback' = inCallback,
    userStopping' = userStopping,
    reserved' = false,
    completed' = true,
    wakes' = wakes.append("wake"),
    keepCallbacks,
  }

  // Before the system completes, `registerOnTermination` accepts callbacks
  // (including while shutdown is already in progress, `ActorSystemSpec.scala:275`).
  action registerCallbackWith(cb: str, fails: bool): bool = all {
    not(completed),
    not(has(registered, cb)),
    input' = "register",
    stopped' = stopped,
    notified' = notified,
    queue' = queue,
    inCallback' = inCallback,
    userStopping' = userStopping,
    reserved' = reserved,
    keepEnd,
    registered' = registered.append(cb),
    ranCallbacks' = ranCallbacks,
    rejected' = rejected,
    acceptedAfterEnd' = acceptedAfterEnd,
    failingRegistered' = (failingRegistered or fails),
    reports' = reports,
    escaped' = escaped,
  }

  action registerCallback(cb: str): bool = registerCallbackWith(cb, false)

  action registerCb1 = registerCallback("cb1")
  // #578: a callback that throws when it runs.
  action registerCbFail = registerCallbackWith("cbFail", true)
  action registerCb2 = all {
    has(registered, "cb1"),
    registerCallback("cb2"),
  }

  // After the system has terminated, `registerOnTermination` throws
  // `RejectedExecutionException` and does not run the callback
  // (`ActorSystemSpec.scala:266`).
  action registerAfterEnd = all {
    completed,
    not(has(rejected, "cbLate")),
    input' = "register_after_end",
    stopped' = stopped,
    notified' = notified,
    queue' = queue,
    inCallback' = inCallback,
    userStopping' = userStopping,
    reserved' = reserved,
    keepEnd,
    registered' = registered,
    ranCallbacks' = ranCallbacks,
    rejected' = rejected.append("cbLate"),
    acceptedAfterEnd' = acceptedAfterEnd,
    keepFailure,
  }

  // Defect (#1860): `registerOnTermination` erroneously accepts a callback
  // after termination instead of rejecting it with `RejectedExecutionException`.
  action registerAfterEndBugAccepts = all {
    completed,
    not(has(registered, "cbLate")),
    input' = "register_after_end",
    stopped' = stopped,
    notified' = notified,
    queue' = queue,
    inCallback' = inCallback,
    userStopping' = userStopping,
    reserved' = reserved,
    keepEnd,
    registered' = registered.append("cbLate"),
    ranCallbacks' = ranCallbacks,
    rejected' = rejected,
    acceptedAfterEnd' = true,
    keepFailure,
  }

  // The callback of `first` returns. The driver runs the queued notices; a
  // reserved end waits for the next drive.
  action callbackReturns = all {
    inCallback,
    input' = "return",
    stopped' = stopped,
    notified' = notified.concat(queue),
    queue' = [],
    inCallback' = false,
    userStopping' = userStopping,
    reserved' = reserved,
    keepEnd,
    keepCallbacks,
  }

  // From outside: a drive stops what is left if `/user` is stopping or the
  // end is reserved, runs registered `registerOnTermination` callbacks in
  // reverse registration order (LIFO), and takes the end. A drive with nothing
  // to do changes nothing, so the model never runs out of steps.
  action driveWith(reportFailure: bool, returns: bool): bool = all {
    not(inCallback),
    input' = "drive",
    stopped' = if ((userStopping or reserved) and not(completed)) stopped.concat(unstopped(stopped)) else stopped,
    notified' = if ((userStopping or reserved) and not(completed)) notified.concat(unstopped(stopped)) else notified,
    queue' = queue,
    inCallback' = false,
    userStopping' = userStopping,
    reserved' = false,
    completed' = (completed or userStopping or reserved),
    wakes' = if ((userStopping or reserved) and not(completed)) wakes.append("wake") else wakes,
    registered' = registered,
    ranCallbacks' = if ((userStopping or reserved) and not(completed)) reverseList(registered) else ranCallbacks,
    rejected' = rejected,
    acceptedAfterEnd' = acceptedAfterEnd,
    failingRegistered' = failingRegistered,
    // A callback that throws is reported once, and the drive returns (#578).
    reports' = if ((userStopping or reserved) and not(completed) and failingRegistered and reportFailure)
      reports + 1 else reports,
    escaped' = (escaped or ((userStopping or reserved) and not(completed) and failingRegistered and not(returns))),
  }

  action drive = driveWith(true, true)

  // Defect (#578): the callback that throws is dropped without a report.
  action driveBugUnreported = driveWith(false, true)

  // Defect (#578): the drive raises what the callback threw to its caller.
  action driveBugRethrow = driveWith(true, false)

  // Defect (#1860): the system runs `registerOnTermination` callbacks in FIFO
  // insertion order instead of reverse (LIFO) order (`ActorSystemSpec.scala:215`).
  action driveBugFifoOrder = all {
    not(inCallback), userStopping or reserved, not(completed),
    input' = "drive",
    stopped' = stopped.concat(unstopped(stopped)),
    notified' = notified.concat(unstopped(stopped)),
    queue' = queue,
    inCallback' = false,
    userStopping' = userStopping,
    reserved' = false,
    completed' = true,
    wakes' = wakes.append("wake"),
    registered' = registered,
    ranCallbacks' = registered,
    rejected' = rejected,
    acceptedAfterEnd' = acceptedAfterEnd,
    failingRegistered' = failingRegistered,
    reports' = if (failingRegistered) reports + 1 else reports,
    escaped' = escaped,
  }

  action step = any {
    stopFirst, stopSecond, stopUser, nestedRun, terminate, callbackReturns, drive,
    registerCb1, registerCb2, registerCbFail, registerAfterEnd,
  }

  // The future is never completed while a termination callback is running.
  val completedOnlyAfterTheCallbacks = not(completed) or not(inCallback)
  // Every reference stopped before the end has had its callbacks run.
  val everyAcceptedNoticeRuns = not(completed) or stopped.indices().forall(i => has(notified, stopped[i]))
  // Each notice runs once, and the end wakes its waiter once.
  val noticesRunOnce = notified.indices().forall(i => notified.indices().forall(j => i == j or notified[i] != notified[j]))
  val wokenOnce = wakes.length() <= 1
  // `registerOnTermination` callbacks run only when the system ends, in reverse
  // registration order (LIFO), and post-termination registrations are rejected.
  val registeredCallbacksRunOnlyOnEnd = completed or ranCallbacks == []
  val registeredCallbacksRunInReverseOrder = not(completed) or ranCallbacks == reverseList(registered)
  val postTerminationRegistrationRejected = all {
    not(acceptedAfterEnd),
    completed or rejected == [],
    rejected.indices().forall(i => not(has(registered, rejected[i])) and not(has(ranCallbacks, rejected[i]))),
  }

  // A callback that throws is reported exactly once when the end runs it, and
  // the call that drives the end returns (#578).
  val callbackFailureReportedOnceAndReturns = all {
    not(escaped),
    reports == (if (completed and failingRegistered) 1 else 0),
  }

  val invariant = all {
    completedOnlyAfterTheCallbacks,
    everyAcceptedNoticeRuns,
    noticesRunOnce,
    wokenOnce,
    registeredCallbacksRunOnlyOnEnd,
    registeredCallbacksRunInReverseOrder,
    postTerminationRegistrationRejected,
    callbackFailureReportedOnceAndReturns,
  }

  // The order of #707: the end the callback starts completes on the drive after
  // it returns, and the notice of `second` runs before that.
  run endFromACallbackTest = init
    .then(stopFirst)
    .then(stopSecond)
    .then(stopUser)
    .then(nestedRun)
    .expect(not(completed) and wakes == [] and invariant)
    .then(callbackReturns)
    .expect(not(completed) and wakes == [] and invariant)
    .then(drive)
    .expect(notified == ["first", "second"] and completed and wakes == ["wake"] and invariant)

  // The same end without a queued notice.
  run endFromACallbackWithoutASiblingTest = init
    .then(stopFirst)
    .then(stopUser)
    .then(nestedRun)
    .expect(not(completed) and invariant)
    .then(callbackReturns)
    .expect(not(completed) and wakes == [] and invariant)
    .then(drive)
    .expect(notified == ["first", "second"] and completed and wakes == ["wake"] and invariant)

  // The callback stops `/user` but does not drive: the end comes with the
  // next drive outside.
  run endOnTheNextDriveTest = init
    .then(stopFirst)
    .then(stopSecond)
    .then(stopUser)
    .then(callbackReturns)
    .expect(notified == ["first", "second"] and not(completed) and invariant)
    .then(drive)
    .expect(completed and wakes == ["wake"] and invariant)

  // Control: a callback that stops another reference and does not end the
  // system (the case #702 already covers).
  run noEndTest = init
    .then(stopFirst)
    .then(stopSecond)
    .then(callbackReturns)
    .expect(notified == ["first", "second"] and not(completed) and wakes == [] and invariant)

  // #836: `terminate` from the callback completes the end on the drive after the
  // callback returns, and the notice of `second` runs before that.
  run terminateFromACallbackTest = init
    .then(stopFirst)
    .then(stopSecond)
    .then(terminate)
    .expect(not(completed) and wakes == [] and invariant)
    .then(callbackReturns)
    .expect(not(completed) and wakes == [] and invariant)
    .then(drive)
    .expect(notified == ["first", "second"] and completed and wakes == ["wake"] and invariant)

  // The same end without a queued notice: the end stops `second` itself.
  run terminateFromACallbackWithoutASiblingTest = init
    .then(stopFirst)
    .then(terminate)
    .expect(not(completed) and wakes == [] and invariant)
    .then(callbackReturns)
    .expect(not(completed) and wakes == [] and invariant)
    .then(drive)
    .expect(notified == ["first", "second"] and completed and wakes == ["wake"] and invariant)

  // The callback goes on after `terminate`: it stops `second` and drives the
  // system, and the end still waits for it to return.
  run terminateThenGoOnTest = init
    .then(stopFirst)
    .then(terminate)
    .then(stopSecond)
    .then(nestedRun)
    .expect(not(completed) and wakes == [] and invariant)
    .then(callbackReturns)
    .expect(not(completed) and wakes == [] and invariant)
    .then(drive)
    .expect(notified == ["first", "second"] and completed and wakes == ["wake"] and invariant)

  // #1860: multiple `registerOnTermination` callbacks execute in reverse
  // registration order (LIFO) before `whenTerminated` completes.
  run registerOnTerminationReverseOrderTest = init
    .then(registerCb1)
    .then(registerCb2)
    .then(stopFirst)
    .then(terminate)
    .expect(ranCallbacks == [] and not(completed) and invariant)
    .then(callbackReturns)
    .expect(ranCallbacks == [] and not(completed) and wakes == [] and invariant)
    .then(drive)
    .expect(ranCallbacks == ["cb2", "cb1"] and completed and wakes == ["wake"] and invariant)

  // #1860: `registerOnTermination` after termination is rejected with
  // `RejectedExecutionException` and does not run.
  run registerOnTerminationRejectedAfterEndTest = init
    .then(registerCb1)
    .then(registerCb2)
    .then(stopFirst)
    .then(terminate)
    .then(callbackReturns)
    .then(drive)
    .expect(ranCallbacks == ["cb2", "cb1"] and completed and invariant)
    .then(registerAfterEnd)
    .expect(rejected == ["cbLate"] and ranCallbacks == ["cb2", "cb1"] and completed and invariant)

  // #1860: registering while shutdown is in progress (before completion) runs
  // the callback on termination, while registering after completion is rejected.
  run registerOnTerminationDuringShutdownTest = init
    .then(stopFirst)
    .then(terminate)
    .then(registerCb1)
    .expect(registered == ["cb1"] and ranCallbacks == [] and not(completed) and invariant)
    .then(callbackReturns)
    .then(drive)
    .expect(ranCallbacks == ["cb1"] and completed and invariant)
    .then(registerAfterEnd)
    .expect(rejected == ["cbLate"] and ranCallbacks == ["cb1"] and completed and invariant)

  // #578: a callback that throws is reported once, the callback registered
  // before it still runs, and the end completes.
  run registerOnTerminationFailureReportedTest = init
    .then(registerCb1)
    .then(registerCbFail)
    .then(stopFirst)
    .then(terminate)
    .then(callbackReturns)
    .then(drive)
    .expect(ranCallbacks == ["cbFail", "cb1"] and reports == 1 and not(escaped) and completed and invariant)

  // Negative control (#578): the callback that throws is not reported.
  run bugRegisterOnTerminationFailureUnreportedTest = init
    .then(registerCbFail)
    .then(stopFirst)
    .then(terminate)
    .then(callbackReturns)
    .then(driveBugUnreported)
    .expect(completed and reports == 0 and not(callbackFailureReportedOnceAndReturns) and not(invariant))

  // Negative control (#578): what the callback threw reaches the caller.
  run bugRegisterOnTerminationFailureRethrownTest = init
    .then(registerCbFail)
    .then(stopFirst)
    .then(terminate)
    .then(callbackReturns)
    .then(driveBugRethrow)
    .expect(completed and escaped and not(callbackFailureReportedOnceAndReturns) and not(invariant))

  // Negative control (#707): the nested drive ends the system inside the callback.
  run bugEndsInsideTheCallbackTest = init
    .then(stopFirst)
    .then(stopSecond)
    .then(stopUser)
    .then(nestedRunBugEnds)
    .expect(not(completedOnlyAfterTheCallbacks) and not(everyAcceptedNoticeRuns) and not(invariant))

  // Negative control (#836): `terminate` ends the system inside the callback.
  run bugTerminateEndsInsideTheCallbackTest = init
    .then(stopFirst)
    .then(stopSecond)
    .then(terminateBugEnds)
    .expect(not(completedOnlyAfterTheCallbacks) and not(everyAcceptedNoticeRuns) and not(invariant))

  // Negative control (#1860): multiple `registerOnTermination` callbacks run
  // in FIFO order instead of reverse (LIFO) order.
  run bugRegisterOnTerminationFifoOrderTest = init
    .then(registerCb1)
    .then(registerCb2)
    .then(stopFirst)
    .then(terminate)
    .then(callbackReturns)
    .then(driveBugFifoOrder)
    .expect(ranCallbacks == ["cb1", "cb2"] and not(registeredCallbacksRunInReverseOrder) and not(invariant))

  // Negative control (#1860): `registerOnTermination` after termination is
  // erroneously accepted instead of rejected with `RejectedExecutionException`.
  run bugRegisterAfterTerminationAcceptedTest = init
    .then(registerCb1)
    .then(stopFirst)
    .then(terminate)
    .then(callbackReturns)
    .then(drive)
    .expect(completed and invariant)
    .then(registerAfterEndBugAccepts)
    .expect(not(postTerminationRegistrationRejected) and not(registeredCallbacksRunInReverseOrder) and not(invariant))
}
