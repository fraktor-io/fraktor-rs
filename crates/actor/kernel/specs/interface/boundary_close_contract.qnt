// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// #635, #3999: a system ends although the `close` of its shard boundary panics,
// and the end fails when the log handler panics at the report of that.
//
// Pekko v2.0.0 closes its scheduler from a termination callback, which runs
// once (`ActorSystem.scala:1093`). The callbacks are chained with `andThen`
// (`ActorSystem.scala:1354`): one that throws is logged, `whenTerminated`
// still completes, the other callbacks still run, and `terminate` does not
// throw. A message sent to a terminated system goes to dead letters and is not
// kept.
//
// The dispatcher logs what a callback throws (`AbstractDispatcher.scala:220-224`).
// What the log handler throws there fails the future of that `andThen`, and so
// `whenTerminated` (`ActorSystem.scala:1335-1363`). It does not reach the caller
// of `terminate` either.
//
// The port runs registered `register_on_termination` callbacks first, then
// runs the boundary's `close` once, and completes `when_terminated` even if
// `close` unwinds. A system with a failure catcher (the std default) catches
// its panic, logs it as an `Error`, and ends within `terminate`. When the log
// handler panics at that `Error`, the end fails with what the handler raised. A system
// without one (the `no_std` kernel) lets the panic reach the caller;
// registered callbacks have already run, and `when_terminated` still completes
// via the unwind guard.
//
// The payloads are "pre", sent to `/user` before the end, and "post", sent
// after it. The mailbox of `/user` takes "pre", and it has closed before the
// boundary does, so neither payload outlives the end, whatever `close` does.
//
// `boundary_close_rules` says what a user sees and what the end promises them.
// `boundary_close` is the model that keeps it. Whether a callback is registered,
// and whether the system has ended or is dropped, is known to the model alone.
module boundary_close_rules {
  // What a user sees after a step: the system they made, and what its end did.
  type Observation = {
    input: str,
    catches: bool,
    closeFails: bool,
    // The log handler panics at every error that it takes.
    handlerPanics: bool,
    closeAttempts: int,
    callerUnwound: bool,
    completed: bool,
    // Whose panic `when_terminated` fails with: "none", or "handler".
    failedWith: str,
    callbackRuns: int,
    errors: int,
    held: List[str],
    released: List[str],
  }

  pure def has(l: List[str], x: str): bool = l.indices().exists(i => l[i] == x)

  // The end closes the boundary. So the system has ended once `close` was tried.
  pure def hasEnded(seen: Observation): bool = seen.closeAttempts == 1

  // A catcher reports a `close` that fails, and nothing else of the end is reported.
  pure def isReported(seen: Observation): bool = seen.closeFails and seen.catches

  pure def failureOfTheEnd(seen: Observation): str =
    if (isReported(seen) and seen.handlerPanics) "handler" else "none"

  pure def contractHolds(seen: Observation): bool = and {
    // The boundary's close is tried once.
    seen.closeAttempts <= 1,
    // Termination always completes, whatever `close` does.
    seen.completed iff hasEnded(seen),
    // A catcher keeps the panic from its caller and logs it once.
    seen.catches implies not(seen.callerUnwound),
    seen.errors == (if (hasEnded(seen) and isReported(seen)) 1 else 0),
    // The end fails with what the log handler raised at that report, and with nothing else.
    seen.failedWith == (if (hasEnded(seen)) failureOfTheEnd(seen) else "none"),
    // No payload is kept once the system has ended, and none that is sent after that.
    hasEnded(seen) implies seen.held == [],
    not(has(seen.held, "post")),
    // Each payload either waits or is released, once.
    seen.held.indices().forall(i => not(has(seen.released, seen.held[i]))),
    seen.held.concat(seen.released).length() <= 2,
  }
}

module boundary_close {
  import boundary_close_rules.*

  type Input =
    | Ready
    | Configure({ catches: bool, closeFails: bool, handlerPanics: bool })
    | RegisterCallback
    | SendBefore
    | Terminate
    | Drive
    | SendAfter
    | DropSystem
    | Idle

  var input: Input
  var now: Observation
  var hasCallback: bool
  var terminated: bool
  var dropped: bool

  val configured = now.input != "ready"
  val unwinds = now.closeFails and not(now.catches)
  val sent = now.held.concat(now.released)

  action init = all {
    input' = Ready,
    now' = {
      input: "ready",
      catches: false,
      closeFails: false,
      handlerPanics: false,
      closeAttempts: 0,
      callerUnwound: false,
      completed: false,
      failedWith: "none",
      callbackRuns: 0,
      errors: 0,
      held: [],
      released: [],
    },
    hasCallback' = false,
    terminated' = false,
    dropped' = false,
  }

  // The end that `terminate`, or the `terminate` of a drop, runs.
  action end(name: str, isDrop: bool): bool = all {
    input' = if (isDrop) DropSystem else Terminate,
    now' = {
      ...now,
      input: name,
      closeAttempts: 1,
      callerUnwound: unwinds,
      completed: true,
      failedWith: failureOfTheEnd(now),
      callbackRuns: if (hasCallback) 1 else 0,
      errors: if (now.closeFails and now.catches) 1 else 0,
      held: [],
      released: now.released.concat(now.held),
    },
    hasCallback' = hasCallback,
    terminated' = true,
    dropped' = isDrop,
  }

  action configure(c: bool, f: bool, h: bool): bool = all {
    not(configured),
    input' = Configure({ catches: c, closeFails: f, handlerPanics: h }),
    now' = { ...now, input: "configure", catches: c, closeFails: f, handlerPanics: h },
    hasCallback' = hasCallback,
    terminated' = terminated,
    dropped' = dropped,
  }

  action registerCallback = all {
    configured, not(terminated), not(hasCallback),
    input' = RegisterCallback,
    now' = { ...now, input: "register_callback" },
    hasCallback' = true,
    terminated' = terminated,
    dropped' = dropped,
  }

  action sendBefore = all {
    configured, not(terminated), not(has(sent, "pre")),
    input' = SendBefore,
    now' = { ...now, input: "send_before", held: now.held.append("pre") },
    hasCallback' = hasCallback,
    terminated' = terminated,
    dropped' = dropped,
  }

  action terminate = all {
    configured, not(terminated),
    end("terminate", false),
  }

  // A drive after the end finds nothing.
  action drive = all {
    terminated, not(dropped),
    input' = Drive,
    now' = { ...now, input: "drive", callerUnwound: false },
    hasCallback' = hasCallback,
    terminated' = terminated,
    dropped' = dropped,
  }

  action sendAfter = all {
    terminated, not(dropped), not(has(sent, "post")),
    input' = SendAfter,
    now' = { ...now, input: "send_after", released: now.released.append("post") },
    hasCallback' = hasCallback,
    terminated' = terminated,
    dropped' = dropped,
  }

  // Dropping a running system terminates it. Dropping a terminated one is a
  // no-op on the boundary.
  action dropSystem = all {
    configured, not(dropped),
    if (terminated) all {
      input' = DropSystem,
      now' = { ...now, input: "drop", callerUnwound: false },
      hasCallback' = hasCallback,
      terminated' = terminated,
      dropped' = true,
    } else end("drop", true),
  }

  action idle = all {
    dropped,
    input' = Idle,
    now' = now,
    hasCallback' = hasCallback,
    terminated' = terminated,
    dropped' = dropped,
  }

  action step = any {
    nondet c = Set(true, false).oneOf()
    nondet f = Set(true, false).oneOf()
    nondet h = Set(true, false).oneOf()
    configure(c, f, h),
    registerCallback,
    sendBefore,
    terminate,
    drive,
    sendAfter,
    dropSystem,
    idle,
  }

  // Defect actions for negative-control runs.
  action terminateBugCatcherUnwinds = all {
    configured, not(terminated), now.catches, now.closeFails,
    input' = Terminate,
    now' = {
      ...now,
      input: "terminate",
      closeAttempts: 1,
      callerUnwound: true,
      completed: true,
      failedWith: failureOfTheEnd(now),
      callbackRuns: if (hasCallback) 1 else 0,
      errors: 1,
      held: [],
      released: now.released.concat(now.held),
    },
    hasCallback' = hasCallback,
    terminated' = true,
    dropped' = false,
  }

  action terminateBugFailureUnlogged = all {
    configured, not(terminated), now.catches, now.closeFails,
    input' = Terminate,
    now' = {
      ...now,
      input: "terminate",
      closeAttempts: 1,
      callerUnwound: false,
      completed: true,
      failedWith: failureOfTheEnd(now),
      callbackRuns: if (hasCallback) 1 else 0,
      errors: 0,
      held: [],
      released: now.released.concat(now.held),
    },
    hasCallback' = hasCallback,
    terminated' = true,
    dropped' = false,
  }

  action terminateBugCallbackSkipped = all {
    configured, not(terminated), hasCallback,
    input' = Terminate,
    now' = {
      ...now,
      input: "terminate",
      closeAttempts: 1,
      callerUnwound: unwinds,
      completed: true,
      failedWith: failureOfTheEnd(now),
      callbackRuns: 0,
      errors: if (now.closeFails and now.catches) 1 else 0,
      held: [],
      released: now.released.concat(now.held),
    },
    hasCallback' = hasCallback,
    terminated' = true,
    dropped' = false,
  }

  action terminateBugUncaughtIncomplete = all {
    configured, not(terminated), unwinds,
    input' = Terminate,
    now' = {
      ...now,
      input: "terminate",
      closeAttempts: 1,
      callerUnwound: true,
      completed: false,
      failedWith: "none",
      callbackRuns: if (hasCallback) 1 else 0,
      errors: 0,
      held: [],
      released: now.released.concat(now.held),
    },
    hasCallback' = hasCallback,
    terminated' = true,
    dropped' = false,
  }

  // What the log handler raised is lost, which is how the port ended before #3999.
  action terminateBugHandlerPanicLost = all {
    configured, not(terminated), isReported(now), now.handlerPanics,
    input' = Terminate,
    now' = {
      ...now,
      input: "terminate",
      closeAttempts: 1,
      callerUnwound: false,
      completed: true,
      failedWith: "none",
      callbackRuns: if (hasCallback) 1 else 0,
      errors: 1,
      held: [],
      released: now.released.concat(now.held),
    },
    hasCallback' = hasCallback,
    terminated' = true,
    dropped' = false,
  }

  val invariant = all {
    contractHolds(now),
    terminated iff hasEnded(now),
    // The end runs a registered callback once.
    now.callbackRuns == (if (terminated and hasCallback) 1 else 0),
  }

  run closeReturnsTest = init
    .then(configure(true, false, false)).then(registerCallback).then(sendBefore)
    .then(terminate).then(sendAfter).then(dropSystem)
    .expect(invariant and now.completed and now.closeAttempts == 1 and now.errors == 0
      and now.callbackRuns == 1 and now.held == [] and now.released == ["pre", "post"])

  run caughtFailureTest = init
    .then(configure(true, true, false)).then(registerCallback).then(sendBefore)
    .then(terminate).then(sendAfter).then(dropSystem)
    .expect(invariant and now.completed and now.errors == 1 and now.callbackRuns == 1
      and now.released == ["pre", "post"] and now.closeAttempts == 1)

  run uncaughtFailureTest = init
    .then(configure(false, true, false)).then(registerCallback).then(sendBefore)
    .then(terminate)
    .expect(invariant and now.callerUnwound and now.completed and now.callbackRuns == 1 and now.held == [])
    .then(drive).then(sendAfter).then(dropSystem)
    .expect(invariant and now.completed and now.callbackRuns == 1 and now.held == []
      and now.released == ["pre", "post"] and now.closeAttempts == 1)

  run droppedUncaughtFailureTest = init
    .then(configure(false, true, false)).then(registerCallback).then(sendBefore).then(dropSystem)
    .expect(invariant and now.callerUnwound and now.completed and now.callbackRuns == 1
      and now.held == [] and now.released == ["pre"] and now.closeAttempts == 1)

  run droppedCaughtFailureTest = init
    .then(configure(true, true, false)).then(registerCallback).then(dropSystem)
    .expect(invariant and now.completed and now.callbackRuns == 1 and now.errors == 1)

  run handlerPanicFailsTheEndTest = init
    .then(configure(true, true, true)).then(registerCallback).then(sendBefore)
    .then(terminate)
    .expect(invariant and now.completed and now.failedWith == "handler" and not(now.callerUnwound)
      and now.errors == 1 and now.callbackRuns == 1 and now.released == ["pre"])
    .then(drive).then(sendAfter).then(dropSystem)
    .expect(invariant and now.completed and now.failedWith == "handler" and now.errors == 1
      and now.callbackRuns == 1 and now.released == ["pre", "post"] and now.closeAttempts == 1)

  run droppedHandlerPanicTest = init
    .then(configure(true, true, true)).then(registerCallback).then(sendBefore).then(dropSystem)
    .expect(invariant and now.completed and now.failedWith == "handler" and not(now.callerUnwound)
      and now.errors == 1 and now.callbackRuns == 1 and now.released == ["pre"])

  // The handler has nothing to take when `close` returns, or when nobody catches its panic.
  run handlerWithoutAReportTest = init
    .then(configure(true, false, true)).then(registerCallback).then(terminate)
    .expect(invariant and now.completed and now.failedWith == "none" and now.errors == 0)

  run uncaughtFailureWithoutAReportTest = init
    .then(configure(false, true, true)).then(registerCallback).then(terminate)
    .expect(invariant and now.completed and now.failedWith == "none" and now.errors == 0
      and now.callerUnwound)

  // Negative-control runs: each breaks one rule of the invariant.
  run bugCatcherUnwindsTest = init
    .then(configure(true, true, false)).then(registerCallback).then(sendBefore)
    .then(terminateBugCatcherUnwinds)
    .expect(not(invariant))

  run bugCaughtFailureUnloggedTest = init
    .then(configure(true, true, false)).then(registerCallback).then(sendBefore)
    .then(terminateBugFailureUnlogged)
    .expect(not(invariant))

  run bugCallbackSkippedTest = init
    .then(configure(true, false, false)).then(registerCallback).then(sendBefore)
    .then(terminateBugCallbackSkipped)
    .expect(not(invariant))

  run bugUncaughtCloseNeverCompletesTest = init
    .then(configure(false, true, false)).then(registerCallback).then(sendBefore)
    .then(terminateBugUncaughtIncomplete)
    .expect(not(invariant))

  run bugHandlerPanicLostTest = init
    .then(configure(true, true, true)).then(registerCallback).then(sendBefore)
    .then(terminateBugHandlerPanicLost)
    .expect(not(invariant))
}
