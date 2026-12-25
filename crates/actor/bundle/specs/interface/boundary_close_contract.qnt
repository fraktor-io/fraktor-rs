// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// #635: a system ends although the `close` of its shard boundary panics.
//
// Pekko v2.0.0 closes its scheduler from a termination callback, which runs
// once (`ActorSystem.scala:1093`). The callbacks are chained with `andThen`
// (`ActorSystem.scala:1354`): one that throws is logged, `whenTerminated`
// still completes, the other callbacks still run, and `terminate` does not
// throw. A message sent to a terminated system goes to dead letters and is not
// kept.
//
// The port runs registered `register_on_termination` callbacks first, then
// runs the boundary's `close` once, and completes `when_terminated` even if
// `close` unwinds. A system with a failure catcher (the std default) catches
// its panic, logs it as an `Error`, drains held envelopes, and ends within
// `terminate`. A system without one (the `no_std` kernel) lets the panic reach
// the caller; registered callbacks have already run, `when_terminated` still
// completes via the unwind guard, and the unwind does not poll the boundary,
// so an envelope still in it when `close` runs waits for the next drive. A
// send after the end is dropped by the system, not handed to the boundary.
//
// The payloads are "pre", sent before the end and still in flight in the
// boundary when `close` runs, and "post", sent after the end.
module boundary_close {
  type Input =
    | Ready
    | Configure({ catches: bool, closeFails: bool })
    | RegisterCallback
    | SendBefore
    | Terminate
    | Drive
    | SendAfter
    | DropSystem
    | Idle

  type State = {
    input: str,
    catches: bool,
    closeFails: bool,
    closeAttempts: int,
    callerUnwound: bool,
    completed: bool,
    callbackRuns: int,
    errors: int,
    held: List[str],
    released: List[str],
  }

  var input: Input
  var now: State
  var hasCallback: bool
  var terminated: bool
  var dropped: bool

  pure def has(l: List[str], x: str): bool = l.indices().exists(i => l[i] == x)
  val configured = now.input != "ready"
  val unwinds = now.closeFails and not(now.catches)
  val sent = now.held.concat(now.released)

  action init = all {
    input' = Ready,
    now' = {
      input: "ready",
      catches: false,
      closeFails: false,
      closeAttempts: 0,
      callerUnwound: false,
      completed: false,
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
      callbackRuns: if (hasCallback) 1 else 0,
      errors: if (now.closeFails and now.catches) 1 else 0,
      held: if (unwinds) now.held else [],
      released: if (unwinds) now.released else now.released.concat(now.held),
    },
    hasCallback' = hasCallback,
    terminated' = true,
    dropped' = isDrop,
  }

  action configure(c: bool, f: bool): bool = all {
    not(configured),
    input' = Configure({ catches: c, closeFails: f }),
    now' = { ...now, input: "configure", catches: c, closeFails: f },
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

  // Drives after the end take envelopes left in the boundary when `close`
  // unwound, which the closed system drops.
  action drive = all {
    terminated, not(dropped),
    input' = Drive,
    now' = {
      ...now,
      input: "drive",
      callerUnwound: false,
      held: [],
      released: now.released.concat(now.held),
    },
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
      now' = {
        ...now,
        input: "drop",
        callerUnwound: false,
        held: [],
        released: now.released.concat(now.held),
      },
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
    configure(c, f),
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
      callbackRuns: 0,
      errors: if (now.closeFails and now.catches) 1 else 0,
      held: if (unwinds) now.held else [],
      released: if (unwinds) now.released else now.released.concat(now.held),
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
      callbackRuns: if (hasCallback) 1 else 0,
      errors: 0,
      held: now.held,
      released: now.released,
    },
    hasCallback' = hasCallback,
    terminated' = true,
    dropped' = false,
  }

  val invariant = all {
    // The boundary's close is tried once.
    now.closeAttempts <= 1,
    terminated iff now.closeAttempts == 1,
    // A send after the end is never kept.
    not(has(now.held, "post")),
    // A catcher keeps the panic from its caller and logs it once.
    now.catches implies not(now.callerUnwound),
    now.errors == (if (terminated and now.closeFails and now.catches) 1 else 0),
    // Termination always completes and runs registered callbacks once.
    now.completed iff terminated,
    now.callbackRuns == (if (terminated and hasCallback) 1 else 0),
    (terminated and not(unwinds)) implies now.held == [],
    // Each payload is either kept by the boundary or released, once.
    now.held.indices().forall(i => not(has(now.released, now.held[i]))),
    sent.length() <= 2,
  }

  run closeReturnsTest = init
    .then(configure(true, false)).then(registerCallback).then(sendBefore)
    .then(terminate).then(sendAfter).then(dropSystem)
    .expect(invariant and now.completed and now.closeAttempts == 1 and now.errors == 0
      and now.callbackRuns == 1 and now.held == [] and now.released == ["pre", "post"])

  run caughtFailureTest = init
    .then(configure(true, true)).then(registerCallback).then(sendBefore)
    .then(terminate).then(sendAfter).then(dropSystem)
    .expect(invariant and now.completed and now.errors == 1 and now.callbackRuns == 1
      and now.released == ["pre", "post"] and now.closeAttempts == 1)

  run uncaughtFailureTest = init
    .then(configure(false, true)).then(registerCallback).then(sendBefore)
    .then(terminate)
    .expect(invariant and now.callerUnwound and now.completed and now.callbackRuns == 1 and now.held == ["pre"])
    .then(drive).then(sendAfter).then(dropSystem)
    .expect(invariant and now.completed and now.callbackRuns == 1 and now.held == []
      and now.released == ["pre", "post"] and now.closeAttempts == 1)

  run droppedUncaughtFailureTest = init
    .then(configure(false, true)).then(registerCallback).then(sendBefore).then(dropSystem)
    .expect(invariant and now.callerUnwound and now.completed and now.callbackRuns == 1
      and now.held == ["pre"] and now.closeAttempts == 1)

  run droppedCaughtFailureTest = init
    .then(configure(true, true)).then(registerCallback).then(dropSystem)
    .expect(invariant and now.completed and now.callbackRuns == 1 and now.errors == 1)

  // Negative-control runs: each breaks one rule of the invariant.
  run bugCatcherUnwindsTest = init
    .then(configure(true, true)).then(registerCallback).then(sendBefore)
    .then(terminateBugCatcherUnwinds)
    .expect(not(invariant))

  run bugCaughtFailureUnloggedTest = init
    .then(configure(true, true)).then(registerCallback).then(sendBefore)
    .then(terminateBugFailureUnlogged)
    .expect(not(invariant))

  run bugCallbackSkippedTest = init
    .then(configure(true, false)).then(registerCallback).then(sendBefore)
    .then(terminateBugCallbackSkipped)
    .expect(not(invariant))

  run bugUncaughtCloseNeverCompletesTest = init
    .then(configure(false, true)).then(registerCallback).then(sendBefore)
    .then(terminateBugUncaughtIncomplete)
    .expect(not(invariant))
}
