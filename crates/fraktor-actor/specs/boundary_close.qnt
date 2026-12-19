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
// The port runs the boundary's `close` once, last in the end of the system. A
// system with a failure catcher (the std default) catches its panic, logs it as
// an `Error` and ends within `terminate`. A system without one (the `no_std`
// kernel) lets the panic reach the caller; the end still completes, a
// callback taken by the end runs on the next drive, and the unwind does not
// poll the boundary, so an envelope still in it when the close runs waits for
// the next drives. A send after the end is dropped by the system, not handed to the
// boundary. A system dropped without `terminate` whose `close` unwinds while a
// callback waits is left to #393.
//
// The payloads are "pre", sent before the end and still in flight in the
// boundary when the close runs, and "post", sent after the end.
// Every collection is a list so the fixture the replay reads stays plain JSON.
module boundary_close {
  var input: str
  var catches: bool
  var closeFails: bool
  var hasCallback: bool
  var terminated: bool
  var dropped: bool
  var closeAttempts: List[str]
  var callerUnwound: bool
  var completed: bool
  var callbackRuns: List[str]
  var errors: List[str]
  var held: List[str]
  var released: List[str]

  pure def has(l: List[str], x: str): bool = l.indices().exists(i => l[i] == x)
  val configured = input != "ready"
  val unwinds = closeFails and not(catches)
  val sent = held.concat(released)

  action init = all {
    input' = "ready",
    catches' = false,
    closeFails' = false,
    hasCallback' = false,
    terminated' = false,
    dropped' = false,
    closeAttempts' = [],
    callerUnwound' = false,
    completed' = false,
    callbackRuns' = [],
    errors' = [],
    held' = [],
    released' = [],
  }

  // The end that `terminate`, or the `terminate` of a drop, runs.
  action end(name: str, isDrop: bool): bool = all {
    input' = name,
    terminated' = true,
    dropped' = isDrop,
    closeAttempts' = ["close"],
    callerUnwound' = unwinds,
    completed' = (not(unwinds) or not(hasCallback)),
    callbackRuns' = if (hasCallback and not(unwinds)) ["callback"] else [],
    errors' = if (closeFails and catches) ["closeFailed"] else [],
    held' = if (unwinds) held else [],
    released' = if (unwinds) released else released.concat(held),
    catches' = catches, closeFails' = closeFails, hasCallback' = hasCallback,
  }

  action configure(c: bool, f: bool): bool = all {
    not(configured),
    input' = "configure",
    catches' = c,
    closeFails' = f,
    hasCallback' = hasCallback, terminated' = terminated, dropped' = dropped,
    closeAttempts' = closeAttempts, callerUnwound' = callerUnwound, completed' = completed,
    callbackRuns' = callbackRuns, errors' = errors, held' = held, released' = released,
  }

  action registerCallback = all {
    configured, not(terminated), not(hasCallback),
    input' = "register_callback",
    hasCallback' = true,
    catches' = catches, closeFails' = closeFails, terminated' = terminated, dropped' = dropped,
    closeAttempts' = closeAttempts, callerUnwound' = callerUnwound, completed' = completed,
    callbackRuns' = callbackRuns, errors' = errors, held' = held, released' = released,
  }

  action sendBefore = all {
    configured, not(terminated), not(has(sent, "pre")),
    input' = "send_before",
    held' = held.append("pre"),
    catches' = catches, closeFails' = closeFails, hasCallback' = hasCallback,
    terminated' = terminated, dropped' = dropped, closeAttempts' = closeAttempts,
    callerUnwound' = callerUnwound, completed' = completed, callbackRuns' = callbackRuns,
    errors' = errors, released' = released,
  }

  action terminate = all {
    configured, not(terminated),
    end("terminate", false),
  }

  // Drives after the end run a callback the unwind left and take the
  // envelopes left in the boundary, which the closed system drops.
  action drive = all {
    terminated, not(dropped),
    input' = "drive",
    callerUnwound' = false,
    callbackRuns' = if (hasCallback) ["callback"] else [],
    completed' = true,
    held' = [],
    released' = released.concat(held),
    catches' = catches, closeFails' = closeFails, hasCallback' = hasCallback,
    terminated' = terminated, dropped' = dropped, closeAttempts' = closeAttempts, errors' = errors,
  }

  action sendAfter = all {
    terminated, not(dropped), not(has(sent, "post")),
    input' = "send_after",
    released' = released.append("post"),
    catches' = catches, closeFails' = closeFails, hasCallback' = hasCallback,
    terminated' = terminated, dropped' = dropped, closeAttempts' = closeAttempts,
    callerUnwound' = callerUnwound, completed' = completed, callbackRuns' = callbackRuns,
    errors' = errors, held' = held,
  }

  // Dropping a running system terminates it. Dropping a terminated one only
  // asks whether it has terminated, which runs a callback an unwind left.
  action drop = all {
    configured, not(dropped),
    if (terminated) all {
      input' = "drop",
      dropped' = true,
      callerUnwound' = false,
      callbackRuns' = if (hasCallback) ["callback"] else [],
      completed' = true,
      catches' = catches, closeFails' = closeFails, hasCallback' = hasCallback,
      terminated' = terminated, closeAttempts' = closeAttempts, errors' = errors,
      held' = held, released' = released,
    } else all {
      // #393: a drop-only end whose close unwinds while a callback waits.
      not(unwinds and hasCallback),
      end("drop", true),
    },
  }

  action step = any {
    nondet c = Set(true, false).oneOf()
    nondet f = Set(true, false).oneOf()
    configure(c, f),
    registerCallback, sendBefore, terminate, drive, sendAfter, drop,
  }

  val invariant = all {
    // The boundary's close is tried once.
    closeAttempts.length() <= 1,
    terminated iff closeAttempts.length() == 1,
    // A send after the end is never kept.
    not(has(held, "post")),
    // A catcher keeps the panic from its caller and logs it once.
    catches implies not(callerUnwound),
    errors.length() == (if (terminated and closeFails and catches) 1 else 0),
    // The end completes within the call unless the close unwound while a
    // callback waits for the next drive.
    completed implies terminated,
    (terminated and not(hasCallback)) implies completed,
    (terminated and not(unwinds)) implies all {
      completed,
      held == [],
      callbackRuns.length() == (if (hasCallback) 1 else 0),
    },
    callbackRuns.length() <= 1,
    // Each payload is either kept by the boundary or released, once.
    held.indices().forall(i => not(has(released, held[i]))),
    sent.length() <= 2,
  }

  val closeReturned = completed and closeAttempts == ["close"] and errors == [] and held == []
  run closeReturnsTest = init
    .then(configure(true, false)).then(registerCallback).then(sendBefore)
    .then(terminate).then(sendAfter).then(drop)
    .expect(invariant and closeReturned and callbackRuns == ["callback"] and released == ["pre", "post"])
  run caughtFailureTest = init
    .then(configure(true, true)).then(registerCallback).then(sendBefore)
    .then(terminate).then(sendAfter).then(drop)
    .expect(invariant and completed and errors == ["closeFailed"] and callbackRuns == ["callback"]
      and released == ["pre", "post"] and closeAttempts == ["close"])
  run uncaughtFailureTest = init
    .then(configure(false, true)).then(registerCallback).then(sendBefore)
    .then(terminate)
    .expect(invariant and callerUnwound and not(completed) and held == ["pre"])
    .then(drive).then(sendAfter).then(drop)
    .expect(invariant and completed and callbackRuns == ["callback"] and held == []
      and released == ["pre", "post"] and closeAttempts == ["close"])
  run droppedUncaughtFailureTest = init
    .then(configure(false, true)).then(sendBefore).then(drop)
    .expect(invariant and callerUnwound and completed and held == ["pre"] and closeAttempts == ["close"])
  run droppedCaughtFailureTest = init
    .then(configure(true, true)).then(registerCallback).then(drop)
    .expect(invariant and completed and callbackRuns == ["callback"] and errors == ["closeFailed"])
}
