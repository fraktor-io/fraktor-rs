// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface

// Pekko v2.0.0: Scheduler.scala:30-76,105-137, SchedulerAdapter.scala:29-73,
// scaladsl/adapter/package.scala:179-195, ActorSystemAdapter.scala:111 and
// AdapterSpec.scala:237-241. The typed view delegates work and exposes the
// same classic scheduler on conversion back. The system caches its typed view.
//
// One reservation with a 100 ms initial delay and period. The executor may
// hold the callback after submission. Time advances avoid the wheel's tick
// boundary; `reject` exercises duration validation separately. A closed
// scheduler discards work it still owns, and a submitted callback belongs to
// its executor. A callback may schedule a new zero-delay task before it returns.
// LightArrayRevolverScheduler.scala:181-186,223-227 rejects that reentry after close.
module typed_scheduler_adapter {
  type Reservation = {
    mode: str, callback: str, phase: str,
    now: int, start: int, due: int, completedAt: int, closed: bool, completedAfterClose: bool,
  }
  type Observed = {
    roundTrip: str, systemView: bool, result: str, queued: int,
    runs: int, failures: int, nested: int, reentryRejected: bool, released: bool, cancelled: bool,
  }

  var task: Reservation
  var seen: Observed

  action init = all {
    task' = { mode: "once", callback: "plain", phase: "idle", now: 0,
      start: 0, due: 0, completedAt: 0, closed: false, completedAfterClose: false },
    seen' = { roundTrip: "unchecked", systemView: false, result: "none", queued: 0,
      runs: 0, failures: 0, nested: 0, reentryRejected: false, released: false, cancelled: false },
  }

  action roundTripAs(origin: str): bool = all {
    seen.roundTrip == "unchecked",
    seen' = { ...seen, roundTrip: origin },
    task' = task,
  }

  action roundTrip = roundTripAs("original")

  action systemView = all {
    not(seen.systemView),
    seen' = { ...seen, systemView: true },
    task' = task,
  }

  action schedule(mode: str, callback: str): bool = all {
    not(task.closed), task.phase == "idle",
    task' = { ...task, mode: mode, callback: callback, phase: "waiting",
      start: task.now, due: task.now + 100 },
    seen' = { ...seen, result: "scheduled" },
  }

  action advance(ms: int): bool = {
    val now = task.now + ms
    val waiting = task.phase == "waiting"
    val submit = waiting and now >= task.due + 20
    all {
      // The classic wheel may round a deadline into the next tick.
      not(waiting) or now < task.due or submit,
      task' = { ...task, now: now, phase: if (submit) "submitted" else task.phase },
      seen' = { ...seen, queued: seen.queued + (if (submit) 1 else 0) },
    }
  }

  action completeAs(mode: str, acceptClosedReentry: bool): bool = {
    val failed = task.callback == "panic"
    val repeats = mode != "once" and not(failed) and not(task.closed) and not(seen.cancelled)
    val reenters = task.callback == "reenter"
    val rejected = reenters and task.closed and not(acceptClosedReentry)
    all {
      task.phase == "submitted",
      task' = { ...task, phase: if (repeats) "waiting" else "finished",
        completedAt: task.now, completedAfterClose: task.closed,
        due: if (mode == "rate") task.due + 100 else task.now + 100 },
      seen' = { ...seen, queued: seen.queued - 1, runs: seen.runs + 1,
        failures: seen.failures + (if (failed) 1 else 0),
        nested: seen.nested + (if (reenters and not(rejected)) 1 else 0),
        reentryRejected: rejected,
        released: not(repeats) },
    }
  }

  action complete = completeAs(task.mode, false)

  action cancel = {
    val beforeSubmission = task.phase == "waiting"
    all {
      not(task.closed), not(seen.cancelled), beforeSubmission or task.phase == "submitted",
      task' = { ...task, phase: if (beforeSubmission) "cancelled" else task.phase },
      seen' = { ...seen, result: if (beforeSubmission) "cancelled" else "submitted",
        queued: if (beforeSubmission) 1 else seen.queued,
        cancelled: beforeSubmission or task.mode != "once" },
    }
  }

  action completeCancellation = all {
    task.phase == "cancelled",
    task' = { ...task, phase: "finished" },
    seen' = { ...seen, queued: 0, released: true },
  }

  action close = {
    val discard = task.phase == "waiting"
    all {
      not(task.closed),
      task' = { ...task, closed: true, phase: if (discard) "finished" else task.phase },
      seen' = { ...seen, released: seen.released or discard },
    }
  }

  action reject(mode: str, reason: str): bool = all {
    if (reason == "closed") task.closed else not(task.closed),
    reason != "period" or mode != "once",
    task' = task,
    seen' = { ...seen, result: reason },
  }

  pure val Modes = Set("once", "delay", "rate")

  action step = any {
    roundTrip, systemView, close, cancel, complete, completeCancellation,
    nondet mode = Modes.oneOf()
    nondet callback = Set("plain", "panic", "reenter").oneOf()
    all {
      callback == "plain" or (callback == "panic" and mode != "once") or
        (callback == "reenter" and mode == "once"),
      schedule(mode, callback),
    },
    nondet ms = Set(40, 120).oneOf()
    advance(ms),
    nondet mode = Modes.oneOf()
    nondet reason = Set("long", "period", "closed").oneOf()
    reject(mode, reason),
  }

  val classicIdentity = seen.roundTrip != "different"
  val repeatDeadline = task.phase == "waiting" and seen.runs > 0 implies
    task.due == (if (task.mode == "rate") task.start + 100 * (seen.runs + 1) else task.completedAt + 100)
  val reentryRespectsClose = task.callback == "reenter" and seen.runs > 0 implies
    (if (task.completedAfterClose) seen.reentryRejected and seen.nested == 0
     else not(seen.reentryRejected) and seen.nested == 1)
  val invariant = classicIdentity and repeatDeadline and reentryRespectsClose

  // These mutations use the production action's input and change its result.
  action wrongRoundTripStep = any { step, roundTripAs("different") }
  action wrongRateStep = any {
    step,
    all { task.mode == "rate", completeAs("delay", false) },
  }
  action wrongClosedReentryStep = any {
    step,
    all { task.closed, task.callback == "reenter", completeAs(task.mode, true) },
  }

  run roundTripTest = init.then(roundTrip).then(systemView).expect(invariant and seen.systemView)

  run onceTest = init.then(schedule("once", "plain")).then(advance(40)).then(advance(120))
    .then(cancel).then(complete).then(advance(120))
    .expect(invariant and seen.runs == 1 and seen.released and not(seen.cancelled))

  run fixedDelayTest = init.then(schedule("delay", "plain")).then(advance(120)).then(advance(120))
    .then(complete).then(advance(40)).then(advance(120)).then(complete)
    .expect(invariant and seen.runs == 2 and not(seen.released))

  run fixedRateTest = init.then(schedule("rate", "plain")).then(advance(120)).then(advance(120))
    .then(complete).then(advance(40))
    .expect(invariant and seen.runs == 1 and seen.queued == 1 and not(seen.released))

  run failureTest = init.then(schedule("rate", "panic")).then(advance(120)).then(complete).then(advance(120))
    .expect(invariant and seen.failures == 1 and seen.released and seen.queued == 0)

  run fixedDelayFailureTest = init.then(schedule("delay", "panic")).then(advance(120))
    .then(complete).then(advance(120))
    .expect(invariant and seen.failures == 1 and seen.released and seen.queued == 0)

  run cancelBeforeSubmissionTest = init.then(schedule("delay", "plain")).then(cancel)
    .then(completeCancellation).then(advance(120))
    .expect(invariant and seen.runs == 0 and seen.released and seen.cancelled and seen.queued == 0)

  run cancelAfterSubmissionTest = init.then(schedule("rate", "plain")).then(advance(120)).then(cancel)
    .then(complete).then(advance(120))
    .expect(invariant and seen.runs == 1 and seen.released and seen.cancelled and seen.queued == 0)

  run closeTest = init.then(schedule("once", "plain")).then(close).then(advance(120))
    .then(reject("once", "closed")).then(reject("delay", "closed")).then(reject("rate", "closed"))
    .expect(invariant and seen.runs == 0 and seen.released and seen.queued == 0)

  run closeAfterSubmissionTest = init.then(schedule("delay", "plain")).then(advance(120)).then(close)
    .then(complete).then(advance(120))
    .expect(invariant and seen.runs == 1 and seen.released and seen.queued == 0)

  run reentryTest = init.then(schedule("once", "reenter")).then(advance(120)).then(complete)
    .expect(invariant and seen.runs == 1 and seen.nested == 1 and seen.released)

  run reentryAfterCloseTest = init.then(schedule("once", "reenter")).then(advance(120)).then(close).then(complete)
    .expect(invariant and seen.runs == 1 and seen.reentryRejected and seen.nested == 0 and seen.released)

  run rejectTest = init.then(reject("once", "long")).then(reject("delay", "long")).then(reject("rate", "long"))
    .then(reject("delay", "period")).then(reject("rate", "period"))
    .expect(invariant and seen.result == "period" and seen.queued == 0)
}
