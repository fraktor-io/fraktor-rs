// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// A fatal failure that no one catches (#393), read from Pekko v2.0.0 only.
//
// `pekko.jvm-exit-on-fatal-error` (`reference.conf:88-90`, default on)
// decides what the uncaught exception handler does
// (`ActorSystem.scala:875-896`). The handler runs once the failure has left
// the thread that delivered the message. With the setting on it calls
// `System.exit(-1)`; with it off it calls `terminate()`, which stops the
// actors (each runs `postStop`), runs the termination callbacks once
// (`ActorSystem.scala:1335-1354`) and completes `whenTerminated`.
//
// One worker is alive and one termination callback is registered. `tell`
// delivers an ordinary message, `fatal` delivers one whose handling fails
// fatally, and `late` sends one more message afterwards. The failure is
// returned to the caller only after the handler has acted.
module fatal_delivery {
  var input: str
  var exitOn: bool
  var phase: str
  var exits: int
  var postStops: int
  var callbacks: int
  var completed: bool
  var delivered: int
  var failureReturned: bool

  action start(on: bool): bool = all {
    input' = "ready", exitOn' = on, phase' = "running",
    exits' = 0, postStops' = 0, callbacks' = 0, completed' = false,
    delivered' = 0, failureReturned' = false,
  }

  action initOn = start(true)
  action initOff = start(false)
  action init = any { initOn, initOff }

  action keep(name: str): bool = all {
    input' = name, exitOn' = exitOn, phase' = phase,
    exits' = exits, postStops' = postStops, callbacks' = callbacks, completed' = completed,
    failureReturned' = failureReturned,
  }

  action tell = all {
    phase == "running",
    keep("tell"),
    delivered' = delivered + 1,
  }

  // The process ends with the exit, so nothing happens after it.
  action fatal = all {
    phase == "running",
    input' = "fatal", exitOn' = exitOn, delivered' = delivered, failureReturned' = true,
    if (exitOn) all {
      phase' = "exited", exits' = exits + 1,
      postStops' = postStops, callbacks' = callbacks, completed' = completed,
    } else all {
      phase' = "terminated", exits' = exits,
      postStops' = postStops + 1, callbacks' = callbacks + 1, completed' = true,
    },
  }

  // A message to a terminated system is not delivered.
  action late = all {
    phase == "terminated",
    keep("late"),
    delivered' = delivered,
  }

  action step = any { tell, fatal, late }

  val invariant = all {
    exits <= 1, postStops <= 1, callbacks <= 1,
    phase == "exited" iff exits == 1,
    phase == "exited" implies exitOn and not(completed) and postStops == 0 and callbacks == 0,
    phase == "terminated" iff completed,
    completed implies not(exitOn) and postStops == 1 and callbacks == 1,
    failureReturned iff phase != "running",
  }

  run exitOnTest = initOn.then(tell).then(fatal)
    .expect(phase == "exited" and exits == 1 and delivered == 1 and failureReturned and invariant)
  run exitOffTest = initOff.then(tell).then(fatal).then(late)
    .expect(phase == "terminated" and completed and postStops == 1 and callbacks == 1 and delivered == 1 and invariant)
}
