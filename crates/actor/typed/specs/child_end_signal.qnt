// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// What the parent of a typed actor hears when the actor ends: `Terminated` or
// `ChildFailed`.
//
// Apache Pekko v2.0.0, `actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal`:
// - `adapter/ActorAdapter.scala:303-311`: a behavior that is not alive once it has
//   started only stops the actor, also when it is a failed one.
// - `adapter/ActorAdapter.scala:172-176`: a failed behavior that answers a later
//   input is thrown to the parent.
// - `Supervision.scala:148-155, 162-171`: `stop` answers a failure it handles, also of the
//   start, with a failed behavior.
// - `Supervision.scala:298-315`: at the start, `restart` throws a failure at its
//   limit, and `restartWithBackoff` always prepares a restart.
// - `Supervision.scala:337-355`: later, `restart` throws at its limit, and
//   `restartWithBackoff` answers with a failed behavior.
//
// Deliberate differences: none.
//
// One actor under a strategy that handles the failures of one type, with a
// limit of one restart. Each `init*` action chooses the strategy. The backoff
// ends only in `restartWorks` and `restartFails`.
//
// `rule` is "pekko" for the model. The other values break it; the runs that
// start with their `init*` action show that `invariant` rejects them.
module child_end_signal {
  var rule: str
  var strategy: str
  // "New", "Running", "Waiting" for a restart, or "Ended".
  var phase: str
  var restarts: int
  // What the parent heard.
  var heard: List[str]
  // Why the actor ended: "none", "stopped", "handledStart" for a failed start
  // that the supervisor answered with a failed behavior, or "failure".
  var reason: str

  action initWith(broken: str, chosen: str): bool = all {
    rule' = broken,
    strategy' = chosen,
    phase' = "New",
    restarts' = 0,
    heard' = [],
    reason' = "none",
  }

  action initUnsupervised = initWith("pekko", "none")
  action initStop = initWith("pekko", "stop")
  action initResume = initWith("pekko", "resume")
  action initRestart = initWith("pekko", "restart")
  action initBackoff = initWith("pekko", "backoff")
  action init = any { initUnsupervised, initStop, initResume, initRestart, initBackoff }

  // Before the fix: a failed start under `stop` was thrown to the parent.
  action initStartThrows = initWith("startThrows", "stop")
  // A failed behavior never reaches the parent as a failure.
  action initFailureIsSilent = initWith("failureIsSilent", "stop")

  action stays(newPhase: str, count: int): bool = all {
    phase' = newPhase,
    restarts' = count,
    rule' = rule, strategy' = strategy, heard' = heard, reason' = reason,
  }

  action ends(why: str): bool = all {
    phase' = "Ended",
    reason' = why,
    val failed = (why == "failure" and rule != "failureIsSilent") or (why == "handledStart" and rule == "startThrows")
    heard' = heard.append(if (failed) "ChildFailed" else "Terminated"),
    rule' = rule, strategy' = strategy, restarts' = restarts,
  }

  action startWorks = all { phase == "New", stays("Running", restarts) }
  // The setup answers `stopped`.
  action startStops = all { phase == "New", ends("stopped") }
  // The setup fails with the type that the strategy handles.
  action startFails = all {
    phase == "New",
    if (strategy == "backoff") stays("Waiting", 1)
    else ends(if (strategy == "stop") "handledStart" else "failure"),
  }
  // The setup fails with another type.
  action startFailsOtherwise = all { phase == "New", ends("failure") }

  action stopItself = all { phase == "Running", ends("stopped") }
  action failHandled = all {
    phase == "Running",
    if (strategy == "resume") stays("Running", restarts)
    else if (strategy == "restart" and restarts == 0) stays("Running", 1)
    else if (strategy == "backoff" and restarts == 0) stays("Waiting", 1)
    else ends("failure"),
  }
  action failOtherwise = all { phase == "Running", ends("failure") }

  action restartWorks = all { phase == "Waiting", stays("Running", restarts) }
  // The setup of the restart fails at the limit.
  action restartFails = all { phase == "Waiting", ends("failure") }

  // Nothing follows the end. Without this step an ended actor has none.
  action ended = all { phase == "Ended", stays("Ended", restarts) }

  action step = any {
    startWorks,
    startStops,
    startFails,
    startFailsOtherwise,
    stopItself,
    failHandled,
    failOtherwise,
    restartWorks,
    restartFails,
    ended,
  }

  // The parent hears once that the actor ended.
  val heardOnce = heard.length() == (if (phase == "Ended") 1 else 0)
  val failureIsHeard = heard == ["ChildFailed"] iff reason == "failure"
  val invariant = heardOnce and failureIsHeard

  run handledStartFailureTerminatesTest =
    initStop.then(startFails).expect(heard == ["Terminated"] and invariant)

  run nothingIsHeardAfterTheEndTest =
    initStop.then(startStops).then(ended).expect(heard == ["Terminated"] and invariant)

  run handledRunningFailureFailsTest =
    initStop.then(startWorks).then(failHandled).expect(heard == ["ChildFailed"] and invariant)

  run startFailureAtTheLimitFailsTest =
    initRestart.then(startFails).expect(heard == ["ChildFailed"] and invariant)

  run restartFailureAtTheLimitFailsTest =
    initBackoff.then(startFails).then(restartFails).expect(heard == ["ChildFailed"] and invariant)

  // Negative controls: `invariant` rejects each broken rule.
  run brokenStartThrowsTest =
    initStartThrows.then(startFails).expect(heard == ["ChildFailed"] and not(invariant))

  run brokenFailureIsSilentTest =
    initFailureIsSilent.then(startWorks).then(failHandled).expect(heard == ["Terminated"] and not(invariant))
}
