// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// debug_subscriber_failure: what a failing subscriber of an actor's log
// events does to that actor and to the system (Issues #1515 and #1588,
// Pekko v2.0.0 actor/ActorCell.scala:747-750 and
// actor/FaultHandling.scala:404-427).
//
// Pekko's actor cell publishes its log events through `ActorCell.publish`,
// which drops what the event stream throws ("logging is not the main
// purpose, and if it fails there's nothing we can do"). A FunctionRef runs
// its function on the publishing thread (actor/ActorRef.scala:868-873), so
// a subscriber that throws reaches `publish`, which drops it: the actor
// that logged goes on, and nothing reaches the thread that drives it. The
// records are `received AutoReceiveMessage` (ActorCell.scala:589) and the
// lifecycle ones, `stopping` and `stopped` among them
// (dungeon/FaultHandling.scala:206 and :271).
//
// A supervisor's `logFailure` publishes the Error of a restart or a stop
// and the Warning of a resume through `SupervisorStrategy.publish`, which
// drops what the stream throws in the same way (FaultHandling.scala:404-427).
// An actor's own `log.error` goes through a LoggingAdapter, which publishes
// straight to the bus (event/Logging.scala): a subscriber that throws there
// fails the actor that logged, and its supervisor restarts it.
//
// One child actor runs under a supervisor on a system with autoreceive and
// lifecycle debug on. `failing` says whether a subscriber that fails on each
// Debug, Warning and Error of that child is subscribed. `identify` sends it
// an Identify and counts the ActorIdentity it answers in `identified`;
// `stop` stops it, and `running` is whether its termination has not been
// seen. `failRestart` and `failResume` make it fail with a cause its
// supervisor restarts or resumes; `logDirect` makes it log an Error itself.
// `restarts` counts its restarts. `escaped` is whether a failure reached
// the caller that drives the system.
//
// Broken shape before #1515 and #1588: the executor published the Debug,
// and the Error and Warning of a supervisor, outside the failure catcher,
// so the subscriber's failure unwound to the caller that drives the system
// and made the system fatal. The Identify that logged the record went
// unanswered, the actor did not finish its stop, and a failed child was
// neither restarted nor resumed. The opposite broken shape drops the
// failure of the actor's own `log.error` too, so the child is not
// restarted.
module debug_subscriber_failure {
  var failing: bool
  var running: bool
  var escaped: bool
  var identified: int
  var restarts: int
  var lastAction: str

  action initWith(f: bool): bool = all {
    failing' = f,
    running' = true,
    escaped' = false,
    identified' = 0,
    restarts' = 0,
    lastAction' = "init",
  }

  action init = {
    nondet failing0 = Set(true, false).oneOf()
    initWith(failing0)
  }

  // The actor logs the Identify, a failing subscriber's failure is dropped,
  // and the actor answers.
  action identify: bool = all {
    running,
    not(escaped),
    failing' = failing,
    running' = running,
    escaped' = escaped,
    identified' = identified + 1,
    restarts' = restarts,
    lastAction' = "identify",
  }

  // The actor logs `stopping` and `stopped` and stops.
  action stop: bool = all {
    running,
    not(escaped),
    failing' = failing,
    running' = false,
    escaped' = escaped,
    identified' = identified,
    restarts' = restarts,
    lastAction' = "stop",
  }

  // Nothing happens: keeps a trace going once the actor stopped or the
  // system failed.
  action idle: bool = all {
    failing' = failing,
    running' = running,
    escaped' = escaped,
    identified' = identified,
    restarts' = restarts,
    lastAction' = "idle",
  }

  // The broken shape: a failing subscriber's failure unwinds to the caller
  // before the actor answers.
  action bugIdentify: bool = all {
    running,
    not(escaped),
    failing' = failing,
    running' = running,
    escaped' = failing,
    identified' = if (failing) identified else identified + 1,
    restarts' = restarts,
    lastAction' = "bugIdentify",
  }

  // The broken shape: a failing subscriber's failure on `stopping` unwinds
  // to the caller before the actor stops.
  action bugStop: bool = all {
    running,
    not(escaped),
    failing' = failing,
    running' = failing,
    escaped' = failing,
    identified' = identified,
    restarts' = restarts,
    lastAction' = "bugStop",
  }

  // The child fails with a cause its supervisor restarts; the Error the
  // supervisor logs is dropped if its subscriber fails.
  action failRestart: bool = all {
    running,
    not(escaped),
    failing' = failing,
    running' = running,
    escaped' = escaped,
    identified' = identified,
    restarts' = restarts + 1,
    lastAction' = "failRestart",
  }

  // The child fails with a cause its supervisor resumes; the Warning the
  // supervisor logs is dropped if its subscriber fails.
  action failResume: bool = all {
    running,
    not(escaped),
    failing' = failing,
    running' = running,
    escaped' = escaped,
    identified' = identified,
    restarts' = restarts,
    lastAction' = "failResume",
  }

  // The child logs an Error itself: a failing subscriber fails the child,
  // whose supervisor restarts it.
  action logDirect: bool = all {
    running,
    not(escaped),
    failing' = failing,
    running' = running,
    escaped' = escaped,
    identified' = identified,
    restarts' = if (failing) restarts + 1 else restarts,
    lastAction' = "logDirect",
  }

  // The broken shape: the supervisor's Error unwinds to the caller before
  // the child is restarted.
  action bugFailRestart: bool = all {
    running,
    not(escaped),
    failing' = failing,
    running' = running,
    escaped' = failing,
    identified' = identified,
    restarts' = if (failing) restarts else restarts + 1,
    lastAction' = "bugFailRestart",
  }

  // The broken shape: the supervisor's Warning unwinds to the caller.
  action bugFailResume: bool = all {
    running,
    not(escaped),
    failing' = failing,
    running' = running,
    escaped' = failing,
    identified' = identified,
    restarts' = restarts,
    lastAction' = "bugFailResume",
  }

  // The opposite broken shape: the failure of the child's own log is
  // dropped as well, so the child is not restarted.
  action bugLogDirectDropped: bool = all {
    running,
    not(escaped),
    failing' = failing,
    running' = running,
    escaped' = escaped,
    identified' = identified,
    restarts' = restarts,
    lastAction' = "bugLogDirectDropped",
  }

  action step = any { identify, stop, failRestart, failResume, logDirect, idle }

  action stepBugUncaught = any { bugIdentify, bugStop, bugFailRestart, bugFailResume, logDirect, idle }

  action stepBugOverCaught = any { identify, stop, failRestart, failResume, bugLogDirectDropped, idle }

  // No failure of a Debug subscriber reaches the caller that drives the
  // system.
  val noEscape = not(escaped)

  val invariant = noEscape

  // Reachability witnesses.
  val sawIdentify = lastAction == "identify"
  val sawStop = lastAction == "stop"
  val sawFailingStop = failing and not(running) and not(escaped)
  val sawFailingRestart = failing and lastAction == "failRestart"
  val sawFailingResume = failing and lastAction == "failResume"
  val sawFailingLogDirect = failing and lastAction == "logDirect"

  // Positive scenario: with a failing subscriber, the actor answers each
  // Identify and stops, and nothing escapes.
  run failingSubscriberIsDroppedTest =
    initWith(true)
      .then(identify)
      .then(identify)
      .expect(identified == 2 and running and invariant)
      .then(stop)
      .expect(not(running) and invariant)

  // Negative control: the uncaught failure escapes on the first Identify,
  // which goes unanswered.
  run bugUncaughtIdentifyEscapesTest =
    initWith(true)
      .then(bugIdentify)
      .expect(escaped and identified == 0 and not(invariant))

  // Negative control: the uncaught failure escapes on `stopping`, and the
  // actor does not finish its stop.
  run bugUncaughtStopEscapesTest =
    initWith(true)
      .then(bugStop)
      .expect(escaped and running and not(invariant))

  // Without a failing subscriber the broken shape is not seen.
  run bugUncaughtWithoutFailureTest =
    initWith(false)
      .then(bugIdentify)
      .then(bugStop)
      .expect(identified == 1 and not(running) and invariant)

  // Positive scenario (#1588): with a failing subscriber, the child is
  // restarted and resumed, its own Error log still fails it, and nothing
  // escapes.
  run failingSubscriberLeavesSupervisionTest =
    initWith(true)
      .then(failRestart)
      .then(failResume)
      .then(identify)
      .expect(restarts == 1 and identified == 1 and invariant)
      .then(logDirect)
      .expect(restarts == 2 and invariant)

  // Negative control (#1588): the supervisor's Error escapes and the child
  // is not restarted.
  run bugUncaughtRestartEscapesTest =
    initWith(true)
      .then(bugFailRestart)
      .expect(escaped and restarts == 0 and not(invariant))

  // Negative control (#1588): the supervisor's Warning escapes.
  run bugUncaughtResumeEscapesTest =
    initWith(true)
      .then(bugFailResume)
      .expect(escaped and not(invariant))

  // Negative control (#1588): dropping the failure of the child's own log
  // leaves it unrestarted.
  run bugOverCaughtLogDirectTest =
    initWith(true)
      .then(bugLogDirectDropped)
      .expect(restarts == 0 and invariant)
}
