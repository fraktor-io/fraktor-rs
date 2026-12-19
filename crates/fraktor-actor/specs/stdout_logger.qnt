// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// event_stream_logging: the logging setup of an EventStream changed from
// several execution contexts at once (Issue #1225, Pekko v2.0.0
// event/Logging.scala LoggingBus: `guard`, `setLogLevel`, `startDefaultLoggers`).
//
// Pekko runs the whole of `setLogLevel` under `guard`, a ReentrantLock: a call
// from another thread waits, and a call from further in on the holder's own
// stack (a FunctionRef runs its handler on the caller's stack) enters again.
// `startDefaultLoggers` starts the UnhandledMessageForwarder under a fixed
// name, so a second start is refused and one forwarder runs.
//
// (c) Correspondence with production code (`crates/fraktor-actor-kernel/src/kernel/event/event_stream.rs`
//     and `event/reentrant_guard.rs`):
//
//   State variable  | Production state
// stdout_logger: the standard out logger on a system's event stream, from
// Apache Pekko v2.0.0 actor/src/main/scala/org/apache/pekko/event/Logging.scala
//   :92-118  setUpStdoutLogger / startStdoutLogger (ActorSystem.scala:985)
//   :120-178 startDefaultLoggers: the standard out logger named among the
//            loggers is not started as one, and unless named it is unsubscribed
//   :183-205 stopDefaultLoggers: unless kept among the loggers, it is set up again
//
// Levels: 1 Error, 2 Warning, 3 Info, 4 Debug. `subs` is the levels whose
// events reach the standard out logger, `level` the stream's saved level.
// pekko.stdout-loglevel is Warning and pekko.loglevel is Info, the defaults
// of reference.conf.
//
// `bug` selects a defect for the negative control:
//   "keep_after_start" the end of the start-up keeps the logger subscribed
//   "default_keeps"    starting default loggers that do not name it keeps it
//   "no_resetup"       stopping the default loggers does not set it up again
module stdout_logger {
  pure val StdoutLevel: int = 2
  pure val LogLevel: int = 3
  pure val LEVELS: Set[int] = Set(1, 2, 3, 4)

  var subs: Set[int]
  var level: int
  var inLoggers: bool
  var phase: str

  pure def accepted(lvl: int): Set[int] = LEVELS.filter(l => l <= lvl)

  action init: bool = all {
    subs' = Set(),
    level' = 0,
    inLoggers' = false,
    phase' = "new",
  }

  // `startStdoutLogger`, as the system does before the scheduler's warning.
  action startStdoutLogger: bool = all {
    phase == "new",
    subs' = accepted(StdoutLevel),
    level' = StdoutLevel,
    inLoggers' = true,
    phase' = "starting",
  }

  // The system starts the configured loggers (`start_configured_loggers`),
  // defaulting to `DefaultLogger`, and unsubscribes `StandardOutLogger`.
  action startConfiguredLoggersWith(bug: str): bool = all {
    phase == "starting",
    subs' = if (bug == "keep_after_start") subs else Set(),
    level' = LogLevel,
    inLoggers' = false,
    phase' = "started",
  }

  // `startDefaultLoggers` with loggers that name the standard out logger or not.
  action startDefaultLoggersWith(bug: str, namesStdout: bool): bool = all {
    phase == "starting" or phase == "started",
    subs' = if (namesStdout or bug == "default_keeps") subs else Set(),
    level' = LogLevel,
    inLoggers' = false,
    phase' = "defaults",
  }

  action stopDefaultLoggersWith(bug: str): bool = all {
    phase != "new" and phase != "stopped",
    subs' = if (inLoggers or bug == "no_resetup") subs else accepted(StdoutLevel),
    level' = if (inLoggers or bug == "no_resetup") level else StdoutLevel,
    inLoggers' = true,
    phase' = "stopped",
  }

  // The system has shut down: nothing changes any more, so the state stays.
  action stayStopped: bool = all {
    phase == "stopped",
    subs' = subs,
    level' = level,
    inLoggers' = inLoggers,
    phase' = phase,
  }

  action step: bool = any {
    stayStopped,
    startStdoutLogger,
    startConfiguredLoggersWith("none"),
    nondet names = Set(true, false).oneOf()
    startDefaultLoggersWith("none", names),
    stopDefaultLoggersWith("none"),
  }

  // While the system starts and while it shuts down, the logger hears the
  // levels pekko.stdout-loglevel accepts; once the system has started it
  // hears nothing.
  val startingPrints: bool = phase == "starting" implies subs == accepted(StdoutLevel)
  val startedIsQuiet: bool = phase == "started" implies subs == Set()
  val stoppedPrints: bool = phase == "stopped" implies subs == accepted(StdoutLevel)
  val invariant: bool = startingPrints and startedIsQuiet and stoppedPrints

  run systemLifeTest =
    init
      .then(startStdoutLogger)
      .expect(subs == Set(1, 2) and level == 2)
      .then(startConfiguredLoggersWith("none"))
      .expect(subs == Set() and level == 3)
      .then(stopDefaultLoggersWith("none"))
      .expect(subs == Set(1, 2) and level == 2 and invariant)

  run defaultLoggersTakeItOffTest =
    init
      .then(startStdoutLogger)
      .then(startDefaultLoggersWith("none", false))
      .expect(subs == Set() and level == 3)
      .then(stopDefaultLoggersWith("none"))
      .expect(subs == Set(1, 2) and invariant)

  run defaultLoggersNamingItKeepItTest =
    init
      .then(startStdoutLogger)
      .then(startDefaultLoggersWith("none", true))
      .expect(subs == Set(1, 2) and level == 3)
      .then(stopDefaultLoggersWith("none"))
      .expect(subs == Set(1, 2) and level == 2 and invariant)

  run bugKeepAfterStartTest =
    init
      .then(startStdoutLogger)
      .then(startConfiguredLoggersWith("keep_after_start"))
      .expect(not(startedIsQuiet))

  run bugDefaultKeepsTest =
    init
      .then(startStdoutLogger)
      .then(startDefaultLoggersWith("default_keeps", false))
      .expect(subs == Set(1, 2))

  run bugNoResetupTest =
    init
      .then(startStdoutLogger)
      .then(startConfiguredLoggersWith("none"))
      .then(stopDefaultLoggersWith("no_resetup"))
      .expect(not(stoppedPrints))
}
