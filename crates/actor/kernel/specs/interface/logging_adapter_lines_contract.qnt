// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// Who is asked before the system writes a line of its log: the filter of the
// user, the level of the event stream, or nobody (#4005).
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/event/Logging.scala:583-585, actor/src/main/scala/org/apache/pekko/event/Logging.scala:627-629, actor/src/main/scala/org/apache/pekko/event/Logging.scala:1621-1630, actor/src/main/scala/org/apache/pekko/event/Logging.scala:1758-1759, actor/src/main/scala/org/apache/pekko/actor/Actor.scala:348, actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:987-994, actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:411-419, actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:748-750
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/FSMTimingSpec.scala:142-150, actor-tests/src/test/scala/org/apache/pekko/actor/FSMActorSpec.scala:151, actor-tests/src/test/scala/org/apache/pekko/actor/CoordinatedShutdownSpec.scala:430-435, actor-tests/src/test/scala/org/apache/pekko/actor/DeadLetterSuspensionSpec.scala:71, actor-tests/src/test/scala/org/apache/pekko/event/LoggingReceiveSpec.scala:131-144, slf4j/src/test/scala/org/apache/pekko/event/slf4j/Slf4jLoggingFilterSpec.scala:115-123
// Differences: none.
//
// - `Logging(system, source)` makes a log that asks the `logFilter` of the
//   system, and so do `ActorLogging.log` and the log of the system itself. The
//   level of the event stream decides nothing then: it is the filter that may
//   read it.
// - `Logging(bus, source)` makes a log with a filter of its own over the level
//   of the event stream. The provider of the actor references has two of them.
//   `LoggingReceive` reads the level itself. None of them asks the user.
// - An actor cell, a supervisor strategy, a dispatcher and the listener for
//   dead letters publish the event straight to the event stream.
// - `logFilter` is a `val` of the system. The end of the system stops the
//   default loggers and takes nothing from it, so a line that comes after the
//   end asks the same filter.
// - The names of the filter and its four questions are in
//   `logging_filter_marker_contract.qnt`. Here a question has the level of the
//   line and its source.
module logging_adapter_lines_contract {
  // fraktor-added: every line of the model.
  pure val LINES: Set[Line] = Set(
    FsmUnhandled, FsmFailed, FsmProcessing, FsmTimerSet, FsmTimerCancelled, FsmTransition,
    SelectorRefusal, TcpBindFailed, TcpBound, TcpNoPlace, TcpAcceptFailed, UdpBindFailed, UdpBound,
    TimerRemoved, TimerOfOldInstance, TimerOfOldGeneration, ShutdownRuns, ShutdownPhaseDisabled,
    ShutdownTaskFailed, ShutdownTaskThrew, ShutdownPhaseTimedOut, Configuration, UnknownSupervisor,
    UserLogged, PathResolved, GuardianFailed, RootFailed, ReceiveLogged, CellFailed,
    DispatcherFailed, DeadLetterLogged,
  )

  // Lines that the system can write after its end: it has no actor then.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:987-994
  pure val LATE_LINES: Set[Line] = Set(ShutdownRuns, Configuration, UserLogged)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:509-521
  pure val LEVELS: Set[Level] = Set(OffLevel, ErrorLevel, WarningLevel, InfoLevel, DebugLevel)

  // Each line is named after the place that writes it. `profile` has the places.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:583-585
  type Line =
    | FsmUnhandled
    | FsmFailed
    | FsmProcessing
    | FsmTimerSet
    | FsmTimerCancelled
    | FsmTransition
    | SelectorRefusal
    | TcpBindFailed
    | TcpBound
    | TcpNoPlace
    | TcpAcceptFailed
    | UdpBindFailed
    | UdpBound
    | TimerRemoved
    | TimerOfOldInstance
    | TimerOfOldGeneration
    | ShutdownRuns
    | ShutdownPhaseDisabled
    | ShutdownTaskFailed
    | ShutdownTaskThrew
    | ShutdownPhaseTimedOut
    | Configuration
    | UnknownSupervisor
    | UserLogged
    | PathResolved
    | GuardianFailed
    | RootFailed
    | ReceiveLogged
    | CellFailed
    | DispatcherFailed
    | DeadLetterLogged

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:509-521
  type Level = OffLevel | ErrorLevel | WarningLevel | InfoLevel | DebugLevel

  // What the log of a line has as its source: an actor, a class of the system, or the name that a user gives.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:339-364
  type Source =
    | TheActor
    | TheTcpSelector
    | TheTcpListener
    | TheUdpListener
    | TheTimers
    | TheShutdown
    | TheSystem
    | TheApplication
    | TheDeserialization
    | TheProvider
    | TheDispatcher

  // Whom the log of a line asks.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:583-585
  type Route = AsksUser | AsksStream | AsksNobody

  // fraktor-added: what belongs to a line.
  type Profile = { level: Level, source: Source, route: Route }

  // A question to the filter of the user, or a published event.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:2027-2060
  type Entry = { line: Line, level: Level, source: Source }

  // fraktor-added: how the last line was written: what the user answers, and the level of the event stream.
  type Given = NoLine | Written({ line: Line, userAllows: bool, streamLevel: Level })

  // fraktor-added: what came of the last line: the questions that the filter of the user got, and the events.
  type State = { given: Given, asked: List[Entry], published: List[Entry] }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: no line has been written.
  pure val initial: State = { given: NoLine, asked: [], published: [] }

  // The place of each line is beside it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:583-585
  pure def profile(line: Line): Profile = match line {
    // actor/FSM.scala:770
    | FsmUnhandled => { level: WarningLevel, source: TheActor, route: AsksUser }
    // actor/FSM.scala:953-954
    | FsmFailed => { level: ErrorLevel, source: TheActor, route: AsksUser }
    // actor/FSM.scala:994
    | FsmProcessing => { level: DebugLevel, source: TheActor, route: AsksUser }
    // actor/FSM.scala:598
    | FsmTimerSet => { level: DebugLevel, source: TheActor, route: AsksUser }
    // actor/FSM.scala:613
    | FsmTimerCancelled => { level: DebugLevel, source: TheActor, route: AsksUser }
    // actor/FSM.scala:1008
    | FsmTransition => { level: DebugLevel, source: TheActor, route: AsksUser }
    // io/SelectionHandler.scala:382
    | SelectorRefusal => { level: WarningLevel, source: TheTcpSelector, route: AsksUser }
    // io/TcpListener.scala:92
    | TcpBindFailed => { level: ErrorLevel, source: TheTcpListener, route: AsksUser }
    // io/TcpListener.scala:76
    | TcpBound => { level: DebugLevel, source: TheTcpListener, route: AsksUser }
    // io/TcpListener.scala:114
    | TcpNoPlace => { level: WarningLevel, source: TheTcpListener, route: AsksUser }
    // io/TcpListener.scala:140
    | TcpAcceptFailed => { level: ErrorLevel, source: TheTcpListener, route: AsksUser }
    // io/UdpListener.scala:74
    | UdpBindFailed => { level: ErrorLevel, source: TheUdpListener, route: AsksUser }
    // io/UdpListener.scala:65
    | UdpBound => { level: DebugLevel, source: TheUdpListener, route: AsksUser }
    // actor/dungeon/TimerSchedulerImpl.scala:137
    | TimerRemoved => { level: DebugLevel, source: TheTimers, route: AsksUser }
    // actor/dungeon/TimerSchedulerImpl.scala:142
    | TimerOfOldInstance => { level: DebugLevel, source: TheTimers, route: AsksUser }
    // actor/dungeon/TimerSchedulerImpl.scala:151
    | TimerOfOldGeneration => { level: DebugLevel, source: TheTimers, route: AsksUser }
    // actor/CoordinatedShutdown.scala:719
    | ShutdownRuns => { level: InfoLevel, source: TheShutdown, route: AsksUser }
    // actor/CoordinatedShutdown.scala:725
    | ShutdownPhaseDisabled => { level: InfoLevel, source: TheShutdown, route: AsksUser }
    // actor/CoordinatedShutdown.scala:439
    | ShutdownTaskFailed => { level: WarningLevel, source: TheShutdown, route: AsksUser }
    // actor/CoordinatedShutdown.scala:444
    | ShutdownTaskThrew => { level: WarningLevel, source: TheShutdown, route: AsksUser }
    // actor/CoordinatedShutdown.scala:750
    | ShutdownPhaseTimedOut => { level: WarningLevel, source: TheShutdown, route: AsksUser }
    // actor/ActorSystem.scala:937
    | Configuration => { level: InfoLevel, source: TheSystem, route: AsksUser }
    // testkit TestActorRef.scala:50
    | UnknownSupervisor => { level: ErrorLevel, source: TheSystem, route: AsksUser }
    // event/Logging.scala:583-585
    | UserLogged => { level: InfoLevel, source: TheApplication, route: AsksUser }
    // actor/ActorRefProvider.scala:632
    | PathResolved => { level: DebugLevel, source: TheDeserialization, route: AsksStream }
    // actor/ActorRefProvider.scala:527
    | GuardianFailed => { level: ErrorLevel, source: TheProvider, route: AsksStream }
    // actor/ActorRefProvider.scala:486
    | RootFailed => { level: ErrorLevel, source: TheProvider, route: AsksStream }
    // event/LoggingReceive.scala:88-104
    | ReceiveLogged => { level: DebugLevel, source: TheActor, route: AsksStream }
    // actor/FaultHandling.scala:418,426
    | CellFailed => { level: ErrorLevel, source: TheActor, route: AsksNobody }
    // dispatch/AbstractDispatcher.scala:223
    | DispatcherFailed => { level: ErrorLevel, source: TheDispatcher, route: AsksNobody }
    // event/DeadLetterListener.scala:164
    | DeadLetterLogged => { level: InfoLevel, source: TheActor, route: AsksNobody }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:509-521
  pure def rank(level: Level): int = match level {
    | OffLevel => 0
    | ErrorLevel => 1
    | WarningLevel => 2
    | InfoLevel => 3
    | DebugLevel => 4
  }

  // fraktor-added: the question or the event of a line.
  pure def entryOf(line: Line): Entry = {
    val found = profile(line)
    { line: line, level: found.level, source: found.source }
  }

  // The answer of a `DefaultLoggingFilter`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:1626-1629
  pure def admits(streamLevel: Level, line: Line): bool = rank(streamLevel) >= rank(profile(line).level)

  // Whether the line becomes an event.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:2027-2060
  pure def isPublished(line: Line, userAllows: bool, streamLevel: Level): bool = match profile(line).route {
    | AsksUser => userAllows
    | AsksStream => admits(streamLevel, line)
    | AsksNobody => true
  }

  // fraktor-added: the list of one entry, or of none.
  pure def once(isThere: bool, line: Line): List[Entry] = if (isThere) [entryOf(line)] else []

  // What comes of a line.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:583-585
  pure def outcome(line: Line, userAllows: bool, streamLevel: Level): State = {
    given: Written({ line: line, userAllows: userAllows, streamLevel: streamLevel }),
    asked: once(profile(line).route == AsksUser, line),
    published: once(isPublished(line, userAllows, streamLevel), line),
  }

  // fraktor-added: the start of every walk.
  action init: bool = state' = initial

  // The system writes a line while its default loggers run.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:2027-2060
  action write(line: Line, userAllows: bool, streamLevel: Level): bool =
    state' = outcome(line, userAllows, streamLevel)

  // The system has ended and so has stopped its default loggers. Its filter is the same one.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:987-990
  action writeLate(line: Line, userAllows: bool, streamLevel: Level): bool = all {
    LATE_LINES.contains(line),
    state' = outcome(line, userAllows, streamLevel),
  }

  // fraktor-added: picks a line, the answer of the user and the level of the event stream.
  action writeLine: bool = {
    nondet line = LINES.oneOf()
    nondet userAllows = Set(true, false).oneOf()
    nondet streamLevel = LEVELS.oneOf()
    write(line, userAllows, streamLevel)
  }

  // fraktor-added: the same after the end of the system.
  action writeLateLine: bool = {
    nondet line = LATE_LINES.oneOf()
    nondet userAllows = Set(true, false).oneOf()
    nondet streamLevel = LEVELS.oneOf()
    writeLate(line, userAllows, streamLevel)
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { writeLine, writeLateLine }

  // fraktor-added: negative control, a line of the system that asks nobody, as before #4005.
  action mutantUnasked: bool = {
    nondet line = LINES.filter(line => profile(line).route == AsksUser).oneOf()
    nondet userAllows = Set(false).oneOf()
    nondet streamLevel = Set(DebugLevel).oneOf()
    state' = {
      given: Written({ line: line, userAllows: userAllows, streamLevel: streamLevel }),
      asked: [],
      published: [entryOf(line)],
    }
  }

  // fraktor-added: negative control, a line of the system that asks twice, once before its text and once after it.
  action mutantAskedTwice: bool = {
    nondet line = LINES.filter(line => profile(line).route == AsksUser).oneOf()
    nondet userAllows = Set(true).oneOf()
    nondet streamLevel = Set(DebugLevel).oneOf()
    state' = {
      given: Written({ line: line, userAllows: userAllows, streamLevel: streamLevel }),
      asked: [entryOf(line), entryOf(line)],
      published: [entryOf(line)],
    }
  }

  // fraktor-added: negative control, a line of the system that the level of the event stream holds back too.
  action mutantHeldBackByStream: bool = {
    nondet line = LINES.filter(line => profile(line).route == AsksUser).oneOf()
    nondet userAllows = Set(true).oneOf()
    nondet streamLevel = Set(OffLevel).oneOf()
    state' = {
      given: Written({ line: line, userAllows: userAllows, streamLevel: streamLevel }),
      asked: [entryOf(line)],
      published: [],
    }
  }

  // fraktor-added: negative control, a late line that asks a default filter in place of the user's, which ended with
  // the default loggers.
  action mutantLateDefaultFilter: bool = {
    nondet line = LATE_LINES.oneOf()
    nondet userAllows = Set(false).oneOf()
    nondet streamLevel = Set(DebugLevel).oneOf()
    state' = {
      given: Written({ line: line, userAllows: userAllows, streamLevel: streamLevel }),
      asked: [],
      published: once(admits(streamLevel, line), line),
    }
  }

  // fraktor-added: negative control, a line of the event stream that asks the user, as an unresolved path did before
  // #4005.
  action mutantStreamLineAsksUser: bool = {
    nondet line = LINES.filter(line => profile(line).route == AsksStream).oneOf()
    nondet userAllows = Set(false).oneOf()
    nondet streamLevel = Set(DebugLevel).oneOf()
    state' = {
      given: Written({ line: line, userAllows: userAllows, streamLevel: streamLevel }),
      asked: [entryOf(line)],
      published: [],
    }
  }

  // fraktor-added: negative control, a line of the event stream that no level holds back, as an error of the provider
  // before #4005.
  action mutantStreamLineUnasked: bool = {
    nondet line = LINES.filter(line => profile(line).route == AsksStream).oneOf()
    nondet userAllows = Set(true).oneOf()
    nondet streamLevel = Set(OffLevel).oneOf()
    state' = {
      given: Written({ line: line, userAllows: userAllows, streamLevel: streamLevel }),
      asked: [],
      published: [entryOf(line)],
    }
  }

  // fraktor-added: negative control, a straight line that asks the user.
  action mutantStraightLineAsksUser: bool = {
    nondet line = LINES.filter(line => profile(line).route == AsksNobody).oneOf()
    nondet userAllows = Set(false).oneOf()
    nondet streamLevel = Set(OffLevel).oneOf()
    state' = {
      given: Written({ line: line, userAllows: userAllows, streamLevel: streamLevel }),
      asked: [entryOf(line)],
      published: [],
    }
  }

  // fraktor-added: walks that may take the mutant.
  action mutantStepUnasked: bool = any { step, mutantUnasked }

  // fraktor-added: walks that may take the mutant.
  action mutantStepAskedTwice: bool = any { step, mutantAskedTwice }

  // fraktor-added: walks that may take the mutant.
  action mutantStepHeldBackByStream: bool = any { step, mutantHeldBackByStream }

  // fraktor-added: walks that may take the mutant.
  action mutantStepLateDefaultFilter: bool = any { step, mutantLateDefaultFilter }

  // fraktor-added: walks that may take the mutant.
  action mutantStepStreamLineAsksUser: bool = any { step, mutantStreamLineAsksUser }

  // fraktor-added: walks that may take the mutant.
  action mutantStepStreamLineUnasked: bool = any { step, mutantStreamLineUnasked }

  // fraktor-added: walks that may take the mutant.
  action mutantStepStraightLineAsksUser: bool = any { step, mutantStraightLineAsksUser }

  // fraktor-added: what the rules say of the last line, by the log that it has.
  val ruleOfTheLog: bool = match state.given {
    | NoLine => state == initial
    | Written(given) => {
      val entry = [entryOf(given.line)]
      match profile(given.line).route {
        // The filter of the user gets one question, and its answer alone decides.
        | AsksUser => state.asked == entry and state.published == (if (given.userAllows) entry else [])
        // The level of the event stream alone decides, and the user gets no question.
        | AsksStream => and {
          state.asked == [],
          state.published == (if (admits(given.streamLevel, given.line)) entry else []),
        }
        // Nobody decides.
        | AsksNobody => state.asked == [] and state.published == entry
      }
    }
  }

  // No log asks about a line twice, or makes two events of it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:2027-2060
  val lineIsWrittenOnce: bool = state.asked.length() <= 1 and state.published.length() <= 1

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:583-585
  val invariant: bool = and {
    ruleOfTheLog,
    lineIsWrittenOnce,
  }

  // A filter that refuses holds the line back, and one that allows lets it through at each level of the stream.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f slf4j/src/test/scala/org/apache/pekko/event/slf4j/Slf4jLoggingFilterSpec.scala:115-123
  run filterOfTheUserDecidesTest = init
    .then(write(FsmUnhandled, false, DebugLevel))
    .expect(state.published == [] and state.asked == [entryOf(FsmUnhandled)] and invariant)
    .then(write(FsmUnhandled, true, OffLevel))
    .expect(state.published == [entryOf(FsmUnhandled)] and state.asked == [entryOf(FsmUnhandled)] and invariant)

  // The end of the system leaves its filter in place.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:987-990
  run lateLineAsksTheSameFilterTest = init
    .then(writeLate(ShutdownRuns, false, DebugLevel))
    .expect(state.published == [] and state.asked == [entryOf(ShutdownRuns)] and invariant)
    .then(writeLate(UserLogged, true, OffLevel))
    .expect(state.published == [entryOf(UserLogged)] and state.asked == [entryOf(UserLogged)] and invariant)

  // An unresolved path and an error of the provider ask the level of the event stream.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:411-419
  run levelOfTheStreamDecidesTest = init
    .then(write(PathResolved, false, DebugLevel))
    .expect(state.asked == [] and state.published == [entryOf(PathResolved)] and invariant)
    .then(write(PathResolved, true, InfoLevel)).expect(state.asked == [] and state.published == [] and invariant)
    .then(write(RootFailed, false, ErrorLevel))
    .expect(state.asked == [] and state.published == [entryOf(RootFailed)] and invariant)
    .then(write(RootFailed, true, OffLevel)).expect(state.asked == [] and state.published == [] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/event/LoggingReceiveSpec.scala:131-144
  run receiveAsksTheStreamTest = init
    .then(write(ReceiveLogged, false, DebugLevel))
    .expect(state.asked == [] and state.published == [entryOf(ReceiveLogged)] and invariant)

  // Nothing holds back what a cell, a dispatcher or the listener for dead letters publishes.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:748-750
  run straightLineAsksNobodyTest = init
    .then(write(CellFailed, false, OffLevel))
    .expect(state.asked == [] and state.published == [entryOf(CellFailed)] and invariant)
    .then(write(DispatcherFailed, false, OffLevel))
    .expect(state.asked == [] and state.published == [entryOf(DispatcherFailed)] and invariant)
    .then(write(DeadLetterLogged, false, OffLevel))
    .expect(state.asked == [] and state.published == [entryOf(DeadLetterLogged)] and invariant)

  // fraktor-added: the negative control breaks its invariant.
  run mutantUnaskedTest = init.then(mutantUnasked).expect(not(ruleOfTheLog) and not(invariant))

  // fraktor-added: the negative control breaks its invariant.
  run mutantAskedTwiceTest = init.then(mutantAskedTwice).expect(not(ruleOfTheLog) and not(invariant))

  // fraktor-added: the negative control breaks its invariant.
  run mutantHeldBackByStreamTest = init.then(mutantHeldBackByStream).expect(not(ruleOfTheLog) and not(invariant))

  // fraktor-added: the negative control breaks its invariant.
  run mutantLateDefaultFilterTest = init.then(mutantLateDefaultFilter).expect(not(ruleOfTheLog) and not(invariant))

  // fraktor-added: the negative control breaks its invariant.
  run mutantStreamLineAsksUserTest = init.then(mutantStreamLineAsksUser).expect(not(ruleOfTheLog) and not(invariant))

  // fraktor-added: the negative control breaks its invariant.
  run mutantStreamLineUnaskedTest = init.then(mutantStreamLineUnasked).expect(not(ruleOfTheLog) and not(invariant))

  // fraktor-added: the negative control breaks its invariant.
  run mutantStraightLineAsksUserTest = init.then(mutantStraightLineAsksUser).expect(not(ruleOfTheLog) and not(invariant))
}
