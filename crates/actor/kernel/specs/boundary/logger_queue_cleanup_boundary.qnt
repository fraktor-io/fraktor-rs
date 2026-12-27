// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// Where the messages go that are left in the queue of a logger when it stops (#2871):
// a log event that the level of the event stream accepts is written out, in order, and
// everything else is dropped. Nothing goes to dead letters.
//
// | spec | Rust |
// |---|---|
// | `start` | an actor with the mailbox `pekko.actor.mailbox.logger-queue` in a running system |
// | `leave` | a message to that actor, whose dispatcher does not run yet |
// | `cleanUp` | the stop of the actor, which ends in `LoggerQueue::flush_envelopes` |
//
// `init` is any state from which a step can change something, so `quint verify` proves the
// invariant by induction in one step. A replay starts at `noLogger`.
//
// The replay is
// crates/actor/kernel/src/kernel/dispatch/logger_queue_cleanup_mbt_test.rs.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/event/LoggerMailbox.scala:52-74
// spec: actor-tests/src/test/scala/org/apache/pekko/event/LoggerSpec.scala:190-206, actor-tests/src/test/scala/org/apache/pekko/event/LoggerSpec.scala:210-216
// Differences: Pekko writes the events to its `StandardOutLogger`. A system whose user
// gave it an `EventSink` publishes them there instead, and not to the standard output.
module logger_queue_cleanup_rules {
  // fraktor-added: a flag for each broken promise.
  type Contract = { leaked: bool, lost: bool, misrouted: bool, deadLettered: bool }

  // fraktor-added: no logger has stopped.
  pure val initial: Contract = { leaked: false, lost: false, misrouted: false, deadLettered: false }

  // fraktor-added: an event was written that the level does not accept.
  pure def strays(accepted: List[int], written: List[int]): bool =
    written.indices().exists(i => not(accepted.indices().exists(j => accepted[j] == written[i])))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/LoggerMailbox.scala:54-73
  pure def cleanedUp(
    c: Contract, accepted: List[int], hasSink: bool, toSink: List[int], toStdout: List[int], deadLetters: int
  ): Contract = {
    {
      leaked: c.leaked or strays(accepted, toSink) or strays(accepted, toStdout),
      lost: c.lost or (accepted != toSink and accepted != toStdout),
      misrouted: c.misrouted or (if (hasSink) toStdout != [] else toSink != []),
      deadLettered: c.deadLettered or deadLetters > 0,
    }
  }

  // fraktor-added: every promise is kept.
  pure def contractHolds(c: Contract): bool = not(c.leaked or c.lost or c.misrouted or c.deadLettered)
}

module logger_queue_cleanup_boundary {
  import logger_queue_cleanup_rules as contract
  import logger_queue_cleanup_rules.contractHolds

  // fraktor-added: bound of the messages that are left in the queue.
  pure val MAX_LEFT = 3

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/LoggerMailbox.scala:63-68
  type Body = ErrorEvent | WarningEvent | InfoEvent | DebugEvent | NoEvent

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/LoggerMailbox.scala:59
  type Setting = AtOff | AtError | AtWarning | AtInfo | AtDebug

  // fraktor-added: the life of the logger in one run.
  type Life = NotStarted | Queueing | Stopped

  // fraktor-added: what is left in the queue, and where each message went by its number.
  type State = {
    life: Life,
    setting: Setting,
    hasSink: bool,
    left: List[Body],
    toSink: List[int],
    toStdout: List[int],
    deadLetters: int,
    seen: contract::Contract,
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: no logger has started.
  pure val initial: State = {
    life: NotStarted,
    setting: AtOff,
    hasSink: false,
    left: [],
    toSink: [],
    toStdout: [],
    deadLetters: 0,
    seen: contract::initial,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/LoggerMailbox.scala:59-64
  pure def accepts(setting: Setting, body: Body): bool = {
    val severities = match body {
      | ErrorEvent => Set(AtError, AtWarning, AtInfo, AtDebug)
      | WarningEvent => Set(AtWarning, AtInfo, AtDebug)
      | InfoEvent => Set(AtInfo, AtDebug)
      | DebugEvent => Set(AtDebug)
      | NoEvent => Set()
    }
    severities.contains(setting)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/LoggerMailbox.scala:60-71
  pure def acceptedOf(setting: Setting, left: List[Body]): List[int] =
    left.foldl({ next: 0, events: [] }, (sofar, body) => {
      next: sofar.next + 1,
      events: if (accepts(setting, body)) sofar.events.append(sofar.next) else sofar.events,
    }).events

  // fraktor-added: the logger has stopped, and its messages are where they went.
  pure def stopped(s: State, toSink: List[int], toStdout: List[int], deadLetters: int): State = {
    ...s,
    life: Stopped,
    toSink: toSink,
    toStdout: toStdout,
    deadLetters: deadLetters,
    seen: contract::cleanedUp(s.seen, acceptedOf(s.setting, s.left), s.hasSink, toSink, toStdout, deadLetters),
  }

  // fraktor-added: the events go to the sink if there is one, else to the standard output.
  pure def routed(s: State, events: List[int]): State =
    if (s.hasSink) stopped(s, events, [], 0) else stopped(s, [], events, 0)

  // fraktor-added: the first state of a replay.
  action noLogger: bool = state' = initial

  // fraktor-added: any state that keeps the invariant while the messages wait. The induction needs
  // no stopped one, because `rest` is the only step there and changes nothing.
  action anywhere: bool = {
    nondet setting = Set(AtOff, AtError, AtWarning, AtInfo, AtDebug).oneOf()
    nondet hasSink = Set(true, false).oneOf()
    nondet first = Set(ErrorEvent, WarningEvent, InfoEvent, DebugEvent, NoEvent).oneOf()
    nondet second = Set(ErrorEvent, WarningEvent, InfoEvent, DebugEvent, NoEvent).oneOf()
    nondet third = Set(ErrorEvent, WarningEvent, InfoEvent, DebugEvent, NoEvent).oneOf()
    nondet count = 0.to(MAX_LEFT).oneOf()
    state' = {
      ...initial,
      life: Queueing,
      setting: setting,
      hasSink: hasSink,
      left: [first, second, third].slice(0, count),
    }
  }

  // fraktor-added: the states that the induction starts from.
  action init: bool = any { noLogger, anywhere }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/LoggerMailbox.scala:39-42
  action start(setting: Setting, hasSink: bool): bool = all {
    state.life == NotStarted,
    state' = { ...state, life: Queueing, setting: setting, hasSink: hasSink },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/LoggerMailbox.scala:48-50
  action leave(body: Body): bool = all {
    state.life == Queueing,
    state.left.length() < MAX_LEFT,
    state' = { ...state, left: state.left.append(body) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/LoggerMailbox.scala:52-74
  action cleanUp: bool = all {
    state.life == Queueing,
    state' = routed(state, acceptedOf(state.setting, state.left)),
  }

  // fraktor-added: nothing happens after the stop.
  action rest: bool = all { state.life == Stopped, state' = state }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet setting = Set(AtOff, AtError, AtWarning, AtInfo, AtDebug).oneOf()
    nondet hasSink = Set(true, false).oneOf()
    nondet body = Set(ErrorEvent, WarningEvent, InfoEvent, DebugEvent, NoEvent).oneOf()
    any { start(setting, hasSink), leave(body), cleanUp, rest }
  }

  // fraktor-added: negative control, the level `Off` lets every event through.
  action mutantCleanUpIgnoresOff: bool = all {
    state.life == Queueing,
    state.setting == AtOff,
    acceptedOf(AtDebug, state.left) != [],
    state' = routed(state, acceptedOf(AtDebug, state.left)),
  }

  // fraktor-added: negative control, the events go to the standard output beside the sink.
  action mutantCleanUpPrintsBesideTheSink: bool = all {
    state.life == Queueing,
    state.hasSink,
    acceptedOf(state.setting, state.left) != [],
    state' = stopped(state, [], acceptedOf(state.setting, state.left), 0),
  }

  // fraktor-added: negative control, an accepted event is dropped when no sink takes it.
  action mutantCleanUpNeedsASink: bool = all {
    state.life == Queueing,
    not(state.hasSink),
    acceptedOf(state.setting, state.left) != [],
    state' = stopped(state, [], [], 0),
  }

  // fraktor-added: negative control, the queue goes to dead letters like any other one.
  action mutantCleanUpWritesDeadLetters: bool = all {
    state.life == Queueing,
    state.left != [],
    state' = stopped(state, [], [], state.left.length()),
  }

  // fraktor-added: the walks of `mutantCleanUpIgnoresOff`.
  action mutantStepCleanUpIgnoresOff: bool = any { step, mutantCleanUpIgnoresOff }

  // fraktor-added: the walks of `mutantCleanUpPrintsBesideTheSink`.
  action mutantStepCleanUpPrintsBesideTheSink: bool = any { step, mutantCleanUpPrintsBesideTheSink }

  // fraktor-added: the walks of `mutantCleanUpNeedsASink`.
  action mutantStepCleanUpNeedsASink: bool = any { step, mutantCleanUpNeedsASink }

  // fraktor-added: the walks of `mutantCleanUpWritesDeadLetters`.
  action mutantStepCleanUpWritesDeadLetters: bool = any { step, mutantCleanUpWritesDeadLetters }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/event/LoggerSpec.scala:210-216
  val offWritesNothing: bool = state.setting == AtOff implies (state.toSink == [] and state.toStdout == [])

  // fraktor-added: before the stop a state is one of `init`, which the induction needs.
  val nothingGoesBeforeTheStop: bool = and {
    state.left.length() <= MAX_LEFT,
    state.life == NotStarted implies state == initial,
    state.life != Stopped implies and {
      state.toSink == [],
      state.toStdout == [],
      state.deadLetters == 0,
      state.seen == contract::initial,
    },
  }

  // fraktor-added: the promises to the user, and what they rest on.
  val invariant: bool = and {
    contractHolds(state.seen),
    offWritesNothing,
    nothingGoesBeforeTheStop,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/event/LoggerSpec.scala:190-206
  run theEventsAreWrittenInOrderTest = noLogger
    .then(start(AtWarning, false)).then(leave(WarningEvent)).then(leave(InfoEvent)).then(leave(ErrorEvent))
    .then(cleanUp)
    .expect(state.toStdout == [0, 2] and state.toSink == [] and state.deadLetters == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/event/LoggerSpec.scala:210-216
  run offWritesNothingTest = noLogger
    .then(start(AtOff, false)).then(leave(ErrorEvent)).then(leave(DebugEvent)).then(cleanUp)
    .expect(state.toStdout == [] and state.deadLetters == 0 and invariant)

  // fraktor-added: the sink takes the place of the standard output.
  run theSinkTakesTheEventsTest = noLogger
    .then(start(AtDebug, true)).then(leave(DebugEvent)).then(leave(NoEvent)).then(leave(ErrorEvent))
    .then(cleanUp).then(rest)
    .expect(state.toSink == [0, 2] and state.toStdout == [] and invariant)

  // fraktor-added: the negative control breaks the first promise.
  run mutantCleanUpIgnoresOffTest = noLogger
    .then(start(AtOff, false)).then(leave(ErrorEvent)).then(mutantCleanUpIgnoresOff)
    .expect(state.seen.leaked and not(invariant))

  // fraktor-added: the negative control breaks the third promise.
  run mutantCleanUpPrintsBesideTheSinkTest = noLogger
    .then(start(AtInfo, true)).then(leave(ErrorEvent)).then(mutantCleanUpPrintsBesideTheSink)
    .expect(state.seen.misrouted and not(invariant))

  // fraktor-added: the negative control breaks the second promise.
  run mutantCleanUpNeedsASinkTest = noLogger
    .then(start(AtInfo, false)).then(leave(ErrorEvent)).then(mutantCleanUpNeedsASink)
    .expect(state.seen.lost and not(invariant))

  // fraktor-added: the negative control breaks the fourth promise.
  run mutantCleanUpWritesDeadLettersTest = noLogger
    .then(start(AtInfo, false)).then(leave(NoEvent)).then(mutantCleanUpWritesDeadLetters)
    .expect(state.seen.deadLettered and not(invariant))
}
