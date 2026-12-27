// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// Delivery of actor and persistence signals before, during and after a write.
// A step runs the actor system to quiescence. One pending command suffices to distinguish
// clearing the stash from retaining it across a restart and to observe a deferred stop.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/RequestingRecoveryPermit.scala:69-76, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingSnapshot.scala:88-128, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:122-129, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:268-292, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:757-765, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:849-890, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/BehaviorSetup.scala:164-186, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/EventSourcedBehaviorImpl.scala:238-253
// spec: persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehaviorFailureSpec.scala:133-266, persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehaviorRecoverySignalSpec.scala:105-167
// Differences: none.
module persistence_typed_effector_signals_contract {
  // fraktor-added: two writes and one late command.
  pure val MAX_COMMANDS = 3
  // fraktor-added: two independent watched actors can stop in a run.
  pure val MAX_SIGNALS = 2

  // fraktor-added: distinguish a stopped child from an outer supervisor resuming after failure.
  type Phase = Recovering | Ready | Persisting | Stopped | Failed | Resumed | BackingOff
  // fraktor-added: choose the handler and supervisor when spawning the child.
  type HandlerMode = NoHandler | ObserveOnly | FailOnRecoverySignal | FailOnWriteSignal | ResumeBatch | RestartWrite
  // Stop and Switch exercise typed behavior results. The persistence handler itself returns no behavior.
  // fraktor-added: the response to each watched actor terminating.
  type SignalReaction = Note | Stop | Switch | Ignore | FailDuringRecovery
  // fraktor-added: a batch writes two events with one continuation.
  type CommandKind = Read | Persist | BatchPersist
  // fraktor-added: distinguish the outer supervisor verdict from a failure reported to the watching parent.
  type FailureKind = NoFailure | RecoveryCause | PersistRejected | PersistFailed | HandlerReplaced | DeathPact | ChangedBySignal
  // fraktor-added: ordered observations of commands, callbacks, signals and handler errors.
  type LogKind = Handled | Fired | Noted | Stopping | Switched | RecoverySignal | RecoverySignalLogged
    | RecoveryFailedSignal | RecoveryHandlerLogged | PersistRejectedSignal | PersistFailedSignal | PersistHandlerFailed
  // fraktor-added: signal entries have no command id.
  type LogEntry = { what: LogKind, id: int }
  // fraktor-added: the active and pending commands and the observations of the parent and journal.
  type State = {
    mode: HandlerMode, phase: Phase, waiting: List[int], queued: CommandKind, writingId: int, writingBatchSize: int,
    stopAfter: int, sent: int, reads: int, signals: int, unhandled: int, deadLetters: int, cleared: int,
    journal: List[int], log: List[LogEntry], failure: FailureKind, handlerErrorLogged: bool,
    failureSignalsDelivered: int, recoverySignals: int
  }
  // fraktor-added: inputs to the replay driver.
  type Action = Init({ mode: HandlerMode }) | Recover | FailRecovery | Send({ kind: CommandKind })
    | Signal({ reaction: SignalReaction }) | Store | Reject | FailWrite | Restart

  // fraktor-added: one child per run.
  var state: State
  // fraktor-added: the last input, including the handler choice.
  var lastAction: Action

  // fraktor-added: the journal holds recovery open until the first reply.
  pure def initialFor(mode: HandlerMode): State = {
    mode: mode, phase: Recovering, waiting: [], queued: Read, writingId: 0, writingBatchSize: 0,
    stopAfter: 0, sent: 0, reads: 0, signals: 0, unhandled: 0, deadLetters: 0, cleared: 0,
    journal: [], log: [], failure: NoFailure, handlerErrorLogged: false,
    failureSignalsDelivered: 0, recoverySignals: 0
  }

  // fraktor-added: zero marks entries unrelated to a particular command.
  pure def entry(what: LogKind): LogEntry = { what: what, id: 0 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/EventSourcedBehaviorImpl.scala:238-242
  pure def failed(s: State, cause: FailureKind): State = {
    ...s, phase: Failed, failure: cause, waiting: [], cleared: s.waiting.length()
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:268-292
  pure def onRecoveryFailure(s: State): State = {
    pure val notified = if (s.mode == NoHandler) s else {
      ...s, log: s.log.append(entry(RecoveryFailedSignal)), failureSignalsDelivered: 1
    }
    if (s.mode == FailOnRecoverySignal)
      failed({ ...notified, log: notified.log.append(entry(RecoveryHandlerLogged)), handlerErrorLogged: true }, RecoveryCause)
    else failed(notified, RecoveryCause)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:849-875
  pure def onWriteFailure(s: State, rejected: bool): State = {
    pure val cause = if (rejected) PersistRejected else PersistFailed
    pure val signalKind = if (rejected) PersistRejectedSignal else PersistFailedSignal
    pure val notified = { ...s, log: s.log.append(entry(signalKind)), failureSignalsDelivered: 1 }
    if (s.mode == NoHandler) failed(s, cause)
    else if (s.mode == ResumeBatch) { ...notified, phase: Resumed }
    else if (s.mode == RestartWrite) { ...notified, phase: BackingOff }
    else if (s.mode == FailOnWriteSignal)
      failed({ ...notified, log: notified.log.append(entry(PersistHandlerFailed)) }, HandlerReplaced)
    else failed(notified, cause)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:122-129
  pure def deliverRecoverySignal(s: State, reaction: SignalReaction): State =
    if (reaction == Ignore or s.mode == NoHandler) failed(s, DeathPact)
    else if (reaction == FailDuringRecovery)
      { ...s, log: s.log.append(entry(RecoverySignalLogged)), handlerErrorLogged: true }
    else { ...s, log: s.log.append(entry(RecoverySignal)) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:882-890
  pure def onRunningSignal(s: State, reaction: SignalReaction): State =
    if (reaction == Ignore) failed(s, DeathPact)
    else if (reaction == Switch) failed({ ...s, log: s.log.append(entry(Switched)) }, ChangedBySignal)
    else if (reaction == Stop) {
      ...s, phase: if (s.phase == Ready) Stopped else s.phase,
      log: s.log.append(entry(Stopping)), stopAfter: if (s.stopAfter == 0) s.sent + 1 else s.stopAfter
    }
    else { ...s, log: s.log.append(entry(Noted)) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:757-765
  pure def refuses(s: State): bool = s.phase == Persisting and s.stopAfter > 0

  // fraktor-added: record the order of arrival separately from the order of handling.
  pure def onSend(s: State, kind: CommandKind): State =
    if (refuses(s)) { ...s, unhandled: s.unhandled + 1 }
    else if (s.phase == Persisting) { ...s, waiting: s.waiting.append(s.sent), queued: kind }
    else {
      ...s, reads: if (kind == Read) s.reads + 1 else s.reads, log: s.log.append({ what: Handled, id: s.sent }),
      phase: if (kind == Read) Ready else Persisting, writingId: s.sent,
      writingBatchSize: if (kind == BatchPersist) 2 else 1
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:882-890
  pure def onStore(s: State): State = {
    pure val stored = s.journal.append(s.writingId)
    pure val done = {
      ...s, journal: if (s.writingBatchSize == 2) stored.append(s.writingId + 1) else stored,
      log: s.log.append({ what: Fired, id: if (s.writingBatchSize == 2) 2 else s.writingId })
    }
    if (s.waiting != [] and s.queued == Read) {
      ...done, waiting: [], reads: s.reads + 1, phase: if (s.stopAfter > 0) Stopped else Ready,
      log: done.log.append({ what: Handled, id: s.waiting.head() })
    }
    else if (s.waiting != []) {
      ...done, waiting: [], writingId: s.waiting.head(), writingBatchSize: 1,
      log: done.log.append({ what: Handled, id: s.waiting.head() })
    }
    else if (s.stopAfter > 0) { ...done, phase: Stopped }
    else { ...done, phase: Ready }
  }

  // fraktor-added: count observed signals separately from commands.
  pure def count(s: State, kinds: Set[LogKind]): int =
    s.log.foldl(0, (n, row) => if (kinds.contains(row.what)) n + 1 else n)

  // fraktor-added: phases from which a transition may still be possible.
  pure def isLive(s: State): bool =
    Set(Recovering, Persisting, BackingOff).contains(s.phase)
      or (s.phase == Ready and s.failureSignalsDelivered == 0)

  // fraktor-added: after a restart, the delivery count disables send and the restart policy disables signal.
  pure def deadReadyOnlyAfterRestart(s: State): bool =
    (s.phase == Ready and s.failureSignalsDelivered != 0) implies (s.mode == RestartWrite and s.failureSignalsDelivered == 1)

  // fraktor-added: account for every command as handled, waiting or refused. A write in progress
  // has one outstanding callback. After a write failure only restart can drain the waiting read.
  pure def shapeHolds(s: State): bool = and {
    s.failure == NoFailure,
    0 <= s.sent and s.sent <= MAX_COMMANDS,
    0 <= s.reads and s.reads <= s.sent,
    0 <= s.signals and s.signals <= MAX_SIGNALS,
    0 <= s.recoverySignals and s.recoverySignals <= s.signals,
    s.waiting.length() <= 1,
    0 <= s.stopAfter and s.stopAfter <= MAX_COMMANDS + 1,
    0 <= s.unhandled and s.unhandled <= s.sent,
    s.phase != BackingOff implies and {
      s.failureSignalsDelivered == 0,
      count(s, Set(PersistRejectedSignal, PersistFailedSignal)) == 0,
    },
    Set(ResumeBatch, RestartWrite).contains(s.mode) implies and {
      s.signals == 0,
      s.recoverySignals == 0,
      s.stopAfter == 0,
      s.unhandled == 0,
    },
    count(s, Set(Switched, RecoveryFailedSignal, PersistHandlerFailed)) == 0,
    count(s, Set(RecoverySignal, RecoverySignalLogged)) == s.recoverySignals,
    count(s, Set(Noted, Stopping)) == s.signals - s.recoverySignals,
    s.phase == Recovering implies and {
      s.sent == 0,
      s.reads == 0,
      s.unhandled == 0,
      s.stopAfter == 0,
      s.waiting == [],
      s.recoverySignals == s.signals,
      count(s, Set(Handled)) == 0,
      count(s, Set(Fired)) == 0,
    },
    s.phase == Ready implies and {
      s.waiting == [],
      s.stopAfter == 0,
      s.unhandled == 0,
      count(s, Set(Handled)) == s.sent,
      count(s, Set(Fired)) == s.sent - s.reads,
    },
    s.phase == Persisting implies and {
      s.sent >= 1,
      s.writingBatchSize == 1 or s.writingBatchSize == 2,
      if (s.stopAfter > 0)
        (2 <= s.stopAfter and s.stopAfter <= s.sent + 1 and s.unhandled == s.sent + 1 - s.stopAfter)
      else s.unhandled == 0,
      s.mode == RestartWrite implies (s.waiting == [] or s.queued == Read),
      s.mode == ResumeBatch implies s.waiting == [],
      count(s, Set(Handled)) + s.waiting.length() + s.unhandled == s.sent,
      count(s, Set(Fired)) + 1 == count(s, Set(Handled)) - s.reads,
    },
    s.phase == BackingOff implies and {
      s.mode == RestartWrite,
      s.failureSignalsDelivered == 1,
      s.sent >= 1,
      s.stopAfter == 0,
      s.unhandled == 0,
      count(s, Set(Handled)) + s.waiting.length() == s.sent,
    },
  }

  // fraktor-added: transitions only append. The safety conditions count entries, always grouping
  // the two recovery reactions together and likewise Noted and Stopping. Appending the same entry
  // preserves these counts regardless of the previous order and ids. Witnesses keep the real log.
  pure def syntheticLog(handled: int, fired: int, recovery: int, running: int): List[LogEntry] = {
    pure val callbacksEnd = handled + fired
    pure val recoveryEnd = callbacksEnd + recovery
    range(0, 2 * MAX_COMMANDS + MAX_SIGNALS).foldl([], (xs, i) =>
      xs.append(entry(if (i < handled) Handled else if (i < callbacksEnd) Fired
        else if (i < recoveryEnd) RecoverySignal else Noted))
    ).slice(0, recoveryEnd + running)
  }

  // fraktor-added: replay a particular configuration.
  action initWith(mode: HandlerMode): bool = all { state' = initialFor(mode), lastAction' = Init({ mode: mode }) }

  // fraktor-added: real initial states across all distinct signal handling policies.
  action start: bool = {
    nondet mode = Set(NoHandler, ObserveOnly, FailOnRecoverySignal, FailOnWriteSignal, ResumeBatch, RestartWrite).oneOf()
    initWith(mode)
  }

  // fraktor-added: one representative of each live state up to the counts above. No transition
  // reads lastAction and every step overwrites it. Journal contents and command ids affect only
  // the replay. In BackingOff only restart is enabled, and it observes only the handled count.
  // The solver considers every bounded sent value. The simulator samples Int once, so it normally
  // rejects this branch immediately and uses start.
  action anywhere: bool = {
    nondet sent = Int.oneOf()
    all {
      sent.in(0.to(MAX_COMMANDS)),
      {
        nondet mode = Set(NoHandler, ObserveOnly, FailOnRecoverySignal, FailOnWriteSignal, ResumeBatch, RestartWrite).oneOf()
        nondet phase = Set(Recovering, Ready, Persisting, BackingOff).oneOf()
        nondet reads = 0.to(MAX_COMMANDS).oneOf()
        nondet hasWaiting = Bool.oneOf()
        nondet queued = Set(Read, Persist, BatchPersist).oneOf()
        nondet writingBatchSize = Set(1, 2).oneOf()
        nondet signals = 0.to(MAX_SIGNALS).oneOf()
        nondet recoverySignals = 0.to(MAX_SIGNALS).oneOf()
        nondet stopAfter = 0.to(MAX_COMMANDS + 1).oneOf()
        nondet handlerErrorLogged = Bool.oneOf()
        val unhandled = if (stopAfter > 0) sent + 1 - stopAfter else 0
        val handled = sent - unhandled - (if (hasWaiting) 1 else 0)
        val fired = if (phase == BackingOff) 0 else handled - reads - (if (phase == Persisting) 1 else 0)
        all {
          recoverySignals <= signals,
          0 <= handled and handled <= MAX_COMMANDS,
          0 <= fired and fired <= MAX_COMMANDS,
          {
            val s = {
              ...initialFor(mode),
              phase: phase, sent: sent, reads: reads, signals: signals, recoverySignals: recoverySignals,
              waiting: if (hasWaiting) [sent] else [], queued: queued, writingBatchSize: writingBatchSize,
              stopAfter: stopAfter, unhandled: unhandled, handlerErrorLogged: handlerErrorLogged,
              log: syntheticLog(handled, fired, recoverySignals, signals - recoverySignals),
              failureSignalsDelivered: if (phase == BackingOff) 1 else 0,
            }
            all { shapeHolds(s), state' = s, lastAction' = Init({ mode: mode }) }
          },
        }
      },
    }
  }

  // fraktor-added: check all actual starts and closure under a step from every live representative.
  action init: bool = any { start, anywhere }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:294-305
  action recover: bool = all {
    state.phase == Recovering, state' = { ...state, phase: Ready }, lastAction' = Recover
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:268-292
  action failRecovery: bool = all {
    state.phase == Recovering, state.mode != RestartWrite, state.mode != ResumeBatch,
    state' = onRecoveryFailure(state), lastAction' = FailRecovery
  }

  // fraktor-added: at most one waiting command before a stop request.
  action send(kind: CommandKind): bool = all {
    state.sent < MAX_COMMANDS, state.failureSignalsDelivered == 0,
    state.phase == Ready or (state.phase == Persisting and (state.waiting == [] or refuses(state))),
    state.phase == Ready or (if (state.mode == RestartWrite) kind == Read else kind != BatchPersist),
    state.mode != ResumeBatch or (state.phase == Ready and kind == BatchPersist),
    state' = onSend({ ...state, sent: state.sent + 1 }, kind), lastAction' = Send({ kind: kind })
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/BehaviorSetup.scala:164-186
  action signal(reaction: SignalReaction): bool = all {
    state.signals < MAX_SIGNALS, state.mode != ResumeBatch, state.mode != RestartWrite,
    (state.phase == Recovering and Set(Note, Ignore, FailDuringRecovery).contains(reaction)) or
      (Set(Ready, Persisting).contains(state.phase) and reaction != FailDuringRecovery),
    state' = {
      val s = { ...state, signals: state.signals + 1 }
      if (s.phase == Recovering) deliverRecoverySignal({ ...s, recoverySignals: s.recoverySignals + 1 }, reaction)
      else onRunningSignal(s, reaction)
    },
    lastAction' = Signal({ reaction: reaction })
  }

  // fraktor-added: complete the in-flight write and drain one waiting command.
  action store: bool = all {
    state.phase == Persisting, state.mode != RestartWrite, state' = onStore(state), lastAction' = Store
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:849-857
  action reject: bool = all {
    state.phase == Persisting, state' = onWriteFailure(state, true), lastAction' = Reject
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:859-867
  action failWrite: bool = all {
    state.phase == Persisting, state' = onWriteFailure(state, false), lastAction' = FailWrite
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/EventSourcedBehaviorImpl.scala:238-253
  action restart: bool = all {
    state.phase == BackingOff,
    state' = { ...state, phase: Ready, waiting: [],
      log: if (state.waiting == []) state.log else state.log.append({ what: Handled, id: state.waiting.head() }) },
    lastAction' = Restart
  }

  // fraktor-added: dispatch one external stimulus.
  action step: bool = any {
    recover, failRecovery, store, reject, failWrite, restart,
    nondet kind = Set(Persist, BatchPersist, Read).oneOf()
    send(kind),
    nondet reaction = Set(Note, Stop, Ignore, Switch, FailDuringRecovery).oneOf()
    signal(reaction),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:849-867
  val failureSignalsPrecededFailure: bool = {
    val observed = state.mode != NoHandler
    match lastAction {
      | FailRecovery => not(observed) or (state.failureSignalsDelivered == 1 and count(state, Set(RecoveryFailedSignal)) == 1)
      | Reject => not(observed) or (state.failureSignalsDelivered == 1 and count(state, Set(PersistRejectedSignal)) == 1)
      | FailWrite => not(observed) or (state.failureSignalsDelivered == 1 and count(state, Set(PersistFailedSignal)) == 1)
      | _ => true
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:849-867
  val writeFailureReachesParent: bool =
    Set(ObserveOnly, NoHandler, FailOnRecoverySignal).contains(state.mode) implies and {
      lastAction != Reject or state.failure == PersistRejected,
      lastAction != FailWrite or state.failure == PersistFailed
    }

  // fraktor-added: one reply per event must only notify once for the entire write.
  val failureSignalDeliveredOnce: bool = state.failureSignalsDelivered <= 1

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/BehaviorSetup.scala:170-186
  val recoveryHandlerErrorNeverReplacesCause: bool =
    (lastAction == FailRecovery) implies (state.failure == RecoveryCause and
      (state.mode != FailOnRecoverySignal or state.handlerErrorLogged))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:849-867
  val writeHandlerErrorReplacesCause: bool =
    (state.mode == FailOnWriteSignal and Set(Reject, FailWrite).contains(lastAction)) implies
      (state.failure == HandlerReplaced and count(state, Set(PersistHandlerFailed)) == 1)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/EventSourcedBehaviorImpl.scala:159-185
  val noHandlerFailsDirectly: bool = (state.mode == NoHandler) implies
    (state.failureSignalsDelivered == 0 and state.failure != HandlerReplaced)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:122-129
  val recoverySignalsImmediate: bool =
    state.recoverySignals == count(state, Set(RecoverySignal, RecoverySignalLogged)) +
      (if (state.failure == DeathPact and state.recoverySignals == state.signals) 1 else 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:882-890
  val signalsAreHandledAtOnce: bool =
    state.signals == count(state, Set(Noted, Switched, Stopping, RecoverySignal, RecoverySignalLogged)) +
      (if (state.failure == DeathPact) 1 else 0)

  // fraktor-added: an effector signal cannot install another command handler.
  val signalsKeepTheBehavior: bool = (count(state, Set(Switched)) > 0) implies (state.failure == ChangedBySignal)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:882-890
  val stopFollowsTheWrite: bool = (state.phase == Stopped) implies
    (count(state, Set(Fired)) == count(state, Set(Handled)) - state.reads)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:757-765
  val stopIsKept: bool = (state.stopAfter > 0) implies
    (state.phase != Ready and state.unhandled == state.sent + 1 - state.stopAfter)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/EventSourcedBehaviorImpl.scala:238-253
  val restartKeepsWaiting: bool = (lastAction == Restart) implies (count(state, Set(Handled)) == state.sent)

  // fraktor-added: check the signal protocol at every step.
  val invariant: bool = and {
    failureSignalsPrecededFailure, writeFailureReachesParent, failureSignalDeliveredOnce, recoveryHandlerErrorNeverReplacesCause,
    writeHandlerErrorReplacesCause, noHandlerFailsDirectly, recoverySignalsImmediate, signalsAreHandledAtOnce,
    signalsKeepTheBehavior, stopFollowsTheWrite, stopIsKept, restartKeepsWaiting
  }

  // fraktor-added: every successor keeps the safety conditions and is either terminal or represented by anywhere.
  val inductive: bool = and {
    invariant,
    deadReadyOnlyAfterRestart(state),
    isLive(state) implies shapeHolds(state),
  }

  // fraktor-added: exercise the base case independently of the induction hypothesis.
  run startIsInductiveTest = start.expect(inductive)

  // fraktor-added: a failed write must leave the earlier signal in the log and skip the callback.
  run signalDuringWriteTest = initWith(NoHandler).then(recover).then(signal(Note)).then(send(Persist))
    .then(signal(Note)).then(failWrite)
    .expect(invariant and state.log.length() == 3 and state.failure == PersistFailed)

  // fraktor-added: a stop drains earlier writes but refuses the next command.
  run stopBySignalDuringWriteTest = initWith(ObserveOnly).then(recover).then(send(Persist)).then(send(Persist))
    .then(signal(Stop)).then(send(Read)).then(signal(Note)).then(store).then(store)
    .expect(invariant and state.phase == Stopped and state.journal == [1, 2] and state.unhandled == 1)

  // fraktor-added: the actor stays alive while a write awaits confirmation.
  run stopRequestDuringWriteTest = initWith(ObserveOnly).then(recover).then(send(Persist)).then(signal(Stop))
    .expect(invariant and state.phase == Persisting)

  // fraktor-added: an idle actor can stop immediately.
  run stopBySignalWhenReadyTest = initWith(ObserveOnly).then(recover).then(signal(Stop))
    .expect(invariant and state.phase == Stopped)

  // fraktor-added: a death pact clears a waiting read without confirming the write.
  run unhandledTerminationTest = initWith(ObserveOnly).then(recover).then(send(Persist)).then(send(Read))
    .then(signal(Ignore))
    .expect(invariant and state.failure == DeathPact and state.cleared == 1 and state.journal == [])

  // fraktor-added: only a persisted event may change the aggregate behavior.
  run switchBySignalTest = initWith(ObserveOnly).then(recover).then(signal(Switch))
    .expect(invariant and state.failure == ChangedBySignal)

  // fraktor-added: a pending write cannot defer a forbidden change of behavior.
  run switchBySignalDuringWriteTest = initWith(ObserveOnly).then(recover).then(send(Persist)).then(send(Read))
    .then(signal(Switch))
    .expect(invariant and state.failure == ChangedBySignal and state.deadLetters == 0 and state.journal == [])

  // fraktor-added: the parent observes failure after the recovery callback.
  run recoveryFailureNotifiesHandlerFirstTest = initWith(ObserveOnly).then(failRecovery)
    .expect(invariant and state.failure == RecoveryCause and state.failureSignalsDelivered == 1)

  // fraktor-added: a failing recovery callback is logged and preserves the original cause.
  run recoveryFailureHandlerErrorLoggedNotReplacingCauseTest = initWith(FailOnRecoverySignal).then(failRecovery)
    .expect(invariant and state.failure == RecoveryCause and state.handlerErrorLogged)

  // fraktor-added: the parent receives a rejection after notification.
  run rejectedWriteNotifiesHandlerBeforeFailureTest = initWith(ObserveOnly).then(recover).then(send(Persist))
    .then(reject)
    .expect(invariant and state.failure == PersistRejected and state.failureSignalsDelivered == 1)

  // fraktor-added: one notification covers both events of a failed write.
  run failedWriteNotifiesHandlerBeforeFailureTest = initWith(ObserveOnly).then(recover).then(send(BatchPersist))
    .then(failWrite)
    .expect(invariant and state.failure == PersistFailed and state.failureSignalsDelivered == 1)

  // fraktor-added: a handler can replace a rejection with a different error.
  run writeHandlerErrorReplacesRejectedErrorTest = initWith(FailOnWriteSignal).then(recover).then(send(Persist))
    .then(reject)
    .expect(invariant and state.failure == HandlerReplaced)

  // fraktor-added: a handler can replace a journal failure with a different error.
  run writeHandlerErrorReplacesFailedErrorTest = initWith(FailOnWriteSignal).then(recover).then(send(Persist))
    .then(failWrite)
    .expect(invariant and state.failure == HandlerReplaced)

  // fraktor-added: a rejection still reaches the parent without a handler.
  run noHandlerFailsIdenticallyTest = initWith(NoHandler).then(recover).then(send(Persist)).then(reject)
    .expect(invariant and state.failure == PersistRejected and state.failureSignalsDelivered == 0)

  // fraktor-added: a watched actor terminates before successful recovery.
  run signalDuringRecoveryDeliveredBeforeCompletionAndFailureTest = initWith(ObserveOnly).then(signal(Note))
    .expect(state.log == [entry(RecoverySignal)] and state.phase == Recovering).then(recover)
    .expect(invariant and state.phase == Ready and state.log == [entry(RecoverySignal)])

  // fraktor-added: a later recovery failure must leave the earlier notification visible.
  run signalDuringRecoveryThenFailRecoveryTest = initWith(ObserveOnly).then(signal(Note))
    .expect(state.log == [entry(RecoverySignal)] and state.phase == Recovering).then(failRecovery)
    .expect(invariant and state.log == [entry(RecoverySignal), entry(RecoveryFailedSignal)])

  // fraktor-added: an unhandled termination ends recovery without waiting for a reply.
  run unhandledTerminationDuringRecoveryDeathPactTest = initWith(ObserveOnly).then(signal(Ignore))
    .expect(invariant and state.failure == DeathPact)

  // fraktor-added: a caught termination handler error lets recovery complete.
  run actorSignalErrorDuringRecoveryTest = initWith(ObserveOnly).then(signal(FailDuringRecovery)).then(recover)
    .expect(invariant and state.phase == Ready and state.handlerErrorLogged)

  // fraktor-added: resuming exposes the second failure reply from the same batch.
  run resumeFailedBatchTest = initWith(ResumeBatch).then(recover).then(send(BatchPersist)).then(failWrite)
    .expect(invariant and state.phase == Resumed and state.failureSignalsDelivered == 1)

  // fraktor-added: resuming exposes the second rejection from the same batch.
  run resumeRejectedBatchTest = initWith(ResumeBatch).then(recover).then(send(BatchPersist)).then(reject)
    .expect(invariant and state.phase == Resumed and state.failureSignalsDelivered == 1)

  // fraktor-added: a read queued behind the failed write survives the restart.
  run restartFailedWriteTest = initWith(RestartWrite).then(recover).then(send(Persist)).then(send(Read))
    .then(failWrite).then(restart)
    .expect(invariant and state.log[2] == { what: Handled, id: 2 })

  // fraktor-added: the rejection handler raises a journal error and the queued read survives.
  run restartRejectedWriteTest = initWith(RestartWrite).then(recover).then(send(Persist)).then(send(Read))
    .then(reject).then(restart)
    .expect(invariant and state.log[2] == { what: Handled, id: 2 })
}
