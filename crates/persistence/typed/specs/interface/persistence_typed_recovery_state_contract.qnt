// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// The state is a prefix of the journal [1, 2, 3]. Its length identifies the entire prefix.
// Each step includes the signals delivered before the next mailbox input.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingSnapshot.scala:164-197, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:122-199, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:268-334, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/EventSourcedBehaviorImpl.scala:237-253
// spec: persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehaviorFailureSpec.scala:133-243, persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehaviorRecoverySignalSpec.scala:129-166
// Differences: see docs/pekko-differences/3166-typed-recovery-panic-signal-state.yaml.
// CAUTION (2026-12-27, #3166): Unwinding consumes the Rust handler's owned state. RecoveryFailed
// and subsequent signals see a fresh initial state. If construction panics too, only default
// logging remains available. This model assumes the initial state can be constructed.
module persistence_typed_recovery_state_contract {
  // fraktor-added: one snapshot and two further events suffice to observe a lost update.
  pure val MAX_EVENTS = 3

  // fraktor-added: supervision of a failed replay.
  type Mode = StopDefault | BackoffRestart | OuterResume
  // fraktor-added: externally distinguishable stages.
  type Phase = LoadingSnapshot | Replaying | Ready | BackingOff | ResumedFailed | Stopped
  // fraktor-added: ordered signals emitted by one input, all observing stateVal.
  type Signals = Silent | Note | Completed | FailedThenStopped | FailedThenRestarting | FailedOnly | PostStop
  // fraktor-added: the prefix, permit, and observations after each input.
  type State = { mode: Mode, phase: Phase, snapshotSeq: int, journalLen: int, replayed: int,
    stateVal: int, permitHeld: bool, signals: Signals, restarted: bool, deadLetters: int }
  // fraktor-added: journal responses and actor inputs.
  type Action = Init({ mode: Mode, snapshotSeq: int, journalLen: int }) | LoadSnapshot | ReplayGoodEvent | ReplayPanicEvent | MidRecoverySignal
    | CompleteRecovery | BackoffElapsed | SendCommand | SendPoisonPill

  // fraktor-added: one recovering actor.
  var state: State
  // fraktor-added: input for replay.
  var lastAction: Action

  // fraktor-added: start after the recovery permit is granted.
  pure def initialFor(m: Mode, snap: int, n: int): State = {
    mode: m, phase: LoadingSnapshot, snapshotSeq: snap, journalLen: n, replayed: 0,
    stateVal: 0, permitHeld: true, signals: Silent, restarted: false, deadLetters: 0
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:268-291
  pure def onPanic(s: State): State = {
    ...s, permitHeld: false, stateVal: 0,
    phase: if (s.mode == StopDefault) Stopped else if (s.mode == BackoffRestart) BackingOff else ResumedFailed,
    signals: if (s.mode == StopDefault) FailedThenStopped else if (s.mode == BackoffRestart) FailedThenRestarting else FailedOnly
  }

  // fraktor-added: select a fixed journal and supervision mode.
  action initWith(m: Mode, snap: int, n: int): bool = all { state' = initialFor(m, snap, n), lastAction' = Init({ mode: m, snapshotSeq: snap, journalLen: n }) }
  // fraktor-added: explore every bounded journal including the empty one.
  action init: bool = {
    nondet m = Set(StopDefault, BackoffRestart, OuterResume).oneOf()
    nondet snap = Set(0, 1).oneOf()
    nondet n = 0.to(MAX_EVENTS).oneOf()
    all { snap <= n, initWith(m, snap, n) }
  }
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingSnapshot.scala:164-197
  action loadSnapshot = all {
    state.phase == LoadingSnapshot,
    state' = { ...state, phase: Replaying, replayed: state.snapshotSeq, stateVal: state.snapshotSeq },
    lastAction' = LoadSnapshot
  }
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:138-191
  action replayGood = all {
    state.phase == Replaying, state.replayed < state.journalLen,
    state' = { ...state, replayed: state.replayed + 1, stateVal: state.stateVal + 1, signals: Silent },
    lastAction' = ReplayGoodEvent
  }
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:195-199
  action replayPanic = all {
    state.phase == Replaying, state.replayed < state.journalLen, not(state.restarted),
    state' = onPanic(state), lastAction' = ReplayPanicEvent
  }
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:122-129
  action note = all {
    state.phase == Replaying or state.phase == ResumedFailed,
    state' = { ...state, signals: Note }, lastAction' = MidRecoverySignal
  }
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:294-334
  action complete = all {
    state.phase == Replaying, state.replayed == state.journalLen,
    state' = { ...state, phase: Ready, permitHeld: false, signals: Completed }, lastAction' = CompleteRecovery
  }
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/EventSourcedBehaviorImpl.scala:237-253
  action retry = all {
    state.phase == BackingOff,
    state' = initialFor(state.mode, state.snapshotSeq, state.journalLen).with("restarted", true),
    lastAction' = BackoffElapsed
  }
  // fraktor-added: observe an outer resume with a failed child.
  action send = all {
    state.phase == ResumedFailed,
    state' = { ...state, deadLetters: state.deadLetters + 1, signals: Silent }, lastAction' = SendCommand
  }
  // fraktor-added: explicitly stop the resumed child.
  action poison = all {
    state.phase == ResumedFailed, state' = { ...state, phase: Stopped, signals: PostStop }, lastAction' = SendPoisonPill
  }
  // fraktor-added: completed and stopped runs are terminal.
  action step: bool = any { loadSnapshot, replayGood, replayPanic, note, complete, retry, send, poison }

  // fraktor-added: failure cannot complete recovery, and restart must rebuild the whole prefix.
  val invariant: bool = and {
    state.permitHeld == (state.phase == Replaying or state.phase == LoadingSnapshot),
    (state.phase == Ready) implies (state.replayed == state.journalLen and state.stateVal == state.journalLen),
    (state.phase == Replaying) implies (state.stateVal == state.replayed and state.replayed <= state.journalLen),
    (state.signals == Completed) == (state.phase == Ready),
    (lastAction == SendCommand) implies (state.deadLetters > 0 and state.phase == ResumedFailed),
    (lastAction == ReplayPanicEvent) implies and {
      state.stateVal == 0,
      (state.mode == StopDefault) implies (state.signals == FailedThenStopped and state.phase == Stopped),
      (state.mode == BackoffRestart) implies (state.signals == FailedThenRestarting and state.phase == BackingOff),
      (state.mode == OuterResume) implies (state.signals == FailedOnly and state.phase == ResumedFailed)
    }
  }

  // fraktor-added: replay from the beginning.
  run happyPathMultiEventReplayTest = initWith(StopDefault, 0, 3).then(loadSnapshot)
    .then(replayGood).then(replayGood).then(replayGood).then(complete).expect(state.stateVal == 3 and invariant)
  // fraktor-added: replay only the suffix.
  run snapshotPlusEventsReplayTest = initWith(StopDefault, 1, 3).then(loadSnapshot)
    .then(replayGood).then(replayGood).then(complete).expect(state.stateVal == 3 and invariant)
  // fraktor-added: a watched actor stops between events.
  run midRecoverySignalThenReplayTest = initWith(StopDefault, 0, 2).then(loadSnapshot)
    .then(replayGood).then(note).then(replayGood).then(complete).expect(state.stateVal == 2 and invariant)
  // fraktor-added: fail after one successful event.
  run panicOnSecondEventStopsWithSignalsTest = initWith(StopDefault, 0, 2).then(loadSnapshot)
    .then(replayGood).then(replayPanic).expect(state.phase == Stopped and invariant)
  // fraktor-added: retry from a clean incarnation.
  run panicWithBackoffRestartRecoversCleanlyTest = initWith(BackoffRestart, 0, 2).then(loadSnapshot)
    .then(replayGood).then(replayPanic).then(retry).then(loadSnapshot).then(replayGood).then(replayGood)
    .then(complete).expect(state.phase == Ready and invariant)
  // fraktor-added: a resumed failure discards commands but still handles signals.
  run panicUnderOuterResumeDiscardsAndStopsOnPoisonPillTest = initWith(OuterResume, 0, 2).then(loadSnapshot)
    .then(replayGood).then(replayPanic).then(send).then(note).then(poison).expect(state.phase == Stopped and invariant)
}
