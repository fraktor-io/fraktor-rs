// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// Which sequence number `EventSourcedBehavior.lastSequenceNumber` gives to each handler.
//
// A supervisor that resumes stands around the behavior.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehavior.scala:113-129, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:255-262, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:533-666, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:797-1031, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/RequestingRecoveryPermit.scala:51-75, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingSnapshot.scala:71-103, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:85-129, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:145-215, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:294-337
// spec: persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedSequenceNumberSpec.scala:90-174
// Differences: none.
module event_sourced_behavior_sequence_number_contract {
  // fraktor-added: bound of the journal.
  pure val MAX_SEQ_NR = 4

  // fraktor-added: events of a batch, and the events that a recovery replays before it takes a snapshot.
  pure val BATCH = 2

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:258-908
  type Phase = AwaitingPermit | Loading | Replaying | Handling | Writing | Saving

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedSequenceNumberSpec.scala:49-88
  type Handler = OnCommand | OnEvent | ThenRun | OnRecoveryCompleted | OnSnapshotCompleted | OnSignal

  // `None` where `lastSequenceNumber` throws, because the state is no `WithSeqNrAccessible`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehavior.scala:116-128
  type SeqNr = None | Some(int)

  // fraktor-added: one handler with the sequence number that it read.
  type Reading = { by: Handler, seqNr: SeqNr }

  // fraktor-added: what follows a write that the journal confirms.
  type FollowUp = Done | Snapshot | Release

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:324-330
  type Retention = Disabled | EveryBatch

  // `stateSeqNr` is the number in the state, and `current` the one that the handlers read. `written` is
  // the number of the last event in the write that is open. `readings` belong to the last step.
  // fraktor-added: one record.
  type State = {
    phase: Phase, retention: Retention, followUp: FollowUp, stateSeqNr: int, current: int, written: int,
    stored: int, snapshot: int, held: bool, readings: List[Reading],
  }

  // fraktor-added: the input that a replay gives to the actor.
  type Action = Start | Permit | Load | Recover | Signal | Read | WriteOne | WriteBatch | WriteSnapshot
    | WriteRelease | Hold | ThrowOne | ThrowInBatch | Confirm | Save | Restart | RestartRetaining

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:256
  pure val initial: State = {
    phase: AwaitingPermit, retention: Disabled, followUp: Done, stateSeqNr: 0, current: 0, written: 0,
    stored: 0, snapshot: 0, held: false, readings: [],
  }

  // fraktor-added: a handler that read the number `n`.
  pure def saw(by: Handler, n: int): Reading = { by: by, seqNr: Some(n) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:85-91
  pure def isBeforeTheReplay(s: State): bool = s.phase == AwaitingPermit or s.phase == Loading

  // fraktor-added: the event handler runs once for each event from `first` to `last`.
  pure def onEvents(first: int, last: int): List[Reading] = range(1, MAX_SEQ_NR + 1).foldl([], (readings, n) =>
    if (first <= n and n <= last) readings.append(saw(OnEvent, n)) else readings)

  // The number moves with each event, and the state keeps its own until the journal confirms the write.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:544-548
  pure def writing(s: State, count: int, followUp: FollowUp): State = {
    ...s, phase: Writing, followUp: followUp, current: s.stateSeqNr + count, written: s.stateSeqNr + count,
    readings: [saw(OnCommand, s.current)].concat(onEvents(s.stateSeqNr + 1, s.stateSeqNr + count)),
  }

  // Nothing resets the number, so that the next command reads the one of the event that was refused.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:541-589
  pure def thrown(s: State, count: int): State = {
    ...s, current: s.stateSeqNr + count,
    readings: [saw(OnCommand, s.current)].concat(onEvents(s.stateSeqNr + 1, s.stateSeqNr + count)),
  }

  // Side effects start with a new `HandlingCommands`, which takes the number of the state.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:1009-1010
  pure def handling(s: State): State = { ...s, phase: Handling, followUp: Done, current: s.stateSeqNr }

  // The recovery replays the events after the snapshot. With a retention it may take a snapshot before
  // any `HandlingCommands` exists, and `_currentSequenceNumber` still has its first value then.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:308-330
  pure def recovered(s: State): State = {
    val saves = s.retention == EveryBatch and s.stored - s.snapshot >= BATCH
    {
      ...s, phase: if (saves) Saving else Handling, stateSeqNr: s.stored, current: if (saves) 0 else s.stored,
      readings: onEvents(s.snapshot + 1, s.stored).append(saw(OnRecoveryCompleted, s.stored)),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:797-833
  pure def confirmed(s: State): State = {
    val done = { ...s, stateSeqNr: s.written, stored: s.written, readings: [saw(ThenRun, s.written)] }
    match s.followUp {
      | Done => handling(done)
      | Snapshot => { ...done, phase: Saving, readings: [] }
      | Release => {
          val released = writing(handling(done), 1, Done)
          { ...released, held: false, readings: done.readings.concat(released.readings) }
        }
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:958-981
  pure def saved(s: State): State = {
    val signal = [saw(OnSnapshotCompleted, s.current)]
    val effects = if (s.followUp == Snapshot) [saw(ThenRun, s.stateSeqNr)] else []
    handling({ ...s, snapshot: s.stateSeqNr, readings: signal.concat(effects) })
  }

  // The replay starts with the number of the snapshot, or with 0 when there is none.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingSnapshot.scala:163-209
  pure def replaying(s: State): State =
    { ...s, phase: Replaying, stateSeqNr: s.snapshot, current: s.snapshot, readings: [] }

  // Each phase gives its signals to the signal handler.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehavior.scala:116-128
  pure def signaled(s: State): State =
    { ...s, readings: [{ by: OnSignal, seqNr: if (isBeforeTheReplay(s)) None else Some(s.current) }] }

  // fraktor-added: another actor with the same persistence ID.
  pure def restarted(s: State, retention: Retention): State =
    { ...initial, retention: retention, stored: s.stored, snapshot: s.snapshot }

  // fraktor-added: sets the label and the state of the next step.
  action take(a: Action, s: State): bool = all { lastAction' = a, state' = s }

  // With a retention the journal stays below the next event that asks for a snapshot.
  // fraktor-added: a command arrives for which the journal has room for `count` more events.
  action command(count: int, a: Action, s: State): bool = all {
    state.phase == Handling,
    state.stateSeqNr + count <= (if (state.retention == Disabled) MAX_SEQ_NR else MAX_SEQ_NR - 1),
    take(a, s),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedSequenceNumberSpec.scala:93-94
  action init: bool = take(Start, initial)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/RequestingRecoveryPermit.scala:54-57
  action permit: bool = all { state.phase == AwaitingPermit, take(Permit, { ...state, phase: Loading, readings: [] }) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingSnapshot.scala:163-209
  action load: bool = all { isBeforeTheReplay(state), take(Load, replaying(state)) }

  // The step from an earlier phase also gives the permit and the snapshot that are still missing.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:204-208
  action recover: bool = all {
    isBeforeTheReplay(state) or state.phase == Replaying,
    take(Recover, recovered(state)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:685-686
  action read: bool = command(0, Read, {
    ...handling(state),
    readings: [saw(OnCommand, state.current), saw(ThenRun, state.stateSeqNr)],
  })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:533-589
  action writeOne: bool = command(1, WriteOne, writing(state, 1, Done))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:594-657
  action writeBatch: bool = command(BATCH, WriteBatch, writing(state, BATCH, Done))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedSequenceNumberSpec.scala:156-162
  action writeSnapshot: bool = command(1, WriteSnapshot, writing(state, 1, Snapshot))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:691-693
  action hold: bool = all {
    not(state.held),
    command(0, Hold, { ...handling(state), held: true, readings: [] }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedSequenceNumberSpec.scala:56-58
  action writeRelease: bool = all {
    state.held,
    command(2, WriteRelease, writing(state, 1, Release)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:541-548
  action throwOne: bool = command(1, ThrowOne, thrown(state, 1))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:616-634
  action throwInBatch: bool = command(2, ThrowInBatch, thrown(state, 2))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:836-839
  action confirm: bool = all { state.phase == Writing, take(Confirm, confirmed(state)) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:972-976
  action save: bool = all { state.phase == Saving, take(Save, saved(state)) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedSequenceNumberSpec.scala:113-117
  action restart: bool = all { state.phase == Handling, take(Restart, restarted(state, Disabled)) }

  // fraktor-added: the next actor takes a snapshot after a recovery that replays a whole batch.
  action restartRetaining: bool = all {
    state.phase == Handling,
    state.stored >= BATCH,
    state.stored < MAX_SEQ_NR,
    take(RestartRetaining, restarted(state, EveryBatch)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:287-294
  action signal: bool = take(Signal, signaled(state))

  // fraktor-added: nothing happens once the journal is full, so that no state is a deadlock.
  action idle: bool = all {
    state.phase == Handling,
    state.stateSeqNr == MAX_SEQ_NR,
    state' = state,
    lastAction' = lastAction,
  }

  // fraktor-added: every input that the phase allows.
  action step: bool = any {
    permit, load, recover, signal, read, writeOne, writeBatch, writeSnapshot, hold, writeRelease, throwOne,
    throwInBatch, confirm, save, restart, restartRetaining, idle,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedSequenceNumberSpec.scala:98-111
  val eventSeesItsNumber: bool = state.phase == Writing and lastAction != Signal implies
    state.readings[state.readings.length() - 1] == saw(OnEvent, state.written)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:616-617
  val batchCountsUp: bool = state.readings.indices().forall(i =>
    i > 0 and state.readings[i].by == OnEvent and state.readings[i - 1].by == OnEvent
      implies 1.to(MAX_SEQ_NR).exists(n =>
        state.readings[i - 1] == saw(OnEvent, n - 1) and state.readings[i] == saw(OnEvent, n)))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedSequenceNumberSpec.scala:93-123
  val settledHandlersSeeTheStoredNumber: bool = state.readings.indices().forall(i =>
    state.readings[i].by == ThenRun or state.readings[i].by == OnRecoveryCompleted
      implies state.readings[i].seqNr == Some(state.stored))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehavior.scala:116-128
  val onlyTheReplayMakesTheNumberReadable: bool = state.readings.indices().forall(i =>
    state.readings[i].seqNr == None iff isBeforeTheReplay(state))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:541-589
  val throwKeepsTheNumber: bool = and {
    lastAction == ThrowOne implies state.current == state.stateSeqNr + 1,
    lastAction == ThrowInBatch implies state.current == state.stateSeqNr + 2,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:324-327
  val recoverySnapshotSeesNoNumber: bool = state.phase == Saving and state.followUp == Done implies state.current == 0

  // fraktor-added: a refused event leaves no gap in the journal.
  val stateFollowsTheJournal: bool = isBeforeTheReplay(state) or state.phase == Replaying
    or state.stateSeqNr == state.stored

  // fraktor-added: the joint safety property.
  val invariant: bool = and {
    eventSeesItsNumber, batchCountsUp, settledHandlersSeeTheStoredNumber, throwKeepsTheNumber,
    onlyTheReplayMakesTheNumberReadable, recoverySnapshotSeesNoNumber, stateFollowsTheJournal,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedSequenceNumberSpec.scala:92-128
  run handlersTest = init.then(recover).then(writeOne).then(confirm).then(writeBatch).then(confirm).then(restart)
    .then(recover).then(writeOne).then(confirm).expect(invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedSequenceNumberSpec.scala:130-157
  run unstashTest = init.then(recover).then(writeOne).then(confirm).then(hold).then(writeRelease).then(confirm)
    .then(confirm).then(read).expect(invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedSequenceNumberSpec.scala:159-174
  run snapshotTest = init.then(recover).then(writeOne).then(confirm).then(writeSnapshot).then(confirm).then(save)
    .then(writeOne).then(confirm).then(restart).then(recover).expect(invariant)

  // fraktor-added: an event handler that throws moves the number until the next side effects run.
  run throwTest = init.then(recover).then(throwOne).then(read).then(throwInBatch).then(writeOne).then(confirm)
    .then(throwInBatch).then(hold).then(read).then(restart).then(recover).expect(invariant)

  // fraktor-added: the signal of a snapshot that a recovery takes comes before the first command.
  run recoverySnapshotTest = init.then(recover).then(writeBatch).then(confirm).then(restartRetaining).then(recover)
    .then(save).then(read).expect(invariant)

  // fraktor-added: an empty journal has the number 0 as soon as the replay starts, and none before.
  run signalTest = init.then(signal).then(permit).then(signal).then(load).then(signal).then(recover).then(signal)
    .then(throwOne).then(signal).then(read).expect(invariant)

  // fraktor-added: a signal reads the number of an open write and of the snapshot that the replay starts from.
  run snapshotSignalTest = init.then(recover).then(writeSnapshot).then(signal).then(confirm).then(signal).then(save)
    .then(writeOne).then(confirm).then(restart).then(signal).then(load).then(signal).then(recover).expect(invariant)
}
