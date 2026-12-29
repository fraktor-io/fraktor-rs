// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// Which sequence number `EventSourcedBehavior.lastSequenceNumber` gives to each handler.
//
// A supervisor that resumes stands around the behavior.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehavior.scala:113-129, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:255-262, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:533-666, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:797-1031, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/RequestingRecoveryPermit.scala:51-75, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingSnapshot.scala:71-103, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:85-129, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:138-215, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:294-337
// spec: persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedSequenceNumberSpec.scala:90-174, persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedEventAdapterSpec.scala:51-70, persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedEventAdapterSpec.scala:133-165
// Differences: none.
module event_sourced_behavior_sequence_number_contract {
  // fraktor-added: bound of the journal.
  pure val MAX_SEQ_NR = 4

  // fraktor-added: events of a batch, and the events that a recovery replays before it takes a snapshot.
  pure val BATCH = 2

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:258-908
  type Phase = AwaitingPermit | Loading | Replaying | Handling | Writing | Saving | Stopped

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedSequenceNumberSpec.scala:49-88
  type Handler = OnCommand | OnEvent | ThenRun | OnRecoveryCompleted | OnRecoveryFailed
    | OnSnapshotCompleted | OnSignal

  // `None` where `lastSequenceNumber` throws, because the state is no `WithSeqNrAccessible`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehavior.scala:116-128
  type SeqNr = None | Some(int)

  // fraktor-added: one handler with the sequence number that it read.
  type Reading = { by: Handler, seqNr: SeqNr }

  // fraktor-added: what follows a write that the journal confirms.
  type FollowUp = Done | Snapshot | Release

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:324-330
  type Retention = Disabled | EveryBatch

  // What `fromJournal` makes of a stored event: the event, nothing, or two events.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedEventAdapterSpec.scala:51-70
  type Adapted = Kept | Dropped | Split

  // `adapted` has one entry for each event of the journal and of the open write, and `delivered` counts
  // the stored events that the replay of this actor has delivered.
  // `stateSeqNr` is the number in the state, and `current` the one that the handlers read. `written` is
  // the number of the last event in the write that is open. `readings` belong to the last step.
  // fraktor-added: one record.
  type State = {
    phase: Phase, retention: Retention, followUp: FollowUp, stateSeqNr: int, current: int, written: int,
    stored: int, snapshot: int, held: bool, adapted: List[Adapted], delivered: int, readings: List[Reading],
  }

  // fraktor-added: the input that a replay gives to the actor.
  type Action = Start | Permit | Load | Replay | BreakReplay | Recover | Signal | Read | WriteOne | WriteBatch
    | WriteDropped | WriteSplit | WriteSnapshot | WriteRelease | Hold | ThrowOne | ThrowInBatch | Confirm | Save
    | Restart | RestartRetaining

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:256
  pure val initial: State = {
    phase: AwaitingPermit, retention: Disabled, followUp: Done, stateSeqNr: 0, current: 0, written: 0,
    stored: 0, snapshot: 0, held: false, adapted: [], delivered: 0, readings: [],
  }

  // fraktor-added: a handler that read the number `n`.
  pure def saw(by: Handler, n: int): Reading = { by: by, seqNr: Some(n) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:85-91
  pure def isBeforeTheReplay(s: State): bool = s.phase == AwaitingPermit or s.phase == Loading

  // The command handler reads the number, and then the event handler runs once for each of the `count` events,
  // which are one or a batch. The lists are written out, because a fold is expensive in Apalache.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:616-617
  pure def handled(s: State, count: int): List[Reading] = {
    val first = s.stateSeqNr + 1
    if (count == BATCH) [saw(OnCommand, s.current), saw(OnEvent, first), saw(OnEvent, first + 1)]
    else [saw(OnCommand, s.current), saw(OnEvent, first)]
  }

  // Each event that the adapter makes of a stored event reads the number of the stored one.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:188-192
  pure def withEventsOf(readings: List[Reading], adapted: Adapted, n: int): List[Reading] = match adapted {
    | Kept => readings.append(saw(OnEvent, n))
    | Dropped => readings
    | Split => readings.append(saw(OnEvent, n)).append(saw(OnEvent, n))
  }

  // fraktor-added: how many events the adapter makes of a stored event.
  pure def countOf(adapted: Adapted): int = match adapted {
    | Kept => 1
    | Dropped => 0
    | Split => 2
  }

  // fraktor-added: what the event handler reads while the stored events from `first` to `last` are replayed.
  pure def replayedEvents(adapted: List[Adapted], first: int, last: int): List[Reading] =
    range(1, MAX_SEQ_NR + 1).foldl([], (readings, n) =>
      if (first <= n and n <= last) withEventsOf(readings, adapted[n - 1], n) else readings)

  // fraktor-added: how many events the adapter makes of the stored events from `first` to `last`.
  pure def countReplayed(adapted: List[Adapted], first: int, last: int): int =
    range(1, MAX_SEQ_NR + 1).foldl(0, (sum, n) =>
      if (first <= n and n <= last) sum + countOf(adapted[n - 1]) else sum)

  // `adapted` is the list of the state with the events of this write. The event handler gets the event itself,
  // and the adapter changes it in a later replay.
  // The number moves with each event, and the state keeps its own until the journal confirms the write.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:544-548
  pure def writing(s: State, count: int, followUp: FollowUp, adapted: List[Adapted]): State = {
    ...s, phase: Writing, followUp: followUp, current: s.stateSeqNr + count, written: s.stateSeqNr + count,
    adapted: adapted, readings: handled(s, count),
  }

  // Nothing resets the number, so that the next command reads the one of the event that was refused.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:541-589
  pure def thrown(s: State, count: int): State = {
    ...s, current: s.stateSeqNr + count,
    readings: handled(s, count),
  }

  // Side effects start with a new `HandlingCommands`, which takes the number of the state.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:1009-1010
  pure def handling(s: State): State = { ...s, phase: Handling, followUp: Done, current: s.stateSeqNr }

  // fraktor-added: the journal still has a stored event for the replay that runs.
  pure def hasNextStored(s: State): bool = s.phase == Replaying and s.snapshot + s.delivered < s.stored

  // The number moves inside `handleEvent` only, so a stored event of which the adapter makes nothing
  // leaves the number of the last event that was applied.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:138-194
  pure def replayedOne(s: State): State = {
    val n = s.snapshot + s.delivered + 1
    val adapted = s.adapted[n - 1]
    val seqNr = if (adapted == Dropped) s.stateSeqNr else n
    { ...s, delivered: s.delivered + 1, stateSeqNr: seqNr, current: seqNr, readings: withEventsOf([], adapted, n) }
  }

  // The number moves to the stored event whose adapter throws, before the signal handler runs. The actor stops.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:195-199
  pure def broken(s: State): State = {
    val n = s.snapshot + s.delivered + 1
    {
      ...s, phase: Stopped, delivered: s.delivered + 1, stateSeqNr: n, current: n,
      readings: [saw(OnRecoveryFailed, n)],
    }
  }

  // The recovery replays the events that are left after the snapshot. The journal gives its highest number
  // at the end, also when the last stored events were dropped. With a retention it may take a snapshot before
  // any `HandlingCommands` exists, and `_currentSequenceNumber` still has its first value then.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:308-330
  pure def recovered(s: State): State = {
    val applied = countReplayed(s.adapted, s.snapshot + 1, s.stored)
    val saves = s.retention == EveryBatch and applied >= BATCH
    val rest = replayedEvents(s.adapted, s.snapshot + s.delivered + 1, s.stored)
    {
      ...s, phase: if (saves) Saving else Handling, stateSeqNr: s.stored, current: if (saves) 0 else s.stored,
      delivered: s.stored - s.snapshot, readings: rest.append(saw(OnRecoveryCompleted, s.stored)),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:797-833
  pure def confirmed(s: State): State = {
    val done = { ...s, stateSeqNr: s.written, stored: s.written, readings: [saw(ThenRun, s.written)] }
    match s.followUp {
      | Done => handling(done)
      | Snapshot => { ...done, phase: Saving, readings: [] }
      | Release => {
          val settled = handling(done)
          val released = writing(settled, 1, Done, settled.adapted.append(Kept))
          { ...released, held: false, readings: [saw(ThenRun, s.written)].concat(released.readings) }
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
    { ...initial, retention: retention, stored: s.stored, snapshot: s.snapshot, adapted: s.adapted }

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

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:138-194
  action replay: bool = all { hasNextStored(state), take(Replay, replayedOne(state)) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:195-199
  action breakReplay: bool = all { hasNextStored(state), take(BreakReplay, broken(state)) }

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
  action writeOne: bool = command(1, WriteOne, writing(state, 1, Done, state.adapted.append(Kept)))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:594-657
  action writeBatch: bool = command(BATCH, WriteBatch,
    writing(state, BATCH, Done, state.adapted.append(Kept).append(Kept)))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedEventAdapterSpec.scala:51-60
  action writeDropped: bool = command(1, WriteDropped, writing(state, 1, Done, state.adapted.append(Dropped)))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedEventAdapterSpec.scala:62-70
  action writeSplit: bool = command(1, WriteSplit, writing(state, 1, Done, state.adapted.append(Split)))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedSequenceNumberSpec.scala:156-162
  action writeSnapshot: bool = command(1, WriteSnapshot, writing(state, 1, Snapshot, state.adapted.append(Kept)))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:691-693
  action hold: bool = all {
    not(state.held),
    command(0, Hold, { ...handling(state), held: true, readings: [] }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedSequenceNumberSpec.scala:56-58
  action writeRelease: bool = all {
    state.held,
    command(2, WriteRelease, writing(state, 1, Release, state.adapted.append(Kept))),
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
  action restart: bool = all {
    state.phase == Handling or state.phase == Stopped,
    take(Restart, restarted(state, Disabled)),
  }

  // fraktor-added: the next actor takes a snapshot after a recovery that replays a whole batch.
  action restartRetaining: bool = all {
    state.phase == Handling,
    state.stored >= BATCH,
    state.stored < MAX_SEQ_NR,
    take(RestartRetaining, restarted(state, EveryBatch)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:287-294
  action signal: bool = all { state.phase != Stopped, take(Signal, signaled(state)) }

  // fraktor-added: nothing happens once the journal is full, so that no state is a deadlock.
  action idle: bool = all {
    state.phase == Handling,
    state.stateSeqNr == MAX_SEQ_NR,
    state' = state,
    lastAction' = lastAction,
  }

  // fraktor-added: every input that the phase allows.
  action step: bool = any {
    permit, load, replay, breakReplay, recover, signal, read, writeOne, writeBatch, writeDropped, writeSplit,
    writeSnapshot, hold, writeRelease, throwOne, throwInBatch, confirm, save, restart, restartRetaining, idle,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedSequenceNumberSpec.scala:98-111
  val eventSeesItsNumber: bool = state.phase == Writing and lastAction != Signal implies
    state.readings[state.readings.length() - 1] == saw(OnEvent, state.written)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:616-617
  val batchCountsUp: bool = state.phase == Writing implies state.readings.indices().forall(i =>
    i > 0 and state.readings[i].by == OnEvent and state.readings[i - 1].by == OnEvent
      implies 1.to(MAX_SEQ_NR).exists(n =>
        state.readings[i - 1] == saw(OnEvent, n - 1) and state.readings[i] == saw(OnEvent, n)))

  // Two events in a row have one number only when they come from one stored event, and a gap only where
  // events were dropped.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:188-192
  val replayFollowsTheAdapter: bool = lastAction == Recover or lastAction == Replay implies
    state.readings.indices().forall(i =>
      i > 0 and state.readings[i].by == OnEvent implies 1.to(MAX_SEQ_NR).exists(a => 1.to(MAX_SEQ_NR).exists(b => and {
        state.readings[i - 1] == saw(OnEvent, a),
        state.readings[i] == saw(OnEvent, b),
        a <= b,
        a == b implies state.adapted[a - 1] == Split,
        1.to(MAX_SEQ_NR).forall(n => a < n and n < b implies state.adapted[n - 1] == Dropped),
      })))

  // While the replay runs, the number is the one of the last stored event that was applied, or of the snapshot.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:141-191
  val droppedEventKeepsTheNumber: bool = state.phase == Replaying implies and {
    state.current == state.stateSeqNr,
    state.snapshot <= state.current,
    state.current <= state.snapshot + state.delivered,
    1.to(MAX_SEQ_NR).forall(n => and {
      n == state.current and n != state.snapshot implies state.adapted[n - 1] != Dropped,
      state.current < n and n <= state.snapshot + state.delivered implies state.adapted[n - 1] == Dropped,
    }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:195-198
  val failedReplaySeesTheStoredEvent: bool = state.phase == Stopped implies
    state.readings == [saw(OnRecoveryFailed, state.snapshot + state.delivered)]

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
    or state.phase == Stopped or state.stateSeqNr == state.stored

  // fraktor-added: the joint safety property.
  val invariant: bool = and {
    eventSeesItsNumber, batchCountsUp, settledHandlersSeeTheStoredNumber, throwKeepsTheNumber,
    onlyTheReplayMakesTheNumberReadable, recoverySnapshotSeesNoNumber, stateFollowsTheJournal,
    replayFollowsTheAdapter, droppedEventKeepsTheNumber, failedReplaySeesTheStoredEvent,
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

  // The adapter drops the second stored event and splits the third one.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedEventAdapterSpec.scala:133-165
  run adaptedReplayTest = init.then(recover).then(writeOne).then(confirm).then(writeDropped).then(confirm)
    .then(writeSplit).then(confirm).then(restart).then(load).then(replay).then(signal).then(replay).then(signal)
    .then(replay).then(signal).then(recover).then(read).expect(invariant)

  // fraktor-added: the first and the last stored event are dropped, and the journal still gives its highest number.
  run droppedEndsTest = init.then(recover).then(writeDropped).then(confirm).then(writeOne).then(confirm)
    .then(writeDropped).then(confirm).then(restart).then(load).then(replay).then(signal).then(recover)
    .then(writeOne).then(confirm).expect(invariant)

  // fraktor-added: an adapter that throws moves the number, also after a dropped event.
  run brokenReplayTest = init.then(recover).then(writeOne).then(confirm).then(writeDropped).then(confirm)
    .then(writeDropped).then(confirm).then(restart).then(load).then(replay).then(replay).then(signal)
    .then(breakReplay).then(restart).then(recover).expect(invariant)

  // fraktor-added: only the events that the adapter gives count for the snapshot after a recovery.
  run adaptedRetentionTest = init.then(recover).then(writeDropped).then(confirm).then(writeOne).then(confirm)
    .then(restartRetaining).then(recover).then(read).then(writeSplit).then(confirm).then(restartRetaining)
    .then(recover).then(save).then(read).expect(invariant)
}
