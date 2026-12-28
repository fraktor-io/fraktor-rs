// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// Retention of events and snapshots, and the mode in which an effector persists.
// Each transition records the inputs and outcome of one judgment.
//
// `PersistenceMode` is an addition of fraktor (#886). An event-sourced behavior of
// Pekko always writes its journal, which is the mode `Persisted`.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/RetentionCriteriaImpl.scala:33-45, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:324-329, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:925-943
// spec: persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehaviorRetentionSpec.scala:309-361, persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehaviorRetentionSpec.scala:584-626
// Differences: none.
module persistence_typed_domain_judgments_contract {
  // fraktor-added: events per retained batch.
  pure val RETENTION_EVENTS = 3

  // fraktor-added: number of retained batches.
  pure val RETENTION_KEEP = 2

  // fraktor-added: optional sequence number, the end of a deletion.
  type MaybeInt = NoneInt | SomeInt(int)

  // fraktor-added: validation outcome for the retention configuration.
  type Decision = Unchecked | Accepted | Rejected

  // fraktor-added: where an effector writes its events and state.
  type Mode = Persisted | Ephemeral | Deferred

  // fraktor-added: observable state across the pure judgments.
  type State = {
    configEvents: int,
    configKeep: int,
    configVerdict: Decision,
    deleteChecked: bool,
    deleteEnabled: bool,
    deleteSnapSeq: int,
    deleteEventsTo: MaybeInt,
    recoveryChecked: bool,
    recoveryEvents: int,
    recoveryReplayed: int,
    recoverySnapshot: bool,
    mode: Mode,
    writesJournal: bool,
    retainsWrites: bool,
  }

  // fraktor-added: records each action and its arguments for quint-connect replay.
  type Action =
    | Init
    | ConfigureRetention({ events: int, keep: int, deleteEvents: bool })
    | EvaluateRetentionDeletion({ snapSeq: int, onlyOne: bool, deleteEvents: bool })
    | CompleteRecovery({ events: int, replayed: int })
    | ChooseMode({ mode: Mode })

  // fraktor-added: the single state record variable.
  var state: State

  // fraktor-added: names the step and its parameters for replay.
  var lastAction: Action

  // fraktor-added: initial state before any judgment, in the mode that Pekko has.
  pure val initial: State = {
    configEvents: 0,
    configKeep: 0,
    configVerdict: Unchecked,
    deleteChecked: false,
    deleteEnabled: false,
    deleteSnapSeq: 0,
    deleteEventsTo: NoneInt,
    recoveryChecked: false,
    recoveryEvents: 0,
    recoveryReplayed: 0,
    recoverySnapshot: false,
    mode: Persisted,
    writesJournal: true,
    retainsWrites: true,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:925-943
  pure def retentionDeleteUpper(snapSeq: int, onlyOne: bool, deleteEvents: bool): MaybeInt =
    if (not(deleteEvents)) NoneInt
    else if (onlyOne) SomeInt(snapSeq)
    else {
      val kept = RETENTION_KEEP * RETENTION_EVENTS
      SomeInt(if (snapSeq > kept) snapSeq - kept else 0)
    }

  // fraktor-added: a caller can build a batch of 0 events with the public variant `SnapshotEvery`, although Pekko refuses it. It saves nothing.
  pure def hasBatch(events: int): bool = events != 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:325
  pure def snapshotDue(events: int, replayed: int): bool = hasBatch(events) and events <= replayed

  // fraktor-added: only `Persisted` appends to the journal plugin.
  pure def writes(mode: Mode): bool = mode == Persisted

  // fraktor-added: only `Deferred` leaves nothing for a recovery.
  pure def retains(mode: Mode): bool = mode != Deferred

  // fraktor-added: initializes the judgment state.
  action init: bool = all {
    state' = initial,
    lastAction' = Init,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/RetentionCriteriaImpl.scala:33-34
  action configureRetention(events: int, keep: int, deleteEvents: bool): bool = {
    val verdict = if (events == 0 or keep == 0) Rejected else Accepted
    all {
      state' = { ...state, configEvents: events, configKeep: keep, configVerdict: verdict },
      lastAction' = ConfigureRetention({ events: events, keep: keep, deleteEvents: deleteEvents }),
    }
  }

  // fraktor-added: nondeterministic wrapper for configureRetention in step.
  action stepRetentionConfig: bool = {
    nondet events = Set(0, RETENTION_EVENTS).oneOf()
    nondet keep = Set(0, RETENTION_KEEP).oneOf()
    nondet deleteEvents = Set(false, true).oneOf()
    configureRetention(events, keep, deleteEvents)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:925-943
  action evaluateRetentionDeletion(snapSeq: int, onlyOne: bool, deleteEvents: bool): bool = all {
    state' = {
      ...state,
      deleteChecked: true,
      deleteEnabled: deleteEvents,
      deleteSnapSeq: snapSeq,
      deleteEventsTo: retentionDeleteUpper(snapSeq, onlyOne, deleteEvents),
    },
    lastAction' = EvaluateRetentionDeletion({ snapSeq: snapSeq, onlyOne: onlyOne, deleteEvents: deleteEvents }),
  }

  // fraktor-added: nondeterministic wrapper for evaluateRetentionDeletion in step.
  action stepRetentionDeletion: bool = {
    nondet snapSeq = Set(5, 12).oneOf()
    nondet onlyOne = Set(false, true).oneOf()
    nondet deleteEvents = Set(false, true).oneOf()
    evaluateRetentionDeletion(snapSeq, onlyOne, deleteEvents)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:324-329
  action completeRecovery(events: int, replayed: int): bool = all {
    state' = {
      ...state,
      recoveryChecked: true,
      recoveryEvents: events,
      recoveryReplayed: replayed,
      recoverySnapshot: snapshotDue(events, replayed),
    },
    lastAction' = CompleteRecovery({ events: events, replayed: replayed }),
  }

  // fraktor-added: nondeterministic wrapper for completeRecovery in step.
  action stepRecovery: bool = {
    nondet events = Set(0, RETENTION_EVENTS).oneOf()
    nondet replayed = Set(0, 2, RETENTION_EVENTS, 4).oneOf()
    completeRecovery(events, replayed)
  }

  // fraktor-added: an effector is configured with a mode.
  action chooseMode(mode: Mode): bool = all {
    state' = { ...state, mode: mode, writesJournal: writes(mode), retainsWrites: retains(mode) },
    lastAction' = ChooseMode({ mode: mode }),
  }

  // fraktor-added: nondeterministic wrapper for chooseMode in step.
  action stepMode: bool = {
    nondet mode = Set(Persisted, Ephemeral, Deferred).oneOf()
    chooseMode(mode)
  }

  // fraktor-added: next-state relation covering the pure judgments.
  action step: bool = any {
    stepRetentionConfig,
    stepRetentionDeletion,
    stepRecovery,
    stepMode,
  }

  // fraktor-added: negative control that accepts zero retention counts.
  action mutantRetentionAcceptsZero(events: int, keep: int, deleteEvents: bool): bool = all {
    state' = { ...state, configEvents: events, configKeep: keep, configVerdict: Accepted },
    lastAction' = ConfigureRetention({ events: events, keep: keep, deleteEvents: deleteEvents }),
  }

  // fraktor-added: negative control that deletes one event beyond the saved snapshot.
  action mutantRetentionDeletesBeyondSnapshot(snapSeq: int, onlyOne: bool): bool = all {
    state' = {
      ...state,
      deleteChecked: true,
      deleteEnabled: true,
      deleteSnapSeq: snapSeq,
      deleteEventsTo: SomeInt(snapSeq + 1),
    },
    lastAction' = EvaluateRetentionDeletion({ snapSeq: snapSeq, onlyOne: onlyOne, deleteEvents: true }),
  }

  // fraktor-added: negative control that deletes events even when event deletion is off.
  action mutantRetentionDeletesWhenOff(snapSeq: int): bool = all {
    state' = {
      ...state,
      deleteChecked: true,
      deleteEnabled: false,
      deleteSnapSeq: snapSeq,
      deleteEventsTo: retentionDeleteUpper(snapSeq, false, true),
    },
    lastAction' = EvaluateRetentionDeletion({ snapSeq: snapSeq, onlyOne: false, deleteEvents: false }),
  }

  // fraktor-added: negative control that saves a snapshot after every recovery.
  action mutantRecoveryAlwaysSnapshots(replayed: int): bool = all {
    state' = {
      ...state,
      recoveryChecked: true,
      recoveryEvents: RETENTION_EVENTS,
      recoveryReplayed: replayed,
      recoverySnapshot: true,
    },
    lastAction' = CompleteRecovery({ events: RETENTION_EVENTS, replayed: replayed }),
  }

  // fraktor-added: negative control that compares the counts only, so a batch of 0 events is always full.
  action mutantRecoveryCountsZeroBatch(replayed: int): bool = all {
    state' = {
      ...state,
      recoveryChecked: true,
      recoveryEvents: 0,
      recoveryReplayed: replayed,
      recoverySnapshot: 0 <= replayed,
    },
    lastAction' = CompleteRecovery({ events: 0, replayed: replayed }),
  }

  // fraktor-added: negative control that keeps the writes of `Deferred`.
  action mutantDeferredRetains: bool = all {
    state' = { ...state, mode: Deferred, writesJournal: false, retainsWrites: true },
    lastAction' = ChooseMode({ mode: Deferred }),
  }

  // fraktor-added: negative control that writes the journal for `Ephemeral`.
  action mutantEphemeralWritesJournal: bool = all {
    state' = { ...state, mode: Ephemeral, writesJournal: true, retainsWrites: true },
    lastAction' = ChooseMode({ mode: Ephemeral }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/RetentionCriteriaImpl.scala:33-34
  val retentionRejectsZeroCounts: bool =
    state.configVerdict != Unchecked implies
      ((state.configEvents == 0 or state.configKeep == 0) iff state.configVerdict == Rejected)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:925-935
  val retentionDeletesNeverBeyondSnapshot: bool =
    state.deleteChecked implies
      match state.deleteEventsTo {
        | NoneInt => true
        | SomeInt(upper) => upper <= state.deleteSnapSeq
      }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:936-943
  val retentionDeletesOnlyWhenEnabled: bool =
    (state.deleteChecked and not(state.deleteEnabled)) implies state.deleteEventsTo == NoneInt

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehaviorRetentionSpec.scala:584-626
  val recoverySnapshotsOnlyFullBatch: bool =
    (state.recoveryChecked and state.recoveryEvents > 0) implies
      (state.recoverySnapshot iff not(state.recoveryReplayed < state.recoveryEvents))

  // fraktor-added: a batch of 0 events never saves a snapshot after a recovery.
  val recoveryOfZeroBatchSavesNothing: bool =
    (state.recoveryChecked and state.recoveryEvents == 0) implies not(state.recoverySnapshot)

  // fraktor-added: what a mode writes and keeps, as #886 defines the three modes.
  val modeDecidesWhatIsKept: bool = and {
    state.writesJournal iff state.mode == Persisted,
    state.retainsWrites iff (state.mode == Persisted or state.mode == Ephemeral),
  }

  // fraktor-added: conjunction of the judgment invariants.
  val invariant: bool = and {
    retentionRejectsZeroCounts,
    retentionDeletesNeverBeyondSnapshot,
    retentionDeletesOnlyWhenEnabled,
    recoverySnapshotsOnlyFullBatch,
    recoveryOfZeroBatchSavesNothing,
    modeDecidesWhatIsKept,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/RetentionCriteriaImpl.scala:33-34
  run retentionZeroRejectedTest =
    init
      .then(configureRetention(0, 2, false)).expect(invariant and state.configVerdict == Rejected)
      .then(configureRetention(3, 0, true)).expect(invariant and state.configVerdict == Rejected)
      .then(configureRetention(3, 2, true)).expect(invariant and state.configVerdict == Accepted)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:925-943
  run retentionDeletionTest =
    init
      .then(evaluateRetentionDeletion(12, false, false)).expect(invariant and state.deleteEventsTo == NoneInt)
      .then(evaluateRetentionDeletion(12, false, true)).expect(invariant and state.deleteEventsTo == SomeInt(6))
      .then(evaluateRetentionDeletion(12, true, true)).expect(invariant and state.deleteEventsTo == SomeInt(12))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehaviorRetentionSpec.scala:584-626
  run snapshotAfterRecoveryTest =
    init
      .then(completeRecovery(3, 0)).expect(invariant and not(state.recoverySnapshot))
      .then(completeRecovery(3, 2)).expect(invariant and not(state.recoverySnapshot))
      .then(completeRecovery(3, 3)).expect(invariant and state.recoverySnapshot)
      .then(completeRecovery(3, 4)).expect(invariant and state.recoverySnapshot)

  // fraktor-added: a batch of 0 events saves no snapshot, whether the recovery replayed events or not.
  run zeroBatchRecoveryTest =
    init
      .then(completeRecovery(0, 0)).expect(invariant and not(state.recoverySnapshot))
      .then(completeRecovery(3, 3)).expect(invariant and state.recoverySnapshot)
      .then(completeRecovery(0, 3)).expect(invariant and not(state.recoverySnapshot))

  // fraktor-added: the three modes, from the one that keeps most to the one that keeps nothing.
  run persistenceModesTest =
    init
      .then(chooseMode(Persisted)).expect(invariant and state.writesJournal and state.retainsWrites)
      .then(chooseMode(Ephemeral)).expect(invariant and not(state.writesJournal) and state.retainsWrites)
      .then(chooseMode(Deferred)).expect(invariant and not(state.writesJournal) and not(state.retainsWrites))

  // fraktor-added: negative control run violating retentionRejectsZeroCounts.
  run mutantRetentionAcceptsZeroTest =
    init
      .then(configureRetention(3, 2, true)).expect(invariant and state.configVerdict == Accepted)
      .then(mutantRetentionAcceptsZero(0, 2, false)).expect(not(retentionRejectsZeroCounts) and not(invariant))

  // fraktor-added: negative control run violating retentionDeletesNeverBeyondSnapshot.
  run mutantRetentionDeletesBeyondSnapshotTest =
    init
      .then(evaluateRetentionDeletion(12, false, true)).expect(invariant and state.deleteEventsTo == SomeInt(6))
      .then(mutantRetentionDeletesBeyondSnapshot(12, true)).expect(not(retentionDeletesNeverBeyondSnapshot) and not(invariant))

  // fraktor-added: negative control run violating retentionDeletesOnlyWhenEnabled.
  run mutantRetentionDeletesWhenOffTest =
    init
      .then(evaluateRetentionDeletion(12, false, false)).expect(invariant and state.deleteEventsTo == NoneInt)
      .then(mutantRetentionDeletesWhenOff(12)).expect(not(retentionDeletesOnlyWhenEnabled) and not(invariant))

  // fraktor-added: negative control run violating recoverySnapshotsOnlyFullBatch.
  run mutantRecoveryAlwaysSnapshotsTest =
    init
      .then(completeRecovery(3, 3)).expect(invariant and state.recoverySnapshot)
      .then(mutantRecoveryAlwaysSnapshots(2)).expect(not(recoverySnapshotsOnlyFullBatch) and not(invariant))

  // fraktor-added: negative control run violating recoveryOfZeroBatchSavesNothing.
  run mutantRecoveryCountsZeroBatchTest =
    init
      .then(completeRecovery(0, 3)).expect(invariant and not(state.recoverySnapshot))
      .then(mutantRecoveryCountsZeroBatch(3)).expect(not(recoveryOfZeroBatchSavesNothing) and not(invariant))

  // fraktor-added: negative control run violating modeDecidesWhatIsKept.
  run mutantDeferredRetainsTest =
    init
      .then(chooseMode(Ephemeral)).expect(invariant and state.retainsWrites)
      .then(mutantDeferredRetains).expect(not(modeDecidesWhatIsKept) and not(invariant))

  // fraktor-added: negative control run violating modeDecidesWhatIsKept.
  run mutantEphemeralWritesJournalTest =
    init
      .then(chooseMode(Persisted)).expect(invariant and state.writesJournal)
      .then(mutantEphemeralWritesJournal).expect(not(modeDecidesWhatIsKept) and not(invariant))
}
