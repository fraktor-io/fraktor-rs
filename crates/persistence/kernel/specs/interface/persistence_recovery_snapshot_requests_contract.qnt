// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What a persistent actor may ask of its snapshot store from receiveRecover (#3695): saveSnapshot,
// deleteSnapshot and deleteSnapshots reach the store at once, at every event of the recovery, and the
// actor gets each reply as a command after the recovery.
//
// The journal leads the recovery event by event, and each of its responses lets receiveRecover ask for
// one thing. The store answers its oldest request when a step says so, during the recovery or after it.
// It accepts every request: persistence_snapshot_store_contract.qnt has the failures of a store, and
// persistence_snapshot_recovery_contract.qnt the snapshot that a recovery starts from. The deletions of
// events are in persistence_classic_eventsourced_contract.qnt.
//
// The Pekko specs save and delete from receiveCommand only. SnapshotSpec sends the deletion to an actor
// that still recovers, so it has the order of a stashed message, and the rest cites the implementation.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: persistence/src/main/scala/org/apache/pekko/persistence/Snapshotter.scala:51-75, persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:137-140, persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:773-843, persistence/src/main/scala/org/apache/pekko/persistence/snapshot/SnapshotStore.scala:65-126
// spec: persistence/src/test/scala/org/apache/pekko/persistence/SnapshotSpec.scala:206-277
// Differences: none.
module persistence_recovery_snapshot_requests_contract {
  // fraktor-added: the events of the journal, so that the replay may end before the last one.
  pure val EVENTS = 2

  // fraktor-added: the numbers that a deletion names, one of them above every event of the journal.
  pure val NUMBERS = Set(1, 2, 3)

  // fraktor-added: everything that receiveRecover may ask for.
  pure val ASKS: Set[Ask] =
    Set(Nothing, SaveNow).union(NUMBERS.map(n => DeleteOne(n))).union(NUMBERS.map(n => DeleteMany(n)))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Snapshotter.scala:51-75
  // What receiveRecover calls. `DeleteMany` has the number as the upper bound of its criteria.
  type Ask = Nothing | SaveNow | DeleteOne(int) | DeleteMany(int)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/snapshot/SnapshotStore.scala:65-126
  // What the store gets. A reply names the request that it answers.
  type Request = SaveAt(int) | DeleteAt(int) | DeleteUpTo(int)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:756-845
  type Mode = Recovering | ProcessingCommands

  // fraktor-added: what a replay compares. `requests` has what reached the store, and `replies` what
  // receiveCommand got.
  type Observed = { mode: Mode, lastSequenceNr: int, requests: List[Request], replies: List[Request] }

  // fraktor-added: one record. `asks` has what receiveRecover called, `open` the requests that the store
  // has not answered, and `stash` the replies that wait for the end of the recovery.
  type State = { observed: Observed, asks: List[Ask], open: List[Request], stash: List[Request] }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Init
    | ReplayEvent({ ask: Ask })
    | EndReplay({ ask: Ask })
    | Answer
    | Rest

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:671-692
  // The actor had no snapshot to start from, and waits for the first event.
  pure val initial: State = {
    observed: { mode: Recovering, lastSequenceNr: 0, requests: [], replies: [] },
    asks: [],
    open: [],
    stash: [],
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Snapshotter.scala:51-75
  // None of the three looks at a running recovery. A snapshot gets the last number, and a deletion is
  // not compared with it, unlike one of events.
  pure def requested(ask: Ask, last: int): List[Request] = match ask {
    | Nothing => []
    | SaveNow => [SaveAt(last)]
    | DeleteOne(n) => [DeleteAt(n)]
    | DeleteMany(n) => [DeleteUpTo(n)]
  }

  // fraktor-added: receiveRecover asks for `ask` while the last number is `last`.
  pure def asking(s: State, ask: Ask, last: int): State = {
    val requests = requested(ask, last)
    {
      ...s,
      observed: { ...s.observed, lastSequenceNr: last, requests: s.observed.requests.concat(requests) },
      asks: if (ask == Nothing) s.asks else s.asks.append(ask),
      open: s.open.concat(requests),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:773-777
  // The actor takes over the number of the event before receiveRecover gets it.
  pure def replayed(s: State, ask: Ask): State = asking(s, ask, s.observed.lastSequenceNr + 1)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:788-804
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:834-843
  // The actor takes over the highest number of the journal, however far the replay went. RecoveryCompleted
  // comes next, and then the stash returns.
  pure def completed(s: State, ask: Ask): State = {
    val asked = asking(s, ask, EVENTS)
    {
      ...asked,
      observed: { ...asked.observed, mode: ProcessingCommands, replies: s.observed.replies.concat(s.stash) },
      stash: [],
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:822-823
  // The store sends its reply to the actor, which stashes it while it recovers.
  pure def answered(s: State): State = {
    val reply = s.open.head()
    val rest = { ...s, open: s.open.tail() }
    if (s.observed.mode == Recovering) { ...rest, stash: s.stash.append(reply) }
    else { ...rest, observed: { ...s.observed, replies: s.observed.replies.append(reply) } }
  }

  // fraktor-added: the journal has not handed over an event yet.
  action init: bool = all {
    state' = initial,
    lastAction' = Init,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:773-777
  // The journal hands over the next event.
  action replayEvent(ask: Ask): bool = all {
    state.observed.mode == Recovering,
    state.observed.lastSequenceNr < EVENTS,
    state' = replayed(state, ask),
    lastAction' = ReplayEvent({ ask: ask }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:788-804
  // The journal ends the replay, also before its last event.
  action endReplay(ask: Ask): bool = all {
    state.observed.mode == Recovering,
    state' = completed(state, ask),
    lastAction' = EndReplay({ ask: ask }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/snapshot/SnapshotStore.scala:65-126
  // The store accepts its oldest request.
  action answer: bool = all {
    state.open != [],
    state' = answered(state),
    lastAction' = Answer,
  }

  // fraktor-added: nothing is left to do.
  action rest: bool = all {
    state.observed.mode == ProcessingCommands,
    state.open == [],
    state' = state,
    lastAction' = Rest,
  }

  // fraktor-added: the journal or the store goes on.
  action step: bool = {
    nondet ask = ASKS.oneOf()
    any {
      replayEvent(ask),
      endReplay(ask),
      answer,
      rest,
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Snapshotter.scala:51-75
  // Every call reaches the store, in its order, and a deletion keeps the number that the actor named.
  val storeGetsWhatWasAsked: bool = and {
    state.observed.requests.length() == state.asks.length(),
    state.asks.indices().forall(i => match state.asks[i] {
      | Nothing => false
      | SaveNow => NUMBERS.exists(n => state.observed.requests[i] == SaveAt(n))
      | DeleteOne(n) => state.observed.requests[i] == DeleteAt(n)
      | DeleteMany(n) => state.observed.requests[i] == DeleteUpTo(n)
    }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:137-140
  // No snapshot claims an event that the actor has not seen, although the journal may have more.
  val snapshotsAreNotAhead: bool = state.observed.requests.indices().forall(i => match state.observed.requests[i] {
    | SaveAt(n) => 0 < n and n <= state.observed.lastSequenceNr
    | _ => true
  })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:788-796
  val recoveredActorKnowsTheHighestNumber: bool =
    state.observed.mode == ProcessingCommands implies state.observed.lastSequenceNr == EVENTS

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:822-823
  val noReplyDuringTheRecovery: bool = state.observed.mode == Recovering implies state.observed.replies == []

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:834-843
  // No reply is lost, doubled or overtaken, and none waits longer than the recovery.
  val everyReplyArrivesInOrder: bool = and {
    state.observed.replies.concat(state.stash).concat(state.open) == state.observed.requests,
    state.observed.mode == ProcessingCommands implies state.stash == [],
  }

  // fraktor-added: what `quint verify` checks.
  val invariant: bool = and {
    storeGetsWhatWasAsked,
    snapshotsAreNotAhead,
    recoveredActorKnowsTheHighestNumber,
    noReplyDuringTheRecovery,
    everyReplyArrivesInOrder,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Snapshotter.scala:51-53
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:822-823
  // The snapshot of event 1 gets the number 1, although the journal has 2 events.
  run saveWhileReplayingTest = init
    .then(replayEvent(SaveNow))
    .then(answer)
    .expect(state.observed == { mode: Recovering, lastSequenceNr: 1, requests: [SaveAt(1)], replies: [] })
    .then(replayEvent(Nothing))
    .then(endReplay(Nothing))
    .expect(state.observed.replies == [SaveAt(1)] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Snapshotter.scala:61-63
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:822-823
  // The number may be above the last one, and above every event.
  run deleteOneWhileReplayingTest = init
    .then(replayEvent(DeleteOne(3)))
    .then(answer)
    .expect(state.observed == { mode: Recovering, lastSequenceNr: 1, requests: [DeleteAt(3)], replies: [] })
    .then(replayEvent(Nothing))
    .then(endReplay(Nothing))
    .expect(state.observed.replies == [DeleteAt(3)] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Snapshotter.scala:71-73
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:822-823
  // The criteria reach the store as they are.
  run deleteManyWhileReplayingTest = init
    .then(replayEvent(DeleteMany(3)))
    .then(answer)
    .expect(state.observed == { mode: Recovering, lastSequenceNr: 1, requests: [DeleteUpTo(3)], replies: [] })
    .then(replayEvent(Nothing))
    .then(endReplay(Nothing))
    .expect(state.observed.replies == [DeleteUpTo(3)] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:788-796
  // The replay ends after event 1, and the snapshot gets the highest number of the journal.
  run saveAtRecoveryCompletedTest = init
    .then(replayEvent(Nothing))
    .then(endReplay(SaveNow))
    .expect(state.observed.requests == [SaveAt(2)] and state.observed.replies == [])
    .then(answer)
    .expect(state.observed.replies == [SaveAt(2)] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Snapshotter.scala:61-63
  run deleteOneAtRecoveryCompletedTest = init
    .then(endReplay(DeleteOne(1)))
    .then(answer)
    .expect(state.observed.replies == [DeleteAt(1)] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Snapshotter.scala:71-73
  run deleteManyAtRecoveryCompletedTest = init
    .then(endReplay(DeleteMany(1)))
    .then(answer)
    .expect(state.observed.replies == [DeleteUpTo(1)] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:822-843
  // The store answers one request during the recovery, and the other two after it.
  run lateRepliesFollowTheStashedOneTest = init
    .then(replayEvent(SaveNow))
    .then(replayEvent(DeleteOne(1)))
    .then(answer)
    .then(endReplay(DeleteMany(2)))
    .expect(state.observed.replies == [SaveAt(1)])
    .then(answer)
    .then(answer)
    .expect(state.observed.replies == [SaveAt(1), DeleteAt(1), DeleteUpTo(2)] and invariant)
    .then(rest)
}
