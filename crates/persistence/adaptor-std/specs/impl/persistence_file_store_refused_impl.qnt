// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-version: 0.2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

// What becomes of the file work of a `FileJournal` when its replay dispatcher refuses tasks or has no free
// thread. A write and a delete run inside the call, on the thread of the journal actor, and ask no
// dispatcher. Each replay is a task of its own on the replay dispatcher: a refused one fails, and an
// accepted one waits while the threads are busy.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: persistence/src/main/scala/org/apache/pekko/persistence/journal/leveldb/LeveldbStore.scala:86-151, persistence/src/main/scala/org/apache/pekko/persistence/journal/leveldb/LeveldbRecovery.scala:36-45, actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:103-118
// spec: no counterpart.
// Differences: none.
module persistence_file_store_refused_impl {
  import persistence_file_store_refused_rules as contract from "../boundary/persistence_file_store_refused_boundary"

  // fraktor-added: bound of the calls of each kind in one run of the model.
  pure val MAX_CALLS = 6

  // fraktor-added: the dispatcher, the answers of the calls so far, and the contract state that they have to keep.
  type State = {
    // The replay dispatcher refuses every new task.
    refusing: bool,
    // Every thread of the replay dispatcher is busy with something else.
    threadsBusy: bool,
    // Writes and deletes that were not complete when their call returned.
    pendingChanges: int,
    failedChanges: int,
    writesDone: int,
    deletesDone: int,
    // Replays without an answer.
    pendingReplays: int,
    failedReplays: int,
    replaysDone: int,
    seen: contract::Contract,
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: an idle dispatcher and a journal that nobody has called.
  pure val initial: State = {
    refusing: false,
    threadsBusy: false,
    pendingChanges: 0,
    failedChanges: 0,
    writesDone: 0,
    deletesDone: 0,
    pendingReplays: 0,
    failedReplays: 0,
    replaysDone: 0,
    seen: contract::initial,
  }

  // fraktor-added: tells the contract what is without an answer. The thread of a write or a delete is the caller's, so it is free.
  pure def rested(s: State): State = {
    val changes = contract::rests(s.seen, s.pendingChanges, false)
    { ...s, seen: contract::rests(changes, s.pendingReplays, s.threadsBusy) }
  }

  // fraktor-added: the number of writes and deletes so far.
  pure def changes(s: State): int = s.pendingChanges + s.failedChanges + s.writesDone + s.deletesDone

  // fraktor-added: the number of replays so far.
  pure def replays(s: State): int = s.pendingReplays + s.failedReplays + s.replaysDone

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/leveldb/LeveldbRecovery.scala:41-45
  pure def replayed(s: State): State =
    if (s.refusing) { ...s, failedReplays: s.failedReplays + 1 }
    else if (s.threadsBusy) { ...s, pendingReplays: s.pendingReplays + 1 }
    else { ...s, replaysDone: s.replaysDone + 1 }

  // fraktor-added: an idle dispatcher and a journal that nobody has called.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:103-118
  action refuseTasks: bool = all { not(state.refusing), state' = { ...state, refusing: true } }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:103-118
  action acceptTasks: bool = all { state.refusing, state' = { ...state, refusing: false } }

  // fraktor-added: other tasks take every thread of the replay dispatcher.
  action occupyThreads: bool = all { not(state.threadsBusy), state' = { ...state, threadsBusy: true } }

  // fraktor-added: the threads are free again and run the replays that waited, also when new tasks are refused.
  action freeThreads: bool = all {
    state.threadsBusy,
    state' = rested({
      ...state,
      threadsBusy: false,
      pendingReplays: 0,
      replaysDone: state.replaysDone + state.pendingReplays,
    }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/leveldb/LeveldbStore.scala:86-123
  action writeEvents: bool = all {
    changes(state) < MAX_CALLS,
    state' = rested({ ...state, writesDone: state.writesDone + 1 }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/leveldb/LeveldbStore.scala:125-151
  action deleteEvents: bool = all {
    changes(state) < MAX_CALLS,
    state' = rested({ ...state, deletesDone: state.deletesDone + 1 }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/leveldb/LeveldbRecovery.scala:41-45
  action replayEvents: bool = all {
    replays(state) < MAX_CALLS,
    state' = rested(replayed(state)),
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    refuseTasks,
    acceptTasks,
    occupyThreads,
    freeThreads,
    writeEvents,
    deleteEvents,
    replayEvents,
  }

  // fraktor-added: negative control, a write that is handed to the dispatcher. It fails when that refuses it, and waits for a thread (#3062).
  action mutantHandsWriteOff: bool = all {
    changes(state) < MAX_CALLS,
    state' = rested(
      if (state.refusing) { ...state, failedChanges: state.failedChanges + 1 }
      else if (state.threadsBusy) { ...state, pendingChanges: state.pendingChanges + 1 }
      else { ...state, writesDone: state.writesDone + 1 }
    ),
  }

  // fraktor-added: negative control, a delete that is handed to the dispatcher.
  action mutantHandsDeleteOff: bool = all {
    changes(state) < MAX_CALLS,
    state' = rested(
      if (state.refusing) { ...state, failedChanges: state.failedChanges + 1 }
      else if (state.threadsBusy) { ...state, pendingChanges: state.pendingChanges + 1 }
      else { ...state, deletesDone: state.deletesDone + 1 }
    ),
  }

  // fraktor-added: negative control, a refused replay that never answers.
  action mutantLosesReplay: bool = all {
    replays(state) < MAX_CALLS,
    state' = rested(
      if (state.refusing) { ...state, pendingReplays: state.pendingReplays + 1 } else replayed(state)
    ),
  }

  // fraktor-added: the model with writes that are handed off.
  action mutantWriteStep: bool = any {
    refuseTasks, acceptTasks, occupyThreads, freeThreads, mutantHandsWriteOff, deleteEvents, replayEvents
  }

  // fraktor-added: the model with deletes that are handed off.
  action mutantDeleteStep: bool = any {
    refuseTasks, acceptTasks, occupyThreads, freeThreads, writeEvents, mutantHandsDeleteOff, replayEvents
  }

  // fraktor-added: the model with refused replays that never answer.
  action mutantReplayStep: bool = any {
    refuseTasks, acceptTasks, occupyThreads, freeThreads, writeEvents, deleteEvents, mutantLosesReplay
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/leveldb/LeveldbStore.scala:86-151
  val changesNeedNoDispatcher: bool = state.pendingChanges == 0 and state.failedChanges == 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/leveldb/LeveldbRecovery.scala:41-45
  val replaysWaitOnlyForBusyThreads: bool = state.pendingReplays > 0 implies state.threadsBusy

  // fraktor-added: the contract and the two rules above.
  val invariant: bool = and {
    contract::contractHolds(state.seen),
    changesNeedNoDispatcher,
    replaysWaitOnlyForBusyThreads,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/leveldb/LeveldbStore.scala:86-151
  run changesEndWhileTheDispatcherRefusesTest = init
    .then(refuseTasks).then(writeEvents).then(deleteEvents).then(replayEvents)
    .expect(state.writesDone == 1 and state.deletesDone == 1 and state.failedReplays == 1 and invariant)
    .then(acceptTasks).then(writeEvents).then(replayEvents)
    .expect(state.writesDone == 2 and state.replaysDone == 1 and state.failedReplays == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/leveldb/LeveldbStore.scala:86-151
  run changesEndWhileTheThreadsAreBusyTest = init
    .then(occupyThreads).then(replayEvents).then(writeEvents).then(deleteEvents)
    .expect(state.writesDone == 1 and state.deletesDone == 1 and state.pendingReplays == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:103-118
  run acceptedReplaysRunWhenNewOnesAreRefusedTest = init
    .then(occupyThreads).then(replayEvents).then(refuseTasks).then(replayEvents).then(freeThreads)
    .expect(state.replaysDone == 1 and state.failedReplays == 1 and state.pendingReplays == 0 and invariant)

  // fraktor-added: the negative control breaks the invariant.
  run mutantHandsWriteOffTest = init.then(refuseTasks).then(mutantHandsWriteOff).expect(not(invariant))

  // fraktor-added: the negative control breaks the contract.
  run mutantHandsDeleteOffTest = init.then(occupyThreads).then(mutantHandsDeleteOff)
    .expect(not(contract::contractHolds(state.seen)) and not(invariant))

  // fraktor-added: the negative control breaks the contract.
  run mutantLosesReplayTest = init.then(refuseTasks).then(mutantLosesReplay)
    .expect(not(contract::contractHolds(state.seen)) and not(invariant))
}
