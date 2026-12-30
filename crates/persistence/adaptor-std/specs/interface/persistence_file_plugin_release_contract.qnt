// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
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
//
// When the journal that keeps its files below one directory, its root, gives that directory to the next owner.
//
// The journal opens its store before it serves and closes it in `postStop`. The parent and the watchers learn
// of the end after `postStop`, and `whenTerminated` completes after the parents have. So whoever knows that the
// journal or the system has ended can open the root at once. A journal that restarts has its root again when it
// serves again. A journal that refuses its settings ends before it opens its store.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: persistence/src/main/scala/org/apache/pekko/persistence/journal/leveldb/LeveldbStore.scala:209-219, persistence/src/main/scala/org/apache/pekko/persistence/journal/AsyncWriteJournal.scala:76-77, actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276, actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:278-290
// spec: no counterpart.
// Differences: none.
module persistence_file_plugin_release_contract {
  // fraktor-added: bound of the systems in one run of the model.
  pure val MAX_SYSTEMS = 4

  // fraktor-added: bound of the restarts in one run of the model.
  pure val MAX_RESTARTS = 3

  // fraktor-added: `Down` once `whenTerminated` has completed.
  type System = Down | Up

  // `Refused` could not open its root, and `Ended` has stopped while its system goes on.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/leveldb/LeveldbStore.scala:209-219
  type Journal = Absent | Serving | Refused | Ended

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/leveldb/LeveldbStore.scala:209-219
  type Root = Free | HeldByJournal | HeldByOther

  // fraktor-added: what a user sees, and how many systems and restarts there were.
  type State = { system: System, journal: Journal, root: Root, systems: int, restarts: int }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: nobody has opened the root.
  pure val initial: State = { system: Down, journal: Absent, root: Free, systems: 0, restarts: 0 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/leveldb/LeveldbStore.scala:209-214
  pure def opened(s: State): State =
    if (s.root == Free) { ...s, journal: Serving, root: HeldByJournal } else { ...s, journal: Refused }

  // The root of another owner stays with that owner.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/leveldb/LeveldbStore.scala:216-219
  pure def closed(s: State): State = if (s.root == HeldByJournal) { ...s, root: Free } else s

  // fraktor-added: nobody has opened the root.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/leveldb/LeveldbStore.scala:209-214
  action startSystem: bool = all {
    state.system == Down,
    state.systems < MAX_SYSTEMS,
    state' = opened({ ...state, system: Up, systems: state.systems + 1 }),
  }

  // The constructor refuses the settings, so `preStart` does not open the store. A taken root is left to
  // `startSystem`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/AsyncWriteJournal.scala:76-77
  action startSystemWithRefusedSettings: bool = all {
    state.system == Down,
    state.root == Free,
    state.systems < MAX_SYSTEMS,
    state' = { ...state, system: Up, journal: Ended, systems: state.systems + 1 },
  }

  // The old instance closes the store, and the fresh one opens it before it serves.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:278-290
  action restartJournal: bool = all {
    state.journal == Serving,
    state.restarts < MAX_RESTARTS,
    state' = opened(closed({ ...state, restarts: state.restarts + 1 })),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:254-266
  action stopJournal: bool = all {
    state.journal == Serving,
    state' = closed({ ...state, journal: Ended }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:254-266
  action terminateSystem: bool = all {
    state.system == Up,
    state' = closed({ ...state, system: Down, journal: Absent }),
  }

  // fraktor-added: somebody else, such as the next system, opens the root.
  action takeRoot: bool = all { state.root == Free, state' = { ...state, root: HeldByOther } }

  // fraktor-added: the other owner closes it.
  action giveRootBack: bool = all { state.root == HeldByOther, state' = { ...state, root: Free } }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    startSystem, startSystemWithRefusedSettings, restartJournal, stopJournal, terminateSystem, takeRoot, giveRootBack
  }

  // fraktor-added: negative control, a system that is over while its journal still has the root (#3740).
  action mutantTerminateKeepsRoot: bool = all {
    state.system == Up,
    state' = { ...state, system: Down, journal: Absent },
  }

  // fraktor-added: negative control, a journal that its watchers know to be over and that still has the root.
  action mutantStopKeepsRoot: bool = all {
    state.journal == Serving,
    state' = { ...state, journal: Ended },
  }

  // fraktor-added: negative control, a journal that serves after a restart without its root.
  action mutantRestartGivesRootUp: bool = all {
    state.journal == Serving,
    state.restarts < MAX_RESTARTS,
    state' = closed({ ...state, restarts: state.restarts + 1 }),
  }

  // fraktor-added: negative control, a journal that has refused its settings and still has the root.
  action mutantRefusedStartKeepsRoot: bool = all {
    state.system == Down,
    state.root == Free,
    state.systems < MAX_SYSTEMS,
    state' = { ...state, system: Up, journal: Ended, root: HeldByJournal, systems: state.systems + 1 },
  }

  // fraktor-added: the model whose refused journals keep their root.
  action mutantRefusedStartStep: bool = any {
    startSystem, mutantRefusedStartKeepsRoot, restartJournal, stopJournal, terminateSystem, takeRoot, giveRootBack
  }

  // fraktor-added: the model whose systems end too early.
  action mutantTerminateStep: bool = any {
    startSystem, restartJournal, stopJournal, mutantTerminateKeepsRoot, takeRoot, giveRootBack
  }

  // fraktor-added: the model whose journals end too early.
  action mutantStopStep: bool = any {
    startSystem, restartJournal, mutantStopKeepsRoot, terminateSystem, takeRoot, giveRootBack
  }

  // fraktor-added: the model whose journals lose their root.
  action mutantRestartStep: bool = any {
    startSystem, mutantRestartGivesRootUp, stopJournal, terminateSystem, takeRoot, giveRootBack
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/leveldb/LeveldbStore.scala:209-214
  val servesWithItsRoot: bool = state.journal == Serving implies state.root == HeldByJournal

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/leveldb/LeveldbStore.scala:216-219
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:254-266
  val endGivesTheRootBack: bool =
    (state.system == Down or state.journal == Ended) implies state.root != HeldByJournal

  // fraktor-added: a system that is down has no journal.
  val downHasNoJournal: bool = (state.system == Down) iff (state.journal == Absent)

  // fraktor-added: the three rules above.
  val invariant: bool = and { servesWithItsRoot, endGivesTheRootBack, downHasNoJournal }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/leveldb/LeveldbStore.scala:209-219
  run theNextSystemOpensTheRootTest = init
    .then(startSystem).expect(state.journal == Serving and invariant)
    .then(terminateSystem).expect(state.root == Free and invariant)
    .then(startSystem).expect(state.journal == Serving and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/leveldb/LeveldbStore.scala:209-219
  run aStoppedJournalGivesTheRootBackTest = init
    .then(startSystem).then(restartJournal).expect(state.root == HeldByJournal and invariant)
    .then(stopJournal).then(takeRoot).then(terminateSystem)
    .expect(state.root == HeldByOther and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/leveldb/LeveldbStore.scala:209-214
  run aTakenRootRefusesTheJournalTest = init
    .then(takeRoot).then(startSystem).expect(state.journal == Refused and state.root == HeldByOther and invariant)
    .then(terminateSystem).then(giveRootBack).then(startSystem).expect(state.journal == Serving and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/AsyncWriteJournal.scala:76-77
  run refusedSettingsLeaveTheRootFreeTest = init
    .then(startSystemWithRefusedSettings).expect(state.journal == Ended and state.root == Free and invariant)
    .then(terminateSystem).then(startSystem).expect(state.journal == Serving and invariant)

  // fraktor-added: the negative control breaks the invariant.
  run mutantRefusedStartKeepsRootTest = init.then(mutantRefusedStartKeepsRoot).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantTerminateKeepsRootTest = init.then(startSystem).then(mutantTerminateKeepsRoot).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantStopKeepsRootTest = init.then(startSystem).then(mutantStopKeepsRoot).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantRestartGivesRootUpTest = init.then(startSystem).then(mutantRestartGivesRootUp).expect(not(invariant))
}
