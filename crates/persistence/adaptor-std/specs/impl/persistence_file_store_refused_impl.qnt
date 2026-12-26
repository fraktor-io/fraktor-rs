// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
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

// How a `FileJournal` hands its file work to its dispatchers, and what becomes of the work that they
// refuse. Its writes go through a line of their own (`SerializedFileWork`), its replays go to the replay
// dispatcher one by one. Apache Pekko v2.0.0:
// - `actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:103-118`
//   (a dispatcher whose executor rejects a task twice logs that and throws; `Future.apply` of the Scala
//   library turns the throw into a failed `Future`)
// - `persistence/src/main/scala/org/apache/pekko/persistence/snapshot/local/LocalSnapshotStore.scala:64-72`
//   (a file store gives each file operation to its dispatcher as a `Future` of its own)
// - `persistence/src/main/scala/org/apache/pekko/persistence/journal/leveldb/LeveldbStore.scala:86-90`
//   (journal writes run one at a time, inside the journal actor)
// - `persistence/src/main/scala/org/apache/pekko/persistence/journal/leveldb/LeveldbRecovery.scala:36-45`
//   (journal replays run on the replay dispatcher)
//
// No counterpart in Pekko: the line of writes, which is every rule about waiting and refused writes. Pekko
// writes inside the journal actor (`LeveldbStore.scala:86-90`), so no dispatcher can refuse a write there.
// The line is a temporary difference (#3062,
// `docs/pekko-differences/3062-file-journal-writes-outside-actor.yaml`) and goes with it. The replay half
// follows Pekko, and nothing in it differs on purpose.
//
// The line is no part of the contract that this model keeps
// (`../boundary/persistence_file_store_refused_boundary.qnt`): every call gets its answer.
//
// A write waits only while the thread of the plugin dispatcher is busy. The first of the waiting writes
// already has its place on that thread, and each write after it goes to the dispatcher once the one before
// it has ended. A dispatcher that refuses tasks therefore fails the waiting writes after the first, and
// every new call at once. No call is left without an answer, and the journal works again as soon as the
// dispatcher takes tasks again.
module persistence_file_store_refused {
  import persistence_file_store_refused_rules as contract from "../boundary/persistence_file_store_refused_boundary"

  // The dispatchers refuse every new task.
  var refusing: bool
  // The thread of the plugin dispatcher is busy with something else.
  var threadBusy: bool
  // Writes without an answer.
  var pendingWrites: int
  var writesDone: int
  var writesFailed: int
  // Replays without an answer.
  var pendingReplays: int
  var replaysDone: int
  var replaysFailed: int
  // What the callers have seen of their answers.
  var seen: contract::Contract

  val MAX_CALLS = 6

  action init = all {
    refusing' = false,
    threadBusy' = false,
    pendingWrites' = 0,
    writesDone' = 0,
    writesFailed' = 0,
    pendingReplays' = 0,
    replaysDone' = 0,
    replaysFailed' = 0,
    seen' = contract::fresh,
  }

  action keepWrites = all {
    pendingWrites' = pendingWrites,
    writesDone' = writesDone,
    writesFailed' = writesFailed,
  }

  action keepReplays = all {
    pendingReplays' = pendingReplays,
    replaysDone' = replaysDone,
    replaysFailed' = replaysFailed,
  }

  action switchTo(refuses: bool): bool = all {
    refusing != refuses,
    refusing' = refuses,
    threadBusy' = threadBusy,
    keepWrites,
    keepReplays,
    seen' = seen,
  }

  action refuseTasks = switchTo(true)
  action acceptTasks = switchTo(false)

  action occupyThread = all {
    not(threadBusy),
    threadBusy' = true,
    refusing' = refusing,
    keepWrites,
    keepReplays,
    seen' = seen,
  }

  // `losesTasks`: a refused task leaves its call, and the later ones, without an answer. Such a broken
  // version does not tell the contract: `quint run` would stop at the broken contract, before the replay
  // can refuse the step. The two invariants at the end name it here.
  action writeWith(losesTasks: bool): bool = {
    val behindOthers = pendingWrites > 0
    val refused = not(behindOthers) and refusing
    val waits = behindOthers or (threadBusy and not(refused)) or (refused and losesTasks)
    val open = if (waits) pendingWrites + 1 else pendingWrites
    all {
      pendingWrites + writesDone + writesFailed < MAX_CALLS,
      refusing' = refusing,
      threadBusy' = threadBusy,
      pendingWrites' = open,
      writesDone' = if (waits or refused) writesDone else writesDone + 1,
      writesFailed' = if (refused and not(waits)) writesFailed + 1 else writesFailed,
      keepReplays,
      seen' = if (losesTasks) seen else contract::rests(seen, open, threadBusy),
    }
  }

  action freeThreadWith(losesTasks: bool): bool = {
    val first = if (pendingWrites > 0) 1 else 0
    val others = pendingWrites - first
    val open = if (refusing and losesTasks) others else 0
    all {
      threadBusy,
      threadBusy' = false,
      refusing' = refusing,
      pendingWrites' = open,
      writesDone' = writesDone + first + (if (refusing) 0 else others),
      writesFailed' = if (refusing and not(losesTasks)) writesFailed + others else writesFailed,
      keepReplays,
      seen' = if (losesTasks) seen else contract::rests(seen, open, false),
    }
  }

  action replayWith(losesTasks: bool): bool = {
    val open = if (refusing and losesTasks) pendingReplays + 1 else pendingReplays
    all {
      pendingReplays + replaysDone + replaysFailed < MAX_CALLS,
      refusing' = refusing,
      threadBusy' = threadBusy,
      pendingReplays' = open,
      replaysDone' = if (refusing) replaysDone else replaysDone + 1,
      replaysFailed' = if (refusing and not(losesTasks)) replaysFailed + 1 else replaysFailed,
      keepWrites,
      seen' = if (losesTasks) seen else contract::rests(seen, open, false),
    }
  }

  action writeEvents = writeWith(false)
  action freeThread = freeThreadWith(false)
  action replayEvents = replayWith(false)

  action writeEventsLost = writeWith(true)
  action freeThreadLost = freeThreadWith(true)
  action replayEventsLost = replayWith(true)

  action step = any {
    refuseTasks,
    acceptTasks,
    occupyThread,
    writeEvents,
    freeThread,
    replayEvents,
  }

  // Broken: the line of writes keeps the writes that the dispatcher refused.
  action lostWritesStep = any {
    refuseTasks,
    acceptTasks,
    occupyThread,
    writeEventsLost,
    freeThreadLost,
    replayEvents,
  }

  // Broken: a replay that the dispatcher refused never answers.
  action lostReplaysStep = any {
    refuseTasks,
    acceptTasks,
    occupyThread,
    writeEvents,
    freeThread,
    replayEventsLost,
  }

  invariant contractKept = contract::contractHolds(seen)
  val writesWaitOnlyForABusyThread = pendingWrites > 0 implies threadBusy
  val replaysAlwaysAnswer = pendingReplays == 0
  val invariant = all { contractKept, writesWaitOnlyForABusyThread, replaysAlwaysAnswer }

  run aRefusedCallFailsAndTheNextOneRunsTest =
    init
      .then(refuseTasks)
      .then(writeEvents)
      .then(replayEvents)
      .then(acceptTasks)
      .then(writeEvents)
      .then(replayEvents)
      .expect(
        invariant
          and writesFailed == 1
          and replaysFailed == 1
          and writesDone == 1
          and replaysDone == 1
      )

  run waitingWritesFailOnceTheDispatcherRefusesTest =
    init
      .then(occupyThread)
      .then(writeEvents)
      .then(writeEvents)
      .then(writeEvents)
      .then(refuseTasks)
      .then(freeThread)
      .expect(invariant and writesDone == 1 and writesFailed == 2)

  run waitingWritesRunOnceTheThreadIsFreeTest =
    init
      .then(occupyThread)
      .then(writeEvents)
      .then(writeEvents)
      .then(freeThread)
      .expect(invariant and writesDone == 2 and writesFailed == 0)

  run lostWritesViolateTest =
    init.then(refuseTasks).then(writeEventsLost).expect(not(writesWaitOnlyForABusyThread))

  run lostReplaysViolateTest =
    init.then(refuseTasks).then(replayEventsLost).expect(not(replaysAlwaysAnswer))
}
