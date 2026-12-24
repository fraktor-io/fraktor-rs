// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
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

// The limit `replay_max` of a recovery that replays in batches (#2424).
//
// Apache Pekko v2.0.0, persistence/src/main/scala/org/apache/pekko/persistence/journal:
// AsyncWriteJournal.scala:155-224, 378-418 reads one range of sequence numbers after the other, each
// with the rest of the limit, and ends at the limit, at the highest number or at the first failure.
// inmem/InmemJournal.scala:128-137, 187-190 and leveldb/LeveldbStore.scala:125-148 do not return
// deleted events, so a batch can be empty before the last one.
//
// Deliberate differences:
// - The actor of the recovery sends the request for each batch itself. In Pekko the journal continues
//   when the actor has acknowledged the last batch (:378-418). The order of the reads is the same.
module persistence_replay_budget {
  type Action =
    | Start({ deleted: int, limit: int })
    | ReadBatch({ fails: bool })
    | Rest

  pure val LIVE = 3
  pure val BATCH = 2
  pure def min(a: int, b: int): int = if (a < b) a else b
  pure def max(a: int, b: int): int = if (a > b) a else b

  var lastAction: Action
  // The journal had the events 1 to deleted + LIVE. The first ones, up to deleted, are deleted.
  var deletedEvents: int
  var limit: int
  // How many events the next read may return, or 0 when there is no next read.
  var remaining: int
  var replayed: List[int]
  // The first number of the next read, or -1 when there is no next read.
  var nextRead: int
  var status: str
  // The events that the actor got. The replay filter hands them over when the replay ends.
  var recovered: List[int]

  action start(deleted: int, max_events: int): bool = all {
    lastAction' = Start({ deleted: deleted, limit: max_events }),
    deletedEvents' = deleted,
    limit' = max_events,
    remaining' = max_events,
    replayed' = [],
    // Without a limit left there is nothing to read (AsyncWriteJournal.scala:383-384).
    nextRead' = if (max_events == 0) -1 else 1,
    status' = if (max_events == 0) "completed" else "replaying",
    recovered' = [],
  }

  action init = {
    nondet deleted = 0.to(3).oneOf()
    nondet max_events = 0.to(4).oneOf()
    start(deleted, max_events)
  }

  // Reads the next batch. If fails is true, the journal reports an error after these events.
  action readBatch(fails: bool): bool = all {
    lastAction' = ReadBatch({ fails: fails }),
    status == "replaying",
    val highest = deletedEvents + LIVE
    val end = min(nextRead + BATCH - 1, highest)
    val firstLive = max(nextRead, deletedEvents + 1)
    val taken = min(max(end - firstLive + 1, 0), remaining)
    val counted = taken
    val events =
      if (taken == 0) replayed
      else if (taken == 1) replayed.append(firstLive)
      else replayed.append(firstLive).append(firstLive + 1)
    val reached = remaining - counted <= 0
    val ended = end == highest
    val failed = fails
    val completed = not(failed) and (reached or ended)
    val following = end + 1
    all {
      deletedEvents' = deletedEvents,
      limit' = limit,
      remaining' = if (failed or completed) 0 else remaining - counted,
      replayed' = events,
      nextRead' = if (failed or completed) -1 else following,
      status' = if (failed) "failed" else if (completed) "completed" else "replaying",
      recovered' = if (failed or completed) events else [],
    }
  }

  action rest = all {
    lastAction' = Rest,
    status != "replaying",
    deletedEvents' = deletedEvents,
    limit' = limit,
    remaining' = remaining,
    replayed' = replayed,
    nextRead' = nextRead,
    status' = status,
    recovered' = recovered,
  }

  action step = any {
    { nondet fails = Set(false, true).oneOf(); readBatch(fails) },
    rest,
  }

  val limitCountsLiveEvents =
    status == "completed" implies
      (recovered.length() == min(limit, LIVE)
        and recovered.indices().forall(i => recovered[i] == deletedEvents + 1 + i))
  val failureFailsTheRecovery = match lastAction {
    | ReadBatch(read) => read.fails implies status == "failed"
    | _ => true
  }
  val invariant = limitCountsLiveEvents and failureFailsTheRecovery

  run limitOfZeroTest =
    start(1, 0).expect(invariant and status == "completed" and recovered == [])

  run partlyDeletedBatchStepTest =
    start(1, 2)
      .then(readBatch(false)).expect(invariant and nextRead == 3 and remaining == 1)

  run deletedBatchStepTest =
    start(3, 4)
      .then(readBatch(false)).expect(invariant and nextRead == 3 and remaining == 4)

  run deletedEventsDoNotCountTest =
    start(3, 2)
      .then(readBatch(false)).expect(invariant and nextRead == 3 and remaining == 2)
      .then(readBatch(false)).expect(invariant and nextRead == 5 and remaining == 1)
      .then(readBatch(false)).expect(invariant and status == "completed" and recovered == [4, 5])

  run limitAboveTheLiveEventsTest =
    start(1, 4)
      .then(readBatch(false)).expect(invariant and nextRead == 3 and remaining == 3)
      .then(readBatch(false)).expect(invariant and status == "completed" and recovered == [2, 3, 4])

  run failureAtTheLimitTest =
    start(0, 1)
      .then(readBatch(true)).expect(invariant and status == "failed" and recovered == [1])

  run failureBeforeTheLimitTest =
    start(1, 2)
      .then(readBatch(true)).expect(invariant and status == "failed" and recovered == [2])
}
