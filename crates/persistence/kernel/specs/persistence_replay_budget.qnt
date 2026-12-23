// SPDX-License-Identifier: Apache-2.0
// spec-kind: behavioral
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

// The limit `replay_max` of a recovery, over a journal that keeps deleted rows (#2424).
//
// Apache Pekko v2.0.0: InmemJournal.scala:128-137, 187-190
// (persistence/src/main/scala/org/apache/pekko/persistence/journal/inmem) removes a
// deleted row, as LeveldbStore.scala:125-148 (journal/leveldb) does, and a replay takes
// the first `max` rows that are left. AsyncWriteJournal.scala:176-199, 389-420 (journal)
// reads in batches and ends the replay at the limit or at the first failure.
//
// Temporary differences until #2570, because a fraktor journal marks a deleted row and keeps it:
// - The recovery skips a marked row and does not count it. Pekko counts every row that the
//   journal returns, marked or not (AsyncWriteJournal.scala:186-188).
// - Pekko asks for at most as many rows as the limit still allows (:178). fraktor asks
//   for a whole page of PAGE rows and drops the rows after the limit.
// - A failure after the limit was reached does not fail the recovery. In Pekko every failure
//   of the journal does (:195-198), but InmemJournal.scala:118-125 stops at the limit and
//   does not see a later row. LeveldbRecovery.scala:57-65 decodes one more row.
module persistence_replay_budget {
  type Action =
    | Start({ deleted: int, limit: int })
    | ReadPage({ fails: bool })
    | Rest

  pure val LIVE = 3
  pure val PAGE = 2
  pure def min(a: int, b: int): int = if (a < b) a else b
  pure def max(a: int, b: int): int = if (a > b) a else b

  var lastAction: Action
  // The journal has the rows 1 to deleted + LIVE. The first ones, up to deleted, are deleted.
  var deletedRows: int
  var limit: int
  var remaining: int
  var replayed: List[int]
  // The number of rows that the next read skips, or -1 when there is no next read.
  var nextRead: int
  var status: str
  // The events that the actor got. The replay filter hands them over when the replay ends.
  var recovered: List[int]

  action start(deleted: int, max_events: int): bool = all {
    lastAction' = Start({ deleted: deleted, limit: max_events }),
    deletedRows' = deleted,
    limit' = max_events,
    remaining' = max_events,
    replayed' = [],
    // Without a limit left there is nothing to read (AsyncWriteJournal.scala:383-384).
    nextRead' = if (max_events == 0) -1 else 0,
    status' = if (max_events == 0) "completed" else "replaying",
    recovered' = [],
  }

  action init = {
    nondet deleted = 0.to(3).oneOf()
    nondet max_events = 0.to(4).oneOf()
    start(deleted, max_events)
  }

  // Reads the next page. If fails is true, the journal reports an error after these rows.
  action readPage(fails: bool): bool = all {
    lastAction' = ReadPage({ fails: fails }),
    status == "replaying",
    val end = min(nextRead + PAGE, deletedRows + LIVE)
    val rows = end - nextRead
    val firstLive = max(nextRead, deletedRows)
    val taken = min(max(end - firstLive, 0), remaining)
    val counted = taken
    val events =
      if (taken == 0) replayed
      else if (taken == 1) replayed.append(firstLive + 1)
      else replayed.append(firstLive + 1).append(firstLive + 2)
    val reached = remaining - counted <= 0
    val failed = fails and not(reached)
    val ended = rows == 0
    val completed = not(failed) and (reached or ended)
    all {
      deletedRows' = deletedRows,
      limit' = limit,
      remaining' = remaining - counted,
      replayed' = events,
      nextRead' = if (failed or completed) -1 else end,
      status' = if (failed) "failed" else if (completed) "completed" else "replaying",
      recovered' = if (failed or completed) events else [],
    }
  }

  action rest = all {
    lastAction' = Rest,
    status != "replaying",
    deletedRows' = deletedRows,
    limit' = limit,
    remaining' = remaining,
    replayed' = replayed,
    nextRead' = nextRead,
    status' = status,
    recovered' = recovered,
  }

  action step = any {
    { nondet fails = Set(false, true).oneOf(); readPage(fails) },
    rest,
  }

  val limitCountsLiveEvents =
    status == "completed" implies
      (recovered.length() == min(limit, LIVE)
        and recovered.indices().forall(i => recovered[i] == deletedRows + 1 + i))
  val failureAfterLimitIsIgnored =
    status == "failed" implies recovered.length() < limit
  val invariant = limitCountsLiveEvents and failureAfterLimitIsIgnored

  run limitOfZeroTest =
    start(1, 0).expect(invariant and status == "completed" and recovered == [])

  run partlyDeletedPageStepTest =
    start(1, 2)
      .then(readPage(false)).expect(invariant and nextRead == 2 and remaining == 1)

  run deletedPageStepTest =
    start(3, 4)
      .then(readPage(false)).expect(invariant and nextRead == 2 and remaining == 4)

  run deletedRowsDoNotCountTest =
    start(3, 2)
      .then(readPage(false)).expect(invariant and nextRead == 2 and remaining == 2)
      .then(readPage(false)).expect(invariant and nextRead == 4 and remaining == 1)
      .then(readPage(false)).expect(invariant and status == "completed" and recovered == [4, 5])

  run limitAboveTheLiveEventsTest =
    start(1, 4)
      .then(readPage(false))
      .then(readPage(false)).expect(invariant and nextRead == 4)
      .then(readPage(false)).expect(invariant and status == "completed" and recovered == [2, 3, 4])

  run failureAfterTheLimitTest =
    start(0, 1)
      .then(readPage(true)).expect(invariant and status == "completed" and recovered == [1])

  run failureBeforeTheLimitTest =
    start(1, 2)
      .then(readPage(true)).expect(invariant and status == "failed" and recovered == [2])
}
