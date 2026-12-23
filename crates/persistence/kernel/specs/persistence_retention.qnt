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

// Deletion of old events and snapshots after a snapshot was saved (#2429).
//
// Pekko v2.0.0 source, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal:
//   Running.scala
//     925-935    a saved snapshot deletes events, and leaves the snapshots for later
//     936-943    without deletion of events, it deletes the older snapshots at once
//     1048-1066  deleted events delete the snapshots below the last deleted event
//     1067-1069  a failed deletion of events deletes no snapshot
//   ExternalInteractions.scala
//     internalDeleteEvents, internalDeleteSnapshots: nothing to delete at or below zero
//   RetentionCriteriaImpl.scala
//     36-45      when to save a snapshot, and the bound of a deletion
//
// Deliberate changes to Pekko's sequence:
//   - `requests` merges two queues, one of the journal and one of the snapshot store. In Pekko they are
//     two actors (AsyncWriteJournal.scala, SnapshotStore.scala), so their answers may come in any
//     order. Here the oldest request is always answered first. A deletion of snapshots stays below the
//     events that are already deleted, so its place among the deletions of events does not matter.
//   - A failed deletion changes nothing in the store.
//   - Temporary, #2423 fixes it: a snapshot is saved, and asks for deletions, while the deletions of an
//     earlier one still run. Pekko skips both until those are done (Running.scala:816-830,
//     BehaviorSetup.scala:201-303).
module persistence_retention {
  type Config = { every: int, keep: int, deleteEvents: bool, onlyOne: bool }

  type Request = { kind: str, bound: int }

  // The last action with its arguments, so that a replay can repeat it.
  type Action =
    | Init
    | Configure({ every: int, keep: int, deleteEvents: bool, onlyOne: bool })
    | Save({ seq: int, ok: bool })
    | Delete({ ok: bool })

  var lastAction: Action
  var config: Config
  var lastSeq: int
  // Sequence numbers of the snapshots that were saved, whether or not they still exist.
  var saved: Set[int]
  var deleteFailed: bool
  // What a replay compares. Events above `eventsDeletedTo` exist.
  var eventsDeletedTo: int
  var snapshots: Set[int]
  var requests: List[Request]

  pure def max(a: int, b: int): int = if (a > b) a else b

  pure def deleteUpper(c: Config, seq: int): int = max(0, seq - c.keep * c.every)

  pure def request(kind: str, bound: int): List[Request] =
    if (bound > 0) [{ kind: kind, bound: bound }] else []

  pure def afterSave(c: Config, seq: int): List[Request] =
    if (c.deleteEvents) request("events", if (c.onlyOne) seq else deleteUpper(c, seq))
    else if (c.onlyOne) []
    else request("snapshots", deleteUpper(c, seq))

  pure def afterEventsDeleted(c: Config, bound: int): List[Request] =
    if (c.onlyOne) [] else request("snapshots", bound - 1)

  action init = all {
    lastAction' = Init,
    config' = { every: 0, keep: 0, deleteEvents: false, onlyOne: false },
    lastSeq' = 0,
    saved' = Set(),
    deleteFailed' = false,
    eventsDeletedTo' = 0,
    snapshots' = Set(),
    requests' = [],
  }

  action configure(every: int, keep: int, deleteEvents: bool, onlyOne: bool): bool = all {
    config.every == 0,
    lastAction' = Configure({ every: every, keep: keep, deleteEvents: deleteEvents, onlyOne: onlyOne }),
    config' = { every: every, keep: keep, deleteEvents: deleteEvents, onlyOne: onlyOne },
    lastSeq' = lastSeq,
    saved' = saved,
    deleteFailed' = deleteFailed,
    eventsDeletedTo' = eventsDeletedTo,
    snapshots' = snapshots,
    requests' = requests,
  }

  // The actor persists `every` more events and saves a snapshot at the last of them.
  action save(ok: bool): bool = {
    val seq = lastSeq + config.every
    all {
      config.every > 0,
      lastAction' = Save({ seq: seq, ok: ok }),
      config' = config,
      lastSeq' = seq,
      saved' = if (ok) saved.union(Set(seq)) else saved,
      deleteFailed' = deleteFailed,
      eventsDeletedTo' = eventsDeletedTo,
      snapshots' = if (not(ok)) snapshots else if (config.onlyOne) Set(seq) else snapshots.union(Set(seq)),
      requests' = if (ok) requests.concat(afterSave(config, seq)) else requests,
    }
  }

  // The store answers the oldest request.
  action delete(ok: bool): bool = all {
    requests.length() > 0,
    val asked = requests.head()
    val events = asked.kind == "events"
    all {
      lastAction' = Delete({ ok: ok }),
      config' = config,
      lastSeq' = lastSeq,
      saved' = saved,
      deleteFailed' = (deleteFailed or not(ok)),
      eventsDeletedTo' = if (ok and events) max(eventsDeletedTo, asked.bound) else eventsDeletedTo,
      snapshots' = if (ok and not(events)) snapshots.filter(s => s > asked.bound) else snapshots,
      requests' = requests.tail().concat(if (ok and events) afterEventsDeleted(config, asked.bound) else []),
    }
  }

  action step = any {
    {
      nondet every = oneOf(Set(1, 2))
      nondet keep = oneOf(Set(1, 2))
      nondet deleteEvents = oneOf(Set(true, false))
      nondet onlyOne = oneOf(Set(true, false))
      configure(every, keep, deleteEvents, onlyOne)
    },
    {
      nondet ok = oneOf(Set(true, false))
      all { lastSeq < 6 * config.every, save(ok) }
    },
    {
      nondet ok = oneOf(Set(true, false))
      delete(ok)
    },
  }

  // --- invariants ---

  // The newest state can be rebuilt: from the first event, or from a snapshot that no deleted
  // event follows.
  val latestStateRecovers = eventsDeletedTo == 0 or snapshots.exists(s => s >= eventsDeletedTo)

  // The first remaining event has its base, so that every remaining event can be replayed. A
  // snapshot that was never saved is no base, and neither is one that an only-one store replaced.
  val remainingEventsReplay =
    config.onlyOne or eventsDeletedTo == 0 or not(eventsDeletedTo.in(saved)) or eventsDeletedTo.in(snapshots)

  // Retention keeps the snapshots of the last `keep` periods.
  val recentSnapshotsStay = config.onlyOne or saved.forall(s =>
    saved.exists(newest => and {
      saved.forall(other => other <= newest),
      s > newest - config.keep * config.every,
    }) implies s.in(snapshots)
  )

  // Once nothing is left to delete, no snapshot is older than retention asks for.
  val oldSnapshotsGo = (requests.length() == 0 and not(deleteFailed) and not(config.onlyOne)) implies
    saved.forall(newest => snapshots.forall(s => s >= deleteUpper(config, newest)))

  // An only-one store replaces its snapshot itself.
  val onlyOneKeepsItsSnapshot = config.onlyOne implies requests.indices().forall(i => requests[i].kind == "events")

  val invariant = and {
    latestStateRecovers,
    remainingEventsReplay,
    recentSnapshotsStay,
    oldSnapshotsGo,
    onlyOneKeepsItsSnapshot,
  }

  // --- runs ---

  run deleteEventsTest = init
    .then(configure(2, 1, true, false))
    .then(save(true))
    .then(save(true))
    .then(delete(true))
    .then(delete(true))
    .then(save(true))
    .then(delete(true))
    .then(delete(true))
    .expect(invariant and eventsDeletedTo == 4 and snapshots == Set(4, 6) and requests == [])

  run snapshotsWaitForEventsTest = init
    .then(configure(2, 1, true, false))
    .then(save(true))
    .then(save(true))
    .expect(requests == [{ kind: "events", bound: 2 }])
    .then(delete(true))
    .expect(invariant and requests == [{ kind: "snapshots", bound: 1 }])

  // The events that were to go still need the older snapshot.
  run eventDeletionFailsTest = init
    .then(configure(2, 1, true, false))
    .then(save(true))
    .then(save(true))
    .then(delete(true))
    .then(delete(true))
    .then(save(true))
    .then(delete(false))
    .expect(invariant and eventsDeletedTo == 2 and snapshots == Set(2, 4, 6) and requests == [])

  run snapshotDeletionFailsTest = init
    .then(configure(2, 1, true, false))
    .then(save(true))
    .then(save(true))
    .then(delete(true))
    .then(delete(false))
    .then(save(true))
    .then(delete(true))
    .then(delete(true))
    .expect(invariant and eventsDeletedTo == 4 and snapshots == Set(4, 6))

  run snapshotNotSavedTest = init
    .then(configure(2, 1, true, false))
    .then(save(true))
    .then(save(false))
    .then(save(true))
    .then(delete(true))
    .then(delete(true))
    .expect(invariant and eventsDeletedTo == 4 and snapshots == Set(6))

  run savesOvertakeDeletionTest = init
    .then(configure(1, 2, true, false))
    .then(save(true))
    .then(save(true))
    .then(save(true))
    .then(save(true))
    .then(delete(true))
    .then(delete(true))
    .then(delete(true))
    .expect(invariant and eventsDeletedTo == 2 and snapshots == Set(2, 3, 4) and requests == [])

  run keepEventsTest = init
    .then(configure(2, 1, false, false))
    .then(save(true))
    .then(save(true))
    .then(delete(true))
    .expect(invariant and eventsDeletedTo == 0 and snapshots == Set(4) and requests == [])

  run onlyOneSnapshotTest = init
    .then(configure(2, 1, true, true))
    .then(save(true))
    .then(delete(true))
    .then(save(true))
    .then(delete(true))
    .expect(invariant and eventsDeletedTo == 4 and snapshots == Set(4) and requests == [])

  run onlyOneKeepsEventsTest = init
    .then(configure(2, 1, false, true))
    .then(save(true))
    .then(save(true))
    .expect(invariant and eventsDeletedTo == 0 and snapshots == Set(4) and requests == [])
}
