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

// Retention: when it asks for a snapshot, and the deletion of old events and snapshots after that
// snapshot was saved (#2429, #2423, #2495).
//
// Pekko v2.0.0 source, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal:
//   BehaviorSetup.scala
//     188-199    the reason of a snapshot: retention, or the application
//     201-303    one retention process at a time, and what ends it
//   Running.scala
//     816-830    a period that ends while retention is in progress is skipped
//     918-946    a snapshot saved for another reason deletes nothing
//     925-935    a saved snapshot deletes events, and leaves the snapshots for later
//     936-943    without deletion of events, it deletes the older snapshots at once
//     948-954    a failed save ends retention
//     1048-1066  deleted events delete the snapshots below the last deleted event
//     1067-1069  a failed deletion of events deletes no snapshot, and ends retention
//     1085-1093  the answer to a deletion of snapshots ends retention
//   ReplayingSnapshot.scala 157-162, ReplayingEvents.scala 215-216, 253-257, 324-329
//                an answer to a deletion is ignored during recovery; a recovery that replayed at
//                least one period asks for a snapshot without retention deletions
//   ExternalInteractions.scala
//     internalDeleteEvents, internalDeleteSnapshots: nothing to delete at or below zero
//   RetentionCriteriaImpl.scala
//     36-45      when to save a snapshot, and the bound of a deletion
//
// Deliberate changes to Pekko's sequence:
//   - `requests` holds the deletions of the journal and of the snapshot store. In Pekko they are two
//     actors, but retention waits for one deletion before it asks for the next, so that there is never
//     more than one before a restart. After a restart, the oldest one is answered first.
//   - A restart and the end of the recovery are one step each. No save ends in between.
//   - A failed deletion changes nothing in the store.
//   - Saves end in the order of their sequence numbers.
//   - Temporary, #947 decides it: events are persisted while a snapshot is saved. Pekko stashes the
//     commands (Running.scala:900-917). So a snapshot at a later event may answer retention, too, and a
//     period that ends before the save asks for no second snapshot.
//   - The store deletes the snapshot of a failed save, and the persistent actor does not know about it
//     (SnapshotStore.scala:80-84). persistence_failed_snapshot_save.qnt has that deletion.
module persistence_retention {
  type Config = { every: int, keep: int, deleteEvents: bool, onlyOne: bool }

  type Request = { kind: str, bound: int }

  // The last action with its arguments, so that a replay can repeat it.
  type Action =
    | Init
    | Configure({ every: int, keep: int, deleteEvents: bool, onlyOne: bool })
    | Persist({ seq: int })
    | Save({ seq: int, ok: bool })
    | Delete({ ok: bool })
    | Restart
    | Recovered({ replayed: int })

  var lastAction: Action
  var config: Config
  var lastSeq: int
  // The event at which retention or recovery asked for a snapshot that was not saved yet, or 0.
  var due: int
  // Whether `due` runs retention deletions on save (true) or is a recovery snapshot without
  // retention (false, `SnapshotWithoutRetention`, `ReplayingEvents.scala:324-329`).
  var dueWithRetention: bool
  // Sequence numbers of the snapshots that were saved, whether or not they still exist.
  var saved: Set[int]
  // The newest snapshot that was saved because retention asked for one, or 0.
  var newestAsked: int
  // A deletion failed, or its answer came during recovery, so that older snapshots may stay.
  var deletionCutShort: bool
  // Retention skips a period that ends now (`retentionInProgress`).
  var inProgress: bool
  // Retention asked for a snapshot although it was in progress.
  var overlapped: bool
  var restarted: bool
  // Retention asked for a deletion during recovery.
  var askedInRecovery: bool
  // What a replay compares. Events above `eventsDeletedTo` exist.
  var eventsDeletedTo: int
  var snapshots: Set[int]
  var requests: List[Request]
  var recommended: bool
  var recovering: bool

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
    overlapped' = false,
    lastAction' = Init,
    config' = { every: 0, keep: 0, deleteEvents: false, onlyOne: false },
    lastSeq' = 0,
    due' = 0,
    dueWithRetention' = false,
    saved' = Set(),
    newestAsked' = 0,
    deletionCutShort' = false,
    inProgress' = false,
    restarted' = false,
    askedInRecovery' = false,
    recovering' = false,
    eventsDeletedTo' = 0,
    snapshots' = Set(),
    requests' = [],
    recommended' = false,
  }

  action configure(every: int, keep: int, deleteEvents: bool, onlyOne: bool): bool = all {
    config.every == 0,
    lastAction' = Configure({ every: every, keep: keep, deleteEvents: deleteEvents, onlyOne: onlyOne }),
    config' = { every: every, keep: keep, deleteEvents: deleteEvents, onlyOne: onlyOne },
    lastSeq' = lastSeq,
    due' = due,
    dueWithRetention' = dueWithRetention,
    saved' = saved,
    newestAsked' = newestAsked,
    deletionCutShort' = deletionCutShort,
    inProgress' = inProgress,
    overlapped' = overlapped,
    restarted' = restarted,
    askedInRecovery' = askedInRecovery,
    recovering' = recovering,
    eventsDeletedTo' = eventsDeletedTo,
    snapshots' = snapshots,
    requests' = requests,
    recommended' = recommended,
  }

  // One write persists the events up to `seq`. Retention asks for a snapshot after the last of them
  // when one of them ends a period.
  action persist(seq: int): bool = {
    val endsPeriod = seq / config.every > lastSeq / config.every
    val asks = endsPeriod and not(dueWithRetention) and not(inProgress)
    val nextDue = if (asks) seq else due
    val nextWithRetention = if (asks) true else dueWithRetention
    all {
      config.every > 0,
      not(recovering),
      seq > lastSeq,
      lastAction' = Persist({ seq: seq }),
      config' = config,
      lastSeq' = seq,
      due' = nextDue,
      dueWithRetention' = nextWithRetention,
      saved' = saved,
      newestAsked' = newestAsked,
      deletionCutShort' = deletionCutShort,
      inProgress' = (inProgress or asks),
      overlapped' = (overlapped or (asks and inProgress)),
      restarted' = restarted,
      askedInRecovery' = askedInRecovery,
      recovering' = recovering,
      eventsDeletedTo' = eventsDeletedTo,
      snapshots' = snapshots,
      requests' = requests,
      recommended' = (nextDue > 0),
    }
  }

  // The save of a snapshot at `seq` ends. It answers retention unless it is older than the snapshot
  // that retention asked for, or was recommended after recovery (`SnapshotWithoutRetention`).
  action save(seq: int, ok: bool): bool = {
    val asked = due > 0 and seq >= due
    val runsRetention = asked and dueWithRetention
    val nextDue = if (asked) 0 else due
    val nextWithRetention = if (asked) false else dueWithRetention
    all {
      seq > 0,
      not(recovering),
      seq <= lastSeq,
      saved.forall(s => s < seq),
      lastAction' = Save({ seq: seq, ok: ok }),
      config' = config,
      lastSeq' = lastSeq,
      due' = nextDue,
      dueWithRetention' = nextWithRetention,
      saved' = if (ok) saved.union(Set(seq)) else saved,
      newestAsked' = if (ok and runsRetention) seq else newestAsked,
      deletionCutShort' = deletionCutShort,
      inProgress' = if (runsRetention) (inProgress and ok and afterSave(config, seq) != []) else inProgress,
      overlapped' = overlapped,
      restarted' = restarted,
      askedInRecovery' = askedInRecovery,
      recovering' = recovering,
      eventsDeletedTo' = eventsDeletedTo,
      snapshots' = if (not(ok)) snapshots else if (config.onlyOne) Set(seq) else snapshots.union(Set(seq)),
      requests' = if (ok and runsRetention) requests.concat(afterSave(config, seq)) else requests,
      recommended' = (nextDue > 0),
    }
  }

  // The store answers the oldest request.
  action delete(ok: bool): bool = all {
    requests.length() > 0,
    val asked = requests.head()
    val events = asked.kind == "events"
    val following = if (ok and events and not(recovering)) afterEventsDeleted(config, asked.bound) else []
    all {
      lastAction' = Delete({ ok: ok }),
      config' = config,
      lastSeq' = lastSeq,
      due' = due,
      dueWithRetention' = dueWithRetention,
      saved' = saved,
      newestAsked' = newestAsked,
      deletionCutShort' = (deletionCutShort or not(ok) or recovering),
      inProgress' = (inProgress and following != []),
      overlapped' = overlapped,
      restarted' = restarted,
      askedInRecovery' = (askedInRecovery or (recovering and following != [])),
      recovering' = recovering,
      eventsDeletedTo' = if (ok and events) max(eventsDeletedTo, asked.bound) else eventsDeletedTo,
      snapshots' = if (ok and not(events)) snapshots.filter(s => s > asked.bound) else snapshots,
      requests' = requests.tail().concat(following),
      recommended' = recommended,
    }
  }

  // A write fails, and the actor starts again. The answers to its deletions still arrive.
  action restart = all {
    config.every > 0,
    not(recovering),
    lastAction' = Restart,
    recovering' = true,
    due' = 0,
    dueWithRetention' = false,
    inProgress' = false,
    recommended' = false,
    overlapped' = overlapped,
    restarted' = true,
    config' = config,
    lastSeq' = lastSeq,
    saved' = saved,
    newestAsked' = newestAsked,
    deletionCutShort' = deletionCutShort,
    askedInRecovery' = askedInRecovery,
    eventsDeletedTo' = eventsDeletedTo,
    snapshots' = snapshots,
    requests' = requests,
  }

  // Recovery finishes after replaying `replayed` events. When `replayed >= config.every`, Pekko
  // saves a snapshot with `SnapshotWithoutRetention` (`ReplayingEvents.scala:324-329`).
  action recoveredWith(replayed: int): bool = {
    val wantsSnapshot = replayed >= config.every
    val nextDue = if (wantsSnapshot) lastSeq else 0
    all {
      recovering,
      replayed >= 0,
      replayed <= lastSeq,
      lastAction' = Recovered({ replayed: replayed }),
      recovering' = false,
      due' = nextDue,
      dueWithRetention' = false,
      inProgress' = inProgress,
      overlapped' = overlapped,
      recommended' = (nextDue > 0),
      restarted' = restarted,
      config' = config,
      lastSeq' = lastSeq,
      saved' = saved,
      newestAsked' = newestAsked,
      deletionCutShort' = deletionCutShort,
      askedInRecovery' = askedInRecovery,
      eventsDeletedTo' = eventsDeletedTo,
      snapshots' = snapshots,
      requests' = requests,
    }
  }

  action recovered = recoveredWith(0)

  // In random exploration, recovery replays a full period whenever no saved snapshot covers it.
  action recoveredInStep =
    recoveredWith(if (lastSeq >= config.every and snapshots.forall(s => s <= lastSeq - config.every)) config.every else 0)

  action step = any {
    {
      nondet every = oneOf(Set(1, 2))
      nondet keep = oneOf(Set(1, 2))
      nondet deleteEvents = oneOf(Set(true, false))
      nondet onlyOne = oneOf(Set(true, false))
      configure(every, keep, deleteEvents, onlyOne)
    },
    {
      nondet events = oneOf(Set(1, 2, 3))
      all { lastSeq < 6 * config.every, persist(lastSeq + events) }
    },
    {
      // A snapshot of the newest state, or of one of the two before it.
      nondet behind = oneOf(Set(0, 1, 2))
      nondet ok = oneOf(Set(true, false))
      save(lastSeq - behind, ok)
    },
    {
      nondet ok = oneOf(Set(true, false))
      delete(ok)
    },
    all { not(restarted), restart },
    recoveredInStep,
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
  val oldSnapshotsGo = (requests.length() == 0 and not(deletionCutShort) and not(config.onlyOne)) implies
    snapshots.forall(s => s >= deleteUpper(config, newestAsked))

  // Nothing is deleted for a snapshot that retention did not ask for.
  val onlyAskedSnapshotsDelete = {
    val bound = if (config.onlyOne) newestAsked else deleteUpper(config, newestAsked)
    eventsDeletedTo <= bound and requests.indices().forall(i => requests[i].bound <= bound)
  }

  // An only-one store replaces its snapshot itself.
  val onlyOneKeepsItsSnapshot = config.onlyOne implies requests.indices().forall(i => requests[i].kind == "events")

  // Retention asks for a snapshot only when the deletions for the one before are done, or when a
  // restart has ended the wait for them.
  val oneRetentionAtATime = and {
    not(overlapped),
    restarted or requests.length() + (if (recommended) 1 else 0) <= 1,
  }

  // An answer that nothing follows ends retention, also one from before a restart that arrives while
  // a snapshot is saved.
  val lastAnswerEndsRetention = match lastAction {
    | Delete(d) => inProgress implies requests != []
    | _ => true
  }

  val recoveryAsksForNothing = not(askedInRecovery) and (recovering implies not(recommended))

  // The next period after a restart asks for a snapshot again.
  val restartEndsRetention = lastAction == Restart implies (due == 0 and not(inProgress))

  // A save that answers retention ends the wait for a snapshot, also when it failed.
  val anySaveAnswersRetention = match lastAction {
    | Save(s) => due == 0 or s.seq < due
    | _ => recommended == (due > 0)
  }

  // A recovery that replayed at least `config.every` events recommends a snapshot without retention
  // (`ReplayingEvents.scala:324-329`); fewer replayed events recommend none.
  val recoveryPeriodRecommendation = match lastAction {
    | Recovered(r) =>
      if (r.replayed >= config.every) (recommended and not(dueWithRetention) and not(inProgress))
      else not(recommended)
    | _ => true
  }

  val invariant = and {
    latestStateRecovers,
    remainingEventsReplay,
    recentSnapshotsStay,
    oldSnapshotsGo,
    onlyAskedSnapshotsDelete,
    onlyOneKeepsItsSnapshot,
    oneRetentionAtATime,
    anySaveAnswersRetention,
    recoveryAsksForNothing,
    restartEndsRetention,
    lastAnswerEndsRetention,
    recoveryPeriodRecommendation,
  }

  // --- runs ---

  run deleteEventsTest = init
    .then(configure(2, 1, true, false))
    .then(persist(2)).then(save(2, true))
    .then(persist(4)).then(save(4, true))
    .then(delete(true)).then(delete(true))
    .then(persist(6)).then(save(6, true))
    .then(delete(true)).then(delete(true))
    .expect(invariant and eventsDeletedTo == 4 and snapshots == Set(4, 6) and requests == [])

  run snapshotsWaitForEventsTest = init
    .then(configure(2, 1, true, false))
    .then(persist(2)).then(save(2, true))
    .then(persist(4)).then(save(4, true))
    .expect(requests == [{ kind: "events", bound: 2 }])
    .then(delete(true))
    .expect(invariant and requests == [{ kind: "snapshots", bound: 1 }])

  // The events that were to go still need the older snapshot. The next period asks again.
  run eventDeletionFailsTest = init
    .then(configure(2, 1, true, false))
    .then(persist(2)).then(save(2, true))
    .then(persist(4)).then(save(4, true))
    .then(delete(true)).then(delete(true))
    .then(persist(6)).then(save(6, true))
    .then(delete(false))
    .expect(invariant and eventsDeletedTo == 2 and snapshots == Set(2, 4, 6) and requests == [])
    .then(persist(8))
    .expect(invariant and recommended)

  run snapshotDeletionFailsTest = init
    .then(configure(2, 1, true, false))
    .then(persist(2)).then(save(2, true))
    .then(persist(4)).then(save(4, true))
    .then(delete(true)).then(delete(false))
    .then(persist(6))
    .expect(recommended)
    .then(save(6, true))
    .then(delete(true)).then(delete(true))
    .expect(invariant and eventsDeletedTo == 4 and snapshots == Set(4, 6))

  // The application's own snapshot at 5 does not take the place of the one at 4.
  run failedSaveEndsRetentionTest = init
    .then(configure(2, 1, true, false))
    .then(persist(2)).then(save(2, true))
    .then(persist(4)).then(save(4, false))
    .expect(invariant and not(recommended))
    .then(persist(5)).then(save(5, true))
    .expect(invariant and requests == [])
    .then(persist(6)).then(save(6, true))
    .then(delete(true)).then(delete(true))
    .expect(invariant and eventsDeletedTo == 4 and snapshots == Set(5, 6) and requests == [])

  // The period that ends at 6 is skipped, and the one that ends at 8 covers it.
  run deletionsSkipPeriodTest = init
    .then(configure(2, 1, true, false))
    .then(persist(2)).then(save(2, true))
    .then(persist(4)).then(save(4, true))
    .then(persist(6))
    .expect(invariant and not(recommended))
    .then(delete(true)).then(delete(true))
    .then(persist(8))
    .expect(invariant and recommended)
    .then(save(8, true))
    .then(delete(true)).then(delete(true))
    .expect(invariant and eventsDeletedTo == 6 and snapshots == Set(8) and requests == [])

  // The snapshot at 2 is still due when the next period ends.
  run dueSnapshotSkipsPeriodTest = init
    .then(configure(2, 1, true, false))
    .then(persist(2)).then(persist(4))
    .then(save(2, true))
    .expect(invariant and not(recommended))
    .then(save(4, true))
    .expect(invariant and requests == [])
    .then(persist(6)).then(save(6, true))
    .expect(invariant and requests == [{ kind: "events", bound: 4 }])

  // One write ends the periods at 2 and 4. The snapshot at 3 is older than the one that is due.
  run twoPeriodsInOneWriteTest = init
    .then(configure(2, 1, true, false))
    .then(persist(4)).then(save(3, true))
    .expect(invariant and recommended and requests == [])
    .then(save(4, true))
    .expect(invariant and not(recommended) and requests == [{ kind: "events", bound: 2 }])

  // The host saves the snapshot that was due at 4 one event later.
  run laterSnapshotAnswersTest = init
    .then(configure(2, 1, true, false))
    .then(persist(4)).then(persist(5)).then(save(5, true))
    .expect(invariant and not(recommended) and requests == [{ kind: "events", bound: 3 }])

  // The snapshot at 3 is the application's own.
  run ownSnapshotTest = init
    .then(configure(2, 1, true, false))
    .then(persist(2)).then(save(2, true))
    .then(persist(3)).then(save(3, true))
    .expect(invariant and requests == [] and snapshots == Set(2, 3))
    .then(persist(4)).then(save(4, true))
    .then(delete(true)).then(delete(true))
    .expect(invariant and eventsDeletedTo == 2 and snapshots == Set(2, 3, 4) and requests == [])

  run keepEventsTest = init
    .then(configure(2, 1, false, false))
    .then(persist(2)).then(save(2, true))
    .then(persist(4)).then(save(4, true))
    .then(persist(6))
    .expect(invariant and not(recommended))
    .then(delete(true))
    .expect(invariant and eventsDeletedTo == 0 and snapshots == Set(4) and requests == [])

  run onlyOneSnapshotTest = init
    .then(configure(2, 1, true, true))
    .then(persist(2)).then(save(2, true)).then(delete(true))
    .then(persist(4)).then(save(4, true)).then(delete(true))
    .expect(invariant and eventsDeletedTo == 4 and snapshots == Set(4) and requests == [])

  run onlyOneKeepsEventsTest = init
    .then(configure(2, 1, false, true))
    .then(persist(2)).then(save(2, true))
    .then(persist(4)).then(save(4, true))
    .expect(invariant and eventsDeletedTo == 0 and snapshots == Set(4) and requests == [])

  // The events are gone, but their snapshots stay until the next period ends.
  run recoveryIgnoresDeletionTest = init
    .then(configure(2, 1, true, false))
    .then(persist(2)).then(save(2, true))
    .then(persist(4)).then(save(4, true))
    .then(restart).then(delete(true))
    .expect(invariant and eventsDeletedTo == 2 and snapshots == Set(2, 4) and requests == [])
    .then(recovered).then(persist(6))
    .expect(invariant and recommended)
    .then(save(6, true))
    .then(delete(true)).then(delete(true))
    .expect(invariant and eventsDeletedTo == 4 and snapshots == Set(4, 6) and requests == [])

  // The snapshot at 4 was due before the restart. Afterwards it is no answer to retention.
  run restartForgetsDueSnapshotTest = init
    .then(configure(2, 1, true, false))
    .then(persist(4)).then(restart)
    .expect(invariant and not(recommended))
    .then(recovered).then(save(4, true))
    .expect(invariant and requests == [])
    .then(persist(6))
    .expect(invariant and recommended)

  // An answer from before the restart ends the wait for the deletions of the period at 6.
  run lateAnswerTest = init
    .then(configure(2, 1, true, false))
    .then(persist(2)).then(save(2, true))
    .then(persist(4)).then(save(4, true))
    .then(restart).then(recovered).then(persist(6))
    .expect(invariant and recommended)
    .then(delete(true)).then(save(6, true))
    .expect(invariant and requests == [{ kind: "snapshots", bound: 1 }, { kind: "events", bound: 4 }])
    .then(delete(true)).then(persist(8))
    .expect(invariant and recommended and requests == [{ kind: "events", bound: 4 }])

  // The failed deletion was asked for before the restart. It ends the retention that waits for the
  // snapshot at 6, so that the period at 8 is not skipped.
  run lateFailureDuringSaveTest = init
    .then(configure(2, 1, true, false))
    .then(persist(2)).then(save(2, true))
    .then(persist(4)).then(save(4, true))
    .then(restart).then(recovered).then(persist(6))
    .then(delete(false))
    .expect(invariant and recommended and requests == [])
    .then(save(6, true)).then(persist(8))
    .expect(invariant and recommended and requests == [{ kind: "events", bound: 4 }])

  // Recovery that replayed at least one full period recommends a snapshot whose save deletes nothing.
  run recoveryFullPeriodRecommendsSnapshotNoDeleteTest = init
    .then(configure(2, 1, true, false))
    .then(persist(4))
    .then(restart)
    .then(recoveredWith(4))
    .expect(invariant and recommended and requests == [])
    .then(save(4, true))
    .expect(invariant and not(recommended) and requests == [] and eventsDeletedTo == 0)
    .then(persist(6))
    .expect(invariant and recommended)
    .then(save(6, true))
    .expect(invariant and requests == [{ kind: "events", bound: 4 }])

  // Recovery that replayed fewer than one period recommends no snapshot.
  run recoveryShortReplayRecommendsNoneTest = init
    .then(configure(2, 1, true, false))
    .then(persist(2))
    .then(restart)
    .then(recoveredWith(1))
    .expect(invariant and not(recommended) and requests == [])
}
