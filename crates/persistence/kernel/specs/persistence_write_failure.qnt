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

// What a persistent actor does after a write that may have been stored (#2400).
//
// Pekko v2.0.0 source:
//   persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala
//     92       a new writerUuid for each instance
//     309-313  stashed commands go back to the mailbox when the actor stops
//     893-900  a rejected event does not stop the actor
//     901-908  a failed write always stops the actor
//   persistence/src/main/scala/org/apache/pekko/persistence/journal/AsyncWriteJournal.scala
//     500-506  a journal should read the highest number after every outstanding write
//   persistence/src/main/scala/org/apache/pekko/persistence/journal/ReplayFilter.scala
//     90-155   which replayed records are discarded
//   persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/
//     EventSourcedBehaviorImpl.scala:72, 199, 253, 299-301
//              the typed actor can restart with a backoff, and takes a new writer each time
//   actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala
//     189-201  each delay is twice the one before, up to the maximum
//
// Deliberate differences from Pekko:
//   - The kernel actor can restart with a backoff, like the typed actor. The default is to stop.
//   - A delay has no random part, because the kernel has no source of randomness.
//   - It returns a command to stop or to wait, and the host carries it out.
//   - A successful write resets the number of restarts. Pekko resets it after a time, and the
//     kernel has no clock.
//   - Commands that arrive while the actor waits for a restart are discarded.
//
// `persistence_replay_filter` compares the whole filter with Pekko. `survivors` is its default
// mode with an unlimited window and memory of writers: these histories stay far below the 100
// records and 10 writers of the default configuration.
module persistence_write_failure {
  type Row = { seq: int, writer: int, event: int }
  type Actor = {
    policy: str,
    maxRestarts: int,
    phase: str,
    stopRequested: bool,
    writer: int,
    lastSeq: int,
    restarts: int,
    delay: int,
    writing: Row,
    // The events that the running actor has applied.
    state: List[Row],
  }
  // `late` holds the rows that were stored after an actor with a newer writer had recovered.
  type Journal = { rows: List[Row], unfinished: List[Row], late: Set[Row], from: int, events: int }
  type Commands = {
    next: int,
    stash: List[int],
    handled: List[int],
    unhandled: List[int],
    discarded: List[int],
    handledWhile: str,
  }

  // The last action with its arguments, so that a replay can repeat it.
  type Action =
    | Init
    | Start({ policy: str, maxRestarts: int })
    | Persist
    | Confirm
    | Reject
    | FailWrite({ record: str })
    | FinishLateWrite
    | Restart({ newWriter: bool })
    | RequestStop
    | ReplaceActor
    | SaveSnapshot({ deleteEvents: bool })
    | SendCommand
    | Unstash
    | TakeUnhandled
    | Recover

  var lastAction: Action
  var actor: Actor
  var journal: Journal
  var commands: Commands
  // What a replay compares, together with `commands`.
  var phase: str
  var attempt: int
  var delay: int
  var lastSeq: int
  var outcome: str
  var recovered: List[Row]

  pure val noRow: Row = { seq: 0, writer: 0, event: 0 }

  // Doubling the minimum passes the maximum, so the second failure in a row already reaches it.
  // Lean proves the doubling for every minimum and maximum.
  pure val minDelay: int = 2
  pure val maxDelay: int = 3

  // --- replay ---

  type Replay = { kept: List[Row], old: Set[int], writer: int, seq: int }

  pure def replayRow(r: Replay, row: Row): Replay =
    if (r.old.contains(row.writer)) r
    else if (row.writer == r.writer)
      if (row.seq < r.seq) r else { ...r, kept: r.kept.append(row), seq: row.seq }
    else {
      kept: r.kept.select(k => k.seq < row.seq).append(row),
      old: r.old.union(Set(r.writer)),
      writer: row.writer,
      seq: row.seq,
    }

  // Writer 0 does not exist, so the first record always starts a new writer.
  pure def survivors(rows: List[Row]): List[Row] =
    rows.foldl({ kept: [], old: Set(), writer: 0, seq: 0 }, (r, row) => replayRow(r, row)).kept

  pure def replayable(j: Journal): List[Row] = j.rows.select(row => row.seq > j.from)

  pure def highest(j: Journal): int = j.rows.foldl(j.from, (top, row) => if (row.seq > top) row.seq else top)

  pure def holds(rows: List[Row], row: Row): bool = rows.indices().exists(i => rows[i] == row)

  // --- actor ---

  pure def begin(a: Actor, j: Journal): Actor = {
    ...a,
    phase: "ready",
    stopRequested: false,
    writer: a.writer + 1,
    lastSeq: highest(j),
    state: survivors(replayable(j)),
  }

  pure def mayRestart(a: Actor): bool = and {
    a.policy == "restart",
    not(a.stopRequested),
    a.maxRestarts == 0 or a.restarts < a.maxRestarts,
  }

  pure def nextDelay(a: Actor): int =
    if (a.restarts == 0) minDelay
    else if (2 * a.delay > maxDelay) maxDelay
    else 2 * a.delay

  pure def afterFailure(a: Actor): Actor =
    if (mayRestart(a)) { ...a, phase: "waiting", restarts: a.restarts + 1, delay: nextDelay(a) }
    else { ...a, phase: "stopped" }

  pure def afterWrite(a: Actor): str = if (a.stopRequested) "stopping" else "ready"

  action become(by: Action, a: Actor, j: Journal, c: Commands, result: str): bool = all {
    lastAction' = by,
    actor' = a,
    journal' = j,
    commands' = c,
    phase' = a.phase,
    attempt' = if (a.phase == "waiting") a.restarts else 0,
    delay' = if (a.phase == "waiting") a.delay else 0,
    lastSeq' = a.lastSeq,
    outcome' = result,
    recovered' = recovered,
  }

  action init = all {
    lastAction' = Init,
    actor' = {
      policy: "none", maxRestarts: 0, phase: "none", stopRequested: false,
      writer: 0, lastSeq: 0, restarts: 0, delay: 0, writing: noRow, state: [],
    },
    journal' = { rows: [], unfinished: [], late: Set(), from: 0, events: 0 },
    commands' = { next: 1, stash: [], handled: [], unhandled: [], discarded: [], handledWhile: "ready" },
    phase' = "none",
    attempt' = 0,
    delay' = 0,
    lastSeq' = 0,
    outcome' = "init",
    recovered' = [],
  }

  // "default" is `PersistenceConfig::new` without a change.
  action start(policy: str, maxRestarts: int): bool = all {
    actor.phase == "none",
    become(
      Start({ policy: policy, maxRestarts: maxRestarts }),
      begin({ ...actor, policy: policy, maxRestarts: maxRestarts }, journal), journal, commands, "recovered"
    ),
  }

  action persist = {
    val row = { seq: actor.lastSeq + 1, writer: actor.writer, event: journal.events + 1 }
    all {
      actor.phase == "ready",
      become(
        Persist, { ...actor, phase: "persisting", writing: row },
        { ...journal, events: row.event }, commands, "writing"
      ),
    }
  }

  action confirm = all {
    actor.phase == "persisting",
    become(
      Confirm,
      {
        ...actor, phase: afterWrite(actor), lastSeq: actor.writing.seq,
        restarts: 0, state: actor.state.append(actor.writing),
      },
      { ...journal, rows: journal.rows.append(actor.writing) }, commands, "persisted"
    ),
  }

  action reject = all {
    actor.phase == "persisting",
    become(Reject, { ...actor, phase: afterWrite(actor), lastSeq: actor.writing.seq }, journal, commands, "rejected"),
  }

  // The write times out. The journal has stored it, stores it later, or never stores it.
  action failWrite(record: str): bool = {
    val after =
      if (record == "stored") { ...journal, rows: journal.rows.append(actor.writing) }
      else if (record == "late") { ...journal, unfinished: journal.unfinished.append(actor.writing) }
      else journal
    all {
      actor.phase == "persisting",
      become(FailWrite({ record: record }), afterFailure(actor), after, commands, "failed"),
    }
  }

  action finishLateWrite = all {
    journal.unfinished.length() > 0,
    val stored = journal.unfinished.head()
    become(
      FinishLateWrite, actor,
      {
        ...journal, rows: journal.rows.append(stored), unfinished: journal.unfinished.tail(),
        late: if (stored.writer < actor.writer) journal.late.union(Set(stored)) else journal.late,
      },
      commands, "late"
    ),
  }

  action restart = all {
    actor.phase == "waiting",
    become(Restart({ newWriter: true }), begin(actor, journal), journal, commands, "recovered"),
  }

  action restartAsSameWriter = all {
    actor.phase == "waiting",
    become(Restart({ newWriter: false }), actor, journal, commands, "sameWriter"),
  }

  action requestStop = all {
    actor.phase == "ready" or actor.phase == "persisting" or actor.phase == "waiting",
    become(
      RequestStop,
      if (actor.phase == "persisting") { ...actor, stopRequested: true } else { ...actor, phase: "stopping" },
      journal, commands, "stopRequested"
    ),
  }

  // The host creates a new actor for the same persistence ID.
  action replaceActor = all {
    actor.phase == "stopping" or actor.phase == "stopped",
    commands.stash.length() == 0,
    become(ReplaceActor, begin({ ...actor, restarts: 0 }, journal), journal, commands, "recovered"),
  }

  action saveSnapshot(deleteEvents: bool): bool = all {
    actor.phase == "ready",
    actor.lastSeq > journal.from,
    become(
      SaveSnapshot({ deleteEvents: deleteEvents }), actor, { ...journal, from: actor.lastSeq }, commands, "snapshot"
    ),
  }

  action sendCommand = {
    val id = commands.next
    val sent = { ...commands, next: id + 1 }
    all {
      actor.phase != "none",
      become(
        SendCommand, actor, journal,
        if (actor.phase == "ready") { ...sent, handled: sent.handled.append(id) }
        else if (actor.phase == "persisting" and not(actor.stopRequested)) { ...sent, stash: sent.stash.append(id) }
        else { ...sent, discarded: sent.discarded.append(id) },
        "sent"
      ),
    }
  }

  action unstash = all {
    actor.phase == "ready",
    commands.stash.length() > 0,
    become(
      Unstash, actor, journal,
      { ...commands, stash: commands.stash.tail(), handled: commands.handled.append(commands.stash.head()) }, "unstashed"
    ),
  }

  action takeUnhandled = {
    val stops = actor.phase == "stopping" or actor.phase == "stopped"
    all {
      actor.phase != "none",
      become(
        TakeUnhandled, actor, journal,
        if (stops) { ...commands, stash: [], unhandled: commands.unhandled.concat(commands.stash) } else commands,
        if (stops and commands.stash.length() > 0) "taken" else "nothing"
      ),
    }
  }

  // Another actor recovers from the same journal and shows what it applies.
  action recover = all {
    actor.phase != "none",
    lastAction' = Recover,
    actor' = actor,
    journal' = journal,
    commands' = commands,
    phase' = phase,
    attempt' = attempt,
    delay' = delay,
    lastSeq' = lastSeq,
    outcome' = "shown",
    recovered' = survivors(replayable(journal)),
  }

  action step = any {
    any { start("default", 0), start("restart", 0), start("restart", 1) },
    persist,
    confirm,
    reject,
    any { failWrite("stored"), failWrite("late"), failWrite("lost") },
    finishLateWrite,
    restart,
    restartAsSameWriter,
    requestStop,
    replaceActor,
    any { saveSnapshot(true), saveSnapshot(false) },
    sendCommand,
    unstash,
    takeUnhandled,
    recover,
  }

  // --- invariants ---

  val defaultStops = actor.policy == "default" implies phase != "waiting"

  val failureEndsIncarnation = outcome == "failed" implies phase == "waiting" or phase == "stopped"

  val rejectionKeepsAlive = outcome == "rejected" implies phase == "ready" or phase == "stopping"

  val restartsWithinLimit = actor.maxRestarts > 0 implies actor.restarts <= actor.maxRestarts

  val delayWithinBounds = phase == "waiting" implies minDelay <= delay and delay <= maxDelay

  val delayReachesMaximum = attempt > 1 implies delay == maxDelay

  val successResetsRestarts = outcome == "persisted" implies actor.restarts == 0

  // No journal can hold two different records with the same writer and number.
  val writerAndNumberAreUnique = {
    val rows = journal.rows.concat(journal.unfinished)
    rows.indices().forall(i => rows.indices().forall(j =>
      i < j implies rows[i].writer != rows[j].writer or rows[i].seq != rows[j].seq))
  }

  // A late record can remove events in two ways. It follows a record of a newer writer, or a record
  // with the same or a higher number, which the newer actor may have recovered without writing
  // anything yet. Replay recognizes it only after an earlier record of the same writer
  // (ReplayFilter.scala:109-152).
  val lateRecordsAreRecognizable = {
    val rows = replayable(journal)
    rows.indices().forall(i => and {
      journal.late.contains(rows[i]),
      rows.indices().exists(j => j < i and (rows[j].writer > rows[i].writer or rows[j].seq >= rows[i].seq)),
    } implies rows.indices().exists(j => j < i and rows[j].writer == rows[i].writer))
  }

  // Under that precondition a recovery applies every event that the running actor has applied,
  // and one event for each number. The runs below show the five cases without it.
  val recoveryKeepsAppliedEvents = lateRecordsAreRecognizable implies {
    val applied = survivors(replayable(journal))
    and {
      actor.state.indices().forall(i => actor.state[i].seq > journal.from implies applied.holds(actor.state[i])),
      applied.indices().forall(i => i > 0 implies applied[i - 1].seq < applied[i].seq),
    }
  }

  val everyCommandHasOnePlace = {
    val placed = commands.handled.concat(commands.stash).concat(commands.unhandled).concat(commands.discarded)
    and {
      placed.length() == commands.next - 1,
      1.to(commands.next - 1).forall(id => placed.indices().exists(i => placed[i] == id)),
    }
  }

  val onlyReadyActorHandles = commands.handledWhile == "ready"

  val handoverOnlyWhenStopping = outcome == "taken" implies phase == "stopping" or phase == "stopped"

  val stoppingHandsOverEverything =
    outcome == "nothing" and (phase == "stopping" or phase == "stopped") implies commands.stash.length() == 0

  val handoverKeepsOrder =
    commands.unhandled.indices().forall(i => i > 0 implies commands.unhandled[i - 1] < commands.unhandled[i])

  val invariant = and {
    defaultStops,
    failureEndsIncarnation,
    rejectionKeepsAlive,
    restartsWithinLimit,
    delayWithinBounds,
    delayReachesMaximum,
    successResetsRestarts,
    writerAndNumberAreUnique,
    recoveryKeepsAppliedEvents,
    everyCommandHasOnePlace,
    onlyReadyActorHandles,
    handoverOnlyWhenStopping,
    stoppingHandsOverEverything,
    handoverKeepsOrder,
  }

  // --- runs ---

  pure def row(seq: int, writer: int, event: int): Row = { seq: seq, writer: writer, event: event }

  run defaultStopsTest = init
    .then(start("default", 0))
    .then(persist)
    .then(sendCommand)
    .then(sendCommand)
    .then(failWrite("lost"))
    .then(sendCommand)
    .then(takeUnhandled)
    .then(takeUnhandled)
    .then(replaceActor)
    .then(persist)
    .then(confirm)
    .then(recover)
    .expect(and {
      invariant,
      phase == "ready",
      commands.unhandled == [1, 2],
      commands.discarded == [3],
      recovered == [row(1, 2, 2)],
    })

  // Three short runs that end at the action a broken version changes, so that it still finishes them.

  run failureStopsTest = init
    .then(start("default", 0))
    .then(persist)
    .then(sendCommand)
    .then(failWrite("lost"))
    .expect(invariant and phase == "stopped")

  run rejectionGoesOnTest = init
    .then(start("default", 0))
    .then(persist)
    .then(reject)
    .expect(invariant and phase == "ready")

  run successAllowsRestartTest = init
    .then(start("restart", 1))
    .then(persist)
    .then(failWrite("lost"))
    .then(restart)
    .then(persist)
    .then(confirm)
    .then(persist)
    .then(failWrite("lost"))
    .expect(invariant and phase == "waiting")

  run rejectionKeepsActorTest = init
    .then(start("default", 0))
    .then(persist)
    .then(sendCommand)
    .then(reject)
    .then(takeUnhandled)
    .then(unstash)
    .then(persist)
    .then(confirm)
    .then(recover)
    .expect(invariant and phase == "ready" and commands.handled == [1] and recovered == [row(2, 1, 2)])

  run restartWithLateWriteTest = init
    .then(start("restart", 0))
    .then(persist)
    .then(confirm)
    .then(persist)
    .then(sendCommand)
    .then(failWrite("late"))
    .then(takeUnhandled)
    .then(restartAsSameWriter)
    .then(restart)
    .then(unstash)
    .then(persist)
    .then(confirm)
    .then(finishLateWrite)
    .then(recover)
    .expect(and {
      invariant,
      lateRecordsAreRecognizable,
      commands.handled == [1],
      recovered == [row(1, 1, 1), row(2, 2, 3)],
    })

  run storedBeforeTimeoutTest = init
    .then(start("restart", 0))
    .then(persist)
    .then(failWrite("stored"))
    .then(restart)
    .then(persist)
    .then(confirm)
    .then(recover)
    .expect(invariant and lastSeq == 2 and recovered == [row(1, 1, 1), row(2, 2, 2)])

  run restartLimitTest = init
    .then(start("restart", 1))
    .then(persist)
    .then(failWrite("lost"))
    .then(restart)
    .then(persist)
    .then(confirm)
    .then(persist)
    .then(failWrite("lost"))
    .then(restart)
    .then(persist)
    .then(failWrite("lost"))
    .expect(invariant and phase == "stopped")

  run delayDoublesUpToMaximumTest = init
    .then(start("restart", 0))
    .then(persist)
    .then(failWrite("lost"))
    .then(restart)
    .then(persist)
    .then(failWrite("lost"))
    .then(restart)
    .then(persist)
    .then(failWrite("lost"))
    .expect(invariant and phase == "waiting" and attempt == 3 and delay == 3)

  run stopWhileWaitingTest = init
    .then(start("restart", 0))
    .then(persist)
    .then(sendCommand)
    .then(failWrite("lost"))
    .then(takeUnhandled)
    .then(requestStop)
    .then(takeUnhandled)
    .expect(invariant and phase == "stopping" and attempt == 0 and commands.unhandled == [1])

  run stopWhilePersistingTest = init
    .then(start("restart", 0))
    .then(persist)
    .then(sendCommand)
    .then(requestStop)
    .then(sendCommand)
    .then(failWrite("lost"))
    .then(takeUnhandled)
    .expect(invariant and phase == "stopped" and commands.unhandled == [1] and commands.discarded == [2])

  run stopWhenReadyTest = init
    .then(start("default", 0))
    .then(persist)
    .then(sendCommand)
    .then(confirm)
    .then(requestStop)
    .then(takeUnhandled)
    .expect(invariant and phase == "stopping" and commands.unhandled == [1])

  // Five histories in which replay takes a late record for a newer writer and drops events that
  // were confirmed or recovered. Pekko does the same. Only the journal can prevent them.

  run lateFirstEventTest = init
    .then(start("restart", 0))
    .then(persist)
    .then(failWrite("late"))
    .then(restart)
    .then(persist)
    .then(confirm)
    .then(persist)
    .then(confirm)
    .then(finishLateWrite)
    .then(recover)
    .expect(invariant and not(lateRecordsAreRecognizable) and recovered == [row(1, 1, 1)])

  run lateAfterSnapshotTest = init
    .then(start("restart", 0))
    .then(persist)
    .then(confirm)
    .then(saveSnapshot(false))
    .then(persist)
    .then(failWrite("late"))
    .then(restart)
    .then(persist)
    .then(confirm)
    .then(finishLateWrite)
    .then(recover)
    .expect(invariant and not(lateRecordsAreRecognizable) and recovered == [row(2, 1, 2)])

  run lateAfterDeletionTest = init
    .then(start("restart", 0))
    .then(persist)
    .then(confirm)
    .then(saveSnapshot(true))
    .then(persist)
    .then(failWrite("late"))
    .then(restart)
    .then(persist)
    .then(confirm)
    .then(finishLateWrite)
    .then(recover)
    .expect(invariant and not(lateRecordsAreRecognizable) and recovered == [row(2, 1, 2)])

  run lateFirstWriteOfRestartedActorTest = init
    .then(start("restart", 0))
    .then(persist)
    .then(confirm)
    .then(persist)
    .then(failWrite("lost"))
    .then(restart)
    .then(persist)
    .then(failWrite("late"))
    .then(restart)
    .then(persist)
    .then(confirm)
    .then(persist)
    .then(confirm)
    .then(finishLateWrite)
    .then(recover)
    .expect(invariant and not(lateRecordsAreRecognizable) and recovered == [row(1, 1, 1), row(2, 2, 3)])

  // The third actor has recovered the late event of the first, and has written nothing yet.
  run lateAfterRecoveredLateWriteTest = init
    .then(start("restart", 0))
    .then(persist)
    .then(failWrite("late"))
    .then(restart)
    .then(finishLateWrite)
    .then(persist)
    .then(failWrite("late"))
    .then(restart)
    .then(finishLateWrite)
    .then(recover)
    .expect(and {
      invariant,
      not(lateRecordsAreRecognizable),
      actor.state == [row(1, 1, 1)],
      recovered == [row(1, 2, 2)],
    })
}
