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

// How a journal actor replays events in batches (#2587). Internal model.
//
// Pekko v2.0.0 source:
//   persistence/src/main/scala/org/apache/pekko/persistence/journal/AsyncWriteJournal.scala
//     101-166    a new replay of an actor cancels its old one, and a cancelled one has no session
//     176-224    a batch, and the start of a replay under a number of its own
//     378-418    a call that ends is looked up by that number, and so is an acknowledgement
//     541-575    the forwarder that a replay sends through, which stops with it
//
// Deliberate changes to Pekko's sequence:
//   - One persistent actor, the events 1 to 3, and batches of two events.
//   - The replays that go on without batches and the replay filter are not modelled.
//   - A replay is numbered from 1 here. The code counts for all journals of a process, as Pekko does.
module persistence_journal_replays {
  // The last action with its arguments, so that a replay can repeat it.
  type Action =
    | Init
    | Start
    | EndCall({ call: int, succeeds: bool })
    | Acknowledge({ replay: int })
    | Cancel
    | Crash

  pure val LAST_EVENT = 3
  pure val BATCH_SIZE = 2
  pure val MAX_REPLAYS = 3

  // A call of the plugin: it reads the highest sequence number, or the events from `from` on.
  type Call = { replay: int, from: int, ended: bool }
  pure val HIGHEST = 0

  // What the actor hears: an event, the end of a batch, or the end of the replay.
  type Heard = { what: str, number: int }

  // `phase` is "none", "reading" or "waiting", for the actor to acknowledge.
  type Session = { replay: int, phase: str, next: int }
  pure val NO_SESSION: Session = { replay: 0, phase: "none", next: 0 }

  type Journal = {
    lastReplay: int, session: Session, calls: List[Call], heard: List[Heard],
    // Since the start of the last replay.
    shown: List[int], acknowledged: int,
    // The replays that the actor can acknowledge, and how many it has started.
    ready: Set[int], started: int,
  }

  var lastAction: Action
  var journal: Journal
  // What a replay compares: where each call of the plugin began to read, and what the actor heard.
  var calls: List[int]
  var heard: List[Heard]

  pure def call(journal: Journal, from: int): Journal = {
    ...journal,
    calls: journal.calls.append({ replay: journal.session.replay, from: from, ended: false }),
    session: { ...journal.session, phase: "reading" },
  }

  pure def hear(journal: Journal, what: str, number: int): Journal =
    { ...journal, heard: journal.heard.append({ what: what, number: number }) }

  pure def endReplay(journal: Journal, what: str): Journal =
    { ...hear(journal, what, 0), session: NO_SESSION }

  // The events of a batch, and then its end or that of the replay.
  pure def endBatch(journal: Journal, from: int): Journal = {
    val batchEnd = if (from + BATCH_SIZE - 1 < LAST_EVENT) from + BATCH_SIZE - 1 else LAST_EVENT
    val told = range(1, LAST_EVENT + 1).foldl(journal, (before, event) =>
      if (event >= from and event <= batchEnd)
        { ...hear(before, "event", event), shown: before.shown.append(event) }
      else before)
    if (batchEnd >= LAST_EVENT) endReplay(told, "success")
    else {
      ...hear(told, "ready", 0),
      session: { ...told.session, phase: "waiting", next: batchEnd + 1 },
      ready: told.ready.union(Set(told.session.replay)),
    }
  }

  // --- actions ---

  action become(after: Journal): bool = all {
    journal' = after,
    calls' = after.calls.foldl(List(), (froms, entry) => froms.append(entry.from)),
    heard' = after.heard,
  }

  action init = all {
    lastAction' = Init,
    become({
      lastReplay: 0, session: NO_SESSION, calls: List(), heard: List(),
      shown: List(), acknowledged: 0, ready: Set(), started: 0,
    }),
  }

  action start = {
    val replay = journal.lastReplay + 1
    val begun = {
      ...journal,
      lastReplay: replay, session: { replay: replay, phase: "reading", next: 1 },
      shown: List(), acknowledged: 0, started: journal.started + 1,
    }
    all {
      journal.started < MAX_REPLAYS,
      lastAction' = Start,
      become(call(begun, HIGHEST)),
    }
  }

  // A call of a replay that is over tells nobody anything.
  action endCall(number: int, succeeds: bool): bool = {
    val ended = journal.calls[number]
    val after = { ...journal, calls: journal.calls.replaceAt(number, { ...ended, ended: true }) }
    all {
      not(ended.ended),
      lastAction' = EndCall({ call: number, succeeds: succeeds }),
      become(
        if (ended.replay != journal.session.replay) after
        else if (not(succeeds)) endReplay(after, "failure")
        else if (ended.from == HIGHEST) call(after, 1)
        else endBatch(after, ended.from)),
    }
  }

  action acknowledge(replay: int): bool = {
    val counts = replay == journal.session.replay and journal.session.phase == "waiting"
    val counted = { ...journal, acknowledged:
      if (replay == journal.session.replay) journal.acknowledged + 1 else journal.acknowledged }
    all {
      journal.ready.contains(replay),
      lastAction' = Acknowledge({ replay: replay }),
      become(if (counts) call(counted, journal.session.next) else journal),
    }
  }

  action cancel = all {
    journal.session != NO_SESSION,
    lastAction' = Cancel,
    become({ ...journal, session: NO_SESSION }),
  }

  // The journal restarts. The calls of the plugin go on.
  action crash = all {
    journal.session != NO_SESSION,
    lastAction' = Crash,
    become({ ...journal, session: NO_SESSION }),
  }

  action step = any {
    start,
    {
      nondet number = oneOf(journal.calls.indices())
      nondet succeeds = oneOf(Set(true, false))
      endCall(number, succeeds)
    },
    {
      nondet replay = oneOf(journal.ready)
      acknowledge(replay)
    },
    cancel,
    crash,
  }

  // --- invariants ---

  def callsOf(replay: int): Set[int] =
    journal.calls.indices().filter(number => journal.calls[number].replay == replay)

  val oneCallAtATime = {
    val running = callsOf(journal.session.replay).filter(number => not(journal.calls[number].ended))
    journal.session != NO_SESSION implies running.size() == (if (journal.session.phase == "reading") 1 else 0)
  }

  val batchesAreAcknowledged = journal.session != NO_SESSION implies
    callsOf(journal.session.replay).filter(number => journal.calls[number].from != HIGHEST).size()
      <= journal.acknowledged + 1

  val eachEventOnceAndInOrder = journal.shown.indices().forall(place => journal.shown[place] == place + 1)

  // With the events in order, the last one is there only when all are.
  val successMeansAllEvents = heard.indices().forall(place => heard[place].what == "success" implies
    place > 0 and heard[place - 1] == { what: "event", number: LAST_EVENT })

  val invariant = and {
    oneCallAtATime,
    batchesAreAcknowledged,
    eachEventOnceAndInOrder,
    successMeansAllEvents,
  }

  // --- runs ---

  run batchesWaitForTheirAcknowledgementTest = init
    .then(start)
    .then(endCall(0, true))
    .then(endCall(1, true))
    .expect(invariant and calls == List(0, 1) and heard.length() == 3)
    .then(acknowledge(1))
    .expect(invariant and calls == List(0, 1, 3))
    .then(endCall(2, true))
    .expect(invariant and heard[3] == { what: "event", number: 3 } and heard[4].what == "success")

  run repeatedAcknowledgementIsStaleTest = init
    .then(start)
    .then(endCall(0, true))
    .then(endCall(1, true))
    .then(acknowledge(1))
    .then(acknowledge(1))
    .expect(invariant and calls == List(0, 1, 3))

  // The new replay of the actor waits for an acknowledgement of its own.
  run oldAcknowledgementIsStaleTest = init
    .then(start)
    .then(endCall(0, true))
    .then(endCall(1, true))
    .then(start)
    .then(endCall(2, true))
    .then(endCall(3, true))
    .then(acknowledge(1))
    .expect(invariant and calls == List(0, 1, 0, 1))
    .then(acknowledge(2))
    .expect(invariant and calls == List(0, 1, 0, 1, 3))

  // The number of a replay is not used again, also not by a journal that has restarted.
  run callOfAnEarlierJournalIsIgnoredTest = init
    .then(start)
    .then(crash)
    .then(start)
    .then(endCall(0, true))
    .expect(invariant and calls == List(0, 0) and heard == List())
    .then(endCall(1, true))
    .expect(invariant and calls == List(0, 0, 1))

  run cancelledReplayIsSilentTest = init
    .then(start)
    .then(endCall(0, true))
    .then(cancel)
    .then(endCall(1, true))
    .expect(invariant and heard == List())

  run failedCallEndsTheReplayTest = init
    .then(start)
    .then(endCall(0, true))
    .then(endCall(1, true))
    .then(acknowledge(1))
    .then(endCall(2, false))
    .expect(invariant and heard.length() == 4 and heard[3].what == "failure" and journal.session == NO_SESSION)
}
