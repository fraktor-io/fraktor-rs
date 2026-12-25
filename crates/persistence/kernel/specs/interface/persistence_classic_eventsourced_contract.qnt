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

// Contract of a classic Eventsourced persistent actor (#2798): in which order commands and handlers
// run while journal writes are pending, which deletions reach the journal, and when at-least-once
// deliveries go out.
//
// Pekko v2.0.0 source:
//   persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala
//     222-238    stashInternally with its overflow strategy, unstashInternally(all)
//     280-311    a restart returns the internal stash, then the user stash in front of it
//     362-367    flushJournalBatch: one write at a time
//     403-521    persist, persistAsync, deferAsync, defer: queued, or run at once when nothing is pending
//     536-544    deleteMessages asks the journal, or fails to self beyond lastSequenceNr
//     582-595    stash() refuses a journal response; unstashAll() goes in front of the internal stash
//     834-841    after recovery all stashed messages return to the mailbox
//     855-857    peekApplyHandler: the invocation stays pending while its handler runs
//     881-922    WriteMessageSuccess, WriteMessageRejected, LoopMessageSuccess, WriteMessagesSuccessful
//     941-965    processingCommands
//     972-993    persistingEvents
//   persistence/src/main/scala/org/apache/pekko/persistence/AtLeastOnceDelivery.scala
//     249-261    the redelivery timer: started when it is off, and cancelled
//     272-288    deliver sends at once after recovery
//     309-317    confirmDelivery; the last one cancels the timer
//     323-347    redeliverOverdue; send starts the timer
//     371-377    setDeliverySnapshot replaces the state and leaves the timer as it is
//     382-384    a restart cancels the timer
//     406-410    a tick is handled in every state of the actor
//   persistence/src/test/scala/org/apache/pekko/persistence/
//     PersistentActorSpec.scala, PersistentActorStashingSpec.scala, AtLeastOnceDeliverySpec.scala
//
// One action sends a command, or lets the journal answer its oldest write. The mailbox then runs
// until it is empty, so a write stays pending over the actions between. A restart recovers within
// the action that caused it, so the messages that recovery stashes are only counted against CAP.
//
// A tick moves the clock by a whole redeliver interval, so every unconfirmed delivery is overdue.
// Because setDeliverySnapshot starts no timer, what it restores after recovery waits for a timer that
// a deliver starts; see `restoreWaitsForATimerTest`.
//
// `processingCommands` pops an invocation without counting it down (961-964). When a persistAsync
// handler calls persist and its write completes before the next command, the count never returns to
// 0 and the actor stashes every later command. The model follows Pekko here; see
// `nestedPersistKeepsStashingTest`.
module persistence_classic_eventsourced {
  type Mode = ProcessingCommands | PersistingEvents

  // A command, or the invocation that waits for its event.
  // `seq` is the sequence number of its event, or the number a deletion reply names.
  type Item = { id: int, kind: str, stashing: bool, durable: bool, seq: int }

  type Message =
    | Command(Item)
    | WriteStarted
    | Handled(Item)
    | Rejected(Item)

  type Actor = {
    mode: Mode,
    mailbox: List[Message],
    internalStash: List[Item],
    userStash: List[Item],
    pending: List[Item],
    pendingStashing: int,
    journalBatch: List[Item],
    writing: bool,
    // The writes the journal has not answered, and whether their writer has restarted since.
    writes: List[{ stale: bool, items: List[Item] }],
    sequenceNr: int,
    lastSequenceNr: int,
    // The highest sequence number the journal has been given.
    stored: int,
    lastDeliveryId: int,
    unconfirmed: List[int],
    redelivering: bool,
    // What the user code saw.
    log: List[int],
    rejected: List[int],
    overflowed: int,
    restarts: int,
    deleted: List[int],
    refused: List[int],
    // What the destination got.
    delivered: List[int],
    // History for the invariant.
    released: Set[int],
    firstRuns: List[int],
    due: List[int],
    overtaken: bool,
    inlineDefers: Set[int],
    confirmed: Set[int],
  }

  type Obs = {
    log: List[int],
    rejected: List[int],
    overflowed: int,
    restarts: int,
    deleted: List[int],
    refused: List[int],
    unconfirmed: List[int],
    delivered: List[int],
  }

  type Action =
    | Init
    | Send({ id: int, kind: str })
    | AnswerWrite({ accept: bool })
    | Tick

  pure val CAP = 3
  pure val MAX_COMMANDS = 6
  // More messages than one action can make the actor handle.
  pure val TURNS = 14
  // What a command logs after its defer call, and the event a nested persist writes.
  pure val AFTER_DEFER = 100
  pure val NESTED = 200
  // Long.MaxValue, which deletes every message.
  pure val DELETE_ALL = 999
  // The one delivery in the snapshot that a restore sets.
  pure val RESTORED = 50
  pure val KINDS = Set(
    "persist", "persistAsync", "defer", "deferAsync", "stash", "unstashAll",
    "persistFail", "persistStash", "asyncPersist", "deleteLast", "deleteBeyond", "deleteAll",
    "deliver", "confirm", "restore"
  )

  var lastAction: Action
  var actor: Actor
  var nextId: int
  // Observable state compared during quint-connect replay.
  var obs: Obs

  pure val START: Actor = {
    mode: ProcessingCommands,
    mailbox: [],
    internalStash: [],
    userStash: [],
    pending: [],
    pendingStashing: 0,
    journalBatch: [],
    writing: false,
    writes: [],
    sequenceNr: 0,
    lastSequenceNr: 0,
    stored: 0,
    lastDeliveryId: 0,
    unconfirmed: [],
    redelivering: false,
    log: [],
    rejected: [],
    overflowed: 0,
    restarts: 0,
    deleted: [],
    refused: [],
    delivered: [],
    released: Set(),
    firstRuns: [],
    due: [],
    overtaken: false,
    inlineDefers: Set(),
    confirmed: Set(),
  }

  pure def command(id: int, kind: str): Item = { id: id, kind: kind, stashing: false, durable: false, seq: 0 }

  pure def commandsOf(items: List[Item]): List[Message] =
    items.foldl([], (acc, entry) => acc.append(Command(entry)))

  pure def note(a: Actor, value: int): Actor = { ...a, log: a.log.append(value) }

  pure def replies(items: List[Item], accept: bool): List[Message] =
    items.foldl([WriteStarted], (acc, entry) =>
      acc.append(if (accept or not(entry.durable)) Handled(entry) else Rejected(entry)))

  // 362-367. The journal answers at once when it has nothing to store.
  pure def flush(a: Actor): Actor =
    if (a.writing or a.journalBatch.length() == 0) a
    else if (a.journalBatch.select(entry => entry.durable).length() > 0)
      {
        ...a,
        writing: true,
        journalBatch: [],
        writes: a.writes.append({ stale: false, items: a.journalBatch }),
        stored: a.sequenceNr,
      }
    else { ...a, writing: true, journalBatch: [], mailbox: a.mailbox.concat(replies(a.journalBatch, true)) }

  // 403-521
  pure def enqueue(a: Actor, entry: Item): Actor = {
    val seq = if (entry.durable) a.sequenceNr + 1 else a.sequenceNr
    {
      ...a,
      sequenceNr: seq,
      pending: a.pending.append({ ...entry, seq: seq }),
      pendingStashing: if (entry.stashing) a.pendingStashing + 1 else a.pendingStashing,
      journalBatch: a.journalBatch.append({ ...entry, seq: seq }),
    }
  }

  pure def deferred(a: Actor, entry: Item): Actor =
    if (a.pending.length() == 0) { ...note(a, entry.id), inlineDefers: a.inlineDefers.union(Set(entry.id)) }
    else enqueue(a, entry)

  // 237-238
  pure def unstash(a: Actor, everything: bool): Actor = {
    val count = if (everything or a.internalStash.length() == 0) a.internalStash.length() else 1
    {
      ...a,
      mailbox: commandsOf(a.internalStash.slice(0, count)).concat(a.mailbox),
      internalStash: a.internalStash.slice(count, a.internalStash.length()),
    }
  }

  // 222-235 with ReplyToStrategy
  pure def stashInternally(a: Actor, entry: Item): Actor =
    if (a.internalStash.length() < CAP) { ...a, internalStash: a.internalStash.append(entry) }
    // The journal, not a client, gets the answer for a deletion reply.
    else if (isReply(entry)) a
    else { ...a, overflowed: a.overflowed + 1 }

  // The commands a run must not overtake: those that unstashAll() returned.
  pure def recordRun(a: Actor, entry: Item): Actor = {
    ...a,
    firstRuns: if (a.released.contains(entry.id)) a.firstRuns else a.firstRuns.append(entry.id),
    overtaken: a.overtaken or (a.due.length() > 0 and a.due[0] != entry.id),
    due: if (a.due.length() > 0) a.due.tail() else a.due,
  }

  // 536-544. The reply comes behind what the mailbox holds, and is received as a command.
  pure def delete(a: Actor, upTo: int): Actor = {
    val allowed = upTo == DELETE_ALL or upTo <= a.lastSequenceNr
    val reply = { ...command(0, if (allowed) "deleted" else "refused"), seq: upTo }
    { ...a, mailbox: a.mailbox.append(Command(reply)) }
  }

  // AtLeastOnceDelivery 272-288
  pure def deliver(a: Actor): Actor = {
    val id = a.lastDeliveryId + 1
    {
      ...a,
      lastDeliveryId: id,
      unconfirmed: a.unconfirmed.append(id),
      delivered: a.delivered.append(id),
      redelivering: true,
    }
  }

  // AtLeastOnceDelivery 309-317, for the oldest delivery
  pure def confirm(a: Actor): Actor =
    if (a.unconfirmed.length() == 0) a
    else {
      val left = a.unconfirmed.tail()
      {
        ...a,
        unconfirmed: left,
        redelivering: a.redelivering and left.length() > 0,
        confirmed: a.confirmed.union(Set(a.unconfirmed[0])),
      }
    }

  // AtLeastOnceDelivery 371-377
  pure def restore(a: Actor): Actor =
    { ...a, lastDeliveryId: RESTORED, unconfirmed: [RESTORED], confirmed: Set() }

  // AtLeastOnceDelivery 323-347 and 406-410
  pure def redeliver(a: Actor): Actor =
    if (a.redelivering) { ...a, delivered: a.delivered.concat(a.unconfirmed) } else a

  pure def isReply(entry: Item): bool = entry.kind == "deleted" or entry.kind == "refused"

  pure def receiveCommand(a: Actor, entry: Item): Actor =
    if (entry.kind == "deleted") { ...a, deleted: a.deleted.append(entry.seq) }
    else if (entry.kind == "refused") { ...a, refused: a.refused.append(entry.seq) }
    else if (entry.kind == "deleteLast") delete(a, a.lastSequenceNr)
    else if (entry.kind == "deleteBeyond") delete(a, a.lastSequenceNr + 1)
    else if (entry.kind == "deleteAll") delete(a, DELETE_ALL)
    else if (entry.kind == "deliver") deliver(a)
    else if (entry.kind == "confirm") confirm(a)
    else if (entry.kind == "restore") restore(a)
    else     if (entry.kind == "persist" or entry.kind == "persistFail" or entry.kind == "persistStash")
      enqueue(a, { ...entry, stashing: true, durable: true })
    else if (entry.kind == "persistAsync" or entry.kind == "asyncPersist")
      enqueue(a, { ...entry, stashing: false, durable: true })
    else if (entry.kind == "defer")
      note(deferred(a, { ...entry, stashing: true, durable: false }), AFTER_DEFER + entry.id)
    else if (entry.kind == "deferAsync")
      note(deferred(a, { ...entry, stashing: false, durable: false }), AFTER_DEFER + entry.id)
    else if (entry.kind == "stash")
      if (a.released.contains(entry.id)) note(a, entry.id)
      else { ...a, userStash: a.userStash.append(entry), released: a.released.union(Set(entry.id)) }
    else
      // 590-595
      {
        ...note(a, entry.id),
        internalStash: a.userStash.concat(a.internalStash),
        userStash: [],
        due: a.userStash.foldl([], (acc, stashed) => acc.append(stashed.id)).concat(a.due),
      }

  // 941-959
  pure def runCommand(a: Actor, entry: Item): Actor = {
    val flushed = flush(receiveCommand(if (isReply(entry)) a else recordRun(a, entry), entry))
    if (flushed.pendingStashing > 0) { ...flushed, mode: PersistingEvents } else unstash(flushed, false)
  }

  pure def runHandler(a: Actor, entry: Item): Actor =
    if (entry.kind == "persistStash")
      // 582-588: stash() fails, and the handler logs that.
      note(a, -entry.id)
    else if (entry.kind == "asyncPersist")
      enqueue(note(a, entry.id), { ...command(NESTED + entry.id, "persist"), stashing: true, durable: true })
    else note(a, entry.id)

  // 961-964 and 979-993
  pure def complete(a: Actor, failed: bool): Actor = {
    val popped = { ...a, pending: a.pending.tail() }
    if (a.mode == ProcessingCommands) unstash(popped, failed)
    else {
      val left = if (a.pending[0].stashing) a.pendingStashing - 1 else a.pendingStashing
      val counted = { ...popped, pendingStashing: left }
      if (left > 0) counted else unstash({ ...counted, mode: ProcessingCommands }, failed)
    }
  }

  // 280-311 and 834-841
  pure def restart(a: Actor): Actor = {
    val queued = a.mailbox.foldl([], (acc, message) => match message {
      | Command(entry) => acc.append(entry)
      | _ => acc
    })
    val waiting = a.userStash.concat(a.internalStash).concat(queued)
    val kept = if (waiting.length() > CAP) CAP else waiting.length()
    {
      ...a,
      mode: ProcessingCommands,
      mailbox: commandsOf(waiting.slice(0, kept)),
      internalStash: [],
      userStash: [],
      pending: [],
      pendingStashing: 0,
      journalBatch: [],
      writing: false,
      writes: a.writes.foldl([], (acc, write) => acc.append({ ...write, stale: true })),
      // The first incarnation's recovery finds what the journal was given.
      sequenceNr: a.stored,
      lastSequenceNr: a.stored,
      lastDeliveryId: 0,
      unconfirmed: [],
      redelivering: false,
      confirmed: Set(),
      overflowed: a.overflowed
        + waiting.slice(kept, waiting.length()).select(entry => not(isReply(entry))).length(),
      restarts: a.restarts + 1,
      due: [],
    }
  }

  // updateLastSequenceNr of 885 and 897; a deferred event carries no number of its own.
  pure def seen(a: Actor, entry: Item): Actor =
    if (entry.durable and entry.seq > a.lastSequenceNr) { ...a, lastSequenceNr: entry.seq } else a

  pure def handle(a: Actor, message: Message): Actor = match message {
    | Command(entry) => if (a.mode == PersistingEvents) stashInternally(a, entry) else runCommand(a, entry)
    | WriteStarted => flush({ ...a, writing: false })
    | Handled(entry) => {
        val failed = entry.kind == "persistFail"
        val done = complete(flush(runHandler(seen(a, entry), entry)), failed)
        if (failed) restart(done) else done
      }
    | Rejected(entry) => {
        val done = complete(seen(a, entry), false)
        { ...done, rejected: done.rejected.append(entry.id) }
      }
  }

  pure def settle(a: Actor): Actor =
    range(0, TURNS).foldl(a, (acc, _turn) =>
      if (acc.mailbox.length() == 0) acc else handle({ ...acc, mailbox: acc.mailbox.tail() }, acc.mailbox[0]))

  pure def observe(a: Actor): Obs =
    {
      log: a.log,
      rejected: a.rejected,
      overflowed: a.overflowed,
      restarts: a.restarts,
      deleted: a.deleted,
      refused: a.refused,
      unconfirmed: a.unconfirmed,
      delivered: a.delivered,
    }

  action init = all {
    lastAction' = Init,
    actor' = START,
    nextId' = 1,
    obs' = observe(START),
  }

  action send(kind: str): bool = {
    val after = settle({ ...actor, mailbox: actor.mailbox.append(Command(command(nextId, kind))) })
    all {
      nextId <= MAX_COMMANDS,
      lastAction' = Send({ id: nextId, kind: kind }),
      actor' = after,
      nextId' = nextId + 1,
      obs' = observe(after),
    }
  }

  action answerWrite(accept: bool): bool = all {
    actor.writes.length() > 0,
    val write = actor.writes[0]
    val taken = { ...actor, writes: actor.writes.tail() }
    val after = if (write.stale) taken else settle({ ...taken, mailbox: replies(write.items, accept) })
    all {
      lastAction' = AnswerWrite({ accept: accept }),
      actor' = after,
      nextId' = nextId,
      obs' = observe(after),
    }
  }

  action tick = {
    val after = redeliver(actor)
    all {
      actor.delivered.length() < 8,
      lastAction' = Tick,
      actor' = after,
      nextId' = nextId,
      obs' = observe(after),
    }
  }

  action step = {
    nondet kind = oneOf(KINDS)
    nondet accept = oneOf(Set(true, false))
    any {
      send(kind),
      answerWrite(accept),
      tick,
    }
  }

  pure def increasing(values: List[int]): bool =
    values.indices().forall(i => i == 0 or values[i - 1] < values[i])

  // The internal stash and a restart keep the order in which commands arrived.
  val commandsRunInArrivalOrder = increasing(actor.firstRuns)

  // What unstashAll() returns runs before every command that the internal stash holds.
  val unstashedRunFirst = not(actor.overtaken)

  // A defer with nothing pending runs before the command goes on.
  val deferRunsInline = actor.inlineDefers.forall(id =>
    actor.log.indices().exists(i => i > 0 and actor.log[i] == AFTER_DEFER + id and actor.log[i - 1] == id))

  // The user stash holds commands only, never a journal response.
  val onlyCommandsAreStashed = actor.userStash.indices().forall(i => actor.userStash[i].kind == "stash")

  // The handler of a rejected event never runs.
  val rejectedHandlersNeverRun = actor.rejected.indices().forall(i =>
    actor.log.indices().forall(j => actor.log[j] != actor.rejected[i]))

  val internalStashIsBounded = actor.internalStash.length() <= CAP

  // The journal is asked to delete all messages, or no more than it was given.
  val deletionsStayInRange =
    actor.deleted.indices().forall(i => actor.deleted[i] == DELETE_ALL or actor.deleted[i] <= actor.stored)

  val deletingAllIsNeverRefused = actor.refused.indices().forall(i => actor.refused[i] != DELETE_ALL)

  val confirmedAreForgotten = actor.unconfirmed.indices().forall(i => not(actor.confirmed.contains(actor.unconfirmed[i])))

  // The timer runs only while something waits for a confirmation.
  val timerNeedsADelivery = actor.redelivering implies actor.unconfirmed.length() > 0

  val settled = actor.mailbox.length() == 0

  val invariant = all {
    commandsRunInArrivalOrder,
    unstashedRunFirst,
    deferRunsInline,
    onlyCommandsAreStashed,
    rejectedHandlersNeverRun,
    internalStashIsBounded,
    deletionsStayInRange,
    deletingAllIsNeverRefused,
    confirmedAreForgotten,
    timerNeedsADelivery,
    settled,
  }

  // PersistentActorStashingSpec: the user stash [1, 2] goes in front of the internal stash [5, 6].
  run userStashBeforeInternalStashTest =
    init
      .then(send("stash"))
      .then(send("stash"))
      .then(send("persist"))
      .then(send("unstashAll"))
      .then(send("defer"))
      .then(send("persistAsync"))
      .then(answerWrite(true))
      .expect(obs.log == [3, 4, 1, 2, 5, 105])

  // Two commands wait while the first persists, and the second persists as well.
  run internalStashKeepsOrderTest =
    init
      .then(send("persist"))
      .then(send("persist"))
      .then(send("defer"))
      .then(answerWrite(true))
      .expect(obs.log == [1])
      .then(answerWrite(true))
      .expect(obs.log == [1, 2, 3, 103])

  // persistAsync does not stop later commands, and a defer waits for it.
  run asyncAndDeferTest =
    init
      .then(send("defer"))
      .then(send("persistAsync"))
      .then(send("deferAsync"))
      .then(send("defer"))
      .then(send("deferAsync"))
      .expect(obs.log == [1, 101, 103, 104])
      .then(answerWrite(true))
      .expect(obs.log == [1, 101, 103, 104, 2, 3, 4, 5, 105])

  // A failing handler restarts the actor, and what waited runs in the order in which it arrived.
  run failingHandlerRestartsTest =
    init
      .then(send("stash"))
      .then(send("persistFail"))
      .then(send("defer"))
      .then(send("defer"))
      .then(answerWrite(true))
      .expect(obs == { ...observe(START), log: [2, 1, 3, 103, 4, 104], restarts: 1 })

  run stashInHandlerIsRefusedTest =
    init
      .then(send("persistStash"))
      .then(answerWrite(true))
      .then(send("unstashAll"))
      .expect(obs.log == [-1, 2])

  run rejectedWriteTest =
    init
      .then(send("persist"))
      .then(send("persist"))
      .then(answerWrite(false))
      .then(answerWrite(true))
      .expect(obs.log == [2] and obs.rejected == [1])

  run overflowTest =
    init
      .then(send("persist"))
      .then(send("defer"))
      .then(send("defer"))
      .then(send("defer"))
      .then(send("defer"))
      .expect(obs.overflowed == 1)
      .then(answerWrite(true))
      .expect(obs.log == [1, 2, 102, 3, 103, 4, 104])

  // 961-964 pops the nested persist without counting it down, so command 2 is the last to run.
  run nestedPersistKeepsStashingTest =
    init
      .then(send("asyncPersist"))
      .then(answerWrite(true))
      .then(answerWrite(true))
      .then(send("defer"))
      .then(send("defer"))
      .expect(obs.log == [1, 201, 2, 102])

  // The last number is 0 until the journal answers, so 1 is refused and then allowed.
  run deleteMessagesTest =
    init
      .then(send("persistAsync"))
      .then(send("deleteBeyond"))
      .expect(obs.refused == [1])
      .then(answerWrite(true))
      .then(send("deleteLast"))
      .then(send("deleteBeyond"))
      .then(send("deleteAll"))
      .expect(obs.deleted == [1, DELETE_ALL] and obs.refused == [1, 2])

  // A deletion waits in the internal stash like any command, and sees the number of the write.
  run deleteWaitsForPersistTest =
    init
      .then(send("persist"))
      .then(send("deleteLast"))
      .expect(obs.deleted == [])
      .then(answerWrite(true))
      .expect(obs.deleted == [1])

  run deliverUntilConfirmedTest =
    init
      .then(send("deliver"))
      .then(send("deliver"))
      .then(tick)
      .expect(obs.delivered == [1, 2, 1, 2])
      .then(send("confirm"))
      .then(tick)
      .expect(obs.delivered == [1, 2, 1, 2, 2])
      .then(send("confirm"))
      .then(tick)
      .expect(obs.delivered == [1, 2, 1, 2, 2] and obs.unconfirmed == [])

  // A tick is handled while the actor persists.
  run tickWhilePersistingTest =
    init
      .then(send("deliver"))
      .then(send("persist"))
      .then(tick)
      .expect(obs.delivered == [1, 1])

  // The timer that an earlier deliver started sends the restored delivery.
  run restoreWithRunningTimerTest =
    init
      .then(send("deliver"))
      .then(send("restore"))
      .expect(obs.delivered == [1] and obs.unconfirmed == [RESTORED])
      .then(tick)
      .expect(obs.delivered == [1, RESTORED])

  // Without a timer the restored delivery waits until the next deliver starts one.
  run restoreWaitsForATimerTest =
    init
      .then(send("deliver"))
      .then(send("confirm"))
      .then(send("restore"))
      .then(tick)
      .expect(obs.delivered == [1] and obs.unconfirmed == [RESTORED])
      .then(send("deliver"))
      .then(tick)
      .expect(obs.delivered == [1, 51, RESTORED, 51])

  run restartForgetsDeliveriesTest =
    init
      .then(send("deliver"))
      .then(send("persistFail"))
      .then(answerWrite(true))
      .then(tick)
      .then(send("deleteLast"))
      .expect(obs.delivered == [1] and obs.unconfirmed == [] and obs.deleted == [1])
}
