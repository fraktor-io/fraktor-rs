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
// A command is sent, or the journal answers its oldest write, when the mailbox is empty. The mailbox
// then runs until it is empty again, so a write stays pending over the inputs between. A restart
// recovers within the message that caused it, so the messages that recovery stashes are only counted
// against CAP.
//
// The same handlers of one message are used in two ways. `step`, which is verified, handles one
// message per action, so the invariant holds between two messages as well. The runs, which are
// replayed, use `send` and `answerWrite`: an input with all the messages it leads to, because the
// real actor is observed when its mailbox is empty. `oneMessageAtATimeTest` ties the two together.
//
// Every intermediate actor has a name (`val`). Apalache puts the argument of a call wherever the
// operator uses its parameter, so nested calls would multiply the size of a step at each level.
//
// A tick moves the clock by a whole redeliver interval, so every unconfirmed delivery is overdue.
// Because setDeliverySnapshot starts no timer, what it restores after recovery waits for a timer that
// a deliver starts; see `restoreWaitsForATimerTest`.
//
// `processingCommands` pops an invocation without counting it down (961-964). When a persistAsync
// handler calls persist and its write completes before the next command, the count never returns to
// 0 and the actor stashes every later command. The model follows Pekko here; see
// `nestedPersistKeepsStashingTest`.
//
// Two kinds of failure leave the user code, and the supervisor decides what follows. `persistFail`
// returns an error and is restarted. `asyncPanic` and `deferPanic` throw out of their handler and are
// resumed: the same instance goes on, so it must have completed the invocation before it failed
// (886-891, 913-918, 947-952). A restart hides an invocation that was left behind, a resume does not.
module persistence_classic_eventsourced_contract {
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
    // The messages handled since the last input.
    turns: int,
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
    | Receive({ id: int, kind: str })
    | StartAnswer({ accept: bool })
    | Handle

  pure val CAP = 3
  pure val MAX_COMMANDS = 6
  // More messages than one input can make the actor handle.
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
    "persistFail", "persistStash", "asyncPersist", "asyncPanic", "deferPanic", "deleteLast", "deleteBeyond", "deleteAll",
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
    turns: 0,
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
    val numbered = { ...entry, seq: seq }
    {
      ...a,
      sequenceNr: seq,
      pending: a.pending.append(numbered),
      pendingStashing: if (entry.stashing) a.pendingStashing + 1 else a.pendingStashing,
      journalBatch: a.journalBatch.append(numbered),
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

  // Whether the command itself panics: a defer with nothing pending runs its handler at once (514-515).
  pure def panicsAtOnce(a: Actor, entry: Item): bool = entry.kind == "deferPanic" and a.pending.length() == 0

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
    else if (entry.kind == "persist" or entry.kind == "persistFail" or entry.kind == "persistStash")
      enqueue(a, { ...entry, stashing: true, durable: true })
    else if (entry.kind == "persistAsync" or entry.kind == "asyncPersist" or entry.kind == "asyncPanic")
      enqueue(a, { ...entry, stashing: false, durable: true })
    else if (panicsAtOnce(a, entry)) note(a, entry.id)
    else if (entry.kind == "defer" or entry.kind == "deferAsync" or entry.kind == "deferPanic") {
      val invocation = { ...entry, stashing: entry.kind != "deferAsync", durable: false }
      val called = deferred(a, invocation)
      note(called, AFTER_DEFER + entry.id)
    }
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
    val recorded = if (isReply(entry)) a else recordRun(a, entry)
    val received = receiveCommand(recorded, entry)
    val flushed = flush(received)
    val failed = panicsAtOnce(recorded, entry)
    if (flushed.pendingStashing > 0) { ...flushed, mode: PersistingEvents } else unstash(flushed, failed)
  }

  pure def runHandler(a: Actor, entry: Item): Actor =
    if (entry.kind == "persistStash")
      // 582-588: stash() fails, and the handler logs that.
      note(a, -entry.id)
    else if (entry.kind == "asyncPersist") {
      val noted = note(a, entry.id)
      enqueue(noted, { ...command(NESTED + entry.id, "persist"), stashing: true, durable: true })
    }
    else note(a, entry.id)

  // 961-964 and 979-993
  pure def complete(a: Actor, failed: bool): Actor = {
    val popped = { ...a, pending: a.pending.tail() }
    if (a.mode == ProcessingCommands) unstash(popped, failed)
    else {
      val left = if (a.pending[0].stashing) a.pendingStashing - 1 else a.pendingStashing
      val counted = { ...popped, pendingStashing: left }
      val resumed = { ...counted, mode: ProcessingCommands }
      if (left > 0) counted else unstash(resumed, failed)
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

  // 941-959 and 972-977
  pure def handleCommand(a: Actor, entry: Item): Actor =
    if (a.mode == PersistingEvents) stashInternally(a, entry) else runCommand(a, entry)

  // 915-922
  pure def handleWriteStarted(a: Actor): Actor = {
    val idle = { ...a, writing: false }
    flush(idle)
  }

  // 881-893 and 906-913
  pure def handleEvent(a: Actor, entry: Item, failed: bool): Actor = {
    val numbered = seen(a, entry)
    val handled = runHandler(numbered, entry)
    val flushed = flush(handled)
    complete(flushed, failed)
  }

  pure def handleFailure(a: Actor, entry: Item): Actor = {
    val done = handleEvent(a, entry, true)
    restart(done)
  }

  // 895-904
  pure def handleRejected(a: Actor, entry: Item): Actor = {
    val numbered = seen(a, entry)
    val done = complete(numbered, false)
    { ...done, rejected: done.rejected.append(entry.id) }
  }

  pure def fails(entry: Item): bool = entry.kind == "persistFail"

  // The handler panics, and the supervisor resumes the actor.
  pure def panics(entry: Item): bool = entry.kind == "asyncPanic" or entry.kind == "deferPanic"

  pure def handle(a: Actor, message: Message): Actor = match message {
    | Command(entry) => handleCommand(a, entry)
    | WriteStarted => handleWriteStarted(a)
    | Handled(entry) => if (fails(entry)) handleFailure(a, entry) else handleEvent(a, entry, panics(entry))
    | Rejected(entry) => handleRejected(a, entry)
  }

  // The actor with the first message taken out of its mailbox.
  pure def taken(a: Actor): Actor = { ...a, mailbox: a.mailbox.tail(), turns: a.turns + 1 }

  pure def settle(a: Actor): Actor =
    range(0, TURNS).foldl({ ...a, turns: 0 }, (acc, _turn) =>
      if (acc.mailbox.length() == 0) acc else handle(taken(acc), acc.mailbox[0]))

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
    val answered = { ...actor, writes: actor.writes.tail() }
    val after = if (write.stale) answered else settle({ ...answered, mailbox: replies(write.items, accept) })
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

  // One message per action.

  // `obs` is for the replay only, and no invariant reads it.
  action becomes(after: Actor, input: Action): bool = all {
    lastAction' = input,
    actor' = after,
    obs' = obs,
  }

  // The command reaches an empty mailbox and is its first message.
  action receive(kind: str): bool = {
    val counted = { ...actor, turns: 1 }
    val entry = command(nextId, kind)
    val after = handleCommand(counted, entry)
    all {
      actor.mailbox.length() == 0,
      nextId <= MAX_COMMANDS,
      nextId' = nextId + 1,
      becomes(after, Receive({ id: nextId, kind: kind })),
    }
  }

  // The first message of an answer says that the write is done.
  action startAnswer(accept: bool): bool = all {
    actor.mailbox.length() == 0,
    actor.writes.length() > 0,
    not(actor.writes[0].stale),
    nextId' = nextId,
    val answer = replies(actor.writes[0].items, accept)
    val answered = { ...actor, writes: actor.writes.tail(), mailbox: answer.tail(), turns: 1 }
    val after = handleWriteStarted(answered)
    becomes(after, StartAnswer({ accept: accept })),
  }

  // Nobody waits for the answer to a write of an earlier incarnation.
  action ignoreAnswer: bool = all {
    actor.mailbox.length() == 0,
    actor.writes.length() > 0,
    actor.writes[0].stale,
    nextId' = nextId,
    val after = { ...actor, writes: actor.writes.tail(), turns: 0 }
    becomes(after, StartAnswer({ accept: true })),
  }

  // The messages behind the first one, one action for each kind, which the solver takes one by one.
  action nextCommand: bool = all {
    actor.mailbox.length() > 0,
    nextId' = nextId,
    val popped = taken(actor)
    match actor.mailbox[0] {
      | Command(entry) => {
          val after = handleCommand(popped, entry)
          becomes(after, Handle)
        }
      | _ => all { false, becomes(actor, Handle) }
    },
  }

  action nextWriteStarted: bool = all {
    actor.mailbox.length() > 0,
    nextId' = nextId,
    val popped = taken(actor)
    match actor.mailbox[0] {
      | WriteStarted => {
          val after = handleWriteStarted(popped)
          becomes(after, Handle)
        }
      | _ => all { false, becomes(actor, Handle) }
    },
  }

  action nextEvent: bool = all {
    actor.mailbox.length() > 0,
    nextId' = nextId,
    val popped = taken(actor)
    match actor.mailbox[0] {
      | Handled(entry) => {
          val after = handleEvent(popped, entry, panics(entry))
          all { not(fails(entry)), becomes(after, Handle) }
        }
      | _ => all { false, becomes(actor, Handle) }
    },
  }

  action nextFailure: bool = all {
    actor.mailbox.length() > 0,
    nextId' = nextId,
    val popped = taken(actor)
    match actor.mailbox[0] {
      | Handled(entry) => {
          val after = handleFailure(popped, entry)
          all { fails(entry), becomes(after, Handle) }
        }
      | _ => all { false, becomes(actor, Handle) }
    },
  }

  action nextRejected: bool = all {
    actor.mailbox.length() > 0,
    nextId' = nextId,
    val popped = taken(actor)
    match actor.mailbox[0] {
      | Rejected(entry) => {
          val after = handleRejected(popped, entry)
          becomes(after, Handle)
        }
      | _ => all { false, becomes(actor, Handle) }
    },
  }

  action step = {
    nondet kind = oneOf(KINDS)
    nondet accept = oneOf(Set(true, false))
    any {
      receive(kind),
      startAnswer(accept),
      ignoreAnswer,
      nextCommand,
      nextWriteStarted,
      nextEvent,
      nextFailure,
      nextRejected,
      tick,
    }
  }

  pure def increasing(values: List[int]): bool =
    values.indices().forall(i => i == 0 or values[i - 1] < values[i])

  // Held back by the actor, and not by the user: neither a deletion reply nor a released command.
  def isHeld(entry: Item): bool = not(isReply(entry)) and not(actor.released.contains(entry.id))

  // The internal stash and a restart keep the order in which commands arrived: those that have run
  // come first, then those that the internal stash holds.
  val commandsRunInArrivalOrder = and {
    increasing(actor.firstRuns),
    actor.internalStash.indices().forall(j => isHeld(actor.internalStash[j]) implies and {
      actor.firstRuns.indices().forall(i => actor.firstRuns[i] < actor.internalStash[j].id),
      actor.internalStash.indices().forall(i =>
        (i < j and isHeld(actor.internalStash[i])) implies actor.internalStash[i].id < actor.internalStash[j].id),
    }),
  }

  // What unstashAll() returns runs before every command that the internal stash holds.
  val unstashedRunFirst = not(actor.overtaken)

  // A defer with nothing pending runs before the command goes on.
  val deferRunsInline = actor.inlineDefers.forall(id =>
    actor.log.indices().exists(i => i > 0 and actor.log[i] == AFTER_DEFER + id and actor.log[i - 1] == id))

  // The user stash holds commands only, never a journal response.
  val onlyCommandsAreStashed = actor.userStash.indices().forall(i => actor.userStash[i].kind == "stash")

  // The handler of a rejected event never runs. A handler logs its id, negated when stash() failed.
  val rejectedHandlersNeverRun = actor.rejected.indices().forall(i =>
    actor.log.indices().forall(j => actor.log[j] != actor.rejected[i] and actor.log[j] != -actor.rejected[i]))

  // An invocation leaves the queue when its handler has run, also when the handler failed.
  val handledInvocationsAreGone = actor.pending.indices().forall(i =>
    actor.log.indices().forall(j => actor.log[j] != actor.pending[i].id and actor.log[j] != -actor.pending[i].id))

  val atRest = actor.mailbox.length() == 0

  // While unstashAll() is drained, the user stash in front may exceed the capacity: prepend does not
  // check it (590-595).
  val internalStashIsBounded = atRest implies actor.internalStash.length() <= CAP

  // Every command that ends without a stashing invocation, also by a failure, lets the next ones run.
  val stashedCommandsRun =
    (atRest and actor.mode == ProcessingCommands) implies actor.internalStash.length() == 0

  // The journal is asked to delete all messages, or no more than it was given.
  val deletionsStayInRange =
    actor.deleted.indices().forall(i => actor.deleted[i] == DELETE_ALL or actor.deleted[i] <= actor.stored)

  val deletingAllIsNeverRefused = actor.refused.indices().forall(i => actor.refused[i] != DELETE_ALL)

  val confirmedAreForgotten = actor.unconfirmed.indices().forall(i => not(actor.confirmed.contains(actor.unconfirmed[i])))

  // The timer runs only while something waits for a confirmation.
  val timerNeedsADelivery = actor.redelivering implies actor.unconfirmed.length() > 0

  // An input leads to a bounded number of messages, and the runs handle them all.
  val settled = atRest or actor.turns < TURNS

  val invariant = all {
    commandsRunInArrivalOrder,
    unstashedRunFirst,
    deferRunsInline,
    onlyCommandsAreStashed,
    rejectedHandlersNeverRun,
    handledInvocationsAreGone,
    internalStashIsBounded,
    stashedCommandsRun,
    deletionsStayInRange,
    deletingAllIsNeverRefused,
    confirmedAreForgotten,
    timerNeedsADelivery,
    settled,
  }

  // Actors that the verification starts from; see `persistence_classic_eventsourced_starts`. The runs
  // named `...IsReachedTest` show that the actor gets there from `init`.

  pure def waiting(id: int, kind: str, stashing: bool, durable: bool, seq: int): Item =
    { id: id, kind: kind, stashing: stashing, durable: durable, seq: seq }

  // The handler of command 2 has run, with a command in each stash and unstashAll() next.
  pure val BOTH_STASHES: Actor = {
    ...START,
    mailbox: [Command(command(3, "unstashAll"))],
    turns: 2,
    internalStash: [command(4, "deferAsync")],
    userStash: [command(1, "stash")],
    sequenceNr: 1,
    lastSequenceNr: 1,
    stored: 1,
    log: [2],
    released: Set(1),
    firstRuns: [1, 2],
  }

  // The next handler panics. A deferred event waits behind it, so its batch starts and ends without the
  // journal.
  pure val DEFER_BEHIND_WRITE: Actor = {
    ...START,
    mailbox: [
      Handled(waiting(1, "asyncPanic", false, true, 1)),
      WriteStarted,
      Handled(waiting(2, "deferAsync", false, false, 1)),
    ],
    turns: 1,
    pending: [waiting(1, "asyncPanic", false, true, 1), waiting(2, "deferAsync", false, false, 1)],
    writing: true,
    sequenceNr: 1,
    stored: 1,
    log: [AFTER_DEFER + 2],
    firstRuns: [1, 2],
  }

  // The next handler fails and leaves the write behind it to its successor.
  pure val WRITE_BEHIND_FAILURE: Actor = {
    ...START,
    mode: PersistingEvents,
    mailbox: [Handled(waiting(2, "persistFail", true, true, 2))],
    turns: 1,
    pending: [waiting(2, "persistFail", true, true, 2), waiting(NESTED + 1, "persist", true, true, 3)],
    pendingStashing: 2,
    writing: true,
    writes: [{ stale: false, items: [waiting(NESTED + 1, "persist", true, true, 3)] }],
    sequenceNr: 3,
    lastSequenceNr: 1,
    stored: 3,
    log: [1],
    firstRuns: [1, 2],
  }

  // The next command does not fit into the internal stash.
  pure val FULL_STASH: Actor = {
    ...START,
    mode: PersistingEvents,
    turns: 1,
    internalStash: [command(2, "deferAsync"), command(3, "deferAsync"), command(4, "deferAsync")],
    pending: [waiting(1, "persistStash", true, true, 1)],
    pendingStashing: 1,
    writing: true,
    writes: [{ stale: false, items: [waiting(1, "persistStash", true, true, 1)] }],
    sequenceNr: 1,
    stored: 1,
    firstRuns: [1],
  }

  action startAt(start: Actor, id: int): bool = all {
    lastAction' = Init,
    actor' = start,
    nextId' = id,
    obs' = observe(start),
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

  // A resumed actor goes on with the next handler, and event 2 does not reach handler 1 again.
  run panickingAsyncHandlerIsResumedTest =
    init
      .then(send("asyncPanic"))
      .then(send("persistAsync"))
      .then(answerWrite(true))
      .expect(obs.log == [1])
      .then(answerWrite(true))
      .then(send("defer"))
      .expect(obs == { ...observe(START), log: [1, 2, 3, 103] })

  // The panicking handler ends the stashing that its defer began, and all that waited runs in order.
  run panickingDeferHandlerIsResumedTest =
    init
      .then(send("persistAsync"))
      .then(send("deferPanic"))
      .then(send("defer"))
      .then(send("defer"))
      .then(answerWrite(true))
      .expect(obs == { ...observe(START), log: [102, 1, 2, 3, 103, 4, 104] })

  // With nothing pending the panic leaves the command, which skips the rest of the command only.
  run panickingCommandIsResumedTest =
    init
      .then(send("persist"))
      .then(send("deferPanic"))
      .then(send("defer"))
      .then(send("defer"))
      .then(answerWrite(true))
      .expect(obs == { ...observe(START), log: [1, 2, 3, 103, 4, 104] })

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

  // Message by message the actor ends where `send` and `answerWrite` bring it.
  run oneMessageAtATimeTest = {
    val sent = settle({ ...START, mailbox: [Command(command(1, "persistAsync"))] })
    val both = settle({ ...sent, mailbox: [Command(command(2, "persistFail"))] })
    val first = settle({ ...both, writes: both.writes.tail(), mailbox: replies(both.writes[0].items, true) })
    val last = settle({ ...first, writes: first.writes.tail(), mailbox: replies(first.writes[0].items, true) })
    init
      .then(receive("persistAsync"))
      .expect(actor == sent)
      .then(receive("persistFail"))
      .expect(actor == both)
      .then(startAnswer(true))
      .then(nextEvent)
      .expect(actor == first)
      .then(startAnswer(true))
      .then(nextFailure)
      .expect(actor == last and actor.restarts == 1)
  }

  run bothStashesIsReachedTest =
    init
      .then(receive("stash"))
      .then(receive("persist"))
      .then(receive("unstashAll"))
      .then(receive("deferAsync"))
      .then(startAnswer(true))
      .then(nextEvent)
      .expect(actor == BOTH_STASHES and nextId == 5)

  run deferBehindWriteIsReachedTest =
    init
      .then(receive("asyncPanic"))
      .then(receive("deferAsync"))
      .then(startAnswer(true))
      .expect(actor == DEFER_BEHIND_WRITE and nextId == 3)

  run writeBehindFailureIsReachedTest =
    init
      .then(receive("asyncPersist"))
      .then(receive("persistFail"))
      .then(startAnswer(true))
      .then(nextEvent)
      .then(startAnswer(true))
      .expect(actor == WRITE_BEHIND_FAILURE and nextId == 3)

  run fullStashIsReachedTest =
    init
      .then(receive("persistStash"))
      .then(receive("deferAsync"))
      .then(receive("deferAsync"))
      .then(receive("deferAsync"))
      .expect(actor == FULL_STASH and nextId == 5)
}

// What `quint verify` checks: the steps of the contract, from its first state and from four later
// ones. Two steps from there reach every action and each defect of the negative controls. From the
// first state alone that takes eight steps, more than the solver finishes in its time.
module persistence_classic_eventsourced_starts {
  import persistence_classic_eventsourced_contract as contract

  action init = any {
    contract::init,
    contract::startAt(contract::BOTH_STASHES, 5),
    contract::startAt(contract::DEFER_BEHIND_WRITE, 3),
    contract::startAt(contract::WRITE_BEHIND_FAILURE, 3),
    contract::startAt(contract::FULL_STASH, 5),
  }

  action step = contract::step

  val invariant = contract::invariant
}
