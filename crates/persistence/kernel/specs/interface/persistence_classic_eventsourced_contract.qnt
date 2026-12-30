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

// Contract of a classic Eventsourced persistent actor (#2798, #3173): in which order commands and handlers
// run while journal writes are pending, which deletions reach the journal, and when at-least-once
// deliveries go out.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:222-238, persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:280-311, persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:362-367, persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:403-521, persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:536-544, persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:582-595, persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:834-993, persistence/src/main/scala/org/apache/pekko/persistence/AtLeastOnceDelivery.scala:249-410, actor/src/main/scala/org/apache/pekko/actor/Stash.scala:150-151, actor/src/main/scala/org/apache/pekko/actor/Stash.scala:181-188
// spec: persistence/src/test/scala/org/apache/pekko/persistence/PersistentActorSpec.scala:366-380, persistence/src/test/scala/org/apache/pekko/persistence/PersistentActorSpec.scala:1322-1333, persistence/src/test/scala/org/apache/pekko/persistence/PersistentActorJournalProtocolSpec.scala:73-86, persistence/src/test/scala/org/apache/pekko/persistence/PersistentActorJournalProtocolSpec.scala:226-247, persistence/src/test/scala/org/apache/pekko/persistence/PersistentActorStashingSpec.scala:1-323, persistence/src/test/scala/org/apache/pekko/persistence/AtLeastOnceDeliverySpec.scala:1-458, persistence/src/test/scala/org/apache/pekko/persistence/PersistentActorBoundedStashingSpec.scala:73-194
// Differences: none.
//
// A command is sent, or the journal answers its oldest write, when the mailbox is empty. The mailbox
// then runs until it is empty again, so a write stays pending over the inputs between. A restart
// recovers within the message that caused it, so the messages that recovery stashes are only counted
// against CAP.
//
// The mailbox sets one capacity, and both stashes take it (Stash.scala:150-151). Only the internal stash
// has an overflow strategy. stash() throws, so the command fails and the actor restarts without it.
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
// PersistFail restarts the actor. AsyncPanic and DeferPanic resume the same instance,
// so a panic has to complete its invocation before the next callback runs.
module persistence_classic_eventsourced_contract {
  // The stash capacity of the mailbox, which bounds the user stash and the internal stash.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Stash.scala:150-151
  pure val CAP = 3
  // fraktor-added: bound on the number of commands, messages or events in a scenario.
  pure val MAX_COMMANDS = 6
  // A write can answer five queued batches after a prior write completes.
  // fraktor-added: bound on the number of commands, messages or events in a scenario.
  pure val TURNS = 16
  // What a command logs after its defer call, and the event a nested persist writes.
  // fraktor-added: distinguish observations in the replay log.
  pure val AFTER_DEFER = 100
  // fraktor-added: distinguish observations in the replay log.
  pure val NESTED = 200
  // Long.MaxValue, which deletes every message.
  // fraktor-added: distinguish observations in the replay log.
  pure val DELETE_ALL = 999
  // The one delivery in the snapshot that a restore sets.
  // fraktor-added: distinguish observations in the replay log.
  pure val RESTORED = 50
  // fraktor-added: bound on the number of commands, messages or events in a scenario.
  pure val BATCH_SIZE = 3

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:403-521
  type CommandKind =
    | Persist | PersistAll | PersistAllEmpty | PersistAllAsync | PersistAllAsyncEmpty | PersistAllNested
    | AsyncPanic | DeferPanic | PersistAsync | Defer | DeferAsync | Stash | UnstashAll | PersistFail | PersistStash | AsyncPersist
    | DeleteLast | DeleteBeyond | DeleteAll | Deliver | Confirm | Restore | DeletedReply | RefusedReply

  // Pekko queues one invocation per event, all sharing the same handler. This model
  // groups them in one entry. `remaining` counts events awaiting a reply, while
  // `invocations` counts calls to the handler and excludes rejected events.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:428-431
  type PendingEntry = { id: int, stashing: bool, remaining: int, invocations: int }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:941-993
  type Mode = ProcessingCommands | PersistingEvents

  // fraktor-added: a queue item refers to its original command by id. Deletion replies carry the requested sequence number.
  type Item = { id: int, stashing: bool, durable: bool, seq: int, batchIndex: int, refused: bool }

  // fraktor-added: select a new input or dispatch the next queued message.
  type Stimulus = Arrival | Dispatch | Response | Timer

  // fraktor-added: distinguish actor commands from journal notifications.
  type EnvelopeKind = Command | WriteStarted | Handled | Rejected

  // fraktor-added: share one payload representation for every envelope. The write acknowledgement ignores it.
  type Message = { envelope: EnvelopeKind, item: Item }

  // fraktor-added: encode the command and its journal responses for the model.
  type WriteEntry = { stale: bool, items: List[Item] }

  // fraktor-added: record observable effects and the history used to check them.
  type Actor = {
    mode: Mode,
    // Append-only, even across restart. Every queued copy of a command keeps its
    // original id, so all queues can share one immutable command kind per input.
    inputs: List[CommandKind],
    mailbox: List[Message],
    // The messages handled since the last input.
    turns: int,
    internalStash: List[Item],
    userStash: List[Item],
    pending: List[PendingEntry],
    pendingStashing: int,
    journalBatch: List[Item],
    writing: bool,
    // The writes the journal has not answered, and whether their writer has restarted since.
    writes: List[WriteEntry],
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
    batchCountBroken: bool,
    emptyBatchIds: Set[int],
    released: Set[int],
    firstRuns: List[int],
    due: List[int],
    overtaken: bool,
    inlineDefers: Set[int],
    confirmed: Set[int],
  }

  // fraktor-added: record observable effects and the history used to check them.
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

  // fraktor-added: identify the input applied by the replay driver.
  type Action =
    | Init
    | Send({ id: int, kind: CommandKind })
    | AnswerWrite({ accept: bool })
    | Tick
    | Receive({ id: int, kind: CommandKind })
    | StartAnswer({ accept: bool })
    | Handle

  // fraktor-added: one state record for the model and its replay.
  type State = { actor: Actor, nextId: int, obs: Obs }

  // fraktor-added: one state record for the model and its replay.
  var state: State
  // fraktor-added: identify the input applied by the replay driver.
  var lastAction: Action

  // fraktor-added: bounded set of commands available to the driver.
  pure def kinds: Set[CommandKind] = Set(
    PersistAll, PersistAllAsync, PersistAllNested, PersistAllEmpty, PersistAllAsyncEmpty,
    Persist, PersistAsync, Defer, DeferAsync, Stash, UnstashAll,
    PersistFail, PersistStash, AsyncPersist, AsyncPanic, DeferPanic, DeleteLast, DeleteBeyond, DeleteAll,
    Deliver, Confirm, Restore
  )

  // fraktor-added: start verification at reachable mailbox states as well as the empty actor.
  pure def startActor: Actor = {
    mode: ProcessingCommands,
    inputs: [],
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
    batchCountBroken: false,
    emptyBatchIds: Set(),
    released: Set(),
    firstRuns: [],
    due: [],
    overtaken: false,
    inlineDefers: Set(),
    confirmed: Set(),
  }

  // fraktor-added: encode the command and its journal responses for the model.
  pure def command(id: int): Item =
    { id: id, stashing: false, durable: false, seq: 0, batchIndex: 0, refused: false }

  // fraktor-added: only the journal replies use id zero. Nested writes have their own id range.
  pure def kindOf(a: Actor, entry: Item): CommandKind =
    if (entry.id == 0) (if (entry.refused) RefusedReply else DeletedReply)
    else if (entry.id > NESTED) Persist
    else a.inputs[entry.id - 1]

  // fraktor-added: the write acknowledgement precedes the per-event results.
  pure def started: Message = { envelope: WriteStarted, item: command(0) }

  // fraktor-added: a mailbox command or an event completion.
  pure def envelope(tag: EnvelopeKind, entry: Item): Message = { envelope: tag, item: entry }

  // fraktor-added: encode the command and its journal responses for the model.
  pure def commandsOf(items: List[Item]): List[Message] =
    items.foldl([], (acc, entry) => acc.append(envelope(Command, entry)))

  // fraktor-added: record observable effects and the history used to check them.
  pure def note(a: Actor, value: int): Actor = { ...a, log: a.log.append(value) }

  // fraktor-added: encode the command and its journal responses for the model.
  pure def replies(items: List[Item], accept: bool): List[Message] =
    items.foldl([started], (acc, entry) =>
      acc.append(if (accept or not(entry.durable)) envelope(Handled, entry) else envelope(Rejected, entry)))

  // fraktor-added: one counter per handler shared across consecutive events.
  pure def pendingEntry(id: int, stashing: bool, count: int): PendingEntry =
    { id: id, stashing: stashing, remaining: count, invocations: 0 }

  // fraktor-added: construct one durable event item of a persistAll batch.
  pure def batchItem(entry: Item, stashing: bool, seq: int, index: int): Item =
    { ...entry, stashing: stashing, durable: true, seq: seq, batchIndex: index }

  // fraktor-added: journal replies for an accepted write, avoiding `Rejected` variants.
  pure def acceptedReplies(items: List[Item]): List[Message] =
    items.foldl([started], (acc, entry) => acc.append(envelope(Handled, entry)))

  // 362-367. The journal answers at once when it has nothing to store.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:362-367
  pure def flush(a: Actor): Actor =
    if (a.writing or a.journalBatch.length() == 0) a
    else if (a.journalBatch.indices().exists(i => a.journalBatch[i].durable))
      {
        ...a,
        writing: true,
        journalBatch: [],
        writes: a.writes.append({ stale: false, items: a.journalBatch }),
        stored: a.sequenceNr,
      }
    else { ...a, writing: true, journalBatch: [], mailbox: a.mailbox.concat(acceptedReplies(a.journalBatch)) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:423-488
  pure def enqueueBatch(a: Actor, entry: Item): Actor = {
    val stashing = kindOf(a, entry) != PersistAllAsync
    val items = a.journalBatch.concat([
      batchItem(entry, stashing, a.sequenceNr + 1, 1),
      batchItem(entry, stashing, a.sequenceNr + 2, 2),
      batchItem(entry, stashing, a.sequenceNr + 3, 3),
    ])
    {
      ...a,
      sequenceNr: a.sequenceNr + BATCH_SIZE,
      pending: a.pending.append(pendingEntry(entry.id, stashing, BATCH_SIZE)),
      pendingStashing: if (stashing) a.pendingStashing + BATCH_SIZE else a.pendingStashing,
      journalBatch: items,
    }
  }

  // 403-521
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:403-521
  pure def enqueue(a: Actor, entry: Item): Actor = {
    val seq = if (entry.durable) a.sequenceNr + 1 else a.sequenceNr
    val numbered = { ...entry, seq: seq }
    {
      ...a,
      sequenceNr: seq,
      pending: a.pending.append(pendingEntry(entry.id, entry.stashing, 1)),
      pendingStashing: if (entry.stashing) a.pendingStashing + 1 else a.pendingStashing,
      journalBatch: a.journalBatch.append(numbered),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:494-521
  pure def deferred(a: Actor, entry: Item): Actor =
    if (a.pending.length() == 0) { ...note(a, entry.id), inlineDefers: a.inlineDefers.union(Set(entry.id)) }
    else enqueue(a, entry)

  // 237-238
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:237-238
  pure def unstash(a: Actor, everything: bool): Actor = {
    val count = if (everything or a.internalStash.length() == 0) a.internalStash.length() else 1
    {
      ...a,
      mailbox: commandsOf(a.internalStash.slice(0, count)).concat(a.mailbox),
      internalStash: a.internalStash.slice(count, a.internalStash.length()),
    }
  }

  // 222-235 with ReplyToStrategy
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:222-235
  pure def stashInternally(a: Actor, entry: Item): Actor =
    if (a.internalStash.length() < CAP) { ...a, internalStash: a.internalStash.append(entry) }
    // The journal, not a client, gets the answer for a deletion reply.
    else if (isReply(entry)) a
    else { ...a, overflowed: a.overflowed + 1 }

  // The commands a run must not overtake: those that unstashAll() returned.
  // fraktor-added: record observable effects and the history used to check them.
  pure def recordRun(a: Actor, entry: Item): Actor = {
    ...a,
    firstRuns: if (a.released.contains(entry.id)) a.firstRuns else a.firstRuns.append(entry.id),
    overtaken: a.overtaken or (a.due.length() > 0 and a.due[0] != entry.id),
    due: if (a.due.length() > 0) a.due.tail() else a.due,
  }

  // 536-544. The reply comes behind what the mailbox holds, and is received as a command.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:536-544
  pure def delete(a: Actor, upTo: int): Actor = {
    val allowed = upTo == DELETE_ALL or upTo <= a.lastSequenceNr
    val reply = { ...command(0), seq: upTo, refused: not(allowed) }
    { ...a, mailbox: a.mailbox.append(envelope(Command, reply)) }
  }

  // AtLeastOnceDelivery 272-288
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/AtLeastOnceDelivery.scala:272-288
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
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/AtLeastOnceDelivery.scala:309-317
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
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/AtLeastOnceDelivery.scala:371-377
  pure def restore(a: Actor): Actor =
    { ...a, lastDeliveryId: RESTORED, unconfirmed: [RESTORED], confirmed: Set() }

  // AtLeastOnceDelivery 323-347 and 406-410
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/AtLeastOnceDelivery.scala:323-347
  pure def redeliver(a: Actor): Actor =
    if (a.redelivering) { ...a, delivered: a.delivered.concat(a.unconfirmed) } else a

  // fraktor-added: encode the command and its journal responses for the model.
  pure def isReply(entry: Item): bool = entry.id == 0

  // A defer that runs inline can fail the command before it logs its continuation.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:510-521
  pure def panicsAtOnce(a: Actor, entry: Item): bool = kindOf(a, entry) == DeferPanic and a.pending.length() == 0

  // The user stash throws when it holds CAP commands.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Stash.scala:181-188
  pure def overflowsUserStash(a: Actor, entry: Item): bool = and {
    kindOf(a, entry) == Stash,
    not(a.released.contains(entry.id)),
    a.userStash.length() >= CAP,
  }

  // fraktor-added: post-command mode switch or single internal unstash (no `flush` needed when `journalBatch` did not grow).
  pure def finishCommand(flushed: Actor, failed: bool): Actor =
    if (flushed.pendingStashing > 0) { ...flushed, mode: PersistingEvents } else unstash(flushed, failed)

  // fraktor-added: record an empty batch command without touching the journal.
  pure def receiveEmptyBatch(a: Actor, entry: Item): Actor =
    { ...a, emptyBatchIds: a.emptyBatchIds.union(Set(entry.id)) }

  // fraktor-added: handle a single-event persist command.
  pure def receivePersistSingle(a: Actor, entry: Item): Actor = {
    val stashing = Set(Persist, PersistFail, PersistStash).contains(kindOf(a, entry))
    enqueue(a, { ...entry, stashing: stashing, durable: true })
  }

  // fraktor-added: handle a defer or deferAsync command.
  pure def receiveDefer(a: Actor, entry: Item): Actor = {
    val invocation = { ...entry, stashing: kindOf(a, entry) != DeferAsync, durable: false }
    val called = deferred(a, invocation)
    note(called, AFTER_DEFER + entry.id)
  }

  // fraktor-added: handle a user stash or unstashAll command.
  pure def receiveStash(a: Actor, entry: Item): Actor =
    if (kindOf(a, entry) == Stash)
      if (a.released.contains(entry.id)) note(a, entry.id)
      else if (overflowsUserStash(a, entry)) a
      else { ...a, userStash: a.userStash.append(entry), released: a.released.union(Set(entry.id)) }
    else
      // 590-595
      {
        ...note(a, entry.id),
        internalStash: a.userStash.concat(a.internalStash),
        userStash: [],
        due: a.userStash.foldl([], (acc, stashed) => acc.append(stashed.id)).concat(a.due),
      }

  // fraktor-added: handle a delete command.
  pure def receiveDelete(a: Actor, entry: Item): Actor =
    if (kindOf(a, entry) == DeleteLast) delete(a, a.lastSequenceNr)
    else if (kindOf(a, entry) == DeleteBeyond) delete(a, a.lastSequenceNr + 1)
    else delete(a, DELETE_ALL)

  // fraktor-added: handle an at-least-once delivery command.
  pure def receiveDelivery(a: Actor, entry: Item): Actor =
    if (kindOf(a, entry) == Deliver) deliver(a)
    else if (kindOf(a, entry) == Confirm) confirm(a)
    else restore(a)

  // fraktor-added: handle a journal deletion reply.
  pure def receiveReply(a: Actor, entry: Item): Actor =
    if (not(entry.refused)) { ...a, deleted: a.deleted.append(entry.seq) }
    else { ...a, refused: a.refused.append(entry.seq) }

  // fraktor-added: partition incoming and unstashed commands by operation. Only
  // persist and defer can grow the journal batch. Any earlier batch is either
  // empty or already waiting for a write in progress.
  pure def receiveCommand(a: Actor, entry: Item): Actor = {
    val kind = kindOf(a, entry)
    if (isReply(entry)) receiveReply(a, entry)
    else if (Set(DeleteLast, DeleteBeyond, DeleteAll).contains(kind)) receiveDelete(a, entry)
    else if (Set(Deliver, Confirm, Restore).contains(kind)) receiveDelivery(a, entry)
    else if (Set(PersistAllEmpty, PersistAllAsyncEmpty).contains(kind)) receiveEmptyBatch(a, entry)
    else if (panicsAtOnce(a, entry)) note(a, entry.id)
    else if (Set(Stash, UnstashAll).contains(kind)) receiveStash(a, entry)
    else {
      val queued = if (Set(PersistAll, PersistAllAsync, PersistAllNested).contains(kind)) enqueueBatch(a, entry)
        else if (Set(Defer, DeferAsync, DeferPanic).contains(kind)) receiveDefer(a, entry)
        else receivePersistSingle(a, entry)
      flush(queued)
    }
  }

  // 941-959
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:941-959
  pure def runCommand(a: Actor, entry: Item): Actor = {
    val recorded = if (isReply(entry)) a else recordRun(a, entry)
    val received = receiveCommand(recorded, entry)
    finishCommand(received, panicsAtOnce(recorded, entry) or overflowsUserStash(recorded, entry))
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:855-857
  pure def runHandler(a: Actor, entry: Item): Actor =
    if (entry.batchIndex > 0) {
      val count = a.pending[0].invocations
      val noted = {
        ...note(a, entry.id * 100 + entry.batchIndex * 10 + count),
        batchCountBroken: a.batchCountBroken or count != entry.batchIndex,
      }
      if (kindOf(a, entry) == PersistAllNested and entry.batchIndex == 1)
        enqueue(noted, { ...command(NESTED + entry.id), stashing: true, durable: true })
      else noted
    }
    else if (kindOf(a, entry) == PersistStash)
      // 582-588: stash() fails, and the handler logs that.
      note(a, -entry.id)
    else if (kindOf(a, entry) == AsyncPersist) {
      val noted = note(a, entry.id)
      enqueue(noted, { ...command(NESTED + entry.id), stashing: true, durable: true })
    }
    else note(a, entry.id)

  // 961-964 and 979-993
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:961-993
  pure def complete(a: Actor, failed: bool): Actor = {
    val front = a.pending[0]
    val rest = if (front.remaining == 1) a.pending.tail()
      else a.pending.replaceAt(0, { ...front, remaining: front.remaining - 1 })
    val popped = { ...a, pending: rest }
    if (a.mode == ProcessingCommands) unstash(popped, failed)
    else {
      val left = if (a.pending[0].stashing) a.pendingStashing - 1 else a.pendingStashing
      val counted = { ...popped, pendingStashing: left }
      val resumed = { ...counted, mode: ProcessingCommands }
      if (left > 0) counted else unstash(resumed, failed)
    }
  }

  // 280-311 and 834-841
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:280-311
  pure def restart(a: Actor): Actor = {
    val queued = a.mailbox.foldl([], (acc, message) => if (message.envelope == Command) acc.append(message.item) else acc)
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
      overflowed: a.overflowed + waiting.slice(kept, waiting.length()).foldl(0, (n, entry) =>
        if (isReply(entry)) n else n + 1),
      restarts: a.restarts + 1,
      due: [],
    }
  }

  // updateLastSequenceNr of 885 and 897; a deferred event carries no number of its own.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:881-898
  pure def seen(a: Actor, entry: Item): Actor =
    if (entry.durable and entry.seq > a.lastSequenceNr) { ...a, lastSequenceNr: entry.seq } else a

  // 941-959 and 972-977
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:941-993
  pure def handleCommand(a: Actor, entry: Item): Actor =
    if (a.mode == PersistingEvents) stashInternally(a, entry) else runCommand(a, entry)

  // 915-922
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:920-922
  pure def handleWriteStarted(a: Actor): Actor = {
    val idle = { ...a, writing: false }
    flush(idle)
  }

  // 881-892 and 909-918
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:881-892
  pure def handleEvent(a: Actor, entry: Item, failed: bool): Actor = {
    val numbered = seen(a, entry)
    val front = a.pending[0]
    val count = front.invocations + 1
    val called = { ...numbered, pending: a.pending.replaceAt(0, { ...front, invocations: count }) }
    val handled = runHandler(called, entry)
    val flushed = flush(handled)
    complete(flushed, failed)
  }

  // 895-904
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:893-900
  pure def handleRejected(a: Actor, entry: Item): Actor = {
    val numbered = seen(a, entry)
    val done = complete(numbered, false)
    { ...done, rejected: done.rejected.append(if (entry.batchIndex > 0) entry.id * 10 + entry.batchIndex else entry.id) }
  }

  // fraktor-added: drive the user behavior for each command.
  pure def fails(a: Actor, entry: Item): bool = kindOf(a, entry) == PersistFail

  // The supervisor resumes after these panics, keeping the same pending queue.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:881-918
  pure def panics(a: Actor, entry: Item): bool = Set(AsyncPanic, DeferPanic).contains(kindOf(a, entry))

  // The supervisor restarts the actor after a failing handler, and after a stash() that throws.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:280-311
  pure def restarts(a: Actor, message: Message): bool = match message.envelope {
    | Command => a.mode == ProcessingCommands and overflowsUserStash(a, message.item)
    | Handled => fails(a, message.item)
    | _ => false
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:941-993
  pure def handle(a: Actor, message: Message): Actor = {
    val entry = message.item
    val handled = match message.envelope {
      | Command => handleCommand(a, entry)
      | WriteStarted => handleWriteStarted(a)
      | Handled => handleEvent(a, entry, fails(a, entry) or panics(a, entry))
      | Rejected => handleRejected(a, entry)
    }
    if (restarts(a, message)) restart(handled) else handled
  }

  // The actor with the first message taken out of its mailbox.
  // fraktor-added: advance the mailbox by one message for verification.
  pure def taken(a: Actor): Actor = { ...a, mailbox: a.mailbox.tail(), turns: a.turns + 1 }

  // fraktor-added: drain the mailbox for one replay input.
  pure def settle(a: Actor): Actor =
    range(0, TURNS).foldl({ ...a, turns: 0 }, (acc, _turn) =>
      if (acc.mailbox.length() == 0) acc else handle(taken(acc), acc.mailbox[0]))

  // fraktor-added: record observable effects and the history used to check them.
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

  // fraktor-added: check the relative order of unreleased commands.
  pure def increasing(values: List[int]): bool =
    values.indices().forall(i => i == 0 or values[i - 1] < values[i])

  // fraktor-added: distinguish unreleased commands from journal replies.
  pure def isHeld(a: Actor, entry: Item): bool = not(isReply(entry)) and not(a.released.contains(entry.id))

  // fraktor-added: encode the command and its journal responses for the model.
  pure def waiting(id: int, stashing: bool, durable: bool, seq: int): Item =
    { id: id, refused: false, stashing: stashing, durable: durable, seq: seq, batchIndex: 0 }

  // The handler of command 2 has run, with a command in each stash and unstashAll() next.
  // fraktor-added: start verification at reachable mailbox states as well as the empty actor.
  pure def bothStashes: Actor = {
    ...startActor,
    inputs: [Stash, Persist, UnstashAll, DeferAsync],
    mailbox: [envelope(Command, command(3))],
    turns: 2,
    internalStash: [command(4)],
    userStash: [command(1)],
    sequenceNr: 1,
    lastSequenceNr: 1,
    stored: 1,
    log: [2],
    released: Set(1),
    firstRuns: [1, 2],
  }

  // A deferred event waits behind a write, so its batch starts and ends without the journal.
  // fraktor-added: start verification at reachable mailbox states as well as the empty actor.
  pure def deferBehindWrite: Actor = {
    ...startActor,
    inputs: [AsyncPanic, DeferAsync],
    mailbox: [
      envelope(Handled, waiting(1, false, true, 1)),
      started,
      envelope(Handled, waiting(2, false, false, 1)),
    ],
    turns: 1,
    pending: [pendingEntry(1, false, 1), pendingEntry(2, false, 1)],
    writing: true,
    sequenceNr: 1,
    stored: 1,
    log: [AFTER_DEFER + 2],
    firstRuns: [1, 2],
  }

  // The next handler fails and leaves the write behind it to its successor.
  // fraktor-added: start verification at reachable mailbox states as well as the empty actor.
  pure def writeBehindFailure: Actor = {
    ...startActor,
    inputs: [AsyncPersist, PersistFail],
    mode: PersistingEvents,
    mailbox: [envelope(Handled, waiting(2, true, true, 2))],
    turns: 1,
    pending: [pendingEntry(2, true, 1), pendingEntry(NESTED + 1, true, 1)],
    pendingStashing: 2,
    writing: true,
    writes: [{ stale: false, items: [waiting(NESTED + 1, true, true, 3)] }],
    sequenceNr: 3,
    lastSequenceNr: 1,
    stored: 3,
    log: [1],
    firstRuns: [1, 2],
  }

  // The next command does not fit into the internal stash.
  // fraktor-added: start verification at reachable mailbox states as well as the empty actor.
  pure def fullStash: Actor = {
    ...startActor,
    inputs: [PersistStash, DeferAsync, DeferAsync, DeferAsync],
    mode: PersistingEvents,
    turns: 1,
    internalStash: [command(2), command(3), command(4)],
    pending: [pendingEntry(1, true, 1)],
    pendingStashing: 1,
    writing: true,
    writes: [{ stale: false, items: [waiting(1, true, true, 1)] }],
    sequenceNr: 1,
    stored: 1,
    firstRuns: [1],
  }

  // After the journal starts answering, command 2 still waits for all three events.
  // fraktor-added: start verification at reachable mailbox states as well as the empty actor.
  pure def batchPending: Actor = {
    val base = command(1)
    {
      ...startActor,
      inputs: [PersistAll, Defer],
      mode: PersistingEvents,
      mailbox: [
        envelope(Handled, batchItem(base, true, 1, 1)),
        envelope(Handled, batchItem(base, true, 2, 2)),
        envelope(Handled, batchItem(base, true, 3, 3)),
      ],
      turns: 1,
      internalStash: [command(2)],
      pending: [pendingEntry(1, true, BATCH_SIZE)],
      pendingStashing: BATCH_SIZE,
      sequenceNr: BATCH_SIZE,
      stored: BATCH_SIZE,
      firstRuns: [1],
    }
  }

  // The next command that calls stash() finds the user stash full.
  // fraktor-added: start verification at reachable mailbox states as well as the empty actor.
  pure def fullUserStash: Actor = {
    ...startActor,
    inputs: [Stash, Stash, Stash],
    turns: 1,
    userStash: [command(1), command(2), command(3)],
    released: Set(1, 2, 3),
    firstRuns: [1, 2, 3],
  }

  // fraktor-added: start verification at reachable mailbox states as well as the empty actor.
  action startAt(start: Actor, id: int): bool = all {
    lastAction' = Init,
    state' = { actor: start, nextId: id, obs: observe(start) },
  }

  // fraktor-added: start verification at reachable mailbox states as well as the empty actor.
  action initEmpty: bool = startAt(startActor, 1)

  // fraktor-added: start verification at reachable mailbox states as well as the empty actor.
  action init: bool = any {
    initEmpty,
    startAt(bothStashes, 5),
    startAt(deferBehindWrite, 3),
    startAt(writeBehindFailure, 3),
    startAt(fullStash, 5),
    startAt(batchPending, 3),
    startAt(fullUserStash, 4),
  }

  // fraktor-added: drain the mailbox for one replay input.
  action send(kind: CommandKind): bool = {
    val sent = {
      ...state.actor,
      inputs: state.actor.inputs.append(kind),
      mailbox: state.actor.mailbox.append(envelope(Command, command(state.nextId))),
    }
    val after = settle(sent)
    all {
      state.nextId <= MAX_COMMANDS,
      lastAction' = Send({ id: state.nextId, kind: kind }),
      state' = { actor: after, nextId: state.nextId + 1, obs: observe(after) },
    }
  }

  // fraktor-added: drain the mailbox for one replay input.
  action answerWrite(accept: bool): bool = all {
    state.actor.writes.length() > 0,
    val write = state.actor.writes[0]
    val answered = { ...state.actor, writes: state.actor.writes.tail() }
    val after = if (write.stale) answered else settle({ ...answered, mailbox: replies(write.items, accept) })
    all {
      lastAction' = AnswerWrite({ accept: accept }),
      state' = { actor: after, nextId: state.nextId, obs: observe(after) },
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/AtLeastOnceDelivery.scala:323-347
  action tick: bool = all {
    state.actor.delivered.length() < 8,
    val after = redeliver(state.actor)
    all {
      lastAction' = Tick,
      state' = { actor: after, nextId: state.nextId, obs: observe(after) },
    }
  }

  // fraktor-added: classify each step for the replay before updating the actor.
  action receive(input: Stimulus): bool = input == Arrival

  // fraktor-added: a live journal response starts the per-event completions.
  action startAnswer(input: Stimulus): bool = input == Response and not(state.actor.writes[0].stale)

  // fraktor-added: the old incarnation's write has no pending handlers.
  action ignoreAnswer(input: Stimulus): bool = input == Response and state.actor.writes[0].stale

  // fraktor-added: select the command at the head of the mailbox.
  action nextCommand(input: Stimulus): bool = input == Dispatch and state.actor.mailbox[0].envelope == Command

  // fraktor-added: select the write acknowledgement.
  action nextWriteStarted(input: Stimulus): bool = input == Dispatch and state.actor.mailbox[0].envelope == WriteStarted

  // fraktor-added: select a successful callback.
  action nextEvent(input: Stimulus): bool = and {
    input == Dispatch,
    state.actor.mailbox[0].envelope == Handled,
    not(fails(state.actor, state.actor.mailbox[0].item)),
  }

  // fraktor-added: select a failing callback.
  action nextFailure(input: Stimulus): bool = and {
    input == Dispatch,
    state.actor.mailbox[0].envelope == Handled,
    fails(state.actor, state.actor.mailbox[0].item),
  }

  // fraktor-added: select a rejected event.
  action nextRejected(input: Stimulus): bool = input == Dispatch and state.actor.mailbox[0].envelope == Rejected

  // fraktor-added: select an overdue delivery tick.
  action timerTick(input: Stimulus): bool = input == Timer

  // fraktor-added: apply the same mailbox transition in reachability witnesses and verification.
  // Only arrivals use kind and only responses use accept. Verification reads the actor
  // directly, so the replay observation stays unchanged between replay inputs.
  action advance(input: Stimulus, kind: CommandKind, accept: bool): bool = {
    val after = match input {
      | Timer => redeliver(state.actor)
      | Response => {
          val write = state.actor.writes[0]
          val rest = state.actor.writes.tail()
          if (write.stale) { ...state.actor, writes: rest, turns: 0 }
          else {
            val answer = if (accept) acceptedReplies(write.items) else replies(write.items, false)
            val answered = { ...state.actor, writes: rest, mailbox: answer.tail(), turns: 1 }
            handleWriteStarted(answered)
          }
        }
      // An arrival is handled at once, as if it had been the head of the mailbox.
      | _ => {
          val arrives = input == Arrival
          val before = if (arrives) { ...state.actor, turns: 1, inputs: state.actor.inputs.append(kind) }
            else taken(state.actor)
          val message = if (arrives) envelope(Command, command(state.nextId)) else state.actor.mailbox[0]
          handle(before, message)
        }
    }
    all {
      lastAction' = match input {
        | Timer => Tick
        | Arrival => Receive({ id: state.nextId, kind: kind })
        | Response => StartAnswer({ accept: state.actor.writes[0].stale or accept })
        | Dispatch => Handle
      },
      state' = {
        actor: after,
        nextId: if (input == Arrival) state.nextId + 1 else state.nextId,
        obs: if (input == Timer) observe(after) else state.obs,
      },
    }
  }

  // fraktor-added: witnesses choose a concrete enabled input.
  action issue(kind: CommandKind): bool = all {
    state.actor.mailbox.length() == 0,
    state.nextId <= MAX_COMMANDS,
    advance(Arrival, kind, true),
  }

  // fraktor-added: begin answering a live write without draining the mailbox.
  action acknowledge(accept: bool): bool = all {
    state.actor.mailbox.length() == 0,
    state.actor.writes.length() > 0,
    not(state.actor.writes[0].stale),
    advance(Response, Persist, accept),
  }

  // fraktor-added: check that the next completion has the expected supervision outcome.
  action completeEvent(failed: bool): bool = all {
    state.actor.mailbox.length() > 0,
    state.actor.mailbox[0].envelope == Handled,
    fails(state.actor, state.actor.mailbox[0].item) == failed,
    advance(Dispatch, Persist, true),
  }

  // fraktor-added: select only enabled inputs. The nine mutually exclusive guards label
  // the action for replay. A single assignment avoids merging nine copies of every queue.
  action step: bool = {
    val idle = state.actor.mailbox.length() == 0
    val messages = if (idle) Set() else Set(Dispatch)
    val writes = if (idle and state.actor.writes.length() > 0) Set(Response) else Set()
    val arrivals = if (idle and state.nextId <= MAX_COMMANDS) Set(Arrival) else Set()
    val ticks = if (state.actor.delivered.length() < 8) Set(Timer) else Set()
    nondet input = oneOf(messages.union(writes).union(arrivals).union(ticks))
    nondet kind = oneOf(if (input == Arrival) kinds else Set(Persist))
    nondet accept = oneOf(if (input == Response) Set(true, false) else Set(true))
    all {
      any {
        receive(input),
        startAnswer(input),
        ignoreAnswer(input),
        nextCommand(input),
        nextWriteStarted(input),
        nextEvent(input),
        nextFailure(input),
        nextRejected(input),
        timerTick(input),
      },
      advance(input, kind, accept),
    }
  }

  // The internal stash and a restart keep the order in which commands arrived: those that have run
  // come first, then those that the internal stash holds.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:941-993
  val commandsRunInArrivalOrder = and {
    increasing(state.actor.firstRuns),
    state.actor.pending.indices().forall(i =>
      state.actor.pending[i].stashing implies state.actor.pendingStashing >= state.actor.pending[i].remaining),
    state.actor.internalStash.indices().forall(j => isHeld(state.actor, state.actor.internalStash[j]) implies and {
      state.actor.firstRuns.indices().forall(i => state.actor.firstRuns[i] < state.actor.internalStash[j].id),
      state.actor.internalStash.indices().forall(i =>
        (i < j and isHeld(state.actor, state.actor.internalStash[i])) implies state.actor.internalStash[i].id < state.actor.internalStash[j].id),
    }),
  }

  // What unstashAll() returns runs before every command that the internal stash holds.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:582-595
  val unstashedRunFirst = not(state.actor.overtaken)

  // A defer with nothing pending runs before the command goes on.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:494-521
  val deferRunsInline = state.actor.inlineDefers.forall(id =>
    state.actor.log.indices().exists(i => i > 0 and state.actor.log[i] == AFTER_DEFER + id and state.actor.log[i - 1] == id))

  // The user stash holds commands only, never a journal response.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:582-595
  val onlyCommandsAreStashed = state.actor.userStash.indices().forall(i => kindOf(state.actor, state.actor.userStash[i]) == Stash)

  // Only batch rejections encode the command and position without the call count.
  // Single events, including nested persists, log their id (negated when stash failed).
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:893-900
  val rejectedHandlersNeverRun: bool = state.actor.rejected.indices().forall(i => {
    val rejected = state.actor.rejected[i]
    state.actor.log.indices().forall(j => {
      val logged = state.actor.log[j]
      if (rejected > MAX_COMMANDS and rejected < AFTER_DEFER)
        not(logged >= rejected * 10 and logged < rejected * 10 + 10)
      else logged != rejected and logged != -rejected
    })
  })

  // A completed single event cannot remain in the queue, even when its handler panics.
  // Batch callbacks log their position and count separately from the command id.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:961-993
  val handledInvocationsAreGone: bool = state.actor.pending.indices().forall(i => {
    val id = state.actor.pending[i].id
    state.actor.log.indices().forall(j => state.actor.log[j] != id and state.actor.log[j] != -id)
  })

  // fraktor-added: check the bound on messages handled per input.
  val atRest = state.actor.mailbox.length() == 0

  // While unstashAll() is drained, the user stash in front may exceed the capacity: prepend does not
  // check it (590-595).
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:222-235
  val internalStashIsBounded = atRest implies state.actor.internalStash.length() <= CAP

  // Unlike the internal stash, the user stash never receives more than its capacity.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Stash.scala:181-188
  val userStashIsBounded = state.actor.userStash.length() <= CAP

  // Completing a command also releases the stash when its inline handler panics.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:941-964
  val stashedCommandsRun: bool =
    (atRest and state.actor.mode == ProcessingCommands) implies state.actor.internalStash.length() == 0

  // The journal is asked to delete all messages, or no more than it was given.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:536-544
  val deletionsStayInRange =
    state.actor.deleted.indices().forall(i => state.actor.deleted[i] == DELETE_ALL or state.actor.deleted[i] <= state.actor.stored)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:536-544
  val deletingAllIsNeverRefused = state.actor.refused.indices().forall(i => state.actor.refused[i] != DELETE_ALL)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/AtLeastOnceDelivery.scala:309-317
  val confirmedAreForgotten = state.actor.unconfirmed.indices().forall(i => not(state.actor.confirmed.contains(state.actor.unconfirmed[i])))

  // The timer runs only while something waits for a confirmation.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/AtLeastOnceDelivery.scala:309-317
  val timerNeedsADelivery = state.actor.redelivering implies state.actor.unconfirmed.length() > 0

  // An input leads to a bounded number of messages, and the runs handle them all.
  // fraktor-added: check the bound on messages handled per input.
  val settled = atRest or state.actor.turns < TURNS

  // Atomic writes are accepted or rejected as a whole. Each successful event therefore
  // observes its own position as the call count, even when several batches are pending.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/test/scala/org/apache/pekko/persistence/PersistentActorJournalProtocolSpec.scala:73-86
  val sharedBatchHandlerCountsMonotonically: bool = and {
    state.actor.pending.indices().forall(i => and {
      state.actor.pending[i].remaining > 0,
      state.actor.pending[i].invocations >= 0,
      state.actor.pending[i].invocations + state.actor.pending[i].remaining <= BATCH_SIZE,
    }),
    not(state.actor.batchCountBroken),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/test/scala/org/apache/pekko/persistence/PersistentActorSpec.scala:366-380
  val emptyBatchNeverRunsHandler: bool = state.actor.emptyBatchIds.forall(id => and {
    state.actor.log.indices().forall(i => {
      val v = state.actor.log[i]
      v != id and not(v >= id * 100 + 10 and v < id * 100 + 100)
    }),
    state.actor.rejected.indices().forall(i => {
      val r = state.actor.rejected[i]
      r != id and not(r >= id * 10 and r < id * 10 + 10)
    }),
  })

  // fraktor-added: check the conjunction in one solver query per step. Each term
  // remains independently checkable against its corresponding mutant.
  val invariant: bool = [
    sharedBatchHandlerCountsMonotonically,
    emptyBatchNeverRunsHandler,
    commandsRunInArrivalOrder,
    unstashedRunFirst,
    deferRunsInline,
    onlyCommandsAreStashed,
    rejectedHandlersNeverRun,
    handledInvocationsAreGone,
    internalStashIsBounded,
    userStashIsBounded,
    stashedCommandsRun,
    deletionsStayInRange,
    deletingAllIsNeverRefused,
    confirmedAreForgotten,
    timerNeedsADelivery,
    settled,
  ].foldl(true, (holds, term) => holds and term)

  // PersistentActorStashingSpec: the user stash [1, 2] goes in front of the internal stash [5, 6].
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:582-595
  run userStashBeforeInternalStashTest =
    initEmpty
      .then(send(Stash))
      .then(send(Stash))
      .then(send(Persist))
      .then(send(UnstashAll))
      .then(send(Defer))
      .then(send(PersistAsync))
      .then(answerWrite(true))
      .expect(state.obs.log == [3, 4, 1, 2, 5, 105])

  // Two commands wait while the first persists, and the second persists as well.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:941-993
  run internalStashKeepsOrderTest =
    initEmpty
      .then(send(Persist))
      .then(send(Persist))
      .then(send(Defer))
      .then(answerWrite(true))
      .expect(state.obs.log == [1])
      .then(answerWrite(true))
      .expect(state.obs.log == [1, 2, 3, 103])

  // persistAsync does not stop later commands, and a defer waits for it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:941-993
  run asyncAndDeferTest =
    initEmpty
      .then(send(Defer))
      .then(send(PersistAsync))
      .then(send(DeferAsync))
      .then(send(Defer))
      .then(send(DeferAsync))
      .expect(state.obs.log == [1, 101, 103, 104])
      .then(answerWrite(true))
      .expect(state.obs.log == [1, 101, 103, 104, 2, 3, 4, 5, 105])

  // A failing handler restarts the actor, and what waited runs in the order in which it arrived.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:280-311
  run failingHandlerRestartsTest =
    initEmpty
      .then(send(Stash))
      .then(send(PersistFail))
      .then(send(Defer))
      .then(send(Defer))
      .then(answerWrite(true))
      .expect(state.obs == { ...observe(startActor), log: [2, 1, 3, 103, 4, 104], restarts: 1 })

  // A resumed actor goes on with the next handler, and event 2 does not reach handler 1 again.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:881-892
  run panickingAsyncHandlerIsResumedTest =
    initEmpty
      .then(send(AsyncPanic))
      .then(send(PersistAsync))
      .then(answerWrite(true))
      .expect(state.obs.log == [1])
      .then(answerWrite(true))
      .then(send(Defer))
      .expect(state.obs == { ...observe(startActor), log: [1, 2, 3, 103] })

  // The panicking handler ends the stashing that its defer began, and all that waited runs in order.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:909-918
  run panickingDeferHandlerIsResumedTest =
    initEmpty
      .then(send(PersistAsync))
      .then(send(DeferPanic))
      .then(send(Defer))
      .then(send(Defer))
      .then(answerWrite(true))
      .expect(state.obs == { ...observe(startActor), log: [102, 1, 2, 3, 103, 4, 104] })

  // With nothing pending the panic leaves the command, which skips the rest of the command only.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:941-959
  run panickingCommandIsResumedTest =
    initEmpty
      .then(send(Persist))
      .then(send(DeferPanic))
      .then(send(Defer))
      .then(send(Defer))
      .then(answerWrite(true))
      .expect(state.obs == { ...observe(startActor), log: [1, 2, 3, 103, 4, 104] })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:582-595
  run stashInHandlerIsRefusedTest =
    initEmpty
      .then(send(PersistStash))
      .then(answerWrite(true))
      .then(send(UnstashAll))
      .expect(state.obs.log == [-1, 2])

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:893-900
  run rejectedWriteTest =
    initEmpty
      .then(send(Persist))
      .then(send(Persist))
      .then(answerWrite(false))
      .then(answerWrite(true))
      .expect(state.obs.log == [2] and state.obs.rejected == [1])

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:222-235
  run overflowTest =
    initEmpty
      .then(send(Persist))
      .then(send(Defer))
      .then(send(Defer))
      .then(send(Defer))
      .then(send(Defer))
      .expect(state.obs.overflowed == 1)
      .then(answerWrite(true))
      .expect(state.obs.log == [1, 2, 102, 3, 103, 4, 104])

  // Command 4 finds the user stash full and is lost. The restart returns the three others.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Stash.scala:181-188
  run userStashOverflowRestartsTest =
    initEmpty
      .then(send(Stash))
      .then(send(Stash))
      .then(send(Stash))
      .expect(state.obs == observe(startActor))
      .then(send(Stash))
      .expect(state.obs == { ...observe(startActor), log: [1, 2, 3], restarts: 1 })
      .then(send(Defer))
      .expect(state.obs.log == [1, 2, 3, 5, 105])

  // 961-964 pops the nested persist without counting it down, so command 2 is the last to run.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:941-993
  run nestedPersistKeepsStashingTest =
    initEmpty
      .then(send(AsyncPersist))
      .then(answerWrite(true))
      .then(answerWrite(true))
      .then(send(Defer))
      .then(send(Defer))
      .expect(state.obs.log == [1, 201, 2, 102])

  // The last number is 0 until the journal answers, so 1 is refused and then allowed.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:536-544
  run deleteMessagesTest =
    initEmpty
      .then(send(PersistAsync))
      .then(send(DeleteBeyond))
      .expect(state.obs.refused == [1])
      .then(answerWrite(true))
      .then(send(DeleteLast))
      .then(send(DeleteBeyond))
      .then(send(DeleteAll))
      .expect(state.obs.deleted == [1, DELETE_ALL] and state.obs.refused == [1, 2])

  // A deletion waits in the internal stash like any command, and sees the number of the write.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:536-544
  run deleteWaitsForPersistTest =
    initEmpty
      .then(send(Persist))
      .then(send(DeleteLast))
      .expect(state.obs.deleted == [])
      .then(answerWrite(true))
      .expect(state.obs.deleted == [1])

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/AtLeastOnceDelivery.scala:309-317
  run deliverUntilConfirmedTest =
    initEmpty
      .then(send(Deliver))
      .then(send(Deliver))
      .then(tick)
      .expect(state.obs.delivered == [1, 2, 1, 2])
      .then(send(Confirm))
      .then(tick)
      .expect(state.obs.delivered == [1, 2, 1, 2, 2])
      .then(send(Confirm))
      .then(tick)
      .expect(state.obs.delivered == [1, 2, 1, 2, 2] and state.obs.unconfirmed == [])

  // A tick is handled while the actor persists.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/AtLeastOnceDelivery.scala:406-410
  run tickWhilePersistingTest =
    initEmpty
      .then(send(Deliver))
      .then(send(Persist))
      .then(tick)
      .expect(state.obs.delivered == [1, 1])

  // The timer that an earlier deliver started sends the restored delivery.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/AtLeastOnceDelivery.scala:371-377
  run restoreWithRunningTimerTest =
    initEmpty
      .then(send(Deliver))
      .then(send(Restore))
      .expect(state.obs.delivered == [1] and state.obs.unconfirmed == [RESTORED])
      .then(tick)
      .expect(state.obs.delivered == [1, RESTORED])

  // Without a timer the restored delivery waits until the next deliver starts one.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/AtLeastOnceDelivery.scala:371-377
  run restoreWaitsForATimerTest =
    initEmpty
      .then(send(Deliver))
      .then(send(Confirm))
      .then(send(Restore))
      .then(tick)
      .expect(state.obs.delivered == [1] and state.obs.unconfirmed == [RESTORED])
      .then(send(Deliver))
      .then(tick)
      .expect(state.obs.delivered == [1, 51, RESTORED, 51])

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:280-311
  run restartForgetsDeliveriesTest =
    initEmpty
      .then(send(Deliver))
      .then(send(PersistFail))
      .then(answerWrite(true))
      .then(tick)
      .then(send(DeleteLast))
      .expect(state.obs.delivered == [1] and state.obs.unconfirmed == [] and state.obs.deleted == [1])

  // Message by message the actor ends where `send` and `answerWrite` bring it.
  // fraktor-added: compare individual steps with the mailbox replay.
  run oneMessageAtATimeTest = {
    val sent = settle({ ...startActor, inputs: [PersistAsync], mailbox: [envelope(Command, command(1))] })
    val both = settle({ ...sent, inputs: [PersistAsync, PersistFail], mailbox: [envelope(Command, command(2))] })
    val first = settle({ ...both, writes: both.writes.tail(), mailbox: replies(both.writes[0].items, true) })
    val last = settle({ ...first, writes: first.writes.tail(), mailbox: replies(first.writes[0].items, true) })
    initEmpty
      .then(issue(PersistAsync))
      .expect(state.actor == sent)
      .then(issue(PersistFail))
      .expect(state.actor == both)
      .then(acknowledge(true))
      .then(completeEvent(false))
      .expect(state.actor == first)
      .then(acknowledge(true))
      .then(completeEvent(true))
      .expect(state.actor == last and state.actor.restarts == 1)
  }

  // fraktor-added: witness that the verification start state is reachable from an empty actor.
  run bothStashesIsReachedTest =
    initEmpty
      .then(issue(Stash))
      .then(issue(Persist))
      .then(issue(UnstashAll))
      .then(issue(DeferAsync))
      .then(acknowledge(true))
      .then(completeEvent(false))
      .expect(state.actor == bothStashes and state.nextId == 5)

  // fraktor-added: witness that the verification start state is reachable from an empty actor.
  run deferBehindWriteIsReachedTest =
    initEmpty
      .then(issue(AsyncPanic))
      .then(issue(DeferAsync))
      .then(acknowledge(true))
      .expect(state.actor == deferBehindWrite and state.nextId == 3)

  // fraktor-added: witness that the verification start state is reachable from an empty actor.
  run writeBehindFailureIsReachedTest =
    initEmpty
      .then(issue(AsyncPersist))
      .then(issue(PersistFail))
      .then(acknowledge(true))
      .then(completeEvent(false))
      .then(acknowledge(true))
      .expect(state.actor == writeBehindFailure and state.nextId == 3)

  // fraktor-added: witness that the verification start state is reachable from an empty actor.
  run fullStashIsReachedTest =
    initEmpty
      .then(issue(PersistStash))
      .then(issue(DeferAsync))
      .then(issue(DeferAsync))
      .then(issue(DeferAsync))
      .expect(state.actor == fullStash and state.nextId == 5)

  // fraktor-added: witness that the verification start state is reachable from an empty actor.
  run fullUserStashIsReachedTest =
    initEmpty
      .then(issue(Stash))
      .then(issue(Stash))
      .then(issue(Stash))
      .expect(state.actor == fullUserStash and state.nextId == 4)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/test/scala/org/apache/pekko/persistence/PersistentActorJournalProtocolSpec.scala:73-86
  run persistAllSharedHandlerOrderAndStashingTest =
    initEmpty.then(send(PersistAll)).then(send(Defer)).then(answerWrite(true))
      .expect(state.obs.log == [111, 122, 133, 2, 102])

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/test/scala/org/apache/pekko/persistence/PersistentActorJournalProtocolSpec.scala:73-86
  run persistAllAsyncInterleavesAndSharesHandlerTest =
    initEmpty.then(send(PersistAllAsync)).then(send(DeferAsync))
      .expect(state.obs.log == [102])
      .then(answerWrite(true))
      .expect(state.obs.log == [102, 111, 122, 133, 2])

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/test/scala/org/apache/pekko/persistence/PersistentActorSpec.scala:366-380
  run persistAllEmptyNoOpTest =
    initEmpty.then(send(DeferAsync)).then(send(PersistAllEmpty))
      .then(send(DeferAsync)).then(send(PersistAllAsyncEmpty)).then(send(Defer))
      .expect(state.obs.log == [1, 101, 3, 103, 5, 105] and state.actor.writes == [] and state.actor.sequenceNr == 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:893-900
  run persistAllRejectedSkipsHandlerAndUnstashesTest =
    initEmpty.then(send(PersistAll)).then(send(Defer)).then(answerWrite(false))
      .expect(state.obs.rejected == [11, 12, 13] and state.obs.log == [2, 102])

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:423-442
  run persistAllNestedPersistTest =
    initEmpty.then(send(PersistAllNested)).then(send(Defer)).then(answerWrite(true))
      .expect(state.obs.log == [111, 122, 133])
      .then(answerWrite(true))
      .expect(state.obs.log == [111, 122, 133, 201, 2, 102])

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:893-900
  run rejectedNestedPersistTest =
    initEmpty.then(send(PersistAllNested)).then(send(Defer)).then(answerWrite(true))
      .expect(state.obs.log == [111, 122, 133])
      .then(answerWrite(false))
      .expect(rejectedHandlersNeverRun and state.obs.rejected == [201] and state.obs.log == [111, 122, 133, 2, 102])

  // fraktor-added: witness that the verification start state is reachable from an empty actor.
  run batchPendingIsReachedTest =
    initEmpty.then(issue(PersistAll)).then(issue(Defer)).then(acknowledge(true))
      .expect(state.actor == batchPending and state.nextId == 3)
}
