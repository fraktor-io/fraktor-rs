// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// The state of a durable producer queue: what a producer controller gets back after a crash (#434).
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/DurableProducerQueue.scala:73-134
// spec: actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/DurableProducerQueueSpec.scala:28-99
// Differences: none.
//
// A message may be stored under any sequence, also one that is stored already. The queue does not judge the
// sequence, and a message in chunks is stored again from its first chunk after a failure.
module durable_producer_queue_rules {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/DurableProducerQueue.scala:39-41
  // fraktor-added: one name stands for all qualifiers that are not empty.
  type Qualifier = NoQualifier | Named

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/DurableProducerQueue.scala:144-166
  // `content` tells two messages with the same sequence apart.
  type MessageSent = {
    seqNr: int, content: int, ack: bool, qualifier: Qualifier, timestampMillis: int,
    isFirstChunk: bool, isLastChunk: bool,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/DurableProducerQueue.scala:79
  type Confirmation = { seqNr: int, timestampMillis: int }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/DurableProducerQueue.scala:76-81
  type Queue = {
    currentSeqNr: int, highestConfirmedSeqNr: int,
    confirmedSeqNr: Qualifier -> Confirmation, unconfirmed: List[MessageSent],
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/DurableProducerQueue.scala:73-75
  pure val EMPTY: Queue =
    { currentSeqNr: 1, highestConfirmedSeqNr: 0, confirmedSeqNr: Map(), unconfirmed: [] }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/DurableProducerQueue.scala:83-85
  pure def addMessageSent(queue: Queue, sent: MessageSent): Queue =
    { ...queue, currentSeqNr: sent.seqNr + 1, unconfirmed: queue.unconfirmed.append(sent) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/DurableProducerQueue.scala:87-98
  pure def confirmed(queue: Queue, seqNr: int, qualifier: Qualifier, timestampMillis: int): Queue = {
    ...queue,
    highestConfirmedSeqNr:
      if (queue.highestConfirmedSeqNr > seqNr) queue.highestConfirmedSeqNr else seqNr,
    confirmedSeqNr:
      queue.confirmedSeqNr.put(qualifier, { seqNr: seqNr, timestampMillis: timestampMillis }),
    unconfirmed: queue.unconfirmed.select(sent => sent.qualifier != qualifier or sent.seqNr > seqNr),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/DurableProducerQueue.scala:100-102
  pure def cleanup(queue: Queue, qualifiers: Set[Qualifier]): Queue = {
    ...queue,
    confirmedSeqNr:
      queue.confirmedSeqNr.keys().exclude(qualifiers).mapBy(key => queue.confirmedSeqNr.get(key)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/DurableProducerQueue.scala:111-113
  // Only the prefix of length `complete` has a last chunk. Keeping the unfinished suffix in the
  // same list bounds its symbolic capacity to one append per input, even on repeated cleanup.
  type Kept = { complete: int, unconfirmed: List[MessageSent], currentSeqNr: int }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/DurableProducerQueue.scala:114-130
  pure def keepComplete(kept: Kept, sent: MessageSent): Kept = {
    val prefix = if (sent.isFirstChunk) kept.unconfirmed.slice(0, kept.complete) else kept.unconfirmed
    val messages = prefix.append(sent)
    {
      complete: if (sent.isLastChunk) messages.length() else kept.complete,
      unconfirmed: messages,
      currentSeqNr: if (sent.isLastChunk) sent.seqNr + 1 else kept.currentSeqNr,
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/DurableProducerQueue.scala:104-133
  pure def cleanupPartialChunkedMessages(queue: Queue): Queue = {
    val isWhole = queue.unconfirmed.indices().forall(i => {
      val sent = queue.unconfirmed[i]
      sent.isFirstChunk and sent.isLastChunk
    })
    if (isWhole) queue
    else {
      val start = { complete: 0, unconfirmed: [], currentSeqNr: queue.highestConfirmedSeqNr + 1 }
      val kept = queue.unconfirmed.foldl(start, (done, sent) => keepComplete(done, sent))
      { ...queue, currentSeqNr: kept.currentSeqNr, unconfirmed: kept.unconfirmed.slice(0, kept.complete) }
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/DurableProducerQueue.scala:104-106
  // Every chunk that is not the last one stands directly before the next chunk of its message.
  pure def isComplete(unconfirmed: List[MessageSent]): bool =
    unconfirmed.indices().forall(i => or {
      unconfirmed[i].isLastChunk,
      i + 1 < unconfirmed.length() and not(unconfirmed[i + 1].isFirstChunk),
    })
}

module durable_producer_queue_contract {
  import durable_producer_queue_rules.*

  // fraktor-added: the highest sequence of the model.
  pure val MAX_SEQ_NR = 5

  // fraktor-added: the longest list of unconfirmed messages.
  pure val MAX_UNCONFIRMED = 5

  // fraktor-added: the content and the timestamp of the next message come from `clock`.
  type State = { queue: Queue, clock: int }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/DurableProducerQueue.scala:73-75
  pure val initial: State = { queue: EMPTY, clock: 1 }

  // fraktor-added: a message of the model.
  pure def message(s: State, seqNr: int, isFirst: bool, isLast: bool, qualifier: Qualifier): MessageSent = {
    seqNr: seqNr, content: s.clock, ack: false, qualifier: qualifier, timestampMillis: s.clock,
    isFirstChunk: isFirst, isLastChunk: isLast,
  }

  // fraktor-added: the state after a call.
  pure def after(s: State, queue: Queue): State = { queue: queue, clock: s.clock + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/DurableProducerQueue.scala:73-75
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/DurableProducerQueue.scala:83-85
  action store(seqNr: int, isFirst: bool, isLast: bool, qualifier: Qualifier): bool = all {
    state.queue.unconfirmed.length() < MAX_UNCONFIRMED,
    state' = after(state, addMessageSent(state.queue, message(state, seqNr, isFirst, isLast, qualifier))),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/DurableProducerQueue.scala:87-98
  action confirm(seqNr: int, qualifier: Qualifier): bool =
    state' = after(state, confirmed(state.queue, seqNr, qualifier, state.clock))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/DurableProducerQueue.scala:100-102
  action forget(qualifiers: Set[Qualifier]): bool =
    state' = after(state, cleanup(state.queue, qualifiers))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/DurableProducerQueue.scala:104-133
  action dropPartial: bool = state' = after(state, cleanupPartialChunkedMessages(state.queue))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/DurableProducerQueueSpec.scala:30-38
  action storeAny: bool = {
    nondet seqNr = 1.to(MAX_SEQ_NR).oneOf()
    nondet isFirst = Set(false, true).oneOf()
    nondet isLast = Set(false, true).oneOf()
    nondet qualifier = Set(NoQualifier, Named).oneOf()
    store(seqNr, isFirst, isLast, qualifier)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/DurableProducerQueueSpec.scala:45
  action confirmAny: bool = {
    nondet seqNr = 1.to(MAX_SEQ_NR).oneOf()
    nondet qualifier = Set(NoQualifier, Named).oneOf()
    confirm(seqNr, qualifier)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/DurableProducerQueue.scala:243-246
  action forgetAny: bool = {
    nondet qualifiers = Set(NoQualifier, Named).powerset().oneOf()
    forget(qualifiers)
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { storeAny, confirmAny, forgetAny, dropPartial }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/DurableProducerQueue.scala:104-106
  val onlyCompleteMessagesSurvive: bool = {
    val cleaned = cleanupPartialChunkedMessages(state.queue)
    and {
      isComplete(cleaned.unconfirmed),
      // A second start of the queue finds nothing more to drop.
      cleanupPartialChunkedMessages(cleaned) == cleaned,
      // A message in one piece is never dropped.
      state.queue.unconfirmed.indices().forall(i => {
        val sent = state.queue.unconfirmed[i]
        (sent.isFirstChunk and sent.isLastChunk) implies
          cleaned.unconfirmed.indices().exists(j => cleaned.unconfirmed[j] == sent)
      }),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/DurableProducerQueue.scala:95-96
  val highestCoversEveryConfirmation: bool = state.queue.confirmedSeqNr.keys().forall(qualifier =>
    state.queue.confirmedSeqNr.get(qualifier).seqNr <= state.queue.highestConfirmedSeqNr)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/DurableProducerQueue.scala:76-134
  val invariant: bool = onlyCompleteMessagesSurvive and highestCoversEveryConfirmation

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/DurableProducerQueueSpec.scala:29-39
  run addMessageSentTest = init
    .then(store(1, true, true, NoQualifier))
    .expect(state.queue.unconfirmed.length() == 1 and state.queue.currentSeqNr == 2)
    .then(store(2, true, true, NoQualifier))
    .expect(state.queue.unconfirmed.length() == 2 and state.queue.unconfirmed[1].content == 2)
    .expect(state.queue.currentSeqNr == 3 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/DurableProducerQueueSpec.scala:41-49
  run confirmTest = init
    .then(store(1, true, true, NoQualifier)).then(store(2, true, true, NoQualifier))
    .then(confirm(1, NoQualifier))
    .expect(state.queue.unconfirmed.length() == 1 and state.queue.unconfirmed[0].content == 2)
    .expect(state.queue.currentSeqNr == 3 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/DurableProducerQueueSpec.scala:51-65
  run partialMessageIsDroppedTest = init
    .then(store(1, true, true, NoQualifier))
    .then(store(2, true, false, NoQualifier)).then(store(3, false, false, NoQualifier))
    .then(dropPartial)
    .expect(state.queue.unconfirmed.length() == 1 and state.queue.unconfirmed[0].content == 1)
    .expect(state.queue.currentSeqNr == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/DurableProducerQueueSpec.scala:67-78
  run messageStoredAgainReplacesThePartialOneTest = init
    .then(store(1, true, true, NoQualifier))
    .then(store(2, true, false, NoQualifier)).then(store(3, false, false, NoQualifier))
    .then(store(2, true, false, NoQualifier)).then(store(3, false, true, NoQualifier))
    .then(dropPartial)
    .expect(state.queue.unconfirmed.length() == 3)
    .expect(state.queue.unconfirmed[1].content == 4 and state.queue.unconfirmed[2].content == 5)
    .expect(state.queue.currentSeqNr == 4 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/DurableProducerQueueSpec.scala:80-98
  run partialMessageAroundAWholeOneIsDroppedTest = init
    .then(store(4, true, false, NoQualifier)).then(store(5, false, false, NoQualifier))
    .then(store(4, true, true, NoQualifier))
    .then(store(5, true, false, NoQualifier))
    .then(dropPartial)
    .expect(state.queue.unconfirmed.length() == 1 and state.queue.unconfirmed[0].content == 3)
    .expect(state.queue.currentSeqNr == 5 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/DurableProducerQueue.scala:91-96
  run qualifiersAreConfirmedApartTest = init
    .then(store(1, true, true, NoQualifier)).then(store(2, true, true, Named))
    .then(store(3, true, true, NoQualifier))
    .then(confirm(3, NoQualifier))
    .expect(state.queue.unconfirmed.length() == 1 and state.queue.unconfirmed[0].content == 2)
    .then(confirm(2, Named))
    .expect(state.queue.highestConfirmedSeqNr == 3 and state.queue.unconfirmed.length() == 0)
    .then(forget(Set(NoQualifier)))
    .expect(state.queue.confirmedSeqNr.keys() == Set(Named) and state.queue.highestConfirmedSeqNr == 3)
    .expect(invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/DurableProducerQueue.scala:107-113
  run nothingCompleteStartsBehindTheHighestConfirmationTest = init
    .then(store(1, true, true, NoQualifier)).then(confirm(1, NoQualifier))
    .then(store(2, true, false, NoQualifier)).then(dropPartial)
    .expect(state.queue.currentSeqNr == 2 and state.queue.unconfirmed.length() == 0 and invariant)
}
