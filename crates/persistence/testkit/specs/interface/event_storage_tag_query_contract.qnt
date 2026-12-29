// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// The events that the journal of the test kit keeps, and a live query that follows one tag.
//
// Entity "a" writes at most two events with the tag, entity "b" at most one. Entity "c" has another tag.
// The reader takes one event at a time and resumes after the offset of the last one.
// An offset is the place of an event in the order of all writes. Zero stands for none.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/EventStorage.scala:57-142, persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/query/internal/EventsByTagStage.scala:31-114
// spec: persistence-testkit/src/test/scala/org/apache/pekko/persistence/testkit/query/EventsByTagSpec.scala:145-187, persistence-testkit/src/test/scala/org/apache/pekko/persistence/testkit/query/EventsByTagSpec.scala:224-243, persistence-testkit/src/test/scala/org/apache/pekko/persistence/testkit/query/CurrentEventsByTagSpec.scala:50-85
// Differences: none.
module event_storage_tag_query_contract {
  // fraktor-added: bound of the stored events in one run.
  pure val MAX_OFFSET = 6

  // fraktor-added: the offsets of the tagged events, and what the reader got.
  type State = {
    last: int, accepted: int, wroteA: int,
    eventA1: int, eventA2: int, eventB: int, highest: int,
    cursor: int, gotA1: bool, gotA2: bool, gotB: bool,
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: an empty journal, and a reader that has got nothing.
  pure val initial: State = {
    last: 0, accepted: 0, wroteA: 0,
    eventA1: 0, eventA2: 0, eventB: 0, highest: 0,
    cursor: 0, gotA1: false, gotA2: false, gotB: false,
  }

  // fraktor-added: the higher one of two offsets.
  pure def higher(a: int, b: int): int = if (a > b) a else b

  // fraktor-added: the lower one of two offsets, where zero stands for none.
  pure def lower(a: int, b: int): int = if (a == 0 or (b > 0 and b < a)) b else a

  // fraktor-added: `offset` when it lies after `cursor`, or zero.
  pure def beyond(offset: int, cursor: int): int = if (offset > cursor) offset else 0

  // fraktor-added: the state with the highest offset of the tag.
  pure def settled(s: State): State = { ...s, highest: higher(s.eventA1, higher(s.eventA2, s.eventB)) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/PersistenceTestKitPlugin.scala:47-55
  pure def stored(s: State, count: int): State = { ...s, last: s.last + count, accepted: s.accepted + count }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/query/internal/EventsByTagStage.scala:90-113
  pure def following(s: State): int =
    lower(beyond(s.eventA1, s.cursor), lower(beyond(s.eventA2, s.cursor), beyond(s.eventB, s.cursor)))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/query/internal/EventsByTagStage.scala:104-113
  pure def moved(s: State, offset: int): State = if (offset == 0) s else {
    ...s, cursor: offset,
    gotA1: s.gotA1 or offset == s.eventA1, gotA2: s.gotA2 or offset == s.eventA2, gotB: s.gotB or offset == s.eventB,
  }

  // fraktor-added: an empty journal.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/EventStorage.scala:79-82
  action writeA: bool = all {
    state.last < MAX_OFFSET, state.wroteA < 2,
    state' = settled({
      ...stored(state, 1), wroteA: state.wroteA + 1,
      eventA1: if (state.wroteA == 0) state.last + 1 else state.eventA1,
      eventA2: if (state.wroteA == 0) 0 else state.last + 1,
    }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/test/scala/org/apache/pekko/persistence/testkit/query/EventsByTagSpec.scala:145-156
  action writeBatchA: bool = all {
    state.last + 1 < MAX_OFFSET, state.wroteA == 0,
    state' = settled({ ...stored(state, 2), wroteA: 2, eventA1: state.last + 1, eventA2: state.last + 2 }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/test/scala/org/apache/pekko/persistence/testkit/query/EventsByTagSpec.scala:224-243
  action writeB: bool = all {
    state.last < MAX_OFFSET, state.eventB == 0,
    state' = settled({ ...stored(state, 1), eventB: state.last + 1 }),
  }

  // The event takes its place in the order, and no query for the tag returns it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/EventStorage.scala:101-109
  action writeOther: bool = all { state.last < MAX_OFFSET, state' = stored(state, 1) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/EventStorage.scala:83
  action rejectWrite: bool = state' = state

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/EventStorage.scala:84
  action failWrite: bool = state' = state

  // The entity goes on with its sequence numbers.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/EventStorage.scala:137-142
  action deleteFirstA: bool = all { state.wroteA > 0, state' = settled({ ...state, eventA1: 0 }) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/query/internal/EventsByTagStage.scala:90-113
  action follow: bool = state' = moved(state, following(state))

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    writeA, writeBatchA, writeB, writeOther, rejectWrite, failWrite, deleteFirstA, follow,
  }

  // fraktor-added: negative control, a rejected write that stores its event.
  action mutantRejectStores: bool = all {
    state.last < MAX_OFFSET, state.eventB == 0,
    state' = settled({ ...state, last: state.last + 1, eventB: state.last + 1 }),
  }

  // fraktor-added: negative control, a deletion that gives its offset out again.
  action mutantDeleteReuses: bool = all {
    state.wroteA == 1, state.eventA1 > 0, state.eventA1 == state.last,
    state' = settled({ ...state, eventA1: 0, last: state.last - 1 }),
  }

  // fraktor-added: negative control, a reader that skips to the last event of the tag.
  action mutantFollowSkips: bool = state' = moved(state, beyond(state.highest, state.cursor))

  // `follow` stays enabled, so that no walk ends before its last step.
  // fraktor-added: the model with a rejected write that stores its event.
  action mutantRejectStep: bool = any { writeA, writeOther, follow, mutantRejectStores }

  // fraktor-added: the model with a deletion that gives its offset out again.
  action mutantDeleteStep: bool = any { writeA, writeB, follow, mutantDeleteReuses }

  // fraktor-added: the model with a reader that skips events.
  action mutantFollowStep: bool = any { writeA, writeBatchA, writeB, mutantFollowSkips }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/EventStorage.scala:79-84
  val offsetsCountWrites: bool = state.last == state.accepted

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/test/scala/org/apache/pekko/persistence/testkit/query/EventsByTagSpec.scala:224-243
  val nothingIsMissed: bool = and {
    state.eventA1 > 0 and state.eventA1 <= state.cursor implies state.gotA1,
    state.eventA2 > 0 and state.eventA2 <= state.cursor implies state.gotA2,
    state.eventB > 0 and state.eventB <= state.cursor implies state.gotB,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/test/scala/org/apache/pekko/persistence/testkit/query/CurrentEventsByTagSpec.scala:50-65
  val writesAreOrdered: bool = and {
    state.eventA1 > 0 and state.eventA2 > 0 implies state.eventA1 < state.eventA2,
    state.highest <= state.last,
    state.cursor <= state.last,
  }

  // fraktor-added: the whole contract.
  val invariant: bool = and { offsetsCountWrites, nothingIsMissed, writesAreOrdered }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/test/scala/org/apache/pekko/persistence/testkit/query/EventsByTagSpec.scala:224-243
  run entitiesInterleaveTest = init
    .then(writeA).then(writeB).then(writeOther).then(writeA)
    .then(follow).expect(state.cursor == 1 and invariant)
    .then(follow).expect(state.cursor == 2 and state.gotB and invariant)
    .then(follow).expect(state.cursor == 4 and state.gotA2 and invariant)
    .then(follow).expect(state.cursor == 4 and invariant)

  // fraktor-added: a refused write leaves no gap, and a deleted event is gone before the reader comes.
  run refusedAndDeletedTest = init
    .then(writeBatchA).then(rejectWrite).then(failWrite).then(deleteFirstA).then(writeB)
    .then(follow).expect(state.cursor == 2 and not(state.gotA1) and invariant)
    .then(follow).expect(state.cursor == 3 and state.gotB and invariant)

  // fraktor-added: the negative control breaks the contract.
  run mutantRejectStoresTest = init.then(mutantRejectStores).expect(not(offsetsCountWrites) and not(invariant))

  // fraktor-added: the negative control hides the next event from the reader.
  run mutantDeleteReusesTest = init.then(writeA).then(follow).then(mutantDeleteReuses).then(writeB).then(follow)
    .expect(state.cursor == 1 and not(nothingIsMissed) and not(invariant))

  // fraktor-added: the negative control breaks the contract.
  run mutantFollowSkipsTest = init.then(writeBatchA).then(mutantFollowSkips)
    .expect(not(nothingIsMissed) and not(invariant))
}
