// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// A subscriber requests one tagged event at a time. The journal has a two-row
// page, an empty result, or an outstanding read. Both lookup routes run each trace.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: persistence-query/src/main/scala/org/apache/pekko/persistence/query/scaladsl/EventsByTagQuery.scala:24-56, persistence-query/src/main/scala/org/apache/pekko/persistence/query/scaladsl/CurrentEventsByTagQuery.scala:24-34, persistence-query/src/main/scala/org/apache/pekko/persistence/query/scaladsl/EventsByPersistenceIdQuery.scala:24-44, persistence-query/src/main/scala/org/apache/pekko/persistence/query/scaladsl/CurrentEventsByPersistenceIdQuery.scala:24-35, persistence-query/src/main/scala/org/apache/pekko/persistence/query/scaladsl/PersistenceIdsQuery.scala:23-34, persistence-query/src/main/scala/org/apache/pekko/persistence/query/scaladsl/CurrentPersistenceIdsQuery.scala:23-30
// spec: persistence-query/src/test/scala/org/apache/pekko/persistence/query/journal/leveldb/EventsByTagSpec.scala:137-170, persistence-query/src/test/scala/org/apache/pekko/persistence/query/journal/leveldb/EventsByPersistenceIdSpec.scala:175-206
// Differences: none.
module persistence_query_cursor_contract {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-query/src/test/scala/org/apache/pekko/persistence/query/journal/leveldb/EventsByTagSpec.scala:148-169
  type Phase = Drained | Idle | Reading | Buffered | Polling | Completed | Cancelled | Failed

  // fraktor-added: subscription stimuli recorded for replay.
  type Action = Init | First | Second | Finite | Live | Pending | Cancel | Late | Error | Upper | End | Resume

  // fraktor-added: the last request and the subscriber's observations.
  type State = { actionName: Action, phase: Phase, emitted: int, cursor: int }

  // fraktor-added: one stream per run.
  var state: State

  // fraktor-added: record the delivered offset, never an unconsumed page tail.
  pure def observe(name: Action, phase: Phase, n: int): State =
    { actionName: name, phase: phase, emitted: n, cursor: n }

  // fraktor-added: start at NoOffset.
  action init: bool = state' = observe(Init, Idle, 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-query/src/test/scala/org/apache/pekko/persistence/query/journal/leveldb/EventsByTagSpec.scala:148-169
  action first = all { state.phase == Idle, state' = observe(First, Buffered, 1) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-query/src/test/scala/org/apache/pekko/persistence/query/journal/leveldb/EventsByTagSpec.scala:148-169
  action second = all { state.phase == Buffered, state' = observe(Second, Drained, 2) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-query/src/main/scala/org/apache/pekko/persistence/query/scaladsl/CurrentEventsByTagQuery.scala:24-34
  action finite = all { state.phase == Idle, state' = observe(Finite, Completed, 0) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-query/src/main/scala/org/apache/pekko/persistence/query/scaladsl/EventsByTagQuery.scala:51-56
  action live = all { state.phase == Idle, state' = observe(Live, Polling, 0) }

  // fraktor-added: the read is outstanding when the subscriber cancels.
  action pending = all { state.phase == Idle, state' = observe(Pending, Reading, 0) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-query/src/test/scala/org/apache/pekko/persistence/query/journal/leveldb/EventsByTagSpec.scala:211-223
  action cancel = all {
    Set(Reading, Drained, Buffered, Polling).contains(state.phase),
    state' = observe(Cancel, Cancelled, state.emitted),
  }

  // fraktor-added: a pending future wakes and satisfies the outstanding pull.
  action resume = all { state.phase == Reading, state' = observe(Resume, Buffered, 1) }

  // fraktor-added: a cancelled subscription cannot receive a late response.
  action late = all { state.phase == Cancelled, state' = observe(Late, Cancelled, state.emitted) }

  // fraktor-added: a rejected page fails its stream.
  action error = all { state.phase == Idle, state' = observe(Error, Failed, 0) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-query/src/test/scala/org/apache/pekko/persistence/query/journal/leveldb/EventsByPersistenceIdSpec.scala:186-196
  action upper = all { state.phase == Idle, state' = observe(Upper, Completed, 1) }

  // fraktor-added: closed streams stutter.
  action step: bool = any {
    first, second, resume, pending, finite, live, cancel, late, error, upper,
    all { Set(Completed, Failed).contains(state.phase), state' = observe(End, state.phase, state.emitted) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-query/src/test/scala/org/apache/pekko/persistence/query/journal/leveldb/EventsByTagSpec.scala:137-170
  val invariant: bool = state.cursor == state.emitted and state.emitted <= 2 and
    (state.phase == Buffered implies state.cursor == 1) and
    (state.phase == Polling implies state.emitted == 0)

  // fraktor-added: independent subscriptions under the same lookup route.
  run cursorTest = init.then(first).then(cancel).then(late).expect(state.cursor == 1)
    .then(init).then(pending).then(cancel).then(late).expect(state.emitted == 0)
    .then(init).then(finite).expect(state.phase == Completed)
    .then(init).then(live).expect(state.phase == Polling).then(cancel)
    .then(init).then(first).then(second).then(cancel)
    .then(init).then(pending).then(resume).then(cancel)
    .then(init).then(upper).expect(state.phase == Completed)
    .then(init).then(error).expect(state.phase == Failed)
}
