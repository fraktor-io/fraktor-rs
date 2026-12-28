// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// Three objects carry the queried tag and one object carries another tag. Every
// write moves its object to the next offset, so the store holds one change per
// object. A subscription starts after the last offset this subscriber received.
// Both lookup routes run each trace.
//
// This is the contract of the DurableStateStoreQuery trait, for any store. The
// testkit store ends a finite query only on an element at the last offset of all
// tags, and PersistenceTestKitDurableStateStoreSpec.scala:124-129 sees no end after
// an offset beyond that. The trait does not promise this, so it is not modelled.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: persistence-query/src/main/scala/org/apache/pekko/persistence/query/DurableStateChange.scala:26-83, persistence-query/src/main/scala/org/apache/pekko/persistence/query/scaladsl/DurableStateStoreQuery.scala:28-71, persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/state/scaladsl/PersistenceTestKitDurableStateStore.scala:77-145
// spec: persistence-testkit/src/test/scala/org/apache/pekko/persistence/testkit/state/scaladsl/PersistenceTestKitDurableStateStoreSpec.scala:58-150
// Differences: none.
module durable_state_store_query_contract {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-query/src/main/scala/org/apache/pekko/persistence/query/DurableStateChange.scala:52-83
  type Change = { id: str, revision: int, offset: int, deleted: bool }

  // fraktor-added: what the subscriber knows of its stream.
  type Phase = Idle | Following | Waiting | Draining | Completed | Cancelled

  // fraktor-added: stimuli recorded for replay.
  type Action = Init | UpsertA | UpsertB | UpsertC | UpsertOther | DeleteA | ReplaceRead | ReplaceUnread
    | Live | Current | Receive | Wait | Cancel

  // fraktor-added: the store, the changes a finite query still owes, and the received ones.
  type State = {
    actionName: Action, phase: Phase, last: int, store: str -> Change, other: int,
    owed: Set[Change], bound: int, seen: List[Change],
  }

  // fraktor-added: one subscriber per run.
  var state: State

  // fraktor-added: the offset to resume from.
  pure def cursor(s: State): int = if (s.seen.length() == 0) 0 else s.seen[s.seen.length() - 1].offset

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/state/scaladsl/PersistenceTestKitDurableStateStore.scala:108
  pure def after(s: State, offset: int): Set[Change] =
    s.store.keys().map(id => s.store.get(id)).filter(change => change.offset > offset)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/state/scaladsl/PersistenceTestKitDurableStateStore.scala:111
  pure def first(changes: Set[Change]): Change =
    changes.fold(
      { id: "", revision: 0, offset: 0, deleted: false },
      (found, change) => if (found.offset == 0 or change.offset < found.offset) change else found
    )

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/state/scaladsl/PersistenceTestKitDurableStateStore.scala:72-97
  pure def write(s: State, name: Action, id: str, deleted: bool): State = {
    val revision = if (s.store.keys().contains(id)) s.store.get(id).revision + 1 else 1
    val change = { id: id, revision: revision, offset: s.last + 1, deleted: deleted }
    val stored = { ...s, actionName: name, last: s.last + 1, store: s.store.put(id, change) }
    if (s.phase == Waiting) { ...stored, phase: Following, seen: s.seen.append(change) } else stored
  }

  // A finite query ends with its last change, without another request.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/state/scaladsl/PersistenceTestKitDurableStateStore.scala:134-145
  pure def drain(s: State, name: Action, owed: Set[Change]): State = {
    val change = first(owed)
    val left = owed.exclude(Set(change))
    {
      ...s, actionName: name, owed: left, seen: s.seen.append(change),
      phase: if (left == Set()) Completed else Draining,
    }
  }

  // fraktor-added: a stream ends before this subscriber starts the next one.
  pure def detached(s: State): bool = Set(Idle, Completed, Cancelled).contains(s.phase)

  // fraktor-added: an empty store without a subscription.
  action init: bool = state' = {
    actionName: Init, phase: Idle, last: 0, store: Map(), other: 0, owed: Set(), bound: 0, seen: [],
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/state/scaladsl/PersistenceTestKitDurableStateStore.scala:72-79
  action upsert(name: Action, id: str): bool = all {
    state.phase != Draining or not(state.owed.exists(change => change.id == id)),
    state' = write(state, name, id, false),
  }

  // The other tag shares the offsets and reaches no subscriber.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/state/scaladsl/PersistenceTestKitDurableStateStore.scala:108
  action upsertOther = state' = { ...state, actionName: UpsertOther, last: state.last + 1, other: state.other + 1 }

  // The deletion keeps the tag of the object.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/state/scaladsl/PersistenceTestKitDurableStateStore.scala:85-97
  action deleteA = all {
    state.store.keys().contains("a"), not(state.store.get("a").deleted),
    not(state.owed.exists(change => change.id == "a")),
    state' = write(state, DeleteA, "a", true),
  }

  // The finite query has read this change, so it delivers it in spite of the later write.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/test/scala/org/apache/pekko/persistence/testkit/state/scaladsl/PersistenceTestKitDurableStateStoreSpec.scala:102-122
  action replaceRead = all {
    state.phase == Draining,
    state' = write(state, ReplaceRead, first(state.owed).id, false),
  }

  // The most recent change of an unread object lies beyond the upper offset now.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-query/src/main/scala/org/apache/pekko/persistence/query/scaladsl/DurableStateStoreQuery.scala:36-40
  action replaceUnread = all {
    state.phase == Draining, state.owed.size() == 2,
    val unread = first(state.owed.exclude(Set(first(state.owed))))
    state' = { ...write(state, ReplaceUnread, unread.id, false), owed: state.owed.exclude(Set(unread)) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/state/scaladsl/PersistenceTestKitDurableStateStore.scala:101-124
  action live = all { detached(state), state' = { ...state, actionName: Live, phase: Following, bound: 0 } }

  // The first request fixes the upper offset and yields the first change, if any.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/state/scaladsl/PersistenceTestKitDurableStateStore.scala:134-145
  action current = all {
    detached(state),
    val started = { ...state, actionName: Current, bound: state.last }
    val owed = after(state, cursor(state))
    state' = if (owed == Set()) { ...started, phase: Completed } else drain(started, Current, owed),
  }

  // A live query skips the changes that a later one has replaced.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-query/src/main/scala/org/apache/pekko/persistence/query/scaladsl/DurableStateStoreQuery.scala:58-61
  action receive = any {
    all { state.phase == Draining, state' = drain(state, Receive, state.owed) },
    all {
      state.phase == Following, after(state, cursor(state)) != Set(),
      state' = { ...state, actionName: Receive, seen: state.seen.append(first(after(state, cursor(state)))) },
    },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-query/src/main/scala/org/apache/pekko/persistence/query/scaladsl/DurableStateStoreQuery.scala:55-56
  action wait = all {
    state.phase == Following, after(state, cursor(state)) == Set(),
    state' = { ...state, actionName: Wait, phase: Waiting },
  }

  // fraktor-added: the subscriber stops, and may resume after its last offset.
  action cancel = all {
    Set(Following, Waiting, Draining).contains(state.phase),
    state' = { ...state, actionName: Cancel, phase: Cancelled, owed: Set() },
  }

  // fraktor-added: any order of writes and requests.
  action step: bool = any {
    upsert(UpsertA, "a"), upsert(UpsertB, "b"), upsert(UpsertC, "c"), upsertOther, deleteA,
    replaceRead, replaceUnread, live, current, receive, wait, cancel,
  }

  // No change arrives twice, and the changes of one object arrive in revision order.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/state/scaladsl/PersistenceTestKitDurableStateStore.scala:114-121
  val ordered = state.seen.indices().forall(i => state.seen.indices().forall(j => i < j implies and {
    state.seen[i].offset < state.seen[j].offset,
    state.seen[i].id == state.seen[j].id implies state.seen[i].revision < state.seen[j].revision,
  }))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-query/src/main/scala/org/apache/pekko/persistence/query/scaladsl/DurableStateStoreQuery.scala:33-40
  val finite = and {
    state.phase == Completed implies after(state, cursor(state)).forall(change => change.offset > state.bound),
    state.owed.forall(change => cursor(state) < change.offset and change.offset <= state.bound),
    state.phase == Draining iff state.owed != Set(),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-query/src/main/scala/org/apache/pekko/persistence/query/scaladsl/DurableStateStoreQuery.scala:58-59
  val caughtUp = state.phase == Waiting implies after(state, cursor(state)) == Set()

  // fraktor-added: the whole contract.
  val invariant: bool = ordered and finite and caughtUp

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/test/scala/org/apache/pekko/persistence/testkit/state/scaladsl/PersistenceTestKitDurableStateStoreSpec.scala:58-100
  run changesTest = init.then(live).then(wait).then(upsertOther).expect(state.phase == Waiting)
    .then(upsert(UpsertA, "a")).expect(state.seen.length() == 1)
    .then(upsert(UpsertA, "a")).then(upsert(UpsertB, "b")).then(upsert(UpsertA, "a"))
    .then(receive).expect(state.seen[1].id == "b")
    .then(receive).expect(state.seen[2].revision == 3)
    .then(deleteA).then(receive).expect(state.seen[3].deleted and state.seen[3].revision == 4)
    .then(wait).then(cancel).then(upsert(UpsertC, "c"))
    .then(live).then(receive).expect(state.seen[4].id == "c")
    .then(wait).then(upsert(UpsertA, "a")).expect(not(state.seen[5].deleted)).then(cancel)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/test/scala/org/apache/pekko/persistence/testkit/state/scaladsl/PersistenceTestKitDurableStateStoreSpec.scala:102-150
  run currentChangesTest = init.then(current).expect(state.phase == Completed)
    .then(upsert(UpsertA, "a")).then(upsert(UpsertB, "b")).then(upsert(UpsertC, "c")).then(upsertOther)
    .then(current).expect(state.phase == Draining and state.bound == 4)
    .then(upsert(UpsertA, "a")).then(replaceRead).then(replaceUnread)
    .then(receive).expect(state.phase == Completed and state.seen[1].revision == 1)
    .then(deleteA)
    .then(current).then(receive).expect(state.phase == Draining and state.seen[3].id == "c")
    .then(receive).expect(state.phase == Completed and state.seen[4].deleted)
    .then(current).expect(state.phase == Completed and state.seen.length() == 5)
    .then(upsert(UpsertB, "b")).then(upsert(UpsertC, "c")).then(current).then(cancel)
    .then(live).then(receive).expect(state.seen[6].id == "c").then(cancel)
}
