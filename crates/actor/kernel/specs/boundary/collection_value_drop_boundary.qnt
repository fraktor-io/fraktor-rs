// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What the owner of a collection of the kernel relies on when the collection lets go of values of
// the user (#4089).
//
// Pekko keeps these values in plain references and leaves them to the garbage collector. Rust drops
// a value on the thread that lets go of it, and a `Drop` of the user may panic. Every value of this
// model does. A collection that dropped its values in one go would end the process with the second
// panic, and one that let a panic out would fail a caller that only put or removed something.
//
// - Every value that a collection lets go of is dropped, whatever the drop of another one does.
// - No value panics while another panic unwinds, unless there is a catch between the two.
// - No such panic reaches the caller, and none takes the place of a panic of the owner.
// - A collection may hold a value several times, or a key beside it. All its copies go with it.
//
// A queue over a `VecDeque` is the one exception. It isolates every removal, but not its own end,
// because the caller brings that storage. So its owner has to empty it first. The crates have no such
// queue outside of tests: `BoundedPriorityQueue` is the one owner, over a `PriorityBackingQueue`
// (crates/actor/kernel/src/kernel/dispatch/message_queue/bounded_priority_queue.rs).
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/util/BoundedBlockingQueue.scala:144-165, actor/src/main/scala/org/apache/pekko/util/BoundedBlockingQueue.scala:220-247, actor/src/main/scala/org/apache/pekko/util/MessageBuffer.scala:57-153, actor/src/main/scala/org/apache/pekko/util/MessageBuffer.scala:236-262, actor/src/main/scala/org/apache/pekko/util/Index.scala:39-188, actor/src/main/scala/org/apache/pekko/util/RecencyList.scala:60-136, actor/src/main/scala/org/apache/pekko/util/FrequencyList.scala:85-266, actor/src/main/scala/org/apache/pekko/util/SegmentedRecencyList.scala:82-185, actor/src/main/scala/org/apache/pekko/util/TypedMultiMap.scala:51-108, actor/src/main/scala/org/apache/pekko/util/WildcardIndex.scala:23-75, actor/src/main/scala/org/apache/pekko/util/DoubleLinkedList.scala:46-121
// spec: actor-tests/src/test/scala/org/apache/pekko/util/MessageBufferSpec.scala:37-163, actor-tests/src/test/scala/org/apache/pekko/util/IndexSpec.scala:51-112, actor-tests/src/test/scala/org/apache/pekko/util/RecencyListSpec.scala:34
// Differences: a value may fail as it is dropped, which the garbage collector never does; a collection counts its copies of a value, of which Pekko keeps one.
module collection_value_drop_rules {
  // fraktor-added: the collections. `DequeQueue` and `PriorityQueue` are `BoundedBlockingQueue` over
  // a `VecDeque` and over a `PriorityBackingQueue`.
  type Kind =
    PriorityQueue | DequeQueue | LinkedList | Recency | Frequency | Segmented | Buffer | BufferMap | KeyIndex | MultiMap | Wildcard

  // fraktor-added: a collection is there, or its owner dropped it, or its owner panicked.
  type Phase = Open | Unused | Unwound

  // fraktor-added: what the owner can see. `held` has the items in the order in which they came, and
  // `extra` those that a map of buffers holds a second message for. `alive` counts the values of the
  // user that the collection still keeps alive, `met` the panics of values that met another panic
  // with no catch between the two, `callerPanics` the drops that failed the caller, and `lostPanics` the
  // panics of the owner that a drop took the place of.
  type Contract = {
    kind: Kind,
    phase: Phase,
    held: List[int],
    extra: Set[int],
    given: Set[int],
    alive: int,
    met: int,
    callerPanics: int,
    lostPanics: int,
  }

  // fraktor-added: how many values of the user a collection keeps for one item. A recency list has
  // the value in two maps. A frequency list and a segmented one have it in three. A buffer has a
  // message and its sender, a map of buffers the id as well, and the other maps a key and a value.
  pure def valuesPerItem(kind: Kind): int =
    if (Set(Frequency, Segmented, BufferMap).contains(kind)) 3
    else if (Set(Recency, Buffer, KeyIndex, MultiMap).contains(kind)) 2
    else 1

  // fraktor-added: a second message in a buffer comes with its sender.
  pure val VALUES_OF_EXTRA: int = 2

  // fraktor-added: nothing stays behind, and nothing goes that the collection still holds.
  pure def everyValueGoes(c: Contract): bool =
    c.alive == c.held.length() * valuesPerItem(c.kind) + c.extra.size() * VALUES_OF_EXTRA

  // fraktor-added: two panics never meet, so the process goes on.
  pure def noTwoPanicsMeet(c: Contract): bool = c.met == 0

  // fraktor-added: the end of a value fails no caller.
  pure def dropsFailNobody(c: Contract): bool = c.callerPanics == 0

  // fraktor-added: an owner that panics gets its own panic back.
  pure def ownPanicGoesOn(c: Contract): bool = c.lostPanics == 0

  // fraktor-added: all four rules together.
  pure def contractHolds(c: Contract): bool = and {
    everyValueGoes(c),
    noTwoPanicsMeet(c),
    dropsFailNobody(c),
    ownPanicGoesOn(c),
  }
}

module collection_value_drop_boundary {
  import collection_value_drop_rules.*

  // fraktor-added: the items that a walk puts into its collection.
  pure val ITEMS: Set[int] = Set(1, 2, 3)

  // fraktor-added: every collection.
  pure val KINDS: Set[Kind] =
    Set(PriorityQueue, DequeQueue, LinkedList, Recency, Frequency, Segmented, Buffer, BufferMap, KeyIndex, MultiMap, Wildcard)

  // fraktor-added: every way to put something in.
  pure val PUTS: Set[Put] = Set(Fresh, Again, Another)

  // fraktor-added: every way to remove something.
  pure val REMOVALS: Set[Removal] = Set(OneItem, TheHead, AllButOne, Everything)

  // fraktor-added: every end of a collection.
  pure val ENDS: Set[Phase] = Set(Unused, Unwound)

  // fraktor-added: the collections that take an item again and keep what they hold of it, or keep
  // the new value in its place. Either way the surplus goes.
  pure val TAKES_AGAIN: Set[Kind] = Set(Recency, Frequency, Segmented, BufferMap, KeyIndex, MultiMap, Wildcard)

  // fraktor-added: the collections that hand out all their items, and keep the copies to themselves.
  pure val HANDS_OUT: Set[Kind] = Set(PriorityQueue, DequeQueue, LinkedList, Recency, Frequency, Segmented, KeyIndex)

  // fraktor-added: the collections with a copy of their own: the iterator of a queue, or a clone.
  pure val COPIES: Set[Kind] = Set(PriorityQueue, DequeQueue, Buffer, BufferMap, MultiMap)

  // fraktor-added: the collections with a call that changes nothing and still drops values: a visit
  // of an index, a union of a map with itself and a map without one of its keys, and a pattern that
  // is refused.
  pure val VISITS: Set[Kind] = Set(KeyIndex, MultiMap, Wildcard)

  // fraktor-added: an item that is not there, one that is, or another message for its buffer.
  type Put = Fresh | Again | Another

  // fraktor-added: which items a removal takes.
  type Removal = OneItem | TheHead | AllButOne | Everything

  // fraktor-added: one collection, and what it has shown.
  type State = {
    kind: Kind,
    phase: Phase,
    held: List[int],
    extra: Set[int],
    given: Set[int],
    alive: int,
    met: int,
    callerPanics: int,
    lostPanics: int,
  }

  // fraktor-added: the single state variable.
  var state: State

  // fraktor-added: an empty collection.
  pure def emptyOf(kind: Kind): State = {
    kind: kind,
    phase: Open,
    held: [],
    extra: Set(),
    given: Set(),
    alive: 0,
    met: 0,
    callerPanics: 0,
    lostPanics: 0,
  }

  // fraktor-added: the state shows every field of the contract as it is.
  pure def view(s: State): Contract = s

  // fraktor-added: the items of a collection without their order.
  pure def itemsOf(held: List[int]): Set[int] = held.indices().map(i => held[i])

  // fraktor-added: the items that `entry` can take now.
  pure def canPut(s: State, entry: Put): Set[int] =
    if (s.phase != Open) Set()
    else match entry {
      | Fresh => ITEMS.exclude(itemsOf(s.held))
      | Again => if (TAKES_AGAIN.contains(s.kind)) itemsOf(s.held) else Set()
      | Another => if (s.kind == BufferMap) itemsOf(s.held).exclude(s.extra) else Set()
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/MessageBuffer.scala:224-250
  // A new item brings its values. Of an item that is there, the collection keeps one set of values.
  pure def putOf(s: State, entry: Put, number: int): State = match entry {
    | Fresh => { ...s, held: s.held.append(number), given: Set(), alive: s.alive + valuesPerItem(s.kind) }
    | Again => { ...s, given: Set() }
    | Another => { ...s, extra: s.extra.union(Set(number)), given: Set(), alive: s.alive + VALUES_OF_EXTRA }
  }

  // fraktor-added: the collections that know `removal`.
  pure def removesBy(removal: Removal): Set[Kind] = match removal {
    | OneItem => Set(PriorityQueue, DequeQueue, Recency, Frequency, Buffer, BufferMap, KeyIndex, MultiMap)
    | TheHead => Set(Buffer)
    | AllButOne => Set(PriorityQueue, DequeQueue, Buffer)
    | Everything => Set(PriorityQueue, DequeQueue, Buffer, KeyIndex)
  }

  // fraktor-added: the items that `removal` takes away. `number` is the one that it names, if any.
  pure def removedBy(s: State, removal: Removal, number: int): Set[int] = match removal {
    | OneItem => Set(number)
    | TheHead => Set(s.held[0])
    | AllButOne => itemsOf(s.held).exclude(Set(number))
    | Everything => itemsOf(s.held)
  }

  // fraktor-added: the values of `items` in the collection.
  pure def valuesOf(s: State, items: Set[int]): int =
    items.size() * valuesPerItem(s.kind) + items.intersect(s.extra).size() * VALUES_OF_EXTRA

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/MessageBuffer.scala:127-153
  // `items` leave with all their values.
  pure def without(s: State, items: Set[int]): State = {
    ...s,
    held: s.held.select(number => not(items.contains(number))),
    extra: s.extra.exclude(items),
    given: Set(),
    alive: s.alive - valuesOf(s, items),
  }

  // fraktor-added: the owner lets go of the collection.
  pure def endedBy(s: State, end: Phase): State = { ...without(s, itemsOf(s.held)), phase: end }

  // fraktor-added: a collection ends with what it holds, but for the queue over a `VecDeque`.
  pure def canEnd(s: State): bool = and {
    s.phase == Open,
    s.kind == DequeQueue implies s.held.length() == 0,
  }

  // fraktor-added: the owner has an empty collection of one kind.
  action init: bool = {
    nondet kind = KINDS.oneOf()
    state' = emptyOf(kind)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/util/MessageBufferSpec.scala:147-163
  // Something comes in.
  action putOne(entry: Put, number: int): bool = all {
    canPut(state, entry).contains(number),
    state' = putOf(state, entry, number),
  }

  // fraktor-added: something comes in, in any way that the collection knows.
  action putAny: bool = {
    nondet entry = PUTS.filter(way => canPut(state, way) != Set()).oneOf()
    nondet number = canPut(state, entry).oneOf()
    putOne(entry, number)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/util/MessageBufferSpec.scala:37-145
  // The collection lets go of items.
  action removeItems(removal: Removal, number: int): bool = all {
    state.phase == Open,
    removesBy(removal).contains(state.kind),
    itemsOf(state.held).contains(number),
    state' = without(state, removedBy(state, removal, number)),
  }

  // fraktor-added: the collection lets go of items in any way that it knows.
  action remove: bool = {
    nondet removal = REMOVALS.filter(way => removesBy(way).contains(state.kind)).oneOf()
    nondet number = itemsOf(state.held).oneOf()
    removeItems(removal, number)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/RecencyList.scala:97-107
  // The caller gets every item once. The other copies go.
  action takeAll: bool = all {
    state.phase == Open,
    HANDS_OUT.contains(state.kind),
    state.held.length() > 0,
    state' = { ...without(state, itemsOf(state.held)), given: itemsOf(state.held) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/Index.scala:102-106
  // A call changes nothing, and lets go of values of its own.
  action visit: bool = all {
    state.phase == Open,
    VISITS.contains(state.kind),
    state.held.length() > 0,
    state' = { ...state, given: Set() },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/BoundedBlockingQueue.scala:244-247
  // A copy of the collection is made, and comes to `end`.
  action copyTo(end: Phase): bool = all {
    state.phase == Open,
    COPIES.contains(state.kind),
    state.held.length() > 0,
    ENDS.contains(end),
    state' = { ...state, given: Set() },
  }

  // fraktor-added: a copy comes to any end.
  action passCopy: bool = {
    nondet end = ENDS.oneOf()
    copyTo(end)
  }

  // fraktor-added: the collection comes to `end`.
  action endAt(end: Phase): bool = all {
    canEnd(state),
    ENDS.contains(end),
    state' = endedBy(state, end),
  }

  // fraktor-added: the collection comes to any end.
  action finish: bool = {
    nondet end = ENDS.oneOf()
    endAt(end)
  }

  // fraktor-added: stutters once the collection is gone.
  action rest: bool = all {
    state.phase != Open,
    state' = state,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { putAny, remove, takeAll, visit, passCopy, finish, rest }

  // fraktor-added: the collection ends with at least two items, or as a queue that was emptied.
  action finishFull: bool = all {
    state.kind == DequeQueue or state.held.length() > 1,
    finish,
  }

  // fraktor-added: a walk gets its first two items.
  action fill: bool = all {
    state.held.length() < 2,
    nondet number = canPut(state, Fresh).oneOf()
    putOne(Fresh, number),
  }

  // fraktor-added: the long walks of the replay. They end with the collection.
  action walk: bool = any { putAny, remove, takeAll, visit, passCopy, finishFull }

  // fraktor-added: the short walks of the replay, in which every collection comes to both ends.
  action walkToEnd: bool = any { fill, finishFull }

  // fraktor-added: a walk gets all items.
  action fillAll: bool = {
    nondet number = canPut(state, Fresh).oneOf()
    putOne(Fresh, number)
  }

  // fraktor-added: a collection with all items lets go of some.
  action removeFull: bool = all {
    state.held.length() == ITEMS.size(),
    remove,
  }

  // fraktor-added: the short walks of the replay, in which a removal finds all items.
  action walkToRemoval: bool = any { fillAll, removeFull }

  // fraktor-added: negative control, the first panic of a collection that ends keeps the rest.
  action mutantEndLeavesRest: bool = {
    nondet end = ENDS.oneOf()
    all {
      canEnd(state),
      state.alive > 1,
      state' = { ...endedBy(state, end), alive: state.alive - 1 },
    }
  }

  // fraktor-added: negative control, a collection that ends drops its values in one go.
  action mutantEndPanicsMeet: bool = all {
    canEnd(state),
    state.alive > 1,
    state' = { ...endedBy(state, Unused), met: 1 },
  }

  // fraktor-added: negative control, the owner gets the panic of a value in place of its own.
  action mutantEndHidesOwnPanic: bool = all {
    canEnd(state),
    state.alive > 0,
    state' = { ...endedBy(state, Unwound), callerPanics: 1, lostPanics: 1 },
  }

  // fraktor-added: negative control, what comes in again fails the caller with its surplus.
  action mutantPutPanicEscapes: bool = {
    nondet entry = Set(Again, Another).filter(way => canPut(state, way) != Set()).oneOf()
    nondet number = canPut(state, entry).oneOf()
    state' = { ...putOf(state, entry, number), callerPanics: 1 }
  }

  // fraktor-added: negative control, a removal fails the caller.
  action mutantRemovalPanicEscapes: bool = {
    nondet removal = REMOVALS.filter(way => removesBy(way).contains(state.kind)).oneOf()
    nondet number = itemsOf(state.held).oneOf()
    all {
      removedBy(state, removal, number) != Set(),
      state' = { ...without(state, removedBy(state, removal, number)), callerPanics: 1 },
    }
  }

  // fraktor-added: negative control, the first panic of a removal keeps the other values.
  action mutantRemovalLeavesRest: bool = {
    nondet removal = REMOVALS.filter(way => removesBy(way).contains(state.kind)).oneOf()
    nondet number = itemsOf(state.held).oneOf()
    all {
      valuesOf(state, removedBy(state, removal, number)) > 1,
      state' = { ...without(state, removedBy(state, removal, number)), alive: state.alive - 1 },
    }
  }

  // fraktor-added: negative control, a removal drops its values in one go.
  action mutantRemovalPanicsMeet: bool = {
    nondet removal = REMOVALS.filter(way => removesBy(way).contains(state.kind)).oneOf()
    nondet number = itemsOf(state.held).oneOf()
    all {
      valuesOf(state, removedBy(state, removal, number)) > 1,
      state' = { ...without(state, removedBy(state, removal, number)), met: 1 },
    }
  }

  // fraktor-added: negative control, the copies of the items that the caller gets stay.
  action mutantTakeLeavesCopies: bool = all {
    HANDS_OUT.contains(state.kind),
    valuesPerItem(state.kind) > 1,
    state.held.length() > 0,
    state' = {
      ...without(state, itemsOf(state.held)),
      given: itemsOf(state.held),
      alive: state.alive - state.held.length(),
    },
  }

  // fraktor-added: negative control, the caller gets the panic of a copy in place of the items.
  action mutantTakePanicEscapes: bool = all {
    HANDS_OUT.contains(state.kind),
    state.held.length() > 0,
    state' = { ...without(state, itemsOf(state.held)), callerPanics: 1 },
  }

  // fraktor-added: negative control, a call that changes nothing fails the caller.
  action mutantVisitPanicEscapes: bool = all {
    VISITS.contains(state.kind),
    state.held.length() > 0,
    state' = { ...state, callerPanics: 1 },
  }

  // fraktor-added: negative control, the first panic of a copy keeps the rest of the copy.
  action mutantCopyLeavesRest: bool = {
    nondet end = ENDS.oneOf()
    all {
      COPIES.contains(state.kind),
      state.held.length() == 2,
      ENDS.contains(end),
      state' = { ...state, alive: state.alive + 1 },
    }
  }

  // fraktor-added: walks of two items that take `mutantEndLeavesRest`.
  action mutantStepEndLeavesRest: bool = any { fill, mutantEndLeavesRest, rest }

  // fraktor-added: walks of two items that take `mutantEndPanicsMeet`.
  action mutantStepEndPanicsMeet: bool = any { fill, mutantEndPanicsMeet, rest }

  // fraktor-added: walks of two items that take `mutantEndHidesOwnPanic`.
  action mutantStepEndHidesOwnPanic: bool = any { fill, mutantEndHidesOwnPanic, rest }

  // fraktor-added: walks of two items that take `mutantPutPanicEscapes`.
  action mutantStepPutPanicEscapes: bool = any { fill, mutantPutPanicEscapes }

  // fraktor-added: walks of two items that take `mutantRemovalPanicEscapes`.
  action mutantStepRemovalPanicEscapes: bool = any { fill, mutantRemovalPanicEscapes }

  // fraktor-added: walks of two items that take `mutantRemovalLeavesRest`.
  action mutantStepRemovalLeavesRest: bool = any { fill, mutantRemovalLeavesRest }

  // fraktor-added: walks of two items that take `mutantRemovalPanicsMeet`.
  action mutantStepRemovalPanicsMeet: bool = any { fill, mutantRemovalPanicsMeet }

  // fraktor-added: walks of two items that take `mutantTakeLeavesCopies`.
  action mutantStepTakeLeavesCopies: bool = any { fill, mutantTakeLeavesCopies }

  // fraktor-added: walks of two items that take `mutantTakePanicEscapes`.
  action mutantStepTakePanicEscapes: bool = any { fill, mutantTakePanicEscapes }

  // fraktor-added: walks of two items that take `mutantVisitPanicEscapes`.
  action mutantStepVisitPanicEscapes: bool = any { fill, mutantVisitPanicEscapes }

  // fraktor-added: walks of two items that take `mutantCopyLeavesRest`.
  action mutantStepCopyLeavesRest: bool = any { fill, mutantCopyLeavesRest }

  // fraktor-added: all rules of the contract hold in every reachable state.
  val contractKept: bool = contractHolds(view(state))

  // fraktor-added: invariant checked by `quint verify`.
  val invariant: bool = and {
    contractKept,
    state.phase != Open implies state.alive == 0,
    itemsOf(state.held).size() == state.held.length(),
    state.extra.subseteq(itemsOf(state.held)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/util/MessageBufferSpec.scala:37-57
  // The head goes with its sender, and the next entry stays.
  run theHeadLeavesWithItsSenderTest = all { state' = emptyOf(Buffer) }
    .then(putOne(Fresh, 1))
    .then(putOne(Fresh, 2))
    .expect(state.alive == 4 and invariant)
    .then(removeItems(TheHead, 1))
    .expect(state.held == [2] and state.alive == 2 and invariant)
    .then(endAt(Unused))
    .expect(state.alive == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/util/MessageBufferSpec.scala:147-163
  // A second message keeps the id that is there. The id goes with both messages.
  run anIdLeavesWithItsMessagesTest = all { state' = emptyOf(BufferMap) }
    .then(putOne(Fresh, 1))
    .then(putOne(Again, 1))
    .then(putOne(Another, 1))
    .expect(state.held == [1] and state.alive == 5 and invariant)
    .then(removeItems(OneItem, 1))
    .expect(state.alive == 0 and state.extra == Set() and state.callerPanics == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/util/IndexSpec.scala:51-64
  // An index refuses a pair that it has, and a visit leaves it alone.
  run aDuplicateChangesNothingTest = all { state' = emptyOf(KeyIndex) }
    .then(putOne(Fresh, 1))
    .then(putOne(Again, 1))
    .then(visit)
    .expect(state.held == [1] and state.alive == 2 and state.callerPanics == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/util/IndexSpec.scala:108-112
  run aClearLeavesNothingTest = all { state' = emptyOf(KeyIndex) }
    .then(putOne(Fresh, 1))
    .then(putOne(Fresh, 2))
    .then(removeItems(Everything, 1))
    .expect(state.held == [] and state.alive == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/util/RecencyListSpec.scala:34
  // The caller gets each value once, and the list keeps no copy.
  run theCallerGetsEachValueOnceTest = all { state' = emptyOf(Recency) }
    .then(putOne(Fresh, 1))
    .then(putOne(Fresh, 2))
    .then(putOne(Again, 1))
    .expect(state.alive == 4 and invariant)
    .then(takeAll)
    .expect(state.given == Set(1, 2) and state.alive == 0 and invariant)

  // fraktor-added: a copy goes, whatever its end, and the queue stays.
  run aCopyLeavesTheQueueAloneTest = all { state' = emptyOf(PriorityQueue) }
    .then(putOne(Fresh, 1))
    .then(putOne(Fresh, 2))
    .then(copyTo(Unwound))
    .then(copyTo(Unused))
    .expect(state.held == [1, 2] and state.alive == 2 and state.lostPanics == 0 and invariant)

  // fraktor-added: a queue over a `VecDeque` is empty before it ends.
  run aQueueOverADequeIsEmptiedFirstTest = all { state' = emptyOf(DequeQueue) }
    .then(putOne(Fresh, 1))
    .then(putOne(Fresh, 2))
    .expect(not(canEnd(state)))
    .then(removeItems(AllButOne, 2))
    .expect(state.held == [2] and state.alive == 1 and invariant)
    .then(removeItems(OneItem, 2))
    .then(endAt(Unused))
    .expect(state.alive == 0 and invariant)

  // fraktor-added: the owner gets its own panic back, and every value goes.
  run theOwnPanicComesThroughTest = all { state' = emptyOf(Frequency) }
    .then(putOne(Fresh, 1))
    .then(putOne(Fresh, 2))
    .then(endAt(Unwound))
    .expect(state.alive == 0 and state.lostPanics == 0 and state.callerPanics == 0 and invariant)

  // fraktor-added: negative control breaks `everyValueGoes` at the end of a collection.
  run mutantEndLeavesRestTest = all { state' = emptyOf(LinkedList) }
    .then(putOne(Fresh, 1))
    .then(putOne(Fresh, 2))
    .then(mutantEndLeavesRest)
    .expect(not(everyValueGoes(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `noTwoPanicsMeet` at the end of a collection.
  run mutantEndPanicsMeetTest = all { state' = emptyOf(LinkedList) }
    .then(putOne(Fresh, 1))
    .then(putOne(Fresh, 2))
    .then(mutantEndPanicsMeet)
    .expect(not(noTwoPanicsMeet(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `ownPanicGoesOn`.
  run mutantEndHidesOwnPanicTest = all { state' = emptyOf(LinkedList) }
    .then(putOne(Fresh, 1))
    .then(mutantEndHidesOwnPanic)
    .expect(not(ownPanicGoesOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `dropsFailNobody` for what comes in again.
  run mutantPutPanicEscapesTest = all { state' = emptyOf(MultiMap) }
    .then(putOne(Fresh, 1))
    .then(mutantPutPanicEscapes)
    .expect(not(dropsFailNobody(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `dropsFailNobody` for a removal.
  run mutantRemovalPanicEscapesTest = all { state' = emptyOf(Recency) }
    .then(putOne(Fresh, 1))
    .then(mutantRemovalPanicEscapes)
    .expect(not(dropsFailNobody(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `everyValueGoes` for a removal.
  run mutantRemovalLeavesRestTest = all { state' = emptyOf(Recency) }
    .then(putOne(Fresh, 1))
    .then(mutantRemovalLeavesRest)
    .expect(not(everyValueGoes(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `noTwoPanicsMeet` for a removal.
  run mutantRemovalPanicsMeetTest = all { state' = emptyOf(Recency) }
    .then(putOne(Fresh, 1))
    .then(mutantRemovalPanicsMeet)
    .expect(not(noTwoPanicsMeet(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `everyValueGoes` for items that the caller gets.
  run mutantTakeLeavesCopiesTest = all { state' = emptyOf(Segmented) }
    .then(putOne(Fresh, 1))
    .then(mutantTakeLeavesCopies)
    .expect(not(everyValueGoes(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `dropsFailNobody` for items that the caller gets.
  run mutantTakePanicEscapesTest = all { state' = emptyOf(Segmented) }
    .then(putOne(Fresh, 1))
    .then(mutantTakePanicEscapes)
    .expect(not(dropsFailNobody(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `dropsFailNobody` for a call that changes nothing.
  run mutantVisitPanicEscapesTest = all { state' = emptyOf(KeyIndex) }
    .then(putOne(Fresh, 1))
    .then(mutantVisitPanicEscapes)
    .expect(not(dropsFailNobody(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `everyValueGoes` for a copy.
  run mutantCopyLeavesRestTest = all { state' = emptyOf(Buffer) }
    .then(putOne(Fresh, 1))
    .then(putOne(Fresh, 2))
    .then(mutantCopyLeavesRest)
    .expect(not(everyValueGoes(view(state))) and not(invariant))
}
