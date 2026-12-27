// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What a bounded blocking queue does when a collection it calls refuses (#3040).
//
// - `drainTo` polls an element before it adds it to the target. A target that refuses an element
//   ends the call there: the elements before it are in the target, the refused one is in neither
//   queue, and the ones after it stay.
// - That end comes before `notFull.signalAll()`. So a caller that waits for room sleeps on beside
//   the room that the drain made, until something else signals `notFull`. A drain that ends
//   normally wakes it.
// - A backing queue that refuses an element, or that gives none although it is not empty, ends
//   `put`, `offer` and `take` before their signal.
//
// A state is taken where every caller has returned or waits on a condition. At most one caller
// waits for room and one for an element, so no order of the scheduler shows.
// `bounded_blocking_queue_contract.qnt` has the waits of the queue without a refusal.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/util/BoundedBlockingQueue.scala:50-113, actor/src/main/scala/org/apache/pekko/util/BoundedBlockingQueue.scala:189-212
// spec: actor-tests/src/test/scala/org/apache/pekko/util/BoundedBlockingQueueSpec.scala:558-574
// Differences: none.
module bounded_blocking_queue_refusal_contract {
  // fraktor-added: the capacity of the queue in the model.
  pure val CAPACITY: int = 2

  // fraktor-added: a bound on the elements of one walk.
  pure val MOST: int = 6

  // The calls that offer an element to the backing queue.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/BoundedBlockingQueue.scala:50-113
  type Insertion = Put | Offer | OfferFor

  // `EveryNotFull` is `notFull.signalAll()`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/BoundedBlockingQueue.scala:46-48
  type Signal = NotEmpty | NotFull | EveryNotFull

  // How the last call ended. A refusal is an exception in Pekko, and names its element here.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/BoundedBlockingQueue.scala:50-212
  type Answer =
    NotAsked | Waits | Stored | Took(int) | Moved(int) | TargetRefused(int) | BackingRefused(int) | BackingGaveNothing

  // fraktor-added: the queue and its waiters before the last call, for the invariants of a step.
  type Before = { queue: List[int], putters: List[int], takers: int }

  // fraktor-added: one record. `putters` has the element of the caller that waits for room, `target`
  // what the last drain moved, `out` every element that has left the queue or never entered it, and
  // `signalled` the signals of the last call. `leftAsleep` says that a refused drain made room
  // beside a waiting caller that has not returned since.
  type State = {
    queue: List[int],
    putters: List[int],
    takers: int,
    target: List[int],
    out: Set[int],
    answer: Answer,
    signalled: Set[Signal],
    nextElement: int,
    leftAsleep: bool,
    before: Before,
  }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/BoundedBlockingQueue.scala:30-39
  pure val initial: State = {
    queue: List(),
    putters: List(),
    takers: 0,
    target: List(),
    out: Set(),
    answer: NotAsked,
    signalled: Set(),
    nextElement: 0,
    leftAsleep: false,
    before: { queue: List(), putters: List(), takers: 0 },
  }

  // fraktor-added: the state in which a new call starts.
  pure def called(s: State): State = {
    ...s,
    target: List(),
    signalled: Set(),
    before: { queue: s.queue, putters: s.putters, takers: s.takers },
  }

  // fraktor-added: the first `count` elements of a list of at most two.
  pure def firstOf(xs: List[int], count: int): List[int] =
    if (count <= 0 or xs.length() == 0) List()
    else if (count == 1) [xs[0]]
    else xs

  // fraktor-added: a list of at most two without its first `count` elements.
  pure def withoutFirst(xs: List[int], count: int): List[int] =
    if (count <= 0) xs
    else if (count == 1 and xs.length() == 2) [xs[1]]
    else List()

  // fraktor-added: the elements of a list of at most two.
  pure def elementsOf(xs: List[int]): Set[int] =
    if (xs.length() == 0) Set()
    else if (xs.length() == 1) Set(xs[0])
    else Set(xs[0], xs[1])

  // `notFull` has been signalled: the caller that waits for room checks the size again, puts its
  // element in and signals `notEmpty`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/BoundedBlockingQueue.scala:55-64
  pure def putterWoken(s: State): State =
    if (s.putters.length() == 0 or s.queue.length() >= CAPACITY) s
    else {
      ...s,
      queue: s.queue.append(s.putters[0]),
      putters: List(),
      signalled: s.signalled.union(Set(NotEmpty)),
      leftAsleep: false,
    }

  // The head leaves the queue, and `notFull` is signalled.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/BoundedBlockingQueue.scala:72-77
  pure def headTaken(s: State): State = putterWoken({
    ...s,
    queue: withoutFirst(s.queue, 1),
    out: s.out.union(Set(s.queue[0])),
    signalled: s.signalled.union(Set(NotFull)),
  })

  // The element enters the queue, and `notEmpty` is signalled: a caller that waits for an element
  // takes it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/BoundedBlockingQueue.scala:55-61
  pure def inserted(s: State, element: int): State = {
    val stored = {
      ...s,
      queue: s.queue.append(element),
      answer: Stored,
      signalled: s.signalled.union(Set(NotEmpty)),
    }
    if (stored.takers == 0) stored else headTaken({ ...stored, takers: 0 })
  }

  // `drainTo` with a target that has `room` places left, for at most `most` elements.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/BoundedBlockingQueue.scala:191-212
  pure def drained(s: State, room: int, most: int): State = {
    val wanted = if (s.queue.length() < most) s.queue.length() else most
    if (wanted <= room) {
      val moved = {
        ...s,
        queue: withoutFirst(s.queue, wanted),
        target: firstOf(s.queue, wanted),
        out: s.out.union(elementsOf(firstOf(s.queue, wanted))),
        answer: Moved(wanted),
      }
      if (wanted == 0) moved else putterWoken({ ...moved, signalled: Set(EveryNotFull) })
    } else {
      ...s,
      queue: withoutFirst(s.queue, room + 1),
      target: firstOf(s.queue, room),
      out: s.out.union(elementsOf(firstOf(s.queue, room + 1))),
      answer: TargetRefused(s.queue[room]),
      leftAsleep: s.leftAsleep or s.putters.length() > 0,
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/BoundedBlockingQueue.scala:30-39
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/BoundedBlockingQueue.scala:50-66
  action putElement: bool = all {
    state.nextElement < MOST,
    state.queue.length() < CAPACITY or state.putters.length() == 0,
    val s = { ...called(state), nextElement: state.nextElement + 1 }
    state' =
      if (s.queue.length() < CAPACITY) inserted(s, state.nextElement)
      else { ...s, putters: [state.nextElement], answer: Waits },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/BoundedBlockingQueue.scala:68-84
  action takeElement: bool = all {
    state.takers == 0,
    val s = called(state)
    state' =
      if (s.queue.length() > 0) headTaken({ ...s, answer: Took(s.queue[0]) })
      else { ...s, takers: 1, answer: Waits },
  }

  // fraktor-added: `drain` with chosen bounds, for the named runs.
  action drainWith(room: int, most: int): bool = state' = drained(called(state), room, most)

  // `c.add(e)` throws in a target that is full.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/BoundedBlockingQueue.scala:189-212
  action drain: bool = {
    nondet room = Set(0, 1, 2).oneOf()
    nondet most = Set(1, 2).oneOf()
    drainWith(room, most)
  }

  // `require(backing.offer(e))` fails in a queue that is not full.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/BoundedBlockingQueue.scala:56-58
  action refusedInsertion: bool = {
    nondet insertion = Set(Put, Offer, OfferFor).oneOf()
    all {
      state.nextElement < MOST,
      state.queue.length() < CAPACITY,
      state' = {
        ...called(state),
        out: state.out.union(Set(state.nextElement)),
        answer: BackingRefused(state.nextElement),
        nextElement: state.nextElement + 1,
      },
    }
  }

  // `require(e ne null)` fails in a queue that is not empty.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/BoundedBlockingQueue.scala:72-75
  action takeOfNothing: bool = all {
    state.queue.length() > 0,
    state' = { ...called(state), answer: BackingGaveNothing },
  }

  // fraktor-added: next-state relation of the model. A drain is always possible, so no walk ends early.
  action step: bool = any { putElement, takeElement, drain, refusedInsertion, takeOfNothing }

  // fraktor-added: negative control, a refused drain signals the caller that waits for room.
  action mutantRefusedDrainWakes: bool = all {
    state.queue.length() == CAPACITY,
    state.putters.length() > 0,
    val refused = drained(called(state), 1, CAPACITY)
    state' = putterWoken({ ...refused, signalled: Set(EveryNotFull) }),
  }

  // fraktor-added: negative control, the refused element stays at the head of the queue.
  action mutantRefusedElementStays: bool = all {
    state.queue.length() == CAPACITY,
    val refused = drained(called(state), 1, CAPACITY)
    state' = { ...refused, queue: withoutFirst(state.queue, 1), out: state.out.union(Set(state.queue[0])) },
  }

  // fraktor-added: negative control, a refused drain puts everything back.
  action mutantRefusedDrainRollsBack: bool = all {
    state.queue.length() == CAPACITY,
    val refused = drained(called(state), 1, CAPACITY)
    state' = { ...refused, queue: state.queue, target: List(), out: state.out },
  }

  // fraktor-added: negative control, a drain that ends normally wakes nobody.
  action mutantDrainWakesNobody: bool = all {
    state.queue.length() == CAPACITY,
    state.putters.length() > 0,
    state' = {
      ...called(state),
      queue: List(),
      target: state.queue,
      out: state.out.union(elementsOf(state.queue)),
      answer: Moved(CAPACITY),
    },
  }

  // fraktor-added: negative control, an element that the backing queue refuses is lost without a word.
  action mutantRefusedInsertionIsHidden: bool = all {
    state.nextElement < MOST,
    state.queue.length() < CAPACITY,
    state' = { ...called(state), answer: Stored, nextElement: state.nextElement + 1 },
  }

  // fraktor-added: negative control, a refused insertion signals `notEmpty`.
  action mutantRefusedInsertionSignals: bool = all {
    state.nextElement < MOST,
    state.queue.length() < CAPACITY,
    state' = {
      ...called(state),
      out: state.out.union(Set(state.nextElement)),
      answer: BackingRefused(state.nextElement),
      signalled: Set(NotEmpty),
      nextElement: state.nextElement + 1,
    },
  }

  // fraktor-added: negative control, a take that got nothing signals `notFull`.
  action mutantTakeOfNothingSignals: bool = all {
    state.queue.length() == CAPACITY,
    state' = { ...called(state), answer: BackingGaveNothing, signalled: Set(NotFull) },
  }

  // fraktor-added: the walks of the negative control of this name.
  action mutantStepRefusedDrainWakes: bool = any { step, mutantRefusedDrainWakes }

  // fraktor-added: the walks of the negative control of this name.
  action mutantStepRefusedElementStays: bool = any { step, mutantRefusedElementStays }

  // fraktor-added: the walks of the negative control of this name.
  action mutantStepRefusedDrainRollsBack: bool = any { step, mutantRefusedDrainRollsBack }

  // fraktor-added: the walks of the negative control of this name.
  action mutantStepDrainWakesNobody: bool = any { step, mutantDrainWakesNobody }

  // fraktor-added: the walks of the negative control of this name.
  action mutantStepRefusedInsertionIsHidden: bool = any { step, mutantRefusedInsertionIsHidden }

  // fraktor-added: the walks of the negative control of this name.
  action mutantStepRefusedInsertionSignals: bool = any { step, mutantRefusedInsertionSignals }

  // fraktor-added: the walks of the negative control of this name.
  action mutantStepTakeOfNothingSignals: bool = any { step, mutantTakeOfNothingSignals }

  // Every element is in one place: the queue, a waiting caller, or out.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/util/BoundedBlockingQueueSpec.scala:566-574
  val noElementIsLost: bool = and {
    elementsOf(state.queue).union(elementsOf(state.putters)).union(state.out) == 0.to(MOST - 1).filter(element => element < state.nextElement),
    state.queue.length() + state.putters.length() + state.out.size() == state.nextElement,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/BoundedBlockingQueue.scala:86-97
  val bounded: bool = state.queue.length() <= CAPACITY

  // Only a refused drain leaves a caller asleep beside room.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/BoundedBlockingQueue.scala:200-209
  val onlyARefusedDrainLeavesAsleep: bool = and {
    state.putters.length() > 0 implies (state.queue.length() == CAPACITY or state.leftAsleep),
    state.takers > 0 implies state.queue.length() == 0,
  }

  // The queue before a refused drain was the target, the refused element, and what is left. Nobody
  // is woken, although there is room.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/BoundedBlockingQueue.scala:200-209
  val aRefusedDrainEndsAtItsElement: bool = match state.answer {
    | TargetRefused(element) => and {
        state.before.queue.length() == state.target.length() + 1 + state.queue.length(),
        firstOf(state.before.queue, state.target.length()) == state.target,
        state.before.queue[state.target.length()] == element,
        withoutFirst(state.before.queue, state.target.length() + 1) == state.queue,
        state.putters == state.before.putters,
        state.signalled == Set(),
      }
    | _ => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/BoundedBlockingQueue.scala:207-208
  val aDrainThatMovesWakes: bool = match state.answer {
    | Moved(count) => and {
        state.target == firstOf(state.before.queue, count),
        state.target.length() == count,
        count > 0 implies (state.signalled.contains(EveryNotFull) and state.putters == List()),
        count == 0 implies state.signalled == Set(),
      }
    | _ => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/BoundedBlockingQueue.scala:56-75
  val aRefusingBackingQueueChangesNothing: bool = match state.answer {
    | BackingRefused(element) => state.out.contains(element) and (
        state.before == { queue: state.queue, putters: state.putters, takers: state.takers }
          and state.signalled == Set()
      )
    | BackingGaveNothing =>
        state.before == { queue: state.queue, putters: state.putters, takers: state.takers }
          and state.signalled == Set()
    | _ => true
  }

  // fraktor-added: every rule of the contract.
  val invariant: bool = and {
    noElementIsLost,
    bounded,
    onlyARefusedDrainLeavesAsleep,
    aRefusedDrainEndsAtItsElement,
    aDrainThatMovesWakes,
    aRefusingBackingQueueChangesNothing,
  }

  // The drain moved 0 and lost its hold on 1. The caller with 2 sleeps on, a later put does not
  // wake it, and the next take does.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/BoundedBlockingQueue.scala:200-209
  run refusedDrainLeavesThePutterAsleepTest = init
    .then(putElement).then(putElement).then(putElement).expect(state.answer == Waits and invariant)
    .then(drainWith(1, 2)).expect(and {
      state.answer == TargetRefused(1),
      state.target == [0],
      state.queue == List(),
      state.putters == [2],
      invariant,
    })
    .then(putElement).expect(state.queue == [3] and state.putters == [2] and invariant)
    .then(takeElement).expect(state.queue == [2] and state.putters == List() and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/BoundedBlockingQueue.scala:200-203
  run refusedFirstElementLeavesTheQueueTest = init
    .then(putElement).then(putElement)
    .then(drainWith(0, 2)).expect(state.answer == TargetRefused(0) and state.queue == [1] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/util/BoundedBlockingQueueSpec.scala:558-574
  run fullDrainWakesThePutterTest = init
    .then(putElement).then(putElement).then(putElement)
    .then(drainWith(2, 2)).expect(and {
      state.answer == Moved(2),
      state.target == [0, 1],
      state.queue == [2],
      state.putters == List(),
      invariant,
    })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/BoundedBlockingQueue.scala:56-58
  run refusedInsertionWakesNoTakerTest = init
    .then(takeElement)
    .then(refusedInsertion)
    .expect(state.answer == BackingRefused(0) and state.takers == 1 and state.queue == List() and invariant)
    .then(putElement).expect(state.takers == 0 and state.out == Set(0, 1) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/BoundedBlockingQueue.scala:72-75
  run takeOfNothingWakesNoPutterTest = init
    .then(putElement).then(putElement).then(putElement)
    .then(takeOfNothing)
    .expect(state.answer == BackingGaveNothing and state.putters == [2] and state.queue == [0, 1] and invariant)

  // fraktor-added: the negative control breaks the contract.
  run mutantRefusedDrainWakesTest = init
    .then(putElement).then(putElement).then(putElement)
    .then(mutantRefusedDrainWakes).expect(not(aRefusedDrainEndsAtItsElement))

  // fraktor-added: the negative control breaks the contract.
  run mutantRefusedElementStaysTest = init
    .then(putElement).then(putElement)
    .then(mutantRefusedElementStays).expect(not(aRefusedDrainEndsAtItsElement))

  // fraktor-added: the negative control breaks the contract.
  run mutantRefusedDrainRollsBackTest = init
    .then(putElement).then(putElement)
    .then(mutantRefusedDrainRollsBack).expect(not(aRefusedDrainEndsAtItsElement))

  // fraktor-added: the negative control breaks the contract.
  run mutantDrainWakesNobodyTest = init
    .then(putElement).then(putElement).then(putElement)
    .then(mutantDrainWakesNobody).expect(not(onlyARefusedDrainLeavesAsleep) and not(aDrainThatMovesWakes))

  // fraktor-added: the negative control breaks the contract.
  run mutantRefusedInsertionIsHiddenTest = init
    .then(mutantRefusedInsertionIsHidden).expect(not(noElementIsLost))

  // fraktor-added: the negative control breaks the contract.
  run mutantRefusedInsertionSignalsTest = init
    .then(takeElement)
    .then(mutantRefusedInsertionSignals).expect(not(aRefusingBackingQueueChangesNothing))

  // fraktor-added: the negative control breaks the contract.
  run mutantTakeOfNothingSignalsTest = init
    .then(putElement).then(putElement)
    .then(mutantTakeOfNothingSignals).expect(not(aRefusingBackingQueueChangesNothing))
}
