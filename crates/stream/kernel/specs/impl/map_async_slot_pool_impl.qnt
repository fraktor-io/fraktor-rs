// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-version: 0.2.0
//
// The slots that `mapAsync` and `mapAsyncUnordered` use again for one element after the other.
//
// | spec | Rust |
// |---|---|
// | `gates` | the `WakeGate` of each slot, which lets one wake through until the stage opens it again |
// | `inputs`, `queued` | the async inputs on their way to the stage, for each slot and together |
// | `made` | the slots made so far, each with one `Waker` |
// | `generations`, `admits` | the `SlotTenancy` of each slot, which refuses the lease of an earlier element |
// | `push` | `on_push`: a free slot or a new one, `gate.reopen()`, and the first poll |
// | `complete` | the future completes elsewhere and wakes its waker |
// | `wakeLate` | a waker that outlived its future wakes the slot |
// | `deliver` | `on_future_wake`: `gate.reopen()`, and a poll if a future runs in the slot |
// | `settleLate` | `on_completed`, `complete_slot`: a result under the lease of an element that has left |
//
// The stage never settles a lease twice, because it handles one input after the other. `settleLate` does it all the
// same, so that the fence of the generations has a replay of its own (`src/kernel/async_map/slot_lease_mbt_test.rs`).
//
// Downstream always wants an element, so an ordered result waits only for an earlier element. `push` picks any free
// slot, while the stage takes the one that was freed last.
//
// Rust-specific transitions (docs/guides/testing-and-verification.md 4.1): a deferred callback is an input that comes
// after its element has left, `wakeLate` and `deliver`. A callback from inside a call is a wake during the first poll,
// `WakesAndWaits` and `WakesAndIsReady`. The model leaves out the stop of the stage, after which a waker holds nothing:
// `a_stopped_stage_releases_its_callback_and_the_waker_does_not_keep_it_alive` tests it.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1323-1347, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1400-1494, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1522-1603
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowMapAsyncSpec.scala:62-79, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowMapAsyncUnorderedSpec.scala:44-67
// Differences: Pekko makes a `Holder` for each element, and its future calls the callback once. A Rust future wakes the
// stage as often as it likes, also after its end, so a slot that is used again needs the gate.
module map_async_slot_pool_impl {
  import map_async_slot_pool_rules as contract from "../boundary/map_async_slot_pool_boundary"

  // fraktor-added: bound of the model.
  pure val ELEMENTS = Set(1, 2, 3)

  // fraktor-added: bound of the model.
  pure val PARALLELISM = 2

  // fraktor-added: the slot of an element that was not pushed. Slots count from 1.
  pure val NO_SLOT = 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1355-1498
  type Operator = Ordered | Unordered

  // What a future does in its first poll.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1417-1430
  type How = Waits | WakesAndWaits | IsReady | WakesAndIsReady

  // A `Waiting` element has its result behind an earlier element.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1458-1460
  type Phase = Unsent | Running | Waiting | Emitted

  // fraktor-added: `slot` stays after the element has left, because its waker does. `isReady` is set once the future
  // completed. `generation` is the one under which the element leased its slot.
  type Element = { phase: Phase, slot: int, generation: int, polls: int, isReady: bool }

  // fraktor-added: a wake passes an open gate and closes it.
  type Gate = Open | Closed

  // fraktor-added: one record for the stage and the contract state.
  type State = {
    operator: Operator,
    elements: int -> Element,
    gates: int -> Gate,
    inputs: int -> int,
    queued: int,
    made: int,
    generations: int -> int,
    seen: contract::Contract,
  }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Init({ operator: Operator })
    | Push({ element: int, how: How })
    | Complete({ element: int })
    | WakeLate({ element: int })
    | SettleLate({ element: int })
    | Deliver

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1411
  pure def fresh(operator: Operator): State = {
    operator: operator,
    elements: ELEMENTS.mapBy(_ => { phase: Unsent, slot: NO_SLOT, generation: 0, polls: 0, isReady: false }),
    gates: 1.to(PARALLELISM).mapBy(_ => Open),
    inputs: 1.to(PARALLELISM).mapBy(_ => 0),
    queued: 0,
    made: 0,
    generations: 1.to(PARALLELISM).mapBy(_ => 0),
    seen: contract::initial(ELEMENTS),
  }

  // fraktor-added: the elements that `slot` is kept for, at most one.
  pure def occupants(s: State, slot: int): Set[int] = ELEMENTS.filter(e => and {
    s.elements.get(e).slot == slot,
    Set(Running, Waiting).contains(s.elements.get(e).phase),
  })

  // fraktor-added: a new slot is made only while no other one is free.
  pure def isNext(s: State, slot: int): bool = {
    val free = 1.to(PARALLELISM).filter(i => i <= s.made and occupants(s, i) == Set())
    if (free == Set()) slot == s.made + 1 else free.contains(slot)
  }

  // Whether the stage pulled for `element`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1490-1494
  pure def isWanted(s: State, element: int): bool = and {
    s.elements.get(element).phase == Unsent,
    ELEMENTS.forall(e => e < element implies s.elements.get(e).phase != Unsent),
    s.seen.held < PARALLELISM,
  }

  // fraktor-added: a wake of `slot` queues an input if the gate is open.
  pure def wake(s: State, slot: int): State =
    if (s.gates.get(slot) == Closed) s
    else {
      ...s,
      gates: s.gates.set(slot, Closed),
      inputs: s.inputs.setBy(slot, n => n + 1),
      queued: s.queued + 1,
    }

  // `element` has its result: which elements leave. An ordered one takes along the results behind it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1458-1472
  pure def leaving(s: State, element: int): Set[int] = {
    val done = ELEMENTS.filter(e => e == element or s.elements.get(e).phase == Waiting)
    if (s.operator == Unordered) Set(element)
    else done.filter(e => ELEMENTS.forall(before =>
      (before < e and not(done.contains(before))) implies s.elements.get(before).phase == Emitted))
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1554-1563
  pure def finish(s: State, element: int): State = {
    val gone = leaving(s, element)
    {
      ...s,
      elements: s.elements.keys().mapBy(e =>
        if (gone.contains(e)) { ...s.elements.get(e), phase: Emitted }
        else if (e == element) { ...s.elements.get(e), phase: Waiting }
        else s.elements.get(e)),
      seen: contract::leave(contract::finishes(s.seen, element), gone.size()),
    }
  }

  // The first poll of `element` in `slot`, whose gate is `gate` at that time.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1415-1443
  pure def pushed(s: State, element: int, slot: int, how: How, gate: Gate): State = {
    val isReady = Set(IsReady, WakesAndIsReady).contains(how)
    val lease = s.generations.get(slot) + 1
    val started = {
      ...s,
      elements: s.elements.set(element, { phase: Running, slot: slot, generation: lease, polls: 1, isReady: isReady }),
      generations: s.generations.set(slot, lease),
      gates: s.gates.set(slot, gate),
      made: if (slot > s.made) slot else s.made,
      seen: contract::starts(s.seen, element),
    }
    val woke = if (Set(WakesAndWaits, WakesAndIsReady).contains(how)) wake(started, slot) else started
    if (isReady) finish(woke, element)
    else {
      val asleep = contract::pends(woke.seen, element)
      { ...woke, seen: if (how == WakesAndWaits) contract::wakes(asleep, element) else asleep }
    }
  }

  // The stage takes an input of `slot` and leaves its gate as `gate`.
  // fraktor-added: a Scala future brings its result along, a Rust one is polled.
  pure def delivered(s: State, slot: int, gate: Gate): State = {
    val taken = {
      ...s,
      gates: s.gates.set(slot, gate),
      inputs: s.inputs.setBy(slot, n => n - 1),
      queued: s.queued - 1,
    }
    val running = occupants(s, slot).filter(e => s.elements.get(e).phase == Running)
    ELEMENTS.fold(taken, (after, e) =>
      if (not(running.contains(e))) after
      else {
        val polled = { ...after, elements: after.elements.setBy(e, it => { ...it, polls: it.polls + 1 }) }
        if (s.elements.get(e).isReady) finish(polled, e)
        else { ...polled, seen: contract::pends(polled.seen, e) }
      })
  }

  // fraktor-added: whether an element that leased `slot` under `generation` still holds it.
  pure def admits(s: State, slot: int, generation: int): bool = and {
    occupants(s, slot) != Set(),
    s.generations.get(slot) == generation,
  }

  // A result under the lease of `element` ends whatever that lease holds. Pekko writes it to the `Holder` of the element.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1343-1346
  pure def settled(s: State, element: int): State = {
    val lease = s.elements.get(element)
    if (admits(s, lease.slot, lease.generation)) occupants(s, lease.slot).fold(s, (after, e) => finish(after, e)) else s
  }

  // fraktor-added: the elements whose slot has an input on its way.
  pure def awaited(s: State): Set[int] = ELEMENTS.filter(e =>
    1.to(PARALLELISM).exists(slot => s.elements.get(e).slot == slot and s.inputs.get(slot) > 0))

  // fraktor-added: the start of a named run.
  action initWith(operator: Operator): bool = all {
    state' = fresh(operator),
    lastAction' = Init({ operator: operator }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1411
  action init: bool = {
    nondet operator = Set(Ordered, Unordered).oneOf()
    initWith(operator)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1415-1443
  action push(element: int, slot: int, how: How): bool = all {
    isWanted(state, element),
    isNext(state, slot),
    state' = pushed(state, element, slot, how, Open),
    lastAction' = Push({ element: element, how: how }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1343-1346
  action complete(element: int): bool = all {
    state.elements.get(element).phase == Running,
    not(state.elements.get(element).isReady),
    state' = {
      val woke = wake(state, state.elements.get(element).slot)
      {
        ...woke,
        elements: woke.elements.setBy(element, it => { ...it, isReady: true }),
        seen: contract::wakes(woke.seen, element),
      }
    },
    lastAction' = Complete({ element: element }),
  }

  // fraktor-added: a Rust waker can be kept and used after its future has completed.
  action wakeLate(element: int): bool = all {
    Set(Waiting, Emitted).contains(state.elements.get(element).phase),
    state' = wake(state, state.elements.get(element).slot),
    lastAction' = WakeLate({ element: element }),
  }

  // The element has left, so nothing is left that its lease admits.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1343-1346
  action settleLate(element: int): bool = all {
    state.elements.get(element).phase == Emitted,
    state' = settled(state, element),
    lastAction' = SettleLate({ element: element }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1400-1409
  action deliver(slot: int): bool = all {
    state.inputs.get(slot) > 0,
    state' = delivered(state, slot, Open),
    lastAction' = Deliver,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet element = ELEMENTS.oneOf()
    nondet slot = 1.to(PARALLELISM).oneOf()
    nondet how = Set(Waits, WakesAndWaits, IsReady, WakesAndIsReady).oneOf()
    any { push(element, slot, how), complete(element), wakeLate(element), settleLate(element), deliver(slot) }
  }

  // fraktor-added: negative control, an input for a free slot leaves its gate closed.
  action mutantDeliverLeavesTheGate(slot: int): bool = all {
    state.inputs.get(slot) > 0,
    occupants(state, slot) == Set(),
    state' = delivered(state, slot, Closed),
    lastAction' = Deliver,
  }

  // fraktor-added: negative control, the first poll in a used slot leaves its gate closed.
  action mutantPushLeavesTheGate(element: int, slot: int): bool = all {
    isWanted(state, element),
    isNext(state, slot),
    state' = pushed(state, element, slot, Waits, state.gates.get(slot)),
    lastAction' = Push({ element: element, how: Waits }),
  }

  // fraktor-added: negative control, a late input ends the element that has the slot now.
  action mutantLateInputEndsTheNextElement(element: int): bool = all {
    state.elements.get(element).phase == Running,
    not(state.elements.get(element).isReady),
    state.inputs.get(state.elements.get(element).slot) > 0,
    state' = finish(delivered(state, state.elements.get(element).slot, Open), element),
    lastAction' = Deliver,
  }

  // fraktor-added: negative control, a lease of any generation ends the element that has the slot now.
  action mutantStaleLeaseIsAdmitted(element: int): bool = {
    val slot = state.elements.get(element).slot
    all {
      state.elements.get(element).phase == Emitted,
      not(admits(state, slot, state.elements.get(element).generation)),
      occupants(state, slot) != Set(),
      state' = occupants(state, slot).fold(state, (after, e) => finish(after, e)),
      lastAction' = SettleLate({ element: element }),
    }
  }

  // fraktor-added: negative control, each element gets a slot of its own.
  action mutantPushMakesASlot(element: int): bool = all {
    isWanted(state, element),
    state.made < PARALLELISM,
    state' = pushed(state, element, state.made + 1, Waits, Open),
    lastAction' = Push({ element: element, how: Waits }),
  }

  // The promise to the futures.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1400-1409
  val contractKept: bool = contract::contractHolds(state.seen, PARALLELISM, state.made, awaited(state))

  // fraktor-added: no two elements share a slot.
  val aSlotHasOneElement: bool = 1.to(PARALLELISM).forall(slot => occupants(state, slot).size() <= 1)

  // fraktor-added: the slot of an element admits its lease, and only the one of the element that holds it.
  val aSlotKnowsItsElement: bool = ELEMENTS.forall(e => state.elements.get(e).slot != NO_SLOT implies (
    admits(state, state.elements.get(e).slot, state.elements.get(e).generation)
      == Set(Running, Waiting).contains(state.elements.get(e).phase)
  ))

  // fraktor-added: a gate is closed only while an input is on its way that opens it again.
  val aClosedGateIsOpenedAgain: bool = 1.to(PARALLELISM).forall(slot =>
    state.gates.get(slot) == Closed implies state.inputs.get(slot) > 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1458-1460
  val orderIsKept: bool = state.operator == Ordered implies ELEMENTS.forall(e => ELEMENTS.forall(before => (
    before < e and state.elements.get(e).phase == Emitted
  ) implies state.elements.get(before).phase == Emitted))

  // fraktor-added: the promise, and what it rests on.
  val invariant: bool = and {
    contract::contractHolds(state.seen, PARALLELISM, state.made, awaited(state)),
    aSlotHasOneElement,
    aSlotKnowsItsElement,
    aClosedGateIsOpenedAgain,
    orderIsKept,
  }

  // fraktor-added: one slot serves all elements of a stage that has one in flight.
  run aSlotServesTheNextElementTest = initWith(Ordered)
    .then(push(1, 1, Waits)).then(complete(1))
    .then(deliver(1)).expect(state.elements.get(1).phase == Emitted and invariant)
    .then(push(2, 1, Waits)).then(complete(2)).then(deliver(1))
    .then(push(3, 1, IsReady))
    .expect(state.elements.get(3).phase == Emitted and state.made == 1 and invariant)

  // fraktor-added: the stage opens the gate of a free slot.
  run aLateWakeOfAFreeSlotIsForgottenTest = initWith(Unordered)
    .then(push(1, 1, Waits)).then(complete(1)).then(deliver(1))
    .then(wakeLate(1)).expect(state.queued == 1 and invariant)
    .then(deliver(1)).expect(state.queued == 0 and invariant)
    .then(push(2, 1, Waits))
    .then(complete(2)).expect(state.queued == 1 and invariant)
    .then(deliver(1)).expect(state.elements.get(2).phase == Emitted and invariant)

  // fraktor-added: a late wake costs the next future one poll and does not end it.
  run aLateWakePollsTheNextFutureOnceMoreTest = initWith(Ordered)
    .then(push(1, 1, Waits)).then(complete(1)).then(deliver(1))
    .then(push(2, 1, Waits)).then(wakeLate(1))
    .then(deliver(1)).expect(state.elements.get(2).phase == Running and state.elements.get(2).polls == 2 and invariant)
    .then(complete(2))
    .then(deliver(1)).expect(state.elements.get(2).phase == Emitted and invariant)

  // fraktor-added: the first poll opens the gate that a late wake closed, so the wake of the next future has its input.
  run anOrderedPushOpensTheGateTest = initWith(Ordered)
    .then(push(1, 1, Waits)).then(complete(1)).then(deliver(1)).then(wakeLate(1))
    .then(push(2, 1, Waits))
    .then(complete(2)).expect(state.queued == 2 and invariant)
    .then(deliver(1)).expect(state.elements.get(2).phase == Emitted and invariant)
    .then(deliver(1)).expect(state.queued == 0 and invariant)

  // fraktor-added: the same without order, after a future that woke the stage in its only poll.
  run anUnorderedPushOpensTheGateTest = initWith(Unordered)
    .then(push(1, 1, WakesAndIsReady))
    .expect(state.elements.get(1).phase == Emitted and state.queued == 1 and invariant)
    .then(push(2, 1, Waits))
    .then(complete(2)).expect(state.queued == 2 and invariant)
    .then(deliver(1)).expect(state.elements.get(2).phase == Emitted and invariant)
    .then(deliver(1)).expect(state.queued == 0 and invariant)

  // fraktor-added: a future that wakes the stage in its first poll is polled again.
  run aWakeDuringTheFirstPollIsKeptTest = initWith(Unordered)
    .then(push(1, 1, WakesAndWaits)).expect(state.queued == 1 and invariant)
    .then(deliver(1)).expect(state.elements.get(1).polls == 2 and state.queued == 0 and invariant)
    .then(complete(1))
    .then(deliver(1)).expect(state.elements.get(1).phase == Emitted and invariant)

  // An ordered result keeps its slot until it leaves, and a late wake does not poll its future again.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1458-1472
  run anOrderedResultKeepsItsSlotTest = initWith(Ordered)
    .then(push(1, 1, Waits)).then(push(2, 2, Waits)).then(complete(2))
    .then(deliver(2)).expect(state.elements.get(2).phase == Waiting and invariant)
    .then(wakeLate(2))
    .then(deliver(2)).expect(state.elements.get(2).polls == 2 and invariant)
    .then(complete(1))
    .then(deliver(1)).expect(state.elements.get(2).phase == Emitted and invariant)
    .then(push(3, 2, IsReady)).expect(state.made == 2 and invariant)

  // Without order the later element leaves first and frees its slot.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1554-1563
  run anUnorderedResultFreesItsSlotTest = initWith(Unordered)
    .then(push(1, 1, Waits)).then(push(2, 2, Waits)).then(complete(2))
    .then(deliver(2)).expect(state.elements.get(2).phase == Emitted and invariant)
    .then(push(3, 2, Waits)).then(complete(1)).then(complete(3))
    .then(deliver(1)).then(deliver(2))
    .expect(ELEMENTS.forall(e => state.elements.get(e).phase == Emitted) and state.made == 2 and invariant)

  // fraktor-added: a free slot refuses the lease of its last element, and the next element is not ended by it.
  run aStaleLeaseIsRefusedInOrderTest = initWith(Ordered)
    .then(push(1, 1, Waits)).then(complete(1)).then(deliver(1))
    .then(settleLate(1)).expect(state.generations.get(1) == 1 and invariant)
    .then(push(2, 1, Waits)).expect(state.generations.get(1) == 2 and invariant)
    .then(settleLate(1)).expect(state.elements.get(2).phase == Running and invariant)
    .then(complete(2))
    .then(deliver(1)).expect(state.elements.get(2).phase == Emitted and state.made == 1 and invariant)

  // fraktor-added: the same without order, while another slot is in use.
  run aStaleLeaseIsRefusedWithoutOrderTest = initWith(Unordered)
    .then(push(1, 1, Waits)).then(push(2, 2, Waits)).then(complete(2)).then(deliver(2))
    .then(settleLate(2)).expect(state.elements.get(1).phase == Running and invariant)
    .then(push(3, 2, Waits)).expect(state.generations.get(2) == 2 and invariant)
    .then(settleLate(2)).expect(state.elements.get(3).phase == Running and invariant)
    .then(complete(3))
    .then(deliver(2)).expect(state.elements.get(3).phase == Emitted and state.made == 2 and invariant)

  // fraktor-added: the wake of the second future finds the gate closed and is lost.
  run mutantGateStaysClosedTest = initWith(Unordered)
    .then(push(1, 1, WakesAndIsReady))
    .then(mutantDeliverLeavesTheGate(1)).then(mutantPushLeavesTheGate(2, 1))
    .then(complete(2)).expect(state.queued == 0 and not(contractKept))

  // fraktor-added: the second future ends with the wake of the first.
  run mutantLateInputEndsTheNextElementTest = initWith(Ordered)
    .then(push(1, 1, Waits)).then(complete(1)).then(deliver(1))
    .then(push(2, 1, Waits)).then(wakeLate(1))
    .then(mutantLateInputEndsTheNextElement(2)).expect(not(contractKept))

  // fraktor-added: the result of the first element ends the second one, in either order.
  run mutantStaleLeaseIsAdmittedInOrderTest = initWith(Ordered)
    .then(push(1, 1, Waits)).then(complete(1)).then(deliver(1))
    .then(push(2, 1, Waits))
    .then(mutantStaleLeaseIsAdmitted(1)).expect(state.elements.get(2).phase == Emitted and not(contractKept))

  // fraktor-added: the same without order.
  run mutantStaleLeaseIsAdmittedWithoutOrderTest = initWith(Unordered)
    .then(push(1, 1, Waits)).then(complete(1)).then(deliver(1))
    .then(push(2, 1, Waits))
    .then(mutantStaleLeaseIsAdmitted(1)).expect(state.elements.get(2).phase == Emitted and not(contractKept))

  // fraktor-added: the second element does not take the free slot.
  run mutantPushMakesASlotTest = initWith(Unordered)
    .then(push(1, 1, IsReady))
    .then(mutantPushMakesASlot(2)).expect(not(contractKept))
}
