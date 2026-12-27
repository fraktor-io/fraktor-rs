// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What `mapAsync` and `mapAsyncUnordered` promise a user's future, however they keep it
// (`crates/stream/kernel/specs/impl/map_async_slot_pool_impl.qnt`).
//
// - A future that woke the stage is polled again.
// - A future ends once, and only after it was started or woke the stage.
// - No more elements are held than `parallelism`, and no more slots are made than elements were held together.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1323-1347, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1400-1443, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1554-1591
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowMapAsyncSpec.scala:442-494, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowMapAsyncUnorderedSpec.scala:327-379
// Differences: a Scala future calls its callback once with the result. A Rust future wakes the stage, which polls it.
module map_async_slot_pool_rules {
  // An `Asleep` future is pending since its last poll. A `Woken` one has to be polled: it is new, or it woke the stage.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1417-1425
  type Life = Unstarted | Asleep | Woken | Finished

  // fraktor-added: `mostHeld` is the largest `held` so far, and `isBroken` keeps an end that the future did not allow.
  type Contract = { futures: int -> Life, held: int, mostHeld: int, isBroken: bool }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1411
  pure def initial(elements: Set[int]): Contract =
    { futures: elements.mapBy(_ => Unstarted), held: 0, mostHeld: 0, isBroken: false }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1422-1425
  pure def starts(c: Contract, element: int): Contract = {
    ...c,
    futures: c.futures.set(element, Woken),
    held: c.held + 1,
    mostHeld: if (c.held + 1 > c.mostHeld) c.held + 1 else c.mostHeld,
    isBroken: c.isBroken or c.futures.get(element) != Unstarted,
  }

  // fraktor-added: a wake of a future that has finished means nothing.
  pure def wakes(c: Contract, element: int): Contract =
    if (c.futures.get(element) == Asleep) { ...c, futures: c.futures.set(element, Woken) } else c

  // fraktor-added: a poll that finds the future pending. One too many does no harm.
  pure def pends(c: Contract, element: int): Contract = {
    ...c,
    futures: c.futures.set(element, Asleep),
    isBroken: c.isBroken or not(Set(Asleep, Woken).contains(c.futures.get(element))),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1343-1346
  pure def finishes(c: Contract, element: int): Contract = {
    ...c,
    futures: c.futures.set(element, Finished),
    isBroken: c.isBroken or c.futures.get(element) != Woken,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1461-1466
  pure def leave(c: Contract, count: int): Contract = { ...c, held: c.held - count }

  // `awaited` are the elements whose slot has an input on its way to the stage.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1490-1494
  pure def contractHolds(c: Contract, parallelism: int, slots: int, awaited: Set[int]): bool = and {
    not(c.isBroken),
    c.held <= parallelism,
    slots <= c.mostHeld,
    c.futures.keys().forall(e => c.futures.get(e) == Woken implies awaited.contains(e)),
  }
}
