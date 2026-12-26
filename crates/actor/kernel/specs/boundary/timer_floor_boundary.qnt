// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What a look at the receive timeouts promises to the actors of a system: every
// timeout that is due comes in that look, and none comes before its deadline
// (`crates/actor/kernel/specs/impl/timer_floor_impl.qnt`, #2322, #2980).
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/dungeon/ReceiveTimeout.scala:74-78, actor/src/main/scala/org/apache/pekko/actor/dungeon/ReceiveTimeout.scala:95-102, actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:331-369
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/ReceiveTimeoutSpec.scala:90-103, actor-tests/src/test/scala/org/apache/pekko/actor/ReceiveTimeoutSpec.scala:144-165
// Differences: none.
module timer_floor_rules {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/ReceiveTimeout.scala:74-78
  type Wait = Idle | WaitsUntil(int)

  // fraktor-added: what each actor waits for, and a flag for each broken promise.
  type Contract = { waits: int -> Wait, missed: bool, early: bool }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ReceiveTimeoutSpec.scala:167-178
  pure def fresh(actors: Set[int]): Contract = { waits: actors.mapBy(_ => Idle), missed: false, early: false }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/ReceiveTimeout.scala:74-78
  pure def books(c: Contract, actor: int, at: int): Contract = { ...c, waits: c.waits.set(actor, WaitsUntil(at)) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/ReceiveTimeout.scala:95-102
  pure def turnsOff(c: Contract, actor: int): Contract = { ...c, waits: c.waits.set(actor, Idle) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:331-335
  pure def isDue(wait: Wait, now: int): bool =
    match wait {
      | Idle => false
      | WaitsUntil(at) => at <= now
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:331-369
  pure def looks(c: Contract, now: int, served: Set[int]): Contract = {
    waits: c.waits.keys().mapBy(a => if (served.contains(a)) Idle else c.waits.get(a)),
    missed: c.missed or c.waits.keys().exists(a => isDue(c.waits.get(a), now) and not(served.contains(a))),
    early: c.early or served.exists(a => not(isDue(c.waits.get(a), now))),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ReceiveTimeoutSpec.scala:90-103
  pure def contractHolds(c: Contract): bool = not(c.missed or c.early)
}
