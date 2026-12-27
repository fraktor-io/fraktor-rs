// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What may end a sleep of the scheduler's thread between two looks at the wheel
// (`crates/actor/kernel/specs/impl/scheduler_driver_sleep_impl.qnt`, #3245). While
// the scheduler is open, only time ends a sleep. No sleep goes on once it stopped.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:223-240, actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:255-264, actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:331-338
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/SchedulerSpec.scala:806-850
// Differences: `leftAsleep` has no counterpart. Pekko's `stop` lets the sleep go on up to the next tick, and
// fraktor's `close` and the drop of the last handle end it at once.
module scheduler_driver_sleep_rules {
  // fraktor-added: whether the scheduler stopped, whether its thread sleeps, and a flag for a sleep that a raised
  // signal ended while the scheduler was open.
  type Contract = { stopped: bool, asleep: bool, cutShort: bool }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:333-338
  pure val initial: Contract = { stopped: false, asleep: true, cutShort: false }

  // fraktor-added: the scheduler stops, by `close` or by the drop of its last handle.
  pure def stops(c: Contract): Contract = { ...c, stopped: true }

  // fraktor-added: the signal of the thread is raised, which ends a sleep.
  pure def raised(c: Contract): Contract =
    { ...c, asleep: false, cutShort: c.cutShort or (c.asleep and not(c.stopped)) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:333-338
  pure def sleeps(c: Contract): Contract = { ...c, asleep: true }

  // fraktor-added: the thread of a stopped scheduler still sleeps.
  pure def leftAsleep(c: Contract): bool = c.stopped and c.asleep

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:235-236
  pure def contractHolds(c: Contract): bool = not(c.cutShort or leftAsleep(c))
}
