// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What the steps of the scheduler's wheel promise to its tasks when several threads
// drive it: the tasks run one after the other and in the order of their due ticks,
// and a drive that was turned away is made up for
// (`crates/actor/kernel/specs/impl/scheduler_wheel_turn_impl.qnt`, #3067).
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:267, actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:331-369, testkit/src/main/scala/org/apache/pekko/testkit/ExplicitlyTriggeredScheduler.scala:84-108
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/SchedulerSpec.scala:129-155
// Differences: `turnedAway` and `forgotten` have no counterpart, because one thread drives each scheduler
// of Pekko (docs/pekko-differences/1513-no-wait-signal-scheduler.yaml).
module scheduler_wheel_turn_rules {
  // fraktor-added: whether a task runs, whether a drive was turned away since, and a flag for each broken promise.
  type Contract = { running: bool, turnedAway: bool, overlapped: bool, unordered: bool, forgotten: bool }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:267
  pure val initial: Contract =
    { running: false, turnedAway: false, overlapped: false, unordered: false, forgotten: false }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/ExplicitlyTriggeredScheduler.scala:84-108
  pure def begins(c: Contract, due: int, waiting: Set[int]): Contract = {
    ...c,
    running: true,
    overlapped: c.overlapped or c.running,
    unordered: c.unordered or waiting.exists(other => other < due),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:344-363
  pure def ends(c: Contract): Contract = { ...c, running: false }

  // fraktor-added: a drive finds that another one runs a task, and leaves the wheel to it.
  pure def turnsAway(c: Contract): Contract = { ...c, turnedAway: true }

  // fraktor-added: a step unwinds and answers nobody. Its tasks that did not run wait for the next step.
  pure def unwinds(c: Contract): Contract = { ...c, running: false, turnedAway: false }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:331-338
  pure def answers(c: Contract, sleeps: bool): Contract =
    { ...c, turnedAway: false, forgotten: c.forgotten or (sleeps and c.turnedAway) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:331-369
  pure def contractHolds(c: Contract): bool = not(c.overlapped or c.unordered or c.forgotten)
}
