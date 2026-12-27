// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// How long the scheduler holds the log of its system, with which its thread reports an
// uncaught failure (`crates/actor/kernel/specs/impl/scheduler_driver_log_impl.qnt`,
// #2829). A `close` that has returned leaves no strong handle behind, whether or not the
// tick in progress ended in time. Each uncaught failure is logged as long as the system
// exists, also after `close`.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:188-206, actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:307-329, actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:875-880
// spec: no counterpart.
// Differences: no visible one. Pekko's thread refers to the log of its system until the garbage collector takes both.
// The handle here counts references, so it becomes a weak one.
module scheduler_driver_log_rules {
  // fraktor-added: whether the first `close` has returned, whether the scheduler is dropped, whether it keeps a strong
  // handle to the log, and whether a failure was not logged though the system existed.
  type Contract = { closeReturned: bool, dropped: bool, logHeld: bool, missed: bool }

  // fraktor-added: the start of the thread hands the handle over.
  pure val initial: Contract = { closeReturned: false, dropped: false, logHeld: true, missed: false }

  // fraktor-added: what the scheduler shows after a step.
  pure def observe(c: Contract, closeReturned: bool, dropped: bool, logHeld: bool): Contract =
    { ...c, closeReturned: closeReturned, dropped: dropped, logHeld: logHeld }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:875-880
  pure def fails(c: Contract, system: bool, logged: bool): Contract =
    { ...c, missed: c.missed or (system and not(logged)) }

  // fraktor-added: nobody comes for the handle after `close` or the drop, and no failure goes unheard before the system
  // is gone.
  pure def contractHolds(c: Contract): bool = not(((c.closeReturned or c.dropped) and c.logHeld) or c.missed)
}
