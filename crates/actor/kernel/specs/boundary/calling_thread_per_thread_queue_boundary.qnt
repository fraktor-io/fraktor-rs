// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
//
// Contract rules for per-thread calling-thread mailbox queues
// (`crates/actor/kernel/specs/impl/calling_thread_per_thread_queue_impl.qnt`, #2613,
// Apache Pekko v2.0.0 `testkit/.../CallingThreadDispatcher.scala:232-246, 308-338`).
module calling_thread_per_thread_queue_rules {
  type Contract = {
    t2ReturnedEarly: bool,
  }

  pure val fresh: Contract = {
    t2ReturnedEarly: false,
  }

  pure def observe(c: Contract, returnedEarly: bool): Contract = {
    t2ReturnedEarly: c.t2ReturnedEarly or returnedEarly,
  }

  pure def contractHolds(c: Contract): bool =
    not(c.t2ReturnedEarly)
}
