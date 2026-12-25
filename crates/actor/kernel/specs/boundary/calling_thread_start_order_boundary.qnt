// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
//
// Contract rules for sender FIFO order during calling-thread actor start
// (`crates/actor/kernel/specs/impl/calling_thread_start_order_impl.qnt`, #2908,
// Apache Pekko v2.0.0 `actor/.../RepointableActorRef.scala:224-250`,
// `testkit/.../CallingThreadDispatcher.scala:183-191,279-306`).
module calling_thread_start_order_rules {
  type Contract = {
    outOfOrder: bool,
  }

  pure val fresh: Contract = {
    outOfOrder: false,
  }

  pure def observe(c: Contract, m2BeforeM1: bool): Contract = {
    outOfOrder: c.outOfOrder or m2BeforeM1,
  }

  pure def contractHolds(c: Contract): bool =
    not(c.outOfOrder)
}
