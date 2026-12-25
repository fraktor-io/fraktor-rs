// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
//
// Contract rule for the start of an actor on a calling-thread dispatcher
// (`crates/actor/kernel/specs/impl/calling_thread_start_impl.qnt`, #2613,
// Apache Pekko v2.0.0 `actor/RepointableActorRef.scala:224-250`,
// `testkit/.../CallingThreadDispatcher.scala:180-191`, `:279-306`):
//   - Once the starting thread has gone on, no message that was sent before the
//     start still waits. Nobody else would come to handle it.
module calling_thread_start_rules {
  type Contract = {
    leftBehind: int,
  }

  pure val fresh: Contract = {
    leftBehind: 0,
  }

  pure def starterGoesOn(c: Contract, waiting: int): Contract = {
    leftBehind: c.leftBehind + waiting,
  }

  pure def contractHolds(c: Contract): bool =
    c.leftBehind == 0
}
