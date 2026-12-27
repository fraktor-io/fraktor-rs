// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What the standard host promises about the life of a thread, as
// `ExecutionHost::is_context_live` tells it: a running thread is never departed, an ended
// one is not live, a departed one does not come back, and no two threads share a name
// (`crates/actor/adaptor-std/specs/impl/std_thread_life_impl.qnt`, #2882).
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:80-92, testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:356-368
// spec: no counterpart.
// Differences: Pekko learns from a cleared weak reference that a thread is gone. Here the host tells
// it, and the rules about its answers are marked `fraktor-added` below.
module std_thread_life_rules {
  // fraktor-added: `Some(true)`, `Some(false)` and `None` of `is_context_live`.
  type Answer = Unknown | Live | Departed

  // fraktor-added: whether the host has broken one of its promises so far.
  type Contract = { lostTheLiving: bool, keptTheEnded: bool, cameBack: bool, sharedName: bool }

  // fraktor-added: a host that nobody has asked.
  pure val initial: Contract = { lostTheLiving: false, keptTheEnded: false, cameBack: false, sharedName: false }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:80-92
  pure def answers(c: Contract, before: Answer, now: Answer, isRunning: bool, hasEnded: bool): Contract = {
    ...c,
    lostTheLiving: c.lostTheLiving or (isRunning and now == Departed),
    keptTheEnded: c.keptTheEnded or (hasEnded and now == Live),
    cameBack: c.cameBack or (before == Departed and now != Departed),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:356-362
  pure def names(c: Contract, isTaken: bool): Contract = { ...c, sharedName: c.sharedName or isTaken }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:80-92
  pure def contractHolds(c: Contract): bool =
    not(c.lostTheLiving) and not(c.keptTheEnded) and not(c.cameBack) and not(c.sharedName)
}
