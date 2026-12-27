// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What a calling-thread mailbox promises when it forgets the queue of a sending
// context: a live context keeps its queue, the drained queue of a departed one does
// not stay, and every message put there can still be taken
// (`crates/actor/kernel/specs/impl/calling_thread_queue_reclaim_impl.qnt`, #2882).
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:80-106, testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:117-133, testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:356-368
// spec: no counterpart.
// Differences: the messages of a departed context wait until somebody takes them. Pekko holds the
// queue of an ended thread by a weak reference, so the garbage collector may take the messages in it
// as well. That rule is stronger than Pekko's, and is marked `fraktor-added` below.
module calling_thread_queue_reclaim_rules {
  // fraktor-added: what went into the queues, what came out, whether a sweep left the unused queue of
  // a departed context, and whether a live context lost its queue.
  type Contract = { accepted: int, handedOver: int, keptUnused: bool, forgotLive: bool }

  // fraktor-added: a mailbox that no context has sent to.
  pure val initial: Contract = { accepted: 0, handedOver: 0, keptUnused: false, forgotLive: false }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:370
  pure def accepts(c: Contract): Contract = { ...c, accepted: c.accepted + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:125-130
  pure def handsOver(c: Contract): Contract = { ...c, handedOver: c.handedOver + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:80-92
  pure def sweeps(c: Contract, isLive: bool, wasUnused: bool, isRegistered: bool): Contract = {
    ...c,
    keptUnused: c.keptUnused or (not(isLive) and wasUnused and isRegistered),
    forgotLive: c.forgotLive or (isLive and not(isRegistered)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:80-92
  pure def forgetsOnlyTheDeparted(c: Contract): bool = not(c.keptUnused) and not(c.forgotLive)

  // fraktor-added: no message is lost, those of a departed context included.
  pure def losesNothing(c: Contract, reachable: int): bool = c.accepted == c.handedOver + reachable

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:80-133
  pure def contractHolds(c: Contract, reachable: int): bool = and {
    losesNothing(c, reachable),
    forgetsOnlyTheDeparted(c),
  }
}
