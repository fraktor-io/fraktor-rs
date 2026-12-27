// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What a calling-thread mailbox promises about the sweeps that new sending contexts
// start: their cost follows the number of registrations, and the queues of departed
// contexts do not pile up between two sweeps
// (`crates/actor/kernel/specs/impl/calling_thread_queue_sweep_impl.qnt`, #2882).
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:83-106
// spec: no counterpart.
// Differences: Pekko collects at every registration, and looks at weak references then. Here a look
// asks the execution host, so a sweep waits until the new queues pay for it.
module calling_thread_queue_sweep_rules {
  // fraktor-added: how many queues new contexts registered, how many queues their sweeps looked at,
  // and the greatest number of contexts that were live at once.
  type Contract = { registrations: int, looks: int, mostLive: int }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:101-106
  pure def registers(c: Contract, live: int): Contract = {
    ...c,
    registrations: c.registrations + 1,
    mostLive: if (live > c.mostLive) live else c.mostLive,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:83-92
  pure def sweeps(c: Contract, registered: int): Contract = { ...c, looks: c.looks + registered }

  // fraktor-added: a registration costs two looks at most, however many contexts stay live.
  pure def isPaidFor(c: Contract): bool = c.looks <= 2 * c.registrations

  // fraktor-added: fewer than 16 queues, or at most two for each context that was live at once.
  pure def doesNotPileUp(c: Contract, registered: int): bool =
    registered < 16 or registered <= 2 * c.mostLive

  // fraktor-added: both promises.
  pure def contractHolds(c: Contract, registered: int): bool = and {
    isPaidFor(c),
    doesNotPileUp(c, registered),
  }
}
