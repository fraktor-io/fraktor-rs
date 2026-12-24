// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
//
// Boundary contract for bounded-mailbox close, system-message drain ordering,
// and open/closed unwind discipline (#323, #2440).
//
// Pekko v2.0.0, actor/src/main/scala/org/apache/pekko:
// - `Mailbox.processAllSystemMessages` (`dispatch/Mailbox.scala:303-347`):
//   drains the taken local system-message batch in FIFO order, routes any
//   remaining batch tail to dead letters after closing, and drops the local
//   batch tail on an uncaught unwind while preserving newer arrivals on the
//   system queue.
// - `Mailbox.cleanUp` (`dispatch/Mailbox.scala:354-368`, `:542-555`):
//   seals the mailbox and drains queued system messages and normal messages to
//   dead letters in FIFO order.
//
// Deliberate differences:
// - Models one bounded mailbox with a fixed normal/overflow sequence so dead-letter
//   placement order across overflow, hook-queued system messages, normal cleanup,
//   and remaining taken batch tail is checked directly.
module mailbox_close_drain_rules {
  type Contract = {
    messageAccountingBroken: bool,
    orderBroken: bool,
    invokedAfterSeal: bool,
    closedUnwindBroken: bool,
  }

  pure val fresh: Contract = {
    messageAccountingBroken: false,
    orderBroken: false,
    invokedAfterSeal: false,
    closedUnwindBroken: false,
  }

  pure def observe(
    c: Contract,
    messageAccountingBroken: bool,
    orderBroken: bool,
    invokedAfterSeal: bool,
    closedUnwindBroken: bool,
  ): Contract = {
    messageAccountingBroken: c.messageAccountingBroken or messageAccountingBroken,
    orderBroken: c.orderBroken or orderBroken,
    invokedAfterSeal: c.invokedAfterSeal or invokedAfterSeal,
    closedUnwindBroken: c.closedUnwindBroken or closedUnwindBroken,
  }

  pure def contractHolds(c: Contract): bool = and {
    not(c.messageAccountingBroken),
    not(c.orderBroken),
    not(c.invokedAfterSeal),
    not(c.closedUnwindBroken),
  }
}
