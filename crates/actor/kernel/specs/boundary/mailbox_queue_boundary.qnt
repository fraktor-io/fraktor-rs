// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
//
// Internal contract at the boundary between a mailbox and its message queue
// (including the unstarted queue before a guardian builds the real one).
//
// Pekko v2.0.0 (commit 9fbd2283b1cf701c90a1223bf621942c191db61f):
// - `Mailbox.enqueue` and `Mailbox.dequeue` call `MessageQueue` outside every
//   lock (`actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:106`,
//   `:283-294`, `:371-410`).
// - `Mailbox.becomeClosed` and `Mailbox.cleanUp` close the mailbox once and
//   drain queued messages to dead letters without waiting for senders
//   (`Mailbox.scala:199-211`, `:354-370`, `:542-551`).
// - `UnstartedCell.replaceWith` moves kept messages to the real cell in FIFO
//   order under a re-entrant lock
//   (`actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:214`,
//   `:224-250`, `:267-290`).
// - `Dispatcher.registerForExecution` and `Mailbox.run` ensure at most one run
//   is scheduled or running at a time (`Dispatcher.scala:146-171`,
//   `Mailbox.scala:255-276`).
//
// Changed on purpose:
// - A message that reaches a closing mailbox becomes a dead letter rather than
//   staying unread on the old queue
//   (`docs/pekko-differences/2412-late-send-to-closing-mailbox.yaml`). This
//   contract requires that no message remains queued once the close and any
//   in-flight late sender have finished draining.
//
// This rules library has no direct counterpart in Pekko; it states the shared
// internal boundary contract kept by `mailbox_send_admission_impl.qnt`,
// `mailbox_closing_queue_impl.qnt`, and `unstarted_queue_impl.qnt`.
module mailbox_queue_rules {
  type Contract = {
    closed: bool,
    drained: bool,
    queued: int,
    activeRuns: int,
    // Violation latches so the final state of a run still shows a broken promise.
    reopened: bool,
    leftQueuedAfterDrain: bool,
    ranConcurrently: bool,
    queueBlocked: bool,
    outOfOrder: bool,
    refusedWhileOpen: bool,
    lostOrDuplicated: bool,
  }

  pure val fresh: Contract = {
    closed: false,
    drained: false,
    queued: 0,
    activeRuns: 0,
    reopened: false,
    leftQueuedAfterDrain: false,
    ranConcurrently: false,
    queueBlocked: false,
    outOfOrder: false,
    refusedWhileOpen: false,
    lostOrDuplicated: false,
  }

  pure def observe(
    c: Contract,
    isClosed: bool,
    isDrained: bool,
    queuedCount: int,
    runs: int,
    blocked: bool,
    orderOk: bool,
    refusalOk: bool,
    conservationOk: bool,
    drainEmptyOk: bool,
  ): Contract = {
    closed: isClosed,
    drained: isDrained,
    queued: queuedCount,
    activeRuns: runs,
    reopened: c.reopened or (c.closed and not(isClosed)),
    leftQueuedAfterDrain: c.leftQueuedAfterDrain or not(drainEmptyOk),
    ranConcurrently: c.ranConcurrently or runs > 1,
    queueBlocked: c.queueBlocked or blocked,
    outOfOrder: c.outOfOrder or not(orderOk),
    refusedWhileOpen: c.refusedWhileOpen or not(refusalOk),
    lostOrDuplicated: c.lostOrDuplicated or not(conservationOk),
  }

  pure def contractHolds(c: Contract): bool = and {
    not(c.reopened),
    not(c.leftQueuedAfterDrain),
    not(c.ranConcurrently),
    not(c.queueBlocked),
    not(c.outOfOrder),
    not(c.refusedWhileOpen),
    not(c.lostOrDuplicated),
  }
}
