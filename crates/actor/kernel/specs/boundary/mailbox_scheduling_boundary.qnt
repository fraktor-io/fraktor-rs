// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
//
// Boundary contract for single-mailbox scheduling, suspension, and close safety
// (`docs/design/issue-234-multithread-executor.md`, #2440).
//
// Pekko v2.0.0, actor/src/main/scala/org/apache/pekko:
// - `Mailbox` status word, `run`, `processMailbox`, `processAllSystemMessages`,
//   `becomeClosed`, and `cleanUp` (`dispatch/Mailbox.scala:47-55`, `:160-230`,
//   `:255-368`)
// - `Dispatcher.dispatch`, `systemDispatch`, `registerForExecution`
//   (`dispatch/Dispatcher.scala:80-98`, `:146-171`)
//
// Deliberate differences:
// - `Mailbox` uses a per-mailbox gate lock for close/drop isolation and drops the actor
//   outside the gate after a forced system close (`closeOutside`), whereas Pekko relies on
//   GC and closes only inside the actor's own run.
module mailbox_scheduling_rules {
  type Contract = {
    doubleRunner: bool,
    invokedClosed: bool,
    invokedSuspended: bool,
    lockViolation: bool,
  }

  pure val fresh: Contract = {
    doubleRunner: false,
    invokedClosed: false,
    invokedSuspended: false,
    lockViolation: false,
  }

  pure def observe(
    c: Contract,
    doubleRunner: bool,
    invokedClosed: bool,
    invokedSuspended: bool,
    lockViolation: bool,
  ): Contract = {
    doubleRunner: c.doubleRunner or doubleRunner,
    invokedClosed: c.invokedClosed or invokedClosed,
    invokedSuspended: c.invokedSuspended or invokedSuspended,
    lockViolation: c.lockViolation or lockViolation,
  }

  pure def contractHolds(c: Contract): bool = and {
    not(c.doubleRunner),
    not(c.invokedClosed),
    not(c.invokedSuspended),
    not(c.lockViolation),
  }
}
