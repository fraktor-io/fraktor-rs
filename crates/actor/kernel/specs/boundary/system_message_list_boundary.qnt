// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
//
// Boundary contract for the lock-free system message list of one mailbox (#2439, #2440).
//
// Pekko v2.0.0, actor/src/main/scala/org/apache/pekko/dispatch:
// - `DefaultSystemMessageQueue` (`Mailbox.scala:487-527`)
// - `processAllSystemMessages` (`Mailbox.scala:303-347`)
// - `becomeClosed` and `cleanUp` (`Mailbox.scala:199-211`, `:354-368`)
//
// Deliberate differences:
// - A sender that meets the closed mark gets its message back and sends it to dead letters
//   itself, whereas Pekko's `systemEnqueue` routes it to dead letters on the sender thread.
module system_message_list_rules {
  type Contract = {
    brokenOrder: bool,
    enteredAfterMark: bool,
    strandedOpen: bool,
  }

  pure val fresh: Contract = {
    brokenOrder: false,
    enteredAfterMark: false,
    strandedOpen: false,
  }

  pure def observe(
    c: Contract,
    brokenOrder: bool,
    enteredAfterMark: bool,
    strandedOpen: bool,
  ): Contract = {
    brokenOrder: c.brokenOrder or brokenOrder,
    enteredAfterMark: c.enteredAfterMark or enteredAfterMark,
    strandedOpen: c.strandedOpen or strandedOpen,
  }

  pure def contractHolds(c: Contract): bool = and {
    not(c.brokenOrder),
    not(c.enteredAfterMark),
    not(c.strandedOpen),
  }
}
