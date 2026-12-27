// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What the call that throws an actor away before its start promises when it stops the
// function references of that actor (#2828,
// `crates/actor/kernel/specs/impl/unstarted_abort_unwind_impl.qnt`). It tells whoever
// watches such a reference. On a system without a failure catcher, a watcher that panics
// unwinds out of the call, and nobody else closes the mailbox after that. So the mailbox is
// closed when the watcher is told, and a message that comes after the call is a dead letter,
// whether the call has returned or not. The close runs the queue of the user, which may
// panic as well. Nobody comes back to the actor then, so the watcher is told all the same.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:313-350, actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276
// spec: no counterpart.
// Differences: none. `makeChild` only frees the name of a child whose creation failed, and gives no order for its mailbox and its function references.
module unstarted_abort_unwind_rules {
  // fraktor-added: whether the mailbox of the actor is closed.
  type Life = Open | Closed

  // fraktor-added: the call, as its caller and the watcher see it, and whose panic has left it.
  type Call = Pending | InWatcher | Returned | WatcherUnwound | CloseUnwound

  // fraktor-added: where a message is that was sent after the call.
  type Late = NotSent | Waiting | DeadLetter

  // fraktor-added: what outlives the call.
  type Contract = { call: Call, mailbox: Life, isTold: bool, late: Late }

  // fraktor-added: nobody has thrown the actor away yet.
  pure val initial: Contract = { call: Pending, mailbox: Open, isTold: false, late: NotSent }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276
  pure def closes(c: Contract): Contract = { ...c, mailbox: Closed }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276
  pure def tells(c: Contract): Contract = { ...c, call: InWatcher, isTold: true }

  // fraktor-added: the call goes on behind the watcher and returns.
  pure def returns(c: Contract): Contract = { ...c, call: Returned }

  // fraktor-added: the panic of the watcher leaves the call.
  pure def watcherUnwinds(c: Contract): Contract = { ...c, call: WatcherUnwound }

  // fraktor-added: the panic of the close leaves the call, whatever the watcher has done.
  pure def closeUnwinds(c: Contract): Contract = { ...c, call: CloseUnwound }

  // fraktor-added: an open mailbox keeps a message that nobody will take.
  pure def takesLate(c: Contract): Contract =
    { ...c, late: if (c.mailbox == Closed) DeadLetter else Waiting }

  // fraktor-added: once the watcher is told, nothing has to close the mailbox any more.
  pure def isClosedBeforeTheWatcher(c: Contract): bool = c.call != Pending implies c.mailbox == Closed

  // fraktor-added: nobody waits in a mailbox that nobody runs.
  pure def nothingWaits(c: Contract): bool = c.late != Waiting

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276
  pure def nobodyWaitsForTheEnd(c: Contract): bool = c.call != Pending implies c.isTold

  // fraktor-added: every promise.
  pure def contractHolds(c: Contract): bool =
    and { isClosedBeforeTheWatcher(c), nothingWaits(c), nobodyWaitsForTheEnd(c) }
}
