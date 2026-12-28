// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// Two contexts at one calling-thread mailbox, on a host that answers `Some(usize::MAX)` when it is
// asked for the calling context, below a boundary that names the contexts (#2456).
//
// The number of the host names no context, so the mailbox asks the boundary, as it does when the
// host answers `None`. Each context has a queue of its own and takes only what it sent itself. A
// mailbox that stops at the number of the host gives both contexts one queue, and one takes what
// the other sent.
//
// | spec | Rust |
// |---|---|
// | `firstSends`, `secondSends` | `ActorRef::tell` to the suspended actor in that context |
// | `firstTakes`, `secondTakes` | `dequeue` of the actor's queue in that context |
//
// Rust-specific transitions (docs/guides/testing-and-verification.md 4.1): none. A send runs no code
// of the user while the mailbox is suspended, and no context departs. The resume and the queues of
// departed contexts do not depend on the number, and are in `calling_thread_per_thread_queue_impl.qnt`
// and `calling_thread_queue_reclaim_impl.qnt`.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:232-246, testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:356-376
// spec: no counterpart.
// Differences: none. A thread has a `ThreadLocal` in Pekko, and here the boundary names the context.
module calling_context_sentinel_rules {
  // What the last take gave: the message of a context, or nothing.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:376
  type Taken = NoTake | OfFirst | OfSecond | Nothing

  // fraktor-added: names the context that took last.
  type Taker = Nobody | First | Second

  // `ofFirst` and `ofSecond` count the messages that wait, by their sender.
  // fraktor-added: one record for the two queues and the last take.
  type Contract = { ofFirst: int, ofSecond: int, taker: Taker, taken: Taken }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:356-376
  pure def eachTakesItsOwn(c: Contract): bool = and {
    c.taker == First implies c.taken != OfSecond,
    c.taker == Second implies c.taken != OfFirst,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:356-376
  pure def contractHolds(c: Contract): bool =
    and { eachTakesItsOwn(c), c.ofFirst >= 0, c.ofSecond >= 0 }
}

module calling_context_sentinel_boundary {
  import calling_context_sentinel_rules.*

  // fraktor-added: bound of the messages of one context that wait at once.
  pure val MAX_WAITING = 2

  // fraktor-added: the state of the contract, which the replay compares.
  type State = { ofFirst: int, ofSecond: int, taker: Taker, taken: Taken }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:356-362
  pure val initial: State = { ofFirst: 0, ofSecond: 0, taker: Nobody, taken: NoTake }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:356-362
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:234-239
  action firstSends: bool = all {
    state.ofFirst < MAX_WAITING,
    state' = { ...state, ofFirst: state.ofFirst + 1 },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:234-239
  action secondSends: bool = all {
    state.ofSecond < MAX_WAITING,
    state' = { ...state, ofSecond: state.ofSecond + 1 },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:376
  action firstTakes: bool = state' =
    if (state.ofFirst > 0) { ...state, ofFirst: state.ofFirst - 1, taker: First, taken: OfFirst }
    else { ...state, taker: First, taken: Nothing }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:376
  action secondTakes: bool = state' =
    if (state.ofSecond > 0) { ...state, ofSecond: state.ofSecond - 1, taker: Second, taken: OfSecond }
    else { ...state, taker: Second, taken: Nothing }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { firstSends, secondSends, firstTakes, secondTakes }

  // fraktor-added: negative control, both contexts share one queue (before #2456).
  action mutantSecondTakesOfFirst: bool = all {
    state.ofFirst > 0,
    state.ofSecond == 0,
    state' = { ...state, ofFirst: state.ofFirst - 1, taker: Second, taken: OfFirst },
  }

  // fraktor-added: the walks of `mutantSecondTakesOfFirst`.
  action mutantStepSecondTakesOfFirst: bool = any { step, mutantSecondTakesOfFirst }

  // fraktor-added: every rule of the contract.
  val invariant: bool = contractHolds(state)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:356-376
  run eachContextTakesItsOwnTest = init
    .then(firstSends).then(secondTakes).expect(state.taken == Nothing and state.ofFirst == 1 and invariant)
    .then(secondSends).then(secondTakes).expect(state.taken == OfSecond and state.ofFirst == 1 and invariant)
    .then(firstTakes).expect(state.taken == OfFirst and state.ofFirst == 0 and invariant)

  // fraktor-added: the negative control breaks the contract.
  run mutantSecondTakesOfFirstTest = init
    .then(firstSends).then(mutantSecondTakesOfFirst).expect(not(eachTakesItsOwn(state)))
}
