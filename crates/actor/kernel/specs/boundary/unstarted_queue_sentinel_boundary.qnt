// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// The sends to an actor whose guardian moves the kept messages into the real queue, on a host that
// answers `Some(usize::MAX)` when it is asked for the calling context (#2456).
//
// That number names no context. So the move cannot hold a lock that its own context takes again: a
// custom queue that sends to its own actor would wait for itself. The move holds none, and a send
// that comes meanwhile is kept behind the others. A queue that takes the number for a name holds
// the lock, and each of these sends is refused once the push timeout is over.
//
// | spec | Rust |
// |---|---|
// | `moveBegins` | `UnstartedQueue::build_and_move`, held in the real queue's enqueue of message 1 |
// | `moveSends` | `UnstartedQueue::enqueue` of message 2 from inside that enqueue |
// | `otherSends` | `UnstartedQueue::enqueue` of message 3 on another thread |
// | `moveEnds` | the held enqueue returns, and the move goes on to its end |
//
// Rust-specific transitions (docs/guides/testing-and-verification.md 4.1): the move is in flight
// between any two other steps, and `moveSends` is the re-entry. A close during the move and a real
// queue that unwinds do not depend on the number, and are in `unstarted_queue_impl.qnt` and
// `unstarted_queue_takeover_impl.qnt`.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:214-291
// spec: no counterpart.
// Differences: Pekko keeps another thread waiting at the lock until the move ends, and then sends
// to the cell. This host gives no name to hold a re-entrant lock by, so the send is kept at once.
// The real queue gets the messages in the same order.
module unstarted_queue_sentinel_rules {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:224-250
  type Phase = Unstarted | Moving | Settled

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:267-290
  type Send = NotSent | Accepted | Refused

  // `line` holds the accepted messages in the order of their sends, and `real` what the real queue got.
  // fraktor-added: one record for the two sends, the order and the real queue.
  type Contract = { phase: Phase, fromMove: Send, fromOther: Send, line: List[int], real: List[int] }

  // Nothing closes the mailbox, so each send is kept or delivered.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:268-273
  pure def noSendIsRefused(c: Contract): bool = and { c.fromMove != Refused, c.fromOther != Refused }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:242-249
  pure def arrivesInOrder(c: Contract): bool = and {
    c.phase == Settled implies c.real == c.line,
    c.phase != Settled implies c.real == [],
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:224-290
  pure def contractHolds(c: Contract): bool = and { noSendIsRefused(c), arrivesInOrder(c) }
}

module unstarted_queue_sentinel_boundary {
  import unstarted_queue_sentinel_rules.*

  // fraktor-added: the state of the contract. The replay compares all of it but `line`.
  type State = { phase: Phase, fromMove: Send, fromOther: Send, line: List[int], real: List[int] }

  // fraktor-added: the one state variable.
  var state: State

  // Message 1 is kept before the guardian takes its turn.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:217
  pure val initial: State = { phase: Unstarted, fromMove: NotSent, fromOther: NotSent, line: [1], real: [] }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:269-273
  pure def accepted(s: State, message: int): State = {
    val line = s.line.append(message)
    { ...s, line: line, real: if (s.phase == Settled) line else s.real }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:217
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:224-243
  action moveBegins: bool = all { state.phase == Unstarted, state' = { ...state, phase: Moving } }

  // The lock lets the thread of the move in again.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:267-273
  action moveSends: bool = all {
    state.phase == Moving,
    state.fromMove == NotSent,
    state' = { ...accepted(state, 2), fromMove: Accepted },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:267-273
  action otherSends: bool = all {
    state.fromOther == NotSent,
    state' = { ...accepted(state, 3), fromOther: Accepted },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:242-249
  action moveEnds: bool = all {
    state.phase == Moving,
    state' = { ...state, phase: Settled, real: state.line },
  }

  // fraktor-added: the move has ended, both sends are over or can no longer come.
  action rest: bool = all { state.phase == Settled, state.fromOther != NotSent, state' = state }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { moveBegins, moveSends, otherSends, moveEnds, rest }

  // fraktor-added: negative control, the move waits for its own lock (before #2456).
  action mutantMoveIsRefused: bool = all {
    state.phase == Moving,
    state.fromMove == NotSent,
    state' = { ...state, fromMove: Refused },
  }

  // fraktor-added: negative control, another sender waits for the lock of the move (before #2456).
  action mutantOtherIsRefused: bool = all {
    state.phase == Moving,
    state.fromOther == NotSent,
    state' = { ...state, fromOther: Refused },
  }

  // fraktor-added: the walks of `mutantMoveIsRefused`.
  action mutantStepMoveIsRefused: bool = any { step, mutantMoveIsRefused }

  // fraktor-added: the walks of `mutantOtherIsRefused`.
  action mutantStepOtherIsRefused: bool = any { step, mutantOtherIsRefused }

  // fraktor-added: every rule of the contract.
  val invariant: bool = contractHolds(state)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:242-273
  run moveSendsToItselfTest = init
    .then(moveBegins).then(moveSends).expect(state.fromMove == Accepted and state.real == [] and invariant)
    .then(otherSends).expect(state.fromOther == Accepted and state.real == [] and invariant)
    .then(moveEnds).expect(state.real == [1, 2, 3] and invariant)
    .then(rest).expect(invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:242-273
  run otherSendsFirstTest = init
    .then(otherSends).then(moveBegins).then(moveSends).then(moveEnds).expect(state.real == [1, 3, 2] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:270-273
  run otherSendsAfterTheMoveTest = init
    .then(moveBegins).then(moveEnds).then(otherSends).expect(state.real == [1, 3] and invariant)

  // fraktor-added: the negative control breaks the contract inside the move.
  run mutantMoveIsRefusedTest = init
    .then(moveBegins).then(mutantMoveIsRefused).expect(not(noSendIsRefused(state)))

  // fraktor-added: the negative control breaks the contract beside the move.
  run mutantOtherIsRefusedTest = init
    .then(moveBegins).then(mutantOtherIsRefused).expect(not(noSendIsRefused(state)))
}
