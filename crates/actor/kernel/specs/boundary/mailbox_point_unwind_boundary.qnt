// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// The executor prepares two routees. A sender uses the first owner while the second
// factory runs. Gathering the sender's queue throws before the first routee belongs
// to its parent. Both routees must release their queues, even if their drains throw.
// The caller gets the original failure and can reuse the name (#3553).
//
// The Rust gather during installation and the explicit release of queues that
// retain their owners have no direct counterpart in Pekko.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:316-350, actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:279-285, testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:117-133
// spec: actor-tests/src/test/scala/org/apache/pekko/dispatch/MailboxConfigSpec.scala:237-269
// Differences: none.
module mailbox_point_unwind_rules {
  // fraktor-added: the result of creating the pool, then of trying its name again.
  type Outcome = Pending | GatherFailed | DrainFailed | Reused | StillReserved

  // fraktor-added: whether any unpublished mailbox is open or any of its queues still lives.
  type Contract = { outcome: Outcome, open: bool, retained: bool }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:316-350
  pure def contractHolds(c: Contract): bool = and {
    c.outcome != Pending implies (not(c.open) and not(c.retained)),
    c.outcome != DrainFailed,
    c.outcome != StillReserved,
  }
}

module mailbox_point_unwind_boundary {
  import mailbox_point_unwind_rules.*

  // fraktor-added: observations at the boundary of each synchronous call.
  type State = { outcome: Outcome, open: bool, retained: bool }

  // fraktor-added: one pool creation and one retry.
  var state: State

  // fraktor-added: no routees have been created.
  pure val initial: State = { outcome: Pending, open: false, retained: false }

  // fraktor-added: start before the first factory call.
  action init: bool = state' = initial

  // fraktor-added: the cross-thread send and the gather happen inside try_spawn_user.
  action pointFails: bool = all {
    state.outcome == Pending,
    state' = { outcome: GatherFailed, open: false, retained: false },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:316-338
  action retry: bool = all {
    state.outcome == GatherFailed,
    state' = { ...state, outcome: Reused },
  }

  // fraktor-added: one failed creation followed by a successful one.
  action step: bool = any { pointFails, retry }

  // fraktor-added: the actor that unwound before publication keeps its mailbox and queue.
  action mutantKeepsQueue: bool = all {
    state.outcome == Pending,
    state' = { outcome: GatherFailed, open: true, retained: true },
  }

  // fraktor-added: a second panic while closing the pending routee replaces the first.
  action mutantLosesCause: bool = all {
    state.outcome == Pending,
    state' = { ...state, outcome: DrainFailed },
  }

  // fraktor-added: all obligations of the executor to the creator.
  val invariant: bool = contractHolds(state)

  // fraktor-added: neither routee outlives the failed call.
  run rollbackReleasesBothRouteesTest = init.then(pointFails).expect(invariant)
    .then(retry).expect(state.outcome == Reused and invariant)

  // fraktor-added: keeping the first queue violates the contract.
  run retainedQueueTest = init.then(mutantKeepsQueue).expect(not(invariant))

  // fraktor-added: losing the first panic violates the contract.
  run lostCauseTest = init.then(mutantLosesCause).expect(not(invariant))
}
