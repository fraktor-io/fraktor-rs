// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What a stage is promised when it waits for the cell of its stream supervisor (#2773,
// `crates/stream/kernel/specs/impl/supervisor_cell_wait_impl.qnt`).
//
// - It gets a reference only from a supervisor that has its cell.
// - It gives up only after the limit, and only while the supervisor still waits for its start.
// - It never waits beyond the limit.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:315-336, actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:94-136, actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:712-733
// spec: no counterpart.
// Differences: the parent of the supervisor can end before it starts the supervisor. Pekko leaves the
// question in the queue of the `UnstartedCell`, so the caller gives up after the limit
// (`RepointableActorRef.scala:267-281`). In fraktor such an actor ends with its parent and answers at
// once, and the caller hears that the materializer is shut down.
module supervisor_cell_wait_rules {
  // `NeverStarted` has ended without a cell.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:94-136
  type Supervisor = Unstarted | Started | NeverStarted

  // The last call of the stage: none yet, one that waits, or what it gave.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:315-336
  type Caller = Idle | Asleep | Reference | TimedOut | ShutDown

  // fraktor-added: `isExpired` says that the limit of the last call has passed, and `isBroken` keeps a
  // result that the supervisor did not allow.
  type Contract = { supervisor: Supervisor, caller: Caller, isExpired: bool, isBroken: bool }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:94-136
  pure val initial: Contract = { supervisor: Unstarted, caller: Idle, isExpired: false, isBroken: false }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:712-733
  pure def starts(c: Contract): Contract = { ...c, supervisor: Started }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:712-733
  pure def neverStarts(c: Contract): Contract = { ...c, supervisor: NeverStarted }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:322-324
  pure def sleeps(c: Contract): Contract = { ...c, caller: Asleep, isExpired: false }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:322-324
  pure def expires(c: Contract): Contract = { ...c, isExpired: true }

  // fraktor-added: whether the caller may get `result` now.
  pure def allows(c: Contract, result: Caller): bool = or {
    result == Reference and c.supervisor == Started,
    result == TimedOut and c.supervisor == Unstarted and c.isExpired,
    result == ShutDown and c.supervisor == NeverStarted,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:320-331
  pure def returns(c: Contract, result: Caller): Contract =
    { ...c, caller: result, isBroken: c.isBroken or not(allows(c, result)) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:315-336
  pure def contractHolds(c: Contract): bool = and { not(c.isBroken), not(c.isExpired and c.caller == Asleep) }
}
