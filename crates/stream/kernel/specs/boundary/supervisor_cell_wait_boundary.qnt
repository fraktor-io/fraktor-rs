// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What a stage is promised when it waits for the cell of its stream supervisor (#2773,
// `crates/stream/kernel/specs/impl/supervisor_cell_wait_impl.qnt`).
//
// - It gets a reference only from a supervisor that has its cell.
// - It gives up only after the limit, and only while the supervisor has no cell. A parent that has ended on its
//   thread changes nothing.
// - It never waits beyond the limit.
// - Only where nobody but the caller runs the parent does it hear at once that the supervisor will never start.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:315-336, actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:94-136, actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:259-281, actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:712-733
// spec: no counterpart.
// Differences: every parent has a thread in Pekko. On a `no_std` host, or in a system that is driven by hand, no
// other thread can run the parent while the caller waits. There a supervisor that has ended without a cell is refused
// at once, because a wait could not change that.
module supervisor_cell_wait_rules {
  // `NeverStarted` has ended without a cell.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:94-136
  type Supervisor = Unstarted | Started | NeverStarted

  // The last call of the stage: none yet, one that waits, or what it gave.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:315-336
  type Caller = Idle | Asleep | Reference | TimedOut | ShutDown

  // fraktor-added: `isByHand` says that nobody but the caller runs the parent, `isExpired` that the limit of the last
  // call has passed, and `isBroken` keeps a result that the supervisor did not allow.
  type Contract = { supervisor: Supervisor, caller: Caller, isByHand: bool, isExpired: bool, isBroken: bool }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:94-136
  pure def initial(isByHand: bool): Contract =
    { supervisor: Unstarted, caller: Idle, isByHand: isByHand, isExpired: false, isBroken: false }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:712-733
  pure def starts(c: Contract): Contract = { ...c, supervisor: Started }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:712-733
  pure def neverStarts(c: Contract): Contract = { ...c, supervisor: NeverStarted }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:322-324
  pure def sleeps(c: Contract): Contract = { ...c, caller: Asleep, isExpired: false }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:322-324
  pure def expires(c: Contract): Contract = { ...c, isExpired: true }

  // fraktor-added: whether the supervisor has ended without a cell where only the caller could have started it.
  pure def isHopeless(c: Contract): bool = c.isByHand and c.supervisor == NeverStarted

  // Whether the caller may get `result` now. The question to an actor that never starts stays in its `UnstartedCell`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:259-281
  pure def allows(c: Contract, result: Caller): bool = or {
    result == Reference and c.supervisor == Started,
    result == TimedOut and c.supervisor != Started and not(isHopeless(c)) and c.isExpired,
    result == ShutDown and isHopeless(c),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:320-331
  pure def returns(c: Contract, result: Caller): Contract =
    { ...c, caller: result, isBroken: c.isBroken or not(allows(c, result)) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:315-336
  pure def contractHolds(c: Contract): bool = and { not(c.isBroken), not(c.isExpired and c.caller == Asleep) }
}
