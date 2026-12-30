// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What the driver's synchronous boundary and shell lifecycle callbacks promise
// (`crates/stream/kernel/specs/impl/actor_graph_interpreter_driver_lifecycle_impl.qnt`,
// subordinate to `crates/stream/kernel/specs/interface/actor_graph_interpreter_driver_contract.qnt`).
//
// - If downstream triggers terminal cancellation before signal hooks are installed, installing
//   the hooks delivers the recorded cancellation notification.
// - Timers scheduled during `post_stop` are cleared before shell shutdown completes.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:560-605, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:887-920, stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1986-1992
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreterSpec.scala:381-414
// Differences: none.
module actor_graph_interpreter_driver_lifecycle_rules {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:560-605
  type Contract = {
    cancelled: bool,
    hooksInstalled: bool,
    notifications: int,
    stopped: bool,
    queued: int,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:560-566
  pure val initial: Contract = {
    cancelled: false,
    hooksInstalled: false,
    notifications: 0,
    stopped: false,
    queued: 0,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:572-588
  pure def onCancel(c: Contract): Contract = { ...c, cancelled: true }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:590-605
  pure def onInstallHooks(c: Contract, delivered: bool): Contract = {
    ...c,
    hooksInstalled: true,
    notifications: if (delivered) c.notifications + 1 else c.notifications,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1986-1992
  pure def onPostStop(c: Contract): Contract = { ...c, queued: c.queued + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:887-920
  pure def onShutdown(c: Contract, remaining: int): Contract = { ...c, stopped: true, queued: remaining }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1986-1992
  pure def contractHolds(c: Contract): bool = and {
    (c.hooksInstalled and c.cancelled) implies c.notifications == 1,
    c.stopped implies c.queued == 0,
  }
}
