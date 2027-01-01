// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// The lease between a persistence plugin and the executor that backs its Tokio tasks.
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: persistence/src/main/resources/reference.conf:108, persistence/src/main/resources/reference.conf:188, actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:208-305, actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:597-626, actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:135-138
// spec: actor-tests/src/test/scala/org/apache/pekko/dispatch/DispatcherShutdownSpec.scala:30-52
// Differences: none.
module tokio_plugin_executor_rules {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:208-218
  type Contract = { accepted: int, closed: bool, violated: bool }

  // fraktor-added: no plugin calls yet.
  pure val initial: Contract = { accepted: 0, closed: false, violated: false }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:208-218
  pure def submit(c: Contract): Contract =
    { ...c, accepted: c.accepted + 1, violated: c.violated or c.closed }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:597-626
  pure def close(c: Contract, refused: bool, externalAlive: bool): Contract =
    { ...c, closed: true, violated: c.violated or not(refused and externalAlive) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:287-305
  pure def contractHolds(c: Contract, ended: int, stopped: bool): bool =
    not(c.violated) and ended <= c.accepted and (stopped implies (c.closed and ended == c.accepted))
}
