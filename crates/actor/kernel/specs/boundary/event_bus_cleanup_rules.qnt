// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What the owner of an event bus relies on when a part of it ends: a dropped bus and a dropped system leave
// nothing behind, nobody is said to be watched who is not, and a listener that fails does not fail the actor
// that stops.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/event/EventBus.scala:305-330, actor/src/main/scala/org/apache/pekko/event/EventBus.scala:419-430, actor/src/main/scala/org/apache/pekko/event/ActorClassificationUnsubscriber.scala:44-72, actor/src/main/scala/org/apache/pekko/event/Logging.scala:164-173
// spec: actor-tests/src/test/scala/org/apache/pekko/event/EventBusSpec.scala:201-222
// Differences: Pekko has no drop of a bus. Its user stops the unsubscriber instead.
module event_bus_cleanup_rules {
  // fraktor-added: each broken promise, kept once it is broken.
  type Contract = { leaked: bool, falselyWatched: bool, escaped: bool }

  // fraktor-added: no promise is broken.
  pure val initial: Contract = { leaked: false, falselyWatched: false, escaped: false }

  // fraktor-added: the owner of a bus or of a stream lets go of it, and `isHeld` is what somebody still holds.
  pure def ownerLeaves(c: Contract, isHeld: bool): Contract = { ...c, leaked: c.leaked or isHeld }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/ActorClassificationUnsubscriber.scala:44-50
  pure def registers(c: Contract, isMarked: bool, isWatched: bool): Contract =
    { ...c, falselyWatched: c.falselyWatched or (isMarked and not(isWatched)) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/ActorClassificationUnsubscriber.scala:66-72
  pure def subscriberStops(c: Contract, hasEscaped: bool): Contract = { ...c, escaped: c.escaped or hasEscaped }

  // fraktor-added: no promise was ever broken.
  pure def contractHolds(c: Contract): bool = not(c.leaked or c.falselyWatched or c.escaped)
}
