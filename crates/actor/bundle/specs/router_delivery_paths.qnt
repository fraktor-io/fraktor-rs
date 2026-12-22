// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Pekko v2.0.0:
// - actor-tests/src/test/scala/org/apache/pekko/routing/ScatterGatherFirstCompletedSpec.scala
//   ("return response, even if one of the actors has stopped"):
//   A ScatterGatherFirstCompleted group with two routees (1 and 14) receives a
//   Broadcast ask after one routee stops; the surviving routee replies directly
//   to the ask sender.
// - actor-tests/src/test/scala/org/apache/pekko/routing/RoutingSpec.scala:222-235
//   ("send message to connection"):
//   An actor spawned with NoRouter.props(routeeProps) delivers sent messages
//   ("hello", "end") to the underlying actor in FIFO order.
module router_delivery_paths {
  pure val MaxConnMessages = 2

  type Op =
    | OpInit
    | OpStop1
    | OpStop14
    | OpBroadcastAsk
    | OpSendConnection
    | OpDrainConnection

  var alive1: bool
  var alive14: bool
  var askAnswered: bool
  var askReply: int
  var connSent: List[str]
  var connPending: List[str]
  var connDelivered: List[str]
  var lastOp: Op

  action init = all {
    alive1' = true,
    alive14' = true,
    askAnswered' = false,
    askReply' = 0,
    connSent' = [],
    connPending' = [],
    connDelivered' = [],
    lastOp' = OpInit,
  }

  // Broadcast Stop(Some(1)) to the ScatterGather group, stopping routee 1.
  action stopRoutee1: bool = all {
    alive1,
    alive1' = false,
    alive14' = alive14,
    askAnswered' = false,
    askReply' = 0,
    connSent' = connSent,
    connPending' = connPending,
    connDelivered' = connDelivered,
    lastOp' = OpStop1,
  }

  // Broadcast Stop(Some(14)) to the ScatterGather group, stopping routee 14.
  action stopRoutee14: bool = all {
    alive14,
    alive1' = alive1,
    alive14' = false,
    askAnswered' = false,
    askReply' = 0,
    connSent' = connSent,
    connPending' = connPending,
    connDelivered' = connDelivered,
    lastOp' = OpStop14,
  }

  // Ask the ScatterGather group with a Broadcast envelope; the surviving routee
  // replies to the ask sender (routee 1 first when both are alive).
  action broadcastAsk: bool = all {
    alive1' = alive1,
    alive14' = alive14,
    askAnswered' = (alive1 or alive14),
    askReply' = if (alive1) 1 else if (alive14) 14 else 0,
    connSent' = connSent,
    connPending' = connPending,
    connDelivered' = connDelivered,
    lastOp' = OpBroadcastAsk,
  }

  // Enqueue a message to a NoRouter connection; it stays pending until drained.
  action sendConnection(msg: str): bool = all {
    connSent.length() < MaxConnMessages,
    alive1' = alive1,
    alive14' = alive14,
    askAnswered' = askAnswered,
    askReply' = askReply,
    connSent' = connSent.append(msg),
    connPending' = connPending.append(msg),
    connDelivered' = connDelivered,
    lastOp' = OpSendConnection,
  }

  // Drain pending messages on the NoRouter connection in FIFO order.
  action drainConnection: bool = all {
    connPending.length() > 0,
    alive1' = alive1,
    alive14' = alive14,
    askAnswered' = askAnswered,
    askReply' = askReply,
    connSent' = connSent,
    connPending' = [],
    connDelivered' = connDelivered.concat(connPending),
    lastOp' = OpDrainConnection,
  }

  // --- Broken actions for negative control tests (NOT connected to `step`) ---

  // Bug: Broadcast ask fails to get any reply when one routee has stopped.
  action broadcastAskFailsOnStoppedBug: bool = all {
    not(alive1 and alive14),
    alive1 or alive14,
    alive1' = alive1,
    alive14' = alive14,
    askAnswered' = false,
    askReply' = 0,
    connSent' = connSent,
    connPending' = connPending,
    connDelivered' = connDelivered,
    lastOp' = OpBroadcastAsk,
  }

  // Bug: Broadcast ask reports a stopped routee's id as the reply.
  action broadcastAskDeadRouteeRepliesBug: bool = all {
    not(alive1),
    alive14,
    alive1' = alive1,
    alive14' = alive14,
    askAnswered' = true,
    askReply' = 1,
    connSent' = connSent,
    connPending' = connPending,
    connDelivered' = connDelivered,
    lastOp' = OpBroadcastAsk,
  }

  // Bug: NoRouter connection drops pending messages when drained.
  action drainConnectionDropsBug: bool = all {
    connPending.length() > 0,
    alive1' = alive1,
    alive14' = alive14,
    askAnswered' = askAnswered,
    askReply' = askReply,
    connSent' = connSent,
    connPending' = [],
    connDelivered' = connDelivered,
    lastOp' = OpDrainConnection,
  }

  // Bug: NoRouter connection reverses pending messages when drained.
  action drainConnectionReordersBug: bool = all {
    connPending.length() > 1,
    alive1' = alive1,
    alive14' = alive14,
    askAnswered' = askAnswered,
    askReply' = askReply,
    connSent' = connSent,
    connPending' = [],
    connDelivered' = connDelivered.concat(connPending.foldl([], (acc, m) => [m].concat(acc))),
    lastOp' = OpDrainConnection,
  }

  action step = {
    nondet msg = Set("hello", "end").oneOf()
    any {
      stopRoutee1,
      stopRoutee14,
      broadcastAsk,
      sendConnection(msg),
      drainConnection,
    }
  }

  // A Broadcast ask to a ScatterGather group receives the surviving routee's reply.
  val survivingRouteeReplies = all {
    askAnswered implies ((askReply == 1 and alive1) or (askReply == 14 and alive14)),
    not(askAnswered) implies askReply == 0,
    lastOp == OpBroadcastAsk implies (
      if (alive1) (askAnswered and askReply == 1)
      else if (alive14) (askAnswered and askReply == 14)
      else (not(askAnswered) and askReply == 0)
    ),
  }

  // Messages sent to a NoRouter connection preserve FIFO order across delivered and pending.
  val connectionPreservesOrder = connDelivered.concat(connPending) == connSent

  // Finite bound on connection messages for model checking.
  val connectionBounded = connSent.length() <= MaxConnMessages

  val invariant = all {
    survivingRouteeReplies,
    connectionPreservesOrder,
    connectionBounded,
  }

  // --- Positive witness tests ---

  run scatterGatherBroadcastAskSurvivingTest =
    init
      .then(stopRoutee1)
      .then(broadcastAsk)
      .expect(not(alive1) and alive14 and askAnswered and askReply == 14 and invariant)

  run noRouterConnectionDeliveryTest =
    init
      .then(sendConnection("hello"))
      .expect(connPending == ["hello"] and connDelivered == [] and invariant)
      .then(sendConnection("end"))
      .expect(connPending == ["hello", "end"] and connDelivered == [] and invariant)
      .then(drainConnection)
      .expect(connPending == [] and connDelivered == ["hello", "end"] and invariant)

  run noRouterConnectionSendThenDrainTest =
    init
      .then(sendConnection("hello"))
      .then(drainConnection)
      .expect(connPending == [] and connDelivered == ["hello"] and invariant)
      .then(sendConnection("end"))
      .then(drainConnection)
      .expect(connPending == [] and connDelivered == ["hello", "end"] and invariant)

  // --- Negative control tests ---

  run bugBroadcastAskStoppedFailsTest =
    init
      .then(stopRoutee1)
      .expect(invariant)
      .then(broadcastAskFailsOnStoppedBug)
      .expect(not(askAnswered) and not(survivingRouteeReplies) and not(invariant))

  run bugBroadcastAskDeadRouteeRepliesTest =
    init
      .then(stopRoutee1)
      .expect(invariant)
      .then(broadcastAskDeadRouteeRepliesBug)
      .expect(askReply == 1 and not(survivingRouteeReplies) and not(invariant))

  run bugNoRouterDropsMessageTest =
    init
      .then(sendConnection("hello"))
      .expect(invariant)
      .then(drainConnectionDropsBug)
      .expect(connPending == [] and connDelivered == [] and not(connectionPreservesOrder) and not(invariant))

  run bugNoRouterReordersMessageTest =
    init
      .then(sendConnection("hello"))
      .expect(invariant)
      .then(sendConnection("end"))
      .expect(connPending == ["hello", "end"] and invariant)
      .then(drainConnectionReordersBug)
      .expect(connPending == [] and connDelivered == ["end", "hello"] and not(connectionPreservesOrder) and not(invariant))
}
