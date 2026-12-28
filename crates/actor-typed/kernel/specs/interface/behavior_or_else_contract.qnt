// spec-kind: interface
// Clean-room model of composed `Behavior` (`orElse` fallthrough order,
// per-handler state transition, and delegating `BehaviorInterceptor`) from
// Pekko v2.0.0 `OrElseSpec.scala` and `BehaviorInterceptor.scala` (#1552).
//
// Verifies six invariants:
//   1. `countersNonNegative`: per-handler counters never become negative.
//   2. `firstMatchOnlyUpdatesMatchedHandler`: a matching message (including
//      `PingShared`, which both handler 1 and handler 2 accept) dispatches to
//      the first matching handler only, increments only that handler's
//      counter, preserves all other handlers' counters, and emits Pong(n).
//   3. `unmatchedFallsThroughWithoutMutation`: a message that returns
//      `unhandled` from every handler falls through to the fallback target
//      without mutating any handler counter or emitting a reply.
//   4. `stopFromHandlerHaltsWithoutFallthrough`: a matching handler returning
//      `stopped` (`!is_alive`) halts the composed behavior immediately without
//      invoking subsequent handlers or mutating counters.
//   5. `inFlightErrorPreservesCounters`: an in-flight `ActorError` during
//      handler interpretation propagates without mutating handler counters.
//   6. `postStopStopsBehavior`: `PostStop` signal delivery transitions the
//      composed behavior to stopped without mutating handler counters.
module behavior_or_else {
  var alive: bool
  var c1: int
  var c2: int
  var c3: int
  var prevC1: int
  var prevC2: int
  var prevC3: int
  var lastMsg: str
  var lastMatched: int
  var lastInvokedCount: int
  var lastReply: int
  var unhandledCount: int
  var inFlightErr: bool
  var postStopDelivered: bool

  action init = all {
    alive' = true,
    c1' = 0,
    c2' = 0,
    c3' = 0,
    prevC1' = 0,
    prevC2' = 0,
    prevC3' = 0,
    lastMsg' = "None",
    lastMatched' = 0,
    lastInvokedCount' = 0,
    lastReply' = 0,
    unhandledCount' = 0,
    inFlightErr' = false,
    postStopDelivered' = false,
  }

  action sendPing1 = all {
    alive,
    c1 < 4,
    val nextC1 = c1 + 1
    all {
      alive' = true,
      c1' = nextC1,
      c2' = c2,
      c3' = c3,
      prevC1' = c1,
      prevC2' = c2,
      prevC3' = c3,
      lastMsg' = "Ping1",
      lastMatched' = 1,
      lastInvokedCount' = 1,
      lastReply' = nextC1,
      unhandledCount' = unhandledCount,
      inFlightErr' = false,
      postStopDelivered' = postStopDelivered,
    },
  }

  // Overlapping message accepted by both handler 1 and handler 2:
  // first-matching priority must select handler 1 only without falling through to handler 2.
  action sendPingShared = all {
    alive,
    val sharedMatched = 1
    val sharedContinueToSecond = false
    val nextC1AfterShared = if (sharedMatched == 1) c1 + 1 else c1
    val nextC2AfterShared = if (sharedMatched == 2 or sharedContinueToSecond) c2 + 1 else c2
    val invokedShared = if (sharedContinueToSecond) 2 else 1
    val replyShared = if (sharedMatched == 1) nextC1AfterShared else nextC2AfterShared
    all {
      if (sharedMatched == 1) c1 < 4 else c2 < 4,
      if (sharedContinueToSecond) c2 < 4 else true,
      alive' = true,
      c1' = nextC1AfterShared,
      c2' = nextC2AfterShared,
      c3' = c3,
      prevC1' = c1,
      prevC2' = c2,
      prevC3' = c3,
      lastMsg' = "PingShared",
      lastMatched' = sharedMatched,
      lastInvokedCount' = invokedShared,
      lastReply' = replyShared,
      unhandledCount' = unhandledCount,
      inFlightErr' = false,
      postStopDelivered' = postStopDelivered,
    },
  }

  action sendPing2 = all {
    alive,
    c2 < 4,
    val nextC1AfterPing2 = c1
    val replyC2 = c2 + 1
    val nextC2 = replyC2
    all {
      alive' = true,
      c1' = nextC1AfterPing2,
      c2' = nextC2,
      c3' = c3,
      prevC1' = c1,
      prevC2' = c2,
      prevC3' = c3,
      lastMsg' = "Ping2",
      lastMatched' = 2,
      lastInvokedCount' = 1,
      lastReply' = replyC2,
      unhandledCount' = unhandledCount,
      inFlightErr' = false,
      postStopDelivered' = postStopDelivered,
    },
  }

  action sendPing3 = all {
    alive,
    c3 < 4,
    val nextC3 = c3 + 1
    all {
      alive' = true,
      c1' = c1,
      c2' = c2,
      c3' = nextC3,
      prevC1' = c1,
      prevC2' = c2,
      prevC3' = c3,
      lastMsg' = "Ping3",
      lastMatched' = 3,
      lastInvokedCount' = 1,
      lastReply' = nextC3,
      unhandledCount' = unhandledCount,
      inFlightErr' = false,
      postStopDelivered' = postStopDelivered,
    },
  }

  action sendPingOther = all {
    alive,
    unhandledCount < 3,
    all {
      alive' = true,
      c1' = c1,
      c2' = c2,
      c3' = c3,
      prevC1' = c1,
      prevC2' = c2,
      prevC3' = c3,
      lastMsg' = "PingOther",
      lastMatched' = 0,
      lastInvokedCount' = 0,
      lastReply' = 0,
      unhandledCount' = unhandledCount + 1,
      inFlightErr' = false,
      postStopDelivered' = postStopDelivered,
    },
  }

  action stopHandler1 = all {
    alive,
    val aliveAfterStop1 = false
    all {
      alive' = aliveAfterStop1,
      c1' = c1,
      c2' = c2,
      c3' = c3,
      prevC1' = c1,
      prevC2' = c2,
      prevC3' = c3,
      lastMsg' = "Stop1",
      lastMatched' = 1,
      lastInvokedCount' = 1,
      lastReply' = 0,
      unhandledCount' = unhandledCount,
      inFlightErr' = false,
      postStopDelivered' = postStopDelivered,
    },
  }

  action sendErr2 = all {
    alive,
    val nextC2AfterErr = c2
    all {
      alive' = true,
      c1' = c1,
      c2' = nextC2AfterErr,
      c3' = c3,
      prevC1' = c1,
      prevC2' = c2,
      prevC3' = c3,
      lastMsg' = "Err2",
      lastMatched' = 2,
      lastInvokedCount' = 1,
      lastReply' = 0,
      unhandledCount' = unhandledCount,
      inFlightErr' = true,
      postStopDelivered' = postStopDelivered,
    },
  }

  action deliverPostStop = all {
    not(postStopDelivered),
    all {
      alive' = false,
      c1' = c1,
      c2' = c2,
      c3' = c3,
      prevC1' = c1,
      prevC2' = c2,
      prevC3' = c3,
      lastMsg' = "PostStop",
      lastMatched' = 0,
      lastInvokedCount' = 0,
      lastReply' = 0,
      unhandledCount' = unhandledCount,
      inFlightErr' = inFlightErr,
      postStopDelivered' = true,
    },
  }

  // Terminal stutter step so Apalache does not report a deadlock once PostStop completes.
  action terminated = all {
    postStopDelivered,
    alive' = alive,
    c1' = c1,
    c2' = c2,
    c3' = c3,
    prevC1' = prevC1,
    prevC2' = prevC2,
    prevC3' = prevC3,
    lastMsg' = lastMsg,
    lastMatched' = lastMatched,
    lastInvokedCount' = lastInvokedCount,
    lastReply' = lastReply,
    unhandledCount' = unhandledCount,
    inFlightErr' = inFlightErr,
    postStopDelivered' = postStopDelivered,
  }

  action step = any {
    sendPing1,
    sendPingShared,
    sendPing2,
    sendPing3,
    sendPingOther,
    stopHandler1,
    sendErr2,
    deliverPostStop,
    terminated,
  }

  val countersNonNegative = c1 >= 0 and c2 >= 0 and c3 >= 0

  val firstMatchOnlyUpdatesMatchedHandler =
    (lastMsg != "Ping1" or (
      lastMatched == 1
        and lastInvokedCount == 1
        and c1 == prevC1 + 1
        and c2 == prevC2
        and c3 == prevC3
        and lastReply == c1
        and alive
    ))
      and (lastMsg != "PingShared" or (
        lastMatched == 1
          and lastInvokedCount == 1
          and c1 == prevC1 + 1
          and c2 == prevC2
          and c3 == prevC3
          and lastReply == c1
          and alive
      ))
      and (lastMsg != "Ping2" or (
        lastMatched == 2
          and lastInvokedCount == 1
          and c1 == prevC1
          and c2 == prevC2 + 1
          and c3 == prevC3
          and lastReply == c2
          and alive
      ))
      and (lastMsg != "Ping3" or (
        lastMatched == 3
          and lastInvokedCount == 1
          and c1 == prevC1
          and c2 == prevC2
          and c3 == prevC3 + 1
          and lastReply == c3
          and alive
      ))

  val unmatchedFallsThroughWithoutMutation =
    lastMsg != "PingOther" or (
      lastMatched == 0
        and lastInvokedCount == 0
        and c1 == prevC1
        and c2 == prevC2
        and c3 == prevC3
        and lastReply == 0
        and alive
    )

  val stopFromHandlerHaltsWithoutFallthrough =
    lastMsg != "Stop1" or (
      not(alive)
        and lastMatched == 1
        and lastInvokedCount == 1
        and c1 == prevC1
        and c2 == prevC2
        and c3 == prevC3
        and lastReply == 0
    )

  val inFlightErrorPreservesCounters =
    lastMsg != "Err2" or (
      inFlightErr
        and c1 == prevC1
        and c2 == prevC2
        and c3 == prevC3
        and lastReply == 0
    )

  val postStopStopsBehavior =
    not(postStopDelivered) or (
      not(alive)
        and c1 == prevC1
        and c2 == prevC2
        and c3 == prevC3
    )

  val invariant =
    countersNonNegative
      and firstMatchOnlyUpdatesMatchedHandler
      and unmatchedFallsThroughWithoutMutation
      and stopFromHandlerHaltsWithoutFallthrough
      and inFlightErrorPreservesCounters
      and postStopStopsBehavior

  // Mirrors Pekko v2.0.0 OrElseSpec.testFirstMatching:
  // Ping1 -> 1, Ping1 -> 2, Ping2 -> 1, Ping3 -> 1, Ping2 -> 2, Ping3 -> 2, Ping1 -> 3.
  run firstMatchingSequenceTest =
    init
      .then(sendPing1)
      .then(sendPing1)
      .then(sendPing2)
      .then(sendPing3)
      .then(sendPing2)
      .then(sendPing3)
      .then(sendPing1)
      .expect(c1 == 3 and c2 == 2 and c3 == 2 and lastReply == 3 and alive and invariant)

  // Overlapping PingShared matches both handler 1 and handler 2;
  // first-matching priority selects handler 1 only, while Ping2 still falls through to handler 2.
  run overlappingFirstMatchPriorityTest =
    init
      .then(sendPingShared)
      .then(sendPing2)
      .then(sendPingShared)
      .then(sendPing2)
      .expect(c1 == 2 and c2 == 2 and c3 == 0 and lastMatched == 2 and lastReply == 2 and alive and invariant)

  // Unhandled message falls through all handlers to fallback target without mutating state,
  // and subsequent matching messages still see intact per-handler counters.
  run unhandledFallthroughPreservesStateTest =
    init
      .then(sendPing1)
      .then(sendPingOther)
      .then(sendPing2)
      .then(sendPingOther)
      .then(sendPing1)
      .expect(c1 == 2 and c2 == 1 and c3 == 0 and unhandledCount == 2 and alive and invariant)

  // A matching handler returning stopped halts the composed behavior cleanly,
  // followed by PostStop signal delivery.
  run stopHandlerHaltsBehaviorTest =
    init
      .then(sendPing1)
      .then(sendPing2)
      .then(stopHandler1)
      .then(deliverPostStop)
      .expect(not(alive) and postStopDelivered and c1 == 1 and c2 == 1 and c3 == 0 and invariant)

  // An in-flight ActorError during handler 2 leaves updated handler 2 state (c2 == 1) intact,
  // so a subsequent Ping2 produces Pong(2) before PostStop.
  run inFlightErrorPreservesStateTest =
    init
      .then(sendPing1)
      .then(sendPing2)
      .then(sendErr2)
      .then(sendPing2)
      .then(deliverPostStop)
      .expect(not(alive) and postStopDelivered and c1 == 1 and c2 == 2 and c3 == 0 and invariant)
}
