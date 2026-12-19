// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room Quint specification of stream-typed ActorFlow and MapAsyncPartitioned
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream-typed/src/main/scala/org/apache/pekko/stream/typed/scaladsl/ActorFlow.scala:31-214
//   - stream/src/main/scala/org/apache/pekko/stream/MapAsyncPartitioned.scala:39-244
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala (Watch & MapAsync)
//   - stream-typed/src/test/scala/docs/scaladsl/ActorFlowSpec.scala:45-212
//   - stream-typed-tests/src/test/scala/org/apache/pekko/stream/MapAsyncPartitionedSpec.scala:103-520
//
// Includes Rust-specific abnormal transition perspectives (2026-12-10):
//   1) In-flight / deferred replies (reqId-tagged, stale reply ignored, StatusReply.Error head-order,
//      Resume timeout holds ordered buffer, per-partition start limit, watch stage ends on upstreamComplete)
//   2) Unexecuted Drop after enqueue (cancel / target actor stop / Stop-supervision failure, frozen emitted record)
//   3) Reachable re-entrant callback decoupled from emission so non-head callbacks never deadlock
module stream_typed_actor_flow_model {
  // Configuration
  var parallelism: int         // 1 or 2
  var orderingMode: str        // "actor_flow" | "partitioned_ordered" | "partitioned_unordered"
  var supervisionMode: str     // "stop" | "resume"
  var streamState: str         // "running" | "completed" | "failed_timeout" | "failed_terminated" | "failed_status_error" | "cancelled"
  var upstreamClosed: bool     // upstream completion received
  var watchStageActive: bool   // Watch stage is upstream of mapAsync; ends when upstreamClosed becomes true
  var lastErrorKind: str       // "none" | "TimeoutException" | "WatchedActorTerminatedException" | "StatusReplyError"
  var targetActorAlive: bool

  // 2 reusable physical slots holding requests 1..3
  // Slot states: "empty" | "queued" | "in_flight" | "replied" | "replied_status_error" | "timed_out_resume"
  var nextReqId: int           // 1..4
  var s1State: str
  var s1Id: int                // 0 when empty, else 1..3
  var s2State: str
  var s2Id: int                // 0 when empty, else 1..3

  // Per-request completion counts (0 or 1; >1 catches double completion)
  var comp1: int
  var comp2: int
  var comp3: int

  // Real emitted record (frozen at terminal state in emittedAtTerminal / termE1..termE3)
  var emittedCount: int        // 0..3
  var emittedAtTerminal: int   // -1 while running; frozen on terminal transition
  var firstEmittedId: int
  var firstEmittedCtx: int
  var secondEmittedId: int
  var secondEmittedCtx: int
  var thirdEmittedId: int
  var thirdEmittedCtx: int
  var termE1: int              // -1 while running; frozen to firstEmittedId on terminal transition
  var termE2: int
  var termE3: int
  var lastPart1EmittedId: int
  var part1OrderBroken: bool

  // Rust-specific abnormal transitions: Drop cleanup & reachable callback re-entry
  var droppedInFlightOnCancelOrStop: int
  var callbackDepth: int           // 0 = idle, 1 = inside callback
  var pendingReentrantReplies: int

  pure def countActive(st1: str, st2: str): int =
    (if (st1 != "empty") 1 else 0) + (if (st2 != "empty") 1 else 0)

  pure def partOf(mode: str, reqId: int): int =
    if ((mode == "partitioned_ordered" or mode == "partitioned_unordered") and reqId == 2) 2 else 1

  pure def isPartitioned(mode: str): bool =
    mode == "partitioned_ordered" or mode == "partitioned_unordered"

  // MapAsyncPartitioned.scala:247-280,310-311 — partition permit is held until element is emitted/removed
  pure def holdsPartition(st: str): bool =
    st != "empty" and st != "queued"

  pure def headEligible(mode: str, myId: int, otherState: str, otherId: int): bool =
    otherState == "empty" or myId < otherId or
    (mode == "partitioned_unordered" and partOf(mode, myId) != partOf(mode, otherId))

  pure def emittedOccurrences(id: int, e1: int, e2: int, e3: int): int =
    (if (e1 == id) 1 else 0) + (if (e2 == id) 1 else 0) + (if (e3 == id) 1 else 0)

  action initWith(p: int, mode: str, sup: str): bool = all {
    parallelism' = p,
    orderingMode' = mode,
    supervisionMode' = sup,
    streamState' = "running",
    upstreamClosed' = false,
    watchStageActive' = true,
    lastErrorKind' = "none",
    targetActorAlive' = true,
    nextReqId' = 1,
    s1State' = "empty",
    s1Id' = 0,
    s2State' = "empty",
    s2Id' = 0,
    comp1' = 0,
    comp2' = 0,
    comp3' = 0,
    emittedCount' = 0,
    emittedAtTerminal' = -1,
    firstEmittedId' = 0,
    firstEmittedCtx' = 0,
    secondEmittedId' = 0,
    secondEmittedCtx' = 0,
    thirdEmittedId' = 0,
    thirdEmittedCtx' = 0,
    termE1' = -1,
    termE2' = -1,
    termE3' = -1,
    lastPart1EmittedId' = 0,
    part1OrderBroken' = false,
    droppedInFlightOnCancelOrStop' = 0,
    callbackDepth' = 0,
    pendingReentrantReplies' = 0,
  }

  action init: bool = {
    nondet p = Set(1, 2).oneOf()
    nondet mode = Set("actor_flow", "partitioned_ordered", "partitioned_unordered").oneOf()
    nondet sup = Set("stop", "resume").oneOf()
    initWith(p, mode, sup)
  }

  // Dispatch next request into slot 1; in partitioned modes, queues if same partition is already in_flight
  action dispatchSlot1: bool = all {
    streamState == "running",
    not(upstreamClosed),
    targetActorAlive,
    callbackDepth == 0,
    s1State == "empty",
    nextReqId <= 3,
    countActive(s1State, s2State) < parallelism,
    parallelism' = parallelism,
    orderingMode' = orderingMode,
    supervisionMode' = supervisionMode,
    streamState' = streamState,
    upstreamClosed' = upstreamClosed,
    watchStageActive' = watchStageActive,
    lastErrorKind' = lastErrorKind,
    targetActorAlive' = targetActorAlive,
    nextReqId' = nextReqId + 1,
    s1State' = if (isPartitioned(orderingMode) and holdsPartition(s2State) and partOf(orderingMode, nextReqId) == partOf(orderingMode, s2Id)) "queued" else "in_flight",
    s1Id' = nextReqId,
    s2State' = s2State,
    s2Id' = s2Id,
    comp1' = comp1,
    comp2' = comp2,
    comp3' = comp3,
    emittedCount' = emittedCount,
    emittedAtTerminal' = emittedAtTerminal,
    firstEmittedId' = firstEmittedId,
    firstEmittedCtx' = firstEmittedCtx,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    thirdEmittedId' = thirdEmittedId,
    thirdEmittedCtx' = thirdEmittedCtx,
    termE1' = termE1,
    termE2' = termE2,
    termE3' = termE3,
    lastPart1EmittedId' = lastPart1EmittedId,
    part1OrderBroken' = part1OrderBroken,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    callbackDepth' = callbackDepth,
    pendingReentrantReplies' = pendingReentrantReplies,
  }

  // Dispatch next request into slot 2; in partitioned modes, queues if same partition is already in_flight
  action dispatchSlot2: bool = all {
    streamState == "running",
    not(upstreamClosed),
    targetActorAlive,
    callbackDepth == 0,
    s2State == "empty",
    nextReqId <= 3,
    countActive(s1State, s2State) < parallelism,
    parallelism' = parallelism,
    orderingMode' = orderingMode,
    supervisionMode' = supervisionMode,
    streamState' = streamState,
    upstreamClosed' = upstreamClosed,
    watchStageActive' = watchStageActive,
    lastErrorKind' = lastErrorKind,
    targetActorAlive' = targetActorAlive,
    nextReqId' = nextReqId + 1,
    s1State' = s1State,
    s1Id' = s1Id,
    s2State' = if (isPartitioned(orderingMode) and holdsPartition(s1State) and partOf(orderingMode, nextReqId) == partOf(orderingMode, s1Id)) "queued" else "in_flight",
    s2Id' = nextReqId,
    comp1' = comp1,
    comp2' = comp2,
    comp3' = comp3,
    emittedCount' = emittedCount,
    emittedAtTerminal' = emittedAtTerminal,
    firstEmittedId' = firstEmittedId,
    firstEmittedCtx' = firstEmittedCtx,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    thirdEmittedId' = thirdEmittedId,
    thirdEmittedCtx' = thirdEmittedCtx,
    termE1' = termE1,
    termE2' = termE2,
    termE3' = termE3,
    lastPart1EmittedId' = lastPart1EmittedId,
    part1OrderBroken' = part1OrderBroken,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    callbackDepth' = callbackDepth,
    pendingReentrantReplies' = pendingReentrantReplies,
  }

  // Start queued slot 1 once no other slot in the same partition holds the partition permit
  action startQueuedSlot1: bool = all {
    streamState == "running",
    callbackDepth == 0,
    s1State == "queued",
    not(holdsPartition(s2State) and partOf(orderingMode, s1Id) == partOf(orderingMode, s2Id)),
    parallelism' = parallelism,
    orderingMode' = orderingMode,
    supervisionMode' = supervisionMode,
    streamState' = streamState,
    upstreamClosed' = upstreamClosed,
    watchStageActive' = watchStageActive,
    lastErrorKind' = lastErrorKind,
    targetActorAlive' = targetActorAlive,
    nextReqId' = nextReqId,
    s1State' = "in_flight",
    s1Id' = s1Id,
    s2State' = s2State,
    s2Id' = s2Id,
    comp1' = comp1,
    comp2' = comp2,
    comp3' = comp3,
    emittedCount' = emittedCount,
    emittedAtTerminal' = emittedAtTerminal,
    firstEmittedId' = firstEmittedId,
    firstEmittedCtx' = firstEmittedCtx,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    thirdEmittedId' = thirdEmittedId,
    thirdEmittedCtx' = thirdEmittedCtx,
    termE1' = termE1,
    termE2' = termE2,
    termE3' = termE3,
    lastPart1EmittedId' = lastPart1EmittedId,
    part1OrderBroken' = part1OrderBroken,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    callbackDepth' = callbackDepth,
    pendingReentrantReplies' = pendingReentrantReplies,
  }

  // Start queued slot 2 once no other slot in the same partition holds the partition permit
  action startQueuedSlot2: bool = all {
    streamState == "running",
    callbackDepth == 0,
    s2State == "queued",
    not(holdsPartition(s1State) and partOf(orderingMode, s2Id) == partOf(orderingMode, s1Id)),
    parallelism' = parallelism,
    orderingMode' = orderingMode,
    supervisionMode' = supervisionMode,
    streamState' = streamState,
    upstreamClosed' = upstreamClosed,
    watchStageActive' = watchStageActive,
    lastErrorKind' = lastErrorKind,
    targetActorAlive' = targetActorAlive,
    nextReqId' = nextReqId,
    s1State' = s1State,
    s1Id' = s1Id,
    s2State' = "in_flight",
    s2Id' = s2Id,
    comp1' = comp1,
    comp2' = comp2,
    comp3' = comp3,
    emittedCount' = emittedCount,
    emittedAtTerminal' = emittedAtTerminal,
    firstEmittedId' = firstEmittedId,
    firstEmittedCtx' = firstEmittedCtx,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    thirdEmittedId' = thirdEmittedId,
    thirdEmittedCtx' = thirdEmittedCtx,
    termE1' = termE1,
    termE2' = termE2,
    termE3' = termE3,
    lastPart1EmittedId' = lastPart1EmittedId,
    part1OrderBroken' = part1OrderBroken,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    callbackDepth' = callbackDepth,
    pendingReentrantReplies' = pendingReentrantReplies,
  }

  // ReqId-tagged reply for slot 1 entering callback (callbackDepth 0 -> 1)
  action enterReplyCallbackSlot1(reqId: int): bool = all {
    streamState == "running",
    s1State == "in_flight",
    s1Id == reqId,
    callbackDepth == 0,
    parallelism' = parallelism,
    orderingMode' = orderingMode,
    supervisionMode' = supervisionMode,
    streamState' = streamState,
    upstreamClosed' = upstreamClosed,
    watchStageActive' = watchStageActive,
    lastErrorKind' = lastErrorKind,
    targetActorAlive' = targetActorAlive,
    nextReqId' = nextReqId,
    s1State' = "replied",
    s1Id' = s1Id,
    s2State' = s2State,
    s2Id' = s2Id,
    comp1' = comp1,
    comp2' = comp2,
    comp3' = comp3,
    emittedCount' = emittedCount,
    emittedAtTerminal' = emittedAtTerminal,
    firstEmittedId' = firstEmittedId,
    firstEmittedCtx' = firstEmittedCtx,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    thirdEmittedId' = thirdEmittedId,
    thirdEmittedCtx' = thirdEmittedCtx,
    termE1' = termE1,
    termE2' = termE2,
    termE3' = termE3,
    lastPart1EmittedId' = lastPart1EmittedId,
    part1OrderBroken' = part1OrderBroken,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    callbackDepth' = 1,
    pendingReentrantReplies' = pendingReentrantReplies,
  }

  // ReqId-tagged reply for slot 2 (without entering callback or while idle)
  action replySlot2(reqId: int): bool = all {
    streamState == "running",
    s2State == "in_flight",
    s2Id == reqId,
    callbackDepth == 0,
    parallelism' = parallelism,
    orderingMode' = orderingMode,
    supervisionMode' = supervisionMode,
    streamState' = streamState,
    upstreamClosed' = upstreamClosed,
    watchStageActive' = watchStageActive,
    lastErrorKind' = lastErrorKind,
    targetActorAlive' = targetActorAlive,
    nextReqId' = nextReqId,
    s1State' = s1State,
    s1Id' = s1Id,
    s2State' = "replied",
    s2Id' = s2Id,
    comp1' = comp1,
    comp2' = comp2,
    comp3' = comp3,
    emittedCount' = emittedCount,
    emittedAtTerminal' = emittedAtTerminal,
    firstEmittedId' = firstEmittedId,
    firstEmittedCtx' = firstEmittedCtx,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    thirdEmittedId' = thirdEmittedId,
    thirdEmittedCtx' = thirdEmittedCtx,
    termE1' = termE1,
    termE2' = termE2,
    termE3' = termE3,
    lastPart1EmittedId' = lastPart1EmittedId,
    part1OrderBroken' = part1OrderBroken,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    callbackDepth' = callbackDepth,
    pendingReentrantReplies' = pendingReentrantReplies,
  }

  // ReqId-tagged re-entrant reply for slot 2 while callbackDepth == 1 is deferred
  action deferReentrantReplySlot2(reqId: int): bool = all {
    streamState == "running",
    callbackDepth == 1,
    s2State == "in_flight",
    s2Id == reqId,
    pendingReentrantReplies == 0,
    parallelism' = parallelism,
    orderingMode' = orderingMode,
    supervisionMode' = supervisionMode,
    streamState' = streamState,
    upstreamClosed' = upstreamClosed,
    watchStageActive' = watchStageActive,
    lastErrorKind' = lastErrorKind,
    targetActorAlive' = targetActorAlive,
    nextReqId' = nextReqId,
    s1State' = s1State,
    s1Id' = s1Id,
    s2State' = "replied",
    s2Id' = s2Id,
    comp1' = comp1,
    comp2' = comp2,
    comp3' = comp3,
    emittedCount' = emittedCount,
    emittedAtTerminal' = emittedAtTerminal,
    firstEmittedId' = firstEmittedId,
    firstEmittedCtx' = firstEmittedCtx,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    thirdEmittedId' = thirdEmittedId,
    thirdEmittedCtx' = thirdEmittedCtx,
    termE1' = termE1,
    termE2' = termE2,
    termE3' = termE3,
    lastPart1EmittedId' = lastPart1EmittedId,
    part1OrderBroken' = part1OrderBroken,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    callbackDepth' = 1,
    pendingReentrantReplies' = 1,
  }

  // Exit callback decoupled from emission (prevents deadlock when waiting for head order)
  action exitReplyCallback: bool = all {
    streamState == "running",
    callbackDepth == 1,
    parallelism' = parallelism,
    orderingMode' = orderingMode,
    supervisionMode' = supervisionMode,
    streamState' = streamState,
    upstreamClosed' = upstreamClosed,
    watchStageActive' = watchStageActive,
    lastErrorKind' = lastErrorKind,
    targetActorAlive' = targetActorAlive,
    nextReqId' = nextReqId,
    s1State' = s1State,
    s1Id' = s1Id,
    s2State' = s2State,
    s2Id' = s2Id,
    comp1' = comp1,
    comp2' = comp2,
    comp3' = comp3,
    emittedCount' = emittedCount,
    emittedAtTerminal' = emittedAtTerminal,
    firstEmittedId' = firstEmittedId,
    firstEmittedCtx' = firstEmittedCtx,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    thirdEmittedId' = thirdEmittedId,
    thirdEmittedCtx' = thirdEmittedCtx,
    termE1' = termE1,
    termE2' = termE2,
    termE3' = termE3,
    lastPart1EmittedId' = lastPart1EmittedId,
    part1OrderBroken' = part1OrderBroken,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    callbackDepth' = 0,
    pendingReentrantReplies' = 0,
  }

  // Stale reply whose reqId matches neither active slot is ignored while running or terminal
  action ignoreStaleReply(reqId: int): bool = all {
    reqId >= 1 and reqId <= 3,
    not(s1State == "in_flight" and s1Id == reqId),
    not(s2State == "in_flight" and s2Id == reqId),
    parallelism' = parallelism,
    orderingMode' = orderingMode,
    supervisionMode' = supervisionMode,
    streamState' = streamState,
    upstreamClosed' = upstreamClosed,
    watchStageActive' = watchStageActive,
    lastErrorKind' = lastErrorKind,
    targetActorAlive' = targetActorAlive,
    nextReqId' = nextReqId,
    s1State' = s1State,
    s1Id' = s1Id,
    s2State' = s2State,
    s2Id' = s2Id,
    comp1' = comp1,
    comp2' = comp2,
    comp3' = comp3,
    emittedCount' = emittedCount,
    emittedAtTerminal' = emittedAtTerminal,
    firstEmittedId' = firstEmittedId,
    firstEmittedCtx' = firstEmittedCtx,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    thirdEmittedId' = thirdEmittedId,
    thirdEmittedCtx' = thirdEmittedCtx,
    termE1' = termE1,
    termE2' = termE2,
    termE3' = termE3,
    lastPart1EmittedId' = lastPart1EmittedId,
    part1OrderBroken' = part1OrderBroken,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    callbackDepth' = callbackDepth,
    pendingReentrantReplies' = pendingReentrantReplies,
  }

  // Emit slot 1 when head-eligible, freeing slot 1
  action emitSlot1: bool = all {
    streamState == "running",
    callbackDepth == 0,
    s1State == "replied",
    headEligible(orderingMode, s1Id, s2State, s2Id),
    parallelism' = parallelism,
    orderingMode' = orderingMode,
    supervisionMode' = supervisionMode,
    streamState' = streamState,
    upstreamClosed' = upstreamClosed,
    watchStageActive' = watchStageActive,
    lastErrorKind' = lastErrorKind,
    targetActorAlive' = targetActorAlive,
    nextReqId' = nextReqId,
    s1State' = "empty",
    s1Id' = 0,
    s2State' = s2State,
    s2Id' = s2Id,
    comp1' = if (s1Id == 1) comp1 + 1 else comp1,
    comp2' = if (s1Id == 2) comp2 + 1 else comp2,
    comp3' = if (s1Id == 3) comp3 + 1 else comp3,
    emittedCount' = emittedCount + 1,
    emittedAtTerminal' = emittedAtTerminal,
    firstEmittedId' = if (emittedCount == 0) s1Id else firstEmittedId,
    firstEmittedCtx' = if (emittedCount == 0) s1Id else firstEmittedCtx,
    secondEmittedId' = if (emittedCount == 1) s1Id else secondEmittedId,
    secondEmittedCtx' = if (emittedCount == 1) s1Id else secondEmittedCtx,
    thirdEmittedId' = if (emittedCount == 2) s1Id else thirdEmittedId,
    thirdEmittedCtx' = if (emittedCount == 2) s1Id else thirdEmittedCtx,
    termE1' = termE1,
    termE2' = termE2,
    termE3' = termE3,
    lastPart1EmittedId' = if (partOf(orderingMode, s1Id) == 1) s1Id else lastPart1EmittedId,
    part1OrderBroken' = if (part1OrderBroken or (partOf(orderingMode, s1Id) == 1 and s1Id < lastPart1EmittedId)) true else false,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    callbackDepth' = 0,
    pendingReentrantReplies' = 0,
  }

  // Emit slot 2 when head-eligible, freeing slot 2
  action emitSlot2: bool = all {
    streamState == "running",
    callbackDepth == 0,
    s2State == "replied",
    headEligible(orderingMode, s2Id, s1State, s1Id),
    parallelism' = parallelism,
    orderingMode' = orderingMode,
    supervisionMode' = supervisionMode,
    streamState' = streamState,
    upstreamClosed' = upstreamClosed,
    watchStageActive' = watchStageActive,
    lastErrorKind' = lastErrorKind,
    targetActorAlive' = targetActorAlive,
    nextReqId' = nextReqId,
    s1State' = s1State,
    s1Id' = s1Id,
    s2State' = "empty",
    s2Id' = 0,
    comp1' = if (s2Id == 1) comp1 + 1 else comp1,
    comp2' = if (s2Id == 2) comp2 + 1 else comp2,
    comp3' = if (s2Id == 3) comp3 + 1 else comp3,
    emittedCount' = emittedCount + 1,
    emittedAtTerminal' = emittedAtTerminal,
    firstEmittedId' = if (emittedCount == 0) s2Id else firstEmittedId,
    firstEmittedCtx' = if (emittedCount == 0) s2Id else firstEmittedCtx,
    secondEmittedId' = if (emittedCount == 1) s2Id else secondEmittedId,
    secondEmittedCtx' = if (emittedCount == 1) s2Id else secondEmittedCtx,
    thirdEmittedId' = if (emittedCount == 2) s2Id else thirdEmittedId,
    thirdEmittedCtx' = if (emittedCount == 2) s2Id else thirdEmittedCtx,
    termE1' = termE1,
    termE2' = termE2,
    termE3' = termE3,
    lastPart1EmittedId' = if (partOf(orderingMode, s2Id) == 1) s2Id else lastPart1EmittedId,
    part1OrderBroken' = if (part1OrderBroken or (partOf(orderingMode, s2Id) == 1 and s2Id < lastPart1EmittedId)) true else false,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    callbackDepth' = 0,
    pendingReentrantReplies' = 0,
  }

  // ActorFlow.scala:162-164 — StatusReply.Error completes mapAsync Future as value; supervised at head in downstream map
  action receiveStatusErrorSlot1: bool = all {
    streamState == "running",
    s1State == "in_flight",
    callbackDepth == 0,
    parallelism' = parallelism,
    orderingMode' = orderingMode,
    supervisionMode' = supervisionMode,
    streamState' = streamState,
    upstreamClosed' = upstreamClosed,
    watchStageActive' = watchStageActive,
    lastErrorKind' = lastErrorKind,
    targetActorAlive' = targetActorAlive,
    nextReqId' = nextReqId,
    s1State' = "replied_status_error",
    s1Id' = s1Id,
    s2State' = s2State,
    s2Id' = s2Id,
    comp1' = comp1,
    comp2' = comp2,
    comp3' = comp3,
    emittedCount' = emittedCount,
    emittedAtTerminal' = emittedAtTerminal,
    firstEmittedId' = firstEmittedId,
    firstEmittedCtx' = firstEmittedCtx,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    thirdEmittedId' = thirdEmittedId,
    thirdEmittedCtx' = thirdEmittedCtx,
    termE1' = termE1,
    termE2' = termE2,
    termE3' = termE3,
    lastPart1EmittedId' = lastPart1EmittedId,
    part1OrderBroken' = part1OrderBroken,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    callbackDepth' = 0,
    pendingReentrantReplies' = 0,
  }

  action receiveStatusErrorSlot2: bool = all {
    streamState == "running",
    s2State == "in_flight",
    callbackDepth == 0,
    parallelism' = parallelism,
    orderingMode' = orderingMode,
    supervisionMode' = supervisionMode,
    streamState' = streamState,
    upstreamClosed' = upstreamClosed,
    watchStageActive' = watchStageActive,
    lastErrorKind' = lastErrorKind,
    targetActorAlive' = targetActorAlive,
    nextReqId' = nextReqId,
    s1State' = s1State,
    s1Id' = s1Id,
    s2State' = "replied_status_error",
    s2Id' = s2Id,
    comp1' = comp1,
    comp2' = comp2,
    comp3' = comp3,
    emittedCount' = emittedCount,
    emittedAtTerminal' = emittedAtTerminal,
    firstEmittedId' = firstEmittedId,
    firstEmittedCtx' = firstEmittedCtx,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    thirdEmittedId' = thirdEmittedId,
    thirdEmittedCtx' = thirdEmittedCtx,
    termE1' = termE1,
    termE2' = termE2,
    termE3' = termE3,
    lastPart1EmittedId' = lastPart1EmittedId,
    part1OrderBroken' = part1OrderBroken,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    callbackDepth' = 0,
    pendingReentrantReplies' = 0,
  }

  // Supervise StatusReply.Error when slot 1 reaches head
  action superviseHeadStatusErrorSlot1: bool = all {
    streamState == "running",
    s1State == "replied_status_error",
    callbackDepth == 0,
    headEligible(orderingMode, s1Id, s2State, s2Id),
    parallelism' = parallelism,
    orderingMode' = orderingMode,
    supervisionMode' = supervisionMode,
    streamState' = if (supervisionMode == "resume") "running" else "failed_status_error",
    upstreamClosed' = upstreamClosed,
    watchStageActive' = if (supervisionMode == "resume") watchStageActive else false,
    lastErrorKind' = "StatusReplyError",
    targetActorAlive' = targetActorAlive,
    nextReqId' = nextReqId,
    s1State' = "empty",
    s1Id' = 0,
    s2State' = if (supervisionMode == "resume") s2State else "empty",
    s2Id' = if (supervisionMode == "resume") s2Id else 0,
    comp1' = comp1,
    comp2' = comp2,
    comp3' = comp3,
    emittedCount' = emittedCount,
    emittedAtTerminal' = if (supervisionMode == "resume") emittedAtTerminal else emittedCount,
    firstEmittedId' = firstEmittedId,
    firstEmittedCtx' = firstEmittedCtx,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    thirdEmittedId' = thirdEmittedId,
    thirdEmittedCtx' = thirdEmittedCtx,
    termE1' = if (supervisionMode == "resume") termE1 else firstEmittedId,
    termE2' = if (supervisionMode == "resume") termE2 else secondEmittedId,
    termE3' = if (supervisionMode == "resume") termE3 else thirdEmittedId,
    lastPart1EmittedId' = lastPart1EmittedId,
    part1OrderBroken' = part1OrderBroken,
    droppedInFlightOnCancelOrStop' = if (supervisionMode == "resume") droppedInFlightOnCancelOrStop else droppedInFlightOnCancelOrStop + countActive(s1State, s2State),
    callbackDepth' = 0,
    pendingReentrantReplies' = 0,
  }

  // Supervise StatusReply.Error when slot 2 reaches head
  action superviseHeadStatusErrorSlot2: bool = all {
    streamState == "running",
    s2State == "replied_status_error",
    callbackDepth == 0,
    headEligible(orderingMode, s2Id, s1State, s1Id),
    parallelism' = parallelism,
    orderingMode' = orderingMode,
    supervisionMode' = supervisionMode,
    streamState' = if (supervisionMode == "resume") "running" else "failed_status_error",
    upstreamClosed' = upstreamClosed,
    watchStageActive' = if (supervisionMode == "resume") watchStageActive else false,
    lastErrorKind' = "StatusReplyError",
    targetActorAlive' = targetActorAlive,
    nextReqId' = nextReqId,
    s1State' = if (supervisionMode == "resume") s1State else "empty",
    s1Id' = if (supervisionMode == "resume") s1Id else 0,
    s2State' = "empty",
    s2Id' = 0,
    comp1' = comp1,
    comp2' = comp2,
    comp3' = comp3,
    emittedCount' = emittedCount,
    emittedAtTerminal' = if (supervisionMode == "resume") emittedAtTerminal else emittedCount,
    firstEmittedId' = firstEmittedId,
    firstEmittedCtx' = firstEmittedCtx,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    thirdEmittedId' = thirdEmittedId,
    thirdEmittedCtx' = thirdEmittedCtx,
    termE1' = if (supervisionMode == "resume") termE1 else firstEmittedId,
    termE2' = if (supervisionMode == "resume") termE2 else secondEmittedId,
    termE3' = if (supervisionMode == "resume") termE3 else thirdEmittedId,
    lastPart1EmittedId' = lastPart1EmittedId,
    part1OrderBroken' = part1OrderBroken,
    droppedInFlightOnCancelOrStop' = if (supervisionMode == "resume") droppedInFlightOnCancelOrStop else droppedInFlightOnCancelOrStop + countActive(s1State, s2State),
    callbackDepth' = 0,
    pendingReentrantReplies' = 0,
  }

  // Timeout on slot 1: Stop fails immediately; Resume holds slot as "timed_out_resume" until head
  action slot1TimeoutFailure: bool = all {
    streamState == "running",
    s1State == "in_flight",
    callbackDepth == 0,
    parallelism' = parallelism,
    orderingMode' = orderingMode,
    supervisionMode' = supervisionMode,
    streamState' = if (supervisionMode == "resume") "running" else "failed_timeout",
    upstreamClosed' = upstreamClosed,
    watchStageActive' = if (supervisionMode == "resume") watchStageActive else false,
    lastErrorKind' = "TimeoutException",
    targetActorAlive' = targetActorAlive,
    nextReqId' = nextReqId,
    s1State' = if (supervisionMode == "resume") "timed_out_resume" else "empty",
    s1Id' = if (supervisionMode == "resume") s1Id else 0,
    s2State' = if (supervisionMode == "resume") s2State else "empty",
    s2Id' = if (supervisionMode == "resume") s2Id else 0,
    comp1' = comp1,
    comp2' = comp2,
    comp3' = comp3,
    emittedCount' = emittedCount,
    emittedAtTerminal' = if (supervisionMode == "resume") emittedAtTerminal else emittedCount,
    firstEmittedId' = firstEmittedId,
    firstEmittedCtx' = firstEmittedCtx,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    thirdEmittedId' = thirdEmittedId,
    thirdEmittedCtx' = thirdEmittedCtx,
    termE1' = if (supervisionMode == "resume") termE1 else firstEmittedId,
    termE2' = if (supervisionMode == "resume") termE2 else secondEmittedId,
    termE3' = if (supervisionMode == "resume") termE3 else thirdEmittedId,
    lastPart1EmittedId' = lastPart1EmittedId,
    part1OrderBroken' = part1OrderBroken,
    droppedInFlightOnCancelOrStop' = if (supervisionMode == "resume") droppedInFlightOnCancelOrStop else droppedInFlightOnCancelOrStop + countActive(s1State, s2State),
    callbackDepth' = 0,
    pendingReentrantReplies' = 0,
  }

  // Timeout on slot 2: Stop fails immediately; Resume holds slot as "timed_out_resume" until head
  action slot2TimeoutFailure: bool = all {
    streamState == "running",
    s2State == "in_flight",
    callbackDepth == 0,
    parallelism' = parallelism,
    orderingMode' = orderingMode,
    supervisionMode' = supervisionMode,
    streamState' = if (supervisionMode == "resume") "running" else "failed_timeout",
    upstreamClosed' = upstreamClosed,
    watchStageActive' = if (supervisionMode == "resume") watchStageActive else false,
    lastErrorKind' = "TimeoutException",
    targetActorAlive' = targetActorAlive,
    nextReqId' = nextReqId,
    s1State' = if (supervisionMode == "resume") s1State else "empty",
    s1Id' = if (supervisionMode == "resume") s1Id else 0,
    s2State' = if (supervisionMode == "resume") "timed_out_resume" else "empty",
    s2Id' = if (supervisionMode == "resume") s2Id else 0,
    comp1' = comp1,
    comp2' = comp2,
    comp3' = comp3,
    emittedCount' = emittedCount,
    emittedAtTerminal' = if (supervisionMode == "resume") emittedAtTerminal else emittedCount,
    firstEmittedId' = firstEmittedId,
    firstEmittedCtx' = firstEmittedCtx,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    thirdEmittedId' = thirdEmittedId,
    thirdEmittedCtx' = thirdEmittedCtx,
    termE1' = if (supervisionMode == "resume") termE1 else firstEmittedId,
    termE2' = if (supervisionMode == "resume") termE2 else secondEmittedId,
    termE3' = if (supervisionMode == "resume") termE3 else thirdEmittedId,
    lastPart1EmittedId' = lastPart1EmittedId,
    part1OrderBroken' = part1OrderBroken,
    droppedInFlightOnCancelOrStop' = if (supervisionMode == "resume") droppedInFlightOnCancelOrStop else droppedInFlightOnCancelOrStop + countActive(s1State, s2State),
    callbackDepth' = 0,
    pendingReentrantReplies' = 0,
  }

  // Drain "timed_out_resume" slot 1 only when head-eligible, freeing buffer capacity
  action drainHeadTimedOutSlot1: bool = all {
    streamState == "running",
    s1State == "timed_out_resume",
    callbackDepth == 0,
    headEligible(orderingMode, s1Id, s2State, s2Id),
    parallelism' = parallelism,
    orderingMode' = orderingMode,
    supervisionMode' = supervisionMode,
    streamState' = streamState,
    upstreamClosed' = upstreamClosed,
    watchStageActive' = watchStageActive,
    lastErrorKind' = lastErrorKind,
    targetActorAlive' = targetActorAlive,
    nextReqId' = nextReqId,
    s1State' = "empty",
    s1Id' = 0,
    s2State' = s2State,
    s2Id' = s2Id,
    comp1' = comp1,
    comp2' = comp2,
    comp3' = comp3,
    emittedCount' = emittedCount,
    emittedAtTerminal' = emittedAtTerminal,
    firstEmittedId' = firstEmittedId,
    firstEmittedCtx' = firstEmittedCtx,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    thirdEmittedId' = thirdEmittedId,
    thirdEmittedCtx' = thirdEmittedCtx,
    termE1' = termE1,
    termE2' = termE2,
    termE3' = termE3,
    lastPart1EmittedId' = lastPart1EmittedId,
    part1OrderBroken' = part1OrderBroken,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    callbackDepth' = 0,
    pendingReentrantReplies' = 0,
  }

  // Drain "timed_out_resume" slot 2 only when head-eligible, freeing buffer capacity
  action drainHeadTimedOutSlot2: bool = all {
    streamState == "running",
    s2State == "timed_out_resume",
    callbackDepth == 0,
    headEligible(orderingMode, s2Id, s1State, s1Id),
    parallelism' = parallelism,
    orderingMode' = orderingMode,
    supervisionMode' = supervisionMode,
    streamState' = streamState,
    upstreamClosed' = upstreamClosed,
    watchStageActive' = watchStageActive,
    lastErrorKind' = lastErrorKind,
    targetActorAlive' = targetActorAlive,
    nextReqId' = nextReqId,
    s1State' = s1State,
    s1Id' = s1Id,
    s2State' = "empty",
    s2Id' = 0,
    comp1' = comp1,
    comp2' = comp2,
    comp3' = comp3,
    emittedCount' = emittedCount,
    emittedAtTerminal' = emittedAtTerminal,
    firstEmittedId' = firstEmittedId,
    firstEmittedCtx' = firstEmittedCtx,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    thirdEmittedId' = thirdEmittedId,
    thirdEmittedCtx' = thirdEmittedCtx,
    termE1' = termE1,
    termE2' = termE2,
    termE3' = termE3,
    lastPart1EmittedId' = lastPart1EmittedId,
    part1OrderBroken' = part1OrderBroken,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    callbackDepth' = 0,
    pendingReentrantReplies' = 0,
  }

  // ActorFlow.scala:42,57-58 — watched target actor terminates.
  // If watchStageActive (before upstreamComplete), fails stream; if watch stage already ended, draining continues.
  action targetActorTerminates: bool = all {
    streamState == "running",
    targetActorAlive,
    parallelism' = parallelism,
    orderingMode' = orderingMode,
    supervisionMode' = supervisionMode,
    streamState' = if (watchStageActive) "failed_terminated" else streamState,
    upstreamClosed' = upstreamClosed,
    watchStageActive' = false,
    lastErrorKind' = if (watchStageActive) "WatchedActorTerminatedException" else lastErrorKind,
    targetActorAlive' = false,
    nextReqId' = nextReqId,
    s1State' = if (watchStageActive) "empty" else s1State,
    s1Id' = if (watchStageActive) 0 else s1Id,
    s2State' = if (watchStageActive) "empty" else s2State,
    s2Id' = if (watchStageActive) 0 else s2Id,
    comp1' = comp1,
    comp2' = comp2,
    comp3' = comp3,
    emittedCount' = emittedCount,
    emittedAtTerminal' = if (watchStageActive) emittedCount else emittedAtTerminal,
    firstEmittedId' = firstEmittedId,
    firstEmittedCtx' = firstEmittedCtx,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    thirdEmittedId' = thirdEmittedId,
    thirdEmittedCtx' = thirdEmittedCtx,
    termE1' = if (watchStageActive) firstEmittedId else termE1,
    termE2' = if (watchStageActive) secondEmittedId else termE2,
    termE3' = if (watchStageActive) thirdEmittedId else termE3,
    lastPart1EmittedId' = lastPart1EmittedId,
    part1OrderBroken' = part1OrderBroken,
    droppedInFlightOnCancelOrStop' = if (watchStageActive) droppedInFlightOnCancelOrStop + countActive(s1State, s2State) else droppedInFlightOnCancelOrStop,
    callbackDepth' = if (watchStageActive) 0 else callbackDepth,
    pendingReentrantReplies' = if (watchStageActive) 0 else pendingReentrantReplies,
  }

  // ActorFlow.scala:42,93 — upstream completes: watch stage ends immediately; mapAsync drains remaining active asks
  action receiveUpstreamComplete: bool = all {
    streamState == "running",
    not(upstreamClosed),
    callbackDepth == 0,
    parallelism' = parallelism,
    orderingMode' = orderingMode,
    supervisionMode' = supervisionMode,
    streamState' = if (countActive(s1State, s2State) == 0) "completed" else "running",
    upstreamClosed' = true,
    watchStageActive' = false,
    lastErrorKind' = lastErrorKind,
    targetActorAlive' = targetActorAlive,
    nextReqId' = nextReqId,
    s1State' = s1State,
    s1Id' = s1Id,
    s2State' = s2State,
    s2Id' = s2Id,
    comp1' = comp1,
    comp2' = comp2,
    comp3' = comp3,
    emittedCount' = emittedCount,
    emittedAtTerminal' = if (countActive(s1State, s2State) == 0) emittedCount else emittedAtTerminal,
    firstEmittedId' = firstEmittedId,
    firstEmittedCtx' = firstEmittedCtx,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    thirdEmittedId' = thirdEmittedId,
    thirdEmittedCtx' = thirdEmittedCtx,
    termE1' = if (countActive(s1State, s2State) == 0) firstEmittedId else termE1,
    termE2' = if (countActive(s1State, s2State) == 0) secondEmittedId else termE2,
    termE3' = if (countActive(s1State, s2State) == 0) thirdEmittedId else termE3,
    lastPart1EmittedId' = lastPart1EmittedId,
    part1OrderBroken' = part1OrderBroken,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    callbackDepth' = 0,
    pendingReentrantReplies' = 0,
  }

  // Complete stream once upstreamClosed and all active asks have drained
  action completeAfterDrain: bool = all {
    streamState == "running",
    upstreamClosed,
    countActive(s1State, s2State) == 0,
    callbackDepth == 0,
    parallelism' = parallelism,
    orderingMode' = orderingMode,
    supervisionMode' = supervisionMode,
    streamState' = "completed",
    upstreamClosed' = true,
    watchStageActive' = false,
    lastErrorKind' = lastErrorKind,
    targetActorAlive' = targetActorAlive,
    nextReqId' = nextReqId,
    s1State' = s1State,
    s1Id' = s1Id,
    s2State' = s2State,
    s2Id' = s2Id,
    comp1' = comp1,
    comp2' = comp2,
    comp3' = comp3,
    emittedCount' = emittedCount,
    emittedAtTerminal' = emittedCount,
    firstEmittedId' = firstEmittedId,
    firstEmittedCtx' = firstEmittedCtx,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    thirdEmittedId' = thirdEmittedId,
    thirdEmittedCtx' = thirdEmittedCtx,
    termE1' = firstEmittedId,
    termE2' = secondEmittedId,
    termE3' = thirdEmittedId,
    lastPart1EmittedId' = lastPart1EmittedId,
    part1OrderBroken' = part1OrderBroken,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    callbackDepth' = 0,
    pendingReentrantReplies' = 0,
  }

  // Downstream cancel drops remaining active asks and freezes emitted record
  action downstreamCancel: bool = all {
    streamState == "running",
    parallelism' = parallelism,
    orderingMode' = orderingMode,
    supervisionMode' = supervisionMode,
    streamState' = "cancelled",
    upstreamClosed' = upstreamClosed,
    watchStageActive' = false,
    lastErrorKind' = lastErrorKind,
    targetActorAlive' = targetActorAlive,
    nextReqId' = nextReqId,
    s1State' = "empty",
    s1Id' = 0,
    s2State' = "empty",
    s2Id' = 0,
    comp1' = comp1,
    comp2' = comp2,
    comp3' = comp3,
    emittedCount' = emittedCount,
    emittedAtTerminal' = emittedCount,
    firstEmittedId' = firstEmittedId,
    firstEmittedCtx' = firstEmittedCtx,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    thirdEmittedId' = thirdEmittedId,
    thirdEmittedCtx' = thirdEmittedCtx,
    termE1' = firstEmittedId,
    termE2' = secondEmittedId,
    termE3' = thirdEmittedId,
    lastPart1EmittedId' = lastPart1EmittedId,
    part1OrderBroken' = part1OrderBroken,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop + countActive(s1State, s2State),
    callbackDepth' = 0,
    pendingReentrantReplies' = 0,
  }

  action idle: bool = all {
    parallelism' = parallelism,
    orderingMode' = orderingMode,
    supervisionMode' = supervisionMode,
    streamState' = streamState,
    upstreamClosed' = upstreamClosed,
    watchStageActive' = watchStageActive,
    lastErrorKind' = lastErrorKind,
    targetActorAlive' = targetActorAlive,
    nextReqId' = nextReqId,
    s1State' = s1State,
    s1Id' = s1Id,
    s2State' = s2State,
    s2Id' = s2Id,
    comp1' = comp1,
    comp2' = comp2,
    comp3' = comp3,
    emittedCount' = emittedCount,
    emittedAtTerminal' = emittedAtTerminal,
    firstEmittedId' = firstEmittedId,
    firstEmittedCtx' = firstEmittedCtx,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    thirdEmittedId' = thirdEmittedId,
    thirdEmittedCtx' = thirdEmittedCtx,
    termE1' = termE1,
    termE2' = termE2,
    termE3' = termE3,
    lastPart1EmittedId' = lastPart1EmittedId,
    part1OrderBroken' = part1OrderBroken,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    callbackDepth' = callbackDepth,
    pendingReentrantReplies' = pendingReentrantReplies,
  }

  action step: bool = {
    nondet rid = Set(1, 2, 3).oneOf()
    any {
      dispatchSlot1,
      dispatchSlot2,
      startQueuedSlot1,
      startQueuedSlot2,
      enterReplyCallbackSlot1(rid),
      replySlot2(rid),
      deferReentrantReplySlot2(rid),
      exitReplyCallback,
      ignoreStaleReply(rid),
      emitSlot1,
      emitSlot2,
      receiveStatusErrorSlot1,
      receiveStatusErrorSlot2,
      superviseHeadStatusErrorSlot1,
      superviseHeadStatusErrorSlot2,
      slot1TimeoutFailure,
      slot2TimeoutFailure,
      drainHeadTimedOutSlot1,
      drainHeadTimedOutSlot2,
      targetActorTerminates,
      receiveUpstreamComplete,
      completeAfterDrain,
      downstreamCancel,
      idle,
    }
  }

  // --- Invariants ---
  val parallelismPositive = parallelism >= 1
  val inFlightWithinParallelism =
    countActive(s1State, s2State) >= 0 and countActive(s1State, s2State) <= parallelism
  val partitionInFlightAtMostOne =
    (isPartitioned(orderingMode) and holdsPartition(s1State) and holdsPartition(s2State))
      implies (partOf(orderingMode, s1Id) != partOf(orderingMode, s2Id))
  val submissionAndPartitionOrderPreserved =
    not(part1OrderBroken) and
    (((orderingMode == "actor_flow" or orderingMode == "partitioned_ordered") and emittedCount >= 2)
      implies (firstEmittedId < secondEmittedId)) and
    (((orderingMode == "actor_flow" or orderingMode == "partitioned_ordered") and emittedCount >= 3)
      implies (secondEmittedId < thirdEmittedId))
  val emissionRecordsCompleteAndCtxPaired =
    (comp1 + comp2 + comp3 == emittedCount) and
    (emittedOccurrences(1, firstEmittedId, secondEmittedId, thirdEmittedId) == comp1) and
    (emittedOccurrences(2, firstEmittedId, secondEmittedId, thirdEmittedId) == comp2) and
    (emittedOccurrences(3, firstEmittedId, secondEmittedId, thirdEmittedId) == comp3) and
    ((emittedCount >= 1) implies (firstEmittedId != 0 and firstEmittedCtx == firstEmittedId)) and
    ((emittedCount >= 2) implies (secondEmittedId != 0 and secondEmittedCtx == secondEmittedId)) and
    ((emittedCount >= 3) implies (thirdEmittedId != 0 and thirdEmittedCtx == thirdEmittedId))
  val timeoutMappedToTimeoutException =
    (streamState == "failed_timeout") implies (lastErrorKind == "TimeoutException")
  val terminalStateHasNoInFlightOrEmission =
    (streamState != "running") implies (
      countActive(s1State, s2State) == 0 and
      emittedCount == emittedAtTerminal and
      firstEmittedId == termE1 and
      secondEmittedId == termE2 and
      thirdEmittedId == termE3
    )
  val terminatedActorStopsRunningStream =
    (not(targetActorAlive) and not(upstreamClosed)) implies
      (streamState != "running" and lastErrorKind == "WatchedActorTerminatedException")
  val noReentrantDoubleComplete =
    callbackDepth <= 1 and comp1 <= 1 and comp2 <= 1 and comp3 <= 1

  val invariant = and {
    parallelismPositive,
    inFlightWithinParallelism,
    partitionInFlightAtMostOne,
    submissionAndPartitionOrderPreserved,
    emissionRecordsCompleteAndCtxPaired,
    timeoutMappedToTimeoutException,
    terminalStateHasNoInFlightOrEmission,
    terminatedActorStopsRunningStream,
    noReentrantDoubleComplete,
  }

  // --- Negative-control bug actions ---
  action bugExceedParallelism: bool = all {
    streamState == "running",
    parallelism == 1,
    s1State == "in_flight",
    s2State == "empty",
    nextReqId <= 3,
    parallelism' = parallelism,
    orderingMode' = orderingMode,
    supervisionMode' = supervisionMode,
    streamState' = streamState,
    upstreamClosed' = upstreamClosed,
    watchStageActive' = watchStageActive,
    lastErrorKind' = lastErrorKind,
    targetActorAlive' = targetActorAlive,
    nextReqId' = nextReqId + 1,
    s1State' = s1State,
    s1Id' = s1Id,
    s2State' = "in_flight",
    s2Id' = nextReqId,
    comp1' = comp1,
    comp2' = comp2,
    comp3' = comp3,
    emittedCount' = emittedCount,
    emittedAtTerminal' = emittedAtTerminal,
    firstEmittedId' = firstEmittedId,
    firstEmittedCtx' = firstEmittedCtx,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    thirdEmittedId' = thirdEmittedId,
    thirdEmittedCtx' = thirdEmittedCtx,
    termE1' = termE1,
    termE2' = termE2,
    termE3' = termE3,
    lastPart1EmittedId' = lastPart1EmittedId,
    part1OrderBroken' = part1OrderBroken,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    callbackDepth' = callbackDepth,
    pendingReentrantReplies' = pendingReentrantReplies,
  }

  // Writes thirdEmittedId/Ctx after terminal while keeping 2 existing emissions & emittedCount unchanged
  action bugEmitAfterCancelOrStop: bool = all {
    streamState != "running",
    emittedCount == 2,
    parallelism' = parallelism,
    orderingMode' = orderingMode,
    supervisionMode' = supervisionMode,
    streamState' = streamState,
    upstreamClosed' = upstreamClosed,
    watchStageActive' = watchStageActive,
    lastErrorKind' = lastErrorKind,
    targetActorAlive' = targetActorAlive,
    nextReqId' = nextReqId,
    s1State' = s1State,
    s1Id' = s1Id,
    s2State' = s2State,
    s2Id' = s2Id,
    comp1' = comp1,
    comp2' = comp2,
    comp3' = comp3,
    emittedCount' = emittedCount,
    emittedAtTerminal' = emittedAtTerminal,
    firstEmittedId' = firstEmittedId,
    firstEmittedCtx' = firstEmittedCtx,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    thirdEmittedId' = 3,
    thirdEmittedCtx' = 3,
    termE1' = termE1,
    termE2' = termE2,
    termE3' = termE3,
    lastPart1EmittedId' = lastPart1EmittedId,
    part1OrderBroken' = part1OrderBroken,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    callbackDepth' = callbackDepth,
    pendingReentrantReplies' = pendingReentrantReplies,
  }

  action bugIgnoreTargetTermination: bool = all {
    streamState == "running",
    targetActorAlive,
    not(upstreamClosed),
    parallelism' = parallelism,
    orderingMode' = orderingMode,
    supervisionMode' = supervisionMode,
    streamState' = "running",
    upstreamClosed' = upstreamClosed,
    watchStageActive' = false,
    lastErrorKind' = "none",
    targetActorAlive' = false,
    nextReqId' = nextReqId,
    s1State' = s1State,
    s1Id' = s1Id,
    s2State' = s2State,
    s2Id' = s2Id,
    comp1' = comp1,
    comp2' = comp2,
    comp3' = comp3,
    emittedCount' = emittedCount,
    emittedAtTerminal' = emittedAtTerminal,
    firstEmittedId' = firstEmittedId,
    firstEmittedCtx' = firstEmittedCtx,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    thirdEmittedId' = thirdEmittedId,
    thirdEmittedCtx' = thirdEmittedCtx,
    termE1' = termE1,
    termE2' = termE2,
    termE3' = termE3,
    lastPart1EmittedId' = lastPart1EmittedId,
    part1OrderBroken' = part1OrderBroken,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    callbackDepth' = callbackDepth,
    pendingReentrantReplies' = pendingReentrantReplies,
  }

  action bugSwapContextOrPartitionOrder: bool = all {
    streamState == "running",
    s1State == "in_flight",
    s2State == "replied",
    parallelism' = parallelism,
    orderingMode' = orderingMode,
    supervisionMode' = supervisionMode,
    streamState' = streamState,
    upstreamClosed' = upstreamClosed,
    watchStageActive' = watchStageActive,
    lastErrorKind' = lastErrorKind,
    targetActorAlive' = targetActorAlive,
    nextReqId' = nextReqId,
    s1State' = s1State,
    s1Id' = s1Id,
    s2State' = "empty",
    s2Id' = 0,
    comp1' = comp1,
    comp2' = comp2 + 1,
    comp3' = comp3,
    emittedCount' = emittedCount + 1,
    emittedAtTerminal' = emittedAtTerminal,
    firstEmittedId' = 2,
    firstEmittedCtx' = 1,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    thirdEmittedId' = thirdEmittedId,
    thirdEmittedCtx' = thirdEmittedCtx,
    termE1' = termE1,
    termE2' = termE2,
    termE3' = termE3,
    lastPart1EmittedId' = 2,
    part1OrderBroken' = true,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    callbackDepth' = callbackDepth,
    pendingReentrantReplies' = pendingReentrantReplies,
  }

  action bugOmitFirstEmittedId: bool = all {
    streamState == "running",
    s1State == "replied",
    emittedCount == 0,
    parallelism' = parallelism,
    orderingMode' = orderingMode,
    supervisionMode' = supervisionMode,
    streamState' = streamState,
    upstreamClosed' = upstreamClosed,
    watchStageActive' = watchStageActive,
    lastErrorKind' = lastErrorKind,
    targetActorAlive' = targetActorAlive,
    nextReqId' = nextReqId,
    s1State' = "empty",
    s1Id' = 0,
    s2State' = s2State,
    s2Id' = s2Id,
    comp1' = comp1 + 1,
    comp2' = comp2,
    comp3' = comp3,
    emittedCount' = 1,
    emittedAtTerminal' = emittedAtTerminal,
    firstEmittedId' = 0,
    firstEmittedCtx' = 0,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    thirdEmittedId' = thirdEmittedId,
    thirdEmittedCtx' = thirdEmittedCtx,
    termE1' = termE1,
    termE2' = termE2,
    termE3' = termE3,
    lastPart1EmittedId' = lastPart1EmittedId,
    part1OrderBroken' = part1OrderBroken,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    callbackDepth' = 0,
    pendingReentrantReplies' = 0,
  }

  action bugReentrantDoubleComplete: bool = all {
    streamState == "running",
    comp1 == 1,
    parallelism' = parallelism,
    orderingMode' = orderingMode,
    supervisionMode' = supervisionMode,
    streamState' = streamState,
    upstreamClosed' = upstreamClosed,
    watchStageActive' = watchStageActive,
    lastErrorKind' = lastErrorKind,
    targetActorAlive' = targetActorAlive,
    nextReqId' = nextReqId,
    s1State' = s1State,
    s1Id' = s1Id,
    s2State' = s2State,
    s2Id' = s2Id,
    comp1' = comp1 + 1,
    comp2' = comp2,
    comp3' = comp3,
    emittedCount' = emittedCount + 1,
    emittedAtTerminal' = emittedAtTerminal,
    firstEmittedId' = firstEmittedId,
    firstEmittedCtx' = firstEmittedCtx,
    secondEmittedId' = secondEmittedId,
    secondEmittedCtx' = secondEmittedCtx,
    thirdEmittedId' = thirdEmittedId,
    thirdEmittedCtx' = thirdEmittedCtx,
    termE1' = termE1,
    termE2' = termE2,
    termE3' = termE3,
    lastPart1EmittedId' = lastPart1EmittedId,
    part1OrderBroken' = part1OrderBroken,
    droppedInFlightOnCancelOrStop' = droppedInFlightOnCancelOrStop,
    callbackDepth' = callbackDepth,
    pendingReentrantReplies' = pendingReentrantReplies,
  }

  action mutantStep: bool = any { step, bugExceedParallelism }

}

// The runs live apart from the model so that stream_typed_actor_flow_ordering.qnt can import
// the model without its runs.
module stream_typed_actor_flow {
  import stream_typed_actor_flow_model.*

  // --- Positive witness runs ---
  // Re-entry decoupled from emission, slot reuse for 3rd ask, upstreamComplete drain
  run askOrderedAndCompleteTest =
    initWith(2, "actor_flow", "stop")
      .then(dispatchSlot1)
      .then(dispatchSlot2)
      .then(enterReplyCallbackSlot1(1))
      .then(deferReentrantReplySlot2(2))
      .then(exitReplyCallback)
      .then(emitSlot1)
      .then(emitSlot2)
      .then(dispatchSlot1)
      .then(receiveUpstreamComplete)
      .then(enterReplyCallbackSlot1(3))
      .then(exitReplyCallback)
      .then(emitSlot1)
      .then(completeAfterDrain)
      .expect(and {
        invariant,
        streamState == "completed",
        emittedCount == 3,
        firstEmittedId == 1 and secondEmittedId == 2 and thirdEmittedId == 3,
        comp1 == 1 and comp2 == 1 and comp3 == 1,
      })

  // Slot 2 receives #1 first, slot 1 receives #2, callback on #2 exits without deadlock, emits #1 then #2
  run slot2FirstCallbackExitNoDeadlockTest =
    initWith(2, "actor_flow", "stop")
      .then(dispatchSlot2)
      .then(dispatchSlot1)
      .then(enterReplyCallbackSlot1(2))
      .then(deferReentrantReplySlot2(1))
      .then(exitReplyCallback)
      .then(emitSlot2)
      .then(emitSlot1)
      .then(receiveUpstreamComplete)
      .expect(and {
        invariant,
        streamState == "completed",
        firstEmittedId == 1 and secondEmittedId == 2,
      })

  // Single ask #1 emission records firstEmittedId == 1 and firstEmittedCtx == 1
  run askSingleEmissionRecordedTest =
    initWith(1, "actor_flow", "stop")
      .then(dispatchSlot1)
      .then(receiveUpstreamComplete)
      .then(enterReplyCallbackSlot1(1))
      .then(exitReplyCallback)
      .then(emitSlot1)
      .then(completeAfterDrain)
      .expect(and {
        invariant,
        streamState == "completed",
        emittedCount == 1,
        firstEmittedId == 1 and firstEmittedCtx == 1,
      })

  // MapAsyncPartitioned ordered: #2 (part 2) replies before #1 (part 1) but waits for #1
  run partitionedOrderedWaitsForHeadTest =
    initWith(2, "partitioned_ordered", "stop")
      .then(dispatchSlot1)
      .then(dispatchSlot2)
      .then(replySlot2(2))
      .then(enterReplyCallbackSlot1(1))
      .then(exitReplyCallback)
      .then(emitSlot1)
      .then(emitSlot2)
      .then(receiveUpstreamComplete)
      .expect(and {
        invariant,
        streamState == "completed",
        firstEmittedId == 1 and secondEmittedId == 2,
      })

  // MapAsyncPartitioned unordered: #2 (part 2) emits before #1 (part 1); #3 (part 1) queues until #1 finishes
  run partitionedUnorderedDifferentPartitionTest =
    initWith(2, "partitioned_unordered", "stop")
      .then(dispatchSlot1)
      .then(dispatchSlot2)
      .then(replySlot2(2))
      .then(emitSlot2)
      .then(dispatchSlot2)
      .then(enterReplyCallbackSlot1(1))
      .then(exitReplyCallback)
      .then(emitSlot1)
      .then(startQueuedSlot2)
      .then(replySlot2(3))
      .then(emitSlot2)
      .then(receiveUpstreamComplete)
      .expect(and {
        invariant,
        streamState == "completed",
        firstEmittedId == 2 and secondEmittedId == 1 and thirdEmittedId == 3,
      })

  // Resume timeout holds buffer until head; stale reply for timed-out #1 ignored after slot reuse
  run askResumeSupervisionContinuesTest =
    initWith(2, "actor_flow", "resume")
      .then(dispatchSlot1)
      .then(dispatchSlot2)
      .then(slot2TimeoutFailure)
      .then(enterReplyCallbackSlot1(1))
      .then(exitReplyCallback)
      .then(emitSlot1)
      .then(drainHeadTimedOutSlot2)
      .then(dispatchSlot2)
      .then(ignoreStaleReply(2))
      .then(replySlot2(3))
      .then(emitSlot2)
      .then(receiveUpstreamComplete)
      .expect(and {
        invariant,
        streamState == "completed",
        emittedCount == 2,
        firstEmittedId == 1 and secondEmittedId == 3,
      })

  // StatusReply.Error on #2 arrives before #1 replies: #1 emits first, then #2 fails stream at head
  run askStatusErrorAndTimeoutTest =
    initWith(2, "actor_flow", "stop")
      .then(dispatchSlot1)
      .then(dispatchSlot2)
      .then(receiveStatusErrorSlot2)
      .then(enterReplyCallbackSlot1(1))
      .then(exitReplyCallback)
      .then(emitSlot1)
      .then(superviseHeadStatusErrorSlot2)
      .then(ignoreStaleReply(2))
      .expect(and {
        invariant,
        streamState == "failed_status_error",
        lastErrorKind == "StatusReplyError",
        emittedCount == 1 and firstEmittedId == 1,
      })

  run askTimeoutFailsAndDropsInFlightTest =
    initWith(2, "actor_flow", "stop")
      .then(dispatchSlot1)
      .then(slot1TimeoutFailure)
      .then(ignoreStaleReply(1))
      .expect(and {
        invariant,
        streamState == "failed_timeout",
        lastErrorKind == "TimeoutException",
        droppedInFlightOnCancelOrStop == 1,
      })

  run askTargetTerminationAndCancelDropTest =
    initWith(2, "actor_flow", "stop")
      .then(dispatchSlot1)
      .then(targetActorTerminates)
      .then(ignoreStaleReply(1))
      .expect(and {
        invariant,
        streamState == "failed_terminated",
        lastErrorKind == "WatchedActorTerminatedException",
        not(targetActorAlive),
        droppedInFlightOnCancelOrStop == 1,
      })

  // Target actor terminates AFTER upstreamComplete: watch stage already ended, so draining completes normally
  run targetTerminationAfterUpstreamCompleteDrainsTest =
    initWith(2, "actor_flow", "stop")
      .then(dispatchSlot1)
      .then(receiveUpstreamComplete)
      .then(targetActorTerminates)
      .then(enterReplyCallbackSlot1(1))
      .then(exitReplyCallback)
      .then(emitSlot1)
      .then(completeAfterDrain)
      .expect(and {
        invariant,
        streamState == "completed",
        emittedCount == 1 and firstEmittedId == 1,
      })

  run askDownstreamCancelDropTest =
    initWith(2, "actor_flow", "stop")
      .then(dispatchSlot1)
      .then(downstreamCancel)
      .then(ignoreStaleReply(1))
      .expect(and {
        invariant,
        streamState == "cancelled",
        droppedInFlightOnCancelOrStop == 1,
      })

  // --- Negative-control runs ---
  run bugExceedParallelismTest =
    initWith(1, "actor_flow", "stop")
      .then(dispatchSlot1)
      .then(bugExceedParallelism)
      .expect(not(inFlightWithinParallelism) and not(invariant))

  run bugEmitAfterCancelOrStopTest =
    initWith(2, "actor_flow", "stop")
      .then(dispatchSlot1)
      .then(dispatchSlot2)
      .then(enterReplyCallbackSlot1(1))
      .then(exitReplyCallback)
      .then(emitSlot1)
      .then(replySlot2(2))
      .then(emitSlot2)
      .then(downstreamCancel)
      .then(bugEmitAfterCancelOrStop)
      .expect(not(terminalStateHasNoInFlightOrEmission) and not(invariant))

  run bugIgnoreTargetTerminationTest =
    initWith(2, "actor_flow", "stop")
      .then(bugIgnoreTargetTermination)
      .expect(not(terminatedActorStopsRunningStream) and not(invariant))

  run bugSwapContextOrPartitionOrderTest =
    initWith(2, "actor_flow", "stop")
      .then(dispatchSlot1)
      .then(dispatchSlot2)
      .then(replySlot2(2))
      .then(bugSwapContextOrPartitionOrder)
      .expect(not(submissionAndPartitionOrderPreserved) and not(emissionRecordsCompleteAndCtxPaired) and not(invariant))

  run bugOmitFirstEmittedIdTest =
    initWith(1, "actor_flow", "stop")
      .then(dispatchSlot1)
      .then(enterReplyCallbackSlot1(1))
      .then(bugOmitFirstEmittedId)
      .expect(not(emissionRecordsCompleteAndCtxPaired) and not(invariant))

  run bugReentrantDoubleCompleteTest =
    initWith(2, "actor_flow", "stop")
      .then(dispatchSlot1)
      .then(enterReplyCallbackSlot1(1))
      .then(exitReplyCallback)
      .then(emitSlot1)
      .then(bugReentrantDoubleComplete)
      .expect(not(noReentrantDoubleComplete) and not(invariant))
}
