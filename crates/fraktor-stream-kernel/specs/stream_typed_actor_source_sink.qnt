// SPDX-License-Identifier: Apache-2.0
// Clean-room Quint specification of stream-typed ActorSource and ActorSink
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream-typed/src/main/scala/org/apache/pekko/stream/typed/scaladsl/ActorSource.scala:24-108
//   - stream-typed/src/main/scala/org/apache/pekko/stream/typed/scaladsl/ActorSink.scala:24-114
//   - stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefBackpressureSinkStage.scala
//   - stream-typed/src/test/scala/org/apache/pekko/stream/typed/scaladsl/ActorSourceSinkSpec.scala:36-177
//
// Includes Rust-specific abnormal transition perspectives (2026-12-10):
//   1) In-flight / deferred ack wait + buffered element & deferred completion in ActorSink backpressure
//   2) Unexecuted Drop after enqueue (downstream cancel / immediate completion [backpressure only] / target actor stop)
//   3) Re-entrant synchronous ack callback during message send
module stream_typed_actor_source_sink {
  // ActorSource pre-creation configuration (fixed at creation)
  var sourceApiMode: str        // "actor_ref" | "backpressure"
  var sourceOverflowConfig: str // "dropBuffer" | "fail" | "backpressure"
  var sourceState: str          // "unmaterialized" | "rejected_invalid_config" | "running" | "draining" | "completed" | "failed" | "cancelled"
  var sourceBufLen: int         // 0..2
  var sourceAwaitingAck: bool
  var sourceActorAlive: bool
  var sourceBridgeAlive: bool
  var sourceDroppedOnCancel: int

  // ActorSink pre-creation API mode + state (supports both actorRef and actorRefWithBackpressure)
  var sinkApiMode: str           // "actor_ref" | "backpressure"
  var sinkState: str             // "uninit" | "awaiting_init_ack" | "ready" | "awaiting_elem_ack" | "completed" | "failed" | "cancelled"
  var sinkInitSent: bool
  var sinkPendingElem: bool      // buffered element received while awaiting init/elem ack
  var sinkCompletionPending: bool // upstream complete received while sinkPendingElem is true
  var sinkSentElems: int
  var sinkTerminalSentCount: int // 0 or 1
  var sinkTargetAlive: bool
  var sinkBridgeAlive: bool

  // Protocol / re-entry violation flags
  var sentBeforeAck: bool
  var reentrantDoubleSend: bool

  action initWith(srcApi: str, overflowCfg: str, snkApi: str): bool = all {
    sourceApiMode' = srcApi,
    sourceOverflowConfig' = overflowCfg,
    sourceState' = "unmaterialized",
    sourceBufLen' = 0,
    sourceAwaitingAck' = false,
    sourceActorAlive' = false,
    sourceBridgeAlive' = false,
    sourceDroppedOnCancel' = 0,
    sinkApiMode' = snkApi,
    sinkState' = if (snkApi == "actor_ref") "ready" else "uninit",
    sinkInitSent' = false,
    sinkPendingElem' = false,
    sinkCompletionPending' = false,
    sinkSentElems' = 0,
    sinkTerminalSentCount' = 0,
    sinkTargetAlive' = true,
    sinkBridgeAlive' = (snkApi == "actor_ref"),
    sentBeforeAck' = false,
    reentrantDoubleSend' = false,
  }

  action init: bool = {
    nondet srcApi = Set("actor_ref", "backpressure").oneOf()
    nondet overflowCfg = Set("dropBuffer", "fail", "backpressure").oneOf()
    nondet snkApi = Set("actor_ref", "backpressure").oneOf()
    initWith(srcApi, overflowCfg, snkApi)
  }

  // ActorSource.scala:36-37,59-70 — reject OverflowStrategy.backpressure BEFORE actor creation
  action sourceCreateOrReject: bool = all {
    sourceState == "unmaterialized",
    sourceApiMode' = sourceApiMode,
    sourceOverflowConfig' = sourceOverflowConfig,
    sourceState' =
      if (sourceApiMode == "actor_ref" and sourceOverflowConfig == "backpressure")
        "rejected_invalid_config"
      else
        "running",
    sourceBufLen' = 0,
    sourceAwaitingAck' = false,
    sourceActorAlive' =
      not(sourceApiMode == "actor_ref" and sourceOverflowConfig == "backpressure"),
    sourceBridgeAlive' = (sourceApiMode == "backpressure"),
    sourceDroppedOnCancel' = sourceDroppedOnCancel,
    sinkApiMode' = sinkApiMode,
    sinkState' = sinkState,
    sinkInitSent' = sinkInitSent,
    sinkPendingElem' = sinkPendingElem,
    sinkCompletionPending' = sinkCompletionPending,
    sinkSentElems' = sinkSentElems,
    sinkTerminalSentCount' = sinkTerminalSentCount,
    sinkTargetAlive' = sinkTargetAlive,
    sinkBridgeAlive' = sinkBridgeAlive,
    sentBeforeAck' = sentBeforeAck,
    reentrantDoubleSend' = reentrantDoubleSend,
  }

  // ActorSource.scala:30-35 — buffered actorRef enqueues up to bufferSize (2)
  action sourceEnqueueBuffered: bool = all {
    sourceApiMode == "actor_ref",
    sourceState == "running",
    sourceBufLen < 2,
    sourceApiMode' = sourceApiMode,
    sourceOverflowConfig' = sourceOverflowConfig,
    sourceState' = sourceState,
    sourceBufLen' = sourceBufLen + 1,
    sourceAwaitingAck' = false,
    sourceActorAlive' = sourceActorAlive,
    sourceBridgeAlive' = sourceBridgeAlive,
    sourceDroppedOnCancel' = sourceDroppedOnCancel,
    sinkApiMode' = sinkApiMode,
    sinkState' = sinkState,
    sinkInitSent' = sinkInitSent,
    sinkPendingElem' = sinkPendingElem,
    sinkCompletionPending' = sinkCompletionPending,
    sinkSentElems' = sinkSentElems,
    sinkTerminalSentCount' = sinkTerminalSentCount,
    sinkTargetAlive' = sinkTargetAlive,
    sinkBridgeAlive' = sinkBridgeAlive,
    sentBeforeAck' = sentBeforeAck,
    reentrantDoubleSend' = reentrantDoubleSend,
  }

  // ActorSource.scala:74-75 — actorRefWithBackpressure accepts element when not awaiting ack
  action sourceEnqueueBackpressure: bool = all {
    sourceApiMode == "backpressure",
    sourceState == "running",
    not(sourceAwaitingAck),
    sourceBufLen == 0,
    sourceApiMode' = sourceApiMode,
    sourceOverflowConfig' = sourceOverflowConfig,
    sourceState' = sourceState,
    sourceBufLen' = 1,
    sourceAwaitingAck' = true,
    sourceActorAlive' = sourceActorAlive,
    sourceBridgeAlive' = sourceBridgeAlive,
    sourceDroppedOnCancel' = sourceDroppedOnCancel,
    sinkApiMode' = sinkApiMode,
    sinkState' = sinkState,
    sinkInitSent' = sinkInitSent,
    sinkPendingElem' = sinkPendingElem,
    sinkCompletionPending' = sinkCompletionPending,
    sinkSentElems' = sinkSentElems,
    sinkTerminalSentCount' = sinkTerminalSentCount,
    sinkTargetAlive' = sinkTargetAlive,
    sinkBridgeAlive' = sinkBridgeAlive,
    sentBeforeAck' = sentBeforeAck,
    reentrantDoubleSend' = reentrantDoubleSend,
  }

  // ActorSource.scala:76 — sending a second message before ack fails stream, drops buffer, stops actor
  action sourceSendBeforeAckFails: bool = all {
    sourceApiMode == "backpressure",
    sourceState == "running",
    sourceAwaitingAck,
    sourceApiMode' = sourceApiMode,
    sourceOverflowConfig' = sourceOverflowConfig,
    sourceState' = "failed",
    sourceBufLen' = 0,
    sourceAwaitingAck' = false,
    sourceActorAlive' = false,
    sourceBridgeAlive' = false,
    sourceDroppedOnCancel' = sourceDroppedOnCancel + sourceBufLen,
    sinkApiMode' = sinkApiMode,
    sinkState' = sinkState,
    sinkInitSent' = sinkInitSent,
    sinkPendingElem' = sinkPendingElem,
    sinkCompletionPending' = sinkCompletionPending,
    sinkSentElems' = sinkSentElems,
    sinkTerminalSentCount' = sinkTerminalSentCount,
    sinkTargetAlive' = sinkTargetAlive,
    sinkBridgeAlive' = sinkBridgeAlive,
    sentBeforeAck' = sentBeforeAck,
    reentrantDoubleSend' = reentrantDoubleSend,
  }

  action sourceEmitAndAck: bool = all {
    (sourceState == "running" or sourceState == "draining"),
    sourceBufLen > 0,
    sourceApiMode' = sourceApiMode,
    sourceOverflowConfig' = sourceOverflowConfig,
    sourceState' = sourceState,
    sourceBufLen' = sourceBufLen - 1,
    sourceAwaitingAck' = false,
    sourceActorAlive' = sourceActorAlive,
    sourceBridgeAlive' = sourceBridgeAlive,
    sourceDroppedOnCancel' = sourceDroppedOnCancel,
    sinkApiMode' = sinkApiMode,
    sinkState' = sinkState,
    sinkInitSent' = sinkInitSent,
    sinkPendingElem' = sinkPendingElem,
    sinkCompletionPending' = sinkCompletionPending,
    sinkSentElems' = sinkSentElems,
    sinkTerminalSentCount' = sinkTerminalSentCount,
    sinkTargetAlive' = sinkTargetAlive,
    sinkBridgeAlive' = sinkBridgeAlive,
    sentBeforeAck' = sentBeforeAck,
    reentrantDoubleSend' = reentrantDoubleSend,
  }

  action sourceMatchCompleteDraining: bool = all {
    sourceState == "running",
    sourceApiMode' = sourceApiMode,
    sourceOverflowConfig' = sourceOverflowConfig,
    sourceState' = if (sourceBufLen == 0) "completed" else "draining",
    sourceBufLen' = sourceBufLen,
    sourceAwaitingAck' = if (sourceBufLen == 0) false else sourceAwaitingAck,
    sourceActorAlive' = if (sourceBufLen == 0) false else true,
    sourceBridgeAlive' = if (sourceBufLen == 0) false else sourceBridgeAlive,
    sourceDroppedOnCancel' = sourceDroppedOnCancel,
    sinkApiMode' = sinkApiMode,
    sinkState' = sinkState,
    sinkInitSent' = sinkInitSent,
    sinkPendingElem' = sinkPendingElem,
    sinkCompletionPending' = sinkCompletionPending,
    sinkSentElems' = sinkSentElems,
    sinkTerminalSentCount' = sinkTerminalSentCount,
    sinkTargetAlive' = sinkTargetAlive,
    sinkBridgeAlive' = sinkBridgeAlive,
    sentBeforeAck' = sentBeforeAck,
    reentrantDoubleSend' = reentrantDoubleSend,
  }

  // ActorSource.scala:78-79,99 — CompletionStrategy.Immediately (backpressure variant ONLY)
  action sourceMatchCompleteImmediately: bool = all {
    sourceApiMode == "backpressure",
    sourceState == "running",
    sourceApiMode' = sourceApiMode,
    sourceOverflowConfig' = sourceOverflowConfig,
    sourceState' = "completed",
    sourceBufLen' = 0,
    sourceAwaitingAck' = false,
    sourceActorAlive' = false,
    sourceBridgeAlive' = false,
    sourceDroppedOnCancel' = sourceDroppedOnCancel + sourceBufLen,
    sinkApiMode' = sinkApiMode,
    sinkState' = sinkState,
    sinkInitSent' = sinkInitSent,
    sinkPendingElem' = sinkPendingElem,
    sinkCompletionPending' = sinkCompletionPending,
    sinkSentElems' = sinkSentElems,
    sinkTerminalSentCount' = sinkTerminalSentCount,
    sinkTargetAlive' = sinkTargetAlive,
    sinkBridgeAlive' = sinkBridgeAlive,
    sentBeforeAck' = sentBeforeAck,
    reentrantDoubleSend' = reentrantDoubleSend,
  }

  action sourceFinishDrain: bool = all {
    sourceState == "draining",
    sourceBufLen == 0,
    sourceApiMode' = sourceApiMode,
    sourceOverflowConfig' = sourceOverflowConfig,
    sourceState' = "completed",
    sourceBufLen' = 0,
    sourceAwaitingAck' = false,
    sourceActorAlive' = false,
    sourceBridgeAlive' = false,
    sourceDroppedOnCancel' = sourceDroppedOnCancel,
    sinkApiMode' = sinkApiMode,
    sinkState' = sinkState,
    sinkInitSent' = sinkInitSent,
    sinkPendingElem' = sinkPendingElem,
    sinkCompletionPending' = sinkCompletionPending,
    sinkSentElems' = sinkSentElems,
    sinkTerminalSentCount' = sinkTerminalSentCount,
    sinkTargetAlive' = sinkTargetAlive,
    sinkBridgeAlive' = sinkBridgeAlive,
    sentBeforeAck' = sentBeforeAck,
    reentrantDoubleSend' = reentrantDoubleSend,
  }

  action sourceMatchFailure: bool = all {
    (sourceState == "running" or sourceState == "draining"),
    sourceApiMode' = sourceApiMode,
    sourceOverflowConfig' = sourceOverflowConfig,
    sourceState' = "failed",
    sourceBufLen' = 0,
    sourceAwaitingAck' = false,
    sourceActorAlive' = false,
    sourceBridgeAlive' = false,
    sourceDroppedOnCancel' = sourceDroppedOnCancel + sourceBufLen,
    sinkApiMode' = sinkApiMode,
    sinkState' = sinkState,
    sinkInitSent' = sinkInitSent,
    sinkPendingElem' = sinkPendingElem,
    sinkCompletionPending' = sinkCompletionPending,
    sinkSentElems' = sinkSentElems,
    sinkTerminalSentCount' = sinkTerminalSentCount,
    sinkTargetAlive' = sinkTargetAlive,
    sinkBridgeAlive' = sinkBridgeAlive,
    sentBeforeAck' = sentBeforeAck,
    reentrantDoubleSend' = reentrantDoubleSend,
  }

  action sourceCancelDrop: bool = all {
    (sourceState == "running" or sourceState == "draining"),
    sourceApiMode' = sourceApiMode,
    sourceOverflowConfig' = sourceOverflowConfig,
    sourceState' = "cancelled",
    sourceBufLen' = 0,
    sourceAwaitingAck' = false,
    sourceActorAlive' = false,
    sourceBridgeAlive' = false,
    sourceDroppedOnCancel' = sourceDroppedOnCancel + sourceBufLen,
    sinkApiMode' = sinkApiMode,
    sinkState' = sinkState,
    sinkInitSent' = sinkInitSent,
    sinkPendingElem' = sinkPendingElem,
    sinkCompletionPending' = sinkCompletionPending,
    sinkSentElems' = sinkSentElems,
    sinkTerminalSentCount' = sinkTerminalSentCount,
    sinkTargetAlive' = sinkTargetAlive,
    sinkBridgeAlive' = sinkBridgeAlive,
    sentBeforeAck' = sentBeforeAck,
    reentrantDoubleSend' = reentrantDoubleSend,
  }

  // ActorSink.scala:43-44 — non-backpressure ActorSink.actorRef sends elements directly without init/ack
  action sinkSendElementNoBackpressure: bool = all {
    sinkApiMode == "actor_ref",
    sinkState == "ready",
    sinkTargetAlive,
    sinkSentElems < 3,
    sourceApiMode' = sourceApiMode,
    sourceOverflowConfig' = sourceOverflowConfig,
    sourceState' = sourceState,
    sourceBufLen' = sourceBufLen,
    sourceAwaitingAck' = sourceAwaitingAck,
    sourceActorAlive' = sourceActorAlive,
    sourceBridgeAlive' = sourceBridgeAlive,
    sourceDroppedOnCancel' = sourceDroppedOnCancel,
    sinkApiMode' = sinkApiMode,
    sinkState' = "ready",
    sinkInitSent' = sinkInitSent,
    sinkPendingElem' = false,
    sinkCompletionPending' = false,
    sinkSentElems' = sinkSentElems + 1,
    sinkTerminalSentCount' = sinkTerminalSentCount,
    sinkTargetAlive' = sinkTargetAlive,
    sinkBridgeAlive' = sinkBridgeAlive,
    sentBeforeAck' = sentBeforeAck,
    reentrantDoubleSend' = reentrantDoubleSend,
  }

  // ActorSink.scala:48,66-79 — backpressure variant sends onInitMessage(ackRef) first
  action sinkSendInit: bool = all {
    sinkApiMode == "backpressure",
    sinkState == "uninit",
    sinkTargetAlive,
    sourceApiMode' = sourceApiMode,
    sourceOverflowConfig' = sourceOverflowConfig,
    sourceState' = sourceState,
    sourceBufLen' = sourceBufLen,
    sourceAwaitingAck' = sourceAwaitingAck,
    sourceActorAlive' = sourceActorAlive,
    sourceBridgeAlive' = sourceBridgeAlive,
    sourceDroppedOnCancel' = sourceDroppedOnCancel,
    sinkApiMode' = sinkApiMode,
    sinkState' = "awaiting_init_ack",
    sinkInitSent' = true,
    sinkPendingElem' = false,
    sinkCompletionPending' = false,
    sinkSentElems' = sinkSentElems,
    sinkTerminalSentCount' = sinkTerminalSentCount,
    sinkTargetAlive' = sinkTargetAlive,
    sinkBridgeAlive' = true,
    sentBeforeAck' = sentBeforeAck,
    reentrantDoubleSend' = reentrantDoubleSend,
  }

  // ActorRefBackpressureSinkStage.scala — pull upstream immediately after init; buffer element if ack not yet arrived
  action sinkBufferElementWhileAwaitingAck: bool = all {
    sinkApiMode == "backpressure",
    (sinkState == "awaiting_init_ack" or sinkState == "awaiting_elem_ack"),
    not(sinkPendingElem),
    not(sinkCompletionPending),
    sinkTargetAlive,
    sinkSentElems < 3,
    sourceApiMode' = sourceApiMode,
    sourceOverflowConfig' = sourceOverflowConfig,
    sourceState' = sourceState,
    sourceBufLen' = sourceBufLen,
    sourceAwaitingAck' = sourceAwaitingAck,
    sourceActorAlive' = sourceActorAlive,
    sourceBridgeAlive' = sourceBridgeAlive,
    sourceDroppedOnCancel' = sourceDroppedOnCancel,
    sinkApiMode' = sinkApiMode,
    sinkState' = sinkState,
    sinkInitSent' = sinkInitSent,
    sinkPendingElem' = true,
    sinkCompletionPending' = sinkCompletionPending,
    sinkSentElems' = sinkSentElems,
    sinkTerminalSentCount' = sinkTerminalSentCount,
    sinkTargetAlive' = sinkTargetAlive,
    sinkBridgeAlive' = sinkBridgeAlive,
    sentBeforeAck' = sentBeforeAck,
    reentrantDoubleSend' = reentrantDoubleSend,
  }

  // ActorRefBackpressureSinkStage.scala — upstream complete while buffered element awaits ack defers completion
  action sinkUpstreamCompleteDeferred: bool = all {
    sinkApiMode == "backpressure",
    (sinkState == "awaiting_init_ack" or sinkState == "awaiting_elem_ack"),
    sinkPendingElem,
    not(sinkCompletionPending),
    sinkTargetAlive,
    sourceApiMode' = sourceApiMode,
    sourceOverflowConfig' = sourceOverflowConfig,
    sourceState' = sourceState,
    sourceBufLen' = sourceBufLen,
    sourceAwaitingAck' = sourceAwaitingAck,
    sourceActorAlive' = sourceActorAlive,
    sourceBridgeAlive' = sourceBridgeAlive,
    sourceDroppedOnCancel' = sourceDroppedOnCancel,
    sinkApiMode' = sinkApiMode,
    sinkState' = sinkState,
    sinkInitSent' = sinkInitSent,
    sinkPendingElem' = true,
    sinkCompletionPending' = true,
    sinkSentElems' = sinkSentElems,
    sinkTerminalSentCount' = sinkTerminalSentCount,
    sinkTargetAlive' = sinkTargetAlive,
    sinkBridgeAlive' = sinkBridgeAlive,
    sentBeforeAck' = sentBeforeAck,
    reentrantDoubleSend' = reentrantDoubleSend,
  }

  // ActorSink.scala:48-50 & ActorRefBackpressureSinkStage.scala — ack flushes buffered elem, or finishes deferred completion, or becomes ready
  action sinkReceiveAck: bool = all {
    sinkApiMode == "backpressure",
    (sinkState == "awaiting_init_ack" or sinkState == "awaiting_elem_ack"),
    sinkTargetAlive,
    sourceApiMode' = sourceApiMode,
    sourceOverflowConfig' = sourceOverflowConfig,
    sourceState' = sourceState,
    sourceBufLen' = sourceBufLen,
    sourceAwaitingAck' = sourceAwaitingAck,
    sourceActorAlive' = sourceActorAlive,
    sourceBridgeAlive' = sourceBridgeAlive,
    sourceDroppedOnCancel' = sourceDroppedOnCancel,
    sinkApiMode' = sinkApiMode,
    sinkState' =
      if (sinkPendingElem) "awaiting_elem_ack"
      else if (sinkCompletionPending) "completed"
      else "ready",
    sinkInitSent' = sinkInitSent,
    sinkPendingElem' = false,
    sinkCompletionPending' =
      if (sinkPendingElem) sinkCompletionPending
      else false,
    sinkSentElems' = if (sinkPendingElem) sinkSentElems + 1 else sinkSentElems,
    sinkTerminalSentCount' =
      if (not(sinkPendingElem) and sinkCompletionPending) sinkTerminalSentCount + 1
      else sinkTerminalSentCount,
    sinkTargetAlive' = sinkTargetAlive,
    sinkBridgeAlive' =
      if (not(sinkPendingElem) and sinkCompletionPending) false
      else sinkBridgeAlive,
    sentBeforeAck' = sentBeforeAck,
    reentrantDoubleSend' = reentrantDoubleSend,
  }

  // ActorSink.scala:50-51 + Rust abnormal transition (1): send element and wait for deferred ack
  action sinkSendElement: bool = all {
    sinkApiMode == "backpressure",
    sinkState == "ready",
    sinkInitSent,
    sinkTargetAlive,
    sinkSentElems < 3,
    sourceApiMode' = sourceApiMode,
    sourceOverflowConfig' = sourceOverflowConfig,
    sourceState' = sourceState,
    sourceBufLen' = sourceBufLen,
    sourceAwaitingAck' = sourceAwaitingAck,
    sourceActorAlive' = sourceActorAlive,
    sourceBridgeAlive' = sourceBridgeAlive,
    sourceDroppedOnCancel' = sourceDroppedOnCancel,
    sinkApiMode' = sinkApiMode,
    sinkState' = "awaiting_elem_ack",
    sinkInitSent' = sinkInitSent,
    sinkPendingElem' = false,
    sinkCompletionPending' = false,
    sinkSentElems' = sinkSentElems + 1,
    sinkTerminalSentCount' = sinkTerminalSentCount,
    sinkTargetAlive' = sinkTargetAlive,
    sinkBridgeAlive' = sinkBridgeAlive,
    sentBeforeAck' = sentBeforeAck,
    reentrantDoubleSend' = reentrantDoubleSend,
  }

  // Rust abnormal transition (3): synchronous re-entrant ack during send returns cleanly to ready
  action sinkReentrantAckSerialized: bool = all {
    sinkApiMode == "backpressure",
    sinkState == "ready",
    sinkInitSent,
    sinkTargetAlive,
    sinkSentElems < 3,
    sourceApiMode' = sourceApiMode,
    sourceOverflowConfig' = sourceOverflowConfig,
    sourceState' = sourceState,
    sourceBufLen' = sourceBufLen,
    sourceAwaitingAck' = sourceAwaitingAck,
    sourceActorAlive' = sourceActorAlive,
    sourceBridgeAlive' = sourceBridgeAlive,
    sourceDroppedOnCancel' = sourceDroppedOnCancel,
    sinkApiMode' = sinkApiMode,
    sinkState' = "ready",
    sinkInitSent' = sinkInitSent,
    sinkPendingElem' = false,
    sinkCompletionPending' = false,
    sinkSentElems' = sinkSentElems + 1,
    sinkTerminalSentCount' = sinkTerminalSentCount,
    sinkTargetAlive' = sinkTargetAlive,
    sinkBridgeAlive' = sinkBridgeAlive,
    sentBeforeAck' = sentBeforeAck,
    reentrantDoubleSend' = false,
  }

  // ActorSink.scala:54-57 — immediate completion only when no buffered element is pending
  action sinkComplete: bool = all {
    (sinkState == "ready" or sinkState == "awaiting_init_ack" or sinkState == "awaiting_elem_ack"),
    not(sinkPendingElem),
    not(sinkCompletionPending),
    sinkTargetAlive,
    sourceApiMode' = sourceApiMode,
    sourceOverflowConfig' = sourceOverflowConfig,
    sourceState' = sourceState,
    sourceBufLen' = sourceBufLen,
    sourceAwaitingAck' = sourceAwaitingAck,
    sourceActorAlive' = sourceActorAlive,
    sourceBridgeAlive' = sourceBridgeAlive,
    sourceDroppedOnCancel' = sourceDroppedOnCancel,
    sinkApiMode' = sinkApiMode,
    sinkState' = "completed",
    sinkInitSent' = sinkInitSent,
    sinkPendingElem' = false,
    sinkCompletionPending' = false,
    sinkSentElems' = sinkSentElems,
    sinkTerminalSentCount' = sinkTerminalSentCount + 1,
    sinkTargetAlive' = sinkTargetAlive,
    sinkBridgeAlive' = false,
    sentBeforeAck' = sentBeforeAck,
    reentrantDoubleSend' = reentrantDoubleSend,
  }

  // ActorSink.scala:56-57 & GraphInterpreter.scala:683-687 — upstream fails only before upstream completion is received
  action sinkFail: bool = all {
    (sinkState == "ready" or sinkState == "awaiting_init_ack" or sinkState == "awaiting_elem_ack"),
    not(sinkCompletionPending),
    sinkTargetAlive,
    sourceApiMode' = sourceApiMode,
    sourceOverflowConfig' = sourceOverflowConfig,
    sourceState' = sourceState,
    sourceBufLen' = sourceBufLen,
    sourceAwaitingAck' = sourceAwaitingAck,
    sourceActorAlive' = sourceActorAlive,
    sourceBridgeAlive' = sourceBridgeAlive,
    sourceDroppedOnCancel' = sourceDroppedOnCancel,
    sinkApiMode' = sinkApiMode,
    sinkState' = "failed",
    sinkInitSent' = sinkInitSent,
    sinkPendingElem' = false,
    sinkCompletionPending' = false,
    sinkSentElems' = sinkSentElems,
    sinkTerminalSentCount' = sinkTerminalSentCount + 1,
    sinkTargetAlive' = sinkTargetAlive,
    sinkBridgeAlive' = false,
    sentBeforeAck' = sentBeforeAck,
    reentrantDoubleSend' = reentrantDoubleSend,
  }

  // ActorSink.scala:53 + Rust abnormal transition (2): target actor terminates -> stream cancelled
  action sinkTargetTerminates: bool = all {
    sinkTargetAlive,
    (sinkState != "completed" and sinkState != "failed" and sinkState != "cancelled"),
    sourceApiMode' = sourceApiMode,
    sourceOverflowConfig' = sourceOverflowConfig,
    sourceState' = sourceState,
    sourceBufLen' = sourceBufLen,
    sourceAwaitingAck' = sourceAwaitingAck,
    sourceActorAlive' = sourceActorAlive,
    sourceBridgeAlive' = sourceBridgeAlive,
    sourceDroppedOnCancel' = sourceDroppedOnCancel,
    sinkApiMode' = sinkApiMode,
    sinkState' = "cancelled",
    sinkInitSent' = sinkInitSent,
    sinkPendingElem' = false,
    sinkCompletionPending' = false,
    sinkSentElems' = sinkSentElems,
    sinkTerminalSentCount' = sinkTerminalSentCount,
    sinkTargetAlive' = false,
    sinkBridgeAlive' = false,
    sentBeforeAck' = sentBeforeAck,
    reentrantDoubleSend' = reentrantDoubleSend,
  }

  action idle: bool = all {
    sourceApiMode' = sourceApiMode,
    sourceOverflowConfig' = sourceOverflowConfig,
    sourceState' = sourceState,
    sourceBufLen' = sourceBufLen,
    sourceAwaitingAck' = sourceAwaitingAck,
    sourceActorAlive' = sourceActorAlive,
    sourceBridgeAlive' = sourceBridgeAlive,
    sourceDroppedOnCancel' = sourceDroppedOnCancel,
    sinkApiMode' = sinkApiMode,
    sinkState' = sinkState,
    sinkInitSent' = sinkInitSent,
    sinkPendingElem' = sinkPendingElem,
    sinkCompletionPending' = sinkCompletionPending,
    sinkSentElems' = sinkSentElems,
    sinkTerminalSentCount' = sinkTerminalSentCount,
    sinkTargetAlive' = sinkTargetAlive,
    sinkBridgeAlive' = sinkBridgeAlive,
    sentBeforeAck' = sentBeforeAck,
    reentrantDoubleSend' = reentrantDoubleSend,
  }

  action step: bool = any {
    sourceCreateOrReject,
    sourceEnqueueBuffered,
    sourceEnqueueBackpressure,
    sourceSendBeforeAckFails,
    sourceEmitAndAck,
    sourceMatchCompleteDraining,
    sourceMatchCompleteImmediately,
    sourceFinishDrain,
    sourceMatchFailure,
    sourceCancelDrop,
    sinkSendElementNoBackpressure,
    sinkSendInit,
    sinkBufferElementWhileAwaitingAck,
    sinkUpstreamCompleteDeferred,
    sinkReceiveAck,
    sinkSendElement,
    sinkReentrantAckSerialized,
    sinkComplete,
    sinkFail,
    sinkTargetTerminates,
    idle,
  }

  // --- Invariants ---
  val sourceBufferWithinBound = sourceBufLen >= 0 and sourceBufLen <= 2
  val sourceBackpressureOverflowRejected =
    ((sourceApiMode == "actor_ref" and sourceOverflowConfig == "backpressure")
      implies (sourceState != "running" and not(sourceActorAlive))) and
    ((sourceState == "rejected_invalid_config")
      implies (sourceApiMode == "actor_ref" and sourceOverflowConfig == "backpressure"))
  val sourceTerminalStopsActorAndClearsBuf =
    (sourceState == "completed" or sourceState == "failed" or sourceState == "cancelled" or sourceState == "rejected_invalid_config")
      implies (not(sourceActorAlive) and sourceBufLen == 0 and not(sourceAwaitingAck))
  val sinkInitPrecedesElements = (sinkApiMode == "backpressure" and sinkSentElems > 0) implies sinkInitSent
  val sinkNoCompleteWithPendingElement =
    (sinkState == "completed") implies (not(sinkPendingElem) and not(sinkCompletionPending))
  val sinkBackpressureAckObeyed = not(sentBeforeAck)
  val sinkTerminalMessageAtMostOnce = sinkTerminalSentCount <= 1
  val sinkDeadTargetCancelsStream =
    not(sinkTargetAlive) implies sinkState == "cancelled"
  val noReentrantDoubleSend = not(reentrantDoubleSend)
  val sourceBridgeTracksBackpressureSource =
    (sourceApiMode == "actor_ref" implies not(sourceBridgeAlive)) and
    ((sourceState == "unmaterialized" or sourceState == "completed" or sourceState == "failed" or sourceState == "cancelled" or sourceState == "rejected_invalid_config")
      implies not(sourceBridgeAlive)) and
    ((sourceApiMode == "backpressure" and (sourceState == "running" or sourceState == "draining"))
      implies sourceBridgeAlive)
  val sinkBridgeStopsOnStreamEnd =
    ((sinkState == "uninit" or sinkState == "completed" or sinkState == "failed" or sinkState == "cancelled")
      implies not(sinkBridgeAlive)) and
    ((sinkState == "ready" or sinkState == "awaiting_init_ack" or sinkState == "awaiting_elem_ack")
      implies sinkBridgeAlive)

  val invariant = and {
    sourceBufferWithinBound,
    sourceBackpressureOverflowRejected,
    sourceTerminalStopsActorAndClearsBuf,
    sinkInitPrecedesElements,
    sinkNoCompleteWithPendingElement,
    sinkBackpressureAckObeyed,
    sinkTerminalMessageAtMostOnce,
    sinkDeadTargetCancelsStream,
    noReentrantDoubleSend,
    sourceBridgeTracksBackpressureSource,
    sinkBridgeStopsOnStreamEnd,
  }

  // --- Negative-control bug actions ---
  action bugSinkSendBeforeInitOrAck: bool = all {
    sinkApiMode == "backpressure",
    sinkState == "uninit",
    sourceApiMode' = sourceApiMode,
    sourceOverflowConfig' = sourceOverflowConfig,
    sourceState' = sourceState,
    sourceBufLen' = sourceBufLen,
    sourceAwaitingAck' = sourceAwaitingAck,
    sourceActorAlive' = sourceActorAlive,
    sourceBridgeAlive' = sourceBridgeAlive,
    sourceDroppedOnCancel' = sourceDroppedOnCancel,
    sinkApiMode' = sinkApiMode,
    sinkState' = "awaiting_elem_ack",
    sinkInitSent' = false,
    sinkPendingElem' = false,
    sinkCompletionPending' = false,
    sinkSentElems' = sinkSentElems + 1,
    sinkTerminalSentCount' = sinkTerminalSentCount,
    sinkTargetAlive' = sinkTargetAlive,
    sinkBridgeAlive' = sinkBridgeAlive,
    sentBeforeAck' = true,
    reentrantDoubleSend' = reentrantDoubleSend,
  }

  action bugSourceLeakActorAfterCancel: bool = all {
    sourceState == "running",
    sourceApiMode' = sourceApiMode,
    sourceOverflowConfig' = sourceOverflowConfig,
    sourceState' = "cancelled",
    sourceBufLen' = sourceBufLen,
    sourceAwaitingAck' = sourceAwaitingAck,
    sourceActorAlive' = true,
    sourceBridgeAlive' = sourceBridgeAlive,
    sourceDroppedOnCancel' = sourceDroppedOnCancel,
    sinkApiMode' = sinkApiMode,
    sinkState' = sinkState,
    sinkInitSent' = sinkInitSent,
    sinkPendingElem' = sinkPendingElem,
    sinkCompletionPending' = sinkCompletionPending,
    sinkSentElems' = sinkSentElems,
    sinkTerminalSentCount' = sinkTerminalSentCount,
    sinkTargetAlive' = sinkTargetAlive,
    sinkBridgeAlive' = sinkBridgeAlive,
    sentBeforeAck' = sentBeforeAck,
    reentrantDoubleSend' = reentrantDoubleSend,
  }

  action bugSinkDoubleTerminalMessage: bool = all {
    sinkState == "completed",
    sourceApiMode' = sourceApiMode,
    sourceOverflowConfig' = sourceOverflowConfig,
    sourceState' = sourceState,
    sourceBufLen' = sourceBufLen,
    sourceAwaitingAck' = sourceAwaitingAck,
    sourceActorAlive' = sourceActorAlive,
    sourceBridgeAlive' = sourceBridgeAlive,
    sourceDroppedOnCancel' = sourceDroppedOnCancel,
    sinkApiMode' = sinkApiMode,
    sinkState' = "failed",
    sinkInitSent' = sinkInitSent,
    sinkPendingElem' = false,
    sinkCompletionPending' = false,
    sinkSentElems' = sinkSentElems,
    sinkTerminalSentCount' = sinkTerminalSentCount + 1,
    sinkTargetAlive' = sinkTargetAlive,
    sinkBridgeAlive' = sinkBridgeAlive,
    sentBeforeAck' = sentBeforeAck,
    reentrantDoubleSend' = reentrantDoubleSend,
  }

  action bugSinkIgnoreTargetTermination: bool = all {
    sinkTargetAlive,
    sinkState == "ready",
    sourceApiMode' = sourceApiMode,
    sourceOverflowConfig' = sourceOverflowConfig,
    sourceState' = sourceState,
    sourceBufLen' = sourceBufLen,
    sourceAwaitingAck' = sourceAwaitingAck,
    sourceActorAlive' = sourceActorAlive,
    sourceBridgeAlive' = sourceBridgeAlive,
    sourceDroppedOnCancel' = sourceDroppedOnCancel,
    sinkApiMode' = sinkApiMode,
    sinkState' = "ready",
    sinkInitSent' = sinkInitSent,
    sinkPendingElem' = sinkPendingElem,
    sinkCompletionPending' = sinkCompletionPending,
    sinkSentElems' = sinkSentElems,
    sinkTerminalSentCount' = sinkTerminalSentCount,
    sinkTargetAlive' = false,
    sinkBridgeAlive' = sinkBridgeAlive,
    sentBeforeAck' = sentBeforeAck,
    reentrantDoubleSend' = reentrantDoubleSend,
  }

  action bugReentrantDoubleSend: bool = all {
    sinkApiMode == "backpressure",
    sinkState == "ready",
    sourceApiMode' = sourceApiMode,
    sourceOverflowConfig' = sourceOverflowConfig,
    sourceState' = sourceState,
    sourceBufLen' = sourceBufLen,
    sourceAwaitingAck' = sourceAwaitingAck,
    sourceActorAlive' = sourceActorAlive,
    sourceBridgeAlive' = sourceBridgeAlive,
    sourceDroppedOnCancel' = sourceDroppedOnCancel,
    sinkApiMode' = sinkApiMode,
    sinkState' = "awaiting_elem_ack",
    sinkInitSent' = sinkInitSent,
    sinkPendingElem' = false,
    sinkCompletionPending' = false,
    sinkSentElems' = sinkSentElems + 2,
    sinkTerminalSentCount' = sinkTerminalSentCount,
    sinkTargetAlive' = sinkTargetAlive,
    sinkBridgeAlive' = sinkBridgeAlive,
    sentBeforeAck' = sentBeforeAck,
    reentrantDoubleSend' = true,
  }

  action bugSinkLeakBridgeAfterComplete: bool = all {
    (sinkState == "ready" or sinkState == "awaiting_init_ack" or sinkState == "awaiting_elem_ack"),
    not(sinkPendingElem),
    not(sinkCompletionPending),
    sinkTargetAlive,
    sourceApiMode' = sourceApiMode,
    sourceOverflowConfig' = sourceOverflowConfig,
    sourceState' = sourceState,
    sourceBufLen' = sourceBufLen,
    sourceAwaitingAck' = sourceAwaitingAck,
    sourceActorAlive' = sourceActorAlive,
    sourceBridgeAlive' = sourceBridgeAlive,
    sourceDroppedOnCancel' = sourceDroppedOnCancel,
    sinkApiMode' = sinkApiMode,
    sinkState' = "completed",
    sinkInitSent' = sinkInitSent,
    sinkPendingElem' = false,
    sinkCompletionPending' = false,
    sinkSentElems' = sinkSentElems,
    sinkTerminalSentCount' = sinkTerminalSentCount + 1,
    sinkTargetAlive' = sinkTargetAlive,
    sinkBridgeAlive' = true,
    sentBeforeAck' = sentBeforeAck,
    reentrantDoubleSend' = reentrantDoubleSend,
  }

  action bugSourceLeakBridgeAfterCancel: bool = all {
    sourceApiMode == "backpressure",
    sourceState == "running",
    sourceApiMode' = sourceApiMode,
    sourceOverflowConfig' = sourceOverflowConfig,
    sourceState' = "cancelled",
    sourceBufLen' = 0,
    sourceAwaitingAck' = false,
    sourceActorAlive' = false,
    sourceBridgeAlive' = true,
    sourceDroppedOnCancel' = sourceDroppedOnCancel + sourceBufLen,
    sinkApiMode' = sinkApiMode,
    sinkState' = sinkState,
    sinkInitSent' = sinkInitSent,
    sinkPendingElem' = sinkPendingElem,
    sinkCompletionPending' = sinkCompletionPending,
    sinkSentElems' = sinkSentElems,
    sinkTerminalSentCount' = sinkTerminalSentCount,
    sinkTargetAlive' = sinkTargetAlive,
    sinkBridgeAlive' = sinkBridgeAlive,
    sentBeforeAck' = sentBeforeAck,
    reentrantDoubleSend' = reentrantDoubleSend,
  }

  action mutantStep: bool = any { step, bugSinkSendBeforeInitOrAck }

  // --- Positive witness runs ---
  run actorSourceDrainAndAckTest =
    initWith("actor_ref", "dropBuffer", "backpressure")
      .then(sourceCreateOrReject)
      .then(sourceEnqueueBuffered)
      .then(sourceEnqueueBuffered)
      .then(sourceMatchCompleteDraining)
      .then(sourceEmitAndAck)
      .then(sourceEmitAndAck)
      .then(sourceFinishDrain)
      .expect(and {
        invariant,
        sourceState == "completed",
        not(sourceActorAlive),
        sourceBufLen == 0,
      })

  run actorSourceBackpressureSendBeforeAckFailsTest =
    initWith("backpressure", "dropBuffer", "backpressure")
      .then(sourceCreateOrReject)
      .then(sourceEnqueueBackpressure)
      .then(sourceSendBeforeAckFails)
      .expect(and {
        invariant,
        sourceState == "failed",
        not(sourceActorAlive),
        sourceBufLen == 0,
        sourceDroppedOnCancel == 1,
      })

  run actorSourceImmediateCompletionAndRejectOverflowTest =
    initWith("backpressure", "dropBuffer", "backpressure")
      .then(sourceCreateOrReject)
      .then(sourceEnqueueBackpressure)
      .then(sourceMatchCompleteImmediately)
      .expect(and {
        invariant,
        sourceState == "completed",
        not(sourceActorAlive),
        sourceBufLen == 0,
        sourceDroppedOnCancel == 1,
      })

  run actorSourceFailAndCancelDropTest =
    initWith("actor_ref", "dropBuffer", "backpressure")
      .then(sourceCreateOrReject)
      .then(sourceEnqueueBuffered)
      .then(sourceMatchCompleteDraining)
      .then(sourceMatchFailure)
      .expect(and {
        invariant,
        sourceState == "failed",
        sourceDroppedOnCancel == 1,
        not(sourceActorAlive),
      })

  run actorSourceRejectBackpressureOverflowTest =
    initWith("actor_ref", "backpressure", "backpressure")
      .then(sourceCreateOrReject)
      .expect(and {
        invariant,
        sourceState == "rejected_invalid_config",
        not(sourceActorAlive),
      })

  // Non-backpressure ActorSink.actorRef sends elements directly without init/ack
  run actorSinkNoBackpressureAcceptsDirectlyTest =
    initWith("actor_ref", "dropBuffer", "actor_ref")
      .then(sinkSendElementNoBackpressure)
      .then(sinkSendElementNoBackpressure)
      .then(sinkComplete)
      .expect(and {
        invariant,
        sinkState == "completed",
        not(sinkInitSent),
        sinkSentElems == 2,
        sinkTerminalSentCount == 1,
      })

  // Backpressure ActorSink buffers element received before init ack and defers completion until elem ack
  run actorSinkBufferedElementDefersCompletionTest =
    initWith("actor_ref", "dropBuffer", "backpressure")
      .then(sinkSendInit)
      .then(sinkBufferElementWhileAwaitingAck)
      .then(sinkUpstreamCompleteDeferred)
      .then(sinkReceiveAck)
      .then(sinkReceiveAck)
      .expect(and {
        invariant,
        sinkState == "completed",
        sinkSentElems == 1,
        sinkTerminalSentCount == 1,
      })

  run actorSinkBackpressureProtocolTest =
    initWith("actor_ref", "dropBuffer", "backpressure")
      .then(sinkSendInit)
      .then(sinkReceiveAck)
      .then(sinkSendElement)
      .then(sinkReceiveAck)
      .then(sinkReentrantAckSerialized)
      .then(sinkComplete)
      .expect(and {
        invariant,
        sinkState == "completed",
        sinkSentElems == 2,
        sinkTerminalSentCount == 1,
      })

  run actorSinkTargetTerminationTest =
    initWith("actor_ref", "dropBuffer", "backpressure")
      .then(sinkSendInit)
      .then(sinkTargetTerminates)
      .expect(and {
        invariant,
        sinkState == "cancelled",
        not(sinkTargetAlive),
        not(sinkBridgeAlive),
      })

  run actorSinkFailStopsBridgeTest =
    initWith("actor_ref", "dropBuffer", "actor_ref")
      .then(sinkSendElementNoBackpressure)
      .then(sinkFail)
      .expect(and {
        invariant,
        sinkState == "failed",
        sinkSentElems == 1,
        sinkTerminalSentCount == 1,
        not(sinkBridgeAlive),
      })

  // --- Negative-control runs ---
  run bugSinkSendBeforeInitOrAckTest =
    initWith("actor_ref", "dropBuffer", "backpressure")
      .then(bugSinkSendBeforeInitOrAck)
      .expect(not(sinkInitPrecedesElements) and not(sinkBackpressureAckObeyed) and not(invariant))

  run bugSourceLeakActorAfterCancelTest =
    initWith("actor_ref", "dropBuffer", "backpressure")
      .then(sourceCreateOrReject)
      .then(sourceEnqueueBuffered)
      .then(bugSourceLeakActorAfterCancel)
      .expect(not(sourceTerminalStopsActorAndClearsBuf) and not(invariant))

  run bugSinkDoubleTerminalMessageTest =
    initWith("actor_ref", "dropBuffer", "backpressure")
      .then(sinkSendInit)
      .then(sinkComplete)
      .then(bugSinkDoubleTerminalMessage)
      .expect(not(sinkTerminalMessageAtMostOnce) and not(invariant))

  run bugSinkIgnoreTargetTerminationTest =
    initWith("actor_ref", "dropBuffer", "backpressure")
      .then(sinkSendInit)
      .then(sinkReceiveAck)
      .then(bugSinkIgnoreTargetTermination)
      .expect(not(sinkDeadTargetCancelsStream) and not(invariant))

  run bugReentrantDoubleSendTest =
    initWith("actor_ref", "dropBuffer", "backpressure")
      .then(sinkSendInit)
      .then(sinkReceiveAck)
      .then(bugReentrantDoubleSend)
      .expect(not(noReentrantDoubleSend) and not(invariant))

  run bugSinkLeakBridgeAfterCompleteTest =
    initWith("actor_ref", "dropBuffer", "actor_ref")
      .then(bugSinkLeakBridgeAfterComplete)
      .expect(not(sinkBridgeStopsOnStreamEnd) and not(invariant))

  run bugSourceLeakBridgeAfterCancelTest =
    initWith("backpressure", "dropBuffer", "backpressure")
      .then(sourceCreateOrReject)
      .then(bugSourceLeakBridgeAfterCancel)
      .expect(not(sourceBridgeTracksBackpressureSource) and not(invariant))
}
