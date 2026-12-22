// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room Quint specification of Sink.actorRef and Sink.actorRefWithBackpressure
// (forwarding order, init / ack protocol, input buffer, completion / failure signals,
// target termination, abrupt termination)
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefSinkStage.scala:27-82
//   - stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefBackpressureSinkStage.scala:29-117
//   - stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/ActorRefSinkSpec.scala:37-69
//   - stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/ActorRefBackpressureSinkSpec.scala:68-263
//
// Rust-specific abnormal transitions (owner approval 2026-12-10):
//   (1) in-flight / deferred: an ack or Terminated popped from the stage actor queue (`current`) is not yet handled.
//   (2) Drop of queued work: stopping discards the stage actor queue and the input buffer, and postStop
//       still emits exactly one terminal signal.
//   (3) Re-entry: completeStage() inside finish() runs postStop synchronously; the completion flag must be
//       set before that, or postStop also sends the abrupt-termination failure.
module actor_ref_sink {
  pure val MAX_ELEM = 4
  pure val MAX_STAGE_QUEUE = 2
  pure val MAX_ACK_TELLS = 5

  pure val KIND_PLAIN = 0
  pure val KIND_BACKPRESSURE = 1

  pure val STAGE_ACK = 1
  pure val STAGE_TERMINATED = 2
  pure val STAGE_OTHER = 3
  pure val STAGE_LONG_BASE = 10
  pure val STAGE_SELECTED_ACK_BASE = 20
  pure val ACK_VALUE = 1
  pure val NO_MSG = -9

  pure val RUNNING = 0
  pure val COMPLETED = 1
  pure val FAILED = 2
  pure val TARGET_TERMINATED = 3
  pure val ABORTED = 4

  // ActorRefBackpressureSinkStage.scala:45-46 — input buffer must be positive
  pure def isValidInputBuffer(n: int): bool = n > 0

  type SinkState = {
    kind: int,
    maxBuffer: int,
    buffer: List[int],
    nextElem: int,
    pushedCount: int,
    pulled: bool,
    upstreamDone: bool,
    sentData: List[int],
    initSent: bool,
    acks: int,
    ackReady: bool,
    ackTells: int,
    stageQueue: List[int],
    current: int,
    completeSent: int,
    failureSent: int,
    completionSignalled: bool,
    phase: int,
    sentAtStop: int,
    terminatedHandled: bool,
    ackConfigured: bool,
    intAckConfigured: bool,
    selectedAckConfigured: bool,
    ignoredMessages: int,
  }

  var s: SinkState

  // postStop (ActorRefSinkStage.scala:76-80, ActorRefBackpressureSinkStage.scala:107-111)
  pure def stopStage(st: SinkState, phase: int): SinkState =
    val signalled = if (st.completionSignalled) st else { ...st, failureSent: st.failureSent + 1 }
    { ...signalled, phase: phase, stageQueue: List(), current: NO_MSG, buffer: List(), pulled: false,
      sentAtStop: st.sentData.length() }

  // ActorRefBackpressureSinkStage.scala:81-85 — signal first, then completeStage
  pure def finish(st: SinkState): SinkState =
    stopStage({ ...st, completeSent: st.completeSent + 1, completionSignalled: true }, COMPLETED)

  pure def dequeueAndSend(st: SinkState): SinkState =
    { ...st, sentData: st.sentData.append(st.buffer.head()), buffer: st.buffer.tail() }

  // ActorRefSinkStage.scala:56-60 / ActorRefBackpressureSinkStage.scala:87-94
  pure def onPush(st: SinkState, e: int): SinkState =
    if (st.kind == KIND_PLAIN)
      { ...st, sentData: st.sentData.append(e), pushedCount: st.pushedCount + 1, pulled: true }
    else
      val buffered = { ...st, buffer: st.buffer.append(e), pushedCount: st.pushedCount + 1, pulled: false }
      val sent = if (buffered.ackReady) { ...dequeueAndSend(buffered), ackReady: false } else buffered
      { ...sent, pulled: sent.buffer.length() < sent.maxBuffer }

  // ActorRefSinkStage.scala:62-66 / ActorRefBackpressureSinkStage.scala:96-99
  pure def onUpstreamFinish(st: SinkState): SinkState =
    if (st.kind == KIND_PLAIN or st.buffer.length() == 0) finish({ ...st, pulled: false })
    else { ...st, upstreamDone: true, pulled: false }

  // ActorRefBackpressureSinkStage.scala:53-68
  pure def onAck(st: SinkState): SinkState =
    val credited = { ...st, acks: st.acks + 1 }
    if (credited.buffer.length() == 0)
      if (credited.upstreamDone) finish({ ...credited, ackReady: true })
      else { ...credited, ackReady: true }
    else
      val repulled = if (credited.buffer.length() == credited.maxBuffer and not(credited.upstreamDone))
        { ...credited, pulled: true }
      else credited
      dequeueAndSend(repulled)

  pure def onStageMessage(st: SinkState, m: int): SinkState =
    if (m == STAGE_TERMINATED) stopStage({ ...st, terminatedHandled: true }, TARGET_TERMINATED)
    // ActorRefBackpressureSinkStage.scala:56 — without ackMessage any message is an ack
    else if (st.kind == KIND_BACKPRESSURE and (matchesAcknowledgement(st, m) or not(st.ackConfigured))) onAck(st)
    else if (st.kind == KIND_BACKPRESSURE) { ...st, ignoredMessages: st.ignoredMessages + 1 }
    else st

  pure def matchesAcknowledgement(st: SinkState, m: int): bool =
    m == STAGE_ACK
      or (st.intAckConfigured and m - STAGE_LONG_BASE == ACK_VALUE)
      or (st.selectedAckConfigured and m - STAGE_SELECTED_ACK_BASE == ACK_VALUE)

  // preStart (ActorRefSinkStage.scala:46-54 / ActorRefBackpressureSinkStage.scala:70-75)
  pure def initial(kind: int, mb: int): SinkState = {
    kind: kind, maxBuffer: mb, buffer: List(), nextElem: 1, pushedCount: 0, pulled: true,
    upstreamDone: false, sentData: List(), initSent: kind == KIND_BACKPRESSURE, acks: 0, ackReady: false,
    ackTells: 0, stageQueue: List(), current: NO_MSG, completeSent: 0, failureSent: 0,
    completionSignalled: false, phase: RUNNING, sentAtStop: 0, terminatedHandled: false,
    ackConfigured: true, intAckConfigured: false, selectedAckConfigured: false, ignoredMessages: 0,
  }

  action initWith(kind: int, mb: int): bool = all {
    isValidInputBuffer(mb),
    s' = initial(kind, mb),
  }

  // Sink.actorRefWithBackpressure without an ackMessage (ackMessage = None)
  action initWithAnyAck(mb: int): bool = all {
    isValidInputBuffer(mb),
    s' = { ...initial(KIND_BACKPRESSURE, mb), ackConfigured: false },
  }

  action initWithIntAck(mb: int): bool = all {
    isValidInputBuffer(mb),
    s' = { ...initial(KIND_BACKPRESSURE, mb), intAckConfigured: true },
  }

  action initWithSelectedAck(mb: int): bool = all {
    isValidInputBuffer(mb),
    s' = { ...initial(KIND_BACKPRESSURE, mb), selectedAckConfigured: true },
  }

  action init: bool = {
    nondet kind = Set(KIND_PLAIN, KIND_BACKPRESSURE).oneOf()
    nondet mb = Set(1, 2).oneOf()
    nondet ackMode = Set(0, 1, 2, 3).oneOf()
    if (kind == KIND_PLAIN or ackMode == 0) initWith(kind, mb)
    else if (ackMode == 1) initWithAnyAck(mb)
    else if (ackMode == 2) initWithIntAck(mb)
    else initWithSelectedAck(mb)
  }

  action upstreamPush: bool = all {
    s.phase == RUNNING,
    s.pulled,
    s.nextElem <= MAX_ELEM,
    s' = { ...onPush(s, s.nextElem), nextElem: s.nextElem + 1 },
  }

  action upstreamFinish: bool = all {
    s.phase == RUNNING,
    not(s.upstreamDone),
    s' = onUpstreamFinish(s),
  }

  // ActorRefSinkStage.scala:70-74 / ActorRefBackpressureSinkStage.scala:101-105
  action upstreamFail: bool = all {
    s.phase == RUNNING,
    not(s.upstreamDone),
    s' = stopStage({ ...s, failureSent: s.failureSent + 1, completionSignalled: true }, FAILED),
  }

  // The target replies an ack (any message counts when no ack message is configured)
  action targetAcks: bool = all {
    s.phase == RUNNING,
    s.ackTells < MAX_ACK_TELLS,
    s.stageQueue.length() < MAX_STAGE_QUEUE,
    s' = { ...s, stageQueue: s.stageQueue.append(STAGE_ACK), ackTells: s.ackTells + 1 },
  }

  action targetSendsOther: bool = all {
    s.phase == RUNNING,
    s.stageQueue.length() < MAX_STAGE_QUEUE,
    s' = { ...s, stageQueue: s.stageQueue.append(STAGE_OTHER) },
  }

  action targetSendsLongAck(value: int): bool = all {
    s.phase == RUNNING,
    s.intAckConfigured,
    Set(1, 2).contains(value),
    s.ackTells < MAX_ACK_TELLS,
    s.stageQueue.length() < MAX_STAGE_QUEUE,
    s' = { ...s, stageQueue: s.stageQueue.append(STAGE_LONG_BASE + value), ackTells: s.ackTells + 1 },
  }

  action targetSendsSelectedAck(value: int): bool = all {
    s.phase == RUNNING,
    s.kind == KIND_BACKPRESSURE,
    Set(1, 2).contains(value),
    s.ackTells < MAX_ACK_TELLS,
    s.stageQueue.length() < MAX_STAGE_QUEUE,
    s' = { ...s, stageQueue: s.stageQueue.append(STAGE_SELECTED_ACK_BASE + value), ackTells: s.ackTells + 1 },
  }

  // DeathWatch notification is deferred through the stage actor queue
  action targetTerminates: bool = all {
    s.phase == RUNNING,
    s.stageQueue.length() < MAX_STAGE_QUEUE,
    not(s.stageQueue.indices().exists(i => s.stageQueue[i] == STAGE_TERMINATED)),
    s' = { ...s, stageQueue: s.stageQueue.append(STAGE_TERMINATED) },
  }

  action popStageQueue: bool = all {
    s.phase == RUNNING,
    s.current == NO_MSG,
    s.stageQueue.length() > 0,
    s' = { ...s, current: s.stageQueue.head(), stageQueue: s.stageQueue.tail() },
  }

  action handleCurrent: bool = all {
    s.phase == RUNNING,
    s.current != NO_MSG,
    s' = { ...onStageMessage(s, s.current), current: NO_MSG },
  }

  // Materializer shutdown aborts the stage; postStop signals AbruptStageTerminationException
  action abruptTermination: bool = all {
    s.phase == RUNNING,
    s' = stopStage(s, ABORTED),
  }

  action idle: bool = s' = s

  action step: bool = any {
    upstreamPush,
    upstreamFinish,
    upstreamFail,
    targetAcks,
    targetSendsOther,
    { nondet value = Set(1, 2).oneOf()
      targetSendsLongAck(value) },
    { nondet value = Set(1, 2).oneOf()
      targetSendsSelectedAck(value) },
    targetTerminates,
    popStageQueue,
    handleCurrent,
    abruptTermination,
    idle,
  }

  // --- Invariants ---
  val atMostOneTerminalSignal = s.completeSent + s.failureSent <= 1
  val stoppedStageSentTerminalSignal = s.phase != RUNNING implies s.completeSent + s.failureSent == 1
  val inputBufferWithinMax = s.buffer.length() <= s.maxBuffer
  val backpressureSendsOnlyWithAckCredit = s.kind == KIND_BACKPRESSURE implies s.sentData.length() <= s.acks
  val dataForwardedInUpstreamOrder =
    s.sentData.indices().forall(i => i == 0 or s.sentData[i - 1] < s.sentData[i])
  val completionOnlyAfterAllElementsForwarded = s.completeSent == 1 implies s.sentData.length() == s.pushedCount
  val pullResumesUnlessBufferFull =
    (s.phase == RUNNING and not(s.upstreamDone) and not(s.pulled)) implies s.buffer.length() == s.maxBuffer
  val initMessageBeforeData = (s.kind == KIND_BACKPRESSURE and s.sentData.length() > 0) implies s.initSent
  val inputBufferPositive = isValidInputBuffer(s.maxBuffer)
  val anyMessageIsAckWithoutAckMessage =
    (s.kind == KIND_BACKPRESSURE and not(s.ackConfigured)) implies s.ignoredMessages == 0
  val targetTerminationStopsStage = s.terminatedHandled implies s.phase == TARGET_TERMINATED
  val noForwardingAfterStop = s.phase != RUNNING implies s.sentData.length() == s.sentAtStop

  val invariant = and {
    atMostOneTerminalSignal,
    stoppedStageSentTerminalSignal,
    inputBufferWithinMax,
    backpressureSendsOnlyWithAckCredit,
    dataForwardedInUpstreamOrder,
    completionOnlyAfterAllElementsForwarded,
    pullResumesUnlessBufferFull,
    initMessageBeforeData,
    inputBufferPositive,
    targetTerminationStopsStage,
    anyMessageIsAckWithoutAckMessage,
    noForwardingAfterStop,
  }

  // --- Negative-control bug actions ---
  // (3) completeStage runs postStop before the completion flag is set
  action bugCompleteStageBeforeSignalFlag: bool = all {
    s.phase == RUNNING,
    s.buffer.length() == 0,
    s' = { ...stopStage(s, COMPLETED), completeSent: s.completeSent + 1, completionSignalled: true },
  }

  action bugSendWithoutAckCredit: bool = all {
    s.phase == RUNNING,
    s.kind == KIND_BACKPRESSURE,
    s.buffer.length() > 0,
    not(s.ackReady),
    s' = dequeueAndSend(s),
  }

  action bugForgetPullOnAckWhenFull: bool = all {
    s.phase == RUNNING,
    s.kind == KIND_BACKPRESSURE,
    s.buffer.length() == s.maxBuffer,
    not(s.upstreamDone),
    s' = { ...dequeueAndSend(s), acks: s.acks + 1, pulled: false },
  }

  action bugCompleteBeforeBufferDrained: bool = all {
    s.phase == RUNNING,
    s.buffer.length() > 0,
    s' = finish(s),
  }

  // (2) abrupt stop drops the queued work without the abrupt-termination signal
  action bugSilentAbruptStop: bool = all {
    s.phase == RUNNING,
    s' = { ...s, phase: ABORTED, stageQueue: List(), current: NO_MSG, buffer: List(), pulled: false,
           sentAtStop: s.sentData.length() },
  }

  action bugFailWithoutFailureMessage: bool = all {
    s.phase == RUNNING,
    s' = stopStage({ ...s, completionSignalled: true }, FAILED),
  }

  action bugIgnoreTargetTerminated: bool = all {
    s.phase == RUNNING,
    s.current == STAGE_TERMINATED,
    s' = { ...s, current: NO_MSG, terminatedHandled: true },
  }

  action bugIgnoreOtherWithoutAckMessage: bool = all {
    s.phase == RUNNING,
    s.kind == KIND_BACKPRESSURE,
    not(s.ackConfigured),
    s.current == STAGE_OTHER,
    s' = { ...s, current: NO_MSG, ignoredMessages: s.ignoredMessages + 1 },
  }

  action bugAcceptZeroInputBuffer: bool = s' = initial(KIND_BACKPRESSURE, 0)

  action mutantStep: bool = any { step, bugCompleteStageBeforeSignalFlag }

  // --- Positive witness runs ---
  run plainSinkForwardsThenCompletesTest =
    initWith(KIND_PLAIN, 1)
      .then(upstreamPush).then(upstreamPush).then(upstreamPush)
      .then(upstreamFinish)
      .expect(and { invariant, s.sentData == [1, 2, 3], s.completeSent == 1, s.failureSent == 0 })

  run plainSinkUpstreamFailureSendsFailureTest =
    initWith(KIND_PLAIN, 1)
      .then(upstreamPush)
      .then(upstreamFail)
      .expect(and { invariant, s.phase == FAILED, s.failureSent == 1, s.completeSent == 0 })

  run targetTerminationCancelsStreamTest =
    initWith(KIND_PLAIN, 1)
      .then(upstreamPush).then(upstreamPush)
      .then(targetTerminates)
      .then(popStageQueue)
      .then(upstreamPush)
      .then(handleCurrent)
      .expect(and { invariant, s.phase == TARGET_TERMINATED, s.sentData == [1, 2, 3] })

  run backpressureSendsOnlyOnAckTest =
    initWith(KIND_BACKPRESSURE, 2)
      .then(upstreamPush)
      .expect(and { invariant, s.initSent, s.sentData == [], s.buffer == [1] })
      .then(targetAcks).then(popStageQueue).then(handleCurrent)
      .then(upstreamPush).then(upstreamPush)
      .then(upstreamFinish)
      .then(targetAcks).then(popStageQueue).then(handleCurrent)
      .then(targetAcks).then(popStageQueue).then(handleCurrent)
      .expect(and { invariant, s.sentData == [1, 2, 3], s.completeSent == 0, s.upstreamDone })
      .then(targetAcks).then(popStageQueue).then(handleCurrent)
      .expect(and { invariant, s.phase == COMPLETED, s.completeSent == 1 })

  run fullBufferRepullsOnAckTest =
    initWith(KIND_BACKPRESSURE, 1)
      .then(upstreamPush)
      .expect(and { invariant, not(s.pulled) })
      .then(targetAcks).then(popStageQueue).then(handleCurrent)
      .expect(and { invariant, s.pulled, s.sentData == [1] })
      .then(targetAcks).then(popStageQueue).then(handleCurrent)
      .then(upstreamPush)
      .expect(and { invariant, s.sentData == [1, 2], s.pulled })

  run otherMessagesIgnoredTest =
    initWith(KIND_BACKPRESSURE, 1)
      .then(targetSendsOther).then(popStageQueue).then(handleCurrent)
      .then(upstreamPush)
      .expect(and { invariant, s.sentData == [], s.acks == 0 })

  run numericAcknowledgementComparesTheValueAcrossTypesTest =
    initWithIntAck(1)
      .then(upstreamPush)
      .then(upstreamFinish)
      .then(targetSendsLongAck(2)).then(popStageQueue).then(handleCurrent)
      .expect(and { invariant, s.sentData == [], s.buffer == [1], s.ignoredMessages == 1, s.acks == 0 })
      .then(targetSendsLongAck(1)).then(popStageQueue).then(handleCurrent)
      .expect(and { invariant, s.sentData == [1], s.acks == 1, s.completeSent == 0 })
      .then(targetSendsLongAck(2)).then(popStageQueue).then(handleCurrent)
      .expect(and { invariant, s.completeSent == 0, s.ignoredMessages == 2 })
      .then(targetSendsLongAck(1)).then(popStageQueue).then(handleCurrent)
      .expect(and { invariant, s.phase == COMPLETED, s.completeSent == 1, s.acks == 2 })

  run selectedAckTypeMatchesConfiguredValueTest =
    initWithSelectedAck(1)
      .then(upstreamPush)
      .then(upstreamFinish)
      .then(targetSendsOther).then(popStageQueue).then(handleCurrent)
      .then(targetSendsSelectedAck(2)).then(popStageQueue).then(handleCurrent)
      .expect(and { invariant, s.sentData == [], s.buffer == [1], s.ignoredMessages == 2 })
      .then(targetSendsSelectedAck(1)).then(popStageQueue).then(handleCurrent)
      .expect(and { invariant, s.sentData == [1], s.acks == 1, s.completeSent == 0 })
      .then(targetSendsSelectedAck(1)).then(popStageQueue).then(handleCurrent)
      .expect(and { invariant, s.phase == COMPLETED, s.completeSent == 1, s.acks == 2 })

  run anyMessageCountsAsAckWithoutAckMessageTest =
    initWithAnyAck(1)
      .then(targetSendsOther).then(popStageQueue).then(handleCurrent)
      .then(upstreamPush)
      .expect(and { invariant, s.sentData == [1], s.acks == 1, s.ignoredMessages == 0 })

  run abruptTerminationSignalsFailureOnceTest =
    initWith(KIND_BACKPRESSURE, 1)
      .then(upstreamPush)
      .then(targetAcks)
      .then(abruptTermination)
      .expect(and { invariant, s.phase == ABORTED, s.failureSent == 1, s.stageQueue == [], s.buffer == [] })

  action rejectZeroInputBuffer: bool = all {
    not(isValidInputBuffer(0)),
    s' = s,
  }

  run zeroInputBufferRejectedTest =
    initWith(KIND_BACKPRESSURE, 1)
      .then(rejectZeroInputBuffer)
      .expect(and { not(isValidInputBuffer(0)), isValidInputBuffer(1) })

  // --- Negative-control runs ---
  run bugCompleteStageBeforeSignalFlagTest =
    initWith(KIND_PLAIN, 1)
      .then(bugCompleteStageBeforeSignalFlag)
      .expect(not(atMostOneTerminalSignal) and not(invariant))

  run bugSendWithoutAckCreditTest =
    initWith(KIND_BACKPRESSURE, 2)
      .then(upstreamPush)
      .then(bugSendWithoutAckCredit)
      .expect(not(backpressureSendsOnlyWithAckCredit) and not(invariant))

  run bugForgetPullOnAckWhenFullTest =
    initWith(KIND_BACKPRESSURE, 1)
      .then(upstreamPush)
      .then(bugForgetPullOnAckWhenFull)
      .expect(not(pullResumesUnlessBufferFull) and not(invariant))

  run bugCompleteBeforeBufferDrainedTest =
    initWith(KIND_BACKPRESSURE, 2)
      .then(upstreamPush)
      .then(bugCompleteBeforeBufferDrained)
      .expect(not(completionOnlyAfterAllElementsForwarded) and not(invariant))

  run bugFailWithoutFailureMessageTest =
    initWith(KIND_PLAIN, 1)
      .then(upstreamPush)
      .then(bugFailWithoutFailureMessage)
      .expect(not(stoppedStageSentTerminalSignal) and not(invariant))

  run bugIgnoreTargetTerminatedTest =
    initWith(KIND_PLAIN, 1)
      .then(targetTerminates).then(popStageQueue)
      .then(bugIgnoreTargetTerminated)
      .expect(not(targetTerminationStopsStage) and not(invariant))

  run bugIgnoreOtherWithoutAckMessageTest =
    initWithAnyAck(1)
      .then(targetSendsOther).then(popStageQueue)
      .then(bugIgnoreOtherWithoutAckMessage)
      .expect(not(anyMessageIsAckWithoutAckMessage) and not(invariant))

  run bugAcceptZeroInputBufferTest =
    initWith(KIND_BACKPRESSURE, 1)
      .then(bugAcceptZeroInputBuffer)
      .expect(not(inputBufferPositive) and not(invariant))

  run bugSilentAbruptStopTest =
    initWith(KIND_BACKPRESSURE, 1)
      .then(upstreamPush)
      .then(bugSilentAbruptStop)
      .expect(not(stoppedStageSentTerminalSignal) and not(invariant))
}
