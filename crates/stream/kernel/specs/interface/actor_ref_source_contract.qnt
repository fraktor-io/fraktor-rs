// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room Quint specification of Source.actorRef (buffer, overflow strategies,
// completion / failure matchers, PoisonPill / Kill filtering, FunctionRef lifecycle)
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefSource.scala:34-203
//   - stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/ActorRefSourceSpec.scala:33-318
//
// Rust-specific abnormal transitions (owner approval 2026-12-10):
//   (1) in-flight: a message popped from the async-callback mailbox (`current`) is not yet handled.
//   (2) Drop of queued work: stopping the stage discards `mailbox` and `current` unhandled.
//   (3) Re-entry: a push inside onMessage may re-enter onPull/tryPush synchronously.
module actor_ref_source {
  pure val MAX_ELEM = 4
  pure val MAX_REQUESTED = 3
  pure val MAX_MAILBOX = 3

  // Message encoding: element > 0, PoisonPill/Kill = 0, control < 0.
  pure val MSG_POISON = 0
  pure val MSG_DRAIN = -1
  pure val MSG_IMMEDIATE = -2
  pure val MSG_FAIL = -3
  pure val NO_MSG = -9

  pure val OV_DROP_HEAD = 0
  pure val OV_DROP_TAIL = 1
  pure val OV_DROP_BUFFER = 2
  pure val OV_FAIL = 3
  pure val OV_BACKPRESSURE = 4

  pure val RUNNING = 0
  pure val COMPLETED = 1
  pure val FAILED = 2
  pure val CANCELLED = 3

  pure val BY_NONE = 0
  pure val BY_DRAIN = 1
  pure val BY_IMMEDIATE = 2
  pure val BY_CANCEL = 3
  pure val BY_FAILURE_MSG = 4
  pure val BY_OVERFLOW = 5
  pure val BY_BACKPRESSURE_UNSUPPORTED = 6

  type SrcState = {
    maxBuffer: int,
    overflow: int,
    buffer: List[int],
    mailbox: List[int],
    current: int,
    emitted: List[int],
    demand: int,
    requested: int,
    nextElem: int,
    completing: bool,
    drainLimit: int,
    phase: int,
    doneBy: int,
    refRegistered: bool,
    overflowDropped: int,
    noDemandDropped: int,
    emittedAtStop: int,
    deadLetters: int,
    warnings: int,
    failureSeen: bool,
    pushInProgress: bool,
  }

  var s: SrcState

  // ActorRefSource.scala:59-64 — maxBuffer == 0 means no buffer at all
  pure def hasBuffer(st: SrcState): bool = st.maxBuffer != 0

  // ActorRefSource.scala:92-96 + GraphStage afterPostStop — FunctionRef removed, pending callbacks dropped
  pure def stopStage(st: SrcState, phase: int, by: int): SrcState =
    { ...st, phase: phase, doneBy: by, refRegistered: false, mailbox: List(), current: NO_MSG,
      emittedAtStop: st.emitted.length(), pushInProgress: false }

  // (3) push(out, m) is in progress until the stage's next own event; a pull may re-enter meanwhile
  pure def settle(st: SrcState): SrcState = { ...st, pushInProgress: false }

  pure def pushOne(st: SrcState, m: int): SrcState =
    { ...st, emitted: st.emitted.append(m), demand: st.demand - 1, pushInProgress: true }

  // ActorRefSource.scala:185-194 — tryPush dequeues the head before push(out, msg)
  pure def tryPush(st: SrcState): SrcState =
    val pushed = if (st.demand > 0 and st.buffer.length() > 0)
      { ...pushOne(st, st.buffer.head()), buffer: st.buffer.tail() }
    else st
    if (pushed.completing and pushed.buffer.length() == 0) stopStage(pushed, COMPLETED, BY_DRAIN)
    else pushed

  // ActorRefSource.scala:128-163 — overflow strategy when the buffer is full
  pure def onOverflow(st: SrcState, m: int): SrcState =
    if (st.overflow == OV_DROP_HEAD)
      tryPush({ ...st, buffer: st.buffer.tail().append(m), overflowDropped: st.overflowDropped + 1 })
    else if (st.overflow == OV_DROP_TAIL)
      tryPush({ ...st, buffer: st.buffer.slice(0, st.buffer.length() - 1).append(m),
                overflowDropped: st.overflowDropped + 1 })
    else if (st.overflow == OV_DROP_BUFFER)
      tryPush({ ...st, buffer: [m], overflowDropped: st.overflowDropped + st.buffer.length() })
    else if (st.overflow == OV_FAIL) stopStage(st, FAILED, BY_OVERFLOW)
    else stopStage(st, FAILED, BY_BACKPRESSURE_UNSUPPORTED)

  // ActorRefSource.scala:110-178 — data element
  pure def onElement(st: SrcState, m: int): SrcState =
    if (st.completing) st
    else if (hasBuffer(st))
      if (st.buffer.length() == 0 and st.demand > 0) pushOne(st, m)
      else if (st.buffer.length() < st.maxBuffer) tryPush({ ...st, buffer: st.buffer.append(m) })
      else onOverflow(st, m)
    else if (st.demand > 0) pushOne(st, m)
    else { ...st, noDemandDropped: st.noDemandDropped + 1 }

  // ActorRefSource.scala:98-109 — failure matcher first, then completion matcher, then data
  pure def onMessage(st: SrcState, m: int): SrcState =
    if (m == MSG_FAIL) stopStage({ ...st, failureSeen: true }, FAILED, BY_FAILURE_MSG)
    else if (m == MSG_DRAIN) tryPush({ ...st, completing: true, drainLimit: st.buffer.length() })
    else if (m == MSG_IMMEDIATE) stopStage(st, COMPLETED, BY_IMMEDIATE)
    else onElement(st, m)

  pure def initial(mb: int, ov: int): SrcState = {
    maxBuffer: mb, overflow: ov, buffer: List(), mailbox: List(), current: NO_MSG, emitted: List(),
    demand: 0, requested: 0, nextElem: 1, completing: false, drainLimit: 0, phase: RUNNING,
    doneBy: BY_NONE, refRegistered: true, overflowDropped: 0, noDemandDropped: 0, emittedAtStop: 0,
    deadLetters: 0, warnings: 0, failureSeen: false, pushInProgress: false,
  }

  // Source.scala:751-761 rejects Backpressure before materializing a source.
  pure def supportsOverflow(ov: int): bool = ov != OV_BACKPRESSURE

  action initWith(mb: int, ov: int): bool = all {
    supportsOverflow(ov),
    s' = initial(mb, ov),
  }

  action rejectBackpressureStrategy(mb: int): bool = all {
    mb >= 0,
    not(supportsOverflow(OV_BACKPRESSURE)),
    s' = s,
  }

  action init: bool = {
    nondet mb = Set(0, 2).oneOf()
    nondet ov = Set(OV_DROP_HEAD, OV_DROP_TAIL, OV_DROP_BUFFER, OV_FAIL).oneOf()
    initWith(mb, ov)
  }

  // ActorRefSource.scala:73-88 — FunctionRef forwards to the async callback; removed ref → dead letters
  pure def tellTo(st: SrcState, m: int): SrcState =
    if (st.refRegistered) { ...st, mailbox: st.mailbox.append(m) }
    else { ...st, deadLetters: st.deadLetters + 1 }

  action tellElement: bool = all {
    s.nextElem <= MAX_ELEM,
    s.mailbox.length() < MAX_MAILBOX,
    s' = { ...tellTo(s, s.nextElem), nextElem: s.nextElem + 1 },
  }

  // The integer identifies the element. A Rust-owned value of another type
  // follows the same mailbox and demand transitions.
  action tellOwnedOutOfType: bool = tellElement

  action handleOwnedOutOfType: bool = handleCurrent

  // A Rust message shared with another handle still takes a slot and uses demand.
  action tellSharedOutOfType: bool = tellElement

  action handleSharedOutOfType: bool = handleCurrent

  action tellControl(m: int): bool = all {
    s.mailbox.length() < MAX_MAILBOX,
    s.deadLetters < 2,
    s' = tellTo(s, m),
  }

  // ActorRefSource.scala:79-84 — PoisonPill / Kill are logged and ignored, never reach onMessage
  action tellPoisonPill: bool = all {
    s.warnings < 2,
    s' = if (s.refRegistered) { ...s, warnings: s.warnings + 1 } else { ...s, deadLetters: s.deadLetters + 1 },
  }

  // (1) in-flight: async callback popped, handler not yet run
  action popMailbox: bool = all {
    s.phase == RUNNING,
    s.current == NO_MSG,
    s.mailbox.length() > 0,
    s' = { ...settle(s), current: s.mailbox.head(), mailbox: s.mailbox.tail() },
  }

  action handleCurrent: bool = all {
    s.phase == RUNNING,
    s.current != NO_MSG,
    s' = { ...onMessage(settle(s), s.current), current: NO_MSG },
  }

  // ActorRefSource.scala:196 — onPull → tryPush
  action requestDemand: bool = all {
    s.phase == RUNNING,
    s.requested < MAX_REQUESTED,
    s' = tryPush({ ...settle(s), demand: s.demand + 1, requested: s.requested + 1 }),
  }

  // (3) a pull that re-enters onPull → tryPush while the previous push(out, m) is still in progress
  action reentrantPull: bool = all {
    s.phase == RUNNING,
    s.pushInProgress,
    s.requested < MAX_REQUESTED,
    s' = tryPush({ ...s, demand: s.demand + 1, requested: s.requested + 1 }),
  }

  // (2) downstream cancel drops the queued mailbox and the in-flight message
  action cancelDownstream: bool = all {
    s.phase == RUNNING,
    s' = stopStage(settle(s), CANCELLED, BY_CANCEL),
  }

  action idle: bool = s' = s

  action step: bool = any {
    tellElement,
    { nondet m = Set(MSG_DRAIN, MSG_IMMEDIATE, MSG_FAIL).oneOf()
      tellControl(m) },
    tellPoisonPill,
    popMailbox,
    handleCurrent,
    requestDemand,
    reentrantPull,
    cancelDownstream,
    idle,
  }

  // --- Invariants ---
  val bufferWithinMaxBuffer = s.buffer.length() <= s.maxBuffer
  val emittedInSendOrderWithoutDuplicates =
    s.emitted.indices().forall(i => i == 0 or s.emitted[i - 1] < s.emitted[i])
  val emittedWithinDemand = s.emitted.length() <= s.requested
  val noEmissionAfterStop = s.phase != RUNNING implies s.emitted.length() == s.emittedAtStop
  val stopReleasesRefAndQueuedWork =
    s.phase != RUNNING implies (not(s.refRegistered) and s.mailbox.length() == 0 and s.current == NO_MSG)
  val drainingAcceptsNoNewElements = s.completing implies s.buffer.length() <= s.drainLimit
  val drainingCompletesOnlyWhenEmpty = s.doneBy == BY_DRAIN implies s.buffer.length() == 0
  val failStrategiesNeverDrop =
    (s.overflow == OV_FAIL or s.overflow == OV_BACKPRESSURE) implies s.overflowDropped == 0
  val failureMessageAlwaysFailsStage = s.failureSeen implies s.doneBy == BY_FAILURE_MSG
  val controlMessagesNeverEmitted =
    s.emitted.indices().forall(i => s.emitted[i] > 0) and s.buffer.indices().forall(i => s.buffer[i] > 0)

  val sourceUsesSupportedOverflow = supportsOverflow(s.overflow)

  val invariant = and {
    sourceUsesSupportedOverflow,
    bufferWithinMaxBuffer,
    emittedInSendOrderWithoutDuplicates,
    emittedWithinDemand,
    noEmissionAfterStop,
    stopReleasesRefAndQueuedWork,
    drainingAcceptsNoNewElements,
    drainingCompletesOnlyWhenEmpty,
    failStrategiesNeverDrop,
    failureMessageAlwaysFailsStage,
    controlMessagesNeverEmitted,
  }

  // --- Negative-control bug actions ---
  action bugAcceptBackpressure: bool =
    s' = initial(s.maxBuffer, OV_BACKPRESSURE)

  action bugEnqueueBeyondMaxBuffer: bool = all {
    s.phase == RUNNING,
    s.buffer.length() >= s.maxBuffer,
    s' = { ...s, buffer: s.buffer.append(s.nextElem), nextElem: s.nextElem + 1 },
  }

  // (3) push(out, head) before dequeuing it; a pull re-entering during that push sees the same head
  action bugPushBeforeDequeue: bool = all {
    s.phase == RUNNING,
    s.buffer.length() > 0,
    s.requested < MAX_REQUESTED,
    s' = { ...settle(s), emitted: s.emitted.append(s.buffer.head()), requested: s.requested + 1,
           pushInProgress: true },
  }

  // (2) stopping keeps the FunctionRef registered and the queued mailbox alive
  action bugKeepQueuedWorkAfterStop: bool = all {
    s.phase == RUNNING,
    s.mailbox.length() > 0,
    s' = { ...s, phase: CANCELLED, doneBy: BY_CANCEL, emittedAtStop: s.emitted.length() },
  }

  action bugPoisonPillAsElement: bool = all {
    s.phase == RUNNING,
    s' = { ...s, emitted: s.emitted.append(MSG_POISON), requested: s.requested + 1 },
  }

  action bugDrainAcceptsNewElement: bool = all {
    s.phase == RUNNING,
    s.completing,
    s' = { ...s, buffer: s.buffer.append(s.nextElem), nextElem: s.nextElem + 1 },
  }

  action bugFailStrategyDropsHead: bool = all {
    s.phase == RUNNING,
    s.overflow == OV_FAIL,
    s.buffer.length() > 0,
    s' = { ...s, buffer: s.buffer.tail().append(s.nextElem), nextElem: s.nextElem + 1,
           overflowDropped: s.overflowDropped + 1 },
  }

  // Immediately flushes the buffer downstream regardless of demand
  action bugImmediateFlushesBuffer: bool = all {
    s.phase == RUNNING,
    s.buffer.length() > 0,
    s' = stopStage({ ...s, emitted: s.emitted.concat(s.buffer), buffer: List() }, COMPLETED, BY_IMMEDIATE),
  }

  // failure message is treated as a Draining completion
  action bugFailureMessageCompletes: bool = all {
    s.phase == RUNNING,
    s.current == MSG_FAIL,
    s' = { ...tryPush({ ...s, completing: true, drainLimit: s.buffer.length(), failureSeen: true }), current: NO_MSG },
  }

  action mutantStep: bool = any { step, bugEnqueueBeyondMaxBuffer, bugAcceptBackpressure }

  // --- Positive witness runs ---
  run ownedOutOfTypeElementFollowsDemandTest =
    initWith(2, OV_FAIL)
      .then(tellOwnedOutOfType).then(popMailbox).then(handleOwnedOutOfType)
      .then(requestDemand)
      .then(requestDemand)
      .then(tellElement).then(popMailbox).then(handleCurrent)
      .expect(and { invariant, s.emitted == [1, 2] })

  run sharedOutOfTypeElementFollowsDemandTest =
    initWith(2, OV_FAIL)
      .then(tellSharedOutOfType).then(popMailbox).then(handleSharedOutOfType)
      .then(requestDemand)
      .then(requestDemand)
      .then(tellElement).then(popMailbox).then(handleCurrent)
      .expect(and { invariant, s.emitted == [1, 2] })

  run emitReceivedMessagesTest =
    initWith(10, OV_FAIL)
      .then(requestDemand)
      .then(requestDemand)
      .then(tellElement)
      .then(popMailbox)
      .then(handleCurrent)
      .then(tellElement)
      .then(popMailbox)
      .then(handleCurrent)
      .then(tellElement)
      .then(popMailbox)
      .then(handleCurrent)
      .expect(and { invariant, s.emitted == [1, 2], s.buffer == [3] })

  run dropHeadKeepsNewestTest =
    initWith(2, OV_DROP_HEAD)
      .then(tellElement).then(popMailbox).then(handleCurrent)
      .then(tellElement).then(popMailbox).then(handleCurrent)
      .then(tellElement).then(popMailbox).then(handleCurrent)
      .then(requestDemand).then(requestDemand)
      .expect(and { invariant, s.emitted == [2, 3], s.overflowDropped == 1 })

  run dropTailAndDropBufferTest =
    initWith(2, OV_DROP_TAIL)
      .then(tellElement).then(popMailbox).then(handleCurrent)
      .then(tellElement).then(popMailbox).then(handleCurrent)
      .then(tellElement).then(popMailbox).then(handleCurrent)
      .expect(and { invariant, s.buffer == [1, 3] })
      .then(requestDemand).then(requestDemand)
      .expect(and { invariant, s.emitted == [1, 3], s.overflowDropped == 1 })
      .then(initWith(2, OV_DROP_BUFFER))
      .then(tellElement).then(popMailbox).then(handleCurrent)
      .then(tellElement).then(popMailbox).then(handleCurrent)
      .then(tellElement).then(popMailbox).then(handleCurrent)
      .expect(and { invariant, s.buffer == [3], s.overflowDropped == 2 })
      .then(requestDemand)
      .expect(and { invariant, s.emitted == [3], s.overflowDropped == 2 })

  run overflowFailTest =
    initWith(2, OV_FAIL)
      .then(tellElement).then(popMailbox).then(handleCurrent)
      .then(tellElement).then(popMailbox).then(handleCurrent)
      .then(tellElement).then(popMailbox).then(handleCurrent)
      .expect(and { invariant, s.phase == FAILED, s.doneBy == BY_OVERFLOW })

  run backpressureStrategyUnsupportedTest =
    initWith(2, OV_FAIL)
      .then(rejectBackpressureStrategy(0))
      .then(rejectBackpressureStrategy(2))
      .expect(invariant)

  run drainingCompletionEmitsBufferedThenCompletesTest =
    initWith(2, OV_DROP_BUFFER)
      .then(tellElement).then(popMailbox).then(handleCurrent)
      .then(tellElement).then(popMailbox).then(handleCurrent)
      .then(tellControl(MSG_DRAIN)).then(popMailbox).then(handleCurrent)
      .then(tellElement).then(popMailbox).then(handleCurrent)
      .expect(and { invariant, s.phase == RUNNING, s.buffer == [1, 2] })
      .then(requestDemand)
      .then(requestDemand)
      .expect(and { invariant, s.emitted == [1, 2], s.phase == COMPLETED, s.doneBy == BY_DRAIN })

  run immediateCompletionDiscardsBufferTest =
    initWith(2, OV_FAIL)
      .then(tellElement).then(popMailbox).then(handleCurrent)
      .then(tellElement).then(popMailbox).then(handleCurrent)
      .then(tellControl(MSG_IMMEDIATE)).then(popMailbox).then(handleCurrent)
      .expect(and { invariant, s.phase == COMPLETED, s.doneBy == BY_IMMEDIATE, s.emitted == [] })

  run failureMessageFailsStageTest =
    initWith(2, OV_FAIL)
      .then(tellControl(MSG_FAIL)).then(popMailbox).then(handleCurrent)
      .expect(and { invariant, s.phase == FAILED, s.doneBy == BY_FAILURE_MSG })

  run poisonPillIgnoredThenElementEmittedTest =
    initWith(2, OV_FAIL)
      .then(requestDemand)
      .then(tellPoisonPill)
      .then(tellElement).then(popMailbox).then(handleCurrent)
      .then(tellControl(MSG_DRAIN)).then(popMailbox).then(handleCurrent)
      .expect(and { invariant, s.warnings == 1, s.emitted == [1], s.phase == COMPLETED })

  run zeroBufferDropsWithoutDemandTest =
    initWith(0, OV_FAIL)
      .then(tellElement).then(popMailbox).then(handleCurrent)
      .then(requestDemand)
      .then(tellElement).then(popMailbox).then(handleCurrent)
      .expect(and { invariant, s.noDemandDropped == 1, s.emitted == [2], s.phase == RUNNING })

  run cancelDropsQueuedAndInFlightThenDeadLettersTest =
    initWith(2, OV_FAIL)
      .then(tellElement)
      .then(tellElement)
      .then(popMailbox)
      .then(cancelDownstream)
      .then(tellElement)
      .expect(and { invariant, s.phase == CANCELLED, s.mailbox == [], s.current == NO_MSG,
                    s.deadLetters == 1, s.emitted == [] })

  run sequentialPullsPushEachElementOnceTest =
    initWith(2, OV_FAIL)
      .then(tellElement).then(popMailbox).then(handleCurrent)
      .then(tellElement).then(popMailbox).then(handleCurrent)
      .then(requestDemand)
      .then(requestDemand)
      .expect(and { invariant, s.emitted == [1, 2], s.buffer == [] })

  run reentrantPullDuringPushPushesEachElementOnceTest =
    initWith(2, OV_FAIL)
      .then(tellElement).then(popMailbox).then(handleCurrent)
      .then(tellElement).then(popMailbox).then(handleCurrent)
      .then(requestDemand)
      .expect(and { invariant, s.pushInProgress, s.emitted == [1], s.buffer == [2] })
      .then(reentrantPull)
      .expect(and { invariant, s.emitted == [1, 2], s.buffer == [] })

  // --- Negative-control runs ---
  run bugEnqueueBeyondMaxBufferTest =
    initWith(0, OV_FAIL)
      .then(bugEnqueueBeyondMaxBuffer)
      .expect(not(bufferWithinMaxBuffer) and not(invariant))

  run bugDoublePushOnReentrantPullTest =
    initWith(2, OV_FAIL)
      .then(tellElement).then(popMailbox).then(handleCurrent)
      .then(tellElement).then(popMailbox).then(handleCurrent)
      .then(bugPushBeforeDequeue)
      .then(reentrantPull)
      .expect(not(emittedInSendOrderWithoutDuplicates) and not(invariant))

  run bugKeepQueuedWorkAfterStopTest =
    initWith(2, OV_FAIL)
      .then(tellElement)
      .then(bugKeepQueuedWorkAfterStop)
      .expect(not(stopReleasesRefAndQueuedWork) and not(invariant))

  run bugPoisonPillAsElementTest =
    initWith(2, OV_FAIL)
      .then(bugPoisonPillAsElement)
      .expect(not(controlMessagesNeverEmitted) and not(invariant))

  run bugDrainAcceptsNewElementTest =
    initWith(2, OV_FAIL)
      .then(tellElement).then(popMailbox).then(handleCurrent)
      .then(tellControl(MSG_DRAIN)).then(popMailbox).then(handleCurrent)
      .then(bugDrainAcceptsNewElement)
      .expect(not(drainingAcceptsNoNewElements) and not(invariant))

  run bugImmediateFlushesBufferTest =
    initWith(2, OV_FAIL)
      .then(tellElement).then(popMailbox).then(handleCurrent)
      .then(bugImmediateFlushesBuffer)
      .expect(not(emittedWithinDemand) and not(invariant))

  run bugFailureMessageCompletesTest =
    initWith(2, OV_FAIL)
      .then(tellControl(MSG_FAIL)).then(popMailbox)
      .then(bugFailureMessageCompletes)
      .expect(not(failureMessageAlwaysFailsStage) and not(invariant))

  run bugFailStrategyDropsHeadTest =
    initWith(2, OV_FAIL)
      .then(tellElement).then(popMailbox).then(handleCurrent)
      .then(bugFailStrategyDropsHead)
      .expect(not(failStrategiesNeverDrop) and not(invariant))

  run bugAcceptBackpressureTest =
    initWith(2, OV_FAIL)
      .then(bugAcceptBackpressure)
      .expect(not(sourceUsesSupportedOverflow) and not(invariant))
}
