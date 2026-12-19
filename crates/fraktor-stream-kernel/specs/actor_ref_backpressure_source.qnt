// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room Quint specification of Source.actorRefWithBackpressure (single pending element,
// ack after push, overrun failure, completion / failure matchers, stop releases queued work)
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefBackpressureSource.scala:31-106
//   - stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/ActorRefBackpressureSourceSpec.scala:33-158
//
// Rust-specific abnormal transitions (owner approval 2026-12-10):
//   (1) in-flight: `current` popped from the eager stage actor mailbox, and `pending` held but not pushed.
//   (2) Drop of queued work: stopping discards `mailbox`, `current` and `pending` without sending an ack.
//   (3) Re-entry: the ack sent inside tryPush may make the producer tell the next element at once;
//       the pending slot must be cleared before the ack leaves the stage.
module actor_ref_backpressure_source {
  pure val MAX_ELEM = 4
  pure val MAX_REQUESTED = 3
  pure val MAX_MAILBOX = 3

  pure val MSG_DRAIN = -1
  pure val MSG_IMMEDIATE = -2
  pure val MSG_FAIL = -3
  pure val NO_MSG = -9

  pure val RUNNING = 0
  pure val COMPLETED = 1
  pure val FAILED = 2
  pure val CANCELLED = 3

  pure val BY_NONE = 0
  pure val BY_DRAIN = 1
  pure val BY_IMMEDIATE = 2
  pure val BY_CANCEL = 3
  pure val BY_FAILURE_MSG = 4
  pure val BY_OVERRUN = 5
  pure val ISSUE_PUSH = 1
  pure val SEND_ACK = 2

  type BpState = {
    mailbox: List[int],
    current: int,
    pending: int,
    emitted: List[int],
    demand: int,
    requested: int,
    nextElem: int,
    completing: bool,
    phase: int,
    doneBy: int,
    received: int,
    acks: int,
    emittedAtStop: int,
    refRegistered: bool,
    deadLetters: int,
    ackInFlight: bool,
    clearAfterAck: bool,
    dispatchOrder: List[int],
  }

  var s: BpState

  pure def stopStage(st: BpState, phase: int, by: int): BpState =
    { ...st, phase: phase, doneBy: by, refRegistered: false, mailbox: List(), current: NO_MSG,
      pending: NO_MSG, emittedAtStop: st.emitted.length(), ackInFlight: false, clearAfterAck: false }

  // (3) the ack has left the stage; the stage's next own event ends that window
  pure def settle(st: BpState): BpState =
    { ...st, pending: if (st.clearAfterAck) NO_MSG else st.pending, ackInFlight: false, clearAfterAck: false }

  // ActorRefBackpressureSource.scala:86-97 — push, clear the slot, then ack; complete when draining and empty
  pure def tryPush(st: BpState): BpState =
    val pushed = if (st.demand > 0 and st.pending != NO_MSG)
      { ...st, emitted: st.emitted.append(st.pending), demand: st.demand - 1, pending: NO_MSG,
        dispatchOrder: st.dispatchOrder.concat([ISSUE_PUSH, SEND_ACK]),
        acks: st.acks + 1, ackInFlight: true }
    else st
    if (pushed.completing and pushed.pending == NO_MSG) stopStage(pushed, COMPLETED, BY_DRAIN)
    else pushed

  // ActorRefBackpressureSource.scala:62-84
  pure def onMessage(st: BpState, m: int): BpState =
    if (m == MSG_FAIL) stopStage(st, FAILED, BY_FAILURE_MSG)
    else if (m == MSG_DRAIN) tryPush({ ...st, completing: true })
    else if (m == MSG_IMMEDIATE) stopStage(st, COMPLETED, BY_IMMEDIATE)
    else if (st.pending != NO_MSG) stopStage({ ...st, received: st.received + 1 }, FAILED, BY_OVERRUN)
    else tryPush({ ...st, pending: m, received: st.received + 1 })

  pure val initial: BpState = {
    mailbox: List(), current: NO_MSG, pending: NO_MSG, emitted: List(), demand: 0, requested: 0,
    nextElem: 1, completing: false, phase: RUNNING, doneBy: BY_NONE, received: 0, acks: 0,
    emittedAtStop: 0, refRegistered: true, deadLetters: 0, ackInFlight: false, clearAfterAck: false,
    dispatchOrder: List(),
  }

  action init: bool = s' = initial

  pure def tellTo(st: BpState, m: int): BpState =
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

  // ActorRefBackpressureSource.scala:99 — onPull → tryPush
  action requestDemand: bool = all {
    s.phase == RUNNING,
    s.requested < MAX_REQUESTED,
    s' = tryPush({ ...settle(s), demand: s.demand + 1, requested: s.requested + 1 }),
  }

  // (3) the producer reacts to the ack at once and its next element re-enters onMessage while the
  // ack is still in flight; the slot was cleared before the ack left, so the element is accepted
  // (messages from the producer stay FIFO, so the re-entrant one cannot overtake queued ones)
  action reentrantTell: bool = all {
    s.phase == RUNNING,
    s.ackInFlight,
    s.mailbox.length() == 0,
    s.current == NO_MSG,
    s.nextElem <= MAX_ELEM,
    s' = { ...onMessage({ ...s, ackInFlight: false }, s.nextElem), nextElem: s.nextElem + 1 },
  }

  action cancelDownstream: bool = all {
    s.phase == RUNNING,
    s' = stopStage(settle(s), CANCELLED, BY_CANCEL),
  }

  action idle: bool = s' = s

  action step: bool = any {
    tellElement,
    { nondet m = Set(MSG_DRAIN, MSG_IMMEDIATE, MSG_FAIL).oneOf()
      tellControl(m) },
    popMailbox,
    handleCurrent,
    requestDemand,
    reentrantTell,
    cancelDownstream,
    idle,
  }

  // --- Invariants ---
  val ackExactlyOncePerEmittedElement = s.acks == s.emitted.length()
  val atMostOneUnackedElementWhileRunning = s.phase == RUNNING implies s.received <= s.acks + 1
  val overrunFailureOnlyOnSecondUnackedElement = s.doneBy == BY_OVERRUN implies s.received >= s.acks + 2
  val emittedWithinDemand = s.emitted.length() <= s.requested
  val emittedInSendOrderWithoutDuplicates =
    s.emitted.indices().forall(i => i == 0 or s.emitted[i - 1] < s.emitted[i])
  val noEmissionAfterStop = s.phase != RUNNING implies s.emitted.length() == s.emittedAtStop
  val stopReleasesRefAndQueuedWork =
    s.phase != RUNNING implies (not(s.refRegistered) and s.mailbox.length() == 0 and s.current == NO_MSG
                                and s.pending == NO_MSG)
  val drainingCompletesOnlyWithoutPending =
    s.doneBy == BY_DRAIN implies s.received == s.acks
  val everyDispatchPushesBeforeAck =
    s.dispatchOrder == s.emitted.foldl(List(), (order, _) => order.concat([ISSUE_PUSH, SEND_ACK]))

  val invariant = and {
    ackExactlyOncePerEmittedElement,
    atMostOneUnackedElementWhileRunning,
    overrunFailureOnlyOnSecondUnackedElement,
    emittedWithinDemand,
    emittedInSendOrderWithoutDuplicates,
    noEmissionAfterStop,
    stopReleasesRefAndQueuedWork,
    drainingCompletesOnlyWithoutPending,
    everyDispatchPushesBeforeAck,
  }

  // --- Negative-control bug actions ---
  // (3) ack leaves before the slot is cleared; the producer's re-entrant tell then sees a full slot
  action bugAckBeforeClearingPending: bool = all {
    s.phase == RUNNING,
    s.pending != NO_MSG,
    s.requested < MAX_REQUESTED,
    s' = { ...settle(s), emitted: s.emitted.append(s.pending), requested: s.requested + 1, acks: s.acks + 1,
           ackInFlight: true, clearAfterAck: true },
  }

  action bugAckWithoutPush: bool = all {
    s.phase == RUNNING,
    s.pending != NO_MSG,
    s' = { ...s, acks: s.acks + 1 },
  }

  action bugOverwritePendingElement: bool = all {
    s.phase == RUNNING,
    s.current > 0,
    s.pending != NO_MSG,
    s' = { ...s, pending: s.current, current: NO_MSG, received: s.received + 1 },
  }

  action bugDrainCompletesWithPending: bool = all {
    s.phase == RUNNING,
    s.pending != NO_MSG,
    s' = stopStage({ ...s, completing: true }, COMPLETED, BY_DRAIN),
  }

  // (2) cancel acks the dropped pending element
  action bugAckDroppedPendingOnCancel: bool = all {
    s.phase == RUNNING,
    s.pending != NO_MSG,
    s' = stopStage({ ...s, acks: s.acks + 1 }, CANCELLED, BY_CANCEL),
  }

  // Immediately pushes the pending element without downstream demand
  action bugImmediateFlushesPending: bool = all {
    s.phase == RUNNING,
    s.pending != NO_MSG,
    s.demand == 0,
    s' = stopStage({ ...s, emitted: s.emitted.append(s.pending), acks: s.acks + 1 }, COMPLETED, BY_IMMEDIATE),
  }

  action mutantStep: bool = any { step, bugAckWithoutPush }

  // --- Positive witness runs ---
  run ownedOutOfTypeElementFollowsDemandTest =
    init
      .then(tellOwnedOutOfType).then(popMailbox).then(handleOwnedOutOfType)
      .then(requestDemand)
      .then(requestDemand)
      .then(tellElement).then(popMailbox).then(handleCurrent)
      .expect(and { invariant, s.emitted == [1, 2], s.acks == 2 })

  run sharedOutOfTypeElementFollowsDemandTest =
    init
      .then(tellSharedOutOfType).then(popMailbox).then(handleSharedOutOfType)
      .then(requestDemand)
      .then(requestDemand)
      .then(tellElement).then(popMailbox).then(handleCurrent)
      .expect(and { invariant, s.emitted == [1, 2], s.acks == 2 })

  run emitAndAckEachElementTest =
    init
      .then(requestDemand).then(requestDemand)
      .then(tellElement).then(popMailbox).then(handleCurrent)
      .then(tellElement).then(popMailbox).then(handleCurrent)
      .then(tellControl(MSG_DRAIN)).then(popMailbox).then(handleCurrent)
      .expect(and { invariant, s.emitted == [1, 2], s.acks == 2, s.phase == COMPLETED, s.doneBy == BY_DRAIN })

  run secondElementBeforeAckFailsTest =
    init
      .then(tellElement).then(tellElement)
      .then(popMailbox).then(handleCurrent)
      .then(popMailbox).then(handleCurrent)
      .expect(and { invariant, s.phase == FAILED, s.doneBy == BY_OVERRUN, s.acks == 0 })

  run failureMessageFailsStageTest =
    init
      .then(requestDemand)
      .then(tellElement).then(popMailbox).then(handleCurrent)
      .then(tellControl(MSG_FAIL)).then(popMailbox).then(handleCurrent)
      .expect(and { invariant, s.phase == FAILED, s.doneBy == BY_FAILURE_MSG, s.acks == 1 })

  run immediateCompletionTest =
    init
      .then(tellElement).then(popMailbox).then(handleCurrent)
      .then(tellControl(MSG_IMMEDIATE)).then(popMailbox).then(handleCurrent)
      .expect(and { invariant, s.phase == COMPLETED, s.doneBy == BY_IMMEDIATE, s.acks == 0 })

  run noAckForElementsAfterCompletionTest =
    init
      .then(requestDemand)
      .then(tellElement).then(popMailbox).then(handleCurrent)
      .then(tellControl(MSG_DRAIN)).then(popMailbox).then(handleCurrent)
      .then(tellElement).then(tellElement)
      .expect(and { invariant, s.phase == COMPLETED, s.acks == 1, s.deadLetters == 2 })

  run drainWaitsForPendingPushTest =
    init
      .then(tellElement).then(popMailbox).then(handleCurrent)
      .then(tellControl(MSG_DRAIN)).then(popMailbox).then(handleCurrent)
      .expect(and { invariant, s.phase == RUNNING, s.pending == 1 })
      .then(requestDemand)
      .expect(and { invariant, s.phase == COMPLETED, s.emitted == [1], s.acks == 1 })

  run reentrantTellAfterAckIsAcceptedTest =
    init
      .then(requestDemand)
      .then(tellElement).then(popMailbox).then(handleCurrent)
      .expect(and { invariant, s.ackInFlight, s.acks == 1, s.pending == NO_MSG })
      .then(reentrantTell)
      .expect(and { invariant, s.phase == RUNNING, s.pending == 2, s.received == 2, s.acks == 1 })
      .then(requestDemand)
      .expect(and { invariant, s.emitted == [1, 2], s.acks == 2, s.pending == NO_MSG })

  run cancelDropsPendingWithoutAckTest =
    init
      .then(tellElement).then(popMailbox).then(handleCurrent)
      .then(tellElement).then(popMailbox)
      .then(cancelDownstream)
      .expect(and { invariant, s.phase == CANCELLED, s.acks == 0, s.pending == NO_MSG, s.current == NO_MSG })

  // --- Negative-control runs ---
  run bugAckBeforeClearingPendingTest =
    init
      .then(tellElement).then(popMailbox).then(handleCurrent)
      .then(bugAckBeforeClearingPending)
      .then(reentrantTell)
      .expect(not(overrunFailureOnlyOnSecondUnackedElement) and not(invariant))

  run bugAckWithoutPushTest =
    init
      .then(tellElement).then(popMailbox).then(handleCurrent)
      .then(bugAckWithoutPush)
      .expect(not(ackExactlyOncePerEmittedElement) and not(invariant))

  run bugOverwritePendingElementTest =
    init
      .then(tellElement).then(popMailbox).then(handleCurrent)
      .then(tellElement).then(popMailbox)
      .then(bugOverwritePendingElement)
      .expect(not(atMostOneUnackedElementWhileRunning) and not(invariant))

  run bugDrainCompletesWithPendingTest =
    init
      .then(tellElement).then(popMailbox).then(handleCurrent)
      .then(bugDrainCompletesWithPending)
      .expect(not(drainingCompletesOnlyWithoutPending) and not(invariant))

  run bugImmediateFlushesPendingTest =
    init
      .then(tellElement).then(popMailbox).then(handleCurrent)
      .then(bugImmediateFlushesPending)
      .expect(not(emittedWithinDemand) and not(invariant))

  run bugAckDroppedPendingOnCancelTest =
    init
      .then(tellElement).then(popMailbox).then(handleCurrent)
      .then(bugAckDroppedPendingOnCancel)
      .expect(not(ackExactlyOncePerEmittedElement) and not(invariant))
}
