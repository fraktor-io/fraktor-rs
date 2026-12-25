// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
module remote_reliable_delivery {
  // st.phase tracks reliable_delivery::reliable_delivery_supervisor::DeliveryPhase. Gated carries writerTerminated and earlyUngate.
  // Pekko v2.0.0 `Endpoint.scala:236-585` and `ReliableDeliverySupervisorSpec.scala`.
  pure val CAPACITY: int = 4
  pure val RESEND_LIMIT: int = 4
  pure val RETRY_GATE_MS: int = 5
  pure val BAILOUT_MS: int = 10
  type State = {
    phase: str, writerTerminated: bool, earlyUngate: bool, writerId: int, uid: int, uidConfirmed: bool,
    hasHandle: bool, seqCounter: int, nonAcked: List[int], lastForwarded: List[int], nowMs: int,
    bailoutAt: int, lastUngateDelay: int, quarantined: bool, maxSilenceScheduled: bool, postStopped: bool,
    ackedWithWrongUid: bool, droppedOnReconnect: bool, ungatedPastBailout: bool,
  }
  var st: State
  pure def dropUpTo(xs: List[int], cumAck: int): List[int] = xs.foldl([], (acc, s) => if (s > cumAck) acc.append(s) else acc)
  pure def takeLimit(xs: List[int], limit: int): List[int] = xs.foldl([], (acc, s) => if (acc.length() < limit) acc.append(s) else acc)
  action initWith(initialUid: int): bool = {
    st' = {
      phase: "Active", writerTerminated: false, earlyUngate: false, writerId: 1, uid: initialUid,
      uidConfirmed: initialUid != 0, hasHandle: initialUid != 0, seqCounter: 0, nonAcked: [],
      lastForwarded: [], nowMs: 0, bailoutAt: -1, lastUngateDelay: -1, quarantined: false,
      maxSilenceScheduled: false, postStopped: false, ackedWithWrongUid: false, droppedOnReconnect: false, ungatedPastBailout: false,
    }
  }
  action init: bool = initWith(1)
  action advance(delta: int): bool = all { delta > 0, st.nowMs < 40, st' = { ...st, nowMs: st.nowMs + delta, lastForwarded: [] } }
  action sendSys: bool = {
    val nextBuf = st.nonAcked.append(st.seqCounter)
    val wakes = st.phase == "Idle"
    val forward = (st.phase == "Active" or wakes) and st.uidConfirmed and nextBuf.length() <= RESEND_LIMIT
    all {
      not(st.quarantined), st.phase == "Active" or st.phase == "Gated" or st.phase == "Idle", st.nonAcked.length() < CAPACITY,
      st' = {
        ...st, phase: if (wakes) "Active" else st.phase, writerTerminated: if (wakes) false else st.writerTerminated,
        earlyUngate: if (wakes) false else st.earlyUngate, writerId: if (wakes) st.writerId + 1 else st.writerId,
        seqCounter: st.seqCounter + 1, nonAcked: nextBuf, lastForwarded: if (forward) [st.seqCounter] else [],
        maxSilenceScheduled: if (wakes) false else st.maxSilenceScheduled,
      },
    }
  }
  action ackFromReader(readerUid: int, cumAck: int): bool = {
    val maxSeq = if (st.nonAcked.length() > 0) st.nonAcked[st.nonAcked.length() - 1] else -1
    val uidMatches = st.uidConfirmed and st.uid == readerUid
    val accept = uidMatches and cumAck <= maxSeq
    all {
      not(st.quarantined), st.phase == "Active", st.nonAcked.length() > 0,
      st' = { ...st, nonAcked: if (accept) dropUpTo(st.nonAcked, cumAck) else st.nonAcked, lastForwarded: [], ackedWithWrongUid: st.ackedWithWrongUid or (accept and not(uidMatches)) },
    }
  }
  action gotUid(receivedUid: int): bool = {
    val uidChanged = st.uid != 0 and st.uid != receivedUid
    val nextBuf = if (uidChanged) [] else st.nonAcked
    all {
      not(st.quarantined), st.phase == "Active", receivedUid > 0,
      st' = { ...st, uid: receivedUid, uidConfirmed: true, seqCounter: if (uidChanged) 0 else st.seqCounter, nonAcked: nextBuf, lastForwarded: takeLimit(nextBuf, RESEND_LIMIT), bailoutAt: -1 },
    }
  }
  action writerFailed: bool = all {
    not(st.quarantined), st.phase == "Active",
    st' = { ...st, phase: "Gated", writerTerminated: false, earlyUngate: false, uidConfirmed: false, hasHandle: false, lastForwarded: [], bailoutAt: if (st.nonAcked.length() > 0 and st.bailoutAt < 0) st.nowMs + BAILOUT_MS else st.bailoutAt },
  }
  action writerTerminatedEvent: bool = all {
    not(st.quarantined), st.phase == "Active" or (st.phase == "Gated" and not(st.writerTerminated)) or st.phase == "FlushWait",
    st' = {
      ...st, phase: if (st.phase == "Active") "Idle" else if (st.phase == "FlushWait") "Stopped" else "Gated",
      writerTerminated: st.phase == "Gated", earlyUngate: if (st.phase == "Gated") st.earlyUngate else false,
      hasHandle: if (st.phase == "Active") false else st.hasHandle, nonAcked: if (st.phase == "FlushWait") [] else st.nonAcked,
      lastForwarded: [], lastUngateDelay: if (st.phase == "Gated") (if (st.earlyUngate) 0 else RETRY_GATE_MS) else st.lastUngateDelay,
      maxSilenceScheduled: if (st.phase == "Active") true else st.maxSilenceScheduled,
    },
  }
  action ungate: bool = {
    val overdue = and { st.writerTerminated, st.nonAcked.length() > 0, st.bailoutAt >= 0, st.nowMs >= st.bailoutAt }
    val reopen = and { st.writerTerminated, st.nonAcked.length() > 0, not(overdue) }
    val toIdle = and { st.writerTerminated, st.nonAcked.length() == 0 }
    all {
      not(st.quarantined), st.phase == "Gated",
      st' = {
        ...st, phase: if (reopen) "Active" else if (toIdle) "Idle" else "Gated",
        writerTerminated: if (reopen or toIdle) false else st.writerTerminated, earlyUngate: not(st.writerTerminated),
        writerId: if (reopen) st.writerId + 1 else st.writerId, lastForwarded: [], quarantined: st.quarantined or overdue,
        maxSilenceScheduled: if (toIdle) true else if (reopen) false else st.maxSilenceScheduled,
        ungatedPastBailout: st.ungatedPastBailout or (reopen and st.bailoutAt >= 0 and st.nowMs >= st.bailoutAt),
      },
    }
  }
  action reconnect: bool = {
    val preserved = st.nonAcked
    val alreadyTerm = st.phase == "Gated" and st.writerTerminated
    all {
      not(st.quarantined), st.phase == "Active" or st.phase == "Gated" or st.phase == "Idle",
      st' = {
        ...st, phase: if (st.phase == "Idle") "Idle" else "Gated",
        writerTerminated: if (st.phase == "Gated") st.writerTerminated else false,
        earlyUngate: if (alreadyTerm) st.earlyUngate else st.phase != "Idle",
        uidConfirmed: false, hasHandle: false, nonAcked: preserved, lastForwarded: [],
        lastUngateDelay: if (alreadyTerm) 0 else st.lastUngateDelay,
        droppedOnReconnect: st.droppedOnReconnect or (st.nonAcked.length() > 0 and preserved.length() == 0),
      },
    }
  }
  action resumeReading: bool = {
    val recreate = st.phase == "Idle" or (st.phase == "Gated" and st.writerTerminated)
    all {
      not(st.quarantined), st.phase == "Active" or st.phase == "Gated" or st.phase == "Idle",
      st' = {
        ...st, phase: if (recreate) "Active" else st.phase, writerTerminated: if (recreate) false else st.writerTerminated,
        earlyUngate: st.phase == "Gated" and not(st.writerTerminated), writerId: if (recreate) st.writerId + 1 else st.writerId,
        lastForwarded: [], maxSilenceScheduled: if (recreate) false else st.maxSilenceScheduled,
      },
    }
  }
  action tooLongIdle: bool = all { not(st.quarantined), st.phase == "Idle", st' = { ...st, lastForwarded: [], quarantined: true } }
  action flushAndStop: bool = {
    val immediateStop = st.phase != "Active"
    all {
      not(st.quarantined), st.phase == "Active" or st.phase == "Gated" or st.phase == "Idle",
      st' = { ...st, phase: if (immediateStop) "Stopped" else "FlushWait", writerTerminated: false, earlyUngate: false, lastForwarded: if (immediateStop) [] else takeLimit(st.nonAcked, RESEND_LIMIT) },
    }
  }
  action postStop: bool = all { not(st.postStopped), st.phase == "Stopped", st' = { ...st, nonAcked: [], lastForwarded: [], maxSilenceScheduled: false, postStopped: true } }
  action step: bool = {
    nondet u = Set(1, 2).oneOf()
    nondet ackSeq = Set(0, 1).oneOf()
    nondet dt = Set(5, 10).oneOf()
    any { sendSys, ackFromReader(u, ackSeq), gotUid(u), writerFailed, writerTerminatedEvent, ungate, reconnect, resumeReading, advance(dt), tooLongIdle, flushAndStop, postStop }
  }
  val staleAckIgnored: bool = not(st.ackedWithWrongUid)
  val reconnectPreservesBuffer: bool = not(st.droppedOnReconnect)
  val bailoutEnforcesMaxGateDuration: bool = not(st.ungatedPastBailout)
  val bufferWithinCapacity: bool = st.nonAcked.length() <= CAPACITY
  val stoppedClearsBuffer: bool = st.postStopped implies (st.nonAcked.length() == 0 and not(st.maxSilenceScheduled))
  val invariant: bool = and { staleAckIgnored, reconnectPreservesBuffer, bailoutEnforcesMaxGateDuration, bufferWithinCapacity, stoppedClearsBuffer }
  run staleAckIgnoredTest =
    initWith(1).then(gotUid(2)).then(sendSys).then(sendSys)
      .then(ackFromReader(1, 0)).expect(st.nonAcked == [0, 1]).then(ackFromReader(2, 0)).expect(st.nonAcked == [1] and invariant)
  run resumeReadingIdleAndGatedTest =
    initWith(1).then(writerTerminatedEvent).expect(st.phase == "Idle" and st.maxSilenceScheduled)
      .then(resumeReading).expect(st.phase == "Active" and st.writerId == 2 and not(st.maxSilenceScheduled))
      .then(writerFailed).then(resumeReading).expect(st.phase == "Gated" and not(st.writerTerminated) and st.earlyUngate)
      .then(writerTerminatedEvent).expect(st.phase == "Gated" and st.writerTerminated and st.lastUngateDelay == 0)
      .then(resumeReading).expect(st.phase == "Active" and st.writerId == 3 and invariant)
  run reconnectPreservesBufferTest =
    initWith(1).then(sendSys).then(sendSys)
      .then(reconnect).expect(st.phase == "Gated" and not(st.uidConfirmed) and st.nonAcked == [0, 1])
      .then(writerTerminatedEvent).then(ungate).expect(st.phase == "Active" and st.writerId == 2)
      .then(sendSys).expect(st.lastForwarded == [] and st.nonAcked == [0, 1, 2])
      .then(gotUid(1)).expect(st.uidConfirmed and st.lastForwarded == [0, 1, 2] and invariant)
      .then(writerFailed).then(writerTerminatedEvent).then(reconnect).expect(not(st.earlyUngate) and st.lastUngateDelay == 0)
  run gateBackoffAndBailoutQuarantineTest =
    initWith(1).then(sendSys).then(writerFailed).expect(st.phase == "Gated" and st.bailoutAt == BAILOUT_MS)
      .then(writerTerminatedEvent).expect(st.lastUngateDelay == RETRY_GATE_MS).then(advance(10)).then(ungate).expect(st.quarantined and invariant)
  run activeFlushWaitTest =
    initWith(1).then(sendSys).then(flushAndStop).expect(st.phase == "FlushWait" and st.lastForwarded == [0])
      .then(writerTerminatedEvent).expect(st.phase == "Stopped" and st.nonAcked == [] and invariant)
  run idleSilenceAndFlushTest =
    initWith(1).then(sendSys).then(writerFailed).then(flushAndStop).expect(st.phase == "Stopped" and st.nonAcked == [0])
      .then(postStop).expect(st.postStopped and st.nonAcked == [] and invariant)
}
