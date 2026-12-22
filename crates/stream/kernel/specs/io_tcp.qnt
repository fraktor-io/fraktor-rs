// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room Quint specification of the TCP connection stage: outbound connect,
// write coalescing with a single in-flight write, half-close and full-close, abort on
// failure and upstream finish before the connection exists
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Written from the Pekko main code and tests only:
//   - stream/src/main/scala/org/apache/pekko/stream/impl/io/TcpStages.scala:252-520
//   - stream/src/main/scala/org/apache/pekko/stream/scaladsl/Tcp.scala:1-412
//
// Rust-specific abnormal transitions (owner 2026-12-10):
//   (1) a write sent and not yet acknowledged defers the close until the ack (closePending),
//   (2) an upstream finish queued before the connection exists sends nothing, and the close
//       is issued when the connection arrives (no use of a missing connection),
//   (3) a WriteAck callback that finds buffered bytes sends them as the single next write.
module io_tcp {
  pure val MAX_BUFFERED = 2

  // close command: 0 = none, 1 = ConfirmedClose, 2 = Close, 3 = Abort
  // TcpStages.scala:403-424 — the close command chosen when upstream finishes
  pure def upstreamFinishCommand(downstreamClosed: bool, halfClose: bool): int =
    if (downstreamClosed or not(halfClose)) 2 else 1

  // TcpStages.scala:426-441 — what a non-failure downstream cancel sends
  // 2 = Close, 4 = ResumeReading, 0 = nothing yet
  pure def downstreamCancelCommand(halfClose: bool, upstreamFinished: bool, writeInProgress: bool): int =
    if (halfClose) (if (upstreamFinished and not(writeInProgress)) 2 else 4)
    else if (not(writeInProgress)) 2 else 0

  // connection: 0 = connecting, 1 = connected; promise: 0 = pending, 1 = bound, 2 = failed
  type TcpState = {
    connection: int,
    halfClose: bool,
    writeInFlight: int,
    buffered: int,
    closePending: bool,
    sentClose: int,
    upstreamFinished: bool,
    downstreamClosed: bool,
    completed: bool,
    failed: bool,
    promise: int,
    promiseCompletions: int,
  }

  var st: TcpState

  val terminal: bool = st.completed or st.failed

  action init: bool = st' = {
    connection: 0, halfClose: true, writeInFlight: 0, buffered: 0, closePending: false,
    sentClose: 0, upstreamFinished: false, downstreamClosed: false, completed: false, failed: false,
    promise: 0, promiseCompletions: 0,
  }

  // Tcp.scala outgoingConnection(halfClose = false) — full close is fixed at creation
  action selectFullClose: bool = all {
    st.connection == 0, st.halfClose, not(st.upstreamFinished), not(terminal),
    st' = { ...st, halfClose: false },
  }

  // TcpStages.scala:316-331 — Connected registers; an earlier upstream finish closes now
  action connected: bool = all {
    not(terminal), st.connection == 0,
    st' = { ...st, connection: 1, promise: 1, promiseCompletions: st.promiseCompletions + 1,
            sentClose: if (st.upstreamFinished) upstreamFinishCommand(st.downstreamClosed, st.halfClose) else 0 },
  }

  // TcpStages.scala:313-315, 505-514 — a failed connect fails the stage and the promise
  action connectFails: bool = all {
    not(terminal), st.connection == 0,
    st' = { ...st, failed: true, promise: 2, promiseCompletions: st.promiseCompletions + 1 },
  }

  // TcpStages.scala:471-486 — a pushed element is written now or buffered behind the write
  action pushBytes: bool = all {
    not(terminal), st.connection == 1, not(st.upstreamFinished), st.sentClose == 0,
    st.buffered < MAX_BUFFERED,
    if (st.writeInFlight == 1)
      st' = { ...st, buffered: st.buffered + 1 }
    else
      st' = { ...st, writeInFlight: 1 },
  }

  // TcpStages.scala:373-388 — the ack sends the buffered bytes or ends the write; a pending
  // close re-runs closeConnectionUpstreamFinished, so the command reflects the read side now
  action writeAck: bool = all {
    not(terminal), st.writeInFlight == 1,
    if (st.buffered > 0)
      st' = { ...st, buffered: 0 }
    else
      st' = { ...st, writeInFlight: 0, closePending: false,
              sentClose: if (st.closePending) upstreamFinishCommand(st.downstreamClosed, st.halfClose) else st.sentClose },
  }

  // TcpStages.scala:488-489, 403-424 — upstream finish closes now or after the write
  action upstreamFinish: bool = all {
    not(terminal), not(st.upstreamFinished),
    if (st.connection == 0)
      st' = { ...st, upstreamFinished: true }
    else if (st.writeInFlight == 1)
      st' = { ...st, upstreamFinished: true, closePending: true }
    else
      st' = { ...st, upstreamFinished: true, sentClose: upstreamFinishCommand(st.downstreamClosed, st.halfClose) },
  }

  // TcpStages.scala:397 — PeerClosed completes only the read side
  action peerClosed: bool = all {
    not(terminal), st.connection == 1, not(st.downstreamClosed),
    st' = { ...st, downstreamClosed: true },
  }

  // TcpStages.scala:448-455, 426-441 — a non-failure cancel of the read side
  action downstreamCancel: bool = all {
    not(terminal), st.connection == 1, not(st.downstreamClosed),
    st' = { ...st, downstreamClosed: true,
            sentClose: if (downstreamCancelCommand(st.halfClose, st.upstreamFinished, st.writeInFlight == 1) == 2
                            and st.sentClose != 3) 2 else st.sentClose },
  }

  // TcpStages.scala:456-463, 491-500 — a failure on either side aborts the connection
  action abortOnFailure: bool = all {
    not(terminal), st.connection == 1,
    st' = { ...st, sentClose: 3, failed: true, writeInFlight: 0, buffered: 0, closePending: false },
  }

  // TcpStages.scala:395-396 — Closed or ConfirmedClosed completes the stage
  action closedEvent: bool = all {
    not(terminal), st.connection == 1, st.sentClose == 1 or st.sentClose == 2,
    st' = { ...st, completed: true },
  }

  // TcpStages.scala:390-394 — abort, error close or connection actor death fails the stage
  action connectionLost: bool = all {
    not(terminal), st.connection == 1,
    st' = { ...st, failed: true, writeInFlight: 0, buffered: 0, closePending: false },
  }

  action idle: bool = st' = st

  action step: bool = any {
    selectFullClose,
    connected,
    connectFails,
    pushBytes,
    writeAck,
    upstreamFinish,
    peerClosed,
    downstreamCancel,
    abortOnFailure,
    closedEvent,
    connectionLost,
    idle,
  }

  // --- Invariants ---
  val singleWriteInFlight = st.writeInFlight <= 1 and st.buffered <= MAX_BUFFERED
  val closeOnlyAfterWritesDrained = (st.sentClose == 1 or st.sentClose == 2) implies (st.writeInFlight == 0 and st.buffered == 0)
  val confirmedCloseOnlyInHalfClose = (st.sentClose == 1) implies st.halfClose
  val noCommandBeforeConnection = (st.connection == 0) implies (st.sentClose == 0)
  val bindingPromiseCompletedOnce = st.promiseCompletions <= 1 and ((st.connection == 0 and st.failed) implies st.promise == 2)

  val invariant = and {
    singleWriteInFlight,
    closeOnlyAfterWritesDrained,
    confirmedCloseOnlyInHalfClose,
    noCommandBeforeConnection,
    bindingPromiseCompletedOnce,
  }

  // --- Negative-control bug actions ---
  action bugSecondWriteBeforeAck: bool = all {
    not(terminal), st.connection == 1, st.writeInFlight == 1,
    st' = { ...st, writeInFlight: 2 },
  }

  action bugCloseWithWriteInFlight: bool = all {
    not(terminal), st.connection == 1, st.writeInFlight == 1, not(st.upstreamFinished),
    st' = { ...st, upstreamFinished: true, sentClose: upstreamFinishCommand(st.downstreamClosed, st.halfClose) },
  }

  action bugConfirmedCloseInFullClose: bool = all {
    not(terminal), st.connection == 1, not(st.halfClose), st.writeInFlight == 0, st.buffered == 0,
    not(st.upstreamFinished),
    st' = { ...st, upstreamFinished: true, sentClose: 1 },
  }

  action bugCloseMissingConnection: bool = all {
    not(terminal), st.connection == 0, not(st.upstreamFinished),
    st' = { ...st, upstreamFinished: true, sentClose: 2 },
  }

  action bugConnectFailKeepsPromisePending: bool = all {
    not(terminal), st.connection == 0,
    st' = { ...st, failed: true },
  }

  action mutantStep: bool = any { step, bugCloseWithWriteInFlight }

  // --- Positive witness runs ---
  run halfCloseAfterWriteAckTest =
    init
      .then(connected)
      .then(pushBytes)
      .then(pushBytes)
      .then(upstreamFinish)
      .then(writeAck)
      .then(writeAck)
      .then(peerClosed)
      .then(closedEvent)
      .expect(and {
        invariant,
        st.completed,
        st.sentClose == 1,
        upstreamFinishCommand(false, true) == 1,
        upstreamFinishCommand(true, true) == 2,
        upstreamFinishCommand(false, false) == 2,
      })

  run peerClosedDuringPendingCloseTest =
    init
      .then(connected)
      .then(pushBytes)
      .then(upstreamFinish)
      .then(peerClosed)
      .then(writeAck)
      .then(closedEvent)
      .expect(and { invariant, st.completed, st.sentClose == 2 })

  // TcpStages.scala:426-441, 373-388 — in full-close a cancel during a write sends nothing and the
  // WriteAck does not close either; the Close is sent when upstream finishes
  run fullCloseCancelDuringWriteDefersCloseTest =
    init
      .then(selectFullClose)
      .then(connected)
      .then(pushBytes)
      .then(downstreamCancel)
      .then(writeAck)
      .then(pushBytes)
      .then(writeAck)
      .then(upstreamFinish)
      .then(closedEvent)
      .expect(and { invariant, st.completed, st.sentClose == 2 })

  // TcpStages.scala:426-438 — after ConfirmedClose a non-failure cancel of the read side sends Close
  run upstreamFinishThenCancelSendsCloseTest =
    init
      .then(connected)
      .then(upstreamFinish)
      .then(downstreamCancel)
      .then(closedEvent)
      .expect(and { invariant, st.completed, st.sentClose == 2 })

  run fullCloseTest =
    init
      .then(selectFullClose)
      .then(connected)
      .then(pushBytes)
      .then(writeAck)
      .then(upstreamFinish)
      .then(closedEvent)
      .expect(and { invariant, st.completed, st.sentClose == 2 })

  run upstreamFinishBeforeConnectTest =
    init
      .then(selectFullClose)
      .then(upstreamFinish)
      .then(connected)
      .then(closedEvent)
      .expect(and { invariant, st.completed, st.sentClose == 2 })

  run downstreamCancelThenUpstreamFinishTest =
    init
      .then(connected)
      .then(downstreamCancel)
      .then(upstreamFinish)
      .then(closedEvent)
      .expect(and {
        invariant,
        st.completed,
        st.sentClose == 2,
        downstreamCancelCommand(true, false, false) == 4,
        downstreamCancelCommand(true, true, false) == 2,
        downstreamCancelCommand(false, false, true) == 0,
        downstreamCancelCommand(false, false, false) == 2,
      })

  run failureAbortsConnectionTest =
    init
      .then(connected)
      .then(pushBytes)
      .then(abortOnFailure)
      .expect(and { invariant, st.failed, st.sentClose == 3 })

  run connectFailureFailsPromiseTest =
    init
      .then(connectFails)
      .expect(and { invariant, st.failed, st.promise == 2 })

  run remoteAbortFailsStageTest =
    init
      .then(connected)
      .then(pushBytes)
      .then(connectionLost)
      .expect(and { invariant, st.failed, st.writeInFlight == 0 })

  // --- Negative-control runs ---
  run bugSecondWriteBeforeAckTest =
    init
      .then(connected)
      .then(pushBytes)
      .then(bugSecondWriteBeforeAck)
      .expect(not(singleWriteInFlight) and not(invariant))

  run bugCloseWithWriteInFlightTest =
    init
      .then(connected)
      .then(pushBytes)
      .then(bugCloseWithWriteInFlight)
      .expect(not(closeOnlyAfterWritesDrained) and not(invariant))

  run bugConfirmedCloseInFullCloseTest =
    init
      .then(selectFullClose)
      .then(connected)
      .then(bugConfirmedCloseInFullClose)
      .expect(not(confirmedCloseOnlyInHalfClose) and not(invariant))

  run bugCloseMissingConnectionTest =
    init
      .then(bugCloseMissingConnection)
      .expect(not(noCommandBeforeConnection) and not(invariant))

  run bugConnectFailKeepsPromisePendingTest =
    init
      .then(bugConnectFailKeepsPromisePending)
      .expect(not(bindingPromiseCompletedOnce) and not(invariant))
}
