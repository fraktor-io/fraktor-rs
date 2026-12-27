// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// A delay acknowledgement gives upstream another chance to fill the TCP write buffer.
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/io/TcpStages.scala:230-231, stream/src/main/scala/org/apache/pekko/stream/impl/io/TcpStages.scala:282-286, stream/src/main/scala/org/apache/pekko/stream/impl/io/TcpStages.scala:342-388, stream/src/main/scala/org/apache/pekko/stream/impl/io/TcpStages.scala:474-489, stream/src/main/resources/reference.conf:111-145
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/io/TcpSpec.scala:128-139, stream-tests/src/test/scala/org/apache/pekko/stream/io/TcpSpec.scala:175-208
// Differences: none.
module tcp_coalesce_writes_contract {
  // fraktor-added: two probes suffice to observe rearming.
  pure val MAX_ROUNDS = 2

  // fraktor-added: three single-byte elements fit in a batch.
  pure val BUFFER_LIMIT = 3

  // fraktor-added: bound the number of input bytes.
  pure val MAX_PUSHES = 4

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TcpStages.scala:282-286
  type WritePhase = Idle | Delaying | Writing

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TcpStages.scala:383-385
  type ClosePhase = Open | ClosePending | Closed

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TcpStages.scala:342-388
  type State = {
    coalesceWrites: int, phase: WritePhase, closePhase: ClosePhase,
    buffered: int, previous: int, countdown: int,
    bytesPushed: int, inFlight: int, bytesWritten: int,
  }

  // fraktor-added: record each stimulus for replay.
  type Action = Init({ rounds: int }) | PushByte | WriteDelayAck | WriteAck | UpstreamFinish

  // fraktor-added: one connection.
  var state: State

  // fraktor-added: replay stimulus.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TcpStages.scala:342-371
  pure def flush(s: State): State =
    { ...s, phase: Writing, inFlight: s.buffered, buffered: 0, previous: 0, countdown: 0 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TcpStages.scala:373-381
  pure def start(s: State): State =
    if (s.coalesceWrites == 0 or s.buffered >= BUFFER_LIMIT) flush(s)
    else { ...s, phase: Delaying, countdown: s.coalesceWrites, previous: s.buffered }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TcpStages.scala:282-286
  action connect(rounds: int): bool = all {
    state' = { coalesceWrites: rounds, phase: Idle, closePhase: Open, buffered: 0,
      previous: 0, countdown: 0, bytesPushed: 0, inFlight: 0, bytesWritten: 0 },
    lastAction' = Init({ rounds: rounds }),
  }

  // fraktor-added: check both disabled and enabled connections.
  action init: bool = any { connect(0), connect(MAX_ROUNDS) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TcpStages.scala:474-486
  action pushByte: bool = all {
    state.closePhase == Open, state.buffered < BUFFER_LIMIT, state.bytesPushed < MAX_PUSHES,
    val s = { ...state, bytesPushed: state.bytesPushed + 1, buffered: state.buffered + 1 }
    state' = if (state.phase == Idle) start(s) else s,
    lastAction' = PushByte,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TcpStages.scala:362-371
  action writeDelayAck: bool = all {
    state.phase == Delaying,
    state' = if (state.countdown == 1 or state.previous == state.buffered or state.buffered >= BUFFER_LIMIT)
      flush(state) else { ...state, previous: state.buffered, countdown: state.countdown - 1 },
    lastAction' = WriteDelayAck,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TcpStages.scala:373-388
  action writeAck: bool = all {
    state.phase == Writing,
    val s = { ...state, inFlight: 0, bytesWritten: state.bytesWritten + state.inFlight }
    state' = if (s.buffered > 0) start(s) else
      { ...s, phase: Idle, closePhase: if (s.closePhase == ClosePending) Closed else Open },
    lastAction' = WriteAck,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TcpStages.scala:488-489
  action upstreamFinish: bool = all {
    state.closePhase == Open,
    state' = { ...state, closePhase: if (state.phase == Idle) Closed else ClosePending },
    lastAction' = UpstreamFinish,
  }

  // fraktor-added: legal interleavings only.
  action step: bool = any { pushByte, writeDelayAck, writeAck, upstreamFinish }

  // fraktor-added: an incorrect delay that misses a mandatory flush.
  action missFlush: bool = all {
    state' = { ...state, previous: state.buffered, countdown: state.countdown - 1 },
    lastAction' = WriteDelayAck,
  }

  // fraktor-added: an incorrect close with bytes outstanding.
  action prematureClose: bool = all {
    state' = { ...state, closePhase: Closed },
    lastAction' = UpstreamFinish,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TcpStages.scala:374-375
  val idleHasEmptyBuffer = state.phase == Idle implies
    (state.buffered == 0 and state.inFlight == 0 and state.countdown == 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TcpStages.scala:362-371
  val countdownWithinLimit = state.countdown >= 0 and state.countdown <= state.coalesceWrites
    and (state.phase == Delaying implies state.countdown > 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TcpStages.scala:376-381
  val disabledNeverDelays = state.coalesceWrites == 0 implies state.phase != Delaying

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TcpStages.scala:373-381
  val bytesConserved = state.bytesWritten + state.inFlight + state.buffered == state.bytesPushed

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TcpStages.scala:383-385
  val closedWaitsForFlush = state.closePhase == Closed implies
    (state.phase == Idle and state.buffered == 0 and state.inFlight == 0)

  // fraktor-added: conjunction checked at each step.
  val invariant: bool = and { idleHasEmptyBuffer, countdownWithinLimit, disabledNeverDelays, bytesConserved, closedWaitsForFlush }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TcpStages.scala:362-371
  run coalesceConsecutiveWritesTest = connect(2).then(pushByte).then(pushByte)
    .then(writeDelayAck).expect(state.phase == Delaying)
    .then(writeDelayAck).expect(state.inFlight == 2 and invariant).then(writeAck)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TcpStages.scala:362-371
  run idleFlushAfterOneRoundTest = connect(2).then(pushByte).then(writeDelayAck)
    .expect(state.inFlight == 1 and invariant).then(writeAck)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TcpStages.scala:362-371
  run thresholdFlushDuringDelayTest = connect(2).then(pushByte).then(pushByte).then(pushByte)
    .then(writeDelayAck).expect(state.inFlight == 3 and invariant).then(writeAck)

  // One round isolates exhaustion from the capacity and idle conditions.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TcpStages.scala:362-371
  run maxRoundsFlushTest = connect(1).then(pushByte).then(pushByte)
    .then(writeDelayAck).expect(state.inFlight == 2 and invariant).then(writeAck)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TcpStages.scala:476-478
  run disabledFlushesImmediatelyTest = connect(0).then(pushByte).expect(state.inFlight == 1)
    .then(pushByte).then(writeAck).expect(state.inFlight == 1 and invariant).then(writeAck)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TcpStages.scala:383-385
  run upstreamFinishDuringDelayDrainsBeforeCloseTest = connect(2).then(pushByte).then(upstreamFinish)
    .then(writeDelayAck).expect(state.closePhase == ClosePending).then(writeAck).expect(state.closePhase == Closed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TcpStages.scala:373-388
  run writeAckRearmsDelayTest = connect(2).then(pushByte).then(writeDelayAck).then(pushByte)
    .then(writeAck).expect(state.phase == Delaying and invariant).then(writeDelayAck).then(writeAck)

  // fraktor-added: delay despite an idle producer.
  run mutantSkipIdleFlushTest = connect(2).then(pushByte).then(missFlush)

  // fraktor-added: delay after the last round.
  run mutantIgnoreCountdownLimitTest = connect(1).then(pushByte).then(pushByte).then(missFlush)

  // fraktor-added: close while waiting for a probe.
  run mutantCloseDuringDelayTest = connect(2).then(pushByte).then(prematureClose)
}
