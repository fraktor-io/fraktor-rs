// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

// What a stream sees of a connection whose socket belongs to a Tokio task, and what its peer sees.
// The peer is a real socket. Three choices keep a run the same on every operating system: the peer
// resets the connection only while nothing is unread, and the stream then sends no write and no Close;
// the stream closes only while nothing is unread, because the system resets the peer otherwise;
// and nobody looks at the peer after an abort with a write in flight, because macOS sometimes loses
// the reset behind a full buffer.
//
// The stream may leave at any time, and the runtime may stop at any time. A connection that is bound
// to its stream ends with it. One that has met a close during a write goes on without the stream: it
// finishes the write, and a half-close then waits for the peer. The reports that it makes after that
// stay in `seen`, though nobody can read them. Pekko has no such runtime; its actor system stops the
// connection in the same way, with postStop.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:109-207, actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:253-361, actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:372-434, stream/src/main/scala/org/apache/pekko/stream/impl/io/TcpStages.scala:336-441
// spec: actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala:313-361, actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala:387-633, actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala:745-757
// Differences: none.
module tokio_tcp_connection_rules {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TcpStages.scala:390-397
  type Report = NoReport | PeerClosed | ConfirmedClosed | Closed | Aborted | ErrorClosed

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TcpStages.scala:354-401
  type Contract = {
    accepted: int, refused: int, acks: int, received: int, report: Report, asked: bool, violated: bool,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:50-54
  pure val initial: Contract =
    { accepted: 0, refused: 0, acks: 0, received: 0, report: NoReport, asked: false, violated: false }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:388-402
  pure def isOver(c: Contract): bool = not(c.report.in(Set(NoReport, PeerClosed)))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:179-182
  pure def accept(c: Contract): Contract =
    { ...c, accepted: c.accepted + 1, violated: c.violated or isOver(c) or c.accepted != c.acks }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:174-177
  pure def refuse(c: Contract): Contract =
    { ...c, refused: c.refused + 1, violated: c.violated or c.accepted == c.acks }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TcpStages.scala:373-388
  pure def ack(c: Contract): Contract =
    { ...c, acks: c.acks + 1, violated: c.violated or isOver(c) or c.accepted == c.acks }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:253-256
  pure def ask(c: Contract): Contract = { ...c, asked: true }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:263-291
  pure def receive(c: Contract): Contract =
    { ...c, received: c.received + 1, asked: false, violated: c.violated or isOver(c) or not(c.asked) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:388-434
  pure def tell(c: Contract, report: Report): Contract =
    { ...c, report: report, violated: c.violated or isOver(c) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:326-343
  pure def contractHolds(c: Contract): bool = and {
    not(c.violated),
    c.report.in(Set(Closed, ConfirmedClosed)) implies c.acks == c.accepted,
  }
}

module tokio_tcp_connection_boundary {
  import tokio_tcp_connection_rules as contract
  import tokio_tcp_connection_rules.contractHolds

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:126-148
  type Closing = NoClose | FullClose | HalfClose

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala:463-476
  type Peer = SeesOpen | SeesEnd | SeesReset

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:404-419
  type Task = Serving | Ended

  // fraktor-added: what the stream has seen, what the socket has seen, and what the peer has done.
  // `held` is the stream that still has its port, and `outlives` a connection that no longer ends with it.
  type State = {
    seen: contract::Contract, closing: Closing, outputEnded: bool, peerEnded: bool,
    unread: bool, peerFin: bool, peerGone: bool, peer: Peer,
    held: bool, outlives: bool, task: Task,
  }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:50-57
  pure val initial: State = {
    seen: contract::initial, closing: NoClose, outputEnded: false, peerEnded: false,
    unread: false, peerFin: false, peerGone: false, peer: SeesOpen,
    held: true, outlives: false, task: Serving,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:69
  pure def isWriting(s: State): bool = s.seen.accepted > s.seen.acks

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:346-348
  pure def finished(s: State, report: contract::Report): State = {
    ...s, seen: contract::tell(s.seen, report), closing: NoClose, task: Ended,
    peer: if (s.peer == SeesOpen) SeesEnd else s.peer,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:372-386
  pure def cut(s: State): State = {
    ...s, closing: NoClose, task: Ended,
    peer: if (s.peer == SeesOpen and not(s.peerGone) and not(isWriting(s))) SeesReset else s.peer,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:331-343
  pure def closed(s: State, how: Closing): State =
    if (how == FullClose) finished(s, contract::Closed)
    else if (s.peerEnded) finished({ ...s, outputEnded: true }, contract::ConfirmedClosed)
    else { ...s, outputEnded: true, closing: NoClose, peer: if (s.peerGone) s.peer else SeesEnd }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:297-302
  pure def endOfInput(s: State): State =
    if (s.outputEnded) finished({ ...s, peerEnded: true }, contract::ConfirmedClosed)
    else { ...s, seen: { ...contract::tell(s.seen, contract::PeerClosed), asked: false }, peerEnded: true, closing: NoClose }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:350-353
  pure def failed(s: State): State =
    { ...s, seen: contract::tell(s.seen, contract::ErrorClosed), closing: NoClose, task: Ended }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:326-330
  pure def closeWhenWritten(s: State, how: Closing): State =
    if (isWriting(s)) { ...s, closing: how, outlives: true } else closed(s, how)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:404-419
  pure def isLive(s: State): bool = s.task == Serving

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:109-157
  pure def isServed(s: State): bool = isLive(s) and s.held

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:169-182
  pure def canWrite(s: State): bool =
    isServed(s) and not(isWriting(s)) and not(s.outputEnded) and not(s.peerGone)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:326-343
  pure def canClose(s: State): bool = isServed(s) and s.closing == NoClose

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:71-90
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala:180-204
  action smallWrite: bool = all {
    canWrite(state),
    state' = { ...state, seen: contract::ack(contract::accept(state.seen)) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala:313-339
  action bigWrite: bool = all {
    canWrite(state),
    state' = { ...state, seen: contract::accept(state.seen) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala:341-349
  action secondWrite: bool = all {
    isServed(state), isWriting(state), state.closing == NoClose,
    state' = { ...state, seen: contract::refuse(state.seen) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:134-137
  action peerDrains: bool = all {
    isLive(state), isWriting(state),
    val written = { ...state, seen: contract::ack(state.seen) }
    state' = if (state.closing == NoClose) written else closed(written, state.closing),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:253-307
  action resume: bool = all {
    isServed(state), not(state.seen.asked), not(state.peerEnded),
    val asked = { ...state, seen: contract::ask(state.seen) }
    state' =
      if (state.unread) { ...asked, seen: contract::receive(asked.seen), unread: false }
      else if (state.peerGone) failed(asked)
      else if (state.peerFin) endOfInput(asked)
      else asked,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala:387-425
  action peerSends: bool = all {
    isLive(state), not(state.peerFin), not(state.peerGone), not(state.unread), state.closing != FullClose,
    state' = if (state.seen.asked) { ...state, seen: contract::receive(state.seen) } else { ...state, unread: true },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala:569-575
  action peerEnds: bool = all {
    isLive(state), not(state.peerFin), not(state.peerGone),
    val ended = { ...state, peerFin: true }
    state' = if (state.seen.asked) endOfInput(ended) else ended,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala:605-633
  action peerResets: bool = all {
    isLive(state), not(state.peerFin), not(state.peerGone), not(state.unread),
    val gone = { ...state, peerGone: true }
    state' = if (state.seen.asked or isWriting(state)) failed(gone) else gone,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala:492-556
  action halfClose: bool = all {
    canClose(state), not(state.outputEnded),
    state' = closeWhenWritten(state, HalfClose),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala:427-452
  action fullClose: bool = all {
    canClose(state), not(state.unread), not(state.peerGone),
    state' = closeWhenWritten(state, FullClose),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:317-319
  action abort: bool = all {
    isServed(state),
    state' = { ...cut(state), seen: contract::tell(state.seen, contract::Aborted) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala:745-757
  action streamLeaves: bool = all {
    state.held,
    val left = { ...state, held: false }
    state' = if (isLive(state) and not(state.outlives)) cut(left) else left,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:404-434
  action runtimeStops: bool = all {
    isLive(state),
    state' = { ...cut(state), seen: contract::tell(state.seen, contract::ErrorClosed) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala:454-461
  action afterEnd: bool = all { not(isLive(state)), state' = state }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    smallWrite, bigWrite, secondWrite, peerDrains, resume, peerSends, peerEnds, peerResets,
    halfClose, fullClose, abort, afterEnd, streamLeaves, runtimeStops,
  }

  // fraktor-added: next-state relation of the walks to a connection that goes on without its stream. They
  // begin with a write, a close follows during that write, and only then the stream and the peer go on.
  action leaveStep: bool = any {
    all { state.seen.accepted == 0, bigWrite },
    resume,
    all { isWriting(state), halfClose },
    all { isWriting(state), fullClose },
    all { state.outlives, any { streamLeaves, peerDrains, peerSends, peerEnds, peerResets } },
    all { not(state.held), not(isWriting(state)), runtimeStops },
    afterEnd,
  }

  // fraktor-added: negative control, a second write that is accepted while one is in flight.
  action mutantSecondWrite: bool = all {
    isServed(state), isWriting(state), state.closing == NoClose,
    state' = { ...state, seen: contract::accept(state.seen) },
  }

  // fraktor-added: negative control, a close that drops the write in flight.
  action mutantCloseLosesWrite: bool = all {
    canClose(state), isWriting(state), not(state.unread), not(state.peerGone),
    state' = finished(state, contract::Closed),
  }

  // fraktor-added: negative control, an abort that the peer takes for an ordinary end.
  action mutantAbortEnds: bool = all {
    isServed(state), state.peer == SeesOpen, not(state.peerGone), not(isWriting(state)),
    state' = finished(state, contract::Aborted),
  }

  // fraktor-added: negative control, a half-close that does not wait for the peer.
  action mutantHalfCloseEnds: bool = all {
    canClose(state), not(state.outputEnded), not(state.peerEnded), not(state.peerGone), not(isWriting(state)),
    state' = finished({ ...state, outputEnded: true }, contract::ConfirmedClosed),
  }

  // fraktor-added: negative control, a half-close whose connection ends without the peer once the stream is gone.
  action mutantHalfCloseLeaves: bool = all {
    isLive(state), not(state.held), isWriting(state), state.closing == HalfClose,
    state' = { ...closed({ ...state, seen: contract::ack(state.seen) }, HalfClose), task: Ended },
  }

  // fraktor-added: negative control, a reset instead of the rest when the peer has replaced the close.
  action mutantPeerEndCuts: bool = all {
    isLive(state), not(state.held), isWriting(state), state.closing == NoClose,
    state' = cut({ ...state, seen: contract::ack(state.seen) }),
  }

  // fraktor-added: negative control, a bound connection that stays when its stream leaves.
  action mutantStreamLeavesTask: bool = all {
    isServed(state), not(state.outlives),
    state' = { ...state, held: false },
  }

  // fraktor-added: negative control, a runtime that stops without a last event.
  action mutantRuntimeStopIsSilent: bool = all {
    isServed(state),
    state' = cut(state),
  }

  // fraktor-added: negative control, a half-close that takes the reset of the peer for a success.
  action mutantResetConfirms: bool = all {
    canClose(state), not(state.outputEnded), state.peerGone,
    state' = finished({ ...state, outputEnded: true }, contract::ConfirmedClosed),
  }

  // fraktor-added: next-state relation with the first negative control.
  action mutantSecondWriteStep: bool = any { step, mutantSecondWrite }

  // fraktor-added: next-state relation with the second negative control.
  action mutantCloseLosesWriteStep: bool = any { step, mutantCloseLosesWrite }

  // fraktor-added: next-state relation with the third negative control.
  action mutantAbortEndsStep: bool = any { step, mutantAbortEnds }

  // fraktor-added: next-state relation with the fourth negative control.
  action mutantHalfCloseEndsStep: bool = any { step, mutantHalfCloseEnds }

  // fraktor-added: next-state relation with the fifth negative control.
  action mutantHalfCloseLeavesStep: bool = any { leaveStep, mutantHalfCloseLeaves }

  // fraktor-added: next-state relation with the sixth negative control.
  action mutantPeerEndCutsStep: bool = any { leaveStep, mutantPeerEndCuts }

  // fraktor-added: next-state relation with the seventh negative control.
  action mutantStreamLeavesTaskStep: bool = any { step, mutantStreamLeavesTask }

  // fraktor-added: next-state relation with the eighth negative control.
  action mutantRuntimeStopIsSilentStep: bool = any { step, mutantRuntimeStopIsSilent }

  // fraktor-added: next-state relation with the ninth negative control.
  action mutantResetConfirmsStep: bool = any { step, mutantResetConfirms }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala:463-476
  val abortResets: bool =
    (state.seen.report == contract::Aborted and state.peer == SeesEnd) implies state.outputEnded

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:297-299
  val confirmedByBothSides: bool =
    state.seen.report == contract::ConfirmedClosed implies (state.outputEnded and state.peerEnded)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:404-434
  val endsAreTold: bool =
    state.task == Ended iff (contract::isOver(state.seen) or (not(state.held) and not(state.outlives)))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:326-343
  val invariant: bool = and {
    contractHolds(state.seen),
    abortResets,
    confirmedByBothSides,
    endsAreTold,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala:523-556
  run halfCloseAfterWriteTest = init
    .then(bigWrite).then(halfClose).expect(state.peer == SeesOpen and invariant)
    .then(peerDrains).expect(state.peer == SeesEnd and state.seen.report == contract::NoReport and invariant)
    .then(peerSends).then(resume).expect(state.seen.received == 1 and invariant)
    .then(peerEnds).then(resume).expect(state.seen.report == contract::ConfirmedClosed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala:427-452
  run closeAfterWriteTest = init
    .then(bigWrite).then(secondWrite).then(fullClose).expect(state.seen.report == contract::NoReport and invariant)
    .then(peerDrains).expect(state.seen.report == contract::Closed and state.seen.acks == 1 and invariant)
    .then(afterEnd).expect(invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala:587-603
  run peerClosesFirstTest = init
    .then(peerEnds).then(resume).expect(state.seen.report == contract::PeerClosed and invariant)
    .then(smallWrite).then(halfClose).expect(state.seen.report == contract::ConfirmedClosed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala:463-476
  run abortTest = init
    .then(smallWrite).then(abort).expect(state.peer == SeesReset and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala:463-476
  run abortInWriteTest = init
    .then(bigWrite).then(abort).expect(state.seen.report == contract::Aborted and state.seen.acks == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala:605-617
  run peerResetTest = init
    .then(resume).then(peerResets).expect(state.seen.report == contract::ErrorClosed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:326-340
  run halfCloseWithoutStreamTest = init
    .then(resume).then(bigWrite).then(halfClose).then(streamLeaves).expect(isLive(state) and invariant)
    .then(peerDrains).expect(isLive(state) and state.peer == SeesEnd and invariant)
    .then(peerEnds).expect(state.seen.report == contract::ConfirmedClosed and not(isLive(state)) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:326-344
  run closeWithoutStreamTest = init
    .then(bigWrite).then(fullClose).then(streamLeaves).expect(isLive(state) and invariant)
    .then(peerDrains).expect(state.peer == SeesEnd and not(isLive(state)) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:320-325
  run peerEndWithoutStreamTest = init
    .then(resume).then(bigWrite).then(fullClose).then(streamLeaves).then(peerEnds)
    .expect(state.closing == NoClose and isLive(state) and invariant)
    .then(peerDrains).expect(state.peer == SeesOpen and isLive(state) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala:745-757
  run streamLeavesTest = init
    .then(halfClose).then(streamLeaves).expect(not(isLive(state)) and invariant)
    .then(afterEnd).expect(invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:404-434
  run runtimeStopsTest = init
    .then(runtimeStops).expect(state.seen.report == contract::ErrorClosed and state.peer == SeesReset and invariant)
    .then(streamLeaves).expect(invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:333-340
  run resetBeforeHalfCloseTest = init
    .then(peerResets).then(halfClose).expect(state.seen.report == contract::NoReport and invariant)
    .then(resume).expect(state.seen.report == contract::ErrorClosed and invariant)

  // fraktor-added: the first negative control breaks the contract.
  run mutantSecondWriteTest = init.then(bigWrite).then(mutantSecondWrite).expect(not(invariant))

  // fraktor-added: the second negative control breaks the contract.
  run mutantCloseLosesWriteTest = init.then(bigWrite).then(mutantCloseLosesWrite).expect(not(invariant))

  // fraktor-added: the third negative control breaks the invariant.
  run mutantAbortEndsTest = init.then(mutantAbortEnds).expect(not(invariant))

  // fraktor-added: the fourth negative control breaks the invariant.
  run mutantHalfCloseEndsTest = init.then(mutantHalfCloseEnds).expect(not(invariant))

  // fraktor-added: the fifth negative control breaks the invariant.
  run mutantHalfCloseLeavesTest = init
    .then(bigWrite).then(halfClose).then(streamLeaves).then(mutantHalfCloseLeaves).expect(not(invariant))

  // fraktor-added: the sixth negative control breaks the invariant.
  run mutantPeerEndCutsTest = init
    .then(resume).then(bigWrite).then(fullClose).then(peerEnds).then(streamLeaves).then(mutantPeerEndCuts)
    .expect(not(invariant))

  // fraktor-added: the seventh negative control breaks the invariant.
  run mutantStreamLeavesTaskTest = init.then(mutantStreamLeavesTask).expect(not(invariant))

  // fraktor-added: the eighth negative control breaks the invariant.
  run mutantRuntimeStopIsSilentTest = init.then(mutantRuntimeStopIsSilent).expect(not(invariant))

  // fraktor-added: the ninth negative control breaks the invariant.
  run mutantResetConfirmsTest = init.then(peerResets).then(mutantResetConfirms).expect(not(invariant))
}
