// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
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

// The phases of the TLS graph stage: the closing modes, the drain of accepted plaintext, the wait for the
// `close_notify` of the peer, the report of a truncation, the bound of the unwraps that ask for a wrap, and
// the release of the engine.
//
// `init` takes any live state of the shape `shaped`, and `inductive` asks one step to keep the shape and the
// rules. So `quint verify` with one step covers runs of every length. Each run begins at the real `start`.
//
// Each action of the engine is one `TlsEngineStatus` with one `TlsHandshakeStatus`, and the stage chooses
// what follows. A mutant records the action that it plays, so the replay sends the stage the same signal.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:65-842, stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsEngineHelpers.scala:29-90, stream/src/main/scala/org/apache/pekko/stream/SslTlsOptions.scala:94-159, stream/src/main/scala/org/apache/pekko/stream/scaladsl/TLS.scala:94-107
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/io/TlsGraphStageIsolatedSpec.scala:570-586, stream-tests/src/test/scala/org/apache/pekko/stream/io/TlsGraphStageIsolatedSpec.scala:835-860, stream-tests/src/test/scala/org/apache/pekko/stream/io/TlsGraphStageIsolatedSpec.scala:935-980, stream-tests/src/test/scala/org/apache/pekko/stream/io/TlsGraphStageCancellationSpec.scala:317-327, stream-tests/src/test/scala/org/apache/pekko/stream/io/TlsTransportOutputCancelSpec.scala:265-436, stream-tests/src/test/scala/org/apache/pekko/stream/io/TlsSpec.scala:582-609
// Differences: none.
module io_tls_impl {
  import io_tls_rules as contract from "../boundary/io_tls_rules"

  // fraktor-added: bound of the accepted plaintext in one run of the model.
  pure val MAX_ACCEPTED = 2

  // fraktor-added: bound of the unwraps in a row that ask for a wrap. Pekko has 1024 (`TlsGraphStage.scala:1263`).
  pure val MAX_REENTRIES = 2

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:1296-1302
  type Phase =
    | Bidirectional
    | FlushingOutbound
    | AwaitingClose
    | OutboundClosed
    | InboundClosed
    | TransportOutputCancelled
    | Completed

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/TLS.scala:94-95
  type EngineSource = FromProperty | FromSettings

  // fraktor-added: the stage, what its neighbours have done, and the contract state that it has to keep.
  type State = {
    phase: Phase,
    ignoreCancel: bool,
    ignoreComplete: bool,
    sessionEstablished: bool,
    accepted: int,
    wrapped: int,
    plaintext: int,
    // The engine was told to close its outbound side. In `OutboundClosed` it still owes its `close_notify`.
    // `inboundDone`: it has got the `close_notify` of the peer.
    outboundDone: bool,
    inboundDone: bool,
    closeInboundCalls: int,
    userInDepleted: bool,
    userOutCancelled: bool,
    transportInFinished: bool,
    // The stage holds a complete record that it has not read.
    held: bool,
    // The stage has cancelled the transport input.
    transportInCancelled: bool,
    transportOutCancelled: bool,
    truncationPending: bool,
    truncationReported: bool,
    stageClosed: bool,
    failed: bool,
    reentries: int,
    bufferReleases: int,
    // The engine still has bytes for the peer, and how many wraps have carried such bytes.
    owesWrap: bool,
    closeWraps: int,
    seen: contract::Contract,
  }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Init
    | SelectIgnoreCancel
    | SelectIgnoreComplete
    | HandshakeFinished
    | UserPush
    | WrapAccepted
    | UserInFinish
    | CloseOutboundOnUserFinish
    | UserOutCancel
    | DrainFinished
    | DeliverWhileOutboundClosed
    | HoldRecord
    | DeliverBeforeAPartialTail
    | RecordNeedsWrap
    | ReadHeldRecord
    | EndInboundBeforeFlush
    | FlushCloseNotify
    | FlushNeedsWrap
    | FlushStuck
    | EngineBreaksInFlush
    | PeerCloseNotify
    | PeerCloseNeedsWrap
    | DiscardPlaintext
    | EngineBreaksWhileAwaiting
    | TransportInFinish
    | TransportOutCancel
    | RunTransportOutputCancelled
    | CancelWhileTruncationPending
    | DeliverTruncation
    | CompleteStage
    | FailTls
    | UnwrapNeedsWrap
    | FlushToUser
    | PartialOk
    | PartialUnderflow
    | UnderflowWithPlaintext
    | BufferOverflow
    | NeedUnwrap
    | NeedTask
    | ReleaseBuffersAgain

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:65-124
  pure val initial: State = {
    phase: Bidirectional,
    ignoreCancel: false,
    ignoreComplete: false,
    sessionEstablished: false,
    accepted: 0,
    wrapped: 0,
    plaintext: 0,
    outboundDone: false,
    inboundDone: false,
    closeInboundCalls: 0,
    userInDepleted: false,
    userOutCancelled: false,
    transportInFinished: false,
    held: false,
    transportInCancelled: false,
    transportOutCancelled: false,
    truncationPending: false,
    truncationReported: false,
    stageClosed: false,
    failed: false,
    reentries: 0,
    bufferReleases: 0,
    owesWrap: false,
    closeWraps: 0,
    seen: contract::initial,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsEngineHelpers.scala:31-35
  pure def shouldReportInboundTruncation(established: bool, inboundClosed: bool, userOutputClosed: bool): bool =
    established and not(inboundClosed) and not(userOutputClosed)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsEngineHelpers.scala:37-44
  pure def transportOutputCancellationReady(
    demand: bool, inputPending: bool, established: bool, inboundClosed: bool, userOutputClosed: bool
  ): bool =
    demand or not(inputPending) or not(shouldReportInboundTruncation(established, inboundClosed, userOutputClosed))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsEngineHelpers.scala:69-84
  pure def hasCompleteTlsRecord(
    remaining: int, majorVersion: int, contentType: int, packetLength: int, capacity: int
  ): bool =
    if (remaining < 5) false
    else if (majorVersion != 3 or contentType < 20 or contentType > 23) true
    else (packetLength + 5 > capacity) or (remaining >= packetLength + 5)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/TLS.scala:94-95
  pure def configuredEngineSource(propertyPresent: bool, propertyBlank: bool): EngineSource =
    if (propertyPresent and not(propertyBlank)) FromProperty else FromSettings

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:429-434
  pure def draining(s: State): bool =
    s.userOutCancelled and not(s.ignoreCancel) and s.sessionEstablished and s.accepted > 0

  // The outbound side is closed, and the flush of its `close_notify` is still to come.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:256-261
  pure def owesCloseNotify(s: State): bool = s.phase == OutboundClosed and s.outboundDone

  // A record that the stage holds keeps the end of the transport input waiting, so the flush goes first.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:1063-1066
  pure def flushesNext(s: State): bool = owesCloseNotify(s) and (not(s.transportInFinished) or s.held)

  // `peerGone`: nothing more is to come from the peer, or the engine cannot read it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:771-779
  pure def letGo(s: State, peerGone: bool): State = {
    ...s,
    phase: Completed,
    transportInCancelled: s.transportInCancelled or not(s.transportInFinished),
    seen: contract::leaves(s.seen, peerGone),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:333-334
  pure def completed(s: State): State =
    letGo(s, s.inboundDone or s.transportInFinished or s.transportOutCancelled)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:369-370
  pure def outboundClosed(s: State): State =
    { ...s, outboundDone: true, owesWrap: true, seen: contract::outboundCloses(s.seen, s.accepted) }

  // The wrap that ends the outbound side has the status `CLOSED`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:463-466
  pure def lastWrap(s: State): State = { ...s, owesWrap: false, closeWraps: s.closeWraps + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:369-371
  pure def flushing(s: State): State = { ...outboundClosed(s), phase: FlushingOutbound }

  // `owesWrap`: the engine has bytes for the peer. It is done with its outbound side once that is flushed.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:341-348
  pure def completeOrFlush(s: State, owesWrap: bool): State =
    if ((s.outboundDone and s.phase != OutboundClosed) or (s.inboundDone and not(owesWrap))) completed(s)
    else { ...s, phase: FlushingOutbound, owesWrap: owesWrap }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:540-544
  pure def peerClosed(s: State, owesWrap: bool): State = {
    val read = { ...s, inboundDone: true, reentries: 0 }
    val after =
      if (s.phase == InboundClosed and draining(s) and not(s.outboundDone)) read else completeOrFlush(read, owesWrap or owesCloseNotify(s))
    val ends = Set(FlushingOutbound, Completed).contains(after.phase) or draining(after)
    { ...after, seen: contract::peerCloses(after.seen, ends) }
  }

  // The first signal may be ignored or wait for a drain. The second one closes what is still open.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:359-373
  pure def userCancelled(s: State): State = {
    val cancelled = { ...s, userOutCancelled: true, held: false }
    val after =
      if (s.phase == Bidirectional and (s.ignoreCancel or draining(cancelled))) { ...cancelled, phase: InboundClosed }
      else if (s.phase == AwaitingClose) { if (s.transportOutCancelled) completed(cancelled) else cancelled }
      else flushing(cancelled)
    val obeyed = after.outboundDone or draining(after) or (s.ignoreCancel and s.phase == Bidirectional)
    { ...after, seen: contract::userCancels(after.seen, obeyed) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:447-466
  pure def flushed(s: State): State = {
    val sent = { ...lastWrap(s), held: false, seen: contract::sendsClose(s.seen) }
    if (s.inboundDone or s.transportInFinished) completed(sent) else { ...sent, phase: AwaitingClose }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:791-823
  pure def released(s: State): State =
    { ...s, stageClosed: true, bufferReleases: s.bufferReleases + 1, seen: contract::releases(s.seen) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:719-726
  pure def failed(s: State): State = {
    ...released(s),
    failed: true,
    accepted: 0,
    truncationPending: false,
    transportInCancelled: s.transportInCancelled or not(s.transportInFinished),
  }

  // A flush delivers what the engine has decrypted, unless the plaintext output has cancelled.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:679-685
  pure def delivered(s: State): State =
    if (s.userOutCancelled) { ...s, reentries: 0 }
    else { ...s, reentries: 0, plaintext: s.plaintext + 1, seen: contract::speaks(s.seen) }

  // The engine reports that the peer sent no `close_notify`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:350-358
  pure def truncated(s: State): State = flushing({
    ...s,
    transportInFinished: true,
    closeInboundCalls: s.closeInboundCalls + 1,
    truncationReported: true,
    seen: contract::speaks(s.seen),
  })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:233-240
  pure def transportOutputEnded(s: State): State = {
    ...completed(s),
    truncationPending: shouldReportInboundTruncation(s.sessionEstablished, s.inboundDone, s.userOutCancelled),
  }

  // The live states of a phase: each field that the phase decides gets the one value that it can have, and the
  // others stay as they are. A state has the shape when this changes nothing.
  // fraktor-added: the induction hypothesis of `inductive`.
  pure def shapedByPhase(s: State): State = {
    val open = {
      ...s, outboundDone: false, inboundDone: false, closeInboundCalls: 0, userOutCancelled: false,
      transportInCancelled: false, transportOutCancelled: false, truncationPending: false,
      truncationReported: false, owesWrap: false, closeWraps: 0, seen: contract::initial,
    }
    match s.phase {
      | Bidirectional => { ...open, held: s.held or s.transportInFinished }
      | OutboundClosed => {
          ...open, userInDepleted: true, accepted: 0,
          outboundDone: not(s.ignoreComplete), owesWrap: not(s.ignoreComplete),
          closeWraps: if (s.ignoreComplete) 0 else s.closeWraps,
          held: s.held or (s.ignoreComplete and s.transportInFinished),
        }
      | InboundClosed => {
          ...open, userOutCancelled: true, held: false,
          sessionEstablished: s.sessionEstablished or not(s.ignoreCancel),
          transportInFinished: s.transportInFinished and not(s.ignoreCancel),
          inboundDone: s.inboundDone and not(s.ignoreCancel) and not(s.transportInFinished),
        }
      | FlushingOutbound => {
          // The end of the plaintext input, a cancel that is not ignored, or the end of the transport input.
          val closed = s.outboundDone and (s.userInDepleted
            or (if (s.userOutCancelled) not(s.ignoreCancel) else s.transportInFinished and s.sessionEstablished))
          {
            ...s, outboundDone: closed, inboundDone: s.inboundDone or not(closed), owesWrap: true, held: false,
            transportInCancelled: false, transportOutCancelled: false, truncationPending: false,
            truncationReported: s.truncationReported and s.transportInFinished,
            closeInboundCalls: if (s.transportInFinished) s.closeInboundCalls else 0,
            seen: contract::initial,
          }
        }
      | AwaitingClose => {
          ...open, outboundDone: true, transportInFinished: false, held: false, accepted: 0,
          userInDepleted: s.userInDepleted or s.ignoreCancel or not(s.userOutCancelled),
          userOutCancelled: s.userOutCancelled, closeWraps: s.closeWraps,
          transportOutCancelled: s.transportOutCancelled and not(s.userOutCancelled),
          seen: contract::sendsClose(contract::initial),
        }
      | TransportOutputCancelled => {
          ...s, transportOutCancelled: true, truncationPending: false, transportInCancelled: false,
          seen: { ...contract::initial, sentClose: s.seen.sentClose },
        }
      | Completed => {
          ...s,
          outboundDone: s.outboundDone and (s.transportOutCancelled
            or not(s.ignoreCancel and s.userOutCancelled and not(s.userInDepleted))),
          owesWrap: s.owesWrap and s.transportOutCancelled,
          truncationPending: s.truncationPending and s.transportOutCancelled,
          seen: { ...contract::initial, sentClose: s.seen.sentClose },
        }
    }
  }

  // Before the handshake the stage accepts no plaintext, holds no record and hears of no end.
  // fraktor-added: the induction hypothesis of `inductive`.
  pure def shaped(s: State): State = {
    val t = shapedByPhase(s)
    val established = t.sessionEstablished
    val reported = established and (t.truncationReported or t.closeInboundCalls > 0)
    {
      ...t, stageClosed: false, failed: false, bufferReleases: 0,
      accepted: if (established and not(t.outboundDone)) t.accepted else 0,
      transportInFinished: t.transportInFinished and established,
      held: t.held and established,
      truncationPending: t.truncationPending and established,
      truncationReported: reported,
      closeInboundCalls: if (reported) t.closeInboundCalls else 0,
    }
  }

  // Any live state of the shape. No guard and no rule reads `wrapped` and `plaintext`, so they begin at zero.
  // fraktor-added: the start of the induction step.
  action init: bool = {
    nondet phase = Set(Bidirectional, FlushingOutbound, AwaitingClose, OutboundClosed, InboundClosed,
      TransportOutputCancelled, Completed).oneOf()
    nondet ignoreCancel = Bool.oneOf()
    nondet ignoreComplete = Bool.oneOf()
    nondet sessionEstablished = Bool.oneOf()
    nondet accepted = 0.to(MAX_ACCEPTED).oneOf()
    nondet outboundDone = Bool.oneOf()
    nondet inboundDone = Bool.oneOf()
    nondet closeInboundCalls = 0.to(1).oneOf()
    nondet userInDepleted = Bool.oneOf()
    nondet userOutCancelled = Bool.oneOf()
    nondet transportInFinished = Bool.oneOf()
    nondet held = Bool.oneOf()
    nondet transportInCancelled = Bool.oneOf()
    nondet transportOutCancelled = Bool.oneOf()
    nondet truncationPending = Bool.oneOf()
    nondet truncationReported = Bool.oneOf()
    nondet reentries = 0.to(MAX_REENTRIES).oneOf()
    nondet owesWrap = Bool.oneOf()
    nondet closeWraps = 0.to(1).oneOf()
    nondet sentClose = Bool.oneOf()
    all {
      state' = shaped({
        phase: phase, ignoreCancel: ignoreCancel, ignoreComplete: ignoreComplete,
        sessionEstablished: sessionEstablished, accepted: accepted, wrapped: 0, plaintext: 0,
        outboundDone: outboundDone, inboundDone: inboundDone, closeInboundCalls: closeInboundCalls,
        userInDepleted: userInDepleted, userOutCancelled: userOutCancelled,
        transportInFinished: transportInFinished, held: held, transportInCancelled: transportInCancelled,
        transportOutCancelled: transportOutCancelled, truncationPending: truncationPending,
        truncationReported: truncationReported, stageClosed: false, failed: false, reentries: reentries,
        bufferReleases: 0, owesWrap: owesWrap, closeWraps: closeWraps,
        seen: { ...contract::initial, sentClose: sentClose },
      }),
      lastAction' = Init,
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:109-124
  action start: bool = all { state' = initial, lastAction' = Init }

  // The closing mode is fixed when the stage is created.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/SslTlsOptions.scala:94-159
  action selectIgnoreCancel: bool = all {
    state == { ...initial, ignoreComplete: state.ignoreComplete },
    state' = { ...state, ignoreCancel: true },
    lastAction' = SelectIgnoreCancel,
  }

  // The closing mode is fixed when the stage is created.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/SslTlsOptions.scala:94-159
  action selectIgnoreComplete: bool = all {
    state == { ...initial, ignoreCancel: state.ignoreCancel },
    state' = { ...state, ignoreComplete: true },
    lastAction' = SelectIgnoreComplete,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:591-611
  action handshakeFinished: bool = all {
    not(state.stageClosed),
    state.phase == Bidirectional,
    not(state.sessionEstablished),
    state' = { ...state, sessionEstablished: true, reentries: 0 },
    lastAction' = HandshakeFinished,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:857-871
  action userPush: bool = all {
    not(state.stageClosed),
    state.sessionEstablished,
    not(state.userInDepleted),
    state.phase == Bidirectional or (state.phase == InboundClosed and state.ignoreCancel),
    state.accepted < MAX_ACCEPTED,
    state' = { ...state, accepted: state.accepted + 1 },
    lastAction' = UserPush,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:447-476
  action wrapAccepted: bool = all {
    not(state.stageClosed),
    state.accepted > 0,
    state.phase == Bidirectional or state.phase == InboundClosed,
    state' = { ...state, accepted: state.accepted - 1, wrapped: state.wrapped + 1 },
    lastAction' = WrapAccepted,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:873-878
  action userInFinish: bool = all {
    not(state.stageClosed),
    not(state.userInDepleted),
    state.phase != Completed,
    state' = { ...state, userInDepleted: true },
    lastAction' = UserInFinish,
  }

  // `IgnoreComplete` keeps the outbound side open while the plaintext output is open.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:398-408
  action closeOutboundOnUserFinish: bool = all {
    not(state.stageClosed),
    state.userInDepleted,
    state.accepted == 0,
    state.phase == Bidirectional or (state.phase == InboundClosed and state.ignoreCancel),
    state' = if (state.userOutCancelled) flushing(state)
      else if (state.ignoreComplete) { ...state, phase: OutboundClosed }
      else { ...outboundClosed(state), phase: OutboundClosed },
    lastAction' = CloseOutboundOnUserFinish,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:359-373
  action userOutCancel: bool = all {
    not(state.stageClosed),
    not(state.userOutCancelled),
    not(state.held and state.transportInFinished),
    Set(Bidirectional, OutboundClosed, AwaitingClose).contains(state.phase),
    state' = userCancelled(state),
    lastAction' = UserOutCancel,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:374-379
  action drainFinished: bool = all {
    not(state.stageClosed),
    state.phase == InboundClosed,
    not(state.ignoreCancel),
    state.accepted == 0,
    state' = flushing(state),
    lastAction' = DrainFinished,
  }

  // The half-close still delivers, for good behind an ignored completion and else until the flush.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:256-257
  action deliverWhileOutboundClosed: bool = all {
    not(state.stageClosed),
    not(state.held),
    not(state.transportInFinished),
    not(state.inboundDone),
    state.phase == OutboundClosed,
    state' = delivered(state),
    lastAction' = DeliverWhileOutboundClosed,
  }

  // The transport brings two records and the plaintext output takes one of them.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:301-303
  action holdRecord: bool = all {
    not(state.stageClosed),
    state.sessionEstablished,
    not(state.transportInFinished),
    not(state.inboundDone),
    not(state.held),
    state.phase == Bidirectional or state.phase == OutboundClosed,
    state' = { ...delivered(state), held: true },
    lastAction' = HoldRecord,
  }

  // The transport brings a record and the start of another one, and the plaintext output takes the first. The tail
  // is no record, so it does not keep the end of the transport input waiting.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:535-548
  action deliverBeforeAPartialTail: bool = all {
    not(state.stageClosed),
    state.sessionEstablished,
    not(state.transportInFinished),
    not(state.inboundDone),
    not(state.held),
    state.phase == Bidirectional or state.phase == OutboundClosed,
    state' = delivered(state),
    lastAction' = DeliverBeforeAPartialTail,
  }

  // The engine leaves a record unread until its own `close_notify` is wrapped.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:512-522
  action recordNeedsWrap: bool = all {
    not(state.stageClosed),
    state.sessionEstablished,
    not(state.transportInFinished),
    not(state.held),
    owesCloseNotify(state),
    state' = { ...state, held: true },
    lastAction' = RecordNeedsWrap,
  }

  // The plaintext output asks again. An end of the transport input that has waited for the record follows it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:350-358
  action readHeldRecord: bool = all {
    not(state.stageClosed),
    state.held,
    not(state.transportInFinished) or state.accepted == 0,
    state.phase == Bidirectional or (state.phase == OutboundClosed and not(owesCloseNotify(state))),
    state' = {
      val read = { ...delivered(state), held: false }
      if (state.transportInFinished) truncated(read) else read
    },
    lastAction' = ReadHeldRecord,
  }

  // The transport input ended while the engine owed its `close_notify`: the truncation comes before the flush.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:256-261
  action endInboundBeforeFlush: bool = all {
    not(state.stageClosed),
    owesCloseNotify(state),
    state.transportInFinished,
    not(state.held),
    state' = truncated(state),
    lastAction' = EndInboundBeforeFlush,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:246-261
  action flushCloseNotify: bool = all {
    not(state.stageClosed),
    state.phase == FlushingOutbound or flushesNext(state),
    state' = flushed(state),
    lastAction' = FlushCloseNotify,
  }

  // The wrap answers `OK` with `NEED_WRAP`, so the flush goes on in the same phase, also behind the `close_notify`
  // of the peer. One such wrap in a flush bounds the model.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:457-461
  action flushNeedsWrap: bool = all {
    not(state.stageClosed),
    state.phase == FlushingOutbound or flushesNext(state),
    state.closeWraps == 0,
    state' = { ...state, closeWraps: state.closeWraps + 1 },
    lastAction' = FlushNeedsWrap,
  }

  // The engine asks for another wrap without output.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:457-459
  action flushStuck: bool = all {
    not(state.stageClosed),
    state.phase == FlushingOutbound or flushesNext(state),
    state.closeWraps == 0,
    state' = failed({ ...state, closeWraps: state.closeWraps + 1 }),
    lastAction' = FlushStuck,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:246-261
  action engineBreaksInFlush: bool = all {
    not(state.stageClosed),
    state.phase == FlushingOutbound or flushesNext(state),
    state' = letGo({ ...state, owesWrap: false }, true),
    lastAction' = EngineBreaksInFlush,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:540-544
  action peerCloseNotify: bool = all {
    not(state.stageClosed),
    not(state.held),
    not(state.inboundDone),
    not(state.transportInFinished),
    Set(Bidirectional, InboundClosed, OutboundClosed, AwaitingClose).contains(state.phase),
    state' = peerClosed(state, false),
    lastAction' = PeerCloseNotify,
  }

  // The engine answers the `close_notify` of the peer before the stage completes.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/TlsGraphStageIsolatedSpec.scala:969-980
  action peerCloseNeedsWrap: bool = all {
    not(state.stageClosed),
    not(state.held),
    not(state.inboundDone),
    not(state.transportInFinished),
    state.phase == Bidirectional,
    state' = peerClosed(state, true),
    lastAction' = PeerCloseNeedsWrap,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:250-254
  action discardPlaintext: bool = all {
    not(state.stageClosed),
    state.phase == AwaitingClose,
    not(state.transportInFinished),
    state' = { ...state, reentries: 0 },
    lastAction' = DiscardPlaintext,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:253-254
  action engineBreaksWhileAwaiting: bool = all {
    not(state.stageClosed),
    state.phase == AwaitingClose,
    not(state.transportInFinished),
    state' = letGo(state, true),
    lastAction' = EngineBreaksWhileAwaiting,
  }

  // It ends the wait for the peer, a drain goes on (`TlsGraphStage.scala:426-427`), and a `close_notify` that
  // the engine owes is flushed first. A held record is read before the end counts.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:350-358
  action transportInFinish: bool = all {
    not(state.stageClosed),
    state.sessionEstablished,
    not(state.transportInFinished),
    not(state.inboundDone),
    or {
      (state.phase == Bidirectional or state.phase == OutboundClosed) and state.accepted == 0,
      state.phase == InboundClosed and draining(state),
      state.phase == AwaitingClose,
    },
    state' = if (state.phase == AwaitingClose) completed({ ...state, transportInFinished: true })
      else if (state.held or state.phase == InboundClosed or owesCloseNotify(state)) { ...state, transportInFinished: true }
      else truncated(state),
    lastAction' = TransportInFinish,
  }

  // The wait for the peer goes on while the plaintext output is open.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:1226-1241
  action transportOutCancel: bool = all {
    not(state.stageClosed),
    not(state.transportOutCancelled),
    state.phase != Completed,
    state' =
      if (state.phase == AwaitingClose and not(state.userOutCancelled)) { ...state, transportOutCancelled: true }
      else { ...state, transportOutCancelled: true, phase: TransportOutputCancelled },
    lastAction' = TransportOutCancel,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:235-240
  action runTransportOutputCancelled: bool = all {
    not(state.stageClosed),
    state.phase == TransportOutputCancelled,
    state' = transportOutputEnded(state),
    lastAction' = RunTransportOutputCancelled,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:763-769
  action cancelWhileTruncationPending: bool = all {
    not(state.stageClosed),
    state.phase == Completed,
    state.truncationPending,
    state' = { ...state, userOutCancelled: true, truncationPending: false },
    lastAction' = CancelWhileTruncationPending,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:763-769
  action deliverTruncation: bool = all {
    not(state.stageClosed),
    state.phase == Completed,
    state.truncationPending,
    state' = { ...state, truncationPending: false, truncationReported: true },
    lastAction' = DeliverTruncation,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:781-789
  action completeStage: bool = all {
    not(state.stageClosed),
    state.phase == Completed,
    not(state.truncationPending),
    state' = released(state),
    lastAction' = CompleteStage,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:717-726
  action failTls: bool = all {
    not(state.stageClosed),
    not(state.userInDepleted),
    state.phase != Completed,
    state' = failed(state),
    lastAction' = FailTls,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:512-522
  action unwrapNeedsWrap: bool = all {
    not(state.stageClosed),
    not(state.held),
    not(state.transportInFinished),
    not(state.inboundDone),
    state.phase == Bidirectional or state.phase == InboundClosed,
    state' = if (state.reentries + 1 > MAX_REENTRIES) failed(state) else { ...state, reentries: state.reentries + 1 },
    lastAction' = UnwrapNeedsWrap,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:679-685
  action flushToUser: bool = all {
    not(state.stageClosed),
    not(state.held),
    not(state.transportInFinished),
    not(state.inboundDone),
    state.phase == Bidirectional or state.phase == InboundClosed,
    state.reentries > 0,
    state' = delivered(state),
    lastAction' = FlushToUser,
  }

  // The first unwrap consumes one of two bytes without output, and `OK` lets the second one follow.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:535-537
  action partialOk: bool = all {
    not(state.stageClosed),
    not(state.held),
    not(state.transportInFinished),
    state.phase == Bidirectional,
    state' = delivered(state),
    lastAction' = PartialOk,
  }

  // `BUFFER_UNDERFLOW` waits for more bytes.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:546-548
  action partialUnderflow: bool = all {
    not(state.stageClosed),
    not(state.held),
    not(state.transportInFinished),
    state.phase == Bidirectional,
    state' = { ...state, reentries: 0 },
    lastAction' = PartialUnderflow,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:546-547
  action underflowWithPlaintext: bool = all {
    not(state.stageClosed),
    not(state.held),
    not(state.transportInFinished),
    state.phase == Bidirectional,
    state' = delivered(state),
    lastAction' = UnderflowWithPlaintext,
  }

  // fraktor-added: an engine writes to a growing vector, so an overflow is a defect of the engine and fails the stage.
  action bufferOverflow: bool = all {
    not(state.stageClosed),
    not(state.held),
    not(state.transportInFinished),
    state.phase == Bidirectional,
    state' = failed(state),
    lastAction' = BufferOverflow,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:529-537
  action needUnwrap: bool = all {
    not(state.stageClosed),
    not(state.held),
    not(state.transportInFinished),
    state.phase == Bidirectional,
    state' = delivered(state),
    lastAction' = NeedUnwrap,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:587-589
  action needTask: bool = all {
    not(state.stageClosed),
    not(state.held),
    not(state.transportInFinished),
    state.phase == Bidirectional,
    state' = delivered(state),
    lastAction' = NeedTask,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    selectIgnoreCancel,
    selectIgnoreComplete,
    handshakeFinished,
    userPush,
    wrapAccepted,
    userInFinish,
    closeOutboundOnUserFinish,
    userOutCancel,
    drainFinished,
    deliverWhileOutboundClosed,
    holdRecord,
    deliverBeforeAPartialTail,
    recordNeedsWrap,
    readHeldRecord,
    endInboundBeforeFlush,
    flushCloseNotify,
    flushNeedsWrap,
    flushStuck,
    engineBreaksInFlush,
    peerCloseNotify,
    peerCloseNeedsWrap,
    discardPlaintext,
    engineBreaksWhileAwaiting,
    transportInFinish,
    transportOutCancel,
    runTransportOutputCancelled,
    cancelWhileTruncationPending,
    deliverTruncation,
    completeStage,
    failTls,
    unwrapNeedsWrap,
    flushToUser,
    partialOk,
    partialUnderflow,
    underflowWithPlaintext,
    bufferOverflow,
    needUnwrap,
    needTask,
  }

  // fraktor-added: negative control, the session goes on after the `close_notify` of the peer, as before #3118.
  action mutantPeerCloseGoesOn: bool = all {
    not(state.stageClosed),
    state.phase == Bidirectional,
    not(state.inboundDone),
    state' = { ...state, inboundDone: true, seen: contract::peerCloses(state.seen, false) },
    lastAction' = PeerCloseNotify,
  }

  // fraktor-added: negative control, a cancel behind an ignored completion changes nothing, as before #3118.
  action mutantCancelAfterCompleteIgnored: bool = all {
    not(state.stageClosed),
    state.phase == OutboundClosed,
    not(state.outboundDone),
    not(state.userOutCancelled),
    state' = { ...state, userOutCancelled: true, seen: contract::userCancels(state.seen, false) },
    lastAction' = UserOutCancel,
  }

  // fraktor-added: negative control, the stage completes behind its own `close_notify`, as before #3118.
  action mutantLeaveAfterFlush: bool = all {
    not(state.stageClosed),
    state.phase == FlushingOutbound,
    not(state.inboundDone),
    not(state.transportInFinished),
    state' = completed(lastWrap(state)),
    lastAction' = FlushCloseNotify,
  }

  // fraktor-added: negative control, the first wrap behind the `close_notify` of the peer completes the stage
  // although the engine needs another one.
  action mutantCompleteBetweenWraps: bool = all {
    not(state.stageClosed),
    state.phase == FlushingOutbound,
    state.inboundDone,
    state' = completed({ ...state, closeWraps: state.closeWraps + 1 }),
    lastAction' = FlushNeedsWrap,
  }

  // fraktor-added: negative control, the end of the transport completes the stage before the flush.
  action mutantCompleteBeforeFlush: bool = all {
    not(state.stageClosed),
    state.phase == Bidirectional,
    state.sessionEstablished,
    state' = completed({ ...truncated(state), outboundDone: false, owesWrap: false }),
    lastAction' = TransportInFinish,
  }

  // fraktor-added: negative control, the inbound side is closed by force although the peer has closed it.
  action mutantCloseInboundAfterPeer: bool = all {
    not(state.stageClosed),
    state.phase == Completed,
    state.inboundDone,
    state' = { ...released(state), closeInboundCalls: state.closeInboundCalls + 1 },
    lastAction' = CompleteStage,
  }

  // fraktor-added: negative control, a cancel closes the outbound side before the accepted plaintext is wrapped.
  action mutantCancelDropsAccepted: bool = all {
    not(state.stageClosed),
    state.phase == Bidirectional,
    state.accepted > 0,
    state' = flushing({ ...state, userOutCancelled: true }),
    lastAction' = UserOutCancel,
  }

  // fraktor-added: negative control, `IgnoreCancel` closes the outbound side on a cancel.
  action mutantIgnoreCancelCloses: bool = all {
    not(state.stageClosed),
    state.phase == Bidirectional,
    state.ignoreCancel,
    not(state.userInDepleted),
    state' = flushing({ ...state, userOutCancelled: true }),
    lastAction' = UserOutCancel,
  }

  // fraktor-added: negative control, `IgnoreComplete` closes the outbound side when the plaintext input completes.
  action mutantIgnoreCompleteCloses: bool = all {
    not(state.stageClosed),
    state.phase == Bidirectional,
    state.ignoreComplete,
    state.userInDepleted,
    state.accepted == 0,
    state' = { ...outboundClosed(state), phase: OutboundClosed },
    lastAction' = CloseOutboundOnUserFinish,
  }

  // fraktor-added: negative control, a truncation is reported for a session that was never established.
  action mutantTruncationBeforeHandshake: bool = all {
    not(state.stageClosed),
    state.phase == TransportOutputCancelled,
    not(state.sessionEstablished),
    state' = { ...completed(state), truncationPending: true },
    lastAction' = RunTransportOutputCancelled,
  }

  // fraktor-added: negative control, the stage closes before it reports the truncation.
  action mutantCompleteWithPendingTruncation: bool = all {
    not(state.stageClosed),
    state.phase == Completed,
    state.truncationPending,
    state' = released(state),
    lastAction' = CompleteStage,
  }

  // fraktor-added: negative control, the buffers go back a second time.
  action mutantReleaseTwice: bool = all {
    state.stageClosed,
    state' = released(state),
    lastAction' = ReleaseBuffersAgain,
  }

  // fraktor-added: negative control, the unwraps that ask for a wrap have no bound.
  action mutantUnboundedReentry: bool = all {
    not(state.stageClosed),
    state.reentries == MAX_REENTRIES,
    state' = { ...state, reentries: state.reentries + 1 },
    lastAction' = UnwrapNeedsWrap,
  }

  // fraktor-added: negative control, the stage unwraps the rest of an incomplete record.
  action mutantUnderflowGoesOn: bool = all {
    not(state.stageClosed),
    not(state.transportInFinished),
    state.phase == Bidirectional,
    state' = delivered(state),
    lastAction' = PartialUnderflow,
  }

  // fraktor-added: negative control, an underflow drops the plaintext that came with it.
  action mutantUnderflowDropsPlaintext: bool = all {
    not(state.stageClosed),
    not(state.transportInFinished),
    state.phase == Bidirectional,
    state' = { ...state, reentries: 0 },
    lastAction' = UnderflowWithPlaintext,
  }

  // fraktor-added: negative control, an overflow does not fail the stage.
  action mutantOverflowGoesOn: bool = all {
    not(state.stageClosed),
    not(state.transportInFinished),
    state.phase == Bidirectional,
    state' = state,
    lastAction' = BufferOverflow,
  }

  // fraktor-added: negative control, `NEED_UNWRAP` finishes the handshake.
  action mutantNeedUnwrapEstablishes: bool = all {
    not(state.stageClosed),
    not(state.transportInFinished),
    state.phase == Bidirectional,
    state' = { ...delivered(state), sessionEstablished: true },
    lastAction' = NeedUnwrap,
  }

  // fraktor-added: negative control, `NEED_TASK` finishes the handshake.
  action mutantNeedTaskEstablishes: bool = all {
    not(state.stageClosed),
    not(state.transportInFinished),
    state.phase == Bidirectional,
    state' = { ...delivered(state), sessionEstablished: true },
    lastAction' = NeedTask,
  }

  // fraktor-added: negative control, the half-close goes on behind the flush, as before #3123.
  action mutantHalfCloseAfterFlush: bool = all {
    not(state.stageClosed),
    owesCloseNotify(state),
    not(state.transportInFinished),
    state' = { ...lastWrap(state), seen: contract::sendsClose(state.seen) },
    lastAction' = FlushCloseNotify,
  }

  // fraktor-added: negative control, the end of the transport behind the flush is a truncation, as before #3123.
  action mutantTruncationAfterFlush: bool = all {
    not(state.stageClosed),
    state.phase == AwaitingClose,
    state.sessionEstablished,
    not(state.userOutCancelled),
    state' = {
      ...completed({ ...state, transportInFinished: true }),
      truncationReported: true,
      seen: contract::speaks(state.seen),
    },
    lastAction' = TransportInFinish,
  }

  // fraktor-added: negative control, the end of the transport input is a truncation although a record is held.
  action mutantTruncationBeforeAHeldRecord: bool = all {
    not(state.stageClosed),
    owesCloseNotify(state),
    state.transportInFinished,
    state.held,
    state' = truncated(state),
    lastAction' = EndInboundBeforeFlush,
  }

  // fraktor-added: negative control, the start of a record keeps the end of the transport input waiting, so the
  // flush goes first and nobody hears of the truncation.
  action mutantPartialTailHidesTheEnd: bool = all {
    not(state.stageClosed),
    owesCloseNotify(state),
    state.transportInFinished,
    not(state.held),
    state' = flushed(state),
    lastAction' = FlushCloseNotify,
  }

  // fraktor-added: negative control, a cancel of the transport output ends the wait for the peer.
  action mutantTransportCancelEndsWait: bool = all {
    not(state.stageClosed),
    state.phase == AwaitingClose,
    not(state.userOutCancelled),
    state' = { ...state, transportOutCancelled: true, phase: TransportOutputCancelled },
    lastAction' = TransportOutCancel,
  }

  // fraktor-added: negative control, the `close_notify` of the peer asks for a second flush.
  action mutantPeerCloseFlushesAgain: bool = all {
    not(state.stageClosed),
    state.phase == AwaitingClose,
    not(state.inboundDone),
    state' = { ...state, inboundDone: true, phase: FlushingOutbound },
    lastAction' = PeerCloseNotify,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:363-368
  val acceptedPlaintextDrainedBeforeClose: bool =
    (state.outboundDone and not(state.failed)) implies state.accepted == 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:360-362
  val ignoreCancelKeepsOutboundOpen: bool =
    (state.ignoreCancel and state.userOutCancelled and not(state.userInDepleted) and not(state.failed)
      and not(state.transportOutCancelled)) implies not(state.outboundDone)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:402-404
  val ignoreCompleteKeepsOutboundOpen: bool =
    (state.ignoreComplete and state.phase == OutboundClosed) implies not(state.outboundDone)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:540-544
  val peerCloseEndsTheSession: bool =
    state.inboundDone implies not(Set(Bidirectional, OutboundClosed, AwaitingClose).contains(state.phase))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:359-373
  val cancelClosesTheOutboundSide: bool =
    state.userOutCancelled implies not(Set(Bidirectional, OutboundClosed).contains(state.phase))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:463-466
  val waitsBehindItsOwnClose: bool =
    state.phase == AwaitingClose implies (state.outboundDone and not(state.inboundDone))

  // Only the end of the transport output or a failure drops what the engine still has for the peer.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:312-316
  val closeRecordsFlushedBeforeCompletion: bool =
    (state.phase == Completed and not(state.transportOutCancelled)) implies not(state.owesWrap)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:463-466
  val cancelWaitsForThePeer: bool =
    state.userOutCancelled implies not(state.seen.leftPeer)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:250-254
  val waitTellsTheUserNothing: bool =
    not(state.seen.spokeAfterClose)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsEngineHelpers.scala:31-35
  val truncationOnlyForEstablishedSession: bool =
    (state.truncationPending or state.truncationReported) implies state.sessionEstablished

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:781-789
  val noCompletionWithPendingTruncation: bool =
    (state.stageClosed and not(state.failed)) implies not(state.truncationPending)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:350-358
  val closeInboundAttemptReportsTruncation: bool =
    state.closeInboundCalls == 0 or state.truncationReported

  // A held record is read or discarded before the stage closes the inbound side.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:350-358
  val truncationComesAfterTheRecords: bool =
    state.phase == FlushingOutbound implies not(state.held)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:791-823
  val buffersReleasedOnce: bool =
    state.bufferReleases <= 1 and (state.stageClosed implies state.bufferReleases == 1)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:515-520
  val reentriesBounded: bool =
    state.reentries <= MAX_REENTRIES

  // fraktor-added: the contract and the rules above.
  val invariant: bool = and {
    contract::contractHolds(state.seen),
    acceptedPlaintextDrainedBeforeClose,
    ignoreCancelKeepsOutboundOpen,
    ignoreCompleteKeepsOutboundOpen,
    peerCloseEndsTheSession,
    cancelClosesTheOutboundSide,
    waitsBehindItsOwnClose,
    closeRecordsFlushedBeforeCompletion,
    cancelWaitsForThePeer,
    waitTellsTheUserNothing,
    truncationOnlyForEstablishedSession,
    noCompletionWithPendingTruncation,
    closeInboundAttemptReportsTruncation,
    truncationComesAfterTheRecords,
    buffersReleasedOnce,
    reentriesBounded,
    state.closeInboundCalls <= 1,
  }

  // fraktor-added: one step from any live state of the shape keeps the rules and the shape. A closed stage takes
  // no step.
  val inductive: bool = and {
    contract::contractHolds(state.seen),
    invariant,
    state.stageClosed or shaped(state) == state,
  }

  // fraktor-added: the real start has the shape, so the induction reaches every run.
  run startHasTheShapeTest = start
    .expect(inductive and shaped(initial) == initial)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:341-348
  run peerCloseCompletesTheStageTest = start
    .then(handshakeFinished)
    .then(peerCloseNotify)
    .then(completeStage)
    .expect(state.stageClosed and not(state.failed) and not(state.outboundDone) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/TlsGraphStageIsolatedSpec.scala:969-980
  run peerCloseNeedsWrapFlushesFirstTest = start
    .then(handshakeFinished)
    .then(peerCloseNeedsWrap)
    .then(flushCloseNotify)
    .then(completeStage)
    .expect(state.stageClosed and not(state.failed) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:447-466
  run peerCloseNeedsTwoWrapsTest = start
    .then(handshakeFinished)
    .then(peerCloseNeedsWrap)
    .then(flushNeedsWrap)
    .then(flushCloseNotify)
    .then(completeStage)
    .expect(state.stageClosed and not(state.failed) and state.closeWraps == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:447-466
  run cancelNeedsTwoWrapsTest = start
    .then(handshakeFinished)
    .then(userOutCancel)
    .then(flushNeedsWrap)
    .then(flushCloseNotify)
    .then(peerCloseNotify)
    .then(completeStage)
    .expect(state.stageClosed and not(state.failed) and state.closeWraps == 2 and invariant)

  // The half-close still delivers between the two wraps.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:256-261
  run userFinishNeedsTwoWrapsTest = start
    .then(handshakeFinished)
    .then(userInFinish)
    .then(closeOutboundOnUserFinish)
    .then(flushNeedsWrap)
    .then(deliverWhileOutboundClosed)
    .then(flushCloseNotify)
    .then(discardPlaintext)
    .expect(state.phase == AwaitingClose and state.plaintext == 1 and state.closeWraps == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:457-459
  run flushStuckTest = start
    .then(handshakeFinished)
    .then(peerCloseNeedsWrap)
    .then(flushStuck)
    .expect(state.stageClosed and state.failed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/TlsGraphStageIsolatedSpec.scala:935-946
  run peerCloseWithAcceptedPlaintextTest = start
    .then(handshakeFinished)
    .then(userPush)
    .then(peerCloseNotify)
    .then(completeStage)
    .expect(state.stageClosed and not(state.failed) and state.wrapped == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:540-544
  run peerCloseEndsAnIgnoredCancelTest = start
    .then(selectIgnoreCancel)
    .then(handshakeFinished)
    .then(userOutCancel)
    .then(peerCloseNotify)
    .then(completeStage)
    .expect(state.stageClosed and not(state.failed) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:359-373
  run cancelAfterIgnoredCompleteClosesOutboundTest = start
    .then(selectIgnoreComplete)
    .then(handshakeFinished)
    .then(userInFinish)
    .then(closeOutboundOnUserFinish)
    .then(userOutCancel)
    .then(flushCloseNotify)
    .then(peerCloseNotify)
    .then(completeStage)
    .expect(state.stageClosed and not(state.failed) and state.outboundDone and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/SslTlsOptions.scala:148-159
  run cancelAfterIgnoredCompleteWithIgnoreBothTest = start
    .then(selectIgnoreCancel)
    .then(selectIgnoreComplete)
    .then(handshakeFinished)
    .then(userInFinish)
    .then(closeOutboundOnUserFinish)
    .then(userOutCancel)
    .then(flushCloseNotify)
    .then(peerCloseNotify)
    .then(completeStage)
    .expect(state.stageClosed and not(state.failed) and state.outboundDone and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/TlsTransportOutputCancelSpec.scala:396-407
  run cancelAfterClosedOutboundWaitsTest = start
    .then(handshakeFinished)
    .then(userInFinish)
    .then(closeOutboundOnUserFinish)
    .then(flushCloseNotify)
    .then(userOutCancel)
    .then(discardPlaintext)
    .then(peerCloseNotify)
    .then(completeStage)
    .expect(state.stageClosed and not(state.failed) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:447-476
  run cancelWaitsForThePeerTest = start
    .then(handshakeFinished)
    .then(userOutCancel)
    .then(flushCloseNotify)
    .then(discardPlaintext)
    .expect(state.phase == AwaitingClose and not(state.transportInCancelled) and state.plaintext == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:447-476
  run cancelCompletesOnThePeerCloseTest = start
    .then(handshakeFinished)
    .then(userOutCancel)
    .then(flushCloseNotify)
    .then(peerCloseNotify)
    .then(completeStage)
    .expect(state.stageClosed and not(state.failed) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:333-334
  run cancelCompletesOnTheTransportEndTest = start
    .then(handshakeFinished)
    .then(userOutCancel)
    .then(flushCloseNotify)
    .then(transportInFinish)
    .then(completeStage)
    .expect(state.stageClosed and not(state.failed) and state.closeInboundCalls == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/TlsTransportOutputCancelSpec.scala:427-436
  run cancelCompletesOnTheTransportCancelTest = start
    .then(handshakeFinished)
    .then(userOutCancel)
    .then(flushCloseNotify)
    .then(transportOutCancel)
    .then(runTransportOutputCancelled)
    .then(completeStage)
    .expect(state.stageClosed and not(state.failed) and not(state.truncationReported) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:253-254
  run cancelCompletesOnABrokenEngineTest = start
    .then(handshakeFinished)
    .then(userOutCancel)
    .then(flushCloseNotify)
    .then(engineBreaksWhileAwaiting)
    .then(completeStage)
    .expect(state.stageClosed and not(state.failed) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:248
  run cancelCompletesOnABrokenFlushTest = start
    .then(handshakeFinished)
    .then(userOutCancel)
    .then(engineBreaksInFlush)
    .then(completeStage)
    .expect(state.stageClosed and not(state.failed) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/TlsGraphStageCancellationSpec.scala:317-321
  run peerCloseDuringTheDrainTest = start
    .then(handshakeFinished)
    .then(userPush)
    .then(userOutCancel)
    .then(peerCloseNotify)
    .then(wrapAccepted)
    .then(drainFinished)
    .then(flushCloseNotify)
    .then(completeStage)
    .expect(state.stageClosed and not(state.failed) and state.wrapped == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/TlsGraphStageIsolatedSpec.scala:835-847
  run transportEofDuringTheDrainTest = start
    .then(handshakeFinished)
    .then(userPush)
    .then(userOutCancel)
    .then(transportInFinish)
    .then(wrapAccepted)
    .then(drainFinished)
    .then(flushCloseNotify)
    .then(completeStage)
    .expect(state.stageClosed and not(state.failed) and state.wrapped == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/TlsGraphStageIsolatedSpec.scala:570-586
  run eagerCloseDrainsAcceptedPlaintextTest = start
    .then(handshakeFinished)
    .then(userPush)
    .then(userPush)
    .then(userOutCancel)
    .then(wrapAccepted)
    .then(wrapAccepted)
    .then(drainFinished)
    .then(flushCloseNotify)
    .then(peerCloseNotify)
    .then(completeStage)
    .expect(state.stageClosed and not(state.failed) and state.wrapped == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:360-362
  run ignoreCancelKeepsSendingTest = start
    .then(selectIgnoreCancel)
    .then(handshakeFinished)
    .then(userOutCancel)
    .then(userPush)
    .then(wrapAccepted)
    .expect(not(state.outboundDone) and state.wrapped == 1 and state.phase == InboundClosed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/TlsSpec.scala:582-609
  run transportEofFirstTest = start
    .then(handshakeFinished)
    .then(transportInFinish)
    .then(flushCloseNotify)
    .then(completeStage)
    .expect(state.stageClosed and not(state.failed) and state.truncationReported and state.closeInboundCalls == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:333-334
  run transportEofAfterLocalCloseTest = start
    .then(handshakeFinished)
    .then(userInFinish)
    .then(closeOutboundOnUserFinish)
    .then(flushCloseNotify)
    .then(transportInFinish)
    .then(completeStage)
    .expect(state.stageClosed and not(state.failed) and not(state.truncationReported) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:350-358
  run transportEofBeforeFlushTest = start
    .then(handshakeFinished)
    .then(userInFinish)
    .then(closeOutboundOnUserFinish)
    .then(transportInFinish)
    .then(endInboundBeforeFlush)
    .then(flushCloseNotify)
    .then(completeStage)
    .expect(state.stageClosed and not(state.failed) and state.truncationReported and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:256-261
  run userFinishDiscardsBehindTheFlushTest = start
    .then(handshakeFinished)
    .then(userInFinish)
    .then(closeOutboundOnUserFinish)
    .then(deliverWhileOutboundClosed)
    .then(flushCloseNotify)
    .then(discardPlaintext)
    .expect(state.phase == AwaitingClose and state.plaintext == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:402-404
  run ignoreCompleteKeepsDeliveringTest = start
    .then(selectIgnoreComplete)
    .then(handshakeFinished)
    .then(userInFinish)
    .then(closeOutboundOnUserFinish)
    .then(deliverWhileOutboundClosed)
    .then(deliverWhileOutboundClosed)
    .then(transportInFinish)
    .then(flushCloseNotify)
    .then(completeStage)
    .expect(state.stageClosed and state.plaintext == 2 and state.truncationReported and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:341-348
  run peerCloseBeforeFlushTest = start
    .then(handshakeFinished)
    .then(userInFinish)
    .then(closeOutboundOnUserFinish)
    .then(peerCloseNotify)
    .then(flushCloseNotify)
    .then(completeStage)
    .expect(state.stageClosed and not(state.failed) and state.seen.sentClose and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:368-372
  run userCancelBeforeFlushTest = start
    .then(handshakeFinished)
    .then(userInFinish)
    .then(closeOutboundOnUserFinish)
    .then(userOutCancel)
    .then(flushCloseNotify)
    .then(discardPlaintext)
    .expect(state.phase == AwaitingClose and state.plaintext == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:256-261
  run brokenFlushAfterUserFinishTest = start
    .then(handshakeFinished)
    .then(userInFinish)
    .then(closeOutboundOnUserFinish)
    .then(engineBreaksInFlush)
    .then(completeStage)
    .expect(state.stageClosed and not(state.failed) and not(state.truncationReported) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/TlsTransportOutputCancelSpec.scala:396-407
  run transportCancelBehindTheFlushWaitsTest = start
    .then(handshakeFinished)
    .then(userInFinish)
    .then(closeOutboundOnUserFinish)
    .then(flushCloseNotify)
    .then(transportOutCancel)
    .then(peerCloseNotify)
    .then(completeStage)
    .expect(state.stageClosed and not(state.failed) and not(state.truncationReported) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/TlsTransportOutputCancelSpec.scala:411-424
  run transportCancelBeforeFlushTest = start
    .then(handshakeFinished)
    .then(userInFinish)
    .then(closeOutboundOnUserFinish)
    .then(transportOutCancel)
    .then(runTransportOutputCancelled)
    .then(deliverTruncation)
    .then(completeStage)
    .expect(state.stageClosed and not(state.failed) and state.truncationReported and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/TlsTransportOutputCancelSpec.scala:427-436
  run bothCancelsBehindTheFlushTest = start
    .then(handshakeFinished)
    .then(userInFinish)
    .then(closeOutboundOnUserFinish)
    .then(flushCloseNotify)
    .then(transportOutCancel)
    .then(userOutCancel)
    .then(completeStage)
    .expect(state.stageClosed and not(state.failed) and not(state.truncationReported) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:398-408
  run userFinishClosesOutboundTest = start
    .then(handshakeFinished)
    .then(userPush)
    .then(wrapAccepted)
    .then(userInFinish)
    .then(closeOutboundOnUserFinish)
    .then(flushCloseNotify)
    .then(peerCloseNotify)
    .then(completeStage)
    .expect(state.stageClosed and not(state.failed) and state.outboundDone and state.inboundDone and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:402-404
  run ignoreCompleteKeepsOutboundTest = start
    .then(selectIgnoreComplete)
    .then(handshakeFinished)
    .then(userInFinish)
    .then(closeOutboundOnUserFinish)
    .expect(not(state.outboundDone) and state.phase == OutboundClosed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:341-348
  run ignoreCompletePeerCloseAfterUserFinishTest = start
    .then(selectIgnoreComplete)
    .then(handshakeFinished)
    .then(userInFinish)
    .then(closeOutboundOnUserFinish)
    .then(peerCloseNotify)
    .then(completeStage)
    .expect(state.stageClosed and not(state.failed) and not(state.outboundDone) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/TlsTransportOutputCancelSpec.scala:276-289
  run transportCancelReportsTruncationTest = start
    .then(handshakeFinished)
    .then(transportOutCancel)
    .then(runTransportOutputCancelled)
    .then(deliverTruncation)
    .then(completeStage)
    .expect(state.stageClosed and not(state.failed) and state.truncationReported
      and shouldReportInboundTruncation(true, false, false)
      and not(shouldReportInboundTruncation(false, false, false))
      and transportOutputCancellationReady(false, false, true, false, false)
      and not(transportOutputCancellationReady(false, true, true, false, false)) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/TlsTransportOutputCancelSpec.scala:265-274
  run transportCancelBeforeHandshakeTest = start
    .then(transportOutCancel)
    .then(runTransportOutputCancelled)
    .then(completeStage)
    .expect(state.stageClosed and not(state.failed) and not(state.truncationReported)
      and hasCompleteTlsRecord(10, 3, 23, 5, 64)
      and not(hasCompleteTlsRecord(8, 3, 23, 5, 64))
      and hasCompleteTlsRecord(5, 1, 23, 100, 64)
      and hasCompleteTlsRecord(5, 3, 23, 100, 64)
      and not(hasCompleteTlsRecord(4, 3, 23, 0, 64)) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:398-408
  run ignoreCancelThenUserFinishClosesOutboundTest = start
    .then(selectIgnoreCancel)
    .then(handshakeFinished)
    .then(userOutCancel)
    .then(userInFinish)
    .then(closeOutboundOnUserFinish)
    .then(flushCloseNotify)
    .then(peerCloseNotify)
    .then(completeStage)
    .expect(state.stageClosed and not(state.failed) and state.outboundDone and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/TlsTransportOutputCancelSpec.scala:291-302
  run cancelWhileTruncationPendingTest = start
    .then(handshakeFinished)
    .then(transportOutCancel)
    .then(runTransportOutputCancelled)
    .then(cancelWhileTruncationPending)
    .then(completeStage)
    .expect(state.stageClosed and not(state.failed) and not(state.truncationReported) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:512-522
  run unwrapReentryBoundTest = start
    .then(unwrapNeedsWrap)
    .then(unwrapNeedsWrap)
    .then(unwrapNeedsWrap)
    .expect(state.failed and state.bufferReleases == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:679-680
  run unwrapReentryResetTest = start
    .then(unwrapNeedsWrap)
    .then(flushToUser)
    .then(unwrapNeedsWrap)
    .then(handshakeFinished)
    .expect(not(state.failed) and state.reentries == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:679-685
  run unwrapResetAfterCancelTest = start
    .then(selectIgnoreCancel)
    .then(handshakeFinished)
    .then(userOutCancel)
    .then(unwrapNeedsWrap)
    .then(flushToUser)
    .expect(state.phase == InboundClosed and state.reentries == 0 and state.plaintext == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:535-537
  run partialOkTest = start
    .then(partialOk)
    .expect(state.plaintext == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:546-548
  run partialUnderflowTest = start
    .then(unwrapNeedsWrap)
    .then(partialUnderflow)
    .expect(state.plaintext == 0 and state.reentries == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:546-547
  run underflowWithPlaintextTest = start
    .then(underflowWithPlaintext)
    .expect(state.plaintext == 1 and invariant)

  // fraktor-added: an overflow is a defect of the engine.
  run bufferOverflowTest = start
    .then(handshakeFinished)
    .then(userPush)
    .then(bufferOverflow)
    .expect(state.failed and state.accepted == 0 and state.stageClosed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:529-537
  run needUnwrapTest = start
    .then(unwrapNeedsWrap)
    .then(needUnwrap)
    .expect(not(state.sessionEstablished) and state.reentries == 0 and state.plaintext == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:587-589
  run needTaskTest = start
    .then(unwrapNeedsWrap)
    .then(needTask)
    .expect(not(state.sessionEstablished) and state.reentries == 0 and state.plaintext == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/TLS.scala:94-95
  run engineSelectionTest = start
    .then(failTls)
    .expect(state.failed
      and configuredEngineSource(true, false) == FromProperty
      and configuredEngineSource(true, true) == FromSettings
      and configuredEngineSource(false, false) == FromSettings and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:350-358
  run transportEofWaitsForAHeldRecordTest = start
    .then(handshakeFinished)
    .then(holdRecord)
    .then(transportInFinish)
    .then(readHeldRecord)
    .then(flushCloseNotify)
    .then(completeStage)
    .expect(state.stageClosed and state.plaintext == 2 and state.truncationReported and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:350-358
  run transportEofWaitsForAHeldRecordInTheHalfCloseTest = start
    .then(selectIgnoreComplete)
    .then(handshakeFinished)
    .then(userInFinish)
    .then(closeOutboundOnUserFinish)
    .then(holdRecord)
    .then(transportInFinish)
    .then(readHeldRecord)
    .then(flushCloseNotify)
    .then(completeStage)
    .expect(state.stageClosed and state.plaintext == 2 and state.truncationReported and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:250-261
  run flushDiscardsAHeldRecordTest = start
    .then(handshakeFinished)
    .then(userInFinish)
    .then(closeOutboundOnUserFinish)
    .then(holdRecord)
    .then(transportInFinish)
    .then(flushCloseNotify)
    .then(completeStage)
    .expect(state.stageClosed and state.plaintext == 1 and not(state.truncationReported) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:512-522
  run flushGoesBeforeARecordTheEngineLeavesTest = start
    .then(handshakeFinished)
    .then(userInFinish)
    .then(closeOutboundOnUserFinish)
    .then(recordNeedsWrap)
    .then(transportInFinish)
    .then(flushCloseNotify)
    .then(completeStage)
    .expect(state.stageClosed and state.plaintext == 0 and not(state.truncationReported) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:535-548
  run partialTailDoesNotHideTheTruncationTest = start
    .then(handshakeFinished)
    .then(userInFinish)
    .then(closeOutboundOnUserFinish)
    .then(deliverBeforeAPartialTail)
    .then(transportInFinish)
    .then(endInboundBeforeFlush)
    .then(flushCloseNotify)
    .then(completeStage)
    .expect(state.stageClosed and state.plaintext == 1 and state.truncationReported and invariant)

  // fraktor-added: the negative control breaks `truncationComesAfterTheRecords`.
  run mutantTruncationBeforeAHeldRecordTest = start
    .then(handshakeFinished)
    .then(userInFinish)
    .then(closeOutboundOnUserFinish)
    .then(recordNeedsWrap)
    .then(transportInFinish)
    .then(mutantTruncationBeforeAHeldRecord)
    .expect(not(truncationComesAfterTheRecords) and not(invariant))

  // fraktor-added: the negative control loses the report of the truncation.
  run mutantPartialTailHidesTheEndTest = start
    .then(handshakeFinished)
    .then(userInFinish)
    .then(closeOutboundOnUserFinish)
    .then(deliverBeforeAPartialTail)
    .then(transportInFinish)
    .then(mutantPartialTailHidesTheEnd)
    .expect(state.phase == Completed and not(state.truncationReported) and not(state.inboundDone))

  // fraktor-added: the negative control breaks `peerCloseEndsTheSession`.
  run mutantPeerCloseGoesOnTest = start
    .then(handshakeFinished)
    .then(mutantPeerCloseGoesOn)
    .then(userInFinish)
    .expect(not(peerCloseEndsTheSession) and not(invariant))

  // fraktor-added: the negative control breaks `cancelClosesTheOutboundSide`.
  run mutantCancelAfterCompleteIgnoredTest = start
    .then(selectIgnoreComplete)
    .then(handshakeFinished)
    .then(userInFinish)
    .then(closeOutboundOnUserFinish)
    .then(mutantCancelAfterCompleteIgnored)
    .expect(not(cancelClosesTheOutboundSide) and not(invariant))

  // fraktor-added: the negative control breaks `closeRecordsFlushedBeforeCompletion`.
  run mutantCompleteBetweenWrapsTest = start
    .then(handshakeFinished)
    .then(peerCloseNeedsWrap)
    .then(mutantCompleteBetweenWraps)
    .expect(not(closeRecordsFlushedBeforeCompletion) and not(invariant))

  // fraktor-added: the negative control breaks `cancelWaitsForThePeer`.
  run mutantLeaveAfterFlushTest = start
    .then(handshakeFinished)
    .then(userOutCancel)
    .then(mutantLeaveAfterFlush)
    .expect(not(cancelWaitsForThePeer) and not(invariant))

  // fraktor-added: the negative control breaks `waitTellsTheUserNothing`.
  run mutantHalfCloseAfterFlushTest = start
    .then(handshakeFinished)
    .then(userInFinish)
    .then(closeOutboundOnUserFinish)
    .then(mutantHalfCloseAfterFlush)
    .then(deliverWhileOutboundClosed)
    .expect(not(waitTellsTheUserNothing) and not(invariant))

  // fraktor-added: the negative control breaks `waitTellsTheUserNothing`.
  run mutantTruncationAfterFlushTest = start
    .then(handshakeFinished)
    .then(userInFinish)
    .then(closeOutboundOnUserFinish)
    .then(flushCloseNotify)
    .then(mutantTruncationAfterFlush)
    .expect(not(waitTellsTheUserNothing) and not(invariant))

  // fraktor-added: the negative control breaks no invariant, only the replay.
  run mutantTransportCancelEndsWaitTest = start
    .then(handshakeFinished)
    .then(userInFinish)
    .then(closeOutboundOnUserFinish)
    .then(flushCloseNotify)
    .then(mutantTransportCancelEndsWait)
    .then(runTransportOutputCancelled)
    .expect(state.phase == Completed and state.truncationPending)

  // fraktor-added: the negative control breaks no invariant, only the replay.
  run mutantCompleteBeforeFlushTest = start
    .then(handshakeFinished)
    .then(mutantCompleteBeforeFlush)
    .expect(state.phase == Completed and not(state.outboundDone))

  // fraktor-added: the negative control breaks `closeInboundAttemptReportsTruncation`.
  run mutantCloseInboundAfterPeerTest = start
    .then(handshakeFinished)
    .then(peerCloseNotify)
    .then(mutantCloseInboundAfterPeer)
    .expect(not(closeInboundAttemptReportsTruncation) and not(invariant))

  // fraktor-added: the negative control breaks `acceptedPlaintextDrainedBeforeClose`.
  run mutantCancelDropsAcceptedTest = start
    .then(handshakeFinished)
    .then(userPush)
    .then(mutantCancelDropsAccepted)
    .expect(not(acceptedPlaintextDrainedBeforeClose) and not(invariant))

  // fraktor-added: the negative control breaks `ignoreCancelKeepsOutboundOpen`.
  run mutantIgnoreCancelClosesTest = start
    .then(selectIgnoreCancel)
    .then(handshakeFinished)
    .then(mutantIgnoreCancelCloses)
    .expect(not(ignoreCancelKeepsOutboundOpen) and not(invariant))

  // fraktor-added: the negative control breaks `ignoreCompleteKeepsOutboundOpen`.
  run mutantIgnoreCompleteClosesTest = start
    .then(selectIgnoreComplete)
    .then(userInFinish)
    .then(mutantIgnoreCompleteCloses)
    .expect(not(ignoreCompleteKeepsOutboundOpen) and not(invariant))

  // fraktor-added: the negative control breaks `truncationOnlyForEstablishedSession`.
  run mutantTruncationBeforeHandshakeTest = start
    .then(transportOutCancel)
    .then(mutantTruncationBeforeHandshake)
    .then(deliverTruncation)
    .expect(not(truncationOnlyForEstablishedSession) and not(invariant))

  // fraktor-added: the negative control breaks `noCompletionWithPendingTruncation`.
  run mutantCompleteWithPendingTruncationTest = start
    .then(handshakeFinished)
    .then(transportOutCancel)
    .then(runTransportOutputCancelled)
    .then(mutantCompleteWithPendingTruncation)
    .expect(not(noCompletionWithPendingTruncation) and not(invariant))

  // fraktor-added: the negative control breaks `buffersReleasedOnce`.
  run mutantReleaseTwiceTest = start
    .then(failTls)
    .then(mutantReleaseTwice)
    .expect(not(buffersReleasedOnce) and not(invariant))

  // fraktor-added: the negative control breaks `reentriesBounded`.
  run mutantUnboundedReentryTest = start
    .then(unwrapNeedsWrap)
    .then(unwrapNeedsWrap)
    .then(mutantUnboundedReentry)
    .expect(not(reentriesBounded) and not(invariant))

  // fraktor-added: the negative control breaks no invariant, only the replay.
  run mutantUnderflowGoesOnTest = start
    .then(unwrapNeedsWrap)
    .then(mutantUnderflowGoesOn)
    .expect(not(state.stageClosed))

  // fraktor-added: the negative control breaks no invariant, only the replay.
  run mutantUnderflowDropsPlaintextTest = start
    .then(mutantUnderflowDropsPlaintext)
    .expect(not(state.stageClosed))

  // fraktor-added: the negative control breaks no invariant, only the replay.
  run mutantOverflowGoesOnTest = start
    .then(handshakeFinished)
    .then(userPush)
    .then(mutantOverflowGoesOn)
    .expect(not(state.stageClosed))

  // fraktor-added: the negative control breaks no invariant, only the replay.
  run mutantNeedUnwrapEstablishesTest = start
    .then(unwrapNeedsWrap)
    .then(mutantNeedUnwrapEstablishes)
    .then(userPush)
    .then(wrapAccepted)
    .expect(not(state.stageClosed))

  // fraktor-added: the negative control breaks no invariant, only the replay.
  run mutantNeedTaskEstablishesTest = start
    .then(unwrapNeedsWrap)
    .then(mutantNeedTaskEstablishes)
    .then(userPush)
    .then(wrapAccepted)
    .expect(not(state.stageClosed))

  // fraktor-added: the negative control breaks no invariant, only the replay.
  run mutantPeerCloseFlushesAgainTest = start
    .then(handshakeFinished)
    .then(userInFinish)
    .then(closeOutboundOnUserFinish)
    .then(flushCloseNotify)
    .then(mutantPeerCloseFlushesAgain)
    .expect(not(state.stageClosed))
}
