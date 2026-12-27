// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// One remote address and up to two incarnations per exchange. The stream has demand throughout.
// Time advances to the indicated timer. Counts are per transition except for
// requests, which include the initial request and retries at one-second intervals.
// The timeout is five seconds. No retry is sent at the deadline.
// Phase and requests are those of the control lane, which probes after three idle seconds. An ordinary
// lane of the same association can use it in between.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:289-330, remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:1156-1205, remote/src/main/scala/org/apache/pekko/remote/artery/ArteryTransport.scala:150-219, remote/src/main/scala/org/apache/pekko/remote/artery/Handshake.scala:81-221, remote/src/main/scala/org/apache/pekko/remote/artery/Handshake.scala:247-335, remote/src/main/scala/org/apache/pekko/remote/artery/InboundQuarantineCheck.scala:43-84, remote/src/main/scala/org/apache/pekko/remote/artery/ArteryTransport.scala:918-969
// spec: remote/src/test/scala/org/apache/pekko/remote/artery/OutboundHandshakeSpec.scala:65-165, remote/src/test/scala/org/apache/pekko/remote/artery/InboundHandshakeSpec.scala:66-114
// Differences: none.
module artery_handshake_stages_contract {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Handshake.scala:81-221
  type Phase = Start | Waiting | Active | TimedOut

  // fraktor-added: observations on an inbound lane and its reply channel.
  type Event = Idle | Unknown | Accepted | Refused | Flush | ControlFlush | OrdinaryHint | ControlHint | Draining | Expired | Missing | Silent | Replied | Injected | Probed | Restarted | RetiredRestarted | LateFrame | TakenBack | LiveDelivery | OrdinaryUsed | ProbeSkipped | EarlierDelivery

  // fraktor-added: delivery, replies and scheduled work observed for one peer.
  type State = {
    phase: Phase, event: Event, requests: int, forwarded: bool, replies: int, scheduled: bool, harmless: bool
  }

  // fraktor-added: the current observation.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Handshake.scala:81-84
  pure val initial: State = { phase: Start, event: Idle, requests: 0, forwarded: false, replies: 0, scheduled: false, harmless: false }

  // fraktor-added: start with an unassociated peer.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/OutboundHandshakeSpec.scala:65-165
  action pull: bool = all {
    state == initial,
    state' = { ...state, phase: Waiting, requests: 1 },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Handshake.scala:213-215
  action retry: bool = all {
    state.phase == Waiting and state.requests == 1,
    state' = { ...state, requests: 2 },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Handshake.scala:216-219
  action timeout: bool = all {
    state.phase == Waiting,
    state' = { ...state, phase: TimedOut, requests: 5 },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Handshake.scala:247-264
  action complete: bool = all {
    state.phase == Waiting,
    state' = { ...state, phase: Active },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/InboundHandshakeSpec.scala:66-114
  action unknown: bool = all {
    state == initial,
    state' = { ...state, event: Unknown },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Handshake.scala:282-289
  action request: bool = all {
    state.event == Unknown,
    state' = { ...state, event: Replied, replies: 1 },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/InboundHandshakeSpec.scala:66-114
  action deliver: bool = all {
    state.event == Replied,
    state' = { ...state, event: Accepted, forwarded: true, replies: 0 },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/InboundQuarantineCheck.scala:43-84
  action quarantined: bool = all {
    state.event == Replied,
    state' = { ...state, event: Refused, replies: 1 },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/InboundQuarantineCheck.scala:43-84
  action heartbeat: bool = all {
    state.event == Replied,
    state' = { ...state, event: Silent, replies: 0 },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/ArteryTransport.scala:945-958
  action flush: bool = {
    nondet onControl = Set(true, false).oneOf()
    all {
      state == initial,
      state' = { ...state, event: if (onControl) ControlFlush else Flush, replies: 1 },
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/ArteryTransport.scala:918-937
  action ordinary: bool = all {
    state == initial,
    state' = { ...state, event: OrdinaryHint, replies: 1 },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/ArteryTransport.scala:918-937
  // The hint counts for the current incarnation, also for one that took the association back.
  action control: bool = all {
    state.event == Replied or state.event == TakenBack,
    state' = { ...state, event: ControlHint, replies: 1, scheduled: true },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/ArteryTransport.scala:925-929
  action endControl: bool = all {
    state.event == ControlHint,
    state' = { ...state, event: Draining, replies: 0 },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/ArteryTransport.scala:925-929
  action expire: bool = all {
    state.event == ControlHint or state.event == Draining,
    state' = { ...state, event: Expired, replies: 0, scheduled: false, harmless: true },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/ArteryTransport.scala:930-933
  action missing: bool = all {
    state == initial,
    state' = { ...state, event: Missing },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/OutboundHandshakeSpec.scala:65-165
  action inject: bool = all {
    state.phase == Active and state.event == Idle,
    state' = { ...state, event: Injected, requests: state.requests + 1, forwarded: true },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/OutboundHandshakeSpec.scala:65-165
  action probe: bool = all {
    state.phase == Active and state.event == Idle,
    state' = { ...state, event: Probed, requests: state.requests + 1 },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Handshake.scala:167-173
  // An ordinary lane injects a request at two seconds and renews the timestamp of the association.
  // Without a retry before it, the next probe of the control lane is due one second later.
  action ordinaryUse: bool = all {
    state.phase == Active and state.event == Idle and state.requests == 1,
    state' = { ...state, event: OrdinaryUsed },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Handshake.scala:175-190
  // The probe is due, but another lane used the association one second ago.
  action skipProbe: bool = all {
    state.event == OrdinaryUsed,
    state' = { ...state, event: ProbeSkipped },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Handshake.scala:175-190
  // Three seconds later no lane has used the association for the whole interval.
  action probeAfterUse: bool = all {
    state.event == ProbeSkipped,
    state' = { ...state, event: Probed, requests: state.requests + 1 },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:289-330
  action restartPeer: bool = {
    nondet retireFirst = Set(true, false).oneOf()
    all {
      state.event == Replied,
      state' = { ...state, event: if (retireFirst) RetiredRestarted else Restarted, replies: 0 },
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:289-330
  // A delayed request or control response of the earlier incarnation starts a new incarnation with that
  // identifier. A quarantined one becomes the current one as well, and stays quarantined.
  action lateHandshake: bool = {
    nondet isRequest = Set(true, false).oneOf()
    all {
      state.event == Restarted or state.event == RetiredRestarted,
      state' = { ...state, event: if (state.event == Restarted) TakenBack else LateFrame, replies: if (isRequest) 1 else 0 },
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Handshake.scala:318-335
  // The displaced incarnation stays registered, so its messages are still delivered.
  action livePayload: bool = all {
    state.event == LateFrame or state.event == TakenBack,
    state' = { ...state, event: LiveDelivery, replies: 0, forwarded: true },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Handshake.scala:318-335
  // The registry keeps the identifier of a replaced incarnation (Association.scala:1156-1205), so its
  // messages in flight are still delivered.
  action earlierPayload: bool = all {
    state.event == Restarted,
    state' = { ...state, event: EarlierDelivery, replies: 0, forwarded: true },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/InboundQuarantineCheck.scala:43-84
  // Quarantine outlives the replacement and is checked apart from the registry.
  action retiredPayload: bool = all {
    state.event == RetiredRestarted,
    state' = { ...state, event: Refused, replies: 1 },
  }

  // fraktor-added: observe the same state without advancing a timer.
  action idle: bool = all {
    state.phase == TimedOut or Set(Accepted, Refused, Flush, ControlFlush, OrdinaryHint, Expired, Missing, Silent, Injected, Probed, LiveDelivery, EarlierDelivery).contains(state.event),
    state' = state,
  }

  // fraktor-added: one bounded exchange. Terminal observations stutter.
  action step: bool = any {
    pull,
    retry,
    timeout,
    complete,
    unknown,
    request,
    deliver,
    restartPeer,
    lateHandshake,
    livePayload,
    earlierPayload,
    retiredPayload,
    quarantined,
    heartbeat,
    flush,
    ordinary,
    control,
    endControl,
    expire,
    missing,
    inject,
    probe,
    ordinaryUse,
    skipProbe,
    probeAfterUse,
    idle,
  }

  // fraktor-added: the part of `step` that replaces an incarnation, so that a replay reaches each outcome.
  action restartStep: bool = any {
    unknown,
    request,
    restartPeer,
    lateHandshake,
    livePayload,
    earlierPayload,
    retiredPayload,
    idle,
  }

  // fraktor-added: the peer that took the association back announces its end, so a replay reaches the quarantine.
  action takenBackStep: bool = any {
    unknown,
    request,
    mutantReplacePeer,
    lateHandshake,
    all { state.event == TakenBack, control },
    expire,
    idle,
  }

  // fraktor-added: the late handshake is ignored, so the hint of its incarnation quarantines nothing.
  action mutantIgnoreLate: bool = all {
    state.event == ControlHint,
    state' = { ...state, event: Expired, replies: 0, scheduled: false, harmless: false },
  }

  // fraktor-added: reach the deadline of the incarnation that took the association back.
  action mutantStepIgnoreLate: bool = any {
    unknown,
    request,
    mutantReplacePeer,
    lateHandshake,
    all { state.event == TakenBack, control },
    mutantIgnoreLate,
  }

  // fraktor-added: a stale completion displaces the live origin and its next payload is lost.
  action mutantDropLive: bool = all {
    state.event == LateFrame or state.event == TakenBack,
    state' = { ...state, event: LiveDelivery, replies: 0, forwarded: false },
  }

  // fraktor-added: follow the same two incarnations up to the delivery under test.
  action mutantStepStale: bool = any { unknown, request, restartPeer, lateHandshake, mutantDropLive }

  // fraktor-added: the control lane reads a timestamp of its own and misses the use by the ordinary lane.
  action mutantLaneLocalUse: bool = all {
    state.event == OrdinaryUsed,
    state' = { ...state, event: ProbeSkipped, requests: state.requests + 1 },
  }

  // fraktor-added: reach the probe that is due after the ordinary lane used the association.
  action mutantStepLaneLocalUse: bool = any { pull, complete, ordinaryUse, mutantLaneLocalUse }

  // fraktor-added: negative control for Unknown.
  action mutantUnknown: bool = all {
    state == initial,
    state' = { ...state, event: Unknown, forwarded: true },
  }

  // fraktor-added: negative control for Ordinary.
  action mutantOrdinary: bool = all {
    state == initial,
    state' = { ...state, event: OrdinaryHint, replies: 1, scheduled: true },
  }

  // fraktor-added: negative control for Quarantined.
  action mutantQuarantined: bool = all {
    state.event == Replied,
    state' = { ...state, event: Refused, replies: 1, forwarded: true },
  }

  // fraktor-added: a new incarnation replaces a peer that is not quarantined.
  action mutantReplacePeer: bool = all {
    state.event == Replied,
    state' = { ...state, event: Restarted, replies: 0 },
  }

  // fraktor-added: admission forgets the replaced incarnation and its message is lost.
  action mutantDropEarlier: bool = all {
    state.event == Restarted,
    state' = { ...state, event: EarlierDelivery, replies: 0, forwarded: false },
  }

  // fraktor-added: reach the message that the replaced incarnation still had in flight.
  action mutantStepDropEarlier: bool = any { unknown, request, mutantReplacePeer, mutantDropEarlier }

  // fraktor-added: the inbound connection cancels a transport deadline.
  action mutantLoseDeadline: bool = all {
    state.event == ControlHint,
    state' = { ...state, event: Draining, replies: 0, scheduled: false },
  }

  // fraktor-added: close the connection after the hint.
  action mutantStepDeadline: bool = any { unknown, request, control, mutantLoseDeadline }

  // fraktor-added: establish an association before the quarantine mutation.
  action mutantStepQuarantined: bool = any { unknown, request, mutantQuarantined }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/ArteryTransport.scala:918-969
  val invariant: bool = and {
    state.forwarded implies (state.event == Accepted or state.event == Injected or state.event == LiveDelivery or state.event == EarlierDelivery),
    (state.event == LiveDelivery or state.event == EarlierDelivery) implies state.forwarded,
    state.scheduled == (state.event == ControlHint or state.event == Draining),
    state.harmless == (state.event == Expired),
    (state.event == Refused or state.event == Flush or state.event == ControlFlush) implies state.replies == 1,
    state.phase == Waiting implies (state.requests >= 1 and state.requests <= 2),
    (state.event == OrdinaryUsed or state.event == ProbeSkipped) implies state.requests == 1,
  }

  // fraktor-added: check payload delivery across a delayed handshake.
  run liveAfterRestartTest = init.then(unknown).then(request).then(restartPeer).then(lateHandshake).then(livePayload)
    .expect(state.forwarded and invariant)

  // fraktor-added: the earlier incarnation is the current one again, so its hint quarantines it.
  run takenBackTest = init.then(unknown).then(request).then(mutantReplacePeer).then(lateHandshake)
    .expect(state.event == TakenBack and invariant).then(control).then(expire)
    .expect(state.harmless and invariant)

  // fraktor-added: an ignored late handshake leaves the other incarnation the current one.
  run ignoredLateTest = init.then(unknown).then(request).then(mutantReplacePeer).then(lateHandshake)
    .then(control).then(mutantIgnoreLate)
    .expect(not(invariant))

  // fraktor-added: a message of the replaced incarnation is delivered.
  run earlierPayloadTest = init.then(unknown).then(request).then(mutantReplacePeer).then(earlierPayload)
    .expect(state.forwarded and invariant)

  // fraktor-added: quarantine is checked apart from the registry.
  run retiredPayloadTest = init.then(unknown).then(request).then(restartPeer)
    .then(any { retiredPayload, earlierPayload })
    .expect(state.forwarded == (state.event == EarlierDelivery) and invariant)

  // fraktor-added: losing a message of the replaced incarnation breaks delivery.
  run droppedEarlierTest = init.then(unknown).then(request).then(mutantReplacePeer).then(mutantDropEarlier)
    .expect(not(invariant))

  // fraktor-added: losing the live peer breaks delivery.
  run displacedPeerTest = init.then(unknown).then(request).then(restartPeer).then(lateHandshake).then(mutantDropLive)
    .expect(not(invariant))

  // fraktor-added: exercise retry.
  run retryTest = init.then(pull).then(retry).then(timeout)
    .expect(state.phase == TimedOut and invariant)

  // fraktor-added: exercise release.
  run releaseTest = init.then(pull).then(complete).then(inject)
    .expect(state.forwarded and invariant)

  // fraktor-added: exercise probe.
  run probeTest = init.then(pull).then(complete).then(probe)
    .expect(state.requests == 2 and invariant)

  // fraktor-added: a use by the ordinary lane defers the probe of the control lane.
  run sharedUseTest = init.then(pull).then(complete).then(ordinaryUse).then(skipProbe)
    .expect(state.requests == 1 and invariant).then(probeAfterUse)
    .expect(state.requests == 2 and invariant)

  // fraktor-added: detect a timestamp that belongs to one lane.
  run laneLocalUseTest = init.then(pull).then(complete).then(ordinaryUse).then(mutantLaneLocalUse)
    .expect(not(invariant))

  // fraktor-added: exercise gate.
  run gateTest = init.then(unknown).then(request).then(deliver)
    .expect(state.forwarded and invariant)

  // fraktor-added: exercise drop.
  run dropTest = init.then(unknown).then(request).then(quarantined)
    .expect(not(state.forwarded) and invariant)

  // fraktor-added: exercise quiet.
  run quietTest = init.then(unknown).then(request).then(heartbeat)
    .expect(state.replies == 0 and invariant)

  // fraktor-added: exercise shutdown.
  run shutdownTest = init.then(unknown).then(request).then(control).then(expire)
    .expect(state.harmless and invariant)

  // fraktor-added: the transport survives the inbound connection.
  run drainTest = init.then(unknown).then(request).then(control).then(endControl).then(expire)
    .expect(state.harmless and invariant)

  // fraktor-added: detect early deadline cancellation.
  run lostDeadlineTest = init.then(unknown).then(request).then(control).then(mutantLoseDeadline)
    .expect(not(invariant))

  // fraktor-added: exercise ordinary.
  run ordinaryTest = init.then(ordinary)
    .expect(not(state.scheduled) and invariant)

  // fraktor-added: exercise flush.
  run flushTest = init.then(flush)
    .expect(state.replies == 1 and invariant)

  // fraktor-added: exercise missing.
  run missingTest = init.then(missing)
    .expect(state.replies == 0 and invariant)

  // fraktor-added: exercise illegalDelivery.
  run illegalDeliveryTest = init.then(mutantUnknown)
    .expect(not(invariant))

  // fraktor-added: exercise illegalTimer.
  run illegalTimerTest = init.then(mutantOrdinary)
    .expect(not(invariant))

  // fraktor-added: exercise illegalOrigin.
  run illegalOriginTest = init.then(unknown).then(request).then(mutantQuarantined)
    .expect(not(invariant))
}
