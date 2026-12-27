// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// The timers of the outbound streams of one association (`OutboundStreams::use_timers`).
//
// The idle timer runs with the control stream. A tick stops the streams that nobody has used for a while, and
// quarantines the peer after a longer while. A quarantined peer keeps its streams until the quarantine timer comes. A
// peer without a UID cannot be quarantined, so the tick of the idle timer stops the streams itself. The end of the
// control stream cancels the idle timer, and the next start books it again.
//
// The control stream survives an idle stop, which only closes its connection (`outbound_streams_boundary.qnt`).
//
// Left out: the length of the times (`IdleAssociation` in `tools/lean/product/RemoteDomain/Proofs.lean`), and the
// removal by the transport (`crates/remote/bundle/tests/remote_stream/inbound.rs`).
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:300-325, remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:627-752, remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:965-1083
// spec: no counterpart.
// Differences: none.
module outbound_timers_rules {
  // fraktor-added: what the timers may do, and a flag for each broken promise.
  type Contract = {
    isUsed: bool,
    isQuarantined: bool,
    stoppedInUse: bool,
    stoppedForAPeerInOrder: bool,
    quarantinedTwice: bool,
  }

  // fraktor-added: an association that was just used.
  pure val initial: Contract = {
    isUsed: true,
    isQuarantined: false,
    stoppedInUse: false,
    stoppedForAPeerInOrder: false,
    quarantinedTwice: false,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:693
  pure def uses(c: Contract): Contract = { ...c, isUsed: true }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:693
  pure def ages(c: Contract): Contract = { ...c, isUsed: false }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:709-745
  pure def stopsIdle(c: Contract): Contract = { ...c, stoppedInUse: c.stoppedInUse or c.isUsed }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:694-701
  pure def quarantines(c: Contract): Contract =
    { ...c, isQuarantined: true, quarantinedTwice: c.quarantinedTwice or c.isQuarantined }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:313
  pure def renews(c: Contract): Contract = { ...c, isQuarantined: false }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:657-660
  pure def stopsQuarantined(c: Contract): Contract =
    { ...c, stoppedForAPeerInOrder: c.stoppedForAPeerInOrder or not(c.isQuarantined) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:649-747
  pure def contractHolds(c: Contract): bool =
    not(c.stoppedInUse) and not(c.stoppedForAPeerInOrder) and not(c.quarantinedTwice)
}

module outbound_timers_boundary {
  import outbound_timers_rules as contract
  import outbound_timers_rules.contractHolds

  // fraktor-added: a stream that has not started.
  pure val WAITING: Lane = { phase: Waiting, starts: 0, restarts: 0 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:77-120
  type Phase = Waiting | Running | Lazy | Closed

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:702-708
  type Uid = Unknown | Known | Quarantined

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:694-709
  type Age = Fresh | Idle | Forgotten

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:122-124
  type LaneName = Control | Ordinary

  // fraktor-added: one stream, with the number of its starts and of its ends that it recovers from.
  type Lane = { phase: Phase, starts: int, restarts: int }

  // fraktor-added: the streams, the association, the timers that are booked, and the contract state.
  type State = {
    control: Lane,
    ordinary: Lane,
    uid: Uid,
    age: Age,
    isIdleBooked: bool,
    isStopBooked: bool,
    quarantines: int,
    seen: contract::Contract,
  }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:758-765
  pure val initial: State = {
    control: WAITING,
    ordinary: WAITING,
    uid: Unknown,
    age: Fresh,
    isIdleBooked: false,
    isStopBooked: false,
    quarantines: 0,
    seen: contract::initial,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:784
  pure def started(lane: Lane): Lane = { ...lane, phase: Running, starts: lane.starts + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:1055-1063
  pure def rested(lane: Lane): Lane =
    if (lane.phase == Running) { ...lane, phase: Lazy, restarts: lane.restarts + 1 } else lane

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:663-677
  pure def quarantineStops(s: State): State =
    { ...s, control: rested(s.control), ordinary: rested(s.ordinary), isIdleBooked: false }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:687-747
  pure def idleTicked(s: State): State = {
    val isForgotten = s.age == Forgotten and s.uid != Quarantined
    if (isForgotten and s.uid == Unknown) { ...quarantineStops(s), quarantines: s.quarantines + 1 }
    else if (isForgotten) {
      ...s,
      uid: Quarantined,
      isStopBooked: true,
      quarantines: s.quarantines + 1,
      seen: contract::quarantines(s.seen),
    }
    else if (s.age != Fresh) { ...s, ordinary: rested(s.ordinary), seen: contract::stopsIdle(s.seen) }
    else s
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:655-661
  pure def stopTicked(s: State): State = {
    val fired = { ...s, isStopBooked: false }
    if (s.uid == Quarantined) { ...quarantineStops(fired), seen: contract::stopsQuarantined(s.seen) } else fired
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:107-120
  pure def sent(s: State, name: LaneName): State = {
    val used = { ...s, age: Fresh, seen: contract::uses(s.seen) }
    if (name == Control and s.control.phase == Lazy) { ...used, control: started(s.control), isIdleBooked: true }
    else if (name == Ordinary and s.ordinary.phase == Lazy) { ...used, ordinary: started(s.ordinary) }
    else used
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:627-647
  pure def closed(s: State): State = {
    ...s,
    control: { ...s.control, phase: Closed },
    ordinary: { ...s.ordinary, phase: Closed },
    isIdleBooked: false,
    isStopBooked: false,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:758-765
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:766-815
  action associate: bool = all {
    state.control.phase == Waiting,
    state' = { ...state, control: started(state.control), ordinary: started(state.ordinary), isIdleBooked: true },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:107-120
  action send: bool = {
    nondet name = Set(Control, Ordinary).oneOf()
    all { state.control.phase.in(Set(Running, Lazy)), state' = sent(state, name) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:693
  action passTime: bool = all {
    state.age != Forgotten,
    state' = { ...state, age: if (state.age == Fresh) Idle else Forgotten, seen: contract::ages(state.seen) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:300-325
  action learnUid: bool = all {
    state.uid != Known,
    state.control.phase != Closed,
    state' = { ...state, uid: Known, isStopBooked: false, seen: contract::renews(state.seen) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:687-747
  action tickIdle: bool = all { state.isIdleBooked, state' = idleTicked(state) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:655-661
  action tickStop: bool = all { state.isStopBooked, state' = stopTicked(state) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:627-647
  action remove: bool = all { state.control.phase.in(Set(Running, Lazy)), state' = closed(state) }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { associate, send, passTime, learnUid, tickIdle, tickStop, remove }

  // fraktor-added: negative control, a tick that stops a stream in use.
  action mutantStopInUse: bool = all {
    state.isIdleBooked,
    state.age == Fresh,
    state.ordinary.phase == Running,
    state' = { ...state, ordinary: rested(state.ordinary), seen: contract::stopsIdle(state.seen) },
  }

  // fraktor-added: negative control, a tick that quarantines a quarantined peer again.
  action mutantQuarantineTwice: bool = all {
    state.isIdleBooked,
    state.age == Forgotten,
    state.uid == Quarantined,
    state' = { ...state, quarantines: state.quarantines + 1, seen: contract::quarantines(state.seen) },
  }

  // fraktor-added: negative control, an ignored quarantine that leaves the streams alone.
  action mutantKeepStreamsWithoutUid: bool = all {
    state.isIdleBooked,
    state.age == Forgotten,
    state.uid == Unknown,
    state' = { ...state, quarantines: state.quarantines + 1 },
  }

  // fraktor-added: negative control, a stopped control stream whose idle timer goes on.
  action mutantKeepIdleTimer: bool = all {
    state.isStopBooked,
    state.uid == Quarantined,
    state.isIdleBooked,
    state' = { ...stopTicked(state), isIdleBooked: true },
  }

  // fraktor-added: negative control, a new incarnation of the peer that loses its streams to the old quarantine.
  action mutantKeepStopTimer: bool = all {
    state.isStopBooked,
    state' = { ...state, uid: Known, seen: contract::renews(state.seen) },
  }

  // fraktor-added: negative control, a control stream that starts again without its idle timer.
  action mutantRestartWithoutTimer: bool = all {
    state.control.phase == Lazy,
    state' = { ...sent(state, Control), isIdleBooked: false },
  }

  // fraktor-added: negative control, a removed association whose timers go on.
  action mutantTickAfterRemoval: bool = all {
    state.isIdleBooked,
    state.control.phase == Running,
    state' = { ...closed(state), isIdleBooked: true },
  }

  // fraktor-added: the walks of `mutantStopInUse`.
  action mutantStepStopInUse: bool = any { associate, send, mutantStopInUse }

  // fraktor-added: the walks of `mutantQuarantineTwice`.
  action mutantStepQuarantineTwice: bool = any { associate, learnUid, passTime, tickIdle, mutantQuarantineTwice }

  // fraktor-added: the walks of `mutantKeepStreamsWithoutUid`.
  action mutantStepKeepStreamsWithoutUid: bool = any { associate, passTime, mutantKeepStreamsWithoutUid }

  // fraktor-added: the walks of `mutantKeepIdleTimer`.
  action mutantStepKeepIdleTimer: bool = any { associate, learnUid, passTime, tickIdle, mutantKeepIdleTimer }

  // fraktor-added: the walks of `mutantKeepStopTimer`.
  action mutantStepKeepStopTimer: bool = any { associate, learnUid, passTime, tickIdle, mutantKeepStopTimer }

  // fraktor-added: the walks of `mutantRestartWithoutTimer`.
  action mutantStepRestartWithoutTimer: bool = any { associate, passTime, tickIdle, mutantRestartWithoutTimer }

  // fraktor-added: the walks of `mutantTickAfterRemoval`.
  action mutantStepTickAfterRemoval: bool = any { associate, send, mutantTickAfterRemoval }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:687-692
  val idleTimerRunsWithTheControlStream: bool = state.isIdleBooked iff (state.control.phase == Running)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:655-661
  val stopTimerWaitsForAQuarantinedPeer: bool = state.isStopBooked implies state.uid == Quarantined

  // fraktor-added: the contract knows the age and the state of the peer.
  val contractSeesTheAssociation: bool = and {
    state.seen.isUsed iff (state.age == Fresh),
    state.seen.isQuarantined iff (state.uid == Quarantined),
  }

  // fraktor-added: the contract and the rules above together.
  val invariant: bool = and {
    contractHolds(state.seen),
    idleTimerRunsWithTheControlStream,
    stopTimerWaitsForAQuarantinedPeer,
    contractSeesTheAssociation,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:687-747
  run idleTest = init
    .then(associate).then(tickIdle).expect(state.ordinary.phase == Running and invariant)
    .then(passTime).then(tickIdle)
    .expect(state.ordinary.phase == Lazy and state.control.phase == Running and state.quarantines == 0 and invariant)
    .then(state' = sent(state, Ordinary)).expect(state.ordinary.starts == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:655-701
  run quarantineTest = init
    .then(associate).then(learnUid).then(passTime).then(passTime).then(tickIdle)
    .expect(state.uid == Quarantined and state.isStopBooked and state.control.phase == Running and invariant)
    .then(tickIdle).then(tickStop)
    .expect(state.quarantines == 1 and state.control.phase == Lazy and not(state.isIdleBooked) and invariant)
    .then(state' = sent(state, Control)).expect(state.isIdleBooked and state.control.starts == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:704-708
  run unknownUidTest = init
    .then(associate).then(passTime).then(passTime).then(tickIdle)
    .expect(state.quarantines == 1 and state.control.phase == Lazy and not(state.isStopBooked) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:313
  run newIncarnationTest = init
    .then(associate).then(learnUid).then(passTime).then(passTime).then(tickIdle).then(learnUid)
    .expect(not(state.isStopBooked) and state.control.phase == Running and invariant)
    .then(remove).expect(not(state.isIdleBooked) and state.control.phase == Closed and invariant)
}
