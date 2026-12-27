// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// The outbound streams of one association (`OutboundStreams`): who starts a stream, when it starts again after its
// end, and what the shutdown of the transport and the removal of the association do to it.
//
// One caller at a time starts a stream. A start has two steps, the claim and the run, and everything else may come
// between them: a second `associate`, more messages, a shutdown, a removal. A stream whose start meets a shutdown
// does not run.
//
// `associate` claims every stream that waits before it starts the first one, the control stream. The ordinary stream
// runs right after it, so the model takes the second half of `associate` as one step.
//
// The ordinary stream has two lanes (`outbound-lanes`). Its first lane stands for the stream: only a message for it
// starts an ended stream again. The later lane has a queue that waits, runs, or has ended.
//
// Each stream has a connection of its own. It opens with the first message, and it ends with the stream, when the
// peer resets it, or when the control stream is idle. The stream goes on after the last two, and its next message
// opens a new connection. `delivered` counts the messages that have reached the peer.
//
// Left out: the large stream, which follows the rules of the ordinary one, a full queue
// (`remote_large_message_stream_contract.qnt`), the messages that are lost with a connection, a peer that cannot be
// reached and the limit of three restarts in a row (`crates/remote/bundle/tests/remote_stream/outbound.rs`). The
// encoder of the replay drops the hints of `broadcast`, so that they open no connection. The time window of the
// restart counter is in `remote_restart_counter_contract.qnt`. Here all failures come within it.
//
// `quint verify` proves the invariant by induction: one action from any state that has it leads to a state that has it.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:77-120, remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:530-546, remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:627-677, remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:766-932, remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:965-1083, remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ArteryTcpTransport.scala:122-242
// spec: no counterpart.
// Differences: none.
module outbound_streams_rules {
  // fraktor-added: what the rules have to know about one stream.
  type Stream = Resting | Claimed | Live

  // fraktor-added: the streams, and a flag for each broken promise.
  type Contract = {
    control: Stream,
    ordinary: Stream,
    isShutdown: bool,
    restarts: int,
    controlFailures: int,
    hintsDue: int,
    isControlIdle: bool,
    sentUnconnected: bool,
    startedByLater: bool,
    startedTwice: bool,
    startedLate: bool,
    restartedLate: bool,
  }

  // fraktor-added: an association whose streams have not started.
  pure val initial: Contract = {
    control: Resting,
    ordinary: Resting,
    isShutdown: false,
    restarts: 0,
    controlFailures: 0,
    hintsDue: 0,
    isControlIdle: false,
    sentUnconnected: false,
    startedByLater: false,
    startedTwice: false,
    startedLate: false,
    restartedLate: false,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:107-112
  pure def claims(c: Contract, control: bool, ordinary: bool): Contract = {
    ...c,
    control: if (control) Claimed else c.control,
    ordinary: if (ordinary) Claimed else c.ordinary,
    startedTwice: c.startedTwice or (control and c.control != Resting) or (ordinary and c.ordinary != Resting),
    startedLate: c.startedLate or (c.isShutdown and (control or ordinary)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:784
  pure def runs(c: Contract, control: bool, ordinary: bool): Contract = {
    ...c,
    control: if (control) Live else c.control,
    ordinary: if (ordinary) Live else c.ordinary,
    startedLate: c.startedLate or (c.isShutdown and (control or ordinary)),
  }

  // fraktor-added: the streams end, or their claims are given up.
  pure def rests(c: Contract, control: bool, ordinary: bool): Contract = {
    ...c,
    control: if (control) Resting else c.control,
    ordinary: if (ordinary) Resting else c.ordinary,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:1064-1070
  pure def countsRestart(c: Contract): Contract =
    { ...c, restarts: c.restarts + 1, restartedLate: c.restartedLate or c.isShutdown }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:1040-1048
  pure def controlFails(c: Contract): Contract =
    { ...c, controlFailures: if (c.isShutdown) c.controlFailures else c.controlFailures + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:530-546
  pure def hints(c: Contract, queues: int): Contract = { ...c, hintsDue: c.hintsDue + queues }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:926-931
  pure def startsByLater(c: Contract): Contract = { ...c, startedByLater: true }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:784
  pure def shutsDown(c: Contract): Contract = { ...c, isShutdown: true }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:725-736
  pure def idles(c: Contract): Contract = { ...c, isControlIdle: true }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ArteryTcpTransport.scala:184-193
  pure def sends(c: Contract, control: bool, isConnected: bool): Contract = {
    ...c,
    isControlIdle: c.isControlIdle and not(control),
    sentUnconnected: c.sentUnconnected or not(isConnected),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:107-112
  pure def contractHolds(c: Contract, maxRestarts: int): bool = and {
    not(c.startedTwice),
    not(c.startedByLater),
    not(c.startedLate),
    not(c.restartedLate),
    not(c.sentUnconnected),
    c.restarts <= maxRestarts,
  }
}

module outbound_streams_boundary {
  import outbound_streams_rules as contract
  import outbound_streams_rules.contractHolds

  // fraktor-added: `outbound-max-restarts` of the replay. The second failure is one too many.
  pure val MAX_RESTARTS = 1

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:122-124
  type LaneId = Control | Ordinary

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:77-120
  type Phase = Waiting | Associating | Restarting | Running | Lazy | Stopped | Removed | RemovedAssociating | RemovedRestarting

  // fraktor-added: one stream. `starts` counts the callers that build it, `queued` the messages that wait for it, and
  // `connections` the connections that it has opened.
  type Lane = {
    phase: Phase,
    starts: int,
    queued: int,
    delivered: int,
    refused: int,
    restarts: int,
    isConnected: bool,
    connections: int,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:187-197
  type LaterPhase = Holding | Flowing | Ended | Gone

  // fraktor-added: the queue of the second ordinary lane.
  type Later = { phase: LaterPhase, queued: int, delivered: int, refused: int }

  // fraktor-added: the streams, what the listener has heard, and the contract state.
  type State = {
    control: Lane,
    ordinary: Lane,
    later: Later,
    hinted: int,
    isShutdown: bool,
    failures: int,
    dropped: int,
    quarantines: int,
    terminations: int,
    seen: contract::Contract,
  }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:758-765
  pure val initial: State = {
    control: {
      phase: Waiting,
      starts: 0,
      queued: 0,
      delivered: 0,
      refused: 0,
      restarts: 0,
      isConnected: false,
      connections: 0,
    },
    ordinary: {
      phase: Waiting,
      starts: 0,
      queued: 0,
      delivered: 0,
      refused: 0,
      restarts: 0,
      isConnected: false,
      connections: 0,
    },
    later: { phase: Holding, queued: 0, delivered: 0, refused: 0 },
    hinted: 0,
    isShutdown: false,
    failures: 0,
    dropped: 0,
    quarantines: 0,
    terminations: 0,
    seen: contract::initial,
  }

  // fraktor-added: every phase of a stream.
  pure def phases: Set[Phase] = Set(
    Waiting,
    Associating,
    Restarting,
    Running,
    Lazy,
    Stopped,
    Removed,
    RemovedAssociating,
    RemovedRestarting,
  )

  // fraktor-added: the stream with a name.
  pure def laneOf(s: State, id: LaneId): Lane = if (id == Control) s.control else s.ordinary

  // fraktor-added: replaces the stream with a name.
  pure def withLane(s: State, id: LaneId, lane: Lane): State =
    if (id == Control) { ...s, control: lane } else { ...s, ordinary: lane }

  // fraktor-added: somebody starts the stream at the moment.
  pure def isStarting(lane: Lane): bool =
    lane.phase.in(Set(Associating, Restarting, RemovedAssociating, RemovedRestarting))

  // fraktor-added: the stream was removed.
  pure def isRemovedLane(lane: Lane): bool = lane.phase.in(Set(Removed, RemovedAssociating, RemovedRestarting))

  // fraktor-added: the association was removed.
  pure def isRemoved(s: State): bool = isRemovedLane(s.control)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:807-810
  pure def running(lane: Lane): Lane =
    { ...lane, phase: Running, delivered: lane.delivered + lane.queued, queued: 0 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:917-921
  pure def laterRuns(later: Later): Later =
    { ...later, phase: Flowing, delivered: later.delivered + later.queued, queued: 0 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:907-915
  pure def laterEnds(later: Later): Later = if (later.phase == Flowing) { ...later, phase: Ended } else later

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:984-985
  pure def lazy(lane: Lane): Lane = { ...lane, phase: Lazy, queued: 0, restarts: lane.restarts + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:766-781
  pure def associated(s: State): State =
    if (s.control.phase == Waiting and not(s.isShutdown)) {
      ...s,
      control: { ...s.control, phase: Associating, starts: s.control.starts + 1 },
      ordinary: { ...s.ordinary, phase: Associating },
      seen: contract::claims(s.seen, true, true),
    }
    else s

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:783-822
  pure def associateEnds(s: State): State = {
    val ordinary = { ...s.ordinary, starts: s.ordinary.starts + 1 }
    if (s.control.phase == RemovedAssociating) {
      ...s,
      control: { ...s.control, phase: Removed },
      ordinary: { ...if (s.isShutdown) s.ordinary else ordinary, phase: Removed },
      seen: contract::rests(s.seen, true, true),
    }
    else if (s.isShutdown) {
      ...s,
      control: { ...s.control, phase: Waiting },
      ordinary: { ...s.ordinary, phase: Waiting },
      seen: contract::rests(s.seen, true, true),
    }
    else {
      ...s,
      control: running(s.control),
      ordinary: running(ordinary),
      later: laterRuns(s.later),
      seen: contract::runs(s.seen, true, true),
    }
  }

  // fraktor-added: the stream of a lazy restart runs.
  pure def restartRuns(s: State, id: LaneId): State = {
    ...withLane(s, id, running(laneOf(s, id))),
    later: if (id == Ordinary) laterRuns(s.later) else s.later,
    seen: contract::runs(s.seen, id == Control, id == Ordinary),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:980-982
  pure def restartEnds(s: State, id: LaneId): State = {
    val lane = laneOf(s, id)
    val rested = contract::rests(s.seen, id == Control, id == Ordinary)
    if (lane.phase == RemovedRestarting) { ...withLane(s, id, { ...lane, phase: Removed }), seen: rested }
    else if (s.isShutdown) {
      ...withLane(s, id, { ...lane, phase: Lazy, queued: 0 }),
      dropped: s.dropped + lane.queued,
      seen: rested,
    }
    else restartRuns(s, id)
  }

  // fraktor-added: a message to a lazy stream claims the stream.
  pure def restartBegins(s: State, id: LaneId): State = {
    val lane = laneOf(s, id)
    {
      ...withLane(s, id, { ...lane, phase: Restarting, starts: lane.starts + 1, queued: 1 }),
      seen: contract::claims(s.seen, id == Control, id == Ordinary),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:82-120
  pure def offered(s: State, id: LaneId): State = {
    val lane = laneOf(s, id)
    if (lane.phase == Running) withLane(s, id, { ...lane, delivered: lane.delivered + 1 })
    else if (lane.phase.in(Set(Waiting, Associating, Restarting))) withLane(s, id, { ...lane, queued: lane.queued + 1 })
    else if (lane.phase == Lazy and not(s.isShutdown)) restartBegins(s, id)
    else withLane(s, id, { ...lane, refused: lane.refused + 1 })
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:926-931
  pure def laterOffered(later: Later): Later =
    if (later.phase == Flowing) { ...later, delivered: later.delivered + 1 }
    else if (later.phase == Holding) { ...later, queued: later.queued + 1 }
    else { ...later, refused: later.refused + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:530-546
  pure def hintedQueues(s: State): int = {
    val out = Set(Lazy, Removed, RemovedAssociating, RemovedRestarting)
    val streams = Set(Control, Ordinary).filter(id => not(laneOf(s, id).phase.in(out))).size()
    if (s.later.phase == Gone) streams else streams + 1
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:530-546
  pure def hintsSent(s: State): State = {
    ...s,
    hinted: s.hinted + hintedQueues(s),
    seen: contract::hints(s.seen, hintedQueues(s)),
  }

  // fraktor-added: a stream that was stopped starts again with the next message.
  pure def restsUntilUsed(s: State, id: LaneId): State = {
    ...withLane(s, id, lazy(laneOf(s, id))),
    later: if (id == Ordinary) laterEnds(s.later) else s.later,
    seen: contract::rests(s.seen, id == Control, id == Ordinary),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:1034-1070
  pure def restartsCounted(s: State, id: LaneId): State = {
    val rested = restsUntilUsed(s, id)
    { ...rested, failures: s.failures + 1, seen: contract::countsRestart(rested.seen) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:1007-1081
  pure def failed(s: State, id: LaneId): State = {
    val lane = laneOf(s, id)
    val heard = { ...s, seen: if (id == Control) contract::controlFails(s.seen) else s.seen }
    val stopped = {
      ...withLane(heard, id, { ...lane, phase: Stopped }),
      later: if (id == Ordinary) laterEnds(s.later) else s.later,
      seen: contract::rests(heard.seen, id == Control, id == Ordinary),
    }
    val told = if (id == Control and not(s.isShutdown)) s.quarantines + 1 else s.quarantines
    if (s.isShutdown) stopped
    else if (s.failures < MAX_RESTARTS) { ...restartsCounted(heard, id), quarantines: told }
    else { ...stopped, failures: s.failures + 1, terminations: s.terminations + 1, quarantines: told }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:663-677
  pure def quarantineStopped(s: State): State = {
    val first = if (s.control.phase == Running) restsUntilUsed(s, Control) else s
    if (first.ordinary.phase == Running) restsUntilUsed(first, Ordinary) else first
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:627-647
  pure def laneRemoved(lane: Lane): Lane = {
    ...lane,
    queued: 0,
    phase: if (lane.phase == Associating) RemovedAssociating
      else if (lane.phase == Restarting) RemovedRestarting
      else Removed,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:627-647
  pure def removed(s: State): State = {
    ...s,
    control: laneRemoved(s.control),
    ordinary: laneRemoved(s.ordinary),
    later: { ...s.later, phase: Gone, queued: 0 },
    dropped: s.dropped + s.control.queued + s.ordinary.queued + s.later.queued,
    seen: contract::rests(s.seen, s.control.phase == Running, s.ordinary.phase == Running),
  }

  // fraktor-added: the end of the running streams with the transport.
  pure def laneAborted(lane: Lane): Lane = if (lane.phase == Running) { ...lane, phase: Stopped } else lane

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ArteryTcpTransport.scala:184-193
  pure def connects(lane: Lane): Lane = { ...lane, isConnected: true, connections: lane.connections + 1 }

  // fraktor-added: the connection of a stream after a step in which the stream `sends` something or not.
  pure def linkedLane(lane: Lane, sends: bool): Lane =
    if (lane.phase != Running) { ...lane, isConnected: false }
    else if (sends and not(lane.isConnected)) connects(lane)
    else lane

  // fraktor-added: tells the contract which stream has sent something, and over what.
  pure def sendsSeen(s: State, control: bool, ordinary: bool): State = {
    val first = if (control) contract::sends(s.seen, true, s.control.isConnected) else s.seen
    { ...s, seen: if (ordinary) contract::sends(first, false, s.ordinary.isConnected) else first }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ArteryTcpTransport.scala:184-193
  pure def linked(before: State, result: State): State = {
    // The checker puts an argument in at each place that uses it, and a `val` only once.
    val after = result
    val control = after.control.delivered > before.control.delivered
    val ordinary =
      after.ordinary.delivered > before.ordinary.delivered or after.later.delivered > before.later.delivered
    val lanes = {
      ...after,
      control: linkedLane(after.control, control),
      ordinary: linkedLane(after.ordinary, ordinary),
    }
    sendsSeen(lanes, control, ordinary)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ArteryTcpTransport.scala:204-222
  pure def disconnected(s: State, id: LaneId): State = withLane(s, id, { ...laneOf(s, id), isConnected: false })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:725-736
  pure def controlIdles(s: State): State = { ...disconnected(s, Control), seen: contract::idles(s.seen) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:1034-1081
  pure def terminatesAfterTheLimitIn(s: State): bool = s.terminations > 0 implies s.failures > MAX_RESTARTS

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:1040-1048
  pure def quarantinesForEachControlFailureIn(s: State): bool = s.quarantines == s.seen.controlFailures

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:530-546
  pure def hintsEachQueueOnceIn(s: State): bool = s.hinted == s.seen.hintsDue

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:907-921
  pure def lanesRunTogetherIn(s: State): bool = (s.later.phase == Flowing) iff (s.ordinary.phase == Running)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ArteryTcpTransport.scala:184-193
  pure def connectsWithAMessageIn(s: State): bool = and {
    s.control.connections <= s.control.delivered,
    s.ordinary.connections <= s.ordinary.delivered + s.later.delivered,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ArteryTcpTransport.scala:204-222
  pure def connectionEndsWithItsStreamIn(s: State): bool =
    Set(s.control, s.ordinary).forall(lane => lane.isConnected implies lane.phase == Running)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:725-736
  pure def idleStopEndsTheConnectionIn(s: State): bool = s.seen.isControlIdle implies not(s.control.isConnected)

  // fraktor-added: the contract knows each stream that starts or runs.
  pure def contractSeesEachStreamIn(s: State): bool = and {
    (s.control.phase == Running) iff (s.seen.control == contract::Live),
    (s.ordinary.phase == Running) iff (s.seen.ordinary == contract::Live),
    isStarting(s.control) iff (s.seen.control == contract::Claimed),
    isStarting(s.ordinary) iff (s.seen.ordinary == contract::Claimed),
  }

  // fraktor-added: what the rules need beside them, so that they hold after an action, too.
  pure def isInOrder(s: State): bool = and {
    Set(Waiting, Associating, RemovedAssociating).forall(phase =>
      (s.control.phase == phase) iff (s.ordinary.phase == phase)
    ),
    isRemovedLane(s.control) iff isRemovedLane(s.ordinary),
    s.control.queued >= 0,
    s.ordinary.queued >= 0,
    s.later.queued >= 0,
    s.seen.isShutdown == s.isShutdown,
    s.seen.restarts <= s.failures,
  }

  // fraktor-added: all that holds in every state. One action from any such state, reachable or not, leads to another.
  // So it holds after any number of actions.
  pure def inductive(s: State): bool = and {
    contractHolds(s.seen, MAX_RESTARTS),
    terminatesAfterTheLimitIn(s),
    quarantinesForEachControlFailureIn(s),
    hintsEachQueueOnceIn(s),
    lanesRunTogetherIn(s),
    connectsWithAMessageIn(s),
    connectionEndsWithItsStreamIn(s),
    idleStopEndsTheConnectionIn(s),
    contractSeesEachStreamIn(s),
    isInOrder(s),
  }

  // fraktor-added: what the contract says about a stream in each phase, by `contractSeesEachStream`.
  pure def seenAs(phase: Phase): contract::Stream =
    if (phase == Running) contract::Live
    else if (phase.in(Set(Associating, Restarting, RemovedAssociating, RemovedRestarting))) contract::Claimed
    else contract::Resting

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:758-765
  action start: bool = state' = initial

  // fraktor-added: any state that is `inductive`, reachable or not. The number of starts, which no rule limits, is not
  // below zero, and it is chosen before the rest. The simulator tries every value of a finite set until the rest holds,
  // but an integer once. A simulation has to walk from `start`.
  action anywhere: bool = {
    nondet controlStarts = Int.oneOf()
    all {
      controlStarts >= 0,
      {
        nondet controlPhase = phases.oneOf()
        nondet controlQueued = Int.oneOf()
        nondet controlDelivered = Int.oneOf()
        nondet controlRefused = Int.oneOf()
        nondet controlRestarts = Int.oneOf()
        nondet controlConnections = Int.oneOf()
        nondet controlConnected = Bool.oneOf()
        nondet ordinaryPhase = phases.oneOf()
        nondet ordinaryStarts = Int.oneOf()
        nondet ordinaryQueued = Int.oneOf()
        nondet ordinaryDelivered = Int.oneOf()
        nondet ordinaryRefused = Int.oneOf()
        nondet ordinaryRestarts = Int.oneOf()
        nondet ordinaryConnections = Int.oneOf()
        nondet ordinaryConnected = Bool.oneOf()
        nondet laterPhase = Set(Holding, Flowing, Ended, Gone).oneOf()
        nondet laterQueued = Int.oneOf()
        nondet laterDelivered = Int.oneOf()
        nondet laterRefused = Int.oneOf()
        nondet hinted = Int.oneOf()
        nondet failures = Int.oneOf()
        nondet dropped = Int.oneOf()
        nondet quarantines = Int.oneOf()
        nondet terminations = Int.oneOf()
        nondet restarts = Int.oneOf()
        nondet isShutdown = Bool.oneOf()
        nondet isControlIdle = Bool.oneOf()
        val control = {
          phase: controlPhase,
          starts: controlStarts,
          queued: controlQueued,
          delivered: controlDelivered,
          refused: controlRefused,
          restarts: controlRestarts,
          isConnected: controlConnected,
          connections: controlConnections,
        }
        val ordinary = {
          phase: ordinaryPhase,
          starts: ordinaryStarts,
          queued: ordinaryQueued,
          delivered: ordinaryDelivered,
          refused: ordinaryRefused,
          restarts: ordinaryRestarts,
          isConnected: ordinaryConnected,
          connections: ordinaryConnections,
        }
        // The rules leave the contract no other choice than these values.
        val seen = {
          ...contract::initial,
          control: seenAs(controlPhase),
          ordinary: seenAs(ordinaryPhase),
          isShutdown: isShutdown,
          restarts: restarts,
          controlFailures: quarantines,
          hintsDue: hinted,
          isControlIdle: isControlIdle,
        }
        val s = {
          control: control,
          ordinary: ordinary,
          later: { phase: laterPhase, queued: laterQueued, delivered: laterDelivered, refused: laterRefused },
          hinted: hinted,
          isShutdown: isShutdown,
          failures: failures,
          dropped: dropped,
          quarantines: quarantines,
          terminations: terminations,
          seen: seen,
        }
        all { inductive(s), state' = s }
      },
    }
  }

  // fraktor-added: the states that the induction starts from. A simulation walks from `start`.
  action init: bool = any { start, anywhere }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:766-781
  action associate: bool = state' = associated(state)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:783-863
  action finishAssociate: bool = all {
    state.control.phase.in(Set(Associating, RemovedAssociating)),
    state' = linked(state, associateEnds(state)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:82-120
  action offer: bool = {
    nondet lane = Set(Control, Ordinary).oneOf()
    state' = linked(state, offered(state, lane))
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:457-463
  action offerLater: bool = state' = linked(state, { ...state, later: laterOffered(state.later) })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:530-546
  action broadcast: bool = state' = hintsSent(state)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:980-982
  action finishRestart: bool = {
    nondet lane = Set(Control, Ordinary).oneOf()
    all {
      laneOf(state, lane).phase.in(Set(Restarting, RemovedRestarting)),
      state' = linked(state, restartEnds(state, lane)),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:1001-1082
  action failStream: bool = {
    nondet lane = Set(Control, Ordinary).oneOf()
    all { laneOf(state, lane).phase == Running, state' = linked(state, failed(state, lane)) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:709-723
  action stopIdle: bool = all {
    state.ordinary.phase == Running,
    not(state.isShutdown),
    state' = linked(state, restsUntilUsed(state, Ordinary)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:725-736
  action stopIdleControl: bool = all { state.control.isConnected, state' = controlIdles(state) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ArteryTcpTransport.scala:204-222
  action loseConnection: bool = {
    nondet lane = Set(Control, Ordinary).oneOf()
    all { laneOf(state, lane).isConnected, state' = disconnected(state, lane) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:663-677
  action stopQuarantined: bool = all { not(state.isShutdown), state' = linked(state, quarantineStopped(state)) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:627-647
  action remove: bool = all { not(isRemoved(state)), state' = linked(state, removed(state)) }

  // fraktor-added: `TransportKillSwitch::begin_shutdown`, which `transport.isShutdown` shows (`Association.scala:784`).
  action beginShutdown: bool = all {
    not(state.isShutdown),
    state' = { ...state, isShutdown: true, seen: contract::shutsDown(state.seen) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:1002-1006
  action abortStreams: bool = all {
    state.isShutdown,
    Set(state.control, state.ordinary).forall(lane => not(isStarting(lane)) and lane.phase != Waiting),
    state' = linked(state, {
      ...state,
      control: laneAborted(state.control),
      ordinary: laneAborted(state.ordinary),
      later: laterEnds(state.later),
      seen: contract::rests(state.seen, state.control.phase == Running, state.ordinary.phase == Running),
    }),
  }

  // fraktor-added: the actions that need no start before them. A random walk takes them as one, so that it does not end
  // before it has seen a restart.
  action anyTime: bool = any { offerLater, broadcast, stopQuarantined, remove, beginShutdown }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    associate,
    finishAssociate,
    offer,
    finishRestart,
    failStream,
    stopIdle,
    stopIdleControl,
    loseConnection,
    abortStreams,
    anyTime,
  }

  // fraktor-added: negative control, a second `associate` starts a stream that another caller starts.
  action mutantStartTwice: bool = all {
    state.control.phase == Associating,
    state' = {
      ...state,
      control: { ...state.control, starts: state.control.starts + 1 },
      seen: contract::claims(state.seen, true, false),
    },
  }

  // fraktor-added: negative control, a lazy restart whose stream runs although the shutdown has begun.
  action mutantRunAfterShutdown: bool = {
    nondet lane = Set(Control, Ordinary).oneOf()
    all {
      state.isShutdown,
      laneOf(state, lane).phase == Restarting,
      state' = restartRuns(state, lane),
    }
  }

  // fraktor-added: negative control, a message that starts a stream after the shutdown has begun.
  action mutantRestartAfterShutdown: bool = {
    nondet lane = Set(Control, Ordinary).oneOf()
    all { state.isShutdown, laneOf(state, lane).phase == Lazy, state' = restartBegins(state, lane) }
  }

  // fraktor-added: negative control, a stream that restarts more often than the counter allows.
  action mutantRestartWithoutLimit: bool = {
    nondet lane = Set(Ordinary).oneOf()
    all {
      not(state.isShutdown),
      state.ordinary.phase == Running,
      state.failures >= MAX_RESTARTS,
      state' = linked(state, restartsCounted(state, lane)),
    }
  }

  // fraktor-added: negative control, a failure of the control stream that does not quarantine the peer.
  action mutantFailWithoutQuarantine: bool = {
    nondet lane = Set(Control).oneOf()
    all {
      not(state.isShutdown),
      state.control.phase == Running,
      state' = { ...linked(state, failed(state, lane)), quarantines: state.quarantines },
    }
  }

  // fraktor-added: negative control, a stop for a quarantined peer that quarantines it once more.
  action mutantQuarantineOnStop: bool = all {
    not(state.isShutdown),
    state.control.phase == Running,
    state' = { ...linked(state, quarantineStopped(state)), quarantines: state.quarantines + 1 },
  }

  // fraktor-added: negative control, a hint that counts a stream that waits for a restart.
  action mutantHintLazyStream: bool = all {
    state.ordinary.phase == Lazy,
    state' = { ...hintsSent(state), hinted: state.hinted + hintedQueues(state) + 1 },
  }

  // fraktor-added: negative control, a message for the second lane that starts the ended stream.
  action mutantRestartByLater: bool = {
    nondet lane = Set(Ordinary).oneOf()
    all {
      not(state.isShutdown),
      state.ordinary.phase == Lazy,
      state' = { ...restartBegins(state, lane), seen: contract::startsByLater(restartBegins(state, lane).seen) },
    }
  }

  // fraktor-added: negative control, a control stream that connects before it has a message.
  action mutantConnectWithoutMessage: bool = all {
    not(state.isShutdown),
    state.control.phase == Associating,
    state.control.queued == 0,
    state' = { ...linked(state, associateEnds(state)), control: connects(associateEnds(state).control) },
  }

  // fraktor-added: negative control, a stop of the idle control stream that keeps its connection.
  action mutantKeepIdleConnection: bool = all {
    state.control.isConnected,
    state' = { ...controlIdles(state), control: state.control },
  }

  // fraktor-added: negative control, a message after the end of a connection that opens no new one.
  action mutantSendWithoutConnection: bool = {
    nondet lane = Set(Control, Ordinary).oneOf()
    all {
      laneOf(state, lane).phase == Running,
      laneOf(state, lane).connections > 0,
      not(laneOf(state, lane).isConnected),
      state' = sendsSeen(offered(state, lane), lane == Control, lane == Ordinary),
    }
  }

  // fraktor-added: negative control, a lost control connection that ends the stream and quarantines the peer.
  action mutantQuarantineOnLostConnection: bool = {
    nondet lane = Set(Control).oneOf()
    all {
      state.control.isConnected,
      state' = { ...disconnected(state, lane), quarantines: state.quarantines + 1 },
    }
  }

  // fraktor-added: negative control, a message after the end of the transport that opens a connection.
  action mutantConnectAfterAbort: bool = {
    nondet lane = Set(Control, Ordinary).oneOf()
    all {
      state.isShutdown,
      laneOf(state, lane).phase == Stopped,
      state' = withLane(state, lane, connects(laneOf(offered(state, lane), lane))),
    }
  }

  // fraktor-added: a shutdown that comes while a stream restarts, for the walks of the next mutants.
  action mutantSetupShutdownInRestart: bool = all { state.ordinary.phase == Restarting, beginShutdown }

  // fraktor-added: a shutdown that comes while a stream is lazy, for the walks of the next mutants.
  action mutantSetupShutdownWhenLazy: bool = all { state.ordinary.phase == Lazy, beginShutdown }

  // fraktor-added: a shutdown that comes while the streams run, for the walks of the next mutants.
  action mutantSetupShutdownWhenRunning: bool = all { state.ordinary.phase == Running, beginShutdown }

  // fraktor-added: the walks of `mutantStartTwice`.
  action mutantStepStartTwice: bool = any { associate, finishAssociate, offer, mutantStartTwice }

  // fraktor-added: the walks of `mutantRunAfterShutdown`.
  action mutantStepRunAfterShutdown: bool =
    any { associate, finishAssociate, offer, stopIdle, mutantSetupShutdownInRestart, mutantRunAfterShutdown }

  // fraktor-added: the walks of `mutantRestartAfterShutdown`.
  action mutantStepRestartAfterShutdown: bool =
    any { associate, finishAssociate, stopIdle, mutantSetupShutdownWhenLazy, mutantRestartAfterShutdown }

  // fraktor-added: the walks of `mutantRestartWithoutLimit`.
  action mutantStepRestartWithoutLimit: bool =
    any { associate, finishAssociate, offer, finishRestart, failStream, mutantRestartWithoutLimit }

  // fraktor-added: the walks of `mutantFailWithoutQuarantine`.
  action mutantStepFailWithoutQuarantine: bool = any { associate, finishAssociate, offer, mutantFailWithoutQuarantine }

  // fraktor-added: the walks of `mutantQuarantineOnStop`.
  action mutantStepQuarantineOnStop: bool = any { associate, finishAssociate, offer, mutantQuarantineOnStop }

  // fraktor-added: the walks of `mutantHintLazyStream`.
  action mutantStepHintLazyStream: bool = any { associate, finishAssociate, stopIdle, broadcast, mutantHintLazyStream }

  // fraktor-added: the walks of `mutantRestartByLater`.
  action mutantStepRestartByLater: bool = any { associate, finishAssociate, stopIdle, offerLater, mutantRestartByLater }

  // fraktor-added: the walks of `mutantConnectWithoutMessage`.
  action mutantStepConnectWithoutMessage: bool = any { associate, mutantConnectWithoutMessage }

  // fraktor-added: the walks of `mutantKeepIdleConnection`.
  action mutantStepKeepIdleConnection: bool = any { associate, finishAssociate, offer, mutantKeepIdleConnection }

  // fraktor-added: the walks of `mutantSendWithoutConnection`.
  action mutantStepSendWithoutConnection: bool =
    any { associate, finishAssociate, offer, stopIdleControl, loseConnection, mutantSendWithoutConnection }

  // fraktor-added: the walks of `mutantQuarantineOnLostConnection`.
  action mutantStepQuarantineOnLostConnection: bool =
    any { associate, finishAssociate, offer, mutantQuarantineOnLostConnection }

  // fraktor-added: the walks of `mutantConnectAfterAbort`.
  action mutantStepConnectAfterAbort: bool =
    any { associate, finishAssociate, offer, mutantSetupShutdownWhenRunning, abortStreams, mutantConnectAfterAbort }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:1034-1081
  val terminatesAfterTheLimit: bool = terminatesAfterTheLimitIn(state)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:1040-1048
  val quarantinesForEachControlFailure: bool = quarantinesForEachControlFailureIn(state)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:530-546
  val hintsEachQueueOnce: bool = hintsEachQueueOnceIn(state)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:907-921
  val lanesRunTogether: bool = lanesRunTogetherIn(state)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ArteryTcpTransport.scala:184-193
  val connectsWithAMessage: bool = connectsWithAMessageIn(state)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ArteryTcpTransport.scala:204-222
  val connectionEndsWithItsStream: bool = connectionEndsWithItsStreamIn(state)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:725-736
  val idleStopEndsTheConnection: bool = idleStopEndsTheConnectionIn(state)

  // fraktor-added: the contract knows each stream that starts or runs.
  val contractSeesEachStream: bool = contractSeesEachStreamIn(state)

  // fraktor-added: the contract and the rules above together, with what the induction needs.
  val invariant: bool = and { contractHolds(state.seen, MAX_RESTARTS), inductive(state) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:766-781
  run associateTwiceTest = start
    .then(state' = linked(state, offered(state, Control))).then(associate).then(associate)
    .expect(state.control.starts == 1 and state.ordinary.starts == 0 and invariant)
    .then(finishAssociate).then(associate)
    .expect(state.control.delivered == 1 and state.control.starts == 1 and state.ordinary.starts == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:107-117
  run restartOnceTest = start
    .then(associate).then(finishAssociate).then(stopIdle)
    .then(state' = linked(state, offered(state, Ordinary))).then(state' = linked(state, offered(state, Ordinary)))
    .expect(state.ordinary.starts == 2 and state.ordinary.queued == 2 and invariant)
    .then(finishRestart).expect(state.ordinary.delivered == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:868-932
  run laterLaneTest = start
    .then(offerLater).then(associate).then(finishAssociate).then(broadcast)
    .expect(state.later.delivered == 1 and state.hinted == 3 and invariant)
    .then(stopIdle).then(offerLater).then(broadcast)
    .expect(state.later.refused == 1 and state.ordinary.starts == 1 and state.hinted == 5 and invariant)
    .then(state' = linked(state, offered(state, Ordinary))).then(finishRestart).then(offerLater)
    .expect(state.later.delivered == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:784
  run shutdownDuringRestartTest = start
    .then(associate).then(finishAssociate).then(stopIdle).then(state' = linked(state, offered(state, Ordinary)))
    .then(beginShutdown).then(finishRestart)
    .expect(state.ordinary.phase == Lazy and state.dropped == 1 and invariant)
    .then(state' = linked(state, offered(state, Ordinary))).expect(state.ordinary.refused == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:784
  run shutdownDuringAssociateTest = start
    .then(associate).then(beginShutdown).then(finishAssociate).then(associate)
    .expect(state.control.phase == Waiting and state.control.starts == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:1040-1081
  run restartLimitTest = start
    .then(associate).then(finishAssociate)
    .then(state' = linked(state, failed(state, Control)))
    .expect(state.quarantines == 1 and state.control.phase == Lazy and invariant)
    .then(state' = linked(state, failed(state, Ordinary)))
    .expect(state.terminations == 1 and state.ordinary.phase == Stopped and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:627-677
  run removeDuringRestartTest = start
    .then(associate).then(finishAssociate).then(stopQuarantined)
    .then(state' = linked(state, offered(state, Control))).then(remove).then(finishRestart)
    .expect(state.control.phase == Removed and state.dropped == 1 and state.quarantines == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Association.scala:1002-1019
  run abortTest = start
    .then(associate).then(finishAssociate).then(beginShutdown)
    .then(state' = linked(state, failed(state, Control))).then(abortStreams)
    .expect(state.control.phase == Stopped and state.ordinary.phase == Stopped and state.quarantines == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ArteryTcpTransport.scala:184-222
  run connectionTest = start
    .then(associate).then(finishAssociate).expect(state.control.connections == 0 and invariant)
    .then(state' = linked(state, offered(state, Control))).then(state' = linked(state, offered(state, Control)))
    .expect(state.control.isConnected and state.control.connections == 1 and invariant)
    .then(stopIdleControl).expect(not(state.control.isConnected) and state.control.phase == Running and invariant)
    .then(state' = linked(state, offered(state, Control)))
    .expect(state.control.connections == 2 and state.control.restarts == 0 and invariant)
    .then(state' = disconnected(state, Control)).then(beginShutdown)
    .then(state' = linked(state, offered(state, Control)))
    .expect(state.control.connections == 3 and state.quarantines == 0 and invariant)
    .then(abortStreams).then(state' = linked(state, offered(state, Control)))
    .expect(not(state.control.isConnected) and state.control.connections == 3 and invariant)
}
