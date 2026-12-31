// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// The inbound streams of a transport (`InboundStreams`) and the shutdown of the whole transport (`TcpTransport`).
//
// Two of the three streams are in the model, each with one connection of the peer at a time. A connection that breaks
// the framing closes alone. A stream that fails takes all streams and all connections with it, and they run again,
// until the counter says no. Then the actor system terminates, and the failed stream stays down.
//
// The shutdown has one association. It asks the peer for an answer first, and the streams go on for as long as it
// waits. The answer ends the streams and their connections. The listener frees its address after the streams of the
// association have ended, too. A stream that fails after the shutdown has begun stays down.
//
// The owner may also drop a transport that nobody has shut down. In Pekko the hook of the JVM ends such a transport,
// and here its drop does (#3868). It asks no peer and waits for nobody: the streams and their connections end, and the
// listener is told to unbind, at once. The address is free when the listener has closed its socket, which is a moment
// later if its acceptor or its runtime is busy. The model shows the request and the release as one step (`isBound`),
// and the replay waits for the release. `std_bound_listener_contract.qnt` has the time between them.
//
// Left out: a shutdown that is given up on its way (`crates/remote/kernel/tests/tcp_transport_drop_spec.rs`),
// the large stream, which follows the rules of the others, the lanes of the ordinary stream, the two timeouts of the
// shutdown, and the removal of unused associations
// (`crates/remote/bundle/tests/remote_stream/inbound.rs`). The time window of the restart counter is in
// `remote_restart_counter_contract.qnt`. Here all failures come within it. The acknowledgements of several queues and
// peers are in `remote_flush_on_shutdown_contract.qnt`.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: remote/src/main/scala/org/apache/pekko/remote/artery/ArteryTransport.scala:499-517, remote/src/main/scala/org/apache/pekko/remote/artery/ArteryTransport.scala:603-744, remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ArteryTcpTransport.scala:244-367, remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ArteryTcpTransport.scala:498-524, remote/src/main/scala/org/apache/pekko/remote/artery/FlushOnShutdown.scala:43-101
// spec: no counterpart.
// Differences: the hook of Pekko waits for the streams, for `shutdown-streams-timeout` at most, and frees the address
// then. A drop in Rust cannot wait for the streams, and tells the listener to unbind at once. This is about the request.
// Nobody is told that the address is free before it is, neither here nor in Pekko.
module inbound_streams_rules {
  // fraktor-added: how far the shutdown has come, and a flag for each broken promise.
  type Contract = {
    isShutdown: bool,
    isDropped: bool,
    isAcknowledged: bool,
    areStreamsDone: bool,
    restarts: int,
    flushes: int,
    restartedLate: bool,
    endedEarly: bool,
    unboundEarly: bool,
  }

  // fraktor-added: a transport that runs.
  pure val initial: Contract = {
    isShutdown: false,
    isDropped: false,
    isAcknowledged: false,
    areStreamsDone: false,
    restarts: 0,
    flushes: 0,
    restartedLate: false,
    endedEarly: false,
    unboundEarly: false,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/ArteryTransport.scala:611-629
  pure def restartsAll(c: Contract): Contract =
    { ...c, restarts: c.restarts + 1, restartedLate: c.restartedLate or c.isShutdown or c.isDropped }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/ArteryTransport.scala:499-517
  pure def drops(c: Contract): Contract = { ...c, isDropped: true }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/ArteryTransport.scala:643-667
  pure def flushes(c: Contract): Contract = { ...c, isShutdown: true, flushes: c.flushes + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/FlushOnShutdown.scala:83-95
  pure def acknowledges(c: Contract): Contract = { ...c, isAcknowledged: true }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/ArteryTransport.scala:672
  pure def endsStreams(c: Contract): Contract = { ...c, endedEarly: c.endedEarly or not(c.isAcknowledged) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/ArteryTransport.scala:735-744
  pure def completes(c: Contract): Contract = { ...c, areStreamsDone: true }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/ArteryTransport.scala:698-701
  pure def unbinds(c: Contract): Contract = { ...c, unboundEarly: c.unboundEarly or not(c.areStreamsDone) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/ArteryTransport.scala:603-744
  pure def contractHolds(c: Contract, maxRestarts: int): bool = and {
    c.restarts <= maxRestarts,
    c.flushes <= 1,
    not(c.restartedLate),
    not(c.endedEarly),
    not(c.unboundEarly),
  }
}

module inbound_streams_boundary {
  import inbound_streams_rules as contract
  import inbound_streams_rules.contractHolds

  // fraktor-added: `inbound-max-restarts` of the replay. The second failure is one too many.
  pure val MAX_RESTARTS = 1

  // fraktor-added: a stream that nobody uses.
  pure val UNUSED: Stream = { received: 0, isConnected: false, isDown: false }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ArteryTcpTransport.scala:287-293
  type StreamName = Control | Ordinary

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/ArteryTransport.scala:499-710
  type Phase = Serving | Terminating | Flushing | Ending | Ended | Dropped

  // fraktor-added: one stream and the connection that feeds it. `isDown` says that it does not start again.
  type Stream = { received: int, isConnected: bool, isDown: bool }

  // fraktor-added: the streams, what the listener has heard, and the contract state.
  type State = {
    phase: Phase,
    control: Stream,
    ordinary: Stream,
    restarts: int,
    terminations: int,
    hints: int,
    isBound: bool,
    isDone: bool,
    seen: contract::Contract,
  }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/ArteryTransport.scala:426-469
  pure val initial: State = {
    phase: Serving,
    control: UNUSED,
    ordinary: UNUSED,
    restarts: 0,
    terminations: 0,
    hints: 0,
    isBound: true,
    isDone: false,
    seen: contract::initial,
  }

  // fraktor-added: the stream with a name.
  pure def streamOf(s: State, name: StreamName): Stream = if (name == Control) s.control else s.ordinary

  // fraktor-added: replaces the stream with a name.
  pure def withStream(s: State, name: StreamName, stream: Stream): State =
    if (name == Control) { ...s, control: stream } else { ...s, ordinary: stream }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ArteryTcpTransport.scala:365-376
  pure def received(s: State, name: StreamName): State = {
    val stream = streamOf(s, name)
    withStream(s, name, { ...stream, received: stream.received + 1, isConnected: true })
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ArteryTcpTransport.scala:340-346
  pure def disconnected(s: State): State = {
    ...s,
    control: { ...s.control, isConnected: false },
    ordinary: { ...s.ordinary, isConnected: false },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/ArteryTransport.scala:611-629
  pure def restarted(s: State): State =
    { ...disconnected(s), restarts: s.restarts + 1, seen: contract::restartsAll(s.seen) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/ArteryTransport.scala:613-638
  pure def failed(s: State, name: StreamName): State = {
    val down = withStream(s, name, { ...streamOf(s, name), isDown: true })
    if (s.phase != Serving) down
    else if (s.restarts < MAX_RESTARTS) restarted(s)
    else { ...down, phase: Terminating, terminations: s.terminations + 1 }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/ArteryTransport.scala:643-667
  pure def flushed(s: State): State =
    { ...s, phase: Flushing, hints: s.hints + 1, seen: contract::flushes(s.seen) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/ArteryTransport.scala:669-676
  pure def aborted(s: State): State = { ...disconnected(s), seen: contract::endsStreams(s.seen) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ArteryTcpTransport.scala:498-524
  pure def unbound(s: State): State = { ...s, isBound: false, seen: contract::unbinds(s.seen) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/ArteryTransport.scala:499-517
  pure def dropped(s: State): State =
    { ...disconnected(s), phase: Dropped, isBound: false, seen: contract::drops(s.seen) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/ArteryTransport.scala:426-469
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ArteryTcpTransport.scala:269-275
  action connect: bool = {
    nondet name = Set(Control, Ordinary).oneOf()
    all {
      state.phase.in(Set(Serving, Terminating, Flushing)),
      not(streamOf(state, name).isConnected),
      not(streamOf(state, name).isDown),
      state' = received(state, name),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ArteryTcpTransport.scala:324-339
  action deliver: bool = {
    nondet name = Set(Control, Ordinary).oneOf()
    all {
      streamOf(state, name).isConnected,
      not(streamOf(state, name).isDown),
      state' = received(state, name),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ArteryTcpTransport.scala:324-339
  action loseConnection: bool = {
    nondet name = Set(Control, Ordinary).oneOf()
    all {
      streamOf(state, name).isConnected,
      state' = withStream(state, name, { ...streamOf(state, name), isConnected: false }),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ArteryTcpTransport.scala:340-346
  action breakFraming: bool = all {
    state.phase.in(Set(Serving, Terminating, Flushing)),
    state' = state,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/ArteryTransport.scala:613-638
  action failStream: bool = {
    nondet name = Set(Control, Ordinary).oneOf()
    all {
      streamOf(state, name).isConnected,
      not(streamOf(state, name).isDown),
      state' = failed(state, name),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/ArteryTransport.scala:643-667
  action beginShutdown: bool = all { state.phase.in(Set(Serving, Terminating)), state' = flushed(state) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/ArteryTransport.scala:665-667
  action repeatShutdown: bool = all { state.phase.in(Set(Flushing, Ending, Ended)), state' = state }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/FlushOnShutdown.scala:83-95
  action acknowledge: bool = all {
    state.phase == Flushing,
    state' = { ...aborted({ ...state, seen: contract::acknowledges(state.seen) }), phase: Ending },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/ArteryTransport.scala:698-701
  action endAssociation: bool = all {
    state.phase == Ending,
    state' = { ...unbound({ ...state, seen: contract::completes(state.seen) }), phase: Ended, isDone: true },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/ArteryTransport.scala:499-517
  action dropTransport: bool = all { state.phase.in(Set(Serving, Terminating)), state' = dropped(state) }

  // fraktor-added: nothing happens to a transport that is gone. A walk goes on with it, and still sees what is open.
  action stayDropped: bool = all { state.phase == Dropped, state' = state }

  // fraktor-added: the ways of a transport to its end. A random walk takes them as one action, so that the streams
  // have time to fail before.
  action shutDown: bool = any {
    beginShutdown,
    repeatShutdown,
    acknowledge,
    endAssociation,
    dropTransport,
    stayDropped,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { connect, deliver, loseConnection, breakFraming, failStream, shutDown }

  // fraktor-added: negative control, a connection that breaks the framing and takes the streams with it.
  action mutantFailOnBrokenFraming: bool = all { state.phase == Serving, state' = restarted(state) }

  // fraktor-added: negative control, streams that restart more often than the counter allows.
  action mutantRestartWithoutLimit: bool = {
    nondet name = Set(Control, Ordinary).oneOf()
    all {
      state.phase == Serving,
      state.restarts >= MAX_RESTARTS,
      streamOf(state, name).isConnected,
      state' = restarted(state),
    }
  }

  // fraktor-added: negative control, streams that restart although the shutdown has begun.
  action mutantRestartAfterShutdown: bool = {
    nondet name = Set(Control, Ordinary).oneOf()
    all {
      state.phase == Flushing,
      streamOf(state, name).isConnected,
      state' = restarted(state),
    }
  }

  // fraktor-added: negative control, a shutdown that ends the streams before the peer has answered.
  action mutantAbortBeforeFlush: bool = all {
    state.phase == Serving,
    state.control.isConnected,
    state' = aborted(flushed(state)),
  }

  // fraktor-added: negative control, a second shutdown that asks the peers again.
  action mutantFlushTwice: bool = all { state.phase == Flushing, state' = flushed(state) }

  // fraktor-added: negative control, a listener that goes before the streams of the association.
  action mutantUnbindBeforeStreams: bool = all {
    state.phase == Flushing,
    state' = { ...unbound(aborted({ ...state, seen: contract::acknowledges(state.seen) })), phase: Ending },
  }

  // fraktor-added: negative control, a transport that keeps its address after its end.
  action mutantKeepAddress: bool = all {
    state.phase == Ending,
    state' = { ...state, phase: Ended, isDone: true, seen: contract::completes(state.seen) },
  }

  // fraktor-added: negative control, a dropped transport whose streams keep their connections (#3868).
  action mutantDropKeepsConnections: bool = all {
    state.phase == Serving,
    state.control.isConnected,
    state' = { ...dropped(state), control: state.control, ordinary: state.ordinary },
  }

  // fraktor-added: negative control, a dropped transport that keeps its address (#3868).
  action mutantDropKeepsAddress: bool = all {
    state.phase == Serving,
    state' = { ...dropped(state), isBound: true },
  }

  // fraktor-added: the walks of `mutantFailOnBrokenFraming`.
  action mutantStepFailOnBrokenFraming: bool = any { connect, deliver, mutantFailOnBrokenFraming }

  // fraktor-added: the walks of `mutantRestartWithoutLimit`.
  action mutantStepRestartWithoutLimit: bool = any { connect, deliver, failStream, mutantRestartWithoutLimit }

  // fraktor-added: the walks of `mutantRestartAfterShutdown`.
  action mutantStepRestartAfterShutdown: bool = any { connect, deliver, beginShutdown, mutantRestartAfterShutdown }

  // fraktor-added: the walks of `mutantAbortBeforeFlush`.
  action mutantStepAbortBeforeFlush: bool = any { connect, deliver, mutantAbortBeforeFlush }

  // fraktor-added: the walks of `mutantFlushTwice`.
  action mutantStepFlushTwice: bool = any { connect, beginShutdown, mutantFlushTwice }

  // fraktor-added: the walks of `mutantUnbindBeforeStreams`.
  action mutantStepUnbindBeforeStreams: bool = any { connect, beginShutdown, mutantUnbindBeforeStreams }

  // fraktor-added: the walks of `mutantKeepAddress`.
  action mutantStepKeepAddress: bool = any { connect, beginShutdown, acknowledge, repeatShutdown, mutantKeepAddress }

  // fraktor-added: the walks of `mutantDropKeepsConnections`.
  action mutantStepDropKeepsConnections: bool = any { connect, deliver, stayDropped, mutantDropKeepsConnections }

  // fraktor-added: the walks of `mutantDropKeepsAddress`.
  action mutantStepDropKeepsAddress: bool = any { connect, deliver, stayDropped, mutantDropKeepsAddress }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/ArteryTransport.scala:630-638
  val terminatesAfterTheLimit: bool = state.terminations > 0 implies state.restarts == MAX_RESTARTS

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/ArteryTransport.scala:672
  val connectionsEndWithTheStreams: bool = state.phase.in(Set(Ending, Ended, Dropped)) implies
    not(state.control.isConnected or state.ordinary.isConnected)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/ArteryTransport.scala:698-704
  val freesTheAddressLast: bool = and {
    state.isDone iff state.phase == Ended,
    not(state.isBound) iff state.phase.in(Set(Ended, Dropped)),
  }

  // fraktor-added: the contract sees what the peers see.
  val contractSeesTheTransport: bool = and {
    state.seen.restarts == state.restarts,
    state.seen.flushes == state.hints,
    state.seen.isShutdown iff state.phase.in(Set(Flushing, Ending, Ended)),
    state.seen.isDropped iff state.phase == Dropped,
  }

  // fraktor-added: the contract and the rules above together.
  val invariant: bool = and {
    contractHolds(state.seen, MAX_RESTARTS),
    terminatesAfterTheLimit,
    connectionsEndWithTheStreams,
    freesTheAddressLast,
    contractSeesTheTransport,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/ArteryTransport.scala:613-638
  run restartLimitTest = init
    .then(state' = received(state, Control)).then(state' = received(state, Ordinary))
    .then(state' = failed(state, Ordinary))
    .expect(state.restarts == 1 and not(state.control.isConnected) and invariant)
    .then(state' = received(state, Control)).then(state' = failed(state, Control))
    .expect(state.terminations == 1 and state.restarts == 1 and state.phase == Terminating and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/ArteryTransport.scala:643-710
  run shutdownTest = init
    .then(state' = received(state, Control)).then(beginShutdown).then(state' = received(state, Control))
    .then(repeatShutdown).expect(state.hints == 1 and state.control.received == 2 and invariant)
    .then(acknowledge).expect(state.isBound and not(state.control.isConnected) and invariant)
    .then(endAssociation).then(repeatShutdown)
    .expect(state.isDone and not(state.isBound) and state.hints == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/ArteryTransport.scala:614-617
  run failureDuringTheFlushTest = init
    .then(state' = received(state, Control)).then(beginShutdown).then(state' = failed(state, Control))
    .expect(state.restarts == 0 and state.terminations == 0 and state.control.isDown and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/ArteryTransport.scala:499-517
  run dropWithoutShutdownTest = init
    .then(state' = received(state, Control)).then(state' = received(state, Ordinary)).then(dropTransport)
    .expect(not(state.control.isConnected) and not(state.ordinary.isConnected) and not(state.isBound) and invariant)
    .then(stayDropped).expect(state.hints == 0 and state.restarts == 0 and not(state.isDone) and invariant)

  // fraktor-added: the rules see both broken drops.
  run brokenDropTest = init
    .then(state' = received(state, Control)).then(mutantDropKeepsConnections).expect(not(connectionsEndWithTheStreams))
    .then(init).then(mutantDropKeepsAddress).expect(not(freesTheAddressLast))
}
