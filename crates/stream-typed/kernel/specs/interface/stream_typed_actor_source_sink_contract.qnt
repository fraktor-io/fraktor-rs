// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream-typed/src/main/scala/org/apache/pekko/stream/typed/scaladsl/ActorSink.scala:43-113, stream-typed/src/main/scala/org/apache/pekko/stream/typed/scaladsl/ActorSource.scala:28-107, stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefSinkStage.scala:27-81, stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefBackpressureSinkStage.scala:27-114, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorRefAdapter.scala:60-68
// spec: stream-typed/src/test/scala/org/apache/pekko/stream/typed/scaladsl/ActorSourceSinkSpec.scala:39-176
// Differences: none.
module stream_typed_actor_source_sink_contract {
  // fraktor-added: Explore one endpoint per trace to avoid interleaving independent streams.
  // DirectWithoutClassic is a plain sink whose typed target has no classic reference.
  type Endpoint = Direct | DirectWithoutClassic | AckSink | Buffered | AckSource | InvalidOverflow

  // fraktor-added: Acknowledgements and deferred completion are distinct waiting states.
  type Phase = New | Running | Waiting | Draining | Completed | Failed | Cancelled | Rejected | Abrupt

  // fraktor-added: A bridge denotes the auxiliary delivery actor used by the acknowledgement protocol.
  type State = {
    endpoint: Endpoint, phase: Phase, pending: int, delivered: int, terminalCount: int,
    sinkBridgeAlive: bool, sourceActorAlive: bool, sourceBridgeAlive: bool, initialized: bool,
    targetAlive: bool, credits: int, offered: int,
  }

  // fraktor-added: The input to replay, independent of the resulting observations.
  type Action = Start({ endpoint: Endpoint }) | Create | MaterializeSink | Enqueue | BeforeAck | Emit | Drain | Immediate | FailSource
    | Cancel | InitSink | Buffer | Defer | Ack | Send | Reentrant | Complete | Fail | TargetStops | Shutdown | Idle

  // fraktor-added: Observable protocol state.
  var state: State

  // fraktor-added: Input label for each transition.
  var lastAction: Action

  // fraktor-added: Both source constructors return a reference when accepted.
  pure def source(s: State): bool = s.endpoint == Buffered or s.endpoint == AckSource or s.endpoint == InvalidOverflow

  // fraktor-added: Only active endpoints can consume new inputs.
  pure def active(s: State): bool = s.phase == Running or s.phase == Waiting or s.phase == Draining

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefSinkStage.scala:62-79
  pure def stopped(s: State, phase: Phase): State = {
    ...s, phase: phase, pending: 0, terminalCount: if (source(s)) 0 else 1,
    sinkBridgeAlive: false, sourceActorAlive: false, sourceBridgeAlive: false,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-typed/src/main/scala/org/apache/pekko/stream/typed/scaladsl/ActorSink.scala:43-44
  action initWith(e: Endpoint): bool = all {
    state' = { endpoint: e, phase: if (e == Direct) Running else New,
      pending: 0, delivered: 0, terminalCount: 0, sinkBridgeAlive: false, sourceActorAlive: false,
      sourceBridgeAlive: false, initialized: false, targetAlive: true, credits: 0, offered: 0 },
    lastAction' = Start({ endpoint: e }),
  }

  // fraktor-added: Include rejected source and sink construction in the bounded exploration.
  action init: bool = {
    nondet e = oneOf(Set(Direct, DirectWithoutClassic, AckSink, Buffered, AckSource, InvalidOverflow))
    initWith(e)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-typed/src/main/scala/org/apache/pekko/stream/typed/scaladsl/ActorSource.scala:36-70
  action sourceCreateOrReject: bool = all {
    source(state), state.phase == New,
    state' = { ...state, phase: if (state.endpoint == InvalidOverflow) Rejected else Running,
      sourceActorAlive: state.endpoint != InvalidOverflow, sourceBridgeAlive: state.endpoint == AckSource },
    lastAction' = Create,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-typed/src/main/scala/org/apache/pekko/stream/typed/scaladsl/ActorSource.scala:28-34
  action sourceEnqueueBuffered: bool = all {
    state.endpoint == Buffered, state.phase == Running, state.offered < 2,
    state' = { ...state, pending: state.pending + 1, offered: state.offered + 1 },
    lastAction' = Enqueue,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-typed/src/main/scala/org/apache/pekko/stream/typed/scaladsl/ActorSource.scala:72-76
  action sourceEnqueueBackpressure: bool = all {
    state.endpoint == AckSource, state.phase == Running, state.pending == 0, state.offered < 2,
    state' = { ...state, pending: 1, offered: state.offered + 1 },
    lastAction' = Enqueue,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-typed/src/main/scala/org/apache/pekko/stream/typed/scaladsl/ActorSource.scala:74-76
  action sourceSendBeforeAckFails: bool = all {
    state.endpoint == AckSource, state.phase == Running, state.pending == 1,
    state' = stopped(state, Failed), lastAction' = BeforeAck,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-typed/src/main/scala/org/apache/pekko/stream/typed/scaladsl/ActorSource.scala:42-44
  action sourceMatchCompleteDraining: bool = all {
    source(state), state.phase == Running,
    state' = if (state.pending == 0) stopped(state, Completed) else { ...state, phase: Draining },
    lastAction' = Drain,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-typed/src/main/scala/org/apache/pekko/stream/typed/scaladsl/ActorSource.scala:78-79
  action sourceMatchCompleteImmediately: bool = all {
    state.endpoint == AckSource, state.phase == Running,
    state' = stopped(state, Completed), lastAction' = Immediate,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-typed/src/test/scala/org/apache/pekko/stream/typed/scaladsl/ActorSourceSinkSpec.scala:157-175
  action sourceEmitAndAck: bool = all {
    source(state), state.pending > 0,
    val emitted = { ...state, pending: state.pending - 1, delivered: state.delivered + 1 }
    state' = if (state.phase == Draining and state.pending == 1) stopped(emitted, Completed) else emitted,
    lastAction' = Emit,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-typed/src/main/scala/org/apache/pekko/stream/typed/scaladsl/ActorSource.scala:46-49
  action sourceMatchFailure: bool = all {
    source(state), active(state), state' = stopped(state, Failed), lastAction' = FailSource,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-typed/src/main/scala/org/apache/pekko/stream/typed/scaladsl/ActorSource.scala:51-52
  action sourceCancelDrop: bool = all {
    source(state), active(state), state' = stopped(state, Cancelled), lastAction' = Cancel,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorRefAdapter.scala:60-68
  action sinkRejectTargetWithoutClassic: bool = all {
    state.endpoint == DirectWithoutClassic, state.phase == New,
    state' = { ...state, phase: Rejected }, lastAction' = MaterializeSink,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefSinkStage.scala:56-60
  action sinkSendElementNoBackpressure: bool = all {
    state.endpoint == Direct, state.phase == Running, state.offered < 2,
    state' = { ...state, offered: state.offered + 1, delivered: state.delivered + 1 }, lastAction' = Send,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-typed/src/main/scala/org/apache/pekko/stream/typed/scaladsl/ActorSink.scala:46-51
  action sinkSendInit: bool = all {
    state.endpoint == AckSink, state.phase == New,
    state' = { ...state, phase: Waiting, initialized: true, sinkBridgeAlive: true }, lastAction' = InitSink,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefBackpressureSinkStage.scala:86-93
  action sinkBufferElementWhileAwaitingAck: bool = all {
    state.phase == Waiting, state.pending == 0, state.offered < 2,
    state' = { ...state, pending: 1, offered: state.offered + 1 }, lastAction' = Buffer,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefBackpressureSinkStage.scala:95-98
  action sinkUpstreamCompleteDeferred: bool = all {
    state.phase == Waiting, state.pending == 1, state' = { ...state, phase: Draining }, lastAction' = Defer,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefBackpressureSinkStage.scala:49-65
  action sinkReceiveAck: bool = all {
    state.endpoint == AckSink, state.phase == Waiting or state.phase == Draining,
    val credited = { ...state, credits: state.credits + 1, pending: 0, delivered: state.delivered + state.pending }
    state' = if (state.pending > 0) credited else if (state.phase == Draining) stopped(credited, Completed)
      else { ...credited, phase: Running },
    lastAction' = Ack,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-typed/src/test/scala/org/apache/pekko/stream/typed/scaladsl/ActorSourceSinkSpec.scala:74-92
  action sinkSendElement: bool = all {
    state.endpoint == AckSink, state.phase == Running, state.offered < 2,
    state' = { ...state, phase: Waiting, offered: state.offered + 1, delivered: state.delivered + 1 },
    lastAction' = Send,
  }

  // fraktor-added: Observe the stage after an immediate reply has been processed.
  action sinkReentrantAckSerialized: bool = all {
    state.endpoint == AckSink, state.phase == Running, state.offered < 2,
    state' = { ...state, offered: state.offered + 1, delivered: state.delivered + 1, credits: state.credits + 1 },
    lastAction' = Reentrant,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefSinkStage.scala:62-66
  action sinkComplete: bool = all {
    not(source(state)), state.phase == Running or state.phase == Waiting, state.pending == 0,
    state' = stopped(state, Completed), lastAction' = Complete,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefSinkStage.scala:70-74
  action sinkFail: bool = all {
    not(source(state)), state.phase == Running or state.phase == Waiting,
    state' = stopped(state, Failed), lastAction' = Fail,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefSinkStage.scala:46-53
  action sinkTargetTerminates: bool = all {
    not(source(state)), active(state),
    state' = { ...stopped(state, Cancelled), targetAlive: false }, lastAction' = TargetStops,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefSinkStage.scala:76-79
  action sinkShutdown: bool = all {
    state.endpoint == Direct, active(state), state' = stopped(state, Abrupt), lastAction' = Shutdown,
  }

  // fraktor-added: Stutter after termination.
  action idle: bool = all {
    not(active(state)), state.phase != New, state' = state, lastAction' = Idle,
  }

  // fraktor-added: Interact with only the chosen endpoint.
  action step: bool = any {
    sourceCreateOrReject, sourceEnqueueBuffered, sourceEnqueueBackpressure, sourceSendBeforeAckFails,
    sourceEmitAndAck, sourceMatchCompleteDraining, sourceMatchCompleteImmediately, sourceMatchFailure,
    sourceCancelDrop, sinkRejectTargetWithoutClassic, sinkSendElementNoBackpressure, sinkSendInit,
    sinkBufferElementWhileAwaitingAck, sinkUpstreamCompleteDeferred, sinkReceiveAck, sinkSendElement, sinkReentrantAckSerialized,
    sinkComplete, sinkFail, sinkTargetTerminates, sinkShutdown, idle,
  }

  // fraktor-added: Inject an invalid observation for Cancel.
  action bugSourceLeakActorAfterCancel: bool = all {
    state' = { ...stopped(state, Cancelled), sourceActorAlive: true }, lastAction' = Cancel,
  }

  // fraktor-added: Inject an invalid observation for Cancel.
  action bugSourceLeakBridgeAfterCancel: bool = all {
    state' = { ...stopped(state, Cancelled), sourceBridgeAlive: true }, lastAction' = Cancel,
  }

  // fraktor-added: Inject an invalid observation for InitSink.
  action bugSinkSendBeforeInitOrAck: bool = all {
    state' = { ...state, delivered: 1, offered: 1 }, lastAction' = InitSink,
  }

  // fraktor-added: Inject an invalid observation for Complete.
  action bugSinkDoubleTerminalMessage: bool = all {
    state' = { ...stopped(state, Completed), terminalCount: 2 }, lastAction' = Complete,
  }

  // fraktor-added: Inject an invalid observation for TargetStops.
  action bugSinkIgnoreTargetTermination: bool = all {
    state' = { ...state, targetAlive: false }, lastAction' = TargetStops,
  }

  // fraktor-added: Inject an invalid observation for Reentrant.
  action bugReentrantDoubleSend: bool = all {
    state' = { ...state, delivered: 2, offered: 1, credits: 2 }, lastAction' = Reentrant,
  }

  // fraktor-added: Inject an invalid observation for Complete.
  action bugSinkLeakBridgeAfterComplete: bool = all {
    state' = { ...stopped(state, Completed), sinkBridgeAlive: true }, lastAction' = Complete,
  }

  // fraktor-added: Inject an invalid observation for Shutdown.
  action bugSinkMissingAbrupt: bool = all {
    state' = { ...stopped(state, Abrupt), terminalCount: 0 }, lastAction' = Shutdown,
  }

  // fraktor-added: Inject an invalid observation for Send.
  action bugSinkUnexpectedBridge: bool = all {
    state' = { ...state, sinkBridgeAlive: true, delivered: 1, offered: 1 }, lastAction' = Send,
  }

  // fraktor-added: Inject an invalid observation for MaterializeSink.
  action bugSinkAcceptTargetWithoutClassic: bool = all {
    state' = { ...state, phase: Running }, lastAction' = MaterializeSink,
  }

  // fraktor-added: Bound the source by two buffered messages or one outstanding acknowledgement.
  val sourceBufferWithinBound: bool =
    state.pending >= 0 and state.pending <= (if (state.endpoint == Buffered) 2 else 1)

  // fraktor-added: Reject backpressure as the overflow policy for a buffered source.
  val sourceBackpressureOverflowRejected: bool =
    state.endpoint == InvalidOverflow implies (state.phase == New or state.phase == Rejected)

  // fraktor-added: Observe the source actor until the stream ends and discard pending data on failure or cancellation.
  val sourceTerminalStopsActorAndClearsBuf: bool =
    source(state) implies (state.sourceActorAlive == active(state) and (active(state) or state.pending == 0))

  // fraktor-added: Only a live acknowledgement source owns a delivery actor.
  val sourceBridgeTracksBackpressureSource: bool =
    state.sourceBridgeAlive == (state.endpoint == AckSource and active(state))

  // fraktor-added: An acknowledged element requires a prior initialization message.
  val sinkInitPrecedesElements: bool =
    (state.endpoint == AckSink and state.delivered > 0) implies state.initialized

  // fraktor-added: A sink must flush every offered element before signalling completion.
  val sinkNoCompleteWithPendingElement: bool =
    (not(source(state)) and state.phase == Completed) implies (state.pending == 0 and state.delivered == state.offered)

  // fraktor-added: Each acknowledgement permits at most one delivery.
  val sinkBackpressureAckObeyed: bool =
    state.endpoint == AckSink implies state.delivered <= state.credits

  // fraktor-added: Every terminated sink attempts exactly one terminal notification, including abrupt stops.
  // A rejected sink never started, so it sends none.
  val sinkTerminalMessageAtMostOnce: bool =
    state.terminalCount == (if (source(state) or state.phase == New or state.phase == Rejected or active(state)) 0 else 1)

  // fraktor-added: A target without a classic reference never gets a running sink or an element.
  val sinkTargetWithoutClassicRejected: bool =
    state.endpoint == DirectWithoutClassic implies
      ((state.phase == New or state.phase == Rejected) and state.delivered == 0)

  // fraktor-added: Watching a terminated target must cancel the upstream.
  val sinkDeadTargetCancelsStream: bool =
    not(state.targetAlive) implies state.phase == Cancelled

  // fraktor-added: An immediate acknowledgement cannot duplicate the current element.
  val noReentrantDoubleSend: bool =
    state.delivered <= state.offered

  // fraktor-added: Plain sinks never create a delivery actor. The acknowledgement sink releases its actor on stop.
  val sinkBridgeStopsOnStreamEnd: bool =
    state.sinkBridgeAlive == (state.endpoint == AckSink and active(state))

  // fraktor-added: Check every endpoint on each step.
  val invariant: bool = and {
    sourceBufferWithinBound,
    sourceBackpressureOverflowRejected,
    sourceTerminalStopsActorAndClearsBuf,
    sourceBridgeTracksBackpressureSource,
    sinkInitPrecedesElements,
    sinkNoCompleteWithPendingElement,
    sinkBackpressureAckObeyed,
    sinkTerminalMessageAtMostOnce,
    sinkTargetWithoutClassicRejected,
    sinkDeadTargetCancelsStream,
    noReentrantDoubleSend,
    sinkBridgeStopsOnStreamEnd,
  }

  // fraktor-added: Witness for the Buffered endpoint.
  run actorSourceDrainAndAckTest =
    initWith(Buffered)
      .then(sourceCreateOrReject)
      .then(sourceEnqueueBuffered)
      .then(sourceEnqueueBuffered)
      .then(sourceMatchCompleteDraining)
      .then(sourceEmitAndAck)
      .then(sourceEmitAndAck)
      .expect(invariant and state.phase == Completed and state.delivered == 2)

  // fraktor-added: Witness for the AckSource endpoint.
  run actorSourceBackpressureSendBeforeAckFailsTest =
    initWith(AckSource)
      .then(sourceCreateOrReject)
      .then(sourceEnqueueBackpressure)
      .then(sourceSendBeforeAckFails)
      .expect(invariant and state.phase == Failed and state.delivered == 0)

  // fraktor-added: Witness for the AckSource endpoint.
  run actorSourceImmediateCompletionAndRejectOverflowTest =
    initWith(AckSource)
      .then(sourceCreateOrReject)
      .then(sourceEnqueueBackpressure)
      .then(sourceMatchCompleteImmediately)
      .expect(invariant and state.phase == Completed and state.delivered == 0)

  // fraktor-added: Witness for the Buffered endpoint.
  run actorSourceFailAndCancelDropTest =
    initWith(Buffered)
      .then(sourceCreateOrReject)
      .then(sourceEnqueueBuffered)
      .then(sourceMatchCompleteDraining)
      .then(sourceMatchFailure)
      .expect(invariant and state.phase == Failed and state.delivered == 0)

  // fraktor-added: Witness for the InvalidOverflow endpoint.
  run actorSourceRejectBackpressureOverflowTest =
    initWith(InvalidOverflow)
      .then(sourceCreateOrReject)
      .expect(invariant and state.phase == Rejected and state.delivered == 0)

  // fraktor-added: Witness for the AckSource endpoint.
  run actorSourceAckTest =
    initWith(AckSource)
      .then(sourceCreateOrReject)
      .then(sourceEnqueueBackpressure)
      .then(sourceEmitAndAck)
      .then(sourceMatchCompleteDraining)
      .expect(invariant and state.phase == Completed and state.delivered == 1)

  // fraktor-added: Witness for the AckSource endpoint.
  run actorSourceCancelTest =
    initWith(AckSource)
      .then(sourceCreateOrReject)
      .then(sourceEnqueueBackpressure)
      .then(sourceCancelDrop)
      .expect(invariant and state.phase == Cancelled and state.delivered == 0)

  // fraktor-added: Witness for the Direct endpoint.
  run actorSinkNoBackpressureAcceptsDirectlyTest =
    initWith(Direct)
      .then(sinkSendElementNoBackpressure)
      .then(sinkSendElementNoBackpressure)
      .then(sinkComplete)
      .expect(invariant and state.phase == Completed and state.delivered == 2)

  // fraktor-added: Witness for the AckSink endpoint.
  run actorSinkBufferedElementDefersCompletionTest =
    initWith(AckSink)
      .then(sinkSendInit)
      .then(sinkBufferElementWhileAwaitingAck)
      .then(sinkUpstreamCompleteDeferred)
      .then(sinkReceiveAck)
      .then(sinkReceiveAck)
      .expect(invariant and state.phase == Completed and state.delivered == 1)

  // fraktor-added: Witness for the AckSink endpoint.
  run actorSinkBackpressureProtocolTest =
    initWith(AckSink)
      .then(sinkSendInit)
      .then(sinkReceiveAck)
      .then(sinkSendElement)
      .then(sinkReceiveAck)
      .then(sinkReentrantAckSerialized)
      .then(sinkComplete)
      .expect(invariant and state.phase == Completed and state.delivered == 2)

  // fraktor-added: Witness for the AckSink endpoint.
  run actorSinkTargetTerminationTest =
    initWith(AckSink)
      .then(sinkSendInit)
      .then(sinkTargetTerminates)
      .expect(invariant and state.phase == Cancelled and state.delivered == 0)

  // fraktor-added: Witness for the Direct endpoint.
  run actorSinkFailStopsBridgeTest =
    initWith(Direct)
      .then(sinkSendElementNoBackpressure)
      .then(sinkFail)
      .expect(invariant and state.phase == Failed and state.delivered == 1)

  // fraktor-added: Witness for the Direct endpoint.
  run actorSinkDirectTargetTerminationTest =
    initWith(Direct)
      .then(sinkTargetTerminates)
      .expect(invariant and state.phase == Cancelled and state.delivered == 0)

  // fraktor-added: Witness for the Direct endpoint.
  run actorSinkAbruptTest =
    initWith(Direct)
      .then(sinkSendElementNoBackpressure)
      .then(sinkShutdown)
      .expect(invariant and state.phase == Abrupt and state.delivered == 1)

  // fraktor-added: Witness for the DirectWithoutClassic endpoint.
  run actorSinkRejectsTargetWithoutClassicTest =
    initWith(DirectWithoutClassic)
      .then(sinkRejectTargetWithoutClassic)
      .expect(invariant and state.phase == Rejected and state.delivered == 0 and not(state.sinkBridgeAlive))

  // fraktor-added: Check the violated invariant independently of replay.
  run bugSourceLeakActorAfterCancelTest =
    initWith(Buffered)
      .then(sourceCreateOrReject)
      .then(sourceEnqueueBuffered)
      .then(bugSourceLeakActorAfterCancel)
      .expect(not(sourceTerminalStopsActorAndClearsBuf) and not(invariant))

  // fraktor-added: Check the violated invariant independently of replay.
  run bugSourceLeakBridgeAfterCancelTest =
    initWith(AckSource)
      .then(sourceCreateOrReject)
      .then(bugSourceLeakBridgeAfterCancel)
      .expect(not(sourceBridgeTracksBackpressureSource) and not(invariant))

  // fraktor-added: Check the violated invariant independently of replay.
  run bugSinkSendBeforeInitOrAckTest =
    initWith(AckSink)
      .then(bugSinkSendBeforeInitOrAck)
      .expect(not(sinkInitPrecedesElements) and not(sinkBackpressureAckObeyed) and not(invariant))

  // fraktor-added: Check the violated invariant independently of replay.
  run bugSinkDoubleTerminalMessageTest =
    initWith(Direct)
      .then(bugSinkDoubleTerminalMessage)
      .expect(not(sinkTerminalMessageAtMostOnce) and not(invariant))

  // fraktor-added: Check the violated invariant independently of replay.
  run bugSinkIgnoreTargetTerminationTest =
    initWith(Direct)
      .then(bugSinkIgnoreTargetTermination)
      .expect(not(sinkDeadTargetCancelsStream) and not(invariant))

  // fraktor-added: Check the violated invariant independently of replay.
  run bugReentrantDoubleSendTest =
    initWith(AckSink)
      .then(sinkSendInit)
      .then(sinkReceiveAck)
      .then(bugReentrantDoubleSend)
      .expect(not(noReentrantDoubleSend) and not(invariant))

  // fraktor-added: Check the violated invariant independently of replay.
  run bugSinkLeakBridgeAfterCompleteTest =
    initWith(AckSink)
      .then(sinkSendInit)
      .then(bugSinkLeakBridgeAfterComplete)
      .expect(not(sinkBridgeStopsOnStreamEnd) and not(invariant))

  // fraktor-added: Check the violated invariant independently of replay.
  run bugSinkMissingAbruptTest =
    initWith(Direct)
      .then(bugSinkMissingAbrupt)
      .expect(not(sinkTerminalMessageAtMostOnce) and not(invariant))

  // fraktor-added: Check the violated invariant independently of replay.
  run bugSinkUnexpectedBridgeTest =
    initWith(Direct)
      .then(bugSinkUnexpectedBridge)
      .expect(not(sinkBridgeStopsOnStreamEnd) and not(invariant))

  // fraktor-added: Check the violated invariant independently of replay.
  run bugSinkAcceptTargetWithoutClassicTest =
    initWith(DirectWithoutClassic)
      .then(bugSinkAcceptTargetWithoutClassic)
      .expect(not(sinkTargetWithoutClassicRejected) and not(invariant))
}
