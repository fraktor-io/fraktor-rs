// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream-typed/src/main/scala/org/apache/pekko/stream/typed/scaladsl/ActorSink.scala:43-113, stream-typed/src/main/scala/org/apache/pekko/stream/typed/scaladsl/ActorSource.scala:28-107, stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefSinkStage.scala:27-81, stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefBackpressureSinkStage.scala:27-114, stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefBackpressureSource.scala:26-106, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorRefAdapter.scala:60-68
// spec: stream-typed/src/test/scala/org/apache/pekko/stream/typed/scaladsl/ActorSourceSinkSpec.scala:39-176
// Differences: none.
module stream_typed_actor_source_sink_contract {
  // fraktor-added: Explore one endpoint per trace to avoid interleaving independent streams.
  // No classic actor is behind the typed target of a `WithoutClassic` endpoint.
  type Endpoint = Direct | DirectWithoutClassic | AckSink | AckSinkWithoutClassic | Buffered | AckSource
    | AckSourceWithoutClassic | InvalidOverflow

  // fraktor-added: Acknowledgements and deferred completion are distinct waiting states.
  type Phase = New | Running | Waiting | Draining | Completed | Failed | Cancelled | Rejected | Abrupt

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefBackpressureSinkStage.scala:43
  // Who sent the last message that the target of a sink, or the actor that a source acknowledges to, has received.
  type Sender = Unheard | Nobody | StageActor

  // fraktor-added: `intermediaries` counts the actors that the stream adds to the system besides the stage itself.
  type State = {
    endpoint: Endpoint, phase: Phase, pending: int, delivered: int, terminalCount: int,
    sourceActorAlive: bool, initialized: bool, targetAlive: bool, credits: int, offered: int,
    intermediaries: int, sender: Sender,
  }

  // fraktor-added: The input to replay, independent of the resulting observations.
  type Action = Start({ endpoint: Endpoint }) | Create | Refuse | Enqueue | BeforeAck | Emit | Drain | Immediate | FailSource
    | Cancel | InitSink | InitFails | Buffer | Defer | Ack | Send | Reentrant | Complete | Fail | TargetStops | Shutdown | Idle

  // fraktor-added: Observable protocol state.
  var state: State

  // fraktor-added: Input label for each transition.
  var lastAction: Action

  // fraktor-added: Both source constructors return a reference when accepted.
  pure def source(s: State): bool = s.endpoint == Buffered or s.endpoint == AckSource or s.endpoint == InvalidOverflow

  // fraktor-added: Only active endpoints can consume new inputs.
  pure def active(s: State): bool = s.phase == Running or s.phase == Waiting or s.phase == Draining

  // fraktor-added: A target that the typed layer cannot convert to a classic reference.
  pure def withoutClassic(s: State): bool =
    s.endpoint == DirectWithoutClassic or s.endpoint == AckSinkWithoutClassic or s.endpoint == AckSourceWithoutClassic

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefBackpressureSinkStage.scala:43
  // The target of a sink hears from the stage itself. Only the acknowledging sink names its stage actor as the
  // sender; the plain sink names nobody (`ActorRefSinkStage.scala:58`).
  pure def heard(s: State): State =
    { ...s, sender: if (s.endpoint == AckSink) StageActor else Nobody }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefSinkStage.scala:62-79
  pure def stopped(s: State, phase: Phase): State = {
    val ended = { ...s, phase: phase, pending: 0, terminalCount: if (source(s)) 0 else 1, sourceActorAlive: false }
    if (source(s)) ended else heard(ended)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefBackpressureSource.scala:86-97
  // `s ! ackMessage` has no implicit sender in scope, unlike the sink, so the acknowledgement names nobody.
  pure def acknowledged(s: State): State = if (s.endpoint == AckSource) { ...s, sender: Nobody } else s

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-typed/src/main/scala/org/apache/pekko/stream/typed/scaladsl/ActorSink.scala:43-44
  action initWith(e: Endpoint): bool = all {
    state' = { endpoint: e, phase: if (e == Direct) Running else New,
      pending: 0, delivered: 0, terminalCount: 0, sourceActorAlive: false, initialized: false,
      targetAlive: true, credits: 0, offered: 0, intermediaries: 0, sender: Unheard },
    lastAction' = Start({ endpoint: e }),
  }

  // fraktor-added: Include rejected source and sink construction in the bounded exploration.
  action init: bool = {
    nondet e = oneOf(Set(Direct, DirectWithoutClassic, AckSink, AckSinkWithoutClassic, Buffered, AckSource,
      AckSourceWithoutClassic, InvalidOverflow))
    initWith(e)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-typed/src/main/scala/org/apache/pekko/stream/typed/scaladsl/ActorSource.scala:36-70
  action sourceCreateOrReject: bool = all {
    source(state), state.phase == New,
    state' = { ...state, phase: if (state.endpoint == InvalidOverflow) Rejected else Running,
      sourceActorAlive: state.endpoint != InvalidOverflow },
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
    val emitted = acknowledged({ ...state, pending: state.pending - 1, delivered: state.delivered + 1 })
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
  // The conversion throws inside the constructor, so there is no blueprint to run.
  action refuseTargetWithoutClassic: bool = all {
    withoutClassic(state), state.phase == New,
    state' = { ...state, phase: Rejected }, lastAction' = Refuse,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefSinkStage.scala:56-60
  action sinkSendElementNoBackpressure: bool = all {
    state.endpoint == Direct, state.phase == Running, state.offered < 2,
    state' = heard({ ...state, offered: state.offered + 1, delivered: state.delivered + 1 }), lastAction' = Send,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-typed/src/main/scala/org/apache/pekko/stream/typed/scaladsl/ActorSink.scala:46-51
  action sinkSendInit: bool = all {
    state.endpoint == AckSink, state.phase == New,
    state' = heard({ ...state, phase: Waiting, initialized: true }), lastAction' = InitSink,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefBackpressureSinkStage.scala:107-111
  // `onInitMessage` throws after `getStageActor` (`:70-75`), so the stage ends at once and `postStop` still sends from
  // `self`, the stage actor (`:43`).
  action sinkInitFails: bool = all {
    state.endpoint == AckSink, state.phase == New,
    state' = stopped(state, Abrupt), lastAction' = InitFails,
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
    // Nobody receives the terminal message any more.
    state' = { ...stopped(state, Cancelled), targetAlive: false, sender: state.sender }, lastAction' = TargetStops,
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
    sourceCancelDrop, refuseTargetWithoutClassic, sinkSendElementNoBackpressure, sinkSendInit,
    sinkInitFails, sinkBufferElementWhileAwaitingAck, sinkUpstreamCompleteDeferred, sinkReceiveAck, sinkSendElement, sinkReentrantAckSerialized,
    sinkComplete, sinkFail, sinkTargetTerminates, sinkShutdown, idle,
  }

  // fraktor-added: Inject an invalid observation for Cancel.
  action bugSourceLeakActorAfterCancel: bool = all {
    state' = { ...stopped(state, Cancelled), sourceActorAlive: true }, lastAction' = Cancel,
  }

  // fraktor-added: Inject an invalid observation for Create. An actor stands between the stage and the target.
  action bugSourceAddsIntermediary: bool = all {
    state' = { ...state, phase: Running, sourceActorAlive: true, intermediaries: 1 }, lastAction' = Create,
  }

  // fraktor-added: Inject an invalid observation for InitSink.
  action bugSinkSendBeforeInitOrAck: bool = all {
    state' = heard({ ...state, delivered: 1, offered: 1 }), lastAction' = InitSink,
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

  // fraktor-added: Inject an invalid observation for InitSink. An actor stands between the stage and the target.
  action bugSinkAddsIntermediary: bool = all {
    state' = heard({ ...state, phase: Waiting, initialized: true, intermediaries: 1 }), lastAction' = InitSink,
  }

  // fraktor-added: Inject an invalid observation for Shutdown.
  action bugSinkMissingAbrupt: bool = all {
    state' = { ...stopped(state, Abrupt), terminalCount: 0 }, lastAction' = Shutdown,
  }

  // fraktor-added: Inject an invalid observation for InitSink. The target cannot answer the sender.
  action bugSinkHidesStage: bool = all {
    state' = { ...state, phase: Waiting, initialized: true, sender: Nobody }, lastAction' = InitSink,
  }

  // fraktor-added: Inject an invalid observation for InitFails. The sink has lost its stage actor before the cleanup.
  action bugSinkLosesStageAfterFailedInit: bool = all {
    state' = { ...stopped(state, Abrupt), sender: Nobody }, lastAction' = InitFails,
  }

  // fraktor-added: Inject an invalid observation for Emit. The acknowledgement names the actor of the source.
  action bugSourceAckNamesStage: bool = all {
    state' = { ...state, pending: state.pending - 1, delivered: state.delivered + 1, sender: StageActor },
    lastAction' = Emit,
  }

  // fraktor-added: Inject an invalid observation for Refuse.
  action bugAcceptTargetWithoutClassic: bool = all {
    state' = { ...state, phase: Running }, lastAction' = Refuse,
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

  // fraktor-added: A stream adds no actor between its stage and the target.
  val noIntermediary: bool =
    state.intermediaries == 0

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

  // fraktor-added: A target without a classic reference never gets a running stream or a message.
  val targetWithoutClassicRefused: bool =
    withoutClassic(state) implies
      ((state.phase == New or state.phase == Rejected) and state.delivered == 0 and state.sender == Unheard)

  // fraktor-added: Watching a terminated target must cancel the upstream.
  val sinkDeadTargetCancelsStream: bool =
    not(state.targetAlive) implies state.phase == Cancelled

  // fraktor-added: An immediate acknowledgement cannot duplicate the current element.
  val noReentrantDoubleSend: bool =
    state.delivered <= state.offered

  // fraktor-added: The target can answer the stage of an acknowledging sink, and no other endpoint names a sender.
  // Only a failed init function ends such a sink abruptly, and the target then hears of the end alone.
  val stageIsSender: bool = and {
    (state.sender == StageActor) ==
      (state.endpoint == AckSink and (state.initialized or state.phase == Abrupt)),
    (state.endpoint == Direct and state.delivered > 0) implies state.sender == Nobody,
    (state.endpoint == AckSource and state.delivered > 0) implies state.sender == Nobody,
  }

  // fraktor-added: Check every endpoint on each step.
  val invariant: bool = and {
    sourceBufferWithinBound,
    sourceBackpressureOverflowRejected,
    sourceTerminalStopsActorAndClearsBuf,
    noIntermediary,
    sinkInitPrecedesElements,
    sinkNoCompleteWithPendingElement,
    sinkBackpressureAckObeyed,
    sinkTerminalMessageAtMostOnce,
    targetWithoutClassicRefused,
    sinkDeadTargetCancelsStream,
    noReentrantDoubleSend,
    stageIsSender,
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

  // fraktor-added: Witness for the AckSink endpoint.
  run actorSinkInitFailureTest =
    initWith(AckSink)
      .then(sinkInitFails)
      .expect(invariant and state.phase == Abrupt and state.delivered == 0 and state.sender == StageActor)

  // fraktor-added: Witness for the Direct endpoint.
  run actorSinkFailTest =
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
  run actorSinkRefusesTargetWithoutClassicTest =
    initWith(DirectWithoutClassic)
      .then(refuseTargetWithoutClassic)
      .expect(invariant and state.phase == Rejected and state.delivered == 0)

  // fraktor-added: Witness for the AckSinkWithoutClassic endpoint.
  run actorAckSinkRefusesTargetWithoutClassicTest =
    initWith(AckSinkWithoutClassic)
      .then(refuseTargetWithoutClassic)
      .expect(invariant and state.phase == Rejected and state.delivered == 0)

  // fraktor-added: Witness for the AckSourceWithoutClassic endpoint.
  run actorAckSourceRefusesTargetWithoutClassicTest =
    initWith(AckSourceWithoutClassic)
      .then(refuseTargetWithoutClassic)
      .expect(invariant and state.phase == Rejected and state.delivered == 0)

  // fraktor-added: Check the violated invariant independently of replay.
  run bugSourceLeakActorAfterCancelTest =
    initWith(Buffered)
      .then(sourceCreateOrReject)
      .then(sourceEnqueueBuffered)
      .then(bugSourceLeakActorAfterCancel)
      .expect(not(sourceTerminalStopsActorAndClearsBuf) and not(invariant))

  // fraktor-added: Check the violated invariant independently of replay.
  run bugSourceAddsIntermediaryTest =
    initWith(AckSource)
      .then(bugSourceAddsIntermediary)
      .expect(not(noIntermediary) and not(invariant))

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
  run bugSinkAddsIntermediaryTest =
    initWith(AckSink)
      .then(bugSinkAddsIntermediary)
      .expect(not(noIntermediary) and not(invariant))

  // fraktor-added: Check the violated invariant independently of replay.
  run bugSinkMissingAbruptTest =
    initWith(Direct)
      .then(bugSinkMissingAbrupt)
      .expect(not(sinkTerminalMessageAtMostOnce) and not(invariant))

  // fraktor-added: Check the violated invariant independently of replay.
  run bugSinkHidesStageTest =
    initWith(AckSink)
      .then(bugSinkHidesStage)
      .expect(not(stageIsSender) and not(invariant))

  // fraktor-added: Check the violated invariant independently of replay.
  run bugSinkLosesStageAfterFailedInitTest =
    initWith(AckSink)
      .then(bugSinkLosesStageAfterFailedInit)
      .expect(not(stageIsSender) and not(invariant))

  // fraktor-added: Check the violated invariant independently of replay.
  run bugSourceAckNamesStageTest =
    initWith(AckSource)
      .then(sourceCreateOrReject)
      .then(sourceEnqueueBackpressure)
      .then(bugSourceAckNamesStage)
      .expect(not(stageIsSender) and not(invariant))

  // fraktor-added: Check the violated invariant independently of replay.
  run bugSinkAcceptsTargetWithoutClassicTest =
    initWith(DirectWithoutClassic)
      .then(bugAcceptTargetWithoutClassic)
      .expect(not(targetWithoutClassicRefused) and not(invariant))

  // fraktor-added: Check the violated invariant independently of replay.
  run bugAckSinkAcceptsTargetWithoutClassicTest =
    initWith(AckSinkWithoutClassic)
      .then(bugAcceptTargetWithoutClassic)
      .expect(not(targetWithoutClassicRefused) and not(invariant))

  // fraktor-added: Check the violated invariant independently of replay.
  run bugAckSourceAcceptsTargetWithoutClassicTest =
    initWith(AckSourceWithoutClassic)
      .then(bugAcceptTargetWithoutClassic)
      .expect(not(targetWithoutClassicRefused) and not(invariant))
}
