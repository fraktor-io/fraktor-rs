// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// The order in which the handlers of `source ~> relay ~> sink` run when the source ends together with its last
// element. One step of the interpreter is one event of its queue, as with an event limit of one, so no push is
// chased.
//
// A connection that holds an element and a closing event delivers the element first. It goes back to the queue behind
// everything that `onPush` has sent. An `onPush` that throws skips that, and the failure of its stage closes the inlet.
// An operator that calls `failStage` itself returns, so its connection goes back to the queue as well.
//
// The cancellation strategy of the stages is the default, which cancels at once. A relay that ignores its element also
// stands for one whose cancellation waits for a delay (`EagerTerminateInput`, GraphStage.scala:142-145,773-789).
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:454-485, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:491-580, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:646-750, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:884-935
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterPortsSpec.scala:289-350, stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterPortsSpec.scala:373-398, stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterPortsSpec.scala:776-800
// Differences: none.
module closing_push_order_contract {
  // fraktor-added: bound of the elements in one run of the model.
  pure val MAX_ELEMENTS = 2

  // What the relay does with the element that comes together with the end of the source.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:709-718
  type Answer = PassesOn | PassesOnAndCompletes | Ignores | FailsItself | Throws

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:884-917
  type Ending = Completes | Breaks

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:46-57
  type Phase = InReady | Pulling | OutReady | Pushing

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:46-57
  type Port = { phase: Phase, inClosed: bool, outClosed: bool, inFailed: bool }

  // The connections that wait for their event: `In` is `source ~> relay`, and `Out` is `relay ~> sink`. A connection
  // waits at most once.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:730-750
  type Queue = Empty | In | Out | InThenOut | OutThenIn

  // The handler that the last step called.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:646-728
  type Handler = Nobody | SourcePulled | RelayPulled | RelayPushed | RelayEnded | SinkPushed | SinkEnded

  // fraktor-added: what a replay compares. Of the queue it sees only whether an event waits.
  type State = {
    relay: Answer, ending: Ending, left: int, taken: int, input: Port, output: Port, queue: Queue, called: Handler,
  }

  // fraktor-added: the step that a replay plays.
  type Action = Begin({ relay: Answer, ending: Ending, elements: int }) | SinkAsks | RunOne | Idle

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // The sink has not asked, and nothing waits.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:119
  pure def opened(relay: Answer, ending: Ending, elements: int): State = {
    val port = { phase: InReady, inClosed: false, outClosed: false, inFailed: false }
    { relay: relay, ending: ending, left: elements, taken: 0, input: port, output: port, queue: Empty, called: Nobody }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:744-750
  pure def withIn(queue: Queue): Queue = match queue {
    | Empty => In
    | Out => OutThenIn
    | _ => queue
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:744-750
  pure def withOut(queue: Queue): Queue = match queue {
    | Empty => Out
    | In => InThenOut
    | _ => queue
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:730-742
  pure def startsWithIn(queue: Queue): bool = queue == In or queue == InThenOut

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:730-742
  pure def startsWithOut(queue: Queue): bool = queue == Out or queue == OutThenIn

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:730-742
  pure def rest(queue: Queue): Queue = match queue {
    | InThenOut => Out
    | OutThenIn => In
    | _ => Empty
  }

  // fraktor-added: the connection waits for its event.
  pure def holdsIn(queue: Queue): bool = queue == In or queue == InThenOut or queue == OutThenIn

  // fraktor-added: the connection waits for its event.
  pure def holdsOut(queue: Queue): bool = queue == Out or queue == InThenOut or queue == OutThenIn

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:674-687
  pure def isEnding(port: Port): bool = and { port.outClosed, not(port.inClosed), port.phase != Pushing }

  // `complete` and `fail` put the connection in the queue unless it waits for a pull or a push already.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:884-917
  pure def withEndOfOut(queue: Queue, output: Port): Queue =
    if (output.phase == Pulling or output.phase == Pushing) queue else withOut(queue)

  // The next event is the push to the relay.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:655-656
  pure def pushesToTheRelay(s: State): bool =
    and { startsWithIn(s.queue), s.input.phase == Pushing, not(s.input.inClosed) }

  // fraktor-added: starts one of the streams.
  action begin(relay: Answer, ending: Ending, elements: int): bool = all {
    state' = opened(relay, ending, elements),
    lastAction' = Begin({ relay: relay, ending: ending, elements: elements }),
  }

  // fraktor-added: every stream that the model knows.
  action init: bool = {
    nondet relay = Set(PassesOn, PassesOnAndCompletes, Ignores, FailsItself, Throws).oneOf()
    nondet ending = Set(Completes, Breaks).oneOf()
    nondet elements = 1.to(MAX_ELEMENTS).oneOf()
    begin(relay, ending, elements)
  }

  // A pull of a port whose outlet is closed is ignored, and only its state changes.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:734-752
  action sinkAsks: bool = all {
    state.output.phase == InReady, not(state.output.inClosed),
    state' = {
      ...state, output: { ...state.output, phase: Pulling }, called: Nobody,
      queue: if (state.output.outClosed) state.queue else withOut(state.queue),
    },
    lastAction' = SinkAsks,
  }

  // The relay passes the pull on.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:720-728
  action relayIsPulled: bool = all {
    startsWithOut(state.queue), state.output.phase == Pulling, not(state.output.outClosed),
    state' = {
      ...state, output: { ...state.output, phase: OutReady }, input: { ...state.input, phase: Pulling },
      queue: if (state.input.outClosed) rest(state.queue) else withIn(rest(state.queue)), called: RelayPulled,
    },
    lastAction' = RunOne,
  }

  // The source ends in the same turn in which it pushes its last element.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:884-917
  action sourceIsPulled: bool = all {
    startsWithIn(state.queue), state.input.phase == Pulling, not(state.input.outClosed),
    state' = {
      ...state, left: state.left - 1, queue: withIn(rest(state.queue)), called: SourcePulled,
      input: {
        phase: Pushing, inClosed: false, outClosed: state.left == 1,
        inFailed: state.left == 1 and state.ending == Breaks,
      },
    },
    lastAction' = RunOne,
  }

  // `queue` is what waits once `onPush` has run.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:709-718
  action passOn(queue: Queue): bool = all {
    pushesToTheRelay(state), state.relay == PassesOn or not(state.input.outClosed),
    state' = {
      ...state, input: { ...state.input, phase: InReady }, output: { ...state.output, phase: Pushing },
      queue: queue, called: RelayPushed,
    },
    lastAction' = RunOne,
  }

  // The completion of the stage cancels the inlet, whose outlet is closed already, so that this adds no event.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:920-935
  action passOnAndComplete(queue: Queue): bool = all {
    pushesToTheRelay(state), state.relay == PassesOnAndCompletes, state.input.outClosed,
    state' = {
      ...state, input: { ...state.input, phase: InReady, inClosed: true },
      output: { ...state.output, phase: Pushing, outClosed: true }, queue: queue, called: RelayPushed,
    },
    lastAction' = RunOne,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:709-718
  action ignore(queue: Queue): bool = all {
    pushesToTheRelay(state), state.relay == Ignores, state.input.outClosed,
    state' = { ...state, input: { ...state.input, phase: InReady }, queue: queue, called: RelayPushed },
    lastAction' = RunOne,
  }

  // The operator itself and `reportStageError` both call `failStage`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:454-471
  action failTheRelay(relay: Answer, queue: Queue): bool = all {
    pushesToTheRelay(state), state.relay == relay, state.input.outClosed,
    state' = {
      ...state, input: { ...state.input, phase: InReady, inClosed: true },
      output: { ...state.output, outClosed: true, inFailed: true }, queue: queue, called: RelayPushed,
    },
    lastAction' = RunOne,
  }

  // The connection goes back behind what `onPush` has sent, unless `onPush` throws.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:688-692
  action relayIsPushed: bool = {
    val sent = withOut(rest(state.queue))
    any {
      passOn(if (state.input.outClosed) withIn(sent) else sent),
      passOnAndComplete(withIn(sent)),
      ignore(withIn(rest(state.queue))),
      failTheRelay(FailsItself, withIn(sent)),
      failTheRelay(Throws, sent),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:674-687
  action relayIsEnded: bool = all {
    startsWithIn(state.queue), isEnding(state.input),
    state' = {
      ...state, input: { ...state.input, inClosed: true },
      output: { ...state.output, outClosed: true, inFailed: state.input.inFailed },
      queue: withEndOfOut(rest(state.queue), state.output), called: RelayEnded,
    },
    lastAction' = RunOne,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:688-718
  action sinkIsPushed: bool = all {
    startsWithOut(state.queue), state.output.phase == Pushing, not(state.output.inClosed),
    state' = {
      ...state, output: { ...state.output, phase: InReady }, taken: state.taken + 1, called: SinkPushed,
      queue: if (state.output.outClosed) withOut(rest(state.queue)) else rest(state.queue),
    },
    lastAction' = RunOne,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:674-687
  action sinkIsEnded: bool = all {
    startsWithOut(state.queue), isEnding(state.output),
    state' = {
      ...state, output: { ...state.output, inClosed: true }, queue: rest(state.queue), called: SinkEnded,
    },
    lastAction' = RunOne,
  }

  // The event of a connection whose inlet is closed calls nobody.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:646-695
  action nobodyIsCalled: bool = all {
    startsWithIn(state.queue), state.input.inClosed, state.input.outClosed,
    state' = { ...state, queue: rest(state.queue), called: Nobody },
    lastAction' = RunOne,
  }

  // One turn of the loop with an event limit of one. At most one of the actions is enabled.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:491-580
  action runOne: bool = any {
    relayIsPulled, sourceIsPulled, relayIsPushed, relayIsEnded, sinkIsPushed, sinkIsEnded, nobodyIsCalled,
  }

  // fraktor-added: terminal stutter once the sink has ended and nothing waits.
  action idle: bool = all {
    state.queue == Empty, state.output.inClosed,
    state' = { ...state, called: Nobody }, lastAction' = Idle,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { sinkAsks, runOne, idle }

  // fraktor-added: negative control, the closing event goes into the queue before `onPush` runs (#4198).
  action mutantClosingEventGoesFirst: bool = passOn(withOut(withIn(rest(state.queue))))

  // fraktor-added: negative control, the closing event never goes back to the queue.
  action mutantClosingEventIsLost: bool = passOn(withOut(rest(state.queue)))

  // fraktor-added: negative control, the connection goes back although `onPush` has thrown.
  action mutantThrownPushGoesBack: bool = failTheRelay(Throws, withIn(withOut(rest(state.queue))))

  // fraktor-added: negative control, the failure that an operator handles itself skips the queue.
  action mutantHandledFailureSkipsTheQueue: bool = failTheRelay(FailsItself, withOut(rest(state.queue)))

  // The relay hears of the end only after the sink has taken what the relay made of the last element.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:688-692
  val theEndOvertakesNoPush: bool = state.called == RelayEnded implies state.output.phase != Pushing

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:884-917
  val noEndIsLost: bool = and {
    (state.input.outClosed and not(state.input.inClosed)) implies holdsIn(state.queue),
    (state.output.outClosed and not(state.output.inClosed)) implies holdsOut(state.queue),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:509-512
  val aThrownPushLeavesNoEvent: bool =
    (state.relay == Throws and state.input.inClosed) implies not(holdsIn(state.queue))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:691
  val aStageThatEndsItselfComesFirst: bool =
    and { state.called == RelayPushed, state.input.inClosed, state.relay != Throws } implies state.queue == OutThenIn

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:646-750
  val invariant: bool = and {
    theEndOvertakesNoPush,
    noEndIsLost,
    aThrownPushLeavesNoEvent,
    aStageThatEndsItselfComesFirst,
  }

  // The second element is there after the seventh event of the second pull, as in a chain with one map more.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:688-692
  run theLastElementComesBeforeTheEndTest = begin(PassesOn, Completes, 2)
    .then(sinkAsks).then(4.reps(_ => runOne)).expect(state.called == SinkPushed and state.taken == 1 and invariant)
    .then(sinkAsks).then(3.reps(_ => runOne)).expect(state.queue == OutThenIn and invariant)
    .then(runOne).expect(state.called == SinkPushed and state.taken == 2 and invariant)
    .then(runOne).expect(state.called == RelayEnded and invariant)
    .then(runOne).expect(state.called == SinkEnded and state.queue == Empty and invariant)
    .then(idle)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:899-917
  run theFailureComesBehindTheElementTest = begin(PassesOn, Breaks, 1)
    .then(sinkAsks).then(4.reps(_ => runOne)).expect(state.called == SinkPushed and invariant)
    .then(2.reps(_ => runOne)).expect(state.called == SinkEnded and state.output.inFailed and invariant)

  // The sink asks again while the end of the source waits, and the end passes that pull.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterPortsSpec.scala:373-398
  run theSinkAsksAgainBeforeTheEndTest = begin(PassesOn, Completes, 1)
    .then(sinkAsks).then(4.reps(_ => runOne)).then(sinkAsks).expect(state.queue == InThenOut and invariant)
    .then(runOne).expect(state.called == RelayEnded and state.queue == Out and invariant)
    .then(runOne).expect(state.called == SinkEnded and state.taken == 1 and invariant)

  // A pull behind the end of the relay is ignored.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterPortsSpec.scala:400-420
  run theSinkAsksAfterTheEndTest = begin(PassesOn, Completes, 1)
    .then(sinkAsks).then(5.reps(_ => runOne)).then(sinkAsks).expect(state.queue == Out and invariant)
    .then(runOne).expect(state.called == SinkEnded and state.queue == Empty and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterPortsSpec.scala:776-800
  run theRelayCompletesItselfTest = begin(PassesOnAndCompletes, Completes, 1)
    .then(sinkAsks).then(3.reps(_ => runOne)).expect(state.queue == OutThenIn and invariant)
    .then(runOne).expect(state.called == SinkPushed and state.queue == InThenOut and invariant)
    .then(runOne).expect(state.called == Nobody and invariant)
    .then(runOne).expect(state.called == SinkEnded and state.queue == Empty and invariant)

  // The end of the source is the only event that is left.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:688-692
  run theRelayIgnoresTheElementTest = begin(Ignores, Completes, 1)
    .then(sinkAsks).then(3.reps(_ => runOne)).expect(state.queue == In and invariant)
    .then(2.reps(_ => runOne)).expect(state.called == SinkEnded and state.taken == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:72-82
  run theRelayFailsItselfTest = begin(FailsItself, Completes, 1)
    .then(sinkAsks).then(3.reps(_ => runOne)).expect(state.queue == OutThenIn and invariant)
    .then(runOne).expect(state.called == SinkEnded and state.queue == In and invariant)
    .then(runOne).expect(state.called == Nobody and state.queue == Empty and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:509-512
  run theRelayThrowsTest = begin(Throws, Completes, 1)
    .then(sinkAsks).then(3.reps(_ => runOne)).expect(state.queue == Out and invariant)
    .then(runOne).expect(state.called == SinkEnded and state.queue == Empty and invariant)

  // The failure of the relay takes the place of the one of the source.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:454-471
  run theRelayThrowsBeforeTheFailureTest = begin(Throws, Breaks, 2)
    .then(sinkAsks).then(4.reps(_ => runOne)).expect(state.called == SinkPushed and invariant)
    .then(sinkAsks).then(4.reps(_ => runOne)).expect(state.called == SinkEnded and state.queue == Empty and invariant)

  // fraktor-added: the negative control breaks the invariant.
  run mutantClosingEventGoesFirstTest = begin(PassesOn, Completes, 1)
    .then(sinkAsks).then(2.reps(_ => runOne)).then(mutantClosingEventGoesFirst)
    .then(runOne).expect(not(theEndOvertakesNoPush))

  // fraktor-added: the negative control breaks the invariant.
  run mutantClosingEventIsLostTest = begin(PassesOn, Completes, 1)
    .then(sinkAsks).then(2.reps(_ => runOne)).then(mutantClosingEventIsLost)
    .then(runOne).expect(not(noEndIsLost))

  // fraktor-added: the negative control breaks the invariant.
  run mutantThrownPushGoesBackTest = begin(Throws, Completes, 1)
    .then(sinkAsks).then(2.reps(_ => runOne)).then(mutantThrownPushGoesBack)
    .then(runOne).expect(not(aThrownPushLeavesNoEvent))

  // fraktor-added: the negative control breaks the invariant.
  run mutantHandledFailureSkipsTheQueueTest = begin(FailsItself, Completes, 1)
    .then(sinkAsks).then(2.reps(_ => runOne)).then(mutantHandledFailureSkipsTheQueue)
    .expect(not(aStageThatEndsItselfComesFirst)).then(runOne)
}
