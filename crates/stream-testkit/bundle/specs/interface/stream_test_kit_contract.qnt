// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What a caller of `StreamTestKit.assertAllStagesStopped` sees (#3886).
//
// The call stops every stream that the materializer runs already, runs the block, and waits until the supervisor of
// the materializer has no child any more. Only streams with an actor count. The materializer is not shut down, so it
// runs new streams in the block and after the call.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/scaladsl/StreamTestKit.scala:38-96, stream/src/main/scala/org/apache/pekko/stream/impl/ActorMaterializerImpl.scala:231-260, stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:954-960, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:1003-1009, testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:329-358, testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:467-473
// spec: stream-testkit/src/test/scala/org/apache/pekko/stream/testkit/StreamSpec.scala:46-73
// Differences: none.
//
// The model leaves out the time between the request to stop a stream and its end, and what a materializer without a
// supervisor runs.
module stream_test_kit_contract {
  // fraktor-added: bound of the streams with an actor that run at the same time.
  pure val MAX_HOSTED = 2

  // fraktor-added: bound of the direct connections of one run.
  pure val MAX_DIRECT = 1

  // The materializer of the call: a `PhasedFusingActorMaterializer`, which has a supervisor, or any other one.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/scaladsl/StreamTestKit.scala:56-64
  type Host = Supervised | Unsupervised

  // How a stream runs: in an actor below the supervisor, or as a publisher that is subscribed to directly. The actor
  // that starts for the empty island of a direct connection stops at once, so the model leaves it out.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorMaterializerImpl.scala:239-241
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:954-960
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:1003-1009
  type Wiring = Hosted | Direct

  // The call: `Block` runs the block, `Waiting` asks for the children, and `Returned` gives the result of the block.
  // `LeftOver` fails with a message that names so many children. `NotStopped` and `NotChecked` fail because the
  // supervisor has not answered, before the block runs and after it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/scaladsl/StreamTestKit.scala:56-64
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/scaladsl/StreamTestKit.scala:67-96
  type Call = NotCalled | Block | Waiting | Returned | LeftOver(int) | NotStopped | NotChecked

  // fraktor-added: one record for what a caller can see, with the numbers of the streams that run.
  type State = {
    host: Host,
    call: Call,
    hosted: int,
    direct: int,
    isShutDown: bool,
  }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Init({ host: Host })
    | Start({ wiring: Wiring })
    | Finish
    | ShutDown
    | Begin
    | EndBlock
    | TimeOut

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // fraktor-added: nobody has called the assertion, and no stream runs.
  pure def before(host: Host): State =
    { host: host, call: NotCalled, hosted: 0, direct: 0, isShutDown: false }

  // A direct connection keeps no actor, so `StopChildren` passes over it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/scaladsl/StreamTestKit.scala:67-71
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorMaterializerImpl.scala:252-254
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:467-473
  pure def begun(s: State): State =
    if (s.isShutDown) { ...s, call: NotStopped }
    else { ...s, call: Block, hosted: 0 }

  // The call returns as soon as the supervisor answers that it has no child.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/scaladsl/StreamTestKit.scala:83-88
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorMaterializerImpl.scala:242-243
  pure def asked(s: State): State =
    { ...s, call: if (s.hosted == 0 and not(s.isShutDown)) Returned else Waiting }

  // The last failed assertion is the one that the caller gets.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/scaladsl/StreamTestKit.scala:87
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:329-358
  pure def timedOut(s: State): State =
    { ...s, call: if (s.isShutDown) NotChecked else LeftOver(s.hosted) }

  // fraktor-added: whether the thread of the caller is in the call.
  pure def isRunning(call: Call): bool = Set(Block, Waiting).contains(call)

  // fraktor-added: the start of a named run.
  action initWith(host: Host): bool = all { state' = before(host), lastAction' = Init({ host: host }) }

  // fraktor-added: every materializer.
  action init: bool = {
    nondet host = Set(Supervised, Unsupervised).oneOf()
    initWith(host)
  }

  // Somebody runs a stream, outside of the call or in the block.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorMaterializerImpl.scala:239-241
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:954-960
  action start(wiring: Wiring): bool = all {
    state.host == Supervised,
    not(state.isShutDown),
    state.call != Waiting,
    match wiring {
      | Hosted => all { state.hosted < MAX_HOSTED, state' = { ...state, hosted: state.hosted + 1 } }
      | Direct => all { state.direct < MAX_DIRECT, state' = { ...state, direct: state.direct + 1 } }
    },
    lastAction' = Start({ wiring: wiring }),
  }

  // A stream with an actor completes, and its actor stops.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorMaterializerImpl.scala:242-243
  action finish: bool = all {
    state.hosted > 0,
    val left = { ...state, hosted: state.hosted - 1 }
    state' = if (state.call == Waiting) asked(left) else left,
    lastAction' = Finish,
  }

  // The materializer is shut down outside of the call or in the block. Its supervisor stops with all children.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:447-448
  action shutDown: bool = all {
    state.host == Supervised,
    not(state.isShutDown),
    state.direct == 0,
    state.call != Waiting,
    state' = { ...state, hosted: 0, isShutDown: true },
    lastAction' = ShutDown,
  }

  // fraktor-added: somebody calls the assertion, and `seen` is what there is when the block runs.
  action beginsAs(seen: State): bool = all {
    not(isRunning(state.call)),
    state' = seen,
    lastAction' = Begin,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/scaladsl/StreamTestKit.scala:56-64
  action begin: bool = beginsAs(begun(state))

  // fraktor-added: the block returns, and `seen` is what there is after the first question.
  action endsBlockAs(seen: State): bool = all {
    state.call == Block,
    state' = seen,
    lastAction' = EndBlock,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/scaladsl/StreamTestKit.scala:60-62
  action endBlock: bool = endsBlockAs(asked(state))

  // fraktor-added: the time for the check runs out, and `seen` is what the caller gets.
  action timesOutAs(seen: State): bool = all {
    state.call == Waiting,
    state' = seen,
    lastAction' = TimeOut,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/scaladsl/StreamTestKit.scala:83-95
  action timeOut: bool = timesOutAs(timedOut(state))

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet wiring = Set(Hosted, Direct).oneOf()
    any { start(wiring), finish, shutDown, begin, endBlock, timeOut }
  }

  // fraktor-added: negative control, the streams that ran before the block run on in it (#3886).
  action mutantOmitsTheStop: bool = beginsAs({ ...begun(state), hosted: state.hosted })

  // fraktor-added: negative control, the call shuts the materializer down to stop its streams.
  action mutantShutsDown: bool = beginsAs({ ...begun(state), isShutDown: true })

  // fraktor-added: negative control, the block runs although nobody has stopped the streams.
  action mutantIgnoresTheMissingAnswer: bool = beginsAs({ ...state, call: Block })

  // fraktor-added: negative control, a materializer without a supervisor fails the call.
  action mutantNeedsASupervisor: bool = beginsAs({ ...state, call: NotStopped })

  // fraktor-added: negative control, the call returns without a look at the children.
  action mutantOmitsTheCheck: bool = endsBlockAs({ ...state, call: Returned })

  // fraktor-added: negative control, the call stops the streams of the block in place of the check.
  action mutantStopsAfterTheBlock: bool = endsBlockAs({ ...state, call: Returned, hosted: 0 })

  // fraktor-added: negative control, the call waits for a direct connection (#3886).
  action mutantCountsDirect: bool = endsBlockAs({ ...state, call: Waiting })

  // fraktor-added: negative control, a supervisor that has stopped counts as one without children (#3886).
  action mutantPassesAfterShutDown: bool = endsBlockAs({ ...state, call: Returned })

  // fraktor-added: negative control, the call returns after the timeout although a child is left.
  action mutantForgivesTheLeftOver: bool = timesOutAs({ ...state, call: Returned })

  // No stream that has an actor gets from outside into the block, and the materializer still runs new ones.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/scaladsl/StreamTestKit.scala:59-60
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorMaterializerImpl.scala:252-254
  val theBlockStartsClean: bool =
    lastAction == Begin and state.call == Block implies state.hosted == 0 and not(state.isShutDown)

  // Whoever gets the result of the block has no stream of it left.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/scaladsl/StreamTestKit.scala:83-88
  val aReturnLeavesNoStream: bool =
    Set(EndBlock, TimeOut).contains(lastAction) and state.call == Returned
      implies state.hosted == 0 and not(state.isShutDown)

  // The check waits for the children of the supervisor and for nothing else.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/scaladsl/StreamTestKit.scala:83-88
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:954-960
  val theCheckWaitsForChildrenAlone: bool = state.call == Waiting implies state.hosted > 0 or state.isShutDown

  // The timeout always fails the call, and the message names every child that is left.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/scaladsl/StreamTestKit.scala:87
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/scaladsl/StreamTestKit.scala:89-94
  val theTimeoutFails: bool = lastAction == TimeOut implies match state.call {
    | LeftOver(children) => children > 0 and children == state.hosted
    | NotChecked => state.isShutDown
    | _ => false
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/scaladsl/StreamTestKit.scala:63
  val withoutASupervisorNothingFails: bool =
    state.host == Unsupervised implies Set(NotCalled, Block, Returned).contains(state.call)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/scaladsl/StreamTestKit.scala:38-96
  val invariant: bool = and {
    theBlockStartsClean,
    aReturnLeavesNoStream,
    theCheckWaitsForChildrenAlone,
    theTimeoutFails,
    withoutASupervisorNothingFails,
    state.hosted >= 0,
    state.hosted <= MAX_HOSTED,
    state.direct <= MAX_DIRECT,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/scaladsl/StreamTestKit.scala:56-62
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/test/scala/org/apache/pekko/stream/testkit/StreamSpec.scala:60-69
  run stopsTheStreamsThatRanBeforeTest = initWith(Supervised)
    .then(start(Hosted)).then(start(Hosted)).expect(state.hosted == 2 and invariant)
    .then(begin).expect(state.call == Block and state.hosted == 0 and invariant)
    .then(start(Hosted)).expect(state.hosted == 1 and invariant)
    .then(finish)
    .then(endBlock).expect(state.call == Returned and not(state.isShutDown) and invariant)
    .then(start(Hosted)).expect(state.hosted == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/scaladsl/StreamTestKit.scala:83-88
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:329-358
  run waitsForTheStreamsOfTheBlockTest = initWith(Supervised)
    .then(begin).then(start(Hosted)).then(start(Hosted))
    .then(endBlock).expect(state.call == Waiting and invariant)
    .then(finish).expect(state.call == Waiting and invariant)
    .then(finish).expect(state.call == Returned and invariant)

  // The next call stops what the last one has found.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/scaladsl/StreamTestKit.scala:83-95
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/scaladsl/StreamTestKit.scala:67-71
  run namesTheStreamsThatAreLeftTest = initWith(Supervised)
    .then(begin).then(start(Hosted)).then(start(Hosted)).then(endBlock)
    .then(timeOut).expect(state.call == LeftOver(2) and state.hosted == 2 and invariant)
    .then(begin).expect(state.hosted == 0 and invariant)
    .then(endBlock).expect(state.call == Returned and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:954-960
  run passesOverADirectConnectionTest = initWith(Supervised)
    .then(start(Direct))
    .then(begin).expect(state.direct == 1 and invariant)
    .then(endBlock).expect(state.call == Returned and state.direct == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:467-473
  run failsWithoutAnAnswerTest = initWith(Supervised)
    .then(begin).then(start(Hosted))
    .then(shutDown).expect(state.hosted == 0 and invariant)
    .then(endBlock).expect(state.call == Waiting and invariant)
    .then(timeOut).expect(state.call == NotChecked and invariant)
    .then(begin).expect(state.call == NotStopped and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/scaladsl/StreamTestKit.scala:63
  run onlyRunsTheBlockWithoutASupervisorTest = initWith(Unsupervised)
    .then(begin).expect(state.call == Block and invariant)
    .then(endBlock).expect(state.call == Returned and invariant)

  // fraktor-added: the negative control breaks the invariant.
  run mutantOmitsTheStopTest = initWith(Supervised)
    .then(start(Hosted)).then(mutantOmitsTheStop).expect(not(theBlockStartsClean))

  // fraktor-added: the negative control breaks the invariant.
  run mutantShutsDownTest = initWith(Supervised)
    .then(start(Hosted)).then(mutantShutsDown).expect(not(theBlockStartsClean))

  // fraktor-added: the negative control breaks the invariant.
  run mutantIgnoresTheMissingAnswerTest = initWith(Supervised)
    .then(shutDown).then(mutantIgnoresTheMissingAnswer).expect(not(theBlockStartsClean))

  // fraktor-added: the negative control breaks the invariant.
  run mutantNeedsASupervisorTest = initWith(Unsupervised)
    .then(mutantNeedsASupervisor).expect(not(withoutASupervisorNothingFails))

  // fraktor-added: the negative control breaks the invariant.
  run mutantOmitsTheCheckTest = initWith(Supervised)
    .then(begin).then(start(Hosted)).then(mutantOmitsTheCheck).expect(not(aReturnLeavesNoStream))

  // fraktor-added: the model cannot tell this stop from a stream that has completed, so only the replay sees the
  // negative control.
  run mutantStopsAfterTheBlockTest = initWith(Supervised)
    .then(begin).then(start(Hosted)).then(mutantStopsAfterTheBlock).expect(state.call == Returned and invariant)

  // fraktor-added: the negative control breaks the invariant.
  run mutantCountsDirectTest = initWith(Supervised)
    .then(begin).then(start(Direct)).then(mutantCountsDirect).expect(not(theCheckWaitsForChildrenAlone))

  // fraktor-added: the negative control breaks the invariant.
  run mutantPassesAfterShutDownTest = initWith(Supervised)
    .then(begin).then(shutDown).then(mutantPassesAfterShutDown).expect(not(aReturnLeavesNoStream))

  // fraktor-added: the negative control breaks the invariant.
  run mutantForgivesTheLeftOverTest = initWith(Supervised)
    .then(begin).then(start(Hosted)).then(endBlock)
    .then(mutantForgivesTheLeftOver).expect(not(aReturnLeavesNoStream))
}
