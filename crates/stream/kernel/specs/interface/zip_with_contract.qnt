// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What the two senders and the receiver of a `ZipWith` see, whose function fails for some pairs.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/ZipWithApply.scala.template:38-109, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1147-1164, stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:925-978
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphZipWithSpec.scala:22-226, stream-testkit/src/test/scala/org/apache/pekko/stream/testkit/BaseTwoStreamsSetup.scala:24-104
// Differences: none.
//
// Every step runs until the graph rests. A sender numbers its elements from 1, and the receiver sees the
// two numbers that the function got. An element that waits is still at its input.
module zip_with_contract {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/ZipWithApply.scala.template:43
  type Port = LeftIn | RightIn

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/Supervision.scala:29-52
  type Directive = Stop | Resume | Restart

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/ZipWithApply.scala.template:85-94
  type Input = Empty | Sound | Faulty

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/ZipWithApply.scala.template:91-94
  type Sender = Sending | Finished | Broke | Cancelled

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/ZipWithApply.scala.template:58-60
  type Receiver = Receiving | Completed | SenderFailed | FunctionFailed | Left

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/ZipWithApply.scala.template:46-105
  type State = {
    // fraktor-added: what a replay compares.
    got: int, lastLeft: int, lastRight: int, end: Receiver,
    leftSender: Sender, rightSender: Sender, leftAsked: bool, rightAsked: bool,
    // The stage: what its decider says, the demand of the receiver, the elements at the inputs, and
    // `willShutDown`.
    directive: Directive, demand: bool, left: Input, right: Input, willShutDown: bool,
    // fraktor-added: the demands so far, the pairs without a result, and the elements that each sender gave.
    asks: int, dropped: int, leftGiven: int, rightGiven: int,
  }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Begin({ directive: Directive })
    | Ask
    | Leave
    | SenderGives({ port: Port, faulty: bool })
    | SenderCompletes({ port: Port })
    | SenderFails({ port: Port })
    | Idle

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/ZipWithApply.scala.template:47-50
  pure def initial(directive: Directive): State = {
    got: 0, lastLeft: 0, lastRight: 0, end: Receiving,
    leftSender: Sending, rightSender: Sending, leftAsked: true, rightAsked: true,
    directive: directive, demand: false, left: Empty, right: Empty, willShutDown: false,
    asks: 0, dropped: 0, leftGiven: 0, rightGiven: 0,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/ZipWithApply.scala.template:78-81
  pure def asking(s: State): State = {
    ...s,
    leftAsked: s.leftSender == Sending and s.left == Empty,
    rightAsked: s.rightSender == Sending and s.right == Empty,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:963-978
  pure def dismissed(sender: Sender): Sender = if (sender == Sending) Cancelled else sender

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:963-978
  pure def ended(s: State, end: Receiver): State = {
    ...s, end: end, demand: false, left: Empty, right: Empty,
    leftSender: dismissed(s.leftSender), rightSender: dismissed(s.rightSender),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/ZipWithApply.scala.template:55
  pure def taken(s: State): State = { ...s, left: Empty, right: Empty }

  // Without `willShutDown` the completion would take one more pull.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/ZipWithApply.scala.template:71-75
  pure def goesOn(s: State): State = if (s.willShutDown) ended(s, Completed) else s

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/ZipWithApply.scala.template:55
  pure def emitted(s: State): State =
    { ...taken(s), demand: false, got: s.got + 1, lastLeft: s.leftGiven, lastRight: s.rightGiven }

  // The demand stays: `pending += shape.inlets.size` stands for the pull that got no element.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/ZipWithApply.scala.template:61-67
  pure def pairDropped(s: State): State = { ...taken(s), dropped: s.dropped + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/ZipWithApply.scala.template:53-76
  pure def pushAll(s: State): State =
    if (s.left == Sound and s.right == Sound) goesOn(emitted(s))
    else if (s.directive == Stop) ended(s, FunctionFailed)
    else goesOn(pairDropped(s))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/ZipWithApply.scala.template:87-88
  pure def pushed(s: State): State =
    if (s.demand and s.left != Empty and s.right != Empty) pushAll(s) else s

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/ZipWithApply.scala.template:92-93
  pure def inputFinished(s: State, input: Input): State =
    if (input == Empty) ended(s, Completed) else { ...s, willShutDown: true }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/ZipWithApply.scala.template:84-89
  pure def arrived(s: State, port: Port, input: Input): State = match port {
    | LeftIn => { ...s, left: input, leftGiven: s.leftGiven + 1 }
    | RightIn => { ...s, right: input, rightGiven: s.rightGiven + 1 }
  }

  // fraktor-added: the sender of an input has ended.
  pure def withSender(s: State, port: Port, sender: Sender): State = match port {
    | LeftIn => { ...s, leftSender: sender }
    | RightIn => { ...s, rightSender: sender }
  }

  // fraktor-added: the sender of an input.
  pure def senderOf(s: State, port: Port): Sender = match port {
    | LeftIn => s.leftSender
    | RightIn => s.rightSender
  }

  // fraktor-added: what waits at an input.
  pure def inputOf(s: State, port: Port): Input = match port {
    | LeftIn => s.left
    | RightIn => s.right
  }

  // The steps name every state in between: Apalache copies an argument to each place that reads it, but
  // evaluates a `val` once.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/ZipWithApply.scala.template:100-103
  pure def afterAsk(s: State): State = {
    val pulled = { ...s, demand: true, asks: s.asks + 1 }
    val settled = pushed(pulled)
    asking(settled)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/ZipWithApply.scala.template:84-89
  pure def afterElement(s: State, port: Port, faulty: bool): State = {
    val waiting = arrived(s, port, if (faulty) Faulty else Sound)
    val settled = pushed(waiting)
    asking(settled)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/ZipWithApply.scala.template:91-94
  pure def afterCompletion(s: State, port: Port): State = {
    val finished = withSender(s, port, Finished)
    val settled = inputFinished(finished, inputOf(s, port))
    asking(settled)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2134
  pure def afterFailure(s: State, port: Port): State = {
    val broken = withSender(s, port, Broke)
    val settled = ended(broken, SenderFailed)
    asking(settled)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2154-2157
  pure def afterLeaving(s: State): State = {
    val settled = ended(s, Left)
    asking(settled)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/ZipWithApply.scala.template:47
  action begin(directive: Directive): bool = all {
    state' = initial(directive), lastAction' = Begin({ directive: directive }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/ZipWithApply.scala.template:47
  action init: bool = {
    nondet directive = Set(Stop, Resume, Restart).oneOf()
    begin(directive)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/ZipWithApply.scala.template:100-103
  action ask: bool = all {
    state.end == Receiving, not(state.demand),
    state' = afterAsk(state), lastAction' = Ask,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2154-2157
  action leave: bool = all {
    state.end == Receiving,
    state' = afterLeaving(state), lastAction' = Leave,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/ZipWithApply.scala.template:84-89
  action senderGives(port: Port, faulty: bool): bool = all {
    senderOf(state, port) == Sending, inputOf(state, port) == Empty,
    state' = afterElement(state, port, faulty), lastAction' = SenderGives({ port: port, faulty: faulty }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/ZipWithApply.scala.template:91-94
  action senderCompletes(port: Port): bool = all {
    senderOf(state, port) == Sending,
    state' = afterCompletion(state, port), lastAction' = SenderCompletes({ port: port }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2134
  action senderFails(port: Port): bool = all {
    senderOf(state, port) == Sending,
    state' = afterFailure(state, port), lastAction' = SenderFails({ port: port }),
  }

  // fraktor-added: one of the senders acts.
  action senderActs: bool = {
    nondet port = Set(LeftIn, RightIn).oneOf()
    nondet faulty = Set(true, false).oneOf()
    any { senderGives(port, faulty), senderCompletes(port), senderFails(port) }
  }

  // fraktor-added: terminal stutter once the stream is over, so that Apalache reports no deadlock there.
  action idle: bool = all { state.end != Receiving, state' = state, lastAction' = Idle }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { ask, leave, senderActs, idle }

  // The n-th element of one sender meets the n-th of the other, whatever pairs were dropped.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/ZipWithApply.scala.template:53-76
  val pairsStayAligned: bool = and {
    state.lastLeft == state.lastRight,
    state.lastLeft <= state.got + state.dropped,
    state.end == Receiving implies
      state.leftGiven == state.got + state.dropped + (if (state.left == Empty) 0 else 1),
    state.end == Receiving implies
      state.rightGiven == state.got + state.dropped + (if (state.right == Empty) 0 else 1),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/ZipWithApply.scala.template:99-104
  val aFullPairIsServedAtOnce: bool = state.demand implies (state.left == Empty or state.right == Empty)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/ZipWithApply.scala.template:61-67
  val everyDemandGetsOneElement: bool =
    state.end == Receiving implies state.asks == state.got + (if (state.demand) 1 else 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/ZipWithApply.scala.template:73-81
  val aWaitingInputIsNotAsked: bool = and {
    state.leftAsked == (state.leftSender == Sending and state.left == Empty),
    state.rightAsked == (state.rightSender == Sending and state.right == Empty),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/ZipWithApply.scala.template:71-75
  val completesWithAnExhaustedInput: bool =
    state.end == Receiving implies and {
      not(state.leftSender == Finished and state.left == Empty),
      not(state.rightSender == Finished and state.right == Empty),
      state.willShutDown == (state.leftSender == Finished or state.rightSender == Finished),
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/ZipWithApply.scala.template:91-94
  val completesBehindItsPairs: bool =
    state.end == Completed implies or {
      state.leftSender == Finished and state.leftGiven == state.got + state.dropped,
      state.rightSender == Finished and state.rightGiven == state.got + state.dropped,
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/ZipWithApply.scala.template:56-70
  val theDeciderIsObeyed: bool = and {
    state.end == FunctionFailed implies state.directive == Stop,
    state.dropped > 0 implies state.directive != Stop,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphZipWithSpec.scala:113-127
  val aFailureEndsTheStream: bool =
    (state.leftSender == Broke or state.rightSender == Broke) == (state.end == SenderFailed)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:963-978
  val anEndedStageHasNoSender: bool =
    state.end != Receiving implies (state.leftSender != Sending and state.rightSender != Sending)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/ZipWithApply.scala.template:46-105
  val invariant: bool = and {
    pairsStayAligned,
    aFullPairIsServedAtOnce,
    everyDemandGetsOneElement,
    aWaitingInputIsNotAsked,
    completesWithAnExhaustedInput,
    completesBehindItsPairs,
    theDeciderIsObeyed,
    aFailureEndsTheStream,
    anEndedStageHasNoSender,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphZipWithSpec.scala:36-63
  run happyCaseTest = begin(Stop)
    .then(ask).then(senderGives(LeftIn, false)).expect(state.got == 0 and state.rightAsked and invariant)
    .then(senderGives(RightIn, false)).expect(state.lastLeft == 1 and state.lastRight == 1 and invariant)
    .then(senderGives(RightIn, false)).then(senderGives(LeftIn, false))
    .expect(state.got == 1 and not(state.leftAsked) and not(state.rightAsked) and invariant)
    .then(ask).expect(state.lastLeft == 2 and state.lastRight == 2 and state.leftAsked and invariant)
    .then(senderCompletes(LeftIn)).expect(state.end == Completed and state.rightSender == Cancelled and invariant)
    .then(idle)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphZipWithSpec.scala:65-93
  run sadCaseTest = begin(Stop)
    .then(ask).then(senderGives(LeftIn, false)).then(senderGives(RightIn, false))
    .then(ask).then(senderGives(LeftIn, false)).then(senderGives(RightIn, true))
    .expect(state.end == FunctionFailed and state.got == 1 and state.leftSender == Cancelled and invariant)

  // The elements wait for the demand here, and the demand for the elements above.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/ZipWithApply.scala.template:99-104
  run aPullServesAWaitingPairTest = begin(Stop)
    .then(senderGives(LeftIn, false)).then(senderGives(RightIn, false)).expect(state.got == 0 and invariant)
    .then(ask).expect(state.got == 1 and state.leftAsked and state.rightAsked and invariant)

  // The function fails in `onPull` here and in `onPush` above.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/ZipWithApply.scala.template:100-103
  run aPullCanFailTheStageTest = begin(Stop)
    .then(senderGives(LeftIn, true)).then(senderGives(RightIn, false)).expect(state.end == Receiving and invariant)
    .then(ask).expect(state.end == FunctionFailed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/ZipWithApply.scala.template:61-67
  run resumeDropsThePairTest = begin(Resume)
    .then(ask).then(senderGives(LeftIn, true)).then(senderGives(RightIn, false))
    .expect(state.got == 0 and state.demand and state.leftAsked and state.rightAsked and invariant)
    .then(senderGives(LeftIn, false)).then(senderGives(RightIn, false))
    .expect(state.got == 1 and state.lastLeft == 2 and state.lastRight == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/ZipWithApply.scala.template:61-67
  run restartDropsThePairTest = begin(Restart)
    .then(senderGives(RightIn, true)).then(senderGives(LeftIn, false)).then(ask)
    .expect(state.end == Receiving and state.demand and state.leftAsked and invariant)
    .then(senderGives(RightIn, false)).then(senderGives(LeftIn, false))
    .expect(state.got == 1 and state.lastRight == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/ZipWithApply.scala.template:62
  run aDroppedLastPairCompletesTest = begin(Restart)
    .then(senderGives(LeftIn, true)).then(senderCompletes(LeftIn)).then(senderGives(RightIn, false))
    .expect(state.end == Receiving and state.willShutDown and invariant)
    .then(ask).expect(state.end == Completed and state.got == 0 and state.rightSender == Cancelled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphZipWithSpec.scala:97-103
  run anEmptyLeftInputCompletesTest = begin(Stop)
    .then(senderGives(RightIn, false)).then(senderCompletes(LeftIn))
    .expect(state.end == Completed and state.got == 0 and state.rightSender == Cancelled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphZipWithSpec.scala:97-103
  run anEmptyRightInputCompletesTest = begin(Stop)
    .then(senderGives(LeftIn, false)).then(ask).then(senderCompletes(RightIn))
    .expect(state.end == Completed and state.got == 0 and state.leftSender == Cancelled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/ZipWithApply.scala.template:91-94
  run aWaitingElementOutlivesItsSenderTest = begin(Stop)
    .then(senderGives(LeftIn, false)).then(senderCompletes(LeftIn))
    .expect(state.end == Receiving and state.willShutDown and state.rightAsked and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/ZipWithApply.scala.template:91-94
  run theLastPairGoesOutBeforeTheEndTest = begin(Stop)
    .then(senderGives(LeftIn, false)).then(senderCompletes(LeftIn))
    .expect(state.end == Receiving and state.rightAsked and invariant)
    .then(senderGives(RightIn, false)).then(ask)
    .expect(state.got == 1 and state.end == Completed and state.rightSender == Cancelled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphZipWithSpec.scala:113-119
  run aFailedLeftInputTest = begin(Resume)
    .then(senderGives(RightIn, false)).then(senderFails(LeftIn))
    .expect(state.end == SenderFailed and state.rightSender == Cancelled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphZipWithSpec.scala:121-127
  run aFailedRightInputTest = begin(Stop)
    .then(senderGives(LeftIn, false)).then(ask).then(senderFails(RightIn))
    .expect(state.end == SenderFailed and state.leftSender == Cancelled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1147-1164
  run leavingCancelsTheInputsTest = begin(Stop)
    .then(senderGives(LeftIn, false)).then(leave)
    .expect(state.end == Left and state.leftSender == Cancelled and state.rightSender == Cancelled and invariant)
}
