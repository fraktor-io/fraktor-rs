// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What the sender and the two receivers of an `UnzipWith` see, whose function fails for some elements.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/UnzipWithApply.scala.template:52-101, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1227-1238, stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:925-978, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:454-484
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphUnzipWithSpec.scala:35-377
// Differences: none.
//
// Every step runs until the graph rests. The sender numbers its elements from 1, and each receiver sees the
// number of the element that its part came from.
module unzip_with_contract {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/UnzipWithApply.scala.template:58
  type Port = LeftOut | RightOut

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/UnzipWithApply.scala.template:87-94
  type Receiver = Receiving | Completed | SenderFailed | FunctionFailed | Left

  // Why the sender was cancelled: with the cause of one of the receivers, or by the failure of the function.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/UnzipWithApply.scala.template:89
  type Sender = Sending | Finished | Broke | CancelledByLeft | CancelledByRight | CancelledByFunction

  // fraktor-added: the receiver that left last.
  type Leaver = Nobody | LeftReceiver | RightReceiver

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/UnzipWithApply.scala.template:61-98
  type State = {
    // fraktor-added: what a replay compares. `reports` counts the errors that the interpreter logged for the stage.
    leftGot: int, rightGot: int, leftLast: int, rightLast: int, leftEnd: Receiver, rightEnd: Receiver,
    sender: Sender, asked: bool, reports: int,
    // The stage: whether an output has pulled since the last element.
    leftPulled: bool, rightPulled: bool,
    // fraktor-added: the elements that the sender gave, and the receiver that left last.
    given: int, leaver: Leaver,
  }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Begin
    | Ask({ port: Port })
    | Leave({ port: Port })
    | SenderGives({ faulty: bool })
    | SenderCompletes
    | SenderFails
    | Idle

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // The stage has no `preStart`, so it asks only after its outputs.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/UnzipWithApply.scala.template:62-66
  pure val initial: State = {
    leftGot: 0, rightGot: 0, leftLast: 0, rightLast: 0, leftEnd: Receiving, rightEnd: Receiving,
    sender: Sending, asked: false, reports: 0, leftPulled: false, rightPulled: false, given: 0,
    leaver: Nobody,
  }

  // fraktor-added: the receiver of an output.
  pure def receiverOf(s: State, port: Port): Receiver = match port {
    | LeftOut => s.leftEnd
    | RightOut => s.rightEnd
  }

  // fraktor-added: whether an output has pulled since the last element.
  pure def hasPulled(s: State, port: Port): bool = match port {
    | LeftOut => s.leftPulled
    | RightOut => s.rightPulled
  }

  // `pendingCount == 0`: no running output still owes a pull.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/UnzipWithApply.scala.template:81-93
  pure def nobodyOwesAPull(s: State): bool =
    (s.leftPulled or s.leftEnd != Receiving) and (s.rightPulled or s.rightEnd != Receiving)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/UnzipWithApply.scala.template:81-93
  pure def asking(s: State): State = { ...s, asked: s.sender == Sending and nobodyOwesAPull(s) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/UnzipWithApply.scala.template:82-83
  pure def pulled(s: State, port: Port): State = match port {
    | LeftOut => { ...s, leftPulled: true }
    | RightOut => { ...s, rightPulled: true }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/UnzipWithApply.scala.template:71-74
  pure def leftServed(s: State): State =
    if (s.leftEnd == Receiving) { ...s, leftGot: s.leftGot + 1, leftLast: s.given, leftPulled: false } else s

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/UnzipWithApply.scala.template:71-74
  pure def rightServed(s: State): State =
    if (s.rightEnd == Receiving) { ...s, rightGot: s.rightGot + 1, rightLast: s.given, rightPulled: false } else s

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:963-978
  pure def closed(receiver: Receiver, end: Receiver): Receiver = if (receiver == Receiving) end else receiver

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:963-978
  pure def ended(s: State, end: Receiver): State =
    { ...s, leftEnd: closed(s.leftEnd, end), rightEnd: closed(s.rightEnd, end), leftPulled: false, rightPulled: false }

  // The stage does not catch what the function throws: the interpreter reports it and fails the stage.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:454-484
  pure def functionFailed(s: State): State = {
    val failed = ended(s, FunctionFailed)
    { ...failed, sender: CancelledByFunction, reports: s.reports + 1 }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/UnzipWithApply.scala.template:88-94
  pure def left(s: State, port: Port): State = match port {
    | LeftOut => { ...s, leftEnd: Left, leftPulled: false, leaver: LeftReceiver }
    | RightOut => { ...s, rightEnd: Left, rightPulled: false, leaver: RightReceiver }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/UnzipWithApply.scala.template:89
  pure def cancelledBy(port: Port): Sender = match port {
    | LeftOut => CancelledByLeft
    | RightOut => CancelledByRight
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/UnzipWithApply.scala.template:81-85
  pure def afterAsk(s: State, port: Port): State = {
    val wanting = pulled(s, port)
    asking(wanting)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/UnzipWithApply.scala.template:69-77
  pure def afterElement(s: State, faulty: bool): State = {
    val taken = { ...s, given: s.given + 1 }
    val first = leftServed(taken)
    val both = rightServed(first)
    val settled = if (faulty) functionFailed(taken) else both
    asking(settled)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/UnzipWithApply.scala.template:87-94
  pure def afterLeaving(s: State, port: Port): State = {
    val fewer = left(s, port)
    val last = fewer.leftEnd != Receiving and fewer.rightEnd != Receiving
    val settled = if (last and s.sender == Sending) { ...fewer, sender: cancelledBy(port) } else fewer
    asking(settled)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2128
  pure def afterCompletion(s: State): State = {
    val settled = ended(s, Completed)
    { ...settled, sender: Finished, asked: false }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2134
  pure def afterFailure(s: State): State = {
    val settled = ended(s, SenderFailed)
    { ...settled, sender: Broke, asked: false }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/UnzipWithApply.scala.template:62-66
  action init: bool = all { state' = initial, lastAction' = Begin }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/UnzipWithApply.scala.template:81-85
  action ask(port: Port): bool = all {
    receiverOf(state, port) == Receiving, not(hasPulled(state, port)),
    state' = afterAsk(state, port), lastAction' = Ask({ port: port }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/UnzipWithApply.scala.template:87-94
  action leave(port: Port): bool = all {
    receiverOf(state, port) == Receiving,
    state' = afterLeaving(state, port), lastAction' = Leave({ port: port }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/UnzipWithApply.scala.template:69-77
  action senderGives(faulty: bool): bool = all {
    state.asked,
    state' = afterElement(state, faulty), lastAction' = SenderGives({ faulty: faulty }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2128
  action senderCompletes: bool = all {
    state.sender == Sending,
    state' = afterCompletion(state), lastAction' = SenderCompletes,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2134
  action senderFails: bool = all {
    state.sender == Sending,
    state' = afterFailure(state), lastAction' = SenderFails,
  }

  // fraktor-added: one of the receivers acts.
  action receiverActs: bool = {
    nondet port = Set(LeftOut, RightOut).oneOf()
    any { ask(port), leave(port) }
  }

  // fraktor-added: the sender gives an element.
  action senderGivesAny: bool = {
    nondet faulty = Set(true, false).oneOf()
    senderGives(faulty)
  }

  // fraktor-added: terminal stutter once the stream is over, so that Apalache reports no deadlock there.
  action idle: bool = all { state.sender != Sending, state' = state, lastAction' = Idle }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { receiverActs, senderGivesAny, senderCompletes, senderFails, idle }

  // An element goes to every running output, so the receivers never see different ones.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/UnzipWithApply.scala.template:69-77
  val everyRunningOutputGetsTheElement: bool = and {
    state.leftGot == state.leftLast,
    state.rightGot == state.rightLast,
    state.leftEnd.in(Set(Receiving, Completed, SenderFailed)) implies state.leftGot == state.given,
    state.rightEnd.in(Set(Receiving, Completed, SenderFailed)) implies state.rightGot == state.given,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/UnzipWithApply.scala.template:81-93
  val asksOnceEveryRunningOutputPulled: bool =
    state.asked == and {
      state.sender == Sending,
      state.leftEnd == Receiving implies state.leftPulled,
      state.rightEnd == Receiving implies state.rightPulled,
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/UnzipWithApply.scala.template:87-94
  val runsWhileAnOutputRuns: bool =
    (state.sender == Sending) == (state.leftEnd == Receiving or state.rightEnd == Receiving)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphUnzipWithSpec.scala:210-242
  val theLastCauseGoesUpstream: bool = and {
    state.sender == CancelledByLeft implies state.leaver == LeftReceiver,
    state.sender == CancelledByRight implies state.leaver == RightReceiver,
    (state.leftEnd == Left and state.rightEnd == Left) ==
      state.sender.in(Set(CancelledByLeft, CancelledByRight)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphUnzipWithSpec.scala:194-207
  val aFailedFunctionIsReportedOnce: bool = and {
    state.reports == (if (state.sender == CancelledByFunction) 1 else 0),
    state.leftEnd == FunctionFailed implies state.sender == CancelledByFunction,
    state.rightEnd == FunctionFailed implies state.sender == CancelledByFunction,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphUnzipWithSpec.scala:93-111
  val theEndOfTheSenderReachesTheOutputs: bool = and {
    state.sender == Finished implies
      Set(state.leftEnd, state.rightEnd).subseteq(Set(Completed, Left)),
    state.sender == Broke implies
      Set(state.leftEnd, state.rightEnd).subseteq(Set(SenderFailed, Left)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/UnzipWithApply.scala.template:61-98
  val invariant: bool = and {
    everyRunningOutputGetsTheElement,
    asksOnceEveryRunningOutputPulled,
    runsWhileAnOutputRuns,
    theLastCauseGoesUpstream,
    aFailedFunctionIsReportedOnce,
    theEndOfTheSenderReachesTheOutputs,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphUnzipWithSpec.scala:93-101
  run anEmptySenderCompletesTest = init
    .then(ask(LeftOut)).then(senderCompletes)
    .expect(state.leftEnd == Completed and state.rightEnd == Completed and invariant)
    .then(idle)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphUnzipWithSpec.scala:103-111
  run aFailedSenderFailsBothTest = init
    .then(ask(LeftOut)).then(ask(RightOut)).then(senderFails)
    .expect(state.leftEnd == SenderFailed and state.rightEnd == SenderFailed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphUnzipWithSpec.scala:113-160
  run happyCaseTest = init
    .then(ask(LeftOut)).expect(not(state.asked) and invariant)
    .then(ask(RightOut)).expect(state.asked and invariant)
    .then(senderGives(false)).expect(state.leftLast == 1 and state.rightLast == 1 and not(state.asked) and invariant)
    .then(ask(RightOut)).expect(not(state.asked) and invariant)
    .then(ask(LeftOut)).then(senderGives(false)).expect(state.leftLast == 2 and state.rightLast == 2 and invariant)
    .then(senderCompletes).expect(state.leftEnd == Completed and state.rightEnd == Completed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphUnzipWithSpec.scala:162-208
  run sadCaseTest = init
    .then(ask(LeftOut)).then(ask(RightOut)).then(senderGives(false))
    .then(ask(LeftOut)).then(ask(RightOut)).then(senderGives(true))
    .expect(state.leftEnd == FunctionFailed and state.rightEnd == FunctionFailed and state.reports == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphUnzipWithSpec.scala:210-242
  run theLastCauseGoesUpstreamTest = init
    .then(leave(LeftOut)).expect(state.sender == Sending and not(state.asked) and invariant)
    .then(leave(RightOut)).expect(state.sender == CancelledByRight and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphUnzipWithSpec.scala:210-242
  run theCauseOfTheLeftOutputCanBeTheLastTest = init
    .then(ask(LeftOut)).then(leave(RightOut)).expect(state.asked and invariant)
    .then(leave(LeftOut)).expect(state.sender == CancelledByLeft and invariant)

  // The output that leaves owes the only missing pull.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/UnzipWithApply.scala.template:91-92
  run anOutputThatLeftOwesNoPullTest = init
    .then(ask(RightOut)).then(leave(LeftOut)).expect(state.asked and invariant)

  // The element after such a pull reaches the other output alone.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/UnzipWithApply.scala.template:91-92
  run leavingReleasesTheOtherOutputTest = init
    .then(ask(RightOut)).then(leave(LeftOut)).expect(state.asked and invariant)
    .then(senderGives(false)).expect(state.rightGot == 1 and state.leftGot == 0 and not(state.asked) and invariant)
    .then(ask(RightOut)).expect(state.asked and invariant)
    .then(senderGives(false)).expect(state.rightLast == 2 and state.leftGot == 0 and invariant)

  // The output that leaves has pulled, so the other one still owes its pull.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/UnzipWithApply.scala.template:91-92
  run leavingAfterAPullAsksForNothingTest = init
    .then(ask(LeftOut)).then(leave(LeftOut)).expect(not(state.asked) and invariant)
    .then(ask(RightOut)).expect(state.asked and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/UnzipWithApply.scala.template:92
  run leavingAfterTheStagePulledAsksOnceTest = init
    .then(ask(LeftOut)).then(ask(RightOut)).then(leave(LeftOut)).expect(state.asked and invariant)
    .then(senderGives(true)).expect(state.leftEnd == Left and state.rightEnd == FunctionFailed and invariant)
}
