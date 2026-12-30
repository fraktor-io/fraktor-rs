// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What the sender and the receiver around `Flow.statefulMapConcat` see. The accumulator of the model counts the
// elements that it was called with, also the one that it then fails for. Each output names that count, so an output
// tells whether the accumulator is still the same one. Behind the end of the upstream the accumulator can add its
// last elements.
//
// Two results may look odd and are the ones of Pekko. A resume keeps the iterator that has failed: if that
// iterator has more elements, the end of the upstream waits for a demand that the receiver has already made
// (`onUpstreamFinish` with `hasNext`). A failure behind the end of the upstream asks for the last elements at once,
// and drops what the iterator still has.
//
// The last elements can fail as well. `LastThrows` and `LastThrowsOnce` fail the call that asks for them, `LastBreaks`
// fails their iterator behind the first one. That first one is out by then, so the failure waits for a demand that
// `EmittingIterator` serves outside the supervision.
//
// Apalache copies an argument to every place that uses it. So the rules bind a state to a name before they use it
// twice, and a step before the end of the upstream has rules of its own, which never ask for the last elements.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2541-2625, stream/src/main/scala/org/apache/pekko/stream/scaladsl/StatefulMapConcatAccumulator.scala:30-52, stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1192-1204, stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1354-1363
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowStatefulMapConcatSpec.scala:34-131
// Differences: none.
module stateful_map_concat_contract {
  // fraktor-added: bound of the elements in one run of the model.
  pure val MAX_ELEMENTS = 3

  // fraktor-added: what tells the last elements from the ones of an iterator.
  pure val FIRST_OF_THE_LAST = 10

  // fraktor-added: the second of the last elements.
  pure val SECOND_OF_THE_LAST = 20

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2604-2616
  type Strategy = Stop | Resume | Restart

  // fraktor-added: what the accumulator returns for an element: an iterator, or its own failure.
  type Output = Nothing | One | Two | BreaksThenOne | OneBreaksOne | Throws

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/StatefulMapConcatAccumulator.scala:32-35
  type Last = NoLast | TwoLast | LastThrows | LastThrowsOnce | LastBreaks

  // fraktor-added: what one step of an iterator does.
  type Piece = Element(int) | Break

  // fraktor-added: the side of the upstream.
  type Sender = Sending | Completed | Broken | Cancelled

  // fraktor-added: the side of the downstream.
  type Receiver = Receiving | GotCompletion | GotCallbackFailure | GotSenderFailure | Left

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2557-2563
  type State = {
    strategy: Strategy, last: Last, count: int, lastCalls: int, rest: List[Piece], emitting: List[int],
    given: int, wants: bool, asked: bool, got: List[int], sender: Sender, receiver: Receiver,
  }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Start({ strategy: Strategy, last: Last })
    | ReceiverAsks
    | ReceiverLeaves
    | SenderGives({ output: Output })
    | SenderCompletes
    | SenderBreaks
    | Idle

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2560
  pure def started(strategy: Strategy, last: Last): State = {
    strategy: strategy, last: last, count: 0, lastCalls: 0, rest: [], emitting: [],
    given: 0, wants: false, asked: false, got: [], sender: Sending, receiver: Receiving,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2563
  pure def hasNext(s: State): bool = s.rest.length() > 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:956-1000
  pure def ended(s: State, receiver: Receiver): State = {
    ...s, receiver: receiver, asked: false, wants: false, emitting: [],
    sender: if (s.sender == Sending) Cancelled else s.sender,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:879-890
  pure def pushed(s: State, value: int): State = { ...s, got: s.got.append(value), wants: false }

  // fraktor-added: the iterator that the accumulator makes of an element, by the count of its calls.
  pure def pieces(output: Output, count: int): List[Piece] = match output {
    | One => [Element(count)]
    | Two => [Element(count), Element(count)]
    | BreaksThenOne => [Break, Element(count)]
    | OneBreaksOne => [Element(count), Break, Element(count)]
    | Nothing => []
    | Throws => []
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/StatefulMapConcatAccumulator.scala:32-35
  pure def lastElements(s: State): List[int] = match s.last {
    | NoLast => []
    | TwoLast => [FIRST_OF_THE_LAST + s.count, SECOND_OF_THE_LAST + s.count]
    | LastThrows => []
    | LastThrowsOnce => [FIRST_OF_THE_LAST + s.count]
    | LastBreaks => [FIRST_OF_THE_LAST + s.count, SECOND_OF_THE_LAST + s.count]
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2581
  pure def lastFails(s: State): bool = s.last == LastThrows or (s.last == LastThrowsOnce and s.lastCalls == 0)

  // The iterator of `LastBreaks` fails in place of its second element.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1354-1363
  pure def waitingBreaks(s: State): bool = s.last == LastBreaks and s.emitting.length() == 1

  // Gives the first element to a demand, keeps the others, and completes behind the last one.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1192-1204
  pure def emitted(s: State, elements: List[int]): State = {
    val gives = s.wants and elements.length() > 0
    val out = if (gives) pushed(s, elements.head()) else s
    val left = if (gives) elements.tail() else elements
    if (left.length() == 0) ended(out, GotCompletion) else { ...out, emitting: left }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2580-2588
  pure def finishedOutsideTheCatch(s: State): State =
    if (lastFails(s)) ended(s, GotCallbackFailure)
    else {
      val elements = lastElements(s)
      val called = { ...s, lastCalls: s.lastCalls + 1 }
      emitted(called, elements)
    }

  // A failure behind the end of the upstream asks once more: Ops.scala:2607-2610.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2598-2600
  pure def finishedInTheCatch(s: State): State = {
    val calls = if (lastFails(s) and s.strategy != Stop) s.lastCalls + 1 else s.lastCalls
    val called = { ...s, lastCalls: calls }
    finishedOutsideTheCatch(called)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2618-2621
  pure def restarted(s: State): State = { ...s, count: 0, lastCalls: 0, rest: [] }

  // The upstream has not ended.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2602-2616
  pure def supervised(s: State): State = match s.strategy {
    | Stop => ended(s, GotCallbackFailure)
    | Resume => { ...s, asked: true }
    | Restart => { ...restarted(s), asked: true }
  }

  // The upstream has ended, so a resume and a restart alike ask for the last elements.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2602-2616
  pure def supervisedBehindTheEnd(s: State): State =
    if (s.strategy == Stop) ended(s, GotCallbackFailure) else finishedOutsideTheCatch(s)

  // The upstream has not ended.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2567-2578
  pure def pushPull(s: State): State =
    if (hasNext(s)) {
      val left = { ...s, rest: s.rest.tail() }
      match s.rest.head() {
        | Element(value) => pushed(left, value)
        | Break => supervised(left)
      }
    } else { ...s, asked: true }

  // The upstream has ended.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2567-2578
  pure def pushPullBehindTheEnd(s: State): State =
    if (hasNext(s)) {
      val left = { ...s, rest: s.rest.tail() }
      match s.rest.head() {
        | Element(value) => {
            val out = pushed(left, value)
            if (hasNext(out)) out else finishedInTheCatch(out)
          }
        | Break => supervisedBehindTheEnd(left)
      }
    } else finishedInTheCatch(s)

  // Only an upstream that has not ended gives an element.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2590-2594
  pure def given(s: State, output: Output): State = {
    val called = { ...s, given: s.given + 1, asked: false, count: s.count + 1 }
    val iterating = { ...called, rest: pieces(output, called.count) }
    if (output == Throws) supervised(called) else pushPull(iterating)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1354-1363
  pure def asks(s: State): State = {
    val wanting = { ...s, wants: true, emitting: [] }
    if (waitingBreaks(s)) ended(wanting, GotCallbackFailure)
    else if (s.emitting.length() > 0) emitted(wanting, s.emitting)
    else if (s.sender == Completed) pushPullBehindTheEnd(wanting)
    else pushPull(wanting)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2560
  action start(strategy: Strategy, last: Last): bool = all {
    state' = started(strategy, last), lastAction' = Start({ strategy: strategy, last: last }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2560
  action init: bool = {
    nondet strategy = Set(Stop, Resume, Restart).oneOf()
    nondet last = Set(NoLast, TwoLast, LastThrows, LastThrowsOnce, LastBreaks).oneOf()
    start(strategy, last)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2598-2600
  action receiverAsks: bool = all {
    state.receiver == Receiving, not(state.wants),
    state' = asks(state), lastAction' = ReceiverAsks,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:932-951
  action receiverLeaves: bool = all {
    state.receiver == Receiving,
    state' = ended(state, Left), lastAction' = ReceiverLeaves,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2590-2594
  action senderGives(output: Output): bool = all {
    state.sender == Sending, state.asked, state.given < MAX_ELEMENTS,
    state' = given(state, output), lastAction' = SenderGives({ output: output }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2596
  action senderCompletes: bool = all {
    state.sender == Sending,
    val closed = { ...state, sender: Completed, asked: false }
    state' = if (hasNext(state)) closed else finishedOutsideTheCatch(closed),
    lastAction' = SenderCompletes,
  }

  // fraktor-added: the default `onUpstreamFailure` fails the stage and drops what the iterator still has.
  action senderBreaks: bool = all {
    state.sender == Sending,
    val broken = { ...state, sender: Broken }
    state' = ended(broken, GotSenderFailure), lastAction' = SenderBreaks,
  }

  // fraktor-added: terminal stutter once the stage is over, so that Apalache reports no deadlock there.
  action idle: bool = all {
    state.receiver != Receiving,
    state' = state, lastAction' = Idle,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    receiverAsks,
    receiverLeaves,
    { nondet output = Set(Nothing, One, Two, BreaksThenOne, OneBreaksOne, Throws).oneOf() senderGives(output) },
    senderCompletes,
    senderBreaks,
    idle,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2574-2577
  val aDemandReachesTheSender: bool =
    (state.receiver == Receiving and state.sender == Sending) implies state.wants == state.asked

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2604-2605
  val aStopFails: bool = match lastAction {
    | SenderGives(played) => (state.strategy == Stop and Set(Throws, BreaksThenOne).contains(played.output)) implies
        state.receiver == GotCallbackFailure
    | _ => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowStatefulMapConcatSpec.scala:51-74
  val aRestartForgets: bool = match lastAction {
    | SenderGives(played) => (state.strategy == Restart and played.output == Throws) implies state.count == 0
    | _ => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowStatefulMapConcatSpec.scala:76-100
  val aResumeKeepsTheCount: bool = state.strategy == Resume implies state.count == state.given

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2596
  val nothingIsLeftAtTheCompletion: bool =
    (state.receiver == GotCompletion and state.strategy == Stop) implies not(hasNext(state))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowStatefulMapConcatSpec.scala:102-131
  val theLastElementsComeBeforeTheCompletion: bool = (state.receiver == GotCompletion and state.last == TwoLast)
    implies (state.got.length() >= 2 and state.got[state.got.length() - 1] == SECOND_OF_THE_LAST + state.count)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2580-2588
  val aCompletionFollowsTheSender: bool =
    state.receiver == GotCompletion implies (state.sender == Completed and state.last != LastThrows)

  // The last elements are asked for once, whatever the strategy is, and what waits among them fails the stage.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1354-1363
  val aWaitingFailureIsNotSupervised: bool =
    state.last == LastBreaks implies (state.lastCalls <= 1 and state.receiver != GotCompletion)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2541-2625
  val invariant: bool = and {
    aDemandReachesTheSender,
    aStopFails,
    aRestartForgets,
    aResumeKeepsTheCount,
    nothingIsLeftAtTheCompletion,
    theLastElementsComeBeforeTheCompletion,
    aCompletionFollowsTheSender,
    aWaitingFailureIsNotSupervised,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowStatefulMapConcatSpec.scala:34-49
  run happyCaseTest = start(Stop, NoLast)
    .then(receiverAsks).then(senderGives(Nothing)).then(senderGives(Two))
    .expect(state.got == [2] and not(state.asked) and invariant)
    .then(receiverAsks).expect(state.got == [2, 2] and not(state.asked) and invariant)
    .then(receiverAsks).then(senderGives(One)).then(senderCompletes)
    .expect(state.got == [2, 2, 3] and state.receiver == GotCompletion and invariant)
    .then(idle)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowStatefulMapConcatSpec.scala:51-74
  run restartTest = start(Restart, NoLast)
    .then(receiverAsks).then(senderGives(One)).then(receiverAsks).then(senderGives(Throws))
    .expect(state.asked and state.receiver == Receiving and invariant)
    .then(senderGives(One)).expect(state.got == [1, 1] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowStatefulMapConcatSpec.scala:76-100
  run resumeTest = start(Resume, NoLast)
    .then(receiverAsks).then(senderGives(One)).then(receiverAsks).then(senderGives(Throws))
    .expect(state.asked and state.receiver == Receiving and invariant)
    .then(senderGives(One)).expect(state.got == [1, 3] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2604-2605
  run stopTest = start(Stop, TwoLast)
    .then(receiverAsks).then(senderGives(Throws))
    .expect(state.receiver == GotCallbackFailure and state.sender == Cancelled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowStatefulMapConcatSpec.scala:102-131
  run lastElementsTest = start(Stop, TwoLast)
    .then(receiverAsks).then(senderGives(Nothing)).then(senderCompletes)
    .expect(state.got == [11] and state.receiver == Receiving and invariant)
    .then(receiverAsks).expect(state.got == [11, 21] and state.receiver == GotCompletion and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1192-1204
  run lastElementsWaitForTheDemandTest = start(Stop, TwoLast)
    .then(senderCompletes).expect(state.got == [] and state.receiver == Receiving and invariant)
    .then(receiverAsks).then(receiverAsks).expect(state.got == [10, 20] and state.receiver == GotCompletion and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2569-2573
  run completionLeavesTheIteratorTest = start(Stop, NoLast)
    .then(receiverAsks).then(senderGives(Two)).then(senderCompletes)
    .expect(state.receiver == Receiving and state.got == [1] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2569-2573
  run completionWaitsForTheIteratorTest = start(Stop, TwoLast)
    .then(receiverAsks).then(senderGives(Two)).then(senderCompletes)
    .expect(state.receiver == Receiving and state.got == [1] and invariant)
    .then(receiverAsks).expect(state.got == [1, 1] and state.receiver == Receiving and invariant)
    .then(receiverAsks).then(receiverAsks)
    .expect(state.got == [1, 1, 11, 21] and state.receiver == GotCompletion and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2596
  run lastElementsFailOutsideTheCatchTest = start(Resume, LastThrowsOnce)
    .then(senderCompletes).expect(state.receiver == GotCallbackFailure and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2607-2610
  run lastElementsAreAskedForAgainTest = start(Resume, LastThrowsOnce)
    .then(receiverAsks).then(senderGives(Two)).then(senderCompletes).then(receiverAsks)
    .expect(state.receiver == Receiving and invariant)
    .then(receiverAsks).expect(state.got == [1, 1, 11] and state.receiver == GotCompletion and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2607-2610
  run lastElementsFailAgainTest = start(Restart, LastThrows)
    .then(receiverAsks).then(senderGives(Two)).then(senderCompletes).then(receiverAsks)
    .expect(state.got == [1, 1] and state.receiver == GotCallbackFailure and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2604-2605
  run lastElementsFailAStopTest = start(Stop, LastThrowsOnce)
    .then(receiverAsks).then(senderGives(Two)).then(senderCompletes).then(receiverAsks)
    .expect(state.receiver == GotCallbackFailure and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1354-1363
  run waitingLastElementFailsAResumeTest = start(Resume, LastBreaks)
    .then(receiverAsks).then(senderGives(Two)).then(senderCompletes).then(receiverAsks).then(receiverAsks)
    .expect(state.got == [1, 1, 11] and state.receiver == Receiving and invariant)
    .then(receiverAsks).expect(state.got == [1, 1, 11] and state.receiver == GotCallbackFailure and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1192-1204
  run waitingLastElementFailsARestartTest = start(Restart, LastBreaks)
    .then(senderCompletes).then(receiverAsks).expect(state.got == [10] and state.receiver == Receiving and invariant)
    .then(receiverAsks).expect(state.got == [10] and state.receiver == GotCallbackFailure and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2606-2608
  run resumeKeepsTheIteratorTest = start(Resume, NoLast)
    .then(receiverAsks).then(senderGives(BreaksThenOne)).expect(state.asked and state.got == [] and invariant)
    .then(senderCompletes).expect(state.receiver == Receiving and state.got == [] and invariant)
    .then(receiverLeaves).expect(state.receiver == Left and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2590-2594
  run nextElementReplacesTheIteratorTest = start(Resume, NoLast)
    .then(receiverAsks).then(senderGives(BreaksThenOne)).then(senderGives(One)).then(senderCompletes)
    .expect(state.got == [2] and state.receiver == GotCompletion and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2609-2621
  run restartForgetsTheIteratorTest = start(Restart, TwoLast)
    .then(receiverAsks).then(senderGives(OneBreaksOne)).then(receiverAsks)
    .expect(state.got == [1] and state.asked and invariant)
    .then(senderCompletes).then(receiverAsks)
    .expect(state.got == [1, 10, 20] and state.receiver == GotCompletion and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2609-2610
  run restartBehindTheEndKeepsTheAccumulatorTest = start(Restart, TwoLast)
    .then(receiverAsks).then(senderGives(OneBreaksOne)).then(senderCompletes).then(receiverAsks)
    .expect(state.got == [1, 11] and invariant)
    .then(receiverAsks).expect(state.got == [1, 11, 21] and state.receiver == GotCompletion and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2598-2605
  run iteratorFailsAStopTest = start(Stop, NoLast)
    .then(receiverAsks).then(senderGives(OneBreaksOne)).expect(state.got == [1] and invariant)
    .then(receiverAsks).expect(state.receiver == GotCallbackFailure and state.sender == Cancelled and invariant)

  // fraktor-added: a broken upstream fails the stage at once and asks for no last elements.
  run brokenSenderTest = start(Resume, TwoLast)
    .then(receiverAsks).then(senderGives(Two)).then(senderBreaks)
    .expect(state.got == [1] and state.receiver == GotSenderFailure and invariant)

  // fraktor-added: a receiver that leaves cancels the upstream.
  run receiverLeavesTest = start(Stop, TwoLast)
    .then(receiverAsks).then(senderGives(Two)).then(receiverLeaves)
    .expect(state.sender == Cancelled and invariant)
}
