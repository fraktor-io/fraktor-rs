// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What the sender and the receiver around `Flow.statefulMap` see, and how often the user functions `create` and
// `onComplete` run, also when one of them throws. Each state has a number, and an element names the state that gave
// it: `Mapped` is what `f` returned, `Closing` is what `onComplete` left.
//
// A restart pushes the closing element of the old state before it creates the new one. So a `create` that throws
// fails the stage behind that element, and the interpreter hands out a pushed element before the failure.
//
// Without a closing element the restart asks the sender before it creates the new state. A stage does not know
// beforehand whether `create` throws, so the call that throws shows what every restart has done by then. The sender
// gets that demand if the cancel of the failed stage is delayed. Without a delay the cancel takes its place.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2447-2538, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:358-376, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:454-485, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:674-692, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:877-913, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:920-935, stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:735-752, stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:775-789, stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1241-1273, stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1342, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:1171-1173
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowStatefulMapSpec.scala:105-261, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowStatefulMapSpec.scala:370-447, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowStatefulMapSpec.scala:474-517
// Differences: a receiver that leaves while the closing element waits for its demand, as the note below says.
//
// CAUTION (2026-12-31, #3851): when the receiver leaves while the closing element waits, the code of Pekko calls
// `onComplete` a second time on the closed state. The waiting emission hands the cancel on to the stage
// (GraphStage.scala:1342), and `onDownstreamFinish` does not check whether the state is closed (Ops.scala:2491-2495).
// The documentation of Pekko says that `onComplete` "is called only once when the upstream or downstream finished"
// (Flow.scala:1172). fraktor keeps to that: the element is dropped, and the state is not closed again.
module stateful_map_contract {
  // fraktor-added: bound of the elements in one run of the model.
  pure val MAX_ELEMENTS = 3

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2480-2484
  type Strategy = Stop | Resume | Restart

  // fraktor-added: which call of `create` throws.
  type Creation = Creates | FirstCreateThrows | SecondCreateThrows

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2499-2502
  type Close = LeavesElement | LeavesNothing | CloseThrows

  // fraktor-added: an element with the number of the state that gave it.
  type Element = Mapped(int) | Closing(int)

  // What a restart has signalled when it calls `create`: `pull(in)` or `push(out, elem)`. No restart of Pekko shows
  // `NothingSent`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2497-2505
  type Signal = NotRecreated | DemandSent | ElementSent | NothingSent

  // fraktor-added: where an error was raised.
  type Failure = OfSender | OfFunction | OfCreate | OfClose

  // fraktor-added: the side of the upstream, with the cause of a cancellation.
  type Sender = Sending | Completed | Broken | Cancelled | CancelledWith(Failure)

  // fraktor-added: the side of the downstream.
  type Receiver = Receiving | GotCompletion | GotFailure(Failure) | Left

  // The interpreter logs what a callback of the stage throws, and not what the stage hands to `failStage`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:454-485
  type Log = PreStartError(Failure) | StageError(Failure) | PostStopError(Failure)

  // fraktor-added: what a replay compares.
  type Seen = {
    created: int, closed: int, asked: bool, got: List[Element], sender: Sender, receiver: Receiver, logs: List[Log],
    recreatedBehind: Signal,
  }

  // fraktor-added: the functions of the user, the elements given and the demands made, beside what is seen.
  type State = { strategy: Strategy, creation: Creation, close: Close, given: int, asks: int, seen: Seen }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Start({ strategy: Strategy, creation: Creation, close: Close })
    | ReceiverAsks
    | ReceiverLeaves
    | SenderGives({ good: bool })
    | SenderCompletes
    | SenderFails
    | Idle

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // `failStage` fails the receiver and cancels a sender that has not ended, with the same error.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:954-999
  pure def failed(s: Seen, failure: Failure): Seen = {
    ...s, asked: false, receiver: GotFailure(failure),
    sender: if (s.sender == Sending) CancelledWith(failure) else s.sender,
  }

  // The error leaves the callback, so the interpreter logs it and fails the stage.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:454-485
  pure def thrown(s: Seen, failure: Failure): Seen =
    failed({ ...s, logs: s.logs.append(StageError(failure)) }, failure)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2500
  pure def pushedClosing(s: Seen): Seen = { ...s, asked: false, got: s.got.append(Closing(s.created)) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2467-2470
  pure def started(strategy: Strategy, creation: Creation, close: Close): State = {
    val fresh = {
      created: 1, closed: 0, asked: false, got: List(), sender: Sending, receiver: Receiving, logs: List(),
      recreatedBehind: NotRecreated,
    }
    val seen =
      if (creation == FirstCreateThrows) failed({ ...fresh, created: 0, logs: [PreStartError(OfCreate)] }, OfCreate)
      else fresh
    { strategy: strategy, creation: creation, close: close, given: 0, asks: 0, seen: seen }
  }

  // The state behind `state = create()` of a restart that has sent `signal` before.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2503-2504
  pure def recreated(creation: Creation, s: Seen, signal: Signal): Seen = {
    val behind = { ...s, recreatedBehind: signal }
    if (creation == SecondCreateThrows) thrown(behind, OfCreate) else { ...behind, created: s.created + 1 }
  }

  // `pull(in)` of a restart, whose element has used up the demand before.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:735-743
  pure def pulled(s: Seen): Seen = { ...s, asked: true }

  // The closing element goes out, or the sender is asked, before `create` is called.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2497-2505
  pure def restarted(creation: Creation, close: Close, s: Seen): Seen = {
    val closing = { ...s, closed: s.closed + 1 }
    match close {
      | LeavesElement => recreated(creation, pushedClosing(closing), ElementSent)
      | LeavesNothing => recreated(creation, pulled(closing), DemandSent)
      | CloseThrows => thrown(closing, OfClose)
    }
  }

  // fraktor-added: how the stage ends behind the closing element.
  pure def endedBy(s: Seen, end: Receiver): Seen = match end {
    | GotFailure(failure) => failed(s, failure)
    | _ => { ...s, asked: false, receiver: end }
  }

  // Without a demand the closing element waits, and the end waits behind it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2507-2521
  pure def closedAndEnded(close: Close, s: Seen, end: Receiver): Seen = {
    val closing = { ...s, closed: s.closed + 1 }
    match close {
      | LeavesElement => if (s.asked) endedBy(pushedClosing(closing), end) else closing
      | LeavesNothing => endedBy(closing, end)
      | CloseThrows => thrown(closing, OfClose)
    }
  }

  // `super.onDownstreamFinish(cause)` is reached only when `onComplete` returns.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2491-2495
  pure def left(close: Close, s: Seen): Seen = {
    val closing = { ...s, closed: s.closed + 1, asked: false, receiver: Left }
    if (close == CloseThrows)
      { ...closing, sender: CancelledWith(OfClose), logs: s.logs.append(StageError(OfClose)) }
    else { ...closing, sender: Cancelled }
  }

  // fraktor-added: the stage runs and has a state.
  pure def isOpen(s: Seen): bool = s.sender == Sending and s.receiver == Receiving

  // fraktor-added: the sender has ended, and the closing element waits for a demand.
  pure def waits(s: Seen): bool = s.sender != Sending and s.receiver == Receiving

  // `onComplete` has run already, and what it left is dropped, as the documentation says of a value for which the
  // downstream is not available. The code of Pekko calls `onComplete` again, see the header.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:1171-1173
  pure def leftWaiting(s: Seen): Seen = { ...s, receiver: Left }

  // fraktor-added: the end that waits behind the closing element.
  pure def waitingEnd(s: Seen): Receiver = if (s.sender == Broken) GotFailure(OfSender) else GotCompletion

  // fraktor-added: the closing elements that the receiver has.
  pure def closingElements(s: Seen): int = s.got.foldl(0, (count, element) => match element {
    | Closing(_) => count + 1
    | Mapped(_) => count
  })

  // fraktor-added: the step to `seen`, named `name`.
  action moves(seen: Seen, name: Action): bool = all { state' = { ...state, seen: seen }, lastAction' = name }

  // fraktor-added: starts a stream with functions of the user that behave as told.
  action start(strategy: Strategy, creation: Creation, close: Close): bool = all {
    state' = started(strategy, creation, close),
    lastAction' = Start({ strategy: strategy, creation: creation, close: close }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2467-2470
  action init: bool = {
    nondet strategy = oneOf(Set(Stop, Resume, Restart))
    nondet creation = oneOf(Set(Creates, FirstCreateThrows, SecondCreateThrows))
    nondet close = oneOf(Set(LeavesElement, LeavesNothing, CloseThrows))
    start(strategy, creation, close)
  }

  // A demand asks the sender, or takes the closing element that waits.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2523
  action receiverAsks: bool = all {
    state.seen.receiver == Receiving, not(state.seen.asked),
    state' = {
      ...state, asks: state.asks + 1,
      seen:
        if (waits(state.seen)) endedBy(pushedClosing(state.seen), waitingEnd(state.seen))
        else { ...state.seen, asked: true },
    },
    lastAction' = ReceiverAsks,
  }

  // `f` returns an element for a good one and throws for another.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2472-2485
  action senderGives(good: bool): bool = all {
    isOpen(state.seen), state.seen.asked, state.given < MAX_ELEMENTS,
    state' = {
      ...state, given: state.given + 1,
      seen:
        if (good) { ...state.seen, asked: false, got: state.seen.got.append(Mapped(state.seen.created)) }
        else match state.strategy {
          | Stop => closedAndEnded(state.close, state.seen, GotFailure(OfFunction))
          | Resume => state.seen
          | Restart => restarted(state.creation, state.close, state.seen)
        },
    },
    lastAction' = SenderGives({ good: good }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2487
  action senderCompletes: bool = all {
    isOpen(state.seen),
    moves(closedAndEnded(state.close, { ...state.seen, sender: Completed }, GotCompletion), SenderCompletes),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2489
  action senderFails: bool = all {
    isOpen(state.seen),
    moves(closedAndEnded(state.close, { ...state.seen, sender: Broken }, GotFailure(OfSender)), SenderFails),
  }

  // The receiver can leave while the stage runs, and also while the closing element waits.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2491-2495
  action receiverLeaves: bool = all {
    state.seen.receiver == Receiving,
    moves(if (waits(state.seen)) leftWaiting(state.seen) else left(state.close, state.seen), ReceiverLeaves),
  }

  // fraktor-added: terminal stutter once the stream is over, so that Apalache reports no deadlock there.
  action idle: bool = all { state.seen.receiver != Receiving, moves(state.seen, Idle) }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    receiverAsks,
    senderGives(true),
    senderGives(false),
    senderCompletes,
    senderFails,
    receiverLeaves,
    idle,
  }

  // fraktor-added: the new state is created before the closing element goes out, so a `create` that throws takes
  // the element with it. fraktor did this before #3851.
  action bugCreatesBeforeTheClosingElement: bool = {
    val closing = { ...state.seen, closed: state.seen.closed + 1 }
    moves(recreated(SecondCreateThrows, closing, NothingSent), SenderGives({ good: false }))
  }

  // fraktor-added: the new state is created before the sender is asked, so a `create` that throws takes the demand
  // with it. fraktor did this before #3940.
  action bugCreatesBeforeTheDemand: bool = {
    val closing = { ...state.seen, closed: state.seen.closed + 1 }
    moves(recreated(state.creation, closing, NothingSent), SenderGives({ good: false }))
  }

  // fraktor-added: the failure of `create` waits for the next demand behind the closing element.
  action bugFailedCreateIsForgotten: bool = {
    val closing = { ...state.seen, closed: state.seen.closed + 1 }
    moves({ ...pushedClosing(closing), recreatedBehind: ElementSent }, SenderGives({ good: false }))
  }

  // fraktor-added: the state that the restart has closed is closed again behind the `create` that throws.
  action bugClosesTheOldStateTwice: bool = {
    val closing = { ...state.seen, closed: state.seen.closed + 2 }
    moves(recreated(SecondCreateThrows, pushedClosing(closing), ElementSent), SenderGives({ good: false }))
  }

  // fraktor-added: the sender is cancelled before `onComplete` is called, so it does not learn that this throws.
  // fraktor did this before #3851.
  action bugCancelsBeforeTheClose: bool = {
    val gone = left(LeavesNothing, state.seen)
    moves({ ...gone, logs: gone.logs.append(PostStopError(OfClose)) }, ReceiverLeaves)
  }

  // fraktor-added: nobody logs what `onComplete` throws behind the last element. fraktor did this before #3851.
  action bugCloseFailsWithoutALog: bool = {
    val closing = { ...state.seen, sender: Completed, closed: state.seen.closed + 1 }
    moves(failed(closing, OfClose), SenderCompletes)
  }

  // fraktor-added: a cancel that finds the closing element waiting closes the state again, as the code of Pekko does.
  action bugLateCancelClosesAgain: bool = {
    val gone = leftWaiting(state.seen)
    moves({ ...gone, closed: gone.closed + 1 }, ReceiverLeaves)
  }

  // Every state that was created is closed once, and only the state in use is open.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowStatefulMapSpec.scala:370-447
  val everyStateIsClosedOnce: bool =
    state.seen.closed == state.seen.created - (if (isOpen(state.seen)) 1 else 0)

  // The element that a closed state has left arrives, waits for a demand, or is given up by a receiver that leaves.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowStatefulMapSpec.scala:495-517
  val noClosingElementIsLost: bool = closingElements(state.seen) == (
    if (state.close != LeavesElement) 0
    else state.seen.closed - (if (waits(state.seen) or state.seen.receiver == Left) 1 else 0)
  )

  // The two neighbours of a failed stage learn of the same error. A receiver that leaves a waiting closing element
  // finds a sender that has ended.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:954-999
  val bothSidesGetTheSameFailure: bool = match state.seen.receiver {
    | GotFailure(failure) => Set(Completed, Broken, CancelledWith(failure)).contains(state.seen.sender)
    | Left =>
      if (Set(Completed, Broken).contains(state.seen.sender)) state.close == LeavesElement
      else state.seen.sender == (if (state.close == CloseThrows) CancelledWith(OfClose) else Cancelled)
    | _ => Set(Sending, Completed, Broken).contains(state.seen.sender)
  }

  // What `create` and `onComplete` throw is logged once, and nothing else is.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowStatefulMapSpec.scala:387-447
  val thrownErrorsAreLoggedOnce: bool = {
    val ends = Set(OfCreate, OfClose).filter(failure =>
      state.seen.receiver == GotFailure(failure) or state.seen.sender == CancelledWith(failure))
    and {
      state.seen.logs.length() == ends.size(),
      ends.forall(failure =>
        state.seen.logs[0] == (if (state.seen.created == 0) PreStartError(failure) else StageError(failure))),
    }
  }

  // The operator asks for exactly what the receiver wants, also behind a resume and a restart.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2523
  val aDemandReachesTheSender: bool =
    state.seen.asked == (isOpen(state.seen) and state.asks > state.seen.got.length())

  // Every `create` of a restart stands behind the closing element, or behind a demand if there is none.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2497-2505
  val aRestartSignalsBeforeItCreates: bool = state.seen.recreatedBehind == (
    if (state.seen.created < 2 and state.seen.logs != [StageError(OfCreate)]) NotRecreated
    else if (state.close == LeavesElement) ElementSent
    else DemandSent
  )

  // fraktor-added: conjunction checked at each step.
  val invariant: bool = and {
    everyStateIsClosedOnce,
    noClosingElementIsLost,
    bothSidesGetTheSameFailure,
    thrownErrorsAreLoggedOnce,
    aDemandReachesTheSender,
    aRestartSignalsBeforeItCreates,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowStatefulMapSpec.scala:82-103
  run completionEmitsTheClosingElementTest = start(Stop, Creates, LeavesElement)
    .then(receiverAsks).then(senderGives(true)).then(receiverAsks).then(senderCompletes)
    .expect(state.seen.got == [Mapped(1), Closing(1)] and state.seen.receiver == GotCompletion and invariant)
    .then(idle)

  // The closing element waits, and the completion waits behind it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2507-2513
  run completionWaitsForTheDemandTest = start(Stop, Creates, LeavesElement)
    .then(receiverAsks).then(senderGives(true)).then(senderCompletes)
    .expect(waits(state.seen) and state.seen.closed == 1 and invariant)
    .then(receiverAsks)
    .expect(state.seen.got == [Mapped(1), Closing(1)] and state.seen.receiver == GotCompletion and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowStatefulMapSpec.scala:105-124
  run resumeKeepsTheStateTest = start(Resume, Creates, LeavesNothing)
    .then(receiverAsks).then(senderGives(false))
    .expect(state.seen.asked and state.seen.closed == 0 and invariant)
    .then(senderGives(true)).then(senderCompletes)
    .expect(state.seen.got == [Mapped(1)] and state.seen.closed == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowStatefulMapSpec.scala:126-145
  run restartWithoutAClosingElementTest = start(Restart, Creates, LeavesNothing)
    .then(receiverAsks).then(senderGives(false))
    .expect(and {
      state.seen.asked,
      state.seen.created == 2,
      state.seen.recreatedBehind == DemandSent,
      invariant,
    })
    .then(senderGives(true)).then(senderCompletes)
    .expect(state.seen.got == [Mapped(2)] and state.seen.closed == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowStatefulMapSpec.scala:495-517
  run restartEmitsTheClosingElementTest = start(Restart, Creates, LeavesElement)
    .then(receiverAsks).then(senderGives(true)).then(receiverAsks).then(senderGives(false))
    .expect(and {
      state.seen.got == [Mapped(1), Closing(1)],
      not(state.seen.asked),
      state.seen.recreatedBehind == ElementSent,
      invariant,
    })
    .then(receiverAsks).then(senderGives(true)).then(receiverLeaves)
    .expect(state.seen.got == [Mapped(1), Closing(1), Mapped(2)] and state.seen.closed == 2 and invariant)

  // The push stands before `create()`, and `fail` keeps an element that is on its way (`Failed(ex, slot)`).
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2497-2505
  run failedCreateKeepsTheClosingElementTest = start(Restart, SecondCreateThrows, LeavesElement)
    .then(receiverAsks).then(senderGives(true)).then(receiverAsks).then(senderGives(false))
    .expect(and {
      state.seen.got == [Mapped(1), Closing(1)],
      state.seen.receiver == GotFailure(OfCreate),
      state.seen.sender == CancelledWith(OfCreate),
      state.seen.closed == 1,
      invariant,
    })

  // The pull stands before `create()`, so the sender was asked although no state follows.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2497-2505
  run failedCreateWithoutAClosingElementTest = start(Restart, SecondCreateThrows, LeavesNothing)
    .then(receiverAsks).then(senderGives(false))
    .expect(and {
      state.seen.receiver == GotFailure(OfCreate),
      state.seen.logs == [StageError(OfCreate)],
      state.seen.recreatedBehind == DemandSent,
      invariant,
    })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2497-2505
  run failedCloseOnRestartTest = start(Restart, Creates, CloseThrows)
    .then(receiverAsks).then(senderGives(false))
    .expect(state.seen.receiver == GotFailure(OfClose) and state.seen.created == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:358-376
  run failedFirstCreateTest = start(Stop, FirstCreateThrows, LeavesElement)
    .expect(state.seen.receiver == GotFailure(OfCreate) and state.seen.closed == 0 and invariant)
    .then(idle)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2515-2521
  run stopEmitsTheClosingElementTest = start(Stop, Creates, LeavesElement)
    .then(receiverAsks).then(senderGives(false))
    .expect(state.seen.got == [Closing(1)] and state.seen.receiver == GotFailure(OfFunction) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowStatefulMapSpec.scala:370-385
  run stopWithoutAClosingElementTest = start(Stop, Creates, LeavesNothing)
    .then(receiverAsks).then(senderGives(false))
    .expect(state.seen.receiver == GotFailure(OfFunction) and state.seen.logs == List() and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowStatefulMapSpec.scala:387-405
  run failedCloseOnStopTest = start(Stop, Creates, CloseThrows)
    .then(receiverAsks).then(senderGives(false))
    .expect(state.seen.receiver == GotFailure(OfClose) and state.seen.closed == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowStatefulMapSpec.scala:195-221
  run upstreamFailureEmitsTheClosingElementTest = start(Stop, Creates, LeavesElement)
    .then(receiverAsks).then(senderGives(true)).then(senderFails)
    .expect(waits(state.seen) and invariant)
    .then(receiverAsks)
    .expect(state.seen.got == [Mapped(1), Closing(1)] and state.seen.receiver == GotFailure(OfSender) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2515-2521
  run failedCloseOnUpstreamFailureTest = start(Stop, Creates, CloseThrows)
    .then(receiverAsks).then(senderFails)
    .expect(state.seen.receiver == GotFailure(OfClose) and state.seen.logs == [StageError(OfClose)] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowStatefulMapSpec.scala:428-447
  run failedCloseOnCompletionTest = start(Stop, Creates, CloseThrows)
    .then(receiverAsks).then(senderGives(true)).then(receiverAsks).then(senderCompletes)
    .expect(state.seen.receiver == GotFailure(OfClose) and state.seen.logs == [StageError(OfClose)] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowStatefulMapSpec.scala:223-240
  run cancellationClosesTheStateTest = start(Stop, Creates, LeavesElement)
    .then(receiverLeaves)
    .expect(state.seen.sender == Cancelled and state.seen.closed == 1 and state.seen.got == List() and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowStatefulMapSpec.scala:474-493
  run failedCloseOnCancellationTest = start(Stop, Creates, CloseThrows)
    .then(receiverAsks).then(senderGives(true)).then(receiverLeaves)
    .expect(state.seen.sender == CancelledWith(OfClose) and state.seen.logs == [StageError(OfClose)] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:1171-1173
  run cancellationBehindACompletionClosesOnceTest = start(Stop, Creates, LeavesElement)
    .then(receiverAsks).then(senderGives(true)).then(senderCompletes)
    .expect(waits(state.seen) and state.seen.closed == 1 and invariant)
    .then(receiverLeaves)
    .expect(and {
      state.seen.got == [Mapped(1)],
      state.seen.closed == 1,
      state.seen.sender == Completed,
      state.seen.logs == List(),
      invariant,
    })
    .then(idle)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:1171-1173
  run cancellationBehindAFailureClosesOnceTest = start(Stop, Creates, LeavesElement)
    .then(senderFails).then(receiverLeaves)
    .expect(state.seen.got == List() and state.seen.closed == 1 and state.seen.sender == Broken and invariant)

  // fraktor-added: the negative control loses the closing element.
  run bugCreatesBeforeTheClosingElementTest = start(Restart, SecondCreateThrows, LeavesElement)
    .then(receiverAsks).then(senderGives(true)).then(receiverAsks).then(bugCreatesBeforeTheClosingElement)
    .expect(not(noClosingElementIsLost))

  // fraktor-added: the negative control loses the demand of a restart whose `create` throws.
  run bugFailedCreateTakesTheDemandTest = start(Restart, SecondCreateThrows, LeavesNothing)
    .then(receiverAsks).then(bugCreatesBeforeTheDemand)
    .expect(not(aRestartSignalsBeforeItCreates))

  // fraktor-added: the negative control creates the state of a restart before the demand.
  run bugCreatesBeforeTheDemandTest = start(Restart, Creates, LeavesNothing)
    .then(receiverAsks).then(bugCreatesBeforeTheDemand)
    .expect(not(aRestartSignalsBeforeItCreates))

  // fraktor-added: the negative control goes on without a state.
  run bugFailedCreateIsForgottenTest = start(Restart, SecondCreateThrows, LeavesElement)
    .then(receiverAsks).then(bugFailedCreateIsForgotten)
    .expect(not(everyStateIsClosedOnce))

  // fraktor-added: the negative control closes one state twice.
  run bugClosesTheOldStateTwiceTest = start(Restart, SecondCreateThrows, LeavesElement)
    .then(receiverAsks).then(bugClosesTheOldStateTwice)
    .expect(not(everyStateIsClosedOnce))

  // fraktor-added: the negative control hides the failure from the sender.
  run bugCancelsBeforeTheCloseTest = start(Stop, Creates, CloseThrows)
    .then(receiverAsks).then(senderGives(true)).then(bugCancelsBeforeTheClose)
    .expect(not(bothSidesGetTheSameFailure))

  // fraktor-added: the negative control hides the failure from the log.
  run bugCloseFailsWithoutALogTest = start(Stop, Creates, CloseThrows)
    .then(receiverAsks).then(bugCloseFailsWithoutALog)
    .expect(not(thrownErrorsAreLoggedOnce))

  // fraktor-added: the negative control closes a state twice whose closing element waited.
  run bugLateCancelClosesAgainTest = start(Stop, Creates, LeavesElement)
    .then(senderCompletes).then(bugLateCancelClosesAgain)
    .expect(not(everyStateIsClosedOnce))
}
