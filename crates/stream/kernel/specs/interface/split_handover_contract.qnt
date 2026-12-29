// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// When `splitWhen` and `splitAfter` hand their substreams over, and who is told of a predicate that
// fails, as the sender, the receiver of the substreams and their consumers see it.
//
// `splitAfter` looks at an element before it has a substream for it. A failure there ends the stage
// under every strategy. An element that splits there goes to `out` as `Source.single`, with an empty
// substream behind it, and nothing asks whether `out` has demand: without it the stage fails.
//
// The consumer of a substream runs it as soon as the receiver got it. Left out: the subscription
// timeout, which `substream_groupby_split_contract.qnt` models.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:600-775, stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:872-895
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowSplitAfterSpec.scala:115-297, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowSplitWhenSpec.scala:82-314
// Differences: none.
module split_handover_contract {
  // fraktor-added: bound of the elements that the sender gives in one run of the model.
  pure val MAX_GIVEN = 4

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:583-590
  type Decision = SplitBefore | SplitAfter

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/Supervision.scala:23-61
  type Strategy = Stop | Resume | Restart

  // What the predicate does with an element: `false`, `true`, or an exception.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowSplitAfterSpec.scala:184
  type Element = Plain | Splits | Throws

  // fraktor-added: how the sender ended, by itself or not.
  type Sender = Sending | Completed | Failed | Cancelled

  // `GotPushFailure`: the stage pushed to an `out` that has no demand or is closed.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:883-890
  type Receiver = Receiving | Left | GotCompletion | GotPredicateFailure | GotSenderFailure | GotPushFailure

  // fraktor-added: how a substream ended for its consumer, by itself or not.
  type Consumer = Consuming | Gone | SawCompletion | SawPredicateFailure | SawSenderFailure

  // `Source.single(element)`, or the source of a `SubSourceOutlet`, which the stage feeds.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:647-668
  type Content = Single(int) | Fed

  // A substream as its consumer sees it. An element is the number that the sender gave it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:647-668
  type Substream = { content: Content, asked: bool, got: List[int], consumer: Consumer }

  // `substreamSource`. `first` is the first element until its consumer asks for it, `last` says that the
  // sender completed before that, `waiting` that `out` had no demand yet.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:617-619
  type Current = NoSubstream | Open({ first: List[int], last: bool, waiting: bool, cancelled: bool })

  // For the invariants: `unguarded`, an element failed while no substream was open, and `demands`, how
  // often the receiver asked.
  // fraktor-added: one record for the stage and its neighbours.
  type State = {
    decision: Decision,
    strategy: Strategy,
    current: Current,
    given: int,
    asked: bool,
    sender: Sender,
    outAsked: bool,
    receiver: Receiver,
    substreams: List[Substream],
    unguarded: bool,
    demands: int,
  }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Start({ decision: Decision, strategy: Strategy })
    | ReceiverAsks
    | ReceiverCancels
    | SenderGives({ element: Element })
    | SenderCompletes
    | SenderFails
    | ConsumerAsks({ index: int })
    | ConsumerCancels({ index: int })
    | Idle

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:617-619
  pure def initialOf(decision: Decision, strategy: Strategy): State = {
    decision: decision,
    strategy: strategy,
    current: NoSubstream,
    given: 0,
    asked: false,
    sender: Sending,
    outAsked: false,
    receiver: Receiving,
    substreams: [],
    unguarded: false,
    demands: 0,
  }

  // fraktor-added: the substream that the consumer of the current one has, always the last one.
  pure def withLast(s: State, change: Substream => Substream): State =
    if (s.substreams == []) s
    else { ...s, substreams: s.substreams.replaceAt(s.substreams.length() - 1, change(s.substreams[s.substreams.length() - 1])) }

  // fraktor-added: the end of a substream reaches a consumer that did not see one yet.
  pure def closedAs(sub: Substream, end: Consumer): Substream =
    if (sub.consumer == Consuming) { ...sub, asked: false, consumer: end } else sub

  // The current substream ends. One that still waits for demand on `out` has no consumer.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:693-704
  pure def withoutCurrent(s: State, end: Consumer): State = match s.current {
    | NoSubstream => s
    | Open(o) => { ...if (o.waiting) s else withLast(s, sub => closedAs(sub, end)), current: NoSubstream }
  }

  // `completeStage`, `failStage` and `cancelStage` close `in` and `out` and end the current substream.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:757-768
  pure def ended(s: State, how: Receiver, end: Consumer): State = {
    val rest = withoutCurrent(s, end)
    {
      ...rest,
      asked: false,
      outAsked: false,
      sender: if (s.sender == Sending) Cancelled else s.sender,
      receiver: if (s.receiver == Receiving) how else s.receiver,
    }
  }

  // `pull(in)`, unless `in` has demand already or is closed.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:632-633
  pure def pulled(s: State): State = if (s.sender == Sending) { ...s, asked: true } else s

  // `push(out, ...)`: the receiver got one more substream.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:677-681
  pure def pushed(s: State, content: Content): State = {
    ...s,
    outAsked: false,
    substreams: s.substreams.append({ content: content, asked: false, got: [], consumer: Consuming }),
  }

  // `handOver` for a handler that holds `first`, or nothing.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:662-675
  pure def handedOver(s: State, first: List[int]): State =
    if (s.receiver != Receiving) ended(s, GotCompletion, SawCompletion)
    else {
      val waits = not(s.outAsked)
      val open = { ...s, current: Open({ first: first, last: false, waiting: waits, cancelled: false }) }
      if (waits) open else pushed(open, Fed)
    }

  // `Split.onPush`, without a substream. No `try` stands around the predicate, which `splitWhen` does
  // not even call here.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:642-655
  pure def opened(s: State, element: Element): State =
    if (s.decision == SplitBefore or element == Plain) handedOver(s, [s.given])
    else if (element == Throws) ended({ ...s, unguarded: true }, GotPredicateFailure, SawPredicateFailure)
    else if (not(s.outAsked)) ended(s, GotPushFailure, SawCompletion)
    else handedOver(pushed(s, Single(s.given)), [])

  // `substreamSource.push`, unless the consumer has cancelled.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:693-704
  pure def delivered(s: State, cancelled: bool): State =
    if (cancelled) s else withLast(s, sub => { ...sub, asked: false, got: sub.got.append(s.given) })

  // `SubstreamHandler.onPush`, with a substream: here the strategy decides about a failure.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:729-755
  pure def continued(s: State, element: Element, cancelled: bool): State = match element {
    | Throws => if (s.strategy == Resume) pulled(s) else ended(s, GotPredicateFailure, SawPredicateFailure)
    | Plain => if (cancelled) pulled(s) else delivered(s, false)
    | Splits =>
        if (s.decision == SplitBefore) handedOver(withoutCurrent(s, SawCompletion), [s.given])
        else pulled(withoutCurrent(delivered(s, cancelled), SawCompletion))
  }

  // fraktor-added: starts the stream with one of the two operators and one strategy.
  action start(decision: Decision, strategy: Strategy): bool = all {
    state' = initialOf(decision, strategy),
    lastAction' = Start({ decision: decision, strategy: strategy }),
  }

  // fraktor-added: every operator and every strategy.
  action init: bool = {
    nondet decision = Set(SplitBefore, SplitAfter).oneOf()
    nondet strategy = Set(Stop, Resume, Restart).oneOf()
    start(decision, strategy)
  }

  // `Split.onPull`: demand on `out` takes the waiting substream, or pulls `in` when there is none.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:630-635
  action receiverAsks: bool = all {
    state.receiver == Receiving,
    not(state.outAsked),
    state' = {
      val asked = { ...state, outAsked: true, demands: state.demands + 1 }
      match state.current {
        | NoSubstream => pulled(asked)
        | Open(o) => if (o.waiting) pushed({ ...asked, current: Open({ ...o, waiting: false }) }, Fed) else asked
      }
    },
    lastAction' = ReceiverAsks,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:637-640
  action receiverCancels: bool = all {
    state.receiver == Receiving,
    state' = {
      val left = { ...state, receiver: Left, outAsked: false }
      match state.current {
        | NoSubstream => ended(left, Left, SawCompletion)
        | Open(o) => if (o.waiting or o.cancelled) ended(left, Left, SawCompletion) else left
      }
    },
    lastAction' = ReceiverCancels,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:642-655
  action senderGives(element: Element): bool = all {
    state.asked,
    state.given < MAX_GIVEN,
    state' = {
      val taken = { ...state, asked: false, given: state.given + 1 }
      match state.current {
        | NoSubstream => opened(taken, element)
        | Open(o) => continued(taken, element, o.cancelled)
      }
    },
    lastAction' = SenderGives({ element: element }),
  }

  // A first element that nobody asked for keeps the stage, also when its consumer has cancelled.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:757-763
  action senderCompletes: bool = all {
    state.sender == Sending,
    state' = {
      val done = { ...state, asked: false, sender: Completed }
      match state.current {
        | NoSubstream => ended(done, GotCompletion, SawCompletion)
        | Open(o) =>
            if (o.first == []) ended(done, GotCompletion, SawCompletion)
            else { ...done, current: Open({ ...o, last: true }) }
      }
    },
    lastAction' = SenderCompletes,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:765-768
  action senderFails: bool = all {
    state.sender == Sending,
    state' = ended({ ...state, sender: Failed }, GotSenderFailure, SawSenderFailure),
    lastAction' = SenderFails,
  }

  // `Source.single` gives its element and completes. The other source asks the stage, which gives the
  // first element or pulls `in`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:706-717
  action consumerAsks(index: int): bool = all {
    index < state.substreams.length(),
    state.substreams[index].consumer == Consuming,
    not(state.substreams[index].asked),
    state' = {
      val sub = state.substreams[index]
      match sub.content {
        | Single(element) => {
            ...state,
            substreams: state.substreams.replaceAt(index, { ...sub, got: [element], consumer: SawCompletion }),
          }
        | Fed => match state.current {
            | NoSubstream => state
            | Open(o) =>
                if (o.first == []) pulled(withLast(state, last => { ...last, asked: true }))
                else {
                  val served = {
                    ...withLast(state, last => { ...last, got: o.first }),
                    current: Open({ ...o, first: [], last: false }),
                  }
                  if (o.last) ended(served, GotCompletion, SawCompletion) else served
                }
          }
      }
    },
    lastAction' = ConsumerAsks({ index: index }),
  }

  // The strategy decides about the cancellation of a substream: `Stop` cancels the stage, and the others
  // drain what is left of the substream. It does not count whether `out` is closed.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:719-727
  action consumerCancels(index: int): bool = all {
    index < state.substreams.length(),
    state.substreams[index].consumer == Consuming,
    state' = {
      val sub = state.substreams[index]
      val left = { ...state, substreams: state.substreams.replaceAt(index, closedAs(sub, Gone)) }
      match sub.content {
        | Single(_) => left
        | Fed => match state.current {
            | NoSubstream => left
            | Open(o) =>
                if (state.sender != Sending or state.strategy == Stop) ended(left, GotCompletion, SawCompletion)
                else pulled({ ...left, current: Open({ ...o, cancelled: true }) })
          }
      }
    },
    lastAction' = ConsumerCancels({ index: index }),
  }

  // fraktor-added: nothing happens once the receiver is through, so a run of the model never blocks.
  action idle: bool = all { state.receiver != Receiving, state' = state, lastAction' = Idle }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet element = Set(Plain, Splits, Throws).oneOf()
    nondet index = 0.to(MAX_GIVEN).oneOf()
    any {
      receiverAsks,
      receiverCancels,
      senderGives(element),
      senderCompletes,
      senderFails,
      consumerAsks(index),
      consumerCancels(index),
      idle,
    }
  }

  // The strategy is not asked about an element that finds no substream, so the stage fails.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:645-655
  val failureWithoutASubstreamEndsTheStage: bool = state.unguarded implies
    (state.sender == Cancelled and state.receiver != Receiving and state.current == NoSubstream)

  // Behind `Source.single` the next substream is there at once: it waits for demand on `out`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:646-675
  val aSingleHasASubstreamBehindIt: bool = {
    val count = state.substreams.length()
    (state.receiver == Receiving and count > 0) implies match state.substreams[count - 1].content {
      | Fed => true
      | Single(_) => match state.current {
          | NoSubstream => false
          | Open(o) => o.waiting and o.first == []
        }
    }
  }

  // Demand on `out` and a substream that waits for it do not meet, and `in` rests meanwhile.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:630-635
  val aWaitingSubstreamIsTaken: bool = match state.current {
    | NoSubstream => true
    | Open(o) => o.waiting implies (not(state.outAsked) and not(state.asked) and state.receiver == Receiving)
  }

  // Only the consumer of the last substream still waits for the stage.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:684-704
  val onlyTheCurrentSubstreamIsFed: bool = state.substreams.indices().forall(i =>
    (state.substreams[i].content == Fed and state.substreams[i].consumer == Consuming) implies and {
      i == state.substreams.length() - 1,
      state.current != NoSubstream,
    })

  // No element comes twice, or before one that the sender gave earlier.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:684-755
  val elementsKeepTheirOrder: bool = state.substreams.indices().forall(i => {
    val got = state.substreams[i].got
    got.indices().forall(j => and {
      got[j] <= state.given,
      j > 0 implies got[j - 1] < got[j],
      state.substreams.indices().forall(k => (k < i and state.substreams[k].got != []) implies
        state.substreams[k].got[state.substreams[k].got.length() - 1] < got[j]),
    })
  })

  // Every end that the receiver sees is the end of the stage.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:757-768
  val theStageEndsAsOne: bool = not(Set(Receiving, Left).contains(state.receiver)) implies
    (state.current == NoSubstream and state.sender != Sending and not(state.asked))

  // Demand on `out` is never made up: without it, neither source reaches the receiver.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:872-895
  val everySubstreamWasAskedFor: bool = state.substreams.length() + (if (state.outAsked) 1 else 0) <= state.demands

  // Behind an element that failed, `in` is pulled under `Resume` alone.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:748-753
  val onlyResumeDropsAnElement: bool = match lastAction {
    | SenderGives(given) => (given.element == Throws and state.asked) implies state.strategy == Resume
    | _ => true
  }

  // The consumer of a substream that the stage feeds does not take the sender along, unless `Stop` says so.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:719-727
  val aCancelledSubstreamIsDrained: bool = match lastAction {
    | ConsumerCancels(cancelled) =>
        (state.substreams[cancelled.index].content == Fed and state.strategy != Stop) implies state.sender != Cancelled
    | _ => true
  }

  // Under `Stop` no substream is drained.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:719-727
  val stopNeverDrains: bool = match state.current {
    | NoSubstream => true
    | Open(o) => o.cancelled implies state.strategy != Stop
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:614-770
  val invariant: bool = and {
    failureWithoutASubstreamEndsTheStage,
    aSingleHasASubstreamBehindIt,
    aWaitingSubstreamIsTaken,
    onlyTheCurrentSubstreamIsFed,
    elementsKeepTheirOrder,
    theStageEndsAsOne,
    everySubstreamWasAskedFor,
    onlyResumeDropsAnElement,
    aCancelledSubstreamIsDrained,
    stopNeverDrains,
  }

  // The failure of the first element ends the stage, although the strategy resumes.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:645-655
  run firstElementThrowsUnderResumeTest = start(SplitAfter, Resume)
    .then(receiverAsks).then(senderGives(Throws))
    .expect(state.receiver == GotPredicateFailure and state.sender == Cancelled and invariant)
    .then(idle).expect(invariant)

  // With a substream the strategy is asked, and the element is dropped.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowSplitAfterSpec.scala:213-260
  run laterElementThrowsUnderResumeTest = start(SplitAfter, Resume)
    .then(receiverAsks).then(senderGives(Plain)).then(consumerAsks(0)).then(consumerAsks(0))
    .then(senderGives(Throws)).expect(state.receiver == Receiving and state.asked and invariant)
    .then(senderGives(Plain)).expect(state.substreams[0].got == [1, 3] and invariant)

  // The empty substream asks the strategy already about its first element.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:729-755
  run firstElementOfTheEmptySubstreamThrowsTest = start(SplitAfter, Resume)
    .then(receiverAsks).then(senderGives(Splits)).then(receiverAsks).then(consumerAsks(1))
    .then(senderGives(Throws)).expect(state.receiver == Receiving and state.asked and invariant)
    .then(senderGives(Plain)).expect(state.substreams[1].got == [3] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowSplitAfterSpec.scala:179-211
  run laterElementThrowsUnderStopTest = start(SplitAfter, Stop)
    .then(receiverAsks).then(senderGives(Plain)).then(consumerAsks(0)).then(consumerAsks(0))
    .then(senderGives(Throws))
    .expect(state.receiver == GotPredicateFailure and state.substreams[0].consumer == SawPredicateFailure and invariant)

  // `Restart` fails the stage as `Stop` does.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:748-753
  run laterElementThrowsUnderRestartTest = start(SplitBefore, Restart)
    .then(receiverAsks).then(senderGives(Throws)).then(consumerAsks(0)).then(consumerAsks(0))
    .then(senderGives(Throws))
    .expect(state.receiver == GotPredicateFailure and state.substreams[0].got == [1] and invariant)

  // The next substream comes with the next demand, before the sender gives another element.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:646-681
  run nextSubstreamOpensBehindASingleTest = start(SplitAfter, Stop)
    .then(receiverAsks).then(senderGives(Splits)).expect(state.substreams.length() == 1 and invariant)
    .then(receiverAsks).expect(state.substreams.length() == 2 and not(state.asked) and invariant)
    .then(consumerAsks(1)).expect(state.asked and invariant)
    .then(senderGives(Splits))
    .expect(state.substreams[1].got == [2] and state.substreams[1].consumer == SawCompletion and state.asked and invariant)
    .then(consumerAsks(0)).expect(state.substreams[0].got == [1] and invariant)

  // The receiver never sees a substream that still waits when the sender completes.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:757-763
  run senderCompletesBehindASingleTest = start(SplitAfter, Resume)
    .then(receiverAsks).then(senderGives(Splits)).then(senderCompletes)
    .expect(state.receiver == GotCompletion and state.substreams.length() == 1 and invariant)
    .then(consumerAsks(0)).expect(state.substreams[0].got == [1] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:757-763
  run emptySubstreamCompletesTest = start(SplitAfter, Resume)
    .then(receiverAsks).then(senderGives(Splits)).then(receiverAsks).then(senderCompletes)
    .expect(state.receiver == GotCompletion and state.substreams[1] == { content: Fed, asked: false, got: [], consumer: SawCompletion } and invariant)

  // `Source.single` does not depend on the stage.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:765-768
  run senderFailsBehindASingleTest = start(SplitAfter, Resume)
    .then(receiverAsks).then(senderGives(Splits)).then(receiverAsks).then(senderFails)
    .expect(state.receiver == GotSenderFailure and state.substreams[1].consumer == SawSenderFailure and invariant)
    .then(consumerAsks(0)).expect(state.substreams[0].consumer == SawCompletion and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:637-640
  run receiverLeavesBehindASingleTest = start(SplitAfter, Resume)
    .then(receiverAsks).then(senderGives(Splits)).then(receiverCancels)
    .expect(state.sender == Cancelled and invariant)
    .then(consumerCancels(0)).expect(state.substreams[0].consumer == Gone and invariant)

  // An element that splits needs demand on `out` when no substream is there.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:645-649
  run splitWithoutDemandFailsTest = start(SplitAfter, Resume)
    .then(receiverAsks).then(senderGives(Splits)).then(receiverAsks).then(consumerAsks(1))
    .then(senderGives(Splits)).expect(state.asked and not(state.outAsked) and invariant)
    .then(senderGives(Splits))
    .expect(state.receiver == GotPushFailure and state.sender == Cancelled and invariant)

  // An element that does not split waits in its substream.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:662-681
  run plainElementWaitsForDemandTest = start(SplitAfter, Resume)
    .then(receiverAsks).then(senderGives(Splits)).then(receiverAsks).then(consumerAsks(1))
    .then(senderGives(Splits)).then(senderGives(Plain))
    .expect(state.receiver == Receiving and not(state.asked) and state.substreams.length() == 2 and invariant)
    .then(receiverAsks).then(consumerAsks(2)).expect(state.substreams[2].got == [3] and invariant)

  // Without a receiver the stage still asks for the element behind the split, and ends with it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowSplitAfterSpec.scala:164-177
  run splitAfterGoesOnBehindTheReceiverTest = start(SplitAfter, Resume)
    .then(receiverAsks).then(senderGives(Plain)).then(consumerAsks(0)).then(consumerAsks(0)).then(receiverCancels)
    .then(senderGives(Splits)).expect(state.sender == Sending and state.asked and invariant)
    .then(senderGives(Plain)).expect(state.sender == Cancelled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:645-649
  run splitWithoutAReceiverEndsTheStageTest = start(SplitAfter, Resume)
    .then(receiverAsks).then(senderGives(Plain)).then(consumerAsks(0)).then(consumerAsks(0)).then(receiverCancels)
    .then(senderGives(Splits)).then(senderGives(Splits)).expect(state.sender == Cancelled and invariant)

  // A cancelled substream is drained up to the next split, also when the receiver is gone.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:719-727
  run drainsWithoutAReceiverTest = start(SplitBefore, Resume)
    .then(receiverAsks).then(senderGives(Plain)).then(consumerAsks(0)).then(receiverCancels)
    .then(consumerCancels(0)).expect(state.sender == Sending and state.asked and invariant)
    .then(senderGives(Plain)).expect(state.asked and invariant)
    .then(senderGives(Splits)).expect(state.sender == Cancelled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:621-626
  run restartDrainsTest = start(SplitAfter, Restart)
    .then(receiverAsks).then(senderGives(Splits)).then(receiverAsks).then(consumerCancels(1))
    .expect(state.asked and state.receiver == Receiving and invariant)
    .then(senderGives(Splits)).then(receiverAsks).then(senderGives(Plain))
    .expect(state.substreams.length() == 3 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowSplitAfterSpec.scala:275-281
  run stopCancelsWithASubstreamTest = start(SplitAfter, Stop)
    .then(receiverAsks).then(senderGives(Splits)).then(receiverAsks).then(consumerCancels(1))
    .expect(state.receiver == GotCompletion and state.sender == Cancelled and invariant)

  // Nobody asks for the first element of a cancelled substream, and the stage waits for that.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:757-763
  run unusedFirstElementKeepsTheStageTest = start(SplitBefore, Resume)
    .then(receiverAsks).then(senderGives(Plain)).then(consumerCancels(0)).then(senderGives(Plain))
    .then(senderCompletes).expect(state.receiver == Receiving and state.sender == Completed and invariant)
    .then(receiverCancels).expect(state.current == NoSubstream and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowSplitWhenSpec.scala:82-122
  run lastFirstElementCompletesTheStageTest = start(SplitBefore, Stop)
    .then(receiverAsks).then(senderGives(Plain)).then(senderCompletes)
    .expect(state.receiver == Receiving and invariant)
    .then(consumerAsks(0))
    .expect(state.receiver == GotCompletion and state.substreams[0].got == [1] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:693-704
  run splitWhenMovesTheElementTest = start(SplitBefore, Resume)
    .then(receiverAsks).then(senderGives(Plain)).then(consumerAsks(0)).then(consumerAsks(0))
    .then(senderGives(Splits)).expect(state.substreams[0].consumer == SawCompletion and not(state.asked) and invariant)
    .then(receiverAsks).then(consumerAsks(1)).expect(state.substreams[1].got == [2] and invariant)
}
