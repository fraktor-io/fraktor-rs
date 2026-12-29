// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// `Source.queue(bufferSize, overflowStrategy)`, as the holder of the `SourceQueueWithComplete` and the
// receiver of the stream see it: how each offer is answered, which elements arrive, and how
// `watchCompletion` ends. The buffer holds one element, and one offer may wait for room.
//
// Offers, `complete` and `fail` go through the inbox of the stage, which handles them one by one. The
// receiver acts once the inbox is empty. The stage takes both from one mailbox in order, so nothing
// else can be seen when it acts earlier.
//
// Not in the model: a buffer of size 0, more than one waiting offer, and the strategies that drop.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/QueueSource.scala:42-237
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/QueueSourceSpec.scala:52-383
// Differences: none.
module source_queue_contract {
  // fraktor-added: bound of the offers in one run of the model.
  pure val MAX_OFFERS = 4

  // fraktor-added: bound of the calls that wait in the inbox.
  pure val MAX_INBOX = 3

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/QueueSource.scala:107-123
  type Overflow = Backpressure | FailStream

  // `HolderFailure` is the argument of `fail`. Only the broken queues of the `bug` runs have
  // `AbruptTermination`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/QueueSource.scala:71-74
  type Cause = HolderFailure | BufferOverflow | StreamDetached | AbruptTermination

  // `Refused` is the `IllegalStateException` for too many concurrent offers, and `Detached` the
  // `StreamDetachedException` for an offer that the stage never handled.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/QueueSource.scala:219-228
  type Answer = Waiting | Enqueued | Dropped | QueueClosed | Overflowed | Refused | Detached

  // An offer is named by its number. When `OfferTwice` is answered, its callback makes the next offer.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/QueueSource.scala:32-35
  type Input = Offer(int) | OfferTwice(int) | Completion | Failure

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/QueueSource.scala:218
  type Watch = Watching | Done | WatchFailed(Cause)

  // `Stopped` is a receiver whose stream was stopped from outside. It sees no signal.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/QueueSource.scala:177-195
  type Receiver = Receiving | GotCompletion | GotFailure(Cause) | Left | Stopped

  // The answer of offer `n` is `answers[n - 1]`.
  // fraktor-added: one record for the two sides of the stream.
  type State = {
    overflow: Overflow,
    inbox: List[Input],
    buffer: List[int],
    pending: List[int],
    asked: bool,
    terminating: bool,
    answers: List[Answer],
    got: List[int],
    watch: Watch,
    receiver: Receiver,
  }

  // `last` tells that the inbox is empty behind the step.
  // fraktor-added: the step that a replay plays.
  type Action =
    | Start({ overflow: Overflow })
    | HolderOffers
    | HolderOffersTwice
    | HolderCompletes
    | HolderFails
    | StageHandles({ last: bool })
    | ReceiverAsks
    | ReceiverLeaves
    | ReceiverFails
    | SystemStops
    | Idle

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/QueueSource.scala:56-69
  pure def initialOf(overflow: Overflow): State = {
    overflow: overflow,
    inbox: [],
    buffer: [],
    pending: [],
    asked: false,
    terminating: false,
    answers: [],
    got: [],
    watch: Watching,
    receiver: Receiving,
  }

  // fraktor-added: offer `n` gets its answer.
  pure def answered(s: State, n: int, answer: Answer): State =
    { ...s, answers: s.answers.replaceAt(n - 1, answer) }

  // An offer goes to the inbox. A stream that is over answers at once.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/QueueSource.scala:219-228
  pure def offered(s: State): State =
    if (s.receiver == Receiving)
      { ...s, answers: s.answers.append(Waiting), inbox: s.inbox.append(Offer(s.answers.length() + 1)) }
    else { ...s, answers: s.answers.append(Detached) }

  // The callback of an answer runs in the stage. An offer from there is handled right behind the current
  // one, ahead of the inbox.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:693-703
  pure def offeredAgain(s: State): State =
    { ...s, answers: s.answers.append(Waiting), inbox: [Offer(s.answers.length() + 1)].concat(s.inbox) }

  // The offers that the stage has not handled are detached. An offer that waits for room keeps waiting.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/QueueSource.scala:219-228
  pure def ended(s: State, watch: Watch, receiver: Receiver): State = {
    ...s,
    inbox: [],
    buffer: [],
    pending: [],
    asked: false,
    answers: s.inbox.foldl(s.answers, (answers, input) => match input {
      | Offer(n) => answers.replaceAt(n - 1, Detached)
      | OfferTwice(n) => answers.replaceAt(n - 1, Detached)
      | _ => answers
    }),
    watch: watch,
    receiver: receiver,
  }

  // The buffer has no room for offer `n`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/QueueSource.scala:107-123
  pure def overflown(s: State, n: int): State =
    if (s.overflow == FailStream)
      ended(answered(s, n, Overflowed), WatchFailed(BufferOverflow), GotFailure(BufferOverflow))
    else if (s.pending == []) { ...s, pending: [n] }
    else answered(s, n, Refused)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/QueueSource.scala:127-134
  pure def offerHandled(s: State, n: int): State =
    if (s.terminating) answered(s, n, Dropped)
    else if (s.buffer != []) overflown(s, n)
    else if (s.asked) answered({ ...s, asked: false, got: s.got.append(n) }, n, Enqueued)
    else answered({ ...s, buffer: [n] }, n, Enqueued)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/QueueSource.scala:127-187
  pure def handled(s: State, input: Input): State = match input {
    | Offer(n) => offerHandled(s, n)
    | OfferTwice(n) => offeredAgain(offerHandled(s, n))
    | Completion =>
        if (s.buffer != []) { ...s, terminating: true }
        else ended(s, Done, GotCompletion)
    | Failure => ended(s, WatchFailed(HolderFailure), GotFailure(HolderFailure))
  }

  // An offer that waits gets the room of the element that leaves.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/QueueSource.scala:209-215
  pure def pulled(s: State): State =
    if (s.buffer == []) { ...s, asked: true }
    else {
      val left = { ...s, got: s.got.append(s.buffer[0]), buffer: s.pending, pending: [] }
      if (s.pending != []) answered(left, s.pending[0], Enqueued)
      else if (s.terminating) ended(left, Done, GotCompletion)
      else left
    }

  // The cause of the cancellation does not count.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/QueueSource.scala:191-195
  pure def cancelled(s: State): State = {
    val told = if (s.pending != []) answered(s, s.pending[0], QueueClosed) else s
    ended(told, Done, Left)
  }

  // fraktor-added: the numbers of the offers with `answer`.
  pure def offersWith(s: State, answer: Answer): Set[int] =
    s.answers.indices().filter(i => s.answers[i] == answer).map(i => i + 1)

  // fraktor-added: the elements of a list.
  pure def elementsOf(numbers: List[int]): Set[int] = numbers.indices().map(i => numbers[i])

  // fraktor-added: starts the stream with one strategy.
  action start(overflow: Overflow): bool = all {
    state' = initialOf(overflow),
    lastAction' = Start({ overflow: overflow }),
  }

  // fraktor-added: every strategy.
  action init: bool = {
    nondet overflow = Set(Backpressure, FailStream).oneOf()
    start(overflow)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/QueueSource.scala:219-228
  action holderOffers: bool = all {
    state.answers.length() < MAX_OFFERS,
    state.inbox.length() < MAX_INBOX,
    state' = offered(state),
    lastAction' = HolderOffers,
  }

  // The stage answers this offer when it handles it, and the callback of the answer offers again.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/QueueSource.scala:219-228
  action holderOffersTwice: bool = all {
    state.receiver == Receiving,
    state.inbox == [],
    state.buffer == [],
    state.answers.length() < MAX_OFFERS - 1,
    state' = {
      ...state,
      answers: state.answers.append(Waiting),
      inbox: [OfferTwice(state.answers.length() + 1)],
    },
    lastAction' = HolderOffersTwice,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/QueueSource.scala:229
  action holderCompletes: bool = all {
    state.inbox.length() < MAX_INBOX,
    state' = if (state.receiver == Receiving) { ...state, inbox: state.inbox.append(Completion) } else state,
    lastAction' = HolderCompletes,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/QueueSource.scala:231
  action holderFails: bool = all {
    state.inbox.length() < MAX_INBOX,
    state' = if (state.receiver == Receiving) { ...state, inbox: state.inbox.append(Failure) } else state,
    lastAction' = HolderFails,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/QueueSource.scala:127-187
  action stageHandles: bool = all {
    state.inbox != [],
    val after = handled({ ...state, inbox: state.inbox.tail() }, state.inbox[0])
    all {
      state' = after,
      lastAction' = StageHandles({ last: after.inbox == [] }),
    },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/QueueSource.scala:197-216
  action receiverAsks: bool = all {
    state.receiver == Receiving,
    state.inbox == [],
    not(state.asked),
    state' = pulled(state),
    lastAction' = ReceiverAsks,
  }

  // The receiver cancels without a failure.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/QueueSource.scala:191-195
  action receiverLeaves: bool = all {
    state.receiver == Receiving,
    state.inbox == [],
    state' = cancelled(state),
    lastAction' = ReceiverLeaves,
  }

  // A stage behind the queue fails, and its error cancels the queue.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/QueueSource.scala:191-195
  action receiverFails: bool = all {
    state.receiver == Receiving,
    state.inbox == [],
    state' = cancelled(state),
    lastAction' = ReceiverFails,
  }

  // The materializer stops while the stream runs.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/QueueSourceSpec.scala:230-237
  action systemStops: bool = all {
    state.receiver == Receiving,
    state.inbox == [],
    state' = ended(state, WatchFailed(StreamDetached), Stopped),
    lastAction' = SystemStops,
  }

  // fraktor-added: nothing happens behind the end of the stream, so a run of the model never blocks.
  action idle: bool = all {
    state.receiver != Receiving,
    state' = state,
    lastAction' = Idle,
  }

  // fraktor-added: plays `name` and leaves the state `after`, as a broken queue would.
  action bugStep(after: State, name: Action): bool = all {
    state' = after,
    lastAction' = name,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    holderOffers,
    holderOffersTwice,
    holderCompletes,
    holderFails,
    stageHandles,
    receiverAsks,
    receiverLeaves,
    receiverFails,
    systemStops,
    idle,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/QueueSourceSpec.scala:182-197
  val anOfferWaitsOnlyForRoom: bool = and {
    state.buffer.length() <= 1,
    state.pending.length() <= 1,
    state.pending != [] implies state.buffer != [],
  }

  // An offer has no answer exactly while it is in the inbox or waits for room. A failure or a stop
  // leaves at most the offer that waited for room without one.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/QueueSource.scala:219-228
  val everyOfferIsAnswered: bool =
    if (state.receiver == Receiving) {
      val inInbox = state.inbox.indices().filter(i => match state.inbox[i] {
        | Offer(_) => true
        | OfferTwice(_) => true
        | _ => false
      }).size()
      offersWith(state, Waiting).size() == inInbox + state.pending.length()
    } else {
      offersWith(state, Waiting).size() <= if (state.watch == Done) 0 else 1
    }

  // Every enqueued element arrives once, unless the stream fails or the receiver leaves.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/QueueSourceSpec.scala:52-67
  val enqueuedElementsArrive: bool = and {
    elementsOf(state.got).size() == state.got.length(),
    (state.receiver == Receiving or state.receiver == GotCompletion) implies
      offersWith(state, Enqueued) == elementsOf(state.got.concat(state.buffer)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/QueueSource.scala:177-182
  val completionWaitsForTheBuffer: bool =
    (state.terminating and state.receiver == Receiving) implies state.buffer != []

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/QueueSource.scala:71-74
  val watchTellsTheEnd: bool = match state.receiver {
    | Receiving => state.watch == Watching
    | GotFailure(cause) => state.watch == WatchFailed(cause)
    | Stopped => state.watch == WatchFailed(StreamDetached)
    | _ => state.watch == Done
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/QueueSource.scala:42-237
  val invariant: bool = and {
    anOfferWaitsOnlyForRoom,
    everyOfferIsAnswered,
    enqueuedElementsArrive,
    completionWaitsForTheBuffer,
    watchTellsTheEnd,
  }

  // The second offer waits for room, and the third is refused.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/QueueSourceSpec.scala:182-197
  run aFullBufferHoldsOneOfferBackTest = start(Backpressure)
    .then(holderOffers).then(holderOffers).then(holderOffers)
    .then(stageHandles).then(stageHandles).then(stageHandles)
    .expect(state.answers == [Enqueued, Waiting, Refused] and invariant)
    .then(receiverAsks).expect(state.answers == [Enqueued, Enqueued, Refused] and invariant)
    .then(receiverAsks).expect(state.got == [1, 2] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/QueueSourceSpec.scala:168-180
  run anOfferMeetsTheDemandTest = start(Backpressure)
    .then(receiverAsks).then(holderOffers).then(stageHandles)
    .expect(state.got == [1] and state.buffer == [] and invariant)

  // The offer from the callback comes ahead of the offer that was in the inbox before.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:1046-1050
  run anOfferFromACallbackOvertakesTheInboxTest = start(Backpressure)
    .then(holderOffersTwice).then(holderOffers)
    .then(stageHandles).then(stageHandles).then(stageHandles)
    .expect(state.answers == [Enqueued, Refused, Waiting] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/QueueSource.scala:219-228
  run anOfferFromACallbackIsHandledTest = start(Backpressure)
    .then(holderOffersTwice).then(stageHandles).then(stageHandles)
    .expect(state.answers == [Enqueued, Waiting] and invariant)
    .then(receiverAsks).then(receiverAsks).expect(state.got == [1, 2] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/QueueSourceSpec.scala:308-315
  run completionWaitsForAllElementsTest = start(Backpressure)
    .then(holderOffers).then(holderOffers).then(holderCompletes)
    .then(stageHandles).then(stageHandles).then(stageHandles)
    .expect(state.watch == Watching and invariant)
    .then(receiverAsks).expect(state.receiver == Receiving and invariant)
    .then(receiverAsks)
    .expect(state.got == [1, 2] and state.receiver == GotCompletion and state.watch == Done and invariant)
    .then(idle).expect(invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/QueueSourceSpec.scala:293-298
  run anEmptyQueueCompletesTest = start(FailStream)
    .then(holderCompletes).then(stageHandles)
    .expect(state.receiver == GotCompletion and state.watch == Done and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/QueueSourceSpec.scala:88-97
  run anOfferBehindTheCompletionIsDroppedTest = start(Backpressure)
    .then(holderOffers).then(holderCompletes).then(holderOffers)
    .then(stageHandles).then(stageHandles).then(stageHandles)
    .expect(state.answers == [Enqueued, Dropped] and invariant)
    .then(receiverAsks).expect(state.got == [1] and state.receiver == GotCompletion and invariant)

  // The overflow detaches the offer behind it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/QueueSourceSpec.scala:158-166
  run anOverflowFailsTheStreamTest = start(FailStream)
    .then(holderOffers).then(holderOffers).then(holderOffers)
    .then(stageHandles).then(stageHandles)
    .expect(state.answers == [Enqueued, Overflowed, Detached] and invariant)
    .expect(state.watch == WatchFailed(BufferOverflow) and state.receiver == GotFailure(BufferOverflow))

  // The offer that waits for room gets no answer.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/QueueSource.scala:184-186
  run aFailureOfTheHolderEndsTheStreamTest = start(Backpressure)
    .then(holderOffers).then(holderOffers).then(stageHandles).then(stageHandles)
    .then(holderFails).then(holderOffers).then(stageHandles)
    .expect(state.answers == [Enqueued, Waiting, Detached] and invariant)
    .expect(state.watch == WatchFailed(HolderFailure) and state.receiver == GotFailure(HolderFailure))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/QueueSourceSpec.scala:258-268
  run aReceiverThatLeavesClosesTheQueueTest = start(Backpressure)
    .then(holderOffers).then(holderOffers).then(stageHandles).then(stageHandles).then(receiverLeaves)
    .then(holderOffers).expect(state.answers == [Enqueued, QueueClosed, Detached] and invariant)
    .then(holderCompletes).then(holderFails).expect(state.watch == Done and invariant)

  // Unlike a `BoundedSourceQueue`, this queue does not tell why the receiver left.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/QueueSource.scala:191-195
  run aFailedReceiverClosesTheQueueTest = start(Backpressure)
    .then(holderOffers).then(holderOffers).then(stageHandles).then(stageHandles).then(receiverFails)
    .expect(state.answers == [Enqueued, QueueClosed] and state.watch == Done and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/QueueSourceSpec.scala:230-237
  run aStoppedStreamFailsTheWatchTest = start(Backpressure)
    .then(holderOffers).then(stageHandles).then(systemStops)
    .expect(state.watch == WatchFailed(StreamDetached) and invariant)
    .then(holderOffers).expect(state.answers == [Enqueued, Detached] and invariant)

  // fraktor-added: what the stage did before #3625. A stop is an abrupt termination, not a detachment.
  run bugAStopIsNoDetachmentTest = start(Backpressure)
    .then(holderOffers).then(stageHandles)
    .then(bugStep(ended(state, WatchFailed(AbruptTermination), Stopped), SystemStops))
    .expect(not(watchTellsTheEnd) and not(invariant))

  // fraktor-added: the queue takes the failure of the receiver for its own.
  run bugAFailedReceiverFailsTheWatchTest = start(Backpressure)
    .then(holderOffers).then(holderOffers).then(stageHandles).then(stageHandles)
    .then(bugStep({ ...cancelled(state), watch: WatchFailed(HolderFailure) }, ReceiverFails))
    .expect(not(watchTellsTheEnd) and not(invariant))

  // fraktor-added: a second offer waits for room.
  run bugTwoOffersWaitTest = start(Backpressure)
    .then(holderOffers).then(holderOffers).then(holderOffers).then(stageHandles).then(stageHandles)
    .then(bugStep({ ...state, inbox: [], pending: [2, 3] }, StageHandles({ last: true })))
    .expect(not(anOfferWaitsOnlyForRoom) and not(invariant))

  // fraktor-added: the offer that waits for room gets no answer.
  run bugACancellationForgetsTheWaitingOfferTest = start(Backpressure)
    .then(holderOffers).then(holderOffers).then(stageHandles).then(stageHandles)
    .then(bugStep(ended(state, Done, Left), ReceiverLeaves))
    .expect(not(everyOfferIsAnswered) and not(invariant))

  // fraktor-added: the offers in the inbox get no answer.
  run bugAStopForgetsTheInboxTest = start(FailStream)
    .then(holderOffers).then(stageHandles).then(holderOffers).then(holderOffers).then(holderOffers)
    .then(bugStep(
      ended({ ...answered(state, 2, Overflowed), inbox: [] }, WatchFailed(BufferOverflow), GotFailure(BufferOverflow)),
      StageHandles({ last: true })
    ))
    .expect(not(everyOfferIsAnswered) and not(invariant))

  // fraktor-added: the queue completes without its elements.
  run bugTheCompletionDropsTheBufferTest = start(Backpressure)
    .then(holderOffers).then(holderCompletes).then(stageHandles)
    .then(bugStep(ended(state, Done, GotCompletion), StageHandles({ last: true })))
    .expect(not(enqueuedElementsArrive) and not(invariant))

  // fraktor-added: an offer behind the completion gets no answer.
  run bugATerminatingQueueForgetsAnOfferTest = start(Backpressure)
    .then(holderOffers).then(holderCompletes).then(holderOffers).then(stageHandles).then(stageHandles)
    .then(bugStep({ ...state, inbox: [] }, StageHandles({ last: true })))
    .expect(not(everyOfferIsAnswered) and not(invariant))

  // fraktor-added: an offer from the callback gets lost.
  run bugAnOfferFromACallbackVanishesTest = start(Backpressure)
    .then(receiverAsks).then(holderOffersTwice)
    .then(bugStep(
      { ...handled({ ...state, inbox: [] }, Offer(1)), answers: [Enqueued, Waiting] },
      StageHandles({ last: true })
    ))
    .expect(not(everyOfferIsAnswered) and not(invariant))
}
