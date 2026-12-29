// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// `Source.queue(bufferSize)`, as the holder of the `BoundedSourceQueue` and the receiver of the stream
// see it: what `offer`, `complete` and `fail` answer, which elements arrive, and with which cause the
// queue is over. The first end stays, and every later `offer` answers with it.
//
// The queue answers at once. The stage runs later, so `due` says that it has not run since the last
// call on the queue, and `stageRuns` lets it run. The receiver acts once the stage has run. The stage
// takes both from one mailbox in order, so nothing else can be seen when it acts earlier.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/BoundedSourceQueue.scala:29-183, stream/src/main/scala/org/apache/pekko/stream/BoundedSourceQueue.scala:25-57
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/BoundedSourceQueueSpec.scala:36-268
// Differences: none.
module bounded_queue_contract {
  // fraktor-added: the buffer size of the model.
  pure val BUFFER_SIZE = 2

  // fraktor-added: bound of the elements that the queue accepts in one run of the model.
  pure val MAX_ACCEPTED = 3

  // `QueueFailure` is the argument of `fail`, and `StreamFailure` the error of a stage behind the queue.
  // Only the broken queues of the `bug` runs have `StreamCancelled`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/BoundedSourceQueue.scala:64-74
  type Cause = QueueFailure | StreamFailure | NoMoreElementsNeeded | StreamDetached | StreamCancelled

  // What the queue holds as its end.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/BoundedSourceQueue.scala:30-33
  type Outcome = Open | Closed | Failed(Cause)

  // The answer of the last `offer`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/QueueOfferResult.scala:23-81
  type Answer = NotOffered | Enqueued | Dropped | QueueClosed | Failure(Cause)

  // The answer of the last `complete` or `fail`. `Refused` is the `IllegalStateException`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/BoundedSourceQueue.scala:133-147
  type Call = NotCalled | Accepted | Refused

  // fraktor-added: who ended the queue first.
  type EndedBy = Nobody | CompleteCall | FailCall | ReceiverLeft | ReceiverFailure | SystemStop

  // `Stopped` is a receiver whose stream was stopped from outside. It sees no signal.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/BoundedSourceQueue.scala:103-111
  type Receiver = Receiving | GotCompletion | GotFailure(Cause) | Left | Stopped

  // `size` counts the elements in the buffer. The elements are numbered in the order of acceptance.
  // fraktor-added: one record for the two sides of the stream.
  type State = {
    size: int,
    accepted: int,
    got: List[int],
    asked: bool,
    due: bool,
    outcome: Outcome,
    endedBy: EndedBy,
    answer: Answer,
    call: Call,
    receiver: Receiver,
  }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Start
    | Offer
    | HolderCompletes
    | HolderFails
    | StageRuns
    | ReceiverAsks
    | ReceiverLeaves
    | ReceiverFails
    | SystemStops
    | Idle

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/BoundedSourceQueue.scala:51-52
  pure val initial: State = {
    size: 0,
    accepted: 0,
    got: [],
    asked: false,
    due: false,
    outcome: Open,
    endedBy: Nobody,
    answer: NotOffered,
    call: NotCalled,
    receiver: Receiving,
  }

  // The result that `offer` returns once the queue is over.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/BoundedSourceQueue.scala:117-131
  pure def offered(s: State): State = match s.outcome {
    | Open =>
        if (s.size < BUFFER_SIZE) { ...s, size: s.size + 1, accepted: s.accepted + 1, answer: Enqueued, due: true }
        else { ...s, answer: Dropped }
    | Closed => { ...s, answer: QueueClosed }
    | Failed(cause) => { ...s, answer: Failure(cause) }
  }

  // Only the first end counts.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/BoundedSourceQueue.scala:153-160
  pure def done(s: State, outcome: Outcome, by: EndedBy): State =
    if (s.outcome == Open) { ...s, outcome: outcome, endedBy: by } else s

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/BoundedSourceQueue.scala:133-147
  pure def called(s: State, outcome: Outcome, by: EndedBy): State =
    if (s.outcome == Open) { ...done(s, outcome, by), call: Accepted, due: true }
    else { ...s, call: Refused }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/BoundedSourceQueue.scala:69-74
  pure def stopped(s: State, receiver: Receiver): State =
    { ...s, size: 0, asked: false, due: false, receiver: receiver }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/BoundedSourceQueue.scala:87-101
  pure def pushed(s: State): State =
    if (s.asked and s.size > 0)
      { ...s, size: s.size - 1, got: s.got.append(s.got.length() + 1), asked: false }
    else s

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/BoundedSourceQueue.scala:84-113
  pure def ran(s: State): State = match s.outcome {
    | Open => { ...pushed(s), due: false }
    | Closed => {
        val drained = pushed(s)
        if (drained.size == 0) stopped(drained, GotCompletion) else { ...drained, due: false }
      }
    | Failed(cause) => stopped(s, GotFailure(cause))
  }

  // The end that `by` gives the queue, told without the steps of the model.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/BoundedSourceQueue.scala:64-74
  pure def outcomeOf(by: EndedBy): Outcome = match by {
    | Nobody => Open
    | CompleteCall => Closed
    | FailCall => Failed(QueueFailure)
    | ReceiverLeft => Failed(NoMoreElementsNeeded)
    | ReceiverFailure => Failed(StreamFailure)
    | SystemStop => Failed(StreamDetached)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/BoundedSourceQueue.scala:51-52
  action init: bool = all { state' = initial, lastAction' = Start }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/BoundedSourceQueue.scala:117-131
  action offer: bool = all {
    state.accepted < MAX_ACCEPTED or state.outcome != Open or state.size == BUFFER_SIZE,
    state' = offered(state),
    lastAction' = Offer,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/BoundedSourceQueue.scala:133-138
  action holderCompletes: bool = all {
    state' = called(state, Closed, CompleteCall),
    lastAction' = HolderCompletes,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/BoundedSourceQueue.scala:142-147
  action holderFails: bool = all {
    state' = called(state, Failed(QueueFailure), FailCall),
    lastAction' = HolderFails,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/BoundedSourceQueue.scala:57-60
  action stageRuns: bool = all {
    state.due,
    state' = ran(state),
    lastAction' = StageRuns,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/BoundedSourceQueue.scala:62
  action receiverAsks: bool = all {
    state.receiver == Receiving,
    not(state.due),
    not(state.asked),
    state' = ran({ ...state, asked: true }),
    lastAction' = ReceiverAsks,
  }

  // The receiver cancels without a failure.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/BoundedSourceQueue.scala:64-67
  action receiverLeaves: bool = all {
    state.receiver == Receiving,
    not(state.due),
    state' = stopped(done(state, Failed(NoMoreElementsNeeded), ReceiverLeft), Left),
    lastAction' = ReceiverLeaves,
  }

  // A stage behind the queue fails, and its error cancels the queue.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/BoundedSourceQueueSpec.scala:124-133
  action receiverFails: bool = all {
    state.receiver == Receiving,
    not(state.due),
    state' = stopped(done(state, Failed(StreamFailure), ReceiverFailure), Left),
    lastAction' = ReceiverFails,
  }

  // The materializer stops while the stream runs.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/BoundedSourceQueue.scala:69-74
  action systemStops: bool = all {
    state.receiver == Receiving,
    not(state.due),
    state' = stopped(done(state, Failed(StreamDetached), SystemStop), Stopped),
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
    offer,
    holderCompletes,
    holderFails,
    stageRuns,
    receiverAsks,
    receiverLeaves,
    receiverFails,
    systemStops,
    idle,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/BoundedSourceQueueSpec.scala:60-77
  val bufferIsBounded: bool = state.size <= BUFFER_SIZE

  // An offer wakes a stage whose receiver waits.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/BoundedSourceQueueSpec.scala:213-215
  val noElementWaitsForAWakeUp: bool = (state.asked and not(state.due)) implies state.size == 0

  // Every accepted element arrives, unless the stream fails or the receiver leaves.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/BoundedSourceQueueSpec.scala:135
  val acceptedElementsArrive: bool =
    (state.receiver == Receiving or state.receiver == GotCompletion) implies
      state.accepted == state.got.length() + state.size

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/BoundedSourceQueue.scala:69-71
  val anEndedStreamKeepsNoElement: bool = state.receiver != Receiving implies state.size == 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/BoundedSourceQueue.scala:64-74
  val theFirstEndTellsItsCause: bool = state.outcome == outcomeOf(state.endedBy)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/BoundedSourceQueue.scala:130
  val offersAnswerWithTheEnd: bool = match state.answer {
    | QueueClosed => state.outcome == Closed
    | Failure(cause) => state.outcome == Failed(cause)
    | _ => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/BoundedSourceQueue.scala:103-111
  val theReceiverSeesTheEnd: bool = match state.receiver {
    | GotCompletion => state.endedBy == CompleteCall
    | GotFailure(cause) => state.endedBy == FailCall and cause == QueueFailure
    | _ => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/BoundedSourceQueue.scala:29-183
  val invariant: bool = and {
    bufferIsBounded,
    noElementWaitsForAWakeUp,
    acceptedElementsArrive,
    anEndedStreamKeepsNoElement,
    theFirstEndTellsItsCause,
    offersAnswerWithTheEnd,
    theReceiverSeesTheEnd,
  }

  // The first offer wakes the stage. The two behind it stay in the buffer, and the last one is dropped.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/BoundedSourceQueueSpec.scala:39-77
  run anOfferWakesTheStageTest = init
    .then(receiverAsks).then(offer).then(stageRuns)
    .expect(state.got == [1] and state.size == 0 and invariant)
    .then(offer).then(offer).then(offer)
    .expect(state.answer == Dropped and state.size == 2 and invariant)
    .then(stageRuns).then(receiverAsks)
    .expect(state.got == [1, 2] and state.size == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/BoundedSourceQueueSpec.scala:83-90
  run aCompletedQueueDrainsTest = init
    .then(offer).then(offer).then(holderCompletes).then(holderCompletes).expect(state.call == Refused and invariant)
    .then(offer).expect(state.answer == QueueClosed and invariant)
    .then(stageRuns).then(receiverAsks).expect(state.got == [1] and state.receiver == Receiving and invariant)
    .then(receiverAsks)
    .expect(state.got == [1, 2] and state.receiver == GotCompletion and invariant)
    .then(idle).expect(invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/BoundedSourceQueueSpec.scala:101-110
  run anEmptyQueueCompletesWithoutDemandTest = init
    .then(holderCompletes).then(stageRuns).then(offer)
    .expect(state.answer == QueueClosed and state.receiver == GotCompletion and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/BoundedSourceQueueSpec.scala:92-122
  run aFailedQueueDropsItsElementsTest = init
    .then(offer).then(offer).then(holderFails).then(offer)
    .expect(state.answer == Failure(QueueFailure) and invariant)
    .then(stageRuns)
    .expect(state.size == 0 and state.receiver == GotFailure(QueueFailure) and invariant)
    .then(holderFails).then(holderCompletes).then(offer)
    .expect(state.call == Refused and state.answer == Failure(QueueFailure) and invariant)

  // The failure overtakes an element whose receiver waits.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/BoundedSourceQueue.scala:84-111
  run aFailureOvertakesAnOfferTest = init
    .then(receiverAsks).then(offer).then(holderFails).then(stageRuns)
    .expect(state.got == [] and state.receiver == GotFailure(QueueFailure) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/BoundedSourceQueueSpec.scala:124-133
  run aFailedStreamTellsItsCauseTest = init
    .then(offer).then(stageRuns).then(receiverFails)
    .expect(state.outcome == Failed(StreamFailure) and state.size == 0 and invariant)
    .then(offer).expect(state.answer == Failure(StreamFailure) and invariant)
    .then(holderCompletes).then(holderFails)
    .expect(state.call == Refused and state.outcome == Failed(StreamFailure) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/BoundedSourceQueue.scala:64-67
  run aReceiverThatLeavesIsNoFailureTest = init
    .then(offer).then(stageRuns).then(receiverLeaves).then(offer)
    .expect(state.answer == Failure(NoMoreElementsNeeded) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/BoundedSourceQueue.scala:153-160
  run aClosedQueueStaysClosedTest = init
    .then(offer).then(holderCompletes).then(stageRuns).then(receiverFails).then(offer)
    .expect(state.answer == QueueClosed and state.size == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/BoundedSourceQueue.scala:69-74
  run aStoppedStreamIsDetachedTest = init
    .then(offer).then(stageRuns).then(systemStops).then(offer)
    .expect(state.answer == Failure(StreamDetached) and state.size == 0 and invariant)

  // fraktor-added: what #3625 was. The error of the stream becomes the message `Stream cancelled`.
  run bugAFailureLosesItsCauseTest = init
    .then(offer).then(stageRuns)
    .then(bugStep(stopped(done(state, Failed(StreamCancelled), ReceiverFailure), Left), ReceiverFails))
    .expect(not(theFirstEndTellsItsCause) and not(invariant))

  // fraktor-added: the same for a receiver that needs no more elements.
  run bugAReceiverThatLeavesLosesItsCauseTest = init
    .then(offer).then(stageRuns)
    .then(bugStep(stopped(done(state, Failed(StreamCancelled), ReceiverLeft), Left), ReceiverLeaves))
    .expect(not(theFirstEndTellsItsCause) and not(invariant))

  // fraktor-added: a stop looks like a receiver that needs no more elements.
  run bugAStopIsNoDetachmentTest = init
    .then(offer).then(stageRuns)
    .then(bugStep(stopped(done(state, Failed(NoMoreElementsNeeded), SystemStop), Stopped), SystemStops))
    .expect(not(theFirstEndTellsItsCause) and not(invariant))

  // fraktor-added: the cancellation replaces the completion.
  run bugTheLastEndCountsTest = init
    .then(offer).then(holderCompletes).then(stageRuns)
    .then(bugStep(stopped({ ...state, outcome: Failed(StreamFailure) }, Left), ReceiverFails))
    .expect(not(theFirstEndTellsItsCause) and not(invariant))

  // fraktor-added: a full queue takes one more element.
  run bugTheBufferGrowsTest = init
    .then(offer).then(offer)
    .then(bugStep({ ...state, size: state.size + 1, accepted: state.accepted + 1, answer: Enqueued }, Offer))
    .expect(not(bufferIsBounded) and not(invariant))

  // fraktor-added: the stage wakes up, and pushes nothing.
  run bugAWakeUpPushesNothingTest = init
    .then(receiverAsks).then(offer).then(bugStep({ ...state, due: false }, StageRuns))
    .expect(not(noElementWaitsForAWakeUp) and not(invariant))

  // fraktor-added: the queue completes without its elements.
  run bugACompletionDropsTheBufferTest = init
    .then(offer).then(offer).then(holderCompletes).then(bugStep(stopped(state, GotCompletion), StageRuns))
    .expect(not(acceptedElementsArrive) and not(invariant))

  // fraktor-added: a failed queue keeps its elements.
  run bugAFailureKeepsTheBufferTest = init
    .then(offer).then(offer).then(holderFails)
    .then(bugStep({ ...stopped(state, GotFailure(QueueFailure)), size: state.size }, StageRuns))
    .expect(not(anEndedStreamKeepsNoElement) and not(invariant))
}
