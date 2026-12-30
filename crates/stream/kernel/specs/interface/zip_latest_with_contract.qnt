// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What the senders and the receiver of `ZipLatestWith(zipper, eagerComplete)` see. The receiver gets what the
// zipper makes of the latest element of each input, at most once for each new element, and nothing before every
// input has given one. An element that nobody asked for in time is replaced by the next one of its input.
//
// An input that completes without an element ends the stream at once. Behind its elements, the first completion
// ends an eager stream and the last one any other, after the row that still waits.
//
// The operator does not look at the supervision strategy: a zipper that fails ends the stream under each one.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/ZipLatestWithApply.scala.template:20-136, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1166-1187, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:3322-3376
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphZipLatestWithSpec.scala:25-325, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphZipLatestSpec.scala:30-307
// Differences: none.
module zip_latest_with_contract {
  // fraktor-added: the inputs that a run can have.
  pure val INPUTS = Set(0, 1, 2)

  // fraktor-added: bound of the elements that one input gives.
  pure val MAX_GIVEN = 3

  // fraktor-added: number of a row that no run reaches, so the zipper never fails.
  pure val NEVER = 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/Supervision.scala:23-61
  type Strategy = Stop | Resume | Restart

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/ZipLatestWithApply.scala.template:95-131
  type Receiver = Receiving | GotCompletion | GotSenderFailure | GotCallbackFailure | Left

  // fraktor-added: one record for the operator and its neighbours. `asks` are the inputs with a demand, `given`
  // counts the elements of each input, `gone` are the inputs that ended by themselves, and `cancelled` those that
  // the operator cancelled. `fresh` says that an element came since the last row, and `row` is that row.
  type State = {
    inputs: Set[int],
    eager: bool,
    failsAt: int,
    asks: Set[int],
    given: int -> int,
    gone: Set[int],
    broke: bool,
    cancelled: Set[int],
    demanded: bool,
    fresh: bool,
    rows: int,
    row: List[int],
    receiver: Receiver,
  }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Start({ inputs: Set[int], eager: bool, strategy: Strategy, failsAt: int })
    | ReceiverAsks
    | ReceiverCancels
    | SenderGives({ input: int })
    | SenderGivesLast({ input: int })
    | SenderCompletes({ input: int })
    | SenderFails({ input: int })

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/ZipLatestWithApply.scala.template:67-70
  pure def initialOf(inputs: Set[int], eager: bool, failsAt: int): State = {
    inputs: inputs,
    eager: eager,
    failsAt: failsAt,
    asks: inputs,
    given: INPUTS.mapBy(_ => 0),
    gone: Set(),
    broke: false,
    cancelled: Set(),
    demanded: false,
    fresh: false,
    rows: 0,
    row: [],
    receiver: Receiving,
  }

  // The latest element of every input: input `i` gives `10 * i + n` as its element number `n`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/ZipLatestWithApply.scala.template:97
  pure def latest(inputs: Set[int], given: int -> int): List[int] =
    if (inputs.contains(2)) [given.get(0), 10 + given.get(1), 20 + given.get(2)]
    else [given.get(0), 10 + given.get(1)]

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/ZipLatestWithApply.scala.template:93
  pure def hasAllValues(inputs: Set[int], given: int -> int): bool = inputs.forall(i => given.get(i) > 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/ZipLatestWithApply.scala.template:128-129
  pure def willShutDown(s: State, gone: Set[int]): bool = if (s.eager) gone != Set() else gone == s.inputs

  // An element or a demand has come. A row leaves if the receiver waits for one and has not seen the latest
  // elements. `asks` are the inputs with a demand if none leaves, and every open input has one behind a row.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/ZipLatestWithApply.scala.template:75-124
  pure def signalled(s: State, given: int -> int, gone: Set[int], asks: Set[int], demanded: bool, fresh: bool): State = {
    val leaves = demanded and fresh and hasAllValues(s.inputs, given)
    val fails = leaves and s.rows + 1 == s.failsAt
    val ends = fails or (leaves and willShutDown(s, gone))
    {
      inputs: s.inputs,
      eager: s.eager,
      failsAt: s.failsAt,
      asks: if (ends) Set() else if (leaves) s.inputs.exclude(gone) else asks,
      given: given,
      gone: gone,
      broke: false,
      cancelled: if (ends) s.inputs.exclude(gone) else Set(),
      demanded: demanded and not(leaves),
      fresh: fresh and not(leaves),
      rows: if (leaves and not(fails)) s.rows + 1 else s.rows,
      row: if (leaves and not(fails)) latest(s.inputs, given) else s.row,
      receiver: if (fails) GotCallbackFailure else if (ends) GotCompletion else Receiving,
    }
  }

  // A neighbour has left, and the receiver sees `receiver`. The end of the stream closes all ports.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/ZipLatestWithApply.scala.template:126-131
  pure def parted(s: State, gone: Set[int], broke: bool, receiver: Receiver): State = {
    inputs: s.inputs,
    eager: s.eager,
    failsAt: s.failsAt,
    asks: if (receiver == Receiving) s.asks.exclude(gone) else Set(),
    given: s.given,
    gone: gone,
    broke: broke,
    cancelled: if (receiver == Receiving) Set() else s.inputs.exclude(gone),
    demanded: s.demanded and receiver == Receiving,
    fresh: s.fresh,
    rows: s.rows,
    row: s.row,
    receiver: receiver,
  }

  // fraktor-added: starts the stream. Only the replay needs the strategy, because no step depends on it.
  action start(inputs: Set[int], eager: bool, strategy: Strategy, failsAt: int): bool = all {
    state' = initialOf(inputs, eager, failsAt),
    lastAction' = Start({ inputs: inputs, eager: eager, strategy: strategy, failsAt: failsAt }),
  }

  // fraktor-added: two and three inputs, both ways to complete, and a zipper that may fail.
  action init: bool = {
    nondet inputs = Set(Set(0, 1), INPUTS).oneOf()
    nondet eager = Set(true, false).oneOf()
    nondet failsAt = Set(NEVER, 1, 2).oneOf()
    start(inputs, eager, Resume, failsAt)
  }

  // A demand asks every open input again, also one whose latest element has not left yet.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/ZipLatestWithApply.scala.template:75-86
  action receiverAsks: bool = all {
    state.receiver == Receiving,
    not(state.demanded),
    state' = signalled(state, state.given, state.gone, state.inputs.exclude(state.gone), true, state.fresh),
    lastAction' = ReceiverAsks,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2154-2157
  action receiverCancels: bool = all {
    state.receiver == Receiving,
    state' = parted(state, state.gone, false, Left),
    lastAction' = ReceiverCancels,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/ZipLatestWithApply.scala.template:113-124
  action senderGives(input: int): bool = all {
    state.asks.contains(input),
    state.given.get(input) < MAX_GIVEN,
    state' = signalled(state, state.given.setBy(input, n => n + 1), state.gone, state.asks.exclude(Set(input)),
      state.demanded, true),
    lastAction' = SenderGives({ input: input }),
  }

  // The sender gives an element and completes at once.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/ZipLatestWithApply.scala.template:113-131
  action senderGivesLast(input: int): bool = all {
    state.asks.contains(input),
    state.given.get(input) < MAX_GIVEN,
    state' = signalled(state, state.given.setBy(input, n => n + 1), state.gone.union(Set(input)),
      state.asks.exclude(Set(input)), state.demanded, true),
    lastAction' = SenderGivesLast({ input: input }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/ZipLatestWithApply.scala.template:126-131
  action senderCompletes(input: int): bool = {
    val gone = state.gone.union(Set(input))
    val isEmpty = state.given.get(input) == 0
    val isOver = willShutDown(state, gone) and not(state.fresh)
    all {
      state.receiver == Receiving,
      state.inputs.exclude(state.gone).contains(input),
      state' = parted(state, gone, false, if (isEmpty or isOver) GotCompletion else Receiving),
      lastAction' = SenderCompletes({ input: input }),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2134
  action senderFails(input: int): bool = all {
    state.receiver == Receiving,
    state.inputs.exclude(state.gone).contains(input),
    state' = parted(state, state.gone.union(Set(input)), true, GotSenderFailure),
    lastAction' = SenderFails({ input: input }),
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet input = INPUTS.oneOf()
    any {
      receiverAsks,
      receiverCancels,
      senderGives(input),
      senderGivesLast(input),
      senderCompletes(input),
      senderFails(input),
    }
  }

  // `No element is emitted until at least one element from each Source becomes available`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1174
  val rowsNeedEveryInput: bool = state.rows > 0 implies hasAllValues(state.inputs, state.given)

  // The receiver has the latest elements unless a newer one waits for its demand.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1174-1176
  val rowsAreTheLatest: bool =
    (state.receiver == Receiving and not(state.fresh) and hasAllValues(state.inputs, state.given)) implies
      state.row == latest(state.inputs, state.given)

  // A row takes a new element, so the receiver never gets the same elements twice.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphZipLatestSpec.scala:73-104
  val everyRowTakesANewElement: bool =
    state.rows <= state.given.get(0) + state.given.get(1) + state.given.get(2)
      - (if (state.fresh) 1 else 0)

  // `Emits when all of the inputs have at least an element available, and then each time an element becomes
  // available on either of the inputs`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1178-1179
  val newElementsLeaveOnDemand: bool =
    (state.receiver == Receiving and state.demanded and state.fresh) implies
      not(hasAllValues(state.inputs, state.given))

  // `Backpressures when downstream backpressures`: an input without a demand holds an element for the next row.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1181
  val seenInputsAreAsked: bool = state.receiver == Receiving implies and {
    not(state.fresh) implies state.asks == state.inputs.exclude(state.gone),
    state.inputs.exclude(state.gone).exclude(state.asks).forall(i => state.given.get(i) > 0),
  }

  // `The combined stream completes immediately if some upstreams have already completed while some upstreams did
  // not emitted any value yet`, which concerns the upstreams without a value.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1168-1169
  val noStreamOutlivesAnEmptyInput: bool =
    state.receiver == Receiving implies state.gone.forall(i => state.given.get(i) > 0)

  // The stream goes on behind the completion that ends it only while a row waits.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1170-1172
  val completionWaitsOnlyForARow: bool =
    (state.receiver == Receiving and willShutDown(state, state.gone)) implies state.fresh

  // The stream completes for the inputs that completed, and not before the row that waits has left.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1170-1172
  val completionLosesNoRow: bool = state.receiver == GotCompletion implies
    (state.gone.exists(i => state.given.get(i) == 0) or (willShutDown(state, state.gone) and not(state.fresh)))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphZipLatestWithSpec.scala:207-221
  val failureEndsAtOnce: bool = state.receiver == GotSenderFailure iff state.broke

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:925-967
  val endCancelsTheRest: bool = if (state.receiver == Receiving) state.cancelled == Set() else and {
    state.asks == Set(),
    state.cancelled == state.inputs.exclude(state.gone),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/ZipLatestWithApply.scala.template:20-136
  val invariant: bool = and {
    rowsNeedEveryInput,
    rowsAreTheLatest,
    everyRowTakesANewElement,
    newElementsLeaveOnDemand,
    seenInputsAreAsked,
    noStreamOutlivesAnEmptyInput,
    completionWaitsOnlyForARow,
    completionLosesNoRow,
    failureEndsAtOnce,
    endCancelsTheRest,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphZipLatestWithSpec.scala:52-86
  run everyNewElementMakesARowTest = start(Set(0, 1), true, Stop, NEVER)
    .then(senderGives(1)).then(receiverAsks).then(senderGives(0)).expect(state.row == [1, 11] and invariant)
    .then(receiverAsks).then(senderGives(0)).expect(state.row == [2, 11] and invariant)
    .then(senderGives(1)).expect(state.rows == 2 and state.asks == Set(0) and invariant)
    .then(receiverAsks).expect(state.row == [2, 12] and invariant)
    .then(senderCompletes(1))
    .expect(state.receiver == GotCompletion and state.rows == 3 and state.cancelled == Set(0) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/ZipLatestWithApply.scala.template:83-85
  run aNewerElementReplacesTheOldTest = start(Set(0, 1), true, Stop, NEVER)
    .then(senderGives(0)).expect(state.asks == Set(1) and invariant)
    .then(receiverAsks).then(senderGives(0)).then(senderGives(1))
    .expect(state.rows == 1 and state.row == [2, 11] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/ZipLatestWithApply.scala.template:75-86
  run elementsWithoutADemandShareARowTest = start(INPUTS, true, Stop, NEVER)
    .then(receiverAsks).then(senderGives(2)).then(senderGives(1)).then(senderGives(0))
    .then(senderGives(0)).then(senderGives(2)).expect(state.rows == 1 and state.asks == Set(1) and invariant)
    .then(receiverAsks).expect(state.rows == 2 and state.row == [2, 11, 22] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphZipLatestSpec.scala:73-87
  run theSameElementsLeaveOnceTest = start(Set(0, 1), true, Stop, NEVER)
    .then(receiverAsks).then(senderGives(0)).then(senderGives(1))
    .then(receiverAsks).expect(state.rows == 1 and state.demanded and invariant)
    .then(senderCompletes(0)).expect(state.receiver == GotCompletion and state.rows == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphZipLatestWithSpec.scala:162-185
  run eagerCompletionWaitsForTheRowTest = start(Set(0, 1), true, Stop, NEVER)
    .then(senderGives(1)).then(senderGives(0)).then(senderCompletes(0)).expect(state.receiver == Receiving and invariant)
    .then(receiverAsks)
    .expect(state.receiver == GotCompletion and state.row == [1, 11] and state.cancelled == Set(1) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphZipLatestWithSpec.scala:223-250
  run theLastElementsMakeARowTest = start(INPUTS, true, Stop, NEVER)
    .then(senderGivesLast(0)).then(senderGivesLast(1)).then(receiverAsks)
    .expect(state.receiver == Receiving and state.asks == Set(2) and invariant)
    .then(senderGivesLast(2))
    .expect(state.receiver == GotCompletion and state.row == [1, 11, 21] and state.cancelled == Set() and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphZipLatestWithSpec.scala:121-160
  run theLastCompletionEndsTheStreamTest = start(Set(0, 1), false, Stop, NEVER)
    .then(senderGives(0)).then(senderGives(1)).then(receiverAsks)
    .then(senderCompletes(1)).expect(state.receiver == Receiving and state.asks == Set(0) and invariant)
    .then(senderGives(0)).then(receiverAsks).expect(state.row == [2, 11] and invariant)
    .then(senderCompletes(0)).expect(state.receiver == GotCompletion and state.rows == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/ZipLatestWithApply.scala.template:95-100
  run theLastRowOutlivesEveryInputTest = start(Set(0, 1), false, Stop, NEVER)
    .then(senderGivesLast(0)).then(senderGivesLast(1))
    .expect(state.receiver == Receiving and state.asks == Set() and invariant)
    .then(receiverAsks).expect(state.receiver == GotCompletion and state.row == [1, 11] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphZipLatestWithSpec.scala:189-205
  run anEmptyInputEndsTheStreamTest = start(Set(0, 1), true, Stop, NEVER)
    .then(receiverAsks).then(senderGives(0)).then(senderCompletes(1))
    .expect(state.receiver == GotCompletion and state.rows == 0 and state.cancelled == Set(0) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/ZipLatestWithApply.scala.template:127
  run anEmptyInputEndsAPatientStreamTest = start(INPUTS, false, Stop, NEVER)
    .then(senderGives(0)).then(senderCompletes(2))
    .expect(state.receiver == GotCompletion and state.rows == 0 and state.cancelled == Set(0, 1) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphZipLatestWithSpec.scala:207-221
  run aFailureLosesTheWaitingRowTest = start(Set(0, 1), false, Resume, NEVER)
    .then(senderGives(0)).then(senderGives(1)).then(senderFails(1))
    .expect(state.receiver == GotSenderFailure and state.rows == 0 and state.cancelled == Set(0) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1185
  run theReceiverCancelsTheOpenInputsTest = start(INPUTS, false, Stop, NEVER)
    .then(senderGivesLast(1)).then(receiverCancels)
    .expect(state.receiver == Left and state.cancelled == Set(0, 2) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphZipLatestWithSpec.scala:88-119
  run aFailedZipperEndsTheStreamTest = start(Set(0, 1), true, Stop, 2)
    .then(receiverAsks).then(senderGives(0)).then(senderGives(1)).then(receiverAsks).then(senderGives(1))
    .expect(state.receiver == GotCallbackFailure and state.row == [1, 11] and state.cancelled == Set(0, 1) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/ZipLatestWithApply.scala.template:95-100
  run resumeDoesNotSaveTheStreamTest = start(Set(0, 1), true, Resume, 1)
    .then(senderGives(0)).then(senderGives(1)).then(receiverAsks)
    .expect(state.receiver == GotCallbackFailure and state.rows == 0 and state.cancelled == Set(0, 1) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/ZipLatestWithApply.scala.template:95-100
  run restartDoesNotSaveTheStreamTest = start(Set(0, 1), false, Restart, 1)
    .then(receiverAsks).then(senderGives(0)).then(senderGivesLast(1))
    .expect(state.receiver == GotCallbackFailure and state.rows == 0 and state.cancelled == Set(0) and invariant)
}
