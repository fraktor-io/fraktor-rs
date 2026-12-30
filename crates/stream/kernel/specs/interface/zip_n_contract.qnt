// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What the senders and the receiver of `ZipN(n)` and `ZipWithN(zipper)(n)` see: every row takes one element
// from each input, in the order of the inputs, and the receiver gets the row itself or what the zipper makes
// of it. An input is asked again when its element has left, and not before.
//
// The stream ends at once when an input completes that holds no element. An input that completes behind an
// element that still waits ends the stream after the row of that element.
//
// The zipper of `ZipWithN` puts the size of the row behind the row, and fails for one row of the run, under
// each directive of the supervision strategy.
//
// `ZipN` has no lower bound for `n`: without an input every demand gets an empty row.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1240-1362, stream/src/main/scala/org/apache/pekko/stream/UniformFanInShape.scala:29-45
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphZipNSpec.scala:27-243, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphZipWithNSpec.scala:27-219
// Differences: none.
module zip_n_contract {
  // fraktor-added: the inputs that a run can have.
  pure val INPUTS = Set(0, 1, 2)

  // fraktor-added: bound of the rows in one run of the model.
  pure val MAX_ROWS = 3

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1293
  type Operator = ZipN | ZipWithN

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/Supervision.scala:23-61
  type Strategy = Stop | Resume | Restart

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1310-1349
  type Receiver = Receiving | GotCompletion | GotSenderFailure | GotCallbackFailure | Left

  // fraktor-added: one record for the operator and its neighbours. `asks` are the inputs with a demand,
  // `gone` those whose sender completed or failed by itself, `failed` those that failed, and `cancelled` those
  // that the operator cancelled. `waiting` are the inputs whose element waits, or was lost at the end.
  type State = {
    operator: Operator,
    inputs: Set[int],
    strategy: Strategy,
    failsAt: int,
    asks: Set[int],
    waiting: Set[int],
    gone: Set[int],
    failed: Set[int],
    cancelled: Set[int],
    demanded: bool,
    rows: int,
    got: List[List[int]],
    receiver: Receiver,
  }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Start({ operator: Operator, inputs: Set[int], strategy: Strategy, failsAt: int })
    | ReceiverAsks
    | ReceiverCancels
    | SenderGives({ input: int })
    | SenderGivesLast({ input: int })
    | SenderCompletes({ input: int })
    | SenderFails({ input: int })
    | Idle

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // The stream has just started, and every input is asked.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1331-1333
  pure def initialOf(operator: Operator, inputs: Set[int], strategy: Strategy, failsAt: int): State = {
    operator: operator,
    inputs: inputs,
    strategy: strategy,
    failsAt: failsAt,
    asks: inputs,
    waiting: Set(),
    gone: Set(),
    failed: Set(),
    cancelled: Set(),
    demanded: false,
    rows: 0,
    got: [],
    receiver: Receiving,
  }

  // The elements of row `row`: input `i` gives `10 * i + row` as its element number `row`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1312
  pure def elementsOf(inputs: Set[int], row: int): List[int] =
    if (inputs.contains(2)) [row, 10 + row, 20 + row]
    else if (inputs.contains(1)) [row, 10 + row]
    else if (inputs.contains(0)) [row]
    else []

  // What the receiver gets for a row.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1312
  pure def zipped(s: State, row: int): List[int] = {
    val elements = elementsOf(s.inputs, row)
    match s.operator {
      | ZipN => elements
      | ZipWithN => elements.append(elements.length())
    }
  }

  // The identity of `ZipN` never fails.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1314-1317
  pure def zipperFails(s: State, row: int): bool = s.operator == ZipWithN and row == s.failsAt

  // `completeStage`, `failStage` and `cancelStage` close all ports.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:925-967
  pure def ended(s: State, how: Receiver): State =
    { ...s, asks: Set(), cancelled: s.inputs.exclude(s.gone), demanded: false, receiver: how }

  // A row has left. Only a stream that is not about to end asks for the next one.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1327-1328
  pure def goesOn(s: State): State =
    if (s.gone != Set()) ended(s, GotCompletion) else { ...s, asks: s.inputs }

  // The zipper has failed for the row. A directive other than `Stop` drops it and keeps the demand.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1314-1326
  pure def dropped(s: State): State =
    if (s.strategy == Stop) ended(s, GotCallbackFailure) else goesOn(s)

  // Every input holds an element and the receiver has asked.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1310-1329
  pure def rowLeaves(before: State): State = {
    val s = { ...before, rows: before.rows + 1, waiting: Set() }
    if (zipperFails(s, s.rows)) dropped(s)
    else goesOn({ ...s, demanded: false, got: s.got.append(zipped(s, s.rows)) })
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1339-1344
  pure def given(before: State, input: int): State = {
    val s = { ...before, asks: before.asks.exclude(Set(input)), waiting: before.waiting.union(Set(input)) }
    if (s.demanded and s.waiting == s.inputs) rowLeaves(s) else s
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1353-1356
  pure def demandedBy(before: State): State = {
    val s = { ...before, demanded: true }
    if (s.waiting == s.inputs) rowLeaves(s) else s
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1346-1349
  pure def completedBy(before: State, input: int): State = {
    val s = { ...before, gone: before.gone.union(Set(input)) }
    if (s.waiting.contains(input)) s else ended(s, GotCompletion)
  }

  // An input that fails takes the elements that wait with it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2134
  pure def failedBy(before: State, input: int): State =
    ended({ ...before, gone: before.gone.union(Set(input)), failed: Set(input) }, GotSenderFailure)

  // fraktor-added: starts the stream of one operator.
  action start(operator: Operator, inputs: Set[int], strategy: Strategy, failsAt: int): bool = all {
    state' = initialOf(operator, inputs, strategy, failsAt),
    lastAction' = Start({ operator: operator, inputs: inputs, strategy: strategy, failsAt: failsAt }),
  }

  // fraktor-added: both operators, with every number of inputs and every strategy.
  action init: bool = {
    nondet operator = Set(ZipN, ZipWithN).oneOf()
    nondet inputs = Set(Set(), Set(0), Set(0, 1), INPUTS).oneOf()
    nondet strategy = Set(Stop, Resume, Restart).oneOf()
    nondet failsAt = Set(1, 2).oneOf()
    start(operator, inputs, strategy, failsAt)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1353-1356
  action receiverAsks: bool = all {
    state.receiver == Receiving,
    not(state.demanded),
    state.rows < MAX_ROWS,
    state' = demandedBy(state),
    lastAction' = ReceiverAsks,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2154-2157
  action receiverCancels: bool = all {
    state.receiver == Receiving,
    state' = ended(state, Left),
    lastAction' = ReceiverCancels,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1339-1344
  action senderGives(input: int): bool = all {
    state.asks.contains(input),
    state.rows < MAX_ROWS,
    state' = given(state, input),
    lastAction' = SenderGives({ input: input }),
  }

  // The sender gives an element and completes at once. When the row leaves with it, the operator learns of the
  // completion after it has asked for the next row, and the pull of the closed port is ignored.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:735-752
  action senderGivesLast(input: int): bool = all {
    state.asks.contains(input),
    state.rows < MAX_ROWS,
    state' = given({ ...state, gone: state.gone.union(Set(input)) }, input),
    lastAction' = SenderGivesLast({ input: input }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1346-1349
  action senderCompletes(input: int): bool = all {
    state.receiver == Receiving,
    state.inputs.exclude(state.gone).contains(input),
    state' = completedBy(state, input),
    lastAction' = SenderCompletes({ input: input }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphZipNSpec.scala:225-239
  action senderFails(input: int): bool = all {
    state.receiver == Receiving,
    state.inputs.exclude(state.gone).contains(input),
    state' = failedBy(state, input),
    lastAction' = SenderFails({ input: input }),
  }

  // fraktor-added: nothing happens behind the end of the stream, so a run of the model never blocks.
  action idle: bool = all {
    state.receiver != Receiving,
    state' = state,
    lastAction' = Idle,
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
      idle,
    }
  }

  // The receiver gets all rows in their order, but for the one for which the zipper failed.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphZipNSpec.scala:56-65
  val rowsStayAligned: bool = state.got == [1, 2, 3].foldl([], (rows, row) =>
    if (row <= state.rows and not(zipperFails(state, row))) rows.append(zipped(state, row)) else rows)

  // `Emits when all of the inputs has an element available`. Without an input every row is full, and a demand
  // stays open only behind a row that was dropped.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1253
  val fullRowLeavesOnDemand: bool =
    (state.receiver == Receiving and state.demanded) implies
      (state.waiting != state.inputs or (state.inputs == Set() and zipperFails(state, state.rows)))

  // An input is asked exactly while it holds no element.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1327-1328
  val emptyInputsAreAsked: bool =
    state.receiver == Receiving implies state.asks == state.inputs.exclude(state.waiting)

  // `Completes when any upstream completes`, at once if its last element has left.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1346-1349
  val noStreamOutlivesAnEmptyInput: bool =
    state.receiver == Receiving implies state.gone.subseteq(state.waiting)

  // The last element of an input that completed is not lost while a row can still leave.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphZipNSpec.scala:123-207
  val lastElementsGetTheirRow: bool =
    state.receiver == GotCompletion implies not(state.gone.subseteq(state.waiting))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphZipNSpec.scala:225-239
  val failureEndsAtOnce: bool = state.receiver == GotSenderFailure iff state.failed != Set()

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1314-1317
  val onlyStopFails: bool = state.receiver == GotCallbackFailure iff
    (state.strategy == Stop and state.operator == ZipWithN and state.failsAt <= state.rows)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1318-1323
  val droppedRowKeepsTheDemand: bool =
    (state.receiver == Receiving and zipperFails(state, state.rows)) implies state.demanded

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphZipNSpec.scala:90-92
  val endCancelsTheRest: bool = and {
    state.receiver == Receiving implies state.cancelled == Set(),
    state.receiver != Receiving implies
      (state.asks == Set() and state.cancelled == state.inputs.exclude(state.gone)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1240-1362
  val invariant: bool = and {
    rowsStayAligned,
    fullRowLeavesOnDemand,
    emptyInputsAreAsked,
    noStreamOutlivesAnEmptyInput,
    lastElementsGetTheirRow,
    failureEndsAtOnce,
    onlyStopFails,
    droppedRowKeepsTheDemand,
    endCancelsTheRest,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphZipNSpec.scala:38-66
  run rowsArriveInOrderTest = start(ZipN, Set(0, 1), Stop, 1)
    .then(receiverAsks).then(senderGives(0)).then(senderGives(1)).expect(state.got == [[1, 11]] and invariant)
    .then(senderGives(1)).then(senderGives(0)).expect(state.got == [[1, 11]] and invariant)
    .then(receiverAsks).expect(state.got == [[1, 11], [2, 12]] and invariant)
    .then(senderCompletes(0)).then(idle)
    .expect(state.receiver == GotCompletion and state.cancelled == Set(1) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphZipNSpec.scala:68-93
  run otherInputHoldsAnElementTest = start(ZipN, Set(0, 1), Stop, 1)
    .then(senderGives(0)).then(senderGivesLast(1)).expect(state.receiver == Receiving and invariant)
    .then(receiverAsks)
    .expect(state.got == [[1, 11]] and state.receiver == GotCompletion and state.cancelled == Set(0) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphZipNSpec.scala:95-121
  run completionNeedsNoDemandTest = start(ZipN, Set(0, 1), Stop, 1)
    .then(receiverAsks).then(senderGives(0)).then(senderGives(1)).then(senderCompletes(1))
    .expect(state.receiver == GotCompletion and state.cancelled == Set(0) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphZipNSpec.scala:123-148
  run bothCompleteBehindTheirElementsTest = start(ZipN, Set(0, 1), Stop, 1)
    .then(senderGives(0)).then(senderGives(1)).then(senderCompletes(0)).then(senderCompletes(1))
    .expect(state.receiver == Receiving and state.asks == Set() and invariant)
    .then(receiverAsks)
    .expect(state.got == [[1, 11]] and state.receiver == GotCompletion and state.cancelled == Set() and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphZipNSpec.scala:178-207
  run lastElementWaitsForItsRowTest = start(ZipN, Set(0, 1), Stop, 1)
    .then(senderGivesLast(0)).then(receiverAsks).expect(state.receiver == Receiving and invariant)
    .then(senderGivesLast(1)).expect(state.got == [[1, 11]] and state.receiver == GotCompletion and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphZipNSpec.scala:209-223
  run emptyInputEndsTheStreamTest = start(ZipN, Set(0, 1), Stop, 1)
    .then(receiverAsks).then(senderGives(1)).then(senderCompletes(0))
    .expect(state.receiver == GotCompletion and state.got == [] and state.cancelled == Set(1) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphZipNSpec.scala:225-239
  run failureLosesTheWaitingElementsTest = start(ZipN, Set(0, 1), Resume, 1)
    .then(senderGives(0)).then(senderFails(0))
    .expect(state.receiver == GotSenderFailure and state.cancelled == Set(1) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1259
  run receiverCancelsAllInputsTest = start(ZipN, INPUTS, Stop, 1)
    .then(senderGivesLast(1)).then(receiverCancels)
    .expect(state.receiver == Left and state.cancelled == Set(0, 2) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphZipWithNSpec.scala:166-189
  run threeInputsTest = start(ZipWithN, INPUTS, Stop, 2)
    .then(receiverAsks).then(senderGivesLast(2)).then(senderGivesLast(0)).then(senderGivesLast(1))
    .expect(state.got == [[1, 11, 21, 3]] and state.receiver == GotCompletion and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/UniformFanInShape.scala:32
  run oneInputTest = start(ZipN, Set(0), Stop, 1)
    .then(receiverAsks).then(senderGives(0)).then(senderGives(0)).then(receiverAsks)
    .expect(state.got == [[1], [2]] and invariant)

  // Without an input `pending` is zero after each pull, so the zipper gets an empty row.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1353-1356
  run noInputTest = start(ZipN, Set(), Stop, 1)
    .then(receiverAsks).then(receiverAsks).expect(state.got == [[], []] and invariant)
    .then(receiverCancels).expect(state.receiver == Left and invariant)

  // Without an input nothing calls the zipper again after a row that was dropped.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1318-1323
  run noInputLosesTheDemandTest = start(ZipWithN, Set(), Resume, 1)
    .then(receiverAsks).expect(state.got == [] and state.demanded and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphZipWithNSpec.scala:97-104
  run stopFailsTheStreamTest = start(ZipWithN, Set(0, 1), Stop, 1)
    .then(receiverAsks).then(senderGives(0)).then(senderGives(1))
    .expect(state.receiver == GotCallbackFailure and state.cancelled == Set(0, 1) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphZipWithNSpec.scala:97-104
  run stopFailsAtTheDemandTest = start(ZipWithN, Set(0, 1), Stop, 1)
    .then(senderGives(0)).then(senderGivesLast(1)).then(receiverAsks)
    .expect(state.receiver == GotCallbackFailure and state.cancelled == Set(0) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphZipWithNSpec.scala:114-121
  run resumeDropsTheRowTest = start(ZipWithN, Set(0, 1), Resume, 1)
    .then(senderGives(0)).then(senderGives(1)).then(receiverAsks)
    .expect(state.got == [] and state.asks == Set(0, 1) and invariant)
    .then(senderGives(0)).then(senderGives(1)).expect(state.got == [[2, 12, 2]] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphZipWithNSpec.scala:123-130
  run restartDropsTheRowTest = start(ZipWithN, Set(0, 1), Restart, 2)
    .then(receiverAsks).then(senderGives(0)).then(senderGives(1)).then(receiverAsks)
    .then(senderGives(0)).then(senderGives(1)).expect(state.got == [[1, 11, 2]] and state.demanded and invariant)
    .then(senderGives(1)).then(senderGives(0))
    .expect(state.got == [[1, 11, 2], [3, 13, 2]] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1319
  run droppedLastRowEndsTheStreamTest = start(ZipWithN, Set(0, 1), Resume, 1)
    .then(senderGivesLast(0)).then(senderGives(1)).then(receiverAsks)
    .expect(state.receiver == GotCompletion and state.got == [] and state.cancelled == Set(1) and invariant)
}
